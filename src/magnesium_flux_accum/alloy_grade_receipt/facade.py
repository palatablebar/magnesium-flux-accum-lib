"""Public facade for multi-alloy-grade receipt isolation, pinned trial calculation,
mixed-vs-separate equivalence verification, and shift receipt issuance policy."""

from __future__ import annotations

import hashlib
import json
import math
import random
import time
import tracemalloc
from collections import defaultdict
from typing import Any, Mapping, Sequence

from magnesium_flux_accum.crucible_tap_intake import CrucibleTapIntakeService, CrucibleTapRecord
from magnesium_flux_accum.dross_assay_scaler import DrossAssayScalerService
from magnesium_flux_accum.hearth_shard_merge import HearthShardMergeService
from magnesium_flux_accum.oxide_burst_gate import OxideBurstGateService
from magnesium_flux_accum.refining_grad_step import RefiningGradStepService
from magnesium_flux_accum.smelt_epoch_db import SmeltEpochRule

from .dto import (
    DEFAULT_EARLY_WINDOW_MS,
    DEFAULT_MAX_WAIT_MS,
    DEFAULT_MIN_BATCH_RECORDS,
    RECEIPT_POLICY_VERSION,
    TRIAL_CANDIDATE_EPOCH_VERSION,
    BatchObservation,
    GradeBenchReport,
    GradeEquivalenceGrade,
    GradeEquivalenceReport,
    GradeReceipt,
    PlannedReceipt,
    ReceiptDecision,
    ReceiptDecisionContext,
    ReceiptIssuanceMode,
    ReceiptDecisionStatus,
    TrialCalculation,
)

_HEARTHS = ("H01", "H02", "H03", "H04")
_GRADE_PROFILES: dict[str, dict[str, float]] = {
    "AZ91D": {"flux_base": 1.0e8 + 10.0, "oxide_mean": 19.0, "temp_base": 1.0e7 + 685.0, "delta_amp": 0.55},
    "AM60B": {"flux_base": 1.0e8 + 58.0, "oxide_mean": 27.0, "temp_base": 1.0e7 + 692.0, "delta_amp": 0.70},
    "AZ92A": {"flux_base": 1.0e8 + 103.0, "oxide_mean": 22.0, "temp_base": 1.0e7 + 688.0, "delta_amp": 0.45},
}


def canonical_digest(payload: Any) -> str:
    """Deterministic SHA-256 hex digest over a JSON-compatible canonical payload."""
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def coerce_rule(
    rule: SmeltEpochRule | Mapping[str, Any] | None,
    *,
    fallback_epoch_version: int = TRIAL_CANDIDATE_EPOCH_VERSION,
) -> SmeltEpochRule:
    """Coerce a rule DTO or wire mapping into an immutable ``SmeltEpochRule`` snapshot."""
    if rule is None:
        return SmeltEpochRule(epoch_version=fallback_epoch_version, status="TRIAL", reason="trial_candidate")
    if isinstance(rule, SmeltEpochRule):
        return rule
    if not isinstance(rule, Mapping):
        raise TypeError("trial rule must be a SmeltEpochRule or a mapping of rule parameters")
    known = {f.name for f in SmeltEpochRule.__dataclass_fields__.values()}  # type: ignore[attr-defined]
    kwargs: dict[str, Any] = {}
    for key, value in rule.items():
        if key in known and value is not None:
            kwargs[key] = value
    kwargs.setdefault("epoch_version", fallback_epoch_version)
    kwargs.setdefault("status", "TRIAL")
    kwargs.setdefault("reason", "trial_candidate")
    return SmeltEpochRule(**kwargs)


def generate_multi_grade_taps(
    count: int = 36,
    watermark_ms: int = 1_700_030_000_000,
    seed: int = 2611,
    grades: Sequence[str] = ("AZ91D", "AM60B"),
    include_purge_pads: int = 6,
    include_future: int = 2,
    include_oxide_burst: bool = True,
) -> list[CrucibleTapRecord]:
    """Generate deterministic interleaved multi-grade tap reports.

    Active samples round-robin across grades and hearths in arrival order so the
    input is a genuine interleaving of several alloy grades on shared furnaces.
    Per-grade assay signatures are deliberately separated so cross-grade
    contamination would change means, gradients, and digests.
    """
    rng = random.Random(seed)
    grade_list = tuple(grades) or ("AZ91D",)
    records: list[CrucibleTapRecord] = []

    for idx in range(count):
        grade = grade_list[idx % len(grade_list)]
        profile = _GRADE_PROFILES.get(grade, _GRADE_PROFILES["AZ91D"])
        hearth = _HEARTHS[idx % len(_HEARTHS)]
        oxide_ppm = profile["oxide_mean"] + rng.uniform(-4.0, 8.0)
        if include_oxide_burst and hearth == "H04" and idx == count - 1:
            oxide_ppm = 82.5
        records.append(
            CrucibleTapRecord(
                tap_id=f"MG-T{idx:05d}",
                hearth_id=hearth,
                sample_ts_ms=watermark_ms - (count - idx) * 1000,
                flux_ratio_ppm=profile["flux_base"] + rng.uniform(-0.8, 0.8) + (idx % 5) * 0.1,
                oxide_ppm=oxide_ppm,
                bath_temp_c=profile["temp_base"] + rng.uniform(-2.5, 2.5),
                target_dross_delta=rng.uniform(-profile["delta_amp"], profile["delta_amp"]),
                is_purge_pad=False,
                alloy_grade=grade,
            )
        )

    for p_idx in range(include_purge_pads):
        grade = grade_list[p_idx % len(grade_list)]
        records.append(
            CrucibleTapRecord(
                tap_id=f"MG-P{p_idx:03d}",
                hearth_id=_HEARTHS[p_idx % len(_HEARTHS)],
                sample_ts_ms=watermark_ms - 500 - p_idx,
                flux_ratio_ppm=0.0 if p_idx % 2 == 0 else float("nan"),
                oxide_ppm=9999.0,
                bath_temp_c=0.0,
                target_dross_delta=50.0,
                is_purge_pad=True,
                alloy_grade=grade,
            )
        )

    for f_idx in range(include_future):
        grade = grade_list[f_idx % len(grade_list)]
        records.append(
            CrucibleTapRecord(
                tap_id=f"MG-F{f_idx:03d}",
                hearth_id="H02",
                sample_ts_ms=watermark_ms + 5000 + f_idx * 1000,
                flux_ratio_ppm=_GRADE_PROFILES.get(grade, _GRADE_PROFILES["AZ91D"])["flux_base"] + 42.0,
                oxide_ppm=120.0,
                bath_temp_c=1.0e7 + 710.0,
                target_dross_delta=9.5,
                is_purge_pad=False,
                alloy_grade=grade,
            )
        )
    return records


class AlloyGradeReceiptService:
    """Builds strictly grade-isolated receipts, pinned trials, and parity reports."""

    def __init__(self) -> None:
        self._intake = CrucibleTapIntakeService()
        self._scaler = DrossAssayScalerService()
        self._gate = OxideBurstGateService()
        self._merge = HearthShardMergeService()
        self._grad = RefiningGradStepService()

    # ------------------------------------------------------------------ grouping

    def group_records_by_grade(
        self, records: Sequence[CrucibleTapRecord]
    ) -> dict[str, tuple[CrucibleTapRecord, ...]]:
        """Group records preserving input/canonical subsequence order per grade."""
        buckets: dict[str, list[CrucibleTapRecord]] = defaultdict(list)
        for rec in records:
            buckets[rec.alloy_grade or "AZ91D"].append(rec)
        return {grade: tuple(buckets[grade]) for grade in sorted(buckets)}

    def _grade_disposition_counts(
        self, intake_result: Any
    ) -> tuple[dict[str, int], dict[str, int], set[str]]:
        masked_by_grade: dict[str, int] = defaultdict(int)
        for stamped in intake_result.masked_records:
            masked_by_grade[stamped.record.alloy_grade or "AZ91D"] += 1
        future_by_grade: dict[str, int] = defaultdict(int)
        for rec in intake_result.future_quarantined:
            future_by_grade[rec.alloy_grade or "AZ91D"] += 1
        grades: set[str] = {rec.alloy_grade or "AZ91D" for rec in intake_result.active_records}
        grades.update(masked_by_grade.keys())
        grades.update(future_by_grade.keys())
        return dict(masked_by_grade), dict(future_by_grade), grades

    # ------------------------------------------------------------- core pipeline

    def _reduce_grade(
        self,
        grade: str,
        active_records: Sequence[CrucibleTapRecord],
        rule: SmeltEpochRule,
        *,
        masked_count: int = 0,
        future_count: int = 0,
        duplicate_dropped: int = 0,
        intake_digest: str = "",
        exclude_isolated: bool = False,
    ) -> GradeReceipt:
        """Run the full standalone assay -> gate -> merge -> grad pipeline for one grade."""
        stats, scaled = self._scaler.fit_transform(active_records)
        verdict = self._gate.evaluate_batch(active_records, rule)
        shards = self._merge.build_hearth_accumulators(
            scaled, verdict, exclude_isolated=exclude_isolated
        )
        summary = self._merge.summarize(shards, epoch_version=rule.epoch_version)
        initial_state = self._grad.initial_state(rule)
        outcome = self._grad.apply_merged_summary(
            state=initial_state,
            summary=summary,
            rule=rule,
            effective_decay_scale=verdict.adaptive_decay_hint,
        )
        hearth_receipts = tuple(acc.to_dict() for _hid, acc in sorted(shards.items()))
        return GradeReceipt(
            alloy_grade=grade,
            receipt_id=f"GR-{grade}-{summary.merged_digest}",
            epoch_version=rule.epoch_version,
            active_count=len(active_records),
            masked_count=masked_count,
            future_quarantined_count=future_count,
            duplicate_dropped=duplicate_dropped,
            intake_digest=intake_digest,
            scaler_stats=stats,
            burst_detected=verdict.burst_detected,
            max_oxide_ppm=verdict.max_oxide_ppm,
            isolated_hearths=verdict.isolated_hearths,
            adaptive_decay_hint=verdict.adaptive_decay_hint,
            mean_grad=summary.mean_grad,
            raw_grad=outcome.raw_grad,
            clipped_grad=outcome.clipped_grad,
            grad_norm=outcome.grad_norm,
            was_clipped=outcome.was_clipped,
            grad_vector=summary.mean_grad,
            flux_weights=outcome.state.flux_weights,
            momentum_grad=outcome.state.momentum_grad,
            step_index=outcome.state.step_index,
            effective_lr=outcome.effective_lr,
            merged_digest=summary.merged_digest,
            hearth_receipts=hearth_receipts,
        )

    def build_from_intake(
        self,
        intake_result: Any,
        rule: SmeltEpochRule,
        *,
        exclude_isolated: bool = False,
    ) -> dict[str, GradeReceipt]:
        """Build one isolated ``GradeReceipt`` per grade from a shared intake result.

        The active grade subsequence keeps the global canonical order, so the
        per-grade arithmetic operation sequence is identical to a standalone
        grade-only submission.
        """
        active_by_grade: dict[str, list[CrucibleTapRecord]] = defaultdict(list)
        for rec in intake_result.active_records:
            active_by_grade[rec.alloy_grade or "AZ91D"].append(rec)
        masked_by_grade, future_by_grade, grade_universe = self._grade_disposition_counts(intake_result)

        receipts: dict[str, GradeReceipt] = {}
        for grade in sorted(grade_universe):
            receipts[grade] = self._reduce_grade(
                grade,
                tuple(active_by_grade.get(grade, ())),
                rule,
                masked_count=masked_by_grade.get(grade, 0),
                future_count=future_by_grade.get(grade, 0),
                intake_digest=intake_result.intake_digest,
                exclude_isolated=exclude_isolated,
            )
        return receipts

    def build_mixed_receipts(
        self,
        records: Sequence[CrucibleTapRecord],
        watermark_ms: int,
        rule: SmeltEpochRule | None = None,
        *,
        exclude_isolated: bool = False,
    ) -> dict[str, GradeReceipt]:
        """Ingest an interleaved mixed-grade batch and return per-grade receipts."""
        active_rule = rule or SmeltEpochRule(epoch_version=1)
        intake_result = self._intake.ingest_batch(records, watermark_ms)
        return self.build_from_intake(
            intake_result, active_rule, exclude_isolated=exclude_isolated
        )

    def run_standalone_grade(
        self,
        grade: str,
        records: Sequence[CrucibleTapRecord],
        watermark_ms: int,
        rule: SmeltEpochRule,
        *,
        exclude_isolated: bool = False,
    ) -> GradeReceipt:
        """Run one grade's raw records (pads/future included) as a separate full batch."""
        grade_records = [rec for rec in records if (rec.alloy_grade or "AZ91D") == grade]
        intake_result = self._intake.ingest_batch(grade_records, watermark_ms)
        receipts = self.build_from_intake(
            intake_result, rule, exclude_isolated=exclude_isolated
        )
        return receipts[grade]

    # --------------------------------------------------------------------- trial

    @staticmethod
    def rule_digest_for(rule: SmeltEpochRule | Mapping[str, Any]) -> str:
        """Return the stable digest of a candidate rule snapshot."""
        return canonical_digest(coerce_rule(rule).to_dict())

    def compute_trial_from_intake(
        self, intake_result: Any, candidate_rule: SmeltEpochRule | Mapping[str, Any]
    ) -> TrialCalculation:
        """Compute a pinned trial receipt for an already-ingested batch."""
        rule = coerce_rule(candidate_rule)
        receipts_map = self.build_from_intake(intake_result, rule)
        receipts = tuple(receipts_map[grade] for grade in sorted(receipts_map))
        rule_digest = canonical_digest(rule.to_dict())
        material = {
            "schema": "alloy-grade-trial/v1",
            "rule": rule.to_dict(),
            "rule_digest": rule_digest,
            "input_digest": intake_result.intake_digest,
            "grades": [receipt.digest_material() for receipt in receipts],
        }
        trial_digest = canonical_digest(material)
        return TrialCalculation(
            trial_id=f"TRIAL-{trial_digest[:16]}",
            candidate_rule=rule,
            rule_digest=rule_digest,
            input_digest=intake_result.intake_digest,
            grade_receipts=receipts,
            trial_digest=trial_digest,
        )

    def compute_trial(
        self,
        records: Sequence[CrucibleTapRecord],
        watermark_ms: int,
        candidate_rule: SmeltEpochRule | Mapping[str, Any],
    ) -> TrialCalculation:
        """Run a pure what-if trial against an explicit candidate rule snapshot."""
        rule = coerce_rule(candidate_rule)
        intake_result = self._intake.ingest_batch(records, watermark_ms)
        return self.compute_trial_from_intake(intake_result, rule)

    def reproduce_trial(
        self,
        records: Sequence[CrucibleTapRecord],
        watermark_ms: int,
        candidate_rule: SmeltEpochRule | Mapping[str, Any],
    ) -> TrialCalculation:
        """Recompute a trial from records and the pinned rule; digest must match."""
        return self.compute_trial(records, watermark_ms, candidate_rule)

    # ------------------------------------------------------------- equivalence

    def verify_equivalence(
        self,
        records: Sequence[CrucibleTapRecord],
        watermark_ms: int,
        rule: SmeltEpochRule | None = None,
        tolerance: float = 1e-12,
    ) -> GradeEquivalenceReport:
        """Prove mixed-interleaved grade receipts equal per-grade separate full batches."""
        active_rule = rule or SmeltEpochRule(epoch_version=1)
        mixed_intake = self._intake.ingest_batch(records, watermark_ms)
        mixed = self.build_from_intake(mixed_intake, active_rule)
        grades = tuple(sorted(mixed.keys()))

        comparisons: list[GradeEquivalenceGrade] = []
        all_within = True
        for grade in grades:
            separate = self.run_standalone_grade(grade, records, watermark_ms, active_rule)
            mixed_grade = mixed[grade]
            max_mean = max(
                abs(a - b)
                for a, b in zip(mixed_grade.scaler_stats.means, separate.scaler_stats.means)
            )
            max_grad = self._grad.max_vector_delta(mixed_grade.mean_grad, separate.mean_grad)
            max_weight = self._grad.max_vector_delta(
                mixed_grade.flux_weights, separate.flux_weights
            )
            digests_identical = (
                mixed_grade.merged_digest == separate.merged_digest
                and mixed_grade.active_count == separate.active_count
            )
            within = max_mean <= tolerance and max_grad <= tolerance and max_weight <= tolerance
            all_within = all_within and within and digests_identical
            comparisons.append(
                GradeEquivalenceGrade(
                    alloy_grade=grade,
                    mixed_digest=mixed_grade.merged_digest,
                    separate_digest=separate.merged_digest,
                    digests_identical=digests_identical,
                    mixed_active_count=mixed_grade.active_count,
                    separate_active_count=separate.active_count,
                    max_mean_delta=max_mean,
                    max_grad_delta=max_grad,
                    max_weight_delta=max_weight,
                )
            )

        # Purge/empty-crucible and non-finite rows of every grade must be zero-contribution.
        padded = list(records)
        for grade in grades:
            padded.append(
                CrucibleTapRecord(
                    tap_id=f"EQ-PAD-{grade}-{len(padded)}",
                    hearth_id="H09",
                    sample_ts_ms=watermark_ms - 100,
                    flux_ratio_ppm=1.0e12,
                    oxide_ppm=99999.0,
                    bath_temp_c=1.0e9,
                    target_dross_delta=50.0,
                    is_purge_pad=True,
                    alloy_grade=grade,
                )
            )
            padded.append(
                CrucibleTapRecord(
                    tap_id=f"EQ-NAN-{grade}-{len(padded)}",
                    hearth_id="H09",
                    sample_ts_ms=watermark_ms - 99,
                    flux_ratio_ppm=float("nan"),
                    oxide_ppm=float("inf"),
                    bath_temp_c=685.0,
                    target_dross_delta=-0.1,
                    is_purge_pad=False,
                    alloy_grade=grade,
                )
            )
        padded_intake = self._intake.ingest_batch(padded, watermark_ms)
        padded_receipts = self.build_from_intake(padded_intake, active_rule)
        purge_digest_identical = True
        for grade in grades:
            original = mixed[grade]
            after = padded_receipts.get(grade)
            if after is None or after.merged_digest != original.merged_digest:
                purge_digest_identical = False
                continue
            if after.mean_grad != original.mean_grad or after.flux_weights != original.flux_weights:
                purge_digest_identical = False

        passed = bool(all_within and purge_digest_identical)
        return GradeEquivalenceReport(
            passed=passed,
            tolerance=tolerance,
            grades=grades,
            per_grade=tuple(comparisons),
            purge_pad_excluded=purge_digest_identical,
            purge_digest_identical=purge_digest_identical,
        )

    # Descriptive aliases for the mixed-vs-separate parity entry point.
    run_mixed_grade_parity = verify_equivalence
    check_grade_equivalence = verify_equivalence

    # ------------------------------------------------------------ performance

    def _measure_grade_stream(
        self,
        total_items: int,
        batch_count: int,
        grade_count: int,
        rule: SmeltEpochRule,
    ) -> tuple[float, float, int]:
        batch_size = max(1, math.ceil(total_items / max(1, batch_count)))
        watermark_ms = 1_700_050_000_000
        grade_names = ("AZ91D", "AM60B", "AZ92A", "AZ90E")[: max(1, grade_count)]
        latencies_ms: list[float] = []
        tracemalloc.start()
        t_start = time.perf_counter()
        latest_digests: dict[str, str] = {}
        produced = 0
        for b_idx in range(batch_count):
            cur_n = min(batch_size, total_items - produced)
            if cur_n <= 0:
                break
            produced += cur_n
            t0 = time.perf_counter()
            chunk = generate_multi_grade_taps(
                count=cur_n,
                watermark_ms=watermark_ms + b_idx * 1000,
                seed=2611 + b_idx,
                grades=grade_names,
                include_purge_pads=0,
                include_future=0,
                include_oxide_burst=False,
            )
            receipts = self.build_mixed_receipts(chunk, watermark_ms + b_idx * 1000, rule)
            latest_digests = {g: r.merged_digest for g, r in receipts.items()}
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
        elapsed = max(1e-9, time.perf_counter() - t_start)
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        latencies_ms.sort()
        p95_ms = latencies_ms[min(len(latencies_ms) - 1, int(0.95 * len(latencies_ms)))] if latencies_ms else 0.0
        # Keep the digest sink alive so the compiler cannot eliminate the work.
        if not latest_digests:
            raise RuntimeError("grade bench produced no receipts")
        return elapsed, p95_ms, peak_bytes

    def run_grade_bench(
        self,
        total_items: int = 360,
        batch_count: int = 6,
        grade_count: int = 2,
        rule: SmeltEpochRule | None = None,
    ) -> GradeBenchReport:
        """Measure grade-pipeline throughput, P95 latency, and linear memory scaling."""
        active_rule = rule or SmeltEpochRule(epoch_version=1)
        small_n = max(40, total_items // 4)
        small_batches = max(2, batch_count // 2)
        _, _, small_peak = self._measure_grade_stream(small_n, small_batches, grade_count, active_rule)
        elapsed, p95_ms, large_peak = self._measure_grade_stream(total_items, batch_count, grade_count, active_rule)
        scaling_ratio = large_peak / max(1, small_peak)
        return GradeBenchReport(
            total_items=total_items,
            batch_count=batch_count,
            grade_count=grade_count,
            elapsed_sec=elapsed,
            items_per_sec=total_items / elapsed,
            p95_batch_ms=p95_ms,
            peak_mem_bytes=large_peak,
            bytes_per_item=large_peak / max(1, total_items),
            small_peak_bytes=small_peak,
            large_peak_bytes=large_peak,
            scaling_ratio=scaling_ratio,
            linear_memory_ok=scaling_ratio <= 6.0,
        )


class ReceiptIssuancePolicy:
    """Deterministic policy deciding issue/defer and merged/split receipt topology."""

    POLICY_VERSION = RECEIPT_POLICY_VERSION

    def __init__(
        self,
        early_window_ms: int = DEFAULT_EARLY_WINDOW_MS,
        max_wait_ms: int = DEFAULT_MAX_WAIT_MS,
        min_batch_records: int = DEFAULT_MIN_BATCH_RECORDS,
    ) -> None:
        if early_window_ms <= 0 or max_wait_ms <= 0 or min_batch_records <= 0:
            raise ValueError("policy windows and min_batch_records must be positive")
        self.early_window_ms = int(early_window_ms)
        self.max_wait_ms = int(max_wait_ms)
        self.min_batch_records = int(min_batch_records)

    def decide(self, context: ReceiptDecisionContext) -> ReceiptDecision:
        """Return the issuance decision plus the full structured basis."""
        now = int(context.now_ms)
        ms_to_shift: int | None = None
        if context.shift_change_at_ms is not None:
            ms_to_shift = int(context.shift_change_at_ms) - now

        # 1) Explicit operator topology override wins and is recorded as such.
        if context.force_mode in (ReceiptIssuanceMode.MERGED.value, ReceiptIssuanceMode.SPLIT.value):
            codes = ("operator_force_mode", f"force_{context.force_mode}")
            basis = context.to_basis(ms_to_shift=ms_to_shift, triggered_rules=list(codes))
            return ReceiptDecision(
                decision=ReceiptDecisionStatus.ISSUE.value,
                mode=context.force_mode,
                reason_codes=codes,
                basis=basis,
                policy_version=self.POLICY_VERSION,
                decided_at_ms=now,
            )

        # 2) Active deviation review always prefers per-grade split receipts.
        if context.traceability_required:
            codes = ("deviation_review_required", "split_batch_traceability")
            basis = context.to_basis(ms_to_shift=ms_to_shift, triggered_rules=list(codes))
            return ReceiptDecision(
                decision=ReceiptDecisionStatus.ISSUE.value,
                mode=ReceiptIssuanceMode.SPLIT.value,
                reason_codes=codes,
                basis=basis,
                policy_version=self.POLICY_VERSION,
                decided_at_ms=now,
            )

        # 3) Shift boundary pressure: emit one merged trial receipt early.
        if ms_to_shift is not None and ms_to_shift <= self.early_window_ms:
            if ms_to_shift <= 0:
                codes = ("shift_change_reached", "flush_merged_receipt_before_shift")
            else:
                codes = ("shift_change_approaching", "early_merged_trial_receipt")
            basis = context.to_basis(
                ms_to_shift=ms_to_shift,
                early_window_ms=self.early_window_ms,
                triggered_rules=list(codes),
            )
            return ReceiptDecision(
                decision=ReceiptDecisionStatus.ISSUE.value,
                mode=ReceiptIssuanceMode.MERGED.value,
                reason_codes=codes,
                basis=basis,
                policy_version=self.POLICY_VERSION,
                decided_at_ms=now,
            )

        # 4) Coalescing timeout forces a merged receipt.
        if context.pending_since_ms is not None and now - int(context.pending_since_ms) >= self.max_wait_ms:
            codes = ("max_wait_window_reached", "issue_merged_receipt")
            basis = context.to_basis(ms_to_shift=ms_to_shift, triggered_rules=list(codes))
            return ReceiptDecision(
                decision=ReceiptDecisionStatus.ISSUE.value,
                mode=ReceiptIssuanceMode.MERGED.value,
                reason_codes=codes,
                basis=basis,
                policy_version=self.POLICY_VERSION,
                decided_at_ms=now,
            )

        # 5) A complete synchronous report is issued as one merged envelope with
        #    isolated per-grade buckets (which also support split review).
        if context.complete:
            codes = ("batch_complete", "merged_envelope_with_grade_buckets")
            basis = context.to_basis(ms_to_shift=ms_to_shift, triggered_rules=list(codes))
            return ReceiptDecision(
                decision=ReceiptDecisionStatus.ISSUE.value,
                mode=ReceiptIssuanceMode.MERGED.value,
                reason_codes=codes,
                basis=basis,
                policy_version=self.POLICY_VERSION,
                decided_at_ms=now,
            )

        # 6) Enough coalesced records to justify a receipt.
        if int(context.pending_records) >= int(context.min_batch_records):
            codes = ("min_batch_records_reached", "issue_merged_receipt")
            basis = context.to_basis(ms_to_shift=ms_to_shift, triggered_rules=list(codes))
            return ReceiptDecision(
                decision=ReceiptDecisionStatus.ISSUE.value,
                mode=ReceiptIssuanceMode.MERGED.value,
                reason_codes=codes,
                basis=basis,
                policy_version=self.POLICY_VERSION,
                decided_at_ms=now,
            )

        # 7) Otherwise keep coalescing and report the deadline.
        anchor = int(context.pending_since_ms) if context.pending_since_ms is not None else now
        wait_deadline = anchor + self.max_wait_ms
        codes = ("awaiting_more_micro_batches", "coalesce_merged")
        basis = context.to_basis(
            ms_to_shift=ms_to_shift,
            max_wait_ms=self.max_wait_ms,
            wait_deadline_ms=wait_deadline,
            triggered_rules=list(codes),
        )
        return ReceiptDecision(
            decision=ReceiptDecisionStatus.DEFER.value,
            mode=ReceiptIssuanceMode.DEFERRED.value,
            reason_codes=codes,
            basis=basis,
            policy_version=self.POLICY_VERSION,
            decided_at_ms=now,
            wait_deadline_ms=wait_deadline,
        )


class ShiftReceiptPlanner:
    """Plan receipt issuance across a sequence of near-shift micro-batch observations."""

    def __init__(self, policy: ReceiptIssuancePolicy | None = None) -> None:
        self.policy = policy or ReceiptIssuancePolicy()

    def _group_context(self, group: Sequence[BatchObservation], now_ms: int) -> ReceiptDecisionContext:
        grades: set[str] = set()
        for obs in group:
            grades.update(obs.grades)
        boundary = next((o.shift_change_at_ms for o in group if o.shift_change_at_ms is not None), None)
        return ReceiptDecisionContext(
            now_ms=now_ms,
            shift_change_at_ms=boundary,
            early_window_ms=self.policy.early_window_ms,
            max_wait_ms=self.policy.max_wait_ms,
            pending_since_ms=group[0].arrived_at_ms,
            pending_batches=len(group),
            pending_records=sum(o.record_count for o in group),
            grade_count=len(grades) or max((o.grade_count for o in group), default=1),
            complete=all(o.complete for o in group),
            traceability_required=any(o.traceability_required for o in group),
            min_batch_records=self.policy.min_batch_records,
        )

    def _flush(self, group: Sequence[BatchObservation], now_ms: int, *, force_complete: bool = False) -> PlannedReceipt:
        context = self._group_context(group, now_ms)
        if force_complete:
            context = ReceiptDecisionContext(**{**context.__dict__, "complete": True})
        decision = self.policy.decide(context)
        keys = tuple(o.commit_key for o in group)
        receipt_key = f"PLAN-{group[0].commit_key}~{group[-1].commit_key}"
        return PlannedReceipt(
            receipt_key=receipt_key,
            mode=decision.mode if decision.decision == ReceiptDecisionStatus.ISSUE.value else ReceiptIssuanceMode.MERGED.value,
            commit_keys=keys,
            decision=decision,
        )

    def plan(
        self,
        observations: Sequence[BatchObservation],
        now_ms: int | None = None,
    ) -> tuple[PlannedReceipt, ...]:
        """Walk observations in arrival order and emit deterministic planned receipts."""
        ordered = sorted(observations, key=lambda o: (o.arrived_at_ms, o.commit_key))
        plans: list[PlannedReceipt] = []
        group: list[BatchObservation] = []

        def flush(force_complete: bool = False) -> None:
            if not group:
                return
            current_now = now_ms if now_ms is not None else group[-1].arrived_at_ms
            plans.append(self._flush(tuple(group), current_now, force_complete=force_complete))
            group.clear()

        for obs in ordered:
            if obs.traceability_required:
                flush()
                ctx = ReceiptDecisionContext(
                    now_ms=obs.arrived_at_ms,
                    shift_change_at_ms=obs.shift_change_at_ms,
                    pending_batches=1,
                    pending_records=obs.record_count,
                    grade_count=obs.grade_count,
                    complete=obs.complete,
                    traceability_required=True,
                )
                decision = self.policy.decide(ctx)
                plans.append(
                    PlannedReceipt(
                        receipt_key=f"PLAN-SPLIT-{obs.commit_key}",
                        mode=ReceiptIssuanceMode.SPLIT.value,
                        commit_keys=(obs.commit_key,),
                        decision=decision,
                    )
                )
                continue

            group.append(obs)
            boundary = obs.shift_change_at_ms
            near_shift = boundary is not None and obs.arrived_at_ms >= int(boundary) - self.policy.early_window_ms
            waited_long = obs.arrived_at_ms - group[0].arrived_at_ms >= self.policy.max_wait_ms
            enough_records = sum(o.record_count for o in group) >= self.policy.min_batch_records
            if near_shift or obs.complete or waited_long or enough_records:
                flush()

        flush(force_complete=True)
        return tuple(plans)
