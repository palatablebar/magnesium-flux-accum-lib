"""Top-level pipeline coordinator propagating epoch state across the domain modules."""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from typing import Any, Mapping, Sequence

from .alloy_equiv_probe import AlloyEquivProbeService, generate_synthetic_taps
from .alloy_grade_receipt import (
    AlloyGradeReceiptService,
    BatchObservation,
    ReceiptDecisionContext,
    ReceiptIssuancePolicy,
    ShiftReceiptPlanner,
    coerce_rule,
    generate_multi_grade_taps,
)
from .crucible_tap_intake import CrucibleTapIntakeService, CrucibleTapRecord
from .dross_assay_scaler import DrossAssayScalerService
from .hearth_shard_merge import HearthShardAccumulator, HearthShardMergeService
from .oxide_burst_gate import OxideBurstGateService
from .refining_grad_step import RefiningFluxState, RefiningGradStepService
from .smelt_epoch_db import SmeltEpochDbService, SmeltEpochRule

_MAX_RETRACTABLE_HISTORY = 128


class SmeltingCoordinator:
    """Thread-safe orchestrator for magnesium refining tap alignment and epoch lifecycle."""

    def __init__(
        self,
        db_path: str = ":memory:",
        default_trial_rule: SmeltEpochRule | Mapping[str, Any] | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self.db = SmeltEpochDbService(db_path=db_path)
        self.intake = CrucibleTapIntakeService()
        self.scaler = DrossAssayScalerService()
        self.gate = OxideBurstGateService()
        self.merge = HearthShardMergeService()
        self.grad = RefiningGradStepService()
        self.probe = AlloyEquivProbeService()
        self.grade_receipts = AlloyGradeReceiptService()
        self.receipt_policy = ReceiptIssuancePolicy()
        self.shift_planner = ShiftReceiptPlanner(self.receipt_policy)
        self._default_trial_rule: SmeltEpochRule | None = (
            coerce_rule(default_trial_rule) if default_trial_rule is not None else None
        )

        active_rule = self.db.get_active_rule()
        self._grad_state: RefiningFluxState = self.grad.initial_state(active_rule)
        self._hearth_accs: dict[str, HearthShardAccumulator] = {}
        self._commit_shards: OrderedDict[str, dict[str, HearthShardAccumulator]] = OrderedDict()
        self._latest_watermark_ms: int = 0
        self._last_isolated_hearths: tuple[str, ...] = ()
        self._last_digest: str = ""

    def register_trial_rule(self, trial_rule: SmeltEpochRule | Mapping[str, Any]) -> dict[str, Any]:
        """Register the pending (not yet active) new-regulation candidate used by default."""
        rule = coerce_rule(trial_rule)
        self._default_trial_rule = rule
        return {
            "trial_rule": rule.to_dict(),
            "rule_digest": self.grade_receipts.rule_digest_for(rule),
        }

    def _sync_epoch_isolation(self, active_rule: SmeltEpochRule) -> bool:
        isolated_state, changed = self.grad.isolate_if_epoch_changed(self._grad_state, active_rule)
        if changed:
            self._grad_state = isolated_state
            self._hearth_accs = {}
            self._commit_shards.clear()
            self._last_isolated_hearths = ()
            self._last_digest = ""
        return changed

    def submit_tap_batch(
        self,
        commit_key: str,
        records: Sequence[CrucibleTapRecord],
        watermark_ms: int,
        exclude_isolated: bool = False,
        trial_rule: SmeltEpochRule | Mapping[str, Any] | None = None,
        receipt_mode: str = "auto",
        receipt_context: Mapping[str, Any] | None = None,
        now_ms: int | None = None,
    ) -> dict[str, Any]:
        """Ingest, scale, gate, reduce, step, and checkpoint one batch idempotently.

        The legacy whole-batch receipt fields stay bound to the active epoch and
        accumulated controller state. Phase-2 additions are computed as pure,
        grade-isolated full-batch views: ``alloy_grades``/``grades`` carry the
        per-grade assay and dosing advice, ``trial`` carries a rule-snapshot
        pinned what-if calculation that never mutates production state, and
        ``receipt_decision`` records when/which receipt the issuance policy chose.
        """
        with self._lock:
            existing = self.db.get_commit(commit_key)
            if existing is not None:
                replayed = dict(existing.response_payload)
                replayed["idempotent_replay"] = True
                return replayed

            active_rule = self.db.get_active_rule()
            self._sync_epoch_isolation(active_rule)

            intake_res = self.intake.ingest_batch(records, watermark_ms)
            stats, scaled = self.scaler.fit_transform(intake_res.active_records)
            verdict = self.gate.evaluate_batch(intake_res.active_records, active_rule)
            batch_shards = self.merge.build_hearth_accumulators(
                scaled, verdict, exclude_isolated=exclude_isolated
            )

            self._hearth_accs = self.merge.merge_shard_maps(
                [self._hearth_accs, batch_shards],
                epoch_version=active_rule.epoch_version,
            )
            summary = self.merge.summarize(self._hearth_accs, epoch_version=active_rule.epoch_version)
            step_outcome = self.grad.apply_merged_summary(
                state=self._grad_state,
                summary=summary,
                rule=active_rule,
                effective_decay_scale=verdict.adaptive_decay_hint,
            )
            self._grad_state = step_outcome.state
            self._latest_watermark_ms = max(self._latest_watermark_ms, watermark_ms)
            self._last_isolated_hearths = verdict.isolated_hearths
            self._last_digest = summary.merged_digest

            self._commit_shards[commit_key] = batch_shards
            while len(self._commit_shards) > _MAX_RETRACTABLE_HISTORY:
                self._commit_shards.popitem(last=False)

            for hearth_id, acc in sorted(batch_shards.items()):
                self.db.save_hearth_snapshot(
                    epoch_version=active_rule.epoch_version,
                    hearth_id=hearth_id,
                    sample_count=acc.sample_count,
                    grad_vector=acc.mean_grad(),
                    digest=acc.digest,
                )

            payload: dict[str, Any] = {
                "commit_key": commit_key,
                "idempotent_replay": False,
                "epoch_version": active_rule.epoch_version,
                "watermark_ms": watermark_ms,
                "active_count": len(intake_res.active_records),
                "masked_count": len(intake_res.masked_records),
                "future_quarantined_count": len(intake_res.future_quarantined),
                "isolated_hearths": list(verdict.isolated_hearths),
                "burst_detected": verdict.burst_detected,
                "scaler_stats": stats.to_dict(),
                "grad_vector": list(summary.mean_grad),
                "flux_weights": list(step_outcome.state.flux_weights),
                "was_clipped": step_outcome.was_clipped,
                "merged_digest": summary.merged_digest,
                "intake_digest": intake_res.intake_digest,
            }

            # Phase 2a: grade-isolated assay + dosing advice, each equivalent to
            # that grade's separate full batch with a fresh controller state.
            grade_receipts = self.grade_receipts.build_from_intake(
                intake_res, active_rule, exclude_isolated=exclude_isolated
            )
            grade_dicts = {grade: receipt.to_dict() for grade, receipt in grade_receipts.items()}
            payload["alloy_grades"] = grade_dicts
            payload["grades"] = grade_dicts
            payload["grade_receipts"] = [receipt.to_dict() for receipt in grade_receipts.values()]
            payload["grade_order"] = list(grade_receipts.keys())
            payload["grade_count"] = len(grade_receipts)
            payload["multi_grade"] = len(grade_receipts) > 1

            # Phase 2b: shift-aware receipt issuance decision with written basis.
            decision_context = self._build_decision_context(
                receipt_mode=receipt_mode,
                receipt_context=receipt_context,
                now_ms=now_ms,
                intake_active_count=len(intake_res.active_records),
                grade_count=len(grade_receipts),
            )
            decision = self.receipt_policy.decide(decision_context).to_dict()
            payload["receipt_decision"] = decision
            payload["issuance_decision"] = decision
            payload["decision"] = decision

            # Phase 2c: pure rule-snapshot-pinned trial calculation. It never
            # reads or mutates the active production rule/state, so the in-
            # production advice above stays exactly as it was before the feature.
            effective_trial_rule = (
                trial_rule if trial_rule is not None else self._default_trial_rule
            )
            if effective_trial_rule is not None:
                candidate = coerce_rule(effective_trial_rule)
                trial = self.grade_receipts.compute_trial_from_intake(intake_res, candidate)
                trial_dict = trial.to_dict()
                payload["trial"] = trial_dict
                payload["trial_result"] = trial_dict
                payload["trial_calculation"] = trial_dict

            self.db.commit_batch(
                commit_key=commit_key,
                epoch_version=active_rule.epoch_version,
                watermark_ms=watermark_ms,
                active_count=len(intake_res.active_records),
                digest=summary.merged_digest,
                response_payload=payload,
            )
            return payload

    def _build_decision_context(
        self,
        *,
        receipt_mode: str,
        receipt_context: Mapping[str, Any] | None,
        now_ms: int | None,
        intake_active_count: int,
        grade_count: int,
    ) -> ReceiptDecisionContext:
        """Merge request-level issuance options into a deterministic policy context."""
        overrides: dict[str, Any] = dict(receipt_context or {})
        mode = str(receipt_mode or "auto").strip().lower()
        if mode not in ("auto", "merged", "split"):
            raise ValueError(f"receipt_mode must be one of auto/merged/split, got {receipt_mode!r}")
        if mode in ("merged", "split") and "force_mode" not in overrides:
            overrides["force_mode"] = mode
        if now_ms is not None:
            overrides["now_ms"] = int(now_ms)
        overrides.setdefault("now_ms", int(time.time() * 1000))
        overrides.setdefault("pending_records", intake_active_count)
        overrides.setdefault("grade_count", grade_count)
        # A synchronous /taps submission is a complete report unless the caller
        # explicitly models a coalescing micro-batch workflow.
        overrides.setdefault("complete", True)
        return ReceiptDecisionContext.from_mapping(overrides)

    def retract_committed_batch(
        self,
        commit_key: str,
        reason: str = "late_shard_retract",
    ) -> dict[str, Any]:
        """Idempotently retract a previously committed batch from active hearth accumulators."""
        with self._lock:
            active_rule = self.db.get_active_rule()
            shards = self._commit_shards.get(commit_key)
            if not shards:
                marked = self.db.record_retraction(commit_key, reason=reason)
                return {
                    "commit_key": commit_key,
                    "retracted": marked,
                    "retracted_samples": 0,
                    "epoch_version": active_rule.epoch_version,
                    "merged_digest": self._last_digest,
                }

            retracted_total = 0
            any_applied = False
            for hearth_id, shard_acc in sorted(shards.items()):
                base_acc = self._hearth_accs.get(hearth_id)
                if base_acc is None or base_acc.epoch_version != shard_acc.epoch_version:
                    continue
                receipt = self.merge.retract_shard(
                    shard_id=f"{commit_key}:{hearth_id}",
                    base=base_acc,
                    late_shard=shard_acc,
                )
                if receipt.applied:
                    any_applied = True
                    retracted_total += receipt.retracted_samples
                    self._hearth_accs[hearth_id] = receipt.updated_accumulator

            self.db.record_retraction(commit_key, reason=reason)
            summary = self.merge.summarize(self._hearth_accs, epoch_version=active_rule.epoch_version)
            self._last_digest = summary.merged_digest
            return {
                "commit_key": commit_key,
                "retracted": any_applied,
                "retracted_samples": retracted_total,
                "epoch_version": active_rule.epoch_version,
                "remaining_samples": summary.total_count,
                "merged_digest": summary.merged_digest,
            }

    def publish_epoch(
        self,
        expected_version: int,
        flux_clip_norm: float,
        oxide_alert_ceiling: float,
        decay_factor: float,
        step_rate: float,
        weight_temp: float = 10.0,
        reason: str = "recipe_update",
    ) -> dict[str, Any]:
        """Publish a new refining rule epoch and isolate stale accumulators."""
        with self._lock:
            rule = self.db.publish_epoch(
                expected_version=expected_version,
                flux_clip_norm=flux_clip_norm,
                oxide_alert_ceiling=oxide_alert_ceiling,
                decay_factor=decay_factor,
                step_rate=step_rate,
                weight_temp=weight_temp,
                reason=reason,
            )
            isolated = self._sync_epoch_isolation(rule)
            return {
                "rule": rule.to_dict(),
                "accumulator_isolated": isolated,
                "state": self._grad_state.to_dict(),
            }

    def rollback_epoch(
        self,
        target_epoch: int,
        expected_version: int,
        reason: str = "operator_rollback",
    ) -> dict[str, Any]:
        """Rollback to target_epoch with optimistic locking and wipe stale accumulators."""
        with self._lock:
            rule = self.db.rollback_epoch(
                target_epoch=target_epoch,
                expected_version=expected_version,
                reason=reason,
            )
            isolated = self._sync_epoch_isolation(rule)
            return {
                "rule": rule.to_dict(),
                "accumulator_isolated": isolated,
                "state": self._grad_state.to_dict(),
            }

    def get_state(self) -> dict[str, Any]:
        """Return active epoch rule, flux controller state, and hearth reduction snapshot."""
        with self._lock:
            rule = self.db.get_active_rule()
            summary = self.merge.summarize(self._hearth_accs, epoch_version=rule.epoch_version)
            return {
                "active_rule": rule.to_dict(),
                "latest_watermark_ms": self._latest_watermark_ms,
                "grad_state": self._grad_state.to_dict(),
                "merged_summary": summary.to_dict(),
                "isolated_hearths": list(self._last_isolated_hearths),
                "hearth_snapshots": {
                    hid: acc.to_dict() for hid, acc in sorted(self._hearth_accs.items())
                },
            }

    def get_audit(self, limit: int = 50) -> dict[str, Any]:
        """Return epoch history, commits/retractions, and persisted hearth checkpoints."""
        with self._lock:
            trail = self.db.fetch_audit_trail(limit=limit)
            return {
                "active_rule": trail.active_rule.to_dict(),
                "epoch_history": [e.to_dict() for e in trail.epoch_history],
                "commits": [c.to_dict() for c in trail.commits],
                "snapshots": [s.to_dict() for s in trail.snapshots],
            }

    # ------------------------------------------------------- phase 2 contracts

    def run_trial_calculation(
        self,
        records: Sequence[CrucibleTapRecord],
        watermark_ms: int,
        trial_rule: SmeltEpochRule | Mapping[str, Any],
    ) -> dict[str, Any]:
        """Compute a pure trial receipt under an explicit candidate rule snapshot."""
        with self._lock:
            active_rule = self.db.get_active_rule()
            trial = self.grade_receipts.compute_trial(records, watermark_ms, trial_rule)
            return {
                "trial": trial.to_dict(),
                "active_epoch_version": active_rule.epoch_version,
                "active_rule": active_rule.to_dict(),
            }

    def decide_receipt_issuance(self, context_payload: Mapping[str, Any] | None) -> dict[str, Any]:
        """Evaluate the shift-aware receipt issuance policy for a context mapping."""
        context = ReceiptDecisionContext.from_mapping(context_payload)
        return self.receipt_policy.decide(context).to_dict()

    def run_grade_equivalence(
        self,
        records: Sequence[CrucibleTapRecord],
        watermark_ms: int,
        rule: SmeltEpochRule | None = None,
    ) -> dict[str, Any]:
        """Verify interleaved mixed-grade receipts equal per-grade separate full batches."""
        with self._lock:
            active_rule = rule or self.db.get_active_rule()
            report = self.grade_receipts.verify_equivalence(records, watermark_ms, active_rule)
            return report.to_dict()

    # Descriptive aliases for the grade parity entry point.
    run_mixed_grade_equivalence = run_grade_equivalence
    grade_parity = run_grade_equivalence

    def plan_shift_receipts(self, observations: Sequence[Mapping[str, Any] | BatchObservation]) -> dict[str, Any]:
        """Plan merged-early vs split-review receipts across near-shift observations."""
        normalized: list[BatchObservation] = []
        fields = set(BatchObservation.__dataclass_fields__.keys())  # type: ignore[attr-defined]
        for obs in observations:
            if isinstance(obs, BatchObservation):
                normalized.append(obs)
            else:
                normalized.append(BatchObservation(**{k: v for k, v in dict(obs).items() if k in fields}))
        plans = self.shift_planner.plan(normalized)
        return {"plans": [plan.to_dict() for plan in plans]}

    def run_phase2_verification(self) -> dict[str, Any]:
        """End-to-end narrative check: grade parity, pinned trial, rollback replay, policy."""
        wm = 1_700_030_000_000
        t0 = 1_700_040_000_000
        records = generate_multi_grade_taps(
            count=36,
            watermark_ms=wm,
            seed=2611,
            grades=("AZ91D", "AM60B"),
            include_purge_pads=6,
            include_future=2,
        )
        active_rule = self.db.get_active_rule()
        candidate = SmeltEpochRule(
            epoch_version=2,
            flux_clip_norm=1.6,
            oxide_alert_ceiling=38.0,
            decay_factor=0.72,
            step_rate=0.055,
            weight_temp=12.0,
            status="TRIAL",
            reason="phase2_new_regulation",
        )

        equivalence = self.grade_receipts.verify_equivalence(records, wm, active_rule)

        receipt = self.submit_tap_batch(
            "phase2-mixed-grade-receipt",
            records,
            wm,
            trial_rule=candidate,
            now_ms=t0 - 4 * 60_000,
            receipt_context={"shift_change_at_ms": t0, "traceability_required": False},
        )
        original_trial_digest = str(receipt["trial"]["trial_digest"])

        # Production advice must match the independent active-rule grade pipeline
        # and must be independent of the candidate trial rule.
        baseline_receipts = self.grade_receipts.build_mixed_receipts(records, wm, active_rule)
        production_matches = True
        trial_differs = False
        for grade, grade_dict in receipt["alloy_grades"].items():
            baseline = baseline_receipts[grade]
            if list(grade_dict["flux_weights"]) != list(baseline.flux_weights):
                production_matches = False
            if list(grade_dict["grad_vector"]) != list(baseline.mean_grad):
                production_matches = False
            trial_grade = receipt["trial"]["alloy_grades"][grade]
            if (
                max(
                    abs(a - b)
                    for a, b in zip(trial_grade["flux_weights"], grade_dict["flux_weights"])
                ) > 1e-9
                or max(
                    abs(a - b)
                    for a, b in zip(trial_grade["grad_vector"], grade_dict["grad_vector"])
                ) > 1e-9
            ):
                trial_differs = True

        # A concurrent-style epoch go-live + rollback between report and replay.
        publish_res = self.publish_epoch(
            expected_version=active_rule.epoch_version,
            flux_clip_norm=candidate.flux_clip_norm,
            oxide_alert_ceiling=candidate.oxide_alert_ceiling,
            decay_factor=candidate.decay_factor,
            step_rate=candidate.step_rate,
            weight_temp=candidate.weight_temp,
            reason="phase2_new_regulation_go_live",
        )
        published_epoch = int(publish_res["rule"]["epoch_version"])
        rollback_res = self.rollback_epoch(
            target_epoch=active_rule.epoch_version,
            expected_version=published_epoch,
            reason="phase2_concurrent_rollback",
        )
        rollback_epoch_version = int(rollback_res["rule"]["epoch_version"])

        reproduced = self.grade_receipts.reproduce_trial(records, wm, candidate)
        reproduced_after_rollback = reproduced.trial_digest == original_trial_digest

        replayed = self.submit_tap_batch(
            "phase2-mixed-grade-receipt",
            records,
            wm,
            trial_rule=candidate,
        )
        idempotent_replay = bool(replayed["idempotent_replay"])
        replay_digest_match = str(replayed["trial"]["trial_digest"]) == original_trial_digest
        stored = self.db.get_commit("phase2-mixed-grade-receipt")
        stored_digest_match = (
            stored is not None
            and str(stored.response_payload["trial"]["trial_digest"]) == original_trial_digest
        )

        # Receipt issuance policy scenarios with explicit written basis.
        scenario_specs = {
            "near_shift_merged_early": ReceiptDecisionContext(
                now_ms=t0, shift_change_at_ms=t0 + 120_000, pending_records=30, grade_count=2, complete=False
            ),
            "shift_reached_flush": ReceiptDecisionContext(
                now_ms=t0 + 60_000, shift_change_at_ms=t0, pending_records=30, grade_count=2, complete=False
            ),
            "deviation_review_split": ReceiptDecisionContext(
                now_ms=t0, pending_records=30, grade_count=2, traceability_required=True
            ),
            "far_from_shift_defer": ReceiptDecisionContext(
                now_ms=t0, shift_change_at_ms=t0 + 2 * 3_600_000, pending_records=2, grade_count=2, complete=False
            ),
            "operator_force_split": ReceiptDecisionContext(
                now_ms=t0, force_mode="split", pending_records=30, grade_count=2
            ),
        }
        policy_scenarios = {
            name: self.receipt_policy.decide(ctx).to_dict() for name, ctx in scenario_specs.items()
        }
        policy_ok = (
            policy_scenarios["near_shift_merged_early"]["mode"] == "merged"
            and "shift_change_approaching" in policy_scenarios["near_shift_merged_early"]["reason_codes"]
            and policy_scenarios["shift_reached_flush"]["decision"] == "issue"
            and policy_scenarios["deviation_review_split"]["mode"] == "split"
            and "split_batch_traceability" in policy_scenarios["deviation_review_split"]["reason_codes"]
            and policy_scenarios["far_from_shift_defer"]["decision"] == "defer"
            and policy_scenarios["operator_force_split"]["mode"] == "split"
        )

        observations = [
            BatchObservation("shift-micro-01", t0 - 20 * 60_000, 4, 2, ("AZ91D", "AM60B"), False, t0),
            BatchObservation("shift-micro-02", t0 - 4 * 60_000, 6, 2, ("AZ91D", "AM60B"), False, t0),
            BatchObservation(
                "review-batch-03", t0 - 3 * 60_000, 5, 1, ("AM60B",), True, t0, True
            ),
        ]
        plans = self.shift_planner.plan(observations, now_ms=t0)
        shift_plan = [plan.to_dict() for plan in plans]
        planner_ok = (
            len(plans) == 2
            and plans[0].mode == "merged"
            and plans[0].commit_keys == ("shift-micro-01", "shift-micro-02")
            and plans[1].mode == "split"
            and plans[1].commit_keys == ("review-batch-03",)
        )

        grade_bench = self.grade_receipts.run_grade_bench(total_items=240, batch_count=4, grade_count=2)

        passed = (
            equivalence.passed
            and production_matches
            and reproduced_after_rollback
            and idempotent_replay
            and replay_digest_match
            and stored_digest_match
            and policy_ok
            and planner_ok
            and rollback_epoch_version == active_rule.epoch_version
            and grade_bench.linear_memory_ok
        )
        return {
            "passed": bool(passed),
            "schema": "phase2-grade-trial-receipt/v1",
            "grade_equivalence": equivalence.to_dict(),
            "trial_reproducibility": {
                "original_trial_digest": original_trial_digest,
                "candidate_rule": candidate.to_dict(),
                "published_epoch": published_epoch,
                "rollback_epoch_version": rollback_epoch_version,
                "reproduced_after_rollback": reproduced_after_rollback,
                "idempotent_replay_after_rollback": idempotent_replay,
                "replay_digest_match": replay_digest_match,
                "stored_receipt_digest_match": stored_digest_match,
                "production_advice_matches_active_baseline": production_matches,
                "trial_differs_from_production": bool(trial_differs),
            },
            "receipt_decision_default": receipt["receipt_decision"],
            "policy_scenarios": policy_scenarios,
            "shift_plan": shift_plan,
            "grade_bench": grade_bench.to_dict(),
        }

    def run_demo(self) -> dict[str, Any]:
        """Run an end-to-end synthetic magnesium refining batch alignment demo."""
        watermark_ms = 1_700_010_000_000
        records = generate_synthetic_taps(count=48, watermark_ms=watermark_ms, seed=9910)
        rule = self.db.get_active_rule()
        parity = self.probe.run_five_mode_parity(records, watermark_ms, rule)
        commit_res = self.submit_tap_batch("demo-batch-001", records, watermark_ms)
        return {
            "service": "magnesium_flux_accum",
            "active_epoch": rule.epoch_version,
            "watermark_ms": watermark_ms,
            "parity": parity.to_dict(),
            "batch_result": {
                "active_count": commit_res["active_count"],
                "masked_count": commit_res["masked_count"],
                "future_quarantined_count": commit_res["future_quarantined_count"],
                "isolated_hearths": commit_res["isolated_hearths"],
                "grad_vector": commit_res["grad_vector"],
                "flux_weights": commit_res["flux_weights"],
                "checkpoint_digest": commit_res["merged_digest"],
            },
        }

    def run_fault_replay(self) -> dict[str, Any]:
        """Verify five-mode parity, purge isolation, late retraction, and rollback isolation."""
        watermark_ms = 1_700_020_000_000
        base_records = generate_synthetic_taps(
            count=36,
            watermark_ms=watermark_ms,
            seed=9910,
            include_purge_pads=6,
            include_future=3,
        )
        rule_v1 = self.db.get_active_rule()
        parity = self.probe.run_five_mode_parity(base_records, watermark_ms, rule_v1)

        clean_records = [r for r in base_records if not r.is_purge_pad and r.sample_ts_ms <= watermark_ms]
        shard_a = clean_records[:24]
        shard_b = clean_records[24:]

        res_a = self.submit_tap_batch("replay-shard-a", shard_a, watermark_ms)
        digest_after_a = res_a["merged_digest"]
        replay_a = self.submit_tap_batch("replay-shard-a", shard_a, watermark_ms)
        self.submit_tap_batch("replay-shard-b", shard_b, watermark_ms)
        retract_res = self.retract_committed_batch("replay-shard-b", reason="late_slag_fault")
        retraction_exact = retract_res["merged_digest"] == digest_after_a

        self.publish_epoch(
            expected_version=rule_v1.epoch_version,
            flux_clip_norm=1.8,
            oxide_alert_ceiling=35.0,
            decay_factor=0.75,
            step_rate=0.05,
            reason="fault_replay_upgrade",
        )
        rollback_res = self.rollback_epoch(
            target_epoch=rule_v1.epoch_version,
            expected_version=rule_v1.epoch_version + 1,
            reason="fault_replay_rollback",
        )
        rollback_isolated = (
            rollback_res["accumulator_isolated"]
            and rollback_res["state"]["step_index"] == 0
            and rollback_res["state"]["accumulated_samples"] == 0
        )

        all_passed = (
            parity.passed
            and bool(replay_a["idempotent_replay"])
            and retraction_exact
            and rollback_isolated
        )

        phase2 = self.run_phase2_verification()
        all_passed = all_passed and bool(phase2["passed"])

        return {
            "passed": all_passed,
            "five_mode_parity": parity.to_dict(),
            "idempotent_replay_verified": bool(replay_a["idempotent_replay"]),
            "late_retraction_exact": retraction_exact,
            "rollback_accumulator_isolated": rollback_isolated,
            "digest_after_a": digest_after_a,
            "digest_after_retract": retract_res["merged_digest"],
            "phase2_grade_trial_receipt": phase2,
        }

    def close(self) -> None:
        """Close underlying database resources."""
        self.db.close()
