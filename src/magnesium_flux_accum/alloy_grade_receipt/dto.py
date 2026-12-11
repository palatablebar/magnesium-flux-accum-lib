"""Data contracts for multi-alloy-grade receipt isolation, rule trial calculation,
and shift-aware receipt issuance decisions (phase 2)."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Mapping

from magnesium_flux_accum.dross_assay_scaler.dto import AssayScalerStats
from magnesium_flux_accum.smelt_epoch_db.dto import SmeltEpochRule


SCHEMA_VERSION = "alloy-grade-receipt/v2"
TRIAL_SCHEMA_VERSION = "alloy-grade-trial/v1"
RECEIPT_POLICY_VERSION = "shift-receipt-policy/v1"

DEFAULT_EARLY_WINDOW_MS = 5 * 60 * 1000
DEFAULT_MAX_WAIT_MS = 15 * 60 * 1000
DEFAULT_MIN_BATCH_RECORDS = 8
TRIAL_CANDIDATE_EPOCH_VERSION = 0


class ReceiptDecisionStatus(str, Enum):
    """Whether the issuance policy emits a receipt now or keeps coalescing."""

    ISSUE = "issue"
    DEFER = "defer"


class ReceiptIssuanceMode(str, Enum):
    """Receipt topology selected by the issuance policy."""

    MERGED = "merged"
    SPLIT = "split"
    DEFERRED = "deferred"


@dataclass(frozen=True)
class GradeReceipt:
    """One alloy grade's standalone full-batch assay, reduction, and dosing advice.

    The mixed interleaved submission produces one ``GradeReceipt`` per grade by
    running exactly the same pipeline as submitting that grade's records as a
    separate full batch with a fresh controller state.
    """

    alloy_grade: str
    receipt_id: str
    epoch_version: int
    active_count: int
    masked_count: int
    future_quarantined_count: int
    duplicate_dropped: int
    intake_digest: str
    scaler_stats: AssayScalerStats
    burst_detected: bool
    max_oxide_ppm: float
    isolated_hearths: tuple[str, ...]
    adaptive_decay_hint: float
    mean_grad: tuple[float, float, float]
    raw_grad: tuple[float, float, float]
    clipped_grad: tuple[float, float, float]
    grad_norm: float
    was_clipped: bool
    grad_vector: tuple[float, float, float]
    flux_weights: tuple[float, float, float]
    momentum_grad: tuple[float, float, float]
    step_index: int
    effective_lr: float
    merged_digest: str
    hearth_receipts: tuple[dict[str, Any], ...] = field(default_factory=tuple)

    @property
    def dosing_advice(self) -> dict[str, Any]:
        """Human/operator-facing refined-flux ratio recommendation for this grade."""
        return {
            "alloy_grade": self.alloy_grade,
            "ratio_weights": list(self.flux_weights),
            "base_ratio_weights": [1.0, 0.5, 0.25],
            "momentum_grad": list(self.momentum_grad),
            "step_index": self.step_index,
            "effective_lr": self.effective_lr,
            "was_clipped": self.was_clipped,
            "grad_norm": self.grad_norm,
            "merged_digest": self.merged_digest,
        }

    def digest_material(self) -> dict[str, Any]:
        """Canonical content subset pinned into trial and parity digests."""
        return {
            "alloy_grade": self.alloy_grade,
            "epoch_version": self.epoch_version,
            "active_count": self.active_count,
            "masked_count": self.masked_count,
            "future_quarantined_count": self.future_quarantined_count,
            "means": list(self.scaler_stats.means),
            "stds": list(self.scaler_stats.stds),
            "zero_variance_flags": list(self.scaler_stats.zero_variance_flags),
            "mean_grad": list(self.mean_grad),
            "grad_vector": list(self.grad_vector),
            "flux_weights": list(self.flux_weights),
            "momentum_grad": list(self.momentum_grad),
            "isolated_hearths": list(self.isolated_hearths),
            "merged_digest": self.merged_digest,
            "intake_digest": self.intake_digest,
        }

    def to_dict(self) -> dict[str, Any]:
        """Serialize the grade receipt into JSON-compatible primitives."""
        assay = self.scaler_stats.to_dict()
        return {
            "receipt_id": self.receipt_id,
            "alloy_grade": self.alloy_grade,
            "grade": self.alloy_grade,
            "epoch_version": self.epoch_version,
            "sample_count": self.active_count,
            "active_count": self.active_count,
            "masked_count": self.masked_count,
            "future_quarantined_count": self.future_quarantined_count,
            "duplicate_dropped": self.duplicate_dropped,
            "intake_digest": self.intake_digest,
            "means": list(self.scaler_stats.means),
            "stds": list(self.scaler_stats.stds),
            "zero_variance_flags": list(self.scaler_stats.zero_variance_flags),
            "assay": assay,
            "scaler_stats": assay,
            "burst_detected": self.burst_detected,
            "max_oxide_ppm": self.max_oxide_ppm,
            "isolated_hearths": list(self.isolated_hearths),
            "adaptive_decay_hint": self.adaptive_decay_hint,
            "grad_vector": list(self.grad_vector),
            "mean_grad": list(self.mean_grad),
            "raw_grad": list(self.raw_grad),
            "clipped_grad": list(self.clipped_grad),
            "grad_norm": self.grad_norm,
            "was_clipped": self.was_clipped,
            "flux_weights": list(self.flux_weights),
            "ratio_weights": list(self.flux_weights),
            "recommendation": list(self.flux_weights),
            "momentum_grad": list(self.momentum_grad),
            "step_index": self.step_index,
            "effective_lr": self.effective_lr,
            "dosing_advice": self.dosing_advice,
            "merged_digest": self.merged_digest,
            "digest": self.merged_digest,
            "hearths": list(self.hearth_receipts),
        }


@dataclass(frozen=True)
class TrialCalculation:
    """Immutable, rule-snapshot-pinned trial (what-if) calculation receipt."""

    trial_id: str
    candidate_rule: SmeltEpochRule
    rule_digest: str
    input_digest: str
    grade_receipts: tuple[GradeReceipt, ...]
    trial_digest: str
    schema_version: str = TRIAL_SCHEMA_VERSION

    def grades_dict(self) -> dict[str, dict[str, Any]]:
        """Return grade-keyed serialized trial grade results."""
        return {g.alloy_grade: g.to_dict() for g in self.grade_receipts}

    def to_dict(self) -> dict[str, Any]:
        """Serialize the trial calculation including its reproducibility pinning."""
        return {
            "schema_version": self.schema_version,
            "trial_id": self.trial_id,
            "trial_digest": self.trial_digest,
            "rule_digest": self.rule_digest,
            "input_digest": self.input_digest,
            "candidate_rule": self.candidate_rule.to_dict(),
            "rule": self.candidate_rule.to_dict(),
            "grades": [g.to_dict() for g in self.grade_receipts],
            "alloy_grades": self.grades_dict(),
            "grade_count": len(self.grade_receipts),
            "reproducible": True,
            "replay_hint": "POST /api/v1/smelting/trial with the same records and candidate_rule",
        }


@dataclass(frozen=True)
class ReceiptDecisionContext:
    """Lightweight, record-free context used to decide when/which receipt to issue."""

    now_ms: int = 0
    shift_change_at_ms: int | None = None
    early_window_ms: int = DEFAULT_EARLY_WINDOW_MS
    max_wait_ms: int = DEFAULT_MAX_WAIT_MS
    pending_since_ms: int | None = None
    pending_batches: int = 1
    pending_records: int = 0
    grade_count: int = 1
    complete: bool = True
    traceability_required: bool = False
    force_mode: str | None = None
    min_batch_records: int = DEFAULT_MIN_BATCH_RECORDS
    latency_budget_ms: float | None = None

    @classmethod
    def from_mapping(cls, payload: Mapping[str, Any] | None) -> "ReceiptDecisionContext":
        """Build a context from a wire/JSON mapping, ignoring unknown keys."""
        if not payload:
            return cls()
        known = {f.name for f in cls.__dataclass_fields__.values()}  # type: ignore[attr-defined]
        kwargs: dict[str, Any] = {}
        for key, value in payload.items():
            if key in known and value is not None:
                kwargs[key] = value
        return cls(**kwargs)

    def to_basis(self, **derived: Any) -> dict[str, Any]:
        """Return the structured decision basis (all JSON-compatible primitives)."""
        basis: dict[str, Any] = {
            "now_ms": self.now_ms,
            "shift_change_at_ms": self.shift_change_at_ms,
            "early_window_ms": self.early_window_ms,
            "max_wait_ms": self.max_wait_ms,
            "pending_since_ms": self.pending_since_ms,
            "pending_batches": self.pending_batches,
            "pending_records": self.pending_records,
            "grade_count": self.grade_count,
            "complete": self.complete,
            "traceability_required": self.traceability_required,
            "force_mode": self.force_mode,
            "min_batch_records": self.min_batch_records,
            "latency_budget_ms": self.latency_budget_ms,
        }
        basis.update(derived)
        return basis


@dataclass(frozen=True)
class ReceiptDecision:
    """The system's issuance decision together with its auditable basis."""

    decision: str
    mode: str
    reason_codes: tuple[str, ...]
    basis: dict[str, Any]
    policy_version: str = RECEIPT_POLICY_VERSION
    decided_at_ms: int = 0
    wait_deadline_ms: int | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize the decision for embedding in a submission receipt or audit."""
        return {
            "decision": self.decision,
            "mode": self.mode,
            "reason_codes": list(self.reason_codes),
            "basis": self.basis,
            "policy_version": self.policy_version,
            "decided_at_ms": self.decided_at_ms,
            "wait_deadline_ms": self.wait_deadline_ms,
            "rationale": _build_rationale(self),
        }


def _build_rationale(decision: ReceiptDecision) -> str:
    """Render a stable human-readable explanation from the machine-readable basis."""
    codes = ",".join(decision.reason_codes)
    basis = decision.basis
    if decision.decision == ReceiptDecisionStatus.DEFER.value:
        return (
            f"defer receipt issuance ({codes}); pending_records={basis.get('pending_records')}, "
            f"complete={basis.get('complete')}, wait_deadline_ms={decision.wait_deadline_ms}"
        )
    if decision.mode == ReceiptIssuanceMode.SPLIT.value:
        return (
            f"issue split per-grade receipts for deviation traceability ({codes}); "
            f"grade_count={basis.get('grade_count')}"
        )
    delta = basis.get("ms_to_shift")
    if delta is not None and delta <= basis.get("early_window_ms", DEFAULT_EARLY_WINDOW_MS):
        return (
            f"issue one merged receipt early near shift change ({codes}); "
            f"ms_to_shift={delta}, grade_count={basis.get('grade_count')}"
        )
    return f"issue merged receipt with isolated grade buckets ({codes})"


@dataclass(frozen=True)
class BatchObservation:
    """Lightweight observation of one reported micro-batch for shift planning."""

    commit_key: str
    arrived_at_ms: int
    record_count: int
    grade_count: int = 1
    grades: tuple[str, ...] = ()
    complete: bool = False
    shift_change_at_ms: int | None = None
    traceability_required: bool = False


@dataclass(frozen=True)
class PlannedReceipt:
    """One receipt the shift planner decides to emit from a coalesced observation group."""

    receipt_key: str
    mode: str
    commit_keys: tuple[str, ...]
    decision: ReceiptDecision

    def to_dict(self) -> dict[str, Any]:
        """Serialize a planned receipt."""
        return {
            "receipt_key": self.receipt_key,
            "mode": self.mode,
            "commit_keys": list(self.commit_keys),
            "decision": self.decision.to_dict(),
        }


@dataclass(frozen=True)
class GradeEquivalenceGrade:
    """Per-grade comparison between the interleaved mixed path and a separate full batch."""

    alloy_grade: str
    mixed_digest: str
    separate_digest: str
    digests_identical: bool
    mixed_active_count: int
    separate_active_count: int
    max_mean_delta: float
    max_grad_delta: float
    max_weight_delta: float

    def to_dict(self) -> dict[str, Any]:
        """Serialize one grade's equivalence comparison."""
        return {
            "alloy_grade": self.alloy_grade,
            "mixed_digest": self.mixed_digest,
            "separate_digest": self.separate_digest,
            "digests_identical": self.digests_identical,
            "mixed_active_count": self.mixed_active_count,
            "separate_active_count": self.separate_active_count,
            "max_mean_delta": self.max_mean_delta,
            "max_grad_delta": self.max_grad_delta,
            "max_weight_delta": self.max_weight_delta,
        }


@dataclass(frozen=True)
class GradeEquivalenceReport:
    """Mixed-interleaved vs per-grade-separate full-batch equivalence report."""

    passed: bool
    tolerance: float
    grades: tuple[str, ...]
    per_grade: tuple[GradeEquivalenceGrade, ...]
    purge_pad_excluded: bool
    purge_digest_identical: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize the equivalence report."""
        return {
            "passed": self.passed,
            "tolerance": self.tolerance,
            "grades": list(self.grades),
            "per_grade": [g.to_dict() for g in self.per_grade],
            "purge_pad_excluded": self.purge_pad_excluded,
            "purge_digest_identical": self.purge_digest_identical,
        }


@dataclass(frozen=True)
class GradeBenchReport:
    """Throughput and bounded-memory profile for the multi-grade receipt pipeline."""

    total_items: int
    batch_count: int
    grade_count: int
    elapsed_sec: float
    items_per_sec: float
    p95_batch_ms: float
    peak_mem_bytes: int
    bytes_per_item: float
    small_peak_bytes: int
    large_peak_bytes: int
    scaling_ratio: float
    linear_memory_ok: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize the grade benchmark report."""
        return {
            "total_items": self.total_items,
            "batch_count": self.batch_count,
            "grade_count": self.grade_count,
            "elapsed_sec": round(self.elapsed_sec, 6),
            "items_per_sec": round(self.items_per_sec, 2),
            "p95_batch_ms": round(self.p95_batch_ms, 4),
            "peak_mem_bytes": self.peak_mem_bytes,
            "bytes_per_item": round(self.bytes_per_item, 2),
            "small_peak_bytes": self.small_peak_bytes,
            "large_peak_bytes": self.large_peak_bytes,
            "scaling_ratio": round(self.scaling_ratio, 3),
            "linear_memory_ok": self.linear_memory_ok,
        }
