"""Phase-2 multi-alloy-grade receipt isolation, trial calculation, and issuance policy."""

from .dto import (
    RECEIPT_POLICY_VERSION,
    SCHEMA_VERSION,
    TRIAL_SCHEMA_VERSION,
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
from .facade import (
    AlloyGradeReceiptService,
    ReceiptIssuancePolicy,
    ShiftReceiptPlanner,
    canonical_digest,
    coerce_rule,
    generate_multi_grade_taps,
)

# Natural short-name aliases for the same public contracts.
GradeReceiptService = AlloyGradeReceiptService
ReceiptPolicy = ReceiptIssuancePolicy
ReceiptDecisionPolicy = ReceiptIssuancePolicy
TrialCalculator = AlloyGradeReceiptService

__all__ = [
    "AlloyGradeReceiptService",
    "BatchObservation",
    "GradeBenchReport",
    "GradeEquivalenceGrade",
    "GradeEquivalenceReport",
    "GradeReceipt",
    "GradeReceiptService",
    "PlannedReceipt",
    "RECEIPT_POLICY_VERSION",
    "ReceiptDecision",
    "ReceiptDecisionContext",
    "ReceiptIssuanceMode",
    "ReceiptDecisionStatus",
    "ReceiptIssuancePolicy",
    "ReceiptDecisionPolicy",
    "ReceiptPolicy",
    "SCHEMA_VERSION",
    "ShiftReceiptPlanner",
    "TRIAL_SCHEMA_VERSION",
    "TrialCalculation",
    "TrialCalculator",
    "canonical_digest",
    "coerce_rule",
    "generate_multi_grade_taps",
]
