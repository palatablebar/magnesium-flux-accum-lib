"""Compatibility alias module for the phase-2 grade receipt capability.

The canonical implementation lives in :mod:`magnesium_flux_accum.alloy_grade_receipt`;
this module re-exports its public contract for callers using the shorter name.
"""

from .alloy_grade_receipt import *  # noqa: F401,F403
from .alloy_grade_receipt import (  # noqa: F401
    AlloyGradeReceiptService,
    BatchObservation,
    GradeBenchReport,
    GradeEquivalenceGrade,
    GradeEquivalenceReport,
    GradeReceipt,
    GradeReceiptService,
    PlannedReceipt,
    ReceiptDecision,
    ReceiptDecisionContext,
    ReceiptIssuanceMode,
    ReceiptDecisionStatus,
    ReceiptIssuancePolicy,
    ReceiptPolicy,
    ShiftReceiptPlanner,
    TrialCalculation,
    TrialCalculator,
    canonical_digest,
    coerce_rule,
    generate_multi_grade_taps,
)
