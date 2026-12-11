"""Compatibility alias module for rule-snapshot-pinned trial calculation."""

from .alloy_grade_receipt import (  # noqa: F401
    TRIAL_SCHEMA_VERSION,
    AlloyGradeReceiptService,
    TrialCalculation,
    TrialCalculator,
    canonical_digest,
    coerce_rule,
)
from .alloy_grade_receipt.facade import AlloyGradeReceiptService as TrialService  # noqa: F401
