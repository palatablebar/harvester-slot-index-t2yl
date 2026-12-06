"""M2: Inverted postings for header width, feed capacity, drive type, and rule arbitration."""

from .contracts import (
    HeaderWidthSegment,
    PostingEntry,
    RuleConflictAudit,
    RuleEvaluationResult,
    WidthBandRule,
    WidthQuerySpec,
)
from .service import HeaderWidthIndexService

__all__ = [
    "HeaderWidthIndexService",
    "HeaderWidthSegment",
    "PostingEntry",
    "RuleConflictAudit",
    "RuleEvaluationResult",
    "WidthBandRule",
    "WidthQuerySpec",
]
