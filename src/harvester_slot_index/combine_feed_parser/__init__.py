"""M1: Cross-region combine harvester feed parsing and half-open window validation."""

from .contracts import (
    FeedRejectionRecord,
    HarvestSlotDelta,
    ParsedFeedBatch,
    SlotWindowError,
    intervals_overlap,
    normalize_iso_utc,
    parse_slot_window,
    slot_contains_timestamp,
)
from .service import CombineFeedParserService

__all__ = [
    "CombineFeedParserService",
    "FeedRejectionRecord",
    "HarvestSlotDelta",
    "ParsedFeedBatch",
    "SlotWindowError",
    "intervals_overlap",
    "normalize_iso_utc",
    "parse_slot_window",
    "slot_contains_timestamp",
]
