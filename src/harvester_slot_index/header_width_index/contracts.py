"""Contracts for header-width inverted postings and explicit priority rule arbitration."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from harvester_slot_index.combine_feed_parser.contracts import HarvestSlotDelta


def classify_width_band(header_width_m: float) -> str:
    """Map header width in meters to an agronomic band token."""
    if header_width_m < 3.0:
        return "narrow_lt_3m"
    if header_width_m < 5.0:
        return "mid_3_5m"
    if header_width_m <= 7.0:
        return "wide_5_7m"
    return "ultra_gt_7m"


def classify_feed_tier(feed_rate_kg_s: float) -> str:
    """Map threshing feed capacity (kg/s) to a deterministic inverted tier."""
    if feed_rate_kg_s < 7.5:
        return "light_lt_7_5kgs"
    if feed_rate_kg_s <= 11.0:
        return "medium_7_5_11kgs"
    return "heavy_gt_11kgs"


@dataclass(frozen=True)
class PostingEntry:
    """Indexed slot posting keyed by (machine_id, window_start)."""

    posting_id: str
    delta: HarvestSlotDelta
    width_band: str
    feed_tier: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "posting_id": self.posting_id,
            "width_band": self.width_band,
            "feed_tier": self.feed_tier,
            "delta": self.delta.to_dict(),
        }


@dataclass(frozen=True)
class WidthBandRule:
    """Explicitly prioritized rule governing drive type, width caps, and scoring boosts."""

    rule_id: str
    priority: int
    action: str
    crop: str | None = None
    county_codes: tuple[str, ...] = field(default_factory=tuple)
    required_drive: str | None = None
    min_header_width_m: float | None = None
    max_header_width_m: float | None = None
    boost_multiplier: float = 1.0
    reason: str = ""

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "WidthBandRule":
        return cls(
            rule_id=str(raw["rule_id"]),
            priority=int(raw["priority"]),
            action=str(raw["action"]),
            crop=str(raw["crop"]).lower() if raw.get("crop") else None,
            county_codes=tuple(str(c) for c in raw.get("county_codes", ())),
            required_drive=str(raw["required_drive"]).lower() if raw.get("required_drive") else None,
            min_header_width_m=float(raw["min_header_width_m"]) if raw.get("min_header_width_m") is not None else None,
            max_header_width_m=float(raw["max_header_width_m"]) if raw.get("max_header_width_m") is not None else None,
            boost_multiplier=float(raw.get("boost_multiplier", 1.0)),
            reason=str(raw.get("reason", "")),
        )


@dataclass(frozen=True)
class RuleConflictAudit:
    """Records a lower-priority rule overridden by a higher-priority rule."""

    winning_rule_id: str
    winning_priority: int
    overridden_rule_id: str
    overridden_priority: int
    conflict_field: str
    detail: str


@dataclass(frozen=True)
class RuleEvaluationResult:
    """Resolved agronomic constraints and boost factor for a posting under query context."""

    eligible: bool
    effective_boost: float
    applied_rule_ids: tuple[str, ...]
    rejection_reason: str | None
    conflicts: tuple[RuleConflictAudit, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class WidthQuerySpec:
    """Filter specification for querying header-width inverted postings."""

    crop: str
    county_code: str | None = None
    preferred_drive: str | None = None
    min_width_m: float | None = None
    max_width_m: float | None = None
    min_feed_rate_kg_s: float | None = None


@dataclass(frozen=True)
class HeaderWidthSegment:
    """Immutable inverted segment built from validated harvester slot deltas."""

    epoch_id: str
    postings: dict[str, PostingEntry]
    by_width_band: dict[str, frozenset[str]]
    by_feed_tier: dict[str, frozenset[str]]
    by_drive_type: dict[str, frozenset[str]]
    by_crop: dict[str, frozenset[str]]
    by_county: dict[str, frozenset[str]]
