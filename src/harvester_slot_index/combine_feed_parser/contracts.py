"""Contracts and half-open interval primitives for harvester slot feeds."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


class SlotWindowError(ValueError):
    """Raised when a half-open harvest work window [start, end) is invalid."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def normalize_iso_utc(raw_ts: str) -> datetime:
    """Parse an ISO-8601 timestamp and normalize naive values to UTC."""
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        raise SlotWindowError("ERR_MALFORMED_TIMESTAMP", "Timestamp must be a non-empty ISO-8601 string")
    text = raw_ts.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise SlotWindowError("ERR_MALFORMED_TIMESTAMP", f"Invalid ISO timestamp: {raw_ts}") from exc
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def parse_slot_window(start_raw: str, end_raw: str) -> tuple[datetime, datetime]:
    """Validate and parse a strict half-open interval [start, end)."""
    start_dt = normalize_iso_utc(start_raw)
    end_dt = normalize_iso_utc(end_raw)
    if start_dt >= end_dt:
        raise SlotWindowError(
            "ERR_INVALID_HALF_OPEN_WINDOW",
            f"Half-open slot requires start < end, got [{start_dt.isoformat()}, {end_dt.isoformat()})",
        )
    return start_dt, end_dt


def intervals_overlap(
    a_start: datetime,
    a_end: datetime,
    b_start: datetime,
    b_end: datetime,
) -> bool:
    """Return True iff two half-open intervals [a_start, a_end) and [b_start, b_end) overlap."""
    return a_start < b_end and b_start < a_end


def slot_contains_timestamp(start_dt: datetime, end_dt: datetime, probe_dt: datetime) -> bool:
    """Check half-open membership start_dt <= probe_dt < end_dt (end_dt is exclusive)."""
    return start_dt <= probe_dt < end_dt


@dataclass(frozen=True)
class HarvestSlotDelta:
    """Normalized, validated cross-region combine harvester slot delta."""

    machine_id: str
    model: str
    operator_team: str
    drive_type: str
    header_width_m: float
    feed_rate_kg_s: float
    crops: tuple[str, ...]
    county_code: str
    lat: float
    lon: float
    reliability_score: float
    seq_no: int
    window_start: str
    window_end: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "machine_id": self.machine_id,
            "model": self.model,
            "operator_team": self.operator_team,
            "drive_type": self.drive_type,
            "header_width_m": self.header_width_m,
            "feed_rate_kg_s": self.feed_rate_kg_s,
            "crops": list(self.crops),
            "county_code": self.county_code,
            "lat": self.lat,
            "lon": self.lon,
            "reliability_score": self.reliability_score,
            "seq_no": self.seq_no,
            "window_start": self.window_start,
            "window_end": self.window_end,
        }


@dataclass(frozen=True)
class FeedRejectionRecord:
    """Audit record for a rejected or corrupted harvester slot event."""

    index: int
    machine_id: str
    error_code: str
    reason: str


@dataclass(frozen=True)
class ParsedFeedBatch:
    """Result of scanning and validating a raw harvester delta feed."""

    epoch_id: str
    accepted: tuple[HarvestSlotDelta, ...]
    rejected: tuple[FeedRejectionRecord, ...] = field(default_factory=tuple)
    deduplicated_count: int = 0
