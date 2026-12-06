"""Service facade for cross-region harvester slot feed ingestion."""

from __future__ import annotations

from typing import Any

from .contracts import (
    HarvestSlotDelta,
    ParsedFeedBatch,
    intervals_overlap,
    normalize_iso_utc,
    parse_slot_window,
    slot_contains_timestamp,
)
from .feed_scanner import DEFAULT_CROPS, DEFAULT_DRIVES, DEFAULT_GEO_BOUNDS, scan_feed_events


class CombineFeedParserService:
    """Parses raw cross-region combine slot deltas and enforces half-open window invariants."""

    def __init__(self, defaults_config: dict[str, Any] | None = None) -> None:
        cfg = defaults_config or {}
        self._geo_bounds = dict(cfg.get("geo_bounds") or DEFAULT_GEO_BOUNDS)
        crops = cfg.get("supported_crops")
        drives = cfg.get("supported_drives")
        self._allowed_crops = frozenset(crops) if crops else DEFAULT_CROPS
        self._allowed_drives = frozenset(drives) if drives else DEFAULT_DRIVES

    def ingest_feed(self, payload: dict[str, Any]) -> ParsedFeedBatch:
        """Ingest a feed payload containing epoch_id and fleet/deltas records."""
        epoch_id = str(payload.get("epoch_id", "")).strip()
        if not epoch_id:
            raise ValueError("Feed payload requires non-empty epoch_id")
        raw_events = payload.get("deltas")
        if raw_events is None:
            raw_events = payload.get("fleet")
        if not isinstance(raw_events, list):
            raise ValueError("Feed payload must provide a list under 'deltas' or 'fleet'")
        return scan_feed_events(
            epoch_id=epoch_id,
            raw_events=raw_events,
            geo_bounds=self._geo_bounds,
            allowed_crops=self._allowed_crops,
            allowed_drives=self._allowed_drives,
        )

    def window_matches_request(
        self,
        slot: HarvestSlotDelta,
        req_start: str,
        req_end: str,
        mode: str = "contains",
    ) -> bool:
        """Check whether a slot half-open window [s, e) satisfies a requested harvest window."""
        req_s_dt, req_e_dt = parse_slot_window(req_start, req_end)
        slot_s_dt, slot_e_dt = parse_slot_window(slot.window_start, slot.window_end)
        if mode == "contains":
            return slot_s_dt <= req_s_dt and req_e_dt <= slot_e_dt
        if mode == "overlap":
            return intervals_overlap(slot_s_dt, slot_e_dt, req_s_dt, req_e_dt)
        raise ValueError(f"Unsupported window match mode: {mode}")

    def is_active_at(self, slot: HarvestSlotDelta, probe_ts: str) -> bool:
        """Return True iff probe_ts falls in [slot.window_start, slot.window_end)."""
        slot_s_dt, slot_e_dt = parse_slot_window(slot.window_start, slot.window_end)
        probe_dt = normalize_iso_utc(probe_ts)
        return slot_contains_timestamp(slot_s_dt, slot_e_dt, probe_dt)
