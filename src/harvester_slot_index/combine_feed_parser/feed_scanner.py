"""Scanner and validator for raw cross-region combine harvester feed payloads."""

from __future__ import annotations

import math
from typing import Any

from .contracts import (
    FeedRejectionRecord,
    HarvestSlotDelta,
    ParsedFeedBatch,
    SlotWindowError,
    intervals_overlap,
    parse_slot_window,
)

DEFAULT_GEO_BOUNDS = {
    "min_lat": 18.0,
    "max_lat": 54.0,
    "min_lon": 73.0,
    "max_lon": 136.0,
}
DEFAULT_CROPS = frozenset({"wheat", "corn", "rice", "rapeseed", "soybean"})
DEFAULT_DRIVES = frozenset({"crawler", "wheeled"})


def _parse_finite_float(value: Any, field_name: str, min_val: float, max_val: float) -> float:
    if isinstance(value, bool) or value is None:
        raise ValueError(f"{field_name} missing or invalid type")
    num = float(value)
    if not math.isfinite(num):
        raise ValueError(f"{field_name} must be finite")
    if num < min_val or num > max_val:
        raise ValueError(f"{field_name}={num} out of bounds [{min_val}, {max_val}]")
    return num


def validate_single_event(
    raw: dict[str, Any],
    geo_bounds: dict[str, float] | None = None,
    allowed_crops: frozenset[str] = DEFAULT_CROPS,
    allowed_drives: frozenset[str] = DEFAULT_DRIVES,
) -> HarvestSlotDelta:
    """Validate and normalize one raw delta event into a HarvestSlotDelta."""
    if not isinstance(raw, dict):
        raise ValueError("Event payload must be a JSON object")
    bounds = geo_bounds or DEFAULT_GEO_BOUNDS
    machine_id = str(raw.get("machine_id", "")).strip()
    if not machine_id:
        raise ValueError("machine_id must be non-empty")

    county_code = str(raw.get("county_code") or raw.get("home_county") or "").strip()
    if not county_code or not county_code.isdigit() or len(county_code) != 6:
        raise ValueError(f"county_code must be a 6-digit division code, got {county_code!r}")

    drive_type = str(raw.get("drive_type", "")).strip().lower()
    if drive_type not in allowed_drives:
        raise ValueError(f"Unsupported drive_type={drive_type!r}")

    raw_crops = raw.get("crops")
    if not isinstance(raw_crops, (list, tuple)) or not raw_crops:
        raise ValueError("crops must be a non-empty list")
    normalized_crops = tuple(sorted({str(c).strip().lower() for c in raw_crops if str(c).strip()}))
    if not normalized_crops or any(c not in allowed_crops for c in normalized_crops):
        raise ValueError(f"Unsupported crop set: {normalized_crops}")

    header_width_m = _parse_finite_float(raw.get("header_width_m"), "header_width_m", 0.8, 15.0)
    feed_rate_kg_s = _parse_finite_float(raw.get("feed_rate_kg_s"), "feed_rate_kg_s", 1.0, 35.0)
    lat = _parse_finite_float(raw.get("lat"), "lat", bounds["min_lat"], bounds["max_lat"])
    lon = _parse_finite_float(raw.get("lon"), "lon", bounds["min_lon"], bounds["max_lon"])
    reliability = _parse_finite_float(raw.get("reliability_score", 0.9), "reliability_score", 0.0, 1.0)

    seq_raw = raw.get("seq_no", 0)
    if isinstance(seq_raw, bool) or not isinstance(seq_raw, int) or seq_raw < 0:
        raise ValueError("seq_no must be a non-negative integer")

    start_dt, end_dt = parse_slot_window(
        str(raw.get("window_start", "")),
        str(raw.get("window_end", "")),
    )

    return HarvestSlotDelta(
        machine_id=machine_id,
        model=str(raw.get("model", "Unknown-Combine")).strip() or "Unknown-Combine",
        operator_team=str(raw.get("operator_team", "CrossRegion-Unit")).strip() or "CrossRegion-Unit",
        drive_type=drive_type,
        header_width_m=round(header_width_m, 3),
        feed_rate_kg_s=round(feed_rate_kg_s, 3),
        crops=normalized_crops,
        county_code=county_code,
        lat=round(lat, 6),
        lon=round(lon, 6),
        reliability_score=round(reliability, 4),
        seq_no=seq_raw,
        window_start=start_dt.isoformat(),
        window_end=end_dt.isoformat(),
    )


def scan_feed_events(
    epoch_id: str,
    raw_events: list[dict[str, Any]],
    geo_bounds: dict[str, float] | None = None,
    allowed_crops: frozenset[str] = DEFAULT_CROPS,
    allowed_drives: frozenset[str] = DEFAULT_DRIVES,
) -> ParsedFeedBatch:
    """Validate, deduplicate, and check intra-machine half-open window overlaps."""
    rejected: list[FeedRejectionRecord] = []
    dedup_map: dict[tuple[str, str, str], tuple[int, HarvestSlotDelta]] = {}
    dedup_drops = 0

    for idx, item in enumerate(raw_events):
        machine_hint = str(item.get("machine_id", "<unknown>")) if isinstance(item, dict) else "<invalid>"
        try:
            delta = validate_single_event(
                item,
                geo_bounds=geo_bounds,
                allowed_crops=allowed_crops,
                allowed_drives=allowed_drives,
            )
        except SlotWindowError as exc:
            rejected.append(FeedRejectionRecord(idx, machine_hint, exc.code, str(exc)))
            continue
        except (ValueError, TypeError) as exc:
            rejected.append(FeedRejectionRecord(idx, machine_hint, "ERR_INVALID_DELTA_FIELD", str(exc)))
            continue

        key = (delta.machine_id, delta.window_start, delta.window_end)
        existing = dedup_map.get(key)
        if existing is None:
            dedup_map[key] = (idx, delta)
        else:
            dedup_drops += 1
            if delta.seq_no >= existing[1].seq_no:
                dedup_map[key] = (idx, delta)

    # Sort deterministically by (machine_id, window_start, seq_no) and reject overlapping intervals
    ordered = sorted(dedup_map.values(), key=lambda pair: (pair[1].machine_id, pair[1].window_start, -pair[1].seq_no))
    accepted_by_machine: dict[str, list[tuple[Any, Any, HarvestSlotDelta]]] = {}
    accepted_final: list[HarvestSlotDelta] = []

    for orig_idx, delta in ordered:
        start_dt, end_dt = parse_slot_window(delta.window_start, delta.window_end)
        machine_windows = accepted_by_machine.setdefault(delta.machine_id, [])
        conflict = next(
            (w for w in machine_windows if intervals_overlap(start_dt, end_dt, w[0], w[1])),
            None,
        )
        if conflict is not None:
            rejected.append(
                FeedRejectionRecord(
                    orig_idx,
                    delta.machine_id,
                    "ERR_OVERLAPPING_SLOT_WINDOW",
                    f"Slot [{delta.window_start}, {delta.window_end}) overlaps with "
                    f"[{conflict[2].window_start}, {conflict[2].window_end})",
                )
            )
            continue
        machine_windows.append((start_dt, end_dt, delta))
        accepted_final.append(delta)

    return ParsedFeedBatch(
        epoch_id=epoch_id,
        accepted=tuple(accepted_final),
        rejected=tuple(rejected),
        deduplicated_count=dedup_drops,
    )
