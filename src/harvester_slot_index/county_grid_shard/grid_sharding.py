"""Spatial county-grid sharding and no-resurrection tombstone compaction logic."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from typing import Any

from harvester_slot_index.combine_feed_parser.contracts import (
    HarvestSlotDelta,
    intervals_overlap,
    parse_slot_window,
)
from harvester_slot_index.header_width_index.contracts import (
    HeaderWidthSegment,
    PostingEntry,
    classify_feed_tier,
    classify_width_band,
)

from .contracts import (
    CompactionReport,
    ConfigHashMismatchError,
    GridShardSnapshot,
    TombstoneEntry,
    compute_grid_shard_id,
    haversine_km,
)


def build_posting_entry(delta: HarvestSlotDelta) -> PostingEntry:
    """Build the deterministic inverted posting entry for one validated slot delta."""
    return PostingEntry(
        posting_id=f"{delta.machine_id}@{delta.window_start}",
        delta=delta,
        width_band=classify_width_band(delta.header_width_m),
        feed_tier=classify_feed_tier(delta.feed_rate_kg_s),
    )


def partition_entries_into_shards(
    epoch_id: str,
    entries: list[PostingEntry] | tuple[PostingEntry, ...],
    config_hash: str,
    tombstones: dict[str, TombstoneEntry],
    cell_deg: float = 0.25,
) -> GridShardSnapshot:
    """Group posting entries into county-grid shards, dropping tombstoned machines."""
    grouped: dict[str, list[PostingEntry]] = defaultdict(list)
    suppressed = 0
    total = 0

    for entry in sorted(entries, key=lambda e: e.posting_id):
        if entry.delta.machine_id in tombstones:
            suppressed += 1
            continue
        shard_id = compute_grid_shard_id(
            entry.delta.county_code,
            entry.delta.lat,
            entry.delta.lon,
            cell_deg=cell_deg,
        )
        grouped[shard_id].append(entry)
        total += 1

    frozen_shards = {sid: tuple(entries_in_shard) for sid, entries_in_shard in sorted(grouped.items())}
    return GridShardSnapshot(
        epoch_id=epoch_id,
        config_hash=config_hash,
        shards=frozen_shards,
        total_postings=total,
        suppressed_by_tombstone=suppressed,
    )


def partition_deltas_into_shards(
    epoch_id: str,
    deltas: list[HarvestSlotDelta] | tuple[HarvestSlotDelta, ...],
    config_hash: str,
    tombstones: dict[str, TombstoneEntry],
    cell_deg: float = 0.25,
) -> GridShardSnapshot:
    """Build posting entries from cumulative slot deltas and partition them."""
    entries = [build_posting_entry(delta) for delta in deltas]
    return partition_entries_into_shards(
        epoch_id=epoch_id,
        entries=entries,
        config_hash=config_hash,
        tombstones=tombstones,
        cell_deg=cell_deg,
    )


def partition_segment_into_shards(
    segment: HeaderWidthSegment,
    config_hash: str,
    tombstones: dict[str, TombstoneEntry],
    cell_deg: float = 0.25,
) -> GridShardSnapshot:
    """Partition an inverted width segment into county-grid shards, dropping tombstones."""
    return partition_entries_into_shards(
        epoch_id=segment.epoch_id,
        entries=list(segment.postings.values()),
        config_hash=config_hash,
        tombstones=tombstones,
        cell_deg=cell_deg,
    )


def compute_slot_fingerprint(snapshot: GridShardSnapshot) -> str:
    """Deterministic 16-hex content fingerprint of the effective shard postings.

    The fingerprint is computed over the post-tombstone shard contents in canonical
    order, so a recovered snapshot must reproduce the same fingerprint when its
    effective slot count and rows match the published version.
    """
    material: list[list[Any]] = []
    for shard_id, entries in sorted(snapshot.shards.items()):
        for entry in entries:
            delta = entry.delta
            material.append(
                [
                    shard_id,
                    delta.machine_id,
                    delta.window_start,
                    delta.window_end,
                    delta.seq_no,
                    delta.county_code,
                ]
            )
    encoded = json.dumps(material, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode(
        "utf-8"
    )
    return hashlib.sha256(encoded).hexdigest()[:16]


def recall_county_window_entries(
    snapshot: GridShardSnapshot,
    expected_config_hash: str | None,
    county_code: str,
    window_start: str,
    window_end: str,
    tombstones: dict[str, TombstoneEntry],
    match_mode: str = "overlap",
) -> list[tuple[str, PostingEntry]]:
    """Recall effective slots by county code and half-open time-window overlap.

    This is the release-time recall path: the county code is the partition key and the
    requested period is matched against each stored ``[start, end)`` shift. ``overlap``
    uses interval intersection; ``contains`` requires the stored shift to fully cover the
    requested window.
    """
    if expected_config_hash is not None and snapshot.config_hash != expected_config_hash:
        raise ConfigHashMismatchError(
            f"Shard config_hash mismatch: snapshot={snapshot.config_hash}, expected={expected_config_hash}"
        )
    if not county_code:
        raise ValueError("county_code is required for county+window recall")
    req_start, req_end = parse_slot_window(window_start, window_end)

    hits: list[tuple[str, PostingEntry]] = []
    for shard_id, entries in snapshot.shards.items():
        shard_county = shard_id.split(":", 1)[0]
        if shard_county != county_code:
            continue
        for entry in entries:
            delta = entry.delta
            if delta.machine_id in tombstones:
                continue
            slot_start, slot_end = parse_slot_window(delta.window_start, delta.window_end)
            if match_mode == "overlap":
                matched = intervals_overlap(slot_start, slot_end, req_start, req_end)
            elif match_mode == "contains":
                matched = slot_start <= req_start and req_end <= slot_end
            else:
                raise ValueError(f"Unsupported window match mode: {match_mode}")
            if matched:
                hits.append((shard_id, entry))
    hits.sort(key=lambda row: (row[1].delta.machine_id, row[1].delta.window_start, row[1].delta.window_end))
    return hits


def compact_snapshot_tombstones(
    snapshot: GridShardSnapshot,
    tombstones: dict[str, TombstoneEntry],
) -> tuple[GridShardSnapshot, CompactionReport]:
    """Remove all postings belonging to tombstoned machines from every grid shard."""
    new_shards: dict[str, tuple[PostingEntry, ...]] = {}
    shards_touched = 0
    removed = 0
    remaining = 0

    for shard_id, entries in snapshot.shards.items():
        kept = [e for e in entries if e.delta.machine_id not in tombstones]
        delta_removed = len(entries) - len(kept)
        if delta_removed > 0:
            shards_touched += 1
            removed += delta_removed
        if kept:
            new_shards[shard_id] = tuple(kept)
            remaining += len(kept)

    updated = GridShardSnapshot(
        epoch_id=snapshot.epoch_id,
        config_hash=snapshot.config_hash,
        shards=new_shards,
        total_postings=remaining,
        suppressed_by_tombstone=snapshot.suppressed_by_tombstone + removed,
    )
    report = CompactionReport(
        epoch_id=snapshot.epoch_id,
        config_hash=snapshot.config_hash,
        shards_touched=shards_touched,
        postings_removed=removed,
        postings_remaining=remaining,
        active_tombstones=tuple(sorted(tombstones)),
    )
    return updated, report


def filter_nearby_shard_entries(
    snapshot: GridShardSnapshot,
    expected_config_hash: str | None,
    county_code: str | None,
    lat: float,
    lon: float,
    max_radius_km: float,
    tombstones: dict[str, TombstoneEntry],
) -> list[tuple[str, PostingEntry, float]]:
    """Query shards with strict config_hash check and tombstone exclusion."""
    if expected_config_hash is not None and snapshot.config_hash != expected_config_hash:
        raise ConfigHashMismatchError(
            f"Shard config_hash mismatch: snapshot={snapshot.config_hash}, expected={expected_config_hash}"
        )
    hits: list[tuple[str, PostingEntry, float]] = []
    for shard_id, entries in snapshot.shards.items():
        shard_county = shard_id.split(":", 1)[0]
        if county_code and shard_county != county_code:
            continue
        for entry in entries:
            if entry.delta.machine_id in tombstones:
                continue
            dist = haversine_km(lat, lon, entry.delta.lat, entry.delta.lon)
            if dist <= max_radius_km:
                hits.append((shard_id, entry, round(dist, 4)))
    hits.sort(key=lambda row: (row[2], row[1].delta.machine_id, row[1].delta.window_start))
    return hits
