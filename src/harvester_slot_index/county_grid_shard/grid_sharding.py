"""Spatial county-grid sharding and no-resurrection tombstone compaction logic."""

from __future__ import annotations

from collections import defaultdict

from harvester_slot_index.header_width_index.contracts import HeaderWidthSegment, PostingEntry

from .contracts import (
    CompactionReport,
    ConfigHashMismatchError,
    GridShardSnapshot,
    TombstoneEntry,
    compute_grid_shard_id,
    haversine_km,
)


def partition_segment_into_shards(
    segment: HeaderWidthSegment,
    config_hash: str,
    tombstones: dict[str, TombstoneEntry],
    cell_deg: float = 0.25,
) -> GridShardSnapshot:
    """Partition an inverted width segment into county-grid shards, dropping tombstones."""
    grouped: dict[str, list[PostingEntry]] = defaultdict(list)
    suppressed = 0
    total = 0

    for pid in sorted(segment.postings):
        entry = segment.postings[pid]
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

    frozen_shards = {sid: tuple(entries) for sid, entries in sorted(grouped.items())}
    return GridShardSnapshot(
        epoch_id=segment.epoch_id,
        config_hash=config_hash,
        shards=frozen_shards,
        total_postings=total,
        suppressed_by_tombstone=suppressed,
    )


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
