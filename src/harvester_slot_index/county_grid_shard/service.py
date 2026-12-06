"""Service facade for county grid sharding, tombstone compaction, and epoch config sync."""

from __future__ import annotations

from typing import Any

from harvester_slot_index.header_width_index.contracts import HeaderWidthSegment, PostingEntry

from .contracts import (
    CompactionReport,
    ConfigHashMismatchError,
    GridShardSnapshot,
    TombstoneEntry,
    compute_grid_shard_id,
)
from .grid_sharding import (
    compact_snapshot_tombstones,
    filter_nearby_shard_entries,
    partition_segment_into_shards,
)


class CountyGridShardService:
    """Manages spatial county-grid shards, tombstones, and bound active epoch config_hash."""

    def __init__(self, cell_deg: float = 0.25, initial_config_hash: str = "bootstrap-000000") -> None:
        self._cell_deg = cell_deg
        self._active_epoch = "epoch-bootstrap-0"
        self._active_config_hash = initial_config_hash
        self._circuit_open = False
        self._tombstones: dict[str, TombstoneEntry] = {}
        self._snapshots_by_epoch: dict[str, GridShardSnapshot] = {
            self._active_epoch: GridShardSnapshot(
                epoch_id=self._active_epoch,
                config_hash=initial_config_hash,
                shards={},
                total_postings=0,
            )
        }

    @property
    def active_epoch(self) -> str:
        return self._active_epoch

    @property
    def active_config_hash(self) -> str:
        return self._active_config_hash

    @property
    def circuit_open(self) -> bool:
        return self._circuit_open

    def stage_segment(self, segment: HeaderWidthSegment, config_hash: str) -> GridShardSnapshot:
        """Build and stage a county-grid snapshot for a candidate epoch prior to pointer swap."""
        snapshot = partition_segment_into_shards(
            segment=segment,
            config_hash=config_hash,
            tombstones=self._tombstones,
            cell_deg=self._cell_deg,
        )
        self._snapshots_by_epoch[segment.epoch_id] = snapshot
        return snapshot

    def activate_epoch(self, epoch_id: str, config_hash: str, circuit_open: bool = False) -> str:
        """Bind active epoch pointer and config_hash (called by harvest_epoch_swap, )."""
        if epoch_id not in self._snapshots_by_epoch:
            self._snapshots_by_epoch[epoch_id] = GridShardSnapshot(
                epoch_id=epoch_id,
                config_hash=config_hash,
                shards={},
                total_postings=0,
            )
        else:
            existing = self._snapshots_by_epoch[epoch_id]
            if existing.config_hash != config_hash:
                self._snapshots_by_epoch[epoch_id] = GridShardSnapshot(
                    epoch_id=existing.epoch_id,
                    config_hash=config_hash,
                    shards=existing.shards,
                    total_postings=existing.total_postings,
                    suppressed_by_tombstone=existing.suppressed_by_tombstone,
                )
        self._active_epoch = epoch_id
        self._active_config_hash = config_hash
        self._circuit_open = circuit_open
        # Enforce tombstone compaction on newly activated epoch (no resurrection)
        self.compact_active_shards()
        return self._active_config_hash

    def add_tombstone(
        self,
        machine_id: str,
        fault_code: str,
        reason: str,
        reverted_epoch: str,
        permanent: bool = True,
        created_at: str = "",
    ) -> CompactionReport:
        """Register a machine tombstone and immediately compact active shards."""
        existing = self._tombstones.get(machine_id)
        keep_permanent = permanent or (existing.permanent if existing else False)
        self._tombstones[machine_id] = TombstoneEntry(
            machine_id=machine_id,
            fault_code=fault_code,
            reason=reason,
            reverted_epoch=reverted_epoch,
            permanent=keep_permanent,
            created_at=created_at,
        )
        return self.compact_active_shards()

    def sync_tombstones(self, tombstones_map: dict[str, dict[str, Any]]) -> CompactionReport:
        """Load persisted tombstones from WAL DB and compact active shards."""
        for machine_id, info in tombstones_map.items():
            self._tombstones[machine_id] = TombstoneEntry(
                machine_id=machine_id,
                fault_code=str(info["fault_code"]),
                reason=str(info["reason"]),
                reverted_epoch=str(info["reverted_epoch"]),
                permanent=bool(info.get("permanent", True)),
                created_at=str(info.get("created_at", "")),
            )
        return self.compact_active_shards()

    def compact_active_shards(self) -> CompactionReport:
        snap = self.get_active_snapshot()
        compacted, report = compact_snapshot_tombstones(snap, self._tombstones)
        self._snapshots_by_epoch[self._active_epoch] = compacted
        return report

    def get_active_snapshot(self) -> GridShardSnapshot:
        return self._snapshots_by_epoch[self._active_epoch]

    def is_tombstoned(self, machine_id: str) -> bool:
        return machine_id in self._tombstones

    def query_candidates(
        self,
        lat: float,
        lon: float,
        county_code: str | None = None,
        max_radius_km: float = 180.0,
        expected_config_hash: str | None = None,
    ) -> list[tuple[str, PostingEntry, float]]:
        """Query nearby county-grid shards while enforcing config_hash consistency."""
        snap = self.get_active_snapshot()
        check_hash = expected_config_hash if expected_config_hash is not None else self._active_config_hash
        if snap.config_hash != check_hash:
            raise ConfigHashMismatchError(
                f"Active shard config_hash={snap.config_hash} does not match expected={check_hash}"
            )
        return filter_nearby_shard_entries(
            snapshot=snap,
            expected_config_hash=check_hash,
            county_code=county_code,
            lat=lat,
            lon=lon,
            max_radius_km=max_radius_km,
            tombstones=self._tombstones,
        )

    def shard_id_for(self, county_code: str, lat: float, lon: float) -> str:
        return compute_grid_shard_id(county_code, lat, lon, cell_deg=self._cell_deg)

    def export_shard_rows(self, epoch_id: str | None = None) -> list[dict[str, Any]]:
        target_epoch = epoch_id or self._active_epoch
        snap = self._snapshots_by_epoch.get(target_epoch)
        if snap is None:
            return []
        rows: list[dict[str, Any]] = []
        for shard_id, entries in snap.shards.items():
            for entry in entries:
                rows.append(
                    {
                        "shard_id": shard_id,
                        "machine_id": entry.delta.machine_id,
                        "window_start": entry.delta.window_start,
                        "window_end": entry.delta.window_end,
                        "width_band": entry.width_band,
                        "feed_tier": entry.feed_tier,
                        "delta": entry.delta.to_dict(),
                    }
                )
        return rows
