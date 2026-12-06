"""Service facade for county grid sharding, tombstone compaction, and epoch config sync."""

from __future__ import annotations

from typing import Any

from harvester_slot_index.combine_feed_parser.contracts import HarvestSlotDelta
from harvester_slot_index.header_width_index.contracts import HeaderWidthSegment, PostingEntry

from .contracts import (
    CompactionReport,
    ConfigHashMismatchError,
    GridShardSnapshot,
    SlotMergeReport,
    TombstoneEntry,
    compute_grid_shard_id,
    slot_identity_key,
)
from .grid_sharding import (
    build_posting_entry,
    compact_snapshot_tombstones,
    compute_slot_fingerprint,
    filter_nearby_shard_entries,
    partition_deltas_into_shards,
    partition_entries_into_shards,
    partition_segment_into_shards,
    recall_county_window_entries,
)
from .slot_merge import CanonicalSlot, plan_batch_merge


class CountyGridShardService:
    """Manages spatial county-grid shards, tombstones, cumulative slot merge, and epoch binding."""

    def __init__(
        self,
        cell_deg: float = 0.25,
        initial_config_hash: str = "bootstrap-000000",
        slot_repository: Any | None = None,
    ) -> None:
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
        # Optional durable canonical-slot repository (HarvestWalDB).  When absent the
        # service keeps an in-memory canonical map for standalone unit usage.
        self._slot_repository = slot_repository
        self._canonical_slots: dict[tuple[str, str, str], CanonicalSlot] = {}
        self._last_recovery: dict[str, Any] = {}

    @property
    def active_epoch(self) -> str:
        return self._active_epoch

    @property
    def active_config_hash(self) -> str:
        return self._active_config_hash

    @property
    def circuit_open(self) -> bool:
        return self._circuit_open

    @property
    def effective_slot_count(self) -> int:
        """Live posting count of the active snapshot after tombstone exclusion."""
        return self.get_active_snapshot().total_postings

    @property
    def county_shard_count(self) -> int:
        return len(self.get_active_snapshot().shards)

    @property
    def active_slot_fingerprint(self) -> str:
        """Deterministic content fingerprint of the active effective shards."""
        return compute_slot_fingerprint(self.get_active_snapshot())

    @property
    def version_fingerprint(self) -> str:
        """Alias for the active shard content version fingerprint."""
        return self.active_slot_fingerprint

    @property
    def recovery_report(self) -> dict[str, Any]:
        return dict(self._last_recovery)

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
            restored = self._snapshot_from_persisted_epoch(epoch_id, config_hash)
            if restored is not None:
                self._snapshots_by_epoch[epoch_id] = restored
            else:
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

    def _snapshot_from_persisted_epoch(
        self, epoch_id: str, config_hash: str
    ) -> GridShardSnapshot | None:
        """Reconstruct a historical epoch snapshot from persisted per-epoch shard rows."""
        loader = getattr(self._slot_repository, "load_shard_rows", None)
        if not callable(loader):
            return None
        try:
            rows = loader(epoch_id)
        except Exception:
            return None
        if not rows:
            return None
        entries: list[PostingEntry] = []
        for row in rows:
            delta_payload = row.get("delta") if isinstance(row, dict) else None
            if not delta_payload:
                continue
            try:
                delta = _delta_from_payload(delta_payload)
            except (KeyError, TypeError, ValueError):
                continue
            entries.append(build_posting_entry(delta))
        if not entries:
            return None
        return partition_entries_into_shards(
            epoch_id=epoch_id,
            entries=entries,
            config_hash=config_hash,
            tombstones=self._tombstones,
            cell_deg=self._cell_deg,
        )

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

    # ------------------------------------------------------------------
    # Cumulative county schedule merge + restart recovery
    # ------------------------------------------------------------------

    def _load_canonical(self) -> dict[tuple[str, str, str], CanonicalSlot]:
        """Load the cumulative canonical schedule from the durable repo or memory."""
        if self._slot_repository is not None:
            rows = self._slot_repository.list_county_slots()
            canonical: dict[tuple[str, str, str], CanonicalSlot] = {}
            for row in rows:
                delta = _delta_from_payload(row.get("payload") or {}, row)
                canonical[slot_identity_key(delta)] = CanonicalSlot(
                    delta=delta, epoch_id=str(row.get("epoch_id", ""))
                )
            return canonical
        return dict(self._canonical_slots)

    def _persist_merge(self, deltas: tuple[HarvestSlotDelta, ...], epoch_id: str) -> None:
        rows: list[dict[str, Any]] = []
        for delta in deltas:
            rows.append(
                {
                    "machine_id": delta.machine_id,
                    "window_start": delta.window_start,
                    "window_end": delta.window_end,
                    "county_code": delta.county_code,
                    "shard_id": self.shard_id_for(delta.county_code, delta.lat, delta.lon),
                    "seq_no": delta.seq_no,
                    "epoch_id": epoch_id,
                    "payload": delta.to_dict(),
                }
            )
        if self._slot_repository is not None:
            self._slot_repository.upsert_county_slots(rows)
            # Refresh the in-memory mirror from the durable source after commit.
            self._canonical_slots = self._load_canonical()
        else:
            for delta in deltas:
                self._canonical_slots[slot_identity_key(delta)] = CanonicalSlot(
                    delta=delta, epoch_id=epoch_id
                )

    def merge_feed_slots(
        self,
        deltas: tuple[HarvestSlotDelta, ...] | list[HarvestSlotDelta],
        epoch_id: str,
        config_hash: str,
    ) -> SlotMergeReport:
        """Merge one parsed batch into the cumulative county schedule and stage its snapshot.

        Unreported healthy machines keep their stored shifts.  Cross-batch same-machine
        overlaps and stale seq writebacks are isolated as merge rejections; accepted and
        previously stored slots remain available.  The rebuilt cumulative snapshot is
        staged under ``epoch_id`` for the normal WAL pointer-swap broadcast.
        """
        canonical = self._load_canonical()
        plan = plan_batch_merge(canonical, tuple(deltas))

        if plan.persist:
            self._persist_merge(plan.persist, epoch_id)

        full_canonical = self._load_canonical()
        all_deltas = [slot.delta for slot in full_canonical.values()]
        snapshot = partition_deltas_into_shards(
            epoch_id=epoch_id,
            deltas=all_deltas,
            config_hash=config_hash,
            tombstones=self._tombstones,
            cell_deg=self._cell_deg,
        )
        fingerprint = compute_slot_fingerprint(snapshot)
        self._snapshots_by_epoch[epoch_id] = snapshot

        return SlotMergeReport(
            epoch_id=epoch_id,
            config_hash=config_hash,
            applied=plan.applied,
            replayed=plan.replayed,
            rejected=plan.rejected,
            snapshot=snapshot,
            fingerprint=fingerprint,
            canonical_count=len(full_canonical),
        )

    def restore_persisted_slots(
        self,
        active_epoch: str,
        config_hash: str,
        circuit_open: bool = False,
        manifest: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Rebuild county shards from the canonical slot table after a process restart."""
        canonical = self._load_canonical()
        all_deltas = [slot.delta for slot in canonical.values()]
        snapshot = partition_deltas_into_shards(
            epoch_id=active_epoch,
            deltas=all_deltas,
            config_hash=config_hash,
            tombstones=self._tombstones,
            cell_deg=self._cell_deg,
        )
        fingerprint = compute_slot_fingerprint(snapshot)
        self._snapshots_by_epoch[active_epoch] = snapshot
        self._active_epoch = active_epoch
        self._active_config_hash = config_hash
        self._circuit_open = bool(circuit_open)

        manifest_fingerprint = str((manifest or {}).get("slot_fingerprint") or "")
        manifest_count = manifest.get("posting_count") if manifest else None
        recovery = {
            "recovered_slots": len(all_deltas),
            "effective_count": snapshot.total_postings,
            "shard_count": len(snapshot.shards),
            "suppressed_by_tombstone": snapshot.suppressed_by_tombstone,
            "fingerprint": fingerprint,
            "manifest_fingerprint": manifest_fingerprint,
            "fingerprint_matches_manifest": (
                bool(manifest_fingerprint) and manifest_fingerprint == fingerprint
            ),
            "manifest_count": int(manifest_count) if manifest_count is not None else None,
            "count_matches_manifest": (
                manifest_count is None or int(manifest_count) == snapshot.total_postings
            ),
        }
        self._last_recovery = recovery
        return recovery

    def recall_county_slots(
        self,
        county_code: str,
        window_start: str,
        window_end: str,
        *,
        match_mode: str = "overlap",
        expected_config_hash: str | None = None,
    ) -> list[PostingEntry]:
        """Recall effective schedule postings for one county and a time period."""
        snap = self.get_active_snapshot()
        check_hash = expected_config_hash if expected_config_hash is not None else self._active_config_hash
        return [
            entry
            for _, entry in recall_county_window_entries(
                snapshot=snap,
                expected_config_hash=check_hash,
                county_code=county_code,
                window_start=window_start,
                window_end=window_end,
                tombstones=self._tombstones,
                match_mode=match_mode,
            )
        ]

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


def _delta_from_payload(payload: dict[str, Any], row: dict[str, Any] | None = None) -> HarvestSlotDelta:
    """Reconstruct a validated delta from a persisted canonical payload."""
    if not payload:
        raise ValueError("Canonical slot row is missing payload_json")
    crops = payload.get("crops") or ()
    return HarvestSlotDelta(
        machine_id=str(payload["machine_id"]),
        model=str(payload.get("model", "Unknown-Combine")),
        operator_team=str(payload.get("operator_team", "CrossRegion-Unit")),
        drive_type=str(payload["drive_type"]),
        header_width_m=float(payload["header_width_m"]),
        feed_rate_kg_s=float(payload["feed_rate_kg_s"]),
        crops=tuple(str(c) for c in crops),
        county_code=str(payload["county_code"]),
        lat=float(payload["lat"]),
        lon=float(payload["lon"]),
        reliability_score=float(payload.get("reliability_score", 0.9)),
        seq_no=int(payload.get("seq_no", (row or {}).get("seq_no", 0))),
        window_start=str(payload["window_start"]),
        window_end=str(payload["window_end"]),
    )
