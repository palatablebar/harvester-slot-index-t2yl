"""SQLite WAL BEGIN IMMEDIATE optimistic-lock adapter for epoch pointer switching."""

from __future__ import annotations

from typing import Any

from harvester_slot_index.core.harvest_wal_db import (
    HarvestWalDB,
    OptimisticEpochConflictError,
)

from .contracts import EpochConflictError, EpochDescriptor


class EpochWalStore:
    """Executes optimistic-locked epoch swaps and persists epoch shard manifests in WAL DB."""

    def __init__(self, wal_db: HarvestWalDB) -> None:
        self._wal_db = wal_db

    def current_state(self) -> dict[str, Any]:
        return self._wal_db.get_epoch_state()

    def current_revision(self) -> int:
        return int(self._wal_db.get_epoch_state()["revision"])

    def journal_mode(self) -> str:
        return self._wal_db.get_journal_mode()

    def persist_staged_rows(self, epoch_id: str, shard_rows: list[dict[str, Any]]) -> int:
        return self._wal_db.save_shard_slots(epoch_id, shard_rows)

    @staticmethod
    def validate_descriptor(descriptor: EpochDescriptor) -> None:
        """Verify epoch manifest invariants before initiating WAL pointer swap."""
        if not descriptor.epoch_id.strip():
            raise ValueError("epoch_id must be non-empty")
        if not descriptor.config_hash.strip():
            raise ValueError("config_hash must be non-empty")
        if descriptor.posting_count < 0 or descriptor.shard_count < 0:
            raise ValueError("posting_count and shard_count must be non-negative")

    def state_diagnostics(self) -> dict[str, Any]:
        """Return current WAL state together with journal mode and tombstone count."""
        state = self._wal_db.get_epoch_state()
        tombstones = self._wal_db.list_tombstones()
        return {
            "journal_mode": self._wal_db.get_journal_mode(),
            "active_epoch": state["active_epoch"],
            "healthy_epoch": state["healthy_epoch"],
            "config_hash": state["config_hash"],
            "revision": state["revision"],
            "circuit_open": state["circuit_open"],
            "tombstone_count": len(tombstones),
        }

    def commit_pointer_swap(
        self,
        descriptor: EpochDescriptor,
        expected_revision: int,
        mark_healthy: bool = True,
        circuit_open: bool = False,
        status: str = "ACTIVE",
    ) -> dict[str, Any]:
        """Swap active epoch pointer in SQLite WAL under BEGIN IMMEDIATE optimistic lock."""
        self.validate_descriptor(descriptor)
        try:
            return self._wal_db.swap_epoch_pointer(
                new_epoch=descriptor.epoch_id,
                new_config_hash=descriptor.config_hash,
                expected_revision=expected_revision,
                manifest=descriptor.to_manifest(),
                mark_healthy=mark_healthy,
                circuit_open=circuit_open,
                status=status,
            )
        except OptimisticEpochConflictError as exc:
            raise EpochConflictError(str(exc)) from exc

    def fetch_history(self, epoch_id: str) -> dict[str, Any] | None:
        return self._wal_db.get_epoch_history(epoch_id)
