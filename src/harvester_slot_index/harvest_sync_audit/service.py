"""Service facade for synchronization audit vouchers and atomic JSON export."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from harvester_slot_index.core.harvest_wal_db import HarvestWalDB

from .contracts import AuditExportSummary, AuditVoucher, SyncEventRecord
from .sync_journal import (
    build_and_persist_voucher,
    verify_voucher_integrity,
    write_atomic_audit_snapshot,
)


class HarvestSyncAuditService:
    """Records epoch swap / fault revert vouchers and tracks synchronized config_hash."""

    def __init__(self, wal_db: HarvestWalDB, initial_config_hash: str = "bootstrap-000000") -> None:
        self._wal_db = wal_db
        state = wal_db.get_epoch_state()
        self._active_epoch = state["active_epoch"]
        self._active_config_hash = (
            state["config_hash"] if state["config_hash"] != "bootstrap-000000" else initial_config_hash
        )
        self._circuit_open = state["circuit_open"]

    @property
    def active_epoch(self) -> str:
        return self._active_epoch

    @property
    def active_config_hash(self) -> str:
        return self._active_config_hash

    @property
    def circuit_open(self) -> bool:
        return self._circuit_open

    def sync_epoch_state(self, epoch_id: str, config_hash: str, circuit_open: bool = False) -> str:
        """Broadcast receiver invoked by harvest_epoch_swap on publish/rollback/circuit-break."""
        self._active_epoch = epoch_id
        self._active_config_hash = config_hash
        self._circuit_open = circuit_open
        return self._active_config_hash

    def record_voucher(
        self,
        event_type: str,
        epoch_id: str,
        previous_epoch: str,
        config_hash: str,
        machine_id: str = "-",
        detail: dict[str, Any] | None = None,
        event_id: str | None = None,
    ) -> AuditVoucher:
        return build_and_persist_voucher(
            wal_db=self._wal_db,
            event_type=event_type,
            epoch_id=epoch_id,
            previous_epoch=previous_epoch,
            config_hash=config_hash,
            machine_id=machine_id,
            detail=detail or {},
            event_id=event_id,
        )

    def recent_events(self, limit: int = 20) -> list[SyncEventRecord]:
        return [SyncEventRecord.from_row(row) for row in self._wal_db.query_recent_ledger(limit=limit)]

    def verify_record(self, record: AuditVoucher | SyncEventRecord) -> bool:
        return verify_voucher_integrity(record)

    def export_audit_snapshot(self, export_path: str | Path, limit: int = 50) -> AuditExportSummary:
        return write_atomic_audit_snapshot(
            wal_db=self._wal_db,
            export_path=export_path,
            active_epoch=self._active_epoch,
            active_config_hash=self._active_config_hash,
            circuit_open=self._circuit_open,
            limit=limit,
        )
