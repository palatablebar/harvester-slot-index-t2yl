"""Contracts for immutable epoch-swap and fault-revert audit vouchers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class AuditVoucher:
    """Tamper-evident voucher emitted for epoch swaps, rollbacks, and tombstones."""

    event_id: str
    event_type: str
    epoch_id: str
    previous_epoch: str
    config_hash: str
    machine_id: str
    voucher_digest: str
    detail: dict[str, Any]
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_type": self.event_type,
            "epoch_id": self.epoch_id,
            "previous_epoch": self.previous_epoch,
            "config_hash": self.config_hash,
            "machine_id": self.machine_id,
            "voucher_digest": self.voucher_digest,
            "detail": self.detail,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class SyncEventRecord:
    """Normalized journal entry fetched from the WAL audit ledger."""

    event_id: str
    event_type: str
    epoch_id: str
    previous_epoch: str
    config_hash: str
    machine_id: str
    voucher_digest: str
    detail: dict[str, Any]
    created_at: str

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> "SyncEventRecord":
        return cls(
            event_id=str(row["event_id"]),
            event_type=str(row["event_type"]),
            epoch_id=str(row["epoch_id"]),
            previous_epoch=str(row["previous_epoch"]),
            config_hash=str(row["config_hash"]),
            machine_id=str(row["machine_id"]),
            voucher_digest=str(row["voucher_digest"]),
            detail=dict(row.get("detail") or {}),
            created_at=str(row["created_at"]),
        )


@dataclass(frozen=True)
class AuditExportSummary:
    """Metadata describing an atomically written audit snapshot JSON file."""

    export_path: str
    epoch_id: str
    config_hash: str
    record_count: int
    snapshot_digest: str
