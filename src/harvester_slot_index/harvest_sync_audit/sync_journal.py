"""Audit voucher digesting, ledger persistence, and atomic JSON snapshot export."""

from __future__ import annotations

import hashlib
import json
import uuid
from pathlib import Path
from typing import Any

from harvester_slot_index.core.harvest_wal_db import HarvestWalDB, atomic_write_json, utc_now_iso

from .contracts import AuditExportSummary, AuditVoucher, SyncEventRecord


def compute_voucher_digest(
    event_id: str,
    event_type: str,
    epoch_id: str,
    previous_epoch: str,
    config_hash: str,
    machine_id: str,
    detail: dict[str, Any],
) -> str:
    """Compute canonical SHA-256 digest binding voucher fields to active config_hash."""
    canonical = json.dumps(
        {
            "event_id": event_id,
            "event_type": event_type,
            "epoch_id": epoch_id,
            "previous_epoch": previous_epoch,
            "config_hash": config_hash,
            "machine_id": machine_id,
            "detail": detail,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def verify_voucher_integrity(voucher: AuditVoucher | SyncEventRecord) -> bool:
    """Verify that voucher_digest matches the canonical payload."""
    expected = compute_voucher_digest(
        event_id=voucher.event_id,
        event_type=voucher.event_type,
        epoch_id=voucher.epoch_id,
        previous_epoch=voucher.previous_epoch,
        config_hash=voucher.config_hash,
        machine_id=voucher.machine_id,
        detail=voucher.detail,
    )
    return expected == voucher.voucher_digest


def build_and_persist_voucher(
    wal_db: HarvestWalDB,
    event_type: str,
    epoch_id: str,
    previous_epoch: str,
    config_hash: str,
    machine_id: str,
    detail: dict[str, Any],
    event_id: str | None = None,
) -> AuditVoucher:
    """Create a digest-protected audit voucher and store it in SQLite WAL ledger."""
    eid = event_id or f"ev-{uuid.uuid4().hex[:12]}"
    digest = compute_voucher_digest(
        event_id=eid,
        event_type=event_type,
        epoch_id=epoch_id,
        previous_epoch=previous_epoch,
        config_hash=config_hash,
        machine_id=machine_id,
        detail=detail,
    )
    wal_db.append_sync_ledger(
        event_id=eid,
        event_type=event_type,
        epoch_id=epoch_id,
        previous_epoch=previous_epoch,
        config_hash=config_hash,
        machine_id=machine_id,
        voucher_digest=digest,
        detail=detail,
    )
    return AuditVoucher(
        event_id=eid,
        event_type=event_type,
        epoch_id=epoch_id,
        previous_epoch=previous_epoch,
        config_hash=config_hash,
        machine_id=machine_id,
        voucher_digest=digest,
        detail=detail,
        created_at=utc_now_iso(),
    )


def write_atomic_audit_snapshot(
    wal_db: HarvestWalDB,
    export_path: str | Path,
    active_epoch: str,
    active_config_hash: str,
    circuit_open: bool,
    limit: int = 50,
) -> AuditExportSummary:
    """Export recent vouchers and epoch state via tempfile + fsync + os.replace."""
    records = [SyncEventRecord.from_row(r) for r in wal_db.query_recent_ledger(limit=limit)]
    tombstones = wal_db.list_tombstones()
    payload = {
        "active_epoch": active_epoch,
        "config_hash": active_config_hash,
        "circuit_open": circuit_open,
        "exported_at": utc_now_iso(),
        "tombstone_count": len(tombstones),
        "tombstones": list(tombstones.values()),
        "events": [
            {
                "event_id": rec.event_id,
                "event_type": rec.event_type,
                "epoch_id": rec.epoch_id,
                "previous_epoch": rec.previous_epoch,
                "config_hash": rec.config_hash,
                "machine_id": rec.machine_id,
                "voucher_digest": rec.voucher_digest,
                "detail": rec.detail,
                "created_at": rec.created_at,
            }
            for rec in records
        ],
    }
    dest = atomic_write_json(export_path, payload)
    snapshot_digest = hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    ).hexdigest()[:16]
    return AuditExportSummary(
        export_path=str(dest),
        epoch_id=active_epoch,
        config_hash=active_config_hash,
        record_count=len(records),
        snapshot_digest=snapshot_digest,
    )
