"""Unit tests for M7 harvest_sync_audit."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from harvester_slot_index.core import HarvestWalDB
from harvester_slot_index.harvest_sync_audit import HarvestSyncAuditService, SyncEventRecord


class TestHarvestSyncAudit(unittest.TestCase):
    """Independent tests for audit voucher digests, ledger queries, and atomic JSON export."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="sync-audit-test-")
        self.tmp_dir = Path(self._tmp.name)
        self.wal_db = HarvestWalDB(self.tmp_dir / "audit_wal.db")
        self.audit = HarvestSyncAuditService(self.wal_db, initial_config_hash="hash-audit-0")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_voucher_digest_verifies_and_detects_tampering(self) -> None:
        """Recorded voucher SHA-256 passes verification and rejects altered config_hash."""
        v = self.audit.record_voucher(
            event_type="EPOCH_PUBLISH",
            epoch_id="epoch-a1",
            previous_epoch="epoch-bootstrap-0",
            config_hash="hash-a1",
            detail={"posting_count": 8},
        )
        self.assertTrue(self.audit.verify_record(v))

        tampered = SyncEventRecord(
            event_id=v.event_id,
            event_type=v.event_type,
            epoch_id=v.epoch_id,
            previous_epoch=v.previous_epoch,
            config_hash="tampered-hash",
            machine_id=v.machine_id,
            voucher_digest=v.voucher_digest,
            detail=v.detail,
            created_at=v.created_at,
        )
        self.assertFalse(self.audit.verify_record(tampered))

    def test_recent_events_returns_newest_first(self) -> None:
        """recent_events returns vouchers ordered newest-first respecting limit."""
        self.audit.record_voucher("EPOCH_PUBLISH", "ep-1", "ep-0", "h-1")
        self.audit.record_voucher("FAULT_REVERT", "ep-0", "ep-1", "h-2", machine_id="HV-99")
        recent = self.audit.recent_events(limit=2)
        self.assertEqual(len(recent), 2)
        self.assertEqual(recent[0].event_type, "FAULT_REVERT")
        self.assertEqual(recent[0].machine_id, "HV-99")

    def test_sync_epoch_state_updates_active_epoch_and_config_hash(self) -> None:
        """sync_epoch_state updates bound epoch, config_hash, and circuit_open flag."""
        ack = self.audit.sync_epoch_state("epoch-new", "hash-new-99", circuit_open=True)
        self.assertEqual(ack, "hash-new-99")
        self.assertEqual(self.audit.active_epoch, "epoch-new")
        self.assertTrue(self.audit.circuit_open)

    def test_atomic_audit_snapshot_export_creates_clean_json(self) -> None:
        """export_audit_snapshot writes valid JSON atomically with no leftover tempfiles."""
        self.audit.sync_epoch_state("epoch-exp", "hash-exp-1", circuit_open=False)
        self.audit.record_voucher("EPOCH_PUBLISH", "epoch-exp", "epoch-0", "hash-exp-1")
        out_file = self.tmp_dir / "exports" / "audit.json"
        summary = self.audit.export_audit_snapshot(out_file)

        self.assertTrue(out_file.is_file())
        leftovers = [p for p in out_file.parent.iterdir() if p.name.endswith(".tmp")]
        self.assertEqual(leftovers, [])
        loaded = json.loads(out_file.read_text(encoding="utf-8"))
        self.assertEqual(loaded["active_epoch"], "epoch-exp")
        self.assertEqual(loaded["config_hash"], "hash-exp-1")
        self.assertEqual(summary.record_count, 1)

    def test_export_includes_persisted_tombstones(self) -> None:
        """Audit export includes tombstones persisted in SQLite WAL."""
        self.wal_db.write_tombstone("HV-TOMB-1", "CLUTCH_SLIP_CRITICAL", "Slip", "ep-1", True)
        out_file = self.tmp_dir / "audit_tomb.json"
        self.audit.export_audit_snapshot(out_file)
        loaded = json.loads(out_file.read_text(encoding="utf-8"))
        self.assertEqual(loaded["tombstone_count"], 1)
        self.assertEqual(loaded["tombstones"][0]["machine_id"], "HV-TOMB-1")

    def test_overwrite_existing_snapshot_remains_valid_json(self) -> None:
        """Repeated atomic exports cleanly replace previous JSON snapshot."""
        out_file = self.tmp_dir / "snap.json"
        self.audit.record_voucher("EPOCH_PUBLISH", "ep-1", "ep-0", "h-1")
        self.audit.export_audit_snapshot(out_file)
        self.audit.record_voucher("EPOCH_PUBLISH", "ep-2", "ep-1", "h-2")
        summary2 = self.audit.export_audit_snapshot(out_file)
        loaded = json.loads(out_file.read_text(encoding="utf-8"))
        self.assertEqual(summary2.record_count, 2)
        self.assertEqual(len(loaded["events"]), 2)


if __name__ == "__main__":
    unittest.main()
