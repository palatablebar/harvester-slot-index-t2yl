"""Unit tests for M4 harvest_epoch_swap ( WAL optimistic lock &  config_hash sync)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from harvester_slot_index.core import HarvestWalDB
from harvester_slot_index.county_grid_shard import CountyGridShardService
from harvester_slot_index.fleet_avail_retriever import FleetAvailRetrieverService
from harvester_slot_index.harvest_epoch_swap import (
    EpochConflictError,
    EpochDescriptor,
    HarvestEpochSwapService,
)
from harvester_slot_index.harvest_sync_audit import HarvestSyncAuditService
from harvester_slot_index.header_width_index import HeaderWidthIndexService


class TestHarvestEpochSwap(unittest.TestCase):
    """Independent tests for SQLite WAL BEGIN IMMEDIATE epoch pointer swaps."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="epoch-swap-test-")
        self.db_path = Path(self._tmp.name) / "epoch_wal.db"
        self.wal_db = HarvestWalDB(self.db_path)
        self.width_svc = HeaderWidthIndexService()
        self.shard_svc = CountyGridShardService()
        self.retriever_svc = FleetAvailRetrieverService(self.shard_svc, self.width_svc)
        self.audit_svc = HarvestSyncAuditService(self.wal_db)
        self.swap_svc = HarvestEpochSwapService(
            wal_db=self.wal_db,
            shard_service=self.shard_svc,
            retriever_service=self.retriever_svc,
            audit_service=self.audit_svc,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_wal_journal_mode_enabled(self) -> None:
        """SQLite database initializes with WAL journal mode."""
        self.assertEqual(self.wal_db.get_journal_mode(), "wal")

    def test_optimistic_lock_rejects_stale_revision(self) -> None:
        """Second concurrent BEGIN IMMEDIATE swap with stale expected_revision raises EpochConflictError."""
        d1 = EpochDescriptor("epoch-001", "hash-001", posting_count=4, shard_count=2)
        res1 = self.swap_svc.publish_epoch(d1, expected_revision=0)
        self.assertEqual(res1.revision, 1)

        d2 = EpochDescriptor("epoch-002", "hash-002", posting_count=5, shard_count=2)
        with self.assertRaises(EpochConflictError):
            self.swap_svc.publish_epoch(d2, expected_revision=0)

        state = self.swap_svc.get_state()
        self.assertEqual(state["active_epoch"], "epoch-001")
        self.assertEqual(state["revision"], 1)

    def test_publish_broadcasts_config_hash_to_three_modules(self) -> None:
        """Publishing an epoch refreshes config_hash across M3, M6, and M7."""
        desc = EpochDescriptor("epoch-sync-1", "cfg-hash-9a8b7c", posting_count=8, shard_count=4)
        res = self.swap_svc.publish_epoch(desc, expected_revision=0)

        self.assertEqual(len(res.sync_acks), 3)
        self.assertEqual(self.shard_svc.active_config_hash, "cfg-hash-9a8b7c")
        self.assertEqual(self.retriever_svc.active_config_hash, "cfg-hash-9a8b7c")
        self.assertEqual(self.audit_svc.active_config_hash, "cfg-hash-9a8b7c")

    def test_rollback_restores_last_healthy_epoch_and_syncs_hash(self) -> None:
        """Rolling back from a staging epoch restores healthy_epoch and updates config_hash."""
        healthy = EpochDescriptor("epoch-healthy-1", "hash-h1", posting_count=6, shard_count=3)
        self.swap_svc.publish_epoch(healthy, expected_revision=0, mark_healthy=True)

        staging = EpochDescriptor("epoch-staging-2", "hash-s2", posting_count=7, shard_count=3)
        self.swap_svc.publish_epoch(staging, expected_revision=1, mark_healthy=False)
        self.assertEqual(self.swap_svc.get_state()["active_epoch"], "epoch-staging-2")

        rb = self.swap_svc.rollback_to_healthy(reason="Canary vibration spike")
        self.assertEqual(rb.action, "ROLLBACK")
        self.assertEqual(rb.active_epoch, "epoch-healthy-1")
        self.assertEqual(self.shard_svc.active_epoch, "epoch-healthy-1")
        self.assertEqual(self.retriever_svc.active_config_hash, rb.config_hash)
        self.assertEqual(self.audit_svc.active_config_hash, rb.config_hash)

    def test_circuit_breaker_trips_when_no_healthy_epoch_exists(self) -> None:
        """Rollback at bootstrap (no prior healthy epoch) opens circuit breaker and syncs hash."""
        res = self.swap_svc.rollback_to_healthy(reason="Bootstrap fault")
        self.assertEqual(res.action, "CIRCUIT_BREAK")
        self.assertTrue(res.circuit_open)
        self.assertTrue(self.retriever_svc.circuit_open)
        self.assertTrue(self.shard_svc.circuit_open)
        self.assertTrue(self.audit_svc.circuit_open)

    def test_epoch_history_manifest_persisted_in_wal_db(self) -> None:
        """Committed epoch manifests are persisted in harvest_epoch_history."""
        desc = EpochDescriptor("epoch-hist-1", "hash-hist-1", posting_count=12, shard_count=5, note="Batch A")
        self.swap_svc.publish_epoch(desc, expected_revision=0)
        hist = self.wal_db.get_epoch_history("epoch-hist-1")
        self.assertIsNotNone(hist)
        assert hist is not None
        self.assertEqual(hist["config_hash"], "hash-hist-1")
        self.assertEqual(hist["manifest"]["posting_count"], 12)


if __name__ == "__main__":
    unittest.main()
