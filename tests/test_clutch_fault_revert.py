"""Unit tests for M5 clutch_fault_revert."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from harvester_slot_index.clutch_fault_revert import (
    ClutchFaultRevertService,
    FaultReport,
    FaultSeverity,
    FaultTelemetry,
)
from harvester_slot_index.combine_feed_parser.contracts import HarvestSlotDelta
from harvester_slot_index.core import HarvestWalDB
from harvester_slot_index.county_grid_shard import CountyGridShardService
from harvester_slot_index.fleet_avail_retriever import FleetAvailRetrieverService
from harvester_slot_index.harvest_epoch_swap import EpochDescriptor, HarvestEpochSwapService
from harvester_slot_index.harvest_sync_audit import HarvestSyncAuditService
from harvester_slot_index.header_width_index import HeaderWidthIndexService

POLICY_PATH = Path(__file__).resolve().parents[1] / "configs" / "harvester_policies.json"


def _make_delta(machine_id: str, county: str = "320924") -> HarvestSlotDelta:
    return HarvestSlotDelta(
        machine_id=machine_id,
        model="Kubota-EX108",
        operator_team="Sheyang-Unit",
        drive_type="crawler",
        header_width_m=3.4,
        feed_rate_kg_s=8.6,
        crops=("rice",),
        county_code=county,
        lat=33.78,
        lon=120.26,
        reliability_score=0.93,
        seq_no=1,
        window_start="2026-06-05T07:00:00+00:00",
        window_end="2026-06-05T17:00:00+00:00",
    )


class TestClutchFaultRevert(unittest.TestCase):
    """Independent tests for mechanical fault triage, tombstone write, and epoch rollback."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="fault-revert-test-")
        self.wal_db = HarvestWalDB(Path(self._tmp.name) / "fault_wal.db")
        policies = json.loads(POLICY_PATH.read_text(encoding="utf-8"))
        self.width_svc = HeaderWidthIndexService(policies)
        self.shard_svc = CountyGridShardService()
        self.retriever_svc = FleetAvailRetrieverService(self.shard_svc, self.width_svc)
        self.audit_svc = HarvestSyncAuditService(self.wal_db)
        self.swap_svc = HarvestEpochSwapService(
            wal_db=self.wal_db,
            shard_service=self.shard_svc,
            retriever_service=self.retriever_svc,
            audit_service=self.audit_svc,
        )
        self.fault_svc = ClutchFaultRevertService(
            wal_db=self.wal_db,
            shard_service=self.shard_svc,
            epoch_swap_service=self.swap_svc,
            audit_service=self.audit_svc,
            policy_config=policies,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_triage_critical_clutch_slip_telemetry(self) -> None:
        """High clutch slip ratio classifies fault as CRITICAL with permanent tombstone."""
        severity, permanent, note = self.fault_svc.triage_fault(
            FaultReport(
                machine_id="HV-3209-009",
                fault_code="CLUTCH_SLIP_CRITICAL",
                reason="Slip detected",
                telemetry=FaultTelemetry(clutch_slip_ratio=0.45),
            )
        )
        self.assertEqual(severity, FaultSeverity.CRITICAL)
        self.assertTrue(permanent)
        self.assertIn("clutch_slip=0.45", note)

    def test_triage_hydraulic_pressure_drop_escalates_minor_code(self) -> None:
        """Low hydraulic pressure (< 8.5 MPa) escalates minor overheat code to CRITICAL."""
        severity, permanent, _ = self.fault_svc.triage_fault(
            FaultReport(
                machine_id="HV-3209-009",
                fault_code="ENGINE_OVERHEAT_MINOR",
                reason="Pressure drop",
                telemetry=FaultTelemetry(hydraulic_pressure_mpa=6.2),
            )
        )
        self.assertEqual(severity, FaultSeverity.CRITICAL)
        self.assertTrue(permanent)

    def test_advisory_fault_does_not_trigger_permanent_tombstone_or_rollback(self) -> None:
        """Advisory sensor drift records non-permanent marker without rolling back active epoch."""
        seg = self.width_svc.build_segment("ep-h1", [_make_delta("HV-ADV-1")])
        self.shard_svc.stage_segment(seg, "hash-h1")
        self.swap_svc.publish_epoch(EpochDescriptor("ep-h1", "hash-h1", 1, 1), mark_healthy=True)

        order = self.fault_svc.revert_machine(
            FaultReport(
                machine_id="HV-ADV-1",
                fault_code="SENSOR_DRIFT_ADVISORY",
                reason="Minor GPS drift",
                trigger_epoch_rollback=True,
            )
        )
        self.assertEqual(order.severity, FaultSeverity.ADVISORY)
        self.assertFalse(order.permanent_tombstone)
        self.assertEqual(order.active_epoch, "ep-h1")

    def test_critical_fault_rolls_back_to_healthy_epoch_and_writes_tombstone(self) -> None:
        """Critical clutch fault rolls staging epoch back to healthy epoch and compacts faulty machine."""
        seg1 = self.width_svc.build_segment("ep-healthy", [_make_delta("HV-OK"), _make_delta("HV-BAD")])
        self.shard_svc.stage_segment(seg1, "hash-healthy")
        self.swap_svc.publish_epoch(EpochDescriptor("ep-healthy", "hash-healthy", 2, 1), mark_healthy=True)

        seg2 = self.width_svc.build_segment("ep-canary", [_make_delta("HV-OK"), _make_delta("HV-BAD")])
        self.shard_svc.stage_segment(seg2, "hash-canary")
        self.swap_svc.publish_epoch(EpochDescriptor("ep-canary", "hash-canary", 2, 1), mark_healthy=False)

        order = self.fault_svc.revert_machine(
            FaultReport(
                machine_id="HV-BAD",
                fault_code="CLUTCH_SLIP_CRITICAL",
                reason="Threshing clutch burned",
                telemetry=FaultTelemetry(clutch_slip_ratio=0.52),
            )
        )
        self.assertEqual(order.reverted_from_epoch, "ep-canary")
        self.assertEqual(order.active_epoch, "ep-healthy")
        self.assertTrue(order.permanent_tombstone)
        self.assertGreaterEqual(order.postings_removed, 1)
        self.assertTrue(self.shard_svc.is_tombstoned("HV-BAD"))
        hits = self.shard_svc.query_candidates(lat=33.78, lon=120.26)
        self.assertEqual([e.delta.machine_id for _, e, _ in hits], ["HV-OK"])

    def test_revert_order_emits_verifiable_audit_voucher(self) -> None:
        """Fault revert records an intact audit voucher verified by HarvestSyncAuditService."""
        seg = self.width_svc.build_segment("ep-v1", [_make_delta("HV-V1")])
        self.shard_svc.stage_segment(seg, "hash-v1")
        self.swap_svc.publish_epoch(EpochDescriptor("ep-v1", "hash-v1", 1, 1), mark_healthy=True)

        order = self.fault_svc.revert_machine(
            FaultReport("HV-V1", "HEADER_GEARBOX_JAM", "Gearbox jam", telemetry=FaultTelemetry(gearbox_vibration_mm_s=18.0))
        )
        events = self.audit_svc.recent_events(limit=5)
        match = next(ev for ev in events if ev.event_id == order.voucher_id)
        self.assertTrue(self.audit_svc.verify_record(match))
        self.assertEqual(match.machine_id, "HV-V1")

    def test_unknown_fault_code_raises_value_error(self) -> None:
        """Unknown fault codes are rejected explicitly during triage."""
        with self.assertRaises(ValueError):
            self.fault_svc.triage_fault(
                FaultReport("HV-X", "NON_EXISTENT_FAULT", "Invalid code")
            )


if __name__ == "__main__":
    unittest.main()
