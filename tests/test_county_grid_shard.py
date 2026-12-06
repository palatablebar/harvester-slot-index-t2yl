"""Unit tests for M3 county_grid_shard (including  config_hash binding)."""

from __future__ import annotations

import unittest

from harvester_slot_index.combine_feed_parser.contracts import HarvestSlotDelta
from harvester_slot_index.county_grid_shard import ConfigHashMismatchError, CountyGridShardService
from harvester_slot_index.header_width_index import HeaderWidthIndexService


def _slot(machine_id: str, county: str, lat: float, lon: float) -> HarvestSlotDelta:
    return HarvestSlotDelta(
        machine_id=machine_id,
        model="Lovol-GM100",
        operator_team="Grid-Team",
        drive_type="crawler",
        header_width_m=3.2,
        feed_rate_kg_s=8.2,
        crops=("rice", "wheat"),
        county_code=county,
        lat=lat,
        lon=lon,
        reliability_score=0.93,
        seq_no=1,
        window_start="2026-06-05T06:00:00+00:00",
        window_end="2026-06-05T14:00:00+00:00",
    )


class TestCountyGridShard(unittest.TestCase):
    """Independent tests for spatial county grid sharding, tombstones, and config_hash."""

    def setUp(self) -> None:
        self.width_svc = HeaderWidthIndexService()
        self.shard_svc = CountyGridShardService(cell_deg=0.25, initial_config_hash="cfg-init-1111")

    def test_stale_config_hash_raises_mismatch(self) -> None:
        """Querying shards with a stale config_hash raises ConfigHashMismatchError."""
        seg = self.width_svc.build_segment("epoch-g1", [_slot("HV-1", "320924", 33.78, 120.26)])
        self.shard_svc.stage_segment(seg, config_hash="cfg-g1-2222")
        self.shard_svc.activate_epoch("epoch-g1", config_hash="cfg-g1-2222")

        with self.assertRaises(ConfigHashMismatchError):
            self.shard_svc.query_candidates(
                lat=33.78,
                lon=120.26,
                expected_config_hash="cfg-stale-0000",
            )

    def test_spatial_grid_partitioning_and_radius_filter(self) -> None:
        """Slots are grouped into county-grid shards and filtered by Haversine radius."""
        deltas = [
            _slot("HV-NEAR", "320924", 33.78, 120.26),
            _slot("HV-FAR", "130181", 37.94, 115.22),
        ]
        seg = self.width_svc.build_segment("epoch-g2", deltas)
        snap = self.shard_svc.stage_segment(seg, config_hash="cfg-g2")
        self.shard_svc.activate_epoch("epoch-g2", config_hash="cfg-g2")

        self.assertEqual(snap.total_postings, 2)
        self.assertEqual(len(snap.shards), 2)
        hits = self.shard_svc.query_candidates(lat=33.78, lon=120.26, max_radius_km=50.0)
        self.assertEqual([e.delta.machine_id for _, e, _ in hits], ["HV-NEAR"])

    def test_tombstone_compaction_removes_machine_immediately(self) -> None:
        """Adding a tombstone compacts active shards and drops the faulty machine."""
        seg = self.width_svc.build_segment(
            "epoch-g3",
            [_slot("HV-GOOD", "320924", 33.78, 120.26), _slot("HV-BAD", "320924", 33.79, 120.27)],
        )
        self.shard_svc.stage_segment(seg, config_hash="cfg-g3")
        self.shard_svc.activate_epoch("epoch-g3", config_hash="cfg-g3")

        report = self.shard_svc.add_tombstone(
            machine_id="HV-BAD",
            fault_code="CLUTCH_SLIP_CRITICAL",
            reason="Clutch slip",
            reverted_epoch="epoch-g3",
        )
        self.assertEqual(report.postings_removed, 1)
        self.assertEqual(report.postings_remaining, 1)
        hits = self.shard_svc.query_candidates(lat=33.78, lon=120.26)
        self.assertEqual([e.delta.machine_id for _, e, _ in hits], ["HV-GOOD"])

    def test_no_resurrection_on_subsequent_epoch_staging(self) -> None:
        """A tombstoned machine cannot resurrect when re-ingested in a later epoch."""
        self.shard_svc.add_tombstone(
            machine_id="HV-DEAD",
            fault_code="HYDRAULIC_PUMP_FAIL",
            reason="Pump rupture",
            reverted_epoch="epoch-g3",
        )
        seg = self.width_svc.build_segment(
            "epoch-g4",
            [_slot("HV-DEAD", "320924", 33.78, 120.26), _slot("HV-ALIVE", "320924", 33.79, 120.27)],
        )
        snap = self.shard_svc.stage_segment(seg, config_hash="cfg-g4")
        self.shard_svc.activate_epoch("epoch-g4", config_hash="cfg-g4")
        self.assertEqual(snap.suppressed_by_tombstone, 1)
        self.assertEqual(snap.total_postings, 1)
        hits = self.shard_svc.query_candidates(lat=33.78, lon=120.26)
        self.assertEqual([e.delta.machine_id for _, e, _ in hits], ["HV-ALIVE"])

    def test_county_code_filter_isolates_cross_county_hits(self) -> None:
        """Querying with county_code excludes nearby shards in neighboring counties."""
        seg = self.width_svc.build_segment(
            "epoch-g5",
            [_slot("HV-A", "320924", 33.78, 120.26), _slot("HV-B", "320925", 33.80, 120.28)],
        )
        self.shard_svc.stage_segment(seg, config_hash="cfg-g5")
        self.shard_svc.activate_epoch("epoch-g5", config_hash="cfg-g5")
        hits = self.shard_svc.query_candidates(lat=33.79, lon=120.27, county_code="320924", max_radius_km=50.0)
        self.assertEqual([e.delta.machine_id for _, e, _ in hits], ["HV-A"])

    def test_export_shard_rows_matches_active_snapshot(self) -> None:
        """export_shard_rows returns serialized shard entries for persistence."""
        seg = self.width_svc.build_segment("epoch-g6", [_slot("HV-EXP", "370983", 36.18, 116.77)])
        self.shard_svc.stage_segment(seg, config_hash="cfg-g6")
        self.shard_svc.activate_epoch("epoch-g6", config_hash="cfg-g6")
        rows = self.shard_svc.export_shard_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["machine_id"], "HV-EXP")
        self.assertTrue(rows[0]["shard_id"].startswith("370983:g"))


if __name__ == "__main__":
    unittest.main()
