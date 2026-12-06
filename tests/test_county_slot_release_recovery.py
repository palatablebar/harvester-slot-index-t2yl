"""Regression tests for county schedule cumulative merge, guards, and restart recovery.

Covers the issue scenario:
* wholesale epoch replacement no longer drops unchanged morning shifts when an
  afternoon increment arrives;
* retrieval is consolidated by county code + time window and survives restart;
* unreported healthy machines keep their original shifts;
* same-machine overlap and stale-seq writebacks are rejected while original shifts
  and normal increments stay usable;
* after crash/restart the county shards recover completely and the version
  fingerprint agrees with the effective count.
"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.request
from pathlib import Path

from harvester_slot_index.cli import HarvesterIndexRuntime
from harvester_slot_index.core import HarvestWalDB
from harvester_slot_index.county_grid_shard import (
    CountyGridShardService,
    plan_batch_merge,
)
from harvester_slot_index.county_grid_shard.slot_merge import CanonicalSlot
from harvester_slot_index.combine_feed_parser.contracts import HarvestSlotDelta
from harvester_slot_index.server import create_server

COUNTY_SHEYANG = "320924"
LAT_SY, LON_SY = 33.78, 120.26
COUNTY_FEICHENG = "370983"
LAT_FC, LON_FC = 36.19, 116.77


def raw_slot(
    machine_id: str,
    county: str = COUNTY_SHEYANG,
    lat: float = LAT_SY,
    lon: float = LON_SY,
    start: str = "2026-06-05T06:00:00+00:00",
    end: str = "2026-06-05T12:00:00+00:00",
    seq: int = 1,
    crops=("rice",),
    drive: str = "crawler",
    width: float = 3.2,
) -> dict:
    """Build a valid raw feed event with all required fields."""
    return {
        "machine_id": machine_id,
        "model": "Kubota-EX108",
        "operator_team": "Regression-Team",
        "drive_type": drive,
        "header_width_m": width,
        "feed_rate_kg_s": 8.6,
        "crops": list(crops),
        "county_code": county,
        "lat": lat,
        "lon": lon,
        "reliability_score": 0.93,
        "seq_no": seq,
        "window_start": start,
        "window_end": end,
    }


def payload(epoch_id: str, events: list[dict]) -> dict:
    return {"epoch_id": epoch_id, "deltas": events}


def rice_morning_query(**overrides) -> dict:
    req = {
        "query_id": "reg-rice-morning",
        "crop": "rice",
        "county_code": COUNTY_SHEYANG,
        "lat": LAT_SY,
        "lon": LON_SY,
        "window_start": "2026-06-05T08:00:00+00:00",
        "window_end": "2026-06-05T11:00:00+00:00",
        "top_k": 10,
    }
    req.update(overrides)
    return req


class TestCountySlotCumulativeMerge(unittest.TestCase):
    """The afternoon increment must not erase the previous generation's morning shifts."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="county-merge-")
        self.db_path = Path(self._tmp.name) / "county_merge.db"
        self.runtime = HarvesterIndexRuntime(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_afternoon_delta_keeps_unchanged_morning_shifts(self) -> None:
        morning = payload(
            "epoch-morning-001",
            [
                raw_slot("HV-MORNING-A", start="2026-06-05T06:00:00+00:00",
                          end="2026-06-05T12:00:00+00:00", seq=101),
                raw_slot("HV-MORNING-B", start="2026-06-05T06:00:00+00:00",
                          end="2026-06-05T12:00:00+00:00", seq=102),
            ],
        )
        p1 = self.runtime.publish_feed_payload(morning, mark_healthy=True)
        self.assertEqual(p1["effective_count"], 2)

        afternoon = payload(
            "epoch-afternoon-002",
            [
                # Adjacent afternoon shift for the same machine A: [12:00, 18:00)
                raw_slot("HV-MORNING-A", start="2026-06-05T12:00:00+00:00",
                          end="2026-06-05T18:00:00+00:00", seq=201),
                # A brand-new afternoon machine in the same county.
                raw_slot("HV-AFTERNOON-C", start="2026-06-05T13:00:00+00:00",
                          end="2026-06-05T19:00:00+00:00", seq=202),
            ],
        )
        p2 = self.runtime.publish_feed_payload(afternoon, mark_healthy=False)
        self.assertEqual(p2["accepted_count"], 2)
        self.assertEqual(p2["applied_count"], 2)
        # Cumulative schedule: 2 morning slots + 2 afternoon slots.
        self.assertEqual(p2["effective_count"], 4)
        self.assertEqual(p2["canonical_count"], 4)

        ids = {c["machine_id"] for c in self.runtime.search_fleet_payload(rice_morning_query())["candidates"]}
        # The unchanged morning machines from the prior generation still recall.
        self.assertIn("HV-MORNING-A", ids)
        self.assertIn("HV-MORNING-B", ids)
        # The new afternoon machine does not cover the morning query window.
        self.assertNotIn("HV-AFTERNOON-C", ids)

        # The afternoon shift is recallable with an afternoon query.
        pm = self.runtime.search_fleet_payload(
            rice_morning_query(
                query_id="reg-rice-pm",
                window_start="2026-06-05T14:00:00+00:00",
                window_end="2026-06-05T17:00:00+00:00",
            )
        )
        pm_ids = {c["machine_id"] for c in pm["candidates"]}
        self.assertIn("HV-MORNING-A", pm_ids)
        self.assertIn("HV-AFTERNOON-C", pm_ids)
        self.assertNotIn("HV-MORNING-B", pm_ids)

    def test_unreported_healthy_machine_retains_original_shift(self) -> None:
        """A later county batch touching other machines must not clean unreported machines."""
        first = payload(
            "epoch-county-a",
            [
                raw_slot("HV-KEEP-1", county=COUNTY_FEICHENG, lat=LAT_FC, lon=LON_FC, seq=1),
                raw_slot("HV-KEEP-2", county=COUNTY_FEICHENG, lat=LAT_FC + 0.01, lon=LON_FC + 0.01, seq=2),
            ],
        )
        self.runtime.publish_feed_payload(first, mark_healthy=True)

        second = payload(
            "epoch-county-b",
            [raw_slot("HV-NEW-3", county=COUNTY_FEICHENG, lat=LAT_FC + 0.02, lon=LON_FC, seq=3)],
        )
        p2 = self.runtime.publish_feed_payload(second, mark_healthy=True)
        self.assertEqual(p2["slot_index"]["counties"][COUNTY_FEICHENG], 3)

        rows = self.runtime.grid_shard.export_shard_rows()
        machine_ids = {row["machine_id"] for row in rows}
        self.assertEqual(machine_ids, {"HV-KEEP-1", "HV-KEEP-2", "HV-NEW-3"})

        hit = self.runtime.grid_shard.query_candidates(
            lat=LAT_FC, lon=LON_FC, county_code=COUNTY_FEICHENG, max_radius_km=50.0
        )
        self.assertEqual(
            sorted(mid for _, entry, _ in hit for mid in [entry.delta.machine_id]),
            ["HV-KEEP-1", "HV-KEEP-2", "HV-NEW-3"],
        )

    def test_county_window_overlap_recall_is_direct(self) -> None:
        """The shard service exposes county+time-slot recall with overlap semantics."""
        self.runtime.publish_feed_payload(
            payload(
                "epoch-recall",
                [
                    raw_slot("HV-SHORT-MORNING", start="2026-06-05T06:00:00+00:00",
                              end="2026-06-05T12:00:00+00:00", seq=1),
                    raw_slot("HV-OTHER-COUNTY", county="411481", lat=33.93, lon=116.45,
                              start="2026-06-05T06:00:00+00:00",
                              end="2026-06-05T12:00:00+00:00", seq=2),
                ],
            ),
            mark_healthy=True,
        )
        # Partial overlap 11:00-13:00 matches the morning shift [06,12) under overlap.
        hits = self.runtime.grid_shard.recall_county_slots(
            COUNTY_SHEYANG,
            "2026-06-05T11:00:00+00:00",
            "2026-06-05T13:00:00+00:00",
            match_mode="overlap",
        )
        self.assertEqual([e.delta.machine_id for e in hits], ["HV-SHORT-MORNING"])
        # Containment semantics would reject the same partial request.
        contained = self.runtime.grid_shard.recall_county_slots(
            COUNTY_SHEYANG,
            "2026-06-05T11:00:00+00:00",
            "2026-06-05T13:00:00+00:00",
            match_mode="contains",
        )
        self.assertEqual(contained, [])


class TestCrossBatchGuards(unittest.TestCase):
    """Overlap and stale sequence writebacks are blocked without losing good state."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="county-guard-")
        self.db_path = Path(self._tmp.name) / "guard.db"
        self.runtime = HarvesterIndexRuntime(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_cross_batch_overlap_rejected_original_and_adjacent_increment_usable(self) -> None:
        original = payload(
            "epoch-original",
            [raw_slot("HV-GUARD", start="2026-06-05T06:00:00+00:00",
                       end="2026-06-05T12:00:00+00:00", seq=10)],
        )
        p0 = self.runtime.publish_feed_payload(original, mark_healthy=True)
        self.assertEqual(p0["effective_count"], 1)

        overlapping = payload(
            "epoch-overlap-bad",
            [raw_slot("HV-GUARD", start="2026-06-05T10:00:00+00:00",
                       end="2026-06-05T11:00:00+00:00", seq=11)],
        )
        p_bad = self.runtime.publish_feed_payload(overlapping, mark_healthy=True)
        self.assertEqual(p_bad["merge_rejected_count"], 1)
        self.assertEqual(p_bad["applied_count"], 0)
        codes = {r["error_code"] for r in p_bad["rejected"]}
        self.assertIn("ERR_OVERLAPPING_SLOT_WINDOW", codes)
        # The bad write did not grow the canonical schedule.
        self.assertEqual(p_bad["canonical_count"], 1)

        # Original morning shift is still retrieved.
        ids = {c["machine_id"] for c in self.runtime.search_fleet_payload(rice_morning_query())["candidates"]}
        self.assertIn("HV-GUARD", ids)

        # A normal back-to-back increment [12:00, 16:00) is accepted and usable.
        adjacent = payload(
            "epoch-adjacent-good",
            [raw_slot("HV-GUARD", start="2026-06-05T12:00:00+00:00",
                       end="2026-06-05T16:00:00+00:00", seq=12)],
        )
        p_ok = self.runtime.publish_feed_payload(adjacent, mark_healthy=True)
        self.assertEqual(p_ok["merge_rejected_count"], 0)
        self.assertEqual(p_ok["applied_count"], 1)
        self.assertEqual(p_ok["effective_count"], 2)
        pm = self.runtime.search_fleet_payload(
            rice_morning_query(
                query_id="guard-adjacent-pm",
                window_start="2026-06-05T13:00:00+00:00",
                window_end="2026-06-05T15:00:00+00:00",
            )
        )
        self.assertIn("HV-GUARD", {c["machine_id"] for c in pm["candidates"]})

    def test_stale_seq_writeback_rejected(self) -> None:
        self.runtime.publish_feed_payload(
            payload(
                "epoch-seq-base",
                [raw_slot("HV-SEQ", start="2026-06-05T06:00:00+00:00",
                           end="2026-06-05T12:00:00+00:00", seq=100)],
            ),
            mark_healthy=True,
        )
        stale = payload(
            "epoch-seq-stale",
            [raw_slot("HV-SEQ", start="2026-06-05T20:00:00+00:00",
                       end="2026-06-05T22:00:00+00:00", seq=50)],
        )
        p_stale = self.runtime.publish_feed_payload(stale, mark_healthy=True)
        self.assertEqual(p_stale["applied_count"], 0)
        self.assertIn("ERR_STALE_SEQ_NO", {r["error_code"] for r in p_stale["rejected"]})
        self.assertEqual(p_stale["canonical_count"], 1)

        # A newer-seq non-overlapping write is accepted.
        fresh = payload(
            "epoch-seq-fresh",
            [raw_slot("HV-SEQ", start="2026-06-05T12:00:00+00:00",
                       end="2026-06-05T18:00:00+00:00", seq=101)],
        )
        p_fresh = self.runtime.publish_feed_payload(fresh, mark_healthy=True)
        self.assertEqual(p_fresh["applied_count"], 1)
        self.assertEqual(p_fresh["effective_count"], 2)

    def test_republish_same_batch_is_idempotent(self) -> None:
        batch = payload(
            "epoch-idem",
            [
                raw_slot("HV-IDEM-A", seq=1),
                raw_slot("HV-IDEM-B", lat=LAT_SY + 0.01, lon=LON_SY + 0.01, seq=2),
            ],
        )
        p1 = self.runtime.publish_feed_payload(batch, mark_healthy=True)
        fp1 = p1["slot_fingerprint"]
        p2 = self.runtime.publish_feed_payload(batch, mark_healthy=True)
        self.assertEqual(p2["applied_count"], 0)
        self.assertEqual(p2["replayed_count"], 2)
        self.assertEqual(p2["canonical_count"], 2)
        self.assertEqual(p2["effective_count"], 2)
        self.assertEqual(p2["slot_fingerprint"], fp1)

    def test_pure_planner_blocks_overlap_against_canonical(self) -> None:
        existing = {
            ("HV-X", "2026-06-05T06:00:00+00:00", "2026-06-05T12:00:00+00:00"): CanonicalSlot(
                delta=HarvestSlotDelta(
                    machine_id="HV-X", model="M", operator_team="T", drive_type="crawler",
                    header_width_m=3.0, feed_rate_kg_s=8.0, crops=("rice",),
                    county_code=COUNTY_SHEYANG, lat=LAT_SY, lon=LON_SY,
                    reliability_score=0.9, seq_no=1,
                    window_start="2026-06-05T06:00:00+00:00",
                    window_end="2026-06-05T12:00:00+00:00",
                ),
                epoch_id="e1",
            )
        }
        incoming = [
            HarvestSlotDelta(
                machine_id="HV-X", model="M", operator_team="T", drive_type="crawler",
                header_width_m=3.0, feed_rate_kg_s=8.0, crops=("rice",),
                county_code=COUNTY_SHEYANG, lat=LAT_SY, lon=LON_SY,
                reliability_score=0.9, seq_no=2,
                window_start="2026-06-05T11:00:00+00:00",
                window_end="2026-06-05T13:00:00+00:00",
            )
        ]
        plan = plan_batch_merge(existing, incoming)
        self.assertEqual(plan.applied, ())
        self.assertEqual(len(plan.rejected), 1)
        self.assertEqual(plan.rejected[0].error_code, "ERR_OVERLAPPING_SLOT_WINDOW")


class TestRestartRecovery(unittest.TestCase):
    """Crash/restart must restore complete county shards with matching fingerprint/count."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="county-restart-")
        self.db_path = Path(self._tmp.name) / "restart.db"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _publish_two_generations(self) -> tuple[HarvesterIndexRuntime, dict, dict]:
        rt = HarvesterIndexRuntime(self.db_path)
        p1 = rt.publish_feed_payload(
            payload(
                "epoch-restart-am",
                [
                    raw_slot("HV-R-A", start="2026-06-05T06:00:00+00:00",
                              end="2026-06-05T12:00:00+00:00", seq=101),
                    raw_slot("HV-R-B", start="2026-06-05T06:00:00+00:00",
                              end="2026-06-05T12:00:00+00:00", seq=102),
                ],
            ),
            mark_healthy=True,
        )
        p2 = rt.publish_feed_payload(
            payload(
                "epoch-restart-pm",
                [
                    raw_slot("HV-R-A", start="2026-06-05T12:00:00+00:00",
                              end="2026-06-05T18:00:00+00:00", seq=201),
                    raw_slot("HV-R-C", start="2026-06-05T13:00:00+00:00",
                              end="2026-06-05T19:00:00+00:00", seq=202),
                    raw_slot("HV-R-D", county=COUNTY_FEICHENG, lat=LAT_FC, lon=LON_FC, seq=203),
                ],
            ),
            mark_healthy=True,
        )
        return rt, p1, p2

    def test_new_runtime_recovers_full_shards_and_fingerprint(self) -> None:
        rt1, _p1, p2 = self._publish_two_generations()
        before = rt1.search_fleet_payload(rice_morning_query(query_id="before-restart", top_k=10))
        before_ids = [c["machine_id"] for c in before["candidates"]]
        expected_fp = p2["slot_fingerprint"]
        expected_count = p2["effective_count"]
        del rt1  # drop the live process-equivalent runtime

        rt2 = HarvesterIndexRuntime(self.db_path)
        report = rt2.recovery_report
        self.assertEqual(report["recovered_slots"], expected_count)
        self.assertEqual(report["effective_count"], expected_count)
        self.assertEqual(report["fingerprint"], expected_fp)
        self.assertTrue(report["fingerprint_matches_manifest"])
        self.assertTrue(report["count_matches_manifest"])
        self.assertEqual(rt2.grid_shard.active_slot_fingerprint, expected_fp)
        self.assertEqual(len(rt2.grid_shard.export_shard_rows()), expected_count)

        after = rt2.search_fleet_payload(rice_morning_query(query_id="after-restart", top_k=10))
        after_ids = [c["machine_id"] for c in after["candidates"]]
        self.assertEqual(sorted(before_ids), sorted(after_ids))
        self.assertIn("HV-R-A", after_ids)
        self.assertIn("HV-R-B", after_ids)
        # Config hash binding survives restart.
        self.assertEqual(after["config_hash"], p2["swap"]["config_hash"])

        # Cross-county slot also recovered.
        fc = rt2.search_fleet_payload(
            {
                "query_id": "restart-feicheng",
                "crop": "rice",
                "county_code": COUNTY_FEICHENG,
                "lat": LAT_FC,
                "lon": LON_FC,
                "window_start": "2026-06-05T06:00:00+00:00",
                "window_end": "2026-06-05T12:00:00+00:00",
                "top_k": 5,
            }
        )
        # HV-R-D crops are rice by helper default and its window contains the query.
        self.assertIn("HV-R-D", {c["machine_id"] for c in fc["candidates"]})

    def test_recovery_applies_persisted_tombstone_and_blocks_resurrection(self) -> None:
        rt1, _p1, p2 = self._publish_two_generations()
        order = rt1.revert_fault_payload(
            {
                "machine_id": "HV-R-C",
                "fault_code": "CLUTCH_SLIP_CRITICAL",
                "reason": "Restart recovery tombstone test",
                "telemetry": {"clutch_slip_ratio": 0.47},
            }
        )
        self.assertTrue(order["permanent_tombstone"])
        del rt1

        rt2 = HarvesterIndexRuntime(self.db_path)
        # Tombstone table is reloaded and the faulty machine stays out of shards.
        self.assertTrue(rt2.grid_shard.is_tombstoned("HV-R-C"))
        rows = rt2.grid_shard.export_shard_rows()
        self.assertNotIn("HV-R-C", {row["machine_id"] for row in rows})
        ids = {
            c["machine_id"]
            for c in rt2.search_fleet_payload(rice_morning_query(query_id="after-tombstone-restart"))["candidates"]
        }
        self.assertNotIn("HV-R-C", ids)
        self.assertIn("HV-R-A", ids)
        self.assertIn("HV-R-B", ids)

        # Re-publishing the batch after restart must not resurrect the tombstoned machine.
        republish = rt2.publish_feed_payload(
            payload(
                "epoch-restart-pm",
                [
                    raw_slot("HV-R-A", start="2026-06-05T12:00:00+00:00",
                              end="2026-06-05T18:00:00+00:00", seq=201),
                    raw_slot("HV-R-C", start="2026-06-05T13:00:00+00:00",
                              end="2026-06-05T19:00:00+00:00", seq=202),
                ],
            ),
            mark_healthy=True,
        )
        self.assertEqual(republish["suppressed_by_tombstone"], 1)
        ids2 = {
            c["machine_id"]
            for c in rt2.search_fleet_payload(rice_morning_query(query_id="republish-no-resurrect"))["candidates"]
        }
        self.assertNotIn("HV-R-C", ids2)

    def test_restart_then_critical_revert_restores_historical_healthy_epoch(self) -> None:
        """After restart, a fault rollback to the healthy generation rebuilds its shards from disk."""
        rt1 = HarvesterIndexRuntime(self.db_path)
        rt1.publish_feed_payload(
            payload(
                "epoch-am-healthy",
                [
                    raw_slot("HV-RB-A", start="2026-06-05T06:00:00+00:00",
                              end="2026-06-05T12:00:00+00:00", seq=101),
                    raw_slot("HV-RB-B", start="2026-06-05T06:00:00+00:00",
                              end="2026-06-05T12:00:00+00:00", seq=102),
                ],
            ),
            mark_healthy=True,
        )
        rt1.publish_feed_payload(
            payload(
                "epoch-pm-staging",
                [
                    raw_slot("HV-RB-A", start="2026-06-05T12:00:00+00:00",
                              end="2026-06-05T18:00:00+00:00", seq=201),
                    raw_slot("HV-RB-BAD", start="2026-06-05T13:00:00+00:00",
                              end="2026-06-05T19:00:00+00:00", seq=202),
                ],
            ),
            mark_healthy=False,
        )
        del rt1

        rt2 = HarvesterIndexRuntime(self.db_path)
        order = rt2.revert_fault_payload(
            {
                "machine_id": "HV-RB-BAD",
                "fault_code": "CLUTCH_SLIP_CRITICAL",
                "reason": "Rollback after restart",
                "telemetry": {"clutch_slip_ratio": 0.55},
            }
        )
        self.assertEqual(order["active_epoch"], "epoch-am-healthy")
        self.assertTrue(order["permanent_tombstone"])
        ids = {
            c["machine_id"]
            for c in rt2.search_fleet_payload(rice_morning_query(query_id="restart-rollback-am"))["candidates"]
        }
        self.assertEqual(ids, {"HV-RB-A", "HV-RB-B"})
        # The staging-only afternoon generation is not served after the healthy rollback;
        # the tombstoned machine never appears in any window.
        pm = rt2.search_fleet_payload(
            rice_morning_query(
                query_id="restart-rollback-pm",
                window_start="2026-06-05T14:00:00+00:00",
                window_end="2026-06-05T17:00:00+00:00",
            )
        )
        pm_ids = {c["machine_id"] for c in pm["candidates"]}
        self.assertNotIn("HV-RB-BAD", pm_ids)
        self.assertNotIn("HV-RB-A", pm_ids)

    def test_http_server_restart_recovers_index(self) -> None:
        """Two server processes-in-process over the same DB: second server sees recovered slots."""
        db_path = str(self.db_path)

        def start_server():
            server = create_server(host="127.0.0.1", port=0, db_path=db_path)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            return server, thread, port

        def post_json(port: int, path: str, body: dict) -> dict:
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}{path}",
                data=json.dumps(body).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=5) as resp:
                return json.loads(resp.read().decode("utf-8"))

        server1, thread1, port1 = start_server()
        try:
            pub = post_json(
                port1,
                "/api/v1/harvester/feed/publish",
                payload(
                    "epoch-http-restart",
                    [raw_slot("HV-HTTP-1", seq=1), raw_slot("HV-HTTP-2", lat=LAT_SY + 0.02, lon=LON_SY, seq=2)],
                ),
            )
            self.assertEqual(pub["accepted_count"], 2)
            health = json.loads(
                urllib.request.urlopen(f"http://127.0.0.1:{port1}/healthz", timeout=5).read().decode()
            )
            self.assertEqual(health["effective_slot_count"], 2)
            self.assertTrue(health["slot_fingerprint"])
        finally:
            server1.shutdown()
            server1.server_close()
            thread1.join(timeout=3)

        server2, thread2, port2 = start_server()
        try:
            health2 = json.loads(
                urllib.request.urlopen(f"http://127.0.0.1:{port2}/healthz", timeout=5).read().decode()
            )
            self.assertEqual(health2["effective_slot_count"], 2)
            self.assertEqual(health2["recovery"]["recovered_slots"], 2)
            search = post_json(
                port2,
                "/api/v1/harvester/fleet/search",
                rice_morning_query(query_id="http-after-restart"),
            )
            self.assertFalse(search["degraded"])
            self.assertEqual({c["machine_id"] for c in search["candidates"]}, {"HV-HTTP-1", "HV-HTTP-2"})
        finally:
            server2.shutdown()
            server2.server_close()
            thread2.join(timeout=3)


class TestCanonicalRepository(unittest.TestCase):
    """Direct repository contract for the canonical slot table."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="county-repo-")
        self.db = HarvestWalDB(Path(self._tmp.name) / "repo.db")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_upsert_is_keyed_by_machine_and_window_and_reloads(self) -> None:
        row = raw_slot("HV-REPO", seq=7)
        self.db.upsert_county_slots(
            [
                {
                    "machine_id": "HV-REPO",
                    "window_start": row["window_start"],
                    "window_end": row["window_end"],
                    "county_code": COUNTY_SHEYANG,
                    "shard_id": f"{COUNTY_SHEYANG}:g135_481",
                    "seq_no": 7,
                    "epoch_id": "epoch-repo",
                    "payload": row,
                }
            ]
        )
        self.assertEqual(self.db.count_county_slots(), 1)
        # Upsert same key with newer seq updates in place (no row growth).
        row2 = dict(row, seq_no=8)
        self.db.upsert_county_slots(
            [
                {
                    "machine_id": "HV-REPO",
                    "window_start": row2["window_start"],
                    "window_end": row2["window_end"],
                    "county_code": COUNTY_SHEYANG,
                    "shard_id": f"{COUNTY_SHEYANG}:g135_481",
                    "seq_no": 8,
                    "epoch_id": "epoch-repo-2",
                    "payload": row2,
                }
            ]
        )
        self.assertEqual(self.db.count_county_slots(), 1)
        loaded = self.db.list_county_slots()
        self.assertEqual(len(loaded), 1)
        self.assertEqual(loaded[0]["seq_no"], 8)
        self.assertEqual(loaded[0]["payload"]["seq_no"], 8)


if __name__ == "__main__":
    unittest.main()
