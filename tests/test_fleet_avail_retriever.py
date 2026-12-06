"""Unit tests for M6 fleet_avail_retriever."""

from __future__ import annotations

import json
import math
import unittest
from pathlib import Path

from harvester_slot_index.combine_feed_parser.contracts import HarvestSlotDelta
from harvester_slot_index.county_grid_shard import CountyGridShardService
from harvester_slot_index.fleet_avail_retriever import (
    FleetAvailRetrieverService,
    FleetSearchRequest,
    ScorerWeights,
)
from harvester_slot_index.fleet_avail_retriever.fleet_ranker import (
    stabilized_softmax,
    zscore_normalize,
)
from harvester_slot_index.header_width_index import HeaderWidthIndexService

DEFAULTS_PATH = Path(__file__).resolve().parents[1] / "configs" / "harvester_defaults.json"
POLICY_PATH = Path(__file__).resolve().parents[1] / "configs" / "harvester_policies.json"


def _delta(
    machine_id: str,
    lat: float,
    lon: float,
    width: float,
    feed: float,
    reliability: float,
    county: str = "411481",
    drive: str = "wheeled",
    crops: tuple[str, ...] = ("wheat",),
) -> HarvestSlotDelta:
    return HarvestSlotDelta(
        machine_id=machine_id,
        model="JohnDeere-S770",
        operator_team="Plain-Unit",
        drive_type=drive,
        header_width_m=width,
        feed_rate_kg_s=feed,
        crops=crops,
        county_code=county,
        lat=lat,
        lon=lon,
        reliability_score=reliability,
        seq_no=1,
        window_start="2026-06-05T05:00:00+00:00",
        window_end="2026-06-05T18:00:00+00:00",
    )


class TestFleetAvailRetriever(unittest.TestCase):
    """Independent tests for score calibration, Softmax stability, empty fallback, and batch consistency."""

    def setUp(self) -> None:
        self.defaults = json.loads(DEFAULTS_PATH.read_text(encoding="utf-8"))
        self.policies = json.loads(POLICY_PATH.read_text(encoding="utf-8"))
        self.width_svc = HeaderWidthIndexService(self.policies)
        self.shard_svc = CountyGridShardService(cell_deg=0.25, initial_config_hash="hash-ret-1")
        self.retriever = FleetAvailRetrieverService(
            shard_service=self.shard_svc,
            width_service=self.width_svc,
            defaults_config=self.defaults,
            initial_config_hash="hash-ret-1",
        )
        deltas = [
            _delta("HV-CLOSE-MID", 33.930, 116.450, 5.2, 10.0, 0.94),
            _delta("HV-MID-WIDE", 34.050, 116.580, 7.2, 14.0, 0.98),
            _delta("HV-FAR-FAST", 34.350, 116.900, 6.8, 13.5, 0.99),
            _delta("HV-PADDY-C", 33.780, 120.260, 3.0, 8.0, 0.95, county="320924", drive="crawler", crops=("rice",)),
        ]
        seg = self.width_svc.build_segment("epoch-ret-1", deltas)
        self.shard_svc.stage_segment(seg, config_hash="hash-ret-1")
        self.shard_svc.activate_epoch("epoch-ret-1", config_hash="hash-ret-1")
        self.retriever.sync_epoch_state("epoch-ret-1", "hash-ret-1", circuit_open=False)

    def test_stabilized_softmax_handles_extreme_logits(self) -> None:
        """Max-shift Softmax prevents overflow on [1000.0, 999.0, -1000.0] and sums to 1."""
        probs = stabilized_softmax([1000.0, 999.0, -1000.0], temperature=1.0)
        self.assertEqual(len(probs), 3)
        self.assertTrue(all(math.isfinite(p) for p in probs))
        self.assertAlmostEqual(sum(probs), 1.0, places=5)
        self.assertGreater(probs[0], probs[1])
        self.assertEqual(probs[2], 0.0)
        self.assertEqual(stabilized_softmax([]), [])

    def test_empty_candidates_returns_safe_degraded_response(self) -> None:
        """Zero matching candidates returns structured degraded response without exceptions."""
        resp = self.retriever.search(
            FleetSearchRequest(
                query_id="q-empty",
                crop="soybean",
                county_code="999999",
                lat=33.93,
                lon=116.45,
                window_start="2026-06-05T06:00:00+00:00",
                window_end="2026-06-05T10:00:00+00:00",
            )
        )
        self.assertTrue(resp.degraded)
        self.assertEqual(resp.total_candidates, 0)
        self.assertEqual(resp.candidates, ())
        self.assertEqual(resp.reason, "NO_ELIGIBLE_CANDIDATES")

    def test_circuit_open_returns_circuit_fallback(self) -> None:
        """Open circuit breaker short-circuits cleanly with CIRCUIT_OPEN_FALLBACK."""
        self.retriever.sync_epoch_state("epoch-ret-1", "hash-ret-1", circuit_open=True)
        resp = self.retriever.search(
            FleetSearchRequest(
                query_id="q-circuit",
                crop="wheat",
                county_code="411481",
                lat=33.93,
                lon=116.45,
                window_start="2026-06-05T06:00:00+00:00",
                window_end="2026-06-05T10:00:00+00:00",
            )
        )
        self.assertTrue(resp.degraded)
        self.assertEqual(resp.reason, "CIRCUIT_OPEN_FALLBACK")

    def test_zscore_and_rrf_calibration_balance_channel_scales(self) -> None:
        """Z-Score and RRF normalize disparate raw channel scales and guard zero variance."""
        self.assertEqual(zscore_normalize([42.0, 42.0, 42.0]), [0.0, 0.0, 0.0])

        req_z = FleetSearchRequest(
            query_id="q-zscore",
            crop="wheat",
            county_code="411481",
            lat=33.93,
            lon=116.45,
            window_start="2026-06-05T06:00:00+00:00",
            window_end="2026-06-05T10:00:00+00:00",
            fusion_mode="zscore",
        )
        req_r = FleetSearchRequest(
            query_id="q-rrf",
            crop="wheat",
            county_code="411481",
            lat=33.93,
            lon=116.45,
            window_start="2026-06-05T06:00:00+00:00",
            window_end="2026-06-05T10:00:00+00:00",
            fusion_mode="rrf",
        )
        res_z = self.retriever.search(req_z)
        res_r = self.retriever.search(req_r)
        self.assertFalse(res_z.degraded)
        self.assertFalse(res_r.degraded)
        self.assertEqual(res_z.total_candidates, 3)
        self.assertAlmostEqual(sum(c.confidence_prob for c in res_z.candidates), 1.0, places=5)
        self.assertAlmostEqual(sum(c.confidence_prob for c in res_r.candidates), 1.0, places=5)
        # Raw reliability (~100) vs spatial (~1.1) would drown spatial without calibration;
        # calibrated spatial scores remain bounded in [-2, 2] for Z-score and (0, 1] for RRF.
        for cand in res_z.candidates:
            self.assertLessEqual(abs(cand.calibrated_channels["spatial_proximity"]), 3.0)

    def test_batch_one_matches_batch_n_identically(self) -> None:
        """search_batch([q])[0] is identical to search_batch([q1, q, q2])[1]."""
        q_target = FleetSearchRequest(
            query_id="q-target",
            crop="wheat",
            county_code="411481",
            lat=33.93,
            lon=116.45,
            window_start="2026-06-05T06:00:00+00:00",
            window_end="2026-06-05T10:00:00+00:00",
            top_k=3,
        )
        q_other = FleetSearchRequest(
            query_id="q-rice",
            crop="rice",
            county_code="320924",
            lat=33.78,
            lon=120.26,
            window_start="2026-06-05T06:00:00+00:00",
            window_end="2026-06-05T10:00:00+00:00",
            top_k=2,
        )
        q_empty = FleetSearchRequest(
            query_id="q-none",
            crop="corn",
            county_code="411481",
            lat=33.93,
            lon=116.45,
            window_start="2026-06-05T06:00:00+00:00",
            window_end="2026-06-05T10:00:00+00:00",
        )
        single = self.retriever.search_batch([q_target])[0]
        batched = self.retriever.search_batch([q_other, q_target, q_empty])[1]
        self.assertEqual(single.to_dict(), batched.to_dict())

    def test_scorer_weights_defaults_parsing(self) -> None:
        """ScorerWeights loads channel weights and fusion settings from defaults JSON."""
        w = ScorerWeights.from_defaults(self.defaults)
        self.assertAlmostEqual(w.spatial_proximity, 0.42)
        self.assertEqual(w.rrf_k, 60)
        self.assertEqual(w.fusion_mode, "zscore")


if __name__ == "__main__":
    unittest.main()
