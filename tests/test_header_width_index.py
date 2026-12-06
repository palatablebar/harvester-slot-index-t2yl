"""Unit tests for M2 header_width_index (including  explicit rule priority arbitration)."""

from __future__ import annotations

import json
import unittest
from pathlib import Path

from harvester_slot_index.combine_feed_parser.contracts import HarvestSlotDelta
from harvester_slot_index.header_width_index import HeaderWidthIndexService, WidthQuerySpec

POLICY_PATH = Path(__file__).resolve().parents[1] / "configs" / "harvester_policies.json"


def _make_delta(
    machine_id: str,
    drive_type: str,
    width: float,
    feed_rate: float,
    crops: tuple[str, ...],
    county: str,
) -> HarvestSlotDelta:
    return HarvestSlotDelta(
        machine_id=machine_id,
        model="Test-Harvester",
        operator_team="Test-Unit",
        drive_type=drive_type,
        header_width_m=width,
        feed_rate_kg_s=feed_rate,
        crops=crops,
        county_code=county,
        lat=33.78,
        lon=120.26,
        reliability_score=0.95,
        seq_no=1,
        window_start="2026-06-05T06:00:00+00:00",
        window_end="2026-06-05T14:00:00+00:00",
    )


class TestHeaderWidthIndex(unittest.TestCase):
    """Independent tests for width/feed inverted postings and rule arbitration."""

    def setUp(self) -> None:
        self.policies = json.loads(POLICY_PATH.read_text(encoding="utf-8"))
        self.service = HeaderWidthIndexService(self.policies)

    def test_high_priority_paddy_crawler_lock_overrides_promo_rule(self) -> None:
        """Priority-100 paddy crawler lock suppresses priority-20 wheeled promo rule."""
        wheeled_rice = _make_delta("HV-WHEELED-RICE", "wheeled", 6.5, 12.0, ("rice",), "320924")
        crawler_rice = _make_delta("HV-CRAWLER-RICE", "crawler", 3.0, 8.0, ("rice",), "320924")
        seg = self.service.build_segment("epoch-r1", [wheeled_rice, crawler_rice])

        results = self.service.search_segment(seg, WidthQuerySpec(crop="rice", county_code="320924"))
        self.assertEqual([entry.delta.machine_id for entry, _ in results], ["HV-CRAWLER-RICE"])

        wheeled_entry = next(iter(p for p in seg.postings.values() if p.delta.machine_id == "HV-WHEELED-RICE"))
        wheeled_eval = self.service.evaluate_posting(WidthQuerySpec(crop="rice", county_code="320924"), wheeled_entry)
        self.assertFalse(wheeled_eval.eligible)
        self.assertTrue(any(c.winning_rule_id == "R-PADDY-CRAWLER-LOCK" for c in wheeled_eval.conflicts))

    def test_rule_order_independence(self) -> None:
        """Reversing rule list insertion order yields identical priority arbitration."""
        reversed_policies = {"width_band_rules": list(reversed(self.policies["width_band_rules"]))}
        alt_service = HeaderWidthIndexService(reversed_policies)

        crawler = _make_delta("HV-C1", "crawler", 3.2, 8.2, ("rice",), "320924")
        seg = self.service.build_segment("epoch-r2", [crawler])
        entry = next(iter(seg.postings.values()))

        q = WidthQuerySpec(crop="rice", county_code="320924")
        res_a = self.service.evaluate_posting(q, entry)
        res_b = alt_service.evaluate_posting(q, entry)
        self.assertEqual(res_a, res_b)

    def test_terrace_county_width_cap_filters_wide_headers(self) -> None:
        """County 370983 terrace width cap (<= 4.8m) rejects 5.4m wheat harvester."""
        wide_wheat = _make_delta("HV-WIDE", "wheeled", 5.4, 10.5, ("wheat",), "370983")
        fit_wheat = _make_delta("HV-FIT", "wheeled", 4.6, 10.5, ("wheat",), "370983")
        seg = self.service.build_segment("epoch-r3", [wide_wheat, fit_wheat])

        results = self.service.search_segment(seg, WidthQuerySpec(crop="wheat", county_code="370983"))
        self.assertEqual([entry.delta.machine_id for entry, _ in results], ["HV-FIT"])

    def test_wheat_wide_boost_applies_in_unrestricted_plain_county(self) -> None:
        """Plain county 411481 applies R-WHEAT-WIDE-BOOST (1.25x) for >= 5.0m wheat headers."""
        wide_plain = _make_delta("HV-PLAIN-72", "wheeled", 7.2, 14.0, ("wheat",), "411481")
        seg = self.service.build_segment("epoch-r4", [wide_plain])
        results = self.service.search_segment(seg, WidthQuerySpec(crop="wheat", county_code="411481"))
        self.assertEqual(len(results), 1)
        self.assertAlmostEqual(results[0][1].effective_boost, 1.25)

    def test_inverted_posting_bands_and_feed_tiers(self) -> None:
        """Segment classifies width bands and feed tiers accurately across postings."""
        deltas = [
            _make_delta("HV-NARROW", "crawler", 2.6, 6.8, ("rice",), "320924"),
            _make_delta("HV-ULTRA", "wheeled", 7.2, 14.0, ("wheat",), "411481"),
        ]
        seg = self.service.build_segment("epoch-r5", deltas)
        self.assertIn("narrow_lt_3m", seg.by_width_band)
        self.assertIn("ultra_gt_7m", seg.by_width_band)
        self.assertIn("light_lt_7_5kgs", seg.by_feed_tier)
        self.assertIn("heavy_gt_11kgs", seg.by_feed_tier)

    def test_update_rules_and_min_feed_rate_filter(self) -> None:
        """Updating policy rules and querying min_feed_rate_kg_s filters postings cleanly."""
        d1 = _make_delta("HV-LIGHT", "wheeled", 4.0, 6.5, ("corn",), "411481")
        d2 = _make_delta("HV-HEAVY", "wheeled", 6.0, 13.0, ("corn",), "411481")
        seg = self.service.build_segment("epoch-r6", [d1, d2])
        self.service.update_rules([])
        res = self.service.search_segment(seg, WidthQuerySpec(crop="corn", min_feed_rate_kg_s=10.0))
        self.assertEqual([e.delta.machine_id for e, _ in res], ["HV-HEAVY"])


if __name__ == "__main__":
    unittest.main()
