"""Unit tests for M1 combine_feed_parser (including  half-open window checks)."""

from __future__ import annotations

import json
import unittest
from pathlib import Path

from harvester_slot_index.combine_feed_parser import (
    CombineFeedParserService,
    SlotWindowError,
    intervals_overlap,
    normalize_iso_utc,
    parse_slot_window,
    slot_contains_timestamp,
)

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"


class TestCombineFeedParser(unittest.TestCase):
    """Independent tests for feed scanning, cleaning, and half-open [start, end) invariants."""

    def setUp(self) -> None:
        self.service = CombineFeedParserService()

    def test_half_open_boundary_and_adjacent_slots(self) -> None:
        """[start, end) excludes end and treats back-to-back slots as non-overlapping."""
        s1, e1 = parse_slot_window("2026-06-05T08:00:00+00:00", "2026-06-05T12:00:00+00:00")
        s2, e2 = parse_slot_window("2026-06-05T12:00:00+00:00", "2026-06-05T16:00:00+00:00")
        self.assertFalse(intervals_overlap(s1, e1, s2, e2))
        self.assertTrue(slot_contains_timestamp(s1, e1, s1))
        self.assertFalse(slot_contains_timestamp(s1, e1, e1))
        self.assertTrue(slot_contains_timestamp(s2, e2, normalize_iso_utc("2026-06-05T12:00:00Z")))

    def test_rejects_zero_width_and_inverted_windows(self) -> None:
        """Zero-width (start == end) and inverted (start > end) windows raise SlotWindowError."""
        with self.assertRaises(SlotWindowError) as zero_ctx:
            parse_slot_window("2026-06-05T10:00:00+00:00", "2026-06-05T10:00:00+00:00")
        self.assertEqual(zero_ctx.exception.code, "ERR_INVALID_HALF_OPEN_WINDOW")

        with self.assertRaises(SlotWindowError) as inv_ctx:
            parse_slot_window("2026-06-05T15:00:00+00:00", "2026-06-05T11:00:00+00:00")
        self.assertEqual(inv_ctx.exception.code, "ERR_INVALID_HALF_OPEN_WINDOW")

    def test_naive_timestamp_normalized_to_utc(self) -> None:
        """Naive ISO timestamps are normalized to UTC while preserving instant equivalence."""
        naive_dt = normalize_iso_utc("2026-06-05T08:30:00")
        offset_dt = normalize_iso_utc("2026-06-05T16:30:00+08:00")
        self.assertEqual(naive_dt, offset_dt)

    def test_ingest_valid_fleet_pool_fixture(self) -> None:
        """All records in harvester_fleet_pool.json ingest cleanly with zero rejections."""
        payload = json.loads((SAMPLE_DIR / "harvester_fleet_pool.json").read_text(encoding="utf-8"))
        batch = self.service.ingest_feed(payload)
        self.assertEqual(batch.epoch_id, "epoch-20260605-001")
        self.assertEqual(len(batch.accepted), 8)
        self.assertEqual(len(batch.rejected), 0)

    def test_dirty_feed_rejects_corrupted_and_overlapping_events(self) -> None:
        """Dirty events (zero window, inverted, out-of-geo, negative width, overlap) are isolated."""
        payload = json.loads((SAMPLE_DIR / "dirty_harvester_events.json").read_text(encoding="utf-8"))
        batch = self.service.ingest_feed(payload)
        self.assertEqual(len(batch.accepted), 1)
        self.assertEqual(batch.accepted[0].machine_id, "HV-OVERLAP-01")
        codes = {r.error_code for r in batch.rejected}
        self.assertIn("ERR_INVALID_HALF_OPEN_WINDOW", codes)
        self.assertIn("ERR_OVERLAPPING_SLOT_WINDOW", codes)
        self.assertIn("ERR_INVALID_DELTA_FIELD", codes)

    def test_deduplication_keeps_highest_sequence_number(self) -> None:
        """Duplicate (machine_id, window_start, window_end) entries keep the higher seq_no."""
        payload = {
            "epoch_id": "epoch-dedup-test",
            "deltas": [
                {
                    "machine_id": "HV-3709-001",
                    "drive_type": "wheeled",
                    "header_width_m": 4.8,
                    "feed_rate_kg_s": 9.5,
                    "crops": ["wheat"],
                    "county_code": "370983",
                    "lat": 36.18,
                    "lon": 116.77,
                    "seq_no": 10,
                    "window_start": "2026-06-05T08:00:00+00:00",
                    "window_end": "2026-06-05T12:00:00+00:00",
                },
                {
                    "machine_id": "HV-3709-001",
                    "drive_type": "wheeled",
                    "header_width_m": 5.4,
                    "feed_rate_kg_s": 10.5,
                    "crops": ["wheat"],
                    "county_code": "370983",
                    "lat": 36.18,
                    "lon": 116.77,
                    "seq_no": 25,
                    "window_start": "2026-06-05T08:00:00+00:00",
                    "window_end": "2026-06-05T12:00:00+00:00",
                },
            ],
        }
        batch = self.service.ingest_feed(payload)
        self.assertEqual(batch.deduplicated_count, 1)
        self.assertEqual(len(batch.accepted), 1)
        self.assertEqual(batch.accepted[0].seq_no, 25)
        self.assertEqual(batch.accepted[0].header_width_m, 5.4)


if __name__ == "__main__":
    unittest.main()
