"""End-to-end integration tests for CLI, runtime pipeline, config_hash propagation, and HTTP API."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from harvester_slot_index.cli import HarvesterIndexRuntime, load_json_file
from harvester_slot_index.server import create_server

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = PROJECT_ROOT / "sample_data"


class TestEndToEndHarvesterIndex(unittest.TestCase):
    """End-to-end tests covering full workflow, multi-module config_hash sync, CLI, and HTTP server."""

    def test_full_publish_search_and_fault_revert_workflow(self) -> None:
        """Full runtime workflow publishes fleet, searches, reverts bad machine, and prevents resurrection."""
        with tempfile.TemporaryDirectory(prefix="e2e-flow-") as tmp:
            runtime = HarvesterIndexRuntime(Path(tmp) / "e2e.db")
            pool = load_json_file(SAMPLE_DIR / "harvester_fleet_pool.json")
            deltas = load_json_file(SAMPLE_DIR / "county_slot_deltas.json")

            pub1 = runtime.publish_feed_payload(pool, mark_healthy=True)
            self.assertEqual(pub1["accepted_count"], 8)
            pub2 = runtime.publish_feed_payload(deltas, mark_healthy=False)
            self.assertEqual(pub2["accepted_count"], 4)

            search_before = runtime.search_fleet_payload(
                {
                    "query_id": "e2e-rice",
                    "crop": "rice",
                    "county_code": "320924",
                    "lat": 33.78,
                    "lon": 120.26,
                    "window_start": "2026-06-05T08:00:00+00:00",
                    "window_end": "2026-06-05T12:00:00+00:00",
                    "top_k": 5,
                }
            )
            ids_before = {c["machine_id"] for c in search_before["candidates"]}
            self.assertIn("HV-3209-009", ids_before)

            revert_res = runtime.revert_fault_payload(
                {
                    "machine_id": "HV-3209-009",
                    "fault_code": "CLUTCH_SLIP_CRITICAL",
                    "reason": "E2E clutch slip test",
                    "telemetry": {"clutch_slip_ratio": 0.48},
                }
            )
            self.assertEqual(revert_res["active_epoch"], "epoch-20260605-001")

            # Re-publishing deltas must NOT resurrect tombstoned HV-3209-009
            pub3 = runtime.publish_feed_payload(deltas, mark_healthy=True)
            self.assertGreaterEqual(pub3["swap"]["revision"], 4)
            search_after = runtime.search_fleet_payload(
                {
                    "query_id": "e2e-rice-after",
                    "crop": "rice",
                    "county_code": "320924",
                    "lat": 33.78,
                    "lon": 120.26,
                    "window_start": "2026-06-05T08:00:00+00:00",
                    "window_end": "2026-06-05T12:00:00+00:00",
                    "top_k": 5,
                }
            )
            ids_after = {c["machine_id"] for c in search_after["candidates"]}
            self.assertNotIn("HV-3209-009", ids_after)

    def test_config_hash_propagates_across_three_modules(self) -> None:
        """Publish and rollback keep config_hash synchronized across M3, M6, and M7."""
        with tempfile.TemporaryDirectory(prefix="e2e-hash-") as tmp:
            runtime = HarvesterIndexRuntime(Path(tmp) / "hash.db")
            pool = load_json_file(SAMPLE_DIR / "harvester_fleet_pool.json")
            pub = runtime.publish_feed_payload(pool, mark_healthy=True)
            h1 = pub["swap"]["config_hash"]
            self.assertEqual(runtime.grid_shard.active_config_hash, h1)
            self.assertEqual(runtime.retriever.active_config_hash, h1)
            self.assertEqual(runtime.audit.active_config_hash, h1)

            rev = runtime.revert_fault_payload(
                {"machine_id": "HV-3209-005", "fault_code": "HYDRAULIC_PUMP_FAIL", "reason": "Hose burst"}
            )
            h2 = rev["config_hash"]
            self.assertNotEqual(h1, h2)
            self.assertEqual(runtime.grid_shard.active_config_hash, h2)
            self.assertEqual(runtime.retriever.active_config_hash, h2)
            self.assertEqual(runtime.audit.active_config_hash, h2)

    def test_cli_demo_outputs_valid_json(self) -> None:
        """CLI `demo` command exits 0 and emits valid structured JSON."""
        proc = subprocess.run(
            [sys.executable, "-m", "harvester_slot_index.cli", "demo"],
            cwd=str(PROJECT_ROOT),
            env={"PYTHONPATH": str(PROJECT_ROOT / "src"), "PATH": ""},
            capture_output=True,
            text=True,
            check=True,
        )
        data = json.loads(proc.stdout)
        self.assertEqual(data["mode"], "demo")
        self.assertEqual(data["wal_journal_mode"], "wal")
        self.assertEqual(
            len(set(data["synced_config_hash"].values())),
            1,
        )

    def test_cli_degraded_outputs_valid_json(self) -> None:
        """CLI `degraded` command verifies , , , and  under dirty input."""
        proc = subprocess.run(
            [sys.executable, "-m", "harvester_slot_index.cli", "degraded"],
            cwd=str(PROJECT_ROOT),
            env={"PYTHONPATH": str(PROJECT_ROOT / "src"), "PATH": ""},
            capture_output=True,
            text=True,
            check=True,
        )
        data = json.loads(proc.stdout)
        self.assertEqual(data["mode"], "degraded")
        self.assertTrue(data["empty_candidate_search"]["degraded"])
        self.assertTrue(data["optimistic_lock_conflict_caught"])
        self.assertTrue(data["stale_config_hash_caught"])

    def test_live_http_server_publish_search_revert_audit(self) -> None:
        """Live ThreadingHTTPServer on ephemeral port 0 serves healthz, routes, publish, search, revert, audit."""
        with tempfile.TemporaryDirectory(prefix="e2e-http-") as tmp:
            server = create_server(host="127.0.0.1", port=0, db_path=str(Path(tmp) / "http.db"))
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                with urllib.request.urlopen(f"{base}/healthz", timeout=5) as resp:
                    self.assertEqual(resp.status, 200)
                    health = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(health["status"], "ok")

                with urllib.request.urlopen(f"{base}/routes", timeout=5) as resp:
                    routes = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(len(routes["routes"]), 6)

                pool = load_json_file(SAMPLE_DIR / "harvester_fleet_pool.json")
                req_pub = urllib.request.Request(
                    f"{base}/api/v1/harvester/feed/publish",
                    data=json.dumps(pool).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req_pub, timeout=5) as resp:
                    pub_out = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(pub_out["accepted_count"], 8)

                req_search = urllib.request.Request(
                    f"{base}/api/v1/harvester/fleet/search",
                    data=json.dumps(
                        {
                            "query_id": "http-q1",
                            "crop": "wheat",
                            "county_code": "411481",
                            "lat": 33.93,
                            "lon": 116.45,
                            "window_start": "2026-06-05T07:00:00+00:00",
                            "window_end": "2026-06-05T11:00:00+00:00",
                        }
                    ).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req_search, timeout=5) as resp:
                    search_out = json.loads(resp.read().decode("utf-8"))
                    self.assertFalse(search_out["degraded"])
                    self.assertGreaterEqual(search_out["total_candidates"], 1)

                req_rev = urllib.request.Request(
                    f"{base}/api/v1/harvester/fault/revert",
                    data=json.dumps(
                        {
                            "machine_id": "HV-4114-003",
                            "fault_code": "CLUTCH_SLIP_CRITICAL",
                            "reason": "HTTP fault test",
                        }
                    ).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req_rev, timeout=5) as resp:
                    rev_out = json.loads(resp.read().decode("utf-8"))
                    self.assertTrue(rev_out["permanent_tombstone"])

                with urllib.request.urlopen(f"{base}/api/v1/harvester/audit/recent?limit=5", timeout=5) as resp:
                    audit_out = json.loads(resp.read().decode("utf-8"))
                    self.assertGreaterEqual(len(audit_out["events"]), 2)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=3)

    def test_http_server_returns_409_on_optimistic_revision_conflict(self) -> None:
        """Live HTTP publish returns HTTP 409 Conflict when expected_revision is stale."""
        with tempfile.TemporaryDirectory(prefix="e2e-http-409-") as tmp:
            server = create_server(host="127.0.0.1", port=0, db_path=str(Path(tmp) / "http409.db"))
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                pool = load_json_file(SAMPLE_DIR / "harvester_fleet_pool.json")
                pool["expected_revision"] = 99
                req = urllib.request.Request(
                    f"{base}/api/v1/harvester/feed/publish",
                    data=json.dumps(pool).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(req, timeout=5)
                self.assertEqual(ctx.exception.code, 409)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
