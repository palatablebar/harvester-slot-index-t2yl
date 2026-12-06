"""CLI entrypoint and runtime orchestrator for harvester_slot_index."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from pathlib import Path
from typing import Any

from harvester_slot_index.clutch_fault_revert import (
    ClutchFaultRevertService,
    FaultReport,
    FaultTelemetry,
)
from harvester_slot_index.combine_feed_parser import CombineFeedParserService
from harvester_slot_index.core import HarvestWalDB
from harvester_slot_index.county_grid_shard import ConfigHashMismatchError, CountyGridShardService
from harvester_slot_index.fleet_avail_retriever import FleetAvailRetrieverService, FleetSearchRequest
from harvester_slot_index.harvest_epoch_swap import (
    EpochConflictError,
    EpochDescriptor,
    HarvestEpochSwapService,
)
from harvester_slot_index.harvest_sync_audit import HarvestSyncAuditService
from harvester_slot_index.header_width_index import HeaderWidthIndexService


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def load_json_file(path: str | Path) -> dict[str, Any]:
    with Path(path).open("r", encoding="utf-8") as handle:
        return json.load(handle)


def load_runtime_configs(config_dir: str | Path | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    cfg_root = Path(config_dir or os.environ.get("HARVEST_CONFIG_DIR") or (_project_root() / "configs"))
    defaults_path = cfg_root / "harvester_defaults.json"
    policies_path = cfg_root / "harvester_policies.json"
    defaults = load_json_file(defaults_path) if defaults_path.is_file() else {}
    policies = load_json_file(policies_path) if policies_path.is_file() else {}
    return defaults, policies


class HarvesterIndexRuntime:
    """Wires M1..M7 into a single thread-safe incremental indexing and fault-revert runtime."""

    def __init__(
        self,
        db_path: str | Path,
        config_dir: str | Path | None = None,
    ) -> None:
        self.defaults_config, self.policy_config = load_runtime_configs(config_dir)
        self.wal_db = HarvestWalDB(db_path)
        state = self.wal_db.get_epoch_state()
        init_hash = str(state["config_hash"])

        self.feed_parser = CombineFeedParserService(self.defaults_config)
        self.width_index = HeaderWidthIndexService(self.policy_config)
        self.grid_shard = CountyGridShardService(
            cell_deg=float(self.defaults_config.get("grid_cell_deg", 0.25)),
            initial_config_hash=init_hash,
            slot_repository=self.wal_db,
        )
        self.grid_shard.sync_tombstones(self.wal_db.list_tombstones())
        # Crash/restart recovery: rebuild complete county shards from the canonical
        # cumulative slot table and bind them to the persisted active epoch pointer.
        history = self.wal_db.get_epoch_history(str(state["active_epoch"]))
        self.recovery_report = self.grid_shard.restore_persisted_slots(
            active_epoch=str(state["active_epoch"]),
            config_hash=init_hash,
            circuit_open=bool(state["circuit_open"]),
            manifest=(history or {}).get("manifest") if history else None,
        )

        self.retriever = FleetAvailRetrieverService(
            shard_service=self.grid_shard,
            width_service=self.width_index,
            defaults_config=self.defaults_config,
            initial_config_hash=init_hash,
        )
        self.audit = HarvestSyncAuditService(self.wal_db, initial_config_hash=init_hash)
        self.epoch_swap = HarvestEpochSwapService(
            wal_db=self.wal_db,
            shard_service=self.grid_shard,
            retriever_service=self.retriever,
            audit_service=self.audit,
        )
        self.fault_revert = ClutchFaultRevertService(
            wal_db=self.wal_db,
            shard_service=self.grid_shard,
            epoch_swap_service=self.epoch_swap,
            audit_service=self.audit,
            policy_config=self.policy_config,
        )

    def publish_feed_payload(
        self,
        payload: dict[str, Any],
        expected_revision: int | None = None,
        mark_healthy: bool = True,
    ) -> dict[str, Any]:
        """Parse feed, merge into cumulative county slots, rebuild shards, and swap WAL epoch."""
        parsed = self.feed_parser.ingest_feed(payload)
        config_hash = self.epoch_swap.derive_config_hash(
            self.defaults_config,
            self.policy_config,
            parsed.epoch_id,
        )
        # Cumulative merge: unchanged shifts of machines absent from this batch are kept,
        # and cross-batch overlap / stale-seq writebacks are isolated as rejections.
        merge = self.grid_shard.merge_feed_slots(
            deltas=parsed.accepted,
            epoch_id=parsed.epoch_id,
            config_hash=config_hash,
        )
        snapshot = merge.snapshot
        shard_rows = self.grid_shard.export_shard_rows(parsed.epoch_id)
        descriptor = EpochDescriptor(
            epoch_id=parsed.epoch_id,
            config_hash=config_hash,
            posting_count=snapshot.total_postings,
            shard_count=len(snapshot.shards),
            suppressed_tombstones=snapshot.suppressed_by_tombstone,
            note=f"Ingested {len(parsed.accepted)} slots, rejected {len(parsed.rejected)}; "
            f"cumulative effective {snapshot.total_postings}",
            slot_fingerprint=merge.fingerprint,
        )
        swap_result = self.epoch_swap.publish_epoch(
            descriptor=descriptor,
            expected_revision=expected_revision,
            shard_rows=shard_rows,
            mark_healthy=mark_healthy,
        )
        rejected_rows = [
            {
                "index": r.index,
                "machine_id": r.machine_id,
                "error_code": r.error_code,
                "reason": r.reason,
            }
            for r in parsed.rejected
        ]
        rejected_rows.extend(r.to_dict() for r in merge.rejected)
        return {
            "epoch_id": parsed.epoch_id,
            "accepted_count": len(parsed.accepted),
            "applied_count": len(merge.applied),
            "replayed_count": len(merge.replayed),
            "merge_rejected_count": len(merge.rejected),
            "effective_count": merge.effective_count,
            "canonical_count": merge.canonical_count,
            "shard_count": merge.shard_count,
            "suppressed_by_tombstone": merge.suppressed_by_tombstone,
            "slot_fingerprint": merge.fingerprint,
            "version_fingerprint": merge.fingerprint,
            "deduplicated_count": parsed.deduplicated_count,
            "rejected_count": len(rejected_rows),
            "rejected": rejected_rows,
            "slot_index": {
                "effective_count": merge.effective_count,
                "canonical_count": merge.canonical_count,
                "shard_count": merge.shard_count,
                "slot_fingerprint": merge.fingerprint,
                "counties": self._county_counts(snapshot),
            },
            "swap": swap_result.to_dict(),
        }

    @staticmethod
    def _county_counts(snapshot: Any) -> dict[str, int]:
        counts: dict[str, int] = {}
        for shard_id, entries in snapshot.shards.items():
            county = shard_id.split(":", 1)[0]
            counts[county] = counts.get(county, 0) + len(entries)
        return dict(sorted(counts.items()))

    def revert_fault_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Execute clutch/hydraulic fault withdrawal, permanent tombstone, and epoch rollback."""
        raw_tel = payload.get("telemetry")
        telemetry = None
        if isinstance(raw_tel, dict):
            telemetry = FaultTelemetry(
                clutch_slip_ratio=float(raw_tel.get("clutch_slip_ratio", 0.0)),
                hydraulic_pressure_mpa=float(raw_tel.get("hydraulic_pressure_mpa", 16.0)),
                gearbox_vibration_mm_s=float(raw_tel.get("gearbox_vibration_mm_s", 3.2)),
            )
        report = FaultReport(
            machine_id=str(payload["machine_id"]),
            fault_code=str(payload["fault_code"]),
            reason=str(payload.get("reason", "Field mechanical fault report")),
            telemetry=telemetry,
            trigger_epoch_rollback=bool(payload.get("trigger_epoch_rollback", True)),
        )
        order = self.fault_revert.revert_machine(report)
        return order.to_dict()

    def search_fleet_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Run single or batch parcel search against active epoch shards."""
        if "requests" in payload and isinstance(payload["requests"], list):
            reqs = [self._parse_search_request(item, idx) for idx, item in enumerate(payload["requests"])]
            responses = self.retriever.search_batch(reqs)
            return {
                "batch_size": len(responses),
                "results": [resp.to_dict() for resp in responses],
            }
        req = self._parse_search_request(payload, 0)
        return self.retriever.search(req).to_dict()

    @staticmethod
    def _parse_search_request(item: dict[str, Any], idx: int) -> FleetSearchRequest:
        return FleetSearchRequest(
            query_id=str(item.get("query_id") or f"q-{idx}"),
            crop=str(item["crop"]),
            lat=float(item["lat"]),
            lon=float(item["lon"]),
            window_start=str(item["window_start"]),
            window_end=str(item["window_end"]),
            county_code=str(item["county_code"]) if item.get("county_code") else None,
            preferred_drive=str(item["preferred_drive"]) if item.get("preferred_drive") else None,
            min_width_m=float(item["min_width_m"]) if item.get("min_width_m") is not None else None,
            max_width_m=float(item["max_width_m"]) if item.get("max_width_m") is not None else None,
            min_feed_rate_kg_s=(
                float(item["min_feed_rate_kg_s"]) if item.get("min_feed_rate_kg_s") is not None else None
            ),
            max_radius_km=float(item.get("max_radius_km", 180.0)),
            top_k=int(item.get("top_k", 5)),
            fusion_mode=str(item["fusion_mode"]) if item.get("fusion_mode") else None,
        )


def run_demo_workflow() -> dict[str, Any]:
    """Execute end-to-end happy-path demo on sample_data fixtures."""
    sample_dir = _project_root() / "sample_data"
    with tempfile.TemporaryDirectory(prefix="harvester-demo-") as tmp_dir:
        tmp_path = Path(tmp_dir)
        runtime = HarvesterIndexRuntime(tmp_path / "demo_wal.db")
        pool_res = runtime.publish_feed_payload(
            load_json_file(sample_dir / "harvester_fleet_pool.json"),
            mark_healthy=True,
        )
        delta_res = runtime.publish_feed_payload(
            load_json_file(sample_dir / "county_slot_deltas.json"),
            mark_healthy=False,
        )
        search_res = runtime.search_fleet_payload(
            {
                "query_id": "demo-rice-sheyang",
                "crop": "rice",
                "county_code": "320924",
                "lat": 33.78,
                "lon": 120.26,
                "window_start": "2026-06-05T08:00:00+00:00",
                "window_end": "2026-06-05T12:00:00+00:00",
                "top_k": 3,
            }
        )
        revert_res = runtime.revert_fault_payload(
            {
                "machine_id": "HV-3209-009",
                "fault_code": "CLUTCH_SLIP_CRITICAL",
                "reason": "Threshing clutch slip exceeded 0.42 during paddy harvest",
                "telemetry": {"clutch_slip_ratio": 0.44, "hydraulic_pressure_mpa": 14.2},
            }
        )
        audit_summary = runtime.audit.export_audit_snapshot(tmp_path / "audit_snapshot.json")
        return {
            "mode": "demo",
            "wal_journal_mode": runtime.wal_db.get_journal_mode(),
            "initial_publish": pool_res,
            "delta_publish": delta_res,
            "search_before_revert": search_res,
            "fault_revert": revert_res,
            "synced_config_hash": {
                "county_grid_shard": runtime.grid_shard.active_config_hash,
                "fleet_avail_retriever": runtime.retriever.active_config_hash,
                "harvest_sync_audit": runtime.audit.active_config_hash,
            },
            "audit_export": {
                "record_count": audit_summary.record_count,
                "snapshot_digest": audit_summary.snapshot_digest,
            },
        }


def run_degraded_workflow() -> dict[str, Any]:
    """Execute degraded edge-case path covering dirty feed, empty search, and WAL conflicts."""
    sample_dir = _project_root() / "sample_data"
    with tempfile.TemporaryDirectory(prefix="harvester-degraded-") as tmp_dir:
        tmp_path = Path(tmp_dir)
        runtime = HarvesterIndexRuntime(tmp_path / "degraded_wal.db")
        dirty_res = runtime.publish_feed_payload(
            load_json_file(sample_dir / "dirty_harvester_events.json"),
            mark_healthy=True,
        )
        empty_search = runtime.search_fleet_payload(
            {
                "query_id": "degraded-empty-county",
                "crop": "soybean",
                "county_code": "999999",
                "lat": 36.2,
                "lon": 116.8,
                "window_start": "2026-06-05T08:00:00+00:00",
                "window_end": "2026-06-05T11:00:00+00:00",
            }
        )
        lock_conflict_caught = False
        try:
            runtime.publish_feed_payload(
                load_json_file(sample_dir / "county_slot_deltas.json"),
                expected_revision=0,
            )
        except EpochConflictError:
            lock_conflict_caught = True

        stale_hash_caught = False
        try:
            runtime.grid_shard.query_candidates(
                lat=36.2,
                lon=116.8,
                expected_config_hash="stale-000000",
            )
        except ConfigHashMismatchError:
            stale_hash_caught = True

        return {
            "mode": "degraded",
            "dirty_feed_result": dirty_res,
            "empty_candidate_search": empty_search,
            "optimistic_lock_conflict_caught": lock_conflict_caught,
            "stale_config_hash_caught": stale_hash_caught,
        }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="harvester-slot-index",
        description="Cross-region combine harvester slot index and fault revert CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run full incremental index, search, and fault-revert demo")
    sub.add_parser("degraded", help="Run degraded edge-case validation workflow")

    pub = sub.add_parser("publish-feed", help="Ingest a harvester slot delta feed JSON file")
    pub.add_argument("--feed", required=True, help="Path to feed JSON payload")
    pub.add_argument("--db", default=os.environ.get("HARVEST_DB_PATH", "var/harvester_index.db"))
    pub.add_argument("--staging", action="store_true", help="Publish without advancing healthy_epoch")

    rev = sub.add_parser("revert-fault", help="Withdraw a faulty machine and roll back epoch")
    rev.add_argument("--machine-id", required=True, help="Target harvester machine_id")
    rev.add_argument("--fault-code", required=True, help="Fault code (e.g., CLUTCH_SLIP_CRITICAL)")
    rev.add_argument("--reason", default="CLI mechanical fault withdrawal")
    rev.add_argument("--db", default=os.environ.get("HARVEST_DB_PATH", "var/harvester_index.db"))
    rev.add_argument("--no-rollback", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    if args.command == "demo":
        out = run_demo_workflow()
    elif args.command == "degraded":
        out = run_degraded_workflow()
    elif args.command == "publish-feed":
        runtime = HarvesterIndexRuntime(args.db)
        out = runtime.publish_feed_payload(
            load_json_file(args.feed),
            mark_healthy=not args.staging,
        )
    elif args.command == "revert-fault":
        runtime = HarvesterIndexRuntime(args.db)
        out = runtime.revert_fault_payload(
            {
                "machine_id": args.machine_id,
                "fault_code": args.fault_code,
                "reason": args.reason,
                "trigger_epoch_rollback": not args.no_rollback,
            }
        )
    else:
        parser.error(f"Unknown command: {args.command}")
        return 2
    print(json.dumps(out, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
