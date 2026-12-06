"""Mechanical fault triage and transactional revert compensation engine."""

from __future__ import annotations

import uuid
from typing import Any

from harvester_slot_index.core.harvest_wal_db import HarvestWalDB
from harvester_slot_index.county_grid_shard.service import CountyGridShardService
from harvester_slot_index.harvest_epoch_swap.service import HarvestEpochSwapService
from harvester_slot_index.harvest_sync_audit.service import HarvestSyncAuditService

from .contracts import (
    DEFAULT_FAULT_THRESHOLDS,
    FAULT_CODES,
    FaultReport,
    FaultSeverity,
    RevertOrder,
)


def classify_fault_severity(
    report: FaultReport,
    thresholds: dict[str, Any] | None = None,
) -> tuple[FaultSeverity, bool, str]:
    """Evaluate fault code and sensor telemetry to determine severity and tombstone permanence."""
    cfg = thresholds or DEFAULT_FAULT_THRESHOLDS
    code = report.fault_code.strip().upper()
    if code not in FAULT_CODES:
        raise ValueError(f"Unknown fault_code={report.fault_code!r}")
    if not report.machine_id.strip():
        raise ValueError("machine_id must be non-empty for fault revert")

    permanent_codes = {str(c).upper() for c in cfg.get("permanent_fault_codes", ())}
    t = report.telemetry
    telemetry_critical = False
    telemetry_notes: list[str] = []

    if t is not None:
        if t.clutch_slip_ratio >= float(cfg.get("clutch_slip_critical", 0.35)):
            telemetry_critical = True
            telemetry_notes.append(f"clutch_slip={t.clutch_slip_ratio:.2f}")
        if t.hydraulic_pressure_mpa < float(cfg.get("hydraulic_pressure_min_mpa", 8.5)):
            telemetry_critical = True
            telemetry_notes.append(f"hydraulic_mpa={t.hydraulic_pressure_mpa:.2f}")
        if t.gearbox_vibration_mm_s >= float(cfg.get("gearbox_vibration_max_mm_s", 14.0)):
            telemetry_critical = True
            telemetry_notes.append(f"vibration_mm_s={t.gearbox_vibration_mm_s:.2f}")

    if code in permanent_codes or telemetry_critical:
        note = report.reason
        if telemetry_notes:
            note = f"{report.reason} ({', '.join(telemetry_notes)})"
        return FaultSeverity.CRITICAL, True, note
    if code == "ENGINE_OVERHEAT_MINOR":
        return FaultSeverity.DEGRADED, False, report.reason
    return FaultSeverity.ADVISORY, False, report.reason


def execute_fault_compensation(
    report: FaultReport,
    wal_db: HarvestWalDB,
    shard_service: CountyGridShardService,
    epoch_swap_service: HarvestEpochSwapService,
    audit_service: HarvestSyncAuditService,
    thresholds: dict[str, Any] | None = None,
) -> RevertOrder:
    """Persist permanent tombstone, compact shards, roll back epoch if needed, and issue voucher."""
    severity, permanent, enriched_reason = classify_fault_severity(report, thresholds=thresholds)
    state_before = wal_db.get_epoch_state()
    prev_epoch = str(state_before["active_epoch"])

    tombstone_row = wal_db.write_tombstone(
        machine_id=report.machine_id,
        fault_code=report.fault_code.strip().upper(),
        reason=enriched_reason,
        reverted_epoch=prev_epoch,
        permanent=permanent,
    )
    compaction_before = shard_service.add_tombstone(
        machine_id=report.machine_id,
        fault_code=tombstone_row["fault_code"],
        reason=enriched_reason,
        reverted_epoch=prev_epoch,
        permanent=permanent,
        created_at=tombstone_row["created_at"],
    )

    removed_total = compaction_before.postings_removed
    active_epoch = prev_epoch
    config_hash = str(state_before["config_hash"])
    circuit_open = bool(state_before["circuit_open"])

    if report.trigger_epoch_rollback and severity == FaultSeverity.CRITICAL:
        swap_res = epoch_swap_service.rollback_to_healthy(
            reason=f"{tombstone_row['fault_code']}: {enriched_reason}",
            machine_id=report.machine_id,
        )
        active_epoch = swap_res.active_epoch
        config_hash = swap_res.config_hash
        circuit_open = swap_res.circuit_open
        # Compact restored epoch too so the faulty harvester never resurrects
        compaction_after = shard_service.compact_active_shards()
        removed_total += compaction_after.postings_removed

    order_id = f"rev-{uuid.uuid4().hex[:10]}"
    voucher = audit_service.record_voucher(
        event_type="FAULT_REVERT",
        epoch_id=active_epoch,
        previous_epoch=prev_epoch,
        config_hash=config_hash,
        machine_id=report.machine_id,
        detail={
            "order_id": order_id,
            "fault_code": tombstone_row["fault_code"],
            "severity": severity.value,
            "permanent_tombstone": permanent,
            "postings_removed": removed_total,
            "circuit_open": circuit_open,
            "reason": enriched_reason,
        },
    )

    return RevertOrder(
        order_id=order_id,
        machine_id=report.machine_id,
        fault_code=tombstone_row["fault_code"],
        severity=severity,
        permanent_tombstone=permanent,
        reverted_from_epoch=prev_epoch,
        active_epoch=active_epoch,
        config_hash=config_hash,
        postings_removed=removed_total,
        circuit_open=circuit_open,
        voucher_id=voucher.event_id,
        voucher_digest=voucher.voucher_digest,
        reason=enriched_reason,
    )
