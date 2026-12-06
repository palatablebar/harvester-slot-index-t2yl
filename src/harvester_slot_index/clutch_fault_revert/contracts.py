"""Contracts for mechanical fault reports, triage severity, and revert orders."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class FaultSeverity(str, Enum):
    """Mechanical severity tier governing tombstone permanence and epoch rollback."""

    CRITICAL = "CRITICAL"
    DEGRADED = "DEGRADED"
    ADVISORY = "ADVISORY"


FAULT_CODES = frozenset(
    {
        "CLUTCH_SLIP_CRITICAL",
        "HYDRAULIC_PUMP_FAIL",
        "HEADER_GEARBOX_JAM",
        "ENGINE_OVERHEAT_MINOR",
        "SENSOR_DRIFT_ADVISORY",
    }
)

DEFAULT_FAULT_THRESHOLDS: dict[str, Any] = {
    "clutch_slip_critical": 0.35,
    "hydraulic_pressure_min_mpa": 8.5,
    "gearbox_vibration_max_mm_s": 14.0,
    "permanent_fault_codes": [
        "CLUTCH_SLIP_CRITICAL",
        "HYDRAULIC_PUMP_FAIL",
        "HEADER_GEARBOX_JAM",
    ],
}


@dataclass(frozen=True)
class FaultTelemetry:
    """Optional mechanical sensor readings accompanying a fault report."""

    clutch_slip_ratio: float = 0.0
    hydraulic_pressure_mpa: float = 16.0
    gearbox_vibration_mm_s: float = 3.2


@dataclass(frozen=True)
class FaultReport:
    """Incoming bad-machine withdrawal request from field telemetry or dispatcher."""

    machine_id: str
    fault_code: str
    reason: str
    telemetry: FaultTelemetry | None = None
    trigger_epoch_rollback: bool = True


@dataclass(frozen=True)
class RevertOrder:
    """Executed fault compensation order with tombstone, epoch swap, and audit voucher."""

    order_id: str
    machine_id: str
    fault_code: str
    severity: FaultSeverity
    permanent_tombstone: bool
    reverted_from_epoch: str
    active_epoch: str
    config_hash: str
    postings_removed: int
    circuit_open: bool
    voucher_id: str
    voucher_digest: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "machine_id": self.machine_id,
            "fault_code": self.fault_code,
            "severity": self.severity.value,
            "permanent_tombstone": self.permanent_tombstone,
            "reverted_from_epoch": self.reverted_from_epoch,
            "active_epoch": self.active_epoch,
            "config_hash": self.config_hash,
            "postings_removed": self.postings_removed,
            "circuit_open": self.circuit_open,
            "voucher_id": self.voucher_id,
            "voucher_digest": self.voucher_digest,
            "reason": self.reason,
        }
