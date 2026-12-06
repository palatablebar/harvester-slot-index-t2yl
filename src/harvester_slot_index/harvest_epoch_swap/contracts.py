"""Contracts for atomic epoch pointer swaps and downstream config_hash sync."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class EpochConflictError(RuntimeError):
    """Raised when an optimistic revision check fails during BEGIN IMMEDIATE swap."""


@dataclass(frozen=True)
class EpochDescriptor:
    """Validated metadata manifest describing an index epoch."""

    epoch_id: str
    config_hash: str
    posting_count: int
    shard_count: int
    suppressed_tombstones: int = 0
    note: str = ""
    slot_fingerprint: str = ""

    def to_manifest(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "config_hash": self.config_hash,
            "posting_count": self.posting_count,
            "shard_count": self.shard_count,
            "suppressed_tombstones": self.suppressed_tombstones,
            "note": self.note,
            "slot_fingerprint": self.slot_fingerprint,
        }


@dataclass(frozen=True)
class EpochSyncAck:
    """Acknowledgement from a downstream module confirming config_hash refresh."""

    module_name: str
    epoch_id: str
    config_hash: str
    circuit_open: bool


@dataclass(frozen=True)
class SwapResult:
    """Outcome of an atomic epoch publish, rollback, or circuit-break operation."""

    action: str
    previous_epoch: str
    active_epoch: str
    healthy_epoch: str
    config_hash: str
    revision: int
    circuit_open: bool
    sync_acks: tuple[EpochSyncAck, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "previous_epoch": self.previous_epoch,
            "active_epoch": self.active_epoch,
            "healthy_epoch": self.healthy_epoch,
            "config_hash": self.config_hash,
            "revision": self.revision,
            "circuit_open": self.circuit_open,
            "sync_acks": [
                {
                    "module_name": ack.module_name,
                    "epoch_id": ack.epoch_id,
                    "config_hash": ack.config_hash,
                    "circuit_open": ack.circuit_open,
                }
                for ack in self.sync_acks
            ],
        }
