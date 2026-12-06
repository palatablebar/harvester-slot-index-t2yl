"""Contracts for county spatial grid shards, tombstones, and config_hash guard."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any

from harvester_slot_index.combine_feed_parser.contracts import HarvestSlotDelta
from harvester_slot_index.header_width_index.contracts import PostingEntry


class ConfigHashMismatchError(RuntimeError):
    """Raised when shard access uses a stale or mismatched epoch config_hash."""


def slot_identity_key(delta: HarvestSlotDelta) -> tuple[str, str, str]:
    """Canonical identity of one schedule slot: machine plus half-open window."""
    return (delta.machine_id, delta.window_start, delta.window_end)


def compute_grid_shard_id(county_code: str, lat: float, lon: float, cell_deg: float = 0.25) -> str:
    """Compute deterministic county-grid shard key."""
    if cell_deg <= 0:
        raise ValueError("cell_deg must be positive")
    lat_cell = math.floor(lat / cell_deg)
    lon_cell = math.floor(lon / cell_deg)
    return f"{county_code}:g{lat_cell}_{lon_cell}"


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in kilometers between two WGS84 points."""
    earth_r_km = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lon2 - lon1)
    a = math.sin(d_phi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    return 2.0 * earth_r_km * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


@dataclass(frozen=True)
class GridShardKey:
    """Structured grid shard coordinate."""

    county_code: str
    lat_cell: int
    lon_cell: int

    @property
    def shard_id(self) -> str:
        return f"{self.county_code}:g{self.lat_cell}_{self.lon_cell}"


@dataclass(frozen=True)
class TombstoneEntry:
    """Permanent or revocable deletion marker preventing faulty harvester resurrection."""

    machine_id: str
    fault_code: str
    reason: str
    reverted_epoch: str
    permanent: bool = True
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "machine_id": self.machine_id,
            "fault_code": self.fault_code,
            "reason": self.reason,
            "reverted_epoch": self.reverted_epoch,
            "permanent": self.permanent,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class GridShardSnapshot:
    """Shard collection bound to a specific epoch_id and config_hash."""

    epoch_id: str
    config_hash: str
    shards: dict[str, tuple[PostingEntry, ...]]
    total_postings: int
    suppressed_by_tombstone: int = 0


@dataclass(frozen=True)
class CompactionReport:
    """Summary emitted after compacting tombstoned postings out of county grid shards."""

    epoch_id: str
    config_hash: str
    shards_touched: int
    postings_removed: int
    postings_remaining: int
    active_tombstones: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class SlotMergeRejection:
    """A cross-batch merge rejection (overlap or stale sequence writeback)."""

    index: int
    machine_id: str
    error_code: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "index": self.index,
            "machine_id": self.machine_id,
            "error_code": self.error_code,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class SlotMergeReport:
    """Outcome of merging one parsed increment batch into the cumulative county schedule."""

    epoch_id: str
    config_hash: str
    applied: tuple[HarvestSlotDelta, ...]
    replayed: tuple[HarvestSlotDelta, ...]
    rejected: tuple[SlotMergeRejection, ...]
    snapshot: GridShardSnapshot
    fingerprint: str
    canonical_count: int

    @property
    def effective_count(self) -> int:
        """Number of live postings after tombstone exclusion."""
        return self.snapshot.total_postings

    @property
    def shard_count(self) -> int:
        return len(self.snapshot.shards)

    @property
    def suppressed_by_tombstone(self) -> int:
        return self.snapshot.suppressed_by_tombstone

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "config_hash": self.config_hash,
            "applied_count": len(self.applied),
            "replayed_count": len(self.replayed),
            "rejected_count": len(self.rejected),
            "effective_count": self.effective_count,
            "canonical_count": self.canonical_count,
            "shard_count": self.shard_count,
            "suppressed_by_tombstone": self.suppressed_by_tombstone,
            "slot_fingerprint": self.fingerprint,
            "rejected": [r.to_dict() for r in self.rejected],
        }
