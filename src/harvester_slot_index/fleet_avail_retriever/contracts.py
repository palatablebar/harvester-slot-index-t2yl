"""Contracts for multi-channel fleet search, score calibration, and safe fallback."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ScorerWeights:
    """Weights and hyperparameters for multi-channel score calibration."""

    spatial_proximity: float = 0.42
    agronomic_fit: float = 0.36
    slot_reliability: float = 0.22
    fusion_mode: str = "zscore"
    rrf_k: int = 60
    softmax_temperature: float = 1.0

    @classmethod
    def from_defaults(cls, cfg: dict[str, Any] | None) -> "ScorerWeights":
        if not cfg:
            return cls()
        cw = cfg.get("channel_weights") or {}
        return cls(
            spatial_proximity=float(cw.get("spatial_proximity", 0.42)),
            agronomic_fit=float(cw.get("agronomic_fit", 0.36)),
            slot_reliability=float(cw.get("slot_reliability", 0.22)),
            fusion_mode=str(cfg.get("fusion_mode", "zscore")).lower(),
            rrf_k=int(cfg.get("rrf_k", 60)),
            softmax_temperature=float(cfg.get("softmax_temperature", 1.0)),
        )


@dataclass(frozen=True)
class RetrieverConfigState:
    """Epoch and config_hash snapshot tracked by the retriever."""

    active_epoch: str
    config_hash: str
    circuit_open: bool = False


@dataclass(frozen=True)
class FleetSearchRequest:
    """Parcel harvest dispatch query against active county-grid slot segments."""

    query_id: str
    crop: str
    lat: float
    lon: float
    window_start: str
    window_end: str
    county_code: str | None = None
    preferred_drive: str | None = None
    min_width_m: float | None = None
    max_width_m: float | None = None
    min_feed_rate_kg_s: float | None = None
    max_radius_km: float = 180.0
    top_k: int = 5
    fusion_mode: str | None = None


@dataclass(frozen=True)
class FleetCandidate:
    """Ranked harvester slot candidate with calibrated channel breakdown."""

    machine_id: str
    model: str
    operator_team: str
    shard_id: str
    county_code: str
    drive_type: str
    header_width_m: float
    feed_rate_kg_s: float
    distance_km: float
    window_start: str
    window_end: str
    raw_channels: dict[str, float]
    calibrated_channels: dict[str, float]
    fused_score: float
    confidence_prob: float
    applied_rules: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "machine_id": self.machine_id,
            "model": self.model,
            "operator_team": self.operator_team,
            "shard_id": self.shard_id,
            "county_code": self.county_code,
            "drive_type": self.drive_type,
            "header_width_m": self.header_width_m,
            "feed_rate_kg_s": self.feed_rate_kg_s,
            "distance_km": self.distance_km,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "raw_channels": self.raw_channels,
            "calibrated_channels": self.calibrated_channels,
            "fused_score": self.fused_score,
            "confidence_prob": self.confidence_prob,
            "applied_rules": list(self.applied_rules),
        }


@dataclass(frozen=True)
class FleetSearchResponse:
    """Structured fleet search result including safe degraded empty-candidate handling."""

    query_id: str
    active_epoch: str
    config_hash: str
    fusion_mode: str
    total_candidates: int
    candidates: tuple[FleetCandidate, ...]
    degraded: bool = False
    reason: str = "OK"

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "active_epoch": self.active_epoch,
            "config_hash": self.config_hash,
            "fusion_mode": self.fusion_mode,
            "total_candidates": self.total_candidates,
            "degraded": self.degraded,
            "reason": self.reason,
            "candidates": [c.to_dict() for c in self.candidates],
        }
