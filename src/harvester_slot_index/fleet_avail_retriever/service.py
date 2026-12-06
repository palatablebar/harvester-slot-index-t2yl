"""Service facade for calibrated fleet availability search and batch-consistent ranking."""

from __future__ import annotations

from typing import Any

from harvester_slot_index.combine_feed_parser.contracts import parse_slot_window
from harvester_slot_index.county_grid_shard.service import CountyGridShardService
from harvester_slot_index.header_width_index.contracts import WidthQuerySpec
from harvester_slot_index.header_width_index.service import HeaderWidthIndexService

from .contracts import (
    FleetSearchRequest,
    FleetSearchResponse,
    RetrieverConfigState,
    ScorerWeights,
)
from .fleet_ranker import RawScoredItem, compute_raw_channels, rank_candidates_isolated


class FleetAvailRetrieverService:
    """Retrieves and calibrates cross-region combine harvester candidates across grid shards."""

    def __init__(
        self,
        shard_service: CountyGridShardService,
        width_service: HeaderWidthIndexService,
        defaults_config: dict[str, Any] | None = None,
        initial_config_hash: str = "bootstrap-000000",
    ) -> None:
        self._shard_service = shard_service
        self._width_service = width_service
        self._weights = ScorerWeights.from_defaults(defaults_config)
        self._state = RetrieverConfigState(
            active_epoch=shard_service.active_epoch,
            config_hash=initial_config_hash,
            circuit_open=shard_service.circuit_open,
        )

    @property
    def active_epoch(self) -> str:
        return self._state.active_epoch

    @property
    def active_config_hash(self) -> str:
        return self._state.config_hash

    @property
    def circuit_open(self) -> bool:
        return self._state.circuit_open

    def sync_epoch_state(self, epoch_id: str, config_hash: str, circuit_open: bool = False) -> str:
        """Broadcast receiver invoked by harvest_epoch_swap on publish/rollback/circuit-break."""
        self._state = RetrieverConfigState(
            active_epoch=epoch_id,
            config_hash=config_hash,
            circuit_open=circuit_open,
        )
        return self._state.config_hash

    def search(self, request: FleetSearchRequest) -> FleetSearchResponse:
        """Execute single parcel search with safe empty fallback and config_hash check."""
        mode = (request.fusion_mode or self._weights.fusion_mode).lower()
        if self._state.circuit_open:
            return FleetSearchResponse(
                query_id=request.query_id,
                active_epoch=self._state.active_epoch,
                config_hash=self._state.config_hash,
                fusion_mode=mode,
                total_candidates=0,
                candidates=(),
                degraded=True,
                reason="CIRCUIT_OPEN_FALLBACK",
            )

        req_start_dt, req_end_dt = parse_slot_window(request.window_start, request.window_end)
        shard_hits = self._shard_service.query_candidates(
            lat=request.lat,
            lon=request.lon,
            county_code=request.county_code,
            max_radius_km=request.max_radius_km,
            expected_config_hash=self._state.config_hash,
        )

        width_spec = WidthQuerySpec(
            crop=request.crop.lower(),
            county_code=request.county_code,
            preferred_drive=request.preferred_drive.lower() if request.preferred_drive else None,
            min_width_m=request.min_width_m,
            max_width_m=request.max_width_m,
            min_feed_rate_kg_s=request.min_feed_rate_kg_s,
        )

        raw_items: list[RawScoredItem] = []
        for shard_id, entry, dist_km in shard_hits:
            d = entry.delta
            if width_spec.crop not in d.crops:
                continue
            if width_spec.preferred_drive and d.drive_type != width_spec.preferred_drive:
                continue
            if width_spec.min_width_m is not None and d.header_width_m < width_spec.min_width_m:
                continue
            if width_spec.max_width_m is not None and d.header_width_m > width_spec.max_width_m:
                continue
            if width_spec.min_feed_rate_kg_s is not None and d.feed_rate_kg_s < width_spec.min_feed_rate_kg_s:
                continue

            slot_s_dt, slot_e_dt = parse_slot_window(d.window_start, d.window_end)
            if not (slot_s_dt <= req_start_dt and req_end_dt <= slot_e_dt):
                continue

            rule_eval = self._width_service.evaluate_posting(width_spec, entry)
            if not rule_eval.eligible:
                continue

            raw_items.append(
                compute_raw_channels(
                    shard_id=shard_id,
                    entry=entry,
                    distance_km=dist_km,
                    request=request,
                    rule_result=rule_eval,
                )
            )

        if not raw_items:
            return FleetSearchResponse(
                query_id=request.query_id,
                active_epoch=self._state.active_epoch,
                config_hash=self._state.config_hash,
                fusion_mode=mode,
                total_candidates=0,
                candidates=(),
                degraded=True,
                reason="NO_ELIGIBLE_CANDIDATES",
            )

        ranked = rank_candidates_isolated(
            raw_items=raw_items,
            weights=self._weights,
            fusion_mode=mode,
            top_k=request.top_k,
        )
        return FleetSearchResponse(
            query_id=request.query_id,
            active_epoch=self._state.active_epoch,
            config_hash=self._state.config_hash,
            fusion_mode=mode,
            total_candidates=len(raw_items),
            candidates=tuple(ranked),
            degraded=False,
            reason="OK",
        )

    def search_batch(self, requests: list[FleetSearchRequest]) -> list[FleetSearchResponse]:
        """Evaluate each request independently so batch=1 and batch=N agree identically."""
        return [self.search(req) for req in requests]
