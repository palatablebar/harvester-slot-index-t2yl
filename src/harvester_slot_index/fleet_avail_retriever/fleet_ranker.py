"""Multi-channel Z-Score/RRF score calibration and max-shift Softmax ranking."""

from __future__ import annotations

import math
from dataclasses import dataclass

from harvester_slot_index.combine_feed_parser.contracts import parse_slot_window
from harvester_slot_index.header_width_index.contracts import PostingEntry, RuleEvaluationResult

from .contracts import FleetCandidate, FleetSearchRequest, ScorerWeights


@dataclass(frozen=True)
class RawScoredItem:
    """Intermediate per-candidate multi-channel features before batch-isolated calibration."""

    shard_id: str
    entry: PostingEntry
    distance_km: float
    rule_result: RuleEvaluationResult
    spatial_raw: float
    agronomic_raw: float
    reliability_raw: float

    @property
    def tie_key(self) -> tuple[str, str]:
        return (self.entry.delta.machine_id, self.entry.delta.window_start)


def stabilized_softmax(logits: list[float], temperature: float = 1.0) -> list[float]:
    """Compute numerically stable Softmax using max-logit shift."""
    if not logits:
        return []
    if temperature <= 0 or not math.isfinite(temperature):
        raise ValueError(f"temperature must be finite and > 0, got {temperature}")
    max_logit = max(logits)
    exps = [math.exp(max((val - max_logit) / temperature, -700.0)) for val in logits]
    denom = sum(exps)
    if denom <= 0 or not math.isfinite(denom):
        uniform = 1.0 / len(logits)
        return [round(uniform, 6) for _ in logits]
    return [round(val / denom, 6) for val in exps]


def zscore_normalize(values: list[float]) -> list[float]:
    """Population Z-Score normalization with zero-variance guard."""
    n = len(values)
    if n == 0:
        return []
    mean = sum(values) / n
    variance = sum((v - mean) ** 2 for v in values) / n
    std = math.sqrt(variance)
    if std < 1e-9:
        return [0.0 for _ in values]
    return [(v - mean) / std for v in values]


def rrf_scores(values: list[float], tie_keys: list[tuple[str, str]], rrf_k: int = 60) -> list[float]:
    """Reciprocal Rank Fusion scoring 1 / (k + rank) per channel."""
    if not values:
        return []
    if rrf_k <= 0:
        raise ValueError(f"rrf_k must be positive, got {rrf_k}")
    indexed = sorted(
        range(len(values)),
        key=lambda i: (-values[i], tie_keys[i][0], tie_keys[i][1]),
    )
    scores = [0.0] * len(values)
    for rank_0, idx in enumerate(indexed):
        scores[idx] = 1.0 / (rrf_k + rank_0 + 1)
    return scores


def compute_raw_channels(
    shard_id: str,
    entry: PostingEntry,
    distance_km: float,
    request: FleetSearchRequest,
    rule_result: RuleEvaluationResult,
) -> RawScoredItem:
    """Compute raw multi-scale channel scores for one eligible harvester slot."""
    delta = entry.delta
    county_bonus = 0.15 if (request.county_code and delta.county_code == request.county_code) else 0.0
    spatial_raw = (1.0 / (1.0 + distance_km / 25.0)) + county_bonus

    # Deliberately different natural scales across channels (calibrated in )
    agronomic_raw = (delta.header_width_m * 3.0 + delta.feed_rate_kg_s * 1.5) * rule_result.effective_boost

    slot_s, slot_e = parse_slot_window(delta.window_start, delta.window_end)
    req_s, req_e = parse_slot_window(request.window_start, request.window_end)
    slack_hours = max(0.0, ((slot_e - slot_s).total_seconds() - (req_e - req_s).total_seconds()) / 3600.0)
    reliability_raw = delta.reliability_score * 100.0 + min(slack_hours, 12.0) * 2.0

    return RawScoredItem(
        shard_id=shard_id,
        entry=entry,
        distance_km=round(distance_km, 4),
        rule_result=rule_result,
        spatial_raw=round(spatial_raw, 6),
        agronomic_raw=round(agronomic_raw, 6),
        reliability_raw=round(reliability_raw, 6),
    )


def rank_candidates_isolated(
    raw_items: list[RawScoredItem],
    weights: ScorerWeights,
    fusion_mode: str,
    top_k: int,
) -> list[FleetCandidate]:
    """Calibrate, fuse, softmax, and rank strictly within one request's candidate pool."""
    if not raw_items or top_k <= 0:
        return []

    sp_vals = [item.spatial_raw for item in raw_items]
    ag_vals = [item.agronomic_raw for item in raw_items]
    rl_vals = [item.reliability_raw for item in raw_items]
    tie_keys = [item.tie_key for item in raw_items]

    mode = fusion_mode.lower()
    if mode == "rrf":
        sp_cal = rrf_scores(sp_vals, tie_keys, rrf_k=weights.rrf_k)
        ag_cal = rrf_scores(ag_vals, tie_keys, rrf_k=weights.rrf_k)
        rl_cal = rrf_scores(rl_vals, tie_keys, rrf_k=weights.rrf_k)
    elif mode == "zscore":
        sp_cal = zscore_normalize(sp_vals)
        ag_cal = zscore_normalize(ag_vals)
        rl_cal = zscore_normalize(rl_vals)
    else:
        raise ValueError(f"Unsupported fusion_mode: {fusion_mode}")

    fused = [
        round(
            weights.spatial_proximity * sp_cal[i]
            + weights.agronomic_fit * ag_cal[i]
            + weights.slot_reliability * rl_cal[i],
            6,
        )
        for i in range(len(raw_items))
    ]
    probs = stabilized_softmax(fused, temperature=weights.softmax_temperature)

    order = sorted(
        range(len(raw_items)),
        key=lambda i: (-fused[i], raw_items[i].distance_km, raw_items[i].entry.delta.machine_id, raw_items[i].entry.delta.window_start),
    )

    ranked: list[FleetCandidate] = []
    for idx in order[:top_k]:
        item = raw_items[idx]
        d = item.entry.delta
        ranked.append(
            FleetCandidate(
                machine_id=d.machine_id,
                model=d.model,
                operator_team=d.operator_team,
                shard_id=item.shard_id,
                county_code=d.county_code,
                drive_type=d.drive_type,
                header_width_m=d.header_width_m,
                feed_rate_kg_s=d.feed_rate_kg_s,
                distance_km=item.distance_km,
                window_start=d.window_start,
                window_end=d.window_end,
                raw_channels={
                    "spatial_proximity": item.spatial_raw,
                    "agronomic_fit": item.agronomic_raw,
                    "slot_reliability": item.reliability_raw,
                },
                calibrated_channels={
                    "spatial_proximity": round(sp_cal[idx], 6),
                    "agronomic_fit": round(ag_cal[idx], 6),
                    "slot_reliability": round(rl_cal[idx], 6),
                },
                fused_score=fused[idx],
                confidence_prob=probs[idx],
                applied_rules=item.rule_result.applied_rule_ids,
            )
        )
    return ranked
