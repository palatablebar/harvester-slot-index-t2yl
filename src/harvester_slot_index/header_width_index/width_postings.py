"""Inverted posting builder and explicit priority rule arbitration engine."""

from __future__ import annotations

from collections import defaultdict

from harvester_slot_index.combine_feed_parser.contracts import HarvestSlotDelta

from .contracts import (
    HeaderWidthSegment,
    PostingEntry,
    RuleConflictAudit,
    RuleEvaluationResult,
    WidthBandRule,
    WidthQuerySpec,
    classify_feed_tier,
    classify_width_band,
)


def make_posting_id(delta: HarvestSlotDelta) -> str:
    """Build deterministic posting identifier for a harvester slot."""
    return f"{delta.machine_id}@{delta.window_start}"


def build_width_segment(epoch_id: str, deltas: tuple[HarvestSlotDelta, ...] | list[HarvestSlotDelta]) -> HeaderWidthSegment:
    """Construct inverted posting lists across width bands, feed tiers, drives, crops, and counties."""
    postings: dict[str, PostingEntry] = {}
    by_width_band: dict[str, set[str]] = defaultdict(set)
    by_feed_tier: dict[str, set[str]] = defaultdict(set)
    by_drive_type: dict[str, set[str]] = defaultdict(set)
    by_crop: dict[str, set[str]] = defaultdict(set)
    by_county: dict[str, set[str]] = defaultdict(set)

    for delta in deltas:
        pid = make_posting_id(delta)
        w_band = classify_width_band(delta.header_width_m)
        f_tier = classify_feed_tier(delta.feed_rate_kg_s)
        entry = PostingEntry(
            posting_id=pid,
            delta=delta,
            width_band=w_band,
            feed_tier=f_tier,
        )
        postings[pid] = entry
        by_width_band[w_band].add(pid)
        by_feed_tier[f_tier].add(pid)
        by_drive_type[delta.drive_type].add(pid)
        by_county[delta.county_code].add(pid)
        for crop in delta.crops:
            by_crop[crop].add(pid)

    return HeaderWidthSegment(
        epoch_id=epoch_id,
        postings=postings,
        by_width_band={k: frozenset(v) for k, v in by_width_band.items()},
        by_feed_tier={k: frozenset(v) for k, v in by_feed_tier.items()},
        by_drive_type={k: frozenset(v) for k, v in by_drive_type.items()},
        by_crop={k: frozenset(v) for k, v in by_crop.items()},
        by_county={k: frozenset(v) for k, v in by_county.items()},
    )


def _rule_applies(rule: WidthBandRule, query: WidthQuerySpec, delta: HarvestSlotDelta) -> bool:
    if rule.crop is not None and rule.crop != query.crop.lower():
        return False
    target_county = query.county_code or delta.county_code
    if rule.county_codes and target_county not in rule.county_codes:
        return False
    return True


def arbitrate_rules_for_posting(
    rules: list[WidthBandRule] | tuple[WidthBandRule, ...],
    query: WidthQuerySpec,
    delta: HarvestSlotDelta,
) -> RuleEvaluationResult:
    """Resolve overlapping rules using strict priority descending order."""
    sorted_rules = sorted(rules, key=lambda r: (-r.priority, r.rule_id))

    locked_drive: tuple[str, WidthBandRule] | None = None
    locked_max_width: tuple[float, WidthBandRule] | None = None
    effective_boost = 1.0
    applied_ids: list[str] = []
    conflicts: list[RuleConflictAudit] = []

    for rule in sorted_rules:
        if not _rule_applies(rule, query, delta):
            continue

        # Check drive constraint conflict against higher-priority lock
        if rule.required_drive is not None:
            if locked_drive is not None and locked_drive[0] != rule.required_drive:
                conflicts.append(
                    RuleConflictAudit(
                        winning_rule_id=locked_drive[1].rule_id,
                        winning_priority=locked_drive[1].priority,
                        overridden_rule_id=rule.rule_id,
                        overridden_priority=rule.priority,
                        conflict_field="required_drive",
                        detail=(
                            f"Rule {rule.rule_id}({rule.required_drive}) suppressed by "
                            f"{locked_drive[1].rule_id}({locked_drive[0]})"
                        ),
                    )
                )
                continue
            if locked_drive is None and rule.action == "REQUIRE_DRIVE":
                locked_drive = (rule.required_drive, rule)

        # Check max width cap conflict against higher-priority cap
        if rule.max_header_width_m is not None:
            if locked_max_width is None or rule.max_header_width_m < locked_max_width[0]:
                locked_max_width = (rule.max_header_width_m, rule)
            else:
                conflicts.append(
                    RuleConflictAudit(
                        winning_rule_id=locked_max_width[1].rule_id,
                        winning_priority=locked_max_width[1].priority,
                        overridden_rule_id=rule.rule_id,
                        overridden_priority=rule.priority,
                        conflict_field="max_header_width_m",
                        detail=(
                            f"Wider cap {rule.max_header_width_m}m from {rule.rule_id} "
                            f"bounded by tighter cap {locked_max_width[0]}m from {locked_max_width[1].rule_id}"
                        ),
                    )
                )

        if rule.action == "BOOST_WEIGHT":
            if (
                rule.min_header_width_m is not None
                and locked_max_width is not None
                and rule.min_header_width_m > locked_max_width[0]
            ):
                conflicts.append(
                    RuleConflictAudit(
                        winning_rule_id=locked_max_width[1].rule_id,
                        winning_priority=locked_max_width[1].priority,
                        overridden_rule_id=rule.rule_id,
                        overridden_priority=rule.priority,
                        conflict_field="min_header_width_m",
                        detail=(
                            f"Boost {rule.rule_id} requires >= {rule.min_header_width_m}m, "
                            f"blocked by cap <= {locked_max_width[0]}m"
                        ),
                    )
                )
                continue
            if rule.min_header_width_m is None or delta.header_width_m >= rule.min_header_width_m:
                effective_boost *= rule.boost_multiplier

        applied_ids.append(rule.rule_id)

    # Enforce resolved constraints on candidate delta
    if locked_drive is not None and delta.drive_type != locked_drive[0]:
        return RuleEvaluationResult(
            eligible=False,
            effective_boost=0.0,
            applied_rule_ids=tuple(applied_ids),
            rejection_reason=f"Rule {locked_drive[1].rule_id} mandates drive_type={locked_drive[0]}",
            conflicts=tuple(conflicts),
        )

    if locked_max_width is not None and delta.header_width_m > locked_max_width[0]:
        return RuleEvaluationResult(
            eligible=False,
            effective_boost=0.0,
            applied_rule_ids=tuple(applied_ids),
            rejection_reason=(
                f"Rule {locked_max_width[1].rule_id} caps header_width_m <= {locked_max_width[0]}"
            ),
            conflicts=tuple(conflicts),
        )

    return RuleEvaluationResult(
        eligible=True,
        effective_boost=round(effective_boost, 4),
        applied_rule_ids=tuple(applied_ids),
        rejection_reason=None,
        conflicts=tuple(conflicts),
    )


def intersect_segment(segment: HeaderWidthSegment, query: WidthQuerySpec) -> list[PostingEntry]:
    """Intersect inverted posting lists for fast candidate pre-filtering."""
    candidate_ids = set(segment.by_crop.get(query.crop.lower(), frozenset()))
    if not candidate_ids:
        return []
    if query.county_code:
        candidate_ids &= segment.by_county.get(query.county_code, frozenset())
    if query.preferred_drive:
        candidate_ids &= segment.by_drive_type.get(query.preferred_drive.lower(), frozenset())

    results: list[PostingEntry] = []
    for pid in sorted(candidate_ids):
        entry = segment.postings[pid]
        d = entry.delta
        if query.min_width_m is not None and d.header_width_m < query.min_width_m:
            continue
        if query.max_width_m is not None and d.header_width_m > query.max_width_m:
            continue
        if query.min_feed_rate_kg_s is not None and d.feed_rate_kg_s < query.min_feed_rate_kg_s:
            continue
        results.append(entry)
    return results
