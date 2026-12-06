"""Service facade for header-width inverted indexing and policy rule arbitration."""

from __future__ import annotations

from typing import Any

from harvester_slot_index.combine_feed_parser.contracts import HarvestSlotDelta

from .contracts import (
    HeaderWidthSegment,
    PostingEntry,
    RuleEvaluationResult,
    WidthBandRule,
    WidthQuerySpec,
)
from .width_postings import arbitrate_rules_for_posting, build_width_segment, intersect_segment


class HeaderWidthIndexService:
    """Builds width/feed inverted segments and resolves rule priorities deterministically."""

    def __init__(self, policy_config: dict[str, Any] | None = None) -> None:
        raw_rules = (policy_config or {}).get("width_band_rules", [])
        self._rules: list[WidthBandRule] = [WidthBandRule.from_dict(r) for r in raw_rules]

    @property
    def rules(self) -> tuple[WidthBandRule, ...]:
        return tuple(sorted(self._rules, key=lambda r: (-r.priority, r.rule_id)))

    def update_rules(self, raw_rules: list[dict[str, Any]]) -> None:
        self._rules = [WidthBandRule.from_dict(r) for r in raw_rules]

    def build_segment(
        self,
        epoch_id: str,
        deltas: tuple[HarvestSlotDelta, ...] | list[HarvestSlotDelta],
    ) -> HeaderWidthSegment:
        return build_width_segment(epoch_id, deltas)

    def evaluate_posting(self, query: WidthQuerySpec, entry: PostingEntry) -> RuleEvaluationResult:
        return arbitrate_rules_for_posting(self._rules, query, entry.delta)

    def explain_arbitration(self, query: WidthQuerySpec, entry: PostingEntry) -> dict[str, Any]:
        """Return an auditable priority-arbitration breakdown for a posting."""
        outcome = arbitrate_rules_for_posting(self._rules, query, entry.delta)
        return {
            "posting_id": entry.posting_id,
            "machine_id": entry.delta.machine_id,
            "eligible": outcome.eligible,
            "effective_boost": outcome.effective_boost,
            "applied_rule_ids": list(outcome.applied_rule_ids),
            "rejection_reason": outcome.rejection_reason,
            "conflicts": [
                {
                    "winning_rule_id": c.winning_rule_id,
                    "winning_priority": c.winning_priority,
                    "overridden_rule_id": c.overridden_rule_id,
                    "overridden_priority": c.overridden_priority,
                    "conflict_field": c.conflict_field,
                    "detail": c.detail,
                }
                for c in outcome.conflicts
            ],
        }

    @staticmethod
    def segment_summary(segment: HeaderWidthSegment) -> dict[str, Any]:
        """Summarize posting distribution across width bands, feed tiers, and drives."""
        return {
            "epoch_id": segment.epoch_id,
            "total_postings": len(segment.postings),
            "width_bands": {k: len(v) for k, v in sorted(segment.by_width_band.items())},
            "feed_tiers": {k: len(v) for k, v in sorted(segment.by_feed_tier.items())},
            "drive_types": {k: len(v) for k, v in sorted(segment.by_drive_type.items())},
            "crops": {k: len(v) for k, v in sorted(segment.by_crop.items())},
        }

    def search_segment(
        self,
        segment: HeaderWidthSegment,
        query: WidthQuerySpec,
    ) -> list[tuple[PostingEntry, RuleEvaluationResult]]:
        """Intersect postings and return rule-compliant entries with arbitration traces."""
        matched = intersect_segment(segment, query)
        compliant: list[tuple[PostingEntry, RuleEvaluationResult]] = []
        for entry in matched:
            outcome = arbitrate_rules_for_posting(self._rules, query, entry.delta)
            if outcome.eligible:
                compliant.append((entry, outcome))
        return compliant
