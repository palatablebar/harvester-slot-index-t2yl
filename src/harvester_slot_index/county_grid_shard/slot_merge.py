"""Cumulative county slot merge planning: cross-batch overlap and sequence guards.

The feed parser only validates conflicts *inside one payload*.  This module adds the
cumulative-store invariants required by county schedule release:

* every machine keeps all of its non-overlapping shifts; a new increment never wipes
  slots belonging to machines that did not report;
* a write whose ``seq_no`` is older than the machine's applied high-water mark is
  rejected as an out-of-order writeback (an exact same-key/same-seq replay is idempotent);
* a new slot overlapping any already-stored slot of the same machine is rejected.

Rejected events are isolated: accepted slots and previously stored shifts remain
queryable.  The planner is pure; the service owns persistence and snapshot rebuild.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

from harvester_slot_index.combine_feed_parser.contracts import (
    HarvestSlotDelta,
    intervals_overlap,
    parse_slot_window,
)

from .contracts import SlotMergeRejection, slot_identity_key


@dataclass(frozen=True)
class CanonicalSlot:
    """One persisted effective slot with the epoch that last wrote it."""

    delta: HarvestSlotDelta
    epoch_id: str = ""


@dataclass(frozen=True)
class MergePlan:
    """Decisions for one incoming batch against the canonical cumulative store."""

    applied: tuple[HarvestSlotDelta, ...]
    replayed: tuple[HarvestSlotDelta, ...]
    persist: tuple[HarvestSlotDelta, ...]
    rejected: tuple[SlotMergeRejection, ...]


def _overlaps_any(
    delta: HarvestSlotDelta,
    working: dict[tuple[str, str, str], HarvestSlotDelta],
    self_key: tuple[str, str, str],
) -> HarvestSlotDelta | None:
    """Return the stored same-machine slot overlapping delta, excluding its own key."""
    start_dt, end_dt = parse_slot_window(delta.window_start, delta.window_end)
    for key, other in working.items():
        if key == self_key or other.machine_id != delta.machine_id:
            continue
        other_start, other_end = parse_slot_window(other.window_start, other.window_end)
        if intervals_overlap(start_dt, end_dt, other_start, other_end):
            return other
    return None


def plan_batch_merge(
    canonical: dict[tuple[str, str, str], CanonicalSlot],
    incoming: Sequence[HarvestSlotDelta],
) -> MergePlan:
    """Validate and plan upserts for ``incoming`` against the canonical schedule."""
    ordered = sorted(
        incoming,
        key=lambda d: (d.machine_id, d.window_start, d.window_end, d.seq_no),
    )

    working: dict[tuple[str, str, str], HarvestSlotDelta] = {
        key: slot.delta for key, slot in canonical.items()
    }
    high_water: dict[str, int] = {}
    for slot in canonical.values():
        machine_id = slot.delta.machine_id
        high_water[machine_id] = max(high_water.get(machine_id, -1), slot.delta.seq_no)

    applied: list[HarvestSlotDelta] = []
    replayed: list[HarvestSlotDelta] = []
    persist: list[HarvestSlotDelta] = []
    rejected: list[SlotMergeRejection] = []

    for position, delta in enumerate(ordered):
        key = slot_identity_key(delta)
        machine_id = delta.machine_id
        existing = canonical.get(key)
        watermark = high_water.get(machine_id, -1)

        # Idempotent replay of the exact already-applied slot event.  This must run
        # before the watermark check so re-publishing an older batch stays safe.
        if existing is not None and existing.delta.seq_no == delta.seq_no:
            replayed.append(delta)
            persist.append(delta)
            working[key] = delta
            continue

        # Out-of-order old sequence writeback against the machine high-water mark.
        if delta.seq_no < watermark:
            rejected.append(
                SlotMergeRejection(
                    index=position,
                    machine_id=machine_id,
                    error_code="ERR_STALE_SEQ_NO",
                    reason=(
                        f"seq_no={delta.seq_no} is older than applied high-water "
                        f"seq={watermark} for machine {machine_id}; stale writeback rejected"
                    ),
                )
            )
            continue

        conflict = _overlaps_any(delta, working, key)
        if conflict is not None:
            rejected.append(
                SlotMergeRejection(
                    index=position,
                    machine_id=machine_id,
                    error_code="ERR_OVERLAPPING_SLOT_WINDOW",
                    reason=(
                        f"Slot [{delta.window_start}, {delta.window_end}) seq={delta.seq_no} "
                        f"overlaps existing shift [{conflict.window_start}, {conflict.window_end}) "
                        f"seq={conflict.seq_no} for machine {machine_id}"
                    ),
                )
            )
            continue

        applied.append(delta)
        persist.append(delta)
        working[key] = delta
        high_water[machine_id] = max(watermark, delta.seq_no)

    return MergePlan(
        applied=tuple(applied),
        replayed=tuple(replayed),
        persist=tuple(persist),
        rejected=tuple(rejected),
    )
