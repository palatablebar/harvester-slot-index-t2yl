"""M3: County latitude-longitude grid sharding, tombstone compaction, and epoch config binding."""

from .contracts import (
    CompactionReport,
    ConfigHashMismatchError,
    GridShardKey,
    GridShardSnapshot,
    SlotMergeRejection,
    SlotMergeReport,
    TombstoneEntry,
    compute_grid_shard_id,
    haversine_km,
    slot_identity_key,
)
from .grid_sharding import compute_slot_fingerprint, recall_county_window_entries
from .service import CountyGridShardService
from .slot_merge import CanonicalSlot, MergePlan, plan_batch_merge

__all__ = [
    "CanonicalSlot",
    "CompactionReport",
    "ConfigHashMismatchError",
    "CountyGridShardService",
    "GridShardKey",
    "GridShardSnapshot",
    "MergePlan",
    "SlotMergeRejection",
    "SlotMergeReport",
    "TombstoneEntry",
    "compute_grid_shard_id",
    "compute_slot_fingerprint",
    "haversine_km",
    "plan_batch_merge",
    "recall_county_window_entries",
    "slot_identity_key",
]
