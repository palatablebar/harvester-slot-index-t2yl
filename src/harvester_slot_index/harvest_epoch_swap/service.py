"""Service facade coordinating WAL epoch pointer swaps and multi-module config_hash sync."""

from __future__ import annotations

from typing import Any

from harvester_slot_index.core.harvest_wal_db import HarvestWalDB, compute_config_hash
from harvester_slot_index.county_grid_shard.service import CountyGridShardService
from harvester_slot_index.fleet_avail_retriever.service import FleetAvailRetrieverService
from harvester_slot_index.harvest_sync_audit.service import HarvestSyncAuditService

from .contracts import EpochDescriptor, EpochSyncAck, SwapResult
from .epoch_wal_store import EpochWalStore


class HarvestEpochSwapService:
    """Atomically swaps active epoch pointers and broadcasts config_hash across 3 modules."""

    def __init__(
        self,
        wal_db: HarvestWalDB,
        shard_service: CountyGridShardService,
        retriever_service: FleetAvailRetrieverService,
        audit_service: HarvestSyncAuditService,
    ) -> None:
        self._store = EpochWalStore(wal_db)
        self._shard_service = shard_service
        self._retriever_service = retriever_service
        self._audit_service = audit_service

    def get_state(self) -> dict[str, Any]:
        return self._store.current_state()

    def derive_config_hash(
        self,
        defaults_config: dict[str, Any],
        policy_config: dict[str, Any],
        epoch_id: str,
    ) -> str:
        """Compute canonical config_hash binding active policies, defaults, and epoch."""
        return compute_config_hash(
            {
                "epoch_id": epoch_id,
                "defaults": defaults_config,
                "policies": policy_config,
            }
        )

    def _broadcast_refresh(
        self,
        epoch_id: str,
        config_hash: str,
        circuit_open: bool,
    ) -> tuple[EpochSyncAck, ...]:
        """Broadcast new epoch + config_hash to M3, M6, and M7."""
        shard_hash = self._shard_service.activate_epoch(
            epoch_id=epoch_id,
            config_hash=config_hash,
            circuit_open=circuit_open,
        )
        retriever_hash = self._retriever_service.sync_epoch_state(
            epoch_id=epoch_id,
            config_hash=config_hash,
            circuit_open=circuit_open,
        )
        audit_hash = self._audit_service.sync_epoch_state(
            epoch_id=epoch_id,
            config_hash=config_hash,
            circuit_open=circuit_open,
        )
        acks = (
            EpochSyncAck("county_grid_shard", epoch_id, shard_hash, circuit_open),
            EpochSyncAck("fleet_avail_retriever", epoch_id, retriever_hash, circuit_open),
            EpochSyncAck("harvest_sync_audit", epoch_id, audit_hash, circuit_open),
        )
        for ack in acks:
            if ack.config_hash != config_hash:
                raise RuntimeError(
                    f"Module {ack.module_name} failed config_hash sync: {ack.config_hash} != {config_hash}"
                )
        return acks

    def publish_epoch(
        self,
        descriptor: EpochDescriptor,
        expected_revision: int | None = None,
        shard_rows: list[dict[str, Any]] | None = None,
        mark_healthy: bool = True,
    ) -> SwapResult:
        """Persist staged rows, execute WAL optimistic pointer swap, and broadcast config_hash."""
        rev = self._store.current_revision() if expected_revision is None else expected_revision
        if shard_rows is not None:
            self._store.persist_staged_rows(descriptor.epoch_id, shard_rows)

        swapped = self._store.commit_pointer_swap(
            descriptor=descriptor,
            expected_revision=rev,
            mark_healthy=mark_healthy,
            circuit_open=False,
            status="ACTIVE" if mark_healthy else "STAGED_ACTIVE",
        )
        acks = self._broadcast_refresh(
            epoch_id=swapped["active_epoch"],
            config_hash=swapped["config_hash"],
            circuit_open=False,
        )
        self._audit_service.record_voucher(
            event_type="EPOCH_PUBLISH",
            epoch_id=swapped["active_epoch"],
            previous_epoch=swapped["previous_epoch"],
            config_hash=swapped["config_hash"],
            machine_id="-",
            detail={
                "revision": swapped["revision"],
                "posting_count": descriptor.posting_count,
                "shard_count": descriptor.shard_count,
                "synced_modules": [a.module_name for a in acks],
            },
        )
        return SwapResult(
            action="PUBLISH",
            previous_epoch=swapped["previous_epoch"],
            active_epoch=swapped["active_epoch"],
            healthy_epoch=swapped["healthy_epoch"],
            config_hash=swapped["config_hash"],
            revision=swapped["revision"],
            circuit_open=False,
            sync_acks=acks,
        )

    def rollback_to_healthy(
        self,
        reason: str,
        machine_id: str = "-",
        expected_revision: int | None = None,
    ) -> SwapResult:
        """Roll active pointer back to last healthy epoch (or trip circuit if none), refreshing config_hash."""
        state = self._store.current_state()
        rev = int(state["revision"]) if expected_revision is None else expected_revision
        target_epoch = str(state["healthy_epoch"])
        prev_epoch = str(state["active_epoch"])
        history = self._store.fetch_history(target_epoch)

        if history is None or target_epoch == "epoch-bootstrap-0":
            return self.trip_circuit_breaker(reason=reason, machine_id=machine_id, expected_revision=rev)

        rollback_hash = compute_config_hash(
            {
                "rollback_to": target_epoch,
                "base_hash": history["config_hash"],
                "revision": rev + 1,
                "reason": reason,
            }
        )
        manifest = history["manifest"]
        descriptor = EpochDescriptor(
            epoch_id=target_epoch,
            config_hash=rollback_hash,
            posting_count=int(manifest.get("posting_count", 0)),
            shard_count=int(manifest.get("shard_count", 0)),
            suppressed_tombstones=int(manifest.get("suppressed_tombstones", 0)),
            note=f"Rollback from {prev_epoch}: {reason}",
        )
        swapped = self._store.commit_pointer_swap(
            descriptor=descriptor,
            expected_revision=rev,
            mark_healthy=False,
            circuit_open=False,
            status="ROLLED_BACK",
        )
        acks = self._broadcast_refresh(
            epoch_id=swapped["active_epoch"],
            config_hash=swapped["config_hash"],
            circuit_open=False,
        )
        self._audit_service.record_voucher(
            event_type="EPOCH_ROLLBACK",
            epoch_id=swapped["active_epoch"],
            previous_epoch=prev_epoch,
            config_hash=swapped["config_hash"],
            machine_id=machine_id,
            detail={"revision": swapped["revision"], "reason": reason},
        )
        return SwapResult(
            action="ROLLBACK",
            previous_epoch=prev_epoch,
            active_epoch=swapped["active_epoch"],
            healthy_epoch=swapped["healthy_epoch"],
            config_hash=swapped["config_hash"],
            revision=swapped["revision"],
            circuit_open=False,
            sync_acks=acks,
        )

    def trip_circuit_breaker(
        self,
        reason: str,
        machine_id: str = "-",
        expected_revision: int | None = None,
    ) -> SwapResult:
        """Open circuit breaker on unrecoverable fault and broadcast refreshed config_hash."""
        state = self._store.current_state()
        rev = int(state["revision"]) if expected_revision is None else expected_revision
        prev_epoch = str(state["active_epoch"])
        circuit_hash = compute_config_hash(
            {
                "circuit_open": True,
                "epoch": prev_epoch,
                "revision": rev + 1,
                "reason": reason,
            }
        )
        descriptor = EpochDescriptor(
            epoch_id=prev_epoch,
            config_hash=circuit_hash,
            posting_count=0,
            shard_count=0,
            note=f"Circuit breaker opened: {reason}",
        )
        swapped = self._store.commit_pointer_swap(
            descriptor=descriptor,
            expected_revision=rev,
            mark_healthy=False,
            circuit_open=True,
            status="CIRCUIT_OPEN",
        )
        acks = self._broadcast_refresh(
            epoch_id=swapped["active_epoch"],
            config_hash=swapped["config_hash"],
            circuit_open=True,
        )
        self._audit_service.record_voucher(
            event_type="CIRCUIT_BREAK",
            epoch_id=swapped["active_epoch"],
            previous_epoch=prev_epoch,
            config_hash=swapped["config_hash"],
            machine_id=machine_id,
            detail={"revision": swapped["revision"], "reason": reason},
        )
        return SwapResult(
            action="CIRCUIT_BREAK",
            previous_epoch=prev_epoch,
            active_epoch=swapped["active_epoch"],
            healthy_epoch=swapped["healthy_epoch"],
            config_hash=swapped["config_hash"],
            revision=swapped["revision"],
            circuit_open=True,
            sync_acks=acks,
        )
