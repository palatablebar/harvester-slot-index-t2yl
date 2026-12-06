"""SQLite WAL state engine with optimistic revision locking and atomic JSON export."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

EPOCH_POINTER_SINGLETON_ID = 1


class OptimisticEpochConflictError(RuntimeError):
    """Raised when a WAL BEGIN IMMEDIATE swap observes a stale revision."""


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


def compute_config_hash(payload: dict[str, Any]) -> str:
    """Compute a deterministic SHA-256 config hash from canonical JSON."""
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:16]


def atomic_write_json(target_path: str | Path, payload: dict[str, Any] | list[Any]) -> Path:
    """Persist JSON atomically via temp file + fsync + os.replace."""
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.name}.", suffix=".tmp", dir=str(dest.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, dest)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return dest


class HarvestWalDB:
    """Thread-safe SQLite WAL database wrapper for epoch pointers, tombstones, and sync ledger."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._init_schema()

    def connect(self) -> sqlite3.Connection:
        """Open a SQLite connection configured for WAL concurrency and manual transactions."""
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _init_schema(self) -> None:
        with self._lock:
            conn = self.connect()
            try:
                conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS harvest_epoch_state (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        active_epoch TEXT NOT NULL,
                        healthy_epoch TEXT NOT NULL,
                        config_hash TEXT NOT NULL,
                        revision INTEGER NOT NULL,
                        circuit_open INTEGER NOT NULL DEFAULT 0,
                        updated_at TEXT NOT NULL
                    );

                    CREATE TABLE IF NOT EXISTS harvest_epoch_history (
                        epoch_id TEXT PRIMARY KEY,
                        config_hash TEXT NOT NULL,
                        revision INTEGER NOT NULL,
                        status TEXT NOT NULL,
                        manifest_json TEXT NOT NULL,
                        created_at TEXT NOT NULL
                    );

                    CREATE TABLE IF NOT EXISTS harvester_tombstones (
                        machine_id TEXT PRIMARY KEY,
                        fault_code TEXT NOT NULL,
                        reason TEXT NOT NULL,
                        reverted_epoch TEXT NOT NULL,
                        permanent INTEGER NOT NULL DEFAULT 1,
                        created_at TEXT NOT NULL
                    );

                    CREATE TABLE IF NOT EXISTS harvest_slot_segments (
                        epoch_id TEXT NOT NULL,
                        shard_id TEXT NOT NULL,
                        machine_id TEXT NOT NULL,
                        window_start TEXT NOT NULL,
                        window_end TEXT NOT NULL,
                        payload_json TEXT NOT NULL,
                        PRIMARY KEY (epoch_id, shard_id, machine_id, window_start)
                    );

                    CREATE TABLE IF NOT EXISTS harvest_county_slots (
                        machine_id TEXT NOT NULL,
                        window_start TEXT NOT NULL,
                        window_end TEXT NOT NULL,
                        county_code TEXT NOT NULL,
                        shard_id TEXT NOT NULL,
                        seq_no INTEGER NOT NULL,
                        epoch_id TEXT NOT NULL,
                        payload_json TEXT NOT NULL,
                        updated_at TEXT NOT NULL,
                        PRIMARY KEY (machine_id, window_start, window_end)
                    );

                    CREATE INDEX IF NOT EXISTS idx_hcs_county_window
                        ON harvest_county_slots(county_code, window_start);
                    CREATE INDEX IF NOT EXISTS idx_hcs_machine
                        ON harvest_county_slots(machine_id);

                    CREATE TABLE IF NOT EXISTS harvest_sync_ledger (
                        event_id TEXT PRIMARY KEY,
                        event_type TEXT NOT NULL,
                        epoch_id TEXT NOT NULL,
                        previous_epoch TEXT NOT NULL,
                        config_hash TEXT NOT NULL,
                        machine_id TEXT NOT NULL,
                        voucher_digest TEXT NOT NULL,
                        detail_json TEXT NOT NULL,
                        created_at TEXT NOT NULL
                    );
                    """
                )
                now = utc_now_iso()
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute(
                    """
                    INSERT OR IGNORE INTO harvest_epoch_state
                    (id, active_epoch, healthy_epoch, config_hash, revision, circuit_open, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?);
                    """,
                    (EPOCH_POINTER_SINGLETON_ID, "epoch-bootstrap-0", "epoch-bootstrap-0", "bootstrap-000000", 0, 0, now),
                )
                conn.execute("COMMIT;")
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    def get_journal_mode(self) -> str:
        conn = self.connect()
        try:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""
        finally:
            conn.close()

    def get_epoch_state(self) -> dict[str, Any]:
        conn = self.connect()
        try:
            row = conn.execute(
                "SELECT active_epoch, healthy_epoch, config_hash, revision, circuit_open, updated_at "
                "FROM harvest_epoch_state WHERE id = ?;",
                (EPOCH_POINTER_SINGLETON_ID,),
            ).fetchone()
            if row is None:
                raise RuntimeError("Missing singleton epoch state row")
            return {
                "active_epoch": row["active_epoch"],
                "healthy_epoch": row["healthy_epoch"],
                "config_hash": row["config_hash"],
                "revision": int(row["revision"]),
                "circuit_open": bool(row["circuit_open"]),
                "updated_at": row["updated_at"],
            }
        finally:
            conn.close()

    def swap_epoch_pointer(
        self,
        new_epoch: str,
        new_config_hash: str,
        expected_revision: int,
        manifest: dict[str, Any],
        mark_healthy: bool = True,
        circuit_open: bool = False,
        status: str = "ACTIVE",
    ) -> dict[str, Any]:
        """Atomically advance the active epoch pointer using BEGIN IMMEDIATE and optimistic revision."""
        with self._lock:
            conn = self.connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                current = conn.execute(
                    "SELECT active_epoch, healthy_epoch, revision FROM harvest_epoch_state WHERE id = ?;",
                    (EPOCH_POINTER_SINGLETON_ID,),
                ).fetchone()
                if current is None:
                    raise RuntimeError("Missing singleton epoch state row")
                actual_rev = int(current["revision"])
                if actual_rev != expected_revision:
                    raise OptimisticEpochConflictError(
                        f"Optimistic revision conflict: expected={expected_revision}, actual={actual_rev}"
                    )
                next_revision = actual_rev + 1
                next_healthy = new_epoch if mark_healthy else str(current["healthy_epoch"])
                now = utc_now_iso()
                cursor = conn.execute(
                    """
                    UPDATE harvest_epoch_state
                    SET active_epoch = ?,
                        healthy_epoch = ?,
                        config_hash = ?,
                        revision = ?,
                        circuit_open = ?,
                        updated_at = ?
                    WHERE id = ? AND revision = ?;
                    """,
                    (
                        new_epoch,
                        next_healthy,
                        new_config_hash,
                        next_revision,
                        1 if circuit_open else 0,
                        now,
                        EPOCH_POINTER_SINGLETON_ID,
                        expected_revision,
                    ),
                )
                if cursor.rowcount != 1:
                    raise OptimisticEpochConflictError("Concurrent modification detected on epoch pointer")
                conn.execute(
                    """
                    INSERT OR REPLACE INTO harvest_epoch_history
                    (epoch_id, config_hash, revision, status, manifest_json, created_at)
                    VALUES (?, ?, ?, ?, ?, ?);
                    """,
                    (
                        new_epoch,
                        new_config_hash,
                        next_revision,
                        status,
                        json.dumps(manifest, sort_keys=True, ensure_ascii=False),
                        now,
                    ),
                )
                conn.execute("COMMIT;")
                return {
                    "previous_epoch": str(current["active_epoch"]),
                    "active_epoch": new_epoch,
                    "healthy_epoch": next_healthy,
                    "config_hash": new_config_hash,
                    "revision": next_revision,
                    "circuit_open": circuit_open,
                    "updated_at": now,
                }
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    def write_tombstone(
        self,
        machine_id: str,
        fault_code: str,
        reason: str,
        reverted_epoch: str,
        permanent: bool = True,
    ) -> dict[str, Any]:
        """Persist a non-resurrectable machine tombstone inside a WAL IMMEDIATE transaction."""
        now = utc_now_iso()
        with self._lock:
            conn = self.connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute(
                    """
                    INSERT INTO harvester_tombstones
                    (machine_id, fault_code, reason, reverted_epoch, permanent, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(machine_id) DO UPDATE SET
                        fault_code = excluded.fault_code,
                        reason = excluded.reason,
                        reverted_epoch = excluded.reverted_epoch,
                        permanent = MAX(harvester_tombstones.permanent, excluded.permanent),
                        created_at = excluded.created_at;
                    """,
                    (machine_id, fault_code, reason, reverted_epoch, 1 if permanent else 0, now),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()
        return {
            "machine_id": machine_id,
            "fault_code": fault_code,
            "reason": reason,
            "reverted_epoch": reverted_epoch,
            "permanent": permanent,
            "created_at": now,
        }

    def list_tombstones(self) -> dict[str, dict[str, Any]]:
        conn = self.connect()
        try:
            rows = conn.execute(
                "SELECT machine_id, fault_code, reason, reverted_epoch, permanent, created_at "
                "FROM harvester_tombstones;"
            ).fetchall()
            return {
                row["machine_id"]: {
                    "machine_id": row["machine_id"],
                    "fault_code": row["fault_code"],
                    "reason": row["reason"],
                    "reverted_epoch": row["reverted_epoch"],
                    "permanent": bool(row["permanent"]),
                    "created_at": row["created_at"],
                }
                for row in rows
            }
        finally:
            conn.close()

    def save_shard_slots(self, epoch_id: str, shard_slots: list[dict[str, Any]]) -> int:
        with self._lock:
            conn = self.connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute("DELETE FROM harvest_slot_segments WHERE epoch_id = ?;", (epoch_id,))
                for item in shard_slots:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO harvest_slot_segments
                        (epoch_id, shard_id, machine_id, window_start, window_end, payload_json)
                        VALUES (?, ?, ?, ?, ?, ?);
                        """,
                        (
                            epoch_id,
                            item["shard_id"],
                            item["machine_id"],
                            item["window_start"],
                            item["window_end"],
                            json.dumps(item, sort_keys=True, ensure_ascii=False),
                        ),
                    )
                conn.execute("COMMIT;")
                return len(shard_slots)
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    def upsert_county_slots(self, slot_rows: list[dict[str, Any]]) -> int:
        """Upsert canonical effective county slots keyed by (machine, window).

        This is the cumulative current-state projection: every accepted increment is
        merged into one row per slot, so recovery loads the complete county schedule
        directly without replaying or compacting stacked epoch layers.
        """
        if not slot_rows:
            return 0
        now = utc_now_iso()
        with self._lock:
            conn = self.connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                for item in slot_rows:
                    payload = item.get("payload") or item
                    conn.execute(
                        """
                        INSERT INTO harvest_county_slots
                            (machine_id, window_start, window_end, county_code, shard_id,
                             seq_no, epoch_id, payload_json, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(machine_id, window_start, window_end) DO UPDATE SET
                            county_code = excluded.county_code,
                            shard_id = excluded.shard_id,
                            seq_no = excluded.seq_no,
                            epoch_id = excluded.epoch_id,
                            payload_json = excluded.payload_json,
                            updated_at = excluded.updated_at;
                        """,
                        (
                            item["machine_id"],
                            item["window_start"],
                            item["window_end"],
                            item["county_code"],
                            item["shard_id"],
                            int(item["seq_no"]),
                            item["epoch_id"],
                            json.dumps(payload, sort_keys=True, ensure_ascii=False),
                            now,
                        ),
                    )
                conn.execute("COMMIT;")
                return len(slot_rows)
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    def list_county_slots(self) -> list[dict[str, Any]]:
        """Load every canonical county slot row in deterministic recall order."""
        conn = self.connect()
        try:
            rows = conn.execute(
                """
                SELECT machine_id, window_start, window_end, county_code, shard_id,
                       seq_no, epoch_id, payload_json, updated_at
                FROM harvest_county_slots
                ORDER BY county_code, machine_id, window_start, window_end;
                """
            ).fetchall()
            result: list[dict[str, Any]] = []
            for row in rows:
                try:
                    payload = json.loads(row["payload_json"])
                except (ValueError, TypeError):
                    payload = {}
                result.append(
                    {
                        "machine_id": row["machine_id"],
                        "window_start": row["window_start"],
                        "window_end": row["window_end"],
                        "county_code": row["county_code"],
                        "shard_id": row["shard_id"],
                        "seq_no": int(row["seq_no"]),
                        "epoch_id": row["epoch_id"],
                        "updated_at": row["updated_at"],
                        "payload": payload,
                    }
                )
            return result
        finally:
            conn.close()

    def count_county_slots(self) -> int:
        conn = self.connect()
        try:
            row = conn.execute("SELECT COUNT(*) AS n FROM harvest_county_slots;").fetchone()
            return int(row["n"]) if row else 0
        finally:
            conn.close()

    def load_shard_rows(self, epoch_id: str) -> list[dict[str, Any]]:
        """Load persisted per-epoch shard export rows (used for historical epoch recovery)."""
        conn = self.connect()
        try:
            rows = conn.execute(
                "SELECT payload_json FROM harvest_slot_segments WHERE epoch_id = ? ORDER BY rowid;",
                (epoch_id,),
            ).fetchall()
            result: list[dict[str, Any]] = []
            for row in rows:
                try:
                    item = json.loads(row["payload_json"])
                except (ValueError, TypeError):
                    continue
                if isinstance(item, dict):
                    result.append(item)
            return result
        finally:
            conn.close()

    def append_sync_ledger(
        self,
        event_id: str,
        event_type: str,
        epoch_id: str,
        previous_epoch: str,
        config_hash: str,
        machine_id: str,
        voucher_digest: str,
        detail: dict[str, Any],
    ) -> None:
        now = utc_now_iso()
        with self._lock:
            conn = self.connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute(
                    """
                    INSERT OR REPLACE INTO harvest_sync_ledger
                    (event_id, event_type, epoch_id, previous_epoch, config_hash, machine_id,
                     voucher_digest, detail_json, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        event_id,
                        event_type,
                        epoch_id,
                        previous_epoch,
                        config_hash,
                        machine_id,
                        voucher_digest,
                        json.dumps(detail, sort_keys=True, ensure_ascii=False),
                        now,
                    ),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    def query_recent_ledger(self, limit: int = 20) -> list[dict[str, Any]]:
        conn = self.connect()
        try:
            rows = conn.execute(
                """
                SELECT event_id, event_type, epoch_id, previous_epoch, config_hash,
                       machine_id, voucher_digest, detail_json, created_at
                FROM harvest_sync_ledger
                ORDER BY rowid DESC
                LIMIT ?;
                """,
                (max(1, limit),),
            ).fetchall()
            return [
                {
                    "event_id": r["event_id"],
                    "event_type": r["event_type"],
                    "epoch_id": r["epoch_id"],
                    "previous_epoch": r["previous_epoch"],
                    "config_hash": r["config_hash"],
                    "machine_id": r["machine_id"],
                    "voucher_digest": r["voucher_digest"],
                    "detail": json.loads(r["detail_json"]),
                    "created_at": r["created_at"],
                }
                for r in rows
            ]
        finally:
            conn.close()

    def get_epoch_history(self, epoch_id: str) -> dict[str, Any] | None:
        conn = self.connect()
        try:
            row = conn.execute(
                "SELECT epoch_id, config_hash, revision, status, manifest_json, created_at "
                "FROM harvest_epoch_history WHERE epoch_id = ?;",
                (epoch_id,),
            ).fetchone()
            if row is None:
                return None
            return {
                "epoch_id": row["epoch_id"],
                "config_hash": row["config_hash"],
                "revision": int(row["revision"]),
                "status": row["status"],
                "manifest": json.loads(row["manifest_json"]),
                "created_at": row["created_at"],
            }
        finally:
            conn.close()
