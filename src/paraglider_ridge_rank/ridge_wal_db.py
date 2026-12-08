from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import threading
from typing import Any, Iterator


class OptimisticLockError(RuntimeError):
    """Raised when a stale expected_version collides during BEGIN IMMEDIATE."""

    def __init__(self, expected_version: int, actual_version: int, reason_code: str = "STALE_POLICY_VERSION") -> None:
        self.expected_version = expected_version
        self.actual_version = actual_version
        self.reason_code = reason_code
        super().__init__(f"{reason_code}: expected version {expected_version}, active version is {actual_version}")


class PolicyNotFoundError(LookupError):
    """Raised when a requested policy version does not exist."""


class RidgeWalStore:
    """Thread-safe SQLite WAL persistence with graceful in-memory fallback."""

    def __init__(self, db_path: str | Path | None = None) -> None:
        self.requested_path = str(db_path) if db_path is not None else ":memory:"
        self.degraded = False
        self.reason_code = "OK"
        self.fallback_error = ""
        self._lock = threading.RLock()
        self._conn = self._open_connection(self.requested_path)
        self._init_schema()

    def _open_connection(self, target: str) -> sqlite3.Connection:
        if target == ":memory:":
            conn = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
            conn.row_factory = sqlite3.Row
            return conn
        path = Path(target)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None, timeout=5.0)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=5000")
            return conn
        except (OSError, sqlite3.Error) as exc:
            self.degraded = True
            self.reason_code = "DB_DEGRADED_MEMORY"
            self.fallback_error = f"{type(exc).__name__}: {exc}"
            conn = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
            conn.row_factory = sqlite3.Row
            return conn

    def _init_schema(self) -> None:
        with self.begin_immediate() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS policy_revisions (
                    policy_id TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    actor TEXT NOT NULL,
                    note TEXT NOT NULL,
                    created_utc TEXT NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (policy_id, version)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS rank_journal (
                    seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    request_id TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    prev_hash TEXT NOT NULL,
                    entry_hash TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_utc TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dispatch_orders (
                    order_id TEXT PRIMARY KEY,
                    request_id TEXT NOT NULL UNIQUE,
                    status TEXT NOT NULL,
                    config_hash TEXT NOT NULL DEFAULT '',
                    payload_json TEXT NOT NULL,
                    version INTEGER NOT NULL DEFAULT 1,
                    created_utc TEXT NOT NULL,
                    updated_utc TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dispatch_events (
                    seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    order_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    created_utc TEXT NOT NULL,
                    actor TEXT NOT NULL DEFAULT 'dispatcher',
                    payload_json TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_dispatch_events_order ON dispatch_events(order_id, seq_id)"
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dispatch_warning_cursors (
                    order_id TEXT NOT NULL,
                    warning_id TEXT NOT NULL,
                    max_revision INTEGER NOT NULL,
                    latest_payload_json TEXT NOT NULL,
                    updated_utc TEXT NOT NULL,
                    PRIMARY KEY (order_id, warning_id)
                )
                """
            )

    @contextmanager
    def begin_immediate(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            else:
                self._conn.execute("COMMIT")

    def status_snapshot(self) -> dict[str, Any]:
        return {
            "requested_path": self.requested_path,
            "degraded": self.degraded,
            "reason_code": self.reason_code,
            "fallback_error": self.fallback_error,
        }

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _utc_now(self) -> str:
        return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def get_active_policy(self, policy_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT policy_id, version, config_hash, payload_json, actor, note, created_utc
                FROM policy_revisions
                WHERE policy_id = ? AND is_active = 1
                LIMIT 1
                """,
                (policy_id,),
            ).fetchone()
        if row is None:
            return None
        return {
            "policy_id": str(row["policy_id"]),
            "version": int(row["version"]),
            "config_hash": str(row["config_hash"]),
            "payload": json.loads(str(row["payload_json"])),
            "actor": str(row["actor"]),
            "note": str(row["note"]),
            "created_utc": str(row["created_utc"]),
        }

    def list_policy_versions(self, policy_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT policy_id, version, config_hash, actor, note, created_utc, is_active
                FROM policy_revisions
                WHERE policy_id = ?
                ORDER BY version ASC
                """,
                (policy_id,),
            ).fetchall()
        return [
            {
                "policy_id": str(row["policy_id"]),
                "version": int(row["version"]),
                "config_hash": str(row["config_hash"]),
                "actor": str(row["actor"]),
                "note": str(row["note"]),
                "created_utc": str(row["created_utc"]),
                "is_active": bool(row["is_active"]),
            }
            for row in rows
        ]

    def seed_policy_if_empty(
        self,
        policy_id: str,
        payload: dict[str, Any],
        config_hash: str,
        actor: str = "bootstrap",
        note: str = "initial seed",
    ) -> dict[str, Any]:
        with self.begin_immediate() as conn:
            existing = conn.execute(
                "SELECT version FROM policy_revisions WHERE policy_id = ? AND is_active = 1 LIMIT 1",
                (policy_id,),
            ).fetchone()
            if existing is None:
                now_utc = self._utc_now()
                payload_json = json.dumps(payload, sort_keys=True, ensure_ascii=False)
                conn.execute(
                    """
                    INSERT INTO policy_revisions (
                        policy_id, version, config_hash, payload_json, actor, note, created_utc, is_active
                    ) VALUES (?, 1, ?, ?, ?, ?, ?, 1)
                    """,
                    (policy_id, config_hash, payload_json, actor, note, now_utc),
                )
        active = self.get_active_policy(policy_id)
        if active is None:
            raise PolicyNotFoundError(f"failed to initialize policy {policy_id}")
        return active

    def commit_policy_revision(
        self,
        policy_id: str,
        expected_version: int,
        payload: dict[str, Any],
        config_hash: str,
        actor: str,
        note: str,
    ) -> dict[str, Any]:
        now_utc = self._utc_now()
        payload_json = json.dumps(payload, sort_keys=True, ensure_ascii=False)
        with self.begin_immediate() as conn:
            active_row = conn.execute(
                "SELECT version FROM policy_revisions WHERE policy_id = ? AND is_active = 1 LIMIT 1",
                (policy_id,),
            ).fetchone()
            current_version = int(active_row["version"]) if active_row is not None else 0
            if current_version != expected_version:
                raise OptimisticLockError(expected_version, current_version)
            max_row = conn.execute(
                "SELECT COALESCE(MAX(version), 0) AS max_ver FROM policy_revisions WHERE policy_id = ?",
                (policy_id,),
            ).fetchone()
            next_version = int(max_row["max_ver"]) + 1
            conn.execute(
                "UPDATE policy_revisions SET is_active = 0 WHERE policy_id = ? AND is_active = 1",
                (policy_id,),
            )
            conn.execute(
                """
                INSERT INTO policy_revisions (
                    policy_id, version, config_hash, payload_json, actor, note, created_utc, is_active
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 1)
                """,
                (policy_id, next_version, config_hash, payload_json, actor, note, now_utc),
            )
        active = self.get_active_policy(policy_id)
        assert active is not None
        return active

    def rollback_policy_revision(
        self,
        policy_id: str,
        expected_version: int,
        target_version: int,
        actor: str,
        note: str,
    ) -> dict[str, Any]:
        now_utc = self._utc_now()
        with self.begin_immediate() as conn:
            active_row = conn.execute(
                "SELECT version FROM policy_revisions WHERE policy_id = ? AND is_active = 1 LIMIT 1",
                (policy_id,),
            ).fetchone()
            current_version = int(active_row["version"]) if active_row is not None else 0
            if current_version != expected_version:
                raise OptimisticLockError(expected_version, current_version)
            target_row = conn.execute(
                """
                SELECT config_hash, payload_json
                FROM policy_revisions
                WHERE policy_id = ? AND version = ?
                LIMIT 1
                """,
                (policy_id, target_version),
            ).fetchone()
            if target_row is None:
                raise PolicyNotFoundError(f"target version {target_version} not found for {policy_id}")
            max_row = conn.execute(
                "SELECT COALESCE(MAX(version), 0) AS max_ver FROM policy_revisions WHERE policy_id = ?",
                (policy_id,),
            ).fetchone()
            next_version = int(max_row["max_ver"]) + 1
            conn.execute(
                "UPDATE policy_revisions SET is_active = 0 WHERE policy_id = ? AND is_active = 1",
                (policy_id,),
            )
            conn.execute(
                """
                INSERT INTO policy_revisions (
                    policy_id, version, config_hash, payload_json, actor, note, created_utc, is_active
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 1)
                """,
                (
                    policy_id,
                    next_version,
                    str(target_row["config_hash"]),
                    str(target_row["payload_json"]),
                    actor,
                    note or f"rollback to v{target_version}",
                    now_utc,
                ),
            )
        active = self.get_active_policy(policy_id)
        assert active is not None
        return active

    def last_journal_hash(self) -> tuple[int, str]:
        with self._lock:
            row = self._conn.execute(
                "SELECT seq_id, entry_hash FROM rank_journal ORDER BY seq_id DESC LIMIT 1"
            ).fetchone()
        if row is None:
            return 0, "0" * 64
        return int(row["seq_id"]), str(row["entry_hash"])

    def append_journal_row(
        self,
        request_id: str,
        config_hash: str,
        prev_hash: str,
        entry_hash: str,
        payload_json: str,
        created_utc: str,
    ) -> int:
        with self.begin_immediate() as conn:
            cursor = conn.execute(
                """
                INSERT INTO rank_journal (
                    request_id, config_hash, prev_hash, entry_hash, payload_json, created_utc
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (request_id, config_hash, prev_hash, entry_hash, payload_json, created_utc),
            )
            return int(cursor.lastrowid)

    def fetch_journal_rows(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT seq_id, request_id, config_hash, prev_hash, entry_hash, payload_json, created_utc
                FROM rank_journal
                ORDER BY seq_id ASC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [
            {
                "seq_id": int(row["seq_id"]),
                "request_id": str(row["request_id"]),
                "config_hash": str(row["config_hash"]),
                "prev_hash": str(row["prev_hash"]),
                "entry_hash": str(row["entry_hash"]),
                "payload": json.loads(str(row["payload_json"])),
                "created_utc": str(row["created_utc"]),
            }
            for row in rows
        ]

    # ------------------------------------------------------------------
    # Dispatch order persistence (排单生命周期 / 预警仲裁 / 幂等重试)
    # ------------------------------------------------------------------

    def _dispatch_row_to_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "order_id": str(row["order_id"]),
            "request_id": str(row["request_id"]),
            "status": str(row["status"]),
            "config_hash": str(row["config_hash"]),
            "payload": json.loads(str(row["payload_json"])),
            "version": int(row["version"]),
            "created_utc": str(row["created_utc"]),
            "updated_utc": str(row["updated_utc"]),
        }

    def get_dispatch_order(self, order_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM dispatch_orders WHERE order_id = ? LIMIT 1",
                (order_id,),
            ).fetchone()
        return None if row is None else self._dispatch_row_to_dict(row)

    def get_dispatch_order_by_request(self, request_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM dispatch_orders WHERE request_id = ? LIMIT 1",
                (request_id,),
            ).fetchone()
        return None if row is None else self._dispatch_row_to_dict(row)

    def list_dispatch_orders(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM dispatch_orders ORDER BY created_utc ASC, order_id ASC"
            ).fetchall()
        return [self._dispatch_row_to_dict(row) for row in rows]

    def insert_dispatch_event(
        self,
        order_id: str,
        event_type: str,
        payload: dict[str, Any],
        created_utc: str,
        actor: str = "dispatcher",
        conn: sqlite3.Connection | None = None,
    ) -> int:
        payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        if conn is not None:
            cursor = conn.execute(
                """
                INSERT INTO dispatch_events (order_id, event_type, created_utc, actor, payload_json)
                VALUES (?, ?, ?, ?, ?)
                """,
                (order_id, event_type, created_utc, actor, payload_json),
            )
            return int(cursor.lastrowid)
        with self.begin_immediate() as txn_conn:
            return self.insert_dispatch_event(
                order_id, event_type, payload, created_utc, actor, conn=txn_conn
            )

    def list_dispatch_events(self, order_id: str, limit: int = 500) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT seq_id, order_id, event_type, created_utc, actor, payload_json
                FROM dispatch_events
                WHERE order_id = ?
                ORDER BY seq_id ASC
                LIMIT ?
                """,
                (order_id, limit),
            ).fetchall()
        return [
            {
                "seq_id": int(row["seq_id"]),
                "order_id": str(row["order_id"]),
                "event_type": str(row["event_type"]),
                "created_utc": str(row["created_utc"]),
                "actor": str(row["actor"]),
                "payload": json.loads(str(row["payload_json"])),
            }
            for row in rows
        ]

    def get_warning_cursor(self, order_id: str, warning_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT order_id, warning_id, max_revision, latest_payload_json, updated_utc
                FROM dispatch_warning_cursors
                WHERE order_id = ? AND warning_id = ?
                LIMIT 1
                """,
                (order_id, warning_id),
            ).fetchone()
        if row is None:
            return None
        return {
            "order_id": str(row["order_id"]),
            "warning_id": str(row["warning_id"]),
            "max_revision": int(row["max_revision"]),
            "latest_payload": json.loads(str(row["latest_payload_json"])),
            "updated_utc": str(row["updated_utc"]),
        }

    def list_warning_cursors(self, order_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT order_id, warning_id, max_revision, latest_payload_json, updated_utc
                FROM dispatch_warning_cursors
                WHERE order_id = ?
                ORDER BY warning_id ASC
                """,
                (order_id,),
            ).fetchall()
        return [
            {
                "order_id": str(row["order_id"]),
                "warning_id": str(row["warning_id"]),
                "max_revision": int(row["max_revision"]),
                "latest_payload": json.loads(str(row["latest_payload_json"])),
                "updated_utc": str(row["updated_utc"]),
            }
            for row in rows
        ]
