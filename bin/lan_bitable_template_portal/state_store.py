# -*- coding: utf-8 -*-
from __future__ import annotations

import json
import hashlib
import logging
import os
import queue
import re
import secrets
import sqlite3
import threading
import time
import uuid
from contextlib import closing, contextmanager, suppress
from pathlib import Path
from typing import Any

try:
    from upload_event_module.utils import get_data_file_path
except ModuleNotFoundError as exc:
    if exc.name != "upload_event_module":
        raise
    from ..upload_event_module.utils import get_data_file_path

try:
    from .migrations import run_schema_migrations, schema_health
    from .notice_undo_time import DEFAULT_UNDO_LIFETIME, undo_epoch
    from .identity_utils import (
        canonical_source_record_id,
        canonical_target_record_id,
        is_local_record_id,
        normalize_notice_identity_payload,
    )
except ImportError:
    from lan_bitable_template_portal.notice_undo_time import DEFAULT_UNDO_LIFETIME, undo_epoch
    from lan_bitable_template_portal.migrations import (
        run_schema_migrations,
        schema_health,
    )
    from lan_bitable_template_portal.identity_utils import (
        canonical_source_record_id,
        canonical_target_record_id,
        is_local_record_id,
        normalize_notice_identity_payload,
    )


DEFAULT_STATE_DB_NAME = "lan_portal_state.sqlite3"
LEGACY_CHANGE_NOTICE_TYPE = "设备变更"
CANONICAL_CHANGE_NOTICE_TYPE = "变更通告"
LOGGER = logging.getLogger(__name__)


class LanPortalStateStore:
    """SQLite-backed runtime state for the LAN portal.

    The database stores runtime data and user configuration. Legacy JSON files
    are migration inputs only and are never deleted or overwritten here.
    """

    SCHEMA_VERSION = 43
    _schema_process_lock = threading.RLock()
    _live_portal_restore_last: dict[str, float] = {}
    SOURCE_SCOPE_TABLES = {
        "110": "source_records_110",
        "A": "source_records_a",
        "B": "source_records_b",
        "C": "source_records_c",
        "D": "source_records_d",
        "E": "source_records_e",
        "H": "source_records_h",
        "CAMPUS": "source_records_campus",
        "ALL": "source_records_all",
    }
    SOURCE_TABLE_KEYS = (
        "maintenance",
        "change",
        "zhihang_change",
        "repair",
    )
    DOCUMENT_NAMESPACE_TABLES = {
        "notice_memory": "notice_memory",
        "notice_daily_summary": "daily_summary",
        "notice_work_status": "work_status",
        "notice_hidden_ongoing": "hidden_ongoing",
        "notice_action_job": "notice_actions",
        "qt_active_cache": "qt_active_cache",
        "qt_notice_history": "qt_notice_history",
        "runtime_state": "runtime_state",
    }
    REQUIRED_TABLES = [
        "meta",
        "settings",
        "auth_permissions",
        "auth_oauth_states",
        "auth_sessions",
        "permission_requests",
        "handover_links",
        "runtime_task_queue",
        "qt_active_items",
        "clipboard_candidates",
        "dialog_sessions",
        "repair_link_tasks",
        "source_snapshot_manifest",
        "source_snapshot_records",
        "source_table_snapshot_manifest",
        "source_table_snapshot_records",
        "event_month_snapshot_manifest",
        "event_month_snapshot_records",
        "notice_undo_actions",
        "notice_identity_map",
        "notice_work_type_overrides",
        "notice_upload_attachments",
        "mop_notice_bindings",
        "mop_fill_memory",
        "engineer_mop_local_files",
        "signature_link_tokens",
        "mop_temporary_signature_sessions",
        "mop_signature_usage_confirmations",
        "signature_crypto_migrations",
        "event_notice_operation_locks",
        "notice_remote_operations",
        "repair_management_operations",
        "repair_snapshot_sources",
        "repair_snapshot_records",
        "water_consumption_snapshot_meta",
        "water_consumption_records",
        "water_consumption_images",
        "water_consumption_operations",
        "water_consumption_record_edits",
        "critical_guard_tasks",
        "critical_guard_responses",
        "critical_guard_signature_sets",
        "critical_guard_memories",
        "critical_guard_scope_files",
        "critical_guard_scope_templates",
        "critical_guard_weather_state",
        "critical_guard_weather_tasks",
        "critical_guard_weather_jobs",
        "repair_project_status_index",
        "repair_management_change_log",
        "business_operation_audits",
        "deletion_audit_outbox",
        "schema_migrations",
    ]
    REQUIRED_INDEXES = [
        "idx_runtime_task_queue_status",
        "idx_auth_oauth_states_expiry",
        "idx_auth_sessions_expiry",
        "idx_qt_active_items_record_id",
        "idx_source_snapshot_manifest_status_time",
        "idx_source_snapshot_records_scope_order",
        "idx_source_table_snapshot_manifest_source_status",
        "idx_source_table_snapshot_records_scope_order",
        "idx_event_month_snapshot_manifest_month_status",
        "idx_event_month_snapshot_records_month_order",
        "idx_notice_undo_status_scope",
        "idx_notice_identity_active",
        "idx_notice_identity_source",
        "idx_notice_identity_target",
        "idx_notice_work_type_overrides_lookup",
        "idx_notice_upload_attachments_expiry",
        "idx_notice_upload_attachments_open",
        "idx_permission_requests_open_status",
        "idx_mop_notice_bindings_notice",
        "idx_mop_notice_bindings_template",
        "idx_mop_notice_bindings_mop",
        "idx_mop_fill_memory_updated",
        "idx_engineer_mop_local_notice",
        "idx_engineer_mop_local_status",
        "idx_signature_link_tokens_record",
        "idx_signature_link_tokens_expiry",
        "idx_mop_temp_signature_notice",
        "idx_mop_temp_signature_expiry",
        "idx_mop_signature_usage_notice",
        "idx_mop_signature_usage_token",
        "idx_signature_crypto_migrations_status",
        "idx_signature_crypto_migrations_updated",
        "idx_event_notice_operation_locks_expiry",
        "idx_notice_remote_operations_status",
        "idx_notice_remote_operations_target",
        "idx_repair_management_operations_status",
        "idx_repair_management_operations_record",
        "idx_repair_snapshot_records_source_sort",
        "idx_repair_snapshot_records_parent_sort",
        "idx_repair_snapshot_records_status_sort",
        "idx_water_consumption_scope_date",
        "idx_water_scope_day",
        "idx_water_series_day",
        "idx_water_consumption_filters",
        "idx_water_consumption_images_record",
        "idx_water_consumption_operations_updated",
        "idx_water_consumption_record_edits_record",
        "idx_critical_guard_tasks_status",
        "idx_critical_guard_responses_task_scope",
        "idx_critical_guard_responses_status",
        "idx_critical_guard_signature_sets_updated",
        "idx_critical_guard_memories_updated",
        "idx_critical_guard_scope_files_latest",
        "idx_critical_guard_scope_templates_updated",
        "idx_critical_guard_weather_tasks_task",
        "idx_critical_guard_weather_tasks_status",
        "idx_critical_guard_weather_jobs_updated",
        "idx_repair_project_status_state",
        "idx_repair_project_status_completed",
        "idx_repair_management_change_created",
        "idx_repair_management_change_record",
        "idx_business_operation_audits_domain_status",
        "idx_business_operation_audits_operation",
        "idx_business_operation_audits_target",
        "idx_deletion_audit_outbox_pending",
        "idx_event_outbox_idempotency",
    ]

    def __init__(
        self,
        db_path: str | Path | None = None,
        *,
        busy_timeout_ms: int = 5000,
    ):
        self.db_path = Path(db_path or get_data_file_path(DEFAULT_STATE_DB_NAME))
        self.busy_timeout_ms = max(0, int(busy_timeout_ms or 0))
        self._lock = threading.RLock()
        self._initialized = False
        self._initialized_db_identity: tuple[int, int] | None = None
        self._wal_initialized = False
        self._wal_scope = threading.local()
        self._verified_backup: tuple | None = None
        self._write_queue: queue.Queue[dict[str, Any] | None] | None = None
        self._write_thread: threading.Thread | None = None
        self._write_worker_lock = threading.Lock()
        self._write_worker_started = False
        self._write_worker_stop = threading.Event()
        self._write_worker_stats: dict[str, Any] = {
            "enabled": False,
            "queued": 0,
            "written": 0,
            "failed": 0,
            "last_error": "",
            "last_flush_at": 0.0,
            "queue_size": 0,
        }

    def _connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.db_path), timeout=self.busy_timeout_ms / 1000.0)
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        if not self._wal_initialized:
            current_mode = conn.execute("PRAGMA journal_mode").fetchone()
            if not current_mode or str(current_mode[0] or "").lower() != "wal":
                conn.execute("PRAGMA journal_mode = WAL")
            self._wal_initialized = True
        conn.execute("PRAGMA synchronous = NORMAL")
        return conn

    @contextmanager
    def _operation_connection(self):
        """Borrow only the current worker's idle connection between committed steps."""
        idle = getattr(self._wal_scope, "idle", None)
        if idle is None or idle[1] != self._database_file_identity():
            with closing(self._connect()) as conn:
                yield conn
            return
        conn = idle[0]
        # Nested storage calls must never commit an outer transaction.
        self._wal_scope.idle = None
        try:
            yield conn
        finally:
            if conn.in_transaction:
                conn.rollback()
        # Discard this lease on error. The surrounding scope still closes it.
        self._wal_scope.idle = idle

    @contextmanager
    def keep_wal_open(self):
        """Keep short-lived connections from closing the WAL between steps."""
        previous = getattr(self._wal_scope, "idle", None)
        self._wal_scope.idle = None
        connection = None
        try:
            try:
                with self._lock:
                    connection = self._connect()
                    # Closing the cursor leaves no open read transaction across network calls.
                    with closing(connection.execute("SELECT name FROM sqlite_schema LIMIT 1")) as cursor:
                        cursor.fetchone()
                    identity = self._database_file_identity()
                    if identity is not None:
                        self._wal_scope.idle = connection, identity
            except (sqlite3.Error, OSError):
                # This connection is optional. Normal reads and writes still report their errors.
                pass
            yield
        finally:
            self._wal_scope.idle = previous
            if connection is not None:
                with suppress(sqlite3.Error):
                    connection.close()

    @staticmethod
    def _write_worker_enabled() -> bool:
        return os.environ.get("CLIPFLOW_DISABLE_SQLITE_WRITE_WORKER") != "1"

    @staticmethod
    def _write_batch_window_seconds() -> float:
        raw = str(os.environ.get("CLIPFLOW_SQLITE_WRITE_BATCH_WINDOW_MS", "") or "").strip()
        try:
            value_ms = int(raw or "100")
        except Exception:
            value_ms = 100
        value_ms = max(0, min(value_ms, 1000))
        return value_ms / 1000.0

    @staticmethod
    def _write_queue_max_size() -> int:
        raw = str(
            os.environ.get("CLIPFLOW_SQLITE_WRITE_QUEUE_MAX_SIZE", "") or ""
        ).strip()
        try:
            value = int(raw or "5000")
        except Exception:
            value = 5000
        return max(100, min(value, 100_000))

    def _ensure_write_worker(self) -> bool:
        if not self._write_worker_enabled():
            return False
        with self._write_worker_lock:
            if (
                self._write_worker_stop.is_set()
                and self._write_thread
                and self._write_thread.is_alive()
            ):
                return False
            if self._write_worker_started and self._write_thread and self._write_thread.is_alive():
                return True
            self._write_worker_stop.clear()
            self._write_queue = queue.Queue(maxsize=self._write_queue_max_size())
            self._write_thread = threading.Thread(
                target=self._run_write_worker,
                name="ClipFlowSQLiteWriteWorker",
                daemon=True,
            )
            self._write_worker_started = True
            self._write_worker_stats["enabled"] = True
            self._write_worker_stats["max_queue_size"] = (
                self._write_queue_max_size()
            )
            self._write_thread.start()
            return True

    def _submit_background_write(self, operation: str, payload: dict[str, Any]) -> bool:
        if not self._ensure_write_worker():
            return False
        write_queue = self._write_queue
        if write_queue is None:
            return False
        try:
            with self._write_worker_lock:
                if self._write_worker_stop.is_set():
                    return False
                write_queue.put_nowait(
                    {
                        "operation": str(operation or "").strip(),
                        "payload": dict(payload or {}),
                        "queued_at": time.time(),
                    }
                )
            self._write_worker_stats["queued"] = int(
                self._write_worker_stats.get("queued") or 0
            ) + 1
            self._write_worker_stats["queue_size"] = write_queue.qsize()
            return True
        except Exception as exc:
            self._write_worker_stats["failed"] = int(
                self._write_worker_stats.get("failed") or 0
            ) + 1
            self._write_worker_stats["last_error"] = str(exc)
            return False

    def _run_write_worker(self) -> None:
        batch: list[dict[str, Any]] = []
        should_stop = False
        while not should_stop:
            write_queue = self._write_queue
            if write_queue is None:
                break
            try:
                item = write_queue.get(timeout=0.2)
            except queue.Empty:
                if self._write_worker_stop.is_set():
                    break
                continue
            if item is None:
                if batch:
                    self._flush_background_writes(batch)
                    batch = []
                if self._write_worker_stop.is_set():
                    break
                continue
            batch.append(item)
            deadline = time.monotonic() + self._write_batch_window_seconds()
            try:
                while len(batch) < 100:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    next_item = write_queue.get(timeout=remaining)
                    if next_item is not None:
                        batch.append(next_item)
                    else:
                        should_stop = self._write_worker_stop.is_set()
                        break
            except queue.Empty:
                pass
            self._flush_background_writes(batch)
            batch = []
            if (
                self._write_worker_stop.is_set()
                and write_queue.empty()
            ):
                should_stop = True
        if batch:
            self._flush_background_writes(batch)
        self._write_worker_stats["queue_size"] = (
            self._write_queue.qsize() if self._write_queue is not None else 0
        )
        self._write_worker_stats["enabled"] = False

    def _flush_background_writes(self, batch: list[dict[str, Any]]) -> None:
        if not batch:
            return
        now = time.time()
        effective_batch: list[dict[str, Any]] = []
        latest_backend_runtime: dict[str, dict[str, Any]] = {}
        for item in batch:
            operation = str(item.get("operation") or "").strip()
            payload = item.get("payload") if isinstance(item.get("payload"), dict) else {}
            if operation == "backend_runtime":
                key = self._text(payload.get("key"))
                if key:
                    latest_backend_runtime[key] = item
                    continue
            effective_batch.append(item)
        effective_batch.extend(latest_backend_runtime.values())
        try:
            with self._lock:
                with closing(self._connect()) as conn:
                    self._ensure_schema_locked(conn)
                    conn.execute("BEGIN IMMEDIATE")
                    for item in effective_batch:
                        operation = str(item.get("operation") or "").strip()
                        payload = item.get("payload") if isinstance(item.get("payload"), dict) else {}
                        if operation == "backend_runtime":
                            key = self._text(payload.get("key"))
                            if not key:
                                continue
                            value = payload.get("value")
                            normalized = dict(value) if isinstance(value, dict) else {}
                            conn.execute(
                                """
                                INSERT OR REPLACE INTO backend_runtime(key, value_json, updated_at)
                                VALUES (?, ?, ?)
                                """,
                                (key, self._json(normalized), now),
                            )
                        elif operation == "append_event":
                            source = self._text(payload.get("source")) or "unknown"
                            value = payload.get("value")
                            normalized = dict(value) if isinstance(value, dict) else {}
                            conn.execute(
                                """
                                INSERT INTO append_events(source, payload_json, created_at)
                                VALUES (?, ?, ?)
                                """,
                                (source, self._json(normalized), now),
                            )
                    conn.commit()
            self._write_worker_stats["written"] = int(
                self._write_worker_stats.get("written") or 0
            ) + len(batch)
            self._write_worker_stats["coalesced"] = int(
                self._write_worker_stats.get("coalesced") or 0
            ) + max(0, len(batch) - len(effective_batch))
            self._write_worker_stats["last_error"] = ""
            self._write_worker_stats["last_flush_at"] = now
            if self._write_queue is not None:
                self._write_worker_stats["queue_size"] = self._write_queue.qsize()
        except Exception as exc:
            self._write_worker_stats["failed"] = int(
                self._write_worker_stats.get("failed") or 0
            ) + len(batch)
            self._write_worker_stats["last_error"] = str(exc)
            if self._write_queue is not None:
                self._write_worker_stats["queue_size"] = self._write_queue.qsize()

    def shutdown_write_worker(self, *, timeout: float = 2.0) -> None:
        if not self._write_worker_started:
            return
        with self._write_worker_lock:
            self._write_worker_stop.set()
            write_queue = self._write_queue
            if write_queue is not None:
                try:
                    write_queue.put_nowait(None)
                except Exception:
                    pass
        thread = self._write_thread
        if thread and thread.is_alive():
            thread.join(timeout=max(0.1, float(timeout or 0)))
        still_alive = bool(thread and thread.is_alive())
        self._write_worker_stats["enabled"] = still_alive
        if still_alive:
            self._write_worker_stats["last_error"] = (
                "SQLite write worker shutdown timed out; queued writes are still draining."
            )

    def get_write_worker_stats(self) -> dict[str, Any]:
        stats = dict(self._write_worker_stats)
        queue_size = 0
        try:
            if self._write_queue is not None:
                queue_size = self._write_queue.qsize()
        except Exception:
            queue_size = 0
        stats["queue_size"] = queue_size
        stats["alive"] = bool(self._write_thread and self._write_thread.is_alive())
        stats["enabled"] = bool(stats.get("enabled")) and self._write_worker_enabled()
        return stats

    def acquire_event_notice_operation_lock(
        self,
        lock_key: str,
        *,
        owner: str = "",
        action: str = "",
        ttl_seconds: float = 180.0,
        payload: dict[str, Any] | None = None,
    ) -> tuple[bool, str]:
        lock_key = str(lock_key or "").strip()
        if not lock_key:
            return False, "缺少事件操作锁标识。"
        owner = str(owner or uuid.uuid4().hex).strip()
        now = time.time()
        lease_until = now + max(10.0, float(ttl_seconds or 180.0))
        payload_json = json.dumps(payload or {}, ensure_ascii=False)
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    """
                    SELECT owner, action, lease_until
                    FROM event_notice_operation_locks
                    WHERE lock_key=?
                    """,
                    (lock_key,),
                ).fetchone()
                if row and float(row["lease_until"] or 0) > now and row["owner"] != owner:
                    conn.rollback()
                    return (
                        False,
                        f"该通告正在处理，请稍后再试。当前动作：{row['action'] or '处理中'}",
                    )
                conn.execute(
                    """
                    INSERT OR REPLACE INTO event_notice_operation_locks(
                        lock_key, owner, action, payload_json, created_at, updated_at, lease_until
                    ) VALUES(
                        ?,
                        ?,
                        ?,
                        ?,
                        COALESCE((SELECT created_at FROM event_notice_operation_locks WHERE lock_key=?), ?),
                        ?,
                        ?
                    )
                    """,
                    (
                        lock_key,
                        owner,
                        str(action or ""),
                        payload_json,
                        lock_key,
                        now,
                        now,
                        lease_until,
                    ),
                )
                conn.commit()
        return True, owner

    def release_event_notice_operation_lock(self, lock_key: str, owner: str = "") -> bool:
        lock_key = str(lock_key or "").strip()
        if not lock_key:
            return False
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                if owner:
                    cursor = conn.execute(
                        "DELETE FROM event_notice_operation_locks WHERE lock_key=? AND owner=?",
                        (lock_key, str(owner or "").strip()),
                    )
                else:
                    cursor = conn.execute(
                        "DELETE FROM event_notice_operation_locks WHERE lock_key=?",
                        (lock_key,),
                    )
                conn.commit()
                return cursor.rowcount > 0

    def cleanup_event_notice_operation_locks(self) -> int:
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    "DELETE FROM event_notice_operation_locks WHERE lease_until<=?",
                    (now,),
                )
                conn.commit()
                return int(cursor.rowcount or 0)

    def acquire_notice_operation_lock(
        self,
        lock_key: str,
        *,
        owner: str = "",
        action: str = "",
        ttl_seconds: float = 180.0,
        payload: dict[str, Any] | None = None,
    ) -> tuple[bool, str]:
        return self.acquire_event_notice_operation_lock(
            lock_key,
            owner=owner,
            action=action,
            ttl_seconds=ttl_seconds,
            payload=payload,
        )

    def release_notice_operation_lock(self, lock_key: str, owner: str = "") -> bool:
        return self.release_event_notice_operation_lock(lock_key, owner)

    def renew_notice_operation_lock(self, lock_key: str, owner: str) -> bool:
        now = time.time()
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            cursor = conn.execute(
                "UPDATE event_notice_operation_locks SET lease_until=?, updated_at=? "
                "WHERE lock_key=? AND owner=? AND lease_until>?",
                (now + 180, now, lock_key, owner, now),
            )
            conn.commit()
            return cursor.rowcount == 1

    @classmethod
    def _notice_remote_operation_payload(
        cls, row: sqlite3.Row | None
    ) -> dict[str, Any] | None:
        if row is None:
            return None
        request_payload = cls._loads(str(row["request_json"] or ""), {})
        result_payload = cls._loads(str(row["result_json"] or ""), {})
        return {
            "operation_id": str(row["operation_id"] or ""),
            "operation_type": str(row["operation_type"] or ""),
            "lock_key": str(row["lock_key"] or ""),
            "status": str(row["status"] or ""),
            "request_hash": str(row["request_hash"] or ""),
            "request": request_payload if isinstance(request_payload, dict) else {},
            "target_record_id": str(row["target_record_id"] or ""),
            "expected_record_version": str(
                row["expected_record_version"] or ""
            ),
            "observed_record_version": str(
                row["observed_record_version"] or ""
            ),
            "result": result_payload if isinstance(result_payload, dict) else {},
            "error": str(row["error"] or ""),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    def begin_notice_remote_operation(
        self,
        *,
        operation_id: str,
        operation_type: str,
        lock_key: str = "",
        request: dict[str, Any] | None = None,
        target_record_id: str = "",
        expected_record_version: str = "",
    ) -> dict[str, Any]:
        normalized_operation_id = self._text(operation_id)
        if not normalized_operation_id:
            raise ValueError("notice remote operation_id is required")
        request_payload = dict(request or {})
        try:
            request_json = self._stable_json(request_payload)
        except (TypeError, ValueError):
            request_json = self._stable_json(
                json.loads(json.dumps(request_payload, ensure_ascii=False, default=str))
            )
        request_hash = hashlib.sha256(request_json.encode("utf-8")).hexdigest()
        now = time.time()
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                existing_row = conn.execute(
                    "SELECT * FROM notice_remote_operations WHERE operation_id = ?",
                    (normalized_operation_id,),
                ).fetchone()
                existing = self._notice_remote_operation_payload(existing_row)
                if existing:
                    if str(existing.get("request_hash") or "") != request_hash:
                        conn.rollback()
                        return {
                            **existing,
                            "conflict": True,
                            "replay": False,
                            "created": False,
                            "message": "相同操作编号对应了不同内容，已阻止重复执行。",
                        }
                    conn.rollback()
                    return {
                        **existing,
                        "conflict": False,
                        "created": False,
                        "replay": str(existing.get("status") or "")
                        in {"remote_written", "completed"},
                    }
                conn.execute(
                    """
                    INSERT INTO notice_remote_operations(
                        operation_id, operation_type, lock_key, status,
                        request_hash, request_json, target_record_id,
                        expected_record_version, observed_record_version,
                        result_json, error, created_at, updated_at
                    ) VALUES (?, ?, ?, 'intent', ?, ?, ?, ?, '', '{}', '', ?, ?)
                    """,
                    (
                        normalized_operation_id,
                        self._text(operation_type) or "unknown",
                        self._text(lock_key),
                        request_hash,
                        request_json,
                        self._text(target_record_id),
                        self._text(expected_record_version),
                        now,
                        now,
                    ),
                )
                row = conn.execute(
                    "SELECT * FROM notice_remote_operations WHERE operation_id = ?",
                    (normalized_operation_id,),
                ).fetchone()
                conn.commit()
        payload = self._notice_remote_operation_payload(row) or {}
        payload.update({"conflict": False, "replay": False, "created": True})
        return payload

    def mark_notice_remote_operation(
        self,
        operation_id: str,
        *,
        status: str | None,
        target_record_id: str | None = None,
        expected_record_version: str | None = None,
        observed_record_version: str | None = None,
        result: dict[str, Any] | None = None,
        error: str | None = None,
    ) -> dict[str, Any]:
        normalized_operation_id = self._text(operation_id)
        if not normalized_operation_id:
            raise ValueError("notice remote operation_id is required")
        now = time.time()
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                existing_row = conn.execute(
                    "SELECT * FROM notice_remote_operations WHERE operation_id = ?",
                    (normalized_operation_id,),
                ).fetchone()
                if not existing_row:
                    conn.rollback()
                    raise KeyError(f"notice remote operation not found: {normalized_operation_id}")
                existing = self._notice_remote_operation_payload(existing_row) or {}
                result_payload = dict(existing.get("result") or {})
                if result is not None:
                    result_payload.update(dict(result or {}))
                conn.execute(
                    """
                    UPDATE notice_remote_operations
                    SET status = ?,
                        target_record_id = ?,
                        expected_record_version = ?,
                        observed_record_version = ?,
                        result_json = ?,
                        error = ?,
                        updated_at = ?
                    WHERE operation_id = ?
                    """,
                    (
                        self._text(status if status is not None else existing.get("status")) or "unknown",
                        self._text(
                            target_record_id
                            if target_record_id is not None
                            else existing.get("target_record_id")
                        ),
                        self._text(
                            expected_record_version
                            if expected_record_version is not None
                            else existing.get("expected_record_version")
                        ),
                        self._text(
                            observed_record_version
                            if observed_record_version is not None
                            else existing.get("observed_record_version")
                        ),
                        self._json(result_payload),
                        self._text(
                            error if error is not None else existing.get("error")
                        ),
                        now,
                        normalized_operation_id,
                    ),
                )
                row = conn.execute(
                    "SELECT * FROM notice_remote_operations WHERE operation_id = ?",
                    (normalized_operation_id,),
                ).fetchone()
                delivery_ready = (status == "completed" or result_payload.get("message_first") is True)
                if (delivery_ready and result_payload.get("robot_background")
                        and result_payload.get("robot_delivery_state") == "pending"):
                    self._enqueue_outbox_event_locked(
                        conn, channel="notice_robot",
                        payload={"operation_id": normalized_operation_id,
                                 "idempotency_key": f"notice_robot:{normalized_operation_id}"},
                        now=now,
                    )
                if (delivery_ready and not normalized_operation_id.startswith(('qt_notice:','qt_upload:','qt_update:','qt_end:','qt_upload_replace:'))
                        and result_payload.get('dingtalk_targets') and result_payload.get('robot_payload')):
                    self._enqueue_outbox_event_locked(conn,channel='notice_dingtalk',
                        payload={'operation_id':normalized_operation_id,'idempotency_key':'notice_dingtalk:'+normalized_operation_id},now=now)
                conn.commit()
        return self._notice_remote_operation_payload(row) or {}

    def get_notice_remote_operation(
        self, operation_id: str
    ) -> dict[str, Any] | None:
        normalized_operation_id = self._text(operation_id)
        if not normalized_operation_id or not self.db_path.exists():
            return None
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT * FROM notice_remote_operations WHERE operation_id = ?",
                    (normalized_operation_id,),
                ).fetchone()
        return self._notice_remote_operation_payload(row)

    def list_notice_remote_operations(
        self,
        *,
        status: str = "",
        limit: int = 100,
        newest_first: bool = False,
        updated_since: float = 0,
    ) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        limit = max(1, min(int(limit or 100), 1000))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                if self._text(status):
                    order = "DESC" if newest_first else "ASC"
                    rows = conn.execute(
                        f"""
                        SELECT * FROM notice_remote_operations
                        WHERE status = ? AND updated_at >= ?
                        ORDER BY updated_at {order}
                        LIMIT ?
                        """,
                        (self._text(status), float(updated_since), limit),
                    ).fetchall()
                else:
                    order = "DESC" if newest_first else "ASC"
                    rows = conn.execute(
                        f"""
                        SELECT * FROM notice_remote_operations
                        ORDER BY updated_at {order}
                        LIMIT ?
                        """,
                        (limit,),
                    ).fetchall()
        return [
            payload
            for row in rows
            if (payload := self._notice_remote_operation_payload(row)) is not None
        ]

    def list_pending_event_robot_operations(
        self,
        *,
        now: float | None = None,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        """Return only due, verified event messages that still need delivery."""

        if not self.db_path.exists():
            return []
        due_at = float(time.time() if now is None else now)
        limit = max(1, min(int(limit or 20), 1000))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT *
                    FROM notice_remote_operations
                    WHERE status = 'remote_written'
                      AND json_extract(request_json, '$.notice_type') = '事件通告'
                      AND json_extract(result_json, '$.robot_delivery_state') = 'pending'
                      AND COALESCE(
                            CAST(json_extract(result_json, '$.remote_verified') AS INTEGER),
                            0
                          ) = 1
                      AND COALESCE(
                            CAST(json_extract(result_json, '$.local_projection_completed') AS INTEGER),
                            0
                          ) = 1
                      AND COALESCE(
                            CAST(json_extract(result_json, '$.robot_next_retry_at') AS REAL),
                            0
                          ) <= ?
                    ORDER BY updated_at ASC
                    LIMIT ?
                    """,
                    (due_at, limit),
                ).fetchall()
        return [
            payload
            for row in rows
            if (payload := self._notice_remote_operation_payload(row)) is not None
        ]

    def list_notice_remote_operations_for_target(
        self,
        target_record_id: str,
        *,
        limit: int = 1000,
    ) -> list[dict[str, Any]]:
        normalized_target = self._text(target_record_id)
        if not normalized_target or not self.db_path.exists():
            return []
        limit = max(1, min(int(limit or 1000), 1000))
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT *
                    FROM notice_remote_operations
                    WHERE target_record_id = ?
                    ORDER BY created_at ASC, updated_at ASC
                    LIMIT ?
                    """,
                    (normalized_target, limit),
                ).fetchall()
        return [
            payload
            for row in rows
            if (payload := self._notice_remote_operation_payload(row)) is not None
        ]

    def find_recoverable_notice_remote_operation(
        self,
        *,
        operation_type: str,
        target_record_id: str,
    ) -> dict[str, Any] | None:
        normalized_type = self._text(operation_type)
        normalized_target = self._text(target_record_id)
        if (
            not normalized_type
            or not normalized_target
            or not self.db_path.exists()
        ):
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT *
                    FROM notice_remote_operations
                    WHERE operation_type = ?
                      AND target_record_id = ?
                      AND status IN ('verified', 'executing', 'remote_written')
                    ORDER BY updated_at DESC
                    LIMIT 1
                    """,
                    (normalized_type, normalized_target),
                ).fetchone()
        return self._notice_remote_operation_payload(row)

    def cleanup_notice_remote_operations(
        self,
        *,
        completed_before: float,
        failed_before: float,
    ) -> int:
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    DELETE FROM notice_remote_operations
                    WHERE (status = 'completed' AND updated_at < ?)
                       OR (status = 'failed' AND updated_at < ?)
                    """,
                    (
                        float(completed_before or 0),
                        float(failed_before or 0),
                    ),
                )
                conn.commit()
                return int(cursor.rowcount or 0)

    def _database_file_identity(self) -> tuple[int, int] | None:
        try:
            stat = self.db_path.stat()
            device = int(getattr(stat, "st_dev", 0) or 0)
            inode = int(getattr(stat, "st_ino", 0) or 0)
            if inode <= 0:
                return None
            return device, inode
        except OSError:
            return None

    def _schema_version_matches_locked(self, conn: sqlite3.Connection, version: int | None = None) -> bool:
        try:
            row = conn.execute(
                "SELECT value FROM meta WHERE key='schema_version'"
            ).fetchone()
        except sqlite3.Error:
            return False
        if row is None:
            return False
        try:
            return int(row["value"] or 0) == (self.SCHEMA_VERSION if version is None else version)
        except (KeyError, TypeError, ValueError):
            return False

    def _ensure_schema_locked(self, conn: sqlite3.Connection) -> None:
        db_identity = self._database_file_identity()
        if (
            self._initialized
            and db_identity is not None
            and db_identity == self._initialized_db_identity
        ):
            return
        if (
            self._initialized
            and db_identity is None
            and self._schema_version_matches_locked(conn)
        ):
            return
        self._initialized = False
        with self._schema_process_lock:
            # Version 43 changes data only. An initialized v42 store needs no table
            # rebuild, historical backfill or repair of unrelated business domains.
            if self.SCHEMA_VERSION == 43 and self._schema_version_matches_locked(conn, 42):
                run_schema_migrations(conn, target_version=self.SCHEMA_VERSION)
                conn.execute("UPDATE meta SET value='43' WHERE key='schema_version'")
                conn.commit()
                self._initialized = True
                self._initialized_db_identity = self._database_file_identity()
                return
            if self._schema_version_matches_locked(conn):
                self._migrate_legacy_change_notice_labels_locked(conn)
                self._cleanup_invalid_notice_identity_targets_locked(conn)
                conn.commit()
                self._initialized = True
                self._initialized_db_identity = self._database_file_identity()
                return
            self._initialize_schema_locked(conn)
            self._initialized = True
            self._initialized_db_identity = self._database_file_identity()

    def _initialize_schema_locked(self, conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS ongoing_items (
                identity TEXT PRIMARY KEY,
                active_item_id TEXT,
                record_id TEXT,
                source_record_id TEXT,
                work_type TEXT,
                notice_type TEXT,
                title TEXT,
                building TEXT,
                building_codes_json TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                updated_at REAL NOT NULL,
                snapshot_id TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS json_documents (
                namespace TEXT NOT NULL,
                key TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY(namespace, key)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS auth_permissions (
                open_id TEXT PRIMARY KEY,
                name TEXT,
                role TEXT,
                scopes_json TEXT NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1,
                payload_json TEXT NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS auth_oauth_states (
                state_hash TEXT PRIMARY KEY,
                redirect_uri TEXT NOT NULL,
                next_path TEXT NOT NULL,
                expires_at REAL NOT NULL,
                consumed_at REAL,
                payload_json TEXT NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_auth_oauth_states_expiry
            ON auth_oauth_states(expires_at, consumed_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS auth_sessions (
                session_hash TEXT PRIMARY KEY,
                user_json TEXT NOT NULL,
                role TEXT NOT NULL,
                allowed_scopes_json TEXT NOT NULL,
                expires_at REAL NOT NULL,
                last_seen_at REAL NOT NULL,
                revoked_at REAL,
                payload_json TEXT NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_auth_sessions_expiry
            ON auth_sessions(expires_at, revoked_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS permission_requests (
                request_id TEXT PRIMARY KEY,
                open_id TEXT NOT NULL,
                name TEXT,
                requested_scopes_json TEXT NOT NULL,
                reason TEXT,
                status TEXT NOT NULL,
                code_hash TEXT NOT NULL,
                code_salt TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 5,
                expires_at REAL NOT NULL,
                approved_at REAL,
                payload_json TEXT NOT NULL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS notice_upload_attachments (
                upload_id TEXT PRIMARY KEY,
                open_id TEXT,
                file_name TEXT,
                mime_type TEXT,
                size INTEGER NOT NULL,
                content BLOB NOT NULL,
                payload_json TEXT NOT NULL,
                created_at REAL NOT NULL,
                expires_at REAL NOT NULL,
                used_at REAL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_notice_upload_attachments_expiry
            ON notice_upload_attachments(expires_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_notice_upload_attachments_open
            ON notice_upload_attachments(open_id, created_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS mop_notice_bindings (
                binding_id TEXT PRIMARY KEY,
                notice_key TEXT NOT NULL,
                template_key TEXT,
                scope TEXT,
                notice_title TEXT,
                notice_status TEXT,
                source_record_id TEXT,
                target_record_id TEXT,
                active_item_id TEXT,
                mop_app_token TEXT,
                mop_table_id TEXT,
                mop_record_id TEXT NOT NULL,
                mop_title TEXT,
                mop_attachment_token TEXT,
                mop_attachment_name TEXT,
                selected_sheet TEXT,
                payload_json TEXT NOT NULL,
                updated_by TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                deleted_at REAL
            )
            """
        )
        self._ensure_column_locked(conn, "mop_notice_bindings", "template_key", "TEXT")
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_mop_notice_bindings_notice
            ON mop_notice_bindings(notice_key, scope, deleted_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_mop_notice_bindings_template
            ON mop_notice_bindings(template_key, scope, deleted_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_mop_notice_bindings_mop
            ON mop_notice_bindings(mop_record_id, mop_attachment_token, deleted_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS mop_fill_memory (
                memory_key TEXT PRIMARY KEY,
                mop_title TEXT,
                mop_file_name TEXT,
                sheet_name TEXT,
                payload_json TEXT NOT NULL,
                updated_by TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_mop_fill_memory_updated
            ON mop_fill_memory(updated_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS engineer_mop_local_files (
                upload_id TEXT PRIMARY KEY,
                scope TEXT,
                source_record_id TEXT,
                notice_key TEXT,
                notice_title TEXT,
                original_file_name TEXT,
                local_file_path TEXT NOT NULL,
                file_size INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                detected_json TEXT NOT NULL,
                warnings_json TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                created_by_openid TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                deleted_at REAL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_engineer_mop_local_notice
            ON engineer_mop_local_files(source_record_id, notice_key, deleted_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_engineer_mop_local_status
            ON engineer_mop_local_files(status, updated_at, deleted_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS signature_link_tokens (
                token_id TEXT PRIMARY KEY,
                record_id TEXT NOT NULL,
                token_hash TEXT NOT NULL UNIQUE,
                created_by TEXT,
                payload_json TEXT NOT NULL,
                created_at REAL NOT NULL,
                expires_at REAL NOT NULL,
                used_at REAL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_signature_link_tokens_record
            ON signature_link_tokens(record_id, expires_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_signature_link_tokens_expiry
            ON signature_link_tokens(expires_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS mop_temporary_signature_sessions (
                temp_id TEXT PRIMARY KEY,
                scope TEXT,
                notice_key TEXT,
                role TEXT NOT NULL,
                display_name TEXT NOT NULL,
                recipient_open_ids_json TEXT NOT NULL,
                status TEXT NOT NULL,
                token_hash TEXT NOT NULL UNIQUE,
                expires_at REAL NOT NULL,
                temporary_record_id TEXT,
                signature_file_token TEXT,
                created_by TEXT,
                payload_json TEXT NOT NULL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_mop_temp_signature_notice
            ON mop_temporary_signature_sessions(scope, notice_key, role, status)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_mop_temp_signature_expiry
            ON mop_temporary_signature_sessions(expires_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS mop_signature_usage_confirmations (
                confirmation_id TEXT PRIMARY KEY,
                scope TEXT,
                notice_key TEXT,
                role TEXT NOT NULL,
                signer_record_id TEXT NOT NULL,
                signer_open_id TEXT,
                signer_name TEXT,
                requested_by_openid TEXT,
                requested_by_name TEXT,
                status TEXT NOT NULL,
                token_hash TEXT NOT NULL UNIQUE,
                payload_json TEXT NOT NULL,
                created_at REAL NOT NULL,
                expires_at REAL NOT NULL,
                confirmed_at REAL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_mop_signature_usage_notice
            ON mop_signature_usage_confirmations(scope, notice_key, signer_record_id, status)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_mop_signature_usage_token
            ON mop_signature_usage_confirmations(token_hash, expires_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS signature_crypto_migrations (
                table_id TEXT NOT NULL,
                record_id TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                error TEXT,
                payload_json TEXT NOT NULL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY(table_id, record_id)
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_signature_crypto_migrations_status
            ON signature_crypto_migrations(status, updated_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_signature_crypto_migrations_updated
            ON signature_crypto_migrations(updated_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS event_notice_operation_locks (
                lock_key TEXT PRIMARY KEY,
                owner TEXT NOT NULL,
                action TEXT,
                payload_json TEXT NOT NULL DEFAULT '{}',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                lease_until REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_event_notice_operation_locks_expiry
            ON event_notice_operation_locks(lease_until)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS notice_remote_operations (
                operation_id TEXT PRIMARY KEY,
                operation_type TEXT NOT NULL,
                lock_key TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL,
                request_hash TEXT NOT NULL,
                request_json TEXT NOT NULL DEFAULT '{}',
                target_record_id TEXT NOT NULL DEFAULT '',
                expected_record_version TEXT NOT NULL DEFAULT '',
                observed_record_version TEXT NOT NULL DEFAULT '',
                result_json TEXT NOT NULL DEFAULT '{}',
                error TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_notice_remote_operations_status
            ON notice_remote_operations(status, updated_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_notice_remote_operations_target
            ON notice_remote_operations(target_record_id, updated_at DESC)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS handover_links (
                scope TEXT PRIMARY KEY,
                url TEXT,
                updated_by TEXT,
                payload_json TEXT NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        for table in sorted(set(self.DOCUMENT_NAMESPACE_TABLES.values())):
            conn.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {table} (
                    key TEXT PRIMARY KEY,
                    payload_json TEXT NOT NULL,
                    updated_at REAL NOT NULL
                )
                """
            )
            conn.execute(
                f"CREATE INDEX IF NOT EXISTS idx_{table}_updated_at ON {table}(updated_at)"
            )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS append_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_append_events_source_id ON append_events(source, id)"
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS backend_runtime (
                key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS event_outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                channel TEXT NOT NULL,
                idempotency_key TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        self._ensure_column_locked(
            conn,
            "event_outbox",
            "idempotency_key",
            "TEXT NOT NULL DEFAULT ''",
        )
        self._ensure_column_locked(
            conn,
            "event_outbox",
            "attempts",
            "INTEGER NOT NULL DEFAULT 0",
        )
        self._ensure_column_locked(
            conn,
            "event_outbox",
            "last_error",
            "TEXT NOT NULL DEFAULT ''",
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_event_outbox_channel_status
            ON event_outbox(channel, status, id)
            """
        )
        conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_event_outbox_idempotency
            ON event_outbox(channel, idempotency_key)
            WHERE idempotency_key <> ''
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS runtime_task_queue (
                queue_name TEXT NOT NULL,
                job_id TEXT NOT NULL,
                status TEXT NOT NULL,
                available_at REAL NOT NULL DEFAULT 0,
                lease_until REAL NOT NULL DEFAULT 0,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT NOT NULL DEFAULT '',
                payload_json TEXT NOT NULL DEFAULT '{}',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY(queue_name, job_id)
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_runtime_task_queue_status
            ON runtime_task_queue(queue_name, status, available_at, updated_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS repair_management_operations (
                operation_id TEXT PRIMARY KEY,
                operation_type TEXT NOT NULL,
                scope TEXT NOT NULL,
                status TEXT NOT NULL,
                payload_hash TEXT NOT NULL DEFAULT '',
                record_id TEXT NOT NULL DEFAULT '',
                summary_record_id TEXT NOT NULL DEFAULT '',
                result_json TEXT NOT NULL DEFAULT '{}',
                last_error TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_repair_management_operations_status
            ON repair_management_operations(status, updated_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_repair_management_operations_record
            ON repair_management_operations(operation_type, summary_record_id, record_id)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS business_operation_audits (
                audit_id TEXT PRIMARY KEY,
                operation_id TEXT NOT NULL DEFAULT '',
                domain TEXT NOT NULL,
                action TEXT NOT NULL,
                status TEXT NOT NULL,
                scope TEXT NOT NULL DEFAULT '',
                actor_open_id TEXT NOT NULL DEFAULT '',
                actor_name TEXT NOT NULL DEFAULT '',
                active_item_id TEXT NOT NULL DEFAULT '',
                source_record_id TEXT NOT NULL DEFAULT '',
                target_record_id TEXT NOT NULL DEFAULT '',
                summary_record_id TEXT NOT NULL DEFAULT '',
                related_record_ids_json TEXT NOT NULL DEFAULT '[]',
                remote_written INTEGER NOT NULL DEFAULT 0,
                message_sent INTEGER NOT NULL DEFAULT 0,
                warning TEXT NOT NULL DEFAULT '',
                error_stage TEXT NOT NULL DEFAULT '',
                error TEXT NOT NULL DEFAULT '',
                metadata_json TEXT NOT NULL DEFAULT '{}',
                started_at REAL NOT NULL,
                completed_at REAL NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_business_operation_audits_domain_status
            ON business_operation_audits(domain, status, updated_at DESC)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_business_operation_audits_operation
            ON business_operation_audits(operation_id, updated_at DESC)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_business_operation_audits_target
            ON business_operation_audits(
                target_record_id, summary_record_id, updated_at DESC
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS deletion_audit_outbox (
                audit_id TEXT PRIMARY KEY,
                operation_id TEXT NOT NULL DEFAULT '',
                source TEXT NOT NULL DEFAULT '',
                deletion_type TEXT NOT NULL DEFAULT '',
                business_type TEXT NOT NULL DEFAULT '',
                scope TEXT NOT NULL DEFAULT '',
                record_name TEXT NOT NULL DEFAULT '',
                actor_name TEXT NOT NULL DEFAULT '',
                actor_open_id TEXT NOT NULL DEFAULT '',
                source_record_id TEXT NOT NULL DEFAULT '',
                target_record_id TEXT NOT NULL DEFAULT '',
                local_record_id TEXT NOT NULL DEFAULT '',
                remote_deleted INTEGER NOT NULL DEFAULT 0,
                local_only INTEGER NOT NULL DEFAULT 0,
                detail_json TEXT NOT NULL DEFAULT '{}',
                status TEXT NOT NULL DEFAULT 'pending',
                attempts INTEGER NOT NULL DEFAULT 0,
                remote_record_id TEXT NOT NULL DEFAULT '',
                last_error TEXT NOT NULL DEFAULT '',
                next_attempt_at REAL NOT NULL DEFAULT 0,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                uploaded_at REAL NOT NULL DEFAULT 0
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_deletion_audit_outbox_pending
            ON deletion_audit_outbox(status, next_attempt_at, updated_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS repair_snapshot_sources (
                source_key TEXT PRIMARY KEY,
                app_token TEXT NOT NULL DEFAULT '',
                table_id TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'empty',
                record_count INTEGER NOT NULL DEFAULT 0,
                fields_json TEXT NOT NULL DEFAULT '[]',
                meta_json TEXT NOT NULL DEFAULT '{}',
                error TEXT NOT NULL DEFAULT '',
                refreshed_at REAL NOT NULL DEFAULT 0,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS repair_snapshot_records (
                source_key TEXT NOT NULL,
                record_id TEXT NOT NULL,
                parent_record_id TEXT NOT NULL DEFAULT '',
                scope_codes_json TEXT NOT NULL DEFAULT '[]',
                title TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT '',
                search_text TEXT NOT NULL DEFAULT '',
                sort_time REAL NOT NULL DEFAULT 0,
                payload_json TEXT NOT NULL,
                source_updated_at REAL NOT NULL DEFAULT 0,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY(source_key, record_id)
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_repair_snapshot_records_source_sort
            ON repair_snapshot_records(source_key, sort_time DESC, record_id)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_repair_snapshot_records_parent_sort
            ON repair_snapshot_records(source_key, parent_record_id, sort_time DESC, record_id)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_repair_snapshot_records_status_sort
            ON repair_snapshot_records(source_key, status, sort_time DESC, record_id)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS water_consumption_snapshot_meta (
                source_key TEXT PRIMARY KEY,
                app_token TEXT NOT NULL DEFAULT '',
                table_id TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'empty',
                record_count INTEGER NOT NULL DEFAULT 0,
                fields_json TEXT NOT NULL DEFAULT '[]',
                options_json TEXT NOT NULL DEFAULT '{}',
                error TEXT NOT NULL DEFAULT '',
                snapshot_version INTEGER NOT NULL DEFAULT 0,
                refreshed_at REAL NOT NULL DEFAULT 0,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS water_consumption_records (
                record_id TEXT PRIMARY KEY,
                scope_code TEXT NOT NULL,
                building TEXT NOT NULL,
                meter TEXT NOT NULL DEFAULT '',
                frequency TEXT NOT NULL DEFAULT '',
                shift_name TEXT NOT NULL DEFAULT '',
                statistic_date_ms INTEGER NOT NULL DEFAULT 0,
                statistic_date_key TEXT NOT NULL DEFAULT '',
                meter_value REAL,
                corrected_usage REAL,
                computed_usage REAL,
                previous_date_text TEXT NOT NULL DEFAULT '',
                previous_value_text TEXT NOT NULL DEFAULT '',
                previous_usage REAL,
                yoy_ratio REAL,
                photo_count INTEGER NOT NULL DEFAULT 0,
                title TEXT NOT NULL DEFAULT '',
                search_text TEXT NOT NULL DEFAULT '',
                source_updated_at REAL NOT NULL DEFAULT 0,
                payload_json TEXT NOT NULL DEFAULT '{}',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_water_consumption_scope_date
            ON water_consumption_records(
                scope_code, statistic_date_ms DESC, record_id
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_water_consumption_filters
            ON water_consumption_records(
                scope_code, frequency, shift_name, meter, statistic_date_ms DESC
            )
            """
        )
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_water_series_day
            ON water_consumption_records(scope_code, meter, frequency, shift_name, statistic_date_key)
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_water_scope_day
            ON water_consumption_records(scope_code, statistic_date_key)
        """)
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS water_consumption_images (
                image_id TEXT PRIMARY KEY,
                record_id TEXT NOT NULL,
                scope_code TEXT NOT NULL,
                file_token TEXT NOT NULL,
                file_name TEXT NOT NULL DEFAULT '',
                mime_type TEXT NOT NULL DEFAULT '',
                file_size INTEGER NOT NULL DEFAULT 0,
                sort_order INTEGER NOT NULL DEFAULT 0,
                payload_json TEXT NOT NULL DEFAULT '{}',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_water_consumption_images_record
            ON water_consumption_images(record_id, sort_order, image_id)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS water_consumption_operations (
                operation_id TEXT PRIMARY KEY,
                operation_type TEXT NOT NULL,
                request_hash TEXT NOT NULL,
                scope_code TEXT NOT NULL DEFAULT '',
                target_record_id TEXT NOT NULL DEFAULT '',
                actor_open_id TEXT NOT NULL DEFAULT '',
                changed_fields_json TEXT NOT NULL DEFAULT '[]',
                status TEXT NOT NULL DEFAULT 'processing',
                result_json TEXT NOT NULL DEFAULT '{}',
                error TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS water_consumption_record_edits (
                operation_id TEXT PRIMARY KEY,
                record_id TEXT NOT NULL,
                actor_open_id TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'processing',
                old_meter_value REAL,
                new_meter_value REAL,
                change_ratio REAL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        self._ensure_column_locked(
            conn, "water_consumption_operations", "scope_code", "TEXT NOT NULL DEFAULT ''"
        )
        self._ensure_column_locked(
            conn, "water_consumption_operations", "target_record_id", "TEXT NOT NULL DEFAULT ''"
        )
        self._ensure_column_locked(
            conn, "water_consumption_operations", "actor_open_id", "TEXT NOT NULL DEFAULT ''"
        )
        self._ensure_column_locked(
            conn, "water_consumption_operations", "changed_fields_json", "TEXT NOT NULL DEFAULT '[]'"
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_water_consumption_operations_updated
            ON water_consumption_operations(status, updated_at DESC)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_water_consumption_record_edits_record
            ON water_consumption_record_edits(record_id, status, updated_at DESC)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS critical_guard_tasks (
                task_id TEXT PRIMARY KEY,
                operation_id TEXT NOT NULL UNIQUE,
                task_name TEXT NOT NULL,
                memory_key TEXT NOT NULL,
                sheet_types_json TEXT NOT NULL,
                target_scopes_json TEXT NOT NULL,
                template_version TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'active',
                created_by_open_id TEXT NOT NULL DEFAULT '',
                created_by_name TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_critical_guard_tasks_status
            ON critical_guard_tasks(status, created_at DESC, task_id)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS critical_guard_responses (
                response_id TEXT PRIMARY KEY,
                task_id TEXT NOT NULL,
                scope_code TEXT NOT NULL,
                sheet_type TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                check_date TEXT NOT NULL DEFAULT '',
                cells_json TEXT NOT NULL DEFAULT '{}',
                signatures_json TEXT NOT NULL DEFAULT '[]',
                signature_source TEXT NOT NULL DEFAULT '',
                signature_record_id TEXT NOT NULL DEFAULT '',
                signature_name TEXT NOT NULL DEFAULT '',
                generated_image_path TEXT NOT NULL DEFAULT '',
                generated_image_sha256 TEXT NOT NULL DEFAULT '',
                generated_image_size INTEGER NOT NULL DEFAULT 0,
                generated_image_width INTEGER NOT NULL DEFAULT 0,
                generated_image_height INTEGER NOT NULL DEFAULT 0,
                generated_workbook_path TEXT NOT NULL DEFAULT '',
                generated_workbook_sha256 TEXT NOT NULL DEFAULT '',
                generated_workbook_size INTEGER NOT NULL DEFAULT 0,
                version INTEGER NOT NULL DEFAULT 1,
                submitted_by_open_id TEXT NOT NULL DEFAULT '',
                submitted_by_name TEXT NOT NULL DEFAULT '',
                submitted_at REAL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                UNIQUE(task_id, scope_code, sheet_type)
            )
            """
        )
        self._ensure_column_locked(
            conn,
            "critical_guard_responses",
            "signatures_json",
            "TEXT NOT NULL DEFAULT '[]'",
        )
        self._ensure_column_locked(
            conn,
            "critical_guard_responses",
            "signature_source",
            "TEXT NOT NULL DEFAULT ''",
        )
        self._ensure_column_locked(
            conn,
            "critical_guard_responses",
            "generated_workbook_path",
            "TEXT NOT NULL DEFAULT ''",
        )
        self._ensure_column_locked(
            conn,
            "critical_guard_responses",
            "generated_workbook_sha256",
            "TEXT NOT NULL DEFAULT ''",
        )
        self._ensure_column_locked(
            conn,
            "critical_guard_responses",
            "generated_workbook_size",
            "INTEGER NOT NULL DEFAULT 0",
        )
        conn.execute(
            """
            UPDATE critical_guard_responses
            SET signature_source='staff'
            WHERE signature_source='' AND signature_record_id!=''
            """
        )
        legacy_signature_rows = conn.execute(
            """
            SELECT response_id, signature_source, signature_record_id, signature_name
            FROM critical_guard_responses
            WHERE signature_record_id!='' AND (signatures_json='' OR signatures_json='[]')
            """
        ).fetchall()
        for legacy_row in legacy_signature_rows:
            conn.execute(
                "UPDATE critical_guard_responses SET signatures_json=? WHERE response_id=?",
                (
                    self._json(
                        [
                            {
                                "source": self._text(legacy_row["signature_source"]) or "staff",
                                "record_id": self._text(legacy_row["signature_record_id"]),
                                "name": self._text(legacy_row["signature_name"]),
                                "role": "inspector",
                            }
                        ]
                    ),
                    self._text(legacy_row["response_id"]),
                ),
            )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_critical_guard_responses_task_scope
            ON critical_guard_responses(task_id, scope_code, sheet_type)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_critical_guard_responses_status
            ON critical_guard_responses(status, updated_at DESC, response_id)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS critical_guard_signature_sets (
                task_id TEXT NOT NULL,
                scope_code TEXT NOT NULL,
                signatures_json TEXT NOT NULL DEFAULT '[]',
                version INTEGER NOT NULL DEFAULT 1,
                updated_by_open_id TEXT NOT NULL DEFAULT '',
                updated_by_name TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY(task_id, scope_code)
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_critical_guard_signature_sets_updated
            ON critical_guard_signature_sets(updated_at DESC, task_id, scope_code)
            """
        )
        shared_signature_rows = conn.execute(
            """
            SELECT task_id, scope_code, signatures_json, updated_at
            FROM critical_guard_responses
            WHERE signatures_json NOT IN ('', '[]')
            ORDER BY updated_at DESC, response_id DESC
            """
        ).fetchall()
        migrated_signature_keys: set[tuple[str, str]] = set()
        for shared_row in shared_signature_rows:
            signature_key = (
                self._text(shared_row["task_id"]),
                self._text(shared_row["scope_code"]).upper(),
            )
            if not all(signature_key) or signature_key in migrated_signature_keys:
                continue
            migrated_signature_keys.add(signature_key)
            migrated_at = float(shared_row["updated_at"] or time.time())
            conn.execute(
                """
                INSERT OR IGNORE INTO critical_guard_signature_sets(
                    task_id, scope_code, signatures_json, version,
                    created_at, updated_at
                ) VALUES (?, ?, ?, 1, ?, ?)
                """,
                (
                    signature_key[0],
                    signature_key[1],
                    self._text(shared_row["signatures_json"]) or "[]",
                    migrated_at,
                    migrated_at,
                ),
            )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS critical_guard_memories (
                memory_key TEXT NOT NULL,
                scope_code TEXT NOT NULL,
                sheet_type TEXT NOT NULL,
                template_version TEXT NOT NULL DEFAULT '',
                cells_json TEXT NOT NULL DEFAULT '{}',
                updated_by_open_id TEXT NOT NULL DEFAULT '',
                updated_by_name TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY(memory_key, scope_code, sheet_type)
            )
            """
        )
        self._ensure_column_locked(
            conn,
            "critical_guard_memories",
            "template_version",
            "TEXT NOT NULL DEFAULT ''",
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_critical_guard_memories_updated
            ON critical_guard_memories(updated_at DESC, memory_key)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS critical_guard_scope_files (
                file_id TEXT PRIMARY KEY,
                scope_code TEXT NOT NULL,
                sheet_type TEXT NOT NULL,
                original_file_name TEXT NOT NULL,
                local_file_path TEXT NOT NULL,
                file_sha256 TEXT NOT NULL,
                file_size INTEGER NOT NULL DEFAULT 0,
                uploaded_by_open_id TEXT NOT NULL DEFAULT '',
                uploaded_by_name TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                UNIQUE(scope_code, sheet_type, file_sha256)
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_critical_guard_scope_files_latest
            ON critical_guard_scope_files(scope_code, sheet_type, updated_at DESC, file_id)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS critical_guard_scope_templates (
                scope_code TEXT NOT NULL,
                sheet_type TEXT NOT NULL,
                template_version TEXT NOT NULL DEFAULT '',
                revision INTEGER NOT NULL DEFAULT 1,
                is_customized INTEGER NOT NULL DEFAULT 1,
                items_json TEXT NOT NULL DEFAULT '[]',
                last_operation_id TEXT NOT NULL DEFAULT '',
                last_operation_response_id TEXT NOT NULL DEFAULT '',
                updated_by_open_id TEXT NOT NULL DEFAULT '',
                updated_by_name TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY(scope_code, sheet_type)
            )
            """
        )
        self._ensure_column_locked(
            conn,
            "critical_guard_scope_templates",
            "is_customized",
            "INTEGER NOT NULL DEFAULT 1",
        )
        self._ensure_column_locked(
            conn,
            "critical_guard_scope_templates",
            "last_operation_id",
            "TEXT NOT NULL DEFAULT ''",
        )
        self._ensure_column_locked(
            conn,
            "critical_guard_scope_templates",
            "last_operation_response_id",
            "TEXT NOT NULL DEFAULT ''",
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_critical_guard_scope_templates_updated
            ON critical_guard_scope_templates(updated_at DESC, scope_code, sheet_type)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS critical_guard_weather_state (
                state_key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL DEFAULT '{}',
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS critical_guard_weather_tasks (
                weather_key TEXT PRIMARY KEY,
                warning_id TEXT NOT NULL DEFAULT '',
                warning_title TEXT NOT NULL DEFAULT '',
                warning_type TEXT NOT NULL DEFAULT '',
                warning_color TEXT NOT NULL DEFAULT '',
                guard_level TEXT NOT NULL DEFAULT '',
                sheet_types_json TEXT NOT NULL DEFAULT '[]',
                task_id TEXT NOT NULL UNIQUE,
                status TEXT NOT NULL DEFAULT 'active',
                source_payload_json TEXT NOT NULL DEFAULT '{}',
                scope_state_json TEXT NOT NULL DEFAULT '{}',
                archive_status TEXT NOT NULL DEFAULT 'pending',
                archive_record_id TEXT NOT NULL DEFAULT '',
                archive_error TEXT NOT NULL DEFAULT '',
                archive_attempted_at REAL NOT NULL DEFAULT 0,
                archived_at REAL NOT NULL DEFAULT 0,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_critical_guard_weather_tasks_task
            ON critical_guard_weather_tasks(task_id)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_critical_guard_weather_tasks_status
            ON critical_guard_weather_tasks(status, updated_at DESC)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS critical_guard_weather_jobs (
                job_id TEXT PRIMARY KEY,
                trigger_type TEXT NOT NULL DEFAULT 'scheduled',
                phase TEXT NOT NULL DEFAULT 'queued',
                status TEXT NOT NULL DEFAULT 'queued',
                result_json TEXT NOT NULL DEFAULT '{}',
                error TEXT NOT NULL DEFAULT '',
                created_by_open_id TEXT NOT NULL DEFAULT '',
                created_by_name TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                started_at REAL NOT NULL DEFAULT 0,
                finished_at REAL NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_critical_guard_weather_jobs_updated
            ON critical_guard_weather_jobs(status, updated_at DESC)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS repair_project_status_index (
                record_id TEXT PRIMARY KEY,
                state TEXT NOT NULL DEFAULT 'active',
                workflow TEXT NOT NULL DEFAULT '',
                followup_count INTEGER NOT NULL DEFAULT 0,
                progress_percent INTEGER NOT NULL DEFAULT 0,
                latest_followup_time TEXT NOT NULL DEFAULT '',
                latest_followup_sort_time REAL NOT NULL DEFAULT 0,
                completed_at REAL NOT NULL DEFAULT 0,
                state_verified INTEGER NOT NULL DEFAULT 1,
                updated_at REAL NOT NULL
            )
            """
        )
        self._ensure_column_locked(
            conn,
            "repair_project_status_index",
            "completed_at",
            "REAL NOT NULL DEFAULT 0",
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_repair_project_status_state
            ON repair_project_status_index(
                state, latest_followup_sort_time DESC, updated_at DESC, record_id
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_repair_project_status_completed
            ON repair_project_status_index(
                state, completed_at DESC, updated_at DESC, record_id
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS repair_management_change_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                entity_type TEXT NOT NULL,
                action TEXT NOT NULL,
                record_id TEXT NOT NULL DEFAULT '',
                summary_record_id TEXT NOT NULL DEFAULT '',
                scope_codes_json TEXT NOT NULL DEFAULT '[]',
                payload_json TEXT NOT NULL DEFAULT '{}',
                created_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_repair_management_change_created
            ON repair_management_change_log(created_at, id)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_repair_management_change_record
            ON repair_management_change_log(summary_record_id, record_id, id)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS qt_active_items (
                active_item_id TEXT PRIMARY KEY,
                record_id TEXT,
                notice_type TEXT,
                section TEXT NOT NULL,
                sort_order INTEGER NOT NULL DEFAULT 0,
                origin TEXT,
                payload_json TEXT NOT NULL,
                updated_at REAL NOT NULL,
                deleted_at REAL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS clipboard_candidates (
                candidate_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                content TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                source_event_id INTEGER,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_clipboard_candidates_status_updated
            ON clipboard_candidates(status, updated_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS dialog_sessions (
                session_id TEXT PRIMARY KEY,
                session_type TEXT NOT NULL,
                status TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_dialog_sessions_status_updated
            ON dialog_sessions(status, updated_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_qt_active_items_record_id
            ON qt_active_items(record_id)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_qt_active_items_notice_section
            ON qt_active_items(notice_type, section)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_qt_active_items_deleted_at
            ON qt_active_items(deleted_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS repair_link_tasks (
                task_key TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                source_app_token TEXT NOT NULL,
                source_table_id TEXT NOT NULL,
                source_record_id TEXT NOT NULL,
                sync_app_token TEXT NOT NULL,
                sync_table_id TEXT NOT NULL,
                target_app_token TEXT NOT NULL,
                target_table_id TEXT NOT NULL,
                target_record_id TEXT NOT NULL,
                link_field_name TEXT NOT NULL,
                sync_record_id TEXT,
                due_at REAL NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 18,
                last_error TEXT,
                payload_json TEXT NOT NULL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_repair_link_tasks_due
            ON repair_link_tasks(status, due_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_repair_link_tasks_source_target
            ON repair_link_tasks(source_record_id, target_record_id)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS notice_undo_actions (
                undo_id TEXT PRIMARY KEY,
                identity_key TEXT NOT NULL,
                status TEXT NOT NULL,
                action_type TEXT NOT NULL,
                scope TEXT,
                work_type TEXT,
                notice_type TEXT,
                active_item_id TEXT,
                source_record_id TEXT,
                target_record_id TEXT,
                title TEXT,
                payload_json TEXT NOT NULL,
                error TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                applied_at REAL,
                expires_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_notice_undo_status_scope
            ON notice_undo_actions(status, scope, created_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_notice_undo_identity_status
            ON notice_undo_actions(identity_key, status, created_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS notice_identity_map (
                identity_id TEXT PRIMARY KEY,
                work_type TEXT,
                notice_type TEXT,
                active_item_id TEXT,
                source_app_token TEXT,
                source_table_id TEXT,
                source_record_id TEXT,
                target_app_token TEXT,
                target_table_id TEXT,
                target_record_id TEXT,
                title TEXT,
                reason TEXT,
                building_codes_json TEXT NOT NULL DEFAULT '[]',
                start_time TEXT,
                end_time TEXT,
                status TEXT,
                origin TEXT,
                payload_json TEXT NOT NULL DEFAULT '{}',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                deleted_at REAL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_notice_identity_active
            ON notice_identity_map(active_item_id, work_type, deleted_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_notice_identity_source
            ON notice_identity_map(source_record_id, work_type, deleted_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_notice_identity_target
            ON notice_identity_map(target_record_id, work_type, deleted_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS notice_work_type_overrides (
                override_key TEXT PRIMARY KEY,
                source_work_type TEXT NOT NULL,
                target_work_type TEXT NOT NULL,
                normalized_title TEXT NOT NULL,
                title TEXT,
                payload_json TEXT NOT NULL DEFAULT '{}',
                enabled INTEGER NOT NULL DEFAULT 1,
                updated_by TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_notice_work_type_overrides_lookup
            ON notice_work_type_overrides(source_work_type, normalized_title, enabled)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS source_scope_snapshots (
                scope TEXT PRIMARY KEY,
                payload_json TEXT NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS source_snapshot_manifest (
                snapshot_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                started_at REAL NOT NULL,
                finished_at REAL,
                warnings_json TEXT NOT NULL,
                counts_json TEXT NOT NULL,
                meta_json TEXT NOT NULL,
                error TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_source_snapshot_manifest_status_time
            ON source_snapshot_manifest(status, updated_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS source_snapshot_records (
                snapshot_id TEXT NOT NULL,
                scope TEXT NOT NULL,
                record_key TEXT NOT NULL,
                record_kind TEXT NOT NULL,
                work_type TEXT,
                source_record_id TEXT,
                payload_json TEXT NOT NULL,
                sort_order INTEGER NOT NULL,
                created_at REAL NOT NULL,
                PRIMARY KEY(snapshot_id, scope, record_key)
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_source_snapshot_records_scope_order
            ON source_snapshot_records(snapshot_id, scope, record_kind, sort_order)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_source_snapshot_records_work_source
            ON source_snapshot_records(snapshot_id, work_type, source_record_id)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS source_table_snapshot_manifest (
                snapshot_id TEXT PRIMARY KEY,
                source_key TEXT NOT NULL,
                status TEXT NOT NULL,
                record_count INTEGER NOT NULL DEFAULT 0,
                started_at REAL NOT NULL,
                finished_at REAL,
                meta_json TEXT NOT NULL DEFAULT '{}',
                error TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_source_table_snapshot_manifest_source_status
            ON source_table_snapshot_manifest(source_key, status, updated_at DESC)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS source_table_snapshot_records (
                snapshot_id TEXT NOT NULL,
                scope TEXT NOT NULL,
                record_key TEXT NOT NULL,
                record_kind TEXT NOT NULL,
                work_type TEXT,
                source_record_id TEXT,
                payload_json TEXT NOT NULL,
                sort_order INTEGER NOT NULL,
                created_at REAL NOT NULL,
                PRIMARY KEY(snapshot_id, scope, record_key)
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_source_table_snapshot_records_scope_order
            ON source_table_snapshot_records(
                snapshot_id, scope, record_kind, sort_order
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_source_table_snapshot_records_work_source
            ON source_table_snapshot_records(
                snapshot_id, work_type, source_record_id
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS event_month_snapshot_manifest (
                snapshot_id TEXT PRIMARY KEY,
                month TEXT NOT NULL,
                status TEXT NOT NULL,
                started_at REAL NOT NULL,
                finished_at REAL,
                counts_json TEXT NOT NULL,
                meta_json TEXT NOT NULL,
                error TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_event_month_snapshot_manifest_month_status
            ON event_month_snapshot_manifest(month, status, updated_at)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS event_month_snapshot_records (
                snapshot_id TEXT NOT NULL,
                month TEXT NOT NULL,
                source_key TEXT NOT NULL,
                source_record_id TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                sort_order INTEGER NOT NULL,
                created_at REAL NOT NULL,
                PRIMARY KEY(snapshot_id, source_key, source_record_id)
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_event_month_snapshot_records_month_order
            ON event_month_snapshot_records(snapshot_id, month, sort_order)
            """
        )
        for table in self.SOURCE_SCOPE_TABLES.values():
            conn.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {table} (
                    record_key TEXT PRIMARY KEY,
                    record_kind TEXT NOT NULL,
                    work_type TEXT,
                    source_record_id TEXT,
                    payload_json TEXT NOT NULL,
                    sort_order INTEGER NOT NULL,
                    updated_at REAL NOT NULL
                )
                """
            )
            conn.execute(
                f"CREATE INDEX IF NOT EXISTS idx_{table}_kind_order "
                f"ON {table}(record_kind, sort_order)"
            )
            conn.execute(
                f"CREATE INDEX IF NOT EXISTS idx_{table}_work_source "
                f"ON {table}(work_type, source_record_id)"
            )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_json_documents_updated_at "
            "ON json_documents(namespace, updated_at)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ongoing_work_type ON ongoing_items(work_type)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ongoing_active_item_id ON ongoing_items(active_item_id)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ongoing_record_id ON ongoing_items(record_id)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ongoing_source_record_id ON ongoing_items(source_record_id)"
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_permission_requests_open_status
            ON permission_requests(open_id, status)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_permission_requests_status_expiry
            ON permission_requests(status, expires_at)
            """
        )
        run_schema_migrations(conn, target_version=self.SCHEMA_VERSION)
        self._migrate_legacy_source_snapshot_locked(conn)
        self._migrate_combined_source_snapshots_locked(conn)
        self._migrate_legacy_change_notice_labels_locked(conn)
        self._repair_notice_identity_map_locked(conn)
        self._cleanup_invalid_notice_identity_targets_locked(conn)
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES('schema_version', ?)",
            (str(self.SCHEMA_VERSION),),
        )
        conn.commit()
        self._initialized = True

    @staticmethod
    def _ensure_column_locked(
        conn: sqlite3.Connection, table: str, column: str, ddl: str
    ) -> None:
        try:
            columns = {
                str(row[1] or "")
                for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            if column not in columns:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")
        except sqlite3.OperationalError as exc:
            if "duplicate column name" in str(exc).lower():
                return
            raise

    def schema_health(self) -> dict[str, Any]:
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                return schema_health(
                    conn,
                    target_version=self.SCHEMA_VERSION,
                    required_tables=list(self.REQUIRED_TABLES),
                    required_indexes=list(self.REQUIRED_INDEXES),
                )

    def _migrate_legacy_source_snapshot_locked(self, conn: sqlite3.Connection) -> None:
        try:
            active_row = conn.execute(
                "SELECT value FROM meta WHERE key = 'active_source_snapshot_id'"
            ).fetchone()
            if active_row and str(active_row["value"] or "").strip():
                return
            legacy_meta_rows = conn.execute(
                "SELECT scope, payload_json, updated_at FROM source_scope_snapshots"
            ).fetchall()
        except sqlite3.OperationalError:
            return
        if not legacy_meta_rows:
            return
        snapshot_id = uuid.uuid4().hex
        now = time.time()
        started_at = min(
            [float(row["updated_at"] or now) for row in legacy_meta_rows] or [now]
        )
        counts: dict[str, dict[str, int]] = {}
        manifest_meta: dict[str, Any] = {}
        inserted = 0
        for meta_row in legacy_meta_rows:
            scope = self._normalize_source_scope(str(meta_row["scope"] or ""))
            table = self._source_scope_table(scope)
            meta_payload = self._loads(str(meta_row["payload_json"] or ""), {})
            if isinstance(meta_payload, dict) and not manifest_meta:
                manifest_meta = dict(meta_payload)
            rows = conn.execute(
                f"""
                SELECT record_key, record_kind, work_type, source_record_id,
                       payload_json, sort_order
                FROM {table}
                ORDER BY sort_order ASC, record_key ASC
                """
            ).fetchall()
            records_count = 0
            zhihang_count = 0
            for row in rows:
                record_kind = str(row["record_kind"] or "")
                if record_kind == "zhihang":
                    zhihang_count += 1
                else:
                    records_count += 1
                conn.execute(
                    """
                    INSERT OR REPLACE INTO source_snapshot_records(
                        snapshot_id,
                        scope,
                        record_key,
                        record_kind,
                        work_type,
                        source_record_id,
                        payload_json,
                        sort_order,
                        created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        snapshot_id,
                        scope,
                        str(row["record_key"] or ""),
                        record_kind,
                        str(row["work_type"] or ""),
                        str(row["source_record_id"] or ""),
                        str(row["payload_json"] or "{}"),
                        int(row["sort_order"] or 0),
                        now,
                    ),
                )
                inserted += 1
            counts[scope] = {
                "records": records_count,
                "zhihang_records": zhihang_count,
            }
        if not inserted:
            return
        conn.execute(
            """
            INSERT OR REPLACE INTO source_snapshot_manifest(
                snapshot_id,
                status,
                started_at,
                finished_at,
                warnings_json,
                counts_json,
                meta_json,
                error,
                created_at,
                updated_at
            ) VALUES (?, 'active', ?, ?, ?, ?, ?, '', ?, ?)
            """,
            (
                snapshot_id,
                started_at,
                now,
                self._json(manifest_meta.get("warnings") or []),
                self._json(counts),
                self._json(manifest_meta),
                now,
                now,
            ),
        )
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES('active_source_snapshot_id', ?)",
            (snapshot_id,),
        )
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES('active_source_snapshot_at', ?)",
            (str(now),),
        )

    @classmethod
    def _normalize_source_table_key(cls, source_key: Any) -> str:
        value = str(source_key or "").strip().lower()
        if value not in cls.SOURCE_TABLE_KEYS:
            raise ValueError(f"unsupported source snapshot key: {value or '<empty>'}")
        return value

    @staticmethod
    def _source_table_active_meta_key(source_key: str) -> str:
        return f"active_source_table_snapshot:{source_key}"

    @staticmethod
    def _source_table_key_for_record(
        *,
        record_kind: Any = "",
        work_type: Any = "",
        item: dict[str, Any] | None = None,
    ) -> str:
        kind = str(record_kind or "").strip().lower()
        normalized_work_type = str(work_type or "").strip().lower()
        if kind == "zhihang":
            return "zhihang_change"
        if normalized_work_type in {"maintenance", "change", "repair"}:
            return normalized_work_type
        payload = item if isinstance(item, dict) else {}
        notice_type = str(payload.get("notice_type") or "").strip()
        if notice_type == "维保通告":
            return "maintenance"
        if notice_type == "变更通告":
            return "change"
        if notice_type == "设备检修":
            return "repair"
        display_fields = payload.get("display_fields")
        if not isinstance(display_fields, dict):
            display_fields = {}
        field_names = set(display_fields)
        if field_names & {"计划维护月份", "维护总项", "维护实施状态"}:
            return "maintenance"
        if field_names & {"变更简述", "变更进度", "变更楼栋"}:
            return "change"
        if field_names & {"检修简述", "检修状态", "维修名称"}:
            return "repair"
        return ""

    def _migrate_combined_source_snapshots_locked(
        self, conn: sqlite3.Connection
    ) -> None:
        """Seed per-source snapshots once from the previous combined snapshot.

        Old tables remain read-only migration inputs. Runtime refreshes only
        advance the independent source pointers created here.
        """

        active_row = conn.execute(
            "SELECT value FROM meta WHERE key = 'active_source_snapshot_id'"
        ).fetchone()
        active_snapshot_id = (
            str(active_row["value"] or "").strip() if active_row else ""
        )
        if not active_snapshot_id:
            return
        manifest_row = conn.execute(
            """
            SELECT *
            FROM source_snapshot_manifest
            WHERE snapshot_id = ? AND status = 'active'
            """,
            (active_snapshot_id,),
        ).fetchone()
        if not manifest_row:
            return
        rows = conn.execute(
            """
            SELECT scope, record_key, record_kind, work_type, source_record_id,
                   payload_json, sort_order, created_at
            FROM source_snapshot_records
            WHERE snapshot_id = ?
            ORDER BY scope ASC, sort_order ASC, record_key ASC
            """,
            (active_snapshot_id,),
        ).fetchall()
        if not rows:
            return
        grouped: dict[str, list[sqlite3.Row]] = {
            source_key: [] for source_key in self.SOURCE_TABLE_KEYS
        }
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            source_key = self._source_table_key_for_record(
                record_kind=row["record_kind"],
                work_type=row["work_type"],
                item=payload if isinstance(payload, dict) else None,
            )
            if source_key:
                grouped[source_key].append(row)
        old_meta = self._loads(str(manifest_row["meta_json"] or ""), {})
        if not isinstance(old_meta, dict):
            old_meta = {}
        now = time.time()
        finished_at = float(
            manifest_row["finished_at"] or manifest_row["updated_at"] or now
        )
        for source_key, source_rows in grouped.items():
            active_meta_key = self._source_table_active_meta_key(source_key)
            existing = conn.execute(
                "SELECT value FROM meta WHERE key = ?",
                (active_meta_key,),
            ).fetchone()
            if existing and str(existing["value"] or "").strip():
                continue
            if not source_rows:
                continue
            snapshot_id = uuid.uuid4().hex
            source_meta = dict(old_meta)
            source_meta.update(
                {
                    "source_key": source_key,
                    "migrated_from_snapshot_id": active_snapshot_id,
                    "updated_at": finished_at,
                }
            )
            conn.execute(
                """
                INSERT INTO source_table_snapshot_manifest(
                    snapshot_id, source_key, status, record_count,
                    started_at, finished_at, meta_json, error,
                    created_at, updated_at
                ) VALUES (?, ?, 'active', ?, ?, ?, ?, '', ?, ?)
                """,
                (
                    snapshot_id,
                    source_key,
                    len(source_rows),
                    float(manifest_row["started_at"] or finished_at),
                    finished_at,
                    self._json(source_meta),
                    now,
                    now,
                ),
            )
            for row in source_rows:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO source_table_snapshot_records(
                        snapshot_id, scope, record_key, record_kind, work_type,
                        source_record_id, payload_json, sort_order, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        snapshot_id,
                        self._normalize_source_scope(str(row["scope"] or "")),
                        str(row["record_key"] or ""),
                        str(row["record_kind"] or ""),
                        str(row["work_type"] or ""),
                        str(row["source_record_id"] or ""),
                        str(row["payload_json"] or "{}"),
                        int(row["sort_order"] or 0),
                        float(row["created_at"] or now),
                    ),
                )
            conn.execute(
                "INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)",
                (active_meta_key, snapshot_id),
            )
            conn.execute(
                "INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)",
                (f"active_source_table_snapshot_at:{source_key}", str(finished_at)),
            )

    @classmethod
    def _canonicalize_legacy_change_notice_text(cls, value: str) -> tuple[str, bool]:
        if value.strip() == LEGACY_CHANGE_NOTICE_TYPE:
            return CANONICAL_CHANGE_NOTICE_TYPE, True
        legacy_header = f"【{LEGACY_CHANGE_NOTICE_TYPE}】"
        if legacy_header in value:
            return (
                value.replace(legacy_header, f"【{CANONICAL_CHANGE_NOTICE_TYPE}】"),
                True,
            )
        return value, False

    @classmethod
    def _canonicalize_legacy_change_notice_payload(
        cls, value: Any
    ) -> tuple[Any, bool]:
        if isinstance(value, dict):
            changed = False
            result: dict[str, Any] = {}
            for key, item in value.items():
                normalized, item_changed = cls._canonicalize_legacy_change_notice_payload(
                    item
                )
                result[key] = normalized
                changed = changed or item_changed
            return result, changed
        if isinstance(value, list):
            changed = False
            result: list[Any] = []
            for item in value:
                normalized, item_changed = cls._canonicalize_legacy_change_notice_payload(
                    item
                )
                result.append(normalized)
                changed = changed or item_changed
            return result, changed
        if isinstance(value, str):
            return cls._canonicalize_legacy_change_notice_text(value)
        return value, False

    def _migrate_legacy_change_notice_labels_locked(
        self, conn: sqlite3.Connection
    ) -> None:
        """Canonicalize old local change-notice labels without accepting new old input.

        Previous versions persisted "设备变更" in SQLite/legacy JSON payloads.
        Runtime code now only understands "变更通告", so existing local rows must
        be normalized during startup. Business titles such as "网络设备变更" are not
        changed because only exact field values and bracketed notice headers are
        replaced.
        """

        marker_key = "legacy_change_notice_label_migration_v1"
        marker = conn.execute(
            "SELECT value FROM meta WHERE key = ?",
            (marker_key,),
        ).fetchone()
        if marker:
            return
        started_at = time.perf_counter()

        def table_columns(table: str) -> set[str]:
            try:
                return {
                    str(row[1] or "")
                    for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
                }
            except sqlite3.OperationalError:
                return set()

        def update_json_table(
            table: str,
            *,
            payload_column: str = "payload_json",
            exact_columns: tuple[str, ...] = (),
            text_columns: tuple[str, ...] = (),
        ) -> int:
            columns = table_columns(table)
            if payload_column not in columns and not exact_columns and not text_columns:
                return 0
            selected_columns = ["rowid AS __rowid"]
            for column in (payload_column, *exact_columns, *text_columns):
                if column in columns:
                    selected_columns.append(column)
            if len(selected_columns) == 1:
                return 0
            try:
                rows = conn.execute(
                    f"SELECT {', '.join(selected_columns)} FROM {table}"
                ).fetchall()
            except sqlite3.OperationalError:
                return 0
            changed_rows = 0
            for row in rows:
                assignments: list[str] = []
                params: list[Any] = []
                if payload_column in columns:
                    payload = self._loads(str(row[payload_column] or ""), None)
                    normalized, changed = self._canonicalize_legacy_change_notice_payload(
                        payload
                    )
                    if changed:
                        assignments.append(f"{payload_column} = ?")
                        params.append(self._json(normalized))
                for column in exact_columns:
                    if column not in columns:
                        continue
                    raw = str(row[column] or "")
                    normalized, changed = self._canonicalize_legacy_change_notice_text(raw)
                    if changed:
                        assignments.append(f"{column} = ?")
                        params.append(normalized)
                for column in text_columns:
                    if column not in columns:
                        continue
                    raw = str(row[column] or "")
                    normalized, changed = self._canonicalize_legacy_change_notice_text(raw)
                    if changed:
                        assignments.append(f"{column} = ?")
                        params.append(normalized)
                if not assignments:
                    continue
                if "updated_at" in columns:
                    assignments.append("updated_at = ?")
                    params.append(time.time())
                params.append(row["__rowid"])
                conn.execute(
                    f"UPDATE {table} SET {', '.join(assignments)} WHERE rowid = ?",
                    tuple(params),
                )
                changed_rows += 1
            return changed_rows

        changed = 0
        changed += update_json_table(
            "qt_active_items",
            exact_columns=("notice_type",),
        )
        changed += update_json_table(
            "ongoing_items",
            exact_columns=("notice_type",),
        )
        changed += update_json_table(
            "notice_identity_map",
            exact_columns=("notice_type",),
        )
        changed += update_json_table(
            "notice_undo_actions",
            exact_columns=("notice_type",),
        )
        changed += update_json_table("runtime_task_queue")
        changed += update_json_table("event_outbox")
        changed += update_json_table("dialog_sessions")
        changed += update_json_table(
            "clipboard_candidates",
            text_columns=("content",),
        )
        for table in sorted(
            set(self.DOCUMENT_NAMESPACE_TABLES.values()) | {"json_documents"}
        ):
            changed += update_json_table(table)
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)",
            (marker_key, self._json({"changed_rows": changed, "at": time.time()})),
        )
        LOGGER.info(
            "SQLite legacy change-notice migration completed: changed_rows=%s elapsed_ms=%.1f",
            changed,
            (time.perf_counter() - started_at) * 1000.0,
        )

    def _notice_identity_candidate_payloads(self, payload: Any) -> list[dict[str, Any]]:
        if not isinstance(payload, dict):
            return []
        candidates: list[dict[str, Any]] = [payload]
        for key in (
            "request_payload",
            "prepared",
            "prepared_payload",
            "payload",
            "data",
            "data_dict",
            "result",
            "remote_result",
        ):
            value = payload.get(key)
            if isinstance(value, dict):
                candidates.append(value)
        return candidates

    def _repair_notice_identity_map_locked(self, conn: sqlite3.Connection) -> None:
        marker = conn.execute(
            "SELECT value FROM meta WHERE key = 'notice_identity_repair_v1_done'"
        ).fetchone()
        if marker:
            return
        repaired = 0

        def upsert_candidate(payload: dict[str, Any], *, origin: str) -> None:
            nonlocal repaired
            normalized = normalize_notice_identity_payload(payload)
            if not normalized:
                return
            if not (
                self._text(normalized.get("active_item_id"))
                or canonical_source_record_id(normalized)
                or canonical_target_record_id(normalized)
            ):
                return
            identity = self._upsert_notice_identity_locked(conn, normalized, origin=origin)
            if identity:
                repaired += 1

        try:
            rows = conn.execute(
                """
                SELECT active_item_id, record_id, origin, payload_json
                FROM qt_active_items
                ORDER BY updated_at DESC
                LIMIT 500
                """
            ).fetchall()
            for row in rows:
                payload = self._loads(str(row["payload_json"] or ""), {})
                if not isinstance(payload, dict):
                    continue
                payload.setdefault("active_item_id", str(row["active_item_id"] or ""))
                record_id = str(row["record_id"] or "").strip()
                if record_id and not is_local_record_id(record_id) and not payload.get("target_record_id"):
                    payload["target_record_id"] = str(row["record_id"] or "")
                upsert_candidate(payload, origin=str(row["origin"] or "qt_active_repair"))
        except Exception:
            pass

        try:
            rows = conn.execute(
                """
                SELECT active_item_id, record_id, source_record_id,
                       work_type, notice_type, payload_json
                FROM ongoing_items
                ORDER BY updated_at DESC
                LIMIT 500
                """
            ).fetchall()
            for row in rows:
                payload = self._loads(str(row["payload_json"] or ""), {})
                if not isinstance(payload, dict):
                    payload = {}
                payload.setdefault("active_item_id", str(row["active_item_id"] or ""))
                payload.setdefault("work_type", str(row["work_type"] or ""))
                payload.setdefault("notice_type", str(row["notice_type"] or ""))
                if row["source_record_id"] and not payload.get("source_record_id"):
                    payload["source_record_id"] = str(row["source_record_id"] or "")
                target_record_id = str(row["record_id"] or "")
                if is_local_record_id(target_record_id):
                    target_record_id = ""
                if target_record_id and not payload.get("target_record_id"):
                    payload["target_record_id"] = target_record_id
                upsert_candidate(payload, origin="ongoing_repair")
        except Exception:
            pass

        try:
            rows = conn.execute(
                """
                SELECT payload_json
                FROM notice_actions
                ORDER BY updated_at DESC
                LIMIT 500
                """
            ).fetchall()
            for row in rows:
                job = self._loads(str(row["payload_json"] or ""), {})
                for candidate in self._notice_identity_candidate_payloads(job):
                    upsert_candidate(candidate, origin="action_job_repair")
        except Exception:
            pass

        try:
            rows = conn.execute(
                """
                SELECT payload_json
                FROM work_status
                ORDER BY updated_at DESC
                LIMIT 500
                """
            ).fetchall()
            for row in rows:
                payload = self._loads(str(row["payload_json"] or ""), {})
                if isinstance(payload, list):
                    items = payload
                elif isinstance(payload, dict) and isinstance(payload.get("items"), list):
                    items = payload.get("items") or []
                else:
                    items = []
                for item in items:
                    if isinstance(item, dict):
                        upsert_candidate(item, origin="work_status_repair")
        except Exception:
            pass

        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES('notice_identity_repair_v1_done', ?)",
            (self._json({"repaired": repaired, "at": time.time()}),),
        )

    def _cleanup_invalid_notice_identity_targets_locked(self, conn: sqlite3.Connection) -> None:
        """Remove local/draft placeholders from target_record_id bindings."""

        marker_key = "notice_identity_strict_target_cleanup_v1_done"
        marker = conn.execute(
            "SELECT value FROM meta WHERE key = ?",
            (marker_key,),
        ).fetchone()
        if marker:
            self._delete_unbound_notice_identity_rows_locked(conn)
            return
        cleaned = 0
        try:
            rows = conn.execute(
                """
                SELECT identity_id, target_record_id, payload_json
                FROM notice_identity_map
                WHERE deleted_at IS NULL
                """
            ).fetchall()
            for row in rows:
                target_record_id = self._text(row["target_record_id"])
                if not is_local_record_id(target_record_id):
                    continue
                payload = self._loads(str(row["payload_json"] or ""), {})
                if not isinstance(payload, dict):
                    payload = {}
                payload.pop("target_record_id", None)
                if self._text(payload.get("record_id")) == target_record_id:
                    payload["record_id"] = self._text(payload.get("active_item_id"))
                conn.execute(
                    """
                    UPDATE notice_identity_map
                    SET target_record_id = '', payload_json = ?, updated_at = ?
                    WHERE identity_id = ?
                    """,
                    (self._json(payload), time.time(), row["identity_id"]),
                )
                cleaned += 1
        except Exception:
            pass
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)",
            (marker_key, self._json({"cleaned": cleaned, "at": time.time()})),
        )
        self._delete_unbound_notice_identity_rows_locked(conn)

    def _delete_unbound_notice_identity_rows_locked(self, conn: sqlite3.Connection) -> None:
        """Soft-delete legacy identity rows that cannot identify a source or target row."""

        marker_key = "notice_identity_unbound_cleanup_v1_done"
        marker = conn.execute(
            "SELECT value FROM meta WHERE key = ?",
            (marker_key,),
        ).fetchone()
        if marker:
            return
        now = time.time()
        deleted = 0
        try:
            cursor = conn.execute(
                """
                UPDATE notice_identity_map
                SET deleted_at = ?, updated_at = ?
                WHERE deleted_at IS NULL
                  AND COALESCE(TRIM(source_record_id), '') = ''
                  AND (
                        COALESCE(TRIM(target_record_id), '') = ''
                        OR target_record_id LIKE 'local_%'
                        OR target_record_id LIKE 'localid%'
                        OR target_record_id LIKE 'manual:%'
                        OR target_record_id LIKE 'draft:%'
                        OR target_record_id LIKE 'placeholder-%'
                  )
                """,
                (now, now),
            )
            deleted = int(cursor.rowcount or 0)
        except Exception:
            pass
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)",
            (marker_key, self._json({"deleted": deleted, "at": now})),
        )

    @staticmethod
    def _text(value: Any) -> str:
        return str(value or "").strip()

    @staticmethod
    def _json(value: Any) -> str:
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))

    @staticmethod
    def _stable_json(value: Any) -> str:
        return json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )

    @staticmethod
    def _loads(value: str, fallback: Any) -> Any:
        try:
            return json.loads(value)
        except Exception:
            return fallback

    @staticmethod
    def _event_created_at(payload: dict[str, Any], fallback: float) -> float:
        raw_ts = payload.get("ts") or payload.get("time") or payload.get("created_at")
        try:
            value = float(raw_ts)
        except Exception:
            return fallback
        if value > 10_000_000_000:
            return value / 1000.0
        if value > 0:
            return value
        return fallback

    @classmethod
    def _document_table_for_namespace(cls, namespace: str) -> str:
        return cls.DOCUMENT_NAMESPACE_TABLES.get(str(namespace or "").strip(), "")

    @staticmethod
    def _document_prefix_pattern(prefix: str) -> str:
        """Match an exact, case-sensitive prefix using SQLite's existing binary key index."""
        if "\x00" in prefix:
            raise ValueError("文档键前缀不能包含空字符")
        return prefix.replace("[", "[[]").replace("*", "[*]").replace("?", "[?]") + "*"

    @classmethod
    def _normalize_source_scope(cls, scope: Any) -> str:
        text = str(scope or "ALL").strip().upper()
        if text in {"全部", "ALL", ""}:
            return "ALL"
        if text in {"园区", "CAMPUS", "PARK"}:
            return "CAMPUS"
        if "110" in text:
            return "110"
        return text[:1] if text[:1] in {"A", "B", "C", "D", "E", "H"} else "ALL"

    @classmethod
    def _source_scope_table(cls, scope: Any) -> str:
        return cls.SOURCE_SCOPE_TABLES[cls._normalize_source_scope(scope)]

    def _get_table_document_locked(
        self, conn: sqlite3.Connection, table: str, key: str
    ) -> dict[str, Any] | None:
        row = conn.execute(
            f"SELECT payload_json FROM {table} WHERE key = ?",
            (key,),
        ).fetchone()
        if not row:
            return None
        payload = self._loads(str(row["payload_json"] or ""), {})
        return payload if isinstance(payload, dict) else None

    def _put_table_document_locked(
        self, conn: sqlite3.Connection, table: str, key: str, payload: dict[str, Any]
    ) -> None:
        conn.execute(
            f"""
            INSERT OR REPLACE INTO {table}(key, payload_json, updated_at)
            VALUES (?, ?, ?)
            """,
            (key, self._json(dict(payload or {})), time.time()),
        )

    def _delete_table_document_locked(
        self, conn: sqlite3.Connection, table: str, key: str
    ) -> None:
        conn.execute(f"DELETE FROM {table} WHERE key = ?", (key,))

    def _list_table_documents_locked(
        self, conn: sqlite3.Connection, table: str, key_prefix: str = ""
    ) -> list[dict[str, Any]]:
        if key_prefix:
            rows = conn.execute(
                f"""
                SELECT key, payload_json, updated_at
                FROM {table}
                WHERE key GLOB ?
                ORDER BY key ASC
                """,
                (self._document_prefix_pattern(key_prefix),),
            ).fetchall()
        else:
            rows = conn.execute(
                f"""
                SELECT key, payload_json, updated_at
                FROM {table}
                ORDER BY key ASC
                """
            ).fetchall()
        return self._decode_document_rows(rows)

    def _decode_document_rows(self, rows: list[sqlite3.Row]) -> list[dict[str, Any]]:
        documents: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            if not isinstance(payload, dict):
                continue
            documents.append(
                {
                    "key": str(row["key"] or ""),
                    "payload": payload,
                    "updated_at": float(row["updated_at"] or 0),
                }
            )
        return documents

    def _get_legacy_json_document_locked(
        self, conn: sqlite3.Connection, namespace: str, key: str
    ) -> dict[str, Any] | None:
        row = conn.execute(
            """
            SELECT payload_json
            FROM json_documents
            WHERE namespace = ? AND key = ?
            """,
            (namespace, key),
        ).fetchone()
        if not row:
            return None
        payload = self._loads(str(row["payload_json"] or ""), {})
        return payload if isinstance(payload, dict) else None

    def _legacy_document_rows_locked(
        self, conn: sqlite3.Connection, namespace: str, key_prefix: str = ""
    ) -> list[sqlite3.Row]:
        if key_prefix:
            rows = conn.execute(
                """
                SELECT key, payload_json, updated_at
                FROM json_documents
                WHERE namespace = ? AND key GLOB ?
                ORDER BY key ASC
                """,
                (namespace, self._document_prefix_pattern(key_prefix)),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT key, payload_json, updated_at
                FROM json_documents
                WHERE namespace = ?
                ORDER BY key ASC
                """,
                (namespace,),
            ).fetchall()
        return rows

    def put_notice_upload_attachment(
        self,
        *,
        open_id: str = "",
        file_name: str = "",
        mime_type: str = "",
        content: bytes = b"",
        ttl_seconds: int = 86400,
        max_pending_bytes: int | None = None,
    ) -> dict[str, Any]:
        upload_id = uuid.uuid4().hex
        now = time.time()
        expires_at = now + max(60, int(ttl_seconds or 86400))
        content_bytes = bytes(content or b"")
        payload = {
            "upload_id": upload_id,
            "file_name": self._text(file_name) or "site_photo.png",
            "mime_type": self._text(mime_type) or "application/octet-stream",
            "size": len(content_bytes),
            "created_at": now,
            "expires_at": expires_at,
        }
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                if max_pending_bytes is not None and int(max_pending_bytes or 0) > 0:
                    row = conn.execute(
                        """
                        SELECT COALESCE(SUM(size), 0) AS pending_bytes
                        FROM notice_upload_attachments
                        WHERE (expires_at >= ? AND used_at IS NULL)
                           OR EXISTS (
                               SELECT 1 FROM notice_actions a
                               WHERE json_extract(a.payload_json, '$.phase') NOT IN ('success', 'failed', 'cancelled')
                                 AND instr(a.payload_json, notice_upload_attachments.upload_id) > 0
                               UNION ALL
                               SELECT 1 FROM json_documents q WHERE q.namespace = 'qt_event_delivery_operations'
                                 AND json_extract(q.payload_json, '$.delivery_state') != 'failed'
                                 AND COALESCE(json_extract(q.payload_json, '$.archive_state'), '') != 'synced'
                                 AND instr(q.payload_json, notice_upload_attachments.upload_id) > 0
                           )
                        """,
                        (now,),
                    ).fetchone()
                    pending_bytes = int((row or {})["pending_bytes"] or 0)
                    if pending_bytes + int(payload["size"]) > int(max_pending_bytes):
                        raise ValueError("现场照片暂存空间已满，请稍后重试或联系管理员清理。")
                conn.execute(
                    """
                    INSERT INTO notice_upload_attachments(
                        upload_id, open_id, file_name, mime_type, size,
                        content, payload_json, created_at, expires_at, used_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
                    """,
                    (
                        upload_id,
                        self._text(open_id),
                        payload["file_name"],
                        payload["mime_type"],
                        int(payload["size"]),
                        content_bytes,
                        self._json(payload),
                        now,
                        expires_at,
                    ),
                )
                conn.commit()
        return payload

    def get_notice_upload_attachment(self, upload_id: str) -> dict[str, Any] | None:
        upload_id = self._text(upload_id)
        if not upload_id:
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT upload_id, open_id, file_name, mime_type, size,
                           content, payload_json, created_at, expires_at, used_at
                    FROM notice_upload_attachments
                    WHERE upload_id = ?
                    """,
                    (upload_id,),
                ).fetchone()
                if not row:
                    return None
                if float(row["expires_at"] or 0) < time.time():
                    pinned = conn.execute(
                        """SELECT 1 FROM notice_actions WHERE
                           json_extract(payload_json, '$.phase') NOT IN ('success', 'failed', 'cancelled')
                           AND instr(payload_json, ?) > 0
                           UNION ALL
                           SELECT 1 FROM json_documents WHERE namespace = 'qt_event_delivery_operations'
                             AND json_extract(payload_json, '$.delivery_state') != 'failed'
                             AND COALESCE(json_extract(payload_json, '$.archive_state'), '') != 'synced'
                             AND instr(payload_json, ?) > 0 LIMIT 1""", (upload_id, upload_id),
                    ).fetchone()
                    if not pinned:
                        return None
                payload = self._loads(str(row["payload_json"] or ""), {})
                if not isinstance(payload, dict):
                    payload = {}
                payload.update(
                    {
                        "upload_id": str(row["upload_id"] or ""),
                        "open_id": str(row["open_id"] or ""),
                        "file_name": str(row["file_name"] or ""),
                        "mime_type": str(row["mime_type"] or ""),
                        "size": int(row["size"] or 0),
                        "content": bytes(row["content"] or b""),
                        "created_at": float(row["created_at"] or 0),
                        "expires_at": float(row["expires_at"] or 0),
                        "used_at": float(row["used_at"] or 0) if row["used_at"] else None,
                    }
                )
                return payload

    def mark_notice_upload_attachment_used(self, upload_id: str) -> bool:
        upload_id = self._text(upload_id)
        if not upload_id:
            return False
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    "UPDATE notice_upload_attachments SET used_at = ? WHERE upload_id = ?",
                    (time.time(), upload_id),
                )
                conn.commit()
                return int(cursor.rowcount or 0) > 0

    def delete_notice_upload_attachment(self, upload_id: str, *, open_id: str) -> bool:
        upload_id = self._text(upload_id)
        open_id = self._text(open_id)
        if not upload_id or not open_id:
            return False
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    "DELETE FROM notice_upload_attachments WHERE upload_id = ? AND open_id = ?",
                    (upload_id, open_id),
                )
                conn.commit()
                return int(cursor.rowcount or 0) > 0

    def mark_notice_upload_attachment_uploaded(
        self,
        upload_id: str,
        file_token: str,
    ) -> bool:
        upload_id = self._text(upload_id)
        file_token = self._text(file_token)
        if not upload_id or not file_token:
            return False
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT payload_json FROM notice_upload_attachments WHERE upload_id = ?",
                    (upload_id,),
                ).fetchone()
                if not row:
                    return False
                payload = self._loads(str(row["payload_json"] or ""), {})
                payload = payload if isinstance(payload, dict) else {}
                payload["file_token"] = file_token
                cursor = conn.execute(
                    """
                    UPDATE notice_upload_attachments
                    SET payload_json = ?, used_at = ?
                    WHERE upload_id = ?
                    """,
                    (self._json(payload), time.time(), upload_id),
                )
                conn.commit()
                return int(cursor.rowcount or 0) > 0

    def cleanup_notice_upload_attachments(
        self, *, now: float | None = None, used_grace_seconds: int = 3600
    ) -> int:
        cutoff = float(now if now is not None else time.time())
        used_cutoff = cutoff - max(60, int(used_grace_seconds or 3600))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    DELETE FROM notice_upload_attachments
                    WHERE (expires_at < ?
                       OR (used_at IS NOT NULL AND used_at < ?))
                      AND NOT EXISTS (
                        SELECT 1 FROM notice_actions a
                        WHERE json_extract(a.payload_json, '$.phase') NOT IN ('success', 'failed', 'cancelled')
                          AND instr(a.payload_json, notice_upload_attachments.upload_id) > 0
                        UNION ALL
                        SELECT 1 FROM json_documents q WHERE q.namespace = 'qt_event_delivery_operations'
                          AND json_extract(q.payload_json, '$.delivery_state') != 'failed'
                          AND COALESCE(json_extract(q.payload_json, '$.archive_state'), '') != 'synced'
                          AND instr(q.payload_json, notice_upload_attachments.upload_id) > 0
                      )
                    """,
                    (cutoff, used_cutoff),
                )
                deleted = int(cursor.rowcount or 0)
                conn.commit()
                return deleted

    def notice_upload_attachment_stats(self) -> dict[str, Any]:
        now = time.time()
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT COUNT(*) AS total,
                           COALESCE(SUM(size), 0) AS total_bytes,
                           SUM(CASE WHEN expires_at < ? THEN 1 ELSE 0 END) AS expired,
                           SUM(CASE WHEN used_at IS NOT NULL THEN 1 ELSE 0 END) AS used,
                           MIN(created_at) AS oldest_created_at,
                           MAX(created_at) AS newest_created_at
                    FROM notice_upload_attachments
                    """,
                    (now,),
                ).fetchone()
        total = int((row or {})["total"] or 0) if row else 0
        used = int((row or {})["used"] or 0) if row else 0
        expired = int((row or {})["expired"] or 0) if row else 0
        return {
            "total": total,
            "pending": max(0, total - used - expired),
            "used": used,
            "expired": expired,
            "total_bytes": int((row or {})["total_bytes"] or 0) if row else 0,
            "oldest_created_at": float((row or {})["oldest_created_at"] or 0) if row else 0.0,
            "newest_created_at": float((row or {})["newest_created_at"] or 0) if row else 0.0,
            "checked_at": now,
        }

    def _identity_for_item(self, item: dict[str, Any]) -> str:
        item = normalize_notice_identity_payload(item)
        work_type = self._text(item.get("work_type")) or "maintenance"
        target_record_id = canonical_target_record_id(item)
        if target_record_id:
            return f"{work_type}:target:{target_record_id}"
        source_record_id = canonical_source_record_id(item)
        if source_record_id:
            return f"{work_type}:source:{source_record_id}"
        active_item_id = self._text(item.get("active_item_id"))
        if active_item_id:
            return f"{work_type}:active:{active_item_id}"
        seed = self._json(
            [
                work_type,
                self._text(item.get("notice_type")),
                self._text(item.get("title")),
                self._text(item.get("building")),
                self._text(item.get("time")),
            ]
        )
        return f"generated:{uuid.uuid5(uuid.NAMESPACE_URL, seed).hex}"

    def _identity_keys_for_item(self, item: dict[str, Any]) -> set[str]:
        item = normalize_notice_identity_payload(item)
        work_type = self._text(item.get("work_type")) or "maintenance"
        keys: set[str] = set()
        target_record_id = canonical_target_record_id(item)
        source_record_id = canonical_source_record_id(item)
        zhihang_record_id = self._text(item.get("zhihang_record_id"))
        active_item_id = self._text(item.get("active_item_id"))
        if target_record_id:
            keys.add(f"{work_type}:target:{target_record_id}")
        if source_record_id:
            keys.add(f"{work_type}:source:{source_record_id}")
        if zhihang_record_id:
            keys.add(f"{work_type}:zhihang:{zhihang_record_id}")
        if active_item_id:
            keys.add(f"{work_type}:active:{active_item_id}")
        title = self._business_merge_text_key(
            item.get("title") or item.get("content") or item.get("name")
        )
        if title:
            seed = self._json(
                [
                    work_type,
                    self._text(item.get("notice_type")),
                    title,
                    self._business_merge_text_key(item.get("building")),
                    self._business_merge_text_key(item.get("maintenance_cycle")),
                    self._business_merge_time_key(item),
                    self._business_merge_text_key(item.get("location")),
                    self._business_merge_text_key(item.get("content")),
                    self._business_merge_text_key(item.get("reason")),
                    self._business_merge_text_key(item.get("impact")),
                ]
            )
            keys.add(f"{work_type}:exact:{hashlib.sha1(seed.encode('utf-8')).hexdigest()}")
        if not keys:
            keys.add(self._identity_for_item(item))
        return keys

    def _business_merge_keys_for_item(
        self, item: dict[str, Any], *, work_type: str = ""
    ) -> set[str]:
        item = normalize_notice_identity_payload(item or {})
        work_type = self._text(work_type or item.get("work_type")) or "maintenance"
        title_key = self._business_merge_text_key(
            item.get("title") or item.get("content") or item.get("name")
        )
        if not title_key:
            return set()
        building_key = self._business_merge_text_key(item.get("building"))
        reason_key = self._business_merge_text_key(item.get("reason"))
        item_fields = (
            item.get("display_fields")
            if isinstance(item.get("display_fields"), dict)
            else item.get("fields")
            if isinstance(item.get("fields"), dict)
            else {}
        )
        cycle_key = (
            self._business_merge_text_key(
                item.get("maintenance_cycle") or item_fields.get("维护周期")
            )
            if work_type == "maintenance"
            else ""
        )
        time_key = self._business_merge_time_key(item)
        keys: set[str] = set()
        if building_key and reason_key:
            keys.add(f"{work_type}:business:title-building-reason:{building_key}:{title_key}:{cycle_key}:{reason_key}")
        if building_key and time_key and reason_key:
            keys.add(f"{work_type}:business:title-time-reason:{building_key}:{title_key}:{cycle_key}:{time_key}:{reason_key}")
        elif building_key and time_key:
            keys.add(f"{work_type}:business:title-time:{building_key}:{title_key}:{cycle_key}:{time_key}")
        return keys

    @staticmethod
    def _business_merge_text_key(value: Any) -> str:
        return re.sub(
            r"[\s,，;；:：。.【】（）()《》<>\"'“”‘’\-－_/\\]+",
            "",
            str(value or ""),
        ).strip().lower()

    @staticmethod
    def _business_merge_time_key(item: dict[str, Any]) -> str:
        parts = [
            str(item.get("start_time") or ""),
            str(item.get("time_str") or ""),
            str(item.get("time") or ""),
            str(item.get("end_time") or ""),
        ]
        digits = re.findall(r"\d+", "".join(parts))
        return "".join(chunk.zfill(2) if len(chunk) <= 2 else chunk for chunk in digits)

    @staticmethod
    def _business_merge_month_key(item: dict[str, Any]) -> str:
        match = re.search(
            r"(\d{4})[-/年](\d{1,2})",
            " ".join(
                str(item.get(key) or "")
                for key in ("start_time", "time_str", "time", "end_time")
            ),
        )
        return f"{int(match.group(1)):04d}-{int(match.group(2)):02d}" if match else ""

    @staticmethod
    def _notice_sections_from_text(text: Any) -> dict[str, str]:
        sections: dict[str, str] = {}
        current_key = ""
        buffer: list[str] = []
        for raw_line in str(text or "").splitlines():
            line = raw_line.strip()
            if not line:
                continue
            match = re.match(r"^【([^】]+)】\s*(.*)$", line)
            if match:
                if current_key:
                    sections[current_key] = "\n".join(buffer).strip()
                current_key = match.group(1).strip()
                buffer = [match.group(2).strip()]
            elif current_key:
                buffer.append(line)
        if current_key:
            sections[current_key] = "\n".join(buffer).strip()
        return sections

    @staticmethod
    def _notice_section_first(
        sections: dict[str, str], names: tuple[str, ...], fallback: Any = ""
    ) -> str:
        for name in names:
            value = str(sections.get(name) or "").strip()
            if value:
                return value
        return str(fallback or "").strip()

    def _enrich_notice_payload_from_text(self, payload: dict[str, Any]) -> dict[str, Any]:
        payload, _ = self._canonicalize_legacy_change_notice_payload(dict(payload or {}))
        payload = payload if isinstance(payload, dict) else {}
        sections = self._notice_sections_from_text(payload.get("text") or "")
        if not sections:
            return payload
        mapping = {
            "title": ("名称", "标题", "通告名称", "维修名称", "事件描述"),
            "time_str": ("时间", "计划时间", "维护时间"),
            "location": ("地点", "位置"),
            "content": ("内容",),
            "reason": ("原因", "故障原因", "故障维修原因"),
            "impact": ("影响", "影响范围"),
            "progress": ("进度", "完成情况"),
            "maintenance_cycle": ("维保周期", "维护周期"),
        }
        for field_name, labels in mapping.items():
            if payload.get(field_name) in (None, "", [], {}):
                value = self._notice_section_first(sections, labels)
                if value:
                    payload[field_name] = value
        if payload.get("start_time") in (None, "", [], {}) and payload.get("time_str"):
            parts = re.split(
                r"\s*(?:~|至|-|－|—)\s*",
                str(payload.get("time_str") or ""),
                maxsplit=1,
            )
            if parts:
                payload["start_time"] = parts[0].strip()
            if len(parts) > 1 and payload.get("end_time") in (None, "", [], {}):
                payload["end_time"] = parts[1].strip()
        return payload

    def _notice_payload_score(self, item: dict[str, Any]) -> int:
        item = normalize_notice_identity_payload(
            self._enrich_notice_payload_from_text(item or {})
        )
        score = 0
        if canonical_target_record_id(item):
            score += 12
        if canonical_source_record_id(item):
            score += 8
        if self._text(item.get("active_item_id")):
            score += 4
        for field in (
            "title",
            "building",
            "specialty",
            "maintenance_cycle",
            "start_time",
            "end_time",
            "location",
            "content",
            "reason",
            "impact",
            "progress",
            "text",
        ):
            if self._text(item.get(field)):
                score += 1
        if isinstance(item.get("extra_images"), list) and item.get("extra_images"):
            score += 1
        return score

    def _merge_notice_payload(self, existing: dict[str, Any], incoming: dict[str, Any]) -> dict[str, Any]:
        existing = self._enrich_notice_payload_from_text(existing or {})
        incoming = self._enrich_notice_payload_from_text(incoming or {})
        primary, supplement = (
            (incoming, existing)
            if self._notice_payload_score(incoming) >= self._notice_payload_score(existing)
            else (existing, incoming)
        )
        merged = dict(primary)
        for key, value in supplement.items():
            current = merged.get(key)
            if current in (None, "", [], {}):
                merged[key] = value
        return normalize_notice_identity_payload(merged)

    def replace_ongoing_items(self, items: list[dict[str, Any]] | None) -> dict[str, Any]:
        now = time.time()
        snapshot_id = uuid.uuid4().hex
        normalized: list[dict[str, Any]] = []
        index_by_key: dict[str, int] = {}
        for item in (items or []):
            if not isinstance(item, dict):
                continue
            normalized_item = normalize_notice_identity_payload(dict(item))
            keys = self._identity_keys_for_item(normalized_item)
            match_index = None
            for key in keys:
                if key in index_by_key:
                    match_index = index_by_key[key]
                    break
            if match_index is None:
                match_index = len(normalized)
                normalized.append(normalized_item)
            else:
                normalized[match_index] = self._merge_notice_payload(
                    normalized[match_index],
                    normalized_item,
                )
            for key in keys | self._identity_keys_for_item(normalized[match_index]):
                index_by_key[key] = match_index
        comparable = [
            {"identity": self._identity_for_item(item), "payload": item}
            for item in normalized
        ]
        comparable.sort(key=lambda item: str(item.get("identity") or ""))
        snapshot_hash = hashlib.sha1(
            self._stable_json(comparable).encode("utf-8")
        ).hexdigest()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                existing_hash = conn.execute(
                    "SELECT value FROM meta WHERE key = 'ongoing_snapshot_hash'"
                ).fetchone()
                existing_count = conn.execute(
                    "SELECT value FROM meta WHERE key = 'ongoing_snapshot_count'"
                ).fetchone()
                if (
                    existing_hash
                    and str(existing_hash["value"] or "") == snapshot_hash
                    and existing_count
                    and str(existing_count["value"] or "") == str(len(normalized))
                ):
                    existing_at = conn.execute(
                        "SELECT value FROM meta WHERE key = 'ongoing_snapshot_at'"
                    ).fetchone()
                    try:
                        updated_at = float(existing_at["value"] if existing_at else 0)
                    except Exception:
                        updated_at = 0.0
                    return {
                        "snapshot_id": "",
                        "count": len(normalized),
                        "updated_at": updated_at,
                        "unchanged": True,
                    }
                conn.execute("BEGIN IMMEDIATE")
                conn.execute("DELETE FROM ongoing_items")
                for item in normalized:
                    normalized_item = normalize_notice_identity_payload(item)
                    building_codes = item.get("building_codes")
                    if not isinstance(building_codes, list):
                        building_codes = []
                    normalized_item["building_codes"] = building_codes
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO ongoing_items(
                            identity,
                            active_item_id,
                            record_id,
                            source_record_id,
                            work_type,
                            notice_type,
                            title,
                            building,
                            building_codes_json,
                            payload_json,
                            updated_at,
                            snapshot_id
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            self._identity_for_item(item),
                            self._text(item.get("active_item_id")),
                            canonical_target_record_id(normalized_item),
                            canonical_source_record_id(normalized_item),
                            self._text(item.get("work_type")),
                            self._text(item.get("notice_type")),
                            self._text(item.get("title")),
                            self._text(item.get("building")),
                            self._json(building_codes),
                            self._json(item),
                            now,
                            snapshot_id,
                        ),
                    )
                    self._upsert_notice_identity_locked(
                        conn,
                        normalized_item,
                        origin=self._text(item.get("origin")) or "qt_snapshot",
                    )
                conn.execute(
                    "INSERT OR REPLACE INTO meta(key, value) VALUES('ongoing_snapshot_at', ?)",
                    (str(now),),
                )
                conn.execute(
                    "INSERT OR REPLACE INTO meta(key, value) VALUES('ongoing_snapshot_id', ?)",
                    (snapshot_id,),
                )
                conn.execute(
                    "INSERT OR REPLACE INTO meta(key, value) VALUES('ongoing_snapshot_count', ?)",
                    (str(len(normalized)),),
                )
                conn.execute(
                    "INSERT OR REPLACE INTO meta(key, value) VALUES('ongoing_snapshot_hash', ?)",
                    (snapshot_hash,),
                )
                conn.commit()
        return {"snapshot_id": snapshot_id, "count": len(normalized), "updated_at": now}

    def get_ongoing_snapshot(self) -> dict[str, Any]:
        if not self.db_path.exists():
            return {"exists": False, "items": [], "updated_at": 0.0, "count": 0}
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                meta_rows = conn.execute(
                    "SELECT key, value FROM meta WHERE key IN ('ongoing_snapshot_at', 'ongoing_snapshot_id')"
                ).fetchall()
                meta = {str(row["key"]): str(row["value"]) for row in meta_rows}
                exists = "ongoing_snapshot_at" in meta
                rows = conn.execute(
                    "SELECT payload_json FROM ongoing_items ORDER BY updated_at DESC, identity ASC"
                ).fetchall()
        items: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            if isinstance(payload, dict):
                items.append(payload)
        try:
            updated_at = float(meta.get("ongoing_snapshot_at") or 0)
        except Exception:
            updated_at = 0.0
        return {
            "exists": bool(exists),
            "items": items,
            "updated_at": updated_at,
            "snapshot_id": meta.get("ongoing_snapshot_id", ""),
            "count": len(items),
            "path": os.fspath(self.db_path),
        }

    def get_ongoing_snapshot_meta(self) -> dict[str, Any]:
        if not self.db_path.exists():
            return {
                "exists": False,
                "updated_at": 0.0,
                "snapshot_id": "",
                "count": 0,
                "hash": "",
            }
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT key, value
                    FROM meta
                    WHERE key IN (
                        'ongoing_snapshot_at',
                        'ongoing_snapshot_id',
                        'ongoing_snapshot_count',
                        'ongoing_snapshot_hash'
                    )
                    """
                ).fetchall()
        meta = {str(row["key"]): str(row["value"]) for row in rows}
        try:
            updated_at = float(meta.get("ongoing_snapshot_at") or 0)
        except Exception:
            updated_at = 0.0
        try:
            count = int(float(meta.get("ongoing_snapshot_count") or 0))
        except Exception:
            count = 0
        return {
            "exists": "ongoing_snapshot_at" in meta,
            "updated_at": updated_at,
            "snapshot_id": meta.get("ongoing_snapshot_id", ""),
            "count": count,
            "hash": meta.get("ongoing_snapshot_hash", ""),
        }

    def replace_source_scope_snapshot(
        self,
        scope: str,
        *,
        records: list[dict[str, Any]] | None = None,
        zhihang_records: list[dict[str, Any]] | None = None,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        scope = self._normalize_source_scope(scope)
        table = self._source_scope_table(scope)
        now = time.time()
        normalized_records = [
            dict(item) for item in (records or []) if isinstance(item, dict)
        ]
        normalized_zhihang = [
            dict(item) for item in (zhihang_records or []) if isinstance(item, dict)
        ]
        meta_payload = dict(meta or {})
        meta_payload.update(
            {
                "scope": scope,
                "records_count": len(normalized_records),
                "zhihang_records_count": len(normalized_zhihang),
                "updated_at": now,
            }
        )
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(f"DELETE FROM {table}")
                order_index = 0
                for kind, items in (
                    ("workbench", normalized_records),
                    ("zhihang", normalized_zhihang),
                ):
                    for item in items:
                        record_id = self._text(
                            item.get("record_id") or item.get("source_record_id")
                        )
                        work_type = self._text(item.get("work_type"))
                        record_key_seed = [
                            kind,
                            work_type,
                            record_id,
                            self._text(item.get("source_app_token")),
                            self._text(item.get("source_table_id")),
                        ]
                        record_key = hashlib.sha1(
                            self._stable_json(record_key_seed).encode("utf-8")
                        ).hexdigest()
                        conn.execute(
                            f"""
                            INSERT OR REPLACE INTO {table}(
                                record_key,
                                record_kind,
                                work_type,
                                source_record_id,
                                payload_json,
                                sort_order,
                                updated_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                record_key,
                                kind,
                                work_type,
                                record_id,
                                self._json(item),
                                order_index,
                                now,
                            ),
                        )
                        order_index += 1
                conn.execute(
                    """
                    INSERT OR REPLACE INTO source_scope_snapshots(
                        scope, payload_json, updated_at
                    ) VALUES (?, ?, ?)
                    """,
                    (scope, self._json(meta_payload), now),
                )
                conn.commit()
        return {
            "scope": scope,
            "records_count": len(normalized_records),
            "zhihang_records_count": len(normalized_zhihang),
            "updated_at": now,
        }

    def _source_snapshot_record_key(self, kind: str, item: dict[str, Any]) -> str:
        record_key_seed = [
            self._text(kind),
            self._text(item.get("work_type")),
            self._text(item.get("record_id") or item.get("source_record_id")),
            self._text(item.get("source_app_token")),
            self._text(item.get("source_table_id")),
        ]
        return hashlib.sha1(self._stable_json(record_key_seed).encode("utf-8")).hexdigest()

    def _write_legacy_source_scope_locked(
        self,
        conn: sqlite3.Connection,
        *,
        scope: str,
        records: list[dict[str, Any]],
        zhihang_records: list[dict[str, Any]],
        meta_payload: dict[str, Any],
        now: float,
    ) -> None:
        table = self._source_scope_table(scope)
        conn.execute(f"DELETE FROM {table}")
        order_index = 0
        for kind, items in (("workbench", records), ("zhihang", zhihang_records)):
            for item in items:
                record_id = self._text(item.get("record_id") or item.get("source_record_id"))
                work_type = self._text(item.get("work_type"))
                conn.execute(
                    f"""
                    INSERT OR REPLACE INTO {table}(
                        record_key,
                        record_kind,
                        work_type,
                        source_record_id,
                        payload_json,
                        sort_order,
                        updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        self._source_snapshot_record_key(kind, item),
                        kind,
                        work_type,
                        record_id,
                        self._json(item),
                        order_index,
                        now,
                    ),
                )
                order_index += 1
        conn.execute(
            """
            INSERT OR REPLACE INTO source_scope_snapshots(
                scope, payload_json, updated_at
            ) VALUES (?, ?, ?)
            """,
            (scope, self._json(meta_payload), now),
        )

    def replace_source_table_snapshot(
        self,
        source_key: str,
        snapshots_by_scope: dict[str, list[dict[str, Any]]],
        *,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        source_key = self._normalize_source_table_key(source_key)
        normalized: dict[str, list[dict[str, Any]]] = {}
        for raw_scope, items in (snapshots_by_scope or {}).items():
            scope = self._normalize_source_scope(raw_scope)
            normalized[scope] = [
                dict(item) for item in (items or []) if isinstance(item, dict)
            ]
        if not normalized:
            raise ValueError("source table snapshot payload is empty")
        snapshot_id = uuid.uuid4().hex
        started_at = time.time()
        meta_payload = dict(meta or {})
        counts = {scope: len(items) for scope, items in normalized.items()}
        meta_payload.update(
            {
                "source_key": source_key,
                "counts": counts,
                "record_count": sum(counts.values()),
            }
        )
        record_kind = "zhihang" if source_key == "zhihang_change" else "workbench"
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                now = time.time()
                conn.execute(
                    """
                    INSERT INTO source_table_snapshot_manifest(
                        snapshot_id, source_key, status, record_count,
                        started_at, finished_at, meta_json, error,
                        created_at, updated_at
                    ) VALUES (?, ?, 'building', ?, ?, NULL, ?, '', ?, ?)
                    """,
                    (
                        snapshot_id,
                        source_key,
                        sum(counts.values()),
                        started_at,
                        self._json(meta_payload),
                        now,
                        now,
                    ),
                )
                for scope in sorted(normalized):
                    for order_index, item in enumerate(normalized[scope]):
                        record_id = self._text(
                            item.get("record_id") or item.get("source_record_id")
                        )
                        conn.execute(
                            """
                            INSERT OR REPLACE INTO source_table_snapshot_records(
                                snapshot_id, scope, record_key, record_kind,
                                work_type, source_record_id, payload_json,
                                sort_order, created_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                snapshot_id,
                                scope,
                                self._source_snapshot_record_key(record_kind, item),
                                record_kind,
                                self._text(item.get("work_type")),
                                record_id,
                                self._json(item),
                                order_index,
                                now,
                            ),
                        )
                conn.execute(
                    """
                    UPDATE source_table_snapshot_manifest
                    SET status = 'retained', updated_at = ?
                    WHERE source_key = ? AND status = 'active'
                    """,
                    (now, source_key),
                )
                conn.execute(
                    """
                    UPDATE source_table_snapshot_manifest
                    SET status = 'active', finished_at = ?, updated_at = ?
                    WHERE snapshot_id = ?
                    """,
                    (now, now, snapshot_id),
                )
                conn.execute(
                    "INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)",
                    (self._source_table_active_meta_key(source_key), snapshot_id),
                )
                conn.execute(
                    "INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)",
                    (
                        f"active_source_table_snapshot_at:{source_key}",
                        str(now),
                    ),
                )
                conn.commit()
        self.cleanup_source_table_snapshots(source_key=source_key)
        return {
            "snapshot_id": snapshot_id,
            "source_key": source_key,
            "status": "active",
            "counts": counts,
            "record_count": sum(counts.values()),
            "updated_at": now,
        }

    def record_failed_source_table_snapshot(
        self,
        source_key: str,
        *,
        meta: dict[str, Any] | None = None,
        error: str = "",
    ) -> dict[str, Any]:
        source_key = self._normalize_source_table_key(source_key)
        snapshot_id = uuid.uuid4().hex
        now = time.time()
        meta_payload = dict(meta or {})
        meta_payload["source_key"] = source_key
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT INTO source_table_snapshot_manifest(
                        snapshot_id, source_key, status, record_count,
                        started_at, finished_at, meta_json, error,
                        created_at, updated_at
                    ) VALUES (?, ?, 'failed', 0, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        snapshot_id,
                        source_key,
                        now,
                        now,
                        self._json(meta_payload),
                        self._text(error),
                        now,
                        now,
                    ),
                )
                conn.commit()
        self.cleanup_source_table_snapshots(source_key=source_key)
        return {
            "snapshot_id": snapshot_id,
            "source_key": source_key,
            "status": "failed",
            "error": self._text(error),
            "updated_at": now,
        }

    def get_source_table_scope_snapshot(
        self, source_key: str, scope: str
    ) -> dict[str, Any]:
        source_key = self._normalize_source_table_key(source_key)
        return self._read_source_tables((source_key,), scope)[source_key]

    def get_active_source_table_snapshots(
        self, scope: str = "ALL"
    ) -> dict[str, dict[str, Any]]:
        return self._read_source_tables(self.SOURCE_TABLE_KEYS, scope)

    def _read_source_tables(self, source_keys, scope: str) -> dict[str, dict[str, Any]]:
        scope = self._normalize_source_scope(scope)
        result = {
            source: {
                "exists": False, "source_key": source, "scope": scope, "records": [],
                "meta": {}, "updated_at": 0.0, "snapshot_id": "", "count": 0,
            }
            for source in source_keys
        }
        if not result or not self.db_path.exists():
            return result
        keys = {self._source_table_active_meta_key(source): source for source in result}
        # Resolve all pointers and their rows in the same short SQLite snapshot.
        # Refresh/cleanup on another connection cannot mix two generations here.
        with self._lock, self._operation_connection() as conn:
            self._ensure_schema_locked(conn)
            with conn:
                conn.execute("BEGIN")
                manifests = conn.execute(
                    f"""SELECT p.key, m.snapshot_id, m.source_key, m.meta_json,
                               m.finished_at, m.updated_at
                        FROM meta AS p JOIN source_table_snapshot_manifest AS m
                          ON m.snapshot_id = trim(p.value) AND m.status = 'active'
                        WHERE p.key IN ({','.join('?' for _ in keys)}) AND trim(p.value) <> ''""",
                    tuple(keys),
                ).fetchall()
                active = {row["snapshot_id"]: row for row in manifests
                          if keys[row["key"]] == row["source_key"]}
                if not active:
                    return result
                rows = conn.execute(
                    f"""SELECT snapshot_id, payload_json FROM source_table_snapshot_records
                        WHERE snapshot_id IN ({','.join('?' for _ in active)}) AND scope = ?
                        ORDER BY snapshot_id, sort_order, record_key""",
                    (*active, scope),
                ).fetchall()

        # An active manifest with zero rows is authoritative. Do not fall back to
        # a legacy table in that case. Decode large payloads outside the store lock.
        for identity, manifest in active.items():
            meta = self._loads(str(manifest["meta_json"] or ""), {})
            result[manifest["source_key"]].update(
                exists=True, snapshot_id=identity,
                meta=meta if isinstance(meta, dict) else {},
                updated_at=float(manifest["finished_at"] or manifest["updated_at"] or 0),
            )
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            if isinstance(payload, dict):
                source = active[row["snapshot_id"]]["source_key"]
                result[source]["records"].append(payload)
        for snapshot in result.values():
            snapshot["count"] = len(snapshot["records"])
        return result

    def cleanup_source_table_snapshots(
        self,
        *,
        source_key: str = "",
        keep_successful: int = 3,
        keep_failed: int = 3,
    ) -> int:
        source_keys = (
            [self._normalize_source_table_key(source_key)]
            if str(source_key or "").strip()
            else list(self.SOURCE_TABLE_KEYS)
        )
        deleted = 0
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                for key in source_keys:
                    active_row = conn.execute(
                        "SELECT value FROM meta WHERE key = ?",
                        (self._source_table_active_meta_key(key),),
                    ).fetchone()
                    active_id = (
                        str(active_row["value"] or "").strip()
                        if active_row
                        else ""
                    )
                    retained = conn.execute(
                        """
                        SELECT snapshot_id
                        FROM source_table_snapshot_manifest
                        WHERE source_key = ? AND status IN ('active', 'retained')
                        ORDER BY updated_at DESC
                        """,
                        (key,),
                    ).fetchall()
                    failed = conn.execute(
                        """
                        SELECT snapshot_id
                        FROM source_table_snapshot_manifest
                        WHERE source_key = ? AND status = 'failed'
                        ORDER BY updated_at DESC
                        """,
                        (key,),
                    ).fetchall()
                    keep_ids = {active_id} if active_id else set()
                    keep_ids.update(
                        str(row["snapshot_id"])
                        for row in retained[: max(1, int(keep_successful))]
                    )
                    keep_ids.update(
                        str(row["snapshot_id"])
                        for row in failed[: max(0, int(keep_failed))]
                    )
                    all_rows = conn.execute(
                        """
                        SELECT snapshot_id
                        FROM source_table_snapshot_manifest
                        WHERE source_key = ?
                        """,
                        (key,),
                    ).fetchall()
                    for row in all_rows:
                        snapshot_id = str(row["snapshot_id"] or "")
                        if not snapshot_id or snapshot_id in keep_ids:
                            continue
                        conn.execute(
                            "DELETE FROM source_table_snapshot_records WHERE snapshot_id = ?",
                            (snapshot_id,),
                        )
                        conn.execute(
                            "DELETE FROM source_table_snapshot_manifest WHERE snapshot_id = ?",
                            (snapshot_id,),
                        )
                        deleted += 1
                conn.commit()
        return deleted

    def replace_all_source_scope_snapshots(
        self,
        snapshots_by_scope: dict[str, dict[str, Any]],
        *,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        meta_payload = dict(meta or {})
        normalized: dict[str, dict[str, list[dict[str, Any]]]] = {}
        counts: dict[str, dict[str, int]] = {}
        for raw_scope, payload in (snapshots_by_scope or {}).items():
            scope = self._normalize_source_scope(raw_scope)
            payload = payload if isinstance(payload, dict) else {}
            records = [
                dict(item)
                for item in (payload.get("records") or [])
                if isinstance(item, dict)
            ]
            zhihang_records = [
                dict(item)
                for item in (payload.get("zhihang_records") or [])
                if isinstance(item, dict)
            ]
            normalized[scope] = {
                "records": records,
                "zhihang_records": zhihang_records,
            }
            counts[scope] = {
                "records": len(records),
                "zhihang_records": len(zhihang_records),
            }
        if not normalized:
            raise ValueError("source snapshot payload is empty")
        snapshots_by_source: dict[str, dict[str, list[dict[str, Any]]]] = {
            source_key: {scope: [] for scope in normalized}
            for source_key in self.SOURCE_TABLE_KEYS
        }
        for scope, payload in normalized.items():
            for item in payload["records"]:
                source_key = self._source_table_key_for_record(
                    record_kind="workbench",
                    work_type=item.get("work_type"),
                    item=item,
                )
                if source_key:
                    snapshots_by_source[source_key][scope].append(item)
            snapshots_by_source["zhihang_change"][scope].extend(
                payload["zhihang_records"]
            )
        results: dict[str, dict[str, Any]] = {}
        for source_key in self.SOURCE_TABLE_KEYS:
            source_meta = dict(meta_payload)
            source_meta.update(
                {
                    "source_key": source_key,
                    "published_via": "replace_all_source_scope_snapshots",
                }
            )
            results[source_key] = self.replace_source_table_snapshot(
                source_key,
                snapshots_by_source[source_key],
                meta=source_meta,
            )
        now = max(
            (float(item.get("updated_at") or 0) for item in results.values()),
            default=time.time(),
        )
        snapshot_id = "|".join(
            str(results[source_key].get("snapshot_id") or "")
            for source_key in self.SOURCE_TABLE_KEYS
        )
        return {
            "snapshot_id": snapshot_id,
            "status": "active",
            "counts": counts,
            "updated_at": now,
            "source_snapshots": results,
        }

    def record_failed_source_snapshot(
        self, *, meta: dict[str, Any] | None = None, error: str = ""
    ) -> dict[str, Any]:
        snapshot_id = uuid.uuid4().hex
        now = time.time()
        meta_payload = dict(meta or {})
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT OR REPLACE INTO source_snapshot_manifest(
                        snapshot_id,
                        status,
                        started_at,
                        finished_at,
                        warnings_json,
                        counts_json,
                        meta_json,
                        error,
                        created_at,
                        updated_at
                    ) VALUES (?, 'failed', ?, ?, ?, '{}', ?, ?, ?, ?)
                    """,
                    (
                        snapshot_id,
                        now,
                        now,
                        self._json(meta_payload.get("warnings") or []),
                        self._json(meta_payload),
                        self._text(error),
                        now,
                        now,
                    ),
                )
                conn.commit()
        self.cleanup_source_snapshots()
        return {"snapshot_id": snapshot_id, "status": "failed", "updated_at": now}

    def get_source_scope_snapshot(
        self, scope: str, *, prefer_independent: bool = True
    ) -> dict[str, Any]:
        scope = self._normalize_source_scope(scope)
        table = self._source_scope_table(scope)
        if not self.db_path.exists():
            return {
                "exists": False,
                "scope": scope,
                "records": [],
                "zhihang_records": [],
                "meta": {},
                "updated_at": 0.0,
            }
        independent = self.get_active_source_table_snapshots(scope) if prefer_independent else {}
        active_sources = {
            source_key: snapshot
            for source_key, snapshot in independent.items()
            if snapshot.get("exists")
        }
        if active_sources:
            records: list[dict[str, Any]] = []
            zhihang_records: list[dict[str, Any]] = []
            warnings: list[str] = []
            refresh_status: dict[str, Any] = {}
            last_loaded_at = ""
            updated_at = 0.0
            source_versions: dict[str, Any] = {}
            for source_key in self.SOURCE_TABLE_KEYS:
                snapshot = active_sources.get(source_key)
                if not snapshot:
                    continue
                source_records = [
                    dict(item)
                    for item in (snapshot.get("records") or [])
                    if isinstance(item, dict)
                ]
                if source_key == "zhihang_change":
                    zhihang_records.extend(source_records)
                else:
                    records.extend(source_records)
                source_updated_at = float(snapshot.get("updated_at") or 0)
                updated_at = max(updated_at, source_updated_at)
                source_meta = (
                    snapshot.get("meta")
                    if isinstance(snapshot.get("meta"), dict)
                    else {}
                )
                source_last_loaded = str(
                    source_meta.get("last_loaded_at") or ""
                ).strip()
                if source_updated_at >= float(
                    source_versions.get("_latest_updated_at") or 0
                ):
                    last_loaded_at = source_last_loaded or last_loaded_at
                    source_versions["_latest_updated_at"] = source_updated_at
                for warning in source_meta.get("warnings") or []:
                    text = self._text(warning)
                    if text and text not in warnings:
                        warnings.append(text)
                status_payload = source_meta.get("source_refresh_status")
                if isinstance(status_payload, dict):
                    # A table's older global metadata cannot override another table's own snapshot.
                    for key, value in status_payload.items():
                        if key == source_key or key not in active_sources:
                            refresh_status[key] = dict(value) if isinstance(value, dict) else value
                source_status = source_meta.get("source_status")
                if isinstance(source_status, dict):
                    refresh_status[source_key] = dict(source_status)
                source_versions[source_key] = {
                    "snapshot_id": str(snapshot.get("snapshot_id") or ""),
                    "updated_at": source_updated_at,
                    "count": len(source_records),
                    "status": "active",
                }
            source_versions.pop("_latest_updated_at", None)
            meta = {
                "last_loaded_at": last_loaded_at,
                "last_loaded_ts": updated_at,
                "warnings": warnings,
                "source_refresh_status": refresh_status,
                "source_versions": source_versions,
                "snapshot_mode": "per_source",
            }
            return {
                "exists": True,
                "scope": scope,
                "records": records,
                "zhihang_records": zhihang_records,
                "meta": meta,
                "updated_at": updated_at,
                "snapshot_id": "|".join(
                    source_versions[key]["snapshot_id"]
                    for key in self.SOURCE_TABLE_KEYS
                    if key in source_versions
                ),
                "count": len(records),
                "zhihang_count": len(zhihang_records),
                "source_versions": source_versions,
            }
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                active_row = conn.execute(
                    "SELECT value FROM meta WHERE key = 'active_source_snapshot_id'"
                ).fetchone()
                active_snapshot_id = (
                    str(active_row["value"] or "").strip() if active_row else ""
                )
                if active_snapshot_id:
                    manifest_row = conn.execute(
                        """
                        SELECT *
                        FROM source_snapshot_manifest
                        WHERE snapshot_id = ? AND status = 'active'
                        """,
                        (active_snapshot_id,),
                    ).fetchone()
                    if manifest_row:
                        rows = conn.execute(
                            """
                            SELECT record_kind, payload_json
                            FROM source_snapshot_records
                            WHERE snapshot_id = ? AND scope = ?
                            ORDER BY sort_order ASC, record_key ASC
                            """,
                            (active_snapshot_id, scope),
                        ).fetchall()
                        meta = self._loads(str(manifest_row["meta_json"] or ""), {})
                        if not isinstance(meta, dict):
                            meta = {}
                        meta["snapshot_id"] = active_snapshot_id
                        try:
                            updated_at = float(manifest_row["finished_at"] or manifest_row["updated_at"] or 0)
                        except Exception:
                            updated_at = 0.0
                        records: list[dict[str, Any]] = []
                        zhihang_records: list[dict[str, Any]] = []
                        for row in rows:
                            payload = self._loads(str(row["payload_json"] or ""), {})
                            if not isinstance(payload, dict):
                                continue
                            if str(row["record_kind"] or "") == "zhihang":
                                zhihang_records.append(payload)
                            else:
                                records.append(payload)
                        return {
                            "exists": True,
                            "scope": scope,
                            "records": records,
                            "zhihang_records": zhihang_records,
                            "meta": meta,
                            "updated_at": updated_at,
                            "snapshot_id": active_snapshot_id,
                            "count": len(records),
                            "zhihang_count": len(zhihang_records),
                        }
                meta_row = conn.execute(
                    """
                    SELECT payload_json, updated_at
                    FROM source_scope_snapshots
                    WHERE scope = ?
                    """,
                    (scope,),
                ).fetchone()
                rows = conn.execute(
                    f"""
                    SELECT record_kind, payload_json
                    FROM {table}
                    ORDER BY sort_order ASC, record_key ASC
                    """
                ).fetchall()
        meta = {}
        updated_at = 0.0
        if meta_row:
            meta_payload = self._loads(str(meta_row["payload_json"] or ""), {})
            if isinstance(meta_payload, dict):
                meta = meta_payload
            try:
                updated_at = float(meta_row["updated_at"] or 0)
            except Exception:
                updated_at = 0.0
        records: list[dict[str, Any]] = []
        zhihang_records: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            if not isinstance(payload, dict):
                continue
            if str(row["record_kind"] or "") == "zhihang":
                zhihang_records.append(payload)
            else:
                records.append(payload)
        return {
            "exists": bool(meta_row),
            "scope": scope,
            "records": records,
            "zhihang_records": zhihang_records,
            "meta": meta,
            "updated_at": updated_at,
            "count": len(records),
            "zhihang_count": len(zhihang_records),
        }

    def patch_active_source_record_fields(
        self,
        *,
        source_record_id: str,
        work_type: str = "",
        fields: dict[str, Any] | None = None,
    ) -> int:
        source_record_id = self._text(source_record_id)
        work_type = self._text(work_type)
        patch_fields = dict(fields or {})
        if not source_record_id or not patch_fields or not self.db_path.exists():
            return 0
        patched = 0
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                active_snapshot_ids: list[str] = []
                source_keys = (
                    [work_type]
                    if work_type in self.SOURCE_TABLE_KEYS
                    else list(self.SOURCE_TABLE_KEYS)
                )
                for source_key in source_keys:
                    active_row = conn.execute(
                        "SELECT value FROM meta WHERE key = ?",
                        (self._source_table_active_meta_key(source_key),),
                    ).fetchone()
                    active_snapshot_id = (
                        str(active_row["value"] or "").strip()
                        if active_row
                        else ""
                    )
                    if active_snapshot_id:
                        active_snapshot_ids.append(active_snapshot_id)
                for active_snapshot_id in dict.fromkeys(active_snapshot_ids):
                    rows = conn.execute(
                        """
                        SELECT snapshot_id, scope, record_key, payload_json
                        FROM source_table_snapshot_records
                        WHERE snapshot_id = ?
                          AND source_record_id = ?
                          AND (? = '' OR work_type = ?)
                        """,
                        (
                            active_snapshot_id,
                            source_record_id,
                            work_type,
                            work_type,
                        ),
                    ).fetchall()
                    for row in rows:
                        payload = self._loads(str(row["payload_json"] or ""), {})
                        if not isinstance(payload, dict):
                            continue
                        display_fields = payload.get("display_fields")
                        if not isinstance(display_fields, dict):
                            display_fields = {}
                        display_fields.update(patch_fields)
                        payload["display_fields"] = display_fields
                        conn.execute(
                            """
                            UPDATE source_table_snapshot_records
                            SET payload_json = ?
                            WHERE snapshot_id = ? AND scope = ? AND record_key = ?
                            """,
                            (
                                self._json(payload),
                                row["snapshot_id"],
                                row["scope"],
                                row["record_key"],
                            ),
                        )
                        patched += 1
                conn.commit()
        return patched

    def source_snapshot_stats(self) -> dict[str, Any]:
        if not self.db_path.exists():
            return {}
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                per_source_rows: list[sqlite3.Row] = []
                for source_key in self.SOURCE_TABLE_KEYS:
                    pointer = conn.execute(
                        "SELECT value FROM meta WHERE key = ?",
                        (self._source_table_active_meta_key(source_key),),
                    ).fetchone()
                    snapshot_id = (
                        str(pointer["value"] or "").strip() if pointer else ""
                    )
                    if not snapshot_id:
                        continue
                    row = conn.execute(
                        """
                        SELECT snapshot_id, source_key, status, record_count,
                               started_at, finished_at, meta_json, error,
                               updated_at
                        FROM source_table_snapshot_manifest
                        WHERE snapshot_id = ?
                        """,
                        (snapshot_id,),
                    ).fetchone()
                    if row:
                        per_source_rows.append(row)
                # Each source retains at most three failures. A newer success
                # for one source must not clear another source's warning.
                per_source_failures = conn.execute(
                    """
                    SELECT snapshot_id, source_key, status, record_count,
                           started_at, finished_at, meta_json, error,
                           updated_at
                    FROM source_table_snapshot_manifest
                    WHERE status = 'failed'
                    ORDER BY updated_at DESC
                    """
                ).fetchall()
                per_source_total = conn.execute(
                    "SELECT count(*) AS c FROM source_table_snapshot_manifest"
                ).fetchone()
                active_row = conn.execute(
                    "SELECT value FROM meta WHERE key = 'active_source_snapshot_id'"
                ).fetchone()
                active_snapshot_id = (
                    str(active_row["value"] or "").strip() if active_row else ""
                )
                active = None
                if active_snapshot_id:
                    active = conn.execute(
                        """
                        SELECT snapshot_id, status, started_at, finished_at, warnings_json,
                               counts_json, meta_json, error, updated_at
                        FROM source_snapshot_manifest
                        WHERE snapshot_id = ?
                        """,
                        (active_snapshot_id,),
                    ).fetchone()
                failed = conn.execute(
                    """
                    SELECT snapshot_id, status, started_at, finished_at, warnings_json,
                           counts_json, meta_json, error, updated_at
                    FROM source_snapshot_manifest
                    WHERE status = 'failed'
                    ORDER BY updated_at DESC
                    LIMIT 1
                    """
                ).fetchone()
                total = conn.execute(
                    "SELECT count(*) AS c FROM source_snapshot_manifest"
                ).fetchone()

        per_source_manifest_count = (
            int(per_source_total["c"] or 0) if per_source_total else 0
        )
        if per_source_rows or per_source_failures or per_source_manifest_count:
            source_versions: dict[str, dict[str, Any]] = {}
            successful_at = {}
            counts: dict[str, int] = {}
            updated_at = 0.0
            started_at = 0.0
            finished_at = 0.0
            for row in per_source_rows:
                source_key = str(row["source_key"] or "")
                row_updated_at = float(row["updated_at"] or 0)
                row_started_at = float(row["started_at"] or 0)
                row_finished_at = float(row["finished_at"] or 0)
                record_count = int(row["record_count"] or 0)
                meta = self._loads(row["meta_json"] or "", {})
                state = meta.get("source_status") if isinstance(meta, dict) else None
                if row["status"] == "active":
                    if not state:
                        successful_at[source_key] = row_finished_at or row_updated_at
                    elif isinstance(state, dict) and state.get("status") == "success":
                        # Re-saving local edits does not count as a remote refresh.
                        at = state.get("refreshed_at")
                        if isinstance(at, (int, float)) and at > 0:
                            successful_at[source_key] = at
                        elif not at:
                            successful_at[source_key] = row_finished_at or row_updated_at
                counts[source_key] = record_count
                updated_at = max(updated_at, row_updated_at)
                started_at = (
                    min(started_at, row_started_at)
                    if started_at and row_started_at
                    else max(started_at, row_started_at)
                )
                finished_at = max(finished_at, row_finished_at)
                source_versions[source_key] = {
                    "snapshot_id": str(row["snapshot_id"] or ""),
                    "status": str(row["status"] or ""),
                    "record_count": record_count,
                    "updated_at": row_updated_at,
                }
            failed_payload: dict[str, Any] = {}
            per_source_failed = next((failure for failure in per_source_failures
                                      if successful_at.get(failure["source_key"], 0)
                                      <= float(failure["updated_at"] or 0)), None)
            if per_source_failed:
                failed_meta = self._loads(
                    str(per_source_failed["meta_json"] or ""), {}
                )
                failed_payload = {
                    "snapshot_id": str(per_source_failed["snapshot_id"] or ""),
                    "source_key": str(per_source_failed["source_key"] or ""),
                    "status": str(per_source_failed["status"] or ""),
                    "started_at": float(per_source_failed["started_at"] or 0),
                    "finished_at": float(per_source_failed["finished_at"] or 0),
                    "updated_at": float(per_source_failed["updated_at"] or 0),
                    "counts": {},
                    "meta": failed_meta if isinstance(failed_meta, dict) else {},
                    "error": str(per_source_failed["error"] or ""),
                }
            active_payload: dict[str, Any] = {}
            if per_source_rows:
                active_payload = {
                    "snapshot_id": "|".join(
                        source_versions[key]["snapshot_id"]
                        for key in self.SOURCE_TABLE_KEYS
                        if key in source_versions
                    ),
                    "status": "active",
                    "started_at": started_at,
                    "finished_at": finished_at,
                    "updated_at": updated_at,
                    "warnings": [],
                    "counts": counts,
                    "meta": {
                        "snapshot_mode": "per_source",
                        "source_versions": source_versions,
                    },
                    "error": "",
                }
            return {
                "active": active_payload,
                "last_failed": failed_payload,
                "manifest_count": per_source_manifest_count,
                "source_versions": source_versions,
            }

        def row_payload(row: sqlite3.Row | None) -> dict[str, Any]:
            if not row:
                return {}
            meta = self._loads(str(row["meta_json"] or ""), {})
            counts = self._loads(str(row["counts_json"] or ""), {})
            warnings = self._loads(str(row["warnings_json"] or ""), [])
            return {
                "snapshot_id": str(row["snapshot_id"] or ""),
                "status": str(row["status"] or ""),
                "started_at": float(row["started_at"] or 0),
                "finished_at": float(row["finished_at"] or 0),
                "updated_at": float(row["updated_at"] or 0),
                "warnings": warnings if isinstance(warnings, list) else [],
                "counts": counts if isinstance(counts, dict) else {},
                "meta": meta if isinstance(meta, dict) else {},
                "error": str(row["error"] or ""),
            }

        if (active and active["status"] == "active" and failed
                and float(active["finished_at"] or 0) > float(failed["updated_at"] or 0)):
            failed = None
        return {
            "active": row_payload(active),
            "last_failed": row_payload(failed),
            "manifest_count": int(total["c"] or 0) if total else 0,
        }

    @staticmethod
    def _normalize_repair_snapshot_source_key(source_key: str) -> str:
        normalized = str(source_key or "").strip().lower()
        if not normalized or not re.fullmatch(r"[a-z0-9_.:-]{1,80}", normalized):
            raise ValueError("invalid repair snapshot source key")
        return normalized

    def replace_repair_snapshot(
        self,
        source_key: str,
        *,
        records: list[dict[str, Any]],
        app_token: str = "",
        table_id: str = "",
        fields: list[dict[str, Any]] | None = None,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        source_key = self._normalize_repair_snapshot_source_key(source_key)
        now = time.time()
        normalized_records_by_id: dict[str, dict[str, Any]] = {}
        for item in records or []:
            if not isinstance(item, dict):
                continue
            payload = item.get("payload")
            if not isinstance(payload, dict):
                payload = dict(item)
            record_id = self._text(
                item.get("record_id")
                or payload.get("record_id")
                or payload.get("source_record_id")
            )
            if not record_id:
                continue
            scope_codes = item.get("scope_codes")
            if not isinstance(scope_codes, list):
                scope_codes = []
            normalized_records_by_id[record_id] = {
                "record_id": record_id,
                "parent_record_id": self._text(item.get("parent_record_id")),
                "scope_codes": [
                    self._text(value)
                    for value in scope_codes
                    if self._text(value)
                ],
                "title": self._text(item.get("title")),
                "status": self._text(item.get("status")),
                "search_text": self._text(item.get("search_text")),
                "sort_time": float(item.get("sort_time") or 0),
                "source_updated_at": float(item.get("source_updated_at") or 0),
                "payload": payload,
            }
        normalized_records = list(normalized_records_by_id.values())
        fields_payload = [
            dict(item) for item in (fields or []) if isinstance(item, dict)
        ]
        meta_payload = dict(meta or {})
        insert_rows = [
            (
                source_key,
                item["record_id"],
                item["parent_record_id"],
                self._json(item["scope_codes"]),
                item["title"],
                item["status"],
                item["search_text"],
                item["sort_time"],
                self._json(item["payload"]),
                item["source_updated_at"],
                now,
                now,
            )
            for item in normalized_records
        ]
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                deleted_ids = {row[0] for row in conn.execute(
                    "SELECT key FROM json_documents WHERE namespace=?",
                    ("repair_snapshot_deleted:" + source_key,),
                )}
                insert_rows = [row for row in insert_rows if row[1] not in deleted_ids]
                normalized_records = [row for row in normalized_records if row["record_id"] not in deleted_ids]
                conn.execute(
                    "DELETE FROM repair_snapshot_records WHERE source_key=?",
                    (source_key,),
                )
                conn.executemany(
                    """
                    INSERT INTO repair_snapshot_records(
                        source_key, record_id, parent_record_id,
                        scope_codes_json, title, status, search_text,
                        sort_time, payload_json, source_updated_at,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    insert_rows,
                )
                conn.execute(
                    """
                    INSERT INTO repair_snapshot_sources(
                        source_key, app_token, table_id, status, record_count,
                        fields_json, meta_json, error, refreshed_at,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, 'active', ?, ?, ?, '', ?, ?, ?)
                    ON CONFLICT(source_key) DO UPDATE SET
                        app_token=excluded.app_token,
                        table_id=excluded.table_id,
                        status='active',
                        record_count=excluded.record_count,
                        fields_json=excluded.fields_json,
                        meta_json=excluded.meta_json,
                        error='',
                        refreshed_at=excluded.refreshed_at,
                        updated_at=excluded.updated_at
                    """,
                    (
                        source_key,
                        self._text(app_token),
                        self._text(table_id),
                        len(normalized_records),
                        self._json(fields_payload),
                        self._json(meta_payload),
                        now,
                        now,
                        now,
                    ),
                )
                conn.commit()
        return {
            "source_key": source_key,
            "status": "active",
            "record_count": len(normalized_records),
            "refreshed_at": now,
        }

    def mark_repair_snapshot_failed(self, source_key: str, error: str) -> None:
        source_key = self._normalize_repair_snapshot_source_key(source_key)
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT INTO repair_snapshot_sources(
                        source_key, status, error, created_at, updated_at
                    ) VALUES (?, 'failed', ?, ?, ?)
                    ON CONFLICT(source_key) DO UPDATE SET
                        status='failed', error=excluded.error,
                        updated_at=excluded.updated_at
                    """,
                    (source_key, self._text(error), now, now),
                )
                conn.commit()

    def get_repair_snapshot(
        self,
        source_key: str,
        *,
        parent_record_id: str = "",
        record_ids: list[str] | tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        source_key = self._normalize_repair_snapshot_source_key(source_key)
        if not self.db_path.exists():
            return {
                "exists": False,
                "source_key": source_key,
                "records": [],
                "fields": [],
                "meta": {},
                "refreshed_at": 0.0,
                "status": "empty",
                "error": "",
            }
        clauses = ["source_key=?"]
        params: list[Any] = [source_key]
        normalized_parent = self._text(parent_record_id)
        if normalized_parent:
            clauses.append("parent_record_id=?")
            params.append(normalized_parent)
        normalized_ids = list(
            dict.fromkeys(
                self._text(value)
                for value in (record_ids or [])
                if self._text(value)
            )
        )
        if normalized_ids:
            clauses.append(f"record_id IN ({','.join('?' for _ in normalized_ids)})")
            params.extend(normalized_ids)
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                source_row = conn.execute(
                    "SELECT * FROM repair_snapshot_sources WHERE source_key=?",
                    (source_key,),
                ).fetchone()
                record_rows = conn.execute(
                    f"""
                    SELECT payload_json FROM repair_snapshot_records
                    WHERE {' AND '.join(clauses)}
                    ORDER BY sort_time DESC, record_id ASC
                    """,
                    tuple(params),
                ).fetchall()
        records: list[dict[str, Any]] = []
        for row in record_rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            if isinstance(payload, dict):
                records.append(payload)
        if not source_row:
            return {
                "exists": False,
                "source_key": source_key,
                "records": records,
                "fields": [],
                "meta": {},
                "refreshed_at": 0.0,
                "status": "partial" if records else "empty",
                "error": "",
            }
        fields = self._loads(str(source_row["fields_json"] or ""), [])
        meta = self._loads(str(source_row["meta_json"] or ""), {})
        return {
            "exists": bool(records) or str(source_row["status"] or "") == "active",
            "source_key": source_key,
            "app_token": str(source_row["app_token"] or ""),
            "table_id": str(source_row["table_id"] or ""),
            "status": str(source_row["status"] or "empty"),
            "record_count": int(source_row["record_count"] or 0),
            "records": records,
            "fields": fields if isinstance(fields, list) else [],
            "meta": meta if isinstance(meta, dict) else {},
            "error": str(source_row["error"] or ""),
            "refreshed_at": float(source_row["refreshed_at"] or 0),
            "updated_at": float(source_row["updated_at"] or 0),
        }

    def get_repair_snapshot_meta(self, source_key: str) -> dict[str, Any]:
        source_key = self._normalize_repair_snapshot_source_key(source_key)
        if not self.db_path.exists():
            return {
                "exists": False,
                "source_key": source_key,
                "record_count": 0,
                "fields": [],
                "meta": {},
                "refreshed_at": 0.0,
                "updated_at": 0.0,
                "status": "empty",
                "error": "",
            }
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                source_row = conn.execute(
                    "SELECT * FROM repair_snapshot_sources WHERE source_key=?",
                    (source_key,),
                ).fetchone()
        if not source_row:
            return {
                "exists": False,
                "source_key": source_key,
                "record_count": 0,
                "fields": [],
                "meta": {},
                "refreshed_at": 0.0,
                "updated_at": 0.0,
                "status": "empty",
                "error": "",
            }
        fields = self._loads(str(source_row["fields_json"] or ""), [])
        meta = self._loads(str(source_row["meta_json"] or ""), {})
        record_count = int(source_row["record_count"] or 0)
        return {
            "exists": record_count > 0
            or str(source_row["status"] or "") == "active",
            "source_key": source_key,
            "app_token": str(source_row["app_token"] or ""),
            "table_id": str(source_row["table_id"] or ""),
            "status": str(source_row["status"] or "empty"),
            "record_count": record_count,
            "fields": fields if isinstance(fields, list) else [],
            "meta": meta if isinstance(meta, dict) else {},
            "error": str(source_row["error"] or ""),
            "refreshed_at": float(source_row["refreshed_at"] or 0),
            "updated_at": float(source_row["updated_at"] or 0),
        }

    @staticmethod
    def _normalize_water_scope_code(value: Any) -> str:
        text = str(value or "").strip().upper()
        if text in {"A", "B", "C", "D", "E", "H"}:
            return text
        match = re.search(r"(?<![A-Z])([ABCDEH])(?:楼|栋)?", text)
        return match.group(1) if match else ""

    @staticmethod
    def _water_public_photo(photo: Any) -> dict[str, Any]:
        source = photo if isinstance(photo, dict) else {}
        return {
            "image_id": str(source.get("image_id") or "").strip(),
            "name": str(source.get("name") or source.get("file_name") or "").strip(),
            "mime_type": str(source.get("mime_type") or source.get("type") or "").strip(),
            "size": int(source.get("size") or source.get("file_size") or 0),
        }

    @classmethod
    def _water_private_photo(cls, photo: Any) -> dict[str, Any]:
        source = photo if isinstance(photo, dict) else {}
        payload = cls._water_public_photo(source)
        payload.update(
            {
                "download_url": str(
                    source.get("download_url") or source.get("url") or ""
                ).strip(),
                "tmp_url": str(source.get("tmp_url") or "").strip(),
            }
        )
        return payload

    @classmethod
    def _water_public_record(cls, record: dict[str, Any]) -> dict[str, Any]:
        payload = dict(record or {})
        photos = [
            cls._water_public_photo(item)
            for item in (payload.get("photos") or [])
            if isinstance(item, dict) and str(item.get("image_id") or "").strip()
        ]
        payload["photos"] = photos
        payload["photo_count"] = len(photos)
        payload.pop("raw_fields", None)
        return payload

    def replace_water_consumption_snapshot(
        self,
        *,
        app_token: str,
        table_id: str,
        fields: list[dict[str, Any]],
        options: dict[str, Any],
        records: list[dict[str, Any]],
    ) -> dict[str, Any]:
        now = time.time()
        normalized_records = [
            dict(item)
            for item in (records or [])
            if isinstance(item, dict)
            and str(item.get("record_id") or "").strip()
            and self._normalize_water_scope_code(item.get("scope_code"))
        ]
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                current = conn.execute(
                    """
                    SELECT snapshot_version
                    FROM water_consumption_snapshot_meta
                    WHERE source_key='water_consumption'
                    """
                ).fetchone()
                version = int(current["snapshot_version"] or 0) + 1 if current else 1
                conn.execute("DELETE FROM water_consumption_images")
                conn.execute("DELETE FROM water_consumption_records")
                for item in normalized_records:
                    self._upsert_water_consumption_record_locked(conn, item, now=now)
                conn.execute(
                    """
                    INSERT INTO water_consumption_snapshot_meta(
                        source_key, app_token, table_id, status, record_count,
                        fields_json, options_json, error, snapshot_version,
                        refreshed_at, created_at, updated_at
                    ) VALUES (
                        'water_consumption', ?, ?, 'active', ?, ?, ?, '', ?, ?, ?, ?
                    )
                    ON CONFLICT(source_key) DO UPDATE SET
                        app_token=excluded.app_token,
                        table_id=excluded.table_id,
                        status='active',
                        record_count=excluded.record_count,
                        fields_json=excluded.fields_json,
                        options_json=excluded.options_json,
                        error='',
                        snapshot_version=excluded.snapshot_version,
                        refreshed_at=excluded.refreshed_at,
                        updated_at=excluded.updated_at
                    """,
                    (
                        self._text(app_token),
                        self._text(table_id),
                        len(normalized_records),
                        self._json(fields if isinstance(fields, list) else []),
                        self._json(options if isinstance(options, dict) else {}),
                        version,
                        now,
                        now,
                        now,
                    ),
                )
                conn.commit()
        return {
            "status": "active",
            "record_count": len(normalized_records),
            "snapshot_version": version,
            "refreshed_at": now,
        }

    def _upsert_water_consumption_record_locked(
        self,
        conn: sqlite3.Connection,
        record: dict[str, Any],
        *,
        now: float,
    ) -> None:
        record_id = self._text(record.get("record_id"))
        scope_code = self._normalize_water_scope_code(record.get("scope_code"))
        if not record_id or not scope_code:
            raise ValueError("水耗快照记录缺少 record_id 或有效楼栋。")
        public_payload = self._water_public_record(record)
        conn.execute(
            """
            INSERT INTO water_consumption_records(
                record_id, scope_code, building, meter, frequency, shift_name,
                statistic_date_ms, statistic_date_key, meter_value,
                corrected_usage, computed_usage, previous_date_text,
                previous_value_text, previous_usage, yoy_ratio, photo_count,
                title, search_text, source_updated_at, payload_json,
                created_at, updated_at
            ) VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            ON CONFLICT(record_id) DO UPDATE SET
                scope_code=excluded.scope_code,
                building=excluded.building,
                meter=excluded.meter,
                frequency=excluded.frequency,
                shift_name=excluded.shift_name,
                statistic_date_ms=excluded.statistic_date_ms,
                statistic_date_key=excluded.statistic_date_key,
                meter_value=excluded.meter_value,
                corrected_usage=excluded.corrected_usage,
                computed_usage=excluded.computed_usage,
                previous_date_text=excluded.previous_date_text,
                previous_value_text=excluded.previous_value_text,
                previous_usage=excluded.previous_usage,
                yoy_ratio=excluded.yoy_ratio,
                photo_count=excluded.photo_count,
                title=excluded.title,
                search_text=excluded.search_text,
                source_updated_at=excluded.source_updated_at,
                payload_json=excluded.payload_json,
                updated_at=excluded.updated_at
            """,
            (
                record_id,
                scope_code,
                self._text(record.get("building")),
                self._text(record.get("meter")),
                self._text(record.get("frequency")),
                self._text(record.get("shift")),
                int(record.get("statistic_date_ms") or 0),
                self._text(record.get("statistic_date_key")),
                record.get("meter_value"),
                record.get("corrected_usage"),
                record.get("computed_usage"),
                self._text(record.get("previous_date_text")),
                self._text(record.get("previous_value_text")),
                record.get("previous_usage"),
                record.get("yoy_ratio"),
                len(public_payload.get("photos") or []),
                self._text(record.get("title")),
                self._text(record.get("search_text")),
                float(record.get("source_updated_at") or 0),
                self._json(public_payload),
                now,
                now,
            ),
        )
        conn.execute(
            "DELETE FROM water_consumption_images WHERE record_id=?",
            (record_id,),
        )
        for index, photo in enumerate(record.get("photos") or []):
            if not isinstance(photo, dict):
                continue
            image_id = self._text(photo.get("image_id"))
            file_token = self._text(photo.get("file_token"))
            if not image_id or not file_token:
                continue
            conn.execute(
                """
                INSERT OR REPLACE INTO water_consumption_images(
                    image_id, record_id, scope_code, file_token, file_name,
                    mime_type, file_size, sort_order, payload_json,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    image_id,
                    record_id,
                    scope_code,
                    file_token,
                    self._text(photo.get("name") or photo.get("file_name")),
                    self._text(photo.get("mime_type") or photo.get("type")),
                    int(photo.get("size") or photo.get("file_size") or 0),
                    index,
                    self._json(self._water_private_photo(photo)),
                    now,
                    now,
                ),
            )

    def upsert_water_consumption_record(
        self, record: dict[str, Any]
    ) -> dict[str, Any]:
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                self._upsert_water_consumption_record_locked(conn, record, now=now)
                count_row = conn.execute(
                    "SELECT COUNT(*) AS count FROM water_consumption_records"
                ).fetchone()
                meta_row = conn.execute(
                    """
                    SELECT snapshot_version
                    FROM water_consumption_snapshot_meta
                    WHERE source_key='water_consumption'
                    """
                ).fetchone()
                version = int(meta_row["snapshot_version"] or 0) + 1 if meta_row else 1
                conn.execute(
                    """
                    UPDATE water_consumption_snapshot_meta
                    SET status='active', record_count=?, error='',
                        snapshot_version=?, updated_at=?
                    WHERE source_key='water_consumption'
                    """,
                    (int(count_row["count"] or 0) if count_row else 0, version, now),
                )
                conn.commit()
        return {
            "record_id": self._text(record.get("record_id")),
            "snapshot_version": version,
            "updated_at": now,
        }

    def mark_water_consumption_snapshot_failed(self, error: str) -> None:
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT INTO water_consumption_snapshot_meta(
                        source_key, status, error, created_at, updated_at
                    ) VALUES ('water_consumption', 'failed', ?, ?, ?)
                    ON CONFLICT(source_key) DO UPDATE SET
                        status='failed', error=excluded.error,
                        updated_at=excluded.updated_at
                    """,
                    (self._text(error), now, now),
                )
                conn.commit()

    def get_water_consumption_snapshot_meta(self) -> dict[str, Any]:
        if not self.db_path.exists():
            return {
                "exists": False,
                "status": "empty",
                "record_count": 0,
                "snapshot_version": 0,
                "fields": [],
                "options": {},
                "error": "",
                "refreshed_at": 0.0,
                "updated_at": 0.0,
            }
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT * FROM water_consumption_snapshot_meta
                    WHERE source_key='water_consumption'
                    """
                ).fetchone()
        if not row:
            return {
                "exists": False,
                "status": "empty",
                "record_count": 0,
                "snapshot_version": 0,
                "fields": [],
                "options": {},
                "error": "",
                "refreshed_at": 0.0,
                "updated_at": 0.0,
            }
        fields = self._loads(str(row["fields_json"] or ""), [])
        options = self._loads(str(row["options_json"] or ""), {})
        return {
            "exists": int(row["record_count"] or 0) > 0
            or str(row["status"] or "") == "active",
            "status": str(row["status"] or "empty"),
            "record_count": int(row["record_count"] or 0),
            "snapshot_version": int(row["snapshot_version"] or 0),
            "fields": fields if isinstance(fields, list) else [],
            "options": options if isinstance(options, dict) else {},
            "error": str(row["error"] or ""),
            "refreshed_at": float(row["refreshed_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
            "app_token": str(row["app_token"] or ""),
            "table_id": str(row["table_id"] or ""),
        }

    def query_water_consumption_records(
        self,
        *,
        scope: str,
        month: str = "",
        start_date: str = "",
        end_date: str = "",
        meter: str = "",
        frequency: str = "",
        shift: str = "",
        query: str = "",
        incomplete: bool = False,
        latest_only: bool = False,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        scope_code = self._normalize_water_scope_code(scope)
        if not scope_code:
            raise ValueError("水耗查询仅支持 A、B、C、D、E、H 楼。")
        clauses = ["scope_code=?"]
        params: list[Any] = [scope_code]
        if incomplete:
            clauses.append("(meter_value IS NULL OR photo_count=0)")
        normalized_month = self._text(month)
        if normalized_month:
            if not re.fullmatch(r"\d{4}-\d{2}", normalized_month):
                raise ValueError("月份格式必须为 YYYY-MM。")
            clauses.append("statistic_date_key GLOB ?")
            params.append(f"{normalized_month}-*")
        normalized_start = self._text(start_date)
        normalized_end = self._text(end_date)
        for field_name, value in (("开始日期", normalized_start), ("结束日期", normalized_end)):
            if value and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
                raise ValueError(f"{field_name}格式必须为 YYYY-MM-DD。")
        if normalized_start:
            clauses.append("statistic_date_key>=?")
            params.append(normalized_start)
        if normalized_end:
            clauses.append("statistic_date_key<=?")
            params.append(normalized_end)
        if latest_only:
            upper_bound = "AND newer.statistic_date_key<=?" if normalized_end else ""
            clauses.append(f"""
                NOT EXISTS (
                    SELECT 1 FROM water_consumption_records AS newer
                    WHERE newer.scope_code=current.scope_code
                      AND newer.meter=current.meter
                      AND newer.frequency=current.frequency
                      AND newer.shift_name=current.shift_name
                      AND newer.statistic_date_key>current.statistic_date_key
                      {upper_bound}
                )
            """)
            if normalized_end:
                params.append(normalized_end)
        for column, value in (
            ("meter", meter),
            ("frequency", frequency),
            ("shift_name", shift),
        ):
            normalized = self._text(value)
            if normalized:
                clauses.append(f"{column}=?")
                params.append(normalized)
        normalized_query = self._text(query)
        if normalized_query:
            clauses.append("search_text LIKE ?")
            params.append(f"%{normalized_query}%")
        limit = max(1, min(int(limit or 50), 100))
        offset = max(0, int(offset or 0))
        where_sql = " AND ".join(clauses)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                total_row = conn.execute(
                    f"SELECT COUNT(*) AS count FROM water_consumption_records AS current WHERE {where_sql}",
                    tuple(params),
                ).fetchone()
                rows = conn.execute(
                    f"""
                    WITH current_page AS (
                        -- Page first so preceding readings are looked up only for visible rows.
                        SELECT record_id, scope_code, meter, frequency, shift_name,
                               statistic_date_key, statistic_date_ms, payload_json
                        FROM water_consumption_records AS current
                        WHERE {where_sql}
                        ORDER BY statistic_date_ms DESC, record_id DESC
                        LIMIT ? OFFSET ?
                    )
                    SELECT payload_json,
                        (SELECT previous.meter_value
                         -- Seek in reading-time order; the date-key index would sort the meter's history.
                         FROM water_consumption_records AS previous INDEXED BY idx_water_consumption_filters
                         WHERE previous.scope_code=current.scope_code
                           AND previous.meter=current.meter AND current.meter<>''
                           AND previous.frequency=current.frequency AND current.frequency<>''
                           AND previous.shift_name=current.shift_name AND current.shift_name<>''
                           AND previous.statistic_date_key<>''
                           AND previous.statistic_date_key<current.statistic_date_key
                           AND previous.meter_value IS NOT NULL
                         ORDER BY previous.statistic_date_ms DESC,
                                  previous.source_updated_at DESC, previous.record_id DESC
                         LIMIT 1) AS previous_meter_value
                    FROM current_page AS current
                    ORDER BY statistic_date_ms DESC, record_id DESC
                    """,
                    (*params, limit, offset),
                ).fetchall()
        records: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            if isinstance(payload, dict):
                payload["previous_meter_value"] = row["previous_meter_value"]
                records.append(payload)
        total = int(total_row["count"] or 0) if total_row else 0
        return {
            "records": records,
            "total": total,
            "offset": offset,
            "limit": limit,
            "has_more": offset + len(records) < total,
        }

    def find_previous_water_consumption_record(
        self,
        *,
        scope: str,
        meter: str,
        frequency: str,
        shift: str,
        statistic_date: str,
        exclude_record_id: str = "",
    ) -> dict[str, Any] | None:
        """Return the latest earlier record for the same meter cadence."""
        scope_code = self._normalize_water_scope_code(scope)
        meter = self._text(meter)
        frequency = self._text(frequency)
        shift = self._text(shift)
        statistic_date = self._text(statistic_date)
        if not scope_code or not meter or not frequency or not shift:
            return None
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", statistic_date):
            return None
        clauses = [
            "scope_code=?",
            "meter=?",
            "frequency=?",
            "shift_name=?",
            "statistic_date_key<>''",
            "statistic_date_key<?",
            "meter_value IS NOT NULL",
        ]
        params: list[Any] = [
            scope_code,
            meter,
            frequency,
            shift,
            statistic_date,
        ]
        excluded = self._text(exclude_record_id)
        if excluded:
            clauses.append("record_id<>?")
            params.append(excluded)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    f"""
                    SELECT payload_json
                    FROM water_consumption_records INDEXED BY idx_water_consumption_filters
                    WHERE {' AND '.join(clauses)}
                    ORDER BY statistic_date_ms DESC, source_updated_at DESC,
                             record_id DESC
                    LIMIT 1
                    """,
                    tuple(params),
                ).fetchone()
        if not row:
            return None
        payload = self._loads(str(row["payload_json"] or ""), {})
        return payload if isinstance(payload, dict) else None

    def get_water_consumption_record(
        self, record_id: str
    ) -> dict[str, Any] | None:
        record_id = self._text(record_id)
        if not record_id or not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT payload_json
                    FROM water_consumption_records
                    WHERE record_id=?
                    """,
                    (record_id,),
                ).fetchone()
        if not row:
            return None
        payload = self._loads(str(row["payload_json"] or ""), {})
        return payload if isinstance(payload, dict) else None

    def water_consumption_summary(
        self, *, scopes: list[str] | tuple[str, ...], month: str = ""
    ) -> dict[str, Any]:
        scope_codes = list(
            dict.fromkeys(
                self._normalize_water_scope_code(item)
                for item in (scopes or [])
                if self._normalize_water_scope_code(item)
            )
        )
        if not scope_codes:
            return {"scopes": {}, "aggregate": {}}
        clauses = [
            f"scope_code IN ({','.join('?' for _ in scope_codes)})"
        ]
        params: list[Any] = list(scope_codes)
        normalized_month = self._text(month)
        if normalized_month:
            clauses.append("statistic_date_key LIKE ?")
            params.append(f"{normalized_month}-%")
        where_sql = " AND ".join(clauses)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    f"""
                    SELECT scope_code,
                           COUNT(*) AS record_count,
                           COALESCE(SUM(computed_usage), 0) AS total_usage,
                           SUM(CASE WHEN photo_count > 0 THEN 1 ELSE 0 END) AS photo_records,
                           MAX(statistic_date_ms) AS latest_date_ms
                    FROM water_consumption_records
                    WHERE {where_sql}
                    GROUP BY scope_code
                    """,
                    tuple(params),
                ).fetchall()
        by_scope: dict[str, dict[str, Any]] = {
            code: {
                "record_count": 0,
                "total_usage": 0.0,
                "photo_records": 0,
                "latest_date_ms": 0,
            }
            for code in scope_codes
        }
        for row in rows:
            code = str(row["scope_code"] or "")
            by_scope[code] = {
                "record_count": int(row["record_count"] or 0),
                "total_usage": float(row["total_usage"] or 0),
                "photo_records": int(row["photo_records"] or 0),
                "latest_date_ms": int(row["latest_date_ms"] or 0),
            }
        aggregate = {
            "record_count": sum(item["record_count"] for item in by_scope.values()),
            "total_usage": sum(item["total_usage"] for item in by_scope.values()),
            "photo_records": sum(item["photo_records"] for item in by_scope.values()),
            "latest_date_ms": max(
                [item["latest_date_ms"] for item in by_scope.values()] or [0]
            ),
        }
        return {"scopes": by_scope, "aggregate": aggregate}

    def water_consumption_filter_values(self, *, scope: str) -> dict[str, list[str]]:
        scope_code = self._normalize_water_scope_code(scope)
        if not scope_code or not self.db_path.exists():
            return {"meters": [], "frequencies": [], "shifts": []}
        columns = {
            "meters": "meter",
            "frequencies": "frequency",
            "shifts": "shift_name",
        }
        result: dict[str, list[str]] = {}
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                for key, column in columns.items():
                    rows = conn.execute(
                        f"""
                        SELECT {column} AS value, COUNT(*) AS count
                        FROM water_consumption_records
                        WHERE scope_code=? AND TRIM({column})<>''
                        GROUP BY {column}
                        ORDER BY count DESC, value ASC
                        """,
                        (scope_code,),
                    ).fetchall()
                    result[key] = [
                        str(row["value"] or "").strip()
                        for row in rows
                        if str(row["value"] or "").strip()
                    ]
        return result

    def get_water_consumption_image(
        self, image_id: str
    ) -> dict[str, Any] | None:
        image_id = self._text(image_id)
        if not image_id or not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT *
                    FROM water_consumption_images
                    WHERE image_id=?
                    """,
                    (image_id,),
                ).fetchone()
        if not row:
            return None
        payload = self._loads(str(row["payload_json"] or ""), {})
        private_payload = payload if isinstance(payload, dict) else {}
        return {
            "image_id": str(row["image_id"] or ""),
            "record_id": str(row["record_id"] or ""),
            "scope_code": str(row["scope_code"] or ""),
            "file_token": str(row["file_token"] or ""),
            "file_name": str(row["file_name"] or ""),
            "mime_type": str(row["mime_type"] or ""),
            "size": int(row["file_size"] or 0),
            "sort_order": int(row["sort_order"] or 0),
            "download_url": str(private_payload.get("download_url") or ""),
            "tmp_url": str(private_payload.get("tmp_url") or ""),
        }

    def begin_water_consumption_operation(
        self,
        *,
        operation_id: str,
        operation_type: str,
        request_hash: str,
        scope_code: str = "",
        target_record_id: str = "",
        actor_open_id: str = "",
        changed_fields: list[str] | tuple[str, ...] | None = None,
        stale_after_seconds: int = 5 * 60,
    ) -> dict[str, Any]:
        operation_id = self._text(operation_id)
        operation_type = self._text(operation_type)
        request_hash = self._text(request_hash)
        if not operation_id or not operation_type or not request_hash:
            raise ValueError("水耗操作缺少 operation_id、operation_type 或 request_hash。")
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    """
                    SELECT * FROM water_consumption_operations
                    WHERE operation_id=?
                    """,
                    (operation_id,),
                ).fetchone()
                if row:
                    if (
                        str(row["operation_type"] or "") != operation_type
                        or str(row["request_hash"] or "") != request_hash
                    ):
                        raise ValueError("operation_id 已被其他水耗操作使用。")
                    status = str(row["status"] or "")
                    result = self._loads(str(row["result_json"] or ""), {})
                    if status == "success":
                        conn.commit()
                        return {
                            "state": "replay",
                            "result": result if isinstance(result, dict) else {},
                        }
                    if status == "remote_written":
                        conn.commit()
                        return {
                            "state": "replay",
                            "result": result if isinstance(result, dict) else {},
                        }
                    if (
                        status == "processing"
                        and now - float(row["updated_at"] or 0)
                        < max(30, int(stale_after_seconds or 300))
                    ):
                        conn.commit()
                        return {"state": "processing", "result": {}}
                    conn.execute(
                        """
                        UPDATE water_consumption_operations
                        SET status='processing', result_json='{}', error='',
                            scope_code=?, target_record_id=?, actor_open_id=?,
                            changed_fields_json=?,
                            updated_at=?
                        WHERE operation_id=?
                        """,
                        (
                            self._normalize_water_scope_code(scope_code),
                            self._text(target_record_id),
                            self._text(actor_open_id),
                            self._json(list(changed_fields or [])),
                            now,
                            operation_id,
                        ),
                    )
                else:
                    conn.execute(
                        """
                        INSERT INTO water_consumption_operations(
                            operation_id, operation_type, request_hash,
                            scope_code, target_record_id, actor_open_id,
                            changed_fields_json, status,
                            result_json, error, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, 'processing', '{}', '', ?, ?)
                        """,
                        (
                            operation_id,
                            operation_type,
                            request_hash,
                            self._normalize_water_scope_code(scope_code),
                            self._text(target_record_id),
                            self._text(actor_open_id),
                            self._json(list(changed_fields or [])),
                            now,
                            now,
                        ),
                    )
                conn.commit()
        return {"state": "started", "result": {}}

    def checkpoint_water_consumption_operation(
        self,
        operation_id: str,
        *,
        result: dict[str, Any],
    ) -> None:
        operation_id = self._text(operation_id)
        if not operation_id:
            return
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    UPDATE water_consumption_operations
                    SET status='remote_written', result_json=?, error='',
                        updated_at=?
                    WHERE operation_id=?
                    """,
                    (
                        self._json(result if isinstance(result, dict) else {}),
                        now,
                        operation_id,
                    ),
                )
                conn.commit()

    def finish_water_consumption_operation(
        self,
        operation_id: str,
        *,
        success: bool,
        result: dict[str, Any] | None = None,
        error: str = "",
    ) -> None:
        operation_id = self._text(operation_id)
        if not operation_id:
            return
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    UPDATE water_consumption_operations
                    SET status=?, result_json=?, error=?, updated_at=?
                    WHERE operation_id=?
                    """,
                    (
                        "success" if success else "failed",
                        self._json(result if isinstance(result, dict) else {}),
                        self._text(error),
                        time.time(),
                        operation_id,
                    ),
                )
                conn.commit()

    def begin_water_consumption_record_edit(
        self,
        *,
        operation_id: str,
        record_id: str,
        actor_open_id: str,
        old_meter_value: float | None,
        new_meter_value: float | None,
        change_ratio: float | None,
        edit_limit: int,
        stale_after_seconds: int = 10 * 60,
    ) -> dict[str, Any]:
        operation_id = self._text(operation_id)
        record_id = self._text(record_id)
        actor_open_id = self._text(actor_open_id)
        edit_limit = max(1, int(edit_limit or 1))
        if not operation_id or not record_id:
            raise ValueError("水耗修改计数缺少 operation_id 或 record_id。")
        now = time.time()
        stale_before = now - max(60, int(stale_after_seconds or 600))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    UPDATE water_consumption_record_edits
                    SET status='failed', updated_at=?
                    WHERE status='processing' AND updated_at<?
                    """,
                    (now, stale_before),
                )
                existing = conn.execute(
                    """
                    SELECT record_id, actor_open_id, status
                    FROM water_consumption_record_edits
                    WHERE operation_id=?
                    """,
                    (operation_id,),
                ).fetchone()
                if existing:
                    if (
                        str(existing["record_id"] or "") != record_id
                        or str(existing["actor_open_id"] or "") != actor_open_id
                    ):
                        conn.rollback()
                        raise ValueError("operation_id 已被其他水耗修改使用。")
                    status = str(existing["status"] or "")
                    if status == "completed":
                        completed = int(
                            conn.execute(
                                """
                                SELECT COUNT(*) AS count
                                FROM water_consumption_record_edits
                                WHERE record_id=? AND status='completed'
                                """,
                                (record_id,),
                            ).fetchone()["count"]
                            or 0
                        )
                        conn.commit()
                        return {
                            "allowed": True,
                            "state": "replay",
                            "edit_count": completed,
                            "remaining_edits": max(0, edit_limit - completed),
                        }
                    if status == "processing":
                        conn.commit()
                        return {
                            "allowed": False,
                            "state": "processing",
                            "error": "该水耗记录正在保存，请勿重复提交。",
                        }

                usage = conn.execute(
                    """
                    SELECT
                        SUM(CASE WHEN status='completed' THEN 1 ELSE 0 END) AS completed,
                        SUM(CASE WHEN status='processing' THEN 1 ELSE 0 END) AS processing
                    FROM water_consumption_record_edits
                    WHERE record_id=?
                    """,
                    (record_id,),
                ).fetchone()
                completed = int(usage["completed"] or 0) if usage else 0
                processing = int(usage["processing"] or 0) if usage else 0
                if completed + processing >= edit_limit:
                    conn.commit()
                    return {
                        "allowed": False,
                        "state": "limit_reached",
                        "edit_count": completed,
                        "remaining_edits": 0,
                        "error": (
                            f"普通用户对同一条水耗记录最多修改 {edit_limit} 次，"
                            "当前次数已用完；请联系管理员处理。"
                        ),
                    }

                values = (
                    record_id,
                    actor_open_id,
                    old_meter_value,
                    new_meter_value,
                    change_ratio,
                    now,
                    now,
                    operation_id,
                )
                if existing:
                    conn.execute(
                        """
                        UPDATE water_consumption_record_edits
                        SET record_id=?, actor_open_id=?, status='processing',
                            old_meter_value=?, new_meter_value=?, change_ratio=?,
                            created_at=?, updated_at=?
                        WHERE operation_id=?
                        """,
                        values,
                    )
                else:
                    conn.execute(
                        """
                        INSERT INTO water_consumption_record_edits(
                            record_id, actor_open_id, status,
                            old_meter_value, new_meter_value, change_ratio,
                            created_at, updated_at, operation_id
                        ) VALUES (?, ?, 'processing', ?, ?, ?, ?, ?, ?)
                        """,
                        values,
                    )
                conn.commit()
        return {
            "allowed": True,
            "state": "started",
            "edit_count": completed,
            "remaining_edits": max(0, edit_limit - completed - 1),
        }

    def finish_water_consumption_record_edit(
        self,
        operation_id: str,
        *,
        success: bool,
    ) -> dict[str, int]:
        operation_id = self._text(operation_id)
        if not operation_id:
            return {"edit_count": 0}
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    """
                    SELECT record_id
                    FROM water_consumption_record_edits
                    WHERE operation_id=?
                    """,
                    (operation_id,),
                ).fetchone()
                if not row:
                    conn.commit()
                    return {"edit_count": 0}
                record_id = str(row["record_id"] or "")
                conn.execute(
                    """
                    UPDATE water_consumption_record_edits
                    SET status=?, updated_at=?
                    WHERE operation_id=?
                    """,
                    ("completed" if success else "failed", now, operation_id),
                )
                count_row = conn.execute(
                    """
                    SELECT COUNT(*) AS count
                    FROM water_consumption_record_edits
                    WHERE record_id=? AND status='completed'
                    """,
                    (record_id,),
                ).fetchone()
                conn.commit()
        return {"edit_count": int(count_row["count"] or 0) if count_row else 0}

    def water_consumption_record_edit_policy(
        self,
        record_id: str,
        *,
        edit_limit: int,
    ) -> dict[str, int | bool]:
        record_id = self._text(record_id)
        edit_limit = max(1, int(edit_limit or 1))
        if not record_id or not self.db_path.exists():
            return {
                "edit_count": 0,
                "edit_limit": edit_limit,
                "remaining_edits": edit_limit,
                "can_edit": True,
            }
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT COUNT(*) AS count
                    FROM water_consumption_record_edits
                    WHERE record_id=? AND status='completed'
                    """,
                    (record_id,),
                ).fetchone()
        edit_count = int(row["count"] or 0) if row else 0
        remaining = max(0, edit_limit - edit_count)
        return {
            "edit_count": edit_count,
            "edit_limit": edit_limit,
            "remaining_edits": remaining,
            "can_edit": remaining > 0,
        }

    def query_repair_snapshot_page(
        self,
        source_key: str,
        *,
        scope: str = "ALL",
        query: str = "",
        included_statuses: list[str] | tuple[str, ...] | None = None,
        excluded_statuses: list[str] | tuple[str, ...] | None = None,
        limit: int = 200,
        offset: int = 0,
        focus_record_id: str = "",
    ) -> dict[str, Any]:
        """Filter and page a repair snapshot before decoding record payloads."""
        source_key = self._normalize_repair_snapshot_source_key(source_key)
        if not self.db_path.exists():
            return {
                "records": [],
                "total": 0,
                "returned": 0,
                "offset": 0,
                "has_more": False,
            }

        normalized_scope = self._text(scope).upper() or "ALL"
        clauses = ["source_key = ?"]
        params: list[Any] = [source_key]
        if normalized_scope == "CAMPUS":
            clauses.append(
                """
                (
                    SELECT COUNT(DISTINCT UPPER(CAST(value AS TEXT)))
                    FROM json_each(repair_snapshot_records.scope_codes_json)
                    WHERE UPPER(CAST(value AS TEXT))
                          IN ('110', 'A', 'B', 'C', 'D', 'E', 'H')
                ) >= 2
                """
            )
        elif normalized_scope != "ALL":
            clauses.append(
                """
                EXISTS (
                    SELECT 1
                    FROM json_each(repair_snapshot_records.scope_codes_json)
                    WHERE UPPER(CAST(value AS TEXT)) = ?
                )
                """
            )
            params.append(normalized_scope)

        if source_key == "repair_cmdb" and normalized_scope != "ALL":
            # Unassigned CMDB devices are shared candidates, regardless of their title-derived index.
            clauses[-1] = "(" + clauses[-1] + " OR TRIM(COALESCE(json_extract(payload_json, '$.display_fields.楼栋'), '')) = '')"

        normalized_included_statuses = list(
            dict.fromkeys(
                re.sub(r"\s+", "", self._text(value))
                for value in (included_statuses or [])
                if self._text(value)
            )
        )
        if normalized_included_statuses:
            placeholders = ",".join("?" for _ in normalized_included_statuses)
            clauses.append(
                "REPLACE(REPLACE(REPLACE(TRIM(status), ' ', ''), "
                f"CHAR(9), ''), CHAR(10), '') IN ({placeholders})"
            )
            params.extend(normalized_included_statuses)

        normalized_excluded_statuses = list(
            dict.fromkeys(
                re.sub(r"\s+", "", self._text(value))
                for value in (excluded_statuses or [])
                if self._text(value)
            )
        )
        if normalized_excluded_statuses:
            placeholders = ",".join("?" for _ in normalized_excluded_statuses)
            clauses.append(
                "REPLACE(REPLACE(REPLACE(TRIM(status), ' ', ''), "
                f"CHAR(9), ''), CHAR(10), '') NOT IN ({placeholders})"
            )
            params.extend(normalized_excluded_statuses)

        query_text = self._text(query).casefold()
        if query_text:
            escaped_query = (
                query_text.replace("\\", "\\\\")
                .replace("%", "\\%")
                .replace("_", "\\_")
            )
            like_value = f"%{escaped_query}%"
            clauses.append(
                """
                (
                    LOWER(record_id) LIKE ? ESCAPE '\\'
                    OR LOWER(title) LIKE ? ESCAPE '\\'
                    OR LOWER(search_text) LIKE ? ESCAPE '\\'
                )
                """
            )
            params.extend([like_value, like_value, like_value])

        max_limit = max(1, min(int(limit or 200), 500))
        page_offset = max(0, int(offset or 0))
        where_sql = " AND ".join(clauses)
        order_sql = """
            sort_time DESC,
            CASE
                WHEN json_type(payload_json, '$.last_modified_time')
                     IN ('integer', 'real')
                THEN CAST(json_extract(payload_json, '$.last_modified_time') AS REAL)
                WHEN json_type(payload_json, '$.created_time')
                     IN ('integer', 'real')
                THEN CAST(json_extract(payload_json, '$.created_time') AS REAL)
                ELSE 0
            END DESC,
            COALESCE(
                CAST(json_extract(payload_json, '$.last_modified_time') AS TEXT),
                CAST(json_extract(payload_json, '$.created_time') AS TEXT),
                ''
            ) DESC,
            record_id ASC
        """

        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                total_row = conn.execute(
                    f"""
                    SELECT COUNT(*) AS c
                    FROM repair_snapshot_records
                    WHERE {where_sql}
                    """,
                    tuple(params),
                ).fetchone()
                total = int(total_row["c"] or 0) if total_row else 0

                focus_id = self._text(focus_record_id)
                if focus_id:
                    focus_row = conn.execute(
                        f"""
                        WITH ranked AS (
                            SELECT
                                record_id,
                                ROW_NUMBER() OVER (ORDER BY {order_sql}) - 1
                                    AS row_index
                            FROM repair_snapshot_records
                            WHERE {where_sql}
                        )
                        SELECT row_index
                        FROM ranked
                        WHERE record_id = ?
                        LIMIT 1
                        """,
                        (*params, focus_id),
                    ).fetchone()
                    if focus_row is not None:
                        focus_index = int(focus_row["row_index"] or 0)
                        page_offset = (focus_index // max_limit) * max_limit

                rows = conn.execute(
                    f"""
                    SELECT payload_json
                    FROM repair_snapshot_records
                    WHERE {where_sql}
                    ORDER BY {order_sql}
                    LIMIT ? OFFSET ?
                    """,
                    (*params, max_limit, page_offset),
                ).fetchall()

        records: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            if isinstance(payload, dict):
                records.append(payload)
        return {
            "records": records,
            "total": total,
            "returned": len(records),
            "offset": page_offset,
            "has_more": page_offset + len(records) < total,
        }

    def replace_repair_project_status_index(
        self,
        rows: list[dict[str, Any]],
        *,
        source_signature: str,
    ) -> dict[str, Any]:
        now = time.time()
        normalized: list[tuple[Any, ...]] = []
        seen: set[str] = set()
        for item in rows or []:
            if not isinstance(item, dict):
                continue
            record_id = self._text(item.get("record_id"))
            if not record_id or record_id in seen:
                continue
            seen.add(record_id)
            state = self._text(item.get("state")).lower()
            if state not in {"active", "completed"}:
                state = "active"
            normalized.append(
                (
                    record_id,
                    state,
                    self._text(item.get("workflow")),
                    max(0, int(item.get("followup_count") or 0)),
                    max(0, min(100, int(item.get("progress_percent") or 0))),
                    self._text(item.get("latest_followup_time")),
                    float(item.get("latest_followup_sort_time") or 0),
                    float(item.get("completed_at") or 0),
                    1 if item.get("state_verified", True) else 0,
                    now,
                )
            )
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                conn.execute("DELETE FROM repair_project_status_index")
                if normalized:
                    conn.executemany(
                        """
                        INSERT INTO repair_project_status_index(
                            record_id, state, workflow, followup_count,
                            progress_percent, latest_followup_time,
                            latest_followup_sort_time, completed_at,
                            state_verified, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        normalized,
                    )
                conn.execute(
                    """
                    INSERT INTO meta(key, value)
                    VALUES ('repair_project_status_index_signature', ?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    """,
                    (self._text(source_signature),),
                )
                conn.execute(
                    """
                    INSERT INTO meta(key, value)
                    VALUES ('repair_project_status_index_updated_at', ?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    """,
                    (str(now),),
                )
                conn.commit()
        return {
            "record_count": len(normalized),
            "source_signature": self._text(source_signature),
            "updated_at": now,
        }

    def upsert_repair_project_status_index(
        self,
        item: dict[str, Any],
        *,
        source_signature: str,
    ) -> bool:
        record_id = self._text((item or {}).get("record_id"))
        if not record_id:
            return False
        state = self._text((item or {}).get("state")).lower()
        if state not in {"active", "completed"}:
            state = "active"
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO repair_project_status_index(
                        record_id, state, workflow, followup_count,
                        progress_percent, latest_followup_time,
                        latest_followup_sort_time, completed_at,
                        state_verified, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(record_id) DO UPDATE SET
                        state=excluded.state,
                        workflow=excluded.workflow,
                        followup_count=excluded.followup_count,
                        progress_percent=excluded.progress_percent,
                        latest_followup_time=excluded.latest_followup_time,
                        latest_followup_sort_time=excluded.latest_followup_sort_time,
                        completed_at=excluded.completed_at,
                        state_verified=excluded.state_verified,
                        updated_at=excluded.updated_at
                    """,
                    (
                        record_id,
                        state,
                        self._text((item or {}).get("workflow")),
                        max(0, int((item or {}).get("followup_count") or 0)),
                        max(
                            0,
                            min(100, int((item or {}).get("progress_percent") or 0)),
                        ),
                        self._text((item or {}).get("latest_followup_time")),
                        float(
                            (item or {}).get("latest_followup_sort_time") or 0
                        ),
                        float((item or {}).get("completed_at") or 0),
                        1 if (item or {}).get("state_verified", True) else 0,
                        now,
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO meta(key, value)
                    VALUES ('repair_project_status_index_signature', ?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    """,
                    (self._text(source_signature),),
                )
                conn.execute(
                    """
                    INSERT INTO meta(key, value)
                    VALUES ('repair_project_status_index_updated_at', ?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    """,
                    (str(now),),
                )
                conn.commit()
        return True

    def delete_repair_project_status_index(
        self,
        record_id: str,
        *,
        source_signature: str = "",
    ) -> bool:
        record_id = self._text(record_id)
        if not record_id:
            return False
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                cursor = conn.execute(
                    "DELETE FROM repair_project_status_index WHERE record_id=?",
                    (record_id,),
                )
                if source_signature:
                    conn.execute(
                        """
                        INSERT INTO meta(key, value)
                        VALUES ('repair_project_status_index_signature', ?)
                        ON CONFLICT(key) DO UPDATE SET value=excluded.value
                        """,
                        (self._text(source_signature),),
                    )
                conn.execute(
                    """
                    INSERT INTO meta(key, value)
                    VALUES ('repair_project_status_index_updated_at', ?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    """,
                    (str(now),),
                )
                conn.commit()
                return int(cursor.rowcount or 0) > 0

    def repair_project_status_index_meta(self) -> dict[str, Any]:
        if not self.db_path.exists():
            return {"record_count": 0, "source_signature": "", "updated_at": 0.0}
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                count_row = conn.execute(
                    "SELECT COUNT(*) AS c FROM repair_project_status_index"
                ).fetchone()
                meta_rows = conn.execute(
                    """
                    SELECT key, value FROM meta
                    WHERE key IN (
                        'repair_project_status_index_signature',
                        'repair_project_status_index_updated_at'
                    )
                    """
                ).fetchall()
        values = {
            str(row["key"] or ""): str(row["value"] or "") for row in meta_rows
        }
        try:
            updated_at = float(
                values.get("repair_project_status_index_updated_at") or 0
            )
        except (TypeError, ValueError):
            updated_at = 0.0
        return {
            "record_count": int(count_row["c"] or 0) if count_row else 0,
            "source_signature": values.get(
                "repair_project_status_index_signature", ""
            ),
            "updated_at": updated_at,
        }

    def query_repair_project_status_page(
        self,
        project_source_key: str,
        *,
        scope: str = "ALL",
        query: str = "",
        state: str = "active",
        period: str = "all",
        limit: int = 200,
        offset: int = 0,
        focus_record_id: str = "",
        professions: tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        project_source_key = self._normalize_repair_snapshot_source_key(
            project_source_key
        )
        normalized_state = self._text(state).lower()
        if normalized_state not in {"all", "active", "completed", "in_progress"}:
            normalized_state = "active"
        normalized_period = self._text(period).lower()
        if normalized_period not in {"today", "week", "month", "all"}:
            normalized_period = "all"
        if not self.db_path.exists():
            return {
                "records": [],
                "total": 0,
                "returned": 0,
                "offset": 0,
                "has_more": False,
            }
        normalized_scope = self._text(scope).upper() or "ALL"
        clauses = ["p.source_key = ?"]
        if professions is not None:
            clauses.append('repair_profession_visible(p.payload_json)')
        params: list[Any] = [project_source_key]
        if normalized_state == "in_progress":
            clauses.append("i.state = ? AND i.workflow = ?")
            params.extend(("active", "维修中"))
        elif normalized_state != "all":
            clauses.append("i.state = ?")
            params.append(normalized_state)
        if normalized_state == "completed" and normalized_period != "all":
            now = time.localtime()
            today_start = time.mktime(
                (
                    now.tm_year,
                    now.tm_mon,
                    now.tm_mday,
                    0,
                    0,
                    0,
                    now.tm_wday,
                    now.tm_yday,
                    now.tm_isdst,
                )
            )
            if normalized_period == "today":
                cutoff = today_start
            elif normalized_period == "week":
                cutoff = today_start - max(0, int(now.tm_wday)) * 86400
            else:
                cutoff = time.mktime(
                    (
                        now.tm_year,
                        now.tm_mon,
                        1,
                        0,
                        0,
                        0,
                        0,
                        0,
                        now.tm_isdst,
                    )
                )
            clauses.append("i.completed_at >= ?")
            params.append(float(cutoff))
            clauses.append("i.completed_at <= ?")
            params.append(float(time.time()))
        if normalized_scope == "CAMPUS":
            clauses.append(
                """
                (
                    SELECT COUNT(DISTINCT UPPER(CAST(value AS TEXT)))
                    FROM json_each(p.scope_codes_json)
                    WHERE UPPER(CAST(value AS TEXT))
                          IN ('110', 'A', 'B', 'C', 'D', 'E', 'H')
                ) >= 2
                """
            )
        elif normalized_scope != "ALL":
            clauses.append(
                """
                EXISTS (
                    SELECT 1
                    FROM json_each(p.scope_codes_json)
                    WHERE UPPER(CAST(value AS TEXT)) = ?
                )
                """
            )
            params.append(normalized_scope)
        query_text = self._text(query).casefold()
        if query_text:
            escaped_query = (
                query_text.replace("\\", "\\\\")
                .replace("%", "\\%")
                .replace("_", "\\_")
            )
            like_value = f"%{escaped_query}%"
            clauses.append(
                """
                (
                    LOWER(p.record_id) LIKE ? ESCAPE '\\'
                    OR LOWER(p.title) LIKE ? ESCAPE '\\'
                    OR LOWER(p.search_text) LIKE ? ESCAPE '\\'
                )
                """
            )
            params.extend([like_value, like_value, like_value])
        max_limit = max(1, min(int(limit or 200), 500))
        page_offset = max(0, int(offset or 0))
        where_sql = " AND ".join(clauses)
        workflow_order_sql = """
            CASE
                WHEN i.workflow = '未开始' THEN 0
                WHEN i.workflow = '维修中' THEN 1
                WHEN i.workflow = '维修完成' THEN 2
                WHEN i.state = 'active' THEN 1
                WHEN i.state = 'completed' THEN 2
                ELSE 3
            END
        """
        if normalized_state == "completed":
            order_sql = """
                i.completed_at DESC,
                p.sort_time DESC,
                p.record_id ASC
            """
        elif normalized_state == "all":
            order_sql = f"""
                {workflow_order_sql} ASC,
                CASE
                    WHEN i.workflow = '维修完成' AND i.completed_at > 0
                    THEN i.completed_at
                    WHEN i.latest_followup_sort_time > 0
                    THEN i.latest_followup_sort_time
                    ELSE p.sort_time
                END DESC,
                p.sort_time DESC,
                p.record_id ASC
            """
        else:
            order_sql = f"""
                {workflow_order_sql} ASC,
                CASE
                    WHEN i.latest_followup_sort_time > 0
                    THEN i.latest_followup_sort_time
                    ELSE p.sort_time
                END DESC,
                p.sort_time DESC,
                p.record_id ASC
            """
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                if professions is not None:
                    from .module_access import professional_record_visible

                    conn.create_function('repair_profession_visible', 1,
                                         lambda payload: professional_record_visible(professions, self._loads(payload, {})),
                                         deterministic=True)
                total_row = conn.execute(
                    f"""
                    SELECT COUNT(*) AS c
                    FROM repair_snapshot_records AS p
                    JOIN repair_project_status_index AS i
                      ON i.record_id = p.record_id
                    WHERE {where_sql}
                    """,
                    tuple(params),
                ).fetchone()
                total = int(total_row["c"] or 0) if total_row else 0
                focus_id = self._text(focus_record_id)
                if focus_id:
                    focus_row = conn.execute(
                        f"""
                        WITH ranked AS (
                            SELECT
                                p.record_id,
                                ROW_NUMBER() OVER (ORDER BY {order_sql}) - 1
                                    AS row_index
                            FROM repair_snapshot_records AS p
                            JOIN repair_project_status_index AS i
                              ON i.record_id = p.record_id
                            WHERE {where_sql}
                        )
                        SELECT row_index FROM ranked
                        WHERE record_id = ?
                        LIMIT 1
                        """,
                        (*params, focus_id),
                    ).fetchone()
                    if focus_row is not None:
                        focus_index = int(focus_row["row_index"] or 0)
                        page_offset = (focus_index // max_limit) * max_limit
                rows = conn.execute(
                    f"""
                    SELECT
                        p.payload_json,
                        i.workflow,
                        i.followup_count,
                        i.progress_percent,
                        i.latest_followup_time,
                        i.completed_at,
                        i.state_verified
                    FROM repair_snapshot_records AS p
                    JOIN repair_project_status_index AS i
                      ON i.record_id = p.record_id
                    WHERE {where_sql}
                    ORDER BY {order_sql}
                    LIMIT ? OFFSET ?
                    """,
                    (*params, max_limit, page_offset),
                ).fetchall()
        records: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            if not isinstance(payload, dict):
                continue
            payload = dict(payload)
            payload["_repair_status_index"] = {
                "workflow": str(row["workflow"] or ""),
                "followup_count": int(row["followup_count"] or 0),
                "progress_percent": int(row["progress_percent"] or 0),
                "latest_followup_time": str(row["latest_followup_time"] or ""),
                "completed_at": float(row["completed_at"] or 0),
                "state_verified": bool(row["state_verified"]),
            }
            records.append(payload)
        return {
            "records": records,
            "total": total,
            "returned": len(records),
            "offset": page_offset,
            "has_more": page_offset + len(records) < total,
        }

    def repair_snapshot_parent_counts(
        self,
        source_key: str,
        parent_record_ids: list[str] | tuple[str, ...],
    ) -> dict[str, int]:
        source_key = self._normalize_repair_snapshot_source_key(source_key)
        normalized_ids = list(
            dict.fromkeys(
                self._text(value)
                for value in parent_record_ids
                if self._text(value)
            )
        )
        if not normalized_ids or not self.db_path.exists():
            return {}
        counts: dict[str, int] = {}
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                for start in range(0, len(normalized_ids), 500):
                    batch = normalized_ids[start : start + 500]
                    placeholders = ",".join("?" for _ in batch)
                    rows = conn.execute(
                        f"""
                        SELECT parent_record_id, COUNT(*) AS c
                        FROM repair_snapshot_records
                        WHERE source_key = ?
                          AND parent_record_id IN ({placeholders})
                        GROUP BY parent_record_id
                        """,
                        (source_key, *batch),
                    ).fetchall()
                    for row in rows:
                        parent_id = self._text(row["parent_record_id"])
                        if parent_id:
                            counts[parent_id] = int(row["c"] or 0)
        return counts

    def repair_snapshot_records_by_parents(
        self,
        source_key: str,
        parent_record_ids: list[str] | tuple[str, ...],
    ) -> dict[str, list[dict[str, Any]]]:
        """Return only follow-up rows linked to the requested parent records."""
        source_key = self._normalize_repair_snapshot_source_key(source_key)
        normalized_ids = list(
            dict.fromkeys(
                self._text(value)
                for value in parent_record_ids
                if self._text(value)
            )
        )
        if not normalized_ids or not self.db_path.exists():
            return {}
        grouped: dict[str, list[dict[str, Any]]] = {
            parent_id: [] for parent_id in normalized_ids
        }
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                for start in range(0, len(normalized_ids), 500):
                    batch = normalized_ids[start : start + 500]
                    placeholders = ",".join("?" for _ in batch)
                    rows = conn.execute(
                        f"""
                        SELECT parent_record_id, payload_json
                        FROM repair_snapshot_records
                        WHERE source_key = ?
                          AND parent_record_id IN ({placeholders})
                        ORDER BY parent_record_id, sort_time DESC, record_id ASC
                        """,
                        (source_key, *batch),
                    ).fetchall()
                    for row in rows:
                        parent_id = self._text(row["parent_record_id"])
                        payload = self._loads(str(row["payload_json"] or ""), {})
                        if parent_id and isinstance(payload, dict):
                            grouped.setdefault(parent_id, []).append(payload)
        return grouped

    def upsert_repair_snapshot_record(
        self,
        source_key: str,
        record_id: str,
        payload: dict[str, Any],
        *,
        parent_record_id: str = "",
        scope_codes: list[str] | None = None,
        title: str = "",
        status: str = "",
        search_text: str = "",
        sort_time: float = 0,
        source_updated_at: float = 0,
    ) -> None:
        source_key = self._normalize_repair_snapshot_source_key(source_key)
        record_id = self._text(record_id)
        if not record_id or not isinstance(payload, dict):
            return
        now = time.time()
        normalized_scopes = [
            self._text(value) for value in (scope_codes or []) if self._text(value)
        ]
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                if conn.execute("SELECT 1 FROM json_documents WHERE namespace=? AND key=?",
                        ("repair_snapshot_deleted:" + source_key, record_id)).fetchone():
                    return
                conn.execute(
                    """
                    INSERT INTO repair_snapshot_records(
                        source_key, record_id, parent_record_id,
                        scope_codes_json, title, status, search_text,
                        sort_time, payload_json, source_updated_at,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(source_key, record_id) DO UPDATE SET
                        parent_record_id=excluded.parent_record_id,
                        scope_codes_json=excluded.scope_codes_json,
                        title=excluded.title,
                        status=excluded.status,
                        search_text=excluded.search_text,
                        sort_time=excluded.sort_time,
                        payload_json=excluded.payload_json,
                        source_updated_at=excluded.source_updated_at,
                        updated_at=excluded.updated_at
                    """,
                    (
                        source_key,
                        record_id,
                        self._text(parent_record_id),
                        self._json(normalized_scopes),
                        self._text(title),
                        self._text(status),
                        self._text(search_text),
                        float(sort_time or 0),
                        self._json(payload),
                        float(source_updated_at or 0),
                        now,
                        now,
                    ),
                )
                count_row = conn.execute(
                    "SELECT count(*) AS c FROM repair_snapshot_records WHERE source_key=?",
                    (source_key,),
                ).fetchone()
                count = int(count_row["c"] or 0) if count_row else 0
                conn.execute(
                    """
                    INSERT INTO repair_snapshot_sources(
                        source_key, status, record_count, created_at, updated_at
                    ) VALUES (?, 'partial', ?, ?, ?)
                    ON CONFLICT(source_key) DO UPDATE SET
                        record_count=excluded.record_count,
                        updated_at=excluded.updated_at
                    """,
                    (source_key, count, now, now),
                )
                conn.commit()

    def repair_deleted_record_ids(self, source_key: str) -> set[str]:
        source_key = self._normalize_repair_snapshot_source_key(source_key)
        if not self.db_path.exists():
            return set()
        with self._lock, self._operation_connection() as conn:
            self._ensure_schema_locked(conn)
            return {row[0] for row in conn.execute("SELECT key FROM json_documents WHERE namespace=?",
                ("repair_snapshot_deleted:" + source_key,))}

    def delete_repair_snapshot_record(self, source_key: str, record_id: str, *, confirmed_deleted: bool = False) -> bool:
        source_key = self._normalize_repair_snapshot_source_key(source_key)
        record_id = self._text(record_id)
        if not record_id:
            return False
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                if confirmed_deleted:
                    # Commit the remote deletion receipt with cache removal, before any stale refresh can return.
                    conn.execute("INSERT OR REPLACE INTO json_documents(namespace,key,payload_json,updated_at) VALUES (?,?,?,?)",
                        ("repair_snapshot_deleted:" + source_key, record_id, self._json({"deleted": True}), now))
                cursor = conn.execute(
                    "DELETE FROM repair_snapshot_records WHERE source_key=? AND record_id=?",
                    (source_key, record_id),
                )
                count_row = conn.execute(
                    "SELECT count(*) AS c FROM repair_snapshot_records WHERE source_key=?",
                    (source_key,),
                ).fetchone()
                count = int(count_row["c"] or 0) if count_row else 0
                conn.execute(
                    """
                    UPDATE repair_snapshot_sources
                    SET record_count=?, updated_at=? WHERE source_key=?
                    """,
                    (count, now, source_key),
                )
                conn.commit()
                return int(cursor.rowcount or 0) > 0

    def repair_snapshot_stats(self) -> dict[str, Any]:
        if not self.db_path.exists():
            return {"source_count": 0, "record_count": 0, "sources": []}
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT source_key, status, record_count, error,
                           refreshed_at, updated_at
                    FROM repair_snapshot_sources
                    ORDER BY source_key
                    """
                ).fetchall()
        sources = [
            {
                "source_key": str(row["source_key"] or ""),
                "status": str(row["status"] or ""),
                "record_count": int(row["record_count"] or 0),
                "error": str(row["error"] or ""),
                "refreshed_at": float(row["refreshed_at"] or 0),
                "updated_at": float(row["updated_at"] or 0),
            }
            for row in rows
        ]
        return {
            "source_count": len(sources),
            "record_count": sum(item["record_count"] for item in sources),
            "sources": sources,
        }

    def active_source_snapshot_meta(self) -> dict[str, Any]:
        if not self.db_path.exists():
            return {"snapshot_id": "", "updated_at": 0.0}
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                # Read the pointers and their active manifests in one SQLite snapshot.
                # The stream signature follows SOURCE_TABLE_KEYS, never query order.
                keys = {self._source_table_active_meta_key(k): k for k in self.SOURCE_TABLE_KEYS}
                manifests = conn.execute(
                    f"""SELECT p.key, m.snapshot_id, m.updated_at, m.record_count
                        FROM meta AS p JOIN source_table_snapshot_manifest AS m
                          ON m.snapshot_id = trim(p.value) AND m.status = 'active'
                        WHERE p.key IN ({','.join('?' for _ in keys)}) AND trim(p.value) <> ''""",
                    tuple(keys),
                )
                source_versions = {
                    keys[row["key"]]: {
                        "snapshot_id": row["snapshot_id"],
                        "updated_at": float(row["updated_at"] or 0),
                        "record_count": int(row["record_count"] or 0),
                    } for row in manifests
                }
                if source_versions:
                    return {
                        "snapshot_id": "|".join(
                            source_versions[key]["snapshot_id"]
                            for key in self.SOURCE_TABLE_KEYS
                            if key in source_versions
                        ),
                        "updated_at": max(
                            item["updated_at"]
                            for item in source_versions.values()
                        ),
                        "source_versions": source_versions,
                    }
                rows = conn.execute(
                    """
                    SELECT key, value
                    FROM meta
                    WHERE key IN (
                        'active_source_snapshot_id',
                        'active_source_snapshot_at'
                    )
                    """
                ).fetchall()
        meta = {str(row["key"]): str(row["value"]) for row in rows}
        try:
            updated_at = float(meta.get("active_source_snapshot_at") or 0)
        except Exception:
            updated_at = 0.0
        return {
            "snapshot_id": meta.get("active_source_snapshot_id", ""),
            "updated_at": updated_at,
        }

    def source_snapshot_work_type_stats(self) -> dict[str, Any]:
        if not self.db_path.exists():
            return {}
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                active_snapshot_ids: dict[str, str] = {}
                independent_rows: list[tuple[str, sqlite3.Row]] = []
                for source_key in self.SOURCE_TABLE_KEYS:
                    active_row = conn.execute(
                        "SELECT value FROM meta WHERE key = ?",
                        (self._source_table_active_meta_key(source_key),),
                    ).fetchone()
                    snapshot_id = (
                        str(active_row["value"] or "").strip()
                        if active_row
                        else ""
                    )
                    if not snapshot_id:
                        continue
                    manifest = conn.execute(
                        """
                        SELECT snapshot_id
                        FROM source_table_snapshot_manifest
                        WHERE snapshot_id = ? AND source_key = ? AND status = 'active'
                        """,
                        (snapshot_id, source_key),
                    ).fetchone()
                    if not manifest:
                        continue
                    active_snapshot_ids[source_key] = snapshot_id
                    rows = conn.execute(
                        """
                        SELECT scope, record_kind,
                               COALESCE(NULLIF(work_type, ''), ?) AS work_type,
                               COUNT(*) AS count
                        FROM source_table_snapshot_records
                        WHERE snapshot_id = ?
                        GROUP BY scope, record_kind,
                                 COALESCE(NULLIF(work_type, ''), ?)
                        ORDER BY scope, record_kind, work_type
                        """,
                        (
                            "change" if source_key == "zhihang_change" else source_key,
                            snapshot_id,
                            "change" if source_key == "zhihang_change" else source_key,
                        ),
                    ).fetchall()
                    independent_rows.extend((source_key, row) for row in rows)
                if active_snapshot_ids:
                    scopes: dict[str, dict[str, Any]] = {}
                    totals: dict[str, int] = {}
                    source_totals: dict[str, int] = {}
                    for source_key, row in independent_rows:
                        scope = str(row["scope"] or "")
                        record_kind = str(row["record_kind"] or "")
                        work_type = str(row["work_type"] or "unknown")
                        count = int(row["count"] or 0)
                        scope_payload = scopes.setdefault(
                            scope,
                            {
                                "records": {},
                                "zhihang_records": {},
                                "total": 0,
                            },
                        )
                        bucket_name = (
                            "zhihang_records"
                            if record_kind == "zhihang"
                            or source_key == "zhihang_change"
                            else "records"
                        )
                        bucket = scope_payload.setdefault(bucket_name, {})
                        bucket[work_type] = int(bucket.get(work_type) or 0) + count
                        scope_payload["total"] = (
                            int(scope_payload.get("total") or 0) + count
                        )
                        totals[work_type] = int(totals.get(work_type) or 0) + count
                        source_totals[source_key] = (
                            int(source_totals.get(source_key) or 0) + count
                        )
                    return {
                        "snapshot_id": "|".join(
                            f"{key}:{active_snapshot_ids[key]}"
                            for key in self.SOURCE_TABLE_KEYS
                            if key in active_snapshot_ids
                        ),
                        "snapshot_ids": active_snapshot_ids,
                        "source_totals": source_totals,
                        "scopes": scopes,
                        "totals": totals,
                        "scope_count": len(scopes),
                        "checked_at": time.time(),
                    }
                active_row = conn.execute(
                    "SELECT value FROM meta WHERE key = 'active_source_snapshot_id'"
                ).fetchone()
                active_snapshot_id = (
                    str(active_row["value"] or "").strip() if active_row else ""
                )
                if not active_snapshot_id:
                    return {}
                rows = conn.execute(
                    """
                    SELECT scope, record_kind, COALESCE(NULLIF(work_type, ''), 'unknown') AS work_type,
                           COUNT(*) AS count
                    FROM source_snapshot_records
                    WHERE snapshot_id = ?
                    GROUP BY scope, record_kind, COALESCE(NULLIF(work_type, ''), 'unknown')
                    ORDER BY scope, record_kind, work_type
                    """,
                    (active_snapshot_id,),
                ).fetchall()
        scopes: dict[str, dict[str, Any]] = {}
        totals: dict[str, int] = {}
        for row in rows:
            scope = str(row["scope"] or "")
            record_kind = str(row["record_kind"] or "")
            work_type = str(row["work_type"] or "unknown")
            count = int(row["count"] or 0)
            scope_payload = scopes.setdefault(scope, {"records": {}, "zhihang_records": {}, "total": 0})
            if record_kind == "zhihang":
                bucket_name = "zhihang_records"
            else:
                bucket_name = "records"
            bucket = scope_payload.setdefault(bucket_name, {})
            bucket[work_type] = int(bucket.get(work_type) or 0) + count
            scope_payload["total"] = int(scope_payload.get("total") or 0) + count
            totals[work_type] = int(totals.get(work_type) or 0) + count
        return {
            "snapshot_id": active_snapshot_id,
            "scopes": scopes,
            "totals": totals,
            "scope_count": len(scopes),
            "checked_at": time.time(),
        }

    def cleanup_source_snapshots(
        self, *, keep_success: int = 3, keep_failed: int = 5
    ) -> dict[str, int]:
        if not self.db_path.exists():
            return {"deleted_manifests": 0, "deleted_records": 0}
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT snapshot_id, status
                    FROM source_snapshot_manifest
                    ORDER BY updated_at DESC
                    """
                ).fetchall()
                success_seen = 0
                failed_seen = 0
                delete_ids: list[str] = []
                for row in rows:
                    snapshot_id = str(row["snapshot_id"] or "")
                    status = str(row["status"] or "")
                    if status in {"active", "retained"}:
                        success_seen += 1
                        if success_seen > max(1, int(keep_success or 3)):
                            delete_ids.append(snapshot_id)
                    elif status == "failed":
                        failed_seen += 1
                        if failed_seen > max(0, int(keep_failed or 5)):
                            delete_ids.append(snapshot_id)
                    elif status != "building":
                        delete_ids.append(snapshot_id)
                deleted_records = 0
                deleted_manifests = 0
                if delete_ids:
                    conn.execute("BEGIN IMMEDIATE")
                    for snapshot_id in delete_ids:
                        cur = conn.execute(
                            "DELETE FROM source_snapshot_records WHERE snapshot_id = ?",
                            (snapshot_id,),
                        )
                        deleted_records += int(cur.rowcount or 0)
                        cur = conn.execute(
                            "DELETE FROM source_snapshot_manifest WHERE snapshot_id = ?",
                            (snapshot_id,),
                        )
                        deleted_manifests += int(cur.rowcount or 0)
                    conn.commit()
        return {
            "deleted_manifests": deleted_manifests,
            "deleted_records": deleted_records,
        }

    @staticmethod
    def _normalize_event_month(value: Any) -> str:
        text = str(value or "").strip()
        match = re.search(r"(\d{4})[-/年](\d{1,2})", text)
        if match:
            return f"{int(match.group(1)):04d}-{int(match.group(2)):02d}"
        return time.strftime("%Y-%m")

    @staticmethod
    def _active_event_month_snapshot_key(month: str) -> str:
        return f"active_event_month_snapshot_id:{month}"

    @staticmethod
    def _apply_event_transfer_to_snapshot(item, field_name, confirmed_at):
        item["transfer_to_overhaul"] = True
        item["under_repair"] = not bool(item.get("repair_completion_time"))
        item["_transfer_confirmed_at"] = confirmed_at
        for key in ("raw_fields", "display_fields"):
            item[key] = {**(item.get(key) or {}), field_name: True}

    def patch_event_month_transfer(self, record_id: str, field_name: str) -> None:
        confirmed_at = time.time()
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                """SELECT r.snapshot_id,r.source_key,r.payload_json
                   FROM event_month_snapshot_manifest m
                   JOIN event_month_snapshot_records r ON r.snapshot_id=m.snapshot_id
                   WHERE m.status='active' AND r.source_record_id=?""",
                (record_id,),
            ).fetchall()
            for row in rows:
                item = self._loads(row["payload_json"], {})
                self._apply_event_transfer_to_snapshot(item, field_name, confirmed_at)
                conn.execute(
                    """UPDATE event_month_snapshot_records SET payload_json=?
                       WHERE snapshot_id=? AND source_key=? AND source_record_id=?""",
                    (self._json(item), row["snapshot_id"], row["source_key"], record_id),
                )
            conn.commit()

    @staticmethod
    def _apply_event_end_rollback(item, field_name, confirmed_at):
        item["end_time"] = ""
        item["status"] = "已恢复待闭环" if item.get("recover_time") else "处理中"
        item["_end_rollback_confirmed_at"] = confirmed_at
        item["_end_rollback_field"] = field_name
        for key in ("raw_fields", "display_fields"):
            item[key] = {**(item.get(key) or {}), field_name: None if key == "raw_fields" else ""}

    def patch_event_month_end_rollback(self, record_id: str, field_name: str) -> None:
        confirmed_at = time.time()
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                """SELECT r.snapshot_id,r.source_key,r.payload_json,m.counts_json
                   FROM event_month_snapshot_manifest m
                   JOIN event_month_snapshot_records r ON r.snapshot_id=m.snapshot_id
                   WHERE m.status='active' AND r.source_record_id=?""",
                (record_id,),
            ).fetchall()
            counts_by_snapshot = {}
            for row in rows:
                item = self._loads(row["payload_json"], {})
                old_status = item.get("status") or "未知"
                self._apply_event_end_rollback(item, field_name, confirmed_at)
                counts = counts_by_snapshot.setdefault(row["snapshot_id"], self._loads(row["counts_json"], {}))
                statuses = counts.setdefault("by_status", {})
                if old_status != item["status"]:
                    statuses[old_status] = max(0, int(statuses.get(old_status) or 0) - 1)
                    statuses[item["status"]] = int(statuses.get(item["status"]) or 0) + 1
                conn.execute(
                    """UPDATE event_month_snapshot_records SET payload_json=?
                       WHERE snapshot_id=? AND source_key=? AND source_record_id=?""",
                    (self._json(item), row["snapshot_id"], row["source_key"], record_id),
                )
            for snapshot_id, counts in counts_by_snapshot.items():
                conn.execute("UPDATE event_month_snapshot_manifest SET counts_json=? WHERE snapshot_id=?",
                             (self._json(counts), snapshot_id))
            conn.commit()

    def replace_event_month_snapshot(
        self,
        month: str,
        records: list[dict[str, Any]],
        *,
        meta: dict[str, Any] | None = None,
        transfer_field: str = "",
        fetch_started_at: float = 0,
    ) -> dict[str, Any]:
        month = self._normalize_event_month(month)
        snapshot_id = uuid.uuid4().hex
        started_at = time.time()
        meta_payload = dict(meta or {})
        normalized_records = [
            dict(item)
            for item in (records or [])
            if isinstance(item, dict)
        ]
        counts = {
            "records": len(normalized_records),
            "by_scope": {},
            "by_status": {},
            "high_level": 0,
        }
        for item in normalized_records:
            item_codes = item.get("building_codes")
            if not isinstance(item_codes, list):
                item_codes = []
            for code in item_codes:
                scope_counts = counts["by_scope"]
                scope_counts[code] = int(scope_counts.get(code) or 0) + 1
            status = str(item.get("status") or "未知").strip() or "未知"
            status_counts = counts["by_status"]
            status_counts[status] = int(status_counts.get(status) or 0) + 1
            if bool(item.get("high_level")):
                counts["high_level"] = int(counts.get("high_level") or 0) + 1
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                transfers = {}
                if transfer_field and fetch_started_at:
                    transfers = dict(conn.execute(
                        """SELECT r.source_record_id,MAX(json_extract(r.payload_json, '$._transfer_confirmed_at'))
                           FROM event_month_snapshot_manifest m
                           JOIN event_month_snapshot_records r ON r.snapshot_id=m.snapshot_id
                           WHERE m.status='active'
                             AND json_extract(r.payload_json, '$._transfer_confirmed_at') > ?
                           GROUP BY r.source_record_id""",
                        (fetch_started_at,),
                    ).fetchall())
                rollbacks = {}
                if fetch_started_at:
                    rollbacks = {row["source_record_id"]: (row["field_name"], row["confirmed_at"]) for row in conn.execute(
                        """SELECT r.source_record_id,
                                  json_extract(r.payload_json, '$._end_rollback_field') AS field_name,
                                  MAX(json_extract(r.payload_json, '$._end_rollback_confirmed_at')) AS confirmed_at
                           FROM event_month_snapshot_manifest m
                           JOIN event_month_snapshot_records r ON r.snapshot_id=m.snapshot_id
                           WHERE m.status='active'
                             AND json_extract(r.payload_json, '$._end_rollback_confirmed_at') > ?
                           GROUP BY r.source_record_id""",
                        (fetch_started_at,),
                    ).fetchall() if row["field_name"]}
                now = time.time()
                conn.execute(
                    """
                    INSERT INTO event_month_snapshot_manifest(
                        snapshot_id,
                        month,
                        status,
                        started_at,
                        finished_at,
                        counts_json,
                        meta_json,
                        error,
                        created_at,
                        updated_at
                    ) VALUES (?, ?, 'building', ?, NULL, ?, ?, '', ?, ?)
                    """,
                    (
                        snapshot_id,
                        month,
                        started_at,
                        self._json(counts),
                        self._json(meta_payload),
                        now,
                        now,
                    ),
                )
                for index, item in enumerate(normalized_records):
                    source_key = self._text(item.get("source_key") or "event_notice")
                    source_record_id = self._text(
                        item.get("source_record_id")
                        or item.get("record_id")
                        or item.get("target_record_id")
                    )
                    if not source_record_id:
                        source_record_id = hashlib.sha1(
                            self._stable_json(item).encode("utf-8")
                        ).hexdigest()
                    if source_record_id in transfers:
                        self._apply_event_transfer_to_snapshot(item, transfer_field, transfers[source_record_id])
                    if source_record_id in rollbacks:
                        old_status = str(item.get("status") or "未知").strip() or "未知"
                        self._apply_event_end_rollback(item, *rollbacks[source_record_id])
                        if old_status != item["status"]:
                            statuses = counts["by_status"]
                            statuses[old_status] = max(0, int(statuses.get(old_status) or 0) - 1)
                            statuses[item["status"]] = int(statuses.get(item["status"]) or 0) + 1
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO event_month_snapshot_records(
                            snapshot_id,
                            month,
                            source_key,
                            source_record_id,
                            payload_json,
                            sort_order,
                            created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            snapshot_id,
                            month,
                            source_key,
                            source_record_id,
                            self._json(item),
                            index,
                            now,
                        ),
                    )
                conn.execute(
                    """
                    UPDATE event_month_snapshot_manifest
                    SET status = 'retained', updated_at = ?
                    WHERE month = ? AND status = 'active'
                    """,
                    (now, month),
                )
                conn.execute(
                    """
                    UPDATE event_month_snapshot_manifest
                    SET status = 'active', finished_at = ?, updated_at = ?, counts_json = ?
                    WHERE snapshot_id = ?
                    """,
                    (now, now, self._json(counts), snapshot_id),
                )
                conn.execute(
                    "INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)",
                    (self._active_event_month_snapshot_key(month), snapshot_id),
                )
                conn.commit()
        self.cleanup_event_month_snapshots()
        return {
            "snapshot_id": snapshot_id,
            "status": "active",
            "month": month,
            "counts": counts,
            "updated_at": now,
        }

    def record_failed_event_month_snapshot(
        self,
        month: str,
        *,
        meta: dict[str, Any] | None = None,
        error: str = "",
    ) -> dict[str, Any]:
        month = self._normalize_event_month(month)
        snapshot_id = uuid.uuid4().hex
        now = time.time()
        meta_payload = dict(meta or {})
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT OR REPLACE INTO event_month_snapshot_manifest(
                        snapshot_id,
                        month,
                        status,
                        started_at,
                        finished_at,
                        counts_json,
                        meta_json,
                        error,
                        created_at,
                        updated_at
                    ) VALUES (?, ?, 'failed', ?, ?, '{}', ?, ?, ?, ?)
                    """,
                    (
                        snapshot_id,
                        month,
                        now,
                        now,
                        self._json(meta_payload),
                        self._text(error),
                        now,
                        now,
                    ),
                )
                conn.commit()
        self.cleanup_event_month_snapshots()
        return {
            "snapshot_id": snapshot_id,
            "status": "failed",
            "month": month,
            "updated_at": now,
        }

    def get_event_month_snapshot(self, month: str, *, record_id: str = "") -> dict[str, Any]:
        month = self._normalize_event_month(month)
        if not self.db_path.exists():
            return {
                "exists": False,
                "month": month,
                "records": [],
                "meta": {},
                "updated_at": 0.0,
                "last_failed": {},
            }
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                active_key = self._active_event_month_snapshot_key(month)
                active_row = conn.execute(
                    "SELECT value FROM meta WHERE key = ?",
                    (active_key,),
                ).fetchone()
                active_snapshot_id = (
                    str(active_row["value"] or "").strip() if active_row else ""
                )
                manifest_row = None
                records_rows: list[sqlite3.Row] = []
                if active_snapshot_id:
                    manifest_row = conn.execute(
                        """
                        SELECT *
                        FROM event_month_snapshot_manifest
                        WHERE snapshot_id = ? AND month = ? AND status = 'active'
                        """,
                        (active_snapshot_id, month),
                    ).fetchone()
                    if manifest_row:
                        record_filter = " AND source_record_id = ?" if record_id else ""
                        parameters = (active_snapshot_id, month, record_id) if record_id else (active_snapshot_id, month)
                        records_rows = conn.execute(
                            f"""
                            SELECT payload_json
                            FROM event_month_snapshot_records
                            WHERE snapshot_id = ? AND month = ?{record_filter}
                            ORDER BY sort_order ASC, source_key ASC, source_record_id ASC
                            """,
                            parameters,
                        ).fetchall()
                failed_row = conn.execute(
                    """
                    SELECT *
                    FROM event_month_snapshot_manifest
                    WHERE month = ? AND status = 'failed'
                    ORDER BY updated_at DESC
                    LIMIT 1
                    """,
                    (month,),
                ).fetchone()
        records: list[dict[str, Any]] = []
        for row in records_rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            if isinstance(payload, dict):
                records.append(payload)

        def manifest_payload(row: sqlite3.Row | None) -> dict[str, Any]:
            if not row:
                return {}
            meta = self._loads(str(row["meta_json"] or ""), {})
            counts = self._loads(str(row["counts_json"] or ""), {})
            return {
                "snapshot_id": str(row["snapshot_id"] or ""),
                "month": str(row["month"] or ""),
                "status": str(row["status"] or ""),
                "started_at": float(row["started_at"] or 0),
                "finished_at": float(row["finished_at"] or 0),
                "updated_at": float(row["updated_at"] or 0),
                "counts": counts if isinstance(counts, dict) else {},
                "meta": meta if isinstance(meta, dict) else {},
                "error": str(row["error"] or ""),
            }

        manifest = manifest_payload(manifest_row)
        last_failed = manifest_payload(failed_row)
        active_finished_at = float(
            manifest.get("finished_at") or manifest.get("updated_at") or 0
        )
        if (
            last_failed
            and active_finished_at > 0
            and float(last_failed.get("updated_at") or 0) <= active_finished_at
        ):
            last_failed = {}
        return {
            "exists": bool(manifest_row),
            "month": month,
            "records": records,
            "meta": manifest.get("meta") or {},
            "updated_at": float(manifest.get("finished_at") or manifest.get("updated_at") or 0),
            "snapshot_id": manifest.get("snapshot_id") or "",
            "count": len(records),
            "manifest": manifest,
            "last_failed": last_failed,
        }

    def event_month_snapshot_stats(self) -> dict[str, Any]:
        if not self.db_path.exists():
            return {}
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                active_rows = conn.execute(
                    """
                    SELECT month, snapshot_id, status, started_at, finished_at,
                           counts_json, meta_json, error, updated_at
                    FROM event_month_snapshot_manifest
                    WHERE status = 'active'
                    ORDER BY month DESC, updated_at DESC
                    LIMIT 12
                    """
                ).fetchall()
                failed = conn.execute(
                    """
                    SELECT month, snapshot_id, status, started_at, finished_at,
                           counts_json, meta_json, error, updated_at
                    FROM event_month_snapshot_manifest
                    WHERE status = 'failed'
                    ORDER BY updated_at DESC
                    LIMIT 1
                    """
                ).fetchone()
                total = conn.execute(
                    "SELECT count(*) AS c FROM event_month_snapshot_manifest"
                ).fetchone()

        def row_payload(row: sqlite3.Row | None) -> dict[str, Any]:
            if not row:
                return {}
            meta = self._loads(str(row["meta_json"] or ""), {})
            counts = self._loads(str(row["counts_json"] or ""), {})
            return {
                "month": str(row["month"] or ""),
                "snapshot_id": str(row["snapshot_id"] or ""),
                "status": str(row["status"] or ""),
                "started_at": float(row["started_at"] or 0),
                "finished_at": float(row["finished_at"] or 0),
                "updated_at": float(row["updated_at"] or 0),
                "counts": counts if isinstance(counts, dict) else {},
                "meta": meta if isinstance(meta, dict) else {},
                "error": str(row["error"] or ""),
            }

        return {
            "active_months": [row_payload(row) for row in active_rows],
            "last_failed": row_payload(failed),
            "manifest_count": int(total["c"] or 0) if total else 0,
        }

    def cleanup_event_month_snapshots(
        self, *, keep_success: int = 3, keep_failed: int = 5
    ) -> dict[str, int]:
        if not self.db_path.exists():
            return {"deleted_manifests": 0, "deleted_records": 0}
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT snapshot_id, month, status
                    FROM event_month_snapshot_manifest
                    ORDER BY month DESC, updated_at DESC
                    """
                ).fetchall()
                success_seen: dict[str, int] = {}
                failed_seen = 0
                delete_ids: list[str] = []
                for row in rows:
                    snapshot_id = str(row["snapshot_id"] or "")
                    month = str(row["month"] or "")
                    status = str(row["status"] or "")
                    if status in {"active", "retained"}:
                        success_seen[month] = int(success_seen.get(month) or 0) + 1
                        if success_seen[month] > max(1, int(keep_success or 3)):
                            delete_ids.append(snapshot_id)
                    elif status == "failed":
                        failed_seen += 1
                        if failed_seen > max(0, int(keep_failed or 5)):
                            delete_ids.append(snapshot_id)
                    elif status != "building":
                        delete_ids.append(snapshot_id)
                deleted_records = 0
                deleted_manifests = 0
                if delete_ids:
                    conn.execute("BEGIN IMMEDIATE")
                    for snapshot_id in delete_ids:
                        cur = conn.execute(
                            "DELETE FROM event_month_snapshot_records WHERE snapshot_id = ?",
                            (snapshot_id,),
                        )
                        deleted_records += int(cur.rowcount or 0)
                        cur = conn.execute(
                            "DELETE FROM event_month_snapshot_manifest WHERE snapshot_id = ?",
                            (snapshot_id,),
                        )
                        deleted_manifests += int(cur.rowcount or 0)
                    conn.commit()
        return {
            "deleted_manifests": deleted_manifests,
            "deleted_records": deleted_records,
        }

    def list_source_scope_snapshot_meta(self) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT scope, payload_json, updated_at
                    FROM source_scope_snapshots
                    ORDER BY scope ASC
                    """
                ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            if not isinstance(payload, dict):
                payload = {}
            result.append(
                {
                    "scope": str(row["scope"] or ""),
                    "payload": payload,
                    "updated_at": float(row["updated_at"] or 0),
                }
            )
        return result

    def upsert_repair_link_task(self, task: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(task, dict):
            return {}
        task_key = self._text(task.get("task_key"))
        if not task_key:
            return {}
        now = time.time()
        normalized = dict(task)
        normalized.setdefault("status", "pending")
        normalized.setdefault("attempts", 0)
        normalized.setdefault("max_attempts", 18)
        normalized.setdefault("created_at", now)
        normalized["updated_at"] = now
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                existing = conn.execute(
                    """
                    SELECT payload_json, status
                    FROM repair_link_tasks
                    WHERE task_key = ?
                    """,
                    (task_key,),
                ).fetchone()
                if existing:
                    payload = self._loads(str(existing["payload_json"] or ""), {})
                    if isinstance(payload, dict):
                        status = str(existing["status"] or payload.get("status") or "")
                        if status == "linked":
                            payload["status"] = "linked"
                            return payload
                        payload.update(
                            {
                                key: value
                                for key, value in normalized.items()
                                if value not in (None, "")
                            }
                        )
                        normalized = payload
                created_at = float(normalized.get("created_at") or now)
                conn.execute(
                    """
                    INSERT OR REPLACE INTO repair_link_tasks(
                        task_key,
                        status,
                        source_app_token,
                        source_table_id,
                        source_record_id,
                        sync_app_token,
                        sync_table_id,
                        target_app_token,
                        target_table_id,
                        target_record_id,
                        link_field_name,
                        sync_record_id,
                        due_at,
                        attempts,
                        max_attempts,
                        last_error,
                        payload_json,
                        created_at,
                        updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        task_key,
                        self._text(normalized.get("status")) or "pending",
                        self._text(normalized.get("source_app_token")),
                        self._text(normalized.get("source_table_id")),
                        self._text(normalized.get("source_record_id")),
                        self._text(normalized.get("sync_app_token")),
                        self._text(normalized.get("sync_table_id")),
                        self._text(normalized.get("target_app_token")),
                        self._text(normalized.get("target_table_id")),
                        self._text(normalized.get("target_record_id")),
                        self._text(normalized.get("link_field_name")) or "设备检修关联",
                        self._text(normalized.get("sync_record_id")),
                        float(normalized.get("due_at") or now),
                        int(normalized.get("attempts") or 0),
                        int(normalized.get("max_attempts") or 18),
                        self._text(normalized.get("last_error")),
                        self._json(normalized),
                        created_at,
                        now,
                    ),
                )
                conn.commit()
        return normalized

    def list_due_repair_link_tasks(
        self, *, now: float | None = None, limit: int = 3
    ) -> list[dict[str, Any]]:
        now = time.time() if now is None else float(now)
        limit = max(1, min(20, int(limit or 3)))
        if not self.db_path.exists():
            return []
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT task_key, payload_json
                    FROM repair_link_tasks
                    WHERE status = 'pending' AND due_at <= ?
                    ORDER BY due_at ASC, updated_at ASC
                    LIMIT ?
                    """,
                    (now, limit),
                ).fetchall()
        tasks: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            if not isinstance(payload, dict):
                continue
            payload["task_key"] = str(payload.get("task_key") or row["task_key"] or "")
            tasks.append(payload)
        return tasks

    def expedite_pending_repair_link_tasks(self, *, now: float | None = None) -> int:
        now = time.time() if now is None else float(now)
        if not self.db_path.exists():
            return 0
        updated = 0
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT task_key, payload_json
                    FROM repair_link_tasks
                    WHERE status = 'pending' AND due_at > ?
                    """,
                    (now,),
                ).fetchall()
                for row in rows:
                    payload = self._loads(str(row["payload_json"] or ""), {})
                    payload = payload if isinstance(payload, dict) else {}
                    payload["due_at"] = now
                    payload["updated_at"] = now
                    conn.execute(
                        """
                        UPDATE repair_link_tasks
                        SET due_at = ?, payload_json = ?, updated_at = ?
                        WHERE task_key = ?
                        """,
                        (
                            now,
                            self._json(payload),
                            now,
                            str(row["task_key"] or ""),
                        ),
                    )
                    updated += 1
                conn.commit()
        return updated

    def claim_due_repair_link_tasks(
        self,
        *,
        now: float | None = None,
        limit: int = 3,
        lease_seconds: int = 300,
    ) -> list[dict[str, Any]]:
        now = time.time() if now is None else float(now)
        limit = max(1, min(20, int(limit or 3)))
        lease_until = now + max(60, min(3600, int(lease_seconds or 300)))
        if not self.db_path.exists():
            return []
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT task_key, payload_json
                    FROM repair_link_tasks
                    WHERE status IN ('pending', 'processing') AND due_at <= ?
                    ORDER BY due_at ASC, updated_at ASC
                    LIMIT ?
                    """,
                    (now, limit),
                ).fetchall()
                tasks: list[dict[str, Any]] = []
                for row in rows:
                    payload = self._loads(str(row["payload_json"] or ""), {})
                    if not isinstance(payload, dict):
                        continue
                    task_key = str(payload.get("task_key") or row["task_key"] or "")
                    if not task_key:
                        continue
                    payload["task_key"] = task_key
                    payload["status"] = "processing"
                    payload["due_at"] = lease_until
                    payload["claimed_at"] = now
                    payload["updated_at"] = now
                    conn.execute(
                        """
                        UPDATE repair_link_tasks
                        SET status = 'processing',
                            due_at = ?,
                            payload_json = ?,
                            updated_at = ?
                        WHERE task_key = ?
                        """,
                        (lease_until, self._json(payload), now, task_key),
                    )
                    tasks.append(dict(payload))
                conn.commit()
        return tasks

    def update_repair_link_task(self, task_key: str, patch: dict[str, Any]) -> None:
        task_key = self._text(task_key)
        if not task_key or not isinstance(patch, dict):
            return
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT payload_json
                    FROM repair_link_tasks
                    WHERE task_key = ?
                    """,
                    (task_key,),
                ).fetchone()
                if not row:
                    return
                payload = self._loads(str(row["payload_json"] or ""), {})
                payload = payload if isinstance(payload, dict) else {}
                payload.update(patch)
                payload["updated_at"] = now
                conn.execute(
                    """
                    UPDATE repair_link_tasks
                    SET status = ?,
                        sync_record_id = ?,
                        due_at = ?,
                        attempts = ?,
                        max_attempts = ?,
                        last_error = ?,
                        payload_json = ?,
                        updated_at = ?
                    WHERE task_key = ?
                    """,
                    (
                        self._text(payload.get("status")) or "pending",
                        self._text(payload.get("sync_record_id")),
                        float(payload.get("due_at") or now),
                        int(payload.get("attempts") or 0),
                        int(payload.get("max_attempts") or 18),
                        self._text(payload.get("last_error")),
                        self._json(payload),
                        now,
                        task_key,
                    ),
                )
                conn.commit()

    def get_document(self, namespace: str, key: str) -> dict[str, Any] | None:
        namespace = self._text(namespace)
        key = self._text(key)
        if not namespace or not key or not self.db_path.exists():
            return None
        table = self._document_table_for_namespace(namespace)
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                if table:
                    payload = self._get_table_document_locked(conn, table, key)
                    if isinstance(payload, dict):
                        return payload
                    legacy_payload = self._get_legacy_json_document_locked(
                        conn, namespace, key
                    )
                    if isinstance(legacy_payload, dict):
                        self._put_table_document_locked(conn, table, key, legacy_payload)
                        conn.commit()
                        return legacy_payload
                    return None
                row = conn.execute(
                    """
                    SELECT payload_json
                    FROM json_documents
                    WHERE namespace = ? AND key = ?
                    """,
                    (namespace, key),
                ).fetchone()
        if not row:
            return None
        payload = self._loads(str(row["payload_json"] or ""), {})
        return payload if isinstance(payload, dict) else None

    def get_alarm_peer_snapshot(self) -> tuple[dict[str, Any], dict[str, Any]]:
        """Read approval and the enable switch at a single SQLite snapshot."""
        from .alarm_pairing import AREA, PAIR

        if not self.db_path.exists():
            return {}, {}
        with self._lock, self._operation_connection() as conn:
            self._ensure_schema_locked(conn)
            rows = conn.execute(
                "SELECT key, payload_json FROM json_documents WHERE namespace=? AND key IN (?, ?)",
                (AREA, PAIR, "settings"),
            ).fetchall()
        docs = {}
        for row in rows:
            value = self._loads(row["payload_json"], {})
            if isinstance(value, dict):
                docs[row["key"]] = value
        return docs.get(PAIR, {}), docs.get("settings", {})

    def get_daily_roster_snapshots(self, first_day: str, last_day: str) -> dict[str, dict[str, Any]]:
        from .personnel_source import ROSTER_NAMESPACE

        if not self.db_path.exists():
            return {}
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    "SELECT key, payload_json FROM json_documents WHERE namespace=? AND key BETWEEN ? AND ?",
                    (ROSTER_NAMESPACE, first_day, last_day),
                ).fetchall()
        snapshots = {}
        for row in rows:
            payload = self._loads(row["payload_json"], None)
            if isinstance(payload, dict):
                snapshots[row["key"]] = payload
        return snapshots

    def get_workspace_layout(self, owner: str, device: str, page: str) -> dict[str, Any]:
        key = self._json([owner, device, page])
        return self.get_document("workspace_layout", key) or {"revision": 0, "value": None}

    def get_work_item_remark(self, key: str) -> dict[str, Any]:
        current = self.get_document("work_item_remark", key)
        if current is None:
            return {"revision": 0, "text": "", "updated_by": "", "updated_at": None}
        return current

    def save_work_item_remark(self, key: str, text: str, expected: int,
                              actor_id: str, actor_name: str) -> dict[str, Any]:
        from datetime import datetime, timezone
        from .portal_service import PortalConflictError

        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            conn.execute("BEGIN IMMEDIATE")
            current = self._get_legacy_json_document_locked(conn, "work_item_remark", key)
            if (current["revision"] if current is not None else 0) != expected:
                raise PortalConflictError("备注已被修改，请重新读取后再保存。")
            now = datetime.now(timezone.utc)
            saved = {"revision": expected + 1, "text": text, "updated_at": now.isoformat(),
                     "updated_by": actor_name, "actor_id": actor_id}
            # Keep the revision and attribution even when the note has been cleared.
            conn.execute("INSERT OR REPLACE INTO json_documents(namespace,key,payload_json,updated_at) VALUES(?,?,?,?)",
                         ("work_item_remark", key, self._json(saved), now.timestamp()))
            conn.commit()
            return saved

    def save_workspace_layout(
        self, owner: str, device: str, page: str, value: dict[str, Any], expected: int
    ) -> dict[str, Any]:
        from .portal_service import PortalConflictError

        key = self._json([owner, device, page])
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            conn.execute("BEGIN IMMEDIATE")
            current = self._get_legacy_json_document_locked(conn, "workspace_layout", key) or {"revision": 0}
            # A lost save response can be retried without overwriting another device.
            if current.get("value") == value:
                return current
            if current["revision"] != expected:
                raise PortalConflictError("另一台设备或页面已修改布局，请重新读取后再调整。")
            result = {"revision": expected + 1, "value": value, "updated_at": time.time()}
            conn.execute(
                "INSERT OR REPLACE INTO json_documents(namespace, key, payload_json, updated_at) VALUES (?, ?, ?, ?)",
                ("workspace_layout", key, self._json(result), result["updated_at"]),
            )
            conn.commit()
            return result

    def put_document(
        self, namespace: str, key: str, payload: dict[str, Any] | None
    ) -> None:
        namespace = self._text(namespace)
        key = self._text(key)
        if not namespace or not key:
            return
        normalized = dict(payload or {})
        table = self._document_table_for_namespace(namespace)
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                if table:
                    self._put_table_document_locked(conn, table, key, normalized)
                else:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO json_documents(
                            namespace, key, payload_json, updated_at
                        ) VALUES (?, ?, ?, ?)
                        """,
                        (namespace, key, self._json(normalized), time.time()),
                    )
                conn.commit()

    def put_documents(self, namespace: str, payloads: dict[str, dict[str, Any]], *, only_missing: bool = False) -> None:
        """Commit a validated document batch without exposing a partial refresh."""
        namespace = self._text(namespace)
        if not namespace or any(not self._text(key) for key in payloads):
            raise ValueError("Document namespace and keys are required")
        table = self._document_table_for_namespace(namespace)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                with conn:
                    if only_missing:
                        if table:
                            raise ValueError("Insert-only batches require a JSON namespace")
                        # Most repeat polls have no new receipts. Keep those reads
                        # out of the writer queue and protect concurrent first inserts.
                        known = {row[0] for row in conn.execute(
                            "SELECT key FROM json_documents WHERE namespace=? "
                            "AND key IN (SELECT value FROM json_each(?))",
                            (namespace, self._json(list(payloads))),
                        )}
                        missing = [(namespace, key, self._json(dict(value)), time.time())
                                   for key, value in payloads.items() if key not in known]
                        if missing:
                            conn.executemany(
                                "INSERT INTO json_documents(namespace, key, payload_json, updated_at) "
                                "VALUES (?, ?, ?, ?) ON CONFLICT(namespace, key) DO NOTHING", missing,
                            )
                        return
                    for key, payload in payloads.items():
                        if table:
                            self._put_table_document_locked(conn, table, key, dict(payload))
                        else:
                            conn.execute(
                                "INSERT OR REPLACE INTO json_documents(namespace, key, payload_json, updated_at) VALUES (?, ?, ?, ?)",
                                (namespace, key, self._json(dict(payload)), time.time()),
                            )

    def put_documents_atomic(self, documents: dict[tuple[str, str], dict[str, Any]]) -> None:
        """Persist related business state and its receipt in one transaction."""
        if any(not self._text(ns) or not self._text(key) or not isinstance(value,dict)
               for (ns,key),value in documents.items()):
            raise ValueError('Document namespaces, keys and dictionary values are required')
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                with conn:
                    for (namespace,key),document in documents.items():
                        table=self._document_table_for_namespace(namespace)
                        if table:self._put_table_document_locked(conn,table,key,dict(document))
                        else:conn.execute('INSERT OR REPLACE INTO json_documents(namespace,key,payload_json,updated_at) VALUES (?,?,?,?)',
                            (namespace,key,self._json(document),time.time()))

    def put_workbench_notice_submission(self, job, retired, draft_key, draft, expected_version, draft_limit):
        """Commit the checked draft and accepted task together before queue admission."""
        from .portal_service import PortalConflictError

        namespace = "workbench_notice_draft"
        owner_pattern = draft_key.rsplit(":", 1)[0] + ":*"
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                current = self._get_legacy_json_document_locked(conn, namespace, draft_key) or {}
                version = int(current.get("version") or 0)
                now = time.time()
                active = float(current.get("expires_at") or 0) > now
                if (version if active else 0) != expected_version:
                    raise PortalConflictError("草稿已被其他窗口修改，请保留本次填写并重新核对，未覆盖对方内容。")
                draft["version"] = version + 1
                draft["client_revision"] = int(current.get("client_revision") or 0) + 1
                draft["submission_job_id"] = job["job_id"]
                job["workbench_draft_saved"] = True
                job["request"]["draft_version"] = draft["version"]
                conn.execute(
                    "INSERT OR REPLACE INTO json_documents(namespace,key,payload_json,updated_at) VALUES (?,?,?,?)",
                    (namespace, draft_key, self._json(draft), draft["updated_at"]),
                )
                conn.execute(
                    """DELETE FROM json_documents
                       WHERE namespace=? AND key GLOB ? AND COALESCE(json_extract(payload_json,'$.expires_at'),0)<=?""",
                    (namespace, owner_pattern, now),
                )
                conn.execute(
                    """DELETE FROM json_documents WHERE namespace=? AND key IN (
                         SELECT key FROM json_documents
                         WHERE namespace=? AND key GLOB ? AND key<>?
                         ORDER BY updated_at DESC, key DESC LIMIT -1 OFFSET ?
                       )""",
                    (namespace, namespace, owner_pattern, draft_key, draft_limit - 1),
                )
                for identity, previous in retired.items():
                    self._put_table_document_locked(conn, "notice_actions", identity, previous)
                self._put_table_document_locked(conn, "notice_actions", job["job_id"], job)

    def put_action_job_with_queue(self, job: dict[str, Any]) -> None:
        """Save the job and its matching queue state in the same transaction."""
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                with conn:
                    self._put_table_document_locked(conn, "notice_actions", job["job_id"], job)
                    conn.execute(
                        """INSERT INTO runtime_task_queue(queue_name, job_id, status, available_at,
                               lease_until, attempts, last_error, payload_json, created_at, updated_at)
                           VALUES ('qt_action', ?, ?, ?, 0, 0, '', '{}', ?, ?)
                           ON CONFLICT(queue_name, job_id) DO UPDATE SET
                               status=excluded.status, available_at=excluded.available_at,
                               lease_until=0, updated_at=excluded.updated_at""",
                        (job["job_id"], {"event_waiting": "event_waiting", "success": "done", "failed": "failed"}.get(job.get("phase"), "queued"),
                         float(job.get("accepted_at") or time.time()), time.time(), time.time()),
                    )

    def queue_accepted_notice_if_missing(self, job_id):
        now = time.time()
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            with conn:
                conn.execute(
                    """INSERT OR IGNORE INTO runtime_task_queue
                       (queue_name,job_id,status,available_at,lease_until,attempts,last_error,payload_json,created_at,updated_at)
                       VALUES ('qt_action',?,'queued',?,0,0,'','{}',?,?)""", (job_id, now, now, now))

    def find_notice_receipt(self, operation_id: str) -> dict[str, Any] | None:
        """Read only on recovery when this worker has no copy of the action."""
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            row = conn.execute(
                """SELECT payload_json FROM notice_actions
                   WHERE json_extract(payload_json, '$.operation_id') = ?
                   ORDER BY updated_at DESC LIMIT 1""", (operation_id,)
            ).fetchone()
        return self._loads(row["payload_json"], {}) if row else None

    def find_qt_event_wait_job(self, operation_id: str) -> dict[str, Any] | None:
        if not operation_id:
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """SELECT payload_json FROM notice_actions
                       WHERE json_extract(payload_json, '$.execution_origin') = 'qt_local'
                         AND json_extract(payload_json, '$.operation_id') = ? LIMIT 1""",
                    (operation_id,),
                ).fetchone()
        return self._loads(row["payload_json"], {}) if row else None

    def delete_document(self, namespace: str, key: str) -> None:
        namespace = self._text(namespace)
        key = self._text(key)
        if not namespace or not key or not self.db_path.exists():
            return
        table = self._document_table_for_namespace(namespace)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                if table:
                    self._delete_table_document_locked(conn, table, key)
                else:
                    conn.execute(
                        "DELETE FROM json_documents WHERE namespace = ? AND key = ?",
                        (namespace, key),
                    )
                conn.commit()

    def web_event_dependencies(self, operations, targets):
        """Read only the latest requested receipts, lifecycles and exact-target delete outcomes."""
        receipts, lifecycles, deletions = {}, {}, {}
        if not self.db_path.exists():
            return receipts, lifecycles, deletions
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            conn.execute("BEGIN")
            for namespace, keys, result in (("web_event_deliveries", operations, receipts),
                                             ("notice_event_priority", targets, lifecycles)):
                keys = list(dict.fromkeys(k for k in keys if k))
                for start in range(0, len(keys), 400):
                    batch = keys[start:start+400]
                    slots = ",".join("?" for _ in batch)
                    for row in conn.execute(f"SELECT key,payload_json FROM json_documents WHERE namespace=? AND key IN ({slots})",
                                            (namespace, *batch)):
                        result[row["key"]] = self._loads(row["payload_json"], {})
                    if namespace == "notice_event_priority":
                        for row in conn.execute(f"""SELECT target_record_id,status,request_json,result_json
                                FROM notice_remote_operations WHERE target_record_id IN ({slots})
                                AND operation_type='delete' AND status IN ('remote_written','completed')""", batch):
                            req = self._loads(row["request_json"], {})
                            is_event = req.get("work_type") == "event" or (not req.get("work_type") and req.get("notice_type") == "事件通告")
                            if (is_event and self._loads(row["result_json"], {}).get("remote_deleted")
                                    and deletions.get(row["target_record_id"]) != "completed"):
                                deletions[row["target_record_id"]] = row["status"]
        return receipts, lifecycles, deletions

    def alarm_event_statuses(self, event_ids):
        """Read only the receipt and projection fields needed by the alarm monitor."""
        ids = list(dict.fromkeys(key for key in event_ids if key))
        if not ids or not self.db_path.exists():
            return {}
        result = {}
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            conn.execute("BEGIN")
            for start in range(0, len(ids), 400):
                batch = ids[start:start+400]
                slots = ",".join("?" for _ in batch)
                for row in conn.execute(f"""
                    SELECT key, json_extract(payload_json,'$.target_record_id') AS target_record_id,
                           json_extract(payload_json,'$.sync_state') AS sync_state,
                           json_extract(payload_json,'$.auto_delivery') AS delivery,
                           coalesce(json_extract(payload_json,'$.auto_count'),1) AS count
                    FROM json_documents WHERE namespace='web_event_notices' AND key IN ({slots})
                """, batch):
                    result[row['key']] = {k: row[k] for k in ('target_record_id','sync_state','delivery','count')}
        return result

    def web_event_owners(self, target):
        if not target or not self.db_path.exists():
            return []
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            return [row['key'] for row in conn.execute("""
                SELECT key FROM json_documents WHERE namespace='web_event_notices'
                    AND key GLOB 'web_*' AND json_extract(payload_json, '$.target_record_id')=?
            """, (target,))]

    def recent_sent_event_starts(self):
        """Project only successful first messages. Never expose robot settings or delivery payloads."""
        if not self.db_path.exists():
            return []
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            return [dict(row) for row in conn.execute("""
                SELECT updated_at, '网页' AS channel, json_extract(payload_json,'$.intent.text') AS body
                FROM json_documents WHERE namespace='web_event_deliveries'
                    AND json_extract(payload_json,'$.intent.action')='start'
                    AND json_extract(payload_json,'$.state')='sent'
                UNION ALL
                SELECT updated_at, 'Qt', json_extract(payload_json,'$.command.data_dict.text')
                FROM json_documents WHERE namespace='qt_event_delivery_operations'
                    AND json_extract(payload_json,'$.action')='start'
                    AND json_extract(payload_json,'$.delivery_state')='sent'
                ORDER BY updated_at DESC LIMIT 500
            """)]

    def latest_event_notice_texts(self, targets):
        if not targets or not self.db_path.exists():
            return {}
        result = {}
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            for offset in range(0, len(targets), 400):
                batch = targets[offset:offset+400]
                slots = ','.join('?' for _ in batch)
                for row in conn.execute(f"""
                    SELECT target_record_id, text FROM (
                        SELECT target_record_id, json_extract(result_json, '$.robot_payload.text') AS text,
                            ROW_NUMBER() OVER (PARTITION BY target_record_id
                                ORDER BY created_at DESC, updated_at DESC, operation_id DESC) AS rank
                        FROM notice_remote_operations WHERE target_record_id IN ({slots})
                            AND status='completed' AND json_extract(result_json, '$.robot_notice_type')='事件通告'
                    ) WHERE rank=1
                """, batch):
                    if isinstance(row['text'], str) and row['text']:
                        result[row['target_record_id']] = row['text']
        return result

    def insert_web_event_history(self, rows):
        if not rows:
            return
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            conn.executemany("""
                INSERT INTO json_documents(namespace, key, payload_json, updated_at)
                VALUES('web_event_notices', ?, ?, ?) ON CONFLICT(namespace, key) DO NOTHING
            """, [(row['event_id'], self._json(row), time.time()) for row in rows])
            conn.commit()

    def list_documents(
        self, namespace: str, *, key_prefix: str = ""
    ) -> list[dict[str, Any]]:
        namespace = self._text(namespace)
        key_prefix = self._text(key_prefix)
        if not namespace or not self.db_path.exists():
            return []
        table = self._document_table_for_namespace(namespace)
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                raw_rows = self._legacy_document_rows_locked(conn, namespace, key_prefix)
                if table:
                    documents = self._list_table_documents_locked(
                        conn, table, key_prefix
                    )
                    seen = {str(doc.get("key") or "") for doc in documents}
                    legacy_documents = self._decode_document_rows(raw_rows)
                    migrated = False
                    for legacy in legacy_documents:
                        legacy_key = str(legacy.get("key") or "")
                        if not legacy_key or legacy_key in seen:
                            continue
                        payload = legacy.get("payload")
                        if not isinstance(payload, dict):
                            continue
                        self._put_table_document_locked(
                            conn, table, legacy_key, payload
                        )
                        documents.append(legacy)
                        seen.add(legacy_key)
                        migrated = True
                    if migrated:
                        conn.commit()
                    return sorted(documents, key=lambda item: str(item.get("key") or ""))
        # Release the store lock before decoding potentially large JSON histories.
        return self._decode_document_rows(raw_rows)

    def list_drill_execution_statuses(self) -> list[dict[str, Any]]:
        """List and count drills without decoding signatures or execution worksheets."""
        if not self.db_path.exists():
            return []
        with self._lock, self._operation_connection() as conn:
            self._ensure_schema_locked(conn)
            rows = conn.execute("""
                SELECT json_extract(payload_json, '$.drill_id') AS drill_id,
                       json_extract(payload_json, '$.scope') AS scope,
                       json_extract(payload_json, '$.status') AS status,
                       json_extract(payload_json, '$.last_error') AS last_error
                FROM json_documents WHERE namespace='drill_execution' AND json_valid(payload_json)
            """).fetchall()
        return [dict(row) for row in rows]

    def list_feishu_delivery_migrations(self, receive_id, receive_type, message_uuid):
        """Read only migration evidence that can refer to this original delivery."""
        if not self.db_path.exists():
            return []
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            rows = conn.execute("""
                SELECT key, payload_json FROM json_documents
                WHERE namespace='feishu_public_delivery' AND json_valid(payload_json)
                  AND json_extract(payload_json, '$.identity_migration.new_receive_id')=?
                  AND json_extract(payload_json, '$.identity_migration.receive_type')=?
                  AND json_extract(payload_json, '$.identity_migration.message_uuid')=?
            """, (receive_id, receive_type, message_uuid)).fetchall()
        return [{'key': row['key'], 'payload': self._loads(row['payload_json'], {})} for row in rows]

    def list_due_notice_personal_deliveries(self, now):
        if not self.db_path.exists():
            return []
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            rows = conn.execute("""
                SELECT d.payload_json FROM event_outbox o
                JOIN json_documents d ON d.namespace='notice_personal_delivery'
                    AND d.key=json_extract(o.payload_json, '$.job_id')
                WHERE o.channel='notice_personal' AND o.status='deferred'
                    AND json_valid(d.payload_json)
                    AND json_extract(d.payload_json, '$.outbox_id')=o.id
                    AND COALESCE(NULLIF(json_extract(d.payload_json, '$.state'), ''), 'pending') IN ('pending','verification_required')
                    AND COALESCE(CAST(json_extract(d.payload_json, '$.next_check_at') AS REAL), 0)<=?
                ORDER BY COALESCE(CAST(json_extract(d.payload_json, '$.next_check_at') AS REAL), 0), o.id
            """, (now,)).fetchall()
        return [self._loads(row['payload_json'], {}) for row in rows]

    def requeue_deferred_notice_personal(self, event_id):
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            updated = conn.execute("""
                UPDATE event_outbox SET status='pending', updated_at=?
                WHERE id=? AND channel='notice_personal' AND status='deferred'
            """, (time.time(), event_id)).rowcount
            conn.commit()
        return updated == 1

    def list_document_meta(
        self, namespace: str, *, key_prefix: str = ""
    ) -> list[dict[str, Any]]:
        namespace = self._text(namespace)
        key_prefix = self._text(key_prefix)
        if not namespace or not self.db_path.exists():
            return []
        table = self._document_table_for_namespace(namespace)
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                if table:
                    if key_prefix:
                        rows = conn.execute(
                            f"""
                            SELECT key, updated_at
                            FROM {table}
                            WHERE key GLOB ?
                            ORDER BY key ASC
                            """,
                            (self._document_prefix_pattern(key_prefix),),
                        ).fetchall()
                    else:
                        rows = conn.execute(
                            f"""
                            SELECT key, updated_at
                            FROM {table}
                            ORDER BY key ASC
                            """
                        ).fetchall()
                elif key_prefix:
                    rows = conn.execute(
                        """
                        SELECT key, updated_at
                        FROM json_documents
                        WHERE namespace = ? AND key GLOB ?
                        ORDER BY key ASC
                        """,
                        (namespace, self._document_prefix_pattern(key_prefix)),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT key, updated_at
                        FROM json_documents
                        WHERE namespace = ?
                        ORDER BY key ASC
                        """,
                        (namespace,),
                    ).fetchall()
        return [
            {
                "key": str(row["key"] or ""),
                "updated_at": float(row["updated_at"] or 0),
            }
            for row in rows
        ]

    def upsert_work_type_override(
        self,
        *,
        source_work_type: str,
        normalized_title: str,
        target_work_type: str,
        title: str = "",
        payload: dict[str, Any] | None = None,
        updated_by: str = "",
    ) -> dict[str, Any]:
        source_work_type = self._text(source_work_type) or "maintenance"
        target_work_type = self._text(target_work_type) or source_work_type
        normalized_title = self._text(normalized_title)
        if not normalized_title:
            raise ValueError("normalized_title is required")
        override_key = f"{source_work_type}:{normalized_title}"
        now = time.time()
        normalized_payload = dict(payload or {})
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                existing = conn.execute(
                    "SELECT created_at FROM notice_work_type_overrides WHERE override_key = ?",
                    (override_key,),
                ).fetchone()
                created_at = float(existing["created_at"]) if existing else now
                conn.execute(
                    """
                    INSERT OR REPLACE INTO notice_work_type_overrides(
                        override_key, source_work_type, target_work_type,
                        normalized_title, title, payload_json, enabled,
                        updated_by, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
                    """,
                    (
                        override_key,
                        source_work_type,
                        target_work_type,
                        normalized_title,
                        self._text(title),
                        self._json(normalized_payload),
                        self._text(updated_by),
                        created_at,
                        now,
                    ),
                )
                conn.commit()
        return {
            "override_key": override_key,
            "source_work_type": source_work_type,
            "target_work_type": target_work_type,
            "normalized_title": normalized_title,
            "title": self._text(title),
            "payload": normalized_payload,
            "enabled": True,
            "updated_by": self._text(updated_by),
            "created_at": created_at,
            "updated_at": now,
        }

    def disable_work_type_override(
        self,
        *,
        source_work_type: str,
        normalized_title: str,
        updated_by: str = "",
    ) -> bool:
        source_work_type = self._text(source_work_type) or "maintenance"
        normalized_title = self._text(normalized_title)
        if not normalized_title:
            return False
        override_key = f"{source_work_type}:{normalized_title}"
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cur = conn.execute(
                    """
                    UPDATE notice_work_type_overrides
                    SET enabled = 0, updated_by = ?, updated_at = ?
                    WHERE override_key = ? AND enabled = 1
                    """,
                    (self._text(updated_by), now, override_key),
                )
                conn.commit()
                return bool(cur.rowcount)

    def get_work_type_override(
        self, *, source_work_type: str, normalized_title: str
    ) -> dict[str, Any] | None:
        source_work_type = self._text(source_work_type) or "maintenance"
        normalized_title = self._text(normalized_title)
        if not normalized_title or not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT *
                    FROM notice_work_type_overrides
                    WHERE source_work_type = ?
                      AND normalized_title = ?
                      AND enabled = 1
                    ORDER BY updated_at DESC
                    LIMIT 1
                    """,
                    (source_work_type, normalized_title),
                ).fetchone()
        if not row:
            return None
        payload = self._loads(str(row["payload_json"] or ""), {})
        return {
            "override_key": str(row["override_key"] or ""),
            "source_work_type": str(row["source_work_type"] or ""),
            "target_work_type": str(row["target_work_type"] or ""),
            "normalized_title": str(row["normalized_title"] or ""),
            "title": str(row["title"] or ""),
            "payload": payload if isinstance(payload, dict) else {},
            "enabled": bool(row["enabled"]),
            "updated_by": str(row["updated_by"] or ""),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    def list_work_type_overrides(
        self, *, source_work_type: str = "", enabled_only: bool = True
    ) -> list[dict[str, Any]]:
        source_work_type = self._text(source_work_type)
        if not self.db_path.exists():
            return []
        clauses = []
        params: list[Any] = []
        if source_work_type:
            clauses.append("source_work_type = ?")
            params.append(source_work_type)
        if enabled_only:
            clauses.append("enabled = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    f"""
                    SELECT *
                    FROM notice_work_type_overrides
                    {where}
                    ORDER BY updated_at DESC
                    """,
                    params,
                ).fetchall()
        items: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            items.append(
                {
                    "override_key": str(row["override_key"] or ""),
                    "source_work_type": str(row["source_work_type"] or ""),
                    "target_work_type": str(row["target_work_type"] or ""),
                    "normalized_title": str(row["normalized_title"] or ""),
                    "title": str(row["title"] or ""),
                    "payload": payload if isinstance(payload, dict) else {},
                    "enabled": bool(row["enabled"]),
                    "updated_by": str(row["updated_by"] or ""),
                    "created_at": float(row["created_at"] or 0),
                    "updated_at": float(row["updated_at"] or 0),
                }
            )
        return items

    def _qt_active_item_key(self, payload: dict[str, Any], fallback: str = "") -> str:
        return (
            self._text(payload.get("active_item_id"))
            or self._text(payload.get("item_id"))
            or canonical_target_record_id(payload)
            or self._text(fallback)
        )

    def _normalize_qt_active_section(self, section: str) -> str:
        section = self._text(section)
        return section if section in {"event", "other"} else "other"

    def _qt_active_item_from_row(self, row: sqlite3.Row) -> dict[str, Any]:
        payload = self._loads(str(row["payload_json"] or ""), {})
        payload = payload if isinstance(payload, dict) else {}
        return {
            "active_item_id": str(row["active_item_id"] or ""),
            "record_id": str(row["record_id"] or ""),
            "notice_type": str(row["notice_type"] or ""),
            "section": str(row["section"] or "other"),
            "sort_order": int(row["sort_order"] or 0),
            "origin": str(row["origin"] or ""),
            "payload": payload,
            "updated_at": float(row["updated_at"] or 0),
            "deleted_at": float(row["deleted_at"] or 0) if row["deleted_at"] is not None else None,
        }

    def list_qt_active_items(self, *, include_deleted: bool = False, events_only: bool = False) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                clauses = [] if include_deleted else ['deleted_at IS NULL']
                if events_only:
                    clauses.append("(section='event' OR notice_type='事件通告')")
                where = ('WHERE ' + ' AND '.join(clauses)) if clauses else ''
                rows = conn.execute(
                    f"""
                    SELECT active_item_id, record_id, notice_type, section, sort_order,
                           origin, payload_json, updated_at, deleted_at
                    FROM qt_active_items
                    {where}
                    ORDER BY section ASC, sort_order ASC, updated_at DESC
                    """
                ).fetchall()
        items = [self._qt_active_item_from_row(row) for row in rows]
        return items

    def find_qt_active_items(
        self, *, active_item_id: str = "", record_id: str = ""
    ) -> list[dict[str, Any]]:
        active_item_id = self._text(active_item_id)
        record_id = self._text(record_id)
        if not self.db_path.exists() or not (active_item_id or record_id):
            return []
        clauses: list[str] = []
        params: list[str] = []
        if active_item_id:
            clauses.append("active_item_id = ?")
            params.append(active_item_id)
        if record_id:
            clauses.append("record_id = ?")
            params.append(record_id)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    f"""
                    SELECT active_item_id, record_id, notice_type, section, sort_order,
                           origin, payload_json, updated_at, deleted_at
                    FROM qt_active_items
                    WHERE {' OR '.join(clauses)}
                    ORDER BY updated_at DESC
                    """,
                    params,
                ).fetchall()
        return [self._qt_active_item_from_row(row) for row in rows]

    def project_visible_qt_active_items(
        self,
        rows: list[dict[str, Any]] | None,
        *,
        month_key: str = "",
    ) -> list[dict[str, Any]]:
        """Return the canonical display projection for every active notice.

        SQLite keeps remote-derived runtime history. UI readers must use this
        projection instead of combining every cached row, otherwise an old
        active ID and its bound remote ID can appear as two notices.

        ``month_key`` remains accepted for existing callers, but active notices
        are intentionally not month-scoped. They stay visible until their
        lifecycle is ended or the row is explicitly removed.
        """

        candidates: list[dict[str, Any]] = []
        payloads: list[dict[str, Any]] = []
        identity_keys: list[set[str]] = []
        for row in rows or []:
            if not isinstance(row, dict) or row.get("deleted_at") is not None:
                continue
            payload = (
                dict(row.get("payload"))
                if isinstance(row.get("payload"), dict)
                else {}
            )
            active_item_id = self._text(
                payload.get("active_item_id") or row.get("active_item_id")
            )
            target_record_id = canonical_target_record_id(payload) or self._text(
                row.get("record_id")
            )
            if active_item_id:
                payload["active_item_id"] = active_item_id
            if target_record_id and not is_local_record_id(target_record_id):
                payload["target_record_id"] = target_record_id
                payload["record_id"] = target_record_id
                payload["_is_placeholder_record"] = False
            if not payload.get("notice_type") and row.get("notice_type"):
                payload["notice_type"] = row.get("notice_type")
            if not payload.get("origin") and row.get("origin"):
                payload["origin"] = row.get("origin")
            payload = normalize_notice_identity_payload(
                self._enrich_notice_payload_from_text(payload)
            )
            candidates.append(dict(row))
            payloads.append(payload)
            identity_keys.append(
                self._identity_keys_for_item(payload)
                | self._business_merge_keys_for_item(payload)
            )

        maintenance_bridges: dict[
            tuple[str, str, str, str], dict[str, list[int]]
        ] = {}
        for index, payload in enumerate(payloads):
            if self._text(payload.get("work_type")) != "maintenance":
                continue
            source_record_id = canonical_source_record_id(payload)
            target_record_id = canonical_target_record_id(payload)
            if bool(source_record_id) == bool(target_record_id):
                continue
            fields = (
                payload.get("display_fields")
                if isinstance(payload.get("display_fields"), dict)
                else payload.get("fields")
                if isinstance(payload.get("fields"), dict)
                else {}
            )
            profile = (
                self._business_merge_text_key(
                    payload.get("title") or payload.get("content")
                ),
                self._business_merge_text_key(
                    payload.get("building")
                    or "".join(payload.get("building_codes") or [])
                ),
                self._business_merge_text_key(
                    payload.get("maintenance_cycle") or fields.get("维护周期")
                ),
                self._business_merge_month_key(payload),
            )
            if not all(profile):
                continue
            role = "source" if source_record_id else "target"
            maintenance_bridges.setdefault(
                profile, {"source": [], "target": []}
            )[role].append(index)
        for profile, roles in maintenance_bridges.items():
            if len(roles["source"]) != 1 or len(roles["target"]) != 1:
                continue
            bridge_key = "maintenance:source-target:" + hashlib.sha1(
                json.dumps(profile, ensure_ascii=False).encode("utf-8")
            ).hexdigest()
            identity_keys[roles["source"][0]].add(bridge_key)
            identity_keys[roles["target"][0]].add(bridge_key)

        count = len(candidates)
        if count <= 1:
            if count:
                candidates[0]["payload"] = payloads[0]
            return candidates

        parents = list(range(count))
        strong_ids = [
            {
                "target": {value} if (value := canonical_target_record_id(payload)) else set(),
                "source": {value} if (value := canonical_source_record_id(payload)) else set(),
                "zhihang": (
                    {value}
                    if (value := self._text(payload.get("zhihang_record_id")))
                    else set()
                ),
            }
            for payload in payloads
        ]

        def find(index: int) -> int:
            while parents[index] != index:
                parents[index] = parents[parents[index]]
                index = parents[index]
            return index

        def union(left: int, right: int) -> None:
            left_root = find(left)
            right_root = find(right)
            if left_root == right_root:
                return
            for kind in ("target", "source", "zhihang"):
                left_values = strong_ids[left_root][kind]
                right_values = strong_ids[right_root][kind]
                if left_values and right_values and left_values != right_values:
                    return
            parents[right_root] = left_root
            for kind in ("target", "source", "zhihang"):
                strong_ids[left_root][kind].update(strong_ids[right_root][kind])

        owner_by_key: dict[str, int] = {}
        for index, keys in enumerate(identity_keys):
            for key in keys:
                previous = owner_by_key.get(key)
                if previous is None:
                    owner_by_key[key] = index
                    continue
                union(index, previous)

        groups: dict[int, list[int]] = {}
        for index in range(count):
            groups.setdefault(find(index), []).append(index)

        def canonical_score(index: int) -> tuple[int, int, int, float, int]:
            payload = payloads[index]
            return (
                int(bool(canonical_target_record_id(payload))),
                int(bool(canonical_source_record_id(payload))),
                self._notice_payload_score(payload),
                float(candidates[index].get("updated_at") or 0),
                -index,
            )

        projected: list[tuple[int, dict[str, Any]]] = []
        for indexes in groups.values():
            primary_index = max(indexes, key=canonical_score)
            primary_row = dict(candidates[primary_index])
            merged_payload = dict(payloads[primary_index])
            for supplement_index in sorted(
                (index for index in indexes if index != primary_index),
                key=canonical_score,
                reverse=True,
            ):
                for key, value in payloads[supplement_index].items():
                    if merged_payload.get(key) in (None, "", [], {}):
                        merged_payload[key] = value
            merged_payload = normalize_notice_identity_payload(merged_payload)
            primary_row["payload"] = merged_payload
            primary_row["active_item_id"] = self._text(
                merged_payload.get("active_item_id")
                or primary_row.get("active_item_id")
            )
            target_record_id = canonical_target_record_id(merged_payload)
            if target_record_id:
                primary_row["record_id"] = target_record_id
            primary_row["notice_type"] = self._text(
                merged_payload.get("notice_type")
                or primary_row.get("notice_type")
            )
            projected.append((min(indexes), primary_row))

        projected.sort(key=lambda item: item[0])
        return [row for _position, row in projected]

    def list_visible_qt_active_items(
        self,
        *,
        month_key: str = "",
    ) -> list[dict[str, Any]]:
        return self.project_visible_qt_active_items(
            self.list_qt_active_items(include_deleted=False),
            month_key=month_key,
        )

    def upsert_qt_active_item(
        self,
        payload: dict[str, Any] | None,
        *,
        section: str = "",
        sort_order: int = 0,
        origin: str = "",
        allow_revive: bool = False,
    ) -> bool:
        if not isinstance(payload, dict):
            return False
        payload, _ = self._canonicalize_legacy_change_notice_payload(payload)
        payload = payload if isinstance(payload, dict) else {}
        normalized = normalize_notice_identity_payload(
            self._enrich_notice_payload_from_text(payload or {})
        )
        explicit_active_item_id = self._text(normalized.get("active_item_id"))
        active_item_id = self._qt_active_item_key(normalized)
        if not active_item_id:
            return False
        normalized.setdefault("active_item_id", active_item_id)
        record_id = canonical_target_record_id(normalized)
        notice_type = self._text(normalized.get("notice_type"))
        section = self._normalize_qt_active_section(
            section or ("event" if notice_type == "事件通告" else "other")
        )
        origin = self._text(origin) or self._text(normalized.get("origin"))
        if not origin and bool(normalized.get("lan_created_from_portal")):
            origin = "portal"
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                existing_identity = self._notice_identity_lookup_locked(
                    conn,
                    work_type=self._text(normalized.get("work_type")),
                    active_item_id=active_item_id,
                    source_record_id=canonical_source_record_id(normalized),
                    target_record_id=record_id,
                )
                if existing_identity is not None:
                    existing_identity_data = self._notice_identity_from_row(existing_identity)
                    existing_active_item_id = self._text(
                        existing_identity_data.get("active_item_id")
                    )
                    existing_target_record_id = self._text(
                        existing_identity_data.get("target_record_id")
                    )
                    existing_source_record_id = self._text(
                        existing_identity_data.get("source_record_id")
                    )
                    source_record_id = canonical_source_record_id(normalized)
                    same_remote_identity = bool(
                        (record_id and record_id == existing_target_record_id)
                        or (
                            source_record_id
                            and source_record_id == existing_source_record_id
                        )
                    )
                    prefer_explicit_active = bool(
                        explicit_active_item_id
                        and not (
                            self._text(normalized.get("work_type")) == "event"
                            and same_remote_identity
                        )
                        and (
                            (
                                record_id
                                and not explicit_active_item_id.startswith(
                                    ("manual:", "draft:", "source-")
                                )
                            )
                            or (
                                allow_revive
                                and normalized.get("source_snapshot_authoritative")
                                and not record_id
                            )
                        )
                    )
                    if existing_active_item_id and (
                        not explicit_active_item_id or same_remote_identity
                    ) and not (
                        prefer_explicit_active
                        and existing_active_item_id != explicit_active_item_id
                    ):
                        active_item_id = existing_active_item_id
                        normalized["active_item_id"] = active_item_id
                    inherit_existing_target = bool(
                        existing_target_record_id and not record_id
                    )
                    if (
                        inherit_existing_target
                        and normalized.get("source_snapshot_authoritative")
                    ):
                        inherit_existing_target = bool(
                            conn.execute(
                                """
                                SELECT 1
                                FROM qt_active_items
                                WHERE record_id = ?
                                  AND notice_type = ?
                                  AND deleted_at IS NULL
                                LIMIT 1
                                """,
                                (existing_target_record_id, notice_type),
                            ).fetchone()
                        )
                    if inherit_existing_target:
                        record_id = existing_target_record_id
                        normalized["record_id"] = existing_target_record_id
                        normalized["target_record_id"] = existing_target_record_id
                        normalized["_is_placeholder_record"] = False
                existing_active_row = conn.execute(
                    """
                    SELECT record_id, notice_type, section, sort_order, origin,
                           payload_json, deleted_at
                    FROM qt_active_items
                    WHERE active_item_id = ?
                    """,
                    (active_item_id,),
                ).fetchone()
                if (
                    existing_identity is not None
                    and existing_active_row is not None
                    and existing_active_row["deleted_at"] is None
                ):
                    existing_payload = self._loads(
                        str(existing_active_row["payload_json"] or ""), {}
                    )
                    if (
                        self._text(existing_active_row["record_id"]) == record_id
                        and self._text(existing_active_row["notice_type"]) == notice_type
                        and self._text(existing_active_row["section"]) == section
                        and int(existing_active_row["sort_order"] or 0)
                        == int(sort_order or 0)
                        and self._text(existing_active_row["origin"]) == origin
                        and self._stable_json(existing_payload)
                        == self._stable_json(normalized)
                    ):
                        conn.commit()
                        return False
                cursor = conn.execute(
                    """
                    INSERT INTO qt_active_items(
                        active_item_id, record_id, notice_type, section, sort_order,
                        origin, payload_json, updated_at, deleted_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL)
                    ON CONFLICT(active_item_id) DO UPDATE SET
                        record_id = excluded.record_id,
                        notice_type = excluded.notice_type,
                        section = excluded.section,
                        sort_order = excluded.sort_order,
                        origin = excluded.origin,
                        payload_json = excluded.payload_json,
                        updated_at = excluded.updated_at,
                        deleted_at = NULL
                    WHERE qt_active_items.deleted_at IS NULL OR ? = 1
                    """,
                    (
                        active_item_id,
                        record_id,
                        notice_type,
                        section,
                        int(sort_order or 0),
                        origin,
                        self._json(normalized),
                        now,
                        1 if allow_revive else 0,
                    ),
                )
                if int(cursor.rowcount or 0) <= 0:
                    conn.commit()
                    return False
                if record_id:
                    conn.execute(
                        """
                        UPDATE qt_active_items
                        SET deleted_at = ?
                        WHERE record_id = ?
                          AND notice_type = ?
                          AND active_item_id <> ?
                          AND deleted_at IS NULL
                        """,
                        (now, record_id, notice_type, active_item_id),
                    )
                self._upsert_notice_identity_locked(conn, normalized, origin=origin)
                conn.commit()
        return True

    def _delete_qt_active_item_locked(
        self,
        conn: sqlite3.Connection,
        *,
        active_item_id: str,
        record_id: str,
        now: float,
    ) -> bool:
        if active_item_id and record_id:
            active_row = conn.execute(
                """
                SELECT active_item_id
                FROM qt_active_items
                WHERE active_item_id = ? AND deleted_at IS NULL
                """,
                (active_item_id,),
            ).fetchone()
            record_rows = conn.execute(
                """
                SELECT active_item_id
                FROM qt_active_items
                WHERE record_id = ? AND deleted_at IS NULL
                ORDER BY updated_at DESC
                """,
                (record_id,),
            ).fetchall()
            if active_row is not None:
                matched_active_id = self._text(active_row["active_item_id"])
                if record_rows and not any(
                    self._text(row["active_item_id"]) == matched_active_id
                    for row in record_rows
                ):
                    return False
            elif len(record_rows) == 1:
                matched_active_id = self._text(record_rows[0]["active_item_id"])
            else:
                return False
        elif active_item_id:
            matched_active_id = active_item_id
        else:
            record_rows = conn.execute(
                """
                SELECT active_item_id
                FROM qt_active_items
                WHERE record_id = ? AND deleted_at IS NULL
                """,
                (record_id,),
            ).fetchall()
            if len(record_rows) != 1:
                return False
            matched_active_id = self._text(record_rows[0]["active_item_id"])
        cursor = conn.execute(
            """
            UPDATE qt_active_items
            SET deleted_at = ?, updated_at = ?
            WHERE active_item_id = ? AND deleted_at IS NULL
            """,
            (now, now, matched_active_id),
        )
        return bool(cursor.rowcount)

    def delete_qt_active_item(
        self, *, active_item_id: str = "", record_id: str = ""
    ) -> bool:
        active_item_id = self._text(active_item_id)
        record_id = self._text(record_id)
        if not active_item_id and not record_id:
            return False
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                deleted = self._delete_qt_active_item_locked(
                    conn,
                    active_item_id=active_item_id,
                    record_id=record_id,
                    now=time.time(),
                )
                conn.commit()
                return deleted

    def delete_qt_active_item_and_enqueue(
        self,
        *,
        active_item_id: str = "",
        record_id: str = "",
        channel: str = "qt_action",
        payload: dict[str, Any] | None = None,
        enqueue_if_missing: bool = False,
    ) -> tuple[bool, int]:
        active_item_id = self._text(active_item_id)
        record_id = self._text(record_id)
        if not active_item_id and not record_id:
            return False, 0
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                deleted = self._delete_qt_active_item_locked(
                    conn,
                    active_item_id=active_item_id,
                    record_id=record_id,
                    now=now,
                )
                event_id = 0
                if deleted or enqueue_if_missing:
                    event_id = self._enqueue_outbox_event_locked(
                        conn,
                        channel=channel,
                        payload=payload,
                        now=now,
                    )
                conn.commit()
                return deleted, event_id

    def discard_recreated_qt_event_draft(
        self, *, active_item_id: str, local_record_id: str, operation_id: str
    ) -> tuple[bool, int]:
        """Discard only the local draft, even if its active ID was used by an older event."""
        active_item_id = self._text(active_item_id)
        local_record_id = self._text(local_record_id)
        operation_id = self._text(operation_id)
        if not active_item_id or not local_record_id or not is_local_record_id(local_record_id):
            return False, 0
        now = time.time()
        receipt_key = f"qt-event-draft-delete:{operation_id}" if operation_id else ""
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            conn.execute("BEGIN IMMEDIATE")
            if receipt_key:
                prior = conn.execute(
                    "SELECT id, payload_json FROM event_outbox WHERE channel='qt_action' AND idempotency_key=?",
                    (receipt_key,),
                ).fetchone()
                if prior:
                    saved = self._loads(prior['payload_json'], {}).get('payload', {})
                    if (saved.get('active_item_id'), saved.get('local_record_id')) == (active_item_id, local_record_id):
                        return True, int(prior['id'])
                    return False, 0
            row = conn.execute("SELECT * FROM qt_active_items WHERE active_item_id=?", (active_item_id,)).fetchone()
            data = self._loads(row['payload_json'], {}) if row else {}
            if (not row or row['notice_type'] != '事件通告' or row['record_id']
                    or not data.get('_is_placeholder_record') or data.get('origin') != 'clipboard_recreated_after_delete'
                    or data.get('record_id') != local_record_id or canonical_target_record_id(data)
                    or canonical_source_record_id(data) or any(data.get(key) for key in (
                        '_event_delivery_pending', '_event_delivery_sent', '_upload_in_progress',
                        '_event_wait_job_id', '_queued_upload_requested', '_upload_verification_pending',
                        '_remote_written_pending_verification',
                    ))):
                return False, 0
            if row['deleted_at'] is None:
                if not self._delete_qt_active_item_locked(conn, active_item_id=active_item_id, record_id='', now=now):
                    return False, 0
                # The same active ID can still have a historical target identity. Keep it addressable by its own ID.
                conn.execute("""UPDATE notice_identity_map SET deleted_at=?, updated_at=?
                    WHERE active_item_id=? AND work_type='event' AND deleted_at IS NULL
                      AND target_record_id='' AND source_record_id=''""", (now, now, active_item_id))
            event_id = self._enqueue_outbox_event_locked(conn, channel='qt_action', now=now, payload={
                'kind': 'active_delete', 'idempotency_key': receipt_key,
                'payload': {'active_item_id': active_item_id, 'record_id': '', 'local_record_id': local_record_id,
                            'work_type': 'event', 'notice_type': '事件通告', 'source': 'local_remove'},
            })
            conn.commit()
            return True, event_id

    def restore_live_portal_qt_active_items(
        self,
        *,
        force: bool = False,
        grace_seconds: float = 5.0,
        throttle_seconds: float = 15.0,
    ) -> dict[str, Any]:
        """Restore portal items removed by an obsolete/stale Qt full snapshot."""
        if not self.db_path.exists():
            return {"restored": 0, "items": [], "checked_at": time.time()}
        path_key = str(self.db_path.resolve())
        now = time.time()
        with self._schema_process_lock:
            last = float(self._live_portal_restore_last.get(path_key) or 0)
            if not force and last and now - last < max(1.0, throttle_seconds):
                return {
                    "restored": 0,
                    "items": [],
                    "checked_at": now,
                    "throttled": True,
                }
        live_statuses = ("开始", "更新", "进行中", "新增")
        cutoff = now - max(0.0, float(grace_seconds or 0.0))
        restored_items: list[dict[str, Any]] = []
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                live_identity_keys: set[str] = set()
                live_match_keys: set[str] = set()
                live_rows = conn.execute(
                    """
                    SELECT active_item_id, record_id, payload_json
                    FROM qt_active_items
                    WHERE deleted_at IS NULL
                    """
                ).fetchall()
                for live_row in live_rows:
                    live_payload = self._loads(
                        str(live_row["payload_json"] or ""), {}
                    )
                    live_payload = (
                        live_payload if isinstance(live_payload, dict) else {}
                    )
                    live_payload.setdefault(
                        "active_item_id", self._text(live_row["active_item_id"])
                    )
                    live_payload.setdefault(
                        "target_record_id", self._text(live_row["record_id"])
                    )
                    live_work_type = self._text(
                        live_payload.get("work_type")
                        or live_payload.get("lan_work_type")
                    )
                    for kind, value in (
                        ("active", live_payload.get("active_item_id")),
                        ("source", canonical_source_record_id(live_payload)),
                        ("target", canonical_target_record_id(live_payload)),
                    ):
                        value = self._text(value)
                        if value:
                            live_identity_keys.add(
                                f"{live_work_type}:{kind}:{value}"
                            )
                    match_key = self._text(live_payload.get("match_key"))
                    if match_key:
                        live_match_keys.add(f"{live_work_type}:{match_key}")
                rows = conn.execute(
                    """
                    SELECT
                        q.active_item_id,
                        q.record_id AS qt_record_id,
                        q.notice_type AS qt_notice_type,
                        q.section,
                        q.sort_order,
                        q.origin,
                        q.payload_json AS qt_payload_json,
                        i.target_record_id,
                        i.source_record_id,
                        i.notice_type AS identity_notice_type,
                        i.status AS identity_status,
                        i.payload_json AS identity_payload_json
                    FROM qt_active_items AS q
                    JOIN notice_identity_map AS i
                      ON i.rowid = (
                          SELECT i2.rowid
                          FROM notice_identity_map AS i2
                          WHERE i2.active_item_id = q.active_item_id
                            AND i2.deleted_at IS NULL
                            AND i2.status IN (?, ?, ?, ?)
                            AND i2.updated_at > q.deleted_at
                          ORDER BY i2.updated_at DESC
                          LIMIT 1
                      )
                    WHERE q.deleted_at IS NOT NULL
                      AND q.deleted_at <= ?
                      AND q.origin = 'portal'
                      AND NOT EXISTS (
                          SELECT 1
                          FROM notice_identity_map AS deleted_identity
                          WHERE deleted_identity.active_item_id = q.active_item_id
                            AND deleted_identity.deleted_at IS NOT NULL
                      )
                    ORDER BY q.deleted_at ASC
                    """,
                    (*live_statuses, cutoff),
                ).fetchall()
                for row in rows:
                    qt_payload = self._loads(str(row["qt_payload_json"] or ""), {})
                    identity_payload = self._loads(
                        str(row["identity_payload_json"] or ""), {}
                    )
                    qt_payload = qt_payload if isinstance(qt_payload, dict) else {}
                    identity_payload = (
                        identity_payload if isinstance(identity_payload, dict) else {}
                    )
                    merged = dict(qt_payload)
                    for key, value in identity_payload.items():
                        if value not in (None, "", [], {}):
                            merged[key] = value
                    identity_status = self._text(row["identity_status"])
                    merged["active_item_id"] = self._text(row["active_item_id"])
                    merged["status"] = identity_status
                    target_record_id = self._text(row["target_record_id"]) or self._text(
                        row["qt_record_id"]
                    )
                    source_record_id = self._text(row["source_record_id"])
                    if target_record_id:
                        merged["record_id"] = target_record_id
                        merged["target_record_id"] = target_record_id
                        merged["_is_placeholder_record"] = False
                    if source_record_id:
                        merged["source_record_id"] = source_record_id
                    notice_type = self._text(row["identity_notice_type"]) or self._text(
                        row["qt_notice_type"]
                    )
                    if notice_type:
                        merged["notice_type"] = notice_type
                    merged["origin"] = "portal"
                    merged["lan_created_from_portal"] = True
                    text = self._text(merged.get("text") or merged.get("content"))
                    if identity_status in {"结束", "已结束"} or re.search(
                        r"状态\s*[:：]\s*结束", text
                    ):
                        continue
                    normalized = normalize_notice_identity_payload(
                        self._enrich_notice_payload_from_text(merged)
                    )
                    work_type = self._text(
                        normalized.get("work_type")
                        or normalized.get("lan_work_type")
                    )
                    candidate_identity_keys = {
                        f"{work_type}:{kind}:{value}"
                        for kind, raw_value in (
                            ("active", normalized.get("active_item_id")),
                            ("source", canonical_source_record_id(normalized)),
                            ("target", canonical_target_record_id(normalized)),
                        )
                        if (value := self._text(raw_value))
                    }
                    candidate_match_key = self._text(normalized.get("match_key"))
                    if candidate_identity_keys & live_identity_keys or (
                        candidate_match_key
                        and f"{work_type}:{candidate_match_key}" in live_match_keys
                    ):
                        continue
                    cursor = conn.execute(
                        """
                        UPDATE qt_active_items
                        SET record_id = ?,
                            notice_type = ?,
                            section = ?,
                            origin = 'portal',
                            payload_json = ?,
                            updated_at = ?,
                            deleted_at = NULL
                        WHERE active_item_id = ?
                          AND deleted_at IS NOT NULL
                        """,
                        (
                            target_record_id,
                            notice_type,
                            self._normalize_qt_active_section(
                                self._text(row["section"])
                            ),
                            self._json(normalized),
                            now,
                            self._text(row["active_item_id"]),
                        ),
                    )
                    if int(cursor.rowcount or 0) <= 0:
                        continue
                    live_identity_keys.update(candidate_identity_keys)
                    if candidate_match_key:
                        live_match_keys.add(f"{work_type}:{candidate_match_key}")
                    restored_items.append(
                        {
                            "active_item_id": self._text(row["active_item_id"]),
                            "record_id": target_record_id,
                            "notice_type": notice_type,
                            "section": self._normalize_qt_active_section(
                                self._text(row["section"])
                            ),
                            "sort_order": int(row["sort_order"] or 0),
                            "origin": "portal",
                            "payload": normalized,
                        }
                    )
                conn.commit()
        with self._schema_process_lock:
            self._live_portal_restore_last[path_key] = now
        return {
            "restored": len(restored_items),
            "items": restored_items,
            "checked_at": now,
            "throttled": False,
        }

    def _notice_identity_from_row(self, row: sqlite3.Row) -> dict[str, Any]:
        payload = self._loads(str(row["payload_json"] or ""), {})
        payload = payload if isinstance(payload, dict) else {}
        target_record_id = str(row["target_record_id"] or "")
        if is_local_record_id(target_record_id):
            target_record_id = ""
            payload.pop("target_record_id", None)
        building_codes = self._loads(str(row["building_codes_json"] or "[]"), [])
        if not isinstance(building_codes, list):
            building_codes = []
        return {
            "identity_id": str(row["identity_id"] or ""),
            "work_type": str(row["work_type"] or ""),
            "notice_type": str(row["notice_type"] or ""),
            "active_item_id": str(row["active_item_id"] or ""),
            "source_app_token": str(row["source_app_token"] or ""),
            "source_table_id": str(row["source_table_id"] or ""),
            "source_record_id": str(row["source_record_id"] or ""),
            "target_app_token": str(row["target_app_token"] or ""),
            "target_table_id": str(row["target_table_id"] or ""),
            "target_record_id": target_record_id,
            "title": str(row["title"] or ""),
            "reason": str(row["reason"] or ""),
            "building_codes": building_codes,
            "start_time": str(row["start_time"] or ""),
            "end_time": str(row["end_time"] or ""),
            "status": str(row["status"] or ""),
            "origin": str(row["origin"] or ""),
            "payload": payload,
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
            "deleted_at": (
                float(row["deleted_at"] or 0)
                if row["deleted_at"] is not None
                else None
            ),
        }

    def _notice_identity_lookup_locked(
        self,
        conn: sqlite3.Connection,
        *,
        work_type: str = "",
        active_item_id: str = "",
        source_record_id: str = "",
        target_record_id: str = "",
    ) -> sqlite3.Row | None:
        work_type = self._text(work_type)
        source_record_id = "" if is_local_record_id(self._text(source_record_id)) else self._text(source_record_id)
        target_record_id = "" if is_local_record_id(self._text(target_record_id)) else self._text(target_record_id)
        lookups = (
            ("target_record_id", target_record_id),
            ("source_record_id", source_record_id),
            ("active_item_id", self._text(active_item_id)),
        )
        for column, value in lookups:
            if not value:
                continue
            clauses = [f"{column} = ?", "deleted_at IS NULL"]
            params: list[Any] = [value]
            if work_type:
                clauses.append("(work_type = ? OR work_type = '')")
                params.append(work_type)
            row = conn.execute(
                f"""
                SELECT *
                FROM notice_identity_map
                WHERE {' AND '.join(clauses)}
                ORDER BY updated_at DESC
                LIMIT 1
                """,
                tuple(params),
            ).fetchone()
            if row:
                return row
        return None

    def _notice_identity_id_for_payload(
        self,
        *,
        work_type: str,
        active_item_id: str,
        source_record_id: str,
        target_record_id: str,
        title: str,
    ) -> str:
        work_type = self._text(work_type) or "maintenance"
        if target_record_id:
            return f"{work_type}:target:{target_record_id}"
        if source_record_id:
            return f"{work_type}:source:{source_record_id}"
        if active_item_id:
            return f"{work_type}:active:{active_item_id}"
        seed = self._json([work_type, self._text(title)])
        return f"{work_type}:generated:{uuid.uuid5(uuid.NAMESPACE_URL, seed).hex}"

    def _upsert_notice_identity_locked(
        self,
        conn: sqlite3.Connection,
        payload: dict[str, Any] | None,
        *,
        origin: str = "",
    ) -> dict[str, Any] | None:
        if not isinstance(payload, dict):
            return None
        payload, _ = self._canonicalize_legacy_change_notice_payload(payload)
        payload = payload if isinstance(payload, dict) else {}
        payload = normalize_notice_identity_payload(payload)
        notice_type = self._text(payload.get("notice_type"))
        if notice_type == "事件通告":
            work_type = "event"
        else:
            work_type = self._text(payload.get("work_type")) or "maintenance"
        active_item_id = self._text(payload.get("active_item_id"))
        source_record_id = canonical_source_record_id(payload)
        target_record_id = canonical_target_record_id(payload)
        record_id = self._text(payload.get("record_id"))
        if not (active_item_id or source_record_id or target_record_id):
            return None

        building_codes = payload.get("building_codes")
        if not isinstance(building_codes, list):
            building_codes = []
        title = self._text(payload.get("title") or payload.get("content"))
        reason = self._text(payload.get("reason"))
        source_app_token = self._text(payload.get("source_app_token"))
        source_table_id = self._text(payload.get("source_table_id"))
        target_app_token = self._text(payload.get("target_app_token"))
        target_table_id = self._text(payload.get("target_table_id"))
        start_time = self._text(payload.get("start_time") or payload.get("expected_time"))
        end_time = self._text(payload.get("end_time") or payload.get("fault_time"))
        status = self._text(payload.get("status"))
        origin = self._text(origin) or self._text(payload.get("origin"))
        existing_row = self._notice_identity_lookup_locked(
            conn,
            work_type=work_type,
            active_item_id=active_item_id,
            source_record_id=source_record_id,
            target_record_id=target_record_id,
        )
        existing = self._notice_identity_from_row(existing_row) if existing_row else {}
        existing_target_record_id = self._text(existing.get("target_record_id"))
        if is_local_record_id(existing_target_record_id):
            existing_target_record_id = ""
        if (
            payload.get("source_snapshot_authoritative")
            and not target_record_id
            and existing_target_record_id
            and self._text(existing.get("status")) in {"结束", "已结束"}
        ):
            return existing
        existing_source_record_id = self._text(existing.get("source_record_id"))
        existing_active_item_id = self._text(existing.get("active_item_id"))
        same_remote_identity = bool(
            (target_record_id and target_record_id == existing_target_record_id)
            or (
                source_record_id
                and source_record_id == existing_source_record_id
            )
        )
        if existing_active_item_id and (
            not active_item_id or same_remote_identity
        ):
            active_item_id = existing_active_item_id
            payload["active_item_id"] = active_item_id
        identity_id = self._text(existing.get("identity_id")) or self._notice_identity_id_for_payload(
            work_type=work_type,
            active_item_id=active_item_id,
            source_record_id=source_record_id,
            target_record_id=target_record_id,
            title=title,
        )
        now = time.time()
        created_at = float(existing.get("created_at") or now)
        old_payload = existing.get("payload") if isinstance(existing.get("payload"), dict) else {}
        merged_payload = dict(old_payload)
        merged_payload.update(dict(payload))
        if active_item_id:
            merged_payload["active_item_id"] = active_item_id
        values = {
            "work_type": work_type or existing.get("work_type", ""),
            "notice_type": notice_type or existing.get("notice_type", ""),
            "active_item_id": active_item_id or existing.get("active_item_id", ""),
            "source_app_token": source_app_token or existing.get("source_app_token", ""),
            "source_table_id": source_table_id or existing.get("source_table_id", ""),
            "source_record_id": source_record_id or existing.get("source_record_id", ""),
            "target_app_token": target_app_token or existing.get("target_app_token", ""),
            "target_table_id": target_table_id or existing.get("target_table_id", ""),
            "target_record_id": target_record_id or existing_target_record_id,
            "title": title or existing.get("title", ""),
            "reason": reason or existing.get("reason", ""),
            "building_codes": building_codes or existing.get("building_codes", []),
            "start_time": start_time or existing.get("start_time", ""),
            "end_time": end_time or existing.get("end_time", ""),
            "status": status or existing.get("status", ""),
            "origin": origin or existing.get("origin", ""),
        }
        conn.execute(
            """
            INSERT OR REPLACE INTO notice_identity_map(
                identity_id, work_type, notice_type, active_item_id,
                source_app_token, source_table_id, source_record_id,
                target_app_token, target_table_id, target_record_id,
                title, reason, building_codes_json, start_time, end_time,
                status, origin, payload_json, created_at, updated_at, deleted_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
            """,
            (
                identity_id,
                values["work_type"],
                values["notice_type"],
                values["active_item_id"],
                values["source_app_token"],
                values["source_table_id"],
                values["source_record_id"],
                values["target_app_token"],
                values["target_table_id"],
                values["target_record_id"],
                values["title"],
                values["reason"],
                self._json(values["building_codes"]),
                values["start_time"],
                values["end_time"],
                values["status"],
                values["origin"],
                self._json(merged_payload),
                created_at,
                now,
            ),
        )
        row = conn.execute(
            "SELECT * FROM notice_identity_map WHERE identity_id = ?",
            (identity_id,),
        ).fetchone()
        return self._notice_identity_from_row(row) if row else None

    def upsert_notice_identity(
        self, payload: dict[str, Any] | None, *, origin: str = ""
    ) -> dict[str, Any] | None:
        if not isinstance(payload, dict):
            return None
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                identity = self._upsert_notice_identity_locked(
                    conn,
                    payload,
                    origin=origin,
                )
                conn.commit()
                return identity

    def link_ding_maintenance_plan(self, payload: dict) -> bool:
        """Claim a verified pair without displacing a manual, withdrawn or competing binding."""
        source, target = canonical_source_record_id(payload), canonical_target_record_id(payload)
        if (payload.get('work_type') != 'maintenance' or not source or not target or source == target or
                is_local_record_id(source) or is_local_record_id(target)):
            return False
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            conn.execute("BEGIN IMMEDIATE")
            if conn.execute("""
                    SELECT 1 FROM json_documents WHERE namespace='notice_manual_binding_wait'
                    AND json_extract(payload_json,'$.state') IN ('pending','bound','attention_required')
                    AND (json_extract(payload_json,'$.payload.source_record_id')=?
                         OR json_extract(payload_json,'$.payload.target_record_id')=?) LIMIT 1
                    """, (source, target)).fetchone():
                return False
            rows = conn.execute("""SELECT * FROM notice_identity_map WHERE
                (source_record_id=? OR target_record_id=?)""", (source,target)).fetchall()
            if len(rows) > 1:
                return False
            for row in rows:
                old = self._notice_identity_from_row(row)
                if (row['deleted_at'] is not None or old['work_type'] != 'maintenance'
                        or (old['source_record_id'] and old['source_record_id'] != source)
                        or (old['target_record_id'] and old['target_record_id'] != target)
                        or (old['active_item_id'] and not old['target_record_id'])
                        or any(old[k] and old[k] != payload[k] for k in (
                            'source_app_token','source_table_id','target_app_token','target_table_id'))):
                    return False
            if any(r['source_record_id']==source and r['target_record_id']==target for r in rows):
                return True
            if not self._upsert_notice_identity_locked(conn, payload, origin='ding_maintenance'):
                return False
            conn.commit()
            return True

    def queue_manual_notice_binding(self, key: str, document: dict[str, Any]) -> dict[str, Any]:
        """Persist one pending binding per source; repeat clicks reuse it."""
        namespace = "notice_manual_binding_wait"
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            conn.execute("BEGIN IMMEDIATE")
            current = self._get_legacy_json_document_locked(conn, namespace, key)
            if current and current.get("state") in {"pending", "bound", "attention_required"}:
                if current.get("fingerprint") != document.get("fingerprint"):
                    raise ValueError("该计划已有其他目标通告等待核验，请先处理原关联。")
                return current
            conn.execute(
                "INSERT OR REPLACE INTO json_documents(namespace,key,payload_json,updated_at) VALUES (?,?,?,?)",
                (namespace, key, self._json(document), time.time()),
            )
            conn.commit()
            return dict(document)

    def list_due_manual_notice_bindings(self, now: float, limit: int = 3) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            rows = conn.execute(
                "SELECT key,payload_json FROM json_documents WHERE namespace=? "
                "AND json_extract(payload_json,'$.state') IN ('pending','bound','attention_required') "
                "AND COALESCE(CAST(json_extract(payload_json,'$.next_check_at') AS REAL),0)<=? "
                "ORDER BY COALESCE(CAST(json_extract(payload_json,'$.next_check_at') AS REAL),0),updated_at LIMIT ?",
                ('notice_manual_binding_wait', now, max(1, min(int(limit), 20))),
            ).fetchall()
        return [{'key': row['key'], 'payload': self._loads(row['payload_json'], {})} for row in rows]

    def update_manual_notice_binding(self, key: str, operation_id: str, changes: dict[str, Any]) -> bool:
        namespace = "notice_manual_binding_wait"
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            conn.execute("BEGIN IMMEDIATE")
            current = self._get_legacy_json_document_locked(conn, namespace, key)
            if (not current or current.get("operation_id") != operation_id
                    or current.get("state") not in {"pending", "attention_required", "bound"}):
                return False
            current.update(changes, updated_at=time.time())
            conn.execute("UPDATE json_documents SET payload_json=?,updated_at=? WHERE namespace=? AND key=?",
                         (self._json(current), time.time(), namespace, key))
            conn.commit()
            return True

    def cancel_pending_manual_notice_binding(self, key: str, operation_id: str, actor: str) -> bool:
        namespace = "notice_manual_binding_wait"
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            conn.execute("BEGIN IMMEDIATE")
            current = self._get_legacy_json_document_locked(conn, namespace, key)
            if (not current or current.get("operation_id") != operation_id or current.get("actor") != actor
                    or current.get("state") not in {"pending", "attention_required"}):
                return False
            current.update(state="cancelled", reason="用户选择了新的关联。", updated_at=time.time())
            conn.execute("UPDATE json_documents SET payload_json=?,updated_at=? WHERE namespace=? AND key=?",
                         (self._json(current), time.time(), namespace, key))
            conn.commit()
            return True

    def commit_manual_notice_binding(self, key: str, operation_id: str, payload: dict[str, Any]) -> bool:
        """Commit the identity and durable completion marker together."""
        namespace = "notice_manual_binding_wait"
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            conn.execute("BEGIN IMMEDIATE")
            current = self._get_legacy_json_document_locked(conn, namespace, key)
            if not current or current.get("operation_id") != operation_id or current.get("state") not in {"pending", "attention_required"}:
                return False
            source = canonical_source_record_id(payload)
            target = canonical_target_record_id(payload)
            work_type = self._text(payload.get("work_type"))
            for existing in (
                self._notice_identity_lookup_locked(conn, work_type=work_type, source_record_id=source),
                self._notice_identity_lookup_locked(conn, work_type=work_type, target_record_id=target),
            ):
                row = self._notice_identity_from_row(existing) if existing else {}
                if (row.get("source_record_id") and row["source_record_id"] != source or
                        row.get("target_record_id") and row["target_record_id"] != target):
                    raise ValueError("计划或目标通告已关联其他记录，需重新核对。")
            identity = self._upsert_notice_identity_locked(conn, payload, origin="manual_notice_binding")
            if not identity:
                raise ValueError("通告关联未保存。")
            current.update(state="bound", reason="关联已核验，正在更新显示。", updated_at=time.time())
            conn.execute("UPDATE json_documents SET payload_json=?,updated_at=? WHERE namespace=? AND key=?",
                         (self._json(current), time.time(), namespace, key))
            conn.commit()
            return True

    def resolve_notice_identity(
        self,
        *,
        work_type: str = "",
        active_item_id: str = "",
        source_record_id: str = "",
        target_record_id: str = "",
    ) -> dict[str, Any] | None:
        if not self.db_path.exists():
            return None
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                row = self._notice_identity_lookup_locked(
                    conn,
                    work_type=work_type,
                    active_item_id=active_item_id,
                    source_record_id=source_record_id,
                    target_record_id=target_record_id,
                )
        return self._notice_identity_from_row(row) if row else None

    def notice_sources_with_targets(self, work_type: str, source_ids: list[str]) -> set[str]:
        """Read only the indexed links needed by a planned-notice candidate page."""
        if not source_ids or not self.db_path.exists():
            return set()
        source_ids = list(dict.fromkeys(source_ids))
        found = set()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                for start in range(0, len(source_ids), 400):
                    batch = source_ids[start:start + 400]
                    placeholders = ",".join("?" for _ in batch)
                    rows = conn.execute(
                        "SELECT source_record_id FROM notice_identity_map WHERE deleted_at IS NULL "
                        "AND (work_type = ? OR work_type = '') AND target_record_id <> '' "
                        f"AND source_record_id IN ({placeholders})", (work_type, *batch))
                    found.update(row[0] for row in rows)
        return found

    def zhihang_change_notice_targets(self, app_token: str, table_id: str, source_ids: list[str]) -> dict[str, set[str]]:
        """Resolve both direct Zhihang bindings and notices also bound to a local plan."""
        if not source_ids or not self.db_path.exists():
            return {}
        targets: dict[str, set[str]] = {}
        source_ids = list(dict.fromkeys(source_ids))
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            for start in range(0, len(source_ids), 400):
                batch = source_ids[start:start + 400]
                requested = set(batch)
                placeholders = ','.join('?' for _ in batch)
                rows = conn.execute(f"""
                    SELECT source_record_id, source_app_token, source_table_id, target_record_id,
                           json_extract(payload_json, '$.zhihang_record_id') AS zhihang_id,
                           json_extract(payload_json, '$.zhihang_source_app_token') AS zhihang_app,
                           json_extract(payload_json, '$.zhihang_source_table_id') AS zhihang_table
                    FROM notice_identity_map
                    WHERE work_type = 'change' AND deleted_at IS NULL AND target_record_id <> ''
                      AND (source_record_id IN ({placeholders})
                           OR json_extract(payload_json, '$.zhihang_record_id') IN ({placeholders}))
                """, (*batch, *batch))
                for row in rows:
                    source, app, table = ((row['zhihang_id'], row['zhihang_app'], row['zhihang_table'])
                                          if row['zhihang_id'] else
                                          (row['source_record_id'], row['source_app_token'], row['source_table_id']))
                    target = row['target_record_id']
                    if (source in requested and app in (None, '', app_token) and table in (None, '', table_id)
                            and source != target and not is_local_record_id(target)):
                        targets.setdefault(source, set()).add(target)
        return targets

    def historical_plan_bindings(self, work_type: str) -> list[dict[str, Any]]:
        """Only persisted source-to-target links are evidence of a planned notice."""
        if not self.db_path.exists():
            return []
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            rows = conn.execute("""
                SELECT DISTINCT title, building_codes_json, source_record_id, notice_type,
                       json_extract(payload_json, '$.specialty') AS specialty,
                       json_extract(payload_json, '$.maintenance_cycle') AS maintenance_cycle
                FROM notice_identity_map WHERE work_type=? AND deleted_at IS NULL
                  AND source_record_id LIKE 'rec%' AND target_record_id LIKE 'rec%'
                  AND source_record_id <> target_record_id AND title <> ''
            """, (work_type,)).fetchall()
        return [dict(row) | {'building_codes': self._loads(row['building_codes_json'], [])} for row in rows]

    def list_notice_identities(
        self,
        *,
        include_deleted: bool = False,
        limit: int = 1000,
    ) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        limit = max(1, min(int(limit or 0), 5000))
        clauses = []
        if not include_deleted:
            clauses.append("deleted_at IS NULL")
        sql = "SELECT * FROM notice_identity_map"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY updated_at DESC LIMIT ?"
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(sql, (limit,)).fetchall()
        return [self._notice_identity_from_row(row) for row in rows]

    def index_active_notice_identities(self, items: list[dict]) -> dict[str, dict[str, list[dict]]]:
        columns = ('target_record_id', 'source_record_id', 'active_item_id')
        indexes: dict[str, dict[str, list[dict]]] = {column: {} for column in columns}
        if not items or not self.db_path.exists():
            return indexes
        with self._lock, self._operation_connection() as conn:
            self._ensure_schema_locked(conn)
            for column in columns:
                values = list({self._text(item.get(column)) for item in items} - {''})
                for offset in range(0, len(values), 300):
                    batch = values[offset:offset + 300]
                    placeholders = ','.join('?' for _ in batch)
                    for row in conn.execute(f'''SELECT work_type, target_record_id, source_record_id, active_item_id
                            FROM notice_identity_map
                            WHERE {column} IN ({placeholders}) AND deleted_at IS NULL
                            ORDER BY updated_at DESC''', batch):
                        indexes[column].setdefault(row[column], []).append(dict(row))
        return indexes

    def mark_notice_identity_deleted(
        self,
        *,
        work_type: str = "",
        active_item_id: str = "",
        source_record_id: str = "",
        target_record_id: str = "",
    ) -> bool:
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = self._notice_identity_lookup_locked(
                    conn,
                    work_type=work_type,
                    active_item_id=active_item_id,
                    source_record_id=source_record_id,
                    target_record_id=target_record_id,
                )
                if not row or (target_record_id and self._text(row["target_record_id"]) not in ("", target_record_id)):
                    return False
                now = time.time()
                conn.execute(
                    """
                    UPDATE notice_identity_map
                    SET deleted_at = ?, updated_at = ?
                    WHERE identity_id = ?
                    """,
                    (now, now, str(row["identity_id"] or "")),
                )
                conn.commit()
                return True

    def create_notice_undo_action(self, payload: dict[str, Any]) -> str:
        if not isinstance(payload, dict):
            return ""
        undo_id = self._text(payload.get("undo_id")) or uuid.uuid4().hex
        identity_key = self._text(payload.get("identity_key"))
        action_type = self._text(payload.get("action_type"))
        if not identity_key or not action_type:
            return ""
        now = time.time()
        created_at = undo_epoch(payload.get("created_at", now))
        expires_at = undo_epoch(payload.get("expires_at", created_at + DEFAULT_UNDO_LIFETIME))
        if not created_at or not expires_at:
            return ""
        status = self._text(payload.get("status")) or "available"
        scope = self._text(payload.get("scope"))
        work_type = self._text(payload.get("work_type"))
        notice_type = self._text(payload.get("notice_type"))
        active_item_id = self._text(payload.get("active_item_id"))
        source_record_id = self._text(payload.get("source_record_id"))
        target_record_id = self._text(payload.get("target_record_id"))
        title = self._text(payload.get("title"))
        stored_payload = dict(payload)
        stored_payload["undo_id"] = undo_id
        stored_payload["identity_key"] = identity_key
        stored_payload["status"] = status
        stored_payload["created_at"] = created_at
        stored_payload["updated_at"] = now
        stored_payload["expires_at"] = expires_at
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    UPDATE notice_undo_actions
                    SET status = 'superseded', updated_at = ?
                    WHERE identity_key = ? AND status = 'available'
                    """,
                    (now, identity_key),
                )
                conn.execute(
                    """
                    INSERT OR REPLACE INTO notice_undo_actions(
                        undo_id, identity_key, status, action_type, scope,
                        work_type, notice_type, active_item_id, source_record_id,
                        target_record_id, title, payload_json, error, created_at,
                        updated_at, applied_at, expires_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        undo_id,
                        identity_key,
                        status,
                        action_type,
                        scope,
                        work_type,
                        notice_type,
                        active_item_id,
                        source_record_id,
                        target_record_id,
                        title,
                        self._json(stored_payload),
                        self._text(payload.get("error")),
                        created_at,
                        now,
                        None,
                        expires_at,
                    ),
                )
                conn.commit()
        return undo_id

    def _notice_undo_from_row(self, row: sqlite3.Row) -> dict[str, Any]:
        payload = self._loads(str(row["payload_json"] or ""), {})
        payload = payload if isinstance(payload, dict) else {}
        payload.update(
            {
                "undo_id": str(row["undo_id"] or ""),
                "identity_key": str(row["identity_key"] or ""),
                "status": str(row["status"] or ""),
                "action_type": str(row["action_type"] or ""),
                "scope": str(row["scope"] or ""),
                "work_type": str(row["work_type"] or ""),
                "notice_type": str(row["notice_type"] or ""),
                "active_item_id": str(row["active_item_id"] or ""),
                "source_record_id": str(row["source_record_id"] or ""),
                "target_record_id": str(row["target_record_id"] or ""),
                "title": str(row["title"] or ""),
                "error": str(row["error"] or ""),
                "created_at": undo_epoch(row["created_at"]),
                "updated_at": undo_epoch(row["updated_at"]),
                "applied_at": undo_epoch(row["applied_at"]),
                "expires_at": undo_epoch(row["expires_at"]),
            }
        )
        return payload

    def get_notice_undo_action(self, undo_id: str) -> dict[str, Any] | None:
        undo_id = self._text(undo_id)
        if not undo_id or not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT *
                    FROM notice_undo_actions
                    WHERE undo_id = ?
                    """,
                    (undo_id,),
                ).fetchone()
        return self._notice_undo_from_row(row) if row else None

    def bind_notice_undo_target(self, undo_id: str, target_record_id: str) -> bool:
        undo_id = self._text(undo_id)
        target_record_id = self._text(target_record_id)
        if not undo_id or not target_record_id:
            return False
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT payload_json FROM notice_undo_actions WHERE undo_id = ?",
                    (undo_id,),
                ).fetchone()
                if not row:
                    return False
                payload = self._loads(str(row["payload_json"] or ""), {})
                payload = payload if isinstance(payload, dict) else {}
                payload["target_record_id"] = target_record_id
                context = payload.get("context")
                if isinstance(context, dict):
                    context["target_record_id"] = target_record_id
                    context["record_id"] = target_record_id
                conn.execute(
                    """
                    UPDATE notice_undo_actions
                    SET target_record_id = ?, payload_json = ?, updated_at = ?
                    WHERE undo_id = ?
                    """,
                    (target_record_id, self._json(payload), time.time(), undo_id),
                )
                conn.commit()
        return True

    def list_notice_undo_actions(
        self,
        *,
        status: str = "available",
        scope: str = "",
        action_type: str = "",
        job_id: str = "",
        created_after: float = 0,
        include_expired: bool = False,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        status = self._text(status) or "available"
        scope = self._text(scope)
        action_type = self._text(action_type).lower()
        created_after = max(0.0, float(created_after or 0))
        now = time.time()
        clauses = ["status = ?"]
        params: list[Any] = [status]
        if scope:
            clauses.append("(scope = ? OR scope = 'ALL' OR scope = '')")
            params.append(scope)
        if action_type:
            clauses.append("action_type = ?")
            params.append(action_type)
        if job_id:
            clauses.append("json_extract(payload_json, '$.job_id') = ?")
            params.append(self._text(job_id))
        if created_after:
            clauses.append("undo_epoch(created_at) BETWEEN ? AND ?")
            params.extend((created_after, now))
        if not include_expired:
            clauses.append("undo_epoch(expires_at) > ?")
            params.append(now)
        params.append(max(1, min(1000, int(limit or 200))))
        where_sql = " AND ".join(clauses)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.create_function("undo_epoch", 1, undo_epoch, deterministic=True)
                rows = conn.execute(
                    f"""
                    SELECT *
                    FROM notice_undo_actions
                    WHERE {where_sql}
                    ORDER BY undo_epoch(created_at) DESC
                    LIMIT ?
                    """,
                    tuple(params),
                ).fetchall()
        return [self._notice_undo_from_row(row) for row in rows]

    def mark_notice_undo_action(
        self,
        undo_id: str,
        status: str,
        *,
        error: str = "",
        payload_patch: dict[str, Any] | None = None,
        related_actions: dict[str, dict[str, Any]] | None = None,
    ) -> bool:
        undo_id = self._text(undo_id)
        status = self._text(status)
        if not undo_id or not status:
            return False
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                patches = {**(related_actions or {}), undo_id: payload_patch}
                updates = []
                for current_id, current_patch in patches.items():
                    row = conn.execute(
                        "SELECT payload_json FROM notice_undo_actions WHERE undo_id = ?",
                        (current_id,),
                    ).fetchone()
                    if not row:
                        return False
                    payload = self._loads(str(row["payload_json"] or ""), {})
                    payload = payload if isinstance(payload, dict) else {}
                    if isinstance(current_patch, dict):
                        payload.update(current_patch)
                    payload.update(status=status, updated_at=now, error=self._text(error))
                    updates.append((status, self._text(error), self._json(payload), now,
                                    now if status == "undone" else None, current_id))
                conn.executemany(
                    """
                    UPDATE notice_undo_actions
                    SET status = ?, error = ?, payload_json = ?, updated_at = ?,
                        applied_at = COALESCE(?, applied_at)
                    WHERE undo_id = ?
                    """,
                    updates,
                )
                conn.commit()
        return True

    def cleanup_notice_undo_actions(self, *, retain_days: int = 7) -> int:
        if not self.db_path.exists():
            return 0
        cutoff = time.time() - max(1, int(retain_days or 7)) * 24 * 60 * 60
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    DELETE FROM notice_undo_actions
                    WHERE updated_at < ?
                       OR (status = 'available' AND expires_at < ?)
                    """,
                    (cutoff, time.time()),
                )
                conn.commit()
                return int(cursor.rowcount or 0)

    def replace_qt_active_items_from_payload(
        self,
        payload: dict[str, Any] | None,
        *,
        delete_missing: bool = False,
    ) -> dict[str, Any]:
        """Merge a Qt UI snapshot into the canonical active-item table.

        Qt snapshots can be older than portal/outbox writes. Missing snapshot
        rows are therefore not deletions by default, and snapshot data may only
        update Qt-owned rows. Explicit end/delete paths use delete_qt_active_item.
        """
        payload = payload if isinstance(payload, dict) else {}
        sections = ("event", "other")
        raw_items: list[dict[str, Any]] = []
        now = time.time()
        for section in sections:
            section_items = payload.get(section, [])
            if not isinstance(section_items, list):
                continue
            for sort_order, entry in enumerate(section_items):
                if not isinstance(entry, dict):
                    continue
                data = entry.get("data")
                if not isinstance(data, dict):
                    continue
                data, _ = self._canonicalize_legacy_change_notice_payload(data)
                data = data if isinstance(data, dict) else {}
                normalized = normalize_notice_identity_payload(data)
                active_item_id = self._qt_active_item_key(normalized)
                if not active_item_id:
                    continue
                normalized.setdefault("active_item_id", active_item_id)
                if self._text(normalized.get("active_item_id")) != active_item_id:
                    normalized["active_item_id"] = active_item_id
                notice_type = self._text(normalized.get("notice_type"))
                origin = self._text(normalized.get("origin"))
                if not origin and bool(normalized.get("lan_created_from_portal")):
                    origin = "portal"
                raw_items.append(
                    {
                        "active_item_id": active_item_id,
                        "record_id": canonical_target_record_id(normalized),
                        "notice_type": notice_type,
                        "section": self._normalize_qt_active_section(section),
                        "sort_order": int(sort_order),
                        "origin": origin,
                        "payload": normalized,
                        "updated_at": now,
                        "deleted_at": None,
                    }
                )
        rows: list[tuple[str, str, str, str, int, str, str, float]] = []
        identity_payloads: list[tuple[dict[str, Any], str]] = []
        seen: set[str] = set()
        for item in raw_items:
            active_item_id = self._text(item.get("active_item_id"))
            if not active_item_id:
                continue
            normalized = normalize_notice_identity_payload(
                item.get("payload") if isinstance(item.get("payload"), dict) else {}
            )
            normalized["active_item_id"] = active_item_id
            record_id = self._text(item.get("record_id")) or canonical_target_record_id(normalized)
            if record_id:
                normalized.setdefault("target_record_id", record_id)
                normalized.setdefault("record_id", record_id)
            seen.add(active_item_id)
            origin = self._text(item.get("origin"))
            identity_payloads.append((dict(normalized), origin))
            rows.append(
                (
                    active_item_id,
                    record_id,
                    self._text(item.get("notice_type")),
                    self._normalize_qt_active_section(self._text(item.get("section"))),
                    int(item.get("sort_order") or 0),
                    origin,
                    self._json(normalized),
                    now,
                )
            )
        applied = 0
        preserved = 0
        deleted = 0
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                for row, (identity_payload, identity_origin) in zip(
                    rows, identity_payloads
                ):
                    cursor = conn.execute(
                        """
                        INSERT INTO qt_active_items(
                            active_item_id, record_id, notice_type, section, sort_order,
                            origin, payload_json, updated_at, deleted_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL)
                        ON CONFLICT(active_item_id) DO UPDATE SET
                            record_id = excluded.record_id,
                            notice_type = excluded.notice_type,
                            section = excluded.section,
                            sort_order = excluded.sort_order,
                            origin = excluded.origin,
                            payload_json = excluded.payload_json,
                            updated_at = excluded.updated_at,
                            deleted_at = NULL
                        WHERE qt_active_items.deleted_at IS NULL
                          AND COALESCE(qt_active_items.origin, '') IN ('', 'qt')
                        """,
                        row,
                    )
                    if int(cursor.rowcount or 0) > 0:
                        applied += 1
                        self._upsert_notice_identity_locked(
                            conn,
                            identity_payload,
                            origin=identity_origin,
                        )
                    else:
                        preserved += 1
                if delete_missing:
                    if seen:
                        placeholders = ",".join("?" for _ in seen)
                        cursor = conn.execute(
                            f"""
                            UPDATE qt_active_items
                            SET deleted_at = ?, updated_at = ?
                            WHERE deleted_at IS NULL
                              AND COALESCE(origin, '') IN ('', 'qt')
                              AND active_item_id NOT IN ({placeholders})
                            """,
                            (now, now, *sorted(seen)),
                        )
                    else:
                        cursor = conn.execute(
                            """
                            UPDATE qt_active_items
                            SET deleted_at = ?, updated_at = ?
                            WHERE deleted_at IS NULL
                              AND COALESCE(origin, '') IN ('', 'qt')
                            """,
                            (now, now),
                        )
                    deleted = int(cursor.rowcount or 0)
                conn.commit()
        return {
            "upserted": applied,
            "active": len(seen),
            "deduped": max(0, len(raw_items) - len(rows)),
            "preserved": preserved,
            "deleted": deleted,
            "updated_at": now,
        }

    def qt_active_items_stats(self) -> dict[str, Any]:
        if not self.db_path.exists():
            return {"active": 0, "deleted": 0, "by_notice_type": {}, "checked_at": time.time()}
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT
                        SUM(CASE WHEN deleted_at IS NULL THEN 1 ELSE 0 END) AS active_count,
                        SUM(CASE WHEN deleted_at IS NULL THEN 0 ELSE 1 END) AS deleted_count
                    FROM qt_active_items
                    """
                ).fetchone()
                type_rows = conn.execute(
                    """
                    SELECT notice_type, COUNT(*) AS count
                    FROM qt_active_items
                    WHERE deleted_at IS NULL
                    GROUP BY notice_type
                    """
                ).fetchall()
        return {
            "active": int(rows["active_count"] or 0) if rows else 0,
            "deleted": int(rows["deleted_count"] or 0) if rows else 0,
            "by_notice_type": {
                str(row["notice_type"] or ""): int(row["count"] or 0)
                for row in type_rows
            },
            "checked_at": time.time(),
        }

    def qt_active_items_meta(self) -> dict[str, Any]:
        if not self.db_path.exists():
            return {"active": 0, "deleted": 0, "updated_at": 0.0}
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT
                        SUM(CASE WHEN deleted_at IS NULL THEN 1 ELSE 0 END) AS active_count,
                        SUM(CASE WHEN deleted_at IS NULL THEN 0 ELSE 1 END) AS deleted_count,
                        MAX(updated_at) AS max_updated_at
                    FROM qt_active_items
                    """
                ).fetchone()
        return {
            "active": int(row["active_count"] or 0) if row else 0,
            "deleted": int(row["deleted_count"] or 0) if row else 0,
            "updated_at": float(row["max_updated_at"] or 0) if row else 0.0,
        }

    def upsert_clipboard_candidate(
        self,
        candidate_id: str,
        *,
        content: str,
        payload: dict[str, Any] | None = None,
        status: str = "pending",
        source_event_id: int | None = None,
    ) -> bool:
        candidate_id = self._text(candidate_id)
        if not candidate_id:
            return False
        now = time.time()
        normalized = dict(payload or {})
        normalized.setdefault("candidate_id", candidate_id)
        normalized.setdefault("content", str(content or ""))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT OR REPLACE INTO clipboard_candidates(
                        candidate_id, status, content, payload_json, source_event_id, created_at, updated_at
                    )
                    VALUES (
                        ?,
                        ?,
                        ?,
                        ?,
                        ?,
                        COALESCE((SELECT created_at FROM clipboard_candidates WHERE candidate_id = ?), ?),
                        ?
                    )
                    """,
                    (
                        candidate_id,
                        self._text(status) or "pending",
                        str(content or ""),
                        self._json(normalized),
                        int(source_event_id or 0) if source_event_id is not None else None,
                        candidate_id,
                        now,
                        now,
                    ),
                )
                conn.commit()
        return True

    def list_clipboard_candidates(
        self, *, status: str = "pending", limit: int = 100
    ) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        limit = max(1, min(int(limit or 100), 500))
        status = self._text(status)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                if status:
                    rows = conn.execute(
                        """
                        SELECT candidate_id, status, content, payload_json, source_event_id, created_at, updated_at
                        FROM clipboard_candidates
                        WHERE status = ?
                        ORDER BY updated_at ASC
                        LIMIT ?
                        """,
                        (status, limit),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT candidate_id, status, content, payload_json, source_event_id, created_at, updated_at
                        FROM clipboard_candidates
                        ORDER BY updated_at ASC
                        LIMIT ?
                        """,
                        (limit,),
                    ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            result.append(
                {
                    "candidate_id": str(row["candidate_id"] or ""),
                    "status": str(row["status"] or ""),
                    "content": str(row["content"] or ""),
                    "payload": payload if isinstance(payload, dict) else {},
                    "source_event_id": int(row["source_event_id"] or 0),
                    "created_at": float(row["created_at"] or 0),
                    "updated_at": float(row["updated_at"] or 0),
                }
            )
        return result

    def mark_clipboard_candidate(
        self, candidate_id: str, status: str, *, payload: dict[str, Any] | None = None
    ) -> bool:
        candidate_id = self._text(candidate_id)
        status = self._text(status)
        if not candidate_id or not status or not self.db_path.exists():
            return False
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                current = conn.execute(
                    "SELECT payload_json FROM clipboard_candidates WHERE candidate_id = ?",
                    (candidate_id,),
                ).fetchone()
                if not current:
                    return False
                current_payload = self._loads(str(current["payload_json"] or ""), {})
                if not isinstance(current_payload, dict):
                    current_payload = {}
                if isinstance(payload, dict):
                    current_payload.update(payload)
                cursor = conn.execute(
                    """
                    UPDATE clipboard_candidates
                    SET status = ?, payload_json = ?, updated_at = ?
                    WHERE candidate_id = ?
                    """,
                    (status, self._json(current_payload), now, candidate_id),
                )
                conn.commit()
                return bool(cursor.rowcount)

    def cleanup_clipboard_candidates(
        self,
        *,
        done_retention_seconds: int = 3 * 24 * 3600,
        pending_retention_seconds: int = 7 * 24 * 3600,
        max_delete: int = 1000,
    ) -> dict[str, int]:
        done_retention_seconds = max(60, int(done_retention_seconds or 0))
        pending_retention_seconds = max(60, int(pending_retention_seconds or 0))
        max_delete = max(1, min(int(max_delete or 1000), 50_000))
        now = time.time()
        removed_terminal = 0
        removed_pending = 0
        terminal_statuses = {"done", "failed", "cancelled", "ignored", "skipped"}
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT candidate_id, status, updated_at
                    FROM clipboard_candidates
                    ORDER BY updated_at ASC
                    LIMIT ?
                    """,
                    (max_delete,),
                ).fetchall()
                for row in rows:
                    status = self._text(row["status"])
                    updated_at = float(row["updated_at"] or 0)
                    retention = (
                        done_retention_seconds
                        if status in terminal_statuses
                        else pending_retention_seconds
                    )
                    if updated_at and now - updated_at < retention:
                        continue
                    conn.execute(
                        "DELETE FROM clipboard_candidates WHERE candidate_id = ?",
                        (str(row["candidate_id"] or ""),),
                    )
                    if status in terminal_statuses:
                        removed_terminal += 1
                    else:
                        removed_pending += 1
                conn.commit()
        return {
            "removed_terminal": removed_terminal,
            "removed_pending": removed_pending,
            "removed_total": removed_terminal + removed_pending,
        }

    def upsert_dialog_session(
        self,
        session_id: str,
        *,
        session_type: str,
        payload: dict[str, Any] | None = None,
        status: str = "pending",
    ) -> bool:
        session_id = self._text(session_id)
        if not session_id:
            return False
        now = time.time()
        normalized = dict(payload or {})
        normalized.setdefault("session_id", session_id)
        normalized.setdefault("session_type", str(session_type or "generic"))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT OR REPLACE INTO dialog_sessions(
                        session_id, session_type, status, payload_json, created_at, updated_at
                    )
                    VALUES (
                        ?,
                        ?,
                        ?,
                        ?,
                        COALESCE((SELECT created_at FROM dialog_sessions WHERE session_id = ?), ?),
                        ?
                    )
                    """,
                    (
                        session_id,
                        str(session_type or "generic"),
                        self._text(status) or "pending",
                        self._json(normalized),
                        session_id,
                        now,
                        now,
                    ),
                )
                conn.commit()
        return True

    def get_dialog_session(self, session_id: str) -> dict[str, Any] | None:
        session_id = self._text(session_id)
        if not session_id or not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT session_id, session_type, status, payload_json, created_at, updated_at
                    FROM dialog_sessions
                    WHERE session_id = ?
                    """,
                    (session_id,),
                ).fetchone()
        if not row:
            return None
        payload = self._loads(str(row["payload_json"] or ""), {})
        return {
            "session_id": str(row["session_id"] or ""),
            "session_type": str(row["session_type"] or ""),
            "status": str(row["status"] or ""),
            "payload": payload if isinstance(payload, dict) else {},
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    def list_dialog_sessions(
        self, *, status: str = "pending", limit: int = 100
    ) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        limit = max(1, min(int(limit or 100), 500))
        status = self._text(status)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                if status:
                    rows = conn.execute(
                        """
                        SELECT session_id, session_type, status, payload_json, created_at, updated_at
                        FROM dialog_sessions
                        WHERE status = ?
                        ORDER BY updated_at ASC
                        LIMIT ?
                        """,
                        (status, limit),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT session_id, session_type, status, payload_json, created_at, updated_at
                        FROM dialog_sessions
                        ORDER BY updated_at ASC
                        LIMIT ?
                        """,
                        (limit,),
                    ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            result.append(
                {
                    "session_id": str(row["session_id"] or ""),
                    "session_type": str(row["session_type"] or ""),
                    "status": str(row["status"] or ""),
                    "payload": payload if isinstance(payload, dict) else {},
                    "created_at": float(row["created_at"] or 0),
                    "updated_at": float(row["updated_at"] or 0),
                }
            )
        return result

    def mark_dialog_session(
        self, session_id: str, status: str, *, payload: dict[str, Any] | None = None
    ) -> bool:
        session_id = self._text(session_id)
        status = self._text(status)
        if not session_id or not status or not self.db_path.exists():
            return False
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                current = conn.execute(
                    "SELECT payload_json FROM dialog_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                if not current:
                    return False
                current_payload = self._loads(str(current["payload_json"] or ""), {})
                if not isinstance(current_payload, dict):
                    current_payload = {}
                if isinstance(payload, dict):
                    current_payload.update(payload)
                cursor = conn.execute(
                    """
                    UPDATE dialog_sessions
                    SET status = ?, payload_json = ?, updated_at = ?
                    WHERE session_id = ?
                    """,
                    (status, self._json(current_payload), now, session_id),
                )
                conn.commit()
                return bool(cursor.rowcount)

    def cleanup_dialog_sessions(
        self,
        *,
        done_retention_seconds: int = 3 * 24 * 3600,
        pending_retention_seconds: int = 7 * 24 * 3600,
        max_delete: int = 1000,
    ) -> dict[str, int]:
        done_retention_seconds = max(60, int(done_retention_seconds or 0))
        pending_retention_seconds = max(60, int(pending_retention_seconds or 0))
        max_delete = max(1, min(int(max_delete or 1000), 5000))
        now = time.time()
        removed_terminal = 0
        removed_pending = 0
        terminal_statuses = {"completed", "done", "failed", "cancelled", "expired"}
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT session_id, status, updated_at
                    FROM dialog_sessions
                    ORDER BY updated_at ASC
                    LIMIT ?
                    """,
                    (max_delete,),
                ).fetchall()
                for row in rows:
                    status = self._text(row["status"])
                    updated_at = float(row["updated_at"] or 0)
                    retention = (
                        done_retention_seconds
                        if status in terminal_statuses
                        else pending_retention_seconds
                    )
                    if updated_at and now - updated_at < retention:
                        continue
                    conn.execute(
                        "DELETE FROM dialog_sessions WHERE session_id = ?",
                        (str(row["session_id"] or ""),),
                    )
                    if status in terminal_statuses:
                        removed_terminal += 1
                    else:
                        removed_pending += 1
                conn.commit()
        return {
            "removed_terminal": removed_terminal,
            "removed_pending": removed_pending,
            "removed_total": removed_terminal + removed_pending,
        }

    def get_settings(self) -> dict[str, Any] | None:
        if not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    "SELECT key, value_json FROM settings ORDER BY key ASC"
                ).fetchall()
        if not rows:
            return None
        result: dict[str, Any] = {}
        for row in rows:
            result[str(row["key"] or "")] = self._loads(
                str(row["value_json"] or ""), None
            )
        return result

    def put_settings(self, values: dict[str, Any]) -> None:
        if not isinstance(values, dict):
            return
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                now = time.time()
                for key, value in values.items():
                    text_key = self._text(key)
                    if not text_key:
                        continue
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO settings(key, value_json, updated_at)
                        VALUES (?, ?, ?)
                        """,
                        (text_key, self._json(value), now),
                    )
                conn.commit()

    @staticmethod
    def _signature_link_token_hash(token: str) -> str:
        return hashlib.sha256(str(token or "").encode("utf-8")).hexdigest()

    def create_signature_link_token(
        self,
        *,
        record_id: str,
        created_by: str = "",
        ttl_seconds: int = 3600,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        record_id = self._text(record_id)
        if not record_id:
            raise ValueError("签名链接缺少人员记录 ID。")
        ttl_seconds = max(300, min(int(ttl_seconds or 3600), 24 * 3600))
        token = secrets.token_urlsafe(32)
        token_hash = self._signature_link_token_hash(token)
        now = time.time()
        expires_at = now + ttl_seconds
        token_id = uuid.uuid4().hex
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "DELETE FROM signature_link_tokens WHERE expires_at < ?",
                    (now - 24 * 3600,),
                )
                conn.execute(
                    """
                    INSERT INTO signature_link_tokens(
                        token_id, record_id, token_hash, created_by,
                        payload_json, created_at, expires_at, used_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, NULL)
                    """,
                    (
                        token_id,
                        record_id,
                        token_hash,
                        self._text(created_by),
                        self._json(payload or {}),
                        now,
                        expires_at,
                    ),
                )
                conn.commit()
        return {
            "token_id": token_id,
            "record_id": record_id,
            "token": token,
            "expires_at": expires_at,
            "created_at": now,
        }

    def validate_signature_link_token(self, *, record_id: str, token: str) -> bool:
        record_id = self._text(record_id)
        token = str(token or "").strip()
        if not record_id or not token:
            return False
        token_hash = self._signature_link_token_hash(token)
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT 1
                    FROM signature_link_tokens
                    WHERE record_id = ?
                      AND token_hash = ?
                      AND expires_at >= ?
                      AND used_at IS NULL
                    """,
                    (record_id, token_hash, now),
                ).fetchone()
        return row is not None

    def consume_signature_link_token(self, record_id: str, token: str) -> bool:
        record_id = self._text(record_id)
        token = str(token or "").strip()
        if not record_id or not token:
            return False
        token_hash = self._signature_link_token_hash(token)
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                cursor = conn.execute(
                    """
                    UPDATE signature_link_tokens
                    SET used_at = ?
                    WHERE record_id = ?
                      AND token_hash = ?
                      AND expires_at >= ?
                      AND used_at IS NULL
                    """,
                    (now, record_id, token_hash, now),
                )
                consumed = cursor.rowcount == 1
                conn.commit()
        return consumed

    def release_signature_link_token(self, record_id: str, token: str) -> bool:
        record_id = self._text(record_id)
        token = str(token or "").strip()
        if not record_id or not token:
            return False
        token_hash = self._signature_link_token_hash(token)
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                cursor = conn.execute(
                    """
                    UPDATE signature_link_tokens
                    SET used_at = NULL
                    WHERE record_id = ?
                      AND token_hash = ?
                      AND expires_at >= ?
                      AND used_at IS NOT NULL
                    """,
                    (record_id, token_hash, now),
                )
                released = cursor.rowcount == 1
                conn.commit()
        return released

    def mark_signature_link_token_used(self, *, record_id: str, token: str) -> None:
        record_id = self._text(record_id)
        token = str(token or "").strip()
        if not record_id or not token:
            return
        token_hash = self._signature_link_token_hash(token)
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    UPDATE signature_link_tokens
                    SET used_at = COALESCE(used_at, ?)
                    WHERE record_id = ? AND token_hash = ? AND expires_at >= ?
                    """,
                    (now, record_id, token_hash, now),
                )
                conn.commit()

    def create_mop_signature_usage_confirmation(
        self,
        *,
        scope: str,
        notice_key: str,
        role: str,
        signer_record_id: str,
        signer_open_id: str,
        signer_name: str = "",
        requested_by_openid: str = "",
        requested_by_name: str = "",
        ttl_seconds: int = 7 * 24 * 3600,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        role = self._text(role)
        signer_record_id = self._text(signer_record_id)
        signer_open_id = self._text(signer_open_id)
        if role not in {"implementer", "auditor", "inspector"}:
            raise ValueError("签名确认角色无效。")
        if not signer_record_id or not signer_open_id:
            raise ValueError("签名确认缺少人员信息。")
        ttl_seconds = max(1, min(int(ttl_seconds or 0), 7 * 24 * 3600))
        token = secrets.token_urlsafe(32)
        token_hash = self._signature_link_token_hash(token)
        confirmation_id = uuid.uuid4().hex
        now = time.time()
        expires_at = now + ttl_seconds
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO mop_signature_usage_confirmations(
                        confirmation_id, scope, notice_key, role,
                        signer_record_id, signer_open_id, signer_name,
                        requested_by_openid, requested_by_name, status,
                        token_hash, payload_json, created_at, expires_at, confirmed_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, NULL)
                    """,
                    (
                        confirmation_id,
                        self._text(scope),
                        self._text(notice_key),
                        role,
                        signer_record_id,
                        signer_open_id,
                        self._text(signer_name),
                        self._text(requested_by_openid),
                        self._text(requested_by_name),
                        token_hash,
                        self._json(payload or {}),
                        now,
                        expires_at,
                    ),
                )
                conn.commit()
        return {
            "confirmation_id": confirmation_id,
            "token": token,
            "expires_at": expires_at,
            "created_at": now,
        }

    def _mop_signature_usage_result(self, row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
        result = dict(row)
        result["payload"] = self._loads(self._text(result.get("payload_json")), {})
        return result

    def get_mop_signature_usage_confirmation(self, *, token: str, allow_expired: bool = False) -> dict[str, Any]:
        token_hash = self._signature_link_token_hash(token)
        if not token_hash:
            raise ValueError("签名确认链接无效。")
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT * FROM mop_signature_usage_confirmations
                    WHERE token_hash = ?
                    """,
                    (token_hash,),
                ).fetchone()
        if not row:
            raise ValueError("签名确认链接无效或已过期。")
        status = self._text(row["status"]) or "pending"
        from .feishu_card_lifetime import expired
        if not allow_expired and status == "pending" and expired(row['created_at'], deadline=row['expires_at'], now=now):
            raise ValueError("签名确认链接已过期。")
        return self._mop_signature_usage_result(row)

    def decide_mop_signature_usage(self, *, token: str, decision: str,
                                   expected_signer: str = '', confirmation_id: str = '') -> dict[str, Any]:
        decision_text = self._text(decision).lower()
        if decision_text in {"confirm", "confirmed", "approve", "approved", "yes", "allow"}:
            final_status = "confirmed"
        elif decision_text in {"reject", "rejected", "deny", "denied", "no", "refuse"}:
            final_status = "rejected"
        else:
            raise ValueError("签名使用确认动作无效。")
        token_hash = self._signature_link_token_hash(token)
        if not token_hash:
            raise ValueError("签名确认链接无效。")
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    """
                    SELECT * FROM mop_signature_usage_confirmations
                    WHERE token_hash = ?
                    """,
                    (token_hash,),
                ).fetchone()
                if not row:
                    conn.rollback()
                    raise ValueError("签名确认链接无效或已过期。")
                if (expected_signer and row['signer_open_id'] != expected_signer
                        or confirmation_id and row['confirmation_id'] != confirmation_id):
                    conn.rollback()
                    raise ValueError('签名确认不属于当前人员或原卡片。')
                current_status = self._text(row["status"]) or "pending"
                from .feishu_card_lifetime import expired
                if current_status == "pending" and expired(row['created_at'], deadline=row['expires_at'], now=now):
                    conn.rollback()
                    raise ValueError("签名确认链接已过期。")
                if current_status == "pending":
                    conn.execute(
                        """
                        UPDATE mop_signature_usage_confirmations
                        SET status = ?, confirmed_at = COALESCE(confirmed_at, ?)
                        WHERE status = 'pending'
                          AND scope = ?
                          AND notice_key = ?
                          AND signer_record_id = ?
                          AND requested_by_openid = ?
                          AND signer_open_id = ?
                          AND expires_at > ? AND created_at > ?
                        """,
                        (
                            final_status,
                            now,
                            self._text(row["scope"]),
                            self._text(row["notice_key"]),
                            self._text(row["signer_record_id"]),
                            self._text(row["requested_by_openid"]),
                            self._text(row['signer_open_id']), now, now - 7 * 24 * 3600,
                        ),
                    )
                conn.commit()
        result = self._mop_signature_usage_result(row)
        result["status"] = current_status if current_status != "pending" else final_status
        result["confirmed_at"] = result.get("confirmed_at") or now
        return result

    def confirm_mop_signature_usage(self, *, token: str) -> dict[str, Any]:
        return self.decide_mop_signature_usage(token=token, decision="confirmed")

    def reject_mop_signature_usage(self, *, token: str) -> dict[str, Any]:
        return self.decide_mop_signature_usage(token=token, decision="rejected")

    def mop_signature_usage_statuses(self, *, scope: str, notice_key: str, requested_by_openid: str) -> dict[str, str]:
        """Latest unexpired receipt per signer for one operator and notice."""
        owner = self._text(requested_by_openid)
        if not owner or not self._text(notice_key):
            return {}
        with self._lock, self._operation_connection() as conn:
            self._ensure_schema_locked(conn)
            rows = conn.execute(
                """SELECT signer_record_id, status FROM mop_signature_usage_confirmations
                   WHERE scope=? AND notice_key=? AND requested_by_openid=? AND expires_at>=?
                   ORDER BY created_at DESC""",
                (self._text(scope), self._text(notice_key), owner, time.time()),
            )
            statuses = {}
            for row in rows:
                statuses.setdefault(row["signer_record_id"], self._text(row["status"]))
            return statuses

    def mop_signature_usage_status(
        self,
        *,
        scope: str,
        notice_key: str,
        signer_record_id: str,
        requested_by_openid: str = "",
    ) -> str:
        signer_record_id = self._text(signer_record_id)
        if not signer_record_id:
            return ""
        now = time.time()
        clauses = [
            "scope = ?",
            "notice_key = ?",
            "signer_record_id = ?",
            "expires_at >= ?",
        ]
        params: list[Any] = [
            self._text(scope),
            self._text(notice_key),
            signer_record_id,
            now,
        ]
        if self._text(requested_by_openid):
            clauses.append("requested_by_openid = ?")
            params.append(self._text(requested_by_openid))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    f"""
                    SELECT status FROM mop_signature_usage_confirmations
                    WHERE {' AND '.join(clauses)}
                    ORDER BY created_at DESC
                    LIMIT 1
                    """,
                    params,
                ).fetchone()
        return self._text(row["status"]) if row else ""

    def has_confirmed_mop_signature_usage(
        self,
        *,
        scope: str,
        notice_key: str,
        signer_record_id: str,
        requested_by_openid: str = "",
    ) -> bool:
        signer_record_id = self._text(signer_record_id)
        if not signer_record_id:
            return False
        now = time.time()
        clauses = [
            "scope = ?",
            "notice_key = ?",
            "signer_record_id = ?",
            "status = 'confirmed'",
            "expires_at >= ?",
        ]
        params: list[Any] = [
            self._text(scope),
            self._text(notice_key),
            signer_record_id,
            now,
        ]
        if self._text(requested_by_openid):
            clauses.append("requested_by_openid = ?")
            params.append(self._text(requested_by_openid))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    f"""
                    SELECT confirmation_id FROM mop_signature_usage_confirmations
                    WHERE {' AND '.join(clauses)}
                    ORDER BY confirmed_at DESC
                    LIMIT 1
                    """,
                    params,
                ).fetchone()
        return bool(row)

    def create_mop_temporary_signature_session(
        self,
        *,
        scope: str,
        notice_key: str,
        role: str,
        display_name: str,
        recipient_open_ids: list[str],
        created_by: str = "",
        ttl_seconds: int = 3600,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        role = self._text(role)
        if role not in {"implementer", "auditor", "inspector"}:
            raise ValueError("临时签名角色无效。")
        display_name = self._text(display_name) or "临时人员"
        ttl_seconds = max(300, min(int(ttl_seconds or 3600), 24 * 3600))
        token = secrets.token_urlsafe(32)
        token_hash = self._signature_link_token_hash(token)
        temp_id = uuid.uuid4().hex
        now = time.time()
        expires_at = now + ttl_seconds
        recipients = [
            self._text(item)
            for item in (recipient_open_ids or [])
            if self._text(item)
        ]
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "DELETE FROM mop_temporary_signature_sessions WHERE expires_at < ? AND status != 'signed'",
                    (now - 24 * 3600,),
                )
                conn.execute(
                    """
                    INSERT INTO mop_temporary_signature_sessions(
                        temp_id, scope, notice_key, role, display_name,
                        recipient_open_ids_json, status, token_hash, expires_at,
                        temporary_record_id, signature_file_token, created_by,
                        payload_json, created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?, '', '', ?, ?, ?, ?)
                    """,
                    (
                        temp_id,
                        self._text(scope),
                        self._text(notice_key),
                        role,
                        display_name,
                        self._json(recipients),
                        token_hash,
                        expires_at,
                        self._text(created_by),
                        self._json(payload or {}),
                        now,
                        now,
                    ),
                )
                conn.commit()
        return {
            "temp_id": temp_id,
            "token": token,
            "scope": self._text(scope),
            "notice_key": self._text(notice_key),
            "role": role,
            "display_name": display_name,
            "recipient_open_ids": recipients,
            "status": "pending",
            "expires_at": expires_at,
            "payload": dict(payload or {}),
            "created_at": now,
        }

    def _mop_temp_signature_from_row(self, row: sqlite3.Row) -> dict[str, Any]:
        payload = self._loads(str(row["payload_json"] or ""), {})
        recipients = self._loads(str(row["recipient_open_ids_json"] or "[]"), [])
        return {
            "temp_id": self._text(row["temp_id"]),
            "scope": self._text(row["scope"]),
            "notice_key": self._text(row["notice_key"]),
            "role": self._text(row["role"]),
            "display_name": self._text(row["display_name"]),
            "recipient_open_ids": recipients if isinstance(recipients, list) else [],
            "status": self._text(row["status"]),
            "expires_at": float(row["expires_at"] or 0),
            "temporary_record_id": self._text(row["temporary_record_id"]),
            "signature_file_token": self._text(row["signature_file_token"]),
            "created_by": self._text(row["created_by"]),
            "payload": payload if isinstance(payload, dict) else {},
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    def get_mop_temporary_signature_session(
        self,
        *,
        temp_id: str,
        token: str = "",
        require_valid_token: bool = False,
    ) -> dict[str, Any] | None:
        temp_id = self._text(temp_id)
        token = str(token or "").strip()
        if not temp_id:
            return None
        token_hash = self._signature_link_token_hash(token) if token else ""
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT *
                    FROM mop_temporary_signature_sessions
                    WHERE temp_id = ?
                    """,
                    (temp_id,),
                ).fetchone()
        if not row:
            return None
        if require_valid_token:
            if not token_hash or self._text(row["token_hash"]) != token_hash:
                return None
            if float(row["expires_at"] or 0) < now:
                return None
        return self._mop_temp_signature_from_row(row)

    def refresh_mop_temporary_signature_session_token(
        self,
        *,
        temp_id: str,
        ttl_seconds: int = 3600,
        recipient_open_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        temp_id = self._text(temp_id)
        if not temp_id:
            raise ValueError("临时签名记录缺少 ID。")
        ttl_seconds = max(300, min(int(ttl_seconds or 3600), 24 * 3600))
        token = secrets.token_urlsafe(32)
        token_hash = self._signature_link_token_hash(token)
        now = time.time()
        expires_at = now + ttl_seconds
        recipients = [
            self._text(item)
            for item in (recipient_open_ids or [])
            if self._text(item)
        ]
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT * FROM mop_temporary_signature_sessions WHERE temp_id = ?",
                    (temp_id,),
                ).fetchone()
                if not row:
                    raise ValueError("临时签名记录不存在。")
                conn.execute(
                    """
                    UPDATE mop_temporary_signature_sessions
                    SET token_hash = ?,
                        expires_at = ?,
                        recipient_open_ids_json = CASE
                            WHEN ? != '[]' THEN ?
                            ELSE recipient_open_ids_json
                        END,
                        updated_at = ?
                    WHERE temp_id = ?
                    """,
                    (
                        token_hash,
                        expires_at,
                        self._json(recipients),
                        self._json(recipients),
                        now,
                        temp_id,
                    ),
                )
                conn.commit()
        session = self.get_mop_temporary_signature_session(temp_id=temp_id) or {}
        return {**session, "token": token}

    def list_mop_temporary_signature_sessions(
        self,
        *,
        scope: str = "",
        notice_key: str = "",
        created_by: str = "",
        include_expired: bool = False,
    ) -> list[dict[str, Any]]:
        now = time.time()
        clauses = ["1=1"]
        params: list[Any] = []
        scope = self._text(scope)
        notice_key = self._text(notice_key)
        created_by = self._text(created_by)
        if scope:
            clauses.append("scope = ?")
            params.append(scope)
        if notice_key:
            clauses.append("notice_key = ?")
            params.append(notice_key)
        if created_by:
            clauses.append("(created_by = ? OR created_by = '')")
            params.append(created_by)
        if not include_expired:
            clauses.append("(expires_at >= ? OR status = 'signed')")
            params.append(now)
        sql = (
            "SELECT * FROM mop_temporary_signature_sessions WHERE "
            + " AND ".join(clauses)
            + " ORDER BY created_at"
        )
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(sql, params).fetchall()
        return [self._mop_temp_signature_from_row(row) for row in rows]

    def update_mop_temporary_signature_session(
        self,
        *,
        temp_id: str,
        status: str = "",
        temporary_record_id: str = "",
        signature_file_token: str = "",
        clear_temporary_record_id: bool = False,
        payload_patch: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        temp_id = self._text(temp_id)
        if not temp_id:
            return None
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT * FROM mop_temporary_signature_sessions WHERE temp_id = ?",
                    (temp_id,),
                ).fetchone()
                if not row:
                    return None
                payload = self._loads(str(row["payload_json"] or ""), {})
                if not isinstance(payload, dict):
                    payload = {}
                if isinstance(payload_patch, dict):
                    payload.update(payload_patch)
                next_status = self._text(status) or self._text(row["status"])
                next_record_id = (
                    ""
                    if clear_temporary_record_id
                    else self._text(temporary_record_id) or self._text(row["temporary_record_id"])
                )
                next_file_token = self._text(signature_file_token) or self._text(row["signature_file_token"])
                conn.execute(
                    """
                    UPDATE mop_temporary_signature_sessions
                    SET status = ?,
                        temporary_record_id = ?,
                        signature_file_token = ?,
                        payload_json = ?,
                        updated_at = ?
                    WHERE temp_id = ?
                    """,
                    (
                        next_status,
                        next_record_id,
                        next_file_token,
                        self._json(payload),
                        now,
                        temp_id,
                    ),
                )
                conn.commit()
        return self.get_mop_temporary_signature_session(temp_id=temp_id)

    def cleanup_mop_temporary_signature_sessions(
        self,
        *,
        signed_retention_seconds: int = 30 * 24 * 3600,
        max_delete: int = 500,
    ) -> int:
        signed_retention_seconds = max(
            24 * 3600,
            min(int(signed_retention_seconds or 0), 180 * 24 * 3600),
        )
        max_delete = max(1, min(int(max_delete or 0), 5000))
        now = time.time()
        signed_cutoff = now - signed_retention_seconds
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    DELETE FROM mop_temporary_signature_sessions
                    WHERE rowid IN (
                        SELECT rowid
                        FROM mop_temporary_signature_sessions
                        WHERE (status != 'signed' AND expires_at < ?)
                           OR (status = 'signed' AND updated_at < ?)
                        ORDER BY updated_at
                        LIMIT ?
                    )
                    """,
                    (now, signed_cutoff, max_delete),
                )
                removed = int(cursor.rowcount or 0)
                conn.commit()
        return removed

    def upsert_signature_crypto_migration(
        self,
        *,
        table_id: str,
        record_id: str,
        status: str,
        error: str = "",
        payload: dict[str, Any] | None = None,
    ) -> None:
        table_id = self._text(table_id)
        record_id = self._text(record_id)
        status = self._text(status) or "unknown"
        if not table_id or not record_id:
            return
        now = time.time()
        payload = dict(payload or {})
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT attempts, created_at
                    FROM signature_crypto_migrations
                    WHERE table_id = ? AND record_id = ?
                    """,
                    (table_id, record_id),
                ).fetchone()
                attempts = int(row["attempts"] or 0) if row else 0
                created_at = float(row["created_at"] or now) if row else now
                if status in {"migrating", "failed"}:
                    attempts += 1
                conn.execute(
                    """
                    INSERT OR REPLACE INTO signature_crypto_migrations(
                        table_id, record_id, status, attempts, error, payload_json, created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        table_id,
                        record_id,
                        status,
                        attempts,
                        self._text(error),
                        self._json(payload),
                        created_at,
                        now,
                    ),
                )
                conn.commit()

    def signature_crypto_migration_summary(self) -> dict[str, Any]:
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT status, COUNT(*) AS count
                    FROM signature_crypto_migrations
                    GROUP BY status
                    """
                ).fetchall()
                recent = conn.execute(
                    """
                    SELECT table_id, record_id, status, error, updated_at
                    FROM signature_crypto_migrations
                    ORDER BY updated_at DESC
                    LIMIT 10
                    """
                ).fetchall()
        counts = {str(row["status"] or ""): int(row["count"] or 0) for row in rows}
        return {
            "counts": counts,
            "recent": [
                {
                    "table_id": str(row["table_id"] or ""),
                    "record_id": str(row["record_id"] or ""),
                    "status": str(row["status"] or ""),
                    "error": str(row["error"] or ""),
                    "updated_at": float(row["updated_at"] or 0.0),
                }
                for row in recent
            ],
        }

    def _mop_binding_from_row(self, row: sqlite3.Row) -> dict[str, Any]:
        payload = self._loads(str(row["payload_json"] or ""), {})
        payload = payload if isinstance(payload, dict) else {}
        return {
            "binding_id": str(row["binding_id"] or ""),
            "notice_key": str(row["notice_key"] or ""),
            "template_key": str(row["template_key"] or "") if "template_key" in row.keys() else "",
            "scope": str(row["scope"] or ""),
            "notice_title": str(row["notice_title"] or ""),
            "notice_status": str(row["notice_status"] or ""),
            "source_record_id": str(row["source_record_id"] or ""),
            "target_record_id": str(row["target_record_id"] or ""),
            "active_item_id": str(row["active_item_id"] or ""),
            "mop_app_token": str(row["mop_app_token"] or ""),
            "mop_table_id": str(row["mop_table_id"] or ""),
            "mop_record_id": str(row["mop_record_id"] or ""),
            "mop_title": str(row["mop_title"] or ""),
            "mop_attachment_token": str(row["mop_attachment_token"] or ""),
            "mop_attachment_name": str(row["mop_attachment_name"] or ""),
            "selected_sheet": str(row["selected_sheet"] or ""),
            "payload": payload,
            "updated_by": str(row["updated_by"] or ""),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
            "deleted_at": float(row["deleted_at"] or 0) if row["deleted_at"] is not None else None,
        }

    def upsert_mop_notice_binding(self, payload: dict[str, Any]) -> dict[str, Any]:
        payload = dict(payload or {})
        notice_key = self._text(payload.get("notice_key"))
        template_key = self._text(payload.get("template_key") or payload.get("mop_template_key"))
        mop_record_id = self._text(payload.get("mop_record_id"))
        if not notice_key or not mop_record_id:
            raise ValueError("MOP绑定缺少 notice_key 或 mop_record_id。")
        # A recurring template can serve several months; keep each notice's binding.
        binding_seed = notice_key
        binding_id = self._text(payload.get("binding_id")) or f"mop:{uuid.uuid5(uuid.NAMESPACE_URL, binding_seed).hex}"
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                existing = conn.execute(
                    "SELECT created_at FROM mop_notice_bindings WHERE binding_id = ?",
                    (binding_id,),
                ).fetchone()
                created_at = float(existing["created_at"] or now) if existing else now
                conn.execute(
                    """
                    INSERT OR REPLACE INTO mop_notice_bindings(
                        binding_id, notice_key, template_key, scope, notice_title, notice_status,
                        source_record_id, target_record_id, active_item_id,
                        mop_app_token, mop_table_id, mop_record_id, mop_title,
                        mop_attachment_token, mop_attachment_name, selected_sheet,
                        payload_json, updated_by, created_at, updated_at, deleted_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
                    """,
                    (
                        binding_id,
                        notice_key,
                        template_key,
                        self._text(payload.get("scope")),
                        self._text(payload.get("notice_title")),
                        self._text(payload.get("notice_status")),
                        self._text(payload.get("source_record_id")),
                        self._text(payload.get("target_record_id")),
                        self._text(payload.get("active_item_id")),
                        self._text(payload.get("mop_app_token")),
                        self._text(payload.get("mop_table_id")),
                        mop_record_id,
                        self._text(payload.get("mop_title")),
                        self._text(payload.get("mop_attachment_token")),
                        self._text(payload.get("mop_attachment_name")),
                        self._text(payload.get("selected_sheet")),
                        self._json(payload),
                        self._text(payload.get("updated_by")),
                        created_at,
                        now,
                    ),
                )
                conn.commit()
                row = conn.execute(
                    "SELECT * FROM mop_notice_bindings WHERE binding_id = ?",
                    (binding_id,),
                ).fetchone()
        return self._mop_binding_from_row(row)

    def list_mop_notice_bindings(
        self,
        *,
        scope: str = "",
        notice_keys: list[str] | None = None,
        template_keys: list[str] | None = None,
        include_deleted: bool = False,
    ) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        clauses = []
        params: list[Any] = []
        if not include_deleted:
            clauses.append("deleted_at IS NULL")
        scope = self._text(scope)
        if scope and scope != "ALL":
            clauses.append("(scope = ? OR scope = '' OR scope = 'ALL')")
            params.append(scope)
        match_clauses: list[str] = []
        match_params: list[Any] = []
        keys = [self._text(item) for item in (notice_keys or []) if self._text(item)]
        if keys:
            placeholders = ",".join("?" for _ in keys)
            match_clauses.append(f"notice_key IN ({placeholders})")
            match_params.extend(keys)
        template_keys_normalized = [
            self._text(item) for item in (template_keys or []) if self._text(item)
        ]
        if template_keys_normalized:
            placeholders = ",".join("?" for _ in template_keys_normalized)
            match_clauses.append(f"template_key IN ({placeholders})")
            match_params.extend(template_keys_normalized)
        if not match_clauses:
            return []
        if match_clauses:
            clauses.append(f"({' OR '.join(match_clauses)})")
            params.extend(match_params)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    f"""
                    SELECT *
                    FROM mop_notice_bindings
                    {where}
                    ORDER BY updated_at DESC
                    """,
                    tuple(params),
                ).fetchall()
        return [self._mop_binding_from_row(row) for row in rows]

    def _mop_fill_memory_from_row(self, row: sqlite3.Row | None) -> dict[str, Any] | None:
        if not row:
            return None
        payload = self._loads(str(row["payload_json"] or "{}"), {})
        if not isinstance(payload, dict):
            payload = {}
        return {
            "memory_key": str(row["memory_key"] or ""),
            "mop_title": str(row["mop_title"] or ""),
            "mop_file_name": str(row["mop_file_name"] or ""),
            "sheet_name": str(row["sheet_name"] or ""),
            "payload": payload,
            "updated_by": str(row["updated_by"] or ""),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    def upsert_mop_fill_memory(self, payload: dict[str, Any]) -> dict[str, Any]:
        payload = dict(payload or {})
        memory_key = self._text(payload.get("memory_key"))
        if not memory_key:
            raise ValueError("MOP填写记忆缺少 memory_key。")
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                existing = conn.execute(
                    "SELECT created_at FROM mop_fill_memory WHERE memory_key = ?",
                    (memory_key,),
                ).fetchone()
                created_at = float(existing["created_at"] or now) if existing else now
                conn.execute(
                    """
                    INSERT OR REPLACE INTO mop_fill_memory(
                        memory_key, mop_title, mop_file_name, sheet_name,
                        payload_json, updated_by, created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        memory_key,
                        self._text(payload.get("mop_title")),
                        self._text(payload.get("mop_file_name")),
                        self._text(payload.get("sheet_name")),
                        self._json(payload.get("payload") if isinstance(payload.get("payload"), dict) else {}),
                        self._text(payload.get("updated_by")),
                        created_at,
                        now,
                    ),
                )
                conn.commit()
                row = conn.execute(
                    "SELECT * FROM mop_fill_memory WHERE memory_key = ?",
                    (memory_key,),
                ).fetchone()
        return self._mop_fill_memory_from_row(row) or {}

    def get_mop_fill_memory(self, memory_key: str) -> dict[str, Any] | None:
        memory_key = self._text(memory_key)
        if not memory_key or not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT * FROM mop_fill_memory WHERE memory_key = ?",
                    (memory_key,),
                ).fetchone()
        return self._mop_fill_memory_from_row(row)

    def _mop_local_file_from_row(self, row: sqlite3.Row | None) -> dict[str, Any] | None:
        if not row:
            return None
        detected = self._loads(str(row["detected_json"] or "{}"), {})
        warnings = self._loads(str(row["warnings_json"] or "[]"), [])
        payload = self._loads(str(row["payload_json"] or "{}"), {})
        if not isinstance(detected, dict):
            detected = {}
        if not isinstance(warnings, list):
            warnings = []
        if not isinstance(payload, dict):
            payload = {}
        return {
            "upload_id": str(row["upload_id"] or ""),
            "scope": str(row["scope"] or ""),
            "source_record_id": str(row["source_record_id"] or ""),
            "notice_key": str(row["notice_key"] or ""),
            "notice_title": str(row["notice_title"] or ""),
            "original_file_name": str(row["original_file_name"] or ""),
            "local_file_path": str(row["local_file_path"] or ""),
            "file_size": int(row["file_size"] or 0),
            "status": str(row["status"] or ""),
            "detected": detected,
            "warnings": [str(item) for item in warnings],
            "payload": payload,
            "created_by_openid": str(row["created_by_openid"] or ""),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
            "deleted_at": float(row["deleted_at"] or 0) if row["deleted_at"] is not None else None,
        }

    def upsert_engineer_mop_local_file(self, payload: dict[str, Any]) -> dict[str, Any]:
        payload = dict(payload or {})
        upload_id = self._text(payload.get("upload_id")) or uuid.uuid4().hex
        local_file_path = self._text(payload.get("local_file_path"))
        if not local_file_path:
            raise ValueError("本地 MOP 文件缺少保存路径。")
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                existing = conn.execute(
                    "SELECT created_at FROM engineer_mop_local_files WHERE upload_id = ?",
                    (upload_id,),
                ).fetchone()
                created_at = float(existing["created_at"] or now) if existing else now
                conn.execute(
                    """
                    INSERT OR REPLACE INTO engineer_mop_local_files(
                        upload_id, scope, source_record_id, notice_key, notice_title,
                        original_file_name, local_file_path, file_size, status,
                        detected_json, warnings_json, payload_json, created_by_openid,
                        created_at, updated_at, deleted_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        upload_id,
                        self._text(payload.get("scope")),
                        self._text(payload.get("source_record_id")),
                        self._text(payload.get("notice_key")),
                        self._text(payload.get("notice_title")),
                        self._text(payload.get("original_file_name")),
                        local_file_path,
                        int(payload.get("file_size") or 0),
                        self._text(payload.get("status")) or "ready",
                        self._json(payload.get("detected") if isinstance(payload.get("detected"), dict) else {}),
                        self._json(payload.get("warnings") if isinstance(payload.get("warnings"), list) else []),
                        self._json(payload.get("payload") if isinstance(payload.get("payload"), dict) else {}),
                        self._text(payload.get("created_by_openid")),
                        created_at,
                        now,
                        payload.get("deleted_at"),
                    ),
                )
                conn.commit()
                row = conn.execute(
                    "SELECT * FROM engineer_mop_local_files WHERE upload_id = ?",
                    (upload_id,),
                ).fetchone()
        return self._mop_local_file_from_row(row) or {}

    def get_engineer_mop_local_file(
        self,
        upload_id: str,
        *,
        include_deleted: bool = False,
    ) -> dict[str, Any] | None:
        upload_id = self._text(upload_id)
        if not upload_id or not self.db_path.exists():
            return None
        clauses = ["upload_id = ?"]
        if not include_deleted:
            clauses.append("deleted_at IS NULL")
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    f"SELECT * FROM engineer_mop_local_files WHERE {' AND '.join(clauses)}",
                    (upload_id,),
                ).fetchone()
        return self._mop_local_file_from_row(row)

    def list_engineer_mop_local_files(
        self,
        *,
        source_record_id: str = "",
        notice_key: str = "",
        scope: str = "",
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        clauses = ["deleted_at IS NULL"]
        params: list[Any] = []
        if self._text(source_record_id):
            clauses.append("source_record_id = ?")
            params.append(self._text(source_record_id))
        if self._text(notice_key):
            clauses.append("notice_key = ?")
            params.append(self._text(notice_key))
        if self._text(scope) and self._text(scope) != "ALL":
            clauses.append("(scope = ? OR scope = '' OR scope = 'ALL')")
            params.append(self._text(scope))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    f"""
                    SELECT *
                    FROM engineer_mop_local_files
                    WHERE {' AND '.join(clauses)}
                    ORDER BY updated_at DESC
                    LIMIT ?
                    """,
                    (*params, max(1, int(limit or 20))),
                ).fetchall()
        return [item for item in (self._mop_local_file_from_row(row) for row in rows) if item]

    def mark_old_engineer_mop_local_files_deleted(self, *, older_than_ts: float) -> int:
        if not self.db_path.exists():
            return 0
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    UPDATE engineer_mop_local_files
                    SET deleted_at = ?, updated_at = ?
                    WHERE deleted_at IS NULL AND updated_at < ?
                    """,
                    (now, now, float(older_than_ts or 0)),
                )
                conn.commit()
                return int(cursor.rowcount or 0)

    def list_deleted_engineer_mop_local_files(
        self,
        *,
        deleted_before_ts: float,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT *
                    FROM engineer_mop_local_files
                    WHERE deleted_at IS NOT NULL
                      AND deleted_at <= ?
                    ORDER BY deleted_at ASC
                    LIMIT ?
                    """,
                    (
                        float(deleted_before_ts or 0),
                        max(1, min(2000, int(limit or 200))),
                    ),
                ).fetchall()
        return [
            item
            for item in (self._mop_local_file_from_row(row) for row in rows)
            if item
        ]

    def purge_engineer_mop_local_file_rows(
        self,
        upload_ids: list[str] | tuple[str, ...],
    ) -> int:
        normalized = list(
            dict.fromkeys(
                self._text(upload_id)
                for upload_id in (upload_ids or [])
                if self._text(upload_id)
            )
        )
        if not normalized or not self.db_path.exists():
            return 0
        placeholders = ",".join("?" for _ in normalized)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    f"""
                    DELETE FROM engineer_mop_local_files
                    WHERE deleted_at IS NOT NULL
                      AND upload_id IN ({placeholders})
                    """,
                    normalized,
                )
                conn.commit()
                return int(cursor.rowcount or 0)

    def put_auth_oauth_state(
        self,
        state_hash: str,
        *,
        redirect_uri: str,
        next_path: str,
        expires_at: float,
        payload: dict[str, Any] | None = None,
    ) -> None:
        state_hash = self._text(state_hash)
        if not state_hash:
            raise ValueError("state_hash is required")
        now = time.time()
        state_payload = dict(payload or {})
        state_payload.update(
            {
                "redirect_uri": self._text(redirect_uri),
                "next": self._text(next_path) or "/",
                "expires_at": float(expires_at or 0),
            }
        )
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT OR REPLACE INTO auth_oauth_states(
                        state_hash, redirect_uri, next_path, expires_at,
                        consumed_at, payload_json, created_at
                    ) VALUES (?, ?, ?, ?, NULL, ?, ?)
                    """,
                    (
                        state_hash,
                        self._text(redirect_uri),
                        self._text(next_path) or "/",
                        float(expires_at or 0),
                        self._json(state_payload),
                        now,
                    ),
                )
                conn.commit()

    def consume_auth_oauth_state(
        self,
        state_hash: str,
        *,
        now: float | None = None,
    ) -> dict[str, Any] | None:
        state_hash = self._text(state_hash)
        if not state_hash or not self.db_path.exists():
            return None
        now_value = float(now if now is not None else time.time())
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    """
                    SELECT redirect_uri, next_path, expires_at, consumed_at,
                           payload_json, created_at
                    FROM auth_oauth_states
                    WHERE state_hash = ?
                    """,
                    (state_hash,),
                ).fetchone()
                if row is None or row["consumed_at"] is not None:
                    conn.rollback()
                    return None
                cursor = conn.execute(
                    """
                    UPDATE auth_oauth_states
                    SET consumed_at = ?
                    WHERE state_hash = ? AND consumed_at IS NULL
                    """,
                    (now_value, state_hash),
                )
                if int(cursor.rowcount or 0) != 1:
                    conn.rollback()
                    return None
                conn.commit()
        payload = self._loads(str(row["payload_json"] or ""), {})
        result = dict(payload) if isinstance(payload, dict) else {}
        result.setdefault("redirect_uri", str(row["redirect_uri"] or ""))
        result.setdefault("next", str(row["next_path"] or "/"))
        result["expires_at"] = float(row["expires_at"] or 0)
        result["created_at"] = float(row["created_at"] or 0)
        result["expired"] = now_value > float(row["expires_at"] or 0)
        return result

    def put_auth_session(
        self,
        session_hash: str,
        payload: dict[str, Any],
        *,
        external_feishu: bool = False,
    ) -> None:
        session_hash = self._text(session_hash)
        if not session_hash:
            raise ValueError("session_hash is required")
        session = dict(payload or {})
        user = session.get("user") if isinstance(session.get("user"), dict) else {}
        scopes = (
            session.get("allowed_scopes")
            if isinstance(session.get("allowed_scopes"), list)
            else []
        )
        now = time.time()
        created_at_value = session.get("created_at_ts")
        try:
            created_at = float(created_at_value or now)
        except (TypeError, ValueError):
            created_at = now
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT OR REPLACE INTO auth_sessions(
                        session_hash, user_json, role, allowed_scopes_json,
                        expires_at, last_seen_at, revoked_at, payload_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?)
                    """,
                    (
                        session_hash,
                        self._json(user),
                        self._text(session.get("role")) or "building",
                        self._json(scopes),
                        float(session.get("expires_at") or 0),
                        now,
                        self._json(session),
                        created_at,
                    ),
                )
                if external_feishu:
                    self._record_external_feishu_locked(conn, user, now)
                conn.commit()

    def _record_external_feishu_locked(self, conn, user, now):
        """Use the session transaction and touch only this local identity, never the personnel source."""
        oid = user["open_id"]
        row = conn.execute("SELECT enabled, payload_json FROM auth_permissions WHERE open_id=?", (oid,)).fetchone()
        previous = json.loads(row["payload_json"]) if row else {}
        if row and (not row["enabled"] or previous.get("enabled") is False):
            raise PermissionError("账号已停用")
        name = self._text(user.get("name") or user.get("en_name"))[:80] or previous.get("name") or "飞书用户"
        number = self._text(user.get("employee_no"))[:64] or previous.get("feishu_employee_no", "")
        account = {**(previous or {"role": "building", "enabled": True, "scopes": [], "modules": [],
                                  "module_grants_version": 2}),
                   "name": name, "feishu_employee_no": number, "feishu_external": True}
        if account != previous:
            conn.execute("""
                INSERT INTO auth_permissions(open_id, name, role, scopes_json, enabled, payload_json, updated_at)
                VALUES (?, ?, 'building', '[]', 1, ?, ?)
                ON CONFLICT(open_id) DO UPDATE SET name=excluded.name, payload_json=excluded.payload_json,
                    updated_at=excluded.updated_at
            """, (oid, name, self._json(account), now))

    def get_auth_session(
        self,
        session_hash: str,
        *,
        now: float | None = None,
    ) -> dict[str, Any] | None:
        session_hash = self._text(session_hash)
        if not session_hash or not self.db_path.exists():
            return None
        now_value = float(now if now is not None else time.time())
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT user_json, role, allowed_scopes_json, expires_at,
                           last_seen_at, revoked_at, payload_json, created_at
                    FROM auth_sessions
                    WHERE session_hash = ?
                    """,
                    (session_hash,),
                ).fetchone()
                if (
                    row is None
                    or row["revoked_at"] is not None
                    or now_value > float(row["expires_at"] or 0)
                ):
                    if row is not None:
                        conn.execute(
                            "DELETE FROM auth_sessions WHERE session_hash = ?",
                            (session_hash,),
                        )
                        conn.commit()
                    return None
        payload = self._loads(str(row["payload_json"] or ""), {})
        session = dict(payload) if isinstance(payload, dict) else {}
        user = self._loads(str(row["user_json"] or ""), {})
        scopes = self._loads(str(row["allowed_scopes_json"] or "[]"), [])
        session["user"] = user if isinstance(user, dict) else {}
        session["role"] = str(row["role"] or "building")
        session["allowed_scopes"] = scopes if isinstance(scopes, list) else []
        session["expires_at"] = float(row["expires_at"] or 0)
        session["created_at_ts"] = float(row["created_at"] or 0)
        return session

    def touch_auth_session(
        self,
        session_hash: str,
        payload: dict[str, Any],
    ) -> bool:
        session_hash = self._text(session_hash)
        if not session_hash or not self.db_path.exists():
            return False
        session = dict(payload or {})
        user = session.get("user") if isinstance(session.get("user"), dict) else {}
        scopes = (
            session.get("allowed_scopes")
            if isinstance(session.get("allowed_scopes"), list)
            else []
        )
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    UPDATE auth_sessions
                    SET user_json = ?, role = ?, allowed_scopes_json = ?,
                        expires_at = ?, last_seen_at = ?, payload_json = ?
                    WHERE session_hash = ? AND revoked_at IS NULL
                    """,
                    (
                        self._json(user),
                        self._text(session.get("role")) or "building",
                        self._json(scopes),
                        float(session.get("expires_at") or 0),
                        now,
                        self._json(session),
                        session_hash,
                    ),
                )
                conn.commit()
                return int(cursor.rowcount or 0) > 0

    def revoke_auth_session(self, session_hash: str) -> None:
        session_hash = self._text(session_hash)
        if not session_hash or not self.db_path.exists():
            return
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    UPDATE auth_sessions
                    SET revoked_at = ?, expires_at = 0
                    WHERE session_hash = ?
                    """,
                    (time.time(), session_hash),
                )
                conn.commit()

    def cleanup_auth_runtime(
        self,
        *,
        now: float | None = None,
        max_states: int = 200,
        max_sessions: int = 500,
    ) -> dict[str, int]:
        if not self.db_path.exists():
            return {"states": 0, "sessions": 0}
        now_value = float(now if now is not None else time.time())
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                state_cursor = conn.execute(
                    """
                    DELETE FROM auth_oauth_states
                    WHERE expires_at < ? OR (consumed_at IS NOT NULL AND consumed_at < ?)
                    """,
                    (now_value - 3600, now_value - 3600),
                )
                session_cursor = conn.execute(
                    """
                    DELETE FROM auth_sessions
                    WHERE expires_at < ? OR revoked_at IS NOT NULL
                    """,
                    (now_value,),
                )
                conn.execute(
                    """
                    DELETE FROM auth_oauth_states
                    WHERE state_hash IN (
                        SELECT state_hash FROM auth_oauth_states
                        ORDER BY created_at DESC
                        LIMIT -1 OFFSET ?
                    )
                    """,
                    (max(1, int(max_states or 200)),),
                )
                conn.execute(
                    """
                    DELETE FROM auth_sessions
                    WHERE session_hash IN (
                        SELECT session_hash FROM auth_sessions
                        ORDER BY last_seen_at DESC
                        LIMIT -1 OFFSET ?
                    )
                    """,
                    (max(1, int(max_sessions or 500)),),
                )
                conn.commit()
                return {
                    "states": int(state_cursor.rowcount or 0),
                    "sessions": int(session_cursor.rowcount or 0),
                }

    def get_auth_permissions(self) -> dict[str, Any] | None:
        if not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT open_id, name, role, scopes_json, enabled, payload_json, updated_at
                    FROM auth_permissions
                    ORDER BY open_id ASC
                    """
                ).fetchall()
        if not rows:
            return None
        users: dict[str, Any] = {}
        meta: dict[str, Any] = {}
        updated_at = ""
        for row in rows:
            open_id = str(row["open_id"] or "")
            payload = self._loads(str(row["payload_json"] or ""), {})
            payload = payload if isinstance(payload, dict) else {}
            if open_id == "__meta__":
                meta = payload
                continue
            scopes = self._loads(str(row["scopes_json"] or "[]"), [])
            if not isinstance(scopes, list):
                scopes = []
            user_payload = dict(payload)
            user_payload.setdefault("name", str(row["name"] or ""))
            user_payload.setdefault("role", str(row["role"] or "building"))
            user_payload.setdefault("scopes", scopes)
            user_payload.setdefault("enabled", bool(row["enabled"]))
            users[open_id] = user_payload
            if not updated_at:
                updated_at = time.strftime(
                    "%Y-%m-%d %H:%M:%S", time.localtime(float(row["updated_at"] or 0))
                )
        result = {
            "version": int(meta.get("version") or 1),
            "updated_at": str(meta.get("updated_at") or updated_at or ""),
            "default_scopes": meta.get("default_scopes")
            if isinstance(meta.get("default_scopes"), list)
            else [],
            "users": users,
        }
        return result

    def put_auth_permissions(self, payload: dict[str, Any]) -> None:
        if not isinstance(payload, dict):
            return
        users = payload.get("users") if isinstance(payload.get("users"), dict) else {}
        meta = {
            "version": int(payload.get("version") or 1),
            "updated_at": str(payload.get("updated_at") or ""),
            "default_scopes": payload.get("default_scopes")
            if isinstance(payload.get("default_scopes"), list)
            else [],
        }
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                now = time.time()
                conn.execute("DELETE FROM auth_permissions")
                conn.execute(
                    """
                    INSERT INTO auth_permissions(
                        open_id, name, role, scopes_json, enabled, payload_json, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    ("__meta__", "", "meta", "[]", 1, self._json(meta), now),
                )
                for open_id, user_cfg in users.items():
                    text_open_id = str(open_id or "").strip()
                    if (
                        not text_open_id
                        or text_open_id == "__meta__"
                        or not isinstance(user_cfg, dict)
                    ):
                        continue
                    scopes = user_cfg.get("scopes") if isinstance(user_cfg.get("scopes"), list) else []
                    conn.execute(
                        """
                        INSERT INTO auth_permissions(
                            open_id, name, role, scopes_json, enabled, payload_json, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            text_open_id,
                            self._text(user_cfg.get("name")),
                            self._text(user_cfg.get("role")) or "building",
                            self._json(scopes),
                            0 if user_cfg.get("enabled") is False else 1,
                            self._json(user_cfg),
                            now,
                        ),
                    )
                conn.commit()

    def get_permission_request(self, request_id: str) -> dict[str, Any] | None:
        request_id = self._text(request_id)
        if not request_id or not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT payload_json
                    FROM permission_requests
                    WHERE request_id = ?
                    """,
                    (request_id,),
                ).fetchone()
        if not row:
            return None
        payload = self._loads(str(row["payload_json"] or ""), {})
        return payload if isinstance(payload, dict) else None

    def get_active_permission_request(
        self, open_id: str, *, now: float | None = None
    ) -> dict[str, Any] | None:
        open_id = self._text(open_id)
        if not open_id or not self.db_path.exists():
            return None
        now = time.time() if now is None else float(now)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT payload_json
                    FROM permission_requests
                    WHERE open_id = ?
                      AND status = 'pending'
                      AND expires_at > ?
                    ORDER BY created_at DESC
                    LIMIT 1
                    """,
                    (open_id, now),
                ).fetchone()
        if not row:
            return None
        payload = self._loads(str(row["payload_json"] or ""), {})
        return payload if isinstance(payload, dict) else None

    def get_latest_permission_request(
        self,
        open_id: str,
        *,
        statuses: list[str] | tuple[str, ...] = ("pending", "rejected"),
    ) -> dict[str, Any] | None:
        open_id = self._text(open_id)
        clean_statuses = [self._text(item) for item in statuses if self._text(item)]
        if not open_id or not clean_statuses or not self.db_path.exists():
            return None
        placeholders = ",".join("?" for _ in clean_statuses)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    f"""
                    SELECT payload_json
                    FROM permission_requests
                    WHERE open_id = ?
                      AND status IN ({placeholders})
                    ORDER BY created_at DESC
                    LIMIT 1
                    """,
                    (open_id, *clean_statuses),
                ).fetchone()
        if not row:
            return None
        payload = self._loads(str(row["payload_json"] or ""), {})
        return payload if isinstance(payload, dict) else None

    def list_permission_requests(
        self, *, status: str = "pending", limit: int = 100, open_ids: list[str] | None = None
    ) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        status = self._text(status)
        limit = max(1, min(int(limit or 100), 500))
        params: list[Any] = []
        where = ""
        if status and status.lower() != "all":
            where = "WHERE status = ?"
            params.append(status)
            if status == "pending":
                where += " AND (expires_at <= 0 OR expires_at > ?)"
                params.append(time.time())
        if open_ids is not None:
            if not open_ids:
                return []
            where += (" AND " if where else "WHERE ") + "open_id IN (" + ",".join("?" for _ in open_ids) + ")"
            params.extend(open_ids)
        params.append(limit)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    f"""
                    SELECT payload_json
                    FROM permission_requests
                    {where}
                    ORDER BY created_at DESC
                    LIMIT ?
                    """,
                    tuple(params),
                ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            if isinstance(payload, dict):
                result.append(payload)
        return result

    def put_permission_request(self, payload: dict[str, Any]) -> None:
        if not isinstance(payload, dict):
            return
        request_id = self._text(payload.get("request_id"))
        open_id = self._text(payload.get("open_id"))
        if not request_id or not open_id:
            return
        requested_scopes = (
            payload.get("requested_scopes")
            if isinstance(payload.get("requested_scopes"), list)
            else []
        )
        now = time.time()
        created_at = float(payload.get("created_at_ts") or now)
        updated_at = float(payload.get("updated_at_ts") or now)
        expires_at = float(payload.get("expires_at_ts") or 0)
        approved_at_raw = payload.get("approved_at_ts")
        try:
            approved_at = float(approved_at_raw) if approved_at_raw else None
        except Exception:
            approved_at = None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT OR REPLACE INTO permission_requests(
                        request_id, open_id, name, requested_scopes_json, reason,
                        status, code_hash, code_salt, attempts, max_attempts,
                        expires_at, approved_at, payload_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        request_id,
                        open_id,
                        self._text(payload.get("name")),
                        self._json(requested_scopes),
                        self._text(payload.get("reason")),
                        self._text(payload.get("status")) or "pending",
                        self._text(payload.get("code_hash")),
                        self._text(payload.get("code_salt")),
                        int(payload.get("attempts") or 0),
                        int(payload.get("max_attempts") or 5),
                        expires_at,
                        approved_at,
                        self._json(payload),
                        created_at,
                        updated_at,
                    ),
                )
                conn.commit()

    def mark_permission_requests_for_open_id(
        self,
        open_id: str,
        *,
        from_status: str = "pending",
        to_status: str = "superseded",
        exclude_request_id: str = "",
    ) -> None:
        open_id = self._text(open_id)
        if not open_id:
            return
        exclude_request_id = self._text(exclude_request_id)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT payload_json
                    FROM permission_requests
                    WHERE open_id = ? AND status = ?
                    """,
                    (open_id, self._text(from_status)),
                ).fetchall()
                now = time.time()
                for row in rows:
                    payload = self._loads(str(row["payload_json"] or ""), {})
                    if not isinstance(payload, dict):
                        continue
                    if exclude_request_id and self._text(payload.get("request_id")) == exclude_request_id:
                        continue
                    payload["status"] = self._text(to_status) or "superseded"
                    payload["updated_at_ts"] = now
                    payload["updated_at"] = time.strftime(
                        "%Y-%m-%d %H:%M:%S", time.localtime(now)
                    )
                    conn.execute(
                        """
                        UPDATE permission_requests
                        SET status = ?, payload_json = ?, updated_at = ?
                        WHERE request_id = ?
                        """,
                        (
                            payload["status"],
                            self._json(payload),
                            now,
                            self._text(payload.get("request_id")),
                        ),
                    )
                conn.commit()

    def get_handover_payload(self) -> dict[str, Any] | None:
        if not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT scope, url, updated_by, payload_json, updated_at
                    FROM handover_links
                    ORDER BY scope ASC
                    """
                ).fetchall()
        if not rows:
            return None
        links: dict[str, str] = {}
        meta: dict[str, Any] = {}
        for row in rows:
            scope = str(row["scope"] or "")
            payload = self._loads(str(row["payload_json"] or ""), {})
            payload = payload if isinstance(payload, dict) else {}
            if scope == "__meta__":
                meta = payload
                continue
            links[scope] = str(row["url"] or payload.get("url") or "")
        result = dict(meta)
        result["links"] = links
        return result

    def put_handover_payload(self, payload: dict[str, Any]) -> None:
        if not isinstance(payload, dict):
            return
        links = payload.get("links") if isinstance(payload.get("links"), dict) else {}
        meta = dict(payload)
        meta.pop("links", None)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                now = time.time()
                conn.execute("DELETE FROM handover_links")
                conn.execute(
                    """
                    INSERT INTO handover_links(scope, url, updated_by, payload_json, updated_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    ("__meta__", "", str(meta.get("updated_by") or ""), self._json(meta), now),
                )
                for scope, url in links.items():
                    scope_text = self._text(scope)
                    if not scope_text:
                        continue
                    row_payload = {"scope": scope_text, "url": str(url or "")}
                    conn.execute(
                        """
                        INSERT INTO handover_links(scope, url, updated_by, payload_json, updated_at)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            scope_text,
                            str(url or "").strip(),
                            str(meta.get("updated_by") or ""),
                            self._json(row_payload),
                            now,
                        ),
                    )
                conn.commit()

    def append_event(self, source: str, payload: dict[str, Any] | None) -> int:
        source = self._text(source) or "unknown"
        normalized = dict(payload or {})
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    INSERT INTO append_events(source, payload_json, created_at)
                    VALUES (?, ?, ?)
                    """,
                    (source, self._json(normalized), time.time()),
                )
                conn.commit()
                return int(cursor.lastrowid or 0)

    def append_event_async(self, source: str, payload: dict[str, Any] | None) -> bool:
        return self._submit_background_write(
            "append_event",
            {
                "source": self._text(source) or "unknown",
                "value": dict(payload or {}),
            },
        )

    def put_backend_runtime(self, key: str, payload: dict[str, Any] | None) -> None:
        key = self._text(key)
        if not key:
            return
        normalized = dict(payload or {})
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT OR REPLACE INTO backend_runtime(key, value_json, updated_at)
                    VALUES (?, ?, ?)
                    """,
                    (key, self._json(normalized), time.time()),
                )
                conn.commit()

    def put_backend_runtime_async(
        self, key: str, payload: dict[str, Any] | None
    ) -> bool:
        key = self._text(key)
        if not key:
            return False
        return self._submit_background_write(
            "backend_runtime",
            {
                "key": key,
                "value": dict(payload or {}),
            },
        )

    def get_backend_runtime(self, key: str) -> dict[str, Any] | None:
        key = self._text(key)
        if not key or not self.db_path.exists():
            return None
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT value_json, updated_at FROM backend_runtime WHERE key = ?",
                    (key,),
                ).fetchone()
        if not row:
            return None
        payload = self._loads(str(row["value_json"] or ""), {})
        if not isinstance(payload, dict):
            payload = {}
        payload.setdefault("updated_at", float(row["updated_at"] or 0))
        return payload

    def get_database_stats(self) -> dict[str, Any]:
        db_path = self.db_path

        def file_size(path: Path) -> int:
            try:
                return int(path.stat().st_size)
            except OSError:
                return 0

        stats: dict[str, Any] = {
            "path": str(db_path),
            "exists": db_path.exists(),
            "db_bytes": file_size(db_path),
            "wal_bytes": file_size(Path(f"{db_path}-wal")),
            "shm_bytes": file_size(Path(f"{db_path}-shm")),
            "total_bytes": 0,
            "page_count": 0,
            "page_size": 0,
            "freelist_count": 0,
            "journal_mode": "",
            "busy_timeout_ms": 0,
            "table_counts": {},
            "checked_at": time.time(),
        }
        stats["total_bytes"] = (
            int(stats["db_bytes"]) + int(stats["wal_bytes"]) + int(stats["shm_bytes"])
        )
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                try:
                    stats["page_count"] = int(
                        (conn.execute("PRAGMA page_count").fetchone() or [0])[0] or 0
                    )
                    stats["page_size"] = int(
                        (conn.execute("PRAGMA page_size").fetchone() or [0])[0] or 0
                    )
                    stats["freelist_count"] = int(
                        (conn.execute("PRAGMA freelist_count").fetchone() or [0])[0] or 0
                    )
                    stats["journal_mode"] = str(
                        (conn.execute("PRAGMA journal_mode").fetchone() or [""])[0] or ""
                    )
                    stats["busy_timeout_ms"] = int(
                        (conn.execute("PRAGMA busy_timeout").fetchone() or [0])[0] or 0
                    )
                except sqlite3.Error:
                    pass
                counts: dict[str, int] = {}
                for table in (
                    "notice_actions",
                    "event_outbox",
                    "append_events",
                    "runtime_task_queue",
                    "backend_runtime",
                    "qt_active_items",
                    "daily_summary",
                    "work_status",
                    "source_records_all",
                    "source_snapshot_manifest",
                    "source_snapshot_records",
                    "notice_upload_attachments",
                ):
                    try:
                        row = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
                        counts[table] = int((row or [0])[0] or 0)
                    except sqlite3.Error:
                        continue
                stats["table_counts"] = counts
        return stats

    def runtime_health_report(self) -> dict[str, Any]:
        schema = self.schema_health()
        database = self.get_database_stats()
        source_snapshot = self.source_snapshot_stats()
        repair_snapshot = self.repair_snapshot_stats()
        write_worker = self.get_write_worker_stats()
        ok = bool(schema.get("ok")) and bool(database.get("exists"))
        return {
            "ok": ok,
            "schema": schema,
            "database": database,
            "source_snapshot": source_snapshot,
            "repair_snapshot": repair_snapshot,
            "write_worker": write_worker,
            "checked_at": time.time(),
        }

    def quick_check_database(self) -> dict[str, Any]:
        if not self.db_path.exists():
            return {
                "ok": False,
                "result": "database_missing",
                "checked_at": time.time(),
            }
        with closing(sqlite3.connect(str(self.db_path), timeout=10.0)) as conn:
            conn.execute("PRAGMA busy_timeout = 10000")
            rows = conn.execute("PRAGMA quick_check").fetchall()
        results = [str(row[0] or "") for row in rows]
        return {
            "ok": results == ["ok"],
            "result": results[0] if len(results) == 1 else results,
            "checked_at": time.time(),
        }

    def backup_database(
        self,
        *,
        backup_dir: str | Path | None = None,
        keep_count: int = 7,
    ) -> dict[str, Any]:
        if not self.db_path.exists():
            return {
                "created": False,
                "reason": "database_missing",
                "backup_path": "",
                "removed": 0,
            }
        target_dir = Path(backup_dir or (self.db_path.parent / "backups"))
        target_dir.mkdir(parents=True, exist_ok=True)
        day_key = time.strftime("%Y%m%d")
        backup_path = target_dir / f"{self.db_path.stem}_{day_key}.sqlite3"

        def backup_identity() -> tuple:
            info = backup_path.stat()
            return (str(backup_path.resolve()), info.st_dev, info.st_ino, info.st_size,
                    info.st_mtime_ns, info.st_ctime_ns)

        if backup_path.exists() and backup_path.stat().st_size > 0:
            try:
                identity = backup_identity()
                verified = self._verified_backup == identity and not any(
                    Path(f"{backup_path}{suffix}").exists() for suffix in ("-wal", "-journal"))
                if not verified:
                    with closing(sqlite3.connect(str(backup_path), timeout=10.0)) as existing:
                        existing_rows = existing.execute("PRAGMA quick_check").fetchall()
                    verified = [str(row[0] or "") for row in existing_rows] == ["ok"]
                    if verified and backup_identity() == identity:
                        self._verified_backup = identity
                if verified:
                    return {
                        "created": False,
                        "reason": "already_exists",
                        "backup_path": str(backup_path),
                        "removed": 0,
                    }
            except sqlite3.Error:
                pass
            try:
                backup_path.unlink()
            except OSError as exc:
                raise sqlite3.DatabaseError(
                    f"损坏的 SQLite 当日备份无法替换: {exc}"
                ) from exc

        temporary_path = target_dir / (
            f".{backup_path.name}.{uuid.uuid4().hex}.tmp"
        )
        try:
            with closing(sqlite3.connect(str(self.db_path), timeout=10.0)) as source:
                source.execute("PRAGMA busy_timeout = 10000")
                # Pin one WAL snapshot so concurrent commits cannot restart the copy.
                source.execute("BEGIN")
                source.execute("SELECT name FROM sqlite_master LIMIT 1").fetchone()
                with closing(sqlite3.connect(str(temporary_path), timeout=10.0)) as target:
                    source.backup(target, pages=2048, sleep=0.01)
                    target.commit()
            with closing(sqlite3.connect(str(temporary_path), timeout=10.0)) as check:
                rows = check.execute("PRAGMA quick_check").fetchall()
            results = [str(row[0] or "") for row in rows]
            if results != ["ok"]:
                raise sqlite3.DatabaseError(
                    f"SQLite 备份完整性检查失败: {results}"
                )
            os.replace(temporary_path, backup_path)
            # Reuse validation only while this exact, already checked file is unchanged.
            self._verified_backup = backup_identity()
        finally:
            try:
                if temporary_path.exists():
                    temporary_path.unlink()
            except OSError:
                pass

        backups = sorted(
            (
                path
                for path in target_dir.glob(f"{self.db_path.stem}_*.sqlite3")
                if path.is_file()
            ),
            key=lambda path: path.stat().st_mtime,
            reverse=True,
        )
        removed = 0
        for stale_path in backups[max(1, int(keep_count or 7)) :]:
            try:
                stale_path.unlink()
                removed += 1
            except OSError:
                continue
        return {
            "created": True,
            "reason": "",
            "backup_path": str(backup_path),
            "backup_bytes": int(backup_path.stat().st_size),
            "removed": removed,
        }

    def checkpoint_database(self, *, truncate: bool = True) -> dict[str, Any]:
        before = self.get_database_stats()
        mode = "TRUNCATE" if truncate else "PASSIVE"
        checkpoint = {"busy": 0, "log": 0, "checkpointed": 0, "mode": mode}
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(f"PRAGMA wal_checkpoint({mode})").fetchone()
                if row:
                    checkpoint["busy"] = int(row[0] or 0)
                    checkpoint["log"] = int(row[1] or 0)
                    checkpoint["checkpointed"] = int(row[2] or 0)
        after = self.get_database_stats()
        return {
            "before": before,
            "after": after,
            "checkpoint": checkpoint,
            "reclaimed_bytes": max(
                0,
                int(before.get("total_bytes") or 0) - int(after.get("total_bytes") or 0),
            ),
        }

    def _enqueue_outbox_event_locked(
        self,
        conn: sqlite3.Connection,
        *,
        channel: str,
        payload: dict[str, Any] | None,
        now: float,
    ) -> int:
        normalized = dict(payload or {})
        idempotency_key = self._text(normalized.pop("idempotency_key", ""))
        cursor = conn.execute(
            """
            INSERT OR IGNORE INTO event_outbox(
                channel, idempotency_key, status, payload_json, attempts, last_error, created_at, updated_at
            )
            VALUES (?, ?, 'pending', ?, 0, '', ?, ?)
            """,
            (self._text(channel) or "default", idempotency_key, self._json(normalized), now, now),
        )
        if cursor.rowcount:
            return int(cursor.lastrowid or 0)
        row = conn.execute(
            "SELECT id FROM event_outbox WHERE channel = ? AND idempotency_key = ?",
            (self._text(channel) or "default", idempotency_key),
        ).fetchone()
        return int(row["id"] or 0) if row else 0

    def enqueue_outbox_event(
        self, channel: str, payload: dict[str, Any] | None, *,
        documents: dict[tuple[str, str], dict[str, Any]] | None = None,
        require_new_key: bool = False,
        requeue: bool = False,
    ) -> int:
        channel = self._text(channel) or "default"
        normalized = dict(payload or {})
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                if require_new_key:
                    conn.execute("BEGIN IMMEDIATE")
                    if conn.execute("SELECT 1 FROM event_outbox WHERE channel=? AND idempotency_key=?",
                                    (channel, normalized["idempotency_key"])).fetchone():
                        return 0
                event_id = self._enqueue_outbox_event_locked(
                    conn,
                    channel=channel,
                    payload=normalized,
                    now=now,
                )
                if requeue:
                    conn.execute(
                        "UPDATE event_outbox SET status='pending', last_error='', updated_at=? WHERE id=?",
                        (now, event_id),
                    )
                for (namespace, key), document in (documents or {}).items():
                    table = self._document_table_for_namespace(namespace)
                    if table:
                        self._put_table_document_locked(conn, table, key, dict(document))
                    else:
                        conn.execute(
                            'INSERT OR REPLACE INTO json_documents(namespace, key, payload_json, updated_at) VALUES (?, ?, ?, ?)',
                            (namespace, key, self._json(dict(document)), now),
                        )
                conn.commit()
                return event_id

    def list_outbox_events(
        self,
        channel: str,
        *,
        status: str = "pending",
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        channel = self._text(channel)
        status = self._text(status) or "pending"
        if not channel or not self.db_path.exists():
            return []
        limit = max(1, min(int(limit or 100), 500))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT id, channel, status, payload_json, attempts, last_error, created_at, updated_at
                    FROM event_outbox
                    WHERE channel = ? AND status = ?
                    ORDER BY id ASC
                    LIMIT ?
                    """,
                    (channel, status, limit),
                ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            result.append(
                {
                    "id": int(row["id"] or 0),
                    "channel": str(row["channel"] or ""),
                    "status": str(row["status"] or ""),
                    "payload": payload if isinstance(payload, dict) else {},
                    "attempts": int(row["attempts"] or 0),
                    "last_error": str(row["last_error"] or ""),
                    "created_at": float(row["created_at"] or 0),
                    "updated_at": float(row["updated_at"] or 0),
                }
            )
        return result

    def has_outbox_event_payload(
        self,
        channel: str,
        key: str,
        value: str,
        *,
        statuses: tuple[str, ...] = ("pending", "leased", "done"),
    ) -> bool:
        channel = self._text(channel)
        key = self._text(key)
        value = self._text(value)
        normalized_statuses = tuple(self._text(status) for status in statuses if self._text(status))
        if not channel or not key or not value or not normalized_statuses or not self.db_path.exists():
            return False
        placeholders = ",".join("?" for _ in normalized_statuses)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    f"""
                    SELECT 1 FROM event_outbox
                    WHERE channel = ? AND status IN ({placeholders})
                      AND json_extract(payload_json, ?) = ?
                    ORDER BY id DESC
                    LIMIT 1
                    """,
                    (channel, *normalized_statuses, f"$.{key}", value),
                ).fetchone()
        return row is not None

    def count_outbox_events(
        self, channel: str, *, stale_lease_seconds: int = 120
    ) -> dict[str, int]:
        channel = self._text(channel)
        if not channel or not self.db_path.exists():
            return {}
        stale_lease_seconds = max(5, int(stale_lease_seconds or 60))
        now = time.time()
        stale_before = now - stale_lease_seconds
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                expired = conn.execute(
                    "SELECT 1 FROM event_outbox WHERE channel = ? "
                    "AND status = 'leased' AND updated_at < ? LIMIT 1",
                    (channel, stale_before),
                ).fetchone()
                if expired is not None:
                    conn.execute(
                        """
                        UPDATE event_outbox
                        SET status = 'pending', updated_at = ?
                        WHERE channel = ? AND status = 'leased' AND updated_at < ?
                        """,
                        (now, channel, stale_before),
                    )
                rows = conn.execute(
                    """
                    SELECT status, COUNT(*) AS count
                    FROM event_outbox
                    WHERE channel = ?
                    GROUP BY status
                    """,
                    (channel,),
                ).fetchall()
                conn.commit()
        return {
            str(row["status"] or ""): int(row["count"] or 0)
            for row in rows
            if str(row["status"] or "")
        }

    def release_outbox_leases(self, channel: str) -> None:
        """Recover this worker's leases once, after the exclusive backend starts."""
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                with conn:
                    conn.execute("UPDATE event_outbox SET status='pending', updated_at=? WHERE channel=? AND status='leased'",
                                 (time.time(), self._text(channel)))

    def lease_outbox_events(
        self,
        channel: str,
        *,
        limit: int = 1,
        lease_seconds: int = 30,
        respect_retry_at: bool = False,
    ) -> list[dict[str, Any]]:
        channel = self._text(channel)
        if not channel or not self.db_path.exists():
            return []
        limit = max(1, min(int(limit or 1), 20))
        lease_seconds = max(5, int(lease_seconds or 30))
        now = time.time()
        stale_before = now - lease_seconds
        retry_filter = " AND COALESCE(json_extract(payload_json, '$._outbox_retry_at'), 0) <= ?" if respect_retry_at else ""
        retry_params = (now,) if respect_retry_at else ()
        due_sql = (
            "SELECT 1 FROM event_outbox WHERE channel = ? AND "
            "(status = 'pending' OR (status = 'leased' AND updated_at < ?))" + retry_filter + " LIMIT 1"
        )
        with self._lock:
            if self._initialized:
                # Empty SSE polls need neither writable PRAGMAs nor a last-writer WAL checkpoint.
                try:
                    with closing(sqlite3.connect(self.db_path.absolute().as_uri() + "?mode=ro",
                            uri=True, timeout=self.busy_timeout_ms / 1000.0)) as reader:
                        due = reader.execute(due_sql, (channel, stale_before, *retry_params)).fetchone()
                    if due is None:
                        return []
                except sqlite3.OperationalError:
                    # A replaced database may need the existing schema initialization path.
                    pass
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                # Idle SSE polls must not acquire a write lock for an empty outbox.
                due = conn.execute(due_sql, (channel, stale_before, *retry_params)).fetchone()
                if due is None:
                    return []
                conn.execute(
                    """
                    UPDATE event_outbox
                    SET status = 'pending', updated_at = ?
                    WHERE channel = ? AND status = 'leased' AND updated_at < ?
                    """,
                    (now, channel, stale_before),
                )
                rows = conn.execute(
                    f"""
                    SELECT id, channel, status, payload_json, attempts, last_error, created_at, updated_at
                    FROM event_outbox
                    WHERE channel = ? AND status = 'pending'{retry_filter}
                    ORDER BY id ASC
                    LIMIT ?
                    """,
                    (channel, *retry_params, limit),
                ).fetchall()
                ids = [int(row["id"] or 0) for row in rows if int(row["id"] or 0) > 0]
                if ids:
                    placeholders = ",".join("?" for _ in ids)
                    conn.execute(
                        f"""
                        UPDATE event_outbox
                        SET status = 'leased', updated_at = ?
                        WHERE id IN ({placeholders})
                        """,
                        (now, *ids),
                    )
                conn.commit()
        result: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            result.append(
                {
                    "id": int(row["id"] or 0),
                    "channel": str(row["channel"] or ""),
                    "status": "leased",
                    "payload": payload if isinstance(payload, dict) else {},
                    "attempts": int(row["attempts"] or 0),
                    "last_error": str(row["last_error"] or ""),
                    "created_at": float(row["created_at"] or 0),
                    "updated_at": now,
                }
            )
        return result

    def mark_outbox_event(
        self,
        event_id: int,
        status: str,
        *,
        error: str = "",
        max_attempts: int = 3,
        count_attempt: bool = True,
        retry_at: float | None = None,
    ) -> dict[str, Any] | None:
        try:
            event_id = int(event_id or 0)
        except Exception:
            event_id = 0
        status = self._text(status) or "done"
        if event_id <= 0:
            return None
        error = self._text(error)
        max_attempts = max(1, int(max_attempts or 3))
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                current = conn.execute(
                    """
                    SELECT id, channel, status, payload_json, attempts, last_error, created_at, updated_at
                    FROM event_outbox
                    WHERE id = ?
                    """,
                    (event_id,),
                ).fetchone()
                if not current:
                    return None
                attempts = int(current["attempts"] or 0)
                final_status = status
                if status == "pending" and count_attempt:
                    attempts += 1
                    if attempts >= max_attempts:
                        final_status = "failed"
                elif status == "done":
                    error = ""
                conn.execute(
                    """
                    UPDATE event_outbox
                    SET status = ?, attempts = ?, last_error = ?, updated_at = ?
                    WHERE id = ?
                    """,
                    (final_status, attempts, error, now, event_id),
                )
                if retry_at is not None and final_status == "pending":
                    conn.execute("UPDATE event_outbox SET payload_json=json_set(payload_json, '$._outbox_retry_at', ?) WHERE id=?",
                                 (retry_at, event_id))
                conn.commit()
                row = conn.execute(
                    """
                    SELECT id, channel, status, payload_json, attempts, last_error, created_at, updated_at
                    FROM event_outbox
                    WHERE id = ?
                    """,
                    (event_id,),
                ).fetchone()
        if not row:
            return None
        payload = self._loads(str(row["payload_json"] or ""), {})
        return {
            "id": int(row["id"] or 0),
            "channel": str(row["channel"] or ""),
            "status": str(row["status"] or ""),
            "payload": payload if isinstance(payload, dict) else {},
            "attempts": int(row["attempts"] or 0),
            "last_error": str(row["last_error"] or ""),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    def cleanup_outbox_events(
        self,
        *,
        done_retention_seconds: int = 24 * 3600,
        failed_retention_seconds: int = 7 * 24 * 3600,
        max_delete: int = 1000,
    ) -> dict[str, int]:
        done_retention_seconds = max(60, int(done_retention_seconds or 0))
        failed_retention_seconds = max(60, int(failed_retention_seconds or 0))
        max_delete = max(1, min(int(max_delete or 1000), 5000))
        now = time.time()
        removed_done = 0
        removed_failed = 0
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                eligible_count = int(
                    (
                        conn.execute(
                            """
                            SELECT COUNT(*) FROM event_outbox
                            WHERE (status IN ('done', 'cancelled') AND updated_at < ?)
                               OR (status = 'failed' AND updated_at < ?)
                            """,
                            (now - done_retention_seconds, now - failed_retention_seconds),
                        ).fetchone()
                        or [0]
                    )[0]
                    or 0
                )
                if eligible_count > max_delete * 2:
                    max_delete = min(eligible_count, 50_000)
                eligible_sql = """
                    SELECT id, status
                    FROM event_outbox
                    WHERE (status IN ('done', 'cancelled') AND updated_at < ?)
                       OR (status = 'failed' AND updated_at < ?)
                    ORDER BY updated_at ASC
                    LIMIT ?
                """
                rows = conn.execute(
                    eligible_sql,
                    (
                        now - done_retention_seconds,
                        now - failed_retention_seconds,
                        max_delete,
                    ),
                ).fetchall()
                if rows:
                    conn.execute(
                        """
                        DELETE FROM event_outbox
                        WHERE id IN (
                            SELECT id
                            FROM event_outbox
                            WHERE (status IN ('done', 'cancelled') AND updated_at < ?)
                               OR (status = 'failed' AND updated_at < ?)
                            ORDER BY updated_at ASC
                            LIMIT ?
                        )
                        """,
                        (
                            now - done_retention_seconds,
                            now - failed_retention_seconds,
                            max_delete,
                        ),
                    )
                for row in rows:
                    if str(row["status"] or "") == "failed":
                        removed_failed += 1
                    else:
                        removed_done += 1
                conn.commit()
                if rows:
                    conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        return {
            "removed_done": removed_done,
            "removed_failed": removed_failed,
            "removed_total": removed_done + removed_failed,
        }

    @classmethod
    def _repair_management_operation_payload(
        cls,
        row: sqlite3.Row | None,
        *,
        created: bool = False,
    ) -> dict[str, Any] | None:
        if row is None:
            return None
        result = cls._loads(str(row["result_json"] or ""), {})
        return {
            "operation_id": str(row["operation_id"] or ""),
            "operation_type": str(row["operation_type"] or ""),
            "scope": str(row["scope"] or ""),
            "status": str(row["status"] or ""),
            "payload_hash": str(row["payload_hash"] or ""),
            "record_id": str(row["record_id"] or ""),
            "summary_record_id": str(row["summary_record_id"] or ""),
            "result": result if isinstance(result, dict) else {},
            "last_error": str(row["last_error"] or ""),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
            "created": bool(created),
        }

    def begin_repair_management_operation(
        self,
        operation_id: str,
        *,
        operation_type: str,
        scope: str,
        payload_hash: str,
        summary_record_id: str = "",
        restart_failed: bool = False,
    ) -> dict[str, Any]:
        operation_id = self._text(operation_id)
        operation_type = self._text(operation_type)
        if not operation_id or not operation_type:
            raise ValueError("operation_id and operation_type are required")
        normalized_scope = self._text(scope) or "ALL"
        normalized_payload_hash = self._text(payload_hash)
        normalized_summary_id = self._text(summary_record_id)
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT * FROM repair_management_operations WHERE operation_id = ?",
                    (operation_id,),
                ).fetchone()
                if row is None:
                    conn.execute(
                        """
                        INSERT INTO repair_management_operations(
                            operation_id, operation_type, scope, status,
                            payload_hash, record_id, summary_record_id,
                            result_json, last_error, created_at, updated_at
                        ) VALUES (?, ?, ?, 'started', ?, '', ?, '{}', '', ?, ?)
                        """,
                        (
                            operation_id,
                            operation_type,
                            normalized_scope,
                            normalized_payload_hash,
                            normalized_summary_id,
                            now,
                            now,
                        ),
                    )
                    row = conn.execute(
                        "SELECT * FROM repair_management_operations WHERE operation_id = ?",
                        (operation_id,),
                    ).fetchone()
                    conn.commit()
                    payload = self._repair_management_operation_payload(row, created=True)
                    return payload or {}
                payload = self._repair_management_operation_payload(row, created=False) or {}
                if payload.get("operation_type") != operation_type:
                    conn.rollback()
                    raise ValueError("operation_id already belongs to another operation")
                stored_payload_hash = self._text(payload.get("payload_hash"))
                can_restart_failed_operation = (
                    payload.get("status") == "failed"
                    and not self._text(payload.get("record_id"))
                    and (
                        bool(restart_failed)
                        or (
                            normalized_payload_hash
                            and stored_payload_hash
                            and normalized_payload_hash != stored_payload_hash
                        )
                    )
                )
                if (
                    normalized_payload_hash
                    and stored_payload_hash
                    and normalized_payload_hash != stored_payload_hash
                ):
                    if not can_restart_failed_operation:
                        conn.rollback()
                        raise ValueError(
                            "operation_id payload does not match the original request"
                        )
                if can_restart_failed_operation:
                    conn.execute(
                        """
                        UPDATE repair_management_operations
                        SET scope = ?, status = 'started', payload_hash = ?,
                            summary_record_id = ?, result_json = '{}',
                            last_error = '', updated_at = ?
                        WHERE operation_id = ?
                        """,
                        (
                            normalized_scope,
                            normalized_payload_hash,
                            normalized_summary_id,
                            now,
                            operation_id,
                        ),
                    )
                    row = conn.execute(
                        "SELECT * FROM repair_management_operations WHERE operation_id = ?",
                        (operation_id,),
                    ).fetchone()
                    conn.commit()
                    restarted = self._repair_management_operation_payload(
                        row,
                        created=True,
                    )
                    return restarted or {}
                conn.commit()
                return payload

    def requeue_failed_outbox_events(
        self,
        channel: str,
        *,
        max_attempts: int,
    ) -> int:
        channel = self._text(channel)
        if not channel:
            return 0
        max_attempts = max(1, int(max_attempts or 1))
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    UPDATE event_outbox
                    SET status = 'pending', updated_at = ?
                    WHERE channel = ? AND status = 'failed' AND attempts < ?
                    """,
                    (now, channel, max_attempts),
                )
                conn.commit()
                return max(0, int(cursor.rowcount or 0))

    def get_repair_management_operation(
        self,
        operation_id: str,
    ) -> dict[str, Any] | None:
        operation_id = self._text(operation_id)
        if not operation_id or not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT * FROM repair_management_operations WHERE operation_id = ?",
                    (operation_id,),
                ).fetchone()
        return self._repair_management_operation_payload(row, created=False)

    def latest_repair_project_update(self, record_id: str, *, exclude_operation_id: str = "") -> dict[str, Any] | None:
        with self._lock, closing(self._connect()) as conn:
            self._ensure_schema_locked(conn)
            row = conn.execute(
                "SELECT * FROM repair_management_operations "
                "WHERE operation_type='project_update' AND summary_record_id=? AND operation_id<>? "
                "ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (self._text(record_id), self._text(exclude_operation_id)),
            ).fetchone()
        return self._repair_management_operation_payload(row, created=False)

    def list_repair_management_operations(
        self,
        *,
        operation_types: tuple[str, ...] | list[str] = (),
        statuses: tuple[str, ...] | list[str] = (),
        limit: int = 100,
        due_at: float | None = None,
        processing_lease_seconds: float = 300,
    ) -> list[dict[str, Any]]:
        normalized_types = [
            self._text(operation_type)
            for operation_type in (operation_types or [])
            if self._text(operation_type)
        ]
        normalized_statuses = [
            self._text(status)
            for status in (statuses or [])
            if self._text(status)
        ]
        if not normalized_types or not normalized_statuses or not self.db_path.exists():
            return []
        limit = max(1, min(int(limit or 100), 5000))
        type_placeholders = ", ".join("?" for _ in normalized_types)
        status_placeholders = ", ".join("?" for _ in normalized_statuses)
        due_sql = ""
        due_params = ()
        if due_at is not None:
            due_sql = """AND ((status='sync_pending' AND
                COALESCE(json_extract(result_json, '$.available_at'), 0)<=?)
                OR (status='processing' AND updated_at<=?))"""
            due_params = (due_at, due_at - processing_lease_seconds)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    f"""
                    SELECT *
                    FROM repair_management_operations
                    WHERE operation_type IN ({type_placeholders})
                      AND status IN ({status_placeholders})
                      {due_sql}
                    ORDER BY updated_at ASC
                    LIMIT ?
                    """,
                    (*normalized_types, *normalized_statuses, *due_params, limit),
                ).fetchall()
        return [
            payload
            for row in rows
            if (
                payload := self._repair_management_operation_payload(
                    row,
                    created=False,
                )
            )
            is not None
        ]

    def update_repair_management_operation(
        self,
        operation_id: str,
        *,
        status: str,
        record_id: str | None = None,
        summary_record_id: str | None = None,
        result: dict[str, Any] | None = None,
        error: str | None = None,
        expected_updated_at: float | None = None,
    ) -> bool:
        operation_id = self._text(operation_id)
        status = self._text(status)
        if not operation_id or not status:
            return False
        now = time.time()
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT record_id, summary_record_id, result_json, last_error, updated_at "
                    "FROM repair_management_operations WHERE operation_id = ?",
                    (operation_id,),
                ).fetchone()
                if row is None:
                    return False
                if expected_updated_at is not None and row["updated_at"] != expected_updated_at:
                    return False
                next_record_id = (
                    self._text(record_id)
                    if record_id is not None
                    else str(row["record_id"] or "")
                )
                next_summary_id = (
                    self._text(summary_record_id)
                    if summary_record_id is not None
                    else str(row["summary_record_id"] or "")
                )
                next_result = (
                    self._json(dict(result or {}))
                    if result is not None
                    else str(row["result_json"] or "{}")
                )
                next_error = (
                    self._text(error)
                    if error is not None
                    else str(row["last_error"] or "")
                )
                cursor = conn.execute(
                    """
                    UPDATE repair_management_operations
                    SET status = ?, record_id = ?, summary_record_id = ?,
                        result_json = ?, last_error = ?, updated_at = ?
                    WHERE operation_id = ?
                    """,
                    (
                        status,
                        next_record_id,
                        next_summary_id,
                        next_result,
                        next_error,
                        now,
                        operation_id,
                    ),
                )
                conn.commit()
                return bool(cursor.rowcount)

    def cleanup_repair_management_operations(
        self,
        *,
        completed_before: float,
        failed_before: float,
        limit: int = 2000,
    ) -> dict[str, int]:
        if not self.db_path.exists():
            return {"completed": 0, "failed": 0}
        max_rows = max(1, min(int(limit or 2000), 10000))
        deleted = {"completed": 0, "failed": 0}
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                completed_cursor = conn.execute(
                    """
                    DELETE FROM repair_management_operations
                    WHERE operation_id IN (
                        SELECT operation_id
                        FROM repair_management_operations
                        WHERE status = 'completed' AND updated_at < ?
                          AND operation_id NOT LIKE 'event-end-transfer:%'
                        ORDER BY updated_at ASC
                        LIMIT ?
                    )
                    """,
                    (float(completed_before or 0), max_rows),
                )
                deleted["completed"] = max(
                    0, int(completed_cursor.rowcount or 0)
                )
                remaining = max(0, max_rows - deleted["completed"])
                if remaining:
                    failed_cursor = conn.execute(
                        """
                        DELETE FROM repair_management_operations
                        WHERE operation_id IN (
                            SELECT operation_id
                            FROM repair_management_operations
                            WHERE status = 'failed' AND updated_at < ?
                            ORDER BY updated_at ASC
                            LIMIT ?
                        )
                        """,
                        (float(failed_before or 0), remaining),
                    )
                    deleted["failed"] = max(
                        0, int(failed_cursor.rowcount or 0)
                    )
                conn.commit()
        return deleted

    @classmethod
    def _business_operation_audit_payload(
        cls,
        row: sqlite3.Row | None,
    ) -> dict[str, Any] | None:
        if row is None:
            return None
        related_ids = cls._loads(str(row["related_record_ids_json"] or ""), [])
        metadata = cls._loads(str(row["metadata_json"] or ""), {})
        return {
            "audit_id": str(row["audit_id"] or ""),
            "operation_id": str(row["operation_id"] or ""),
            "domain": str(row["domain"] or ""),
            "action": str(row["action"] or ""),
            "status": str(row["status"] or ""),
            "scope": str(row["scope"] or ""),
            "actor_open_id": str(row["actor_open_id"] or ""),
            "actor_name": str(row["actor_name"] or ""),
            "active_item_id": str(row["active_item_id"] or ""),
            "source_record_id": str(row["source_record_id"] or ""),
            "target_record_id": str(row["target_record_id"] or ""),
            "summary_record_id": str(row["summary_record_id"] or ""),
            "related_record_ids": related_ids if isinstance(related_ids, list) else [],
            "remote_written": bool(row["remote_written"]),
            "message_sent": bool(row["message_sent"]),
            "warning": str(row["warning"] or ""),
            "error_stage": str(row["error_stage"] or ""),
            "error": str(row["error"] or ""),
            "metadata": metadata if isinstance(metadata, dict) else {},
            "started_at": float(row["started_at"] or 0),
            "completed_at": float(row["completed_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    def record_business_operation_audit(
        self,
        *,
        audit_id: str = "",
        operation_id: str | None = None,
        domain: str | None = None,
        action: str | None = None,
        status: str,
        scope: str | None = None,
        actor_open_id: str | None = None,
        actor_name: str | None = None,
        active_item_id: str | None = None,
        source_record_id: str | None = None,
        target_record_id: str | None = None,
        summary_record_id: str | None = None,
        related_record_ids: list[str] | tuple[str, ...] | None = None,
        remote_written: bool | None = None,
        message_sent: bool | None = None,
        warning: str | None = None,
        error_stage: str | None = None,
        error: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        from .impersonation_context import CURRENT_IMPERSONATION, audit_metadata
        grant = CURRENT_IMPERSONATION.get()
        if grant is not None:
            actor_open_id, actor_name = grant['operator_open_id'], grant['operator_name']
            metadata = {**(metadata or {}), 'impersonation': audit_metadata(grant)}
        normalized_audit_id = self._text(audit_id) or uuid.uuid4().hex
        normalized_status = self._text(status).lower() or "unknown"
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                existing_row = conn.execute(
                    "SELECT * FROM business_operation_audits WHERE audit_id = ?",
                    (normalized_audit_id,),
                ).fetchone()
                existing = self._business_operation_audit_payload(existing_row) or {}

                def text_value(value: str | None, key: str) -> str:
                    return (
                        self._text(value)
                        if value is not None
                        else self._text(existing.get(key))
                    )

                normalized_related = (
                    list(
                        dict.fromkeys(
                            self._text(value)
                            for value in (related_record_ids or [])
                            if self._text(value)
                        )
                    )
                    if related_record_ids is not None
                    else list(existing.get("related_record_ids") or [])
                )
                normalized_metadata = dict(existing.get("metadata") or {})
                if metadata is not None:
                    normalized_metadata.update(dict(metadata or {}))
                is_restart = normalized_status == "started"
                is_terminal = normalized_status in {
                    "success",
                    "failed",
                    "cancelled",
                    "completed",
                }
                completed_at = (
                    now
                    if is_terminal
                    else 0.0
                    if is_restart
                    else float(existing.get("completed_at") or 0)
                )
                started_at = (
                    now
                    if is_restart
                    else float(existing.get("started_at") or now)
                )

                def result_flag(value: bool | None, key: str) -> int:
                    if value is not None:
                        return int(bool(value))
                    if is_restart:
                        return 0
                    return int(bool(existing.get(key)))

                def result_text(value: str | None, key: str) -> str:
                    if value is not None:
                        return self._text(value)
                    if is_restart:
                        return ""
                    return self._text(existing.get(key))

                values = (
                    normalized_audit_id,
                    text_value(operation_id, "operation_id"),
                    text_value(domain, "domain") or "unknown",
                    text_value(action, "action") or "unknown",
                    normalized_status,
                    text_value(scope, "scope"),
                    text_value(actor_open_id, "actor_open_id"),
                    text_value(actor_name, "actor_name"),
                    text_value(active_item_id, "active_item_id"),
                    text_value(source_record_id, "source_record_id"),
                    text_value(target_record_id, "target_record_id"),
                    text_value(summary_record_id, "summary_record_id"),
                    self._json(normalized_related),
                    result_flag(remote_written, "remote_written"),
                    result_flag(message_sent, "message_sent"),
                    result_text(warning, "warning"),
                    result_text(error_stage, "error_stage"),
                    result_text(error, "error"),
                    self._json(normalized_metadata),
                    started_at,
                    completed_at,
                    now,
                )
                conn.execute(
                    """
                    INSERT INTO business_operation_audits(
                        audit_id, operation_id, domain, action, status, scope,
                        actor_open_id, actor_name, active_item_id,
                        source_record_id, target_record_id, summary_record_id,
                        related_record_ids_json, remote_written, message_sent,
                        warning, error_stage, error, metadata_json,
                        started_at, completed_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(audit_id) DO UPDATE SET
                        operation_id=excluded.operation_id,
                        domain=excluded.domain,
                        action=excluded.action,
                        status=excluded.status,
                        scope=excluded.scope,
                        actor_open_id=excluded.actor_open_id,
                        actor_name=excluded.actor_name,
                        active_item_id=excluded.active_item_id,
                        source_record_id=excluded.source_record_id,
                        target_record_id=excluded.target_record_id,
                        summary_record_id=excluded.summary_record_id,
                        related_record_ids_json=excluded.related_record_ids_json,
                        remote_written=excluded.remote_written,
                        message_sent=excluded.message_sent,
                        warning=excluded.warning,
                        error_stage=excluded.error_stage,
                        error=excluded.error,
                        metadata_json=excluded.metadata_json,
                        started_at=excluded.started_at,
                        completed_at=excluded.completed_at,
                        updated_at=excluded.updated_at
                    """,
                    values,
                )
                row = conn.execute(
                    "SELECT * FROM business_operation_audits WHERE audit_id = ?",
                    (normalized_audit_id,),
                ).fetchone()
                conn.commit()
        return self._business_operation_audit_payload(row) or {}

    def list_business_operation_audits(
        self,
        *,
        domain: str = "",
        statuses: tuple[str, ...] | list[str] = (),
        scope: str = "",
        operation_id: str = "",
        before: float = 0,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        clauses: list[str] = []
        params: list[Any] = []
        normalized_domain = self._text(domain)
        if normalized_domain:
            clauses.append("domain = ?")
            params.append(normalized_domain)
        normalized_statuses = [
            self._text(item).lower()
            for item in (statuses or [])
            if self._text(item)
        ]
        if normalized_statuses:
            clauses.append(
                f"status IN ({', '.join('?' for _ in normalized_statuses)})"
            )
            params.extend(normalized_statuses)
        normalized_scope = self._text(scope).upper()
        if normalized_scope:
            clauses.append("UPPER(scope) = ?")
            params.append(normalized_scope)
        normalized_operation_id = self._text(operation_id)
        if normalized_operation_id:
            clauses.append("operation_id = ?")
            params.append(normalized_operation_id)
        if float(before or 0) > 0:
            clauses.append("updated_at < ?")
            params.append(float(before))
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        max_limit = max(1, min(int(limit or 100), 1000))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    f"""
                    SELECT * FROM business_operation_audits
                    {where_sql}
                    ORDER BY updated_at DESC, audit_id DESC
                    LIMIT ?
                    """,
                    (*params, max_limit),
                ).fetchall()
        return [
            payload
            for row in rows
            if (payload := self._business_operation_audit_payload(row)) is not None
        ]

    def cleanup_business_operation_audits(
        self,
        *,
        terminal_retention_seconds: float = 90 * 24 * 3600,
        unfinished_retention_seconds: float = 7 * 24 * 3600,
        max_delete: int = 2000,
    ) -> int:
        if not self.db_path.exists():
            return 0
        now = time.time()
        terminal_before = now - max(3600.0, float(terminal_retention_seconds or 0))
        unfinished_before = now - max(
            3600.0, float(unfinished_retention_seconds or 0)
        )
        delete_limit = max(1, min(int(max_delete or 2000), 10000))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    DELETE FROM business_operation_audits
                    WHERE audit_id IN (
                        SELECT audit_id
                        FROM business_operation_audits
                        WHERE (
                            status IN ('success', 'failed', 'cancelled', 'completed')
                            AND updated_at < ?
                        ) OR (
                            status NOT IN ('success', 'failed', 'cancelled', 'completed')
                            AND updated_at < ?
                        )
                        ORDER BY updated_at ASC, audit_id ASC
                        LIMIT ?
                    )
                    """,
                    (terminal_before, unfinished_before, delete_limit),
                )
                conn.commit()
                return max(0, int(cursor.rowcount or 0))

    @classmethod
    def _deletion_audit_payload(
        cls,
        row: sqlite3.Row | None,
    ) -> dict[str, Any] | None:
        if row is None:
            return None
        detail = cls._loads(str(row["detail_json"] or ""), {})
        return {
            "audit_id": str(row["audit_id"] or ""),
            "operation_id": str(row["operation_id"] or ""),
            "source": str(row["source"] or ""),
            "deletion_type": str(row["deletion_type"] or ""),
            "business_type": str(row["business_type"] or ""),
            "scope": str(row["scope"] or ""),
            "record_name": str(row["record_name"] or ""),
            "actor_name": str(row["actor_name"] or ""),
            "actor_open_id": str(row["actor_open_id"] or ""),
            "source_record_id": str(row["source_record_id"] or ""),
            "target_record_id": str(row["target_record_id"] or ""),
            "local_record_id": str(row["local_record_id"] or ""),
            "remote_deleted": bool(row["remote_deleted"]),
            "local_only": bool(row["local_only"]),
            "detail": detail if isinstance(detail, dict) else {},
            "status": str(row["status"] or ""),
            "attempts": int(row["attempts"] or 0),
            "remote_record_id": str(row["remote_record_id"] or ""),
            "last_error": str(row["last_error"] or ""),
            "next_attempt_at": float(row["next_attempt_at"] or 0),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
            "uploaded_at": float(row["uploaded_at"] or 0),
        }

    def enqueue_deletion_audit(
        self,
        *,
        audit_id: str,
        operation_id: str = "",
        source: str = "",
        deletion_type: str = "",
        business_type: str = "",
        scope: str = "",
        record_name: str = "",
        actor_name: str = "",
        actor_open_id: str = "",
        source_record_id: str = "",
        target_record_id: str = "",
        local_record_id: str = "",
        remote_deleted: bool = False,
        local_only: bool = False,
        detail: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        normalized_audit_id = self._text(audit_id)
        if not normalized_audit_id:
            raise ValueError("删除审计 audit_id 不能为空。")
        now = time.time()
        try:
            detail_json = json.dumps(
                dict(detail or {}),
                ensure_ascii=False,
                separators=(",", ":"),
                default=str,
            )
        except Exception as exc:
            detail_json = self._json({"serialization_error": str(exc)[:500]})
        values = (
            normalized_audit_id,
            self._text(operation_id),
            self._text(source),
            self._text(deletion_type),
            self._text(business_type),
            self._text(scope).upper(),
            self._text(record_name),
            self._text(actor_name),
            self._text(actor_open_id),
            self._text(source_record_id),
            self._text(target_record_id),
            self._text(local_record_id),
            int(bool(remote_deleted)),
            int(bool(local_only)),
            detail_json,
            now,
            now,
        )
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT INTO deletion_audit_outbox(
                        audit_id, operation_id, source, deletion_type,
                        business_type, scope, record_name, actor_name,
                        actor_open_id, source_record_id, target_record_id,
                        local_record_id, remote_deleted, local_only,
                        detail_json, status, attempts, remote_record_id,
                        last_error, next_attempt_at, created_at, updated_at,
                        uploaded_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                              'pending', 0, '', '', 0, ?, ?, 0)
                    ON CONFLICT(audit_id) DO NOTHING
                    """,
                    values,
                )
                row = conn.execute(
                    "SELECT * FROM deletion_audit_outbox WHERE audit_id = ?",
                    (normalized_audit_id,),
                ).fetchone()
                conn.commit()
        return self._deletion_audit_payload(row) or {}

    def cleanup_uploaded_deletion_audits(
        self,
        *,
        retention_seconds: float = 30 * 24 * 3600,
        max_delete: int = 1000,
    ) -> int:
        """Remove only local queue rows already persisted to the audit table."""

        if not self.db_path.exists():
            return 0
        uploaded_before = time.time() - max(
            24 * 3600.0,
            float(retention_seconds or 0),
        )
        delete_limit = max(1, min(int(max_delete or 1000), 10000))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    DELETE FROM deletion_audit_outbox
                    WHERE audit_id IN (
                        SELECT audit_id
                        FROM deletion_audit_outbox
                        WHERE status = 'uploaded'
                          AND uploaded_at > 0
                          AND uploaded_at < ?
                        ORDER BY uploaded_at ASC, audit_id ASC
                        LIMIT ?
                    )
                    """,
                    (uploaded_before, delete_limit),
                )
                conn.commit()
                return max(0, int(cursor.rowcount or 0))

    def list_pending_deletion_audits(
        self,
        *,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        max_limit = max(1, min(int(limit or 50), 500))
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT * FROM deletion_audit_outbox
                    WHERE status IN ('pending', 'failed')
                      AND next_attempt_at <= ?
                    ORDER BY created_at ASC, audit_id ASC
                    LIMIT ?
                    """,
                    (now, max_limit),
                ).fetchall()
        return [
            payload
            for row in rows
            if (payload := self._deletion_audit_payload(row)) is not None
        ]

    def mark_deletion_audit_uploaded(
        self,
        audit_id: str,
        *,
        remote_record_id: str = "",
    ) -> dict[str, Any]:
        normalized_audit_id = self._text(audit_id)
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    UPDATE deletion_audit_outbox
                    SET status = 'uploaded', remote_record_id = ?,
                        last_error = '', next_attempt_at = 0,
                        uploaded_at = ?, updated_at = ?
                    WHERE audit_id = ?
                    """,
                    (self._text(remote_record_id), now, now, normalized_audit_id),
                )
                row = conn.execute(
                    "SELECT * FROM deletion_audit_outbox WHERE audit_id = ?",
                    (normalized_audit_id,),
                ).fetchone()
                conn.commit()
        return self._deletion_audit_payload(row) or {}

    def mark_deletion_audit_failed(
        self,
        audit_id: str,
        *,
        error: str,
    ) -> dict[str, Any]:
        normalized_audit_id = self._text(audit_id)
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                current = conn.execute(
                    "SELECT attempts FROM deletion_audit_outbox WHERE audit_id = ?",
                    (normalized_audit_id,),
                ).fetchone()
                attempts = int(current["attempts"] or 0) + 1 if current else 1
                retry_delay = min(3600.0, 15.0 * (2 ** min(attempts - 1, 8)))
                conn.execute(
                    """
                    UPDATE deletion_audit_outbox
                    SET status = 'failed', attempts = ?, last_error = ?,
                        next_attempt_at = ?, updated_at = ?
                    WHERE audit_id = ? AND status != 'uploaded'
                    """,
                    (
                        attempts,
                        self._text(error)[:2000],
                        now + retry_delay,
                        now,
                        normalized_audit_id,
                    ),
                )
                row = conn.execute(
                    "SELECT * FROM deletion_audit_outbox WHERE audit_id = ?",
                    (normalized_audit_id,),
                ).fetchone()
                conn.commit()
        return self._deletion_audit_payload(row) or {}

    def append_repair_management_change(
        self,
        *,
        entity_type: str,
        action: str,
        record_id: str = "",
        summary_record_id: str = "",
        scope_codes: list[str] | tuple[str, ...] | None = None,
        payload: dict[str, Any] | None = None,
    ) -> int:
        normalized_entity = self._text(entity_type)
        normalized_action = self._text(action)
        if not normalized_entity or not normalized_action:
            return 0
        normalized_scopes = list(
            dict.fromkeys(
                self._text(value).upper()
                for value in (scope_codes or [])
                if self._text(value)
            )
        )
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    INSERT INTO repair_management_change_log(
                        entity_type, action, record_id, summary_record_id,
                        scope_codes_json, payload_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        normalized_entity,
                        normalized_action,
                        self._text(record_id),
                        self._text(summary_record_id),
                        self._json(normalized_scopes),
                        self._json(dict(payload or {})),
                        now,
                    ),
                )
                conn.commit()
                return max(0, int(cursor.lastrowid or 0))

    def latest_repair_management_change_id(self) -> int:
        if not self.db_path.exists():
            return 0
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT COALESCE(MAX(id), 0) AS max_id "
                    "FROM repair_management_change_log"
                ).fetchone()
        return int(row["max_id"] or 0) if row else 0

    def list_repair_management_changes(
        self,
        *,
        after_id: int = 0,
        scope: str = "ALL",
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        if not self.db_path.exists():
            return []
        normalized_scope = self._text(scope).upper() or "ALL"
        clauses = ["id > ?"]
        params: list[Any] = [max(0, int(after_id or 0))]
        if normalized_scope == "CAMPUS":
            clauses.append(
                """
                (
                    json_array_length(scope_codes_json) = 0
                    OR (
                        SELECT COUNT(DISTINCT UPPER(CAST(value AS TEXT)))
                        FROM json_each(
                            repair_management_change_log.scope_codes_json
                        )
                        WHERE UPPER(CAST(value AS TEXT))
                              IN ('110', 'A', 'B', 'C', 'D', 'E', 'H')
                    ) >= 2
                )
                """
            )
        elif normalized_scope != "ALL":
            clauses.append(
                """
                (
                    json_array_length(scope_codes_json) = 0
                    OR EXISTS (
                        SELECT 1
                        FROM json_each(
                            repair_management_change_log.scope_codes_json
                        )
                        WHERE UPPER(CAST(value AS TEXT)) = ?
                    )
                )
                """
            )
            params.append(normalized_scope)
        max_limit = max(1, min(int(limit or 100), 500))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    f"""
                    SELECT *
                    FROM repair_management_change_log
                    WHERE {' AND '.join(clauses)}
                    ORDER BY id ASC
                    LIMIT ?
                    """,
                    (*params, max_limit),
                ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            scopes = self._loads(str(row["scope_codes_json"] or ""), [])
            payload = self._loads(str(row["payload_json"] or ""), {})
            result.append(
                {
                    "id": int(row["id"] or 0),
                    "entity_type": str(row["entity_type"] or ""),
                    "action": str(row["action"] or ""),
                    "record_id": str(row["record_id"] or ""),
                    "summary_record_id": str(row["summary_record_id"] or ""),
                    "scope_codes": scopes if isinstance(scopes, list) else [],
                    "payload": payload if isinstance(payload, dict) else {},
                    "created_at": float(row["created_at"] or 0),
                }
            )
        return result

    def cleanup_repair_management_changes(
        self,
        *,
        before: float,
        keep_latest: int = 10000,
    ) -> int:
        if not self.db_path.exists():
            return 0
        keep_latest = max(100, min(int(keep_latest or 10000), 100000))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    DELETE FROM repair_management_change_log
                    WHERE created_at < ?
                      AND id < COALESCE(
                          (
                              SELECT MIN(id)
                              FROM (
                                  SELECT id
                                  FROM repair_management_change_log
                                  ORDER BY id DESC
                                  LIMIT ?
                              )
                          ),
                          9223372036854775807
                      )
                    """,
                    (float(before or 0), keep_latest),
                )
                conn.commit()
                return max(0, int(cursor.rowcount or 0))

    def upsert_runtime_queue_item(
        self,
        queue_name: str,
        job_id: str,
        *,
        status: str = "queued",
        payload: dict[str, Any] | None = None,
        available_at: float | None = None,
        error: str = "",
    ) -> bool:
        queue_name = self._text(queue_name)
        job_id = self._text(job_id)
        status = self._text(status) or "queued"
        if not queue_name or not job_id:
            return False
        now = time.time()
        available = float(available_at if available_at is not None else now)
        normalized = dict(payload or {})
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT INTO runtime_task_queue(
                        queue_name, job_id, status, available_at, lease_until,
                        attempts, last_error, payload_json, created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, 0, 0, ?, ?, ?, ?)
                    ON CONFLICT(queue_name, job_id) DO UPDATE SET
                        status = CASE WHEN runtime_task_queue.status = 'event_waiting'
                                           AND excluded.status = 'queued'
                                      THEN runtime_task_queue.status ELSE excluded.status END,
                        available_at = excluded.available_at,
                        lease_until = 0,
                        last_error = excluded.last_error,
                        payload_json = excluded.payload_json,
                        updated_at = excluded.updated_at
                    """,
                    (
                        queue_name,
                        job_id,
                        status,
                        available,
                        self._text(error),
                        self._json(normalized),
                        now,
                        now,
                    ),
                )
                conn.commit()
        return True

    def mark_runtime_queue_item(
        self,
        queue_name: str,
        job_id: str,
        status: str,
        *,
        error: str = "",
    ) -> bool:
        queue_name = self._text(queue_name)
        job_id = self._text(job_id)
        status = self._text(status) or "done"
        if not queue_name or not job_id:
            return False
        now = time.time()
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    UPDATE runtime_task_queue
                    SET status = ?,
                        last_error = ?,
                        lease_until = CASE WHEN ? = 'processing' THEN lease_until ELSE 0 END,
                        updated_at = ?
                    WHERE queue_name = ? AND job_id = ?
                    """,
                    (status, self._text(error), status, now, queue_name, job_id),
                )
                conn.commit()
                return bool(cursor.rowcount)

    def lease_runtime_queue_items(
        self,
        queue_name: str,
        *,
        limit: int = 1,
        lease_seconds: float = 30.0,
        exclude_job_ids: tuple[str, ...] = (),
    ) -> list[dict[str, Any]]:
        queue_name = self._text(queue_name)
        if not queue_name:
            return []
        limit = max(1, min(int(limit or 1), 50))
        now = time.time()
        lease_until = now + max(1.0, float(lease_seconds or 30.0))
        excluded = tuple(str(value) for value in exclude_job_ids)
        exclusion = (
            " AND job_id NOT IN (" + ",".join("?" for _ in excluded) + ")"
            if excluded else ""
        )
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                pending = conn.execute(
                    f"""
                    SELECT 1 FROM runtime_task_queue
                    WHERE queue_name = ?
                      AND (
                        (status = 'queued' AND available_at <= ?)
                        OR (status = 'processing' AND lease_until > 0 AND lease_until <= ?)
                      )
                      {exclusion}
                    LIMIT 1
                    """,
                    (queue_name, now, now, *excluded),
                ).fetchone()
                if not pending:
                    return []
                conn.execute("BEGIN IMMEDIATE")
                rows = conn.execute(
                    f"""
                    SELECT queue_name, job_id, status, available_at, lease_until,
                           attempts, last_error, payload_json, created_at, updated_at
                    FROM runtime_task_queue
                    WHERE queue_name = ?
                      AND (
                        (status = 'queued' AND available_at <= ?)
                        OR (status = 'processing' AND lease_until > 0 AND lease_until <= ?)
                      )
                      {exclusion}
                    ORDER BY available_at ASC, updated_at ASC
                    LIMIT ?
                    """,
                    (queue_name, now, now, *excluded, limit),
                ).fetchall()
                keys = [str(row["job_id"] or "") for row in rows if str(row["job_id"] or "")]
                for job_id in keys:
                    conn.execute(
                        """
                        UPDATE runtime_task_queue
                        SET status = 'processing',
                            lease_until = ?,
                            attempts = attempts + 1,
                            updated_at = ?
                        WHERE queue_name = ? AND job_id = ?
                        """,
                        (lease_until, now, queue_name, job_id),
                    )
                conn.commit()
        leased: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            leased.append(
                {
                    "queue_name": str(row["queue_name"] or ""),
                    "job_id": str(row["job_id"] or ""),
                    "status": "processing",
                    "available_at": float(row["available_at"] or 0),
                    "lease_until": lease_until,
                    "attempts": int(row["attempts"] or 0) + 1,
                    "last_error": str(row["last_error"] or ""),
                    "payload": payload if isinstance(payload, dict) else {},
                    "created_at": float(row["created_at"] or 0),
                    "updated_at": now,
                }
            )
        return leased

    def list_runtime_queue_items(
        self,
        queue_name: str,
        *,
        statuses: tuple[str, ...] | list[str] = ("queued",),
        due_only: bool = False,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        queue_name = self._text(queue_name)
        if not queue_name:
            return []
        normalized_statuses = [
            self._text(status)
            for status in (statuses or [])
            if self._text(status)
        ]
        if not normalized_statuses:
            return []
        limit = max(1, min(int(limit or 100), 500))
        placeholders = ", ".join("?" for _ in normalized_statuses)
        params: list[Any] = [queue_name, *normalized_statuses]
        due_clause = ""
        if due_only:
            due_clause = " AND available_at <= ?"
            params.append(time.time())
        params.append(limit)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    f"""
                    SELECT queue_name, job_id, status, available_at, lease_until,
                           attempts, last_error, payload_json, created_at, updated_at
                    FROM runtime_task_queue
                    WHERE queue_name = ?
                      AND status IN ({placeholders})
                      {due_clause}
                    ORDER BY available_at ASC, updated_at ASC
                    LIMIT ?
                    """,
                    tuple(params),
                ).fetchall()
        items: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            items.append(
                {
                    "queue_name": str(row["queue_name"] or ""),
                    "job_id": str(row["job_id"] or ""),
                    "status": str(row["status"] or ""),
                    "available_at": float(row["available_at"] or 0),
                    "lease_until": float(row["lease_until"] or 0),
                    "attempts": int(row["attempts"] or 0),
                    "last_error": str(row["last_error"] or ""),
                    "payload": payload if isinstance(payload, dict) else {},
                    "created_at": float(row["created_at"] or 0),
                    "updated_at": float(row["updated_at"] or 0),
                }
            )
        return items

    def lease_runtime_queue_item(
        self,
        queue_name: str,
        job_id: str,
        *,
        lease_seconds: float = 30.0,
    ) -> bool:
        queue_name = self._text(queue_name)
        job_id = self._text(job_id)
        if not queue_name or not job_id:
            return False
        now = time.time()
        lease_until = now + max(1.0, float(lease_seconds or 30.0))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    UPDATE runtime_task_queue
                    SET status = 'processing',
                        lease_until = ?,
                        attempts = attempts + 1,
                        updated_at = ?
                    WHERE queue_name = ?
                      AND job_id = ?
                      AND (
                        (status = 'queued' AND available_at <= ?)
                        OR (status = 'processing' AND lease_until > 0 AND lease_until <= ?)
                      )
                    """,
                    (lease_until, now, queue_name, job_id, now, now),
                )
                conn.commit()
                return bool(cursor.rowcount)

    def requeue_runtime_queue_item(
        self,
        queue_name: str,
        job_id: str,
        *,
        available_at: float | None = None,
        error: str = "",
    ) -> bool:
        queue_name = self._text(queue_name)
        job_id = self._text(job_id)
        if not queue_name or not job_id:
            return False
        now = time.time()
        available = float(available_at if available_at is not None else now)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    UPDATE runtime_task_queue
                    SET status = 'queued',
                        available_at = ?,
                        lease_until = 0,
                        last_error = ?,
                        updated_at = ?
                    WHERE queue_name = ? AND job_id = ?
                    """,
                    (available, self._text(error), now, queue_name, job_id),
                )
                conn.commit()
                return bool(cursor.rowcount)

    def runtime_queue_counts(self) -> dict[str, dict[str, int]]:
        if not self.db_path.exists():
            return {}
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT queue_name, status, COUNT(*) AS count
                    FROM runtime_task_queue
                    GROUP BY queue_name, status
                    """
                ).fetchall()
        counts: dict[str, dict[str, int]] = {}
        for row in rows:
            queue_name = str(row["queue_name"] or "")
            status = str(row["status"] or "")
            if not queue_name or not status:
                continue
            counts.setdefault(queue_name, {})[status] = int(row["count"] or 0)
        return counts

    def runtime_queue_details(self) -> dict[str, dict[str, int]]:
        if not self.db_path.exists():
            return {}
        now = time.time()
        with self._lock:
            with self._operation_connection() as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT queue_name,
                           SUM(CASE WHEN status = 'queued' AND available_at <= ? THEN 1 ELSE 0 END) AS queued_due,
                           SUM(CASE WHEN status = 'queued' AND available_at > ? THEN 1 ELSE 0 END) AS queued_future,
                           SUM(CASE WHEN status = 'processing' AND lease_until > ? THEN 1 ELSE 0 END) AS processing_active,
                           SUM(CASE WHEN status = 'processing' AND lease_until > 0 AND lease_until <= ? THEN 1 ELSE 0 END) AS processing_expired,
                           SUM(CASE WHEN status IN ('done', 'failed', 'cancelled', 'interrupted') THEN 1 ELSE 0 END) AS terminal
                    FROM runtime_task_queue
                    GROUP BY queue_name
                    """,
                    (now, now, now, now),
                ).fetchall()
        details: dict[str, dict[str, int]] = {}
        for row in rows:
            queue_name = str(row["queue_name"] or "")
            if not queue_name:
                continue
            details[queue_name] = {
                "queued_due": int(row["queued_due"] or 0),
                "queued_future": int(row["queued_future"] or 0),
                "processing_active": int(row["processing_active"] or 0),
                "processing_expired": int(row["processing_expired"] or 0),
                "terminal": int(row["terminal"] or 0),
            }
        return details

    def reset_runtime_queue_incomplete(
        self,
        *,
        status: str = "interrupted",
        error: str = "程序重启，队列状态已重置。",
    ) -> int:
        final_status = self._text(status) or "interrupted"
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    UPDATE runtime_task_queue
                    SET status = ?, last_error = ?, lease_until = 0, updated_at = ?
                    WHERE status NOT IN ('done', 'failed', 'cancelled', 'interrupted')
                    """,
                    (final_status, self._text(error), now),
                )
                conn.commit()
                return int(cursor.rowcount or 0)

    def cleanup_runtime_queue_items(
        self,
        *,
        retention_seconds: int = 86400,
        max_delete: int = 500,
    ) -> int:
        retention_seconds = max(60, int(retention_seconds or 0))
        max_delete = max(1, min(int(max_delete or 500), 2000))
        cutoff = time.time() - retention_seconds
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT queue_name, job_id
                    FROM runtime_task_queue
                    WHERE status IN ('done', 'failed', 'cancelled') AND updated_at < ?
                    ORDER BY updated_at ASC
                    LIMIT ?
                    """,
                    (cutoff, max_delete),
                ).fetchall()
                keys = [
                    (str(row["queue_name"] or ""), str(row["job_id"] or ""))
                    for row in rows
                ]
                for queue_name, job_id in keys:
                    if queue_name and job_id:
                        conn.execute(
                            """
                            DELETE FROM runtime_task_queue
                            WHERE queue_name = ? AND job_id = ?
                            """,
                            (queue_name, job_id),
                        )
                conn.commit()
        return len(keys)

    def import_jsonl_events_once(
        self, source: str, path: str | Path, *, marker: str = ""
    ) -> dict[str, Any]:
        source = self._text(source) or "unknown"
        file_path = Path(path)
        marker_key = marker or f"append_events_legacy_imported:{source}"
        result = {
            "source": source,
            "path": os.fspath(file_path),
            "exists": file_path.exists(),
            "imported": 0,
            "skipped": 0,
            "already_imported": False,
            "error": "",
        }
        if not result["exists"]:
            return result

        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT value FROM meta WHERE key = ?",
                    (marker_key,),
                ).fetchone()
                if row:
                    result["already_imported"] = True
                    return result

                conn.execute("BEGIN IMMEDIATE")
                fallback_ts = time.time()
                try:
                    with file_path.open("r", encoding="utf-8") as fh:
                        for line in fh:
                            raw_line = (line or "").strip()
                            if not raw_line:
                                continue
                            try:
                                payload = json.loads(raw_line)
                            except Exception:
                                result["skipped"] += 1
                                continue
                            if not isinstance(payload, dict):
                                result["skipped"] += 1
                                continue
                            conn.execute(
                                """
                                INSERT INTO append_events(source, payload_json, created_at)
                                VALUES (?, ?, ?)
                                """,
                                (
                                    source,
                                    self._json(payload),
                                    self._event_created_at(payload, fallback_ts),
                                ),
                            )
                            result["imported"] += 1
                    conn.execute(
                        "INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)",
                        (
                            marker_key,
                            self._json(
                                {
                                    "path": os.fspath(file_path),
                                    "imported": result["imported"],
                                    "skipped": result["skipped"],
                                    "time": fallback_ts,
                                }
                            ),
                        ),
                    )
                    conn.commit()
                except Exception as exc:
                    conn.rollback()
                    result["error"] = str(exc)
        return result

    def get_last_event_id(self, source: str) -> int:
        source = self._text(source)
        if not source or not self.db_path.exists():
            return 0
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT MAX(id) AS max_id FROM append_events WHERE source = ?",
                    (source,),
                ).fetchone()
        try:
            return int((row or {})["max_id"] or 0)
        except Exception:
            return 0

    def list_events_after(
        self, source: str, last_id: int = 0, *, limit: int = 200
    ) -> list[dict[str, Any]]:
        source = self._text(source)
        if not source or not self.db_path.exists():
            return []
        try:
            last_id = int(last_id or 0)
        except Exception:
            last_id = 0
        limit = max(1, min(int(limit or 200), 1000))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                rows = conn.execute(
                    """
                    SELECT id, payload_json, created_at
                    FROM append_events
                    WHERE source = ? AND id > ?
                    ORDER BY id ASC
                    LIMIT ?
                    """,
                    (source, last_id, limit),
                ).fetchall()
        events: list[dict[str, Any]] = []
        for row in rows:
            payload = self._loads(str(row["payload_json"] or ""), {})
            if not isinstance(payload, dict):
                continue
            events.append(
                {
                    "id": int(row["id"] or 0),
                    "source": source,
                    "payload": payload,
                    "created_at": float(row["created_at"] or 0),
                }
            )
        return events

    def cleanup_append_events(
        self,
        *,
        source: str = "",
        retention_seconds: int = 3 * 24 * 3600,
        keep_latest: int = 5000,
        max_delete: int = 2000,
    ) -> dict[str, int]:
        source = self._text(source)
        retention_seconds = max(60, int(retention_seconds or 0))
        keep_latest = max(0, int(keep_latest or 0))
        max_delete = max(1, min(int(max_delete or 2000), 10000))
        now = time.time()
        cutoff = now - retention_seconds
        removed = 0
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                params: list[Any] = []
                source_clause = ""
                if source:
                    source_clause = "AND source = ?"
                    params.append(source)
                protected_min_id = 0
                if keep_latest > 0:
                    row = conn.execute(
                        f"""
                        SELECT MIN(id) AS min_id
                        FROM (
                            SELECT id
                            FROM append_events
                            WHERE 1=1 {source_clause}
                            ORDER BY id DESC
                            LIMIT ?
                        )
                        """,
                        (*params, keep_latest),
                    ).fetchone()
                    protected_min_id = int((row or {})["min_id"] or 0) if row else 0
                delete_params: list[Any] = [cutoff]
                delete_source_clause = ""
                if source:
                    delete_source_clause = "AND source = ?"
                    delete_params.append(source)
                if protected_min_id > 0:
                    delete_params.append(protected_min_id)
                    protected_clause = "AND id < ?"
                else:
                    protected_clause = ""
                rows = conn.execute(
                    f"""
                    SELECT id
                    FROM append_events
                    WHERE created_at < ? {delete_source_clause} {protected_clause}
                    ORDER BY id ASC
                    LIMIT ?
                    """,
                    (*delete_params, max_delete),
                ).fetchall()
                ids = [int(row["id"] or 0) for row in rows if int(row["id"] or 0) > 0]
                if ids:
                    placeholders = ",".join("?" for _ in ids)
                    conn.execute(
                        f"DELETE FROM append_events WHERE id IN ({placeholders})",
                        tuple(ids),
                    )
                    removed = len(ids)
                conn.commit()
        return {"removed": removed, "source": source or "all"}

    @classmethod
    def _critical_guard_task_from_row(cls, row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
        return {
            "task_id": cls._text(row["task_id"]),
            "operation_id": cls._text(row["operation_id"]),
            "name": cls._text(row["task_name"]),
            "memory_key": cls._text(row["memory_key"]),
            "sheet_types": cls._loads(str(row["sheet_types_json"] or ""), []),
            "target_scopes": cls._loads(str(row["target_scopes_json"] or ""), []),
            "template_version": cls._text(row["template_version"]),
            "status": cls._text(row["status"]),
            "created_by_open_id": cls._text(row["created_by_open_id"]),
            "created_by_name": cls._text(row["created_by_name"]),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    @classmethod
    def _critical_guard_response_from_row(
        cls, row: sqlite3.Row | dict[str, Any]
    ) -> dict[str, Any]:
        row_keys = set(row.keys())
        shared_signatures_json = (
            str(row["shared_signatures_json"] or "")
            if "shared_signatures_json" in row_keys
            else ""
        )
        signatures = cls._loads(
            shared_signatures_json or str(row["signatures_json"] or ""), []
        )
        if not isinstance(signatures, list):
            signatures = []
        if not signatures and cls._text(row["signature_record_id"]):
            signatures = [
                {
                    "source": cls._text(row["signature_source"]) or "staff",
                    "record_id": cls._text(row["signature_record_id"]),
                    "name": cls._text(row["signature_name"]),
                    "role": "inspector",
                }
            ]
        return {
            "response_id": cls._text(row["response_id"]),
            "task_id": cls._text(row["task_id"]),
            "scope": cls._text(row["scope_code"]),
            "sheet_type": cls._text(row["sheet_type"]),
            "status": cls._text(row["status"]),
            "check_date": cls._text(row["check_date"]),
            "cells": cls._loads(str(row["cells_json"] or ""), {}),
            "signatures": signatures,
            "signature_source": cls._text(row["signature_source"]),
            "signature_record_id": cls._text(row["signature_record_id"]),
            "signature_name": cls._text(row["signature_name"]),
            "generated_image_path": cls._text(row["generated_image_path"]),
            "generated_image_sha256": cls._text(row["generated_image_sha256"]),
            "generated_image_size": int(row["generated_image_size"] or 0),
            "generated_image_width": int(row["generated_image_width"] or 0),
            "generated_image_height": int(row["generated_image_height"] or 0),
            "generated_workbook_path": cls._text(row["generated_workbook_path"]),
            "generated_workbook_sha256": cls._text(row["generated_workbook_sha256"]),
            "generated_workbook_size": int(row["generated_workbook_size"] or 0),
            "signature_set_version": (
                int(row["signature_set_version"] or 0)
                if "signature_set_version" in row_keys
                else 0
            ),
            "version": int(row["version"] or 1),
            "submitted_by_open_id": cls._text(row["submitted_by_open_id"]),
            "submitted_by_name": cls._text(row["submitted_by_name"]),
            "submitted_at": float(row["submitted_at"] or 0),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    @classmethod
    def _critical_guard_scope_file_from_row(
        cls, row: sqlite3.Row | dict[str, Any] | None
    ) -> dict[str, Any] | None:
        if not row:
            return None
        return {
            "file_id": cls._text(row["file_id"]),
            "scope": cls._text(row["scope_code"]).upper(),
            "sheet_type": cls._text(row["sheet_type"]),
            "original_file_name": cls._text(row["original_file_name"]),
            "local_file_path": cls._text(row["local_file_path"]),
            "sha256": cls._text(row["file_sha256"]),
            "size": int(row["file_size"] or 0),
            "uploaded_by_open_id": cls._text(row["uploaded_by_open_id"]),
            "uploaded_by_name": cls._text(row["uploaded_by_name"]),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    @classmethod
    def _critical_guard_scope_template_from_row(
        cls, row: sqlite3.Row | dict[str, Any] | None
    ) -> dict[str, Any] | None:
        if not row:
            return None
        row_keys = set(row.keys()) if hasattr(row, "keys") else set(row)
        items = cls._loads(str(row["items_json"] or ""), [])
        return {
            "scope": cls._text(row["scope_code"]).upper(),
            "sheet_type": cls._text(row["sheet_type"]),
            "template_version": cls._text(row["template_version"]),
            "revision": max(1, int(row["revision"] or 1)),
            "items": items if isinstance(items, list) else [],
            "customized": (
                bool(int(row["is_customized"] or 0))
                if "is_customized" in row_keys
                else True
            ),
            "last_operation_id": (
                cls._text(row["last_operation_id"])
                if "last_operation_id" in row_keys
                else ""
            ),
            "last_operation_response_id": (
                cls._text(row["last_operation_response_id"])
                if "last_operation_response_id" in row_keys
                else ""
            ),
            "updated_by_open_id": cls._text(row["updated_by_open_id"]),
            "updated_by_name": cls._text(row["updated_by_name"]),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    @classmethod
    def _critical_guard_weather_task_from_row(
        cls, row: sqlite3.Row | dict[str, Any] | None
    ) -> dict[str, Any] | None:
        if not row:
            return None
        return {
            "weather_key": cls._text(row["weather_key"]),
            "warning_id": cls._text(row["warning_id"]),
            "warning_title": cls._text(row["warning_title"]),
            "warning_type": cls._text(row["warning_type"]),
            "warning_color": cls._text(row["warning_color"]),
            "guard_level": cls._text(row["guard_level"]),
            "sheet_types": cls._loads(str(row["sheet_types_json"] or ""), []),
            "task_id": cls._text(row["task_id"]),
            "status": cls._text(row["status"]),
            "source_payload": cls._loads(
                str(row["source_payload_json"] or ""), {}
            ),
            "scope_state": cls._loads(str(row["scope_state_json"] or ""), {}),
            "archive_status": cls._text(row["archive_status"]),
            "archive_record_id": cls._text(row["archive_record_id"]),
            "archive_error": cls._text(row["archive_error"]),
            "archive_attempted_at": float(row["archive_attempted_at"] or 0),
            "archived_at": float(row["archived_at"] or 0),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    @classmethod
    def _critical_guard_weather_job_from_row(
        cls, row: sqlite3.Row | dict[str, Any] | None
    ) -> dict[str, Any] | None:
        if not row:
            return None
        return {
            "job_id": cls._text(row["job_id"]),
            "trigger_type": cls._text(row["trigger_type"]),
            "phase": cls._text(row["phase"]),
            "status": cls._text(row["status"]),
            "result": cls._loads(str(row["result_json"] or ""), {}),
            "error": cls._text(row["error"]),
            "created_by_open_id": cls._text(row["created_by_open_id"]),
            "created_by_name": cls._text(row["created_by_name"]),
            "created_at": float(row["created_at"] or 0),
            "started_at": float(row["started_at"] or 0),
            "finished_at": float(row["finished_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    def put_critical_guard_scope_file(
        self,
        *,
        file_id: str,
        scope: str,
        sheet_type: str,
        original_file_name: str,
        local_file_path: str,
        sha256: str,
        size: int,
        uploaded_by_open_id: str,
        uploaded_by_name: str,
    ) -> dict[str, Any]:
        normalized_id = self._text(file_id)
        scope_code = self._text(scope).upper()
        sheet = self._text(sheet_type)
        digest = self._text(sha256).lower()
        path = self._text(local_file_path)
        if not normalized_id or not scope_code or not sheet or not digest or not path:
            raise ValueError("重保楼栋清单文件信息不完整。")
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    """
                    SELECT * FROM critical_guard_scope_files
                    WHERE scope_code=? AND sheet_type=? AND file_sha256=?
                    """,
                    (scope_code, sheet, digest),
                ).fetchone()
                if existing:
                    conn.rollback()
                    result = self._critical_guard_scope_file_from_row(existing) or {}
                    result["created"] = False
                    return result
                conn.execute(
                    """
                    INSERT INTO critical_guard_scope_files(
                        file_id, scope_code, sheet_type, original_file_name,
                        local_file_path, file_sha256, file_size,
                        uploaded_by_open_id, uploaded_by_name, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        normalized_id,
                        scope_code,
                        sheet,
                        self._text(original_file_name),
                        path,
                        digest,
                        max(0, int(size or 0)),
                        self._text(uploaded_by_open_id),
                        self._text(uploaded_by_name),
                        now,
                        now,
                    ),
                )
                row = conn.execute(
                    "SELECT * FROM critical_guard_scope_files WHERE file_id=?",
                    (normalized_id,),
                ).fetchone()
                conn.commit()
        result = self._critical_guard_scope_file_from_row(row) or {}
        result["created"] = True
        return result

    def get_critical_guard_scope_file(self, file_id: str) -> dict[str, Any] | None:
        normalized = self._text(file_id)
        if not normalized or not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT * FROM critical_guard_scope_files WHERE file_id=?",
                    (normalized,),
                ).fetchone()
        return self._critical_guard_scope_file_from_row(row)

    def get_latest_critical_guard_scope_file(
        self, *, scope: str, sheet_type: str
    ) -> dict[str, Any] | None:
        scope_code = self._text(scope).upper()
        sheet = self._text(sheet_type)
        if not scope_code or not sheet or not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT * FROM critical_guard_scope_files
                    WHERE scope_code=? AND sheet_type=?
                    ORDER BY updated_at DESC, file_id DESC
                    LIMIT 1
                    """,
                    (scope_code, sheet),
                ).fetchone()
        return self._critical_guard_scope_file_from_row(row)

    def get_critical_guard_weather_state(self, state_key: str = "runtime") -> dict[str, Any]:
        key = self._text(state_key) or "runtime"
        if not self.db_path.exists():
            return {}
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT value_json, updated_at FROM critical_guard_weather_state WHERE state_key=?",
                    (key,),
                ).fetchone()
        if not row:
            return {}
        value = self._loads(str(row["value_json"] or ""), {})
        result = dict(value) if isinstance(value, dict) else {}
        result["updated_at"] = float(row["updated_at"] or 0)
        return result

    def put_critical_guard_weather_state(
        self, value: dict[str, Any], *, state_key: str = "runtime"
    ) -> dict[str, Any]:
        key = self._text(state_key) or "runtime"
        normalized = dict(value or {})
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT INTO critical_guard_weather_state(state_key, value_json, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(state_key) DO UPDATE SET
                        value_json=excluded.value_json,
                        updated_at=excluded.updated_at
                    """,
                    (key, self._json(normalized), now),
                )
                conn.commit()
        return {**normalized, "updated_at": now}

    def create_critical_guard_weather_job(
        self,
        *,
        job_id: str,
        trigger_type: str,
        created_by_open_id: str = "",
        created_by_name: str = "",
    ) -> dict[str, Any]:
        normalized_job_id = self._text(job_id)
        if not normalized_job_id:
            raise ValueError("critical guard weather job_id is required")
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT OR IGNORE INTO critical_guard_weather_jobs(
                        job_id, trigger_type, phase, status,
                        created_by_open_id, created_by_name, created_at, updated_at
                    ) VALUES (?, ?, 'queued', 'queued', ?, ?, ?, ?)
                    """,
                    (
                        normalized_job_id,
                        self._text(trigger_type) or "scheduled",
                        self._text(created_by_open_id),
                        self._text(created_by_name),
                        now,
                        now,
                    ),
                )
                row = conn.execute(
                    "SELECT * FROM critical_guard_weather_jobs WHERE job_id=?",
                    (normalized_job_id,),
                ).fetchone()
                conn.commit()
        return self._critical_guard_weather_job_from_row(row) or {}

    def update_critical_guard_weather_job(
        self,
        job_id: str,
        *,
        phase: str,
        status: str,
        result: dict[str, Any] | None = None,
        error: str = "",
        started: bool = False,
        finished: bool = False,
    ) -> dict[str, Any]:
        normalized_job_id = self._text(job_id)
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT * FROM critical_guard_weather_jobs WHERE job_id=?",
                    (normalized_job_id,),
                ).fetchone()
                if not row:
                    raise KeyError(f"critical guard weather job not found: {normalized_job_id}")
                started_at = float(row["started_at"] or 0)
                finished_at = float(row["finished_at"] or 0)
                if started and not started_at:
                    started_at = now
                if finished:
                    finished_at = now
                conn.execute(
                    """
                    UPDATE critical_guard_weather_jobs
                    SET phase=?, status=?, result_json=?, error=?,
                        started_at=?, finished_at=?, updated_at=?
                    WHERE job_id=?
                    """,
                    (
                        self._text(phase),
                        self._text(status),
                        self._json(dict(result or {})),
                        self._text(error),
                        started_at,
                        finished_at,
                        now,
                        normalized_job_id,
                    ),
                )
                updated = conn.execute(
                    "SELECT * FROM critical_guard_weather_jobs WHERE job_id=?",
                    (normalized_job_id,),
                ).fetchone()
                conn.commit()
        return self._critical_guard_weather_job_from_row(updated) or {}

    def get_critical_guard_weather_job(self, job_id: str) -> dict[str, Any] | None:
        normalized_job_id = self._text(job_id)
        if not normalized_job_id or not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT * FROM critical_guard_weather_jobs WHERE job_id=?",
                    (normalized_job_id,),
                ).fetchone()
        return self._critical_guard_weather_job_from_row(row)

    def get_latest_critical_guard_weather_job(self) -> dict[str, Any] | None:
        if not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT * FROM critical_guard_weather_jobs
                    ORDER BY updated_at DESC, job_id DESC LIMIT 1
                    """
                ).fetchone()
        return self._critical_guard_weather_job_from_row(row)

    def cleanup_critical_guard_weather_jobs(self, *, keep_count: int = 200) -> int:
        keep = max(10, min(int(keep_count or 200), 2000))
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                cursor = conn.execute(
                    """
                    DELETE FROM critical_guard_weather_jobs
                    WHERE status IN ('completed', 'failed')
                      AND job_id NOT IN (
                          SELECT job_id
                          FROM critical_guard_weather_jobs
                          WHERE status IN ('completed', 'failed')
                          ORDER BY updated_at DESC, job_id DESC
                          LIMIT ?
                      )
                    """,
                    (keep,),
                )
                removed = max(0, int(cursor.rowcount or 0))
                conn.commit()
        return removed

    def put_critical_guard_weather_task(
        self,
        *,
        weather_key: str,
        warning_id: str,
        warning_title: str,
        warning_type: str,
        warning_color: str,
        guard_level: str,
        sheet_types: list[str],
        task_id: str,
        source_payload: dict[str, Any],
    ) -> dict[str, Any]:
        key = self._text(weather_key)
        normalized_task_id = self._text(task_id)
        if not key or not normalized_task_id:
            raise ValueError("critical guard weather task identity is required")
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute(
                    """
                    INSERT INTO critical_guard_weather_tasks(
                        weather_key, warning_id, warning_title, warning_type,
                        warning_color, guard_level, sheet_types_json, task_id,
                        status, source_payload_json, scope_state_json,
                        archive_status, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'active', ?, '{}', 'pending', ?, ?)
                    ON CONFLICT(weather_key) DO UPDATE SET
                        warning_id=excluded.warning_id,
                        warning_title=excluded.warning_title,
                        warning_type=excluded.warning_type,
                        warning_color=excluded.warning_color,
                        guard_level=excluded.guard_level,
                        sheet_types_json=excluded.sheet_types_json,
                        task_id=excluded.task_id,
                        source_payload_json=excluded.source_payload_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        key,
                        self._text(warning_id),
                        self._text(warning_title),
                        self._text(warning_type),
                        self._text(warning_color),
                        self._text(guard_level),
                        self._json(list(sheet_types or [])),
                        normalized_task_id,
                        self._json(dict(source_payload or {})),
                        now,
                        now,
                    ),
                )
                row = conn.execute(
                    "SELECT * FROM critical_guard_weather_tasks WHERE weather_key=?",
                    (key,),
                ).fetchone()
                conn.commit()
        return self._critical_guard_weather_task_from_row(row) or {}

    def get_critical_guard_weather_task(
        self, *, weather_key: str = "", task_id: str = ""
    ) -> dict[str, Any] | None:
        key = self._text(weather_key)
        normalized_task_id = self._text(task_id)
        if not key and not normalized_task_id:
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                if key:
                    row = conn.execute(
                        "SELECT * FROM critical_guard_weather_tasks WHERE weather_key=?",
                        (key,),
                    ).fetchone()
                else:
                    row = conn.execute(
                        "SELECT * FROM critical_guard_weather_tasks WHERE task_id=?",
                        (normalized_task_id,),
                    ).fetchone()
        return self._critical_guard_weather_task_from_row(row)

    def list_critical_guard_weather_tasks(
        self, *, status: str = "active"
    ) -> list[dict[str, Any]]:
        normalized_status = self._text(status)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                if normalized_status and normalized_status != "all":
                    rows = conn.execute(
                        """
                        SELECT * FROM critical_guard_weather_tasks
                        WHERE status=? ORDER BY created_at DESC, weather_key DESC
                        """,
                        (normalized_status,),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT * FROM critical_guard_weather_tasks
                        ORDER BY created_at DESC, weather_key DESC
                        """
                    ).fetchall()
        return [
            item
            for row in rows
            if (item := self._critical_guard_weather_task_from_row(row)) is not None
        ]

    def update_critical_guard_weather_task(
        self,
        weather_key: str,
        *,
        scope_state: dict[str, Any] | None = None,
        status: str | None = None,
        archive_status: str | None = None,
        archive_record_id: str | None = None,
        archive_error: str | None = None,
        archive_attempted_at: float | None = None,
        archived_at: float | None = None,
    ) -> dict[str, Any]:
        key = self._text(weather_key)
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    "SELECT * FROM critical_guard_weather_tasks WHERE weather_key=?",
                    (key,),
                ).fetchone()
                if not row:
                    raise KeyError(f"critical guard weather task not found: {key}")
                conn.execute(
                    """
                    UPDATE critical_guard_weather_tasks
                    SET scope_state_json=?, status=?, archive_status=?,
                        archive_record_id=?, archive_error=?, archive_attempted_at=?,
                        archived_at=?, updated_at=?
                    WHERE weather_key=?
                    """,
                    (
                        self._json(scope_state if scope_state is not None else self._loads(str(row["scope_state_json"] or ""), {})),
                        self._text(status) if status is not None else self._text(row["status"]),
                        self._text(archive_status) if archive_status is not None else self._text(row["archive_status"]),
                        self._text(archive_record_id) if archive_record_id is not None else self._text(row["archive_record_id"]),
                        self._text(archive_error) if archive_error is not None else self._text(row["archive_error"]),
                        float(archive_attempted_at) if archive_attempted_at is not None else float(row["archive_attempted_at"] or 0),
                        float(archived_at) if archived_at is not None else float(row["archived_at"] or 0),
                        now,
                        key,
                    ),
                )
                updated = conn.execute(
                    "SELECT * FROM critical_guard_weather_tasks WHERE weather_key=?",
                    (key,),
                ).fetchone()
                conn.commit()
        return self._critical_guard_weather_task_from_row(updated) or {}

    def get_critical_guard_memory(
        self,
        *,
        memory_key: str,
        scope: str,
        sheet_type: str,
        template_version: str = "",
        fallback_latest: bool = False,
    ) -> dict[str, Any] | None:
        key = self._text(memory_key)
        scope_code = self._text(scope).upper()
        sheet = self._text(sheet_type)
        version = self._text(template_version)
        if not key or not scope_code or not sheet or not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                if version:
                    row = conn.execute(
                        """
                        SELECT * FROM critical_guard_memories
                        WHERE memory_key=? AND scope_code=? AND sheet_type=?
                          AND template_version=?
                        """,
                        (key, scope_code, sheet, version),
                    ).fetchone()
                else:
                    row = conn.execute(
                        """
                        SELECT * FROM critical_guard_memories
                        WHERE memory_key=? AND scope_code=? AND sheet_type=?
                        """,
                        (key, scope_code, sheet),
                    ).fetchone()
                if not row and fallback_latest:
                    if version:
                        row = conn.execute(
                            """
                            SELECT * FROM critical_guard_memories
                            WHERE scope_code=? AND sheet_type=? AND template_version=?
                            ORDER BY updated_at DESC
                            LIMIT 1
                            """,
                            (scope_code, sheet, version),
                        ).fetchone()
                    else:
                        row = conn.execute(
                            """
                            SELECT * FROM critical_guard_memories
                            WHERE scope_code=? AND sheet_type=?
                            ORDER BY updated_at DESC
                            LIMIT 1
                            """,
                            (scope_code, sheet),
                        ).fetchone()
        if not row:
            return None
        return {
            "memory_key": self._text(row["memory_key"]),
            "scope": scope_code,
            "sheet_type": sheet,
            "template_version": self._text(row["template_version"]),
            "cells": self._loads(str(row["cells_json"] or ""), {}),
            "updated_by_open_id": self._text(row["updated_by_open_id"]),
            "updated_by_name": self._text(row["updated_by_name"]),
            "created_at": float(row["created_at"] or 0),
            "updated_at": float(row["updated_at"] or 0),
        }

    def get_critical_guard_scope_template(
        self,
        *,
        scope: str,
        sheet_type: str,
    ) -> dict[str, Any] | None:
        scope_code = self._text(scope).upper()
        sheet = self._text(sheet_type)
        if not scope_code or not sheet or not self.db_path.exists():
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT * FROM critical_guard_scope_templates
                    WHERE scope_code=? AND sheet_type=?
                    """,
                    (scope_code, sheet),
                ).fetchone()
        return self._critical_guard_scope_template_from_row(row)

    def update_critical_guard_scope_template(
        self,
        *,
        scope: str,
        sheet_type: str,
        template_version: str,
        items: list[dict[str, Any]] | None,
        expected_revision: int | str | None,
        actor_open_id: str,
        actor_name: str,
        response_id: str = "",
        response_cells: dict[str, Any] | None = None,
        expected_response_version: int | str | None = None,
        operation_id: str = "",
    ) -> dict[str, Any]:
        scope_code = self._text(scope).upper()
        sheet = self._text(sheet_type)
        normalized_response_id = self._text(response_id)
        normalized_operation_id = self._text(operation_id)
        if not scope_code or not sheet:
            raise ValueError("critical guard scope template identity is required")
        now = time.time()
        stale_paths: list[str] = []
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                current = conn.execute(
                    """
                    SELECT * FROM critical_guard_scope_templates
                    WHERE scope_code=? AND sheet_type=?
                    """,
                    (scope_code, sheet),
                ).fetchone()
                current_revision = int(current["revision"] or 0) if current else 0
                if (
                    current
                    and normalized_operation_id
                    and self._text(current["last_operation_id"])
                    == normalized_operation_id
                ):
                    if (
                        self._text(current["last_operation_response_id"])
                        != normalized_response_id
                    ):
                        conn.rollback()
                        raise ValueError("模板操作标识已用于其他填报，请重新操作。")
                    replay_response = None
                    if normalized_response_id:
                        replay_response = conn.execute(
                            """
                            SELECT r.*,
                                   s.signatures_json AS shared_signatures_json,
                                   s.version AS signature_set_version
                            FROM critical_guard_responses r
                            LEFT JOIN critical_guard_signature_sets s
                              ON s.task_id=r.task_id AND s.scope_code=r.scope_code
                            WHERE r.response_id=?
                            """,
                            (normalized_response_id,),
                        ).fetchone()
                    conn.rollback()
                    return {
                        "template": self._critical_guard_scope_template_from_row(
                            current
                        ),
                        "response": (
                            self._critical_guard_response_from_row(replay_response)
                            if replay_response
                            else None
                        ),
                        "reset": not bool(int(current["is_customized"] or 0)),
                        "revision": current_revision,
                        "idempotent_replay": True,
                        "_stale_artifact_paths": [],
                    }
                if expected_revision not in (None, ""):
                    try:
                        requested_revision = int(expected_revision)
                    except (TypeError, ValueError) as exc:
                        conn.rollback()
                        raise ValueError("楼栋检查模板版本无效，请重新读取。") from exc
                    if requested_revision != current_revision:
                        conn.rollback()
                        raise ValueError("该楼栋检查模板已被其他用户修改，请重新读取。")

                reset_to_default = items is None
                next_revision = current_revision + 1
                conn.execute(
                    """
                    INSERT INTO critical_guard_scope_templates(
                        scope_code, sheet_type, template_version, revision,
                        is_customized, items_json,
                        last_operation_id, last_operation_response_id,
                        updated_by_open_id, updated_by_name,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(scope_code, sheet_type) DO UPDATE SET
                        template_version=excluded.template_version,
                        revision=excluded.revision,
                        is_customized=excluded.is_customized,
                        items_json=excluded.items_json,
                        last_operation_id=excluded.last_operation_id,
                        last_operation_response_id=excluded.last_operation_response_id,
                        updated_by_open_id=excluded.updated_by_open_id,
                        updated_by_name=excluded.updated_by_name,
                        updated_at=excluded.updated_at
                    """,
                    (
                        scope_code,
                        sheet,
                        self._text(template_version),
                        next_revision,
                        0 if reset_to_default else 1,
                        self._json([] if reset_to_default else (items or [])),
                        normalized_operation_id,
                        normalized_response_id,
                        self._text(actor_open_id),
                        self._text(actor_name),
                        float(current["created_at"] or now) if current else now,
                        now,
                    ),
                )

                updated_response = None
                if normalized_response_id:
                    response_row = conn.execute(
                        """
                        SELECT * FROM critical_guard_responses WHERE response_id=?
                        """,
                        (normalized_response_id,),
                    ).fetchone()
                    if not response_row:
                        conn.rollback()
                        raise KeyError(
                            f"critical guard response not found: {normalized_response_id}"
                        )
                    if (
                        self._text(response_row["scope_code"]).upper() != scope_code
                        or self._text(response_row["sheet_type"]) != sheet
                    ):
                        conn.rollback()
                        raise ValueError("当前填报与楼栋检查模板不匹配。")
                    current_response_version = int(response_row["version"] or 1)
                    if expected_response_version not in (None, ""):
                        try:
                            requested_response_version = int(expected_response_version)
                        except (TypeError, ValueError) as exc:
                            conn.rollback()
                            raise ValueError("重保填报版本无效，请重新读取。") from exc
                        if requested_response_version != current_response_version:
                            conn.rollback()
                            raise ValueError(
                                "该重保填报已被其他用户修改，请重新读取后再保存。"
                            )
                    next_cells = dict(response_cells or {})
                    next_cells["template_revision"] = next_revision
                    next_cells["template_customized"] = not reset_to_default
                    stale_paths.extend(
                        self._text(response_row[key])
                        for key in (
                            "generated_image_path",
                            "generated_workbook_path",
                        )
                        if self._text(response_row[key])
                    )
                    next_status = (
                        "pending"
                        if self._text(response_row["status"]) == "pending"
                        else "draft"
                    )
                    conn.execute(
                        """
                        UPDATE critical_guard_responses
                        SET status=?, check_date=?, cells_json=?,
                            generated_image_path='', generated_image_sha256='',
                            generated_image_size=0, generated_image_width=0,
                            generated_image_height=0,
                            generated_workbook_path='', generated_workbook_sha256='',
                            generated_workbook_size=0, submitted_at=NULL,
                            version=?, submitted_by_open_id=?, submitted_by_name=?,
                            updated_at=?
                        WHERE response_id=?
                        """,
                        (
                            next_status,
                            self._text(next_cells.get("check_date")),
                            self._json(next_cells),
                            current_response_version + 1,
                            self._text(actor_open_id),
                            self._text(actor_name),
                            now,
                            normalized_response_id,
                        ),
                    )
                    updated_response = conn.execute(
                        """
                        SELECT r.*,
                               s.signatures_json AS shared_signatures_json,
                               s.version AS signature_set_version
                        FROM critical_guard_responses r
                        LEFT JOIN critical_guard_signature_sets s
                          ON s.task_id=r.task_id AND s.scope_code=r.scope_code
                        WHERE r.response_id=?
                        """,
                        (normalized_response_id,),
                    ).fetchone()

                template_row = conn.execute(
                    """
                    SELECT * FROM critical_guard_scope_templates
                    WHERE scope_code=? AND sheet_type=?
                    """,
                    (scope_code, sheet),
                ).fetchone()
                conn.commit()

        return {
            "template": self._critical_guard_scope_template_from_row(template_row),
            "response": (
                self._critical_guard_response_from_row(updated_response)
                if updated_response
                else None
            ),
            "reset": reset_to_default,
            "revision": next_revision,
            "idempotent_replay": False,
            "_stale_artifact_paths": stale_paths,
        }

    def create_critical_guard_task(
        self,
        *,
        task_id: str,
        operation_id: str,
        task_name: str,
        memory_key: str,
        sheet_types: list[str],
        target_scopes: list[str],
        template_version: str,
        created_by_open_id: str,
        created_by_name: str,
        responses: list[dict[str, Any]],
    ) -> dict[str, Any]:
        normalized_operation_id = self._text(operation_id)
        if not normalized_operation_id:
            raise ValueError("critical guard operation_id is required")
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    "SELECT * FROM critical_guard_tasks WHERE operation_id=?",
                    (normalized_operation_id,),
                ).fetchone()
                if existing:
                    task = self._critical_guard_task_from_row(existing)
                    conn.rollback()
                    task["created"] = False
                    return task
                conn.execute(
                    """
                    INSERT INTO critical_guard_tasks(
                        task_id, operation_id, task_name, memory_key,
                        sheet_types_json, target_scopes_json, template_version,
                        status, created_by_open_id, created_by_name,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'active', ?, ?, ?, ?)
                    """,
                    (
                        self._text(task_id),
                        normalized_operation_id,
                        self._text(task_name),
                        self._text(memory_key),
                        self._json(list(sheet_types or [])),
                        self._json(list(target_scopes or [])),
                        self._text(template_version),
                        self._text(created_by_open_id),
                        self._text(created_by_name),
                        now,
                        now,
                    ),
                )
                for item in responses:
                    cells = item.get("cells") if isinstance(item.get("cells"), dict) else {}
                    conn.execute(
                        """
                        INSERT INTO critical_guard_responses(
                            response_id, task_id, scope_code, sheet_type,
                            status, check_date, cells_json, version,
                            created_at, updated_at
                        ) VALUES (?, ?, ?, ?, 'pending', ?, ?, 1, ?, ?)
                        """,
                        (
                            self._text(item.get("response_id")),
                            self._text(task_id),
                            self._text(item.get("scope")).upper(),
                            self._text(item.get("sheet_type")),
                            self._text(cells.get("check_date")),
                            self._json(cells),
                            now,
                            now,
                        ),
                    )
                row = conn.execute(
                    "SELECT * FROM critical_guard_tasks WHERE task_id=?",
                    (self._text(task_id),),
                ).fetchone()
                conn.commit()
        task = self._critical_guard_task_from_row(row)
        task["created"] = True
        return task

    def list_critical_guard_tasks(
        self, *, scope: str = "", status: str = "active"
    ) -> list[dict[str, Any]]:
        scope_code = self._text(scope).upper()
        normalized_status = self._text(status)
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                params: list[Any] = []
                where = ""
                if normalized_status and normalized_status != "all":
                    where = "WHERE status=?"
                    params.append(normalized_status)
                task_rows = conn.execute(
                    f"SELECT * FROM critical_guard_tasks {where} ORDER BY created_at DESC, task_id DESC",
                    tuple(params),
                ).fetchall()
                response_rows = conn.execute(
                    "SELECT * FROM critical_guard_responses ORDER BY updated_at DESC"
                ).fetchall()
        responses_by_task: dict[str, list[dict[str, Any]]] = {}
        for row in response_rows:
            response = self._critical_guard_response_from_row(row)
            responses_by_task.setdefault(response["task_id"], []).append(response)
        tasks: list[dict[str, Any]] = []
        for row in task_rows:
            task = self._critical_guard_task_from_row(row)
            if scope_code and scope_code not in set(task.get("target_scopes") or []):
                continue
            responses = responses_by_task.get(task["task_id"], [])
            relevant = [item for item in responses if not scope_code or item["scope"] == scope_code]
            task["response_count"] = len(relevant)
            task["submitted_count"] = sum(item.get("status") == "submitted" for item in relevant)
            task["draft_count"] = sum(item.get("status") == "draft" for item in relevant)
            task["pending_count"] = sum(item.get("status") == "pending" for item in relevant)
            task["complete"] = bool(relevant) and all(item.get("status") == "submitted" for item in relevant)
            tasks.append(task)
        return tasks

    def get_critical_guard_task(
        self,
        task_id: str,
        *,
        scope: str = "",
        include_all_responses: bool = False,
    ) -> dict[str, Any] | None:
        normalized_task_id = self._text(task_id)
        scope_code = self._text(scope).upper()
        if not normalized_task_id:
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                task_row = conn.execute(
                    "SELECT * FROM critical_guard_tasks WHERE task_id=?",
                    (normalized_task_id,),
                ).fetchone()
                if not task_row:
                    return None
                if include_all_responses:
                    rows = conn.execute(
                        """
                        SELECT r.*,
                               s.signatures_json AS shared_signatures_json,
                               s.version AS signature_set_version
                        FROM critical_guard_responses r
                        LEFT JOIN critical_guard_signature_sets s
                          ON s.task_id=r.task_id AND s.scope_code=r.scope_code
                        WHERE r.task_id=?
                        ORDER BY r.sheet_type, r.scope_code
                        """,
                        (normalized_task_id,),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT r.*,
                               s.signatures_json AS shared_signatures_json,
                               s.version AS signature_set_version
                        FROM critical_guard_responses r
                        LEFT JOIN critical_guard_signature_sets s
                          ON s.task_id=r.task_id AND s.scope_code=r.scope_code
                        WHERE r.task_id=? AND r.scope_code=?
                        ORDER BY r.sheet_type
                        """,
                        (normalized_task_id, scope_code),
                    ).fetchall()
        task = self._critical_guard_task_from_row(task_row)
        task["responses"] = [self._critical_guard_response_from_row(row) for row in rows]
        return task

    def delete_critical_guard_task(self, task_id: str) -> dict[str, Any] | None:
        normalized_task_id = self._text(task_id)
        if not normalized_task_id:
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                task_row = conn.execute(
                    "SELECT * FROM critical_guard_tasks WHERE task_id=?",
                    (normalized_task_id,),
                ).fetchone()
                if not task_row:
                    conn.rollback()
                    return None
                response_rows = conn.execute(
                    """
                    SELECT response_id, generated_image_path, generated_workbook_path
                    FROM critical_guard_responses
                    WHERE task_id=?
                    """,
                    (normalized_task_id,),
                ).fetchall()
                signature_prefix = f"critical_guard:{normalized_task_id}:"
                prefix_length = len(signature_prefix)
                usage_cursor = conn.execute(
                    """
                    DELETE FROM mop_signature_usage_confirmations
                    WHERE substr(notice_key, 1, ?) = ?
                    """,
                    (prefix_length, signature_prefix),
                )
                temporary_cursor = conn.execute(
                    """
                    DELETE FROM mop_temporary_signature_sessions
                    WHERE substr(notice_key, 1, ?) = ?
                    """,
                    (prefix_length, signature_prefix),
                )
                signature_cursor = conn.execute(
                    "DELETE FROM critical_guard_signature_sets WHERE task_id=?",
                    (normalized_task_id,),
                )
                response_cursor = conn.execute(
                    "DELETE FROM critical_guard_responses WHERE task_id=?",
                    (normalized_task_id,),
                )
                task_cursor = conn.execute(
                    "DELETE FROM critical_guard_tasks WHERE task_id=?",
                    (normalized_task_id,),
                )
                conn.commit()
        task = self._critical_guard_task_from_row(task_row)
        task.update(
            {
                "deleted": bool(task_cursor.rowcount),
                "response_count": int(response_cursor.rowcount or 0),
                "signature_set_count": int(signature_cursor.rowcount or 0),
                "temporary_signature_count": int(temporary_cursor.rowcount or 0),
                "usage_confirmation_count": int(usage_cursor.rowcount or 0),
                "artifact_paths": sorted(
                    {
                        self._text(row[key])
                        for row in response_rows
                        for key in ("generated_image_path", "generated_workbook_path")
                        if self._text(row[key])
                    }
                ),
            }
        )
        return task

    def get_critical_guard_response(self, response_id: str) -> dict[str, Any] | None:
        normalized = self._text(response_id)
        if not normalized:
            return None
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                row = conn.execute(
                    """
                    SELECT r.*,
                           s.signatures_json AS shared_signatures_json,
                           s.version AS signature_set_version
                    FROM critical_guard_responses r
                    LEFT JOIN critical_guard_signature_sets s
                      ON s.task_id=r.task_id AND s.scope_code=r.scope_code
                    WHERE r.response_id=?
                    """,
                    (normalized,),
                ).fetchone()
        return self._critical_guard_response_from_row(row) if row else None

    def update_critical_guard_response(
        self,
        response_id: str,
        *,
        cells: dict[str, Any],
        signatures: list[dict[str, Any]],
        signature_source: str,
        signature_record_id: str,
        signature_name: str,
        generated: bool,
        generated_image: dict[str, Any] | None,
        share_signatures: bool = False,
        expected_version: int | str | None,
        actor_open_id: str,
        actor_name: str,
    ) -> dict[str, Any]:
        normalized = self._text(response_id)
        if not normalized:
            raise ValueError("critical guard response_id is required")
        now = time.time()
        with self._lock:
            with closing(self._connect()) as conn:
                self._ensure_schema_locked(conn)
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    """
                    SELECT r.*, t.memory_key,
                           t.template_version AS task_template_version
                    FROM critical_guard_responses r
                    JOIN critical_guard_tasks t ON t.task_id=r.task_id
                    WHERE r.response_id=?
                    """,
                    (normalized,),
                ).fetchone()
                if not row:
                    conn.rollback()
                    raise KeyError(f"critical guard response not found: {normalized}")
                current_version = int(row["version"] or 1)
                if expected_version not in (None, ""):
                    try:
                        requested_version = int(expected_version)
                    except (TypeError, ValueError) as exc:
                        conn.rollback()
                        raise ValueError("重保填报版本无效，请重新读取。") from exc
                    if requested_version != current_version:
                        conn.rollback()
                        raise ValueError("该重保填报已被其他用户修改，请重新读取后再保存。")
                image = generated_image if isinstance(generated_image, dict) else {}
                normalized_signatures = [
                    dict(item)
                    for item in (signatures or [])[:50]
                    if isinstance(item, dict)
                ]
                first_signature = normalized_signatures[0] if normalized_signatures else {}
                summary_source = self._text(
                    first_signature.get("source") or signature_source
                )
                summary_record_id = self._text(
                    first_signature.get("record_id")
                    or first_signature.get("temp_id")
                    or signature_record_id
                )
                summary_name = self._text(
                    first_signature.get("name")
                    or first_signature.get("display_name")
                    or signature_name
                )
                signature_set_changed = False
                signature_set_version = 0
                invalidated_response_ids: list[str] = []
                invalidated_response_versions: dict[str, int] = {}
                stale_artifact_paths: list[str] = []
                if share_signatures:
                    shared_row = conn.execute(
                        """
                        SELECT signatures_json, version
                        FROM critical_guard_signature_sets
                        WHERE task_id=? AND scope_code=?
                        """,
                        (self._text(row["task_id"]), self._text(row["scope_code"])),
                    ).fetchone()
                    previous_signatures = self._loads(
                        str(
                            (shared_row["signatures_json"] if shared_row else row["signatures_json"])
                            or ""
                        ),
                        [],
                    )
                    if not isinstance(previous_signatures, list):
                        previous_signatures = []
                    signature_set_changed = previous_signatures != normalized_signatures
                    signature_set_version = (
                        int(shared_row["version"] or 1) + (1 if signature_set_changed else 0)
                        if shared_row
                        else 1
                    )
                    conn.execute(
                        """
                        INSERT INTO critical_guard_signature_sets(
                            task_id, scope_code, signatures_json, version,
                            updated_by_open_id, updated_by_name, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(task_id, scope_code) DO UPDATE SET
                            signatures_json=excluded.signatures_json,
                            version=excluded.version,
                            updated_by_open_id=excluded.updated_by_open_id,
                            updated_by_name=excluded.updated_by_name,
                            updated_at=excluded.updated_at
                        """,
                        (
                            self._text(row["task_id"]),
                            self._text(row["scope_code"]),
                            self._json(normalized_signatures),
                            signature_set_version,
                            self._text(actor_open_id),
                            self._text(actor_name),
                            now,
                            now,
                        ),
                    )
                    check_sheet_names = ("设备安全", "环境安全", "客户重保", "灾害专项")
                    placeholders = ",".join("?" for _ in check_sheet_names)
                    conn.execute(
                        f"""
                        UPDATE critical_guard_responses
                        SET signatures_json=?, signature_source=?,
                            signature_record_id=?, signature_name=?
                        WHERE task_id=? AND scope_code=?
                          AND sheet_type IN ({placeholders})
                        """,
                        (
                            self._json(normalized_signatures),
                            summary_source,
                            summary_record_id,
                            summary_name,
                            self._text(row["task_id"]),
                            self._text(row["scope_code"]),
                            *check_sheet_names,
                        ),
                    )
                    if signature_set_changed:
                        stale_rows = conn.execute(
                            f"""
                            SELECT response_id, version,
                                   generated_image_path, generated_workbook_path
                            FROM critical_guard_responses
                            WHERE task_id=? AND scope_code=? AND response_id!=?
                              AND sheet_type IN ({placeholders})
                            """,
                            (
                                self._text(row["task_id"]),
                                self._text(row["scope_code"]),
                                normalized,
                                *check_sheet_names,
                            ),
                        ).fetchall()
                        for stale_row in stale_rows:
                            invalidated_response_ids.append(
                                self._text(stale_row["response_id"])
                            )
                            invalidated_response_versions[
                                self._text(stale_row["response_id"])
                            ] = int(stale_row["version"] or 1) + 1
                            stale_artifact_paths.extend(
                                self._text(stale_row[key])
                                for key in ("generated_image_path", "generated_workbook_path")
                                if self._text(stale_row[key])
                            )
                        conn.execute(
                            f"""
                            UPDATE critical_guard_responses
                            SET status=CASE WHEN status='pending' THEN 'pending' ELSE 'draft' END,
                                generated_image_path='', generated_image_sha256='',
                                generated_image_size=0, generated_image_width=0,
                                generated_image_height=0,
                                generated_workbook_path='', generated_workbook_sha256='',
                                generated_workbook_size=0, submitted_at=NULL,
                                version=version + 1,
                                updated_at=?
                            WHERE task_id=? AND scope_code=? AND response_id!=?
                              AND sheet_type IN ({placeholders})
                            """,
                            (
                                now,
                                self._text(row["task_id"]),
                                self._text(row["scope_code"]),
                                normalized,
                                *check_sheet_names,
                            ),
                        )
                status = "submitted" if generated else "draft"
                submitted_at = now if generated else None
                conn.execute(
                    """
                    UPDATE critical_guard_responses
                    SET status=?, check_date=?, cells_json=?,
                        signatures_json=?, signature_source=?, signature_record_id=?, signature_name=?,
                        generated_image_path=?, generated_image_sha256=?,
                        generated_image_size=?, generated_image_width=?, generated_image_height=?,
                        generated_workbook_path=?, generated_workbook_sha256=?,
                        generated_workbook_size=?,
                        version=?, submitted_by_open_id=?, submitted_by_name=?,
                        submitted_at=?, updated_at=?
                    WHERE response_id=?
                    """,
                    (
                        status,
                        self._text(cells.get("check_date")),
                        self._json(cells),
                        self._json(normalized_signatures),
                        summary_source,
                        summary_record_id,
                        summary_name,
                        self._text(image.get("path")) if generated else "",
                        self._text(image.get("sha256")) if generated else "",
                        int(image.get("size") or 0) if generated else 0,
                        int(image.get("width") or 0) if generated else 0,
                        int(image.get("height") or 0) if generated else 0,
                        self._text(image.get("workbook_path")) if generated else "",
                        self._text(image.get("workbook_sha256")) if generated else "",
                        int(image.get("workbook_size") or 0) if generated else 0,
                        current_version + 1,
                        self._text(actor_open_id),
                        self._text(actor_name),
                        submitted_at,
                        now,
                        normalized,
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO critical_guard_memories(
                        memory_key, scope_code, sheet_type, template_version, cells_json,
                        updated_by_open_id, updated_by_name, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(memory_key, scope_code, sheet_type) DO UPDATE SET
                        template_version=excluded.template_version,
                        cells_json=excluded.cells_json,
                        updated_by_open_id=excluded.updated_by_open_id,
                        updated_by_name=excluded.updated_by_name,
                        updated_at=excluded.updated_at
                    """,
                    (
                        self._text(row["memory_key"]),
                        self._text(row["scope_code"]),
                        self._text(row["sheet_type"]),
                        self._text(row["task_template_version"]),
                        self._json(cells),
                        self._text(actor_open_id),
                        self._text(actor_name),
                        now,
                        now,
                    ),
                )
                updated = conn.execute(
                    """
                    SELECT r.*,
                           s.signatures_json AS shared_signatures_json,
                           s.version AS signature_set_version
                    FROM critical_guard_responses r
                    LEFT JOIN critical_guard_signature_sets s
                      ON s.task_id=r.task_id AND s.scope_code=r.scope_code
                    WHERE r.response_id=?
                    """,
                    (normalized,),
                ).fetchone()
                conn.commit()
        result = self._critical_guard_response_from_row(updated)
        result["signature_set_changed"] = signature_set_changed
        result["signature_set_version"] = signature_set_version
        result["invalidated_response_ids"] = invalidated_response_ids
        result["invalidated_response_versions"] = invalidated_response_versions
        result["_stale_artifact_paths"] = stale_artifact_paths
        return result
