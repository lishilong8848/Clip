# -*- coding: utf-8 -*-
from __future__ import annotations

import json
import sqlite3
import time
from typing import Any


MIGRATIONS: tuple[tuple[int, str], ...] = (
    (1, "baseline_runtime_documents"),
    (2, "settings_and_permissions"),
    (3, "notice_state_documents"),
    (4, "append_events_and_runtime_state"),
    (5, "event_outbox"),
    (6, "runtime_task_queue"),
    (7, "qt_active_items"),
    (8, "clipboard_candidates"),
    (9, "dialog_sessions"),
    (10, "repair_link_tasks"),
    (11, "source_scope_snapshots"),
    (12, "source_snapshot_manifest"),
    (13, "notice_undo_actions"),
    (14, "notice_identity_map"),
    (15, "notice_work_type_overrides"),
    (16, "notice_upload_attachments"),
    (17, "mop_notice_bindings"),
    (18, "signature_link_tokens"),
    (19, "mop_temporary_signature_sessions"),
    (20, "event_month_snapshots"),
    (21, "mop_fill_memory"),
    (22, "engineer_mop_local_files"),
    (23, "signature_crypto_migrations"),
    (24, "repair_management_operations"),
    (25, "repair_data_snapshots"),
    (26, "persistent_portal_auth"),
    (27, "repair_status_index_and_change_stream"),
    (28, "repair_completed_at_and_business_audit"),
    (29, "water_consumption_management"),
    (30, "water_consumption_edit_limits"),
    (31, "independent_source_snapshots_and_remote_operations"),
    (32, "critical_guard_tasks_and_responses"),
    (33, "critical_guard_signature_sources"),
    (34, "critical_guard_shared_signatures_and_template_artifacts"),
    (35, "critical_guard_scope_source_files"),
    (36, "critical_guard_template_scoped_memory"),
    (37, "critical_guard_weather_automation"),
    (38, "critical_guard_scope_templates"),
    (39, "critical_guard_scope_template_revision_ledger"),
    (40, "deletion_audit_outbox"),
    (41, "event_outbox_idempotency"),
    (42, "water_scope_and_series_date_indexes"),
    (43, "normalize_local_notice_memory_titles"),
)


def _unique_json_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("ambiguous JSON object")
    return result


def _normalize_local_notice_memory(conn):
    from .notice_memory_titles import _title_updates

    # Legacy generic documents remain original evidence. A dedicated row always wins,
    # including when the old and new stores disagree.
    rows = conn.execute("""
        SELECT key, payload_json, updated_at, 0 FROM notice_memory WHERE json_valid(payload_json)
        UNION ALL
        SELECT j.key, j.payload_json, j.updated_at, 1 FROM json_documents j
        WHERE j.namespace='notice_memory' AND json_valid(j.payload_json)
          AND NOT EXISTS (SELECT 1 FROM notice_memory n WHERE n.key=j.key)
    """).fetchall()
    for key, raw, updated_at, legacy in rows:
        try:
            payload = json.loads(raw, object_pairs_hook=_unique_json_object)
        except (ValueError, TypeError, RecursionError):
            continue
        updates = dict(_title_updates(payload, key))
        if not updates:
            continue
        # Merge only changed strings. Re-encoding the entire document through
        # Python floats could round a decimal in an unrelated receipt.
        patch = json.dumps({'items': updates}, ensure_ascii=True, separators=(',', ':'))
        if legacy:
            conn.execute("INSERT INTO notice_memory(key,payload_json,updated_at) VALUES(?,json_patch(?,?),?)",
                         (key, raw, patch, updated_at))
        else:
            conn.execute("UPDATE notice_memory SET payload_json=json_patch(payload_json,?) WHERE key=?", (patch, key))


def run_schema_migrations(conn: sqlite3.Connection, *, target_version: int) -> dict[str, Any]:
    """Record idempotent schema migration state.

    Table creation remains intentionally idempotent in the state store for
    compatibility with existing user databases. This registry is the canonical
    version ledger for future schema changes and startup diagnostics.
    """

    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            applied_at REAL NOT NULL
        )
        """
    )
    applied_rows = conn.execute("SELECT version FROM schema_migrations").fetchall()
    applied = {int(row[0]) for row in applied_rows}
    now = time.time()
    inserted: list[int] = []
    for version, name in MIGRATIONS:
        if version > int(target_version):
            continue
        if version in applied:
            continue
        if version == 43:
            _normalize_local_notice_memory(conn)
        conn.execute(
            """
            INSERT OR IGNORE INTO schema_migrations(version, name, applied_at)
            VALUES (?, ?, ?)
            """,
            (version, name, now),
        )
        inserted.append(version)
    conn.execute(
        "INSERT OR REPLACE INTO meta(key, value) VALUES('schema_migration_version', ?)",
        (str(int(target_version)),),
    )
    return {
        "target_version": int(target_version),
        "applied_count": len(applied) + len(inserted),
        "inserted": inserted,
    }


def schema_health(
    conn: sqlite3.Connection,
    *,
    target_version: int,
    required_tables: list[str],
    required_indexes: list[str] | None = None,
) -> dict[str, Any]:
    tables = {
        str(row[0])
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()
    }
    indexes = {
        str(row[0])
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index'"
        ).fetchall()
    }
    migration_rows = conn.execute(
        "SELECT version FROM schema_migrations ORDER BY version"
    ).fetchall()
    migration_versions = [int(row[0]) for row in migration_rows]
    missing_tables = [name for name in required_tables if name not in tables]
    missing_indexes = [
        name for name in (required_indexes or []) if name and name not in indexes
    ]
    latest = max(migration_versions or [0])
    ok = (
        not missing_tables
        and not missing_indexes
        and latest >= int(target_version)
    )
    return {
        "ok": ok,
        "target_version": int(target_version),
        "latest_migration_version": latest,
        "missing_tables": missing_tables,
        "missing_indexes": missing_indexes,
        "migration_count": len(migration_versions),
    }
