# -*- coding: utf-8 -*-
from __future__ import annotations

import time

_BACKEND_IMPORT_STARTED_AT = time.perf_counter()

import argparse
import asyncio
import base64
import copy
import datetime as dt
import gzip
import hashlib
import io
import json
import logging
import mimetypes
import os
import re
import stat as filemode
import subprocess
import sys
import tempfile
import threading
import unicodedata
import uuid
from concurrent.futures import ThreadPoolExecutor
from upload_event_module.services.process_lifetime import lower_current_thread_priority
from contextlib import ExitStack, contextmanager, nullcontext, suppress
from functools import lru_cache
from contextvars import copy_context
from collections import deque
from pathlib import Path
from typing import Any, AsyncIterator
from urllib.parse import parse_qs, quote, urlencode, urlsplit

from fastapi import FastAPI, File, Form, Request, UploadFile
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from clipflow_backend.http_compression import PortalGZipMiddleware, encoding_qualities
from lan_bitable_template_portal.polling_work_orders import (
    PollingWorkOrderService,
    POLLING_SOP_MAX_FILE_BYTES,
    POLLING_STEP_ATTACHMENT_MAX_BYTES,
    STEP_ATTACHMENT_MIME,
)

from clipflow_backend.preflight import (
    build_backend_preflight_report as _build_backend_preflight_report,
)
from clipflow_backend.runtime_helpers import (
    env_float as _env_float,
    external_guard_status as _external_guard_status,
    mock_external_enabled as _mock_external_enabled,
    send_card_to_open_ids_guarded as _send_card_to_open_ids_guarded,
    send_text_to_open_ids_guarded as _send_text_to_open_ids_guarded,
    wait_until_listening as _wait_until_listening,
)
from clipflow_backend.api_models import (
    APIModel,
    AuthPermissionRemoveRequest,
    AuthPermissionsSaveRequest,
    ChangeConfirmationConfirmRequest,
    ChangeConfirmationScreenshotRequest,
    ChangeTargetConfirmRequest,
    ChangeTargetLookupRequest,
    CriticalGuardResponseRequest,
    CriticalGuardScopeTemplateRequest,
    CriticalGuardTaskRequest,
    CriticalGuardWeatherPauseRequest,
    DailyTaskSendRequest,
    DrillConfigurationRequest,
    DrillExecutionRequest,
    DrillGenerateRequest,
    DrillPublishRequest,
    EngineerMopBindRequest,
    EngineerMopFillRequest,
    EngineerMopResetRequest,
    EngineerMopSettingsSaveRequest,
    EngineerMopUploadSignedRequest,
    EventTransferRepairRequest,
    GenerateTemplatesRequest,
    HandoverLinksAuthRequest,
    HandoverLinksSaveRequest,
    HandoverPasswordResetConfirmRequest,
    JobMarkStuckFailedRequest,
    MockPressureRequest,
    MorningMeetingGenerateRequest,
    NoticeMemoryHistorySaveRequest,
    NoticeMemoryHistoryScanRequest,
    NoticeMemoryImportRequest,
    NoticeIdentityBindRequest,
    NoticeTargetLookupRequest,
    NoticeUndoApplyRequest,
    OngoingDeleteRequest,
    PermissionDirectoryGrantRequest,
    PermissionRequestBulkReviewRequest,
    PermissionRequestConfirm,
    PermissionRequestCreate,
    PermissionRequestReviewRequest,
    PollingSopRequest,
    PollingWorkOrderActivateRequest,
    PollingWorkOrderConfirmRequest,
    RepairManagementPrefillRequest,
    RepairManagementRecordRequest,
    RepairScopeRequest,
    RepairSyncRetryRequest,
    RepairNoticeEventBindRequest,
    RepairFollowupBindRequest,
    RepairFollowupRecordRequest,
    QtClipboardAckRequest,
    QtClipboardEventRequest,
    QtActiveItemsDeltaRequest,
    QtCommandRequest,
    QtDialogResultRequest,
    QtDialogSessionRequest,
    QtEventAckRequest,
    QtJobProgressRequest,
    QtJobResultRequest,
    QtLocalHeartbeatRequest,
    QtOngoingSnapshotRequest,
    SendGeneratedRequest,
    ExternalSignatureSaveRequest,
    SignatureSendLinkRequest,
    SignatureSaveRequest,
    SignatureUsageConfirmationSendRequest,
    TemporarySignatureCreateRequest,
    TemporarySignatureSaveRequest,
    TemporarySignatureSendLinkRequest,
    WaterConsumptionRecordRequest,
    WorkbenchActionRequest,
    parse_api_model,
)
from lan_bitable_template_portal.server import (
    DEFAULT_HOST,
    DEFAULT_PORT,
    MAX_JSON_BODY_BYTES,
    PortalRuntime,
    find_available_port,
    portal_asset_file,
    portal_frontend_dist_enabled,
    portal_frontend_dist_ready,
    portal_index_file,
    portal_static_roots,
)
from lan_bitable_template_portal.workbench_lite import (
    ONGOING_PAGE_SIZE,
    PENDING_PAGE_SIZE,
    extract_workbench_lite_fragments,
    parse_pasted_notice_to_draft,
    render_polling_work_order_page,
    render_polling_work_order_steps_page,
    render_workbench_lite,
)
from lan_bitable_template_portal.portal_auth import (
    AUTH_COOKIE_NAME,
    AUTH_RETRY_COOKIE_NAME,
    PortalAuthStateError,
)
from lan_bitable_template_portal.identity_utils import (
    canonical_source_record_id,
    canonical_target_record_id,
    current_local_month_key,
    is_local_record_id,
    normalize_notice_identity_payload,
)
from lan_bitable_template_portal.operation_audit import (
    audited_thread_call,
    begin_business_audit,
    finish_business_audit,
)
from lan_bitable_template_portal.portal_service import (
    BINDABLE_NOTICE_TARGET_WORK_TYPES,
    BUILDING_OPEN_ID_MAP,
    BUILDING_SCOPE_CODES,
    CHANGE_CONFIRMATION_NAMESPACE,
    CHANGE_SOURCE_APP_TOKEN,
    CHANGE_SOURCE_TABLE_ID,
    DEFAULT_APP_TOKEN,
    DEFAULT_TABLE_ID,
    NOTICE_TYPE_CHANGE,
    NOTICE_TYPE_MAINTENANCE,
    NOTICE_TYPE_REPAIR,
    NOTICE_TYPE_BY_WORK_TYPE,
    PortalConflictError,
    PortalError,
    PortalNotFoundError,
    NoticeSourcePending,
    REPAIR_SOURCE_APP_TOKEN,
    REPAIR_SOURCE_TABLE_ID,
    SCOPE_OPTIONS,
    WATER_CONSUMPTION_NON_ADMIN_EDIT_LIMIT,
    WATER_CONSUMPTION_SCOPE_CODES,
    WORK_TYPE_MAINTENANCE,
    WORK_TYPE_REPAIR,
    WORK_TYPE_BY_NOTICE_TYPE,
    ZHIHANG_CHANGE_APP_TOKEN,
    ZHIHANG_CHANGE_TABLE_ID,
    engineer_mop_fill_kwargs_from_payload,
    engineer_mop_upload_signed_kwargs_from_payload,
    external_real_write_guard,
)
from lan_bitable_template_portal.portal_service import MaintenancePortalService
from lan_bitable_template_portal.module_access import (
    professional_record_visible, profession_query, session_engineer_professions,
)
from lan_bitable_template_portal.portal_auth import PortalAuthManager
from lan_bitable_template_portal.state_store import LanPortalStateStore
from lan_bitable_template_portal.drill_management import (
    DrillForbiddenError,
    DrillManagementService,
    drill_assigned_scopes,
)
from upload_event_module.config import config
from upload_event_module.core.parser import extract_event_info, is_notice_confirmed_ended
from upload_event_module.services.service_registry import check_token_status
from upload_event_module.services.process_lifetime import start_parent_exit_watchdog

INLINE_IMAGE_B64_FIELDS = {"bytes_b64", "screenshot_bytes_b64"}
from upload_event_module.services.service_registry import query_record_by_id
from upload_event_module.logger import log_error, log_info, log_warning

MAX_SITE_PHOTO_BYTES = 8 * 1024 * 1024
BACKEND_INSTANCE_ID = uuid.uuid4().hex
BACKEND_STARTED_AT = time.time()
BACKEND_RUNTIME_ROOT = Path(__file__).resolve().parents[1]
BACKEND_RUNTIME_ROOT_HASH = hashlib.sha256(
    os.path.normcase(os.fspath(BACKEND_RUNTIME_ROOT)).encode("utf-8")
).hexdigest()[:20]
BACKEND_BUILD_VERSION = str(
    os.environ.get("CLIPFLOW_BUILD_VERSION")
    or os.environ.get("CLIPFLOW_PATCH_VERSION")
    or ""
).strip()
if not BACKEND_BUILD_VERSION:
    try:
        BACKEND_BUILD_VERSION = "source-" + hashlib.sha256(
            Path(__file__).read_bytes()
        ).hexdigest()[:16]
    except OSError:
        BACKEND_BUILD_VERSION = "development"
MAX_NOTICE_ATTACHMENT_PENDING_BYTES = int(
    _env_float(
        "CLIPFLOW_NOTICE_ATTACHMENT_PENDING_MAX_BYTES",
        300 * 1024 * 1024,
        minimum=16 * 1024 * 1024,
        maximum=2 * 1024 * 1024 * 1024,
    )
)


def _current_month_label() -> str:
    return f"{dt.datetime.now().month}月"


@contextmanager
def _workbench_connections():
    # The runtime and service can wrap the same file in different stores.
    # Reuse each worker's idle connection, never a transaction across lookups.
    with ExitStack() as stack:
        runtime_store = PortalRuntime.state_store
        stack.enter_context(runtime_store.keep_wal_open())
        source_store = getattr(PortalRuntime.service, "_state_store", None)
        if source_store is not runtime_store and isinstance(source_store, LanPortalStateStore):
            stack.enter_context(source_store.keep_wal_open())
        yield


def _queue_stats() -> dict:
    qt_outbox_counts: dict[str, int] = {}
    runtime_queue_details: dict[str, dict] = {}
    try:
        qt_outbox_counts = PortalRuntime.state_store.count_outbox_events("qt_action")
    except Exception:
        qt_outbox_counts = {}
    try:
        runtime_queue_details = PortalRuntime.state_store.runtime_queue_details()
    except Exception:
        runtime_queue_details = {}
    with PortalRuntime.message_queue_lock:
        message_queue_size = 0
        message_workers = sum(
            1 for worker in PortalRuntime.message_worker_threads if worker.is_alive()
        )
    with PortalRuntime.action_queue_lock:
        qt_queue_size = 0
        qt_worker_alive = bool(
            PortalRuntime.action_worker_thread
            and PortalRuntime.action_worker_thread.is_alive()
        )
    message_details = runtime_queue_details.get("message")
    if isinstance(message_details, dict):
        message_queue_size = int(message_details.get("queued_due") or 0) + int(
            message_details.get("queued_future") or 0
        )
    qt_details = runtime_queue_details.get("qt_action")
    if isinstance(qt_details, dict):
        qt_queue_size = int(qt_details.get("queued_due") or 0) + int(
            qt_details.get("queued_future") or 0
        )
    with PortalRuntime.upload_wait_lock:
        upload_wait_size = 0
        upload_wait_alive = bool(
            PortalRuntime.upload_wait_thread
            and PortalRuntime.upload_wait_thread.is_alive()
        )
    upload_wait_details = runtime_queue_details.get("upload_wait")
    if isinstance(upload_wait_details, dict):
        upload_wait_size = int(upload_wait_details.get("queued_due") or 0) + int(
            upload_wait_details.get("queued_future") or 0
        ) + int(upload_wait_details.get("processing_active") or 0)
    with PortalRuntime.source_refresh_lock:
        source_refresh_inflight = bool(PortalRuntime.source_refresh_inflight)
    with PortalRuntime.maintenance_refresh_lock:
        maintenance_refresh_inflight = bool(
            PortalRuntime.maintenance_refresh_inflight
        )
    with PortalRuntime.repair_refresh_lock:
        repair_refresh_inflight = bool(PortalRuntime.repair_refresh_inflight)
    with PortalRuntime.change_refresh_lock:
        change_refresh_inflight = bool(PortalRuntime.change_refresh_inflight)
    return {
        "message_queue_size": message_queue_size,
        "message_worker_count": int(PortalRuntime.message_worker_count or 0),
        "message_workers_alive": message_workers,
        "qt_queue_size": qt_queue_size,
        "qt_worker_alive": qt_worker_alive,
        "qt_outbox_pending": int(qt_outbox_counts.get("pending") or 0),
        "qt_outbox_leased": int(qt_outbox_counts.get("leased") or 0),
        "qt_outbox_failed": int(qt_outbox_counts.get("failed") or 0),
        "upload_wait_size": upload_wait_size,
        "upload_wait_alive": upload_wait_alive,
        "source_refresh_alive": bool(
            PortalRuntime.source_refresh_thread
            and PortalRuntime.source_refresh_thread.is_alive()
        ),
        "source_refresh_inflight": source_refresh_inflight,
        "maintenance_refresh_inflight": maintenance_refresh_inflight,
        "repair_refresh_inflight": repair_refresh_inflight,
        "change_refresh_inflight": change_refresh_inflight,
        "payload_cache_entries": len(PortalRuntime.payload_cache),
        "runtime_limits": PortalRuntime.runtime_limits(),
        "runtime_pressure": PortalRuntime.runtime_pressure(runtime_counts=runtime_queue_details),
        "sqlite_write_worker": PortalRuntime.state_store.get_write_worker_stats(),
        "runtime_queue_counts": PortalRuntime.state_store.runtime_queue_counts(),
        "runtime_queue_details": runtime_queue_details,
    }


class FastAPIPortalController:
    """FastAPI/Uvicorn front controller for the production portal."""

    _qt_event_reconcile_lock = threading.Lock()

    def __init__(
        self,
        *,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        app_token: str = DEFAULT_APP_TOKEN,
        table_id: str = DEFAULT_TABLE_ID,
    ) -> None:
        self.host = str(host or DEFAULT_HOST).strip() or DEFAULT_HOST
        self.preferred_port = int(port or DEFAULT_PORT)
        self.app_token = str(app_token or DEFAULT_APP_TOKEN).strip()
        self.table_id = str(table_id or DEFAULT_TABLE_ID).strip()
        self.bound_port: int | None = None
        self._app: FastAPI | None = None
        self._server = None
        self._thread: threading.Thread | None = None
        self._scheduler = None
        self._reminder_process_started_at = time.time()
        self._shutdown_event = threading.Event()
        self._stopping_event = threading.Event()
        self._polling_relay_stop = threading.Event()
        self._polling_relay_thread: threading.Thread | None = None
        self._state_store = LanPortalStateStore()
        self._drills = DrillManagementService(PortalRuntime.state_store)
        self._drill_jobs_lock = threading.RLock()
        self._drill_jobs: set[tuple[str, str]] = set()
        self.notice_callback = None
        self.ongoing_callback = None
        self.ongoing_delete_callback = None
        self.maintenance_action_callback = None
        self._read_cache_lock = threading.RLock()
        self._read_cache: dict[tuple, tuple[float, float, object]] = {}
        self._read_cache_max_entries = 128
        self._static_cache_lock = threading.RLock()
        self._static_cache: dict[str, dict] = {}
        self._static_cache_max_entries = int(
            _env_float("CLIPFLOW_STATIC_CACHE_MAX_ENTRIES", 64, minimum=8, maximum=512)
        )
        self._static_cache_max_bytes = int(
            _env_float(
                "CLIPFLOW_STATIC_CACHE_MAX_BYTES",
                16 * 1024 * 1024,
                minimum=1024 * 1024,
                maximum=256 * 1024 * 1024,
            )
        )
        self._static_cache_max_entry_bytes = int(
            _env_float(
                "CLIPFLOW_STATIC_CACHE_MAX_ENTRY_BYTES",
                4 * 1024 * 1024,
                minimum=256 * 1024,
                maximum=64 * 1024 * 1024,
            )
        )
        self._rate_limit_lock = threading.RLock()
        self._rate_limit_buckets: dict[tuple, dict] = {}
        self._perf_lock = threading.RLock()
        self._perf: dict[str, dict] = {}
        self._perf_max_entries = int(
            _env_float("CLIPFLOW_PERF_MAX_ENDPOINTS", 200, minimum=20, maximum=1000)
        )
        self._job_batch_lock = threading.RLock()
        self._job_batch_stats = {
            "requests": 0,
            "requested_jobs": 0,
            "returned_jobs": 0,
            "missing_jobs": 0,
            "denied_jobs": 0,
            "max_request_size": 0,
            "updated_at": 0.0,
        }
        self._sse_lock = threading.RLock()
        self._sse_connections: dict[tuple, int] = {}
        self._sse_connection_seq = 0
        self._qt_active_stream_wake_lock = threading.RLock()
        self._qt_active_stream_wakers: dict[
            int, tuple[asyncio.AbstractEventLoop, asyncio.Event]
        ] = {}
        self._background_executor = ThreadPoolExecutor(
            max_workers=int(
                _env_float("CLIPFLOW_BACKEND_BG_WORKERS", 6, minimum=2, maximum=24)
            ),
            thread_name_prefix="ClipFlowBackendBg",
            initializer=lower_current_thread_priority,
        )
        self._drill_executor = ThreadPoolExecutor(
            max_workers=1,
            thread_name_prefix="ClipFlowDrill",
            initializer=lower_current_thread_priority,
        )
        self._frontend_entry_executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="ClipFlowFrontendEntry")

    async def _read_frontend_entry(self, read, *args):
        # Keep lightweight startup reads available while cloud-backed work uses the default executor.
        return await asyncio.get_running_loop().run_in_executor(
            self._frontend_entry_executor, copy_context().run, read, *args,
        )

    def _submit_background(self, name: str, fn, *args) -> bool:
        if self._stopping_event.is_set() or self._shutdown_event.is_set():
            return False

        def _run() -> None:
            try:
                fn(*args)
            except Exception as exc:
                log_warning(f"后端后台任务异常: {name}: {exc}")

        try:
            self._background_executor.submit(_run)
            return True
        except RuntimeError as exc:
            log_warning(f"后端后台任务提交失败: {name}: {exc}")
            return False

    @classmethod
    def _reconcile_finished_qt_event_items(cls, rows: list[dict]) -> dict[str, int]:
        """Remove cached Qt events only after their target lifecycle is authoritative."""
        if not cls._qt_event_reconcile_lock.acquire(blocking=False):
            return {
                "checked": 0,
                "removed": 0,
                "missing": 0,
                "failed": 0,
                "skipped_inflight": 1,
            }
        try:
            return cls._reconcile_finished_qt_event_items_once(rows)
        finally:
            cls._qt_event_reconcile_lock.release()

    @classmethod
    def _reconcile_finished_qt_event_items_once(
        cls, rows: list[dict]
    ) -> dict[str, int]:
        rows_by_target: dict[str, list[dict]] = {}
        for row in rows or []:
            if not isinstance(row, dict) or row.get("deleted_at") is not None:
                continue
            payload = row.get("payload") if isinstance(row.get("payload"), dict) else row
            if str(payload.get("notice_type") or row.get("notice_type") or "").strip() != "事件通告":
                continue
            target_record_id = canonical_target_record_id(payload) or str(
                row.get("record_id") or ""
            ).strip()
            if not target_record_id or is_local_record_id(target_record_id):
                continue
            rows_by_target.setdefault(target_record_id, []).append(row)

        stats = {"checked": 0, "removed": 0, "missing": 0, "failed": 0}
        for target_record_id, target_rows in rows_by_target.items():
            stats["checked"] += 1
            try:
                ok, result = query_record_by_id(target_record_id, "事件通告")
            except Exception as exc:
                stats["failed"] += 1
                log_warning(
                    "Qt 启动事件生命周期核验异常，已保留本地条目: "
                    f"record_id={target_record_id}, error={exc}"
                )
                continue
            missing = not ok and (
                PortalRuntime._remote_record_not_found(result)
                or "1254006" in str(result or "")
            )
            fields = result.get("fields", {}) if ok and isinstance(result, dict) else {}
            try:
                lifecycle = (
                    PortalRuntime.service._target_record_lifecycle(
                        work_type="event",
                        notice_type="事件通告",
                        target_record={
                            "record_id": target_record_id,
                            "display_fields": fields,
                        },
                    )
                    if ok and isinstance(fields, dict)
                    else {}
                )
            except Exception as exc:
                stats["failed"] += 1
                log_warning(
                    "Qt 启动事件生命周期解析失败，已保留本地条目: "
                    f"record_id={target_record_id}, error={exc}"
                )
                continue
            finished = bool(lifecycle.get("finished"))
            if not finished and not missing:
                if not ok:
                    stats["failed"] += 1
                    log_warning(
                        "Qt 启动事件生命周期核验失败，已保留本地条目: "
                        f"record_id={target_record_id}, error={result}"
                    )
                continue
            if missing:
                stats["missing"] += 1

            for row in target_rows:
                payload = row.get("payload") if isinstance(row.get("payload"), dict) else row
                active_item_id = str(
                    payload.get("active_item_id") or row.get("active_item_id") or ""
                ).strip()
                current_rows = PortalRuntime.state_store.find_qt_active_items(
                    active_item_id=active_item_id,
                    record_id=target_record_id,
                )
                still_same_target = any(
                    (
                        canonical_target_record_id(
                            current.get("payload")
                            if isinstance(current.get("payload"), dict)
                            else current
                        )
                        or str(current.get("record_id") or "").strip()
                    )
                    == target_record_id
                    and current.get("deleted_at") is None
                    for current in current_rows
                )
                if not still_same_target:
                    continue
                if missing:
                    PortalRuntime.state_store.mark_notice_identity_deleted(
                        work_type="event",
                        active_item_id=active_item_id,
                        target_record_id=target_record_id,
                    )
                else:
                    PortalRuntime.state_store.upsert_notice_identity(
                        {
                            **payload,
                            "active_item_id": active_item_id,
                            "record_id": target_record_id,
                            "target_record_id": target_record_id,
                            "notice_type": "事件通告",
                            "work_type": "event",
                            "status": "已结束",
                            "action": "end",
                        },
                        origin="qt_shell_bootstrap_target_finished",
                    )
                deleted, _event_id = PortalRuntime.state_store.delete_qt_active_item_and_enqueue(
                    active_item_id=active_item_id,
                    record_id=target_record_id,
                    channel="qt_action",
                    payload={
                        "kind": "active_delete",
                        "payload": {
                            "active_item_id": active_item_id,
                            "record_id": target_record_id,
                            "target_record_id": target_record_id,
                            "notice_type": "事件通告",
                            "source": (
                                "qt_shell_bootstrap_target_missing"
                                if missing
                                else "qt_shell_bootstrap_target_finished"
                            ),
                        },
                    },
                )
                stats["removed"] += int(bool(deleted))
                from lan_bitable_template_portal.event_priority import record_result
                record_result(PortalRuntime.state_store, payload, "delete" if missing else "end", target_record_id)
                PortalRuntime.action_queue_event.set()
        return stats

    @staticmethod
    def _deletion_record_name(payload: dict[str, Any] | None) -> str:
        payload = payload if isinstance(payload, dict) else {}
        for key in ("record_name", "title", "name", "match_title"):
            value = str(payload.get(key) or "").strip()
            if value:
                return value[:500]
        text = str(payload.get("text") or "").strip()
        match = re.search(r"【(?:名称|标题)】\s*([^\r\n]+)", text)
        if match:
            return str(match.group(1) or "").strip(" ；;")[:500]
        return text.splitlines()[0].strip()[:500] if text else ""

    @staticmethod
    def _deletion_business_type(payload: dict[str, Any] | None) -> str:
        payload = payload if isinstance(payload, dict) else {}
        notice_type = str(payload.get("notice_type") or "").strip()
        if notice_type:
            return notice_type
        work_type = str(payload.get("work_type") or "").strip().lower()
        return {
            "maintenance": "维保通告",
            "change": "变更通告",
            "repair": "设备检修",
            "power": "上/下电通告",
            "polling": "设备轮巡",
            "adjust": "设备调整",
            "event": "事件通告",
        }.get(work_type, work_type or "通告")

    @staticmethod
    def _deletion_scope(
        payload: dict[str, Any] | None,
        fallback: str = "",
    ) -> str:
        payload = payload if isinstance(payload, dict) else {}
        codes = MaintenancePortalService._clean_building_codes(
            payload.get("building_codes")
        )
        if not codes:
            for key in (
                "building",
                "target_building",
                "building_code",
                "title",
                "text",
            ):
                codes = MaintenancePortalService._building_codes_from_value(
                    payload.get(key)
                )
                if codes:
                    break
        if codes:
            return codes[0] if len(codes) == 1 else "CAMPUS"
        return str(fallback or payload.get("scope") or "ALL").strip().upper() or "ALL"

    def _record_deletion_audit(
        self,
        *,
        source: str,
        deletion_type: str,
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
        operation_id: str = "",
        detail: dict[str, Any] | None = None,
    ) -> None:
        """Queue deletion telemetry without changing the business result."""

        try:
            PortalRuntime.service.record_deletion_log(
                source=source,
                deletion_type=deletion_type,
                business_type=business_type,
                scope=scope,
                record_name=record_name,
                actor_name=actor_name,
                actor_open_id=actor_open_id,
                source_record_id=source_record_id,
                target_record_id=target_record_id,
                local_record_id=local_record_id,
                remote_deleted=remote_deleted,
                local_only=local_only,
                operation_id=operation_id,
                detail=detail,
            )
        except Exception as exc:
            log_warning(
                f"删除操作已完成，但删除审计入队失败: "
                f"{deletion_type}: {record_name or target_record_id or local_record_id}: {exc}"
            )

    @staticmethod
    def _permission_scope_text(permission_request: dict) -> str:
        labels = permission_request.get("requested_scope_labels")
        if isinstance(labels, list) and labels:
            return "、".join(str(item) for item in labels if item)
        scopes = permission_request.get("requested_scopes")
        if isinstance(scopes, list) and scopes:
            return "、".join(str(item) for item in scopes if item)
        return "未选择"

    def _notify_permission_review_result(
        self,
        permission_request: dict,
        *,
        approved: bool,
        actor_name: str,
        reason: str = "",
    ) -> dict:
        cards = getattr(self, "_permission_cards", None)
        if cards:
            cards.enqueue_update(str(permission_request.get("request_id") or ""))
        open_id = str(permission_request.get("open_id") or "").strip()
        if not open_id:
            return {"ok": False, "message": "申请人 openid 为空，无法通知。"}
        status_text = "已通过" if approved else "未通过"
        reason_text = str(reason or permission_request.get("reject_reason") or "").strip()
        text = (
            "南通基地-运维灯塔工作台权限申请处理结果。\n"
            f"处理结果：{status_text}\n"
            f"申请范围：{self._permission_scope_text(permission_request)}\n"
            f"处理人：{actor_name or '管理员'}\n"
        )
        if reason_text and not approved:
            text += f"拒绝原因：{reason_text}\n"
        text += "请重新进入门户或刷新页面查看最新权限。"
        ok, message, _ = _send_text_to_open_ids_guarded(text, [open_id])
        return {"ok": bool(ok), "message": str(message or ""), "recipient": open_id}

    def _submit_notice_undo_job(self, job_id: str, *, name: str = "") -> bool:
        job_id = str(job_id or "").strip()
        if not job_id:
            return False
        task_name = name or f"NoticeUndo-{job_id[:8]}"
        submitted = self._submit_background(task_name, self._run_notice_undo_job, job_id)
        if not submitted:
            with suppress(Exception):
                PortalRuntime.service.mark_job(
                    job_id,
                    phase="failed",
                    error="后端正在关闭，回退任务未启动。",
                    upload_message="后端正在关闭，回退任务未启动。",
                )
        return submitted

    def _queue_permission_review_result(self, permission_request, **kwargs):
        cards = getattr(self, '_permission_cards', None)
        if cards:
            cards.enqueue_update(str(permission_request.get('request_id') or ''))
        submitted = self._submit_background('PermissionReviewNotify', lambda: self._notify_permission_review_result(permission_request, **kwargs))
        return {'ok':bool(submitted), 'queued':bool(submitted), 'message':'结果通知已排队' if submitted else '结果通知未排队，审批已生效'}

    def _build_app(self) -> FastAPI:
        app = FastAPI(title="ClipFlow LAN Backend")
        from alarm_scan.routes import install_alarm_scan_admin_routes, install_alarm_scan_routes
        from lan_bitable_template_portal.alarm_auto_routes import install_alarm_auto
        from lan_bitable_template_portal.alarm_automation import AlarmAutomation
        install_alarm_auto(app, self, PortalRuntime)
        install_alarm_scan_routes(app, alarm_match=lambda building,text,identity:
                                  AlarmAutomation(PortalRuntime).scan(building,text,identity))
        install_alarm_scan_admin_routes(app, self._require_admin_response)

        @app.middleware('http')
        async def permission_write_origin(request: Request, call_next):
            if request.method not in {'GET', 'HEAD', 'OPTIONS'} and request.url.path.startswith('/api/auth/permission'):
                source = request.headers.get('origin') or request.headers.get('referer')
                try:
                    origin, base = urlsplit(source or ''), urlsplit(self._request_base_url(request))
                except ValueError:
                    return JSONResponse({'ok':False, 'error':'权限操作来源无效。'}, status_code=403)
                if request.headers.get('sec-fetch-site') == 'cross-site' or (source and (origin.scheme, origin.netloc.lower()) != (base.scheme, base.netloc.lower())):
                    return JSONResponse({'ok':False, 'error':'不允许跨来源提交或审批权限。'}, status_code=403)
            return await call_next(request)

        from lan_bitable_template_portal.inventory_stocktake_portal import install_inventory_stocktake_portal
        install_inventory_stocktake_portal(app, self, PortalRuntime)
        from lan_bitable_template_portal.cabinet_power_routes import install_cabinet_power_routes
        install_cabinet_power_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.learning_routes import install_learning_routes
        install_learning_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.pre_shift_routes import install_pre_shift_routes
        install_pre_shift_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.work_handover_routes import install_work_handover_routes
        install_work_handover_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.risk_inspection_routes import install_risk_inspection_routes
        install_risk_inspection_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.eop_scenario_editor import install_eop_scenario_routes
        install_eop_scenario_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.daily_inspection import install_daily_inspection
        install_daily_inspection(app, self, PortalRuntime)
        from lan_bitable_template_portal.workbench_calendar import install_workbench_calendar
        install_workbench_calendar(app, self, PortalRuntime)
        from lan_bitable_template_portal.panorama_todos import install_panorama_todos
        install_panorama_todos(app, self, PortalRuntime)
        from lan_bitable_template_portal.handover_review_read import install_handover_review
        install_handover_review(app, self, PortalRuntime)
        from lan_bitable_template_portal.cold_source_monitor import install_cold_source_monitor
        install_cold_source_monitor(app, self, PortalRuntime)
        from lan_bitable_template_portal.plan_convergence_routes import install_plan_convergence_routes
        zhihang_login = install_plan_convergence_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.zhihang_data_routes import install_zhihang_data
        self._zhihang_data = install_zhihang_data(app, self, PortalRuntime, zhihang_login)
        from lan_bitable_template_portal.link_directory_routes import install_link_directory_routes
        install_link_directory_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.dingtalk_sync_routes import install_dingtalk_sync
        install_dingtalk_sync(app, self, PortalRuntime)
        from lan_bitable_template_portal.release_journal_routes import install_release_journal_routes
        install_release_journal_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.document_library_portal import install_document_library_portal
        install_document_library_portal(app, self, PortalRuntime)
        from lan_bitable_template_portal.workspace_layout_routes import install_workspace_layout_routes
        install_workspace_layout_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.work_item_notes import install_work_item_notes
        install_work_item_notes(app, self, PortalRuntime)
        from lan_bitable_template_portal.usage_routes import install_usage_routes
        install_usage_routes(app, self, PortalRuntime)
        from public_access.certificate import install_certificate_routes
        install_certificate_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.lighthouse_routes import install_lighthouse_routes
        recommend_notice_tags = install_lighthouse_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.notice_alert_tags import install_notice_alert_tag_routes
        install_notice_alert_tag_routes(app, self, PortalRuntime, recommend_notice_tags)
        from lan_bitable_template_portal.message_delivery_routes import install_message_delivery_routes
        install_message_delivery_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.dingtalk_notice_routes import install_dingtalk_notice_routes
        install_dingtalk_notice_routes(app,self,PortalRuntime)
        from lan_bitable_template_portal.dingtalk_inbox_routes import install_inbox
        self._dingtalk_inbox = install_inbox(app, self, PortalRuntime)
        from lan_bitable_template_portal.event_notice_web import install_event_notice_web
        install_event_notice_web(app,self,PortalRuntime)
        from lan_bitable_template_portal.notice_panel_routes import install_notice_panel_routes
        install_notice_panel_routes(app, self, PortalRuntime)
        from lan_bitable_template_portal.notice_history_routes import install_notice_history_routes
        install_notice_history_routes(app, self, PortalRuntime)
        install_notice_history_routes(app, self, PortalRuntime, timeline=True)

        @app.api_route("/api/notice-cards/{legacy_path:path}", methods=["GET", "POST", "PUT", "DELETE"])
        async def retired_notice_cards(legacy_path: str):
            return JSONResponse({"ok": False, "error": "飞书卡片已停用，请在灯塔助手的通告待办中办理。"}, status_code=410)

        @app.middleware("http")
        async def pressure_guard(request: Request, call_next):
            from lan_bitable_template_portal.account_impersonation import COOKIE
            from lan_bitable_template_portal.portal_auth import request_profile_read
            path = request.url.path
            ordinary_read = (request.method == "GET" and path.startswith("/api/")
                             and (not path.startswith("/api/auth/") or path == "/api/auth/status")
                             and not path.startswith("/api/assistant/") and not path.endswith("/stream")
                             and not request.cookies.get(COOKIE)
                             and not getattr(request.state, "lighthouse_topic_execution", None)
                             and not getattr(request.state, "admin_impersonation_session", None))
            with request_profile_read(PortalRuntime.auth_manager if ordinary_read else None):
                return await guard_request(request, call_next)

        async def guard_request(request: Request, call_next):
            started = time.perf_counter()
            from lan_bitable_template_portal.portal_auth import TopicExecution, topic_execution
            delegated = getattr(request.state, 'lighthouse_topic_execution', None)
            if delegated is not None:
                try:
                    if not isinstance(delegated, TopicExecution) or not delegated.matches(request.method, request.url.path):
                        raise PortalError('话题授权与当前请求不一致。')
                    topic_execution(PortalRuntime.auth_manager, self._current_session(request))
                    await asyncio.to_thread(delegated.audit, 'started')
                except Exception:
                    return JSONResponse({'ok': False, 'error': '话题授权已失效，未执行业务。'}, status_code=403)
            from lan_bitable_template_portal.module_access import module_denial
            denial = await module_denial(request, self, PortalRuntime)
            if denial is not None:
                return denial
            from lan_bitable_template_portal.account_policy import business_delete_denial
            denial = None if delegated is not None and delegated.grant['capability']['action'] == 'delete' else await business_delete_denial(request, self, PortalRuntime)
            if denial is not None:
                return denial
            group = self._endpoint_group(request)
            rate_limited = False
            if not self._rate_limit_exempt(request, group):
                allowed, retry_after = self._consume_rate_limit(request, group)
                if not allowed:
                    rate_limited = True
                    stale = self._stale_response_for_rate_limit(request)
                    if stale is not None:
                        self._record_endpoint_perf(
                            request,
                            group=group,
                            elapsed_ms=(time.perf_counter() - started) * 1000.0,
                            status_code=200,
                            rate_limited=True,
                            cache_hit=True,
                        )
                        return stale
                    self._record_endpoint_perf(
                        request,
                        group=group,
                        elapsed_ms=(time.perf_counter() - started) * 1000.0,
                        status_code=429,
                        rate_limited=True,
                    )
                    return JSONResponse(
                        {
                            "ok": False,
                            "error": "请求过于频繁，请稍后再试。",
                            "retry_after_seconds": retry_after,
                        },
                        status_code=429,
                        headers={"Retry-After": str(max(1, int(retry_after)))},
                    )
            try:
                response = await call_next(request)
                if (request.url.path.startswith('/api/') and response.status_code < 400
                        and not getattr(request.state, 'clipflow_public_ingress', False)):
                    response.headers['X-ClipFlow-Instance'] = BACKEND_INSTANCE_ID
                return response
            finally:
                self._record_endpoint_perf(
                    request,
                    group=group,
                    elapsed_ms=(time.perf_counter() - started) * 1000.0,
                    status_code=int(getattr(locals().get("response", None), "status_code", 500) or 500),
                    cache_hit=bool(getattr(request.state, "cache_hit", False)),
                    cache_miss=bool(getattr(request.state, "cache_miss", False)),
                    rate_limited=rate_limited,
                )

        from lan_bitable_template_portal.cabinet_guest import install_cabinet_guest_access
        install_cabinet_guest_access(app, self, PortalRuntime)
        from lan_bitable_template_portal.personnel_password_login import install_personnel_password_login
        install_personnel_password_login(app, self, PortalRuntime)

        # Keep compression outside the request-timing middleware so cancelled
        # streaming responses do not surface as false application errors.
        app.add_middleware(PortalGZipMiddleware, minimum_size=1024, compresslevel=5)

        from lan_bitable_template_portal.portal_auth import PortalAuthUnavailableError

        @app.middleware("http")
        async def retain_session_on_auth_outage(request: Request, call_next):
            try:
                return await call_next(request)
            except PortalAuthUnavailableError:
                return JSONResponse(
                    {"ok": False, "error": "账号校验暂不可用，登录状态已保留，请稍后重试。"},
                    status_code=503,
                    headers={"Cache-Control": "no-store", "Retry-After": "2"},
                )

        @app.get("/")
        async def root(request: Request):
            oauth_response = self._root_oauth_callback_response(request)
            if oauth_response is not None:
                return oauth_response
            if (
                str(request.query_params.get("scope") or "").strip()
                and str(request.query_params.get("mode") or "").strip() != "events"
            ):
                params = {
                    key: value
                    for key, value in request.query_params.multi_items()
                }
                return Response(
                    status_code=302,
                    headers={"Location": f"/workbench-lite?{urlencode(params)}"},
                )
            return await asyncio.to_thread(self._static_file_response, request, portal_index_file(), html=True)

        @app.get("/admin/history-memory")
        @app.get("/admin/history-memory/")
        async def admin_history_memory_page(request: Request):
            return await asyncio.to_thread(self._static_file_response, request, portal_index_file(), html=True)

        @app.get("/admin/settings")
        @app.get("/admin/settings/")
        async def admin_settings_page(request: Request):
            # The shell renders login/denial states; all settings APIs require admin.
            return await asyncio.to_thread(self._static_file_response, request, portal_index_file(), html=True)

        @app.get("/life-guide")
        @app.get("/link-directory")
        @app.get("/knowledge-base")
        @app.get("/stocktake")
        @app.get("/stocktake/")
        @app.get("/document-library")
        @app.get("/work-handover")
        async def life_guide_page(request: Request):
            if self._current_session(request) is None:
                entry = "/?login=password&" if request.cookies.get("clipflow-login-method") == "password" else "/api/auth/login?"
                return Response(status_code=302, headers={"Location": entry + urlencode({"next": str(request.url.path) + ('?' + str(request.url.query) if request.url.query else '')})})
            return await asyncio.to_thread(self._static_file_response, request, portal_index_file(), html=True)

        @app.get("/workbench-lite")
        @app.get("/workbench-lite/")
        async def workbench_lite_page(request: Request):
            session = self._current_session(request)
            if session is None:
                next_path = str(request.url.path or "/workbench-lite")
                next_params = [(key, value) for key, value in request.query_params.multi_items()
                               if key not in {"_assistant_frame", "_frame_retry"}]
                if next_params:
                    next_path += "?" + urlencode(next_params)
                entry = "/?login=password&" if request.cookies.get("clipflow-login-method") == "password" else "/api/auth/login?"
                login_url = entry + urlencode({'next': next_path})
                return Response(status_code=302, headers={"Location": login_url})
            if str(request.url.path).rstrip('/') == '/workbench-lite' and request.query_params.get('_assistant_frame') != '1':
                return await asyncio.to_thread(self._static_file_response, request, portal_index_file(), html=True)
            try:
                route_started_at = time.perf_counter()
                self._ensure_source_snapshot_background()
                requested_scope = (
                    request.query_params.get("scope")
                    or PortalRuntime.auth_manager.default_scope(session)
                    or "ALL"
                )
                scope = self._authorized_scope_or_error(session, requested_scope)
                compact_detail = getattr(request.state, "workbench_compact_detail", False)
                work_type = str(request.query_params.get("work_type") or "all").strip()
                if work_type != "all" and work_type not in NOTICE_TYPE_BY_WORK_TYPE:
                    work_type = "all"
                professional_scope = profession_query(PortalRuntime.auth_manager, session)
                month = str(
                    request.query_params.get("month")
                    or _current_month_label()
                ).strip()
                repair_management_record_id = str(
                    request.query_params.get("repair_management_record_id") or ""
                ).strip()
                repair_notice_prefill: dict[str, Any] = {}
                if repair_management_record_id:
                    work_type = "repair"
                    repair_notice_prefill = await asyncio.to_thread(
                        PortalRuntime.service.repair_management_notice_prefill,
                        repair_management_record_id,
                        scope=scope,
                    )
                    source_record = repair_notice_prefill.get('source_record') or repair_notice_prefill
                    if not professional_record_visible(professional_scope.get('professions'), source_record):
                        raise PortalError('当前专业无权查看该维修项目。')
                search = str(request.query_params.get("search") or "")
                specialty = str(request.query_params.get("specialty") or "")
                record_id = str(request.query_params.get("record_id") or "").strip()
                if not record_id and repair_notice_prefill:
                    record_id = str(
                        repair_notice_prefill.get("source_record_id")
                        or repair_management_record_id
                        or ""
                    ).strip()
                active_item_id = str(request.query_params.get("active_item_id") or "")
                pending_page = str(request.query_params.get("pending_page") or "1")
                ongoing_page = str(request.query_params.get("ongoing_page") or "1")
                manual = str(request.query_params.get("manual") or "").strip().lower() in {
                    "1",
                    "true",
                    "yes",
                    "on",
                }
                stage_started_at = time.perf_counter()
                ongoing = await asyncio.to_thread(self._get_ongoing, scope)
                ongoing_ms = (time.perf_counter() - stage_started_at) * 1000.0
                self._reconcile_orphan_started_items(scope, ongoing)
                if active_item_id and any(
                    str(item.get('active_item_id') or item.get('target_record_id') or item.get('record_id') or '') == active_item_id
                    and not professional_record_visible(professional_scope.get('professions'), item)
                    for item in ongoing
                ):
                    raise PortalError('当前专业无权查看该通告。')
                ongoing = [item for item in ongoing if professional_record_visible(professional_scope.get('professions'), item)]
                sections = ("records", "ongoing")
                if not compact_detail:
                    sections += ("stats", "zhihang") if work_type in {"all", "change"} else ("stats",)
                open_id = str((session.get("user") or {}).get("open_id") or "")
                payload_task = asyncio.to_thread(
                    # Restrict before pagination, including the native iframe page.
                    self._cached_service_payload,
                    (
                        "workbench",
                        open_id,
                        tuple(sorted(PortalRuntime.auth_manager.account_profile(open_id).get("modules", []))),
                        professional_scope.get('professions'),
                        scope,
                        month,
                        specialty,
                        search,
                        work_type,
                        sections,
                        record_id if compact_detail else "",
                        pending_page,
                        str(PENDING_PAGE_SIZE),
                        ongoing_page,
                        str(ONGOING_PAGE_SIZE),
                        PortalRuntime._ongoing_items_marker(ongoing),
                    ),
                    lambda: PortalRuntime.service.query_records(
                        scope=scope,
                        month=month,
                        specialty=specialty,
                        search=search,
                        ongoing_items=ongoing,
                        work_type=work_type,
                        sections=sections,
                        records_page=pending_page,
                        records_page_size=PENDING_PAGE_SIZE,
                        ongoing_page=ongoing_page,
                        ongoing_page_size=ONGOING_PAGE_SIZE,
                        ongoing_items_authoritative=True,
                        allowed_work_types=set(PortalRuntime.auth_manager.account_profile(open_id).get("modules", [])),
                        **({"notice_record_id": record_id} if compact_detail and record_id else {}),
                        **professional_scope,
                    ),
                )
                stage_started_at = time.perf_counter()
                if active_item_id:
                    draft_reader = getattr(PortalRuntime.service, 'submitted_notice_draft', None)
                    if callable(draft_reader):
                        for item in ongoing:
                            if str(item.get('active_item_id') or item.get('target_record_id') or item.get('record_id') or '') == active_item_id:
                                item['submitted_draft'] = await asyncio.to_thread(draft_reader, item, open_id)
                selected = next((item for item in ongoing if str(item.get('active_item_id') or item.get('target_record_id') or item.get('record_id') or '') == active_item_id), None) if getattr(request.state, 'workbench_detail_only', False) and active_item_id else None
                if selected is not None:
                    # Opening an ongoing notice needs its current local projection,
                    # not another full plan-list/stats/CMDB query. Binding candidates
                    # are loaded by the existing picker on demand.
                    payload_task.close()
                    payload = {'records': [], 'ongoing': [selected]}
                else:
                    payload = await payload_task
                query_ms = (time.perf_counter() - stage_started_at) * 1000.0
                notice_undos: list[dict[str, Any]] = []
                prefill_source_record = repair_notice_prefill.get("source_record")
                if (
                    isinstance(payload, dict)
                    and isinstance(prefill_source_record, dict)
                    and record_id
                ):
                    payload_records = [
                        item
                        for item in (payload.get("records") or [])
                        if isinstance(item, dict)
                    ]
                    if not any(
                        str(
                            item.get("record_id")
                            or item.get("source_record_id")
                            or ""
                        ).strip()
                        == record_id
                        for item in payload_records
                    ):
                        payload = dict(payload)
                        payload["records"] = [
                            dict(prefill_source_record),
                            *payload_records,
                        ]
                scope_options = PortalRuntime.auth_manager.filter_scope_options(
                    SCOPE_OPTIONS,
                    session,
                )
                render_session = dict(session)
                render_session["can_delete_business"] = PortalRuntime.auth_manager.account_profile(open_id)["can_delete_business"]
                render_session["allowed_modules"] = PortalRuntime.auth_manager.account_profile(open_id).get("modules", [])
                render_session["can_manage_change_confirmations"] = bool(
                    PortalRuntime.auth_manager.is_admin(session)
                    or open_id == str(BUILDING_OPEN_ID_MAP.get("H") or "")
                )
                draft_key: dict[str, str] | None = {} if compact_detail else None
                stage_started_at = time.perf_counter()
                html_body = await asyncio.to_thread(
                    render_workbench_lite,
                    payload=payload if isinstance(payload, dict) else {},
                    session=render_session,
                    scope=scope,
                    work_type=work_type,
                    month=month,
                    search=search,
                    specialty=specialty,
                    record_id=record_id,
                    active_item_id=active_item_id,
                    pending_page=pending_page,
                    ongoing_page=ongoing_page,
                    manual=manual,
                    scope_options=scope_options,
                    notice_undos=notice_undos if isinstance(notice_undos, list) else [],
                    prefill_draft=(
                        repair_notice_prefill.get("draft")
                        if isinstance(repair_notice_prefill.get("draft"), dict)
                        else None
                    ),
                    prefill_source_record_id=str(
                        repair_notice_prefill.get("source_record_id") or ""
                    ),
                    prefill_target_record_id=str(
                        repair_notice_prefill.get("target_record_id") or ""
                    ),
                    prefill_action=str(
                        repair_notice_prefill.get("action") or "start"
                    ),
                    prefill_context_id=repair_management_record_id,
                    detail_only=compact_detail,
                    detail_draft_key=draft_key,
                )
                request.state.workbench_detail_draft_key = draft_key
                render_ms = (time.perf_counter() - stage_started_at) * 1000.0
                total_ms = (time.perf_counter() - route_started_at) * 1000.0
                timings = {
                    "ongoing_ms": round(ongoing_ms, 2),
                    "query_ms": round(query_ms, 2),
                    "render_ms": round(render_ms, 2),
                    "total_ms": round(total_ms, 2),
                }
                request.state.workbench_timings = timings
                if not compact_detail and request.query_params.get('_assistant_frame') != '1':
                    from lan_bitable_template_portal.lighthouse_widget import inject_lighthouse_widget
                    html_body = await asyncio.to_thread(inject_lighthouse_widget, html_body, session, portal_index_file())
                return Response(
                    content=html_body.encode("utf-8"),
                    media_type="text/html; charset=utf-8",
                    headers={
                        "Server-Timing": (
                            f"ongoing;dur={ongoing_ms:.2f}, "
                            f"query;dur={query_ms:.2f}, "
                            f"render;dur={render_ms:.2f}, "
                            f"total;dur={total_ms:.2f}"
                        )
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        async def _workbench_lite_fragment_response(
            request: Request,
            *,
            detail_only: bool = False,
        ) -> JSONResponse:
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            started = time.perf_counter()
            request.state.workbench_detail_only = detail_only
            compact_detail = detail_only and request.query_params.get("include_draft") == "1"
            request.state.workbench_compact_detail = compact_detail
            page_response = await workbench_lite_page(request)
            if int(getattr(page_response, "status_code", 500) or 500) != 200:
                message = "工作台加载失败"
                raw_body = bytes(getattr(page_response, "body", b"") or b"")
                if raw_body:
                    with suppress(Exception):
                        message = raw_body.decode("utf-8", errors="ignore") or message
                return JSONResponse(
                    {"ok": False, "error": message},
                    status_code=int(getattr(page_response, "status_code", 500) or 500),
                )
            html_body = bytes(getattr(page_response, "body", b"") or b"").decode(
                "utf-8",
                errors="ignore",
            )
            fragments = {"detail": html_body} if compact_detail else await asyncio.to_thread(
                extract_workbench_lite_fragments,
                html_body,
            )
            if detail_only:
                fragments = {
                    "detail": str(fragments.get("detail") or ""),
                }
            required = ("detail",) if detail_only else (
                "subtitle",
                "summary",
                "toolbar",
                "workspace",
            )
            missing = [name for name in required if not fragments.get(name)]
            if missing:
                return JSONResponse(
                    {
                        "ok": False,
                        "error": "工作台局部页面生成不完整: " + "、".join(missing),
                    },
                    status_code=500,
                )
            canonical_params = [
                (key, value)
                for key, value in request.query_params.multi_items()
                if key not in {"fragment", "prefetch", "include_draft"}
            ]
            canonical_url = "/workbench-lite"
            if canonical_params:
                canonical_url += "?" + urlencode(canonical_params, doseq=True)
            draft_read = None
            draft_key = getattr(request.state, "workbench_detail_draft_key", None)
            if draft_key:
                try:
                    draft_read = {**draft_key, "result": await workbench_draft_payload(session, **draft_key)}
                except Exception:
                    # The editor can retry through the existing draft endpoint.
                    pass
            elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
            return self._json_response(
                request,
                session,
                {
                    "ok": True,
                    "data": {
                        "canonical_url": canonical_url,
                        "payload_version": int(time.time() * 1000),
                        "fragments": fragments,
                        **({"draft_read": draft_read} if draft_read is not None else {}),
                        "elapsed_ms": elapsed_ms,
                        "timings": dict(
                            getattr(request.state, "workbench_timings", {}) or {}
                        ),
                    },
                },
                status_code=200,
            )

        @app.get("/api/workbench/lite-fragment")
        async def workbench_lite_fragment(request: Request):
            return await _workbench_lite_fragment_response(request)

        @app.get("/api/workbench/lite-detail")
        async def workbench_lite_detail(request: Request):
            return await _workbench_lite_fragment_response(
                request,
                detail_only=True,
            )

        @app.post("/workbench-lite/parse")
        async def workbench_lite_parse_page(
            request: Request,
            scope: str = Form("ALL"),
            work_type: str = Form("maintenance"),
            month: str = Form(""),
            paste_text: str = Form(""),
        ):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._ensure_source_snapshot_background()
                checked_scope = self._authorized_scope_or_error(session, scope or "ALL")
                try:
                    parsed_work_type, parsed_action, parsed_draft = parse_pasted_notice_to_draft(
                        paste_text, fallback_work_type=work_type, selected_scope=checked_scope,
                    )
                except ValueError as exc:
                    raise PortalError(str(exc)) from exc
                if parsed_work_type not in NOTICE_TYPE_BY_WORK_TYPE:
                    parsed_work_type = str(work_type or "maintenance")
                if parsed_work_type not in NOTICE_TYPE_BY_WORK_TYPE:
                    parsed_work_type = "maintenance"
                from lan_bitable_template_portal.module_access import require_module
                require_module(PortalRuntime.auth_manager, session, parsed_work_type)
                ongoing = await asyncio.to_thread(
                    self._get_ongoing,
                    checked_scope,
                )
                self._reconcile_orphan_started_items(checked_scope, ongoing)
                parsed_target = None
                if parsed_action in {"update", "end"}:
                    parsed_target = await asyncio.to_thread(
                        PortalRuntime.service.identify_pasted_notice_target, parsed_draft,
                        scope=checked_scope, work_type=parsed_work_type, ongoing_items=ongoing,
                    )
                    if parsed_target and not all(
                        PortalRuntime.auth_manager.scope_allowed(session, building)
                        for building in PortalRuntime.service._building_codes_from_request_payload(parsed_target)
                    ):
                        parsed_target = None
                payload = await asyncio.to_thread(
                    PortalRuntime.service.query_records,
                    scope=checked_scope,
                    month=month or _current_month_label(),
                    ongoing_items=ongoing,
                    work_type=parsed_work_type,
                    sections=("records", "ongoing", "stats", "zhihang"),
                    records_page=1,
                    records_page_size=PENDING_PAGE_SIZE,
                    ongoing_page=1,
                    ongoing_page_size=ONGOING_PAGE_SIZE,
                )
                parsed_active_id = ""
                if parsed_target:
                    parsed_target_id = canonical_target_record_id(parsed_target)
                    parsed_active_id = str(parsed_target.get("active_item_id") or parsed_target_id)
                    payload = {**payload, "ongoing": [parsed_target, *(
                        item for item in (payload.get("ongoing") or [])
                        if canonical_target_record_id(item) != parsed_target_id
                    )]}
                scope_options = PortalRuntime.auth_manager.filter_scope_options(
                    SCOPE_OPTIONS,
                    session,
                )
                notice_undos: list[dict[str, Any]] = []
                html_body = render_workbench_lite(
                    payload=payload if isinstance(payload, dict) else {},
                    session={**session, "can_delete_business": PortalRuntime.auth_manager.account_profile((session.get("user") or {}).get("open_id"))["can_delete_business"], "allowed_modules": PortalRuntime.auth_manager.account_profile((session.get("user") or {}).get("open_id")).get("modules", [])},
                    scope=checked_scope,
                    work_type=parsed_work_type,
                    month=month or _current_month_label(),
                    manual=True,
                    active_item_id=parsed_active_id,
                    scope_options=scope_options,
                    parsed_draft=parsed_draft,
                    parsed_action=parsed_action,
                    paste_text=paste_text,
                    notice_undos=notice_undos if isinstance(notice_undos, list) else [],
                )
                if "application/json" in request.headers.get("accept", ""):
                    fragments = await asyncio.to_thread(extract_workbench_lite_fragments, html_body)
                    detail = str(fragments.get("detail") or "")
                    if not detail:
                        return JSONResponse({"ok": False, "error": "通告解析后未取得填写字段。"}, status_code=500)
                    return self._json_ok(request, session, {"fragments": {"detail": detail}})
                if request.headers.get("sec-fetch-dest") != "iframe":
                    from lan_bitable_template_portal.lighthouse_widget import inject_lighthouse_widget
                    html_body = await asyncio.to_thread(inject_lighthouse_widget, html_body, session, portal_index_file())
                return Response(
                    content=html_body.encode("utf-8"),
                    media_type="text/html; charset=utf-8",
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/engineer/mop")
        @app.get("/engineer/mop/")
        async def engineer_mop_page(request: Request):
            return await asyncio.to_thread(self._static_file_response, request, portal_index_file(), html=True)

        @app.get("/repair-management")
        @app.get("/repair-management/")
        async def repair_management_page(request: Request):
            return await asyncio.to_thread(self._static_file_response, request, portal_index_file(), html=True)

        @app.get("/notice-timeline")
        @app.get("/notice-timeline/")
        async def notice_timeline_page(request: Request):
            return RedirectResponse("/assets/workspace-v2/index.html?" + urlencode(
                {**dict(request.query_params), "__page": "/notice-timeline"}), status_code=302)

        @app.get("/repair-status")
        @app.get("/repair-status/")
        async def repair_status_page(request: Request):
            return await asyncio.to_thread(self._static_file_response, request, portal_index_file(), html=True)

        @app.get("/water-management")
        @app.get("/water-management/")
        @app.get("/cabinet-power")
        @app.get("/cabinet-power/")
        @app.get("/cabinet-power/batches")
        @app.get("/cabinet-power/batches/")
        async def water_management_page(request: Request):
            return await asyncio.to_thread(self._static_file_response, request, portal_index_file(), html=True)

        @app.get("/critical-guard")
        @app.get("/critical-guard/")
        @app.get("/risk-inspections")
        @app.get("/risk-inspections/")
        async def critical_guard_page(request: Request):
            return await asyncio.to_thread(self._static_file_response, request, portal_index_file(), html=True)

        @app.get("/drill-management")
        @app.get("/drill-management/")
        @app.get("/drill-management/print")
        @app.get("/drill-management/print/")
        @app.get("/eop-scenarios")
        @app.get("/eop-scenarios/")
        async def drill_management_page(request: Request):
            return await asyncio.to_thread(self._static_file_response, request, portal_index_file(), html=True)

        @app.get("/daily-tasks")
        @app.get("/daily-tasks/")
        @app.get("/daily-inspection")
        @app.get("/daily-inspection/")
        @app.get("/daily-tasks/morning-meeting/print")
        @app.get("/daily-tasks/morning-meeting/print/")
        async def morning_meeting_print_page(request: Request):
            return await asyncio.to_thread(self._static_file_response, request, portal_index_file(), html=True)

        @app.get("/signature")
        @app.get("/signature/")
        @app.get("/signature-management")
        @app.get("/signature-management/")
        async def signature_page(request: Request):
            if request.url.path.rstrip("/") == "/signature" and not any(
                request.query_params.get(key)
                for key in ("request_id", "record_id", "temporary_id")
            ):
                return Response(status_code=302, headers={"Location": "/signature-management"})
            return await asyncio.to_thread(self._static_file_response, request, portal_index_file(), html=True)

        @app.get("/assets/{asset_path:path}")
        async def assets(asset_path: str, request: Request):
            relative = Path(*str(asset_path or "").split("/"))
            if relative.parts in {("workspace-v2", "index.html"), ("workspace-v2", "entry.json")}:
                return await self._read_frontend_entry(self._static_file_response, request, portal_asset_file(relative))
            return await asyncio.to_thread(self._static_file_response, request, portal_asset_file(relative))

        @app.get("/favicon.ico", include_in_schema=False)
        async def favicon(request: Request):
            return await asyncio.to_thread(self._static_file_response,
                request,
                portal_asset_file(Path("clipflow-favicon.svg")),
            )

        @app.get("/api/auth/login")
        async def auth_login(request: Request):
            next_path = str(request.query_params.get("next") or "/")
            redirect_uri = f"{self._request_base_url(request)}/api/auth/feishu/callback"
            try:
                login_url = PortalRuntime.auth_manager.start_login(
                    redirect_uri=redirect_uri,
                    next_path=next_path,
                )
            except PortalError as exc:
                return self._html_message(500, "飞书登录未启用", PortalAuthManager.public_login_error(exc))
            return Response(
                status_code=302,
                headers={"Location": login_url},
            )

        @app.get("/api/auth/feishu/callback")
        async def auth_callback(request: Request):
            return self._complete_oauth_callback_response(request)

        @app.get("/api/auth/logout")
        async def auth_logout_get(request: Request):
            PortalRuntime.auth_manager.clear_session(
                str(request.cookies.get(AUTH_COOKIE_NAME) or "")
            )
            self._clear_read_cache(("auth_status",))
            return Response(
                status_code=302,
                headers={
                    "Location": "/",
                    "Set-Cookie": PortalRuntime.auth_manager.clear_cookie_header(),
                },
            )

        @app.post("/api/auth/logout")
        async def auth_logout_post(request: Request):
            PortalRuntime.auth_manager.clear_session(
                str(request.cookies.get(AUTH_COOKIE_NAME) or "")
            )
            self._clear_read_cache(("auth_status",))
            return JSONResponse(
                {"ok": True, "data": {}},
                headers={"Set-Cookie": PortalRuntime.auth_manager.clear_cookie_header()},
            )

        @app.get("/api/health")
        async def health(request: Request) -> dict:
            if request.query_params.get("probe") == "1":
                # Connectivity probes never wait for SQLite, Feishu, or runtime snapshots.
                return JSONResponse(
                    {
                        "ok": True,
                        "service": "clipflow_backend",
                        "instance_id": BACKEND_INSTANCE_ID,
                        "runtime_root_hash": BACKEND_RUNTIME_ROOT_HASH,
                        "build_version": BACKEND_BUILD_VERSION,
                    },
                    headers={"Cache-Control": "no-store"},
                )
            if not self._is_local_client(request):
                session = self._current_session(request)
                if session is None:
                    return self._auth_required_response()
                if not PortalRuntime.auth_manager.is_admin(session):
                    return JSONResponse({"ok": False, "error": "只有管理员可以查看详细后端状态。"}, status_code=403)
            cached = self._read_cache_get(("health",), ttl=1.5, stale_ttl=5.0)
            if cached is not None:
                request.state.cache_hit = True
                return cached
            request.state.cache_miss = True
            payload = {
                "ok": True,
                "service": "clipflow_backend",
                "instance_id": BACKEND_INSTANCE_ID,
                "pid": os.getpid(),
                "started_at": BACKEND_STARTED_AT,
                "runtime_root_hash": BACKEND_RUNTIME_ROOT_HASH,
                "build_version": BACKEND_BUILD_VERSION,
                "data": {
                    "service": "clipflow_backend",
                    "instance_id": BACKEND_INSTANCE_ID,
                    "pid": os.getpid(),
                    "started_at": BACKEND_STARTED_AT,
                    "runtime_root_hash": BACKEND_RUNTIME_ROOT_HASH,
                    "build_version": BACKEND_BUILD_VERSION,
                    "backend": "fastapi",
                    "mock_external": _mock_external_enabled(),
                    "external_guard": _external_guard_status(),
                    "url": self.get_url(),
                    "frontend": {
                        "vue_ready": portal_frontend_dist_ready(),
                        "vue_enabled": portal_frontend_dist_enabled(),
                    },
                    "time": time.time(),
                    "runtime": await asyncio.to_thread(PortalRuntime.state_store.get_backend_runtime, "backend") or {},
                },
            }
            self._read_cache_put(("health",), payload, ttl=1.5, stale_ttl=5.0)
            return payload

        @app.get("/api/backend/stats")
        def stats(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            if not PortalRuntime.auth_manager.is_admin(session):
                return JSONResponse(
                    {"ok": False, "error": "只有管理员可以查看后端状态。"},
                    status_code=403,
                )
            with PortalRuntime.state_store.keep_wal_open():
                return read_backend_stats()

        def read_backend_stats():
            service = PortalRuntime.service
            last_loaded_at = ""
            last_loaded_ts = 0.0
            warnings: list[str] = []
            capacity_warnings: list[str] = []
            recent_failed_jobs: list[dict] = []
            job_count = 0
            job_phase_counts: dict[str, int] = {}
            failed_retryable_count = 0
            failed_non_retryable_count = 0
            qt_bridge = PortalRuntime.state_store.get_backend_runtime("qt_bridge") or {}
            qt_bridge_payload = dict(qt_bridge) if isinstance(qt_bridge, dict) else {}
            qt_bridge_heartbeat_at = float(qt_bridge_payload.get("heartbeat_at") or 0)
            qt_bridge_age_seconds = (
                max(0.0, time.time() - qt_bridge_heartbeat_at)
                if qt_bridge_heartbeat_at
                else 0.0
            )
            job_cleanup = PortalRuntime.state_store.get_backend_runtime("job_cleanup") or {}
            preflight = PortalRuntime.state_store.get_backend_runtime("preflight") or {}
            token_status = PortalRuntime.state_store.get_backend_runtime("token_status") or {}
            sqlite_maintenance = (
                PortalRuntime.state_store.get_backend_runtime("sqlite_maintenance")
                or {}
            )
            sqlite_stats: dict = {}
            source_snapshot_stats: dict = {}
            event_snapshot_stats: dict = {}
            repair_snapshot_stats: dict = {}
            source_type_stats: dict = {}
            schema_status: dict = {}
            runtime_health: dict = {}
            upload_attachment_stats: dict = {}
            signature_crypto_stats: dict = {}
            slow_jobs: list[dict] = []
            try:
                runtime_health = PortalRuntime.state_store.runtime_health_report()
                sqlite_stats = runtime_health["database"]
                source_snapshot_stats = runtime_health["source_snapshot"]
                repair_snapshot_stats = runtime_health["repair_snapshot"]
                schema_status = runtime_health["schema"]
            except Exception:
                # Preserve independent diagnostics if any one source is unavailable.
                runtime_health = {}
                with suppress(Exception):
                    sqlite_stats = PortalRuntime.state_store.get_database_stats()
                with suppress(Exception):
                    source_snapshot_stats = PortalRuntime.state_store.source_snapshot_stats()
                with suppress(Exception):
                    repair_snapshot_stats = PortalRuntime.state_store.repair_snapshot_stats()
                with suppress(Exception):
                    schema_status = PortalRuntime.state_store.schema_health()
            with suppress(Exception):
                event_snapshot_stats = PortalRuntime.state_store.event_month_snapshot_stats()
            with suppress(Exception):
                source_type_stats = PortalRuntime.state_store.source_snapshot_work_type_stats()
            with suppress(Exception):
                upload_attachment_stats = PortalRuntime.state_store.notice_upload_attachment_stats()
                upload_attachment_stats["max_pending_bytes"] = MAX_NOTICE_ATTACHMENT_PENDING_BYTES
            with suppress(Exception):
                signature_crypto_stats = service.signature_crypto_status()
            with suppress(Exception):
                last_loaded_at = str(getattr(service, "_last_loaded_at", "") or "")
                last_loaded_ts = float(getattr(service, "_last_loaded_ts", 0.0) or 0.0)
                warnings = list(getattr(service, "_load_warnings", []) or [])[-10:]
                with service._jobs_lock:
                    all_jobs = [
                        dict(job)
                        for job in service._jobs.values()
                        if isinstance(job, dict)
                    ]
                    failed_jobs = [
                        dict(job)
                        for job in all_jobs
                        if str(job.get("phase") or "") == "failed"
                    ]
                job_count = len(all_jobs)
                for job in all_jobs:
                    phase = str(job.get("phase") or "unknown").strip() or "unknown"
                    job_phase_counts[phase] = job_phase_counts.get(phase, 0) + 1
                failed_jobs.sort(
                    key=lambda item: str(item.get("updated_at") or item.get("created_at") or ""),
                    reverse=True,
                )
                failed_retryable_count = sum(
                    1 for item in failed_jobs if bool(item.get("error_retryable"))
                )
                failed_non_retryable_count = max(
                    0, len(failed_jobs) - failed_retryable_count
                )
                recent_failed_jobs = [
                    {
                        "job_id": str(item.get("job_id") or ""),
                        "updated_at": str(item.get("updated_at") or ""),
                        "work_type": str((item.get("request") or {}).get("work_type") or ""),
                        "action": str((item.get("request") or {}).get("action") or ""),
                        "error": str(item.get("error") or item.get("upload_message") or ""),
                        "error_category": str(item.get("error_category") or ""),
                        "error_retryable": bool(item.get("error_retryable")),
                        "can_retry": bool(item.get("error_retryable")),
                        "can_clear": True,
                    }
                    for item in failed_jobs[:10]
                ]
                slow_jobs = self._slow_jobs_snapshot(all_jobs)
            table_counts = (
                sqlite_stats.get("table_counts")
                if isinstance(sqlite_stats, dict)
                else {}
            ) or {}
            try:
                wal_bytes = int((sqlite_stats or {}).get("wal_bytes") or 0)
                if wal_bytes > 32 * 1024 * 1024:
                    capacity_warnings.append("SQLite WAL 较大，后台维护会在空闲时整理。")
            except Exception:
                pass
            for table_name, threshold, label in (
                ("event_outbox", 1000, "Qt 事件队列历史较多"),
                ("runtime_task_queue", 500, "运行任务队列历史较多"),
                ("append_events", 5000, "剪贴板/事件日志较多"),
            ):
                try:
                    if int(table_counts.get(table_name) or 0) > threshold:
                        capacity_warnings.append(f"{label}，后台清理会逐步回收。")
                except Exception:
                    continue
            return {
                "ok": True,
                "data": {
                    **_queue_stats(),
                    "mock_external": _mock_external_enabled(),
                    "external_guard": _external_guard_status(),
                    "frontend": {
                        "vue_ready": portal_frontend_dist_ready(),
                        "vue_enabled": portal_frontend_dist_enabled(),
                    },
                    "last_loaded_at": last_loaded_at,
                    "last_loaded_ts": last_loaded_ts,
                    "warnings": warnings,
                    "capacity_warnings": capacity_warnings,
                    "job_count": job_count,
                    "job_phase_counts": job_phase_counts,
                    "failed_retryable_count": failed_retryable_count,
                    "failed_non_retryable_count": failed_non_retryable_count,
                    "qt_bridge": {
                        **qt_bridge_payload,
                        "connected": bool(
                            qt_bridge_heartbeat_at and qt_bridge_age_seconds <= 20.0
                        ),
                        "age_seconds": round(qt_bridge_age_seconds, 1),
                    },
                    "job_cleanup": job_cleanup if isinstance(job_cleanup, dict) else {},
                    "preflight": preflight if isinstance(preflight, dict) else {},
                    "token_status": token_status if isinstance(token_status, dict) else {},
                    "sqlite_maintenance": sqlite_maintenance
                    if isinstance(sqlite_maintenance, dict)
                    else {},
                    "sqlite": sqlite_stats if isinstance(sqlite_stats, dict) else {},
                    "schema": schema_status if isinstance(schema_status, dict) else {},
                    "runtime_health": runtime_health if isinstance(runtime_health, dict) else {},
                    "source_snapshot": source_snapshot_stats if isinstance(source_snapshot_stats, dict) else {},
                    "event_snapshot": event_snapshot_stats if isinstance(event_snapshot_stats, dict) else {},
                    "repair_snapshot": repair_snapshot_stats if isinstance(repair_snapshot_stats, dict) else {},
                    "source_type_summary": source_type_stats if isinstance(source_type_stats, dict) else {},
                    "upload_attachments": upload_attachment_stats if isinstance(upload_attachment_stats, dict) else {},
                    "signature_crypto": signature_crypto_stats if isinstance(signature_crypto_stats, dict) else {},
                    "job_batch": self._job_batch_snapshot(),
                    "read_cache": self._read_cache_stats(),
                    "static_cache": self._static_cache_stats(),
                    "singleflight": {
                        "payload_cache_inflight": len(PortalRuntime.payload_cache_inflight),
                        "payload_cache_entries": len(PortalRuntime.payload_cache),
                    },
                    "sse_connections": self._sse_stats(),
                    "recent_failed_jobs": recent_failed_jobs,
                    "slow_jobs": slow_jobs,
                    "time": time.time(),
                },
            }

        @app.get("/api/backend/queues")
        def backend_queues(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            with PortalRuntime.state_store.keep_wal_open():
                return read_backend_queues()

        def read_backend_queues():
            service = PortalRuntime.service
            job_phase_counts: dict[str, int] = {}
            with suppress(Exception):
                with service._jobs_lock:
                    for job in service._jobs.values():
                        if not isinstance(job, dict):
                            continue
                        phase = str(job.get("phase") or "unknown").strip() or "unknown"
                        job_phase_counts[phase] = job_phase_counts.get(phase, 0) + 1
            return {
                "ok": True,
                "data": {
                    **_queue_stats(),
                    "job_phase_counts": job_phase_counts,
                    "schema": PortalRuntime.state_store.schema_health(),
                    "source_snapshot": PortalRuntime.state_store.source_snapshot_stats(),
                    "event_snapshot": PortalRuntime.state_store.event_month_snapshot_stats(),
                    "repair_snapshot": PortalRuntime.state_store.repair_snapshot_stats(),
                    "qt_active_items": PortalRuntime.state_store.qt_active_items_stats(),
                    "time": time.time(),
                },
            }

        @app.get("/api/backend/perf")
        def backend_perf(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            with PortalRuntime.state_store.keep_wal_open():
                return read_backend_perf()

        def read_backend_perf():
            qt_bridge = PortalRuntime.state_store.get_backend_runtime("qt_bridge") or {}
            qt_bridge_payload = dict(qt_bridge) if isinstance(qt_bridge, dict) else {}
            return {
                "ok": True,
                "data": {
                    "queues": _queue_stats(),
                    "sqlite": PortalRuntime.state_store.get_database_stats(),
                    "qt_active_items": PortalRuntime.state_store.qt_active_items_stats(),
                    "qt_bridge": qt_bridge_payload,
                    "endpoint_metrics": self._perf_snapshot(),
                    "job_batch": self._job_batch_snapshot(),
                    "read_cache": self._read_cache_stats(),
                    "static_cache": self._static_cache_stats(),
                    "sse_connections": self._sse_stats(),
                    "singleflight": {
                        "payload_cache_inflight": len(PortalRuntime.payload_cache_inflight),
                        "payload_cache_entries": len(PortalRuntime.payload_cache),
                    },
                    "slow_thresholds": {
                        "qt_ui_mutation_ms": 120,
                        "qt_event_ms": 500,
                        "sqlite_write_ms": 100,
                        "remote_http_ms": 3000,
                    },
                    "time": time.time(),
                },
            }

        @app.get("/api/backend/consistency")
        async def backend_consistency(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            scope = str(request.query_params.get("scope") or "ALL").strip() or "ALL"
            try:
                data = await asyncio.to_thread(
                    self._backend_consistency_snapshot,
                    scope,
                )
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.get("/api/backend/notice-diagnostic")
        async def backend_notice_diagnostic(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            query = str(request.query_params.get("query") or "").strip()
            scope = str(request.query_params.get("scope") or "ALL").strip() or "ALL"
            try:
                data = await asyncio.to_thread(
                    self._backend_notice_diagnostic,
                    query,
                    scope,
                )
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.get("/api/backend/operation-audits")
        async def backend_operation_audits(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                try:
                    limit = int(request.query_params.get("limit") or 100)
                except ValueError:
                    limit = 100
                try:
                    before = float(request.query_params.get("before") or 0)
                except ValueError:
                    before = 0.0
                statuses = tuple(
                    item.strip().lower()
                    for item in str(
                        request.query_params.get("status") or ""
                    ).split(",")
                    if item.strip()
                )
                items = await asyncio.to_thread(
                    PortalRuntime.state_store.list_business_operation_audits,
                    domain=str(request.query_params.get("domain") or ""),
                    statuses=statuses,
                    scope=str(request.query_params.get("scope") or ""),
                    operation_id=str(
                        request.query_params.get("operation_id") or ""
                    ),
                    before=before,
                    limit=limit,
                )
                return {
                    "ok": True,
                    "data": {
                        "items": items,
                        "returned": len(items),
                        "next_before": (
                            float(items[-1].get("updated_at") or 0)
                            if items
                            else 0
                        ),
                    },
                }
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.post("/api/backend/notice-projection-repair")
        async def backend_notice_projection_repair(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            scope = str(request.query_params.get("scope") or "ALL").strip() or "ALL"
            try:
                data = await asyncio.to_thread(
                    self._backend_repair_notice_projection,
                    scope,
                )
                PortalRuntime.state_store.put_backend_runtime(
                    "notice_projection_repair",
                    data,
                )
                self._clear_read_cache()
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.post("/api/backend/preflight")
        async def backend_preflight(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                report = await asyncio.to_thread(
                    _build_backend_preflight_report, PortalRuntime.service
                )
                PortalRuntime.state_store.put_backend_runtime("preflight", report)
                return {"ok": True, "data": report}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.post("/api/backend/sqlite/checkpoint")
        async def sqlite_checkpoint(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                data = await asyncio.to_thread(
                    PortalRuntime.state_store.checkpoint_database, truncate=True
                )
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.post("/api/backend/jobs/cleanup")
        async def backend_jobs_cleanup(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                result = await asyncio.to_thread(self._collect_backend_cleanup_payload)
                PortalRuntime.state_store.put_backend_runtime("job_cleanup", result)
                return {"ok": True, "data": result}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.post("/api/backend/mock-pressure")
        async def backend_mock_pressure(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            payload = (
                await self._read_model_request(request, MockPressureRequest)
            ).to_payload()
            count = max(1, min(int(payload.get("count") or 10), 60))
            concurrency = max(1, min(int(payload.get("concurrency") or 5), 10))
            raw_scopes = payload.get("scopes")
            scopes: list[str] = []
            if isinstance(raw_scopes, list):
                scopes = [str(item or "").strip().upper() for item in raw_scopes if str(item or "").strip()]
            elif isinstance(raw_scopes, str):
                scopes = [item.strip().upper() for item in raw_scopes.split(",") if item.strip()]
            per_scope = max(0, min(int(payload.get("per_scope") or 0), 10))
            scenario = str(payload.get("scenario") or "accepted").strip()
            if scenario not in {"accepted", "failed-network", "failed-remote-missing", "mixed"}:
                scenario = "accepted"
            include_site_photos = bool(payload.get("include_site_photos"))
            site_photo_count = max(1, min(int(payload.get("site_photo_count") or 1), 3))
            site_photo_kb = max(1, min(int(payload.get("site_photo_kb") or 32), 512))
            max_submit_average_ms = max(
                1.0,
                min(float(payload.get("max_submit_average_ms") or 300.0), 10000.0),
            )
            max_total_seconds = max(
                1.0,
                min(float(payload.get("max_total_seconds") or 20.0), 600.0),
            )
            max_failed = max(0, min(int(payload.get("max_failed") or 0), 60))
            tool_path = Path(__file__).resolve().parents[1] / "tools" / "mock_lan_portal_pressure.py"
            args = [
                sys.executable,
                os.fspath(tool_path),
                "--count",
                str(count),
                "--concurrency",
                str(concurrency),
                "--scenario",
                scenario,
            ]
            if include_site_photos:
                args.extend(
                    [
                        "--with-site-photos",
                        "--site-photo-count",
                        str(site_photo_count),
                        "--site-photo-kb",
                        str(site_photo_kb),
                    ]
                )
            if scopes and per_scope > 0:
                args.extend(["--scopes", ",".join(scopes), "--per-scope", str(per_scope)])
            run_kwargs = {}
            if os.name == "nt":
                startupinfo = subprocess.STARTUPINFO()
                startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
                startupinfo.wShowWindow = 0  # SW_HIDE
                run_kwargs["startupinfo"] = startupinfo
                run_kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
            try:
                with tempfile.TemporaryDirectory(prefix="clipflow_mock_pressure_") as tmp_dir:
                    stdout_path = Path(tmp_dir) / "stdout.txt"
                    stderr_path = Path(tmp_dir) / "stderr.txt"

                    def _run_mock_pressure_subprocess() -> subprocess.CompletedProcess:
                        with stdout_path.open("w", encoding="utf-8", errors="ignore") as stdout_file, stderr_path.open(
                            "w",
                            encoding="utf-8",
                            errors="ignore",
                        ) as stderr_file:
                            completed_process = subprocess.run(
                                args,
                                cwd=os.fspath(Path(__file__).resolve().parents[1]),
                                stdout=stdout_file,
                                stderr=stderr_file,
                                text=True,
                                timeout=60,
                                check=False,
                                **run_kwargs,
                            )
                        completed_process.stdout = stdout_path.read_text(encoding="utf-8", errors="ignore")
                        completed_process.stderr = stderr_path.read_text(encoding="utf-8", errors="ignore")
                        return completed_process

                    completed = await asyncio.to_thread(_run_mock_pressure_subprocess)
            except subprocess.TimeoutExpired:
                return JSONResponse(
                    {"ok": False, "error": "mock 压测超过 60 秒，已中止。"},
                    status_code=504,
                )
            if completed.returncode != 0:
                return JSONResponse(
                    {
                        "ok": False,
                        "error": completed.stderr.strip() or completed.stdout.strip() or "mock 压测失败。",
                    },
                    status_code=500,
                )
            try:
                data = json.loads(completed.stdout or "{}")
            except Exception:
                data = {"raw_output": completed.stdout}
            if isinstance(data, dict) and isinstance(data.get("runs"), list):
                runs = [item for item in data.get("runs") or [] if isinstance(item, dict)]
                if runs:
                    summary = dict(data)
                    flattened = dict(runs[0])
                    flattened["summary"] = summary
                    flattened["ok"] = bool(summary.get("ok", flattened.get("ok", True)))
                    data = flattened
            if isinstance(data, dict):
                data["assessment"] = self._assess_mock_pressure_result(
                    data,
                    max_submit_average_ms=max_submit_average_ms,
                    max_total_seconds=max_total_seconds,
                    max_failed=max_failed,
                )
            return {"ok": True, "data": data}

        @app.get("/api/auth/status")
        async def auth_status(request: Request):
            from lan_bitable_template_portal.risk_inspection_routes import add_status_access

            next_path = str(
                request.query_params.get("next") or self._request_target(request)
            )
            redirect_uri = f"{self._request_base_url(request)}/api/auth/feishu/callback"
            public_ingress = request.scope.get('state', {}).get('clipflow_public_ingress', False)

            def read_status():
                session = self._current_session(request)
                auth = PortalRuntime.auth_manager
                data = auth.public_status(session, next_path=next_path, redirect_uri=redirect_uri)
                data['backend_diagnostics_available'] = not public_ingress and auth.is_admin(session)
                if session and data.get('user'):
                    add_status_access(PortalRuntime, session, data['user'])
                    from lan_bitable_template_portal.panorama_todos import automatic, eligible, signing_key
                    user = data['user']
                    if ((signing_key() or automatic(self)) and user.get('role') != 'guest'
                            and eligible(session, auth.directory_person(user['open_id']) or {}, user)):
                        user['panorama_todos_enabled'] = True
                return session, data

            session, data = await self._read_frontend_entry(read_status)
            response = self._json_response(request, session, {"ok": True, "data": data})
            response.headers["Cache-Control"] = "no-store"
            return response

        @app.get("/api/jobs/recent")
        async def recent_jobs(
            request: Request,
            phase: str = "",
            limit: int = 50,
            retryable: str = "",
        ):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            if not PortalRuntime.auth_manager.is_admin(session):
                return JSONResponse(
                    {"ok": False, "error": "只有管理员可以查看最近任务。"},
                    status_code=403,
                )
            jobs = []
            service = PortalRuntime.service
            lock = getattr(service, "_jobs_lock", threading.RLock())
            phase_filter = str(phase or "").strip()
            retryable_filter = str(retryable or "").strip().lower()
            limit = max(1, min(int(limit or 50), 200))
            with lock:
                for job in getattr(service, "_jobs", {}).values():
                    if isinstance(job, dict):
                        item = dict(job)
                        if phase_filter and str(item.get("phase") or "") != phase_filter:
                            continue
                        if retryable_filter in {"1", "true", "yes"} and not bool(
                            item.get("error_retryable")
                        ):
                            continue
                        if retryable_filter in {"0", "false", "no"} and bool(
                            item.get("error_retryable")
                        ):
                            continue
                        request_payload = item.get("request") if isinstance(item.get("request"), dict) else {}
                        prepared = item.get("prepared") if isinstance(item.get("prepared"), dict) else {}
                        jobs.append(
                            {
                                "job_id": str(item.get("job_id") or ""),
                                "phase": str(item.get("phase") or ""),
                                "created_at": str(item.get("created_at") or ""),
                                "updated_at": str(item.get("updated_at") or ""),
                                "work_type": str(
                                    prepared.get("work_type")
                                    or request_payload.get("work_type")
                                    or ""
                                ),
                                "action": str(
                                    prepared.get("action")
                                    or request_payload.get("action")
                                    or ""
                                ),
                                "record_id": str(item.get("record_id") or ""),
                                "active_item_id": str(item.get("active_item_id") or ""),
                                "message_sent": bool(item.get("message_sent")),
                                "error": str(item.get("error") or item.get("upload_message") or ""),
                                "error_category": str(item.get("error_category") or ""),
                                "error_retryable": bool(item.get("error_retryable")),
                                "qt_queue_position": int(item.get("qt_queue_position") or 0),
                                "upload_queue_position": int(item.get("upload_queue_position") or 0),
                                "can_retry": str(item.get("phase") or "") == "failed"
                                and bool(item.get("error_retryable")),
                                "can_clear": str(item.get("phase") or "") == "failed",
                                "can_mark_stuck_failed": str(item.get("phase") or "")
                                not in {"success", "failed", ""},
                            }
                        )
            jobs.sort(key=lambda item: str(item.get("updated_at") or ""), reverse=True)
            return {"ok": True, "data": {"items": jobs[:limit]}}

        @app.post("/api/jobs/{job_id}/clear")
        async def clear_job(job_id: str, request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            normalized_job_id = str(job_id or "").strip()
            job = PortalRuntime.service.get_job(normalized_job_id)
            if not job:
                return JSONResponse(
                    {"ok": False, "error": "任务不存在或已清理。"},
                    status_code=404,
                )
            if str(job.get("phase") or "") != "failed":
                return JSONResponse(
                    {"ok": False, "error": "只能清理失败任务。"},
                    status_code=400,
                )
            PortalRuntime.service.delete_action_job(normalized_job_id)
            return {"ok": True, "data": {"job_id": normalized_job_id, "cleared": True}}

        @app.post("/api/jobs/{job_id}/retry")
        async def retry_job(job_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            normalized_job_id = str(job_id or "").strip()
            try:
                if not PortalRuntime.auth_manager.is_admin(session) and not self._can_retry_notice_job(
                    PortalRuntime.service.get_job(normalized_job_id) or {}, session
                ):
                    return JSONResponse({"ok": False, "error": "仅可重试本人提交且当前仍有楼栋、通告办理权限的原任务。"}, status_code=403)
                job = PortalRuntime.service.retry_action_job(normalized_job_id)
                PortalRuntime.clear_payload_cache()
                self._clear_read_cache()
                PortalRuntime.enqueue_initial_message_or_upload_job(normalized_job_id)
                return {
                    "ok": True,
                    "data": {
                        "job_id": normalized_job_id,
                        "phase": job.get("phase") or "accepted",
                        "retry_count": int(job.get("retry_count") or 0),
                    },
                }
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/jobs/{job_id}/mark-stuck-failed")
        async def mark_stuck_job_failed(job_id: str, request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            payload = await self._read_model_request(request, JobMarkStuckFailedRequest)
            normalized_job_id = str(job_id or "").strip()
            job = PortalRuntime.service.get_job(normalized_job_id)
            if not job:
                return JSONResponse(
                    {"ok": False, "error": "任务不存在或已清理。"},
                    status_code=404,
                )
            phase = str(job.get("phase") or "").strip()
            if phase in {"success", "failed"}:
                return JSONResponse(
                    {"ok": False, "error": "只能标记未完成任务。"},
                    status_code=400,
                )
            reason = str(payload.reason or "").strip() or "管理员手动标记卡住任务，请核对后重试。"
            PortalRuntime.service.mark_job(
                normalized_job_id,
                phase="failed",
                error=reason,
                error_category="admin_stuck_reset",
                error_retryable=True,
            )
            for queue_name in ("message", "qt_action", "upload_wait"):
                try:
                    PortalRuntime.state_store.mark_runtime_queue_item(
                        queue_name,
                        normalized_job_id,
                        "failed",
                        error=reason,
                    )
                except Exception:
                    pass
            PortalRuntime.clear_payload_cache()
            self._clear_read_cache()
            return {
                "ok": True,
                "data": {
                    "job_id": normalized_job_id,
                    "phase": "failed",
                    "error": reason,
                    "error_category": "admin_stuck_reset",
                    "error_retryable": True,
                },
            }

        @app.get("/api/jobs/stream")
        async def jobs_stream(request: Request):
            return StreamingResponse(
                self._job_stream(request),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-store"},
            )

        @app.get("/api/jobs/batch")
        async def get_jobs_batch(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            raw_ids = str(request.query_params.get("ids") or "")
            job_ids: list[str] = []
            seen: set[str] = set()
            for raw_id in raw_ids.split(","):
                job_id = str(raw_id or "").strip()
                if not job_id or job_id in seen:
                    continue
                seen.add(job_id)
                job_ids.append(job_id)
                if len(job_ids) >= 100:
                    break
            items: list[dict] = []
            missing: list[str] = []
            denied: list[str] = []
            for job_id in job_ids:
                job = PortalRuntime.service.get_job(job_id)
                if not job:
                    missing.append(job_id)
                    continue
                if not self._job_visible_to_session(job, session):
                    denied.append(job_id)
                    continue
                payload = dict(job)
                from lan_bitable_template_portal.event_priority import public_job
                payload = public_job(payload, PortalRuntime.auth_manager, session)
                self._describe_notice_retry(payload, session)
                payload["job_id"] = str(payload.get("job_id") or job_id)
                items.append(payload)
            self._record_job_batch_stats(
                requested=len(job_ids),
                returned=len(items),
                missing=len(missing),
                denied=len(denied),
            )
            return {
                "ok": True,
                "data": {
                    "items": items,
                    "missing": missing,
                    "denied": denied,
                    "count": len(items),
                },
            }

        @app.get("/api/jobs/{job_id}")
        async def get_job(job_id: str, request: Request, response: Response):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            job_id = str(job_id or "").strip()
            job = PortalRuntime.service.get_job(job_id)
            if not job:
                return JSONResponse(
                    {"ok": False, "error": "任务状态已丢失，请核对多维后重试。"},
                    status_code=404,
                )
            if not self._job_visible_to_session(job, session):
                return JSONResponse(
                    {"ok": False, "error": "无权查看该任务。"},
                    status_code=403,
                )
            waited = False
            if (request.query_params.get('wait') == 'notice-receipt'
                    and (job.get('request') or {}).get('action') in {'start', 'update', 'end'}):
                from lan_bitable_template_portal.notice_actions import wait_notice_receipt
                waited = await wait_notice_receipt(PortalRuntime.service, job_id)
                # Re-read authorization and the current snapshot after the wait.
                session = self._current_session(request)
                if session is None:
                    return self._auth_required_response()
                job = PortalRuntime.service.get_job(job_id)
                if not job:
                    return JSONResponse({"ok": False, "error": "任务状态已丢失，请核对多维后重试。"}, status_code=404)
                if not self._job_visible_to_session(job, session):
                    return JSONResponse({"ok": False, "error": "无权查看该任务。"}, status_code=403)
            job = dict(job)
            from lan_bitable_template_portal.event_priority import public_job
            job = public_job(job, PortalRuntime.auth_manager, session)
            self._describe_notice_retry(job, session)
            job["job_id"] = str(job.get("job_id") or job_id)
            if waited:
                job['notice_receipt_waited'] = True
            if request.query_params.get('wait') == 'notice-receipt':
                response.headers['Cache-Control'] = 'private, no-store'
            return {"ok": True, "data": job}

        @app.get("/api/bootstrap")
        async def bootstrap(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._ensure_source_snapshot_background()
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                ongoing = await asyncio.to_thread(self._get_ongoing, scope)
                self._reconcile_orphan_started_items(scope, ongoing)
                open_id = str((session.get("user") or {}).get("open_id") or "")
                professional_scope = profession_query(PortalRuntime.auth_manager, session)
                data = await asyncio.to_thread(
                    self._cached_service_payload,
                    (
                        "bootstrap",
                        open_id,
                        professional_scope.get('professions'),
                        scope,
                        PortalRuntime._ongoing_items_marker(ongoing),
                    ),
                    lambda: PortalRuntime.service.get_bootstrap(
                        scope=scope, ongoing_items=ongoing, **professional_scope
                    ),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/scope-overview")
        async def scope_overview(request: Request):
            session = await asyncio.to_thread(self._current_session, request)
            if session is None:
                return self._auth_required_response()
            try:
                requested_scope = request.query_params.get("scope")
                if requested_scope:
                    try:
                        scope = self._authorized_scope_or_error(session, requested_scope)
                    except PortalError as exc:
                        return self._portal_error_response(exc, default_status=403)
                else:
                    scope = "ALL"
                allowed_options = PortalRuntime.auth_manager.filter_scope_options(
                    SCOPE_OPTIONS, session
                )
                if scope != "ALL":
                    selected = {*"ABCDE", "CAMPUS"} if scope == "CAMPUS" else {scope}
                    allowed_options = [option for option in allowed_options if option.get("value") in selected]
                allowed_scopes = [
                    str(option.get("value") or "")
                    for option in allowed_options
                    if str(option.get("value") or "").strip()
                ]
                # Overview uses identifiers, counts and titles only. Keep attachment
                # loading in the detail and submission paths.
                open_id = str((session.get("user") or {}).get("open_id") or "")
                professional_scope = profession_query(PortalRuntime.auth_manager, session)

                def load_overview():
                    self._ensure_source_snapshot_background()
                    with _workbench_connections():
                        ongoing = self._get_ongoing(scope, include_images=False)
                        self._reconcile_orphan_started_items(scope, ongoing)
                        return self._cached_service_payload(
                            ("scope-overview", open_id, professional_scope.get('professions'),
                             tuple(sorted(allowed_scopes)), PortalRuntime._ongoing_items_marker(ongoing)),
                            lambda: PortalRuntime.service.get_scope_overview(
                                ongoing_items=ongoing, scopes=allowed_scopes, include_prepared=False,
                                **professional_scope,
                            ),
                        )

                data = await asyncio.to_thread(load_overview)
                data = {**data, "scope_options": allowed_options}
                data = PortalRuntime.auth_manager.filter_scope_overview(data, session)
                from lan_bitable_template_portal.module_access import allowed_modules, filter_overview
                data = filter_overview(data, allowed_modules(PortalRuntime.auth_manager, session))
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.get("/api/daily-tasks")
        async def daily_tasks(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_daily_task_checklist,
                    scope=scope,
                    date=str(request.query_params.get("date") or "").strip(),
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/daily-tasks/send")
        async def daily_tasks_send(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, DailyTaskSendRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.send_daily_work_report_to_people,
                    scope=scope,
                    date=str(payload.get("date") or "").strip(),
                    recipient_open_ids=list(
                        payload.get("recipient_open_ids") or []
                    ),
                    operation_id=str(payload.get("operation_id") or "").strip(),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/daily-tasks/morning-meeting/preview")
        async def morning_meeting_preview(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._authorized_scope_or_error(session, "H")
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_morning_meeting_preview,
                    date=str(request.query_params.get("date") or "").strip(),
                    temperature_only=request.query_params.get("temperature_only") == "1",
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/daily-tasks/morning-meeting/generate")
        async def morning_meeting_generate(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._authorized_scope_or_error(session, "H")
                payload = (
                    await self._read_model_request(
                        request,
                        MorningMeetingGenerateRequest,
                    )
                ).to_payload()
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                generated = await asyncio.to_thread(
                    PortalRuntime.service.generate_morning_meeting,
                    date=str(payload.get("date") or "").strip(),
                    weather_condition=str(
                        payload.get("weather_condition") or ""
                    ).strip(),
                    dry_bulb_temperature=payload.get("dry_bulb_temperature"),
                    wet_bulb_temperature=payload.get("wet_bulb_temperature"),
                    operation_id=str(payload.get("operation_id") or "").strip(),
                    actor_name=str(user.get("name") or "").strip(),
                )
                date_key = str(generated.get("date") or "")
                return self._json_ok(
                    request,
                    session,
                    {
                        "date": date_key,
                        "generated_at": str(generated.get("generated_at") or ""),
                        "model": generated.get("model") or {},
                        "download_url": (
                            "/api/daily-tasks/morning-meeting/download?date="
                            + quote(date_key, safe="")
                        ),
                        "print_url": (
                            "/daily-tasks/morning-meeting/print?date="
                            + quote(date_key, safe="")
                        ),
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/daily-tasks/morning-meeting/download")
        async def morning_meeting_download(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._authorized_scope_or_error(session, "H")
                generated = await asyncio.to_thread(
                    PortalRuntime.service.get_generated_morning_meeting,
                    date=str(request.query_params.get("date") or "").strip(),
                )
                file_name = str(generated.get("file_name") or "晨会表格.xlsx")
                return FileResponse(
                    path=str(generated.get("file_path") or ""),
                    media_type=(
                        "application/vnd.openxmlformats-officedocument."
                        "spreadsheetml.sheet"
                    ),
                    headers={
                        "Content-Disposition": (
                            "attachment; filename*=UTF-8''"
                            + quote(file_name, safe="")
                        )
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.get("/api/daily-tasks/morning-meeting/print-model")
        async def morning_meeting_print_model(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._authorized_scope_or_error(session, "H")
                generated = await asyncio.to_thread(
                    PortalRuntime.service.get_generated_morning_meeting,
                    date=str(request.query_params.get("date") or "").strip(),
                )
                return self._json_ok(
                    request,
                    session,
                    {
                        **dict(generated.get("model") or {}),
                        "generated_at": str(generated.get("generated_at") or ""),
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.get("/api/records")
        @app.get("/api/workbench")
        async def workbench(request: Request):
            session = await asyncio.to_thread(self._current_session, request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                note_lookup = request.query_params.get('note_target') == '1'
                month = str(request.query_params.get("month") or "")
                specialty = str(request.query_params.get("specialty") or "")
                search = str(request.query_params.get("search") or "")
                work_type = str(request.query_params.get("work_type") or "").strip()
                records_page = str(
                    request.query_params.get("records_page")
                    or request.query_params.get("pending_page")
                    or request.query_params.get("page")
                    or "1"
                )
                records_page_size = str(
                    request.query_params.get("records_page_size")
                    or request.query_params.get("pending_page_size")
                    or request.query_params.get("page_size")
                    or "0"
                )
                ongoing_page = str(request.query_params.get("ongoing_page") or "1")
                ongoing_page_size = str(request.query_params.get("ongoing_page_size") or "0")
                raw_sections = str(request.query_params.get("sections") or "").strip()
                sections = tuple(
                    item.strip().lower()
                    for item in raw_sections.split(",")
                    if item.strip()
                )
                prefetch_only = str(request.query_params.get("prefetch") or "").strip().lower() in {
                    "1",
                    "true",
                    "yes",
                    "on",
                }
                open_id = str((session.get("user") or {}).get("open_id") or "")
                payload_key = "records" if request.url.path == "/api/records" else "workbench"
                from lan_bitable_template_portal.module_access import allowed_modules, filter_workbench, NOTICE_MODULES
                modules = allowed_modules(PortalRuntime.auth_manager, session)
                granted_work_types = modules & NOTICE_MODULES
                professional_scope = profession_query(PortalRuntime.auth_manager, session,
                    view=request.query_params.get("profession_view"))
                if payload_key == "records":
                    work_type = ""
                    sections = ()
                notice_list = (payload_key == "workbench" and request.query_params.get("view") == "notice-list"
                               and bool(sections) and set(sections) <= {"records", "ongoing"})
                buildings = request.query_params.get("buildings") if notice_list else None

                @lru_cache(maxsize=1)
                def repair_snapshot():
                    return PortalRuntime.service._workbench_repair_snapshot()

                def load_scope(read_scope: str, ongoing: list[dict]) -> dict:
                    if not note_lookup:
                        self._reconcile_orphan_started_items(read_scope, ongoing)
                    return self._cached_service_payload(
                        (
                            "workbench-note" if note_lookup else payload_key,
                            open_id,
                            tuple(sorted(granted_work_types)),
                            professional_scope.get('professions'),
                            read_scope,
                            month,
                            specialty,
                            search,
                            work_type,
                            sections,
                            records_page,
                            records_page_size,
                            ongoing_page,
                            ongoing_page_size,
                            notice_list,
                            PortalRuntime._ongoing_items_marker(ongoing),
                        ),
                        lambda: PortalRuntime.service.query_records(
                            month=month,
                            specialty=specialty,
                            search=search,
                            scope=read_scope,
                            ongoing_items=ongoing,
                            work_type=work_type,
                            sections=sections,
                            records_page=records_page,
                            records_page_size=records_page_size,
                            ongoing_page=ongoing_page,
                            ongoing_page_size=ongoing_page_size,
                            ongoing_items_authoritative=True,
                            **({"repair_reader": repair_snapshot} if buildings is not None else {}),
                            **({"notice_list": True} if notice_list else {}),
                            **({"allowed_work_types": granted_work_types} if granted_work_types != NOTICE_MODULES else {}),
                            **professional_scope,
                        ),
                        fresh=note_lookup,
                    )

                if buildings is not None:
                    scopes = list(dict.fromkeys(buildings.split(",")))
                    if any(code not in BUILDING_SCOPE_CODES for code in scopes):
                        raise PortalError("通告楼栋参数无效。")
                    for code in scopes:
                        self._authorized_scope_or_error(session, code)

                    def load_buildings() -> dict:
                        if "records" in sections:
                            self._ensure_source_snapshot_background()
                        with _workbench_connections():
                            ongoing = self._get_ongoing("ALL", require_available=True, include_images=False)
                            return {code: filter_workbench(load_scope(code, [
                                item for item in ongoing if PortalRuntime.service._scope_matches_item(code, item)
                            ]), modules) for code in scopes}

                    partitions = await asyncio.to_thread(load_buildings)
                    return self._json_ok(request, session, {"partitions": partitions})

                def load_single_scope() -> tuple[dict, list[dict]]:
                    if sections != ("ongoing",) and not note_lookup:
                        self._ensure_source_snapshot_background()
                    with _workbench_connections():
                        ongoing = (self._get_ongoing(scope, require_available=True, include_images=not notice_list)
                                   if note_lookup or notice_list else self._get_ongoing(scope))
                        return load_scope(scope, ongoing), ongoing

                payload, ongoing = await asyncio.to_thread(load_single_scope)
                if payload_key == "workbench" and prefetch_only:
                    return self._json_ok(request, session, {"prefetched": True})
                if (
                    payload_key == "workbench"
                    and work_type in NOTICE_TYPE_BY_WORK_TYPE
                    and isinstance(payload, dict)
                ):
                    filtered_payload = dict(payload)
                    filtered_payload["records"] = [
                        item
                        for item in (payload.get("records") or [])
                        if str((item or {}).get("work_type") or "maintenance") == work_type
                    ]
                    type_count = 0
                    with suppress(Exception):
                        type_count = int(float((payload.get("record_type_counts") or {}).get(work_type, 0)))
                    pagination = payload.get("records_pagination") or {}
                    if ((not sections or "records" in sections) and not filtered_payload["records"]
                            and type_count > 0 and pagination.get("total") != 0):
                        broad_payload = await asyncio.to_thread(
                            PortalRuntime.service.query_records,
                            month=month,
                            specialty=specialty,
                            search=search,
                            scope=scope,
                            ongoing_items=ongoing,
                            work_type="",
                            sections=sections,
                            records_page=1,
                            records_page_size=0,
                            ongoing_page=1,
                            ongoing_page_size=0,
                            allowed_work_types=granted_work_types,
                            **professional_scope,
                        )
                        if isinstance(broad_payload, dict):
                            filtered_payload["records"] = [
                                item
                                for item in (broad_payload.get("records") or [])
                                if str((item or {}).get("work_type") or "maintenance") == work_type
                            ]
                            filtered_payload["record_type_counts"] = (
                                broad_payload.get("record_type_counts")
                                or filtered_payload.get("record_type_counts")
                                or {}
                            )
                    payload = filtered_payload
                payload = filter_workbench(payload, modules)
                return self._json_ok(request, session, payload)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/workbench/desk", include_in_schema=False)
        async def workbench_desk(request: Request):
            from lan_bitable_template_portal.module_access import NOTICE_MODULES, allowed_modules, filter_workbench

            session = await asyncio.to_thread(self._current_session, request)
            if session is None:
                return self._auth_required_response()
            section = request.query_params.get("sections", "")
            month = request.query_params.get("month", "")
            scopes = list(dict.fromkeys(request.query_params.get("scopes", "").split(",")))
            if (section not in {"ongoing", "records"} or not re.fullmatch(r"(?:[1-9]|1[0-2])月", month)
                    or any(scope not in (*BUILDING_SCOPE_CODES, "CAMPUS") for scope in scopes)):
                return JSONResponse({"ok": False, "error": "工作台批量读取参数无效。"}, status_code=400)
            auth = PortalRuntime.auth_manager
            modules = allowed_modules(auth, session) & NOTICE_MODULES
            if not modules:
                return JSONResponse({"ok": False, "error": "当前账号无通告权限。"}, status_code=403)
            partitions = {}
            for scope in scopes:
                if not auth.scope_allowed(session, scope):
                    partitions[scope] = {"status": 403}
            if len(partitions) == len(scopes):
                return JSONResponse({"ok": False, "error": "当前账号无权读取所请求的楼栋。"}, status_code=403)
            professional_scope = profession_query(auth, session)

            @_workbench_connections()
            def load_partitions():
                @lru_cache(maxsize=1)
                def repair_snapshot():
                    return PortalRuntime.service._workbench_repair_snapshot()

                ongoing = self._get_ongoing("ALL", require_available=True)
                if section == "records":
                    self._ensure_source_snapshot_background()
                for scope in scopes:
                    if scope in partitions:
                        continue
                    try:
                        scoped_ongoing = [item for item in ongoing if PortalRuntime.service._scope_matches_item(scope, item)]
                        self._reconcile_orphan_started_items(scope, scoped_ongoing)
                        payload = PortalRuntime.service.query_records(
                            scope=scope, month=month, sections=(section,), desk_list=True,
                            ongoing_items=scoped_ongoing, ongoing_items_authoritative=True,
                            allowed_work_types=modules, repair_reader=repair_snapshot, **professional_scope,
                        )
                        payload = filter_workbench(payload, modules)
                        partitions[scope] = {**payload, "status": 200, "total": len(payload[section])}
                    except Exception:
                        logging.getLogger(__name__).exception("Workbench desk partition failed: %s", scope)
                        partitions[scope] = {"status": 503}

            try:
                await asyncio.to_thread(load_partitions)
            except Exception:
                logging.getLogger(__name__).exception("Workbench desk snapshot unavailable")
                return JSONResponse({"ok": False, "error": "通告数据暂不可读取。"}, status_code=503)
            response = self._json_ok(request, session, {"partitions": partitions})
            response.headers["Cache-Control"] = "no-store"
            return response

        @app.get("/api/workbench/closed")
        async def workbench_closed(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                ongoing = await asyncio.to_thread(self._get_ongoing, scope)
                payload = await asyncio.to_thread(
                    PortalRuntime.service.get_workbench_closed_items,
                    scope=scope,
                    work_type=str(request.query_params.get("work_type") or ""),
                    ongoing_items=ongoing,
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._json_ok(request, session, payload)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/history-summary")
        async def history_summary(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                payload = await asyncio.to_thread(
                    PortalRuntime.service.get_history_summary,
                    scope=scope,
                    month=str(request.query_params.get("month") or ""),
                    work_type=str(request.query_params.get("work_type") or "all"),
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._json_ok(request, session, payload)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/engineer/mop/bootstrap")
        async def engineer_mop_bootstrap(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._ensure_source_snapshot_background()
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                ongoing = await asyncio.to_thread(self._get_ongoing, scope)
                data = await asyncio.to_thread(
                    PortalRuntime.service.engineer_mop_bootstrap,
                    scope=scope,
                    ongoing_items=ongoing,
                    month=str(request.query_params.get("month") or ""),
                    todo_only=request.query_params.get("view") == "todos",
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/engineer/mop/history")
        async def engineer_mop_history(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(session, request.query_params.get("scope") or "ALL")
                service = PortalRuntime.service
                app_id = PortalRuntime.auth_manager.current_feishu_app_id()
                data = await asyncio.to_thread(
                    self._cached_service_payload, ("mop_history", app_id, scope),
                    lambda: service.engineer_mop_history(scope=scope),
                    fresh=request.query_params.get('refresh') == '1',
                )
                professions = profession_query(PortalRuntime.auth_manager, session,
                    view=request.query_params.get("profession_view")).get("professions")
                records = [item for item in data['records'] if professional_record_visible(professions, item)]
                page = service.engineer_mop_history_page(
                    records, scope=scope, search=request.query_params.get("search", ""),
                    specialty=request.query_params.get("specialty", ""), page=request.query_params.get("page", "1"),
                )
                return self._json_ok(request, session, page)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/engineer/mop/history/{record_id}/{attachment_id}")
        async def engineer_mop_history_attachment(request: Request, record_id: str, attachment_id: str):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(session, request.query_params.get("scope") or "ALL")
                content, content_type, name = await asyncio.to_thread(
                    PortalRuntime.service.download_engineer_mop_history,
                    scope=scope, record_id=record_id, attachment_id=attachment_id,
                    **profession_query(PortalRuntime.auth_manager, session,
                                       view=request.query_params.get("profession_view")),
                )
                return Response(content, media_type=content_type or "application/octet-stream", headers={
                    "Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff",
                    "Content-Disposition": f"attachment; filename*=UTF-8''{quote(name, safe='')}",
                })
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/engineer/mop/bind")
        async def engineer_mop_bind(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(
                        request,
                        EngineerMopBindRequest,
                        max_bytes=512 * 1024,
                    )
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                payload["scope"] = scope
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    PortalRuntime.service.bind_engineer_mop_notice,
                    payload=payload,
                    updated_by=str(user.get("open_id") or ""),
                )
                PortalRuntime.clear_payload_cache()
                self._clear_read_cache()
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/engineer/mop/upload-local")
        async def engineer_mop_upload_local(
            request: Request,
            file: UploadFile = File(...),
            scope: str = Form("ALL"),
            source_record_id: str = Form(""),
            notice_key: str = Form(""),
            notice_title: str = Form(""),
        ):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                normalized_scope = self._authorized_scope_or_error(session, scope or "ALL")
                content = await file.read(21 * 1024 * 1024)
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    PortalRuntime.service.upload_engineer_mop_local_file,
                    scope=normalized_scope,
                    source_record_id=source_record_id,
                    notice_key=notice_key,
                    notice_title=notice_title,
                    file_name=str(file.filename or ""),
                    content=content,
                    created_by_openid=str(user.get("open_id") or ""),
                )
                PortalRuntime.clear_payload_cache()
                self._clear_read_cache()
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)
            finally:
                with suppress(Exception):
                    await file.close()

        @app.get("/api/engineer/mop/preview")
        async def engineer_mop_preview(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.preview_engineer_mop_attachment,
                    scope=str(request.query_params.get("scope") or "ALL"),
                    mop_record_id=str(request.query_params.get("mop_record_id") or ""),
                    file_token=str(request.query_params.get("file_token") or ""),
                    file_name=str(request.query_params.get("file_name") or ""),
                    upload_id=str(request.query_params.get("upload_id") or ""),
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/engineer/mop/fill")
        async def engineer_mop_fill(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(
                        request,
                        EngineerMopFillRequest,
                        max_bytes=4 * 1024 * 1024,
                    )
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                fill_kwargs = engineer_mop_fill_kwargs_from_payload(payload, scope=scope)
                fill_kwargs["operator_open_id"] = str(user.get("open_id") or "")
                data = await audited_thread_call(
                    PortalRuntime.state_store,
                    PortalRuntime.service.fill_engineer_mop_file,
                    audit_domain="mop",
                    audit_action="write_signatures",
                    audit_operation_id=str(payload.get("operation_id") or ""),
                    audit_scope=scope,
                    audit_actor_open_id=str(user.get("open_id") or ""),
                    audit_actor_name=str(user.get("name") or user.get("en_name") or ""),
                    audit_source_record_id=str(payload.get("source_record_id") or ""),
                    audit_metadata={"file_name": payload.get("mop_file_name")},
                    **fill_kwargs,
                )
                if request.query_params.get("download") == "1":
                    return FileResponse(
                        path=str(data["path"]), filename=str(data["file_name"]),
                        headers={"Cache-Control": "no-store"},
                    )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/engineer/mop/upload-signed")
        async def engineer_mop_upload_signed(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(
                        request,
                        EngineerMopUploadSignedRequest,
                        max_bytes=4 * 1024 * 1024,
                    )
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await audited_thread_call(
                    PortalRuntime.state_store,
                    PortalRuntime.service.upload_signed_engineer_mop_file,
                    audit_domain="mop",
                    audit_action="upload_signed",
                    audit_operation_id=str(payload.get("operation_id") or ""),
                    audit_scope=scope,
                    audit_actor_open_id=str(user.get("open_id") or ""),
                    audit_actor_name=str(user.get("name") or user.get("en_name") or ""),
                    audit_source_record_id=str(payload.get("source_record_id") or ""),
                    audit_metadata={"file_name": payload.get("mop_file_name")},
                    audit_remote_written_on_success=True,
                    **engineer_mop_upload_signed_kwargs_from_payload(
                        payload,
                        scope=scope,
                        operator_open_id=str(user.get("open_id") or ""),
                        operator_name=str(user.get("name") or ""),
                    ),
                )
                PortalRuntime.clear_payload_cache()
                self._clear_read_cache()
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/engineer/mop/reset")
        async def engineer_mop_reset(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(
                        request,
                        EngineerMopResetRequest,
                        max_bytes=256 * 1024,
                    )
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.reset_engineer_mop_file,
                    scope=scope,
                    filled_file_path=str(payload.get("filled_file_path") or ""),
                    mop_record_id=str(payload.get("mop_record_id") or ""),
                    file_token=str(payload.get("file_token") or ""),
                    file_name=str(payload.get("file_name") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.api_route("/api/signatures/management/{operation}", methods=["GET", "POST"])
        async def signature_management(operation: str, request: Request):
            from lan_bitable_template_portal.signature_management import dispatch, SignatureManagementError
            try:
                session = self._current_session(request)
                user = (session or {}).get("user") or {}
                if request.method == "GET":
                    payload = dict(request.query_params)
                    if request.headers.get("x-signature-token"):
                        payload["token"] = request.headers["x-signature-token"]
                else:
                    raw = bytearray()
                    async for chunk in request.stream():
                        raw.extend(chunk)
                        if len(raw) > 4 * 1024 * 1024:
                            raise SignatureManagementError("请求体过大。", 413)
                    payload = json.loads(raw)
                    if not isinstance(payload, dict):
                        raise SignatureManagementError("请求必须是JSON对象。")
                actor = str(user.get("open_id") or "")
                if request.method == "POST" and operation in {"requests", "mop-invite"}:
                    from lan_bitable_template_portal.signature_usage_cards import enqueue_management_delivery
                    data = await asyncio.to_thread(
                        enqueue_management_delivery, PortalRuntime.service, operation, payload,
                        actor=actor, base_url=self._request_base_url(request),
                    )
                    return JSONResponse({"ok": True, "data": data}, status_code=202,
                                        headers={"Cache-Control": "no-store"})
                data = await asyncio.to_thread(
                    dispatch, PortalRuntime.service.signature_management, request.method, operation, payload,
                    actor=actor,
                    is_admin=bool(session and PortalRuntime.auth_manager.is_admin(session)),
                    base_url=self._request_base_url(request), send_text=_send_text_to_open_ids_guarded,
                    auth=PortalRuntime.auth_manager,
                )
                if isinstance(data, tuple):
                    return Response(content=data[0], media_type=data[1], headers={"Cache-Control": "private, no-store"})
                return JSONResponse({"ok": True, "data": data}, headers={"Cache-Control": "no-store"})
            except SignatureManagementError as exc:
                return JSONResponse({"ok": False, "error": str(exc)}, status_code=exc.status)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/signatures/people")
        async def signatures_people(request: Request):
            try:
                session = self._current_session(request)
                record_id = str(request.query_params.get("record_id") or "")
                link_token = str(request.query_params.get("token") or "")
                if session is None:
                    if not PortalRuntime.service.validate_signature_link_token(
                        record_id=record_id,
                        token=link_token,
                    ):
                        return JSONResponse(
                            {"ok": False, "error": "签名链接无效或已过期。"},
                            status_code=403,
                        )
                data = await asyncio.to_thread(
                    PortalRuntime.service.signature_people,
                    all_people=str(request.query_params.get("all_people") or "").lower() in {"1", "true", "yes"},
                    scope=str(request.query_params.get("scope") or ""),
                    query=str(request.query_params.get("q") or ""),
                    record_id=record_id,
                    notice_key=str(request.query_params.get("notice_key") or ""),
                    operator_open_id=str((session.get("user") or {}).get("open_id") or "") if isinstance(session, dict) and isinstance(session.get("user"), dict) else "",
                    limit=int(str(request.query_params.get("limit") or "80") or 80),
                    refresh=str(request.query_params.get("refresh") or "").lower() in {"1", "true", "yes"},
                )
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.get("/api/signatures/image")
        async def signatures_image(request: Request):
            return JSONResponse(
                {"ok": False, "error": "签名图片仅供后端生成文件使用。"},
                status_code=404,
            )

        @app.get("/api/signatures/usage-confirm")
        async def signatures_usage_confirm(request: Request):
            try:
                data = await asyncio.to_thread(
                    PortalRuntime.service.signature_usage_confirmation,
                    token=str(request.query_params.get("token") or ""),
                )
                return self._signature_usage_confirmation_page(
                    token=str(request.query_params.get("token") or ""),
                    data=data,
                )
            except Exception as exc:
                return self._html_message(400, "签名确认失败", str(exc))

        @app.post("/api/signatures/usage-confirm")
        async def signatures_usage_confirm_decide(request: Request):
            try:
                body = (await request.body()).decode("utf-8", errors="ignore")
                form = parse_qs(body)
                token = (form.get("token") or [""])[0]
                decision = (form.get("decision") or form.get("action") or [""])[0]
                data = await asyncio.to_thread(
                    PortalRuntime.service.decide_signature_usage,
                    token=token,
                    decision=decision,
                )
                return self._signature_usage_confirmation_page(
                    token=token,
                    data=data,
                    result_message="已确认允许使用签名。"
                    if str(data.get("status") or "") == "confirmed"
                    else "已拒绝本次使用签名。",
                )
            except Exception as exc:
                return self._html_message(400, "签名确认失败", str(exc))

        @app.get("/api/signatures/temporary/session")
        async def temporary_signature_session(request: Request):
            try:
                data = await asyncio.to_thread(
                    PortalRuntime.service.temporary_signature_session,
                    temp_id=str(request.query_params.get("temporary_id") or ""),
                    token=str(request.query_params.get("token") or ""),
                )
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/signatures/temporary/image")
        async def temporary_signature_image(request: Request):
            return JSONResponse(
                {"ok": False, "error": "签名图片仅供后端生成文件使用。"},
                status_code=404,
            )

        @app.post("/api/signatures/save")
        async def signatures_save(request: Request):
            try:
                session = self._current_session(request)
                payload = (
                    await self._read_model_request(
                        request,
                        SignatureSaveRequest,
                        max_bytes=4 * 1024 * 1024,
                    )
                ).to_payload()
                record_id = str(payload.get("record_id") or "")
                link_token = str(payload.get("token") or "")
                token_consumed = False
                if not link_token:
                    return JSONResponse({"ok": False, "error": "请从首页指纹入口发送签名链接。"}, status_code=403)
                if link_token:
                    token_consumed = await asyncio.to_thread(
                        PortalRuntime.service.consume_signature_link_token,
                        record_id=record_id,
                        token=link_token,
                    )
                    if not token_consumed:
                        return JSONResponse(
                            {"ok": False, "error": "签名链接无效或已过期。"},
                            status_code=403,
                        )
                try:
                    data = await asyncio.to_thread(
                        PortalRuntime.service.save_signature_for_person,
                        record_id=record_id,
                        signature_png=str(payload.get("signature_png") or ""),
                        signer_name=str(payload.get("signer_name") or ""),
                        operator_open_id=str(((session or {}).get("user") or {}).get("open_id") or ""),
                        operator_name=str(
                            ((session or {}).get("user") or {}).get("name")
                            or ((session or {}).get("user") or {}).get("en_name")
                            or ""
                        ),
                        require_operator_match=False,
                    )
                except Exception:
                    if token_consumed:
                        await asyncio.to_thread(
                            PortalRuntime.service.release_signature_link_token,
                            record_id=record_id,
                            token=link_token,
                        )
                    raise
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/signatures/external/save")
        async def external_signatures_save(request: Request):
            return JSONResponse({"ok": False, "error": "签名采集已统一到首页指纹入口，请刷新页面。"}, status_code=410)

        @app.post("/api/signatures/temporary/create")
        async def temporary_signature_create(request: Request):
            return JSONResponse({"ok": False, "error": "签名采集已统一到首页指纹入口，请刷新页面。"}, status_code=410)

        @app.post("/api/signatures/temporary/save")
        async def temporary_signature_save(request: Request):
            try:
                payload = (
                    await self._read_model_request(
                        request,
                        TemporarySignatureSaveRequest,
                        max_bytes=4 * 1024 * 1024,
                    )
                ).to_payload()
                temp_id = str(payload.get("temporary_id") or "")
                token = str(payload.get("token") or "")
                if not token:
                    return JSONResponse({"ok": False, "error": "请从首页指纹入口发送签名链接。"}, status_code=403)
                data = await asyncio.to_thread(
                    PortalRuntime.service.save_temporary_signature,
                    temp_id=temp_id,
                    token=token,
                    signature_png=str(payload.get("signature_png") or ""),
                )
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/signatures/send-link")
        async def signatures_send_link(request: Request):
            return JSONResponse({"ok": False, "error": "签名采集已统一到首页指纹入口，请刷新页面。"}, status_code=410)

        @app.post("/api/signatures/usage-confirmations/send")
        async def signatures_usage_confirmations_send(request: Request):
            from lan_bitable_template_portal.signature_usage_cards import enqueue_delivery
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(
                        request,
                        SignatureUsageConfirmationSendRequest,
                        max_bytes=256 * 1024,
                    )
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session,
                    str(payload.get("scope") or "ALL"),
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    enqueue_delivery, PortalRuntime.service,
                    scope=scope,
                    notice_key=str(payload.get("notice_key") or ""),
                    notice_title=str(payload.get("notice_title") or ""),
                    signatures=[
                        item for item in (payload.get("signatures") or [])
                        if isinstance(item, dict)
                    ],
                    mop_attachment_name=str(payload.get("mop_attachment_name") or ""),
                    context_type=str(payload.get("context_type") or "mop"),
                    request_base_url=str(payload.get("request_base_url") or "")
                    or self._request_base_url(request),
                    operator_open_id=str(user.get("open_id") or ""),
                    operator_name=str(user.get("name") or user.get("en_name") or ""),
                )
                return JSONResponse({"ok": True, "data": data}, status_code=202)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/signatures/usage-confirmations/{delivery_id}")
        async def signatures_usage_confirmations_status(request: Request, delivery_id: str):
            from lan_bitable_template_portal.signature_usage_cards import get_delivery
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                owner = str((session.get("user") or {}).get("open_id") or "")
                result = await asyncio.to_thread(get_delivery, PortalRuntime.service, delivery_id, owner)
                return JSONResponse({"ok": True, "data": result}, headers={"Cache-Control": "no-store"})
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/signatures/temporary/list")
        async def temporary_signature_list(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session,
                    str(request.query_params.get("scope") or "ALL"),
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    PortalRuntime.service.list_temporary_signatures,
                    scope=scope,
                    notice_key=str(request.query_params.get("notice_key") or ""),
                    created_by=str(user.get("open_id") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/signatures/temporary/people")
        async def temporary_signature_people(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session,
                    str(request.query_params.get("scope") or "ALL"),
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.temporary_signature_people,
                    all_people=str(request.query_params.get("all_people") or "").lower() in {"1", "true", "yes"},
                    scope=scope,
                    query=str(request.query_params.get("q") or ""),
                    notice_key=str(request.query_params.get("notice_key") or ""),
                    limit=int(str(request.query_params.get("limit") or "80") or 80),
                    refresh=str(request.query_params.get("refresh") or "").lower() in {"1", "true", "yes"},
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/signatures/temporary/send-link")
        async def temporary_signature_send_link(request: Request):
            return JSONResponse({"ok": False, "error": "签名采集已统一到首页指纹入口，请刷新页面。"}, status_code=410)

        @app.get("/api/admin/mop-settings")
        async def admin_mop_settings(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                settings = PortalRuntime.service._engineer_mop_settings()
                return {
                    "ok": True,
                    "data": {
                        "mop_app_token": settings.get("app_token", ""),
                        "mop_table_id": settings.get("table_id", ""),
                        "mop_view_id": settings.get("view_id", ""),
                        "mop_title_field": settings.get("title_field", "文件名"),
                        "mop_attachment_field": settings.get("attachment_field", "文件"),
                    },
                }
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.post("/api/admin/mop-settings")
        async def save_admin_mop_settings(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(
                        request,
                        EngineerMopSettingsSaveRequest,
                        max_bytes=64 * 1024,
                    )
                ).to_payload()
                values = {
                    "mop_app_token": str(payload.get("mop_app_token") or "").strip(),
                    "mop_table_id": str(payload.get("mop_table_id") or "").strip(),
                    "mop_view_id": str(payload.get("mop_view_id") or "").strip(),
                    "mop_title_field": str(payload.get("mop_title_field") or "文件名").strip() or "文件名",
                    "mop_attachment_field": str(payload.get("mop_attachment_field") or "文件").strip() or "文件",
                }
                PortalRuntime.state_store.put_settings(values)
                PortalRuntime.service.clear_engineer_mop_cache()
                PortalRuntime.clear_payload_cache()
                self._clear_read_cache()
                return {"ok": True, "data": values}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.post("/api/notice-memory/import")
        async def notice_memory_import(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(
                        request,
                        NoticeMemoryImportRequest,
                        max_bytes=2 * 1024 * 1024,
                    )
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                result = await asyncio.to_thread(
                    PortalRuntime.service.import_historical_notice_memory,
                    text=str(payload.get("text") or ""),
                    scope=scope,
                    allowed_scopes=PortalRuntime.auth_manager.session_scopes(session),
                    is_admin=PortalRuntime.auth_manager.is_admin(session),
                    imported_by=str(user.get("open_id") or ""),
                )
                PortalRuntime.clear_payload_cache()
                self._clear_read_cache()
                return self._json_ok(request, session, result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/admin/notice-memory/history-scan")
        async def admin_notice_memory_history_scan(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(
                        request,
                        NoticeMemoryHistoryScanRequest,
                        max_bytes=256 * 1024,
                    )
                ).to_payload()
                result = await asyncio.to_thread(
                    PortalRuntime.service.scan_historical_notice_memory_candidates,
                    work_types=payload.get("work_types"),
                    months=int(payload.get("months") or 3),
                )
                return self._json_ok(request, session, result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/admin/notice-memory/history-save")
        async def admin_notice_memory_history_save(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(
                        request,
                        NoticeMemoryHistorySaveRequest,
                        max_bytes=4 * 1024 * 1024,
                    )
                ).to_payload()
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                result = await asyncio.to_thread(
                    PortalRuntime.service.save_historical_notice_memory_matches,
                    matches=payload.get("matches") or [],
                    imported_by=str(user.get("open_id") or ""),
                )
                PortalRuntime.clear_payload_cache()
                self._clear_read_cache()
                return self._json_ok(request, session, result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/refresh")
        async def refresh_sources(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                refresh_result = PortalRuntime.request_source_refresh(force=True)
                self._clear_read_cache()
                refreshed = bool(refresh_result.get("refreshed", False))
                ongoing = await asyncio.to_thread(self._get_ongoing, scope)
                self._reconcile_orphan_started_items(scope, ongoing, force=True)
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_bootstrap,
                    scope=scope,
                    ongoing_items=ongoing,
                )
                data["source_refresh_triggered"] = refreshed
                data.update(refresh_result)
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/maintenance-refresh")
        async def maintenance_refresh(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                refresh_result = PortalRuntime.start_maintenance_source_refresh()
                return self._json_ok(request, session, refresh_result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/repair-refresh")
        async def repair_refresh(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                refresh_result = PortalRuntime.request_repair_source_refresh()
                return self._json_ok(request, session, refresh_result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/change-refresh")
        async def change_refresh(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                refresh_result = PortalRuntime.start_change_source_refresh()
                return self._json_ok(request, session, refresh_result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/source-refresh-status")
        async def source_refresh_status(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                data = PortalRuntime.source_refresh_status(
                    str(request.query_params.get("kind") or ""),
                    month=str(request.query_params.get("month") or ""),
                )
                if str(data.get("status") or "") in {"success", "failed"}:
                    self._clear_read_cache()
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/capacity/water/buildings")
        async def water_consumption_buildings(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                allowed_scopes = [
                    scope
                    for scope in WATER_CONSUMPTION_SCOPE_CODES
                    if PortalRuntime.auth_manager.scope_allowed(session, scope)
                ]
                data = await asyncio.to_thread(
                    PortalRuntime.service.water_consumption_buildings,
                    allowed_scopes=allowed_scopes,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/capacity/water/bootstrap")
        async def water_consumption_bootstrap(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or ""
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.water_consumption_bootstrap,
                    scope=scope,
                )
                is_admin = PortalRuntime.auth_manager.is_admin(session)
                data["permissions"] = {
                    "is_admin": is_admin,
                    "can_create": is_admin,
                    "non_admin_edit_limit": (
                        WATER_CONSUMPTION_NON_ADMIN_EDIT_LIMIT
                    ),
                }
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/capacity/water/records")
        async def water_consumption_records(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                def read(code):
                    scope = self._authorized_scope_or_error(session, code)
                    return PortalRuntime.service.list_water_consumption_records(
                        scope=scope,
                        month=str(request.query_params.get("month") or "").strip(),
                        start_date=str(
                            request.query_params.get("start_date") or ""
                        ).strip(),
                        end_date=str(
                            request.query_params.get("end_date") or ""
                        ).strip(),
                        meter=str(request.query_params.get("meter") or "").strip(),
                        frequency=str(
                            request.query_params.get("frequency") or ""
                        ).strip(),
                        shift=str(request.query_params.get("shift") or "").strip(),
                        query=str(request.query_params.get("q") or "").strip(),
                        page=int(request.query_params.get("page") or 1),
                        page_size=int(request.query_params.get("page_size") or 50),
                        incomplete=request.query_params.get("incomplete") == "1",
                        latest_only=request.query_params.get("latest_only") == "1",
                    )

                if request.query_params.get("desk_scopes"):
                    data = await self._desk_partitions(request, session, read)
                else:
                    data = await asyncio.to_thread(read, request.query_params.get("scope") or "")
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/capacity/water/records/{record_id}")
        async def water_consumption_record_detail(record_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or ""
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_water_consumption_record,
                    record_id,
                    scope=scope,
                )
                data["edit_policy"] = (
                    PortalRuntime.service.water_consumption_record_edit_policy(
                        record_id,
                        is_admin=PortalRuntime.auth_manager.is_admin(session),
                    )
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.post("/api/capacity/water/uploads")
        async def water_consumption_upload(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or ""
                )
                raw_length = request.headers.get("content-length", "0") or "0"
                try:
                    length = int(raw_length)
                except ValueError as exc:
                    raise PortalError("水表照片大小无效。") from exc
                if length > MAX_SITE_PHOTO_BYTES:
                    raise PortalError("单张水表照片不能超过 8MB。")
                content_type = (
                    str(request.headers.get("content-type") or "")
                    .split(";", 1)[0]
                    .strip()
                    .lower()
                )
                if not content_type.startswith("image/"):
                    raise PortalError("只能上传图片作为水表照片。")
                body = await self._read_bounded_body(request, MAX_SITE_PHOTO_BYTES)
                if not body:
                    raise PortalError("水表照片内容为空。")
                if len(body) > MAX_SITE_PHOTO_BYTES:
                    raise PortalError("单张水表照片不能超过 8MB。")
                try:
                    from PIL import Image

                    with Image.open(io.BytesIO(body)) as image:
                        image.verify()
                except Exception as exc:
                    raise PortalError("水表照片内容损坏，无法上传。") from exc
                user = (
                    session.get("user")
                    if isinstance(session.get("user"), dict)
                    else {}
                )
                file_name = str(
                    request.query_params.get("file_name")
                    or f"water_meter_{uuid.uuid4().hex[:8]}.jpg"
                ).strip()
                file_name = re.sub(
                    r"[\x00-\x1f\x7f\"'<>:|?*\\/]+",
                    "_",
                    Path(file_name).name,
                ).strip(" ._")[:120]
                if not file_name:
                    file_name = f"water_meter_{uuid.uuid4().hex[:8]}.jpg"
                await asyncio.to_thread(
                    PortalRuntime.state_store.cleanup_notice_upload_attachments
                )
                try:
                    attachment = await asyncio.to_thread(
                        PortalRuntime.state_store.put_notice_upload_attachment,
                        open_id=str(user.get("open_id") or ""),
                        file_name=file_name,
                        mime_type=content_type,
                        content=body,
                        ttl_seconds=24 * 60 * 60,
                        max_pending_bytes=MAX_NOTICE_ATTACHMENT_PENDING_BYTES,
                    )
                except ValueError as exc:
                    raise PortalError(str(exc)) from exc
                return self._json_ok(
                    request,
                    session,
                    {
                        "upload_id": attachment.get("upload_id"),
                        "file_name": attachment.get("file_name"),
                        "mime_type": attachment.get("mime_type"),
                        "size": attachment.get("size"),
                        "expires_at": attachment.get("expires_at"),
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/capacity/water/images/{image_id}")
        async def water_consumption_image(image_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or ""
                )
                content, content_type, file_name = await asyncio.to_thread(
                    PortalRuntime.service.get_water_consumption_image_bytes,
                    image_id,
                    scope=scope,
                    variant=str(
                        request.query_params.get("variant") or "thumb"
                    ).strip(),
                )
                safe_name = re.sub(r"[\r\n\"\\\\/]+", "_", file_name)[:120]
                return Response(
                    content=content,
                    media_type=content_type,
                    headers={
                        "Cache-Control": "private, max-age=3600",
                        "Content-Disposition": (
                            "inline; filename*=UTF-8''"
                            f"{quote(safe_name, safe='')}"
                        ),
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.post("/api/capacity/water/records")
        async def water_consumption_record_create(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                is_admin = PortalRuntime.auth_manager.is_admin(session)
                if not is_admin:
                    return JSONResponse(
                        {
                            "ok": False,
                            "error": "只有管理员可以新增水耗记录。",
                        },
                        status_code=403,
                    )
                payload = (
                    await self._read_model_request(
                        request, WaterConsumptionRecordRequest
                    )
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or ""
                )
                user = (
                    session.get("user")
                    if isinstance(session.get("user"), dict)
                    else {}
                )
                data = await audited_thread_call(
                    PortalRuntime.state_store,
                    PortalRuntime.service.create_water_consumption_record,
                    audit_domain="water_consumption",
                    audit_action="create_record",
                    audit_operation_id=str(payload.get("operation_id") or ""),
                    audit_scope=scope,
                    audit_actor_open_id=str(user.get("open_id") or ""),
                    audit_actor_name=str(
                        user.get("name") or user.get("en_name") or ""
                    ),
                    audit_remote_written_on_success=True,
                    scope=scope,
                    meter=str(payload.get("meter") or ""),
                    frequency=str(payload.get("frequency") or ""),
                    shift=str(payload.get("shift") or ""),
                    statistic_date=str(payload.get("statistic_date") or ""),
                    meter_value=payload.get("meter_value"),
                    corrected_usage=payload.get("corrected_usage"),
                    upload_ids=payload.get("upload_ids") or [],
                    operation_id=str(payload.get("operation_id") or ""),
                    operator_open_id=str(user.get("open_id") or ""),
                    operator_name=str(
                        user.get("name") or user.get("en_name") or ""
                    ),
                    operator_is_admin=is_admin,
                    large_change_confirmed=bool(
                        payload.get("large_change_confirmed")
                    ),
                    abnormal_note=str(payload.get("abnormal_note") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.patch("/api/capacity/water/records/{record_id}")
        async def water_consumption_record_update(record_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(
                        request, WaterConsumptionRecordRequest
                    )
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or ""
                )
                user = (
                    session.get("user")
                    if isinstance(session.get("user"), dict)
                    else {}
                )
                is_admin = PortalRuntime.auth_manager.is_admin(session)
                data = await audited_thread_call(
                    PortalRuntime.state_store,
                    PortalRuntime.service.update_water_consumption_record,
                    record_id,
                    audit_domain="water_consumption",
                    audit_action="update_record",
                    audit_operation_id=str(payload.get("operation_id") or ""),
                    audit_scope=scope,
                    audit_actor_open_id=str(user.get("open_id") or ""),
                    audit_actor_name=str(
                        user.get("name") or user.get("en_name") or ""
                    ),
                    audit_target_record_id=record_id,
                    audit_remote_written_on_success=True,
                    scope=scope,
                    meter=str(payload.get("meter") or ""),
                    frequency=str(payload.get("frequency") or ""),
                    shift=str(payload.get("shift") or ""),
                    statistic_date=str(payload.get("statistic_date") or ""),
                    meter_value=payload.get("meter_value"),
                    corrected_usage=payload.get("corrected_usage"),
                    retained_image_ids=payload.get("retained_image_ids") or [],
                    upload_ids=payload.get("upload_ids") or [],
                    expected_version=str(payload.get("expected_version") or ""),
                    operation_id=str(payload.get("operation_id") or ""),
                    operator_open_id=str(user.get("open_id") or ""),
                    operator_name=str(
                        user.get("name") or user.get("en_name") or ""
                    ),
                    operator_is_admin=is_admin,
                    large_change_confirmed=bool(
                        payload.get("large_change_confirmed")
                    ),
                    abnormal_note=str(payload.get("abnormal_note") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/capacity/water/refresh")
        async def water_consumption_refresh(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or ""
                )
                started = PortalRuntime.service.start_water_consumption_refresh_async(
                    force=True
                )
                data = {
                    "scope": scope,
                    "started": started,
                    "refreshing": True,
                    "snapshot": (
                        PortalRuntime.state_store.get_water_consumption_snapshot_meta()
                    ),
                }
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/drills/bootstrap")
        async def drills_bootstrap(request: Request):
            session = await asyncio.to_thread(self._current_session, request)
            if session is None:
                return self._auth_required_response()
            try:
                scope_codes = self._drill_session_scopes(session)
                if not scope_codes:
                    raise PortalError("当前飞书账号没有 A-E 楼演练管理权限。")
                requested_scope = str(request.query_params.get("scope") or "").strip()
                is_admin = PortalRuntime.auth_manager.is_admin(session)
                if requested_scope:
                    scope = self._authorized_drill_scope(session, requested_scope)
                else:
                    scope = "" if is_admin else scope_codes[0]
                month = str(
                    request.query_params.get("month")
                    or dt.datetime.now().strftime("%Y-%m")
                ).strip()
                refresh_people = str(request.query_params.get("refresh_people") or "").lower() in {"1", "true", "yes"}
                professions = session_engineer_professions(PortalRuntime.auth_manager, session)
                include_execution = bool(scope and request.query_params.get("include_execution") == "1")

                def read_drills():
                    with PortalRuntime.state_store.keep_wal_open():
                        rows = self._drills._execution_status_rows()
                        definitions = self._drills.list_definitions(month, include_archived=False, execution_rows=rows)
                        definitions = [row for row in definitions if professional_record_visible(professions, row)]
                        counts = self._drills.pending_counts(definitions, scope_codes, execution_rows=rows)
                        if requested_scope or not is_admin:
                            definitions = [
                                item for item in definitions
                                if str(item.get("status") or "") == "published" and scope in drill_assigned_scopes(item)
                            ]
                        if include_execution:
                            definitions = self._drill_list_items(definitions, scope)
                        return definitions, counts

                if scope:
                    (definitions, pending_counts), people = await asyncio.gather(
                        asyncio.to_thread(read_drills), asyncio.to_thread(self._drill_people, scope, refresh=refresh_people))
                else:
                    definitions, pending_counts = await asyncio.to_thread(read_drills)
                    people = []
                return self._drill_json_ok(
                    request,
                    session,
                    {
                        "scopes": [
                            {
                                "value": code,
                                "scope": code,
                                "label": f"{code}楼",
                                "authorized": True,
                                "pending": int(pending_counts.get(code) or 0),
                            }
                            for code in scope_codes
                        ],
                        "default_scope": scope,
                        "is_admin": is_admin,
                        "month": month,
                        "includes_execution": include_execution,
                        "people": people,
                        "drills": definitions,
                    },
                )
            except Exception as exc:
                return self._drill_error_response(exc, default_status=403)

        @app.get("/api/drills")
        async def drills_list(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                requested_scope = str(request.query_params.get("scope") or "").strip()
                if requested_scope:
                    scope = self._authorized_drill_scope(session, requested_scope)
                elif PortalRuntime.auth_manager.is_admin(session):
                    scope = ""
                else:
                    allowed_scopes = self._drill_session_scopes(session)
                    if not allowed_scopes:
                        raise PortalError("当前飞书账号没有 A-E 楼演练管理权限。")
                    scope = allowed_scopes[0]
                include_archived = str(
                    request.query_params.get("include_archived") or ""
                ).strip().lower() in {"1", "true", "yes"}
                if include_archived and not PortalRuntime.auth_manager.is_admin(session):
                    raise PortalError("只有管理员可以查看已归档演练。")
                definitions = await asyncio.to_thread(
                    self._drills.list_definitions,
                    str(request.query_params.get("month") or "").strip(),
                    include_archived=include_archived,
                )
                if requested_scope or not PortalRuntime.auth_manager.is_admin(session):
                    definitions = [
                        item
                        for item in definitions
                        if str(item.get("status") or "") == "published"
                        and scope in drill_assigned_scopes(item)
                    ]
                professions = session_engineer_professions(PortalRuntime.auth_manager, session)
                definitions = [item for item in definitions if professional_record_visible(professions, item)]
                items = await asyncio.to_thread(self._drill_list_items, definitions, scope)
                return self._drill_json_ok(
                    request, session, {"items": items, "scope": scope}
                )
            except Exception as exc:
                return self._drill_error_response(exc, default_status=403)

        @app.get("/api/drills/workbench")
        async def drills_workbench(request: Request):
            from lan_bitable_template_portal.personnel_source import TZ, daily_roster
            from lan_bitable_template_portal.workbench_drills import DrillSourceUnavailable, drill_audience, pending_drills, read_batch

            session = await asyncio.to_thread(self._current_session, request)
            if session is None:
                return self._auth_required_response()
            auth = PortalRuntime.auth_manager
            service = PortalRuntime.service
            current = dt.datetime.now(TZ)

            # Only share the raw sources inside this request. Each building
            # still goes through its own grants, shift and membership filters.
            @lru_cache(maxsize=1)
            def roster(day):
                try:
                    return daily_roster(service, day)
                except Exception:
                    # Do not repeat a failed upstream read for every building.
                    return None

            @lru_cache(maxsize=1)
            def plans():
                store = service._state_store
                with store.keep_wal_open() if isinstance(store, LanPortalStateStore) else nullcontext():
                    return tuple(read_batch(store, current))

            def read(code):
                scope, professions, member = drill_audience(auth, session, code)
                return pending_drills(
                    service._state_store, roster, scope, current,
                    professions=professions, member=member, batch_reader=plans,
                    note_actor=session.get('user') if request.query_params.get('note_permissions') == '1' else None,
                )

            try:
                if request.query_params.get("desk_scopes"):
                    data = await self._desk_partitions(request, session, read)
                else:
                    data = await asyncio.to_thread(read, request.query_params.get("scope", ""))
                return self._drill_json_ok(request, session, data)
            except DrillSourceUnavailable as exc:
                return JSONResponse({"ok": False, "error": str(exc)}, status_code=503)
            except PortalError as exc:
                return self._drill_error_response(exc, default_status=403)

        @app.post("/api/drills")
        async def drill_create(
            request: Request,
            file: UploadFile = File(...),
            name: str = Form(""),
            year: str = Form(""),
            month: str = Form(""),
            assigned_scopes: str = Form(""),
        ):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                try:
                    scopes = drill_assigned_scopes(
                        {"assigned_scopes": json.loads(assigned_scopes)} if assigned_scopes else {}
                    )
                except json.JSONDecodeError as exc:
                    raise PortalError("填写楼栋格式无效，请重新选择。") from exc
                month_value = str(month or "").strip()
                month_match = re.fullmatch(r"(\d{4})-(0?[1-9]|1[0-2])", month_value)
                if month_match:
                    month_year = int(month_match.group(1))
                    month_number = int(month_match.group(2))
                    year_digits = re.sub(r"[^0-9]", "", str(year or ""))
                    if year_digits and int(year_digits) != month_year:
                        raise PortalError("年份与所选月份不一致。")
                    normalized_year = month_year
                    normalized_month = month_number
                else:
                    year_digits = re.sub(r"[^0-9]", "", str(year or ""))
                    month_digits = re.sub(r"[^0-9]", "", month_value)
                    if len(year_digits) != 4 or not month_digits:
                        raise PortalError("请选择有效的演练年份和月份。")
                    normalized_year = int(year_digits)
                    normalized_month = int(month_digits)
                await file.seek(0)
                data = await asyncio.to_thread(
                    self._drills.create_definition,
                    name=name,
                    year=normalized_year,
                    month=normalized_month,
                    file_name=str(file.filename or ""),
                    source=file.file,
                    assigned_scopes=scopes,
                    actor=str(user.get("name") or user.get("open_id") or ""),
                )
                return self._drill_json_ok(request, session, data)
            except Exception as exc:
                return self._drill_error_response(exc, default_status=400)
            finally:
                with suppress(Exception):
                    await file.close()

        @app.put("/api/drills/{drill_id}/configuration")
        async def drill_configuration_save(drill_id: str, request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(request, DrillConfigurationRequest)
                ).to_payload()
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    self._drills.save_configuration,
                    drill_id,
                    dict(payload.get("configuration") or {}),
                    expected_version=int(payload.get("expected_version") or 0),
                    actor=str(user.get("name") or user.get("open_id") or ""),
                )
                return self._drill_json_ok(request, session, data)
            except Exception as exc:
                return self._drill_error_response(exc, default_status=400)

        @app.post("/api/drills/{drill_id}/publish")
        async def drill_publish(drill_id: str, request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(request, DrillPublishRequest)
                ).to_payload()
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    self._drills.publish,
                    drill_id,
                    expected_version=int(payload.get("expected_version") or 0),
                    actor=str(user.get("name") or user.get("open_id") or ""),
                )
                return self._drill_json_ok(request, session, data)
            except Exception as exc:
                return self._drill_error_response(exc, default_status=400)

        @app.delete("/api/drills/{drill_id}")
        async def drill_delete(drill_id: str, request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                expected_version = int(
                    str(request.query_params.get("expected_version") or "0")
                )
                data = await asyncio.to_thread(
                    self._drills.delete_definition,
                    drill_id,
                    expected_version=expected_version,
                )
                return self._drill_json_ok(request, session, data)
            except Exception as exc:
                return self._drill_error_response(exc, default_status=400)

        @app.get("/api/drills/{drill_id}/execution")
        async def drill_execution_get(drill_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_drill_scope(
                    session, str(request.query_params.get("scope") or "")
                )
                definition = await asyncio.to_thread(
                    self._require_drill_visible, session, drill_id, scope
                )
                execution = await asyncio.to_thread(
                    self._drills.get_execution,
                    drill_id,
                    scope,
                    create=True,
                )
                return self._drill_json_ok(
                    request,
                    session,
                    {"drill": definition, "execution": execution},
                )
            except Exception as exc:
                return self._drill_error_response(exc, default_status=403)

        @app.put("/api/drills/{drill_id}/execution")
        async def drill_execution_save(drill_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                envelope = (
                    await self._read_model_request(
                        request,
                        DrillExecutionRequest,
                        max_bytes=2 * 1024 * 1024,
                    )
                ).to_payload()
                scope = self._authorized_drill_scope(
                    session, str(request.query_params.get("scope") or "")
                )
                execution_payload = {
                    key: value
                    for key, value in envelope.items()
                    if key != "expected_version"
                }
                definition = await asyncio.to_thread(
                    self._require_drill_visible, session, drill_id, scope
                )
                self._validate_drill_people_payload(
                    scope,
                    definition,
                    execution_payload,
                    require_complete=False,
                    require_signatures=False,
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    self._drills.save_execution,
                    drill_id,
                    scope,
                    execution_payload,
                    expected_version=int(envelope.get("expected_version") or 0),
                    actor=str(user.get("name") or user.get("open_id") or ""),
                )
                return self._drill_json_ok(request, session, data)
            except Exception as exc:
                return self._drill_error_response(exc, default_status=400)

        @app.get("/api/drills/{drill_id}/preview")
        async def drill_preview(drill_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_drill_scope(
                    session, str(request.query_params.get("scope") or "")
                )
                await asyncio.to_thread(
                    self._require_drill_visible, session, drill_id, scope
                )
                model = await asyncio.to_thread(
                    self._drills.preview_model,
                    drill_id,
                    scope,
                    str(request.query_params.get("sheet") or "record"),
                )
                return self._drill_json_ok(request, session, {"model": model})
            except Exception as exc:
                return self._drill_error_response(exc, default_status=403)

        @app.get("/api/drills/{drill_id}/print-model")
        async def drill_print_model(drill_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_drill_scope(
                    session, str(request.query_params.get("scope") or "")
                )
                await asyncio.to_thread(
                    self._require_drill_visible, session, drill_id, scope
                )
                model = await asyncio.to_thread(
                    self._drills.print_model,
                    drill_id,
                    scope,
                    str(request.query_params.get("sheet") or "record"),
                )
                return self._drill_json_ok(request, session, {"model": model})
            except Exception as exc:
                return self._drill_error_response(exc, default_status=403)

        @app.post("/api/drills/{drill_id}/generate")
        async def drill_generate(drill_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_drill_scope(
                    session, str(request.query_params.get("scope") or "")
                )
                generate_request = await self._read_model_request(
                    request, DrillGenerateRequest
                )
                definition = await asyncio.to_thread(
                    self._require_drill_visible, session, drill_id, scope
                )
                execution = await asyncio.to_thread(
                    self._drills.get_execution, drill_id, scope, create=False
                )
                self._validate_drill_people_payload(
                    scope,
                    definition,
                    execution,
                    require_complete=True,
                    require_signatures=True,
                )
                if int(execution.get("version") or 0) != int(
                    generate_request.expected_version
                ):
                    raise PortalError("演练记录已被其他人修改，请刷新后重新生成。")
                queued_execution = await asyncio.to_thread(
                    self._drills.queue_generation,
                    drill_id,
                    scope,
                    expected_version=int(generate_request.expected_version),
                )
                generation_queue = (
                    queued_execution.get("generation_queue")
                    if isinstance(queued_execution.get("generation_queue"), dict)
                    else {}
                )
                self._queue_drill_job(
                    drill_id,
                    scope,
                    generate=True,
                    expected_execution_version=int(
                        generation_queue.get("execution_version") or 0
                    ),
                )
                payload = {
                    "queued": True,
                    "drill_id": drill_id,
                    "scope": scope,
                    "execution": queued_execution,
                }
                return self._drill_json_ok(
                    request, session, payload, status_code=202
                )
            except Exception as exc:
                return self._drill_error_response(exc, default_status=400)

        @app.post("/api/drills/{drill_id}/retry-sync")
        async def drill_retry_sync(drill_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_drill_scope(
                    session, str(request.query_params.get("scope") or "")
                )
                await asyncio.to_thread(
                    self._require_drill_visible, session, drill_id, scope
                )
                if not self._queue_drill_job(drill_id, scope, generate=False):
                    raise PortalError("演练文件正在生成或同步，请勿重复提交。")
                execution = await asyncio.to_thread(
                    self._drills.get_execution, drill_id, scope, create=False
                )
                return self._drill_json_ok(
                    request,
                    session,
                    {"queued": True, "execution": execution},
                    status_code=202,
                )
            except Exception as exc:
                return self._drill_error_response(exc, default_status=400)

        @app.get("/api/drills/{drill_id}/download")
        async def drill_download(drill_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_drill_scope(
                    session, str(request.query_params.get("scope") or "")
                )
                await asyncio.to_thread(
                    self._require_drill_visible, session, drill_id, scope
                )
                path, file_name = await asyncio.to_thread(
                    self._drills.generated_file, drill_id, scope
                )

                def chunks():
                    with Path(path).open("rb") as source:
                        while True:
                            chunk = source.read(1024 * 1024)
                            if not chunk:
                                return
                            yield chunk

                return StreamingResponse(
                    chunks(),
                    media_type=(
                        "application/vnd.openxmlformats-officedocument."
                        "spreadsheetml.sheet"
                    ),
                    headers={
                        "Cache-Control": "private, no-store",
                        "Content-Disposition": (
                            "attachment; filename*=UTF-8''"
                            f"{quote(str(file_name or Path(path).name), safe='')}"
                        ),
                    },
                )
            except Exception as exc:
                return self._drill_error_response(exc, default_status=404)

        @app.get("/api/critical-guard/bootstrap")
        async def critical_guard_bootstrap(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    PortalRuntime.service.critical_guard_bootstrap,
                    allowed_scopes=PortalRuntime.auth_manager.session_scopes(session),
                    is_admin=PortalRuntime.auth_manager.is_admin(session),
                    operator_open_id=str(user.get("open_id") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/critical-guard/weather-status")
        async def critical_guard_weather_status(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                data = await asyncio.to_thread(
                    PortalRuntime.service.critical_guard_weather_status
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.post("/api/critical-guard/weather-refresh")
        async def critical_guard_weather_refresh(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = PortalRuntime.service.start_critical_guard_weather_job(
                    trigger_type="manual",
                    operator_open_id=str(user.get("open_id") or ""),
                    operator_name=str(user.get("name") or user.get("en_name") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/critical-guard/weather-pause")
        async def critical_guard_weather_pause(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(
                        request, CriticalGuardWeatherPauseRequest
                    )
                ).to_payload()
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    PortalRuntime.service.set_critical_guard_weather_query_paused,
                    paused=payload["paused"],
                    operator_open_id=str(user.get("open_id") or ""),
                    operator_name=str(user.get("name") or user.get("en_name") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/critical-guard/template")
        async def critical_guard_template_download(request: Request):
            session = self._current_session(request)
            if session is None:
                allowed = await asyncio.to_thread(
                    PortalRuntime.service.can_download_critical_guard_template,
                    task_id=str(request.query_params.get("task_id") or ""),
                    token=str(request.query_params.get("token") or ""),
                )
                if not allowed:
                    return self._auth_required_response()
            try:
                content, file_name = await asyncio.to_thread(
                    PortalRuntime.service.get_critical_guard_template_bytes
                )
                return Response(
                    content=content,
                    media_type=(
                        "application/vnd.openxmlformats-officedocument."
                        "spreadsheetml.sheet"
                    ),
                    headers={
                        "Cache-Control": "private, max-age=300",
                        "Content-Disposition": (
                            "attachment; filename*=UTF-8''"
                            f"{quote(file_name, safe='')}"
                        ),
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.get("/api/critical-guard/scope-template")
        async def critical_guard_scope_template_get(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, str(request.query_params.get("scope") or "")
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_critical_guard_scope_template,
                    scope=scope,
                    sheet_type=str(request.query_params.get("sheet_type") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        async def update_scope_template(
            request: Request,
            *,
            reset_to_default: bool,
        ):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(
                        request, CriticalGuardScopeTemplateRequest
                    )
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, str(payload.get("scope") or "")
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    PortalRuntime.service.update_critical_guard_scope_template,
                    scope=scope,
                    sheet_type=str(payload.get("sheet_type") or ""),
                    items=[
                        dict(item)
                        for item in (payload.get("items") or [])
                        if isinstance(item, dict)
                    ],
                    reset_to_default=reset_to_default,
                    expected_revision=payload.get("expected_revision"),
                    response_id=str(payload.get("response_id") or ""),
                    response_cells=dict(payload.get("cells") or {}),
                    expected_response_version=payload.get(
                        "expected_response_version"
                    ),
                    operator_open_id=str(user.get("open_id") or ""),
                    operator_name=str(user.get("name") or user.get("en_name") or ""),
                    operation_id=str(payload.get("operation_id") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.put("/api/critical-guard/scope-template")
        async def critical_guard_scope_template_save(request: Request):
            return await update_scope_template(request, reset_to_default=False)

        @app.post("/api/critical-guard/scope-template/reset")
        async def critical_guard_scope_template_reset(request: Request):
            return await update_scope_template(request, reset_to_default=True)

        @app.get("/api/critical-guard/tasks")
        async def critical_guard_tasks(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = str(request.query_params.get("scope") or "").strip()
                if request.query_params.get("desk_scopes"):
                    def read(code):
                        return PortalRuntime.service.list_critical_guard_tasks(
                            scope=self._authorized_scope_or_error(session, code), include_all=False)
                    data = await self._desk_partitions(request, session, read)
                    return self._json_ok(request, session, data)
                include_all = str(request.query_params.get("admin") or "").strip() == "1"
                if include_all:
                    if not PortalRuntime.auth_manager.is_admin(session):
                        return JSONResponse(
                            {"ok": False, "error": "只有管理员可以查看全部重保任务。"},
                            status_code=403,
                        )
                else:
                    scope = self._authorized_scope_or_error(session, scope)
                data = await asyncio.to_thread(
                    PortalRuntime.service.list_critical_guard_tasks,
                    scope=scope,
                    include_all=include_all,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/critical-guard/tasks")
        async def critical_guard_task_create(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(request, CriticalGuardTaskRequest)
                ).to_payload()
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    PortalRuntime.service.create_critical_guard_task,
                    name=str(payload.get("name") or ""),
                    sheet_types=list(payload.get("sheet_types") or []),
                    target_scopes=list(payload.get("target_scopes") or []),
                    operation_id=str(payload.get("operation_id") or ""),
                    operator_open_id=str(user.get("open_id") or ""),
                    operator_name=str(user.get("name") or user.get("en_name") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.delete("/api/critical-guard/tasks/{task_id}")
        async def critical_guard_task_delete(task_id: str, request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await audited_thread_call(
                    PortalRuntime.state_store,
                    PortalRuntime.service.delete_critical_guard_task,
                    task_id,
                    audit_domain="critical_guard",
                    audit_action="delete_task",
                    audit_operation_id=str(
                        request.query_params.get("operation_id") or ""
                    ),
                    audit_actor_open_id=str(user.get("open_id") or ""),
                    audit_actor_name=str(user.get("name") or user.get("en_name") or ""),
                    audit_metadata={"task_id": str(task_id or "")},
                    audit_remote_written_on_success=False,
                )
                if bool((data or {}).get("deleted")):
                    operation_id = str(
                        request.query_params.get("operation_id") or ""
                    ).strip()
                    self._record_deletion_audit(
                        source="网页",
                        deletion_type="删除重保任务",
                        business_type="重保任务",
                        scope="、".join(
                            str(item or "").strip()
                            for item in ((data or {}).get("target_scopes") or [])
                            if str(item or "").strip()
                        ),
                        record_name=str((data or {}).get("name") or ""),
                        actor_name=str(
                            user.get("name") or user.get("en_name") or ""
                        ),
                        actor_open_id=str(user.get("open_id") or ""),
                        local_record_id=str(task_id or ""),
                        operation_id=operation_id,
                        detail={
                            "response_count": int(
                                (data or {}).get("response_count") or 0
                            ),
                            "removed_artifact_count": int(
                                (data or {}).get("removed_artifact_count") or 0
                            ),
                        },
                    )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/critical-guard/tasks/{task_id}/archive-retry")
        async def critical_guard_archive_retry(task_id: str, request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                data = await asyncio.to_thread(
                    PortalRuntime.service.retry_critical_guard_weather_archive,
                    task_id,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/critical-guard/tasks/{task_id}")
        async def critical_guard_task_detail(task_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                is_admin_view = (
                    str(request.query_params.get("admin") or "").strip() == "1"
                    and PortalRuntime.auth_manager.is_admin(session)
                )
                scope = str(request.query_params.get("scope") or "").strip()
                if not is_admin_view:
                    scope = self._authorized_scope_or_error(session, scope)
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_critical_guard_task,
                    task_id,
                    scope=scope,
                    include_all_responses=is_admin_view,
                    operator_open_id=str(user.get("open_id") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/critical-guard/source-files")
        async def critical_guard_source_file_upload(
            request: Request,
            file: UploadFile = File(...),
            scope: str = Form(""),
            response_id: str = Form(""),
            expected_version: str = Form(""),
        ):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                normalized_scope = self._authorized_scope_or_error(session, scope)
                content = await file.read(20 * 1024 * 1024 + 1)
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    PortalRuntime.service.upload_critical_guard_scope_file,
                    response_id,
                    scope=normalized_scope,
                    file_name=str(file.filename or ""),
                    content=content,
                    expected_version=expected_version,
                    operator_open_id=str(user.get("open_id") or ""),
                    operator_name=str(user.get("name") or user.get("en_name") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)
            finally:
                with suppress(Exception):
                    await file.close()

        @app.get("/api/critical-guard/source-files/{file_id}")
        async def critical_guard_source_file_download(file_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                item = PortalRuntime.state_store.get_critical_guard_scope_file(file_id)
                if not item:
                    raise PortalError("楼栋清单文件不存在。")
                self._authorized_scope_or_error(session, str(item.get("scope") or ""))
                content, file_name = await asyncio.to_thread(
                    PortalRuntime.service.get_critical_guard_scope_file_bytes,
                    file_id,
                    allow_all_scopes=True,
                )
                return Response(
                    content=content,
                    media_type=(
                        "application/vnd.openxmlformats-officedocument."
                        "spreadsheetml.sheet"
                    ),
                    headers={
                        "Cache-Control": "private, no-store",
                        "Content-Disposition": (
                            "attachment; filename*=UTF-8''"
                            f"{quote(file_name, safe='')}"
                        ),
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.get("/api/critical-guard/source-files/{file_id}/preview")
        async def critical_guard_source_file_preview(file_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                item = PortalRuntime.state_store.get_critical_guard_scope_file(file_id)
                if not item:
                    raise PortalError("楼栋清单文件不存在。")
                self._authorized_scope_or_error(session, str(item.get("scope") or ""))
                content, _file_name = await asyncio.to_thread(
                    PortalRuntime.service.get_critical_guard_scope_file_preview_bytes,
                    file_id,
                    allow_all_scopes=True,
                )
                return Response(
                    content=content,
                    media_type="image/png",
                    headers={"Cache-Control": "private, max-age=86400"},
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.put("/api/critical-guard/responses/{response_id}")
        async def critical_guard_response_save(response_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, CriticalGuardResponseRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, str(payload.get("scope") or "")
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await asyncio.to_thread(
                    PortalRuntime.service.save_critical_guard_response,
                    response_id,
                    scope=scope,
                    cells=dict(payload.get("cells") or {}),
                    signatures=[
                        item
                        for item in (payload.get("signatures") or [])
                        if isinstance(item, dict)
                    ],
                    signature_source=str(payload.get("signature_source") or ""),
                    signature_record_id=str(payload.get("signature_record_id") or ""),
                    generate_image=bool(payload.get("generate_image")),
                    expected_version=payload.get("expected_version"),
                    operator_open_id=str(user.get("open_id") or ""),
                    operator_name=str(user.get("name") or user.get("en_name") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/critical-guard/images/{response_id}")
        async def critical_guard_image(response_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                response = PortalRuntime.state_store.get_critical_guard_response(response_id)
                if not response:
                    raise PortalError("重保检查图片不存在。")
                if not PortalRuntime.auth_manager.is_admin(session):
                    self._authorized_scope_or_error(
                        session, str(response.get("scope") or "")
                    )
                content, file_name = await asyncio.to_thread(
                    PortalRuntime.service.get_critical_guard_image_bytes,
                    response_id,
                    allow_all_scopes=True,
                )
                return Response(
                    content=content,
                    media_type="image/png",
                    headers={
                        "Cache-Control": "private, max-age=300",
                        "Content-Disposition": (
                            "inline; filename*=UTF-8''"
                            f"{quote(file_name, safe='')}"
                        ),
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.get("/api/critical-guard/workbooks/{response_id}")
        async def critical_guard_workbook(response_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                response = PortalRuntime.state_store.get_critical_guard_response(response_id)
                if not response:
                    raise PortalError("重保检查原表不存在。")
                if not PortalRuntime.auth_manager.is_admin(session):
                    self._authorized_scope_or_error(
                        session, str(response.get("scope") or "")
                    )
                content, file_name = await asyncio.to_thread(
                    PortalRuntime.service.get_critical_guard_workbook_bytes,
                    response_id,
                    allow_all_scopes=True,
                )
                return Response(
                    content=content,
                    media_type=(
                        "application/vnd.openxmlformats-officedocument."
                        "spreadsheetml.sheet"
                    ),
                    headers={
                        "Cache-Control": "private, no-store",
                        "Content-Disposition": (
                            "attachment; filename*=UTF-8''"
                            f"{quote(file_name, safe='')}"
                        ),
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.get("/api/critical-guard/tasks/{task_id}/download")
        async def critical_guard_download(task_id: str, request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                content, file_name, _count = await asyncio.to_thread(
                    PortalRuntime.service.download_critical_guard_sheet_images,
                    task_id,
                    sheet_type=str(request.query_params.get("sheet_type") or ""),
                )
                return Response(
                    content=content,
                    media_type="application/zip",
                    headers={
                        "Content-Disposition": (
                            "attachment; filename*=UTF-8''"
                            f"{quote(file_name, safe='')}"
                        )
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/events/monthly")
        async def events_monthly(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                month = str(request.query_params.get("month") or "").strip()
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_event_monthly_snapshot,
                    scope=scope,
                    month=month,
                    date_field=str(request.query_params.get("date_field") or "").strip(),
                    **profession_query(PortalRuntime.auth_manager, session,
                    view=request.query_params.get("profession_view")),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/events/overview")
        async def events_overview(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                month = str(request.query_params.get("month") or "").strip()
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_event_monthly_overview,
                    month=month,
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.post("/api/events/refresh")
        async def events_refresh(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                month = str(request.query_params.get("month") or "").strip()
                refresh_result = PortalRuntime.start_event_month_refresh(month)
                refresh_result["scope"] = scope
                return self._json_ok(request, session, refresh_result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/events/transfer-repair")
        async def events_transfer_repair(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, EventTransferRepairRequest)
                ).to_payload()
                self._authorized_scope_or_error(session, payload.get("scope") or "ALL")
                data = await asyncio.to_thread(
                    PortalRuntime.service.mark_event_transferred_to_repair,
                    record_id=str(payload.get("record_id") or ""),
                    month=str(payload.get("month") or ""),
                    refresh_snapshot=False,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/repair-management/event-candidates")
        async def repair_management_event_candidates(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                month = str(request.query_params.get("month") or "").strip()
                query = str(request.query_params.get("q") or "").strip()
                try:
                    limit = int(request.query_params.get("limit") or 50)
                except ValueError:
                    limit = 50
                data = await asyncio.to_thread(
                    PortalRuntime.service.list_repair_management_event_candidates,
                    **profession_query(PortalRuntime.auth_manager, session),
                    scope=scope,
                    month=month,
                    query=query,
                    limit=limit,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/repair-management/event-prefill")
        async def repair_management_event_prefill(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.repair_management_event_prefill,
                    **profession_query(PortalRuntime.auth_manager, session),
                    scope=scope,
                    record_id=str(request.query_params.get("record_id") or ""),
                    month=str(request.query_params.get("month") or ""),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/workbench/repair-event-candidates")
        async def workbench_repair_event_candidates(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                try:
                    limit = int(request.query_params.get("limit") or 100)
                except ValueError:
                    limit = 100
                data = await asyncio.to_thread(
                    PortalRuntime.service.list_repair_notice_event_candidates,
                    **profession_query(PortalRuntime.auth_manager, session),
                    scope=scope,
                    query=str(request.query_params.get("q") or ""),
                    limit=limit,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/workbench/repair-event-prefill")
        async def workbench_repair_event_prefill(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.repair_management_notice_prefill,
                    str(
                        request.query_params.get("repair_management_record_id")
                        or ""
                    ),
                    scope=scope,
                )
                professions = session_engineer_professions(PortalRuntime.auth_manager, session)
                if not professional_record_visible(professions, data.get('source_record') or data):
                    raise PortalError('当前专业无权查看该维修项目。')
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/workbench/repair-event-bind")
        async def workbench_repair_event_bind(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(
                        request,
                        RepairNoticeEventBindRequest,
                    )
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session,
                    payload.get("scope") or "ALL",
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.bind_repair_notice_event,
                    source_record_id=str(payload.get("source_record_id") or ""),
                    event_record_id=str(payload.get("event_record_id") or ""),
                    candidate_project_record_id=str(
                        payload.get("candidate_project_record_id") or ""
                    ),
                    active_item_id=str(payload.get("active_item_id") or ""),
                    target_record_id=str(payload.get("target_record_id") or ""),
                    scope=scope,
                )
                PortalRuntime.clear_payload_cache()
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/repair-management/repair-candidates")
        async def repair_management_repair_candidates(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                try:
                    limit = int(request.query_params.get("limit") or 80)
                except ValueError:
                    limit = 80
                data = await asyncio.to_thread(
                    PortalRuntime.service.list_repair_management_repair_candidates,
                    **profession_query(PortalRuntime.auth_manager, session),
                    scope=scope,
                    event_record_id=str(request.query_params.get("event_record_id") or ""),
                    month=str(request.query_params.get("month") or ""),
                    query=str(request.query_params.get("q") or ""),
                    limit=limit,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/repair-management/cmdb-candidates")
        async def repair_management_cmdb_candidates(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                try:
                    limit = int(request.query_params.get("limit") or 160)
                except ValueError:
                    limit = 160
                data = await asyncio.to_thread(
                    PortalRuntime.service.list_repair_management_cmdb_candidates,
                    scope=scope,
                    query=str(request.query_params.get("q") or ""),
                    limit=limit,
                )
                data["can_force_refresh"] = PortalRuntime.auth_manager.is_admin(session)
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/repair-management/ledger-candidates")
        async def repair_ledger_candidates(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                from lan_bitable_template_portal import repair_ledger
                from lan_bitable_template_portal.repair_ledger_catalog import FILTER_FIELDS
                scope = self._authorized_scope_or_error(session, request.query_params.get("scope") or "ALL")
                data = await asyncio.to_thread(
                    repair_ledger.candidates, PortalRuntime.service, scope=scope,
                    query=str(request.query_params.get("q") or ""),
                    filters={field: request.query_params.get(field, "") for field in FILTER_FIELDS},
                    page=max(1, int(request.query_params.get("page") or 1)),
                )
                data["can_force_refresh"] = PortalRuntime.auth_manager.is_admin(session)
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/repair-management/ledger-cache/refresh")
        async def repair_ledger_refresh(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                from lan_bitable_template_portal import repair_ledger
                data = await asyncio.to_thread(repair_ledger.start_refresh, PortalRuntime.service)
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.get("/api/repair-management/cmdb-cache/status")
        async def repair_management_cmdb_cache_status(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                data = await asyncio.to_thread(
                    PortalRuntime.service.repair_management_cmdb_cache_status
                )
                data["can_force_refresh"] = PortalRuntime.auth_manager.is_admin(session)
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.post("/api/repair-management/cmdb-cache/refresh")
        async def repair_management_cmdb_cache_refresh(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                data = await asyncio.to_thread(
                    PortalRuntime.service.start_repair_management_cmdb_cache_refresh
                )
                data["can_force_refresh"] = True
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.get("/api/repair-management/people")
        async def repair_management_people(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                try:
                    limit = int(request.query_params.get("limit") or 80)
                except ValueError:
                    limit = 80
                data = await asyncio.to_thread(
                    PortalRuntime.service.list_repair_followup_people,
                    scope=scope,
                    query=str(request.query_params.get("q") or ""),
                    limit=limit,
                    refresh=str(
                        request.query_params.get("refresh") or ""
                    ).lower()
                    in {"1", "true", "yes"},
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.api_route("/api/repair-management/operations/{operation_id}", methods=["GET", "POST"])
        async def repair_operation_status(request: Request, operation_id: str):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                operation = await asyncio.to_thread(PortalRuntime.state_store.get_repair_management_operation, operation_id)
                if not operation:
                    return JSONResponse({"ok": False, "error": "尚未收到该提交，请继续核验。"}, status_code=404)
                self._authorized_scope_or_error(session, operation.get("scope") or "ALL")
                data = await asyncio.to_thread(PortalRuntime.service.repair_operation_status, operation_id,
                                              recover=request.method == "POST")
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/repair-management/followups")
        async def repair_management_followups(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                try:
                    limit = int(request.query_params.get("limit") or 100)
                except ValueError:
                    limit = 100
                try:
                    offset = int(request.query_params.get("offset") or 0)
                except ValueError:
                    offset = 0
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_repair_followup_records,
                    **profession_query(PortalRuntime.auth_manager, session,
                    view=request.query_params.get("profession_view")),
                    summary_record_id=str(
                        request.query_params.get("summary_record_id") or ""
                    ),
                    scope=scope,
                    query=str(request.query_params.get("q") or ""),
                    limit=limit,
                    offset=offset,
                    focus_record_id=str(
                        request.query_params.get("focus_record_id") or ""
                    ),
                    force_refresh=str(
                        request.query_params.get("refresh") or ""
                    ).lower()
                    in {"1", "true", "yes"},
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/repair-management/followup-bind-candidates")
        async def repair_management_followup_bind_candidates(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                try:
                    limit = int(request.query_params.get("limit") or 200)
                except ValueError:
                    limit = 200
                data = await asyncio.to_thread(
                    PortalRuntime.service.list_repair_followup_bind_candidates,
                    **profession_query(PortalRuntime.auth_manager, session),
                    summary_record_id=str(
                        request.query_params.get("summary_record_id") or ""
                    ),
                    scope=scope,
                    query=str(request.query_params.get("q") or ""),
                    limit=limit,
                    force_refresh=str(
                        request.query_params.get("refresh") or ""
                    ).lower()
                    in {"1", "true", "yes"},
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/repair-management/followups/bind")
        async def repair_management_followup_bind(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, RepairFollowupBindRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await audited_thread_call(
                    PortalRuntime.state_store,
                    PortalRuntime.service.bind_repair_followup_records,
                    audit_domain="repair",
                    audit_action="bind_followups",
                    audit_scope=scope,
                    audit_actor_open_id=str(user.get("open_id") or ""),
                    audit_actor_name=str(user.get("name") or user.get("en_name") or ""),
                    audit_summary_record_id=str(payload.get("summary_record_id") or ""),
                    audit_related_record_ids=payload.get("followup_record_ids") or [],
                    audit_remote_written_on_success=True,
                    summary_record_id=str(
                        payload.get("summary_record_id") or ""
                    ),
                    followup_record_ids=payload.get("followup_record_ids") or [],
                    scope=scope,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/repair-management/followups")
        async def repair_management_followup_create(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, RepairFollowupRecordRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await audited_thread_call(
                    PortalRuntime.state_store,
                    PortalRuntime.service.create_repair_followup_record,
                    audit_domain="repair",
                    audit_action="create_followup",
                    audit_operation_id=str(payload.get("operation_id") or ""),
                    audit_scope=scope,
                    audit_actor_open_id=str(user.get("open_id") or ""),
                    audit_actor_name=str(user.get("name") or user.get("en_name") or ""),
                    audit_summary_record_id=str(payload.get("summary_record_id") or ""),
                    audit_remote_written_on_success=True,
                    summary_record_id=str(payload.get("summary_record_id") or ""),
                    fields=payload.get("fields") or {},
                    cmdb_record_ids=payload.get("cmdb_record_ids"),
                    ledger_device_ids=payload.get("ledger_device_ids"),
                    operation_id=str(payload.get("operation_id") or ""),
                    scope=scope,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.put("/api/repair-management/followups/{record_id}")
        async def repair_management_followup_update(record_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, RepairFollowupRecordRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await audited_thread_call(
                    PortalRuntime.state_store,
                    PortalRuntime.service.update_repair_followup_record,
                    record_id,
                    audit_domain="repair",
                    audit_action="update_followup",
                    audit_operation_id=str(payload.get("operation_id") or ""),
                    audit_scope=scope,
                    audit_actor_open_id=str(user.get("open_id") or ""),
                    audit_actor_name=str(user.get("name") or user.get("en_name") or ""),
                    audit_target_record_id=record_id,
                    audit_summary_record_id=str(payload.get("summary_record_id") or ""),
                    audit_remote_written_on_success=True,
                    summary_record_id=str(payload.get("summary_record_id") or ""),
                    fields=payload.get("fields") or {},
                    cmdb_record_ids=payload.get("cmdb_record_ids"),
                    ledger_device_ids=payload.get("ledger_device_ids"),
                    operation_id=str(payload.get("operation_id") or ""),
                    expected_version=str(payload.get("expected_version") or ""),
                    scope=scope,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.delete("/api/repair-management/followups/{record_id}")
        async def repair_management_followup_delete(record_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                operation_id = str(request.query_params.get("operation_id") or "")
                summary_record_id = str(
                    request.query_params.get("summary_record_id") or ""
                )
                data = await audited_thread_call(
                    PortalRuntime.state_store,
                    PortalRuntime.service.delete_repair_followup_record,
                    record_id,
                    audit_domain="repair",
                    audit_action="delete_followup",
                    audit_operation_id=operation_id,
                    audit_scope=scope,
                    audit_actor_open_id=str(user.get("open_id") or ""),
                    audit_actor_name=str(user.get("name") or user.get("en_name") or ""),
                    audit_target_record_id=record_id,
                    audit_summary_record_id=summary_record_id,
                    audit_remote_written_on_success=True,
                    summary_record_id=summary_record_id,
                    operation_id=operation_id,
                    expected_version=str(
                        request.query_params.get("expected_version") or ""
                    ),
                    scope=scope,
                )
                if bool((data or {}).get("deleted")):
                    self._record_deletion_audit(
                        source="网页",
                        deletion_type="删除维修跟进记录",
                        business_type="维修跟进",
                        scope=scope,
                        record_name=str((data or {}).get("record_name") or ""),
                        actor_name=str(
                            user.get("name") or user.get("en_name") or ""
                        ),
                        actor_open_id=str(user.get("open_id") or ""),
                        target_record_id=str(record_id or ""),
                        local_record_id=str(summary_record_id or ""),
                        remote_deleted=True,
                        operation_id=operation_id,
                        detail={
                            "summary_record_id": summary_record_id,
                            "summary_sync_pending": bool(
                                (data or {}).get("summary_sync_pending")
                            ),
                        },
                    )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/repair-management/prefill")
        async def repair_management_prefill(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, RepairManagementPrefillRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.repair_management_combined_prefill,
                    scope=scope,
                    event_record_id=str(payload.get("source_event_id") or ""),
                    repair_record_ids=payload.get("source_repair_ids") or [],
                    month=str(payload.get("source_month") or ""),
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/repair-management/overview")
        async def repair_management_overview(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                allowed_options = PortalRuntime.auth_manager.filter_scope_options(
                    SCOPE_OPTIONS,
                    session,
                )
                allowed_scopes = [
                    str(option.get("value") or "").strip()
                    for option in allowed_options
                    if str(option.get("value") or "").strip()
                ]
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_repair_management_scope_overview,
                    scopes=allowed_scopes,
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/repair-management/status")
        async def repair_management_status(request: Request):
            session = await asyncio.to_thread(self._current_session, request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                try:
                    limit = int(request.query_params.get("limit") or 100)
                except ValueError:
                    limit = 100
                try:
                    offset = int(request.query_params.get("offset") or 0)
                except ValueError:
                    offset = 0
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_repair_management_status,
                    scope=scope,
                    query=str(request.query_params.get("q") or ""),
                    state=str(request.query_params.get("state") or "all"),
                    period=str(request.query_params.get("period") or "all"),
                    limit=limit,
                    offset=offset,
                    force_refresh=str(
                        request.query_params.get("refresh") or ""
                    ).lower()
                    in {"1", "true", "yes"},
                    **profession_query(PortalRuntime.auth_manager, session,
                    view=request.query_params.get("profession_view")),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/repair-management/records")
        async def repair_management_records(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                query = str(request.query_params.get("q") or "").strip()
                try:
                    limit = int(request.query_params.get("limit") or 200)
                except ValueError:
                    limit = 200
                try:
                    offset = int(request.query_params.get("offset") or 0)
                except ValueError:
                    offset = 0
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_repair_management_records,
                    scope=request.query_params.get("scope") or "ALL",
                    query=query,
                    state=str(request.query_params.get("state") or "all"),
                    period=str(request.query_params.get("period") or "all"),
                    limit=limit,
                    offset=offset,
                    focus_record_id=str(
                        request.query_params.get("focus_record_id") or ""
                    ),
                    force_refresh=str(
                        request.query_params.get("refresh") or ""
                    ).lower()
                    in {"1", "true", "yes"},
                    summary_only=str(
                        request.query_params.get("summary_only") or ""
                    ).lower()
                    in {"1", "true", "yes"},
                    **profession_query(PortalRuntime.auth_manager, session,
                    view=request.query_params.get("profession_view")),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/repair-management/health")
        async def repair_management_health(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_repair_management_health,
                    scope=scope,
                    include_integrity=str(
                        request.query_params.get("integrity") or "1"
                    ).lower()
                    not in {"0", "false", "no"},
                )
                data["can_repair"] = PortalRuntime.auth_manager.is_admin(session)
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/repair-management/failures")
        async def repair_management_failures(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.list_repair_management_failures,
                    scope=scope,
                )
                data["can_reconcile"] = PortalRuntime.auth_manager.is_admin(session)
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/repair-management/integration-check")
        async def repair_management_integration_check(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(request, RepairScopeRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.check_repair_management_integration,
                    scope=scope,
                )
                data["can_reconcile"] = True
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/repair-management/reconcile")
        async def repair_management_reconcile(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(request, RepairScopeRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.reconcile_repair_management_remote,
                    scope=scope,
                )
                PortalRuntime.clear_payload_cache()
                self._clear_read_cache()
                data["can_reconcile"] = True
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/repair-management/integrity")
        async def repair_management_integrity(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_repair_management_integrity,
                    scope=scope,
                    force_refresh=str(
                        request.query_params.get("refresh") or ""
                    ).lower()
                    in {"1", "true", "yes"},
                )
                data["can_repair"] = PortalRuntime.auth_manager.is_admin(session)
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/repair-management/integrity/repair")
        async def repair_management_integrity_repair(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(request, RepairScopeRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.start_repair_management_integrity_repair,
                    scope=scope,
                )
                data["can_repair"] = True
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/repair-management/sync-retry-all")
        async def repair_management_sync_retry_all(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, RepairScopeRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.retry_all_repair_management_sync,
                    scope=scope,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/repair-management/stream")
        async def repair_management_stream(request: Request):
            return StreamingResponse(
                self._repair_management_stream(request),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-store",
                    "X-Accel-Buffering": "no",
                },
            )

        @app.get("/api/repair-management/changes")
        async def repair_management_changes(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                try:
                    after_id = max(
                        0,
                        int(request.query_params.get("after_id") or 0),
                    )
                except ValueError:
                    after_id = 0
                try:
                    limit = max(
                        1,
                        min(
                            200,
                            int(request.query_params.get("limit") or 100),
                        ),
                    )
                except ValueError:
                    limit = 100
                latest_cursor = await asyncio.to_thread(
                    PortalRuntime.state_store.latest_repair_management_change_id
                )
                cursor_reset = after_id > latest_cursor
                effective_after_id = latest_cursor if cursor_reset else after_id
                changes = await asyncio.to_thread(
                    PortalRuntime.service.list_repair_management_changes,
                    scope=scope,
                    after_id=effective_after_id,
                    limit=limit,
                )
                cursor = max(
                    [effective_after_id]
                    + [int(item.get("id") or 0) for item in changes]
                )
                return self._json_ok(
                    request,
                    session,
                    {
                        "cursor": cursor,
                        "latest_cursor": latest_cursor,
                        "cursor_reset": cursor_reset,
                        "changes": changes,
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/repair-management/records/{record_id}")
        async def repair_management_record_detail(record_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_repair_management_record,
                    record_id,
                    scope=scope,
                    force_refresh=str(
                        request.query_params.get("refresh") or ""
                    ).lower()
                    in {"1", "true", "yes"},
                    **profession_query(PortalRuntime.auth_manager, session,
                    view=request.query_params.get("profession_view")),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.get("/api/repair-management/sync-status")
        async def repair_management_sync_status(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.get_repair_management_sync_status,
                    str(request.query_params.get("summary_record_id") or ""),
                    scope=scope,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/repair-management/sync-retry")
        async def repair_management_sync_retry(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, RepairSyncRetryRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                data = await asyncio.to_thread(
                    PortalRuntime.service.retry_repair_management_sync,
                    str(payload.get("summary_record_id") or ""),
                    operation_id=str(payload.get("operation_id") or ""),
                    scope=scope,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/repair-management/records")
        async def repair_management_record_create(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, RepairManagementRecordRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await audited_thread_call(
                    PortalRuntime.state_store,
                    PortalRuntime.service.create_repair_management_record,
                    payload.get("fields") if isinstance(payload.get("fields"), dict) else {},
                    audit_domain="repair",
                    audit_action="create_project",
                    audit_operation_id=str(payload.get("operation_id") or ""),
                    audit_scope=scope,
                    audit_actor_open_id=str(user.get("open_id") or ""),
                    audit_actor_name=str(user.get("name") or user.get("en_name") or ""),
                    audit_source_record_id=str(payload.get("source_event_id") or ""),
                    audit_related_record_ids=payload.get("source_repair_ids") or [],
                    audit_remote_written_on_success=True,
                    operation_id=str(payload.get("operation_id") or ""),
                    source_event_id=str(payload.get("source_event_id") or ""),
                    source_repair_ids=payload.get("source_repair_ids") or [],
                    source_month=str(payload.get("source_month") or ""),
                    scope=str(payload.get("scope") or "ALL"),
                )
                PortalRuntime.clear_payload_cache()
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.put("/api/repair-management/records/{record_id}")
        async def repair_management_record_update(record_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, RepairManagementRecordRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = await audited_thread_call(
                    PortalRuntime.state_store,
                    PortalRuntime.service.update_repair_management_record,
                    record_id,
                    payload.get("fields") if isinstance(payload.get("fields"), dict) else {},
                    audit_domain="repair",
                    audit_action="update_project",
                    audit_operation_id=str(payload.get("operation_id") or ""),
                    audit_scope=scope,
                    audit_actor_open_id=str(user.get("open_id") or ""),
                    audit_actor_name=str(user.get("name") or user.get("en_name") or ""),
                    audit_target_record_id=record_id,
                    audit_source_record_id=str(payload.get("source_event_id") or ""),
                    audit_related_record_ids=payload.get("source_repair_ids") or [],
                    audit_remote_written_on_success=True,
                    source_event_id=str(payload.get("source_event_id") or ""),
                    source_repair_ids=payload.get("source_repair_ids") or [],
                    replace_source_relations=bool(
                        payload.get("replace_source_relations")
                    ),
                    source_month=str(payload.get("source_month") or ""),
                    operation_id=str(payload.get("operation_id") or ""),
                    expected_version=str(payload.get("expected_version") or ""),
                    scope=str(payload.get("scope") or "ALL"),
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.delete("/api/repair-management/records/{record_id}")
        async def repair_management_record_delete(record_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                operation_id = str(
                    request.query_params.get("operation_id") or ""
                ).strip()
                data = await audited_thread_call(
                    PortalRuntime.state_store,
                    PortalRuntime.service.delete_repair_management_record,
                    record_id,
                    audit_domain="repair",
                    audit_action="delete_project",
                    audit_operation_id=operation_id,
                    audit_scope=scope,
                    audit_actor_open_id=str(user.get("open_id") or ""),
                    audit_actor_name=str(user.get("name") or user.get("en_name") or ""),
                    audit_target_record_id=record_id,
                    audit_remote_written_on_success=True,
                    scope=request.query_params.get("scope") or "ALL",
                )
                if bool((data or {}).get("deleted")):
                    PortalRuntime.clear_payload_cache()
                    self._record_deletion_audit(
                        source="网页",
                        deletion_type="删除维修项目",
                        business_type="维修单",
                        scope=scope,
                        record_name=str((data or {}).get("record_name") or ""),
                        actor_name=str(
                            user.get("name") or user.get("en_name") or ""
                        ),
                        actor_open_id=str(user.get("open_id") or ""),
                        target_record_id=str(record_id or ""),
                        remote_deleted=True,
                        operation_id=operation_id,
                        detail={
                            "deleted_followup_count": int(
                                (data or {}).get("deleted_followup_count") or 0
                            ),
                            "deleted_followup_ids": list(
                                (data or {}).get("deleted_followup_ids") or []
                            ),
                        },
                    )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/handover-links")
        async def handover_links(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                from lan_bitable_template_portal.handover_review_read import links_for_request
                data = links_for_request(PortalRuntime.auth_manager, PortalRuntime.service, session,
                                         config_view=request.query_params.get("view") == "config")
                if data is None:
                    return JSONResponse({"ok": False, "error": "当前账号没有此交接班权限。"}, status_code=403)
                response = self._json_ok(request, session, data)
                response.headers["Cache-Control"] = "private, no-store"
                return response
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.get("/api/auth/permissions")
        def auth_permissions(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                data = PortalRuntime.auth_manager.management_permissions_payload((session.get('user') or {}).get('open_id'))
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.get("/api/auth/permission-directory")
        def permission_directory(
            request: Request,
            q: str = "",
            refresh: bool = False,
        ):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                data = self._account_directory().permission_people(force_refresh=bool(refresh), query=q)
                actor_id = (session.get('user') or {}).get('open_id')
                auth = PortalRuntime.auth_manager
                with auth.account_listing_read():
                    data['items'] = [item for item in data.get('items', []) if auth.can_manage_account(actor_id, item.get('open_id'))]
                    permissions = auth.get_permissions_payload()
                data.update(total=len(data['items']), returned=len(data['items']), selectable_total=sum(bool(item.get('selectable')) for item in data['items']))
                permission_by_open_id = {
                    str(item.get("open_id") or "").strip(): item
                    for item in permissions.get("users") or []
                    if str(item.get("open_id") or "").strip()
                    and item.get("enabled") is not False
                }
                for item in data.get("items") or []:
                    current = permission_by_open_id.get(
                        str(item.get("open_id") or "").strip(),
                        {},
                    )
                    authorized_scopes = {
                        str(scope or "").strip()
                        for scope in current.get("scopes") or []
                        if str(scope or "").strip()
                    }
                    item["authorized_scopes"] = [
                        scope for scope in BUILDING_SCOPE_CODES if scope in authorized_scopes
                    ]
                    item["authorized_scope_labels"] = [
                        PortalRuntime.auth_manager.scope_label(scope)
                        for scope in item["authorized_scopes"]
                    ]
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.get("/api/auth/permission-requests/current")
        async def current_permission_request(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            user = session.get("user") if isinstance(session.get("user"), dict) else {}
            permission_request = PortalRuntime.auth_manager.get_current_permission_request(
                str(user.get("open_id") or ""), str(request.query_params.get("request_id") or "")
            )
            return self._json_ok(request, session, {"request": permission_request or None})

        @app.get("/api/auth/permission-requests/admin")
        async def admin_permission_requests(
            request: Request,
            status: str = "pending",
            limit: int = 100,
        ):
            admin_response, session = self._require_permission_reviewer_response(request)
            if admin_response is not None:
                return admin_response
            try:
                items = await asyncio.to_thread(PortalRuntime.auth_manager.list_permission_requests_for_admin,
                    status=status,
                    limit=limit,
                    reviewer_id=(session.get('user') or {}).get('open_id') or '',
                )
                return self._json_ok(request, session, {"items": items})
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.post("/api/auth/permission-requests/bulk-approve")
        async def bulk_approve_permission_requests(request: Request):
            admin_response, session = self._require_permission_reviewer_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(
                        request, PermissionRequestBulkReviewRequest
                    )
                ).to_payload()
                actor = session.get("user") if isinstance(session.get("user"), dict) else {}
                actor_open_id = str(actor.get("open_id") or "")
                actor_name = str(actor.get("name") or actor.get("en_name") or "管理员")
                request_ids = [
                    str(item or "").strip()
                    for item in (payload.get("request_ids") or [])
                    if str(item or "").strip()
                ]
                scopes_by_request_id = payload.get("scopes_by_request_id") or {}
                items: list[dict] = []
                failed: list[dict] = []
                for request_id in dict.fromkeys(request_ids):
                    try:
                        result = await asyncio.to_thread(PortalRuntime.auth_manager.approve_permission_request,
                            request_id,
                            scopes=scopes_by_request_id.get(request_id) or [],
                            updated_by=actor_open_id,
                        )
                        notice = self._queue_permission_review_result(
                            result.get("request") or {},
                            approved=True,
                            actor_name=actor_name,
                        )
                        item = dict(result.get("request") or {})
                        item["notification"] = notice
                        items.append(item)
                    except Exception as exc:
                        failed.append({"request_id": request_id, "error": str(exc)})
                self._clear_read_cache(("auth_status",))
                return self._json_ok(
                    request,
                    session,
                    {"items": items, "failed": failed},
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/auth/permission-requests/bulk-reject")
        async def bulk_reject_permission_requests(request: Request):
            admin_response, session = self._require_permission_reviewer_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(
                        request, PermissionRequestBulkReviewRequest
                    )
                ).to_payload()
                actor = session.get("user") if isinstance(session.get("user"), dict) else {}
                actor_open_id = str(actor.get("open_id") or "")
                actor_name = str(actor.get("name") or actor.get("en_name") or "管理员")
                request_ids = [
                    str(item or "").strip()
                    for item in (payload.get("request_ids") or [])
                    if str(item or "").strip()
                ]
                items: list[dict] = []
                failed: list[dict] = []
                reason = str(payload.get("reason") or "").strip()
                for request_id in dict.fromkeys(request_ids):
                    try:
                        item = await asyncio.to_thread(PortalRuntime.auth_manager.reject_permission_request,
                            request_id,
                            reason=reason,
                            updated_by=actor_open_id,
                        )
                        notice = self._queue_permission_review_result(
                            item,
                            approved=False,
                            actor_name=actor_name,
                            reason=reason,
                        )
                        item = dict(item)
                        item["notification"] = notice
                        items.append(item)
                    except Exception as exc:
                        failed.append({"request_id": request_id, "error": str(exc)})
                self._clear_read_cache(("auth_status",))
                return self._json_ok(
                    request,
                    session,
                    {"items": items, "failed": failed},
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/auth/permission-requests/{request_id}/approve")
        async def approve_permission_request(request_id: str, request: Request):
            admin_response, session = self._require_permission_reviewer_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(request, PermissionRequestReviewRequest)
                ).to_payload()
                actor = session.get("user") if isinstance(session.get("user"), dict) else {}
                actor_name = str(actor.get("name") or actor.get("en_name") or "管理员")
                result = await asyncio.to_thread(PortalRuntime.auth_manager.approve_permission_request,
                    request_id,
                    scopes=payload.get("scopes") or [],
                    updated_by=str(actor.get("open_id") or ""),
                )
                notice = self._queue_permission_review_result(
                    result.get("request") or {},
                    approved=True,
                    actor_name=actor_name,
                )
                self._clear_read_cache(("auth_status",))
                return self._json_ok(
                    request,
                    session,
                    {
                        "request": result.get("request") or {},
                        "notification": notice,
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/auth/permission-requests/{request_id}/reject")
        async def reject_permission_request(request_id: str, request: Request):
            admin_response, session = self._require_permission_reviewer_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(request, PermissionRequestReviewRequest)
                ).to_payload()
                actor = session.get("user") if isinstance(session.get("user"), dict) else {}
                actor_name = str(actor.get("name") or actor.get("en_name") or "管理员")
                item = await asyncio.to_thread(PortalRuntime.auth_manager.reject_permission_request,
                    request_id,
                    reason=str(payload.get("reason") or ""),
                    updated_by=str(actor.get("open_id") or ""),
                )
                notice = self._queue_permission_review_result(
                    item,
                    approved=False,
                    actor_name=actor_name,
                    reason=str(payload.get("reason") or ""),
                )
                self._clear_read_cache(("auth_status",))
                return self._json_ok(
                    request,
                    session,
                    {"request": item, "notification": notice},
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/polling-sops")
        async def polling_sops_list(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or ""
                )
                work_type = str(
                    request.query_params.get("work_type") or "polling"
                ).strip()
                items = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().list_sops,
                    scope,
                    work_type,
                )
                return self._json_ok(request, session, {"items": items})
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.post("/api/polling-sops/refresh")
        async def polling_sops_refresh(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = await self._read_json_request(request, max_bytes=4096)
                try:
                    scope = self._authorized_scope_or_error(session, payload.get("scope") or "")
                except Exception as exc:
                    return self._portal_error_response(exc, default_status=403)
                result = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().refresh_sops,
                    scope, str(payload.get("work_type") or "polling"),
                )
                return self._json_ok(request, session, result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/polling-sops")
        async def polling_sops_create(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, PollingSopRequest)
                ).to_payload()
                payload["scope"] = self._authorized_scope_or_error(
                    session, payload.get("scope") or ""
                )
                payload["sop_id"] = ""
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                item = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().save_sop,
                    payload,
                    actor_open_id=str(user.get("open_id") or ""),
                )
                return self._json_ok(request, session, item)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.put("/api/polling-sops/{sop_id}")
        async def polling_sops_update(sop_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, PollingSopRequest)
                ).to_payload()
                existing_sop = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().get_sop,
                    sop_id,
                )
                payload["scope"] = self._authorized_scope_or_error(
                    session, existing_sop.get("scope") or ""
                )
                payload["sop_id"] = sop_id
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                item = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().save_sop,
                    payload,
                    actor_open_id=str(user.get("open_id") or ""),
                )
                return self._json_ok(request, session, item)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.delete("/api/polling-sops/{sop_id}")
        async def polling_sops_delete(sop_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                existing_sop = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().get_sop,
                    sop_id,
                )
                self._authorized_scope_or_error(
                    session, existing_sop.get("scope") or ""
                )
                item = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().delete_sop,
                    sop_id,
                    expected_version=int(
                        str(request.query_params.get("expected_version") or "0") or 0
                    ),
                )
                return self._json_ok(request, session, item)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/workbench/polling-delay-status")
        async def workbench_polling_delay_status(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            group_id = str(request.query_params.get("group_id") or "").strip()
            try:
                group = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().get_group, group_id
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)
            try:
                self._authorized_scope_or_error(session, str(group.get("scope") or ""))
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)
            try:
                return self._json_ok(request, session, {
                    **PortalRuntime.polling_work_orders().end_delay_status(group),
                    "state": str(group.get("state") or ""),
                    "sop_name": group.get("sop_name", ""),
                    "binding_id": group.get("binding_id", ""),
                    "binding_error": group.get("last_error", "") if group.get("state") == "binding_pending" else "",
                    **PortalRuntime.polling_work_orders().management_status(group),
                })
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/polling-sops/{sop_id}/attachments")
        async def polling_sop_attachment_upload(
            sop_id: str,
            request: Request,
            file: UploadFile = File(...),
            expected_version: int = Form(...),
        ):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                existing_sop = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().get_sop,
                    sop_id,
                )
                self._authorized_scope_or_error(
                    session, existing_sop.get("scope") or ""
                )
                if file.size is not None and file.size > POLLING_SOP_MAX_FILE_BYTES:
                    raise PortalError("SOP 单个附件不能超过 200MB。")
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                item = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().add_sop_attachment,
                    sop_id,
                    file_name=str(file.filename or "attachment.bin"),
                    content=file.file,
                    expected_version=expected_version,
                    actor_open_id=str(user.get("open_id") or ""),
                )
                return self._json_ok(request, session, item)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)
            finally:
                with suppress(Exception):
                    await file.close()

        @app.get("/api/polling-sops/{sop_id}/attachments/{attachment_id}")
        async def polling_sop_attachment_download(
            sop_id: str,
            attachment_id: str,
            request: Request,
        ):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                existing_sop = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().get_sop,
                    sop_id,
                )
                self._authorized_scope_or_error(
                    session, existing_sop.get("scope") or ""
                )
                path, file_name = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().get_sop_attachment_path,
                    sop_id,
                    attachment_id,
                )
                return FileResponse(
                    path=path,
                    media_type="application/octet-stream",
                    headers={
                        "Cache-Control": "private, no-store",
                        "Content-Disposition": (
                            f"attachment; filename*=UTF-8''{quote(file_name, safe='')}"
                        ),
                        "X-Content-Type-Options": "nosniff",
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.delete("/api/polling-sops/{sop_id}/attachments/{attachment_id}")
        async def polling_sop_attachment_delete(
            sop_id: str,
            attachment_id: str,
            request: Request,
        ):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                existing_sop = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().get_sop,
                    sop_id,
                )
                self._authorized_scope_or_error(
                    session, existing_sop.get("scope") or ""
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                item = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().delete_sop_attachment,
                    sop_id,
                    attachment_id,
                    expected_version=int(
                        str(request.query_params.get("expected_version") or "0") or 0
                    ),
                    actor_open_id=str(user.get("open_id") or ""),
                )
                return self._json_ok(request, session, item)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/polling-work-order")
        async def polling_work_order_page(request: Request):
            from lan_bitable_template_portal.lighthouse_widget import inject_lighthouse_widget
            html_body = await asyncio.to_thread(inject_lighthouse_widget, render_polling_work_order_page(),
                                               self._current_session(request), portal_index_file())
            return Response(
                content=html_body,
                media_type="text/html; charset=utf-8",
                headers={"Cache-Control": "no-store"},
            )

        @app.get("/polling-work-order/steps")
        async def polling_work_order_steps_page(request: Request):
            from lan_bitable_template_portal.lighthouse_widget import inject_lighthouse_widget
            html_body = await asyncio.to_thread(inject_lighthouse_widget, render_polling_work_order_steps_page(),
                                               self._current_session(request), portal_index_file())
            return Response(
                content=html_body,
                media_type="text/html; charset=utf-8",
                headers={"Cache-Control": "no-store"},
            )

        @app.get("/api/polling-work-orders/session")
        async def polling_work_order_session(request: Request):
            try:
                data = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().session,
                    str(request.query_params.get("token") or ""),
                )
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/polling-work-orders/photo")
        async def polling_work_order_photo(request: Request):
            try:
                content_type = str(
                    request.headers.get("content-type") or ""
                ).split(";", 1)[0].strip().lower()
                try:
                    content = await self._read_bounded_body(request, POLLING_STEP_ATTACHMENT_MAX_BYTES)
                except ValueError as exc:
                    raise PortalError("操作照片或附件大小无效，单个文件最多 20MB。") from exc
                try:
                    expected_version = int(
                        request.query_params.get("expected_version") or 0
                    )
                except ValueError as exc:
                    raise PortalError("工单版本号无效。") from exc
                data = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().add_step_photo,
                    str(request.query_params.get("token") or ""),
                    step_key=str(request.query_params.get("step_key") or ""),
                    expected_version=expected_version,
                    file_name=str(
                        request.query_params.get("file_name")
                        or ""
                    ),
                    mime_type=content_type,
                    content=content,
                )
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/polling-work-orders/photos/{photo_id}")
        async def polling_work_order_photo_preview(photo_id: str, request: Request):
            try:
                content, content_type, file_name = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().step_photo_content,
                    str(request.query_params.get("token") or ""),
                    photo_id=photo_id,
                )
                disposition = "attachment" if content_type == STEP_ATTACHMENT_MIME else "inline"
                return Response(
                    content=content,
                    media_type=content_type,
                    headers={
                        "Cache-Control": "private, max-age=300",
                        "Content-Disposition": (
                            f"{disposition}; filename*=UTF-8''{quote(file_name, safe='')}"
                        ),
                        "X-Content-Type-Options": "nosniff",
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.post("/api/polling-work-orders/confirm")
        async def polling_work_order_confirm(request: Request):
            try:
                payload = (
                    await self._read_model_request(
                        request, PollingWorkOrderConfirmRequest
                    )
                ).to_payload()
                session = self._current_session(request)
                user = (
                    session.get("user")
                    if isinstance(session, dict)
                    and isinstance(session.get("user"), dict)
                    else {}
                )
                data = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().confirm,
                    str(payload.get("token") or ""),
                    step_key=str(payload.get("step_key") or ""),
                    expected_version=int(payload.get("expected_version") or 0),
                    actual_open_id=str(user.get("open_id") or ""),
                    actual_name=str(user.get("name") or user.get("en_name") or ""),
                )
                completion = {"ok": False, "state": data.get("state")}
                if str(data.get("state") or "") == "upload_pending":
                    target_record_id = str(data.get("group_id") or "").strip()
                    queued = bool(target_record_id) and self._submit_background(
                        "PollingWorkOrderFinalize",
                        PortalRuntime.finalize_polling_work_order_group,
                        target_record_id,
                    )
                    completion = {
                        "ok": False,
                        "state": "upload_pending",
                        "queued": queued,
                    }
                return {"ok": True, "data": {"session": data, "completion": completion}}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/polling-work-orders/rollback")
        async def polling_work_order_rollback(request: Request):
            try:
                payload = (
                    await self._read_model_request(
                        request, PollingWorkOrderConfirmRequest
                    )
                ).to_payload()
                session = self._current_session(request)
                user = (
                    session.get("user")
                    if isinstance(session, dict)
                    and isinstance(session.get("user"), dict)
                    else {}
                )
                data = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().rollback_previous,
                    str(payload.get("token") or ""),
                    step_key=str(payload.get("step_key") or ""),
                    expected_version=int(payload.get("expected_version") or 0),
                    actual_open_id=str(user.get("open_id") or ""),
                    actual_name=str(user.get("name") or user.get("en_name") or ""),
                )
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/polling-work-orders/activate")
        async def polling_work_order_activate(request: Request):
            try:
                payload = (
                    await self._read_model_request(
                        request, PollingWorkOrderActivateRequest
                    )
                ).to_payload()
                data = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().activate,
                    str(payload.get("token") or ""),
                    run_index=int(payload.get("run_index") or 0),
                    expected_version=int(payload.get("expected_version") or 0),
                )
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/polling-work-orders/release")
        async def polling_work_order_release(request: Request):
            try:
                payload = (
                    await self._read_model_request(
                        request, PollingWorkOrderActivateRequest
                    )
                ).to_payload()
                data = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().release_selection,
                    str(payload.get("token") or ""),
                    run_index=int(payload.get("run_index") or 0),
                    expected_version=int(payload.get("expected_version") or 0),
                )
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/polling-work-orders/{group_id}/retry-upload")
        async def polling_work_order_retry_upload(group_id: str, request: Request):
            session = self._current_session(request)
            try:
                group = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().get_group,
                    group_id,
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)
            if session is None:
                try:
                    await asyncio.to_thread(
                        PortalRuntime.polling_work_orders().validate_group_token,
                        str(request.query_params.get("token") or ""),
                        group_id,
                    )
                except Exception as exc:
                    return self._portal_error_response(exc, default_status=403)
            else:
                try:
                    self._authorized_scope_or_error(
                        session, str(group.get("scope") or "")
                    )
                except Exception as exc:
                    return JSONResponse(
                        {"ok": False, "error": str(exc)}, status_code=403
                    )
            try:
                data = await asyncio.to_thread(
                    PortalRuntime.finalize_polling_work_order_group,
                    group_id,
                )
                safe_data = {
                    key: data.get(key)
                    for key in ("ok", "state", "error")
                    if key in data
                }
                return (
                    self._json_ok(request, session, safe_data)
                    if session is not None
                    else {"ok": True, "data": safe_data}
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/polling-work-orders/{group_id}/resend-links")
        async def polling_work_order_resend_links(group_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                group = await asyncio.to_thread(
                    PortalRuntime.polling_work_orders().get_group,
                    group_id,
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)
            try:
                self._authorized_scope_or_error(
                    session, str(group.get("scope") or "")
                )
            except Exception as exc:
                return JSONResponse(
                    {"ok": False, "error": str(exc)}, status_code=403
                )
            try:
                data = await asyncio.to_thread(
                    PortalRuntime._send_polling_work_order_links,
                    group,
                    force=True,
                )
                notifications = data.get("notifications")
                notifications = notifications if isinstance(notifications, dict) else {}
                pending_roles = PollingWorkOrderService.pending_confirmation_roles(data)
                safe_roles = {role: {"sent": True, "fallback": False, "pending": role in pending_roles}
                              for role in ("operator", "reviewer")}
                for role, key, _person in PollingWorkOrderService.link_recipients(data):
                    receipt = notifications.get(key) or {}
                    safe_roles[role]["sent"] &= bool(receipt.get("sent"))
                    safe_roles[role]["fallback"] |= bool(receipt.get("fallback"))
                return self._json_ok(
                    request,
                    session,
                    {
                        "sent": all(safe_roles[role]["sent"] for role in pending_roles),
                        "roles": safe_roles,
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/polling-work-orders/{group_id}/rebind")
        async def polling_work_order_rebind(group_id: str, request: Request):
            from lan_bitable_template_portal.module_access import allowed_modules
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            if session.get("impersonation") or session.get("source") == "admin_impersonation":
                return self._portal_error_response(PortalError("代登录期间不能重新绑定工单。"), default_status=403)
            if not external_real_write_guard().get("real_write_allowed") and not _mock_external_enabled():
                return self._portal_error_response(PortalError("当前运行模式未开启外部写入。"), default_status=403)
            try:
                payload = await self._read_json_request(request, max_bytes=16000)
                if not isinstance(payload, dict):
                    raise PortalError("工单选择格式不正确。")
                try:
                    group = await asyncio.to_thread(PortalRuntime.polling_work_orders().get_group, group_id)
                except PortalNotFoundError:
                    scope = str(payload.get("scope") or "")
                    if payload.get("work_type") != "polling" or scope not in BUILDING_SCOPE_CODES:
                        raise
                    group = {"scope": scope, "work_type": "polling"}
                try:
                    self._authorized_scope_or_error(session, str(group.get("scope") or ""))
                except PortalError as exc:
                    return self._portal_error_response(exc, default_status=403)
                if (group.get("work_type") or "polling") not in allowed_modules(PortalRuntime.auth_manager, session):
                    return self._portal_error_response(PortalError("当前账号没有对应通告的办理权限。"), default_status=403)
                result = await asyncio.to_thread(PortalRuntime.replace_polling_work_order, group_id, payload,
                    user=PortalRuntime.auth_manager.public_user(session),
                    professions=session_engineer_professions(PortalRuntime.auth_manager, session))
                return self._json_ok(request, session, result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        def workbench_draft_readable(session: dict, scope: str, draft: dict) -> bool:
            raw_scope = draft.get("scope")
            if not isinstance(raw_scope, str):
                return False
            text = raw_scope.strip().upper()
            known = {str(option[key]).upper() for option in SCOPE_OPTIONS for key in ("value", "label")}
            # normalize_scope defaults unknown text to ALL; do not trust that fallback for stored data.
            if text not in known | {"PARK"} and not re.fullmatch(r"[ABCDEH][栋座]", text):
                return False
            auth = PortalRuntime.auth_manager
            return auth.scope_allowed(session, scope) and auth.scope_allowed(
                session, auth.normalize_scope(text)
            )

        async def workbench_draft_payload(session: dict, *, scope: str, work_type: str, target_record_id: str) -> dict:
            draft = await asyncio.to_thread(
                PortalRuntime.get_workbench_notice_draft,
                open_id=self._workbench_draft_identity(session),
                work_type=work_type,
                target_record_id=target_record_id,
            )
            if draft and not workbench_draft_readable(session, scope, draft):
                return {
                    "exists": False,
                    "draft_base": {
                        "version": int(draft.get("version") or 0),
                        "client_revision": int(draft.get("client_revision") or 0),
                    },
                    "warning": "已有草稿当前不可恢复，已保留；可继续办理当前通告。",
                }
            return {"exists": bool(draft), "draft": draft}

        @app.get("/api/workbench/draft")
        async def workbench_draft_get(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                work_type = str(request.query_params.get("work_type") or "").strip()
                target_record_id = str(
                    request.query_params.get("target_record_id") or ""
                ).strip()
                action = str(request.query_params.get("action") or "update").strip()
                if action == "start":
                    return self._json_ok(request, session, {"exists": False})
                data = await workbench_draft_payload(
                    session, scope=scope,
                    work_type=work_type,
                    target_record_id=target_record_id,
                )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.put("/api/workbench/draft")
        async def workbench_draft_put(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = await self._read_json_request(request, max_bytes=80 * 1024)
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                work_type = str(payload.get("work_type") or "").strip()
                target_record_id = str(payload.get("target_record_id") or "").strip()
                action = str(payload.get("action") or "update").strip()
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                open_id = self._workbench_draft_identity(session)
                if action == "start":
                    result = await asyncio.to_thread(
                        PortalRuntime.delete_workbench_notice_draft,
                        open_id=open_id,
                        work_type=work_type,
                        target_record_id=target_record_id,
                    )
                    return self._json_ok(request, session, result)
                client_revision = int(payload.get("client_revision") or 0)

                def save_draft():
                    # Preserve readable, identical retries; never echo an unreadable or conflicting draft.
                    with PortalRuntime._workbench_draft_lock:
                        if client_revision:
                            current = PortalRuntime.get_workbench_notice_draft(
                                open_id=open_id, work_type=work_type, target_record_id=target_record_id
                            )
                            if client_revision <= int(current.get("client_revision") or 0):
                                if (
                                    client_revision == int(current.get("client_revision") or 0)
                                    and current.get("action") == action
                                    and workbench_draft_readable(session, scope, current)
                                    and current.get("fields") == PortalRuntime._normalize_workbench_notice_draft_fields(
                                        payload.get("fields") if isinstance(payload.get("fields"), dict) else {}
                                    )
                                ):
                                    return current
                                raise PortalConflictError("草稿已变更，请重新读取后重试。")
                        return PortalRuntime.save_workbench_notice_draft(
                            open_id=open_id,
                            scope=scope,
                            work_type=work_type,
                            target_record_id=target_record_id,
                            action=action,
                            fields=payload.get("fields") if isinstance(payload.get("fields"), dict) else {},
                            client_revision=client_revision,
                        )

                draft = await asyncio.to_thread(save_draft)
                if not workbench_draft_readable(session, scope, draft):
                    raise PortalConflictError("草稿已变更，请重新读取后重试。")
                return self._json_ok(request, session, {"saved": True, "draft": draft})
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.delete("/api/workbench/draft")
        async def workbench_draft_delete(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = await self._read_json_request(request, max_bytes=16 * 1024)
                self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                result = await asyncio.to_thread(
                    PortalRuntime.delete_workbench_notice_draft,
                    open_id=self._workbench_draft_identity(session),
                    work_type=str(payload.get("work_type") or "").strip(),
                    target_record_id=str(payload.get("target_record_id") or "").strip(),
                    expected_version=int(payload.get("expected_version") or 0),
                )
                return self._json_ok(request, session, result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/workbench/notice-convergence-preview", include_in_schema=False)
        async def notice_convergence_preview(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (await self._read_model_request(
                    request, WorkbenchActionRequest, reject_large_inline_images=True,
                )).to_payload()
                from lan_bitable_template_portal.notice_actions import preview_notice_convergence
                result = await preview_notice_convergence(self, PortalRuntime, session, payload)
                return self._json_ok(request, session, result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/workbench-actions/receipt")
        async def workbench_receipt(request: Request, operation_id: str):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            job = await asyncio.to_thread(
                PortalRuntime.service.notice_job_for_operation, operation_id, session
            )
            visible = job and self._job_visible_to_session(job, session)
            return JSONResponse(
                {"ok": True, "data": {"job_id": job["job_id"] if visible else ""}},
                headers={"Cache-Control": "private, no-store"},
            )

        @app.post("/api/maintenance-actions")
        @app.post("/api/workbench-actions")
        async def workbench_actions(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(
                        request,
                        WorkbenchActionRequest,
                        reject_large_inline_images=True,
                    )
                ).to_payload()
                payload.pop('_topic_delegation_id', None)
                from lan_bitable_template_portal.portal_auth import topic_execution
                delegated = topic_execution(PortalRuntime.auth_manager, session)
                if delegated is not None:
                    payload['_topic_delegation_id'] = delegated.grant['id']
                from lan_bitable_template_portal.notice_actions import submit_notice_action
                return await submit_notice_action(self, PortalRuntime, session, payload)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/workbench/source-options")
        async def workbench_source_options(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                work_type = str(
                    request.query_params.get("work_type") or "maintenance"
                ).strip()
                search = str(request.query_params.get("q") or "").strip()
                month = str(
                    request.query_params.get("month")
                    or _current_month_label()
                ).strip()
                ongoing = await asyncio.to_thread(self._get_ongoing, scope)
                manual_plan_options = request.query_params.get("manual_plan_options") == "1"
                if request.query_params.get("binding_match") == "1" or manual_plan_options:
                    from lan_bitable_template_portal.notice_plan_binding import binding_match
                    params = request.query_params
                    buildings = [code for code in params.get('building_codes', '').split(',') if code]
                    if any(not PortalRuntime.auth_manager.scope_allowed(session, code) for code in buildings):
                        return JSONResponse({"ok": False, "error": "通告楼栋超出当前授权范围。"}, status_code=403)
                    data = await asyncio.to_thread(binding_match, PortalRuntime.service, {
                        'scope': scope, 'work_type': work_type, 'building_codes': buildings,
                        **{key: params.get(key, '') for key in ('title', 'specialty', 'maintenance_cycle', 'notice_type')},
                    }, ongoing_items=ongoing, manual_search=search if manual_plan_options else None,
                        **profession_query(PortalRuntime.auth_manager, session))
                    return self._json_ok(request, session, data)
                if request.query_params.get("planned_match") == "1":
                    from lan_bitable_template_portal.planned_notices import candidate_page
                    data = await asyncio.to_thread(candidate_page, PortalRuntime.service,
                        scope=scope, month=month, work_type=str(request.query_params.get("work_type") or ""),
                        ongoing_items=ongoing, page=int(request.query_params.get("page") or 1),
                        page_size=int(request.query_params.get("page_size") or 200),
                        **profession_query(PortalRuntime.auth_manager, session))
                    return self._json_ok(request, session, data)
                items = await asyncio.to_thread(
                    PortalRuntime.service.list_bindable_source_items,
                    scope=scope,
                    work_type=work_type,
                    month=month,
                    search=search,
                    ongoing_items=ongoing,
                    limit=200,
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._json_ok(request, session, {"items": items})
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/workbench/planned-notice-prefill")
        async def planned_notice_prefill(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(session, request.query_params.get("scope") or "ALL")
                from lan_bitable_template_portal.planned_notices import prefill
                ongoing = await asyncio.to_thread(self._get_ongoing, scope)
                data = await asyncio.to_thread(prefill, PortalRuntime.service, scope=scope,
                    month=request.query_params.get("month") or _current_month_label(),
                    work_type=request.query_params.get("work_type") or "maintenance",
                    source_record_id=request.query_params.get("source_record_id") or "",
                    ongoing_items=ongoing, **profession_query(PortalRuntime.auth_manager, session))
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=409)

        @app.post("/api/notice-attachments")
        async def notice_attachments(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                raw_length = request.headers.get("content-length", "0") or "0"
                try:
                    length = int(raw_length)
                except ValueError as exc:
                    raise PortalError("现场照片大小无效。") from exc
                if length > MAX_SITE_PHOTO_BYTES:
                    raise PortalError("现场照片不能超过 8MB。")
                content_type = str(request.headers.get("content-type") or "").split(";", 1)[0].strip()
                if not content_type.startswith("image/"):
                    raise PortalError("只能上传图片作为现场照片。")
                body = await self._read_bounded_body(request, MAX_SITE_PHOTO_BYTES)
                if not body:
                    raise PortalError("现场照片内容为空。")
                if len(body) > MAX_SITE_PHOTO_BYTES:
                    raise PortalError("现场照片不能超过 8MB。")
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                identity = str(request.query_params.get("identity") or "").strip()
                kind = str(request.query_params.get("kind") or "site").strip()
                target_record_id = str(
                    request.query_params.get("target_record_id") or ""
                ).strip()
                local_work_type = ""
                local_building_codes: list[str] = []
                if target_record_id:
                    if kind != "ali":
                        raise PortalError("只有阿里确认截图支持直接绑定目标记录。")
                    open_id = str(user.get("open_id") or "").strip()
                    if not (
                        PortalRuntime.auth_manager.is_admin(session)
                        or open_id == str(BUILDING_OPEN_ID_MAP.get("H") or "")
                    ):
                        raise PortalError("只有管理员或H楼账号可以从确认面板暂存截图。")
                    confirmation_task = await asyncio.to_thread(
                        PortalRuntime.state_store.get_document,
                        CHANGE_CONFIRMATION_NAMESPACE,
                        target_record_id,
                    )
                    if not isinstance(confirmation_task, dict) or str(
                        confirmation_task.get("state") or ""
                    ) == "stopped":
                        raise PortalError("当前截图确认任务不存在或已停止。")
                    local_building_codes = list(
                        confirmation_task.get("building_codes") or []
                    )
                    local_work_type = str(confirmation_task.get("work_type") or "change")
                    identity = f"{local_work_type}:{target_record_id}"
                scope = ""
                if identity:
                    if target_record_id:
                        scope = (
                            local_building_codes[0]
                            if len(local_building_codes) == 1
                            else "CAMPUS"
                        )
                    else:
                        requested_scope = str(
                            request.query_params.get("scope") or ""
                        ).strip()
                        if not requested_scope:
                            raise PortalError("本地图片缺少楼栋范围。")
                        scope = self._authorized_scope_or_error(
                            session, requested_scope
                        )
                file_name = str(
                    request.query_params.get("file_name")
                    or f"site_photo_{uuid.uuid4().hex[:8]}.png"
                ).strip()
                if len(file_name) > 120:
                    file_name = file_name[:120]
                await asyncio.to_thread(
                    PortalRuntime.state_store.cleanup_notice_upload_attachments
                )
                try:
                    attachment = await asyncio.to_thread(
                        PortalRuntime.state_store.put_notice_upload_attachment,
                        open_id=str(user.get("open_id") or ""),
                        file_name=file_name,
                        mime_type=content_type,
                        content=body,
                        ttl_seconds=24 * 60 * 60,
                        max_pending_bytes=MAX_NOTICE_ATTACHMENT_PENDING_BYTES,
                    )
                except ValueError as exc:
                    raise PortalError(str(exc)) from exc
                local_image = {}
                if identity:
                    local_image = await asyncio.to_thread(
                        PortalRuntime.local_notice_images().save,
                        identity=identity,
                        kind=kind,
                        content=body,
                        file_name=file_name,
                        mime_type=content_type,
                        owner_open_id=str(user.get("open_id") or ""),
                        scope=scope,
                        target_record_id=target_record_id,
                        work_type=local_work_type,
                        building_codes=local_building_codes,
                    )
                return self._json_ok(
                    request,
                    session,
                    {
                        "upload_id": attachment.get("upload_id"),
                        "file_name": attachment.get("file_name"),
                        "mime_type": attachment.get("mime_type"),
                        "size": attachment.get("size"),
                        "expires_at": attachment.get("expires_at"),
                        **local_image,
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.delete("/api/notice-attachments/{upload_id}")
        async def notice_attachment_delete(upload_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                deleted = await asyncio.to_thread(
                    PortalRuntime.state_store.delete_notice_upload_attachment,
                    upload_id,
                    open_id=str(user.get("open_id") or ""),
                )
                return self._json_ok(request, session, {"deleted": bool(deleted)})
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/qt/local/notice-attachments")
        async def qt_local_notice_attachments(request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            try:
                raw_length = request.headers.get("content-length", "0") or "0"
                try:
                    length = int(raw_length)
                except ValueError as exc:
                    raise PortalError("图片大小无效。") from exc
                if length > MAX_SITE_PHOTO_BYTES:
                    raise PortalError("图片不能超过 8MB。")
                content_type = str(request.headers.get("content-type") or "").split(";", 1)[0].strip()
                if not content_type.startswith("image/"):
                    raise PortalError("只能上传图片。")
                body = await self._read_bounded_body(request, MAX_SITE_PHOTO_BYTES)
                if not body:
                    raise PortalError("图片内容为空。")
                if len(body) > MAX_SITE_PHOTO_BYTES:
                    raise PortalError("图片不能超过 8MB。")
                file_name = str(
                    request.query_params.get("file_name")
                    or f"qt_notice_image_{uuid.uuid4().hex[:8]}.png"
                ).strip()
                if len(file_name) > 120:
                    file_name = file_name[:120]
                await asyncio.to_thread(
                    PortalRuntime.state_store.cleanup_notice_upload_attachments
                )
                try:
                    attachment = await asyncio.to_thread(
                        PortalRuntime.state_store.put_notice_upload_attachment,
                        open_id="qt-local",
                        file_name=file_name,
                        mime_type=content_type,
                        content=body,
                        ttl_seconds=24 * 60 * 60,
                        max_pending_bytes=MAX_NOTICE_ATTACHMENT_PENDING_BYTES,
                    )
                except ValueError as exc:
                    raise PortalError(str(exc)) from exc
                return {
                    "ok": True,
                    "data": {
                        "upload_id": attachment.get("upload_id"),
                        "file_name": attachment.get("file_name"),
                        "mime_type": attachment.get("mime_type"),
                        "size": attachment.get("size"),
                        "expires_at": attachment.get("expires_at"),
                    },
                }
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/notice-image-drafts")
        async def notice_image_drafts(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                requested_scope = str(request.query_params.get("scope") or "").strip()
                if not requested_scope:
                    raise PortalError("本地图片查询缺少楼栋范围。")
                scope = self._authorized_scope_or_error(
                    session, requested_scope
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                items = await asyncio.to_thread(
                    PortalRuntime.local_notice_images().list,
                    str(request.query_params.get("identity") or ""),
                    kind=str(request.query_params.get("kind") or ""),
                    scope=scope,
                    owner_open_id=str(user.get("open_id") or ""),
                )
                return self._json_ok(request, session, {"items": items})
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/notice-images/{image_id}")
        async def notice_image_preview(image_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                item = await asyncio.to_thread(
                    PortalRuntime.local_notice_images().get, image_id
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                if not self._local_notice_image_access_allowed(
                    session, item, user=user
                ):
                    raise PortalError("无权查看该本地图片。")
                content, content_type, file_name = await asyncio.to_thread(
                    PortalRuntime.local_notice_images().content,
                    image_id,
                )
                return Response(
                    content=content,
                    media_type=content_type,
                    headers={
                        "Cache-Control": "private, max-age=300",
                        "Content-Disposition": (
                            f"inline; filename*=UTF-8''{quote(file_name, safe='')}"
                        ),
                        "X-Content-Type-Options": "nosniff",
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.delete("/api/notice-images/{image_id}")
        async def notice_image_delete(image_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                item = await asyncio.to_thread(
                    PortalRuntime.local_notice_images().get, image_id
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                if not self._local_notice_image_access_allowed(
                    session, item, user=user
                ):
                    raise PortalError("无权删除该本地图片。")
                await asyncio.to_thread(
                    PortalRuntime.local_notice_images().delete,
                    image_id,
                )
                return self._json_ok(request, session, {"deleted": True})
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.get("/api/change-confirmations")
        async def change_confirmations(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            user = session.get("user") if isinstance(session.get("user"), dict) else {}
            open_id = str(user.get("open_id") or "").strip()
            if not (
                PortalRuntime.auth_manager.is_admin(session)
                or open_id == str(BUILDING_OPEN_ID_MAP.get("H") or "")
            ):
                return JSONResponse(
                    {"ok": False, "error": "只有管理员或H楼账号可以查看阿里截图确认。"},
                    status_code=403,
                )
            try:
                data = await asyncio.to_thread(
                    PortalRuntime.list_change_confirmations
                )
                data["can_confirm"] = True
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=500)

        @app.post("/api/change-confirmations/{record_id}/screenshot")
        async def change_confirmation_screenshot(record_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(
                        request,
                        ChangeConfirmationScreenshotRequest,
                    )
                ).to_payload()
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                open_id = str(user.get("open_id") or "").strip()
                privileged = bool(
                    PortalRuntime.auth_manager.is_admin(session)
                    or open_id == str(BUILDING_OPEN_ID_MAP.get("H") or "")
                )
                item = await asyncio.to_thread(
                    PortalRuntime.upload_change_confirmation_screenshot,
                    record_id,
                    upload_id=str(payload.get("upload_id") or ""),
                    local_image_id=str(payload.get("local_image_id") or ""),
                    work_type=str(payload.get("work_type") or ""),
                    actor_open_id=open_id,
                    actor_name=str(user.get("name") or user.get("en_name") or ""),
                    allowed_scopes=PortalRuntime.auth_manager.session_scopes(session),
                    privileged=privileged,
                )
                PortalRuntime.clear_payload_cache()
                self._clear_read_cache()
                return self._json_ok(request, session, item)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/change-confirmations/{record_id}/screenshot/preview")
        async def change_confirmation_screenshot_preview(record_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                open_id = str(user.get("open_id") or "").strip()
                content, content_type, file_name = await asyncio.to_thread(
                    PortalRuntime.get_change_confirmation_screenshot_bytes,
                    record_id,
                    file_token=str(request.query_params.get("file_token") or ""),
                    allowed_scopes=PortalRuntime.auth_manager.session_scopes(session),
                    privileged=bool(
                        PortalRuntime.auth_manager.is_admin(session)
                        or open_id == str(BUILDING_OPEN_ID_MAP.get("H") or "")
                    ),
                )
                return Response(
                    content=content,
                    media_type=content_type,
                    headers={
                        "Cache-Control": "private, max-age=300",
                        "Content-Disposition": f"inline; filename*=UTF-8''{quote(file_name, safe='')}",
                        "X-Content-Type-Options": "nosniff",
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=404)

        @app.delete("/api/change-confirmations/{record_id}/screenshot")
        async def change_confirmation_screenshot_delete(record_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                open_id = str(user.get("open_id") or "").strip()
                file_token = str(request.query_params.get("file_token") or "").strip()
                local_image_id = str(request.query_params.get("local_image_id") or "").strip()
                if local_image_id and not file_token:
                    local_image = await asyncio.to_thread(
                        PortalRuntime.local_notice_images().get,
                        local_image_id,
                    )
                    file_token = str(
                        local_image.get("feishu_file_token") or ""
                    ).strip()
                privileged = bool(
                    PortalRuntime.auth_manager.is_admin(session)
                    or open_id == str(BUILDING_OPEN_ID_MAP.get("H") or "")
                )
                item = await asyncio.to_thread(
                    PortalRuntime.delete_change_confirmation_screenshot,
                    record_id,
                    file_token=file_token,
                    actor_open_id=open_id,
                    actor_name=str(user.get("name") or user.get("en_name") or ""),
                    allowed_scopes=PortalRuntime.auth_manager.session_scopes(session),
                    privileged=privileged,
                )
                PortalRuntime.clear_payload_cache()
                self._clear_read_cache()
                return self._json_ok(request, session, item)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/change-confirmations/{record_id}/confirm")
        async def change_confirmation_confirm(record_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            user = session.get("user") if isinstance(session.get("user"), dict) else {}
            open_id = str(user.get("open_id") or "").strip()
            if not (
                PortalRuntime.auth_manager.is_admin(session)
                or open_id == str(BUILDING_OPEN_ID_MAP.get("H") or "")
            ):
                return JSONResponse(
                    {"ok": False, "error": "只有管理员或H楼账号可以确认。"},
                    status_code=403,
                )
            try:
                confirmation = await self._read_model_request(
                    request,
                    ChangeConfirmationConfirmRequest,
                )
                item = await asyncio.to_thread(
                    PortalRuntime.confirm_change_confirmation,
                    record_id,
                    expected_fingerprint=confirmation.expected_fingerprint,
                    actor_open_id=open_id,
                    actor_name=str(user.get("name") or user.get("en_name") or ""),
                )
                PortalRuntime.clear_payload_cache()
                self._clear_read_cache()
                return self._json_ok(request, session, item)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/ongoing-items/delete")
        async def ongoing_items_delete(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, OngoingDeleteRequest)
                ).to_payload()
                payload = normalize_notice_identity_payload(payload)
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                payload["scope"] = scope
                payload["_auth_open_id"] = str(user.get("open_id") or "")
                payload["_auth_user_name"] = str(
                    user.get("name") or user.get("en_name") or ""
                )
                PortalRuntime.service.validate_ongoing_delete_item(payload, scope=scope)
                from lan_bitable_template_portal.account_policy import require_notice_delete
                from lan_bitable_template_portal.portal_auth import topic_execution
                delegated = topic_execution(PortalRuntime.auth_manager, session)
                if delegated is None or delegated.grant['capability']['action'] != 'delete':
                    require_notice_delete(PortalRuntime.auth_manager, session, str(payload.get("work_type") or "maintenance"))
                delete_result = await asyncio.to_thread(
                    PortalRuntime.execute_local_delete_active_item,
                    {"data_dict": payload},
                )
                delete_ok = bool((delete_result or {}).get("ok"))
                remote_deleted = bool((delete_result or {}).get("remote_deleted"))
                cleanup_retry_warning = ""
                if not delete_ok and remote_deleted and not bool(
                    (delete_result or {}).get("local_cleanup_completed")
                ):
                    cleanup_retry_warning = str(
                        (delete_result or {}).get("message") or "本地清理首次失败。"
                    )
                    delete_result = await asyncio.to_thread(
                        PortalRuntime.execute_local_delete_active_item,
                        {"data_dict": payload},
                    )
                    delete_ok = bool((delete_result or {}).get("ok"))
                    remote_deleted = bool(
                        (delete_result or {}).get("remote_deleted")
                    )
                if not delete_ok:
                    status_code = 409 if bool((delete_result or {}).get("conflict")) else 500
                    return JSONResponse(
                        {
                            "ok": False,
                            "error": str((delete_result or {}).get("message") or "多维记录删除失败。"),
                            "data": (
                                dict(delete_result)
                                if isinstance(delete_result, dict)
                                else {}
                            ),
                        },
                        status_code=status_code,
                    )
                cleanup_payload = dict(payload)
                for identity_field in ("source_record_id", "work_type"):
                    resolved_value = str(
                        (delete_result or {}).get(identity_field) or ""
                    ).strip()
                    if resolved_value:
                        cleanup_payload[identity_field] = resolved_value
                self._record_deletion_audit(
                    source="网页",
                    deletion_type="删除通告",
                    business_type=self._deletion_business_type(cleanup_payload),
                    scope=self._deletion_scope(cleanup_payload, scope),
                    record_name=self._deletion_record_name(cleanup_payload),
                    actor_name=payload["_auth_user_name"],
                    actor_open_id=payload["_auth_open_id"],
                    source_record_id=str(
                        cleanup_payload.get("source_record_id") or ""
                    ),
                    target_record_id=str(
                        (delete_result or {}).get("record_id")
                        or cleanup_payload.get("target_record_id")
                        or ""
                    ),
                    local_record_id=str(
                        cleanup_payload.get("active_item_id") or ""
                    ),
                    remote_deleted=remote_deleted,
                    operation_id=str(payload.get("operation_id") or ""),
                    detail={"delete_ok": delete_ok},
                )
                cleanup_warnings: list[str] = (
                    [cleanup_retry_warning] if cleanup_retry_warning else []
                )
                data: dict[str, Any] = {
                    "deleted": True,
                    "scope": scope,
                    "active_item_id": str(
                        cleanup_payload.get("active_item_id") or ""
                    ),
                }
                if cleanup_retry_warning:
                    data["cleanup_recovered"] = True
                for field_name in (
                    "work_status_removed",
                    "daily_summary_removed",
                    "source_plan_reset",
                ):
                    if field_name in (delete_result or {}):
                        data[field_name] = delete_result[field_name]
                if not bool((delete_result or {}).get("local_cleanup_completed")):
                    try:
                        data.update(
                            PortalRuntime.service.discard_deleted_ongoing_state(
                                cleanup_payload,
                                scope=scope,
                                reset_source_plan=bool(
                                    (delete_result or {}).get("remote_deleted")
                                ),
                            )
                        )
                    except Exception as cleanup_exc:
                        cleanup_warnings.append(f"清理本地状态失败：{cleanup_exc}")
                try:
                    PortalRuntime.clear_payload_cache()
                    self._clear_read_cache()
                    self._notify_qt_active_streams()
                except Exception as cleanup_exc:
                    cleanup_warnings.append(f"刷新本地缓存失败：{cleanup_exc}")
                event_id = (delete_result or {}).get("qt_event_id") or ""
                if not bool((delete_result or {}).get("local_cleanup_completed")):
                    try:
                        event_id = PortalRuntime.state_store.enqueue_outbox_event(
                        "qt_action",
                        {
                            "kind": "active_delete",
                            "payload": {
                                "active_item_id": str(
                                    payload.get("active_item_id") or ""
                                ),
                                "record_id": str(
                                    (delete_result or {}).get("record_id")
                                    or payload.get("target_record_id")
                                    or ""
                                ),
                                "source_record_id": str(
                                    cleanup_payload.get("source_record_id") or ""
                                ),
                                "work_type": str(
                                    cleanup_payload.get("work_type") or ""
                                ),
                                "notice_type": str(
                                    payload.get("notice_type") or ""
                                ),
                            },
                        },
                        )
                    except Exception as cleanup_exc:
                        cleanup_warnings.append(f"Qt 删除事件入队失败：{cleanup_exc}")
                data["qt_deleted"] = bool(delete_result.get("active_item_id") or delete_result.get("record_id"))
                data["qt_event_id"] = event_id
                data["remote_deleted"] = remote_deleted
                if not delete_ok:
                    cleanup_warnings.insert(
                        0,
                        str(
                            (delete_result or {}).get("message")
                            or "目标多维已删除，本地状态已通过补偿链路清理。"
                        ),
                    )
                if cleanup_warnings:
                    data["cleanup_warning"] = "；".join(
                        dict.fromkeys(cleanup_warnings)
                    )
                    data["cleanup_recovered"] = True
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/ongoing-items/remove-local")
        async def ongoing_items_remove_local(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            return JSONResponse(
                {
                    "ok": False,
                    "error": "“移除显示”功能已下线，请使用“删除通告”。",
                },
                status_code=410,
            )
            try:
                payload = (
                    await self._read_model_request(request, OngoingDeleteRequest)
                ).to_payload()
                payload = normalize_notice_identity_payload(payload)
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                payload["scope"] = scope
                payload["_auth_open_id"] = str(user.get("open_id") or "")
                payload["_auth_user_name"] = str(
                    user.get("name") or user.get("en_name") or ""
                )
                PortalRuntime.service.validate_ongoing_delete_item(payload, scope=scope)
                remove_result = await asyncio.to_thread(
                    PortalRuntime.execute_local_remove_active_item,
                    {"data_dict": payload},
                )
                if not bool((remove_result or {}).get("ok")):
                    return JSONResponse(
                        {
                            "ok": False,
                            "error": str((remove_result or {}).get("message") or "本地移除失败。"),
                        },
                        status_code=409,
                    )
                self._record_deletion_audit(
                    source="网页",
                    deletion_type="移除显示",
                    business_type=self._deletion_business_type(payload),
                    scope=self._deletion_scope(payload, scope),
                    record_name=self._deletion_record_name(payload),
                    actor_name=payload["_auth_user_name"],
                    actor_open_id=payload["_auth_open_id"],
                    source_record_id=str(payload.get("source_record_id") or ""),
                    target_record_id=str(
                        (remove_result or {}).get("record_id")
                        or payload.get("target_record_id")
                        or ""
                    ),
                    local_record_id=str(payload.get("active_item_id") or ""),
                    local_only=True,
                    operation_id=str(payload.get("operation_id") or ""),
                    detail={
                        "qt_removed": bool(
                            (remove_result or {}).get("qt_removed")
                            or (remove_result or {}).get("already_absent")
                        )
                    },
                )
                cleanup_warnings: list[str] = []
                data: dict[str, Any] = {
                    "deleted": True,
                    "scope": scope,
                    "active_item_id": str(payload.get("active_item_id") or ""),
                }
                if not bool((remove_result or {}).get("local_cleanup_completed")):
                    try:
                        data.update(
                            PortalRuntime.service.hide_ongoing_item(
                                payload,
                                scope=scope,
                                deleted_by=payload["_auth_open_id"],
                            )
                        )
                    except Exception as cleanup_exc:
                        cleanup_warnings.append(f"隐藏本地通告失败：{cleanup_exc}")
                    try:
                        data.update(
                            PortalRuntime.service.discard_deleted_ongoing_state(
                                payload, scope=scope
                            )
                        )
                    except Exception as cleanup_exc:
                        cleanup_warnings.append(f"清理本地状态失败：{cleanup_exc}")
                for field_name in (
                    "work_status_removed",
                    "daily_summary_removed",
                    "source_plan_reset",
                ):
                    if field_name in (remove_result or {}):
                        data[field_name] = remove_result[field_name]
                try:
                    PortalRuntime.clear_payload_cache()
                    self._clear_read_cache()
                    self._notify_qt_active_streams()
                except Exception as cleanup_exc:
                    cleanup_warnings.append(f"刷新本地缓存失败：{cleanup_exc}")
                event_id = (remove_result or {}).get("qt_event_id") or ""
                if not event_id:
                    try:
                        event_id = PortalRuntime.state_store.enqueue_outbox_event(
                        "qt_action",
                        {
                            "kind": "active_delete",
                            "payload": {
                                "active_item_id": str(
                                    payload.get("active_item_id") or ""
                                ),
                                "record_id": str(
                                    (remove_result or {}).get("record_id")
                                    or payload.get("target_record_id")
                                    or ""
                                ),
                                "source_record_id": str(
                                    payload.get("source_record_id") or ""
                                ),
                                "work_type": str(payload.get("work_type") or ""),
                                "notice_type": str(
                                    payload.get("notice_type") or ""
                                ),
                            },
                        },
                        )
                    except Exception as cleanup_exc:
                        cleanup_warnings.append(f"Qt 删除事件入队失败：{cleanup_exc}")
                data["qt_deleted"] = bool(
                    remove_result.get("qt_removed")
                    or remove_result.get("already_absent")
                )
                data["qt_event_id"] = event_id
                data["remote_deleted"] = False
                if cleanup_warnings:
                    data["cleanup_warning"] = "；".join(
                        dict.fromkeys(cleanup_warnings)
                    )
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/notice-undo/available")
        async def notice_undo_available(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                scope = self._authorized_scope_or_error(
                    session, request.query_params.get("scope") or "ALL"
                )
                items = await asyncio.to_thread(
                    PortalRuntime.service.list_available_notice_undos,
                    scope=scope,
                    action_type=str(request.query_params.get("action_type") or ""),
                    since_seconds=float(request.query_params.get("since_seconds") or 0),
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                profile = PortalRuntime.auth_manager.account_profile((session.get("user") or {}).get("open_id"))
                work_type = str(request.query_params.get("work_type") or "").strip()
                items = [item for item in items if item.get("work_type") in request.state.allowed_modules
                         and (work_type in {"", "all"} or item.get("work_type") == work_type)]
                if not profile["can_delete_business"]:
                    items = [item for item in items if item.get("undo_action_type") != "start"]
                return self._json_ok(request, session, {"items": items})
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/notice-undo/{undo_id}/apply")
        async def notice_undo_apply(undo_id: str, request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, NoticeUndoApplyRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                job_id = PortalRuntime.service.create_notice_undo_job(
                    str(undo_id or ""),
                    scope=scope,
                    auth_open_id=str(user.get("open_id") or ""),
                    auth_user_name=str(user.get("name") or user.get("en_name") or ""),
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                self._submit_notice_undo_job(job_id, name=f"NoticeUndo-{job_id[:8]}")
                job = PortalRuntime.service.get_job(job_id) or {}
                return JSONResponse(
                    {
                        "ok": True,
                        "data": {
                            "job_id": job_id,
                            "accepted_at": job.get("accepted_at") or 0,
                            "initial_phase": job.get("phase") or "undo_queued",
                        },
                    },
                    status_code=202,
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/change-target-candidates")
        async def change_target_candidates(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, ChangeTargetLookupRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                lookup_context = str(
                    payload.get("lookup_context") or "target_table"
                ).strip()
                if lookup_context == "scoped_active_target_table":
                    from lan_bitable_template_portal.module_access import require_module
                    require_module(PortalRuntime.auth_manager, session, payload.get("work_type") or "maintenance")
                lookup_scope = (
                    "ALL"
                    if lookup_context == "target_table"
                    and PortalRuntime.auth_manager.is_admin(session)
                    else scope
                )
                result = await asyncio.to_thread(
                    PortalRuntime.service.lookup_change_target_candidates,
                    scope=lookup_scope,
                    title=payload.get("title") or "",
                    start_time=payload.get("start_time") or "",
                    end_time=payload.get("end_time") or "",
                    action=payload.get("action") or "update",
                    content=payload.get("content") or "",
                    reason=payload.get("reason") or "",
                    impact=payload.get("impact") or "",
                    progress=payload.get("progress") or "",
                    text=payload.get("text") or "",
                    all_active=lookup_context != "ongoing_list",
                    all_ongoing=lookup_context == "ongoing_list",
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._json_ok(request, session, result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/notice-target-candidates")
        async def notice_target_candidates(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, NoticeTargetLookupRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                lookup_context = str(
                    payload.get("lookup_context") or "target_table"
                ).strip()
                lookup_scope = (
                    "ALL"
                    if lookup_context == "target_table"
                    and PortalRuntime.auth_manager.is_admin(session)
                    else scope
                )
                result = await asyncio.to_thread(
                    PortalRuntime.service.lookup_notice_target_candidates,
                    view=payload.get("view") or "full",
                    work_type=payload.get("work_type") or "maintenance",
                    scope=lookup_scope,
                    title=payload.get("title") or "",
                    start_time=payload.get("start_time") or "",
                    end_time=payload.get("end_time") or "",
                    action=payload.get("action") or "update",
                    content=payload.get("content") or "",
                    reason=payload.get("reason") or "",
                    impact=payload.get("impact") or "",
                    progress=payload.get("progress") or "",
                    text=payload.get("text") or "",
                    all_active=lookup_context != "ongoing_list",
                    all_ongoing=lookup_context == "ongoing_list",
                    include_current_month_finished=(
                        lookup_context == "planned_target_table"
                    ),
                    allow_unscoped_target=PortalRuntime.auth_manager.is_admin(
                        session
                    ),
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._json_ok(request, session, result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/notice-identity/bind-wait")
        async def notice_identity_bind_wait(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                params = request.query_params
                scope = self._authorized_scope_or_error(session, params.get('scope') or 'ALL')
                kind = str(params.get('work_type') or '').strip()
                source = str(params.get('source_record_id') or '').strip()
                from lan_bitable_template_portal.module_access import allowed_modules
                if kind not in {'maintenance', 'change'} or kind not in allowed_modules(PortalRuntime.auth_manager, session) or not source:
                    raise PortalError('没有可查询的通告关联。')
                key = hashlib.sha256(json.dumps([kind, source], ensure_ascii=False).encode()).hexdigest()
                document = PortalRuntime.state_store.get_document('notice_manual_binding_wait', key) or {}
                actor = str((session.get('user') or {}).get('open_id') or '')
                stored = document.get('payload') or {}
                if (not document or str(stored.get('scope') or '') != scope
                        or document.get('actor') != actor and not PortalRuntime.auth_manager.is_admin(session)):
                    return self._json_ok(request, session, {'state': ''})
                source_row = await asyncio.to_thread(
                    PortalRuntime.service._source_record_in_scope_snapshot,
                    record_id=source, work_type=kind, scope=scope)
                if source_row is None:
                    return self._json_ok(request, session, {'state': ''})
                fields = source_row.get('display_fields') or {}
                period = PortalRuntime.service.notice_source_period_snapshot({
                    'source_record_id': source, 'source_work_type': PortalRuntime.service._record_source_work_type(source_row),
                    'plan_month': fields.get('计划维护月份'), 'maintenance_cycle': fields.get('维护周期')})
                if period != stored.get('_source_period'):
                    return self._json_ok(request, session, {'state': ''})
                state = str(document.get('state') or '')
                identity = PortalRuntime.state_store.resolve_notice_identity(work_type=kind, source_record_id=source) or {}
                linked = canonical_target_record_id(identity)
                if linked and linked != canonical_target_record_id(stored):
                    return self._json_ok(request, session, {'state': ''})
                completed = PortalRuntime.completed_manual_binding(document, identity)
                if state == 'done' and not completed:
                    return self._json_ok(request, session, {'state': ''})
                message = ('目标通告已结束，正在核对飞书源表的实际结束时间和状态。' if state == 'pending' else
                           '关联等待已超过30分钟，请核对飞书引用表；后台仍会继续核验。' if state == 'attention_required' else
                           '关联已核验，正在更新显示。' if state == 'bound' else
                           '已绑定原通告，原通告已结束。' if state == 'done' else
                           '关联等待已暂停，请重新核对权限、周期和目标通告。' if state == 'blocked' else '')
                return self._json_ok(request, session, {'state': state, 'message': message, **completed})
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/notice-identity/bind")
        async def notice_identity_bind(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, NoticeIdentityBindRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                work_type = str(payload.get("work_type") or "maintenance").strip()
                binding_context = str(
                    payload.get("binding_context") or "ongoing"
                ).strip().lower()
                if binding_context not in {"planned", "ongoing"}:
                    raise PortalError("目标绑定上下文无效，请重新打开通告后再试。")
                notice_type = str(
                    payload.get("notice_type")
                    or NOTICE_TYPE_BY_WORK_TYPE.get(work_type)
                    or ""
                ).strip()
                source_record_id = str(payload.get("source_record_id") or "").strip()
                source_binding_only = bool(payload.get("source_binding_only"))
                target_record_id = str(
                    payload.get("target_record_id") or payload.get("record_id") or ""
                ).strip()
                active_item_id = str(payload.get("active_item_id") or "").strip()
                if target_record_id and is_local_record_id(target_record_id):
                    target_record_id = ""
                if not (source_record_id or target_record_id or active_item_id):
                    raise PortalError("缺少可绑定的源表记录、目标记录或本地进行中条目。")
                if source_binding_only:
                    if not (source_record_id and target_record_id):
                        raise PortalError("源表绑定缺少源表或目标记录。")
                    ongoing = await asyncio.to_thread(self._get_ongoing, scope)
                    await asyncio.to_thread(
                        PortalRuntime.service.validate_manual_source_binding,
                        scope=scope,
                        work_type=work_type,
                        source_record_id=source_record_id,
                        month=str(payload.get("source_month") or ""),
                        ongoing_items=ongoing,
                        target_record_id=target_record_id,
                        active_item_id=active_item_id,
                    )
                validation = await asyncio.to_thread(
                    PortalRuntime.service.validate_notice_identity_binding,
                    scope=scope,
                    work_type=work_type,
                    notice_type=notice_type,
                    source_record_id=source_record_id,
                    target_record_id=target_record_id,
                    active_item_id=active_item_id,
                    allow_finished=binding_context == "planned",
                    allow_unscoped_target=PortalRuntime.auth_manager.is_admin(
                        session
                    ),
                    fresh_target=True,
                )
                scope = str(validation.get("scope") or scope)
                work_type = str(validation.get("work_type") or work_type)
                notice_type = str(validation.get("notice_type") or notice_type)
                source_record_id = str(validation.get("source_record_id") or "")
                target_record_id = str(validation.get("target_record_id") or "")
                active_item_id = str(validation.get("active_item_id") or active_item_id)
                target_active_payload = (
                    dict(validation.get("_target_active_payload") or {})
                    if isinstance(validation.get("_target_active_payload"), dict)
                    else {}
                )
                target_finished = bool(validation.get("target_finished"))
                allow_planned_finished = bool(
                    binding_context == "planned"
                    and work_type
                    in {"maintenance", "change", "repair"}
                    and validation.get("source_found")
                    and target_finished
                )
                if (
                    target_record_id
                    and work_type in BINDABLE_NOTICE_TARGET_WORK_TYPES
                    and not bool(validation.get("target_active"))
                    and not allow_planned_finished
                ):
                    raise PortalError(
                        "该目标通告已不再是未结束状态，请重新查找后绑定。"
                    )

                identity_payload = dict(payload)
                identity_payload.pop("_target_maintenance_key", None)
                identity_payload.update(
                    {
                        "scope": scope,
                        "work_type": work_type,
                        "notice_type": notice_type,
                        "source_record_id": source_record_id,
                        "target_record_id": target_record_id,
                        "record_id": target_record_id or source_record_id,
                        "active_item_id": active_item_id,
                        "source_work_type": validation.get("source_work_type") or "",
                        "source_app_token": validation.get("source_app_token") or "",
                        "source_table_id": validation.get("source_table_id") or "",
                        "_source_period": validation.get("_source_period") or {},
                        "_target_actual_start_ms": validation.get("target_actual_start_ms"),
                    }
                )
                if target_finished:
                    if validation.get("target_building_codes"):
                        identity_payload["building_codes"] = validation["target_building_codes"]
                        identity_payload["building"] = PortalRuntime.service._building_label_from_codes(
                            identity_payload["building_codes"]
                        )
                    identity_payload["status"] = str(
                        validation.get("target_status") or "已结束"
                    ).strip()
                    identity_payload["ended_at"] = str(
                        validation.get("target_ended_at") or ""
                    ).strip()

                source_ended_synced = False
                if target_finished and work_type != WORK_TYPE_REPAIR:
                    wait_key = hashlib.sha256(json.dumps([work_type, source_record_id], ensure_ascii=False).encode()).hexdigest()
                    waiting = PortalRuntime.state_store.get_document('notice_manual_binding_wait', wait_key) or {}
                    if waiting.get('state') in {'pending', 'bound', 'attention_required'}:
                        waiting_payload = waiting.get('payload') or {}
                        actor = str((session.get('user') or {}).get('open_id') or '').strip()
                        same = (waiting.get('actor') == actor and canonical_target_record_id(waiting_payload) == target_record_id
                                and waiting_payload.get('_source_period') == identity_payload.get('_source_period')
                                and waiting_payload.get('ended_at') == identity_payload.get('ended_at'))
                        if same:
                            if waiting['state'] in {'pending', 'attention_required'}:
                                await asyncio.to_thread(PortalRuntime.process_manual_finished_bindings,
                                    retry={'key': wait_key, 'payload': waiting})
                            fresh_wait = PortalRuntime.state_store.get_document('notice_manual_binding_wait', wait_key) or {}
                            if fresh_wait.get('operation_id') != waiting['operation_id'] or fresh_wait.get('state') == 'blocked':
                                raise PortalError('原关联请求已变化，请刷新后核对计划和目标通告。')
                            if fresh_wait.get('state') == 'done':
                                identity = PortalRuntime.state_store.resolve_notice_identity(
                                    work_type=work_type, source_record_id=source_record_id) or {}
                                completed = PortalRuntime.completed_manual_binding(fresh_wait, identity)
                                if not completed:
                                    raise PortalError('原关联状态已变化，请刷新后核对。')
                                return self._json_ok(request, session, completed)
                            return self._json_ok(request, session, {
                                'binding_pending': True, 'binding_id': waiting['operation_id'],
                                'message': '目标通告已结束，正在核对飞书源表的实际结束时间和状态。',
                            })
                        from lan_bitable_template_portal.account_impersonation import COOKIE as impersonation_cookie
                        from lan_bitable_template_portal.portal_auth import topic_execution
                        if (hasattr(request.state, 'admin_impersonation_session') or request.cookies.get(impersonation_cookie)
                                or topic_execution(PortalRuntime.auth_manager, session) is not None):
                            raise PortalError('临时授权不能替换正在等待的关联，请使用原账号操作。')
                        if not PortalRuntime.state_store.cancel_pending_manual_notice_binding(
                                wait_key, str(waiting.get('operation_id') or ''), actor):
                            raise PortalError('该计划已有其他关联正在核验或已由其他人员提交，请刷新后核对。')
                    try:
                        source_ended_synced = await asyncio.to_thread(
                            PortalRuntime.service.sync_notice_source_ended_fields,
                            {**identity_payload, "_target_maintenance_key": validation.get("_target_maintenance_key")},
                        )
                    except NoticeSourcePending as exc:
                        # Temporary impersonation/topic grants cannot be safely
                        # carried into a task that can outlive the session.
                        from lan_bitable_template_portal.portal_auth import topic_execution
                        from lan_bitable_template_portal.account_impersonation import COOKIE as impersonation_cookie
                        actor = str((session.get('user') or {}).get('open_id') or '').strip()
                        if (not actor or hasattr(request.state, 'admin_impersonation_session')
                                or request.cookies.get(impersonation_cookie)
                                or topic_execution(PortalRuntime.auth_manager, session) is not None):
                            raise PortalError('源表尚未同步；当前临时身份不能创建延迟绑定，请同步后重试。') from exc
                        pending = await asyncio.to_thread(
                            PortalRuntime.queue_manual_finished_binding, identity_payload, actor)
                        return self._json_ok(request, session, {
                            'binding_pending': True, 'binding_id': pending['operation_id'],
                            'message': '目标通告已结束，正在核对飞书源表的实际结束时间和状态。',
                        })
                    if validation.get("source_found") and not source_ended_synced:
                        if work_type == WORK_TYPE_MAINTENANCE:
                            raise PortalError("目标记录已结束，但源表完成状态同步失败。提前完工的维保须与计划同月，且楼栋、项目、周期和实际开始时间一致。请核对两边的实际起止时间。")
                        raise PortalError("目标记录已结束，但源表完成状态同步失败，请重试绑定。")

                repair_relation: dict[str, Any] = {}
                if (
                    work_type == WORK_TYPE_REPAIR
                    and source_record_id.startswith("rec")
                    and target_record_id.startswith("rec")
                ):
                    repair_relation = await asyncio.to_thread(
                        PortalRuntime.service.bind_repair_notice_target,
                        summary_record_id=source_record_id,
                        target_record_id=target_record_id,
                        scope=scope,
                        active_item_id=active_item_id,
                        require_active=not target_finished,
                    )
                    if repair_relation.get("binding_pending"):
                        return self._json_ok(request, session, repair_relation)
                    related_event_id = str(
                        repair_relation.get("event_record_id") or ""
                    ).strip()
                    identity_payload["repair_management_record_id"] = (
                        source_record_id
                    )
                    if related_event_id:
                        identity_payload["source_event_id"] = related_event_id
                        identity_payload["related_event_record_id"] = (
                            related_event_id
                        )
                    PortalRuntime.clear_payload_cache()

                repair_projection = (
                    repair_relation.get("projection")
                    if isinstance(repair_relation.get("projection"), dict)
                    else {}
                )
                repair_projection_qt_event_ids = [
                    int(event_id)
                    for event_id in (repair_projection.get("qt_event_ids") or [])
                    if str(event_id or "").isdigit()
                ]

                def persist_binding() -> dict[str, Any]:
                    state_store = PortalRuntime.state_store
                    identity = state_store.upsert_notice_identity(
                        identity_payload,
                        origin="manual_notice_binding",
                    )
                    bound_active_item_id = str(
                        (identity or {}).get("active_item_id") or active_item_id
                    ).strip()
                    if target_finished:
                        finished_payload = dict(identity_payload)
                        removed = False
                        for row in state_store.list_qt_active_items(include_deleted=False):
                            row_payload = (
                                row.get("payload")
                                if isinstance(row.get("payload"), dict)
                                else {}
                            )
                            if str(row_payload.get("work_type") or "").strip() != work_type:
                                continue
                            if not (
                                canonical_target_record_id(row_payload)
                                == target_record_id
                                or active_item_id
                                and str(row.get("active_item_id") or "")
                                == active_item_id
                                or source_record_id
                                and str(row_payload.get("source_record_id") or "").strip()
                                == source_record_id
                            ):
                                continue
                            removed = (
                                PortalRuntime.service._enqueue_target_snapshot_active_delete(
                                    payload=row_payload,
                                    reason="manual_finished_target_binding",
                                )
                                or removed
                            )
                        PortalRuntime.service._mark_local_notice_finished_from_target(
                            finished_payload,
                            ended_at=str(validation.get("target_ended_at") or ""),
                        )
                        return {
                            "identity": identity or {},
                            "active_updated": removed,
                            "qt_event_id": 0,
                        }
                    binding_row = None
                    for row in state_store.list_visible_qt_active_items():
                        row_payload = (
                            row.get("payload")
                            if isinstance(row.get("payload"), dict)
                            else {}
                        )
                        if str(row_payload.get("work_type") or "").strip() != work_type:
                            continue
                        if (
                            canonical_target_record_id(row_payload) == target_record_id
                            or (
                                bound_active_item_id
                                and str(row.get("active_item_id") or "").strip()
                                == bound_active_item_id
                            )
                            or (
                                not source_binding_only
                                and source_record_id
                                and str(
                                    row_payload.get("source_record_id") or ""
                                ).strip()
                                == source_record_id
                            )
                        ):
                            binding_row = row
                            break
                    active_updated = bool(binding_row)
                    qt_event_id = (
                        repair_projection_qt_event_ids[0]
                        if repair_projection_qt_event_ids
                        else 0
                    )
                    resolved_active_item_id = bound_active_item_id
                    if target_record_id:
                        matched_row: dict[str, Any] = binding_row or {}
                        row_payload = (
                            matched_row.get("payload")
                            if isinstance(matched_row.get("payload"), dict)
                            else {}
                        )
                        merged = dict(row_payload)
                        if not source_binding_only or not row_payload:
                            merged.update(target_active_payload)
                        if not merged:
                            raise RuntimeError(
                                "目标未结束通告投影为空，请重新查找后绑定。"
                            )
                        resolved_active_item_id = str(
                            matched_row.get("active_item_id")
                            or bound_active_item_id
                            or merged.get("active_item_id")
                            or f"target-{work_type}-{target_record_id}"
                        ).strip()
                        merged.update(
                            {
                                "active_item_id": resolved_active_item_id,
                                "work_type": work_type,
                                "notice_type": notice_type,
                                "source_record_id": source_record_id,
                                "source_work_type": str(
                                    validation.get("source_work_type") or work_type
                                ).strip(),
                                "source_app_token": str(
                                    validation.get("source_app_token")
                                    or merged.get("source_app_token")
                                    or ""
                                ).strip(),
                                "source_table_id": str(
                                    validation.get("source_table_id")
                                    or merged.get("source_table_id")
                                    or ""
                                ).strip(),
                                "source_progress": "进行中",
                                "source_status": "进行中",
                                "target_record_id": target_record_id,
                                "record_id": target_record_id,
                            }
                        )
                        section = str(matched_row.get("section") or "other")
                        sort_order = int(matched_row.get("sort_order") or 0)
                        state_store.upsert_qt_active_item(
                            merged,
                            section=section,
                            sort_order=sort_order,
                            origin="manual_notice_binding",
                            allow_revive=True,
                        )
                        persisted = next(
                            (
                                row
                                for row in state_store.list_visible_qt_active_items()
                                if canonical_target_record_id(
                                    row.get("payload")
                                    if isinstance(row.get("payload"), dict)
                                    else {}
                                )
                                == target_record_id
                                and str(
                                    (
                                        row.get("payload")
                                        if isinstance(row.get("payload"), dict)
                                        else {}
                                    ).get("source_record_id")
                                    or ""
                                ).strip()
                                == source_record_id
                            ),
                            None,
                        )
                        if persisted is None:
                            raise RuntimeError(
                                "目标未结束通告未写入共享列表，请重试绑定。"
                            )
                        restore_visibility = getattr(
                            PortalRuntime.service,
                            "restore_ongoing_visibility",
                            None,
                        )
                        if callable(restore_visibility):
                            restore_visibility(merged)
                        qt_event_id = state_store.enqueue_outbox_event(
                            "qt_action",
                            {
                                "kind": "active_upsert",
                                "payload": {
                                    "item": {
                                        "active_item_id": resolved_active_item_id,
                                        "record_id": target_record_id,
                                        "notice_type": notice_type,
                                        "section": section,
                                        "sort_order": sort_order,
                                        "origin": "manual_notice_binding",
                                        "payload": merged,
                                    },
                                    "source": "manual_notice_binding",
                                },
                            },
                        )
                        active_updated = True
                    return {
                        "identity": identity or {},
                        "active_item_id": resolved_active_item_id,
                        "active_updated": active_updated,
                        "qt_event_id": qt_event_id,
                    }

                result = await asyncio.to_thread(persist_binding)
                source_time_warning = ''
                if (not target_finished and source_record_id and target_record_id
                        and MaintenancePortalService.notice_source_uses_actual_start(PortalRuntime.service, identity_payload)):
                    from lan_bitable_template_portal.account_impersonation import COOKIE as impersonation_cookie
                    from lan_bitable_template_portal.portal_auth import topic_execution
                    actor = str((session.get('user') or {}).get('open_id') or '').strip()
                    if (actor and not hasattr(request.state, 'admin_impersonation_session')
                            and not request.cookies.get(impersonation_cookie)
                            and topic_execution(PortalRuntime.auth_manager, session) is None):
                        source_time_warning = await asyncio.to_thread(PortalRuntime._queue_source_end_sync,
                            {**identity_payload, '_source_binding_actor': actor, 'operation_id': uuid.uuid4().hex},
                            target_record_id, notice_type, start_only=True)
                    else:
                        try:
                            synced = await asyncio.to_thread(PortalRuntime._sync_confirmed_source_end,
                                {**identity_payload, '_source_actual_start_only': True})
                            if not synced:
                                source_time_warning = '关联已保存，需核对目标通告的实际开始时间。'
                        except Exception as exc:
                            source_time_warning = '关联已保存，实际开始时间未确认：' + str(exc)
                binding_warnings = [*(repair_relation.get('warnings') or [])]
                if source_time_warning:
                    binding_warnings.append(source_time_warning)
                PortalRuntime.clear_payload_cache()
                with suppress(Exception):
                    PortalRuntime.service._touch_state_cache_version()
                return self._json_ok(
                    request,
                    session,
                    {
                        "scope": scope,
                        "work_type": work_type,
                        "notice_type": notice_type,
                        "source_record_id": source_record_id,
                        "target_record_id": target_record_id,
                        "active_item_id": result.get("active_item_id") or active_item_id,
                        "binding_context": binding_context,
                        "target_finished": target_finished,
                        "target_status": str(validation.get("target_status") or ""),
                        "target_ended_at": str(validation.get("target_ended_at") or ""),
                        "source_ended_synced": source_ended_synced,
                        "repair_management_record_id": (
                            source_record_id
                            if work_type == WORK_TYPE_REPAIR
                            else ""
                        ),
                        "event_record_id": str(
                            repair_relation.get("event_record_id") or ""
                        ).strip(),
                        "validation": {
                            key: value
                            for key, value in validation.items()
                            if key != "_target_active_payload"
                        },
                        "repair_relation": repair_relation,
                        "warnings": list(dict.fromkeys(binding_warnings)),
                        **result,
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/change-target-candidates/confirm")
        async def change_target_candidates_confirm(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, ChangeTargetConfirmRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                result = await asyncio.to_thread(
                    PortalRuntime.confirm_change_target_candidate,
                    scope=scope,
                    title=payload.get("title") or "",
                    start_time=payload.get("start_time") or "",
                    end_time=payload.get("end_time") or "",
                    action=payload.get("action") or "update",
                    record_id=payload.get("record_id") or "",
                )
                return self._json_ok(request, session, result)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/handover-links")
        async def save_handover_links(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(request, HandoverLinksSaveRequest)
                ).to_payload()
                data = PortalRuntime.service.save_handover_links(
                    payload.get("links") or {},
                    password=str(payload.get("password") or ""),
                )
                self._clear_read_cache()
                data = PortalRuntime.auth_manager.filter_handover_links(data, session)
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/handover-links-auth")
        async def handover_links_auth(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(request, HandoverLinksAuthRequest)
                ).to_payload()
                ok = PortalRuntime.service.verify_handover_settings_password(
                    str(payload.get("password") or "")
                )
                if not ok:
                    return JSONResponse(
                        {"ok": False, "error": "设置密码错误。"},
                        status_code=403,
                    )
                return {"ok": True, "data": {"authorized": True}}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/handover-password-reset/request")
        async def handover_password_reset_request(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                data = PortalRuntime.service.request_handover_password_reset()
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/handover-password-reset/confirm")
        async def handover_password_reset_confirm(request: Request):
            admin_response, _session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(
                        request, HandoverPasswordResetConfirmRequest
                    )
                ).to_payload()
                data = PortalRuntime.service.reset_handover_password_with_code(
                    reset_id=str(payload.get("reset_id") or ""),
                    code=str(payload.get("code") or ""),
                    new_password=str(payload.get("new_password") or ""),
                )
                return {"ok": True, "data": data}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/auth/permission-requests")
        async def create_permission_request(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, PermissionRequestCreate)
                ).to_payload()
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = PortalRuntime.auth_manager.create_permission_request(
                    open_id=str(user.get("open_id") or ""),
                    name=str(user.get("name") or user.get("en_name") or "飞书用户"),
                    scopes=payload.get("scopes") or [],
                    reason=str(payload.get("reason") or ""),
                    approver_open_id=str(payload.get("approver_open_id") or ""),
                    requested_access=payload.get("requested_access"),
                )
                if data.get("approver_open_id"):
                    cards = getattr(self, "_permission_cards", None)
                    if cards:
                        cards.enqueue(data["request_id"])
                    self._clear_read_cache(("auth_status",))
                    return self._json_ok(request, session, {"request": data})
                recipients = PortalRuntime.auth_manager.admin_open_ids()
                labels = "、".join(data.get("requested_scope_labels") or [])
                reason = str(data.get("reason") or "").strip() or "未填写"
                text = (
                    "南通基地-运维灯塔工作台有新的权限申请待审批。\n"
                    f"申请人：{data.get('name') or '飞书用户'}\n"
                    f"openid：{data.get('open_id') or ''}\n"
                    f"申请范围：{labels}\n"
                    f"申请原因：{reason}\n"
                    f"申请编号：{data.get('request_id') or ''}\n"
                    "请管理员进入门户 管理/诊断 -> 权限 -> 权限申请 进行审批。"
                )
                self._submit_background(
                    "LANPortalPermissionRequestNotify",
                    _send_text_to_open_ids_guarded,
                    text,
                    recipients,
                )
                self._clear_read_cache(("auth_status",))
                data["notification"] = {
                    "ok": True,
                    "recipients_count": len(recipients),
                    "message": "已提交，等待管理员审批",
                }
                return self._json_ok(request, session, {"request": data})
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/auth/permission-requests/confirm")
        async def confirm_permission_request(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, PermissionRequestConfirm)
                ).to_payload()
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                permissions = PortalRuntime.auth_manager.confirm_permission_request(
                    open_id=str(user.get("open_id") or ""),
                    request_id=str(payload.get("request_id") or ""),
                    code=str(payload.get("code") or ""),
                    updated_by=str(user.get("open_id") or "permission_request"),
                )
                self._clear_read_cache(("auth_status",))
                refreshed_session = self._current_session(request) or session
                return self._json_ok(
                    request,
                    refreshed_session,
                    {"approved": True, "permissions": permissions},
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/auth/permissions")
        async def save_permissions(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(request, AuthPermissionsSaveRequest)
                ).to_payload()
                actor = session.get("user") if isinstance(session.get("user"), dict) else {}
                data, changed_open_ids = PortalRuntime.auth_manager.save_permissions_payload(
                    payload.get("users") or [],
                    updated_by=str(actor.get("open_id") or ""),
                )
                self._clear_read_cache(("auth_status",))
                if changed_open_ids:
                    actor_name = str(actor.get("name") or actor.get("en_name") or "管理员")
                    text = (
                        "南通基地-运维灯塔工作台权限已更新。\n"
                        f"操作人：{actor_name}\n"
                        "请重新进入门户或刷新页面查看最新楼栋权限。"
                    )
                    self._submit_background(
                        "LANPortalPermissionNotify",
                        _send_text_to_open_ids_guarded,
                        text,
                        changed_open_ids,
                    )
                    notify_message = "已加入飞书通知队列"
                else:
                    notify_message = "无权限变更通知"
                data = PortalRuntime.auth_manager.management_permissions_payload(actor.get('open_id'))
                data["changed_open_ids"] = changed_open_ids
                data["notification"] = {
                    "ok": True,
                    "message": notify_message,
                    "recipients_count": len(changed_open_ids),
                }
                return self._json_ok(request, session, data)
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/auth/permission-directory/grant")
        async def grant_permission_directory(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(
                        request, PermissionDirectoryGrantRequest
                    )
                ).to_payload()
                await asyncio.to_thread(self._account_directory)
                resolved = await asyncio.to_thread(
                    PortalRuntime.service.resolve_permission_directory_grants,
                    payload.get("record_ids") or [],
                    payload.get("scopes") or [],
                )
                grants = resolved.get("grants") or []
                if not grants:
                    failed = resolved.get("failed") or []
                    reason = str((failed[0] if failed else {}).get("error") or "没有可授权的人员")
                    raise PortalError(reason)
                actor = session.get("user") if isinstance(session.get("user"), dict) else {}
                data, changed_open_ids, items = (
                    PortalRuntime.auth_manager.bulk_merge_permission_users(
                        grants,
                        updated_by=str(actor.get("open_id") or ""),
                    )
                )
                self._clear_read_cache(("auth_status",))
                if changed_open_ids:
                    actor_name = str(actor.get("name") or actor.get("en_name") or "管理员")
                    text = (
                        "南通基地-运维灯塔工作台权限已更新。\n"
                        f"操作人：{actor_name}\n"
                        "请重新进入门户或刷新页面查看最新楼栋权限。"
                    )
                    self._submit_background(
                        "LANPortalPermissionDirectoryNotify",
                        _send_text_to_open_ids_guarded,
                        text,
                        changed_open_ids,
                    )
                return self._json_ok(
                    request,
                    session,
                    {
                        "permissions": PortalRuntime.auth_manager.management_permissions_payload(actor.get('open_id')),
                        "items": items,
                        "failed": resolved.get("failed") or [],
                        "changed_count": len(changed_open_ids),
                        "selected_count": int(resolved.get("selected_count") or 0),
                    },
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/auth/permissions/remove")
        async def remove_permission_user(request: Request):
            admin_response, session = self._require_admin_response(request)
            if admin_response is not None:
                return admin_response
            try:
                payload = (
                    await self._read_model_request(
                        request, AuthPermissionRemoveRequest
                    )
                ).to_payload()
                open_id = str(payload.get("open_id") or "").strip()
                actor = session.get("user") if isinstance(session.get("user"), dict) else {}
                actor_open_id = str(actor.get("open_id") or "").strip()
                if open_id and open_id == actor_open_id:
                    raise PortalError("不能删除当前登录管理员自己的权限。")
                current_permissions = (
                    PortalRuntime.auth_manager.get_permissions_payload()
                )
                deleted_user = next(
                    (
                        item
                        for item in (current_permissions.get("users") or [])
                        if str(item.get("open_id") or "").strip() == open_id
                    ),
                    {},
                )
                permissions, removed = PortalRuntime.auth_manager.remove_permission_user(
                    open_id,
                    updated_by=actor_open_id,
                )
                if removed:
                    self._record_deletion_audit(
                        source="网页",
                        deletion_type="删除权限用户",
                        business_type="门户权限",
                        scope="、".join(
                            str(item or "").strip()
                            for item in (deleted_user.get("scopes") or [])
                            if str(item or "").strip()
                        ),
                        record_name=str(
                            deleted_user.get("name") or open_id
                        ).strip(),
                        actor_name=str(
                            actor.get("name") or actor.get("en_name") or ""
                        ),
                        actor_open_id=actor_open_id,
                        local_record_id=open_id,
                        operation_id=str(payload.get("operation_id") or ""),
                        detail={
                            "role": str(deleted_user.get("role") or ""),
                            "enabled": deleted_user.get("enabled") is not False,
                        },
                    )
                try:
                    self._clear_read_cache(("auth_status",))
                except Exception as cleanup_exc:
                    log_warning(
                        "权限用户已删除，但登录状态缓存清理失败: "
                        f"open_id={open_id}: {cleanup_exc}"
                    )
                return self._json_ok(
                    request,
                    session,
                    {"permissions": PortalRuntime.auth_manager.management_permissions_payload(actor_open_id), "removed": removed},
                )
            except Exception as exc:
                return self._portal_error_response(exc, default_status=400)

        @app.post("/api/generate")
        async def generate_templates(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, GenerateTemplatesRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session,
                    payload.get("scope")
                    or PortalRuntime.auth_manager.default_scope(session)
                    or "ALL",
                )
                drafts = payload.get("drafts") or []
                await asyncio.to_thread(
                    PortalRuntime.service.assert_generated_drafts_allowed,
                    drafts,
                    scope=scope,
                )
                generated = await asyncio.to_thread(
                    PortalRuntime.service.generate_templates,
                    drafts,
                )
                return {"ok": True, "data": {"items": generated}}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.post("/api/send-generated")
        async def send_generated(request: Request):
            session = self._current_session(request)
            if session is None:
                return self._auth_required_response()
            try:
                payload = (
                    await self._read_model_request(request, SendGeneratedRequest)
                ).to_payload()
                scope = self._authorized_scope_or_error(
                    session,
                    payload.get("scope")
                    or PortalRuntime.auth_manager.default_scope(session)
                    or "ALL",
                )
                items = payload.get("items") or []
                await asyncio.to_thread(
                    PortalRuntime.service.assert_generated_items_allowed,
                    items,
                    scope=scope,
                )
                notice_callback = PortalRuntime.notice_callback or self._enqueue_notice_outbox
                results = await asyncio.to_thread(
                    PortalRuntime.service.send_generated_templates,
                    items,
                    notice_callback=notice_callback,
                )
                return {"ok": True, "data": {"items": results}}
            except Exception as exc:
                return self._portal_error_response(exc, default_status=403)

        @app.get("/api/qt-active-items/stream")
        async def qt_active_items_stream(request: Request):
            return StreamingResponse(
                self._qt_active_items_stream(request),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-store"},
            )

        @app.get("/api/qt/shell/bootstrap")
        def qt_shell_bootstrap(request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny

            def _active_payload(item: dict) -> dict:
                payload = item.get("payload")
                return payload if isinstance(payload, dict) else item

            def _is_ended(item: dict) -> bool:
                return is_notice_confirmed_ended(_active_payload(item))

            ended_rows: list[dict] = []
            event_lifecycle_rows: list[dict] = []
            visible_candidate_rows = 0
            rows = PortalRuntime.state_store.list_qt_active_items()
            for row in rows:
                payload = _active_payload(row)
                if _is_ended(row):
                    ended_rows.append(row)
                    continue
                if str(payload.get("notice_type") or row.get("notice_type") or "").strip() == "事件通告":
                    event_lifecycle_rows.append(row)
                visible_candidate_rows += 1
            active_items = [
                item
                for item in PortalRuntime.state_store.list_visible_qt_active_items()
                if not _is_ended(item)
            ]
            hidden_duplicate_rows = max(
                0,
                visible_candidate_rows - len(active_items),
            )
            clipboard_candidates = PortalRuntime.state_store.list_clipboard_candidates(
                status="pending",
                limit=100,
            )
            dialog_sessions = PortalRuntime.state_store.list_dialog_sessions(
                status="pending",
                limit=50,
            )
            qt_active_items = PortalRuntime.state_store.qt_active_items_stats()
            qt_bridge = PortalRuntime.state_store.get_backend_runtime("qt_bridge")
            runtime_limits = PortalRuntime.runtime_limits()
            runtime_pressure = PortalRuntime.runtime_pressure()

            def _repair_active_items() -> None:
                for row in ended_rows:
                    payload = _active_payload(row)
                    active_item_id = str(row.get("active_item_id") or "")
                    record_id = str(row.get("record_id") or "")
                    PortalRuntime.state_store.delete_qt_active_item_and_enqueue(
                        active_item_id=active_item_id,
                        record_id=record_id,
                        channel="qt_action",
                        payload={
                            "kind": "active_delete",
                            "payload": {
                                "active_item_id": active_item_id,
                                "record_id": record_id,
                                "target_record_id": record_id,
                                "source_record_id": str(
                                    payload.get("source_record_id") or ""
                                ),
                                "work_type": str(payload.get("work_type") or ""),
                                "source": "qt_shell_bootstrap_finished",
                            },
                        },
                    )
                if event_lifecycle_rows:
                    self._reconcile_finished_qt_event_items(event_lifecycle_rows)

            self._submit_background(
                "QtShellBootstrapActiveRepair",
                _repair_active_items,
            )
            return {
                "ok": True,
                "data": {
                    "active_items": active_items,
                    "history_items": [],
                    "clipboard_candidates": clipboard_candidates,
                    "dialog_sessions": dialog_sessions,
                    "runtime_limits": runtime_limits,
                    "runtime_pressure": runtime_pressure,
                    "qt_active_items": qt_active_items,
                    "active_visibility": {
                        "month": current_local_month_key(),
                        "hidden_outside_month": 0,
                        "hidden_duplicates": hidden_duplicate_rows,
                        "mode": "all_active",
                    },
                    "qt_bridge": qt_bridge or {},
                },
            }

        @app.get("/api/qt/notice-operations/{operation_id}")
        async def qt_notice_operation(operation_id: str, request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            from lan_bitable_template_portal.qt_event_delivery import QtEventDelivery
            operation_id = str(operation_id or "").strip()
            delivery = QtEventDelivery(PortalRuntime).status(operation_id)
            if delivery:
                return {"ok": True, "data": delivery}
            operation = PortalRuntime.state_store.get_notice_remote_operation(operation_id)
            if not isinstance(operation, dict):
                return {"ok": True, "data": None}
            return {
                "ok": True,
                "data": {
                    "operation_id": str(operation.get("operation_id") or ""),
                    "operation_type": str(operation.get("operation_type") or ""),
                    "status": str(operation.get("status") or ""),
                    "target_record_id": str(
                        operation.get("target_record_id") or ""
                    ),
                    "observed_record_version": str(
                        operation.get("observed_record_version") or ""
                    ),
                    "result": dict(operation.get("result") or {}),
                    "error": str(operation.get("error") or ""),
                    "updated_at": float(operation.get("updated_at") or 0),
                },
            }

        @app.post("/api/qt/commands")
        async def qt_commands(request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            payload = (
                await self._read_model_request(
                    request,
                    QtCommandRequest,
                    reject_large_inline_images=True,
                )
            ).to_payload()
            command = str(payload.get("command") or "").strip().lower()
            try:
                if command in {"notice_upload", "notice_update", "notice_end", "notice_archive"}:
                    action_map = {
                        "notice_upload": "upload",
                        "notice_update": "update",
                        "notice_end": "end",
                        "notice_archive": "upload_replace",
                    }
                    action_name_map = {
                        "notice_upload": "上传",
                        "notice_update": "更新",
                        "notice_end": "结束",
                        "notice_archive": "归档",
                    }
                    command_payload = dict(payload.get("payload") or {})
                    command_payload["action_type"] = action_map[command]
                    command_payload = normalize_notice_identity_payload(command_payload)
                    data_dict = (
                        command_payload.get("data_dict")
                        if isinstance(command_payload.get("data_dict"), dict)
                        else {}
                    )
                    notice_type = str(
                        data_dict.get("notice_type")
                        or command_payload.get("notice_type")
                        or ""
                    ).strip()
                    guard = getattr(PortalRuntime.service, '_notice_plan_guard', None)
                    maintenance_archive = command == 'notice_archive' and (
                        data_dict.get('work_type') == 'maintenance' or notice_type in {'维保通告', '维护通告'})
                    if callable(guard) and not maintenance_archive:
                        from lan_bitable_template_portal.portal_service import PortalConfirmationRequiredError
                        try:
                            await asyncio.to_thread(guard, {**data_dict, 'notice_type': notice_type, 'action': action_map[command]})
                        except PortalConfirmationRequiredError as exc:
                            return {'ok': True, 'data': {'ok': False, 'message': str(exc), 'details': exc.details,
                                'confirmation_required': True, 'record_id': data_dict.get('record_id', '')}}
                    delivery = None
                    delivery_replay = False
                    if notice_type == "事件通告" and command != "notice_archive" and command_payload.get("operation_id"):
                        from lan_bitable_template_portal.account_impersonation import CURRENT_IMPERSONATION
                        from lan_bitable_template_portal.qt_event_delivery import QtEventDelivery
                        if not CURRENT_IMPERSONATION.get():
                            candidate = QtEventDelivery(PortalRuntime)
                            operation_id = str(command_payload["operation_id"]).strip()
                            delivery_replay = bool(candidate.operation(operation_id))
                            if delivery_replay or not PortalRuntime.state_store.get_notice_remote_operation(operation_id):
                                delivery = candidate
                    audit_id = "" if delivery_replay else begin_business_audit(
                        PortalRuntime.state_store,
                        domain=(
                            "event"
                            if notice_type == "事件通告"
                            else "notice"
                        ),
                        action=f"qt_{action_map[command]}",
                        operation_id=str(
                            command_payload.get("operation_id") or ""
                        ),
                        scope=str(
                            data_dict.get("scope")
                            or command_payload.get("scope")
                            or ""
                        ),
                        active_item_id=str(
                            data_dict.get("active_item_id")
                            or command_payload.get("active_item_id")
                            or ""
                        ),
                        source_record_id=str(
                            data_dict.get("source_record_id")
                            or command_payload.get("source_record_id")
                            or ""
                        ),
                        target_record_id=str(
                            data_dict.get("target_record_id")
                            or data_dict.get("record_id")
                            or command_payload.get("target_record_id")
                            or command_payload.get("record_id")
                            or ""
                        ),
                        metadata={
                            "notice_type": notice_type,
                            "work_type": data_dict.get("work_type")
                            or command_payload.get("work_type"),
                        },
                    )
                    try:
                        if delivery:
                            data = await asyncio.to_thread(delivery.submit, command_payload, audit_id)
                        else:
                            data = await asyncio.to_thread(PortalRuntime.execute_local_notice_upload, command_payload)
                    except Exception as exc:
                        operation_id = str(command_payload.get("operation_id") or data_dict.get("operation_id") or "")
                        operation = {}
                        try:
                            operation = PortalRuntime._get_notice_remote_operation(operation_id) or {}
                        except Exception as status_exc:
                            log_warning(f"Qt 上传异常后的操作状态读取失败: {status_exc}")
                        saved_result = operation.get("result") or {}
                        remote_written = operation.get("status") in {"remote_written", "completed"}
                        saved_target = str(operation.get("target_record_id") or saved_result.get("record_id") or "")
                        if audit_id:
                            finish_business_audit(
                                PortalRuntime.state_store,
                                audit_id,
                                success=False,
                                error=str(exc),
                                error_stage="execute",
                                remote_written=remote_written,
                            )
                        fail_record_id = str(
                            data_dict.get("target_record_id")
                            or data_dict.get("record_id")
                            or command_payload.get("target_record_id")
                            or command_payload.get("record_id")
                            or ""
                        ).strip()
                        return {
                            "ok": True,
                            "data": {
                                "ok": False,
                                "name": action_name_map.get(command, "上传"),
                                "message": (f"多维已写入，本地同步待继续：{exc}" if remote_written else str(exc)),
                                "record_id": fail_record_id,
                                "real_record_id": saved_target if remote_written else "",
                                "target_record_id": saved_target,
                                "operation_id": operation_id,
                                "remote_written": remote_written,
                                "retry_same_operation": remote_written or operation.get("status") == "executing" or bool(saved_result.get("retry_same_operation")),
                            },
                        }
                    if delivery:
                        return {"ok": True, "data": data}
                    if data.get("queued"):
                        PortalRuntime.service.mark_job(data["job_id"], business_audit_id=audit_id)
                        return {"ok": True, "data": data}
                    finish_business_audit(
                        PortalRuntime.state_store,
                        audit_id,
                        success=bool((data or {}).get("ok")),
                        result=data if isinstance(data, dict) else {},
                        error=(
                            ""
                            if bool((data or {}).get("ok"))
                            else str((data or {}).get("message") or "上传失败")
                        ),
                        error_stage=(
                            ""
                            if bool((data or {}).get("ok"))
                            else "remote_write"
                        ),
                        remote_written=bool(
                            (data or {}).get("remote_written")
                            or (
                                bool((data or {}).get("ok"))
                                and (
                                    (data or {}).get("real_record_id")
                                    or (data or {}).get("record_id")
                                )
                            )
                        ),
                    )
                    PortalRuntime.clear_payload_cache()
                    self._clear_read_cache()
                    return {"ok": True, "data": data}
                if command == "delete_active_item":
                    command_payload = dict(payload.get("payload") or {})
                    raw_delete_payload = command_payload
                    if isinstance(command_payload.get("data_dict"), dict):
                        raw_delete_payload = command_payload.get("data_dict") or {}
                    elif isinstance(command_payload.get("data"), dict):
                        raw_delete_payload = command_payload.get("data") or {}
                    delete_payload = normalize_notice_identity_payload(
                        dict(raw_delete_payload)
                    )
                    scope = str(delete_payload.get("scope") or "ALL").strip() or "ALL"
                    try:
                        PortalRuntime.service.validate_ongoing_delete_item(
                            delete_payload,
                            scope=scope,
                        )
                    except Exception as exc:
                        return {
                            "ok": True,
                            "data": {"ok": False, "message": str(exc)},
                        }
                    resolved_target_record_id = canonical_target_record_id(
                        delete_payload
                    )
                    local_only_candidate = (
                        not resolved_target_record_id
                        or is_local_record_id(resolved_target_record_id)
                        or bool(delete_payload.get("_is_placeholder_record"))
                    )
                    command_payload = {"data_dict": delete_payload}
                    delete_action = (PortalRuntime.execute_local_remove_active_item if local_only_candidate
                                     else PortalRuntime.execute_local_delete_active_item)
                    if delete_payload.get("notice_type") == "事件通告" or delete_payload.get("work_type") == "event":
                        from functools import partial
                        from lan_bitable_template_portal.qt_event_delivery import QtEventDelivery
                        delete_action = partial(QtEventDelivery(PortalRuntime).delete_active_item, local_only=local_only_candidate)
                    data = await asyncio.to_thread(delete_action, command_payload)
                    if local_only_candidate and (data or {}).get("ok"):
                        data["local_only_removed"] = True
                        data["message"] = "未上传通告已从本地显示中移除。"
                    delete_ok = bool((data or {}).get("ok"))
                    remote_deleted = bool((data or {}).get("remote_deleted"))
                    cleanup_retry_warning = ""
                    if not delete_ok and remote_deleted and not bool(
                        (data or {}).get("local_cleanup_completed")
                    ):
                        cleanup_retry_warning = str(
                            (data or {}).get("message") or "本地清理首次失败。"
                        )
                        data = await asyncio.to_thread(
                            delete_action,
                            command_payload,
                        )
                        delete_ok = bool((data or {}).get("ok"))
                        remote_deleted = bool((data or {}).get("remote_deleted"))
                    if not delete_ok:
                        return {"ok": True, "data": data}
                    for identity_field in ("source_record_id", "work_type"):
                        resolved_value = str(
                            (data or {}).get(identity_field) or ""
                        ).strip()
                        if resolved_value:
                            delete_payload[identity_field] = resolved_value
                    scope = str(delete_payload.get("scope") or "ALL").strip() or "ALL"
                    self._record_deletion_audit(
                        source="Qt",
                        deletion_type=(
                            "移除未上传通告"
                            if local_only_candidate
                            else "删除通告"
                        ),
                        business_type=self._deletion_business_type(
                            delete_payload
                        ),
                        scope=self._deletion_scope(delete_payload, scope),
                        record_name=self._deletion_record_name(delete_payload),
                        actor_name=str(
                            delete_payload.get("_auth_user_name")
                            or delete_payload.get("operator_name")
                            or "Qt客户端"
                        ),
                        actor_open_id=str(
                            delete_payload.get("_auth_open_id")
                            or delete_payload.get("operator_open_id")
                            or ""
                        ),
                        source_record_id=str(
                            delete_payload.get("source_record_id") or ""
                        ),
                        target_record_id=str(
                            data.get("record_id")
                            or delete_payload.get("target_record_id")
                            or ""
                        ),
                        local_record_id=str(
                            data.get("active_item_id")
                            or delete_payload.get("active_item_id")
                            or ""
                        ),
                        remote_deleted=remote_deleted,
                        local_only=local_only_candidate,
                        operation_id=str(
                            delete_payload.get("operation_id")
                            or command_payload.get("operation_id")
                            or ""
                        ),
                        detail={"delete_ok": delete_ok},
                    )
                    cleanup_warnings: list[str] = (
                        [cleanup_retry_warning] if cleanup_retry_warning else []
                    )
                    if cleanup_retry_warning:
                        data["cleanup_recovered"] = True
                    if not bool((data or {}).get("local_cleanup_completed")):
                        try:
                            data.update(
                                PortalRuntime.service.discard_deleted_ongoing_state(
                                    delete_payload,
                                    scope=scope,
                                    reset_source_plan=bool(
                                        (data or {}).get("remote_deleted")
                                    ),
                                )
                            )
                        except Exception as cleanup_exc:
                            cleanup_warnings.append(f"清理本地状态失败：{cleanup_exc}")
                    try:
                        PortalRuntime.clear_payload_cache()
                        self._clear_read_cache()
                        self._notify_qt_active_streams()
                    except Exception as cleanup_exc:
                        cleanup_warnings.append(f"刷新本地缓存失败：{cleanup_exc}")
                    if not bool((data or {}).get("qt_event_id")):
                        try:
                            data["qt_event_id"] = PortalRuntime.state_store.enqueue_outbox_event(
                            "qt_action",
                            {
                                "kind": "active_delete",
                                "payload": {
                                    "active_item_id": str(
                                        data.get("active_item_id")
                                        or delete_payload.get("active_item_id")
                                        or ""
                                    ),
                                    "record_id": str(
                                        data.get("record_id")
                                        or delete_payload.get("target_record_id")
                                        or ""
                                    ),
                                    "source_record_id": str(
                                        delete_payload.get("source_record_id") or ""
                                    ),
                                    "work_type": str(
                                        delete_payload.get("work_type") or ""
                                    ),
                                    "notice_type": str(
                                        delete_payload.get("notice_type") or ""
                                    ),
                                },
                            },
                            )
                        except Exception as cleanup_exc:
                            cleanup_warnings.append(f"Qt 删除事件入队失败：{cleanup_exc}")
                    if cleanup_warnings:
                        data["cleanup_warning"] = "；".join(
                            dict.fromkeys(cleanup_warnings)
                        )
                    return {"ok": True, "data": data}
                if command == "apply_notice_undo":
                    command_payload = dict(payload.get("payload") or {})
                    undo_id = str(command_payload.get("undo_id") or "").strip()
                    if not undo_id:
                        return JSONResponse(
                            {"ok": False, "error": "缺少 undo_id"},
                            status_code=400,
                        )
                    job_id = await asyncio.to_thread(
                        PortalRuntime.service.create_notice_undo_job,
                        undo_id,
                        scope=str(command_payload.get("scope") or "ALL"),
                        auth_open_id=str(command_payload.get("auth_open_id") or "qt"),
                        auth_user_name=str(command_payload.get("auth_user_name") or "Qt"),
                    )
                    self._submit_notice_undo_job(
                        job_id,
                        name=f"ClipFlowUndoJob-{job_id[:8]}",
                    )
                    job = PortalRuntime.service.get_job(job_id) or {}
                    return {
                        "ok": True,
                        "data": {
                            "ok": True,
                            "job_id": job_id,
                            "initial_phase": job.get("phase") or "undo_queued",
                        },
                    }
                if command == "list_notice_undos":
                    command_payload = dict(payload.get("payload") or {})
                    items = await asyncio.to_thread(
                        PortalRuntime.service.list_available_notice_undos,
                        scope=str(command_payload.get("scope") or "ALL").strip() or "ALL",
                        action_type=str(command_payload.get("action_type") or ""),
                        since_seconds=float(command_payload.get("since_seconds") or 0),
                    )
                    return {"ok": True, "data": {"ok": True, "items": items}}
                if command == "set_today_in_progress":
                    command_payload = dict(payload.get("payload") or {})
                    data = await asyncio.to_thread(
                        PortalRuntime.execute_local_today_progress_update,
                        command_payload,
                    )
                    PortalRuntime.clear_payload_cache()
                    self._clear_read_cache()
                    return {"ok": True, "data": data}
                if command == "validate_record_id":
                    command_payload = dict(payload.get("payload") or {})
                    record_id = str(command_payload.get("record_id") or "").strip()
                    notice_type = str(command_payload.get("notice_type") or "").strip()
                    if not record_id:
                        return {
                            "ok": True,
                            "data": {"ok": False, "message": "缺少 record_id。"},
                        }
                    if not notice_type:
                        return {
                            "ok": True,
                            "data": {"ok": False, "message": "缺少通告类型。"},
                        }
                    ok, result = await asyncio.to_thread(
                        query_record_by_id,
                        record_id,
                        notice_type,
                    )
                    return {
                        "ok": True,
                        "data": {
                            "ok": bool(ok),
                            "message": "" if ok else str(result or "未找到对应记录。"),
                        },
                    }
                if command == "query_record_by_id":
                    command_payload = dict(payload.get("payload") or {})
                    record_id = str(command_payload.get("record_id") or "").strip()
                    notice_type = str(command_payload.get("notice_type") or "").strip()
                    if not record_id:
                        return {
                            "ok": True,
                            "data": {"ok": False, "message": "缺少 record_id。"},
                        }
                    if not notice_type:
                        return {
                            "ok": True,
                            "data": {"ok": False, "message": "缺少通告类型。"},
                        }
                    ok, result = await asyncio.to_thread(
                        query_record_by_id,
                        record_id,
                        notice_type,
                    )
                    return {
                        "ok": True,
                        "data": {
                            "ok": bool(ok),
                            "record": result if ok and isinstance(result, dict) else {},
                            "message": "" if ok else str(result or "查询记录失败。"),
                        },
                    }
                return JSONResponse(
                    {"ok": False, "error": f"不支持的 Qt command: {command or '-'}"},
                    status_code=400,
                )
            except Exception as exc:
                return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)

        @app.post("/api/qt/dialog-result")
        async def qt_dialog_result(request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            payload = (
                await self._read_model_request(request, QtDialogResultRequest)
            ).to_payload()
            session_id = str(payload.get("session_id") or "").strip()
            if not session_id:
                return JSONResponse({"ok": False, "error": "缺少 session_id"}, status_code=400)
            updated = PortalRuntime.state_store.mark_dialog_session(
                session_id,
                str(payload.get("status") or "completed"),
                payload={"result": payload.get("result")},
            )
            if not updated:
                return JSONResponse({"ok": False, "error": "dialog session 不存在"}, status_code=404)
            return {"ok": True, "data": {"session_id": session_id}}

        @app.post("/api/qt/dialog-sessions")
        async def qt_dialog_sessions(request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            payload = (
                await self._read_model_request(request, QtDialogSessionRequest)
            ).to_payload()
            session_id = str(payload.get("session_id") or "").strip() or uuid.uuid4().hex
            dialog_type = str(payload.get("type") or payload.get("dialog_type") or "dialog").strip()
            stored_payload = {
                "session_id": session_id,
                "type": dialog_type,
                "action_type": str(payload.get("action_type") or "").strip(),
                "record_id": str(payload.get("record_id") or "").strip(),
                "active_item_id": str(payload.get("active_item_id") or "").strip(),
                "created_by": "qt",
                "created_at": time.time(),
                "payload": payload.get("payload") if isinstance(payload.get("payload"), dict) else {},
            }
            PortalRuntime.state_store.upsert_dialog_session(
                session_id,
                session_type=dialog_type,
                payload=stored_payload,
                status="pending",
            )
            return {"ok": True, "data": {"session_id": session_id, "payload": stored_payload}}

        @app.post("/api/qt/clipboard-candidates/{candidate_id}/ack")
        async def qt_clipboard_candidate_ack(candidate_id: str, request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            payload = (
                await self._read_model_request(request, QtClipboardAckRequest)
            ).to_payload()
            ok = bool(payload.get("ok", True))
            status = "done" if ok else str(payload.get("status") or "failed")
            updated = PortalRuntime.state_store.mark_clipboard_candidate(
                candidate_id,
                status,
                payload={"ack": payload},
            )
            if not updated:
                return JSONResponse({"ok": False, "error": "clipboard candidate 不存在"}, status_code=404)
            return {"ok": True, "data": {"candidate_id": candidate_id, "status": status}}

        @app.get("/api/qt/events")
        async def qt_events(request: Request, limit: int = 1):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            items = PortalRuntime.state_store.lease_outbox_events(
                "qt_action",
                limit=max(1, min(int(limit or 1), 5)),
                lease_seconds=30,
            )
            return {"ok": True, "data": {"items": items}}

        @app.get("/api/qt/events/stream")
        async def qt_events_stream(request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            return StreamingResponse(
                self._qt_event_stream(request),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-store"},
            )

        @app.post("/api/qt/events/{event_id}/ack")
        async def qt_event_ack(event_id: int, request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            payload = (
                await self._read_model_request(request, QtEventAckRequest)
            ).to_payload()
            ok = bool((payload or {}).get("ok", True))
            error = str((payload or {}).get("error") or "")
            event = PortalRuntime.state_store.mark_outbox_event(
                event_id,
                "done" if ok else "pending",
                error=error,
                max_attempts=3,
            )
            event_status = str((event or {}).get("status") or ("done" if ok else "pending"))
            event_payload = (event or {}).get("payload") if isinstance(event, dict) else {}
            event_payload = event_payload if isinstance(event_payload, dict) else {}
            event_kind = str(event_payload.get("kind") or "").strip()
            job_id = str(event_payload.get("job_id") or "").strip()
            if job_id:
                if event_status == "failed":
                    PortalRuntime.service.mark_job(
                        job_id,
                        phase="failed",
                        error=error or "Qt 事件连续执行失败。",
                        qt_event_attempts=int((event or {}).get("attempts") or 0),
                    )
                elif not ok:
                    PortalRuntime.service.mark_job(
                        job_id,
                        phase="qt_queued",
                        qt_phase="outbox_retry",
                        qt_event_attempts=int((event or {}).get("attempts") or 0),
                        qt_event_error=error,
                    )
            if event_kind == "ongoing_delete" and ok and event_status == "done":
                delete_payload = event_payload.get("payload")
                delete_payload = delete_payload if isinstance(delete_payload, dict) else {}
                try:
                    scope = str(delete_payload.get("scope") or "ALL")
                    data = PortalRuntime.service.discard_deleted_ongoing_state(
                        delete_payload, scope=scope
                    )
                    PortalRuntime.clear_payload_cache()
                except Exception as exc:
                    PortalRuntime.state_store.mark_outbox_event(
                        event_id,
                        "pending",
                        error=f"Qt 已处理删除，但本地状态清理失败: {exc}",
                        max_attempts=3,
                    )
            if event_kind == "clipboard_candidate":
                candidate_payload = event_payload.get("payload")
                candidate_payload = candidate_payload if isinstance(candidate_payload, dict) else {}
                candidate_id = str(candidate_payload.get("candidate_id") or "").strip()
                if candidate_id:
                    try:
                        PortalRuntime.state_store.mark_clipboard_candidate(
                            candidate_id,
                            "done" if ok and event_status == "done" else "pending",
                            payload={
                                "event_id": event_id,
                                "ok": ok,
                                "status": event_status,
                                "error": error,
                            },
                        )
                    except Exception:
                        pass
            if event_kind == "dialog_request":
                dialog_payload = event_payload.get("payload")
                dialog_payload = dialog_payload if isinstance(dialog_payload, dict) else {}
                session_id = str(dialog_payload.get("session_id") or "").strip()
                if session_id and ok and event_status == "done":
                    try:
                        PortalRuntime.state_store.mark_dialog_session(
                            session_id,
                            "delivered",
                            payload={"event_id": event_id},
                        )
                    except Exception:
                        pass
            return {
                "ok": True,
                "data": {
                    "event_id": event_id,
                    "status": event_status,
                    "attempts": int((event or {}).get("attempts") or 0),
                },
            }

        @app.post("/api/qt/ongoing-snapshot")
        async def qt_ongoing_snapshot(request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            payload = (
                await self._read_model_request(request, QtOngoingSnapshotRequest)
            ).to_payload()
            items = payload.get("items") if isinstance(payload, dict) else []
            result = PortalRuntime.state_store.replace_ongoing_items(
                items if isinstance(items, list) else []
            )
            PortalRuntime.clear_payload_cache()
            self._notify_qt_active_streams()
            return {"ok": True, "data": result}

        @app.post("/api/qt/active-items/delta")
        async def qt_active_items_delta(request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            payload = (
                await self._read_model_request(request, QtActiveItemsDeltaRequest)
            ).to_payload()
            upserts = payload.get("upserts") or payload.get("items") or []
            deletes = payload.get("deletes") or payload.get("deleted") or []
            if not isinstance(upserts, list):
                upserts = []
            if not isinstance(deletes, list):
                deletes = []
            upsert_active_ids: set[str] = set()
            upsert_record_ids: set[str] = set()
            for entry in upserts:
                if not isinstance(entry, dict):
                    continue
                data = entry.get("data") if isinstance(entry.get("data"), dict) else entry
                active_item_id = str(data.get("active_item_id") or "").strip()
                record_id = canonical_target_record_id(data)
                if active_item_id:
                    upsert_active_ids.add(active_item_id)
                if record_id:
                    upsert_record_ids.add(record_id)
            upserted = 0
            deleted = 0
            for entry in upserts:
                if not isinstance(entry, dict):
                    continue
                data = entry.get("data") if isinstance(entry.get("data"), dict) else entry
                section = str(entry.get("section") or "").strip()
                origin = str(entry.get("origin") or "qt").strip() or "qt"
                try:
                    sort_order = int(entry.get("sort_order") or 0)
                except Exception:
                    sort_order = 0
                if PortalRuntime.state_store.upsert_qt_active_item(
                    data,
                    section=section,
                    sort_order=sort_order,
                    origin=origin,
                ):
                    upserted += 1
            for entry in deletes:
                if isinstance(entry, dict):
                    active_item_id = str(entry.get("active_item_id") or "").strip()
                    record_id = str(entry.get("record_id") or "").strip()
                else:
                    active_item_id = str(entry or "").strip()
                    record_id = ""
                if active_item_id in upsert_active_ids or record_id in upsert_record_ids:
                    continue
                if PortalRuntime.state_store.delete_qt_active_item(
                    active_item_id=active_item_id,
                    record_id=record_id,
                ):
                    deleted += 1
            if upserted or deleted:
                PortalRuntime.clear_payload_cache()
                self._clear_read_cache()
                self._notify_qt_active_streams()
            return {
                "ok": True,
                "data": {
                    "upserted": upserted,
                    "deleted": deleted,
                    "qt_active_items": PortalRuntime.state_store.qt_active_items_stats(),
                },
            }

        @app.post("/api/qt/bridge-heartbeat")
        async def qt_bridge_heartbeat(request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            payload = (
                await self._read_model_request(request, QtLocalHeartbeatRequest)
            ).to_payload()
            payload["heartbeat_at"] = time.time()
            PortalRuntime.state_store.put_backend_runtime("qt_bridge", payload)
            return {"ok": True, "data": {"heartbeat_at": payload["heartbeat_at"]}}

        @app.post("/api/qt/local/heartbeat")
        async def qt_local_heartbeat(request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            payload = (
                await self._read_model_request(request, QtLocalHeartbeatRequest)
            ).to_payload()
            payload["heartbeat_at"] = time.time()
            PortalRuntime.state_store.put_backend_runtime("qt_local_shell", payload)
            return {"ok": True, "data": {"heartbeat_at": payload["heartbeat_at"]}}

        @app.post("/api/qt/local/clipboard-event")
        async def qt_local_clipboard_event(request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            payload = (
                await self._read_model_request(request, QtClipboardEventRequest)
            ).to_payload()
            content = str(payload.get("content") or "").strip()
            if not content:
                return JSONResponse({"ok": False, "error": "缺少 content"}, status_code=400)
            event_payload = {
                "content": content,
                "ts": payload.get("ts") or int(time.time() * 1000),
                "source": str(payload.get("source") or "clipboard"),
                "target_record_id": str(payload.get("target_record_id") or "").strip(),
                "qt_active_item_id": str(
                    payload.get("qt_active_item_id") or ""
                ).strip(),
                "qt_upload_in_progress": bool(
                    payload.get("qt_upload_in_progress")
                ),
            }
            if event_payload["source"] == "lan_template_notice":
                event_payload["source_record_id"] = canonical_source_record_id(payload)
            event_id = PortalRuntime.state_store.append_event(
                "clipboard",
                event_payload,
            )
            entry = self._clipboard_entry_from_content(
                content,
                ts=int(event_payload["ts"] or time.time() * 1000),
                source=event_payload["source"],
            )
            if not entry:
                return {
                    "ok": True,
                    "data": {
                        "event_id": event_id,
                        "ignored": True,
                        "reason": "不是支持的通告文本。",
                    },
                }
            entry["target_record_id"] = event_payload["target_record_id"]
            candidate_id = str(entry.get("entry_id") or "").strip()
            if event_payload.get("source_record_id"):
                entry["source_record_id"] = event_payload["source_record_id"]
                candidate_id = self._clipboard_entry_id(entry)
                entry["entry_id"] = candidate_id
            entry["qt_active_item_id"] = event_payload["qt_active_item_id"]
            entry["qt_upload_in_progress"] = event_payload[
                "qt_upload_in_progress"
            ]
            PortalRuntime.state_store.upsert_clipboard_candidate(
                candidate_id,
                content=content,
                payload={**event_payload, "entry": entry},
                status="projecting",
                source_event_id=event_id,
            )
            try:
                projection = self._project_clipboard_entry_to_active(entry)
            except Exception as exc:
                PortalRuntime.state_store.mark_clipboard_candidate(
                    candidate_id,
                    "pending",
                    payload={"error": str(exc), "entry": entry},
                )
                raise
            PortalRuntime.state_store.mark_clipboard_candidate(
                candidate_id,
                "done" if projection.get("ok") else "pending",
                payload={"projection": projection, "entry": entry},
            )
            if projection.get("ok") and not projection.get("ignored"):
                PortalRuntime.clear_payload_cache()
                self._clear_read_cache()
                self._notify_qt_active_streams()
            return {
                "ok": True,
                "data": {
                    "event_id": event_id,
                    "candidate_id": candidate_id,
                    "projection": projection,
                },
            }

        @app.get("/api/qt/jobs/{job_id}")
        async def qt_get_job(job_id: str, request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            job = PortalRuntime.service.get_job(job_id)
            if not job:
                return JSONResponse({"ok": False, "error": "任务不存在"}, status_code=404)
            return {"ok": True, "data": job}

        @app.post("/api/qt/jobs/{job_id}/progress")
        async def qt_job_progress(job_id: str, request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            patch = (
                await self._read_model_request(request, QtJobProgressRequest)
            ).to_payload()
            patch = {
                key: value
                for key, value in patch.items()
                if value is not None and value != ""
            }
            self.mark_job_progress(job_id, **patch)
            return {"ok": True, "data": {"job_id": job_id}}

        @app.post("/api/qt/jobs/{job_id}/result")
        async def qt_job_result(job_id: str, request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            payload = (
                await self._read_model_request(request, QtJobResultRequest)
            ).to_payload()
            result_record_id = str(
                payload.get("record_id") or payload.get("target_record_id") or ""
            )
            self.mark_job_upload_result(
                job_id,
                success=bool(payload.get("success")),
                message=str(payload.get("message") or ""),
                record_id=result_record_id,
                active_item_id=str(payload.get("active_item_id") or ""),
            )
            return {"ok": True, "data": {"job_id": job_id}}

        @app.post("/api/backend/shutdown")
        async def backend_shutdown(request: Request):
            deny = self._local_only_response(request)
            if deny is not None:
                return deny
            threading.Thread(target=self.stop, name="ClipFlowBackendShutdown", daemon=True).start()
            return {"ok": True, "data": {"stopping": True}}

        @app.api_route(
            "/{path:path}",
            methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"],
        )
        async def proxy(path: str, request: Request) -> Response:
            return await self._proxy_request(path, request)

        return app

    def _initialize_portal_handler_state(self) -> None:
        started_at = time.perf_counter()
        with PortalRuntime.action_queue_lock:
            with PortalRuntime.message_queue_lock:
                previous_service = PortalRuntime.service
                has_running_jobs = bool(
                    PortalRuntime.action_running_job_ids
                    or PortalRuntime.message_running_job_ids
                    or PortalRuntime.message_scope_inflight
                )
                same_target = (
                    isinstance(previous_service, MaintenancePortalService)
                    and not getattr(self, "_identity_migration_requires_reload", False)
                    and bool(
                        getattr(previous_service, "_repair_snapshots_enabled", False)
                    )
                    and str(getattr(previous_service, "app_token", "") or "")
                    == str(self.app_token or "")
                    and str(getattr(previous_service, "table_id", "") or "")
                    == str(self.table_id or "")
                )
                if has_running_jobs and not same_target:
                    raise RuntimeError("后台仍有通告任务执行中，不能切换飞书应用或数据表。")
                if same_target:
                    PortalRuntime.service = previous_service
                else:
                    PortalRuntime.service = MaintenancePortalService(
                        app_token=self.app_token,
                        table_id=self.table_id,
                        enable_repair_snapshots=True,
                    )
        PortalRuntime.service._polling_sop_cloud = (
            PortalRuntime._polling_sop_cloud
            if external_real_write_guard().get("real_write_allowed")
            else None
        )
        service_ms = (time.perf_counter() - started_at) * 1000.0
        stage_started_at = time.perf_counter()
        try:
            PortalRuntime.service.ensure_snapshot_loaded()
        except Exception:
            pass
        snapshot_ms = (time.perf_counter() - stage_started_at) * 1000.0
        try:
            PortalRuntime.service.resume_repair_link_tasks_async()
        except Exception:
            pass
        previous_auth_manager = PortalRuntime.auth_manager
        PortalRuntime.auth_manager = PortalAuthManager()
        PortalRuntime.auth_manager.ensure_station_duty_account()
        with suppress(Exception):
            previous_auth_manager.shutdown()
        PortalRuntime.state_store = PortalRuntime.service._state_store
        PortalRuntime.apply_runtime_settings()
        self._state_store = PortalRuntime.state_store
        try:
            PortalRuntime.state_store.reset_runtime_queue_incomplete()
        except Exception as exc:
            log_warning(f"运行队列状态重置失败: {exc}")
        PortalRuntime.notice_callback = self.notice_callback
        PortalRuntime.ongoing_callback = self.ongoing_callback
        PortalRuntime.ongoing_delete_callback = self.ongoing_delete_callback
        PortalRuntime.maintenance_action_callback = self.maintenance_action_callback
        with PortalRuntime.source_refresh_lock:
            PortalRuntime.source_refresh_inflight = False
            PortalRuntime.source_refresh_last_result = {}
            PortalRuntime.source_refresh_last_finished = 0.0
        with PortalRuntime.maintenance_refresh_lock:
            PortalRuntime.maintenance_refresh_inflight = False
            PortalRuntime.maintenance_refresh_event = threading.Event()
            PortalRuntime.maintenance_refresh_last_result = {}
            PortalRuntime.maintenance_refresh_last_error = ""
            PortalRuntime.maintenance_refresh_last_finished = 0.0
            PortalRuntime.maintenance_refresh_started_at = 0.0
            PortalRuntime.maintenance_refresh_completed_at = 0.0
        with PortalRuntime.repair_refresh_lock:
            PortalRuntime.repair_refresh_inflight = False
            PortalRuntime.repair_refresh_event = threading.Event()
            PortalRuntime.repair_refresh_last_result = {}
            PortalRuntime.repair_refresh_last_error = ""
            PortalRuntime.repair_refresh_last_finished = 0.0
            PortalRuntime.repair_refresh_started_at = 0.0
            PortalRuntime.repair_refresh_completed_at = 0.0
        with PortalRuntime.change_refresh_lock:
            PortalRuntime.change_refresh_inflight = False
            PortalRuntime.change_refresh_event = threading.Event()
            PortalRuntime.change_refresh_last_result = {}
            PortalRuntime.change_refresh_last_error = ""
            PortalRuntime.change_refresh_last_finished = 0.0
            PortalRuntime.change_refresh_started_at = 0.0
            PortalRuntime.change_refresh_completed_at = 0.0
        with PortalRuntime.event_refresh_lock:
            PortalRuntime.event_refresh_inflight = False
            PortalRuntime.event_refresh_event = threading.Event()
            PortalRuntime.event_refresh_last_result = {}
            PortalRuntime.event_refresh_last_error = ""
            PortalRuntime.event_refresh_last_finished = 0.0
            PortalRuntime.event_refresh_started_at = 0.0
            PortalRuntime.event_refresh_completed_at = 0.0
            PortalRuntime.event_refresh_last_month = ""
        with PortalRuntime.action_queue_lock:
            PortalRuntime.action_worker_stop = False
            PortalRuntime.action_queue_event.clear()
        with PortalRuntime.upload_wait_lock:
            PortalRuntime.upload_wait_stop = False
            PortalRuntime.upload_wait_event.clear()
        with PortalRuntime.message_queue_lock:
            PortalRuntime.message_worker_stop = False
            PortalRuntime.message_queue_event.clear()
        with PortalRuntime.event_repair_queue_lock:
            PortalRuntime.event_repair_worker_stop = False
            PortalRuntime.event_repair_queue_event.clear()
        print(
            "[ClipFlow] Portal handler init elapsed: "
            f"total_ms={(time.perf_counter() - started_at) * 1000.0:.1f} "
            f"service_ms={service_ms:.1f} snapshot_ms={snapshot_ms:.1f}"
        )

    @staticmethod
    def _qt_bridge_callback_ready(callback_key: str) -> bool:
        callback_key = str(callback_key or "").strip()
        if not callback_key:
            return False
        try:
            payload = PortalRuntime.state_store.get_backend_runtime("qt_bridge") or {}
            payload = payload if isinstance(payload, dict) else {}
            heartbeat_at = float(payload.get("heartbeat_at") or 0.0)
            if not heartbeat_at or time.time() - heartbeat_at > 20.0:
                return False
            return bool(payload.get(callback_key)) and bool(
                payload.get("event_thread_alive", True)
            )
        except Exception:
            return False

    @staticmethod
    def _scoped_ongoing_signature(scope: str, items: list[dict]) -> tuple[str, int]:
        normalized_scope = PortalRuntime.service._normalize_scope(scope)
        compact: list[dict[str, str]] = []
        for item in items or []:
            if not isinstance(item, dict):
                continue
            if is_notice_confirmed_ended(item):
                continue
            try:
                if not PortalRuntime.service._scope_matches_item(normalized_scope, item):
                    continue
            except Exception:
                continue
            compact.append(
                {
                    "active_item_id": str(item.get("active_item_id") or ""),
                    "record_id": str(item.get("record_id") or ""),
                    "source_record_id": str(item.get("source_record_id") or ""),
                    "work_type": str(item.get("work_type") or ""),
                    "notice_type": str(item.get("notice_type") or ""),
                    "title": str(item.get("title") or ""),
                    "upload_state": str(item.get("upload_state") or ""),
                    "updated_at": str(
                        item.get("_qt_row_updated_at")
                        or item.get("updated_at")
                        or item.get("last_updated_at")
                        or item.get("time")
                        or ""
                    ),
                }
            )
        compact.sort(
            key=lambda row: (
                row.get("active_item_id") or "",
                row.get("record_id") or "",
                row.get("source_record_id") or "",
            )
        )
        raw = json.dumps(compact, ensure_ascii=False, sort_keys=True)
        return hashlib.sha1(raw.encode("utf-8")).hexdigest(), len(compact)

    @staticmethod
    def _scoped_qt_active_identities(
        scope: str,
        *,
        month_key: str = "",
        active_rows: list[dict] | None = None,
    ) -> list[dict[str, Any]]:
        if active_rows is None:
            active_rows = PortalRuntime.state_store.list_visible_qt_active_items(month_key=month_key)
        identities: list[dict[str, Any]] = []
        seen: set[tuple[str, str, str, str]] = set()
        for row in active_rows:
            if not isinstance(row, dict):
                continue
            payload = row.get("payload") if isinstance(row.get("payload"), dict) else {}
            if not isinstance(payload, dict):
                continue
            item = normalize_notice_identity_payload(dict(payload))
            item.setdefault("active_item_id", str(row.get("active_item_id") or ""))
            item.setdefault("target_record_id", str(row.get("record_id") or ""))
            if not str(item.get("record_id") or "").strip():
                item["record_id"] = str(row.get("record_id") or "")
            item.setdefault("notice_type", str(row.get("notice_type") or ""))
            if is_notice_confirmed_ended(item):
                continue
            try:
                if not PortalRuntime.service._scope_matches_item(scope, item):
                    continue
            except Exception:
                continue
            active_item_id = str(item.get("active_item_id") or "").strip()
            record_id = str(item.get("record_id") or "").strip()
            target_record_id = canonical_target_record_id(item)
            source_record_id = canonical_source_record_id(item)
            identity_key = (
                active_item_id,
                target_record_id,
                record_id,
                source_record_id,
            )
            if not any(identity_key) or identity_key in seen:
                continue
            seen.add(identity_key)
            identities.append(
                {
                    "active_item_id": active_item_id,
                    "target_record_id": target_record_id,
                    "record_id": record_id,
                    "source_record_id": source_record_id,
                    "local_only": not bool(target_record_id),
                }
            )
        identities.sort(
            key=lambda item: (
                str(item.get("active_item_id") or ""),
                str(item.get("target_record_id") or ""),
                str(item.get("record_id") or ""),
                str(item.get("source_record_id") or ""),
            )
        )
        return identities

    @staticmethod
    def _scoped_qt_active_signature(
        scope: str,
        *,
        month_key: str = "",
        active_rows: list[dict] | None = None,
    ) -> tuple[str, int]:
        if active_rows is None:
            active_rows = PortalRuntime.state_store.list_visible_qt_active_items(month_key=month_key)
        payloads: list[dict] = []
        for row in active_rows:
            if not isinstance(row, dict):
                continue
            payload = row.get("payload") if isinstance(row.get("payload"), dict) else {}
            if not isinstance(payload, dict):
                continue
            item = dict(payload)
            item.setdefault("active_item_id", str(row.get("active_item_id") or ""))
            item.setdefault("record_id", str(row.get("record_id") or ""))
            item.setdefault("target_record_id", str(row.get("record_id") or ""))
            item["_qt_row_updated_at"] = row.get("updated_at") or 0
            payloads.append(item)
        return FastAPIPortalController._scoped_ongoing_signature(scope, payloads)

    @staticmethod
    def _is_local_client(request: Request) -> bool:
        host = str(request.client.host if request.client else "").strip()
        return host in {"127.0.0.1", "::1", "localhost", "testclient"}

    def _local_only_response(self, request: Request) -> JSONResponse | None:
        if self._is_local_client(request):
            return None
        return JSONResponse(
            {"ok": False, "error": "该接口仅允许本机 Qt 客户端访问。"},
            status_code=403,
        )

    @staticmethod
    def _auth_required_response() -> JSONResponse:
        return JSONResponse(
            {
                "ok": False,
                "error": "请先使用飞书或姓名密码登录。机柜只读查看也可选择访客入口。",
                "auth_required": True,
            },
            status_code=401,
        )

    def _current_session(self, request: Request) -> dict | None:
        from lan_bitable_template_portal.assistant_shared_read import SHARED_READ
        shared = SHARED_READ.get()
        if shared is not None and shared.active and shared.auth is PortalRuntime.auth_manager:
            token = SHARED_READ.set(None)
            try:
                return shared.session(self._current_session(request))
            finally:
                SHARED_READ.reset(token)
        if hasattr(request.state, 'admin_impersonation_session'):
            return copy.deepcopy(request.state.admin_impersonation_session)
        from lan_bitable_template_portal.account_impersonation import COOKIE, current
        if request.cookies.get(COOKIE):
            return current(PortalRuntime.auth_manager, PortalRuntime.state_store,
                           request.cookies.get(AUTH_COOKIE_NAME, ''), request.cookies[COOKIE])[2]
        return PortalRuntime.auth_manager.get_session(
            str(request.cookies.get(AUTH_COOKIE_NAME) or "")
        )

    @staticmethod
    def _workbench_draft_identity(session: dict) -> str:
        from lan_bitable_template_portal.account_impersonation import draft_identity
        return draft_identity(session)

    @staticmethod
    def _request_session_id(request: Request) -> str:
        return str(request.cookies.get(AUTH_COOKIE_NAME) or "").strip()

    def _endpoint_group(self, request: Request) -> str:
        path = str(request.url.path or "/")
        method = str(request.method or "GET").upper()
        if path.endswith("/stream"):
            return "stream"
        if (path, method) in {("/api/usage/events", "POST"), ("/api/usage/summary", "GET")}:
            return "usage"
        if method not in {"GET", "HEAD"}:
            return "mutation"
        if path == "/" or path.startswith("/assets/"):
            return "static"
        if path in {"/api/health", "/api/auth/status"}:
            return "light_read"
        if path in {
            "/api/workbench",
            "/api/workbench/desk",
            "/api/records",
            "/api/bootstrap",
            "/api/scope-overview",
            "/api/history-summary",
            "/api/handover-links",
        }:
            return "heavy_read"
        if path.startswith("/api/backend/") or path.startswith("/api/jobs/recent"):
            return "admin_read"
        if path.startswith("/api/"):
            return "read"
        return "static"

    @staticmethod
    def _rate_limit_exempt(request: Request, group: str) -> bool:
        path = str(request.url.path or "")
        if group == "stream":
            return True
        if path.startswith("/api/qt/"):
            return True
        return False

    @staticmethod
    def _rate_limit_params(group: str) -> tuple[float, float]:
        if group == "usage":
            return 4.0, 24.0
        if group == "mutation":
            return 20.0, 120.0
        if group == "heavy_read":
            return 3.0, 18.0
        if group == "light_read":
            return 120.0, 240.0
        if group == "admin_read":
            return 2.0, 12.0
        if group == "static":
            return 200.0, 300.0
        return 60.0, 120.0

    def _consume_rate_limit(self, request: Request, group: str) -> tuple[bool, float]:
        host = str(request.client.host if request.client else "unknown").strip() or "unknown"
        session_id = self._request_session_id(request)
        key = (host, session_id, group)
        rate_per_second, burst = self._rate_limit_params(group)
        now = time.monotonic()
        with self._rate_limit_lock:
            bucket = self._rate_limit_buckets.get(key)
            if not bucket:
                bucket = {"tokens": burst, "updated": now}
                self._rate_limit_buckets[key] = bucket
            elapsed = max(0.0, now - float(bucket.get("updated") or now))
            tokens = min(burst, float(bucket.get("tokens") or 0.0) + elapsed * rate_per_second)
            bucket["updated"] = now
            if tokens >= 1.0:
                bucket["tokens"] = tokens - 1.0
                if len(self._rate_limit_buckets) > 2000:
                    stale_keys = [
                        item_key
                        for item_key, item in self._rate_limit_buckets.items()
                        if now - float(item.get("updated") or 0.0) > 120.0
                    ]
                    for item_key in stale_keys[:500]:
                        self._rate_limit_buckets.pop(item_key, None)
                return True, 0.0
            bucket["tokens"] = tokens
            retry_after = (1.0 - tokens) / max(0.1, rate_per_second)
            return False, retry_after

    def _read_cache_get(self, key: tuple, *, ttl: float, stale_ttl: float = 0.0):
        now = time.monotonic()
        with self._read_cache_lock:
            cached = self._read_cache.get(tuple(key))
            if not cached:
                return None
            expires_at, stale_until, payload = cached
            if expires_at > now:
                return payload
            if stale_ttl and stale_until > now:
                return payload
            return None

    def _read_cache_get_stale(self, key: tuple):
        now = time.monotonic()
        with self._read_cache_lock:
            cached = self._read_cache.get(tuple(key))
            if cached and cached[1] > now:
                return cached[2]
        return None

    def _read_cache_put(self, key: tuple, payload, *, ttl: float = 2.0, stale_ttl: float = 10.0) -> None:
        now = time.monotonic()
        with self._read_cache_lock:
            self._read_cache[tuple(key)] = (now + float(ttl), now + float(stale_ttl), payload)
            if len(self._read_cache) <= self._read_cache_max_entries:
                return
            ordered = sorted(self._read_cache.items(), key=lambda item: item[1][1])
            for old_key, _value in ordered[: max(1, len(ordered) - self._read_cache_max_entries)]:
                self._read_cache.pop(old_key, None)

    def _clear_read_cache(self, prefix: tuple | None = None) -> None:
        with self._read_cache_lock:
            if not prefix:
                self._read_cache.clear()
                return
            prefix = tuple(prefix)
            for key in list(self._read_cache.keys()):
                if tuple(key[: len(prefix)]) == prefix:
                    self._read_cache.pop(key, None)

    def _read_cache_stats(self) -> dict:
        now = time.monotonic()
        with self._read_cache_lock:
            fresh = 0
            stale = 0
            for expires_at, stale_until, _payload in self._read_cache.values():
                if expires_at > now:
                    fresh += 1
                elif stale_until > now:
                    stale += 1
            return {
                "entries": len(self._read_cache),
                "fresh": fresh,
                "stale": stale,
                "max_entries": self._read_cache_max_entries,
            }

    def _stale_response_for_rate_limit(self, request: Request) -> JSONResponse | None:
        path = str(request.url.path or "")
        if str(request.method or "GET").upper() not in {"GET", "HEAD"}:
            return None
        if path != "/api/health" or request.query_params.get("probe") == "1":
            return None
        if not self._is_local_client(request) and not PortalRuntime.auth_manager.is_admin(self._current_session(request)):
            return None
        payload = self._read_cache_get_stale(("health",))
        if payload is None:
            return None
        return JSONResponse(
            payload,
            headers={
                "X-ClipFlow-Stale-Cache": "1",
                "Cache-Control": "no-store",
            },
        )

    def _record_endpoint_perf(
        self,
        request: Request,
        *,
        group: str,
        elapsed_ms: float,
        status_code: int,
        cache_hit: bool = False,
        cache_miss: bool = False,
        rate_limited: bool = False,
    ) -> None:
        path = str(request.url.path or "/")
        method = str(request.method or "GET").upper()
        key = f"{method} {path}"
        with self._perf_lock:
            item = self._perf.get(key)
            if not item:
                if len(self._perf) >= int(getattr(self, "_perf_max_entries", 200) or 200):
                    oldest_key = min(
                        self._perf.items(),
                        key=lambda pair: float((pair[1] or {}).get("updated_at") or 0.0),
                    )[0]
                    self._perf.pop(oldest_key, None)
                item = {
                    "method": method,
                    "path": path,
                    "group": group,
                    "count": 0,
                    "total_ms": 0.0,
                    "samples": deque(maxlen=200),
                    "status_counts": {},
                    "cache_hit": 0,
                    "cache_miss": 0,
                    "rate_limited": 0,
                    "updated_at": 0.0,
                }
                self._perf[key] = item
            item["updated_at"] = time.monotonic()
            item["count"] += 1
            item["total_ms"] += float(elapsed_ms)
            item["samples"].append(float(elapsed_ms))
            status_counts = item["status_counts"]
            status_key = str(int(status_code or 0))
            status_counts[status_key] = int(status_counts.get(status_key) or 0) + 1
            if cache_hit:
                item["cache_hit"] += 1
            if cache_miss:
                item["cache_miss"] += 1
            if rate_limited:
                item["rate_limited"] += 1

    def _perf_snapshot(self) -> dict:
        with self._perf_lock:
            result: dict[str, dict] = {}
            for key, item in self._perf.items():
                samples = sorted(float(value) for value in item.get("samples") or [])
                p95 = 0.0
                if samples:
                    p95 = samples[min(len(samples) - 1, int(len(samples) * 0.95))]
                count = int(item.get("count") or 0)
                result[key] = {
                    "group": item.get("group") or "",
                    "count": count,
                    "avg_ms": round(float(item.get("total_ms") or 0.0) / max(1, count), 2),
                    "p95_ms": round(p95, 2),
                    "cache_hit": int(item.get("cache_hit") or 0),
                    "cache_miss": int(item.get("cache_miss") or 0),
                    "rate_limited": int(item.get("rate_limited") or 0),
                    "status_counts": dict(item.get("status_counts") or {}),
                }
            return result

    def _record_job_batch_stats(
        self,
        *,
        requested: int,
        returned: int,
        missing: int,
        denied: int,
    ) -> None:
        with self._job_batch_lock:
            stats = self._job_batch_stats
            stats["requests"] = int(stats.get("requests") or 0) + 1
            stats["requested_jobs"] = int(stats.get("requested_jobs") or 0) + max(
                0, int(requested or 0)
            )
            stats["returned_jobs"] = int(stats.get("returned_jobs") or 0) + max(
                0, int(returned or 0)
            )
            stats["missing_jobs"] = int(stats.get("missing_jobs") or 0) + max(
                0, int(missing or 0)
            )
            stats["denied_jobs"] = int(stats.get("denied_jobs") or 0) + max(
                0, int(denied or 0)
            )
            stats["max_request_size"] = max(
                int(stats.get("max_request_size") or 0),
                max(0, int(requested or 0)),
            )
            stats["updated_at"] = time.time()

    def _job_batch_snapshot(self) -> dict:
        with self._job_batch_lock:
            stats = dict(self._job_batch_stats)
        requests = max(1, int(stats.get("requests") or 0))
        requested_jobs = int(stats.get("requested_jobs") or 0)
        stats["avg_request_size"] = round(requested_jobs / requests, 2)
        return stats

    @staticmethod
    def _assess_mock_pressure_result(
        data: dict,
        *,
        max_submit_average_ms: float,
        max_total_seconds: float,
        max_failed: int,
    ) -> dict:
        failures: list[str] = []
        count = int(data.get("count") or 0)
        accepted = int(data.get("accepted") or 0)
        failed = int(data.get("failed") or max(0, count - accepted))
        submit_average_ms = float(data.get("submit_average_ms") or 0.0)
        elapsed_seconds = float(data.get("elapsed_seconds") or 0.0)
        if failed > max_failed:
            failures.append(f"失败请求 {failed} 条，超过阈值 {max_failed} 条。")
        if count and accepted + failed < count:
            failures.append(
                f"压测结果不完整：预期 {count} 条，仅统计到 {accepted + failed} 条。"
            )
        if submit_average_ms > max_submit_average_ms:
            failures.append(
                f"平均提交耗时 {submit_average_ms:.1f} ms，超过阈值 {max_submit_average_ms:.1f} ms。"
            )
        if elapsed_seconds > max_total_seconds:
            failures.append(
                f"总耗时 {elapsed_seconds:.1f} 秒，超过阈值 {max_total_seconds:.1f} 秒。"
            )
        site_photos = data.get("site_photos") if isinstance(data.get("site_photos"), dict) else {}
        expected_uploads = int((site_photos or {}).get("expected_uploads") or 0)
        expected_bytes = int((site_photos or {}).get("expected_bytes") or 0)
        stats = data.get("stats") if isinstance(data.get("stats"), dict) else {}
        upload_attachments = (
            stats.get("upload_attachments")
            if isinstance(stats.get("upload_attachments"), dict)
            else {}
        )
        if expected_uploads:
            pending = int((upload_attachments or {}).get("pending") or 0)
            total_bytes = int((upload_attachments or {}).get("total_bytes") or 0)
            if pending < expected_uploads:
                failures.append(
                    f"附件暂存 {pending} 个，少于预期 {expected_uploads} 个。"
                )
            if expected_bytes and total_bytes < expected_bytes:
                failures.append(
                    f"附件暂存大小 {total_bytes} 字节，少于预期 {expected_bytes} 字节。"
                )
        ok = not failures
        return {
            "ok": ok,
            "summary": "达标" if ok else "未达标",
            "failures": failures,
            "thresholds": {
                "max_failed": max_failed,
                "max_submit_average_ms": max_submit_average_ms,
                "max_total_seconds": max_total_seconds,
            },
            "observed": {
                "count": count,
                "accepted": accepted,
                "failed": failed,
                "submit_average_ms": submit_average_ms,
                "elapsed_seconds": elapsed_seconds,
                "expected_uploads": expected_uploads,
            },
        }

    @staticmethod
    def _slow_jobs_snapshot(jobs: list[dict], *, limit: int = 10) -> list[dict]:
        now = time.time()
        terminal_phases = {"success", "failed"}
        rows: list[tuple[float, dict]] = []
        for job in jobs:
            if not isinstance(job, dict):
                continue
            request_payload = job.get("request") if isinstance(job.get("request"), dict) else {}
            accepted_at = float(job.get("accepted_at") or 0.0)
            if accepted_at <= 0:
                continue
            phase = str(job.get("phase") or "").strip() or "unknown"
            finished_at = float(job.get("upload_finished_at") or 0.0)
            if phase not in terminal_phases:
                finished_at = now
            elif finished_at <= 0:
                finished_at = accepted_at
            elapsed_seconds = max(0.0, finished_at - accepted_at)
            rows.append(
                (
                    elapsed_seconds,
                    {
                        "job_id": str(job.get("job_id") or ""),
                        "phase": phase,
                        "elapsed_seconds": round(elapsed_seconds, 1),
                        "work_type": str(request_payload.get("work_type") or ""),
                        "action": str(request_payload.get("action") or ""),
                        "title": str(request_payload.get("title") or "")[:80],
                        "accepted_at": accepted_at,
                        "message_seconds": FastAPIPortalController._duration_between(
                            job.get("message_started_at"), job.get("message_finished_at")
                        ),
                        "upload_wait_seconds": FastAPIPortalController._duration_between(
                            job.get("upload_queued_at"), job.get("upload_started_at")
                        ),
                        "upload_seconds": FastAPIPortalController._duration_between(
                            job.get("upload_started_at"), job.get("upload_finished_at")
                        ),
                        "error_category": str(job.get("error_category") or ""),
                    },
                )
            )
        rows.sort(key=lambda pair: pair[0], reverse=True)
        return [payload for _, payload in rows[: max(1, min(int(limit or 10), 50))]]

    @staticmethod
    def _duration_between(start: Any, end: Any) -> float:
        start_ts = float(start or 0.0)
        end_ts = float(end or 0.0)
        if start_ts <= 0 or end_ts <= 0 or end_ts < start_ts:
            return 0.0
        return round(end_ts - start_ts, 1)

    def _register_sse(self, request: Request, stream_name: str, scope: str = "") -> tuple[tuple, int]:
        host = str(request.client.host if request.client else "unknown").strip() or "unknown"
        session_id = self._request_session_id(request)
        key = (stream_name, host, session_id, str(scope or ""))
        with self._sse_lock:
            self._sse_connection_seq += 1
            connection_id = self._sse_connection_seq
            self._sse_connections[key] = connection_id
            return key, connection_id

    def _register_qt_active_stream_waker(
        self,
        connection_id: int,
    ) -> asyncio.Event:
        loop = asyncio.get_running_loop()
        event = asyncio.Event()
        with self._qt_active_stream_wake_lock:
            self._qt_active_stream_wakers[int(connection_id)] = (loop, event)
        return event

    def _unregister_qt_active_stream_waker(self, connection_id: int) -> None:
        with self._qt_active_stream_wake_lock:
            self._qt_active_stream_wakers.pop(int(connection_id), None)

    def _notify_qt_active_streams(self) -> None:
        with self._qt_active_stream_wake_lock:
            wakers = list(self._qt_active_stream_wakers.values())
        for loop, event in wakers:
            try:
                if not loop.is_closed():
                    loop.call_soon_threadsafe(event.set)
            except Exception:
                continue

    def _sse_active(self, key: tuple, connection_id: int) -> bool:
        with self._sse_lock:
            return not self._stopping_event.is_set() and self._sse_connections.get(key) == connection_id

    def _unregister_sse(self, key: tuple, connection_id: int) -> None:
        with self._sse_lock:
            if self._sse_connections.get(key) == connection_id:
                self._sse_connections.pop(key, None)

    def _sse_stats(self) -> dict:
        with self._sse_lock:
            by_stream: dict[str, int] = {}
            for key in self._sse_connections:
                stream = str(key[0] if key else "unknown")
                by_stream[stream] = by_stream.get(stream, 0) + 1
            return {"connections": len(self._sse_connections), "by_stream": by_stream}

    def _static_file_response(self, request: Request, path: Path, *, html: bool = False) -> Response:
        resolved = Path(path).resolve()
        if not any(resolved.is_relative_to(root) for root in portal_static_roots()):
            return JSONResponse({"ok": False, "error": "Not Found"}, status_code=404, headers={"Cache-Control": "no-store"})
        try:
            stat = resolved.stat()
            if not filemode.S_ISREG(stat.st_mode):
                raise FileNotFoundError
        except (FileNotFoundError, NotADirectoryError):
            return JSONResponse({"ok": False, "error": "Not Found"}, status_code=404, headers={"Cache-Control": "no-store"})
        cache_key = str(resolved)
        immutable = bool(re.fullmatch(r"(?:app-v2|part-v2|res-v2|index|a|c|i)-[\w-]{8}\.(?:js|css)", resolved.name))
        with self._static_cache_lock:
            cached = self._static_cache.get(cache_key)
            entry = cached if cached and cached["mtime_ns"] == stat.st_mtime_ns and cached["size"] == stat.st_size else None
            if entry is not None:
                entry["last_access"] = time.monotonic()
        if entry is None:
            # A slow file on disk must not hold the lock for the other pages' assets.
            try:
                with resolved.open("rb") as asset:
                    stat = os.fstat(asset.fileno())
                    content = asset.read()
            except (FileNotFoundError, NotADirectoryError):
                return JSONResponse({"ok": False, "error": "Not Found"}, status_code=404, headers={"Cache-Control": "no-store"})
            etag = hashlib.sha1(f"{resolved}:{stat.st_mtime_ns}:{stat.st_size}".encode("utf-8")).hexdigest()
            entry = {
                "mtime_ns": stat.st_mtime_ns, "size": len(content), "content": content, "etag": f'"{etag}"',
                "content_type": "text/html; charset=utf-8" if html else
                    ({".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8",
                      ".json": "application/json", ".html": "text/html; charset=utf-8"}.get(resolved.suffix.lower())
                     or mimetypes.guess_type(str(resolved))[0] or "application/octet-stream"),
                "last_access": time.monotonic(),
            }
            if len(content) <= self._static_cache_max_entry_bytes:
                if immutable and len(content) >= 1024:
                    entry["compression_lock"] = threading.Lock()
                with self._static_cache_lock:
                    current = self._static_cache.get(cache_key)
                    if current is cached:
                        self._static_cache[cache_key] = entry
                        self._prune_static_cache_locked()
                    elif current and current["etag"] == entry["etag"]:
                        entry = current
        headers = {
            "Content-Type": str(entry.get("content_type") or "application/octet-stream"),
            "ETag": str(entry.get("etag") or ""),
            "Cache-Control": "no-store" if html or resolved.suffix.lower() == ".html" or resolved.name == "entry.json"
                             else "no-cache" if resolved.name in {"page-navigation.css", "usage-pages.js", "connection-guard.js"}
                             else "public, max-age=31536000, immutable"
                             if immutable
                             else "public, max-age=86400",
        }
        content = entry["content"]
        encoding = ""
        compression_lock = entry.get("compression_lock")
        if compression_lock is not None:
            headers["Vary"] = "Accept-Encoding"
            preferences = encoding_qualities(request.headers.get("accept-encoding", ""))
            gzip_quality = preferences.get("gzip", 0)
            br_quality = preferences.get("br", 0)
            if br_quality > 0 and br_quality >= gzip_quality and resolved.parent.name == "workspace-v2":
                if "br" not in entry:
                    with compression_lock:
                        if "br" not in entry:
                            sidecar = resolved.with_name(resolved.name + ".br")
                            packed = b""
                            try:
                                if (sidecar.resolve().parent == resolved.parent
                                        and sidecar.stat().st_mtime_ns >= entry["mtime_ns"]):
                                    packed = sidecar.read_bytes()
                            except OSError:
                                pass  # An older portable package may only include the original asset.
                            with self._static_cache_lock:
                                entry["br"] = packed
                                self._prune_static_cache_locked()
                if entry["br"]:
                    encoding = "br"
            if not encoding and gzip_quality > 0:
                encoding = "gzip"
            if encoding:
                headers["ETag"] = headers["ETag"][:-1] + f'-{encoding}"'
                headers["Content-Encoding"] = encoding
        if str(request.headers.get("if-none-match") or "").strip() == headers["ETag"]:
            return Response(status_code=304, headers=headers)
        if encoding == "br":
            content = entry["br"]
        elif encoding == "gzip":
            with compression_lock:
                if "gzip" not in entry:
                    compressed = gzip.compress(content, compresslevel=5, mtime=0)
                    with self._static_cache_lock:
                        entry["gzip"] = compressed
                        self._prune_static_cache_locked()
                content = entry["gzip"]
        return Response(content=content, status_code=200, headers=headers)

    def _prune_static_cache_locked(self) -> None:
        max_entries = max(1, int(getattr(self, "_static_cache_max_entries", 64) or 64))
        max_bytes = max(
            1024,
            int(getattr(self, "_static_cache_max_bytes", 16 * 1024 * 1024) or 0),
        )
        def total_bytes() -> int:
            return sum(
                entry["size"] + len(entry.get("gzip", b"")) + len(entry.get("br", b""))
                for entry in self._static_cache.values()
            )

        while len(self._static_cache) > max_entries or total_bytes() > max_bytes:
            if not self._static_cache:
                return
            oldest_key = min(
                self._static_cache.items(),
                key=lambda pair: float((pair[1] or {}).get("last_access") or 0.0),
            )[0]
            self._static_cache.pop(oldest_key, None)

    def _static_cache_stats(self) -> dict:
        with self._static_cache_lock:
            bytes_used = sum(
                entry["size"] + len(entry.get("gzip", b"")) + len(entry.get("br", b""))
                for entry in self._static_cache.values()
            )
            return {
                "entries": len(self._static_cache),
                "bytes": bytes_used,
                "max_entries": int(getattr(self, "_static_cache_max_entries", 64) or 64),
                "max_bytes": int(
                    getattr(self, "_static_cache_max_bytes", 16 * 1024 * 1024) or 0
                ),
            }

    @staticmethod
    def _html_message(status: int, title: str, message: str) -> Response:
        import html

        body = (
            "<!doctype html><html lang=\"zh-CN\"><head><meta charset=\"utf-8\">"
            "<meta name=\"viewport\" content=\"width=device-width,initial-scale=1,viewport-fit=cover\">"
            f"<title>{html.escape(title)}</title><link rel=\"stylesheet\" href=\"/assets/page-navigation.css\"><style>*{{box-sizing:border-box}}body{{margin:0;min-height:100dvh;display:grid;place-items:center;padding:16px;background:#eef5ff;color:#0c244d;font-family:'Microsoft YaHei',Arial,sans-serif}}main{{width:min(480px,100%);border:1px solid #d8e5f7;border-radius:18px;padding:24px;background:#fff;box-shadow:0 18px 48px rgba(15,73,153,.14)}}h2{{margin:0;font-size:22px}}p{{margin:14px 0;color:#5b6f8b;line-height:1.65;overflow-wrap:anywhere}}a{{display:inline-flex;min-height:44px;align-items:center;justify-content:center;border-radius:12px;padding:0 18px;background:#155fff;color:#fff;text-decoration:none;font-weight:800}}</style></head><body class=\"page-message\"><header id=\"page-navigation\" class=\"page-navigation-standalone\"><div id=\"page-back-slot\"><a class=\"vnet-back-button\" href=\"/\" aria-label=\"返回\" title=\"返回\"><span aria-hidden=\"true\">&#8592;</span>返回</a></div></header><main>"
            f"<h2>{html.escape(title)}</h2><p>{html.escape(message)}</p>"
            "</main></body></html>"
        ).encode("utf-8")
        return Response(
            content=body,
            status_code=status,
            headers={"Content-Type": "text/html; charset=utf-8"},
        )

    @staticmethod
    def _signature_usage_confirmation_page(
        *,
        token: str,
        data: dict[str, Any],
        result_message: str = "",
    ) -> Response:
        import html

        payload = data.get("payload") if isinstance(data.get("payload"), dict) else {}
        context_type = str(payload.get("context_type") or "mop").strip().lower()
        is_critical_guard = context_type == "critical_guard"
        status = str(data.get("status") or "pending")
        signer_name = str(data.get("signer_name") or "签名人员")
        role_text = str(payload.get("role_text") or "")
        if not role_text:
            role = str(data.get("role") or "")
            role_text = "检查人" if role == "inspector" else "维护审核人" if role == "auditor" else "维护实施人"
        notice_title = str(
            payload.get("notice_title")
            or ("未命名重保任务" if is_critical_guard else "未命名维保通告")
        )
        mop_attachment_name = str(
            payload.get("mop_attachment_name")
            or ("当前检查表" if is_critical_guard else "当前选中附件")
        )
        page_title = "重保检查签名使用确认" if is_critical_guard else "MOP签名使用确认"
        notice_label = "重保任务" if is_critical_guard else "维护通告"
        attachment_label = "检查表" if is_critical_guard else "MOP附件"
        requested_by = str(data.get("requested_by_name") or "未知操作人")
        requested_by_openid = str(data.get("requested_by_openid") or "")
        status_label = {
            "pending": "等待确认",
            "confirmed": "已确认",
            "rejected": "已拒绝",
        }.get(status, status or "等待确认")
        status_class = {
            "pending": "pending",
            "confirmed": "confirmed",
            "rejected": "rejected",
        }.get(status, "pending")
        action_html = ""
        if status == "pending":
            escaped_token = html.escape(str(token or ""), quote=True)
            action_html = f"""
            <form method="post" action="/api/signatures/usage-confirm" class="actions">
              <input type="hidden" name="token" value="{escaped_token}">
              <button class="btn approve" type="submit" name="decision" value="confirmed">确认使用</button>
              <button class="btn reject" type="submit" name="decision" value="rejected">拒绝使用</button>
            </form>
            """
        result_html = (
            f"<div class=\"result {status_class}\">{html.escape(result_message)}</div>"
            if result_message
            else ""
        )
        operator_text = requested_by
        if requested_by_openid:
            operator_text = f"{requested_by}（{requested_by_openid}）"
        body = f"""<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{html.escape(page_title)}</title>
  <style>
    :root {{
      color-scheme: light;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "Microsoft YaHei", sans-serif;
      background: linear-gradient(180deg, #eaf3ff 0%, #f7fbff 48%, #ffffff 100%);
      color: #0f172a;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      min-height: 100vh;
      display: grid;
      place-items: center;
      padding: 20px;
    }}
    .card {{
      width: min(560px, 100%);
      border: 1px solid #d8e6f8;
      border-radius: 24px;
      background: rgba(255, 255, 255, 0.96);
      box-shadow: 0 22px 60px rgba(17, 72, 166, 0.15);
      padding: 26px;
    }}
    .badge {{
      display: inline-flex;
      align-items: center;
      border-radius: 999px;
      background: #eaf2ff;
      color: #1d4ed8;
      padding: 7px 12px;
      font-size: 14px;
      font-weight: 800;
    }}
    h1 {{
      margin: 18px 0 12px;
      font-size: clamp(24px, 7vw, 34px);
      line-height: 1.18;
      letter-spacing: 0;
    }}
    .status {{
      display: inline-flex;
      margin-bottom: 18px;
      border-radius: 999px;
      padding: 8px 12px;
      font-weight: 900;
      font-size: 15px;
    }}
    .status.pending {{ background: #fff7ed; color: #c2410c; }}
    .status.confirmed {{ background: #ecfdf5; color: #047857; }}
    .status.rejected {{ background: #fef2f2; color: #b91c1c; }}
    dl {{
      display: grid;
      gap: 12px;
      margin: 0;
      padding: 0;
    }}
    .row {{
      border: 1px solid #e5edf8;
      border-radius: 16px;
      padding: 12px 14px;
      background: #fbfdff;
    }}
    dt {{
      margin: 0 0 4px;
      color: #64748b;
      font-size: 13px;
      font-weight: 800;
    }}
    dd {{
      margin: 0;
      color: #0f172a;
      font-size: 17px;
      font-weight: 850;
      line-height: 1.45;
      word-break: break-word;
    }}
    .actions {{
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 12px;
      margin-top: 22px;
    }}
    .btn {{
      min-height: 54px;
      border: 0;
      border-radius: 16px;
      font-size: 18px;
      font-weight: 950;
      cursor: pointer;
      touch-action: manipulation;
    }}
    .btn.approve {{
      background: linear-gradient(135deg, #0f6bff, #0ea5e9);
      color: #fff;
      box-shadow: 0 12px 26px rgba(15, 107, 255, 0.24);
    }}
    .btn.reject {{
      background: #fff1f2;
      color: #be123c;
      border: 1px solid #fecdd3;
    }}
    .result {{
      margin: 0 0 16px;
      border-radius: 16px;
      padding: 12px 14px;
      font-weight: 900;
    }}
    .result.confirmed {{ background: #ecfdf5; color: #047857; }}
    .result.rejected {{ background: #fef2f2; color: #b91c1c; }}
    @media (max-width: 480px) {{
      body {{ padding: 12px; place-items: stretch; }}
      .card {{ padding: 20px; border-radius: 20px; }}
      .actions {{ grid-template-columns: 1fr; }}
      .btn {{ min-height: 58px; }}
    }}
  </style>
</head>
<body data-usage-module="signatures" data-usage-page="{'usage_confirm' if not result_message else ''}">
  <script type="module" referrerpolicy="no-referrer" src="/assets/usage-pages.js"></script>
  <main class="card">
    <span class="badge">{html.escape(page_title)}</span>
    <h1>是否允许本次使用你的已保存签名？</h1>
    {result_html}
    <div class="status {html.escape(status_class, quote=True)}">{html.escape(status_label)}</div>
    <dl>
      <div class="row"><dt>签名人员</dt><dd>{html.escape(signer_name)}</dd></div>
      <div class="row"><dt>签名角色</dt><dd>{html.escape(role_text)}</dd></div>
      <div class="row"><dt>{html.escape(notice_label)}</dt><dd>{html.escape(notice_title)}</dd></div>
      <div class="row"><dt>{html.escape(attachment_label)}</dt><dd>{html.escape(mop_attachment_name)}</dd></div>
      <div class="row"><dt>操作人</dt><dd>{html.escape(operator_text)}</dd></div>
    </dl>
    {action_html}
  </main>
</body>
</html>"""
        return Response(
            content=body.encode("utf-8"),
            status_code=200,
            headers={"Content-Type": "text/html; charset=utf-8"},
        )

    def _root_oauth_callback_response(self, request: Request) -> Response | None:
        code = str(request.query_params.get("code") or "")
        state = str(request.query_params.get("state") or "")
        if not code or not state:
            return None
        sanitized_params: list[tuple[str, str]] = [
            (key, value)
            for key, value in request.query_params.multi_items()
            if key not in {"code", "state"}
        ]
        sanitized = "/"
        if sanitized_params:
            sanitized = f"/?{urlencode(sanitized_params, doseq=True)}"
        if self._current_session(request) is not None:
            return Response(status_code=302, headers={"Location": sanitized})
        return self._complete_oauth_callback_response(
            request,
            fallback_next=sanitized,
        )

    def _complete_oauth_callback_response(
        self,
        request: Request,
        *,
        fallback_next: str = "/",
    ) -> Response:
        code = str(request.query_params.get("code") or "")
        state = str(request.query_params.get("state") or "")
        redirect_uri = f"{self._request_base_url(request)}/api/auth/feishu/callback"
        if request.query_params.get("error") or not code:
            next_path = PortalRuntime.auth_manager.cancel_login(state=state, redirect_uri=redirect_uri)
            response = Response(status_code=302, headers={"Location": "/?" + urlencode({
                "login": "feishu", "auth_notice": "cancelled", "next": next_path})})
            response.headers.append("Set-Cookie", PortalRuntime.auth_manager.auth_retry_cookie_header(active=False))
            return response
        try:
            session_id, next_path = PortalRuntime.auth_manager.complete_login(
                code=code,
                state=state,
                redirect_uri=redirect_uri,
            )
        except PortalAuthStateError as exc:
            already_retried = (
                str(request.cookies.get(AUTH_RETRY_COOKIE_NAME) or "").strip() == "1"
            )
            if not already_retried:
                try:
                    login_url = PortalRuntime.auth_manager.start_login(
                        redirect_uri=redirect_uri,
                        next_path=exc.next_path or fallback_next,
                    )
                except PortalError as retry_exc:
                    return self._auth_failure_page(str(retry_exc))
                response = Response(
                    status_code=302,
                    headers={"Location": login_url},
                )
                response.headers.append(
                    "Set-Cookie",
                    PortalRuntime.auth_manager.auth_retry_cookie_header(active=True),
                )
                return response
            return self._auth_failure_page(str(exc))
        except PortalError as exc:
            return self._auth_failure_page(str(exc))
        self._clear_read_cache(("auth_status",))
        response = Response(
            status_code=302,
            headers={"Location": next_path or fallback_next},
        )
        response.headers.append(
            "Set-Cookie",
            PortalRuntime.auth_manager.cookie_header(session_id),
        )
        response.headers.append(
            "Set-Cookie",
            PortalRuntime.auth_manager.auth_retry_cookie_header(active=False),
        )
        return response

    @staticmethod
    def _auth_failure_page(message: str) -> Response:
        import html

        safe_message = html.escape(PortalAuthManager.public_login_error(message))
        body = f"""<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>飞书登录未完成</title>
  <style>
    *{{box-sizing:border-box}}body{{margin:0;min-height:100vh;display:grid;place-items:center;
    padding:24px;font-family:"Microsoft YaHei",Arial,sans-serif;color:#0c244d;
    background:#eef5ff}}main{{width:min(480px,100%);border:1px solid #d8e5f7;border-radius:18px;
    padding:28px;background:#fff;box-shadow:0 22px 55px rgba(15,73,153,.15)}}h1{{margin:0;
    font-size:22px}}p{{margin:14px 0 22px;color:#5b6f8b;line-height:1.7}}a{{display:inline-flex;
    min-height:42px;align-items:center;justify-content:center;border-radius:12px;padding:0 18px;
    color:#fff;background:#155fff;text-decoration:none;font-weight:800}}
  </style>
</head>
<body><main><h1>飞书登录未完成</h1><p>{safe_message}</p>
<a href="/api/auth/login?next=%2F">重新登录</a>
<a href="/?login=password" style="margin-left:8px;background:#e8f0ff;color:#155fff">返回登录页</a></main></body></html>"""
        response = Response(
            content=body.encode("utf-8"),
            status_code=400,
            headers={"Content-Type": "text/html; charset=utf-8"},
        )
        response.headers.append(
            "Set-Cookie",
            PortalAuthManager.auth_retry_cookie_header(active=False),
        )
        return response

    def _require_permission_reviewer_response(self, request: Request) -> tuple[JSONResponse | None, dict]:
        session = self._current_session(request)
        if session is None:
            return self._auth_required_response(), {}
        profile = PortalRuntime.auth_manager.account_profile((session.get("user") or {}).get("open_id"))
        if not profile["can_manage_accounts"] or profile["level"] not in {"L0", "L1", "L3"}:
            return JSONResponse({"ok": False, "error": "当前账号没有权限审批资格。"}, status_code=403), session
        return None, session

    def _require_admin_response(self, request: Request) -> tuple[JSONResponse | None, dict]:
        session = self._current_session(request)
        if session is None:
            return self._auth_required_response(), {}
        if not PortalRuntime.auth_manager.is_admin(session):
            return (
                JSONResponse(
                    {"ok": False, "error": "只有管理员可以执行该操作。"},
                    status_code=403,
                ),
                session,
            )
        return None, session

    def _request_base_url(self, request: Request) -> str:
        host = PortalRuntime._safe_host_value(
            str(request.headers.get("host") or ""),
            self.get_url().replace("http://", "", 1),
        )
        proto = PortalRuntime._safe_proto_value(
            str(request.headers.get("x-forwarded-proto") or request.url.scheme or "http")
        )
        return f"{proto}://{host}"

    @staticmethod
    def _request_target(request: Request) -> str:
        path = request.url.path or "/"
        if not path.startswith("/"):
            path = "/"
        query = request.url.query
        return f"{path}?{query}" if query else path

    def _with_auth_context(self, payload: dict, session: dict, request: Request) -> dict:
        if not isinstance(payload, dict):
            return payload
        result = dict(payload)
        result["auth"] = PortalRuntime.auth_manager.public_status(
            session,
            next_path=self._request_target(request),
            redirect_uri=f"{self._request_base_url(request)}/api/auth/feishu/callback",
        )
        scope_options = result.get("scope_options")
        if isinstance(scope_options, list):
            result["scope_options"] = PortalRuntime.auth_manager.filter_scope_options(
                scope_options, session
            )
        return result

    def _auth_refresh_headers(self, request: Request, session: dict | None) -> dict[str, str]:
        if not session:
            return {}
        session_id = self._request_session_id(request)
        if not session_id:
            return {}
        return {"Set-Cookie": PortalRuntime.auth_manager.cookie_header(session_id)}

    def _json_response(
        self,
        request: Request,
        session: dict | None,
        payload: dict,
        *,
        status_code: int = 200,
    ) -> JSONResponse:
        return JSONResponse(
            payload,
            status_code=status_code,
            headers=self._auth_refresh_headers(request, session),
        )

    def _json_ok(self, request: Request, session: dict, payload: dict):
        if request.url.path in {"/api/bootstrap", "/api/workbench/closed", "/api/history-summary"}:
            from lan_bitable_template_portal.module_access import allowed_modules, filter_workbench
            payload = filter_workbench(payload, allowed_modules(PortalRuntime.auth_manager, session))
        data = PortalRuntime._with_runtime_warnings(payload if isinstance(payload, dict) else {})
        return self._json_response(
            request,
            session,
            {
                "ok": True,
                "data": self._with_auth_context(data, session, request),
            },
        )

    @staticmethod
    async def _read_bounded_body(request: Request, limit: int) -> bytes:
        raw_length = request.headers.get("content-length", "0") or "0"
        try:
            length = int(raw_length)
        except ValueError as exc:
            raise ValueError("请求体长度无效。") from exc
        if length < 0:
            raise ValueError("请求体长度无效。")
        if length > limit:
            raise ValueError("请求体过大，请减少粘贴内容后重试。")
        cached = getattr(request, "_body", None)
        if cached is not None:
            if len(cached) > limit:
                raise ValueError("请求体过大，请减少内容后重试。")
            return cached
        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > limit:
                raise ValueError("请求体过大，请减少内容后重试。")
            body.extend(chunk)
        request._body = bytes(body)
        return request._body

    @classmethod
    async def _read_json_request(
        cls, request: Request, *, max_bytes: int | None = None
    ) -> dict:
        body = await cls._read_bounded_body(request, int(max_bytes or MAX_JSON_BODY_BYTES))
        payload = json.loads(body)
        if not isinstance(payload, dict):
            raise ValueError("请求体必须是 JSON 对象。")
        return payload

    @classmethod
    async def _read_model_request(
        cls,
        request: Request,
        model_cls: type[APIModel],
        *,
        max_bytes: int | None = None,
        reject_large_inline_images: bool = False,
    ) -> APIModel:
        try:
            payload = await cls._read_json_request(request, max_bytes=max_bytes)
            if reject_large_inline_images:
                cls._reject_large_inline_images(payload)
            return parse_api_model(model_cls, payload)
        except ValueError as exc:
            error = PortalError(str(exc))
            error.status_code = 400
            raise error from exc

    @staticmethod
    def _reject_large_inline_images(payload: Any) -> None:
        inline_paths: list[str] = []

        def _walk(value: Any, path: str) -> None:
            if isinstance(value, dict):
                for key, child in value.items():
                    key_text = str(key or "")
                    child_path = f"{path}.{key_text}" if path else key_text
                    if key_text in INLINE_IMAGE_B64_FIELDS and isinstance(child, str):
                        if child.strip():
                            inline_paths.append(child_path)
                            continue
                    _walk(child, child_path)
                return
            if isinstance(value, list):
                for index, child in enumerate(value):
                    _walk(child, f"{path}[{index}]")

        _walk(payload, "")
        if inline_paths:
            raise ValueError(
                "图片不能以内联 base64 提交，请先上传图片生成 upload_id 后再提交。"
                f" 位置: {', '.join(inline_paths[:3])}"
            )

    @staticmethod
    def _portal_error_response(exc: Exception, *, default_status: int) -> JSONResponse:
        status = (
            int(getattr(exc, "status_code", default_status) or default_status)
            if isinstance(exc, PortalError)
            else 500
        )
        if not isinstance(exc, PortalError):
            logging.getLogger(__name__).exception(
                "Portal API unexpected failure: %s",
                exc,
            )
        payload: dict[str, Any] = {"ok": False, "error": str(exc)}
        error_code = str(getattr(exc, "error_code", "") or "").strip()
        if error_code:
            payload["error_code"] = error_code
        details = getattr(exc, "details", None)
        if isinstance(details, dict) and details:
            payload["details"] = details
        return JSONResponse(payload, status_code=status)

    @staticmethod
    def _drill_error_response(exc: Exception, *, default_status: int) -> JSONResponse:
        status = int(getattr(exc, "status_code", default_status) or default_status)
        if status < 400 or status > 599:
            status = default_status
        if not isinstance(exc, PortalError) and not hasattr(exc, "status_code"):
            logging.getLogger(__name__).exception(
                "Drill API unexpected failure: %s", exc
            )
            status = 500
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=status)

    @classmethod
    def _public_drill_payload(cls, value: Any) -> Any:
        if isinstance(value, list):
            return [cls._public_drill_payload(item) for item in value]
        if not isinstance(value, dict):
            return value
        hidden = {
            "path",
            "source_path",
            "local_path",
            "file_path",
            "generated_path",
            "output_path",
            "file_token",
            "signature_bytes",
            "bytes",
        }
        return {
            key: cls._public_drill_payload(item)
            for key, item in value.items()
            if str(key or "").strip().lower() not in hidden
            and not str(key or "").strip().lower().endswith("_path")
        }

    def _drill_json_ok(
        self,
        request: Request,
        session: dict,
        payload: dict[str, Any],
        *,
        status_code: int = 200,
    ) -> JSONResponse:
        public = self._public_drill_payload(payload)
        return self._json_response(
            request,
            session,
            {
                "ok": True,
                "data": self._with_auth_context(public, session, request),
            },
            status_code=status_code,
        )

    @staticmethod
    def _drill_session_scopes(session: dict) -> list[str]:
        if PortalRuntime.auth_manager.is_admin(session):
            return ["A", "B", "C", "D", "E"]
        allowed = {
            PortalRuntime.auth_manager.normalize_scope(value)
            for value in PortalRuntime.auth_manager.session_scopes(session)
        }
        return [code for code in ("A", "B", "C", "D", "E") if code in allowed]

    @classmethod
    def _authorized_drill_scope(cls, session: dict, scope: str) -> str:
        normalized = PortalRuntime.auth_manager.normalize_scope(scope)
        if normalized not in {"A", "B", "C", "D", "E"}:
            raise PortalError("演练管理楼栋必须是 A-E。")
        if normalized not in cls._drill_session_scopes(session):
            raise PortalError(
                f"当前飞书账号无权访问 {PortalRuntime.auth_manager.scope_label(normalized)}。"
            )
        return normalized

    def _require_drill_visible(
        self, session: dict, drill_id: str, scope: str = ""
    ) -> dict[str, Any]:
        definition = self._drills.get_definition(drill_id)
        if not professional_record_visible(session_engineer_professions(PortalRuntime.auth_manager, session), definition):
            raise DrillForbiddenError('该演练不在当前专业范围。')
        if (
            not PortalRuntime.auth_manager.is_admin(session)
            and str(definition.get("status") or "") != "published"
        ):
            raise PortalError("演练尚未发布或已归档。")
        if scope and scope not in drill_assigned_scopes(definition):
            raise DrillForbiddenError("该演练未分配给当前楼栋，无需填写。")
        return definition

    def _drill_list_items(self, definitions, scope):
        items = []
        for definition in definitions:
            item = dict(definition)
            if scope:
                try:
                    item["execution"] = self._drills.get_execution(str(item.get("drill_id") or ""), scope, create=False)
                except Exception as exc:
                    if int(getattr(exc, "status_code", 0) or 0) != 404:
                        raise
                    item["execution"] = None
            items.append(item)
        return items

    def _drill_people(self, scope: str, *, refresh: bool = False) -> list[dict[str, Any]]:
        # 楼栋只限制演练记录权限；两类签名人员均可搜索，不截断目录。
        return PortalRuntime.service.drill_signature_people(refresh=refresh)

    @staticmethod
    def _drill_person_record_id(value: Any) -> str:
        if isinstance(value, dict):
            return str(value.get("record_id") or value.get("id") or "").strip()
        return str(value or "").strip()

    def _validate_drill_people_payload(
        self,
        scope: str,
        definition: dict[str, Any],
        execution: dict[str, Any],
        *,
        require_complete: bool,
        require_signatures: bool,
    ) -> dict[str, dict[str, Any]]:
        commander_id = self._drill_person_record_id(execution.get("commander"))
        evaluator_id = self._drill_person_record_id(execution.get("evaluator"))
        if require_complete and not commander_id:
            raise PortalError("请选择一名演练指挥人。")
        participant_ids = [
            self._drill_person_record_id(item)
            for item in (execution.get("participants") or [])
        ]
        participant_ids = [item for item in participant_ids if item]
        participant_ids = list(
            dict.fromkeys([item for item in [commander_id, *participant_ids] if item])
        )
        if len(participant_ids) > 10:
            raise PortalError("演练参演人员最多 10 人（包含指挥人）。")

        people = self._drill_people(scope, refresh=False)
        people_by_id = {
            str(item.get("record_id") or "").strip(): item
            for item in people
            if str(item.get("record_id") or "").strip()
        }
        required_ids = set(participant_ids)
        if evaluator_id:
            required_ids.add(evaluator_id)
        def add_signature_aliases():
            for person in people:
                for alias in person.get("record_aliases") or []:
                    alias_id = str(alias).removeprefix("staff:")
                    people_by_id.setdefault(alias_id, person)
        add_signature_aliases()
        raw_step_signers = execution.get("step_signers")
        step_signers = raw_step_signers if isinstance(raw_step_signers, dict) else {}
        for values in step_signers.values():
            required_ids.update(
                self._drill_person_record_id(item) for item in (values or [])
            )
        required_ids.discard("")
        if not required_ids.issubset(people_by_id):
            people = self._drill_people(scope, refresh=True)
            people_by_id = {
                str(item.get("record_id") or "").strip(): item
                for item in people
                if str(item.get("record_id") or "").strip()
            }
        add_signature_aliases()
        missing = sorted(required_ids - set(people_by_id))
        if missing:
            raise PortalError(
                "所选人员已不在当前候选目录，请刷新并重新选择（同名优先保留有签名项）："
                + "、".join(missing[:5])
            )

        participant_set = set(participant_ids)
        configuration = (
            definition.get("configuration")
            if isinstance(definition.get("configuration"), dict)
            else {}
        )
        steps = [
            item
            for item in (configuration.get("steps") or [])
            if isinstance(item, dict)
        ]
        normalized_step_signers: dict[str, list[str]] = {}
        for step in steps:
            row = str(step.get("row") or "").strip()
            slots = int(step.get("signature_slots") or 0)
            values = [
                self._drill_person_record_id(item)
                for item in (step_signers.get(row) or [])
            ]
            selected = [item for item in values if item]
            if len(values) > slots:
                raise PortalError(
                    f"演练步骤第 {row or '?'} 行最多选择 {slots} 名执行人。"
                )
            if len(selected) != len(set(selected)):
                raise PortalError(f"演练步骤第 {row or '?'} 行不能重复选择同一人。")
            if any(item not in participant_set for item in selected):
                raise PortalError(
                    f"演练步骤第 {row or '?'} 行执行人必须来自参演人员。"
                )
            if require_complete and slots > 0 and "ECC" in str(step.get("location") or "").upper() and commander_id not in selected:
                raise PortalError(
                    f"演练步骤第 {row or '?'} 行位置包含 ECC，请在任意签名位选择指挥人。"
                )
            normalized_step_signers[row] = values

        if require_signatures:
            unsigned = [
                str(people_by_id[item].get("name") or item)
                for item in required_ids
                if not people_by_id[item].get("has_signature")
            ]
            if unsigned:
                raise PortalError(
                    "以下人员尚未保存可用签名，不能生成演练文件："
                    + "、".join(unsigned)
                )

        execution["commander"] = (
            {
                "record_id": commander_id,
                "name": str(people_by_id[commander_id].get("name") or ""),
            }
            if commander_id
            else {}
        )
        execution["evaluator"] = (
            {"record_id": evaluator_id, "name": str(people_by_id[evaluator_id].get("name") or "")}
            if evaluator_id else {}
        )
        execution["participants"] = [
            {
                "record_id": record_id,
                "name": str(people_by_id[record_id].get("name") or ""),
            }
            for record_id in participant_ids
        ]
        execution["step_signers"] = normalized_step_signers
        return people_by_id

    def _queue_drill_job(
        self,
        drill_id: str,
        scope: str,
        *,
        generate: bool,
        expected_execution_version: int = 0,
    ) -> bool:
        key = (str(drill_id or "").strip(), str(scope or "").strip().upper())
        if not all(key):
            return False
        with self._drill_jobs_lock:
            if key in self._drill_jobs:
                return False
            self._drill_jobs.add(key)
        if self._shutdown_event.is_set():
            with self._drill_jobs_lock:
                self._drill_jobs.discard(key)
            return False
        try:
            self._drill_executor.submit(
                self._run_drill_job,
                key[0],
                key[1],
                generate,
                int(expected_execution_version or 0),
            )
            return True
        except RuntimeError as exc:
            log_warning(f"演练后台任务提交失败: {key[0]}:{key[1]}: {exc}")
        with self._drill_jobs_lock:
            self._drill_jobs.discard(key)
        return False

    def _run_drill_job(
        self,
        drill_id: str,
        scope: str,
        generate: bool,
        expected_execution_version: int = 0,
    ) -> None:
        key = (drill_id, scope)
        try:
            if generate:
                definition = self._drills.get_definition(drill_id)
                execution = self._drills.get_execution(
                    drill_id, scope, create=False
                )
                self._validate_drill_people_payload(
                    scope,
                    definition,
                    execution,
                    require_complete=True,
                    require_signatures=True,
                )

                def signature_resolver(record_id: str) -> bytes:
                    return PortalRuntime.service.drill_signature_image_bytes(
                        record_id=record_id
                    )[0]

                self._drills.generate(
                    drill_id,
                    scope,
                    signature_resolver=signature_resolver,
                    expected_execution_version=int(expected_execution_version or 0),
                )
            self._sync_drill_output(drill_id, scope)
        except Exception as exc:
            log_warning(f"演练生成/同步失败: {drill_id}:{scope}: {exc}")
        finally:
            with self._drill_jobs_lock:
                self._drill_jobs.discard(key)

    def _sync_drill_output(self, drill_id: str, scope: str) -> dict[str, Any]:
        definition = self._drills.get_definition(drill_id)
        execution = self._drills.get_execution(drill_id, scope, create=False)
        generated_version = int(execution.get("generated_version") or 0)
        if generated_version <= 0:
            raise PortalError("演练文件尚未生成，不能同步飞书。")
        if generated_version != int(execution.get("execution_version") or 0):
            raise PortalError("演练内容已修改，旧版本文件不再同步，请重新生成。")
        path, file_name = self._drills.generated_file(drill_id, scope)
        execution = self._drills.begin_sync(
            drill_id,
            scope,
            generated_version=generated_version,
        )
        if _mock_external_enabled():
            result = {
                "record_id": f"mock-drill-{drill_id}-{scope}",
                "file_token": f"mock-token-{drill_id}-{scope}-{generated_version}",
                "generated_version": generated_version,
            }
        else:
            try:
                result = PortalRuntime.service.sync_drill_archive(
                    drill_id=drill_id,
                    scope=scope,
                    year=definition.get("year") or "",
                    month=definition.get("month") or "",
                    generated_version=generated_version,
                    file_path=path,
                    file_name=file_name,
                )
            except Exception as exc:
                current = self._drills.get_execution(drill_id, scope, create=False)
                if int(current.get("execution_version") or 0) == generated_version:
                    self._drills.mark_sync_result(
                        drill_id,
                        scope,
                        generated_version=generated_version,
                        error=str(exc),
                        retryable=not isinstance(exc, PortalConflictError),
                    )
                raise
        current = self._drills.get_execution(drill_id, scope, create=False)
        if int(current.get("execution_version") or 0) != generated_version:
            return current
        return self._drills.mark_sync_result(
            drill_id,
            scope,
            generated_version=generated_version,
            record_id=str(result.get("record_id") or ""),
            file_token=str(result.get("file_token") or ""),
            error="",
        )

    def _resume_pending_drills(self) -> None:
        try:
            pending = self._drills.recover_pending()
        except Exception as exc:
            log_warning(f"读取待恢复演练任务失败: {exc}")
            return
        for item in pending:
            if not isinstance(item, dict):
                continue
            drill_id = str(item.get("drill_id") or "").strip()
            scope = str(item.get("scope") or "").strip().upper()
            status = str(item.get("status") or "").strip().lower()
            if drill_id and scope in {"A", "B", "C", "D", "E"}:
                generation_queue = (
                    item.get("generation_queue")
                    if isinstance(item.get("generation_queue"), dict)
                    else {}
                )
                self._queue_drill_job(
                    drill_id,
                    scope,
                    generate=status in {"queued", "generating"},
                    expected_execution_version=int(
                        generation_queue.get("execution_version")
                        or item.get("execution_version")
                        or 0
                    ),
                )

    @staticmethod
    def _local_notice_image_access_allowed(
        session: dict,
        item: dict,
        *,
        user: dict | None = None,
    ) -> bool:
        if PortalRuntime.auth_manager.is_admin(session):
            return True
        user = user if isinstance(user, dict) else {}
        open_id = str(user.get("open_id") or "").strip()
        if not bool(item.get("target_written")):
            return bool(
                open_id
                and open_id == str(item.get("owner_open_id") or "").strip()
            )
        if (
            str(item.get("kind") or "") == "ali"
            and open_id == str(BUILDING_OPEN_ID_MAP.get("H") or "")
        ):
            return True
        allowed = {
            PortalRuntime.auth_manager.normalize_scope(scope)
            for scope in PortalRuntime.auth_manager.session_scopes(session)
            if str(scope or "").strip()
        }
        building_codes = {
            PortalRuntime.auth_manager.normalize_scope(code)
            for code in (item.get("building_codes") or [])
            if str(code or "").strip()
        }
        if building_codes and allowed.intersection(building_codes):
            return True
        item_scope = str(item.get("scope") or "").strip()
        if item_scope and PortalRuntime.auth_manager.scope_allowed(
            session, PortalRuntime.auth_manager.normalize_scope(item_scope)
        ):
            return True
        return bool(
            open_id
            and open_id == str(item.get("owner_open_id") or "").strip()
        )

    @staticmethod
    async def _desk_partitions(request: Request, session: dict, read) -> dict:
        """One bounded first-page read per building, under the original route's module checks."""
        query = request.query_params
        codes = query["desk_scopes"].split(",")
        if (not 2 <= len(codes) <= 6 or len(set(codes)) != len(codes)
                or query.get("scope") not in codes or query.get("page", "1") != "1"
                or query.get("page_size", "50") not in {"30", "50"}
                or any(code not in {"A", "B", "C", "D", "E", "H"} for code in codes)):
            raise PortalError("工作台楼栋分区参数无效。")

        def collect():
            parts = {}
            for code in codes:
                if not PortalRuntime.auth_manager.scope_allowed(session, code):
                    parts[code] = {"status": 403}
                    continue
                try:
                    parts[code] = {"status": 200, "scope": code, "data": read(code)}
                except Exception:
                    # Retry just this building through its original single-scope endpoint.
                    parts[code] = {"status": 503}
            return {"partitions": parts}

        return await asyncio.to_thread(collect)

    @staticmethod
    def _authorized_scope_or_error(session: dict, scope: str) -> str:
        normalized = PortalRuntime.auth_manager.normalize_scope(scope)
        if not PortalRuntime.auth_manager.scope_allowed(session, normalized):
            raise PortalError(
                f"当前飞书账号无权访问 {PortalRuntime.auth_manager.scope_label(normalized)}。"
            )
        return normalized

    @staticmethod
    def _cached_service_payload(key_parts: tuple, builder, *, fresh: bool = False) -> dict:
        class _CacheAdapter:
            @property
            def service(self):
                return PortalRuntime.service

        return PortalRuntime._cached_service_payload(_CacheAdapter(), key_parts, builder, fresh=fresh)

    @staticmethod
    def _diagnostic_work_type(item: dict) -> str:
        work_type = str(
            item.get("work_type") or item.get("lan_work_type") or ""
        ).strip()
        if work_type:
            return work_type
        notice_type = str(item.get("notice_type") or "").strip()
        return WORK_TYPE_BY_NOTICE_TYPE.get(notice_type) or "maintenance"

    @staticmethod
    def _diagnostic_text_key(value: object) -> str:
        return re.sub(
            r"[\s,，;；:：。.【】（）()《》<>\"'“”‘’\-－_/\\~～至]+",
            "",
            str(value or ""),
        ).strip().lower()

    @classmethod
    def _diagnostic_summary_from_payload(
        cls,
        payload: dict,
        *,
        row: dict | None = None,
        source: str = "",
    ) -> dict:
        row = row if isinstance(row, dict) else {}
        payload = normalize_notice_identity_payload(dict(payload or {}))
        notice_type = str(payload.get("notice_type") or row.get("notice_type") or "").strip()
        work_type = cls._diagnostic_work_type({**payload, "notice_type": notice_type})
        active_item_id = str(
            payload.get("active_item_id")
            or row.get("active_item_id")
            or ""
        ).strip()
        target_record_id = canonical_target_record_id(payload)
        row_record_id = str(row.get("record_id") or "").strip()
        if not target_record_id and row_record_id and not is_local_record_id(row_record_id):
            target_record_id = row_record_id
        source_record_id = canonical_source_record_id(payload)
        title = str(
            payload.get("title")
            or payload.get("name")
            or payload.get("content")
            or payload.get("text")
            or ""
        ).strip()
        if len(title) > 80:
            title = title[:80] + "..."
        building_codes = payload.get("building_codes")
        if not isinstance(building_codes, list):
            building_codes = []
        return {
            "source": source,
            "work_type": work_type,
            "notice_type": notice_type,
            "active_item_id": active_item_id,
            "source_record_id": source_record_id,
            "target_record_id": target_record_id,
            "record_id": target_record_id,
            "title": title,
            "origin": str(payload.get("origin") or row.get("origin") or "").strip(),
            "building_codes": [
                str(item or "").strip()
                for item in building_codes
                if str(item or "").strip()
            ],
            "status": str(payload.get("status") or "").strip(),
            "updated_at": float(row.get("updated_at") or payload.get("updated_at") or 0),
        }

    @classmethod
    def _diagnostic_identity_keys(cls, item: dict) -> set[str]:
        work_type = str(item.get("work_type") or "maintenance").strip() or "maintenance"
        keys: set[str] = set()
        for kind in ("active_item_id", "source_record_id", "target_record_id"):
            value = str(item.get(kind) or "").strip()
            if value and not is_local_record_id(value):
                label = {
                    "active_item_id": "active",
                    "source_record_id": "source",
                    "target_record_id": "target",
                }[kind]
                keys.add(f"{work_type}:{label}:{value}")
        active_item_id = str(item.get("active_item_id") or "").strip()
        if active_item_id and not keys:
            keys.add(f"{work_type}:active:{active_item_id}")
        if not keys:
            title_key = cls._diagnostic_text_key(item.get("title"))
            if title_key:
                keys.add(f"{work_type}:title:{title_key}")
        return keys

    def _backend_consistency_snapshot(self, scope: str = "ALL") -> dict:
        normalized_scope = PortalRuntime.auth_manager.normalize_scope(scope or "ALL")
        qt_items: list[dict] = []
        web_items: list[dict] = []
        errors: list[str] = []
        try:
            rows = PortalRuntime.state_store.list_qt_active_items(include_deleted=False)
            for row in rows:
                payload = row.get("payload") if isinstance(row.get("payload"), dict) else {}
                summary = self._diagnostic_summary_from_payload(
                    payload,
                    row=row,
                    source="qt_active_items",
                )
                scope_payload = dict(payload)
                scope_payload.setdefault("building_codes", summary.get("building_codes") or [])
                if PortalRuntime.service._scope_matches_item(normalized_scope, scope_payload):
                    qt_items.append(summary)
        except Exception as exc:
            errors.append(f"Qt active 读取失败: {exc}")
        try:
            ongoing = self._get_ongoing(normalized_scope)
            for item in ongoing:
                if not isinstance(item, dict):
                    continue
                summary = self._diagnostic_summary_from_payload(
                    item,
                    row={},
                    source="web_ongoing",
                )
                web_items.append(summary)
        except Exception as exc:
            errors.append(f"网页进行中投影读取失败: {exc}")

        web_keys: set[str] = set()
        for item in web_items:
            web_keys.update(self._diagnostic_identity_keys(item))
        qt_keys: set[str] = set()
        for item in qt_items:
            qt_keys.update(self._diagnostic_identity_keys(item))

        qt_only = [
            item for item in qt_items
            if not (self._diagnostic_identity_keys(item) & web_keys)
        ]
        web_only = [
            item for item in web_items
            if not (self._diagnostic_identity_keys(item) & qt_keys)
        ]
        missing_target = [
            item for item in qt_items + web_items
            if str(item.get("work_type") or "") != "event"
            and not str(item.get("target_record_id") or "").strip()
        ]
        target_groups: dict[str, list[dict]] = {}
        for item in qt_items:
            target = str(item.get("target_record_id") or "").strip()
            if target:
                target_groups.setdefault(target, []).append(item)
        duplicate_targets = [
            {
                "target_record_id": target,
                "count": len(items),
                "items": items[:5],
            }
            for target, items in sorted(target_groups.items())
            if len(items) > 1
        ]
        issue_count = (
            len(qt_only)
            + len(web_only)
            + len(missing_target)
            + len(duplicate_targets)
            + len(errors)
        )
        return {
            "scope": normalized_scope,
            "ok": issue_count == 0,
            "checked_at": time.time(),
            "counts": {
                "qt_active": len(qt_items),
                "web_ongoing": len(web_items),
                "qt_only": len(qt_only),
                "web_only": len(web_only),
                "missing_target": len(missing_target),
                "duplicate_targets": len(duplicate_targets),
                "errors": len(errors),
            },
            "qt_only": qt_only[:20],
            "web_only": web_only[:20],
            "missing_target": missing_target[:20],
            "duplicate_targets": duplicate_targets[:20],
            "errors": errors,
        }

    def _backend_notice_diagnostic(self, query: str, scope: str = "ALL") -> dict:
        normalized_scope = PortalRuntime.auth_manager.normalize_scope(scope or "ALL")
        query = str(query or "").strip()
        query_lower = query.lower()
        query_key = self._diagnostic_text_key(query)
        errors: list[str] = []
        results: list[dict] = []
        seen: set[str] = set()

        def _matches(item: dict) -> bool:
            if not query:
                return False
            values = [
                item.get("active_item_id"),
                item.get("source_record_id"),
                item.get("target_record_id"),
                item.get("record_id"),
                item.get("identity_id"),
                item.get("title"),
                item.get("notice_type"),
                item.get("work_type"),
                item.get("status"),
                item.get("origin"),
            ]
            haystack = " ".join(str(value or "") for value in values).lower()
            if query_lower and query_lower in haystack:
                return True
            return bool(query_key and query_key in self._diagnostic_text_key(haystack))

        def _scope_matches(summary: dict, raw_payload: dict | None = None) -> bool:
            if normalized_scope in {"ALL", "*"}:
                return True
            payload = dict(raw_payload or {})
            payload.setdefault("building_codes", summary.get("building_codes") or [])
            return bool(PortalRuntime.service._scope_matches_item(normalized_scope, payload))

        def _add(summary: dict, *, source: str, raw_payload: dict | None = None) -> None:
            if not _scope_matches(summary, raw_payload):
                return
            if not _matches(summary):
                return
            key = "|".join([
                source,
                str(summary.get("identity_id") or ""),
                str(summary.get("active_item_id") or ""),
                str(summary.get("source_record_id") or ""),
                str(summary.get("target_record_id") or ""),
                str(summary.get("title") or ""),
            ])
            if key in seen:
                return
            seen.add(key)
            target_record_id = str(summary.get("target_record_id") or "").strip()
            source_record_id = str(summary.get("source_record_id") or "").strip()
            results.append({
                **summary,
                "diagnostic_source": source,
                "binding_status": "已绑定目标多维" if target_record_id else "缺目标多维",
                "source_status": "有源表记录" if source_record_id else "无源表记录/纯手填",
                "remote_check": "未查远端，避免诊断触发飞书接口",
            })

        try:
            rows = PortalRuntime.state_store.list_qt_active_items(include_deleted=True)
            for row in rows:
                payload = row.get("payload") if isinstance(row.get("payload"), dict) else {}
                summary = self._diagnostic_summary_from_payload(
                    payload,
                    row=row,
                    source="qt_active_items",
                )
                if row.get("deleted_at"):
                    summary["deleted_at"] = row.get("deleted_at")
                    summary["status"] = summary.get("status") or "deleted"
                _add(summary, source="Qt 活动项", raw_payload=payload)
        except Exception as exc:
            errors.append(f"Qt active 读取失败: {exc}")

        try:
            for item in self._get_ongoing(normalized_scope):
                if not isinstance(item, dict):
                    continue
                summary = self._diagnostic_summary_from_payload(
                    item,
                    row={},
                    source="web_ongoing",
                )
                _add(summary, source="网页进行中", raw_payload=item)
        except Exception as exc:
            errors.append(f"网页进行中读取失败: {exc}")

        try:
            for identity in PortalRuntime.state_store.list_notice_identities(
                include_deleted=True,
                limit=2000,
            ):
                if not isinstance(identity, dict):
                    continue
                payload = dict(identity.get("payload") or {})
                merged = {**payload, **{k: v for k, v in identity.items() if k != "payload"}}
                summary = self._diagnostic_summary_from_payload(
                    merged,
                    row={},
                    source="notice_identity_map",
                )
                summary.update({
                    "identity_id": identity.get("identity_id") or "",
                    "deleted_at": identity.get("deleted_at"),
                    "source_app_token": identity.get("source_app_token") or "",
                    "source_table_id": identity.get("source_table_id") or "",
                    "target_app_token": identity.get("target_app_token") or "",
                    "target_table_id": identity.get("target_table_id") or "",
                })
                _add(summary, source="身份映射", raw_payload=merged)
        except Exception as exc:
            errors.append(f"身份映射读取失败: {exc}")

        results.sort(
            key=lambda item: float(item.get("updated_at") or item.get("deleted_at") or 0),
            reverse=True,
        )
        return {
            "scope": normalized_scope,
            "query": query,
            "checked_at": time.time(),
            "query_required": not bool(query),
            "count": len(results),
            "items": results[:50],
            "errors": errors,
            "tips": [
                "更新/结束/删除必须有 target_record_id。",
                "纯手填或剪贴板通告可以没有 source_record_id。",
                "该诊断只查本地 SQLite，不主动访问飞书。",
            ],
        }

    def _backend_repair_notice_projection(self, scope: str = "ALL") -> dict:
        normalized_scope = PortalRuntime.auth_manager.normalize_scope(scope or "ALL")
        repaired_identities = 0
        repaired_qt_items = 0
        skipped = 0
        errors: list[str] = []

        def _is_ended(payload: dict) -> bool:
            return is_notice_confirmed_ended(payload)

        def _scope_matches(payload: dict) -> bool:
            if normalized_scope in {"ALL", "*"}:
                return True
            try:
                return bool(PortalRuntime.service._scope_matches_item(normalized_scope, payload))
            except Exception:
                return False

        def _identity_ready(payload: dict) -> bool:
            return bool(
                str(payload.get("active_item_id") or "").strip()
                or canonical_source_record_id(payload)
                or canonical_target_record_id(payload)
            )

        def _normalized_payload(payload: dict, *, row: dict | None = None) -> dict:
            row = row if isinstance(row, dict) else {}
            merged = dict(payload or {})
            merged.setdefault("active_item_id", str(row.get("active_item_id") or ""))
            merged.setdefault("record_id", str(row.get("record_id") or ""))
            merged.setdefault("target_record_id", str(row.get("record_id") or ""))
            merged.setdefault("notice_type", row.get("notice_type") or "")
            merged.setdefault("origin", row.get("origin") or "")
            return normalize_notice_identity_payload(merged)

        def _upsert_identity(payload: dict, origin: str) -> None:
            nonlocal repaired_identities, skipped
            if not _identity_ready(payload):
                skipped += 1
                return
            identity = PortalRuntime.state_store.upsert_notice_identity(
                payload,
                origin=origin,
            )
            if identity:
                repaired_identities += 1

        try:
            for row in PortalRuntime.state_store.list_qt_active_items(include_deleted=False):
                payload = row.get("payload") if isinstance(row.get("payload"), dict) else {}
                normalized = _normalized_payload(payload, row=row)
                if _is_ended(normalized) or not _scope_matches(normalized):
                    skipped += 1
                    continue
                _upsert_identity(normalized, "notice_projection_repair_qt")
        except Exception as exc:
            errors.append(f"Qt active 修复失败: {exc}")

        try:
            for item in self._get_ongoing(normalized_scope):
                if not isinstance(item, dict):
                    skipped += 1
                    continue
                normalized = normalize_notice_identity_payload(dict(item))
                if _is_ended(normalized) or not _scope_matches(normalized):
                    skipped += 1
                    continue
                _upsert_identity(normalized, "notice_projection_repair_web")
                if PortalRuntime.state_store.upsert_qt_active_item(
                    normalized,
                    section="event" if str(normalized.get("notice_type") or "") == "事件通告" else "other",
                    origin=str(normalized.get("origin") or "notice_projection_repair_web"),
                ):
                    repaired_qt_items += 1
        except Exception as exc:
            errors.append(f"网页进行中投影修复失败: {exc}")

        snapshot = self._backend_consistency_snapshot(normalized_scope)
        return {
            "scope": normalized_scope,
            "repaired_identities": repaired_identities,
            "repaired_qt_items": repaired_qt_items,
            "skipped": skipped,
            "errors": errors,
            "checked_at": time.time(),
            "consistency": snapshot,
            "note": "仅修复本地 SQLite identity/Qt 投影，不访问飞书、不写多维。",
        }

    @staticmethod
    def _get_ongoing(scope: str, *, require_available: bool = False, include_images: bool = True) -> list[dict]:
        active_rows: list[dict] = []
        active_rows_loaded = False
        active_qt_identity_keys: set[str] = set()
        deleted_qt_identity_keys: set[str] = set()

        def _identity_keys(item: dict) -> set[str]:
            try:
                return set(PortalRuntime.service._ongoing_merge_identity_keys(item))
            except Exception:
                normalized = normalize_notice_identity_payload(item)
                work_type = str(normalized.get("work_type") or "maintenance").strip()
                keys: set[str] = set()
                target_record_id = str(normalized.get("target_record_id") or "").strip()
                source_record_id = str(normalized.get("source_record_id") or "").strip()
                active_item_id = str(normalized.get("active_item_id") or "").strip()
                if target_record_id:
                    keys.add(f"{work_type}:target:{target_record_id}")
                if source_record_id:
                    keys.add(f"{work_type}:source:{source_record_id}")
                if active_item_id:
                    keys.add(f"{work_type}:active:{active_item_id}")
                title = str(normalized.get("title") or normalized.get("content") or "").strip()
                if title:
                    keys.add(f"{work_type}:title:{title}")
                return {key for key in keys if key}

        def _row_payload(active_item: dict) -> dict:
            payload = (
                active_item.get("payload")
                if isinstance(active_item, dict)
                and isinstance(active_item.get("payload"), dict)
                else {}
            )
            item = normalize_notice_identity_payload(dict(payload or {}))
            item['_local_updated_at'] = float(active_item.get('updated_at') or 0)
            item.setdefault("active_item_id", str(active_item.get("active_item_id") or ""))
            item.setdefault("target_record_id", str(active_item.get("record_id") or ""))
            item.setdefault("record_id", str(active_item.get("record_id") or ""))
            item.setdefault("notice_type", active_item.get("notice_type"))
            item.setdefault("origin", active_item.get("origin"))
            return item

        identity_indexes: dict[str, dict[str, list[dict]]] | None = None
        def _resolve_identity(item: dict) -> dict | None:
            work_type = str(item.get("work_type") or "").strip()
            if identity_indexes is not None:
                lookups = (
                    ("target_record_id", str(item.get("target_record_id") or "").strip()),
                    ("source_record_id", str(item.get("source_record_id") or "").strip()),
                    ("active_item_id", str(item.get("active_item_id") or "").strip()),
                )
                for field_name, value in lookups:
                    if not value or (
                        field_name != "active_item_id" and is_local_record_id(value)
                    ):
                        continue
                    for identity in identity_indexes[field_name].get(value, []):
                        identity_work_type = str(identity.get("work_type") or "").strip()
                        if not work_type or identity_work_type in {"", work_type}:
                            return identity
                return None
            try:
                return PortalRuntime.state_store.resolve_notice_identity(
                    work_type=work_type,
                    active_item_id=str(item.get("active_item_id") or ""),
                    source_record_id=str(item.get("source_record_id") or ""),
                    target_record_id=str(item.get("target_record_id") or ""),
                )
            except Exception:
                return None

        def _item_deleted_in_qt_store(item: dict) -> bool:
            return bool(_identity_keys(item) & deleted_qt_identity_keys)

        def _item_is_ended(item: dict) -> bool:
            return is_notice_confirmed_ended(item)

        def _item_is_event(item: dict) -> bool:
            return str(item.get("work_type") or "").strip() == "event" or str(
                item.get("notice_type") or ""
            ).strip() == "事件通告"

        def _append(item: dict) -> None:
            if not isinstance(item, dict):
                return
            if _item_is_event(item):
                return
            if _item_is_ended(item):
                return
            # A live qt_active_items row is authoritative. Historical deleted rows
            # may share the same business text and must never suppress a newer live
            # row; deleted identity keys are only used by the legacy snapshot fallback.
            if not PortalRuntime.service._scope_matches_item(scope, item):
                return
            normalized = normalize_notice_identity_payload(dict(item))
            qt_projected_items.append(PortalRuntime._with_local_notice_images(normalized) if include_images else normalized)

        try:
            active_rows = PortalRuntime.state_store.list_visible_qt_active_items()
            active_rows_loaded = True
        except Exception as exc:
            warning = f"SQLite Qt 活动状态读取失败: {exc}"
            if not PortalRuntime.last_ongoing_error:
                PortalRuntime.last_ongoing_error = warning
            log_warning(warning)

        qt_projected_items: list[dict] = []
        try:
            if not active_rows_loaded:
                active_rows = PortalRuntime.state_store.list_visible_qt_active_items()
                active_rows_loaded = True
            active_payloads = [_row_payload(row) for row in active_rows]
            try:
                identity_indexes = PortalRuntime.state_store.index_active_notice_identities(active_payloads)
            except Exception:
                identity_indexes = None
            for active_item, payload in zip(active_rows, active_payloads):
                if not payload:
                    continue
                text = str(payload.get("text") or "").strip()
                info = extract_event_info(text) or {}
                if is_notice_confirmed_ended(payload):
                    continue
                item = FastAPIPortalController._merge_projected_notice_fields(
                    dict(payload),
                    FastAPIPortalController._projected_notice_fields_from_text(text),
                    overwrite=False,
                )
                item.setdefault("active_item_id", active_item.get("active_item_id"))
                item.setdefault("target_record_id", active_item.get("record_id"))
                if not str(item.get("record_id") or "").strip():
                    item["record_id"] = str(active_item.get("record_id") or "")
                item.setdefault("notice_type", active_item.get("notice_type"))
                item.setdefault("origin", active_item.get("origin"))
                if not item.get("title") and info.get("title"):
                    item["title"] = info.get("title")
                notice_type = str(item.get("notice_type") or "").strip()
                mapped_work_type = WORK_TYPE_BY_NOTICE_TYPE.get(notice_type)
                if mapped_work_type:
                    item["work_type"] = mapped_work_type
                    item["lan_work_type"] = mapped_work_type
                identity = _resolve_identity(item)
                if isinstance(identity, dict):
                    source_only_authoritative = bool(
                        item.get("source_snapshot_authoritative")
                    ) and not str(item.get("target_record_id") or "").strip()
                    target_record_id = (
                        ""
                        if source_only_authoritative
                        else str(identity.get("target_record_id") or "").strip()
                    )
                    source_record_id = str(identity.get("source_record_id") or "").strip()
                    if target_record_id:
                        item["target_record_id"] = target_record_id
                        if not str(item.get("record_id") or "").strip():
                            item["record_id"] = target_record_id
                    if source_record_id and not str(item.get("source_record_id") or "").strip():
                        item["source_record_id"] = source_record_id
                    item["binding_status"] = "bound" if target_record_id else "needs_binding"
                elif str(item.get("target_record_id") or "").strip():
                    item["binding_status"] = "bound"
                else:
                    item["binding_status"] = "needs_binding"
                if not isinstance(item.get("building_codes"), list) or not item.get(
                    "building_codes"
                ):
                    building_text = " ".join(
                        str(value or "")
                        for value in (
                            item.get("scope"),
                            item.get("building_code"),
                            item.get("building"),
                            item.get("location"),
                            item.get("title"),
                            text,
                        )
                    )
                    item["building_codes"] = (
                        PortalRuntime.service._building_codes_from_value(building_text)
                    )
                _append(item)
            if active_rows_loaded:
                PortalRuntime.last_ongoing_error = ""
                return qt_projected_items
        except Exception as exc:
            warning = f"SQLite Qt 活动条目合并失败: {exc}"
            if not PortalRuntime.last_ongoing_error:
                PortalRuntime.last_ongoing_error = warning
            log_warning(warning)
        try:
            all_active_rows = PortalRuntime.state_store.list_qt_active_items(
                include_deleted=True
            )
            for active_item in all_active_rows:
                if not isinstance(active_item, dict):
                    continue
                if active_item.get("deleted_at") is None:
                    active_qt_identity_keys.update(
                        _identity_keys(_row_payload(active_item))
                    )
                else:
                    deleted_qt_identity_keys.update(
                        _identity_keys(_row_payload(active_item))
                    )
            deleted_qt_identity_keys.difference_update(active_qt_identity_keys)
            snapshot = PortalRuntime.state_store.get_ongoing_snapshot()
            if snapshot.get("exists"):
                PortalRuntime.last_ongoing_error = ""
                decorate = PortalRuntime._with_local_notice_images if include_images else dict
                return [
                    decorate(normalize_notice_identity_payload(dict(item)))
                    for item in snapshot.get("items", [])
                    if isinstance(item, dict)
                    and not _item_is_event(item)
                    and not _item_is_ended(item)
                    and not _item_deleted_in_qt_store(item)
                    and PortalRuntime.service._scope_matches_item(scope, item)
                ]
        except Exception as exc:
            PortalRuntime.last_ongoing_error = f"SQLite 进行中状态读取失败: {exc}"
            log_warning(PortalRuntime.last_ongoing_error)
        if require_available:
            raise PortalError("进行中通告快照不可读取。")
        return []

    def _reconcile_orphan_started_items(
        self,
        scope: str, ongoing: list[dict] | None, *, force: bool = False
    ) -> None:
        scope = PortalRuntime.auth_manager.normalize_scope(scope)
        now = time.monotonic()
        with PortalRuntime.orphan_reconcile_lock:
            if scope in PortalRuntime.orphan_reconcile_pending:
                return
            last = float(PortalRuntime.orphan_reconcile_last.get(scope) or 0)
            if not force and now - last < PortalRuntime.orphan_reconcile_interval_s:
                return
            PortalRuntime.orphan_reconcile_pending.add(scope)
            PortalRuntime.orphan_reconcile_last[scope] = now
        ongoing_copy = [
            dict(item) for item in (ongoing or []) if isinstance(item, dict)
        ]

        def _worker() -> None:
            try:
                result = PortalRuntime.service.reconcile_orphan_started_items(
                    scope=scope, ongoing_items=ongoing_copy
                )
                if int((result or {}).get("removed") or 0) > 0:
                    PortalRuntime.clear_payload_cache()
            except Exception as exc:
                warning = f"本地已开始状态清理失败: {exc}"
                if warning not in PortalRuntime.service._load_warnings:
                    PortalRuntime.service._load_warnings.append(warning)
            finally:
                with PortalRuntime.orphan_reconcile_lock:
                    PortalRuntime.orphan_reconcile_pending.discard(scope)

        try:
            submitted = self._submit_background(
                f"LANOrphanReconcile-{scope}",
                _worker,
            )
            if not submitted:
                raise RuntimeError("后端后台任务队列不可用")
        except Exception as exc:
            with PortalRuntime.orphan_reconcile_lock:
                PortalRuntime.orphan_reconcile_pending.discard(scope)
            warning = f"本地已开始状态清理启动失败: {exc}"
            if warning not in PortalRuntime.service._load_warnings:
                PortalRuntime.service._load_warnings.append(warning)

    @staticmethod
    def _can_retry_notice_job(job: dict, session: dict) -> bool:
        from lan_bitable_template_portal.module_access import allowed_modules
        auth = PortalRuntime.auth_manager
        if auth.is_admin(session):
            return True
        owner = (session.get("user") or {}).get("open_id")
        original = job.get("request") or {}
        retry = job.get("retry_request") or original
        if not owner or not isinstance(original, dict) or not isinstance(retry, dict):
            return False
        if any(retry.get(key) != original.get(key) for key in ("_auth_open_id", "work_type", "scope", "action")):
            return False
        professions = session_engineer_professions(auth, session)
        if not all(professional_record_visible(professions, payload) for payload in (original, retry)):
            return False
        return bool((retry.get("_web_action_request") or original.get("_web_action_request")) and original.get("_auth_open_id") == owner
                    and original.get("action") in {"start", "update", "end"}
                    and not any(p.get("_admin_impersonation_id") or p.get("_topic_delegation_id") for p in (original, retry))
                    and original.get("work_type") in allowed_modules(auth, session)
                    and original.get("scope") and auth.scope_allowed(session, original["scope"]))

    def _describe_notice_retry(self, job: dict, session: dict) -> None:
        if job.get("phase") != "failed":
            return
        job["can_retry"] = bool(job.get("error_retryable") and self._can_retry_notice_job(job, session))
        original = job.get("request") or {}
        target = job.get("record_id") or original.get("target_record_id")
        if (original.get("action") != "end" or original.get("work_type") not in {"polling", "maintenance", "adjust"}
                or not target or all("工单" not in str(job.get(key) or "") for key in ("upload_message", "error"))):
            return
        try:
            orders = PortalRuntime.polling_work_orders()
            group = orders.get_group(target)
            if (group.get("target_record_id") != target or group.get("work_type", "polling") != original["work_type"]
                    or not group.get("scope") or not PortalRuntime.auth_manager.scope_allowed(session, group["scope"])):
                return
            if group.get("state") in {"upload_pending", "completed"} and orders.end_delay_status(group)["ready"]:
                job["work_order_hint"] = "当前工单已完成，延时条件已满足。可重试原结束任务。"
        except Exception:
            return  # Reading the current work order is optional for historical job detail.

    @staticmethod
    def _job_visible_to_session(job: dict, session: dict) -> bool:
        from lan_bitable_template_portal.module_access import allowed_modules
        request_payload = job.get("request") if isinstance(job.get("request"), dict) else {}
        if str(request_payload.get("work_type") or "maintenance") not in allowed_modules(PortalRuntime.auth_manager, session):
            return False
        if not professional_record_visible(session_engineer_professions(PortalRuntime.auth_manager, session), request_payload):
            return False
        if PortalRuntime.auth_manager.is_admin(session):
            return True
        open_id = str((session.get("user") or {}).get("open_id") or "")
        return bool(open_id and str(request_payload.get("_auth_open_id") or "") == open_id)

    def _write_runtime_heartbeat(self) -> None:
        try:
            if not PortalRuntime.state_store.put_backend_runtime_async(
                "backend",
                {
                    "backend": "fastapi",
                    "url": self.get_url(),
                    "stats": _queue_stats(),
                    "heartbeat_at": time.time(),
                },
            ):
                PortalRuntime.state_store.put_backend_runtime(
                    "backend",
                    {
                        "backend": "fastapi",
                        "url": self.get_url(),
                        "stats": _queue_stats(),
                        "heartbeat_at": time.time(),
                    },
                )
        except Exception as exc:
            log_warning(f"后端心跳写入失败: {exc}")

    @staticmethod
    def _enqueue_notice_outbox(payload: dict) -> dict:
        event_id = PortalRuntime.state_store.enqueue_outbox_event(
            "qt_action",
            {
                "kind": "notice",
                "payload": payload if isinstance(payload, dict) else {},
            },
        )
        return {"ok": True, "event_id": event_id}

    @staticmethod
    def _clipboard_entry_id(entry: dict) -> str:
        key = (
            f"{entry.get('unique_key', '')}|{entry.get('status', '')}|"
            f"{entry.get('notice_type', '')}|{entry.get('title', '')}|"
            f"{entry.get('reason', '')}"
        )
        source_id = canonical_source_record_id(entry)
        if entry.get("notice_type") == "事件通告":
            summary = PortalRuntime._event_notice_title_key({"text": entry.get("content")})
            if summary:
                key += f"|alarm:{summary}"
        if source_id:
            key += f"|source:{source_id}"
        return hashlib.md5(key.encode("utf-8", errors="ignore")).hexdigest()

    @classmethod
    def _clipboard_entry_from_content(
        cls, content: str, *, ts: int | None = None, source: str = "clipboard"
    ) -> dict | None:
        info = extract_event_info(content) or {}
        if not info:
            return None
        notice_type = str(info.get("notice_type") or "").strip()
        event_source = str(info.get("source") or "").strip()
        entry = {
            "content": info.get("content") or content,
            "status": str(info.get("status") or "").strip(),
            "title": str(info.get("title") or "").strip(),
            "notice_type": notice_type,
            "level": info.get("level"),
            "source": event_source if notice_type == "事件通告" else str(info.get("source") or "").strip(),
            "origin": str(source or "clipboard").strip() or "clipboard",
            "time_str": str(info.get("time_str") or "").strip(),
            "reason": str(info.get("reason") or "").strip(),
            "unique_key": str(info.get("unique_key") or "").strip(),
            "ts": int(ts or time.time() * 1000),
        }
        entry["entry_id"] = cls._clipboard_entry_id(entry)
        return entry

    @classmethod
    def _find_qt_active_item_for_clipboard_entry(
        cls, entry: dict, *, include_deleted_event: bool = False
    ) -> dict | None:
        notice_type = str(entry.get("notice_type") or "").strip()
        unique_key = str(entry.get("unique_key") or "").strip()
        title = str(entry.get("title") or "").strip()
        reason = str(entry.get("reason") or "").strip()
        target_record_id = str(entry.get("target_record_id") or "").strip()
        source_record_id = canonical_source_record_id(entry)
        if not notice_type or not (unique_key or title or source_record_id):
            return None
        normalized_title = cls._normalize_clipboard_event_title(title)
        event_title_matches = []
        event_exact_matches = []
        event_partial_matches = []
        incoming_event_identity_key = ""
        incoming_event_data: dict[str, Any] = {}
        if notice_type == "事件通告":
            incoming_event_data = {
                **entry,
                "notice_type": notice_type,
                "text": str(entry.get("content") or ""),
                "event_source": str(entry.get("source") or "").strip(),
            }
            try:
                incoming_event_identity_key = PortalRuntime._event_notice_identity_key(
                    incoming_event_data
                )
            except Exception:
                incoming_event_identity_key = ""
        stored_items = PortalRuntime.state_store.list_qt_active_items(
            include_deleted=include_deleted_event
        )
        if include_deleted_event:
            stored_items = [
                item
                for item in stored_items
                if item.get("deleted_at") is not None
            ]
        for item in stored_items:
            payload = item.get("payload") if isinstance(item, dict) else {}
            payload = payload if isinstance(payload, dict) else {}
            if str(payload.get("notice_type") or item.get("notice_type") or "").strip() != notice_type:
                continue
            if source_record_id:
                if source_record_id == canonical_source_record_id(payload):
                    return item
                continue
            if target_record_id and target_record_id in {
                str(payload.get("target_record_id") or "").strip(),
                str(payload.get("record_id") or "").strip(),
                str(item.get("record_id") or "").strip(),
            }:
                return item
            info = extract_event_info(str(payload.get("text") or "")) or {}
            item_key = str(info.get("unique_key") or "").strip()
            item_event_identity_key = str(payload.get("event_identity_key") or "").strip()
            if notice_type == "事件通告":
                try:
                    item_event_identity_key = PortalRuntime._event_notice_identity_key(payload) or item_event_identity_key
                except Exception:
                    pass
            item_title = str(
                payload.get("match_title")
                or info.get("title")
                or payload.get("title")
                or ""
            ).strip()
            item_reason = str(info.get("reason") or payload.get("reason") or "").strip()
            if unique_key and item_key and item_key == unique_key:
                if notice_type != "事件通告":
                    return item
            if (
                notice_type == "事件通告"
                and incoming_event_identity_key
                and item_event_identity_key
                and incoming_event_identity_key == item_event_identity_key
            ):
                event_exact_matches.append(item)
            if notice_type == "事件通告":
                try:
                    if PortalRuntime._event_partial_identity_matches(
                        incoming_event_data,
                        payload,
                    ):
                        event_partial_matches.append(item)
                except Exception:
                    pass
            if (
                normalized_title
                and item_title
                and cls._normalize_clipboard_event_title(item_title) == normalized_title
            ):
                if notice_type == "事件通告":
                    event_title_matches.append(item)
                    continue
                if notice_type == "维保通告" and reason and item_reason and reason != item_reason:
                    continue
                if notice_type == "维保通告" and reason and not item_reason:
                    continue
                return item

        def _unique_event_matches(items: list[dict]) -> list[dict]:
            unique: dict[str, dict] = {}
            for item in items:
                payload = item.get("payload") if isinstance(item, dict) else {}
                payload = payload if isinstance(payload, dict) else {}
                key = (
                    canonical_target_record_id(payload)
                    or str(payload.get("active_item_id") or item.get("active_item_id") or "").strip()
                )
                if key:
                    unique.setdefault(key, item)
            return list(unique.values())

        def _preferred_deleted_event_match(items: list[dict]) -> dict:
            entry_id = str(entry.get("entry_id") or "").strip()
            same_id_match = next(
                (
                    item
                    for item in items
                    if str(item.get("active_item_id") or "").strip() == entry_id
                ),
                None,
            )
            if same_id_match is not None:
                return same_id_match
            return max(items, key=lambda item: float(item.get("updated_at") or 0))

        if notice_type == "事件通告":
            exact_matches = _unique_event_matches(event_exact_matches)
            if len(exact_matches) == 1:
                return exact_matches[0]
            if len(exact_matches) > 1:
                if include_deleted_event:
                    return _preferred_deleted_event_match(exact_matches)
                log_warning("事件剪贴板严格身份匹配到多条活动记录，已阻止自动绑定。")
                return None
            partial_matches = _unique_event_matches(event_partial_matches)
            if len(partial_matches) == 1:
                if not include_deleted_event:
                    candidate_id = canonical_target_record_id(partial_matches[0].get("payload"))
                    historical = PortalRuntime._event_partial_identity_targets(incoming_event_data)
                    if any(target != candidate_id for target in historical):
                        # Removing an ended card from the active list cannot disambiguate a correction.
                        return None
                return partial_matches[0]
            if len(partial_matches) > 1:
                if include_deleted_event:
                    return _preferred_deleted_event_match(partial_matches)
                log_warning(
                    "事件剪贴板更新匹配到多条活动记录，已阻止自动绑定: "
                    f"fields={PortalRuntime._resolved_event_match_fields(incoming_event_data)}"
                )
                return None
        if notice_type == "事件通告" and event_title_matches:
            # Event notices often share the same alarm title across different
            # occurrence times.  Title-only matching can bind a new local event
            # to an old target_record_id. Strict or unambiguous sparse identity
            # matching above is required before a target can be reused.
            return None
        return None

    @staticmethod
    def _normalize_clipboard_event_title(value: Any) -> str:
        text = unicodedata.normalize("NFKC", str(value or ""))
        text = re.sub(r"\s+", " ", text).strip()
        return text.strip(" ;；")

    @staticmethod
    def _clean_projected_notice_field(value: Any) -> str:
        text = str(value or "").strip()
        if not text:
            return ""
        return re.sub(r"\s+", " ", text).strip(" ;；")

    @staticmethod
    def _projected_action_from_status(status: Any) -> tuple[str, str]:
        text = str(status or "").strip()
        if "结束" in text:
            return "end", "结束"
        if "更新" in text:
            return "update", "更新"
        if "新增" in text:
            return "start", "新增"
        if "开始" in text:
            return "start", "开始"
        return "", text

    @classmethod
    def _normalize_projected_notice_type(
        cls, notice_type: str, work_type: str
    ) -> str:
        notice_type = str(notice_type or "").strip()
        work_type = str(work_type or "").strip()
        if notice_type == NOTICE_TYPE_CHANGE:
            return NOTICE_TYPE_CHANGE
        if notice_type:
            return notice_type
        return str(NOTICE_TYPE_BY_WORK_TYPE.get(work_type) or "").strip()

    @classmethod
    def _split_projected_notice_time_range(cls, value: Any) -> tuple[str, str]:
        text = str(value or "").strip()
        if not text:
            return "", ""
        normalized = (
            text.replace("－", "-")
            .replace("—", "-")
            .replace("～", "~")
            .replace("：", ":")
        )

        def _format(parsed: dt.datetime | None, fallback: str) -> str:
            if parsed:
                return parsed.strftime("%Y-%m-%d %H:%M")
            return cls._clean_projected_notice_field(fallback)

        for separator in ("~", "至", "到"):
            if separator not in normalized:
                continue
            left, right = normalized.split(separator, 1)
            left = left.strip()
            right = right.strip()
            left_dt = PortalRuntime.service._parse_notice_datetime(left)
            right_dt = PortalRuntime.service._parse_notice_datetime(right)
            if left_dt and not right_dt:
                time_only = re.search(r"(\d{1,2})\s*[:点时.]\s*(\d{1,2})?", right)
                if time_only:
                    right_dt = left_dt.replace(
                        hour=int(time_only.group(1)),
                        minute=int(time_only.group(2) or 0),
                    )
            return _format(left_dt, left), _format(right_dt, right)

        hyphen = re.match(
            r"(.+?\d{1,2}\s*[:点时.]\s*\d{0,2})\s*-\s*(\d{1,2}\s*[:点时.]\s*\d{0,2}.*)$",
            normalized,
        )
        if hyphen:
            left = hyphen.group(1).strip()
            right = hyphen.group(2).strip()
            left_dt = PortalRuntime.service._parse_notice_datetime(left)
            right_dt = PortalRuntime.service._parse_notice_datetime(right)
            if left_dt and not right_dt:
                time_only = re.search(r"(\d{1,2})\s*[:点时.]\s*(\d{1,2})?", right)
                if time_only:
                    right_dt = left_dt.replace(
                        hour=int(time_only.group(1)),
                        minute=int(time_only.group(2) or 0),
                    )
            return _format(left_dt, left), _format(right_dt, right)
        parsed = PortalRuntime.service._parse_notice_datetime(normalized)
        return _format(parsed, normalized), ""

    @classmethod
    def _projected_notice_fields_from_text(
        cls, text: str, *, entry: dict | None = None
    ) -> dict[str, Any]:
        text = str(text or "").strip()
        if not text:
            return {}
        entry = entry if isinstance(entry, dict) else {}
        sections = PortalRuntime.service._parse_notice_sections(text)
        work_type = PortalRuntime.service._notice_work_type_from_text(text, sections)

        def value(names: list[str], fallback: Any = "") -> str:
            return cls._clean_projected_notice_field(
                PortalRuntime.service._notice_section_value(sections, names, str(fallback or ""))
            )

        notice_type = cls._normalize_projected_notice_type(
            str(entry.get("notice_type") or ""), work_type
        )
        title = value(
            ["名称", "标题", "通告名称", "维修名称", "事件描述"],
            entry.get("title"),
        )
        time_str = value(
            ["时间", "事件发生时间", "发生时间", "计划时间", "维护时间"],
            entry.get("time_str"),
        )
        start_time, end_time = cls._split_projected_notice_time_range(time_str)
        projected: dict[str, Any] = {
            "notice_type": notice_type,
            "work_type": work_type,
            "lan_work_type": work_type,
            "title": title,
            "time_str": time_str,
            "level": value(["等级", "变更等级", "紧急程度"], entry.get("level")),
            "specialty": value(["专业", "专业类别", "所属专业"]),
            "location": value(["地点", "位置"]),
            "content": value(["内容"]),
            "reason": value(
                ["原因", "故障原因（事件发生原因）", "故障原因", "故障维修原因"]
            ),
            "impact": value(["影响", "影响范围"]),
            "progress": value(["进度", "完成情况"]),
            "start_time": start_time,
            "end_time": end_time,
            "maintenance_cycle": value(["维保周期", "维护周期"]),
            "repair_device": value(["维修设备"]),
            "repair_fault": value(["维修故障"]),
            "fault_type": value(["故障类型"]),
            "repair_mode": value(["维修方式"]),
            "discovery": value(["故障发现方式"]),
            "symptom": value(["故障现象"]),
            "solution": value(["解决方案（事件解决措施）", "解决方案"]),
            "spare_parts": value(["备件更换情况", "备件使用情况"]),
            "device": value(["设备"]),
            "cabinet": value(["柜号"]),
            "quantity": value(["数量"]),
        }
        if work_type == "event" or notice_type == "事件通告":
            projected["progress"] = value(["进展", "进度", "完成情况"])
            event_building_key = PortalRuntime._event_notice_building_key(
                {
                    "text": text,
                    "title": str(entry.get("title") or title or ""),
                    "building": value(["楼栋", "机楼", "所属楼栋"]),
                }
            )
            building_codes = [
                code for code in event_building_key.split(",") if code
            ]
        else:
            building_codes = PortalRuntime.service._building_codes_from_notice_text(
                value(["楼栋", "变更楼栋", "所属楼栋"]),
                projected.get("location"),
                title,
                text,
            )
        if building_codes:
            projected["building_codes"] = building_codes
        if work_type == "repair":
            fault_time = value(["发现故障时间", "故障发生时间", "发生故障时间"])
            expected_time = value(["期望完成时间", "计划完成时间"])
            projected["fault_time"] = (
                cls._split_projected_notice_time_range(fault_time)[0] or fault_time
            )
            projected["expected_time"] = (
                cls._split_projected_notice_time_range(expected_time)[0] or expected_time
            )
            if projected.get("expected_time"):
                projected["start_time"] = projected["expected_time"]
            if projected.get("fault_time"):
                projected["end_time"] = projected["fault_time"]
        return {
            key: value
            for key, value in projected.items()
            if value not in (None, "", [], {})
        }

    @classmethod
    def _merge_projected_notice_fields(
        cls,
        payload: dict[str, Any],
        projected: dict[str, Any],
        *,
        overwrite: bool,
    ) -> dict[str, Any]:
        merged = dict(payload or {})
        for key, value in (projected or {}).items():
            if value in (None, "", [], {}):
                continue
            if key == "building_codes" and isinstance(value, list):
                current_codes = merged.get(key)
                if (
                    overwrite
                    or not isinstance(current_codes, list)
                    or not current_codes
                    or len(current_codes) > len(value)
                ):
                    merged[key] = list(value)
                continue
            if overwrite or merged.get(key) in (None, "", [], {}):
                merged[key] = value
        return merged

    @staticmethod
    def _reset_projected_upload_state(data: dict) -> None:
        data["_has_unuploaded_changes"] = True
        data["_pending_upload_hash"] = None
        data["_upload_in_progress"] = False
        data.pop("_last_upload_error", None)
        data.pop("_upload_started_monotonic", None)

    @classmethod
    def _project_clipboard_entry_to_active(cls, entry: dict) -> dict:
        status = str(entry.get("status") or "").strip()
        content = str(entry.get("content") or "").strip()
        notice_type = str(entry.get("notice_type") or "").strip()
        projected_action, projected_status = cls._projected_action_from_status(status)
        entry_target_record_id = str(entry.get("target_record_id") or "").strip()
        entry_source_record_id = canonical_source_record_id(entry)
        if entry_target_record_id and notice_type:
            incoming_notice_type = cls._normalize_projected_notice_type(
                notice_type,
                str(entry.get("work_type") or entry.get("lan_work_type") or "").strip(),
            )
            for item in PortalRuntime.state_store.list_qt_active_items():
                payload = item.get("payload") if isinstance(item, dict) else {}
                payload = payload if isinstance(payload, dict) else {}
                item_target_record_id = str(
                    payload.get("target_record_id")
                    or payload.get("record_id")
                    or item.get("record_id")
                    or ""
                ).strip()
                if item_target_record_id != entry_target_record_id:
                    continue
                item_notice_type = cls._normalize_projected_notice_type(
                    str(payload.get("notice_type") or item.get("notice_type") or "").strip(),
                    str(payload.get("work_type") or payload.get("lan_work_type") or "").strip(),
                )
                if item_notice_type and incoming_notice_type and item_notice_type != incoming_notice_type:
                    return {
                        "ok": True,
                        "ignored": True,
                        "reason": "目标记录已绑定其他通告类型，已忽略本次剪贴板投影。",
                    }
        existing = cls._find_qt_active_item_for_clipboard_entry(entry)
        recreate_deleted_notice = False
        if (
            existing is None
            and not entry_source_record_id
            and (projected_action == "start" or not status)
        ):
            deleted_match = cls._find_qt_active_item_for_clipboard_entry(
                entry, include_deleted_event=True
            )
            if deleted_match and notice_type != "事件通告":
                deleted_payload = deleted_match.get("payload") or {}
                deleted_info = extract_event_info(str(deleted_payload.get("text") or "")) or {}
                if str(deleted_info.get("unique_key") or "") != str(entry.get("unique_key") or ""):
                    deleted_match = None
            if (
                deleted_match
                and deleted_match.get("deleted_at") is not None
            ):
                existing = deleted_match
                recreate_deleted_notice = True
        active_item_id = ""
        if existing and isinstance(existing.get("payload"), dict):
            data = dict(existing.get("payload") or {})
            if entry_source_record_id and canonical_source_record_id(data) not in ("", entry_source_record_id):
                return {
                    "ok": True,
                    "ignored": True,
                    "reason": "目标通告已绑定其他计划记录，请核对多维记录 ID。",
                }
            active_item_id = str(data.get("active_item_id") or existing.get("active_item_id") or "").strip()
            existing_record_id = str(existing.get("record_id") or "").strip()
            existing_target_id = str(
                data.get("target_record_id")
                or existing_record_id
                or data.get("record_id")
                or ""
            ).strip()
            if existing_target_id and not is_local_record_id(existing_target_id):
                data["target_record_id"] = existing_target_id
                data["record_id"] = existing_target_id
                data["_is_placeholder_record"] = False
            elif existing_record_id and not str(data.get("record_id") or "").strip():
                data["record_id"] = existing_record_id
            existing_notice_type = cls._normalize_projected_notice_type(
                str(data.get("notice_type") or existing.get("notice_type") or "").strip(),
                str(data.get("work_type") or data.get("lan_work_type") or "").strip(),
            )
            incoming_notice_type = cls._normalize_projected_notice_type(
                notice_type,
                str(entry.get("work_type") or entry.get("lan_work_type") or "").strip(),
            )
            if existing_notice_type and incoming_notice_type and existing_notice_type != incoming_notice_type:
                return {
                    "ok": True,
                    "ignored": True,
                    "reason": "目标记录已绑定其他通告类型，已忽略本次剪贴板投影。",
                }
        else:
            data = {}
        if recreate_deleted_notice:
            deleted_work_type = str(data.get("work_type") or data.get("lan_work_type") or ("event" if notice_type == "事件通告" else "")).strip()
            data = {"active_item_id": active_item_id}
            if deleted_work_type:
                PortalRuntime.state_store.mark_notice_identity_deleted(
                    work_type=deleted_work_type,
                    active_item_id=active_item_id,
                )
        if (
            notice_type == "事件通告"
            and projected_action in {"update", "end"}
            and bool(data.get("_is_placeholder_record"))
            and str(data.get("origin") or "").strip()
            == "clipboard_recreated_after_delete"
            and not (
                bool(entry.get("qt_upload_in_progress"))
                and str(entry.get("qt_active_item_id") or "").strip()
                == str(data.get("active_item_id") or active_item_id or "").strip()
            )
        ):
            return {
                "ok": True,
                "ignored": True,
                "reason": "重新新增尚未发送开始，已忽略提前复制的更新/结束。",
            }
        if status not in {"", "开始", "新增"} and not data and not entry_target_record_id:
            if notice_type == "事件通告":
                projected_for_lookup = cls._projected_notice_fields_from_text(
                    content,
                    entry=entry,
                )
                lookup_payload = {
                    **projected_for_lookup,
                    "notice_type": notice_type,
                    "text": content,
                    "source": entry.get("source"),
                    "event_source": entry.get("source"),
                    "level": entry.get("level"),
                    "time_str": entry.get("time_str"),
                }
                entry_target_record_id = PortalRuntime._event_target_from_identity_map(
                    lookup_payload
                ) or PortalRuntime._event_target_from_partial_identity_map(
                    lookup_payload
                )
                if entry_target_record_id:
                    data = {
                        **lookup_payload,
                        "target_record_id": entry_target_record_id,
                        "record_id": entry_target_record_id,
                        "_is_placeholder_record": False,
                        "binding_status": "bound",
                    }
            if not data and not entry_target_record_id:
                return {"ok": True, "ignored": True, "reason": "未找到可更新的活动条目。"}
        if not active_item_id:
            active_item_id = str(entry.get("entry_id") or "").strip() or uuid.uuid4().hex
        projection_origin = (
            "clipboard_recreated_after_delete"
            if recreate_deleted_notice
            else "clipboard"
        )
        record_id = str(
            entry_target_record_id
            or data.get("target_record_id")
            or data.get("record_id")
            or ""
        ).strip()
        if not record_id:
            record_id = f"local_{active_item_id[:24]}"
        if entry_target_record_id:
            is_placeholder = False
        elif "_is_placeholder_record" in data:
            is_placeholder = bool(data.get("_is_placeholder_record"))
        else:
            is_placeholder = not bool(str(data.get("record_id") or "").strip())
        projected_fields = cls._projected_notice_fields_from_text(content, entry=entry)
        data = cls._merge_projected_notice_fields(
            data,
            projected_fields,
            overwrite=True,
        )
        saved_event_source = str(
            data.get("event_source") or data.get("source") or ""
        ).strip()
        incoming_event_source = str(entry.get("source") or "").strip()
        building_codes = data.get("building_codes")
        if not isinstance(building_codes, list):
            building_codes = PortalRuntime.service._building_codes_from_notice_text(
                data.get("building"),
                data.get("location"),
                entry.get("title"),
                data.get("title"),
                content,
            )
        work_type = data.get("work_type") or data.get("lan_work_type") or ""
        if not work_type:
            if notice_type == "维保通告":
                work_type = "maintenance"
            elif notice_type == NOTICE_TYPE_CHANGE:
                work_type = "change"
            elif notice_type == "设备检修":
                work_type = "repair"
        notice_type = cls._normalize_projected_notice_type(notice_type, work_type)
        projected_target_record_id = str(
            entry_target_record_id or data.get("target_record_id") or ""
        ).strip()
        if not projected_target_record_id and record_id and not is_local_record_id(record_id):
            projected_target_record_id = record_id
        data.update(
            {
                "active_item_id": active_item_id,
                "record_id": record_id,
                "target_record_id": projected_target_record_id,
                "_is_placeholder_record": is_placeholder,
                "text": content,
                "title": data.get("title") or entry.get("title") or "",
                "notice_type": notice_type,
                "action": projected_action or data.get("action") or "",
                "status": projected_status or data.get("status") or "",
                "level": data.get("level") or entry.get("level"),
                "source": (
                    saved_event_source or incoming_event_source
                    if notice_type == "事件通告"
                    else incoming_event_source or data.get("source", "")
                ),
                "time_str": data.get("time_str") or entry.get("time_str") or "",
                "reason": data.get("reason") or entry.get("reason") or "",
                "origin": data.get("origin") or projection_origin,
                "building_codes": building_codes,
                "work_type": work_type,
                "lan_work_type": work_type,
            }
        )
        if entry_source_record_id:
            data["source_record_id"] = entry_source_record_id
        if notice_type == "事件通告":
            event_source = str(data.get("source") or "").strip()
            if event_source:
                data["event_source"] = event_source
            else:
                data.pop("event_source", None)
            data.update(PortalRuntime._event_identity_payload_patch(data))
            recovered_target_record_id = ""
            if not recreate_deleted_notice:
                recovered_target_record_id = (
                    PortalRuntime._event_target_from_identity_map(data)
                    or PortalRuntime._event_target_from_partial_identity_map(data)
                )
            current_target_record_id = str(data.get("target_record_id") or "").strip()
            if (
                recovered_target_record_id
                and (
                    not current_target_record_id
                    or is_local_record_id(current_target_record_id)
                    or bool(data.get("_is_placeholder_record"))
                )
            ):
                data["target_record_id"] = recovered_target_record_id
                data["record_id"] = recovered_target_record_id
                data["_is_placeholder_record"] = False
                data["binding_status"] = "bound"
                record_id = recovered_target_record_id
                projected_target_record_id = recovered_target_record_id
        correction_draft = ""
        if notice_type == "事件通告" and projected_action == "update" and not existing and projected_target_record_id:
            from lan_bitable_template_portal.qt_event_delivery import QtEventDelivery
            correction_draft = QtEventDelivery(PortalRuntime).correction_draft_id(data)
            if correction_draft:
                data["active_item_id"] = active_item_id = correction_draft
        cls._reset_projected_upload_state(data)
        section = "event" if notice_type == "事件通告" else "other"
        projected_item = {
            "active_item_id": active_item_id,
            "record_id": record_id,
            "notice_type": notice_type,
            "section": section,
            "sort_order": 0,
            "origin": projection_origin,
            "payload": data,
        }
        persisted = PortalRuntime.state_store.upsert_qt_active_item(
            data,
            section=section,
            sort_order=0,
            origin=projection_origin,
            allow_revive=recreate_deleted_notice or bool(correction_draft),
        )
        if not persisted and not any(
            str(item.get("active_item_id") or "").strip() == active_item_id
            for item in PortalRuntime.state_store.list_qt_active_items()
        ):
            return {
                "ok": True,
                "ignored": True,
                "reason": "活动通告未写入共享列表，请检查该条目是否仍处于已删除状态。",
            }
        event_id = PortalRuntime.state_store.enqueue_outbox_event(
            "qt_action",
            {
                "kind": "active_upsert",
                "payload": {
                    "item": projected_item,
                    "source": "clipboard",
                },
            },
        )
        return {
            "ok": True,
            "active_item_id": active_item_id,
            "record_id": record_id,
            "qt_event_id": event_id,
            "item": projected_item,
        }

    def _ensure_source_snapshot_background(self) -> None:
        """Kick off one background source refresh when the local SQLite snapshot is empty."""
        try:
            result = PortalRuntime.ensure_source_snapshot_refresh_started()
        except Exception as exc:
            log_warning(f"源表快照缺失，后台刷新触发失败: {exc}")
            return
        if result.get("source_refresh_started"):
            self._clear_read_cache()

    def _run_scheduled_source_refresh(self) -> None:
        if _mock_external_enabled():
            return
        has_snapshot = PortalRuntime.source_snapshot_ready("ALL")
        result = PortalRuntime.refresh_sources_once(
            force=not has_snapshot,
            min_interval_seconds=30 * 60,
            defer_if_busy=has_snapshot,
        )
        if result.get("source_refresh_deferred"):
            if not PortalRuntime.state_store.put_backend_runtime_async(
                "source_refresh_deferred",
                {
                    "deferred_at": time.time(),
                    "reason": result.get("source_refresh_defer_reason") or "",
                    "runtime_pressure": result.get("runtime_pressure") or {},
                },
            ):
                PortalRuntime.state_store.put_backend_runtime(
                    "source_refresh_deferred",
                    {
                        "deferred_at": time.time(),
                        "reason": result.get("source_refresh_defer_reason") or "",
                        "runtime_pressure": result.get("runtime_pressure") or {},
                    },
            )
            return
        if result.get("refreshed"):
            self._clear_read_cache()
        for warning in result.get("warnings") or []:
            log_warning(str(warning))

    def _collect_backend_cleanup_payload(self) -> dict:
        cleanup = PortalRuntime.service.cleanup_action_jobs()
        queue_removed = PortalRuntime.state_store.cleanup_runtime_queue_items(
            retention_seconds=3 * 24 * 3600,
            max_delete=500,
        )
        outbox_removed = PortalRuntime.state_store.cleanup_outbox_events(
            done_retention_seconds=24 * 3600,
            failed_retention_seconds=7 * 24 * 3600,
            max_delete=20_000,
        )
        append_events_removed = PortalRuntime.state_store.cleanup_append_events(
            retention_seconds=3 * 24 * 3600,
            keep_latest=5000,
            max_delete=2000,
        )
        undo_removed = PortalRuntime.state_store.cleanup_notice_undo_actions(
            retain_days=7,
        )
        attachment_removed = (
            PortalRuntime.state_store.cleanup_notice_upload_attachments()
        )
        clipboard_removed = PortalRuntime.state_store.cleanup_clipboard_candidates()
        dialog_removed = PortalRuntime.state_store.cleanup_dialog_sessions()
        mop_temp_signature_removed = (
            PortalRuntime.state_store.cleanup_mop_temporary_signature_sessions()
        )
        try:
            mop_local_files = (
                PortalRuntime.service.cleanup_engineer_mop_local_files()
            )
        except Exception as exc:
            mop_local_files = {"failed": 1, "error": str(exc)}
            log_warning(f"本地 MOP 文件清理失败: {exc}")
        try:
            cleanup_audits = getattr(
                PortalRuntime.state_store,
                "cleanup_business_operation_audits",
                None,
            )
            business_audits_removed = (
                int(cleanup_audits() or 0) if callable(cleanup_audits) else 0
            )
        except Exception as exc:
            business_audits_removed = 0
            log_warning(f"业务操作审计清理失败: {exc}")
        try:
            cleanup_deletion_audits = getattr(
                PortalRuntime.state_store,
                "cleanup_uploaded_deletion_audits",
                None,
            )
            deletion_audits_removed = (
                int(cleanup_deletion_audits() or 0)
                if callable(cleanup_deletion_audits)
                else 0
            )
        except Exception as exc:
            deletion_audits_removed = 0
            log_warning(f"删除审计本地队列清理失败: {exc}")
        return {
            **cleanup,
            "runtime_queue_removed": queue_removed,
            "outbox_removed": outbox_removed,
            "append_events_removed": append_events_removed,
            "undo_removed": undo_removed,
            "attachment_removed": attachment_removed,
            "clipboard_removed": clipboard_removed,
            "dialog_removed": dialog_removed,
            "mop_temp_signature_removed": mop_temp_signature_removed,
            "mop_local_files": mop_local_files,
            "business_audits_removed": business_audits_removed,
            "deletion_audits_removed": deletion_audits_removed,
            "cleaned_at": time.time(),
        }

    def _run_scheduled_job_cleanup(self) -> None:
        try:
            payload = self._collect_backend_cleanup_payload()
            if not PortalRuntime.state_store.put_backend_runtime_async(
                "job_cleanup",
                payload,
            ):
                PortalRuntime.state_store.put_backend_runtime("job_cleanup", payload)
        except Exception as exc:
            log_warning(f"后台任务状态清理失败: {exc}")

    def _run_scheduled_event_robot_retry(self) -> None:
        try:
            result = PortalRuntime.retry_pending_event_robot_messages(limit=20)
            if int((result or {}).get("failed") or 0):
                log_warning(
                    "事件通告群消息仍有补发失败项，将继续重试: "
                    f"failed={result.get('failed')}"
                )
        except Exception as exc:
            log_warning(f"事件通告群消息补发失败: {exc}")

    def _run_scheduled_token_refresh(self) -> None:
        if _mock_external_enabled():
            return
        token = check_token_status()
        payload = {
            "checked_at": time.time(),
            "has_token": bool(token),
            "token_expire_time": int(getattr(config, "token_expire_time", 0) or 0),
        }
        if not PortalRuntime.state_store.put_backend_runtime_async(
            "token_status",
            payload,
        ):
            PortalRuntime.state_store.put_backend_runtime("token_status", payload)

    def _run_scheduled_repair_sync(self) -> None:
        if _mock_external_enabled():
            return
        try:
            PortalRuntime.service.process_due_repair_sync_tasks(limit=20)
        except Exception as exc:
            log_warning(f"检修汇总同步重试失败: {exc}")

    def _run_scheduled_repair_maintenance(self) -> None:
        if _mock_external_enabled():
            return
        try:
            PortalRuntime.service.start_repair_maintenance_async()
        except Exception as exc:
            log_warning(f"检修后台维护触发失败: {exc}")

    def _run_scheduled_water_consumption_refresh(self) -> None:
        if _mock_external_enabled():
            return
        try:
            PortalRuntime.service.start_water_consumption_refresh_async(force=False)
        except Exception as exc:
            log_warning(f"水耗快照后台刷新触发失败: {exc}")

    def _run_scheduled_cabinet_export(self) -> None:
        if _mock_external_enabled():
            return
        try:
            cabinet = getattr(self, "_cabinet_power", None)
            if cabinet is not None:
                cabinet.start_scheduled_export_if_due()
        except Exception as exc:
            log_warning(f"机柜五楼月度归档启动失败: {exc}")

    def _run_scheduled_critical_guard_weather(self) -> None:
        if _mock_external_enabled():
            return
        try:
            PortalRuntime.service.start_critical_guard_weather_job(
                trigger_type="scheduled",
                operator_name="天气预警自动任务",
            )
        except Exception as exc:
            log_warning(f"天气重保后台检查触发失败: {exc}")

    def _run_scheduled_deletion_audit_flush(self) -> None:
        if _mock_external_enabled():
            return
        try:
            result = PortalRuntime.service.flush_deletion_audit_logs(limit=50)
            if int((result or {}).get("failed") or 0):
                log_warning(
                    "删除审计日志仍有上传失败记录，已保留本地等待重试: "
                    f"failed={result.get('failed')}"
                )
        except Exception as exc:
            log_warning(f"删除审计日志重试失败: {exc}")

    def _run_scheduled_change_confirmations(self) -> None:
        if _mock_external_enabled():
            return
        try:
            result = PortalRuntime.process_change_confirmation_tasks()
            if int((result or {}).get("failed") or 0) or str(
                (result or {}).get("seed_error") or ""
            ).strip():
                log_warning(
                    "通告截图确认任务仍有失败项，将继续重试: "
                    f"failed={result.get('failed')}, "
                    f"seed_error={result.get('seed_error') or ''}"
                )
        except Exception as exc:
            log_warning(f"通告截图确认任务处理失败: {exc}")

    def _run_scheduled_polling_work_orders(self) -> None:
        if _mock_external_enabled():
            return
        try:
            result = PortalRuntime.process_polling_work_order_uploads()
            if int((result or {}).get("failed") or 0):
                log_warning(
                    "轮巡工单附件仍有上传失败项，将继续重试: "
                    f"failed={result.get('failed')}"
                )
        except Exception as exc:
            log_warning(f"轮巡工单附件重试失败: {exc}")

    def _run_scheduled_polling_delay_reminders(self) -> None:
        try:
            result = PortalRuntime.polling_work_orders().process_due_reminders(
                started_at=self._reminder_process_started_at,
                send_text=_send_text_to_open_ids_guarded,
            )
            if result["failed"]:
                log_warning(f"SOP 延时提醒发送失败: {result['failed']} 位收件人")
        except Exception as exc:
            log_warning(f"SOP 延时提醒处理失败: {exc}")

    def _bootstrap_pending_local_sops(self) -> None:
        try:
            PortalRuntime.polling_work_orders().bootstrap_pending_local_sops()
        except Exception as exc:
            log_warning(f"本地 SOP 后台补传启动失败: {exc}")

    def _run_scheduled_daily_work_report(self) -> None:
        if _mock_external_enabled():
            return
        try:
            result = PortalRuntime.service.process_daily_work_reports()
            if int((result or {}).get("failed") or 0):
                log_warning(
                    "每日工作汇总仍有发送失败项，将在截止时间前继续重试: "
                    f"failed={result.get('failed')}, pending={result.get('pending')}"
                )
        except Exception as exc:
            log_warning(f"每日工作汇总发送失败: {exc}")

    def _run_scheduled_daily_inspection_reminders(self) -> None:
        if _mock_external_enabled() or self._stopping_event.is_set():
            return
        from lan_bitable_template_portal.daily_inspection_reminders import current_roster_recipient, process_reminders, inspection_copy_person
        from lan_bitable_template_portal.daily_inspection_reconcile import reconcile_inspection_delivery
        from lan_bitable_template_portal.personnel_source import daily_roster
        try:
            service = PortalRuntime.service
            process_reminders(
                PortalRuntime.state_store,
                lambda day: daily_roster(service, day),
                service._signature_public_base_url,
                _send_text_to_open_ids_guarded,
                send_card=_send_card_to_open_ids_guarded,
                copy_recipient=lambda app_id: inspection_copy_person(lambda: self._account_directory().directory(), app_id),
                stopping=self._stopping_event.is_set,
                resolve_recipient=lambda record_id, open_id, app_id, person: current_roster_recipient(
                    PortalRuntime, lambda: self._account_directory().directory(), record_id, open_id, app_id, person),
                reconcile_delivery=lambda open_id, message_uuid, target, route: reconcile_inspection_delivery(
                    PortalRuntime.state_store, open_id, message_uuid, target, route),
            )
        except Exception:
            log_warning("日常巡检提醒暂未完成，将在重试时段内继续尝试。")

    def _run_scheduled_repair_progress_notifications(self) -> None:
        if _mock_external_enabled() or self._stopping_event.is_set():
            return
        from lan_bitable_template_portal.repair_progress_notifications import run
        try:
            result = run(PortalRuntime.state_store, PortalRuntime.service)
            if result['errors']:
                log_warning('维修进度跟进提醒存在待重试任务：'
                            f'清单完整={result["complete"]}，检查={result["scanned"]}，'
                            f'链接就绪={result["base_url_ready"]}，'
                            f'首报={result["noticed"]}，汇总={result["reminded"]}，'
                            f'异常={len(result["errors"])}')
        except Exception:
            log_warning('维修进度跟进提醒暂未完成，将在下次检查时重试。')

    def _run_scheduled_cold_source_monitor(self) -> None:
        if _mock_external_enabled() or self._stopping_event.is_set():
            return
        from lan_bitable_template_portal.cold_source_monitor import process
        from lan_bitable_template_portal.risk_inspection_cloud import RiskCloud
        cloud = getattr(self, '_cold_source_cloud', None)
        if cloud is None:
            cloud = self._cold_source_cloud = RiskCloud(None, PortalRuntime.state_store.db_path.parent / 'feishu_assistant.json', None, None)
        try:
            process(PortalRuntime.state_store, cloud, PortalRuntime.auth_manager,
                    _send_card_to_open_ids_guarded, stopping=self._stopping_event.is_set)
        except Exception:
            log_warning('冷源运行提醒暂未完成，将在下次检查时重试。')

    def _run_scheduled_plan_deadlines(self) -> None:
        if _mock_external_enabled() or self._stopping_event.is_set():
            return
        from lan_bitable_template_portal.planned_notice_deadlines import PlannedNoticeDeadlines
        from lan_bitable_template_portal.server import _send_text_to_open_ids_guarded
        reminders = getattr(self, '_plan_deadlines', None)
        if reminders is None:
            reminders = self._plan_deadlines = PlannedNoticeDeadlines(
                PortalRuntime.service, PortalRuntime.state_store, PortalRuntime.auth_manager,
                _send_text_to_open_ids_guarded)
        reminders.tick()

    def _run_scheduled_group_digest(self) -> None:
        if _mock_external_enabled() or self._stopping_event.is_set():
            return
        learning = getattr(PortalRuntime, 'learning_service', None)
        if not getattr(learning, '_group_digest_enabled', False):
            return
        digest = getattr(self, '_group_digest', None)
        if digest is None or digest.service is not learning:
            from lan_bitable_template_portal.learning_group_digest import GroupDigest
            digest = self._group_digest = GroupDigest(PortalRuntime, learning, zhihang=self._zhihang_data.digests,
                                                      inbox=self._dingtalk_inbox)
        digest.tick(dt.datetime.now(dt.timezone(dt.timedelta(hours=8))))

    def _run_scheduled_daily_report_recipient_refresh(self) -> None:
        if _mock_external_enabled():
            return
        try:
            PortalRuntime.service.get_permission_directory_people(
                force_refresh=True
            )
        except Exception as exc:
            log_warning(f"每日汇总主管目录预热失败，将使用兜底名单: {exc}")

    def _run_scheduled_polling_relay(self) -> bool:
        if _mock_external_enabled():
            return False
        relay_error = None
        relay_enabled = PortalRuntime.polling_work_order_public_relay_should_run()
        if relay_enabled:
            try:
                relay = PortalRuntime.polling_work_order_relay()
                relay.run_once()
            except Exception as exc:
                # Public outages must not starve pending LAN/fallback role links.
                relay_error = exc
        manager = PortalRuntime.polling_work_orders()
        pending_groups = [group for group in manager.open_groups()
                          if PollingWorkOrderService.pending_confirmation_roles(group)]
        for group in pending_groups:
            projected = manager.group_with_links(
                group, PortalRuntime._polling_work_order_public_base_url()
            )
            if str(projected.get("operator_link") or "") and str(
                projected.get("reviewer_link") or ""
            ):
                try:
                    PortalRuntime._send_polling_work_order_links(projected)
                except Exception as exc:
                    log_warning(f"工单角色链接待重试：group_id={projected.get('target_record_id')}, error={exc}")
        if relay_error is not None:
            raise relay_error  # preserve the worker's existing offline backoff
        return bool(relay_enabled or pending_groups)

    def _start_polling_relay_worker(self) -> None:
        if self._polling_relay_thread and self._polling_relay_thread.is_alive():
            return
        stop_event = threading.Event()
        self._polling_relay_stop = stop_event

        def run() -> None:
            lower_current_thread_priority()
            delay = 2.0
            while not stop_event.is_set():
                try:
                    active = self._run_scheduled_polling_relay()
                    delay = 2.0 if active else 10.0
                except Exception as exc:
                    log_warning(f"轮巡公网工单同步失败，将自动重试: {exc}")
                    delay = min(30.0, delay * 2.0)
                stop_event.wait(delay)

        self._polling_relay_thread = threading.Thread(
            target=run,
            name="ClipFlowPollingRelay",
            daemon=True,
        )
        self._polling_relay_thread.start()

    def _stop_polling_relay_worker(self) -> None:
        self._polling_relay_stop.set()
        thread = self._polling_relay_thread
        if thread and thread.is_alive():
            thread.join(timeout=45.0)
        if not thread or not thread.is_alive():
            self._polling_relay_thread = None
        else:
            log_warning("轮巡公网工单同步线程仍在收尾，已阻止重复启动。")

    def _run_scheduled_drill_recovery(self) -> None:
        self._resume_pending_drills()

    def _run_scheduled_sqlite_maintenance(self) -> None:
        try:
            pressure = PortalRuntime.runtime_pressure()
            if pressure.get("busy"):
                payload = {
                    "skipped_at": time.time(),
                    "reason": "runtime_busy",
                    "runtime_pressure": pressure,
                }
                if not PortalRuntime.state_store.put_backend_runtime_async(
                    "sqlite_maintenance",
                    payload,
                ):
                    PortalRuntime.state_store.put_backend_runtime(
                        "sqlite_maintenance",
                        payload,
                    )
                return
            stats = PortalRuntime.state_store.get_database_stats()
            integrity = PortalRuntime.state_store.quick_check_database()
            if not integrity.get("ok"):
                log_warning(
                    f"SQLite 完整性检查失败: {integrity.get('result') or 'unknown'}"
                )
                backup = {
                    "created": False,
                    "reason": "integrity_check_failed",
                    "backup_path": "",
                    "removed": 0,
                }
                cleanup = {}
            else:
                backup = PortalRuntime.state_store.backup_database(keep_count=7)
                now = time.time()
                cleanup = {
                    "expired_notice_locks": (
                        PortalRuntime.state_store.cleanup_event_notice_operation_locks()
                    ),
                    "notice_remote_operations": (
                        PortalRuntime.state_store.cleanup_notice_remote_operations(
                            completed_before=now - 90 * 24 * 60 * 60,
                            failed_before=now - 30 * 24 * 60 * 60,
                        )
                    ),
                }
            wal_threshold = int(
                _env_float(
                    "CLIPFLOW_SQLITE_WAL_CHECKPOINT_BYTES",
                    32 * 1024 * 1024,
                    minimum=1024 * 1024,
                    maximum=1024 * 1024 * 1024,
                )
            )
            freelist_threshold = int(
                _env_float(
                    "CLIPFLOW_SQLITE_CHECKPOINT_FREELIST_PAGES",
                    2048,
                    minimum=64,
                    maximum=100000,
                )
            )
            wal_bytes = int(stats.get("wal_bytes") or 0)
            freelist_count = int(stats.get("freelist_count") or 0)
            if wal_bytes < wal_threshold and freelist_count < freelist_threshold:
                payload = {
                    "checked_at": time.time(),
                    "checkpointed": False,
                    "wal_bytes": wal_bytes,
                    "freelist_count": freelist_count,
                    "integrity": integrity,
                    "backup": backup,
                    "cleanup": cleanup,
                }
                if not PortalRuntime.state_store.put_backend_runtime_async(
                    "sqlite_maintenance",
                    payload,
                ):
                    PortalRuntime.state_store.put_backend_runtime(
                        "sqlite_maintenance",
                        payload,
                    )
                return
            result = PortalRuntime.state_store.checkpoint_database(truncate=True)
            payload = {
                "checked_at": time.time(),
                "checkpointed": True,
                "wal_bytes": wal_bytes,
                "freelist_count": freelist_count,
                "result": result,
                "integrity": integrity,
                "backup": backup,
                "cleanup": cleanup,
            }
            if not PortalRuntime.state_store.put_backend_runtime_async(
                "sqlite_maintenance",
                payload,
            ):
                PortalRuntime.state_store.put_backend_runtime(
                    "sqlite_maintenance",
                    payload,
                )
        except Exception as exc:
            log_warning(f"SQLite 后台维护失败: {exc}")

    def _run_notice_undo_job(self, job_id: str) -> None:
        job_id = str(job_id or "").strip()
        if not job_id:
            return
        job = PortalRuntime.service.get_job(job_id) or {}
        request = job.get("request") if isinstance(job.get("request"), dict) else {}
        undo_id = str(request.get("undo_id") or "").strip()
        requested_by = str(request.get("_auth_open_id") or "").strip()
        try:
            PortalRuntime.service.mark_job(
                job_id,
                phase="undoing_remote",
                upload_message="正在回退多维记录",
            )
            result = PortalRuntime.execute_notice_undo(
                undo_id,
                job_id=job_id,
                requested_by=requested_by,
            )
            PortalRuntime.clear_payload_cache()
            self._clear_read_cache()
            PortalRuntime.service.mark_job(
                job_id,
                phase="success",
                record_id=str((result or {}).get("record_id") or ""),
                upload_message=str((result or {}).get("message") or "回退成功"),
                error="",
                error_retryable=False,
            )
        except Exception as exc:
            if undo_id:
                current_undo = PortalRuntime.state_store.get_notice_undo_action(
                    undo_id
                )
                if str((current_undo or {}).get("status") or "") == "available":
                    PortalRuntime.state_store.mark_notice_undo_action(
                        undo_id,
                        "available",
                        error=str(exc),
                    )
            PortalRuntime.service.mark_job(
                job_id,
                phase="failed",
                error=str(exc),
                upload_message=str(exc),
            )

    def _run_deferred_startup_maintenance(self) -> None:
        if self._shutdown_event.wait(8.0):
            return
        try:
            PortalRuntime.restore_live_portal_active_items()
        except Exception as exc:
            log_warning(f"启动未结束通告恢复失败: {exc}")
        if not _mock_external_enabled():
            try:
                PortalRuntime.service.start_repair_maintenance_async()
            except Exception as exc:
                log_warning(f"启动检修后台维护失败: {exc}")
            from lan_bitable_template_portal.signature_usage_cards import resume_deliveries
            resume_deliveries(PortalRuntime.service)
    def _run_notice_panel(self) -> None:
        if _mock_external_enabled() or self._stopping_event.is_set():
            return
        panel = getattr(self, "_notice_panel", None)
        if panel is None:
            factory = getattr(self, "_get_notice_panel", None)
            panel = factory() if factory else None
        if panel is not None:
            panel.tick()

    def _sync_usage_metrics(self) -> None:
        if self._stopping_event.is_set() or not external_real_write_guard().get("real_write_allowed"):
            return
        from lan_bitable_template_portal.usage_metrics import sync_usage
        sync_usage(PortalRuntime.state_store.db_path.parent, stopping=self._stopping_event.is_set)

    def _start_scheduler(self) -> None:
        if self._scheduler is not None:
            return
        try:
            from apscheduler.schedulers.background import BackgroundScheduler
            from apscheduler.executors.pool import ThreadPoolExecutor as SchedulerThreadPool
        except Exception:
            log_warning("APScheduler 不可用，后端定时任务降级为旧线程。")
            return
        scheduler = BackgroundScheduler(
            timezone="Asia/Shanghai",
            daemon=True,
            executors={
                "maintenance": SchedulerThreadPool(max_workers=1, pool_kwargs={
                    "initializer": lower_current_thread_priority, "thread_name_prefix": "ClipFlowMaintenance"}),
                "qt_event_messages": SchedulerThreadPool(max_workers=2, pool_kwargs={
                    "thread_name_prefix": "ClipFlowEventMessages"}),
            },
        )
        scheduler.add_job(self._sync_usage_metrics, "interval", seconds=60, id="usage_metrics",
                          max_instances=1, coalesce=True, replace_existing=True)
        scheduler.add_job(self._run_notice_panel, "interval", seconds=10,
                          id="notice_panel", max_instances=1, coalesce=True)
        scheduler.add_job(self._run_scheduled_plan_deadlines, "cron", hour="9-23", minute="*", second=0,
                          id="planned_notice_deadlines", max_instances=1, coalesce=True,
                          misfire_grace_time=60, next_run_time=dt.datetime.now(dt.timezone(dt.timedelta(hours=8))))
        scheduler.add_job(self._run_scheduled_group_digest, "cron", hour="9-23", minute="*", second=10,
                          id="group_digest", max_instances=1, coalesce=True, misfire_grace_time=60)
        scheduler.add_job(
            self._write_runtime_heartbeat,
            "interval",
            seconds=30,
            id="backend_heartbeat",
            replace_existing=True,
            max_instances=1,
        )
        scheduler.add_job(
            self._run_scheduled_job_cleanup,
            "interval",
            hours=1,
            id="job_cleanup",
            executor="maintenance",
            misfire_grace_time=3600,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_event_robot_retry,
            "interval",
            seconds=30,
            id="event_robot_retry",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(PortalRuntime.process_source_end_sync, "interval", seconds=30,
                          id="notice_source_finalize", replace_existing=True, max_instances=1, coalesce=True)
        scheduler.add_job(PortalRuntime.process_manual_finished_bindings, "interval", seconds=30,
                          id="notice_manual_binding_wait", replace_existing=True, max_instances=1, coalesce=True)
        scheduler.add_job(PortalRuntime.process_notice_robot_messages, "interval", seconds=5,
                          id="notice_robot", replace_existing=True, max_instances=1, coalesce=True)
        from lan_bitable_template_portal.qt_event_delivery import QtEventDelivery
        qt_event_delivery = QtEventDelivery(PortalRuntime)
        scheduler.add_job(qt_event_delivery.process_messages, "interval", seconds=2,
                          executor="qt_event_messages", id="qt_event_group_messages", replace_existing=True,
                          max_instances=2, coalesce=True)
        scheduler.add_job(qt_event_delivery.process_archives, "interval", seconds=5,
                          id="qt_event_archives", replace_existing=True, max_instances=1, coalesce=True)
        scheduler.add_job(
            self._run_scheduled_sqlite_maintenance,
            "interval",
            minutes=30,
            id="sqlite_maintenance",
            executor="maintenance",
            misfire_grace_time=3600,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_token_refresh,
            "interval",
            minutes=10,
            id="feishu_token_refresh",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_repair_sync,
            "interval",
            minutes=1,
            id="repair_summary_sync",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_repair_maintenance,
            "interval",
            hours=6,
            id="repair_maintenance",
            executor="maintenance",
            misfire_grace_time=3600,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_repair_progress_notifications,
            "interval",
            minutes=1,
            id="repair_progress_notifications",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        if not _mock_external_enabled():
            scheduler.add_job(
                self._zhihang_data.tick, "interval", minutes=1,
                id="zhihang_data_refresh", replace_existing=True, max_instances=1, coalesce=True,
            )
            scheduler.add_job(
                self._zhihang_data.change_deadlines.tick, "interval", minutes=1,
                id="zhihang_change_deadlines", replace_existing=True, max_instances=1, coalesce=True,
            )
            scheduler.add_job(
                self._zhihang_data.h_duty_drills.tick, "interval", minutes=1,
                id="zhihang_h_duty_drill_refresh", replace_existing=True, max_instances=1, coalesce=True,
            )
        scheduler.add_job(
            self._run_scheduled_water_consumption_refresh,
            "interval",
            minutes=30,
            id="water_consumption_refresh",
            executor="maintenance",
            misfire_grace_time=3600,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_cabinet_export,
            "interval",
            minutes=1,
            id="cabinet_monthly_export",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_critical_guard_weather,
            "interval",
            minutes=10,
            id="critical_guard_weather",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_deletion_audit_flush,
            "interval",
            minutes=2,
            id="deletion_audit_flush",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_change_confirmations,
            "interval",
            minutes=1,
            id="change_confirmations",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_polling_work_orders,
            "interval",
            minutes=1,
            id="polling_work_orders",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_polling_delay_reminders,
            "interval",
            seconds=10,
            id="polling_delay_reminders",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._bootstrap_pending_local_sops,
            "date",
            run_date=dt.datetime.now() + dt.timedelta(seconds=20),
            id="polling_sop_bootstrap",
            replace_existing=True,
        )
        scheduler.add_job(
            self._run_scheduled_daily_work_report,
            "interval",
            minutes=1,
            id="daily_work_report",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_daily_inspection_reminders,
            "cron",
            hour="*",
            minute="*",
            second=0,
            id="daily_inspection_reminders",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            misfire_grace_time=60,
            next_run_time=dt.datetime.now(dt.timezone.utc),
        )
        scheduler.add_job(
            self._run_scheduled_cold_source_monitor,
            'interval', minutes=1, id='cold_source_monitor', replace_existing=True,
            max_instances=1, coalesce=True, next_run_time=dt.datetime.now(dt.timezone.utc),
        )
        scheduler.add_job(
            self._run_scheduled_daily_report_recipient_refresh,
            "cron",
            hour=17,
            minute=40,
            id="daily_report_recipient_refresh",
            executor="maintenance",
            misfire_grace_time=3600,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_drill_recovery,
            "interval",
            minutes=1,
            id="drill_recovery",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            self._run_scheduled_job_cleanup,
            "date",
            run_date=dt.datetime.now() + dt.timedelta(seconds=30),
            id="job_cleanup_startup",
            executor="maintenance",
            misfire_grace_time=3600,
            replace_existing=True,
            max_instances=1,
        )
        scheduler.add_job(
            self._run_scheduled_drill_recovery,
            "date",
            run_date=dt.datetime.now() + dt.timedelta(seconds=12),
            id="drill_recovery_startup",
            replace_existing=True,
            max_instances=1,
        )
        scheduler.start()
        self._scheduler = scheduler
        self._write_runtime_heartbeat()

    def _stop_scheduler(self) -> None:
        reminders = getattr(self, '_plan_deadlines', None)
        if reminders is not None:
            reminders.closed = True
        scheduler = self._scheduler
        self._scheduler = None
        if scheduler:
            with suppress(Exception):
                scheduler.shutdown(wait=False)

    async def _job_stream(self, request: Request) -> AsyncIterator[bytes]:
        job_id = str(request.query_params.get("job_id") or "").strip()
        session = await asyncio.to_thread(self._current_session, request)
        if session is None:
            payload = json.dumps(
                {"ok": False, "error": "请先使用飞书扫码登录。", "auth_required": True},
                ensure_ascii=False,
            )
            yield f"event: error\ndata: {payload}\n\n".encode("utf-8")
            return
        if not job_id and not await asyncio.to_thread(PortalRuntime.auth_manager.is_admin, session):
            payload = json.dumps(
                {"ok": False, "error": "只有管理员可以查看任务队列状态。"},
                ensure_ascii=False,
            )
            yield f"event: error\ndata: {payload}\n\n".encode("utf-8")
            return
        last_payload = ""
        interval_s = _env_float(
            "CLIPFLOW_JOB_SSE_INTERVAL_SECONDS",
            0.75 if job_id else 2.0,
            minimum=0.5,
            maximum=10.0,
        )
        def read_job() -> dict | None:
            # Both job lookup and permission checks can access local storage.
            from lan_bitable_template_portal.event_priority import public_job
            job = PortalRuntime.service.get_job(job_id)
            if not job:
                return {"job_id": job_id, "phase": "failed", "error": "任务状态已丢失，请核对多维后重试。"}
            if not self._job_visible_to_session(job, session):
                return None
            job = {**job, "job_id": str(job.get("job_id") or job_id)}
            return public_job(job, PortalRuntime.auth_manager, session)

        sse_key, sse_id = self._register_sse(request, "jobs", job_id)
        try:
            while self._sse_active(sse_key, sse_id) and not await request.is_disconnected():
                payload: dict
                if job_id:
                    job = await asyncio.to_thread(read_job)
                    if not self._sse_active(sse_key, sse_id):
                        break
                    if job is None:
                        payload = {
                            "job_id": job_id,
                            "job": {"job_id": job_id, "phase": "failed", "error": "无权查看该任务。"},
                        }
                        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True)
                        yield f"event: job\ndata: {raw}\n\n".encode("utf-8")
                        return
                    payload = {"job_id": job_id, "job": job}
                    terminal = job.get("phase") in {"success", "failed"}
                else:
                    payload = {"stats": await asyncio.to_thread(_queue_stats), "time": time.time()}
                    terminal = False
                raw = json.dumps(payload, ensure_ascii=False, sort_keys=True)
                if raw != last_payload:
                    event_id = hashlib.sha1(raw.encode("utf-8")).hexdigest()
                    yield f"id: {event_id}\nevent: job\ndata: {raw}\n\n".encode("utf-8")
                    last_payload = raw
                if job_id and terminal:
                    return
                await asyncio.sleep(interval_s)
        finally:
            self._unregister_sse(sse_key, sse_id)

    async def _repair_management_stream(
        self,
        request: Request,
    ) -> AsyncIterator[bytes]:
        session = await asyncio.to_thread(self._current_session, request)
        if session is None:
            payload = json.dumps(
                {
                    "ok": False,
                    "error": "登录已失效，请重新登录。",
                    "auth_required": True,
                },
                ensure_ascii=False,
            )
            yield f"event: error\ndata: {payload}\n\n".encode("utf-8")
            return
        try:
            scope = await asyncio.to_thread(
                self._authorized_scope_or_error,
                session, request.query_params.get("scope") or "ALL"
            )
        except Exception as exc:
            payload = json.dumps(
                {"ok": False, "error": str(exc), "auth_required": False},
                ensure_ascii=False,
            )
            yield f"event: error\ndata: {payload}\n\n".encode("utf-8")
            return
        raw_cursor = str(
            request.headers.get("last-event-id")
            or request.query_params.get("cursor")
            or ""
        ).strip()
        try:
            cursor = max(0, int(raw_cursor))
        except (TypeError, ValueError):
            cursor = 0
        latest_cursor = await asyncio.to_thread(
            PortalRuntime.state_store.latest_repair_management_change_id
        )
        if cursor > latest_cursor:
            yield f"id: {latest_cursor}\nevent: repair_reset\ndata: {latest_cursor}\n\n".encode("utf-8")
        if cursor <= 0 or cursor > latest_cursor:
            cursor = latest_cursor
        heartbeat_seconds = _env_float(
            "CLIPFLOW_REPAIR_SSE_HEARTBEAT_SECONDS",
            10.0,
            minimum=3.0,
            maximum=60.0,
        )
        idle_seconds = _env_float(
            "CLIPFLOW_REPAIR_SSE_IDLE_SECONDS",
            1.0,
            minimum=0.25,
            maximum=5.0,
        )
        last_health_at = 0.0
        sse_key, sse_id = self._register_sse(
            request, "repair_management", scope
        )
        try:
            while (
                self._sse_active(sse_key, sse_id)
                and not await request.is_disconnected()
            ):
                changes = await asyncio.to_thread(
                    PortalRuntime.service.list_repair_management_changes,
                    scope=scope,
                    after_id=cursor,
                    limit=100,
                )
                if changes:
                    cursor = max(
                        cursor,
                        max(int(item.get("id") or 0) for item in changes),
                    )
                    raw = json.dumps(
                        {"cursor": cursor, "changes": changes},
                        ensure_ascii=False,
                        sort_keys=True,
                    )
                    yield (
                        f"id: {cursor}\nevent: repair_change\ndata: {raw}\n\n"
                    ).encode("utf-8")
                now = time.monotonic()
                if now - last_health_at >= heartbeat_seconds:
                    last_health_at = now
                    health = await asyncio.to_thread(
                        PortalRuntime.service.get_repair_management_health,
                        scope=scope,
                        include_integrity=True,
                    )
                    health["can_repair"] = await asyncio.to_thread(
                        PortalRuntime.auth_manager.is_admin,
                        session
                    )
                    raw = json.dumps(
                        health,
                        ensure_ascii=False,
                        sort_keys=True,
                    )
                    yield f"event: health\ndata: {raw}\n\n".encode("utf-8")
                await asyncio.sleep(idle_seconds)
        finally:
            self._unregister_sse(sse_key, sse_id)

    async def _heartbeat_stream(
        self, request: Request, *, event_name: str
    ) -> AsyncIterator[bytes]:
        while not self._stopping_event.is_set() and not await request.is_disconnected():
            payload = json.dumps(
                {"time": time.time(), "stats": await asyncio.to_thread(_queue_stats)},
                ensure_ascii=False,
                sort_keys=True,
            )
            yield f"event: {event_name}\ndata: {payload}\n\n".encode("utf-8")
            await asyncio.sleep(5.0)

    async def _qt_event_stream(self, request: Request) -> AsyncIterator[bytes]:
        last_heartbeat = 0.0
        heartbeat_seconds = _env_float(
            "CLIPFLOW_QT_EVENT_SSE_HEARTBEAT_SECONDS",
            10.0,
            minimum=3.0,
            maximum=60.0,
        )
        idle_sleep_seconds = _env_float(
            "CLIPFLOW_QT_EVENT_SSE_IDLE_SECONDS",
            1.0,
            minimum=0.2,
            maximum=5.0,
        )
        sse_key, sse_id = self._register_sse(request, "qt_events")
        try:
            while self._sse_active(sse_key, sse_id) and not await request.is_disconnected():
                items = await asyncio.to_thread(
                    PortalRuntime.state_store.lease_outbox_events,
                    "qt_action",
                    limit=1,
                    lease_seconds=30,
                )
                if items:
                    for item in items:
                        raw = json.dumps(item, ensure_ascii=False, sort_keys=True)
                        event_id = int(item.get("id") or 0)
                        yield (
                            f"id: {event_id}\nevent: qt_event\ndata: {raw}\n\n"
                        ).encode("utf-8")
                    await asyncio.sleep(0.05)
                    continue
                now = time.monotonic()
                if now - last_heartbeat >= heartbeat_seconds:
                    last_heartbeat = now
                    payload = json.dumps(
                        {"time": time.time(), "stats": await asyncio.to_thread(_queue_stats)},
                        ensure_ascii=False,
                        sort_keys=True,
                    )
                    yield f"event: heartbeat\ndata: {payload}\n\n".encode("utf-8")
                await asyncio.sleep(idle_sleep_seconds)
        finally:
            self._unregister_sse(sse_key, sse_id)

    async def _qt_active_items_stream(self, request: Request) -> AsyncIterator[bytes]:
        session = await asyncio.to_thread(self._current_session, request)
        if session is None:
            payload = json.dumps(
                {"ok": False, "error": "请先使用飞书扫码登录。", "auth_required": True},
                ensure_ascii=False,
            )
            yield f"event: error\ndata: {payload}\n\n".encode("utf-8")
            return
        try:
            scope = await asyncio.to_thread(
                self._authorized_scope_or_error,
                session, request.query_params.get("scope") or "ALL"
            )
        except Exception as exc:
            payload = json.dumps(
                {"ok": False, "error": str(exc), "auth_required": False},
                ensure_ascii=False,
            )
            yield f"event: error\ndata: {payload}\n\n".encode("utf-8")
            return
        month_key = str(request.query_params.get("month") or "").strip()
        last_payload = ""
        active_interval = _env_float(
            "CLIPFLOW_QT_ACTIVE_SSE_ACTIVE_SECONDS",
            3.0,
            minimum=0.2,
            maximum=30.0,
        )
        idle_interval = _env_float(
            "CLIPFLOW_QT_ACTIVE_SSE_IDLE_SECONDS",
            10.0,
            minimum=3.0,
            maximum=60.0,
        )
        stream_scope = f"{scope}:{month_key}" if month_key else scope
        sse_key, sse_id = self._register_sse(
            request,
            "qt_active_items",
            stream_scope,
        )
        wake_event = self._register_qt_active_stream_waker(sse_id)
        last_version_signature = ""

        async def _wait_for_change(delay_seconds: float) -> None:
            try:
                await asyncio.wait_for(
                    wake_event.wait(),
                    timeout=max(0.2, float(delay_seconds or 0.2)),
                )
            except asyncio.TimeoutError:
                pass
            finally:
                wake_event.clear()

        def _read_snapshot() -> tuple[str, str]:
            # One worker-local connection per poll, never held while waiting on a client.
            with PortalRuntime.state_store.keep_wal_open():
                return _snapshot_on_connection()

        def _snapshot_on_connection() -> tuple[str, str]:
            ongoing_meta = PortalRuntime.state_store.get_ongoing_snapshot_meta()
            source_active = PortalRuntime.state_store.active_source_snapshot_meta()
            qt_active_meta = PortalRuntime.state_store.qt_active_items_meta()
            source_signature = ":".join(
                [
                    str(source_active.get("snapshot_id") or ""),
                    str(source_active.get("updated_at") or ""),
                ]
            )
            version_signature = hashlib.sha1(
                "|".join(
                    [
                        str(scope),
                        month_key,
                        str(ongoing_meta.get("snapshot_id") or ""),
                        str(ongoing_meta.get("updated_at") or ""),
                        str(ongoing_meta.get("count") or 0),
                        str(ongoing_meta.get("hash") or ""),
                        source_signature,
                        str(qt_active_meta.get("active") or 0),
                        str(qt_active_meta.get("deleted") or 0),
                        str(qt_active_meta.get("updated_at") or 0),
                    ]
                ).encode("utf-8")
            ).hexdigest()
            if last_payload and version_signature == last_version_signature:
                return version_signature, last_payload
            snapshot = PortalRuntime.state_store.get_ongoing_snapshot()
            scoped_signature, scoped_count = self._scoped_ongoing_signature(
                scope, list(snapshot.get("items") or [])
            )
            # Sign exactly the rows whose identities will be sent to Qt. A read
            # failure must not be interpreted as a successful empty list.
            active_rows = PortalRuntime.state_store.list_visible_qt_active_items(month_key=month_key)
            qt_scoped_signature, qt_scoped_count = self._scoped_qt_active_signature(scope, active_rows=active_rows)
            active_identities = self._scoped_qt_active_identities(scope, active_rows=active_rows)
            qt_active_items = dict(PortalRuntime.state_store.qt_active_items_stats())
            qt_active_items.pop("checked_at", None)
            display_signature = hashlib.sha1(
                f"{scoped_signature}|{qt_scoped_signature}|{source_signature}".encode("utf-8")
            ).hexdigest()
            payload = json.dumps(
                {
                    "scope": scope,
                    "snapshot_id": snapshot.get("snapshot_id", ""),
                    "count": snapshot.get("count", 0),
                    "scope_count": scoped_count,
                    "qt_scope_count": qt_scoped_count,
                    "scope_signature": scoped_signature,
                    "qt_scope_signature": qt_scoped_signature,
                    "active_identities": active_identities,
                    "display_signature": display_signature,
                    "source_snapshot_id": source_active.get("snapshot_id", ""),
                    "source_snapshot_updated_at": source_active.get("updated_at", 0),
                    "updated_at": snapshot.get("updated_at", 0),
                    "qt_active_items": qt_active_items,
                },
                ensure_ascii=False,
                sort_keys=True,
            )
            return version_signature, payload

        try:
            while self._sse_active(sse_key, sse_id) and not await request.is_disconnected():
                # SQLite locks and list hashing must not stall page/health requests.
                version_signature, payload = await asyncio.to_thread(_read_snapshot)
                if not self._sse_active(sse_key, sse_id):
                    break
                if payload != last_payload:
                    event_id = hashlib.sha1(payload.encode("utf-8")).hexdigest()
                    yield (
                        f"id: {event_id}\nevent: qt_active_items\ndata: {payload}\n\n"
                    ).encode("utf-8")
                    last_payload = payload
                    last_version_signature = version_signature
                    await _wait_for_change(active_interval)
                else:
                    last_version_signature = version_signature
                    await _wait_for_change(idle_interval)
        finally:
            self._unregister_qt_active_stream_waker(sse_id)
            self._unregister_sse(sse_key, sse_id)

    async def _proxy_request(self, path: str, request: Request) -> Response:
        return Response(
            json.dumps({"ok": False, "error": "Not Found"}, ensure_ascii=False),
            status_code=404,
            media_type="application/json",
        )

    def start(self) -> str:
        if self._server and self._thread and self._thread.is_alive():
            return self.get_url()
        startup_started_at = time.perf_counter()
        try:
            import uvicorn
        except Exception as exc:
            raise RuntimeError(f"Uvicorn 不可用: {exc}") from exc

        stage_started_at = time.perf_counter()
        from lan_bitable_template_portal.feishu_identity_migration import (
            identity_migration_pending, migrate_identity_databases,
        )
        identity_root = Path(PortalRuntime.state_store.db_path).parent
        with PortalRuntime.action_queue_lock, PortalRuntime.message_queue_lock:
            if (PortalRuntime.action_running_job_ids or PortalRuntime.message_running_job_ids
                    or PortalRuntime.message_scope_inflight) and identity_migration_pending(identity_root):
                raise RuntimeError("后台任务尚未结束，未迁移账号；请等待任务结束后重启程序。")
            identity_report = migrate_identity_databases(identity_root) or {}
        identity_plan = identity_report.get('plan_hash')
        self._identity_migration_requires_reload = bool(identity_report.get('changed_rows')) or (
            identity_plan != getattr(PortalRuntime.service, '_identity_migration_plan_hash', None)
        )
        self._initialize_portal_handler_state()
        PortalRuntime.service._identity_migration_plan_hash = identity_plan
        self._identity_migration_requires_reload = False
        init_ms = (time.perf_counter() - stage_started_at) * 1000.0
        stage_started_at = time.perf_counter()
        PortalRuntime.ensure_message_workers()
        PortalRuntime.ensure_action_worker()
        PortalRuntime.ensure_upload_wait_worker()
        PortalRuntime.ensure_source_refresh_worker()
        PortalRuntime.ensure_event_repair_worker()
        for job_id in PortalRuntime.service.recoverable_action_job_ids():
            PortalRuntime.enqueue_initial_message_or_upload_job(job_id)
        workers_ms = (time.perf_counter() - stage_started_at) * 1000.0

        bound_port = find_available_port(self.host, self.preferred_port)
        if int(bound_port) != int(self.preferred_port):
            raise RuntimeError(
                f"固定端口 {self.preferred_port} 已被占用，"
                "不会自动切换到其他端口。请关闭旧实例后重试。"
            )
        self.bound_port = bound_port
        stage_started_at = time.perf_counter()
        self._app = self._build_app()
        app_ms = (time.perf_counter() - stage_started_at) * 1000.0
        from public_access import attach as attach_public_access
        asgi_app, self._public_access = attach_public_access(self._app, self)
        config = uvicorn.Config(
            asgi_app,
            host=self.host,
            port=bound_port,
            log_level="warning",
            access_log=False,
            log_config=None,
        )
        self._server = uvicorn.Server(config)

        def _run() -> None:
            try:
                self._server.run()
            except Exception as exc:
                log_error(f"FastAPI门户服务异常: {exc}")

        self._thread = threading.Thread(
            target=_run,
            name="ClipFlowFastAPIBackend",
            daemon=True,
        )
        self._thread.start()
        listen_started_at = time.perf_counter()
        if not _wait_until_listening(self.host, bound_port):
            log_warning(f"FastAPI门户端口监听确认超时: {self.get_url()}")
        listen_ms = (time.perf_counter() - listen_started_at) * 1000.0
        self._submit_background(
            "StartupDeferredMaintenance",
            self._run_deferred_startup_maintenance,
        )
        self._start_scheduler()
        self._start_polling_relay_worker()
        if self._public_access is not None:
            try:
                self._public_access.start()
            except Exception as exc:
                log_warning(f"公网后台启动失败，局域网不受影响: {type(exc).__name__}")
        log_info(
            "FastAPI门户已启动: "
            f"public={self.get_url()} "
            f"total_ms={(time.perf_counter() - startup_started_at) * 1000.0:.1f} "
            f"init_ms={init_ms:.1f} workers_ms={workers_ms:.1f} "
            f"app_ms={app_ms:.1f} listen_ms={listen_ms:.1f}"
        )
        print(
            "[ClipFlow] Portal controller startup elapsed: "
            f"total_ms={(time.perf_counter() - startup_started_at) * 1000.0:.1f} "
            f"init_ms={init_ms:.1f} workers_ms={workers_ms:.1f} "
            f"app_ms={app_ms:.1f} listen_ms={listen_ms:.1f}"
        )
        return self.get_url()

    def stop(self) -> None:
        self._stopping_event.set()
        public_access = getattr(self, '_public_access', None)
        if public_access is not None:
            public_access.stop()
        panel = getattr(self, "_notice_panel", None)
        if panel is not None:
            panel.close()
        self._notify_qt_active_streams()
        self._stop_polling_relay_worker()
        self._stop_scheduler()
        try:
            PortalRuntime.stop_source_refresh_worker()
        except Exception:
            pass
        try:
            PortalRuntime.stop_event_repair_worker()
        except Exception:
            pass
        server = self._server
        if server:
            server.should_exit = True
        thread = self._thread
        if thread and thread.is_alive():
            thread.join(timeout=3)
        if thread and thread.is_alive() and server:
            server.force_exit = True
            thread.join(timeout=1)
        self._thread = None
        self._server = None
        PortalRuntime.stop_message_workers()
        PortalRuntime.stop_action_worker()
        PortalRuntime.stop_upload_wait_worker()
        with suppress(Exception):
            PortalRuntime.auth_manager.shutdown()
        with suppress(Exception):
            PortalRuntime._polling_sop_cloud.close()
        with suppress(Exception):
            if getattr(self, '_cold_source_cloud', None):
                self._cold_source_cloud.close()
                self._cold_source_cloud = None
        PortalRuntime.notice_callback = None
        PortalRuntime.ongoing_callback = None
        PortalRuntime.ongoing_delete_callback = None
        PortalRuntime.maintenance_action_callback = None
        with suppress(Exception):
            self._drill_executor.shutdown(wait=False, cancel_futures=True)
        with suppress(Exception):
            self._frontend_entry_executor.shutdown(wait=False, cancel_futures=True)
        with suppress(Exception):
            self._background_executor.shutdown(wait=False, cancel_futures=True)
        try:
            PortalRuntime.state_store.shutdown_write_worker(timeout=2.0)
        except Exception as exc:
            log_warning(f"SQLite写入队列停止失败: {exc}")
        self.bound_port = None
        self._shutdown_event.set()

    def wait(self) -> None:
        self._shutdown_event.wait()

    def get_url(self) -> str:
        port = self.bound_port or self.preferred_port
        display_host = self.host if self.host != "0.0.0.0" else "127.0.0.1"
        return f"http://{display_host}:{port}"

    def set_notice_callback(self, callback) -> None:
        self.notice_callback = callback
        PortalRuntime.notice_callback = callback

    def set_ongoing_callback(self, callback) -> None:
        self.ongoing_callback = callback
        PortalRuntime.ongoing_callback = callback

    def set_ongoing_delete_callback(self, callback) -> None:
        self.ongoing_delete_callback = callback
        PortalRuntime.ongoing_delete_callback = callback

    def set_maintenance_action_callback(self, callback) -> None:
        self.maintenance_action_callback = callback
        PortalRuntime.maintenance_action_callback = callback

    def _sync_qt_active_item_upload_result(
        self,
        *,
        job_id: str,
        record_id: str,
        active_item_id: str = "",
        job_snapshot: dict[str, Any] | None = None,
    ) -> None:
        target_record_id = str(record_id or "").strip()
        if not target_record_id or is_local_record_id(target_record_id):
            return
        job = job_snapshot if isinstance(job_snapshot, dict) else {}
        prepared = job.get("prepared") if isinstance(job.get("prepared"), dict) else {}
        active_item_id = str(
            active_item_id
            or prepared.get("active_item_id")
            or job.get("active_item_id")
            or ""
        ).strip()
        placeholder_ids = {
            str(value or "").strip()
            for value in (
                prepared.get("record_id"),
                prepared.get("target_record_id"),
                job.get("record_id"),
                job.get("target_record_id"),
            )
            if str(value or "").strip()
        }
        matched_item: dict[str, Any] | None = None
        for item in PortalRuntime.state_store.list_qt_active_items():
            payload = item.get("payload") if isinstance(item, dict) else {}
            payload = payload if isinstance(payload, dict) else {}
            item_active_id = str(
                payload.get("active_item_id") or item.get("active_item_id") or ""
            ).strip()
            item_record_ids = {
                str(value or "").strip()
                for value in (
                    item.get("record_id"),
                    payload.get("record_id"),
                    payload.get("target_record_id"),
                )
                if str(value or "").strip()
            }
            if active_item_id and item_active_id == active_item_id:
                matched_item = item
                break
            if target_record_id in item_record_ids:
                matched_item = item
                break
            if placeholder_ids and item_record_ids.intersection(placeholder_ids):
                matched_item = item
                break
        if not matched_item:
            return
        payload = matched_item.get("payload") if isinstance(matched_item, dict) else {}
        payload = dict(payload) if isinstance(payload, dict) else {}
        if active_item_id:
            payload["active_item_id"] = active_item_id
        else:
            active_item_id = str(
                payload.get("active_item_id") or matched_item.get("active_item_id") or ""
            ).strip()
        old_record_id = str(
            payload.get("record_id") or matched_item.get("record_id") or ""
        ).strip()
        if old_record_id and old_record_id != target_record_id:
            aliases = payload.get("record_id_aliases")
            if not isinstance(aliases, list):
                aliases = []
            if old_record_id not in aliases:
                aliases.append(old_record_id)
            payload["record_id_aliases"] = aliases[-8:]
        payload["record_id"] = target_record_id
        payload["target_record_id"] = target_record_id
        payload["_is_placeholder_record"] = False
        payload["binding_status"] = "bound"
        notice_type = str(
            payload.get("notice_type") or matched_item.get("notice_type") or ""
        ).strip()
        if notice_type == "事件通告":
            source = str(payload.get("event_source") or payload.get("source") or "").strip()
            if source:
                payload["event_source"] = source
                payload["source"] = source
            try:
                event_identity_key = PortalRuntime._event_notice_identity_key(payload)
            except Exception:
                event_identity_key = ""
            if event_identity_key:
                payload["event_identity_key"] = event_identity_key
                try:
                    payload["event_match_fields"] = PortalRuntime._event_match_fields(payload)
                except Exception:
                    pass
        section = str(matched_item.get("section") or "").strip()
        sort_order = int(matched_item.get("sort_order") or 0)
        origin = str(matched_item.get("origin") or payload.get("origin") or "").strip()
        PortalRuntime.state_store.upsert_qt_active_item(
            payload,
            section=section,
            sort_order=sort_order,
            origin=origin,
        )
        projected_item = {
            "active_item_id": active_item_id,
            "record_id": target_record_id,
            "notice_type": notice_type,
            "section": section,
            "sort_order": sort_order,
            "origin": origin,
            "payload": payload,
        }
        PortalRuntime.state_store.enqueue_outbox_event(
            "qt_action",
            {
                "idempotency_key": f"qt_action:{job_id}:upload_result" if job_id else "",
                "kind": "active_upsert",
                "payload": {
                    "item": projected_item,
                    "source": "qt_upload_result",
                    "job_id": str(job_id or "").strip(),
                },
            },
        )

    def mark_job_upload_result(self, job_id: str, **kwargs) -> None:
        job_snapshot = PortalRuntime.service.get_job(job_id) or {}
        PortalRuntime.service.mark_action_upload_result(job_id, **kwargs)
        if bool(kwargs.get("success")):
            self._sync_qt_active_item_upload_result(
                job_id=job_id,
                record_id=str(kwargs.get("record_id") or ""),
                active_item_id=str(kwargs.get("active_item_id") or ""),
                job_snapshot=job_snapshot,
            )

    def mark_job_progress(self, job_id: str, **patch) -> None:
        if not job_id:
            return
        PortalRuntime.service.mark_job(job_id, **patch)
        phase = str((patch or {}).get("phase") or "").strip()
        if phase == "uploading":
            PortalRuntime.track_upload_wait_job(job_id)
        elif phase in {"success", "failed"}:
            try:
                PortalRuntime.state_store.mark_runtime_queue_item(
                    "upload_wait",
                    job_id,
                    "done" if phase == "success" else "failed",
                    error=str((patch or {}).get("error") or ""),
                )
            except Exception:
                pass

    def get_job(self, job_id: str) -> dict | None:
        return PortalRuntime.service.get_job(job_id)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="ClipFlow FastAPI 后端门户")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--parent-pid", type=int, default=0, help=argparse.SUPPRESS)
    parser.add_argument(
        "--mock-external",
        action="store_true",
        help="禁用真实飞书/多维写入和后台刷新，仅用于本地自动化测试。",
    )
    parser.add_argument(
        "--allow-real-external",
        action="store_true",
        help="允许直接命令行启动的后端执行真实飞书/多维写入。",
    )
    return parser


def main() -> None:
    print(
        "[ClipFlow] Backend module import elapsed: "
        f"{(time.perf_counter() - _BACKEND_IMPORT_STARTED_AT) * 1000.0:.1f} ms"
    )
    args = build_arg_parser().parse_args()
    if args.parent_pid and not start_parent_exit_watchdog(args.parent_pid):
        return
    if args.mock_external:
        os.environ["CLIPFLOW_BACKEND_MOCK_EXTERNAL"] = "1"
    if args.allow_real_external:
        os.environ["CLIPFLOW_REQUIRE_REAL_EXTERNAL_CONFIRM"] = "1"
        os.environ["CLIPFLOW_REAL_EXTERNAL_CONFIRMED"] = "1"
    controller = FastAPIPortalController(host=args.host, port=args.port)
    url = controller.start()
    print(f"ClipFlow FastAPI 后端已启动: {url}")
    try:
        controller.wait()
    except KeyboardInterrupt:
        controller.stop()


if __name__ == "__main__":
    main()
