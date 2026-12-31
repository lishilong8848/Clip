# -*- coding: utf-8 -*-
from __future__ import annotations

import argparse
import copy
from contextvars import ContextVar
from dataclasses import asdict
import datetime as dt
import hashlib
import html
import ipaddress
import json
import logging
import mimetypes
import os
import re
import socket
import sqlite3
import threading
import time
import uuid
import weakref
from contextlib import ExitStack, nullcontext, suppress
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor
from http import HTTPStatus
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, urlencode, urlparse

from .portal_auth import AUTH_COOKIE_NAME, PortalAuthManager

_request_notice_locks = ContextVar("request_notice_locks", default=None)
from .portal_service import (
    BUILDING_OPEN_ID_MAP,
    BUILDING_SCOPE_CODES,
    CHANGE_CONFIRMATION_NAMESPACE,
    DEFAULT_APP_TOKEN,
    DEFAULT_TABLE_ID,
    MaintenancePortalService,
    NoticeSourcePending,
    NOTICE_TYPE_CHANGE,
    NOTICE_TYPE_MAINTENANCE,
    NOTICE_TYPE_POWER_DOWN,
    NOTICE_TYPE_POWER_UP,
    NOTICE_TYPE_POLLING,
    NOTICE_TYPE_REPAIR,
    NOTICE_TYPE_ADJUST,
    PortalConflictError,
    PortalConfirmationRequiredError,
    PortalError,
    PortalExternalError,
    PortalNotFoundError,
    REPAIR_END_UNDO_NAMESPACE,
    REPAIR_SNAPSHOT_SOURCE_NOTICES,
    SCOPE_OPTIONS,
    SOURCE_CACHE_TTL_SECONDS,
    STATE_NS_ACTION_JOB,
    WORK_TYPE_CHANGE,
    WORK_TYPE_EVENT,
    WORK_TYPE_MAINTENANCE,
    WORK_TYPE_POWER,
    WORK_TYPE_POLLING,
    WORK_TYPE_ADJUST,
    WORK_TYPE_REPAIR,
    engineer_mop_fill_kwargs_from_payload,
    engineer_mop_upload_signed_kwargs_from_payload,
    external_real_write_guard,
)
from .identity_utils import (
    canonical_source_record_id,
    canonical_target_record_id,
    event_lifecycle_fields_match,
    event_source_match_key,
    is_local_record_id,
    normalize_notice_identity_payload,
)
from .state_store import LanPortalStateStore
from .polling_work_orders import POLLING_WORK_ORDER_NAMESPACE, PollingSopCloudStore, PollingWorkOrderService
from .polling_work_order_relay import probe_polling_relay_health
from .local_notice_images import LocalNoticeImageStore
from upload_event_module.services.ali_confirmation import (
    MAINTENANCE_ALI_SCOPE_ERROR,
    ali_confirmation_end_error,
    requires_ali_confirmation,
)
from upload_event_module.config import (
    CHANGE_NOTICE_FIELDS,
    ALI_CONFIRMATION_TYPES,
    ALI_CONFIRMATION_FIELDS,
    EVENT_NOTICE_FIELDS,
    MAINTENANCE_NOTICE_FIELDS,
    POLLING_NOTICE_FIELDS,
    ADJUST_NOTICE_FIELDS,
    SPECIALTY_FIRE,
    DEFAULT_POLLING_WORK_ORDER_PUBLIC_RELAY_ENABLED,
    DEFAULT_POLLING_WORK_ORDER_PUBLIC_RELAY_URL,
    config,
    get_field_config,
)
from upload_event_module.services.handlers import (
    NoticePayload,
    change_today_in_progress_value,
    get_notice_handler,
)
from upload_event_module.services.service_registry import (
    create_bitable_record_fields,
    create_bitable_record_by_payload,
    delete_bitable_record,
    query_record_by_id,
    send_robot_message_by_payload,
    upload_media_to_feishu,
    update_bitable_record_fields,
    update_bitable_record_by_payload,
)
from upload_event_module.services.feishu_service import BitableWriteUncertainError
from upload_event_module.core.parser import extract_event_info, extract_notice_info, is_notice_confirmed_ended
from upload_event_module.core.notice_titles import canonical_notice_text, canonical_notice_title, record_notice_buildings
from upload_event_module.logger import log_warning
from upload_event_module.time_parser import parse_time_range


FRONTEND_DIST_DIR = Path(__file__).resolve().parent / "frontend" / "dist"
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 18766
CLIENT_DISCONNECT_WINERRORS = {10053, 10054, 10058}
MAX_JSON_BODY_BYTES = 512 * 1024
CHANGE_CONFIRMATION_REMINDER_SECONDS = 10 * 60
CHANGE_CONFIRMATION_EMPTY_READS_BEFORE_RESET = 2
START_TARGET_VALIDATION_ERRORS = (
    "原关联目标已结束或未开始，不能作为本次开始通告复用，请重新核对关联。",
    "原关联目标与本次通告名称或楼栋不一致，未修改旧记录，请重新核对关联。",
    "原关联目标与已保存的记录ID不一致，未修改旧记录，请重新核对关联。",
)
WORKBENCH_NOTICE_DRAFT_NAMESPACE = "workbench_notice_draft"
WORKBENCH_NOTICE_DRAFT_TTL_SECONDS = 30 * 24 * 60 * 60
WORKBENCH_NOTICE_DRAFT_MAX_PER_USER = 100
WORKBENCH_NOTICE_DRAFT_FIELDS = frozenset(
    {
        "dingtalk_robot_ids_json",
        "dingtalk_robot_ids",
        "notice_type",
        "title",
        "building",
        "building_codes",
        "specialty",
        "maintenance_cycle",
        "execution_party",
        "level",
        "start_time",
        "end_time",
        "location",
        "content",
        "reason",
        "impact",
        "progress",
        "repair_device",
        "repair_fault",
        "fault_type",
        "repair_mode",
        "discovery",
        "symptom",
        "solution",
        "spare_parts",
        "cabinet",
        "quantity",
        "device",
        "actual_action_time",
        "source_record_id",
        "related_event_record_id",
        "repair_management_record_id",
    }
)
def portal_frontend_dist_enabled() -> bool:
    return (FRONTEND_DIST_DIR / "index.html").is_file()


def portal_frontend_dist_ready() -> bool:
    return portal_frontend_dist_enabled()


def portal_index_file() -> Path:
    return FRONTEND_DIST_DIR / "index.html"


def portal_asset_file(relative: Path) -> Path:
    return FRONTEND_DIST_DIR / "assets" / relative


def portal_static_roots() -> list[Path]:
    return [FRONTEND_DIST_DIR.resolve()]


def find_available_port(host: str, preferred_port: int) -> int:
    port = preferred_port
    while port < preferred_port + 20:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind((host, port))
                return port
            except OSError:
                port += 1
    raise RuntimeError(f"未找到可用端口，起始端口={preferred_port}")


def _send_text_to_open_ids_guarded(text: str, recipients: list[str], *, message_uuid: str = "") -> tuple[bool, str, list[dict]]:
    clean_recipients = [
        str(open_id or "").strip()
        for open_id in (recipients or [])
        if str(open_id or "").strip()
    ]
    guard = external_real_write_guard()
    if guard.get("mock_external"):
        return True, "mock external send skipped", [
            {"open_id": open_id, "ok": True, "message": "mock external send skipped"}
            for open_id in clean_recipients
        ]
    if not guard.get("real_write_allowed"):
        return False, str(guard.get("reason") or "真实外部写入未确认。"), []
    from upload_event_module.services.robot_webhook import send_text_to_open_ids

    return (
        send_text_to_open_ids(text, clean_recipients, message_uuid=message_uuid)
        if message_uuid else send_text_to_open_ids(text, clean_recipients)
    )


def _ali_kind(runtime, record_id, task=None, work_type=""):
    """Use the server-side task as the table binding. Legacy tasks are all changes."""
    if task is None:
        store = getattr(runtime, "state_store", None)
        task = store.get_document(CHANGE_CONFIRMATION_NAMESPACE, record_id) if store else {}
        if not task and store and hasattr(store, "resolve_notice_identity"):
            # An existing ongoing notice can be opened before the first snapshot sweep.
            match = store.resolve_notice_identity(target_record_id=record_id)
            if isinstance(match, dict) and match.get("target_record_id") == record_id:
                task = match
    bound = (task.get("work_type") or WORK_TYPE_CHANGE) if task else ""
    work = work_type or bound or WORK_TYPE_CHANGE
    if work not in ALI_CONFIRMATION_TYPES or (bound and work != bound):
        raise PortalConflictError("截图任务与通告类型不一致，请重新核对。")
    if task and ((task.get("target_record_id") and task["target_record_id"] != record_id)
                 or (task.get("notice_type") and task["notice_type"] != ALI_CONFIRMATION_TYPES[work])):
        raise PortalConflictError("截图任务与目标记录或多维表不一致，请重新核对。")
    return work, ALI_CONFIRMATION_TYPES[work]


class PortalRuntime:
    """Shared portal runtime used by the FastAPI backend.

    The old built-in HTTP server entry has been removed from the production
    path. This class is now a shared runtime container for the FastAPI router
    and Qt bridge while the service layer is being split further.
    """

    _polling_sop_cloud = PollingSopCloudStore()
    service = MaintenancePortalService(enable_repair_snapshots=True)
    service._polling_sop_cloud = (
        _polling_sop_cloud
        if external_real_write_guard().get("real_write_allowed")
        else None
    )
    auth_manager = PortalAuthManager()
    state_store = LanPortalStateStore()
    _polling_work_order_manager: PollingWorkOrderService | None = None
    _polling_relay_connector: Any = None
    _polling_relay_connector_signature = ""
    _polling_relay_health_lock = threading.RLock()
    _polling_relay_health_cache: dict[str, Any] = {}
    _workbench_draft_lock = threading.RLock()

    @classmethod
    def polling_work_orders(cls) -> PollingWorkOrderService:
        cloud = (
            cls._polling_sop_cloud
            if external_real_write_guard().get("real_write_allowed")
            else None
        )
        manager = cls._polling_work_order_manager
        if manager is None or manager.state_store is not cls.state_store or manager.cloud is not cloud:
            manager = PollingWorkOrderService(cls.state_store, cloud)
            cls._polling_work_order_manager = manager
        return manager

    @classmethod
    def polling_work_order_public_relay_enabled(cls) -> bool:
        try:
            settings = cls.state_store.get_settings() or {}
        except Exception:
            settings = {}
        if "polling_work_order_public_relay_enabled" in settings:
            return bool(settings.get("polling_work_order_public_relay_enabled"))
        legacy_value = str(
            os.environ.get("CLIPFLOW_POLLING_RELAY_ENABLED") or ""
        ).strip().lower()
        if legacy_value:
            return legacy_value in {"1", "true", "yes", "on", "是"}
        return bool(
            getattr(
                config,
                "polling_work_order_public_relay_enabled",
                DEFAULT_POLLING_WORK_ORDER_PUBLIC_RELAY_ENABLED,
            )
        )

    @classmethod
    def _polling_work_order_public_relay_url(cls) -> str:
        try:
            settings = cls.state_store.get_settings() or {}
        except Exception:
            settings = {}
        configured_url = str(
            settings.get("polling_work_order_public_relay_url") or ""
        ).strip()
        if configured_url:
            return configured_url.rstrip("/")
        legacy_url = str(
            os.environ.get("CLIPFLOW_POLLING_RELAY_URL") or ""
        ).strip()
        if legacy_url:
            return legacy_url.rstrip("/")
        return str(
            getattr(
                config,
                "polling_work_order_public_relay_url",
                DEFAULT_POLLING_WORK_ORDER_PUBLIC_RELAY_URL,
            )
            or DEFAULT_POLLING_WORK_ORDER_PUBLIC_RELAY_URL
        ).strip().rstrip("/")

    @classmethod
    def polling_work_order_public_relay_should_run(cls) -> bool:
        if cls.polling_work_order_public_relay_enabled():
            return True
        try:
            return any(
                isinstance(item.get("payload"), dict)
                and str(((item.get("payload") or {}).get("relay") or {}).get("mode") or "")
                in {"public_relay", "public_service"}
                and str(((item.get("payload") or {}).get("relay") or {}).get("registration_state") or "")
                != "cancelled"
                for item in cls.state_store.list_documents("polling_work_order")
                if isinstance(item, dict)
            )
        except Exception:
            return False

    @classmethod
    def polling_work_order_public_relay_health(
        cls, *, force: bool = False, timeout: float = 2.0
    ) -> dict[str, Any]:
        relay_url = cls._polling_work_order_public_relay_url()
        now = time.time()
        with cls._polling_relay_health_lock:
            cached = dict(cls._polling_relay_health_cache or {})
            if (
                not force
                and cached.get("ready") is True
                and str(cached.get("url") or "") == relay_url
                and now - float(cached.get("checked_at") or 0) < 30.0
            ):
                return cached
        result = probe_polling_relay_health(relay_url, timeout=timeout)
        result.update({"url": relay_url, "checked_at": now})
        with cls._polling_relay_health_lock:
            cls._polling_relay_health_cache = dict(result)
        return result

    @classmethod
    def _resolve_polling_work_order_mode(
        cls,
        prepared: dict,
        *,
        previous_prepared: dict | None = None,
    ) -> dict:
        if (
            str(prepared.get("action") or "").strip().lower() != "start"
            or not prepared.get("polling_work_order_required")
            or str(prepared.get("work_type") or "")
            not in {WORK_TYPE_MAINTENANCE, WORK_TYPE_POLLING, WORK_TYPE_ADJUST}
        ):
            return prepared
        previous = previous_prepared if isinstance(previous_prepared, dict) else {}
        previous_mode = str(previous.get("polling_work_order_mode") or "").strip()
        if previous_mode == "public_service":
            previous = {**previous, "polling_work_order_mode": "public_relay"}
            previous_mode = "public_relay"
        if previous_mode in {"public_service", "public_relay", "local", "local_fallback"}:
            for key in (
                "polling_work_order_mode",
                "polling_work_order_fallback_reason",
                "polling_work_order_relay_checked_at",
                "polling_work_order_relay_url",
            ):
                if key in previous:
                    prepared[key] = copy.deepcopy(previous[key])
            return prepared
        if not cls.polling_work_order_public_relay_enabled():
            prepared["polling_work_order_mode"] = "local"
            return prepared
        health = cls.polling_work_order_public_relay_health(timeout=2.0)
        prepared["polling_work_order_relay_checked_at"] = float(
            health.get("checked_at") or time.time()
        )
        prepared["polling_work_order_relay_url"] = str(health.get("url") or "")
        if health.get("ready") is True:
            prepared["polling_work_order_mode"] = "public_relay"
            prepared.pop("polling_work_order_fallback_reason", None)
        else:
            prepared["polling_work_order_mode"] = "local_fallback"
            prepared["polling_work_order_fallback_reason"] = str(
                health.get("error") or "公网工单不可用。"
            )
        if prepared.get("polling_work_order_mode") == "local_fallback":
            log_warning(
                "公网工单不可用，本次开始已固定切换局域网: "
                f"{prepared['polling_work_order_fallback_reason']}"
            )
        return prepared

    @classmethod
    def polling_work_order_relay(cls):
        relay_url = cls._polling_work_order_public_relay_url()
        if not relay_url:
            raise PortalError("请先在设置中填写公网工单地址。")
        parsed = urlparse(relay_url)
        allow_insecure = False
        if parsed.scheme == "http":
            host = str(parsed.hostname or "").lower()
            if host == "localhost":
                allow_insecure = True
            else:
                with suppress(ValueError):
                    address = ipaddress.ip_address(host)
                    allow_insecure = address.is_loopback or address.is_private
        from .polling_work_order_relay import (
            PollingRelayConfig,
            PollingWorkOrderRelayConnector,
        )
        signature = f"{relay_url}|{allow_insecure}"
        if (
            cls._polling_relay_connector is None
            or cls._polling_relay_connector.state_store is not cls.state_store
            or cls._polling_relay_connector_signature != signature
        ):
            cls._polling_relay_connector = PollingWorkOrderRelayConnector(
                cls.state_store,
                cls.polling_work_orders(),
                config=PollingRelayConfig(
                    enabled=True,
                    base_url=relay_url,
                    allow_insecure_http=allow_insecure,
                ),
                finalize_callback=cls.finalize_polling_work_order_group,
            )
            manager = cls.polling_work_orders()
            for item in cls.state_store.list_documents("polling_work_order"):
                group = item.get("payload") if isinstance(item, dict) else None
                relay_state = group.get("relay") if isinstance(group, dict) else None
                if not isinstance(relay_state, dict) or relay_state.get("mode") != "public_service":
                    continue
                target_record_id = str(group.get("target_record_id") or "").strip()
                if not target_record_id:
                    continue
                manager.update_relay(
                    target_record_id,
                    {
                        "mode": "public_relay",
                        "registration_state": "registration_pending",
                        "public_group_id": "",
                        "operator_link": "",
                        "reviewer_link": "",
                        "next_retry_at": 0,
                        "last_error": "",
                    },
                )
            cls._polling_relay_connector_signature = signature
        return cls._polling_relay_connector

    @classmethod
    def local_notice_images(cls) -> LocalNoticeImageStore:
        return LocalNoticeImageStore(cls.state_store)

    @staticmethod
    def _workbench_draft_owner_key(open_id: str) -> str:
        return hashlib.sha256(str(open_id or "").strip().encode("utf-8")).hexdigest()[:24]

    @classmethod
    def _workbench_draft_key(
        cls, open_id: str, work_type: str, target_record_id: str
    ) -> str:
        owner_key = cls._workbench_draft_owner_key(open_id)
        identity = f"{str(work_type or '').strip()}:{str(target_record_id or '').strip()}"
        return f"{owner_key}:{hashlib.sha256(identity.encode('utf-8')).hexdigest()[:32]}"

    @classmethod
    def get_workbench_notice_draft(
        cls, *, open_id: str, work_type: str, target_record_id: str
    ) -> dict:
        open_id = str(open_id or "").strip()
        work_type = str(work_type or "").strip()
        target_record_id = str(target_record_id or "").strip()
        if not open_id or not work_type or not target_record_id:
            raise PortalError("自动保存缺少通告身份。")
        key = cls._workbench_draft_key(open_id, work_type, target_record_id)
        with cls._workbench_draft_lock:
            draft = cls.state_store.get_document(WORKBENCH_NOTICE_DRAFT_NAMESPACE, key)
            if not isinstance(draft, dict):
                return {}
            if float(draft.get("expires_at") or 0) <= time.time():
                cls.state_store.delete_document(WORKBENCH_NOTICE_DRAFT_NAMESPACE, key)
                return {}
            return copy.deepcopy(draft)

    @staticmethod
    def _normalize_workbench_notice_draft_fields(fields: dict) -> dict:
        clean_fields: dict[str, Any] = {}
        for name, value in dict(fields or {}).items():
            if name not in WORKBENCH_NOTICE_DRAFT_FIELDS:
                continue
            if name == 'dingtalk_robot_ids':
                clean_fields[name] = list(dict.fromkeys(item for item in value if isinstance(item,str) and re.fullmatch(r'[a-f0-9]{32}',item)))[:20] if isinstance(value,list) else []
            elif name == "building_codes":
                raw_codes = value if isinstance(value, list) else str(value or "").split(",")
                clean_fields[name] = list(
                    dict.fromkeys(
                        str(code or "").strip().upper()[:16]
                        for code in raw_codes
                        if str(code or "").strip()
                    )
                )[:16]
            else:
                clean_fields[name] = str(value or "")[:8000]
        if len(json.dumps(clean_fields, ensure_ascii=False).encode("utf-8")) > 64 * 1024:
            raise PortalError("自动保存内容过大。")
        return clean_fields

    @classmethod
    def save_workbench_notice_draft(
        cls,
        *,
        open_id: str,
        scope: str,
        work_type: str,
        target_record_id: str,
        action: str,
        fields: dict,
        client_revision: int = 0,
    ) -> dict:
        open_id = str(open_id or "").strip()
        scope = str(scope or "").strip().upper()
        work_type = str(work_type or "").strip()
        target_record_id = str(target_record_id or "").strip()
        if str(action or "").strip() not in {"update", "end"}:
            raise PortalError("首条通告不保存草稿。")
        if not open_id or not work_type or not target_record_id:
            raise PortalError("自动保存缺少通告身份。")
        clean_fields = cls._normalize_workbench_notice_draft_fields(fields)
        now = time.time()
        key = cls._workbench_draft_key(open_id, work_type, target_record_id)
        owner_prefix = cls._workbench_draft_owner_key(open_id) + ":"
        with cls._workbench_draft_lock:
            current = cls.state_store.get_document(WORKBENCH_NOTICE_DRAFT_NAMESPACE, key) or {}
            current_revision = int(current.get("client_revision") or 0)
            if client_revision and client_revision <= current_revision:
                return copy.deepcopy(current)
            draft = {
                "scope": scope,
                "work_type": work_type,
                "target_record_id": target_record_id,
                "action": str(action or "update").strip(),
                "fields": clean_fields,
                "version": int(current.get("version") or 0) + 1,
                "client_revision": max(int(client_revision or 0), current_revision),
                "updated_at": now,
                "expires_at": now + WORKBENCH_NOTICE_DRAFT_TTL_SECONDS,
            }
            cls.state_store.put_document(WORKBENCH_NOTICE_DRAFT_NAMESPACE, key, draft)
            documents = cls.state_store.list_documents(
                WORKBENCH_NOTICE_DRAFT_NAMESPACE, key_prefix=owner_prefix
            )
            active = []
            for document in documents:
                item = document.get("payload") if isinstance(document, dict) else None
                document_key = str(document.get("key") or "") if isinstance(document, dict) else ""
                if not isinstance(item, dict) or float(item.get("expires_at") or 0) <= now:
                    if document_key:
                        cls.state_store.delete_document(WORKBENCH_NOTICE_DRAFT_NAMESPACE, document_key)
                    continue
                active.append((float(item.get("updated_at") or 0), document_key))
            for _, old_key in sorted(active)[: max(0, len(active) - WORKBENCH_NOTICE_DRAFT_MAX_PER_USER)]:
                cls.state_store.delete_document(WORKBENCH_NOTICE_DRAFT_NAMESPACE, old_key)
            return copy.deepcopy(draft)

    @classmethod
    def persist_workbench_notice_submission(cls, job, retired, *, owner, target, version, fields):
        request = job["request"]
        if not owner or canonical_target_record_id(request) != target or request["action"] not in {"update", "end"}:
            raise PortalConflictError("通告目标已变化，请重新打开原通告核对后提交。")
        now = time.time()
        draft = {
            "scope": request["scope"], "work_type": request["work_type"],
            "target_record_id": target, "action": request["action"],
            "fields": cls._normalize_workbench_notice_draft_fields(fields),
            "updated_at": now, "expires_at": now + WORKBENCH_NOTICE_DRAFT_TTL_SECONDS,
        }
        key = cls._workbench_draft_key(owner, request["work_type"], target)
        with cls._workbench_draft_lock:
            cls.state_store.put_workbench_notice_submission(
                job, retired, key, draft, version, WORKBENCH_NOTICE_DRAFT_MAX_PER_USER,
            )

    @classmethod
    def delete_workbench_notice_draft(
        cls,
        *,
        open_id: str,
        work_type: str,
        target_record_id: str,
        expected_version: int = 0,
        expected_submission_job_id: str = "",
    ) -> dict:
        open_id = str(open_id or "").strip()
        work_type = str(work_type or "").strip()
        target_record_id = str(target_record_id or "").strip()
        if not open_id or not work_type or not target_record_id:
            return {"deleted": False, "newer": False}
        key = cls._workbench_draft_key(open_id, work_type, target_record_id)
        with cls._workbench_draft_lock:
            current = cls.state_store.get_document(WORKBENCH_NOTICE_DRAFT_NAMESPACE, key)
            if not isinstance(current, dict):
                return {"deleted": False, "newer": False}
            if expected_version and int(current.get("version") or 0) != int(expected_version):
                return {"deleted": False, "newer": True, "version": int(current.get("version") or 0)}
            if expected_submission_job_id and current.get("submission_job_id") != expected_submission_job_id:
                return {"deleted": False, "newer": True, "version": int(current.get("version") or 0)}
            cls.state_store.delete_document(WORKBENCH_NOTICE_DRAFT_NAMESPACE, key)
            return {"deleted": True, "newer": False}

    @classmethod
    def delete_workbench_notice_drafts_for_target(cls, target_record_id: str) -> int:
        target_record_id = str(target_record_id or "").strip()
        if not target_record_id:
            return 0
        deleted = 0
        try:
            with cls._workbench_draft_lock:
                for document in cls.state_store.list_documents(WORKBENCH_NOTICE_DRAFT_NAMESPACE):
                    payload = document.get("payload") if isinstance(document, dict) else None
                    key = str(document.get("key") or "") if isinstance(document, dict) else ""
                    if (
                        key
                        and isinstance(payload, dict)
                        and str(payload.get("target_record_id") or "").strip()
                        == target_record_id
                    ):
                        cls.state_store.delete_document(WORKBENCH_NOTICE_DRAFT_NAMESPACE, key)
                        deleted += 1
        except Exception as exc:
            log_warning(f"通告草稿清理失败: target_record_id={target_record_id}, error={exc}")
        return deleted

    @classmethod
    def _local_notice_images_for_target(
        cls,
        target_record_id: str,
        *,
        kind: str,
        target_written: bool | None = None,
    ) -> list[dict]:
        target_record_id = str(target_record_id or "").strip()
        if not target_record_id:
            return []
        return cls.local_notice_images().list_for_target(
            target_record_id,
            kind=kind,
            target_written=target_written,
        )

    @classmethod
    def _with_local_notice_images(cls, payload: dict) -> dict:
        result = dict(payload or {})
        target_record_id = canonical_target_record_id(result)
        if not target_record_id:
            return result
        result["local_site_images"] = cls._local_notice_images_for_target(
            target_record_id,
            kind="site",
            target_written=True,
        )
        result["local_ali_confirmation_images"] = cls._local_notice_images_for_target(
            target_record_id,
            kind="ali",
            target_written=True,
        )
        return result

    @classmethod
    def _with_change_confirmation_local_images(cls, task: dict) -> dict:
        result = dict(task or {})
        if result.get("title"):
            result["title"] = canonical_notice_title(cls.service._clean_source_text(result["title"]), record_notice_buildings(result) or ())
        target_record_id = str(result.get("target_record_id") or "").strip()
        result["local_screenshot_items"] = cls._local_notice_images_for_target(
            target_record_id,
            kind="ali",
        )
        return result
    notice_callback = None
    ongoing_callback = None
    ongoing_delete_callback = None
    maintenance_action_callback = None
    last_ongoing_error = ""
    action_queue_lock = threading.RLock()
    action_executor = None
    notice_personal_dispatch_lock = threading.Lock()
    notice_personal_future = None
    action_queue_event = threading.Event()
    action_worker_thread: threading.Thread | None = None
    action_worker_stop = False
    action_worker_generation = 0
    action_running_job_ids: set[str] = set()
    action_upload_timeout_s = 30 * 60
    upload_wait_thread: threading.Thread | None = None
    upload_wait_lock = threading.RLock()
    upload_wait_event = threading.Event()
    upload_wait_stop = False
    message_queue_lock = threading.RLock()
    message_queue_event = threading.Event()
    message_worker_threads: list[threading.Thread] = []
    message_worker_stop = False
    message_worker_generation = 0
    message_running_job_ids: set[str] = set()
    message_worker_count = 5
    message_batch_wait_seconds = 1.2
    message_batch_max_jobs = 20
    message_scope_inflight: set[str] = set()
    local_upload_locks: dict[str, threading.RLock] = {}
    local_upload_locks_lock = threading.RLock()
    event_robot_locks: weakref.WeakValueDictionary[str, threading.RLock] = (
        weakref.WeakValueDictionary()
    )
    event_robot_locks_lock = threading.RLock()
    local_upload_created_targets: dict[str, str] = {}
    payload_cache_lock = threading.RLock()
    payload_cache: dict[tuple, tuple[float, dict]] = {}
    payload_cache_inflight: dict[tuple, Future] = {}
    payload_cache_inflight_started: dict[tuple, float] = {}
    payload_cache_generation = 0
    payload_cache_ttl_s = 30
    payload_cache_max_entries = 64
    payload_cache_max_payload_bytes = 1024 * 1024
    orphan_reconcile_lock = threading.RLock()
    orphan_reconcile_last: dict[str, float] = {}
    orphan_reconcile_pending: set[str] = set()
    orphan_reconcile_interval_s = 15 * 60
    source_refresh_thread: threading.Thread | None = None
    source_refresh_stop = False
    source_refresh_event = threading.Event()
    source_refresh_lock = threading.RLock()
    source_refresh_run_lock = threading.Lock()
    source_refresh_inflight = False
    source_refresh_last_result: dict = {}
    source_refresh_last_finished = 0.0
    event_repair_queue_lock = threading.RLock()
    event_repair_queue_event = threading.Event()
    event_repair_worker_thread: threading.Thread | None = None
    event_repair_worker_stop = False
    event_repair_queue_channel = "event_repair_project"
    # Event closure is authoritative. Repair-project creation remains isolated
    # from it, but transient Feishu/cache failures must be retried durably.
    event_repair_max_attempts = 5
    cabinet_power_service: Any = None
    cabinet_notice_queue_lock = threading.RLock()
    cabinet_notice_queue_event = threading.Event()
    cabinet_notice_worker_thread: threading.Thread | None = None
    cabinet_notice_rollback_thread: threading.Thread | None = None
    cabinet_notice_worker_stop = False
    cabinet_notice_queue_channel = "cabinet_power_notice"
    cabinet_notice_max_attempts = 5
    maintenance_refresh_lock = threading.RLock()
    maintenance_refresh_inflight = False
    maintenance_refresh_event = threading.Event()
    maintenance_refresh_last_result: dict = {}
    maintenance_refresh_last_error = ""
    maintenance_refresh_last_finished = 0.0
    maintenance_refresh_started_at = 0.0
    maintenance_refresh_completed_at = 0.0
    maintenance_refresh_reuse_window_s = 10.0
    repair_refresh_lock = threading.RLock()
    repair_refresh_inflight = False
    repair_refresh_event = threading.Event()
    repair_refresh_last_result: dict = {}
    repair_refresh_last_error = ""
    repair_refresh_last_finished = 0.0
    repair_refresh_started_at = 0.0
    repair_refresh_completed_at = 0.0
    repair_refresh_reuse_window_s = 10.0
    change_refresh_lock = threading.RLock()
    change_refresh_inflight = False
    change_refresh_event = threading.Event()
    change_refresh_last_result: dict = {}
    change_refresh_last_error = ""
    change_refresh_last_finished = 0.0
    change_refresh_started_at = 0.0
    change_refresh_completed_at = 0.0
    change_refresh_reuse_window_s = 10.0
    event_refresh_lock = threading.RLock()
    event_refresh_inflight = False
    event_refresh_event = threading.Event()
    event_refresh_last_result: dict = {}
    event_refresh_last_error = ""
    event_refresh_last_finished = 0.0
    event_refresh_started_at = 0.0
    event_refresh_completed_at = 0.0
    event_refresh_last_month = ""
    event_refresh_reuse_window_s = 10.0
    qt_action_interval_ms = 250
    source_refresh_defer_when_busy = True

    @staticmethod
    def _change_confirmation_fields(record: dict) -> dict:
        if not isinstance(record, dict):
            return {}
        fields = record.get("fields")
        if not isinstance(fields, dict):
            fields = record.get("display_fields")
        return dict(fields) if isinstance(fields, dict) else {}

    @staticmethod
    def _change_confirmation_attachment_count(value: object) -> int:
        if isinstance(value, list):
            return len([item for item in value if item])
        if isinstance(value, dict):
            return 1 if value else 0
        return 1 if str(value or "").strip() else 0

    @staticmethod
    def _change_confirmation_attachment_tokens(value: object) -> list[str]:
        items = value if isinstance(value, list) else [value]
        return list(
            dict.fromkeys(
                str(item.get("file_token") or item.get("token") or "").strip()
                for item in items
                if isinstance(item, dict)
                and str(
                    item.get("file_token") or item.get("token") or ""
                ).strip()
            )
        )

    @classmethod
    def _change_confirmation_fingerprint(cls, value: object) -> str:
        tokens = sorted(cls._change_confirmation_attachment_tokens(value))
        return (
            hashlib.sha256(
                json.dumps(tokens, separators=(",", ":")).encode("utf-8")
            ).hexdigest()
            if tokens
            else ""
        )

    @staticmethod
    def _merge_change_confirmation_tokens(*groups: object) -> list[str]:
        return list(
            dict.fromkeys(
                str(token or "").strip()
                for group in groups
                for token in (group if isinstance(group, (list, tuple, set)) else [])
                if str(token or "").strip()
            )
        )

    @classmethod
    def _verify_change_confirmation_remote_fields(
        cls,
        target_record_id: str,
        notice_type: str,
        expected_tokens: list[str],
        *,
        attempts: int = 3,
    ) -> tuple[bool, dict]:
        for attempt in range(max(1, attempts)):
            ok, result = query_record_by_id(target_record_id, notice_type)
            fields = (
                cls._change_confirmation_fields(result)
                if ok and isinstance(result, dict)
                else {}
            )
            actual_tokens = cls._change_confirmation_attachment_tokens(
                fields.get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"])
            )
            if (
                ok
                and set(expected_tokens).issubset(actual_tokens)
                and not cls._change_confirmation_checked(
                    fields.get(ALI_CONFIRMATION_FIELDS["h_confirmation"])
                )
            ):
                return True, result
            if attempt + 1 < max(1, attempts):
                time.sleep(0.2 * (attempt + 1))
        return False, {}

    @classmethod
    def _repair_pending_change_confirmation_remote_fields(
        cls,
        prepared: dict,
        *,
        target_record_id: str,
    ) -> None:
        if not prepared.get("ali_confirmation_remote_pending"):
            return
        expected_tokens = cls._merge_change_confirmation_tokens(
            prepared.get("ali_confirmation_expected_tokens") or []
        )
        if not expected_tokens:
            raise RuntimeError("缺少待校验的阿里确认截图。")
        notice_type = str(
            prepared.get("notice_type") or NOTICE_TYPE_CHANGE
        )
        ok_current, current = query_record_by_id(
            target_record_id,
            notice_type,
        )
        if not ok_current:
            if cls._remote_record_not_found(current):
                prepared["ali_confirmation_remote_pending"] = False
                return
            raise RuntimeError(str(current or "通告目标读取失败。"))
        current_fields = (
            cls._change_confirmation_fields(current)
            if isinstance(current, dict)
            else {}
        )
        if not current_fields:
            raise RuntimeError("通告目标字段为空，暂不补偿截图。")
        lifecycle = cls.service._target_record_lifecycle(
            work_type=str(prepared.get("work_type") or WORK_TYPE_CHANGE),
            notice_type=notice_type,
            target_record={
                "record_id": target_record_id,
                "display_fields": current_fields,
            },
        )
        if lifecycle.get("finished"):
            prepared["ali_confirmation_remote_pending"] = False
            return
        if not lifecycle.get("active"):
            raise RuntimeError("通告目标当前未确认为进行中，暂不补偿截图。")
        current_tokens = cls._change_confirmation_attachment_tokens(
            current_fields.get(
                ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"]
            )
        )
        # A retry of an already attached image must not clear a later H/AI decision.
        verified = set(expected_tokens).issubset(current_tokens)
        final_tokens = current_tokens
        if not verified:
            merged_tokens = cls._merge_change_confirmation_tokens(
                current_tokens,
                expected_tokens,
            )
            ok_patch, patch_result = update_bitable_record_fields(
                target_record_id,
                notice_type,
                {
                    ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"]: [
                        {"file_token": token} for token in merged_tokens
                    ],
                    ALI_CONFIRMATION_FIELDS["h_confirmation"]: False,
                },
            )
            if not ok_patch:
                raise RuntimeError(
                    str(patch_result or "阿里确认截图补偿写入失败。")
                )
            verified, _record = cls._verify_change_confirmation_remote_fields(
                target_record_id,
                notice_type,
                merged_tokens,
            )
            final_tokens = merged_tokens
        if not verified:
            raise RuntimeError("阿里确认截图已写入，但目标表尚未确认。")
        prepared["ali_confirmation_file_tokens"] = list(final_tokens)
        prepared["ali_confirmation_expected_tokens"] = list(final_tokens)
        prepared["ali_confirmation_remote_pending"] = False

    @staticmethod
    def _change_confirmation_checked(value: object) -> bool:
        if isinstance(value, bool):
            return value
        return str(value or "").strip().lower() in {"1", "true", "yes", "是", "已确认"}

    @staticmethod
    def _change_confirmation_screenshot_is_fresh(task: dict) -> bool:
        fingerprint = str((task or {}).get("screenshot_fingerprint") or "").strip()
        return bool(
            fingerprint
            and float((task or {}).get("screenshot_uploaded_at") or 0) > 0
            and fingerprint
            != str(
                (task or {}).get("last_today_yes_screenshot_fingerprint") or ""
            ).strip()
        )

    @classmethod
    def _change_confirmation_active_item_id(cls, target_record_id: str) -> str:
        for row in cls.state_store.list_qt_active_items(include_deleted=False):
            payload = row.get("payload") if isinstance(row.get("payload"), dict) else {}
            if canonical_target_record_id(payload) == target_record_id:
                return str(row.get("active_item_id") or payload.get("active_item_id") or "").strip()
        return target_record_id

    @classmethod
    def _change_confirmation_task_from_record(
        cls,
        target_record_id: str,
        record: dict,
        *,
        existing: dict | None = None,
        now: float | None = None,
        work_type: str = "",
        preserve_verified_screenshot_on_empty: bool = True,
    ) -> dict:
        from .change_screenshot_cards import format_start_time

        now = float(now or time.time())
        existing = dict(existing or {})
        work_type, notice_type = _ali_kind(cls, target_record_id, existing, work_type)
        mapping = get_field_config(notice_type)
        fields = cls._change_confirmation_fields(record)
        lifecycle = cls.service._target_record_lifecycle(
            work_type=work_type,
            notice_type=notice_type,
            target_record={
                "record_id": target_record_id,
                "display_fields": fields,
            },
        )
        screenshot = fields.get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"])
        screenshot_count = cls._change_confirmation_attachment_count(screenshot)
        screenshot_tokens = cls._change_confirmation_attachment_tokens(screenshot)
        screenshot_fingerprint = cls._change_confirmation_fingerprint(screenshot)
        empty_remote_reads = 0
        if (
            preserve_verified_screenshot_on_empty
            and not screenshot_count
            and int(existing.get("screenshot_count") or 0) > 0
            and str(existing.get("screenshot_fingerprint") or "").strip()
        ):
            empty_remote_reads = int(
                existing.get("empty_remote_screenshot_reads") or 0
            ) + 1
            if empty_remote_reads < CHANGE_CONFIRMATION_EMPTY_READS_BEFORE_RESET:
                screenshot_count = int(existing.get("screenshot_count") or 0)
                screenshot_tokens = list(existing.get("screenshot_tokens") or [])
                screenshot_fingerprint = str(
                    existing.get("screenshot_fingerprint") or ""
                ).strip()
                screenshot = copy.deepcopy(existing.get("screenshot_items") or [])
        previous_fingerprint = str(existing.get("screenshot_fingerprint") or "")
        if (
            screenshot_fingerprint
            and previous_fingerprint
            and not existing.get("screenshot_tokens")
            and existing.get("h_notification_fingerprint") == previous_fingerprint
        ):
            existing["h_notification_fingerprint"] = screenshot_fingerprint
            previous_fingerprint = screenshot_fingerprint
        if previous_fingerprint != screenshot_fingerprint:
            for key in ("ai_review", "ai_pending_fingerprint", "confirmed_at",
                        "confirmed_by_open_id", "confirmed_by_name", "confirmation_method"):
                existing.pop(key, None)
            existing["h_notification_fingerprint"] = ""
            existing["h_notification_sent_at"] = 0
            existing["h_notification_next_at"] = now
            existing["screenshot_uploaded_at"] = 0
            existing["screenshot_uploaded_by_open_id"] = ""
            existing["screenshot_uploaded_by_name"] = ""
        building = fields.get("楼栋") or existing.get("building") or ""
        building_codes = cls.service._building_codes_from_value(building)
        confirmed = cls._change_confirmation_checked(
            fields.get(ALI_CONFIRMATION_FIELDS["h_confirmation"])
        )
        if screenshot_count and empty_remote_reads:
            confirmed = bool(existing.get("h_confirmed")) or confirmed
        active = bool(lifecycle.get("active") and not lifecycle.get("finished"))
        if lifecycle.get("finished") and screenshot_count and not confirmed and (
            existing.get("review_after_end") or existing.get("state") == "awaiting_confirmation"
        ):
            from .change_screenshot_cards import check_lifetime
            try:
                check_lifetime(lifecycle, now=now)
            except ValueError:
                pass
            else:
                active = True
                existing["review_after_end"] = True
        elif active:
            existing.pop("review_after_end", None)
        state = (
            "stopped"
            if not active
            else "missing_screenshot"
            if not screenshot_count
            else "confirmed"
            if confirmed
            else "awaiting_confirmation"
        )
        created_at = float(existing.get("created_at") or now)
        return {
            **existing,
            "target_record_id": target_record_id,
            "work_type": work_type,
            "notice_type": notice_type,
            "active_item_id": str(
                existing.get("active_item_id")
                or cls._change_confirmation_active_item_id(target_record_id)
            ).strip(),
            "title": canonical_notice_title(cls.service._clean_source_text(
                fields.get(mapping["title"])
                or record.get("title")
                or existing.get("title")
                or target_record_id
            ), building_codes),
            "building": (
                cls.service._building_label_from_codes(building_codes)
                or (
                    "、".join(str(item or "").strip() for item in building if str(item or "").strip())
                    if isinstance(building, (list, tuple, set))
                    else str(building or "").strip()
                )
            ),
            "building_codes": building_codes,
            "target_status": str(lifecycle.get("status") or "").strip(),
            "started_at": (
                format_start_time(fields.get(mapping.get("actual_start") or mapping["start_time"]))
                or str(existing.get("started_at") or "")
            ),
            "screenshot_count": screenshot_count,
            "screenshot_tokens": screenshot_tokens,
            "screenshot_items": (
                copy.deepcopy(screenshot) if isinstance(screenshot, list) else []
            ),
            "screenshot_fingerprint": screenshot_fingerprint,
            "empty_remote_screenshot_reads": (
                empty_remote_reads if not cls._change_confirmation_attachment_count(
                    fields.get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"])
                ) else 0
            ),
            "h_confirmed": confirmed,
            "state": state,
            "created_at": created_at,
            "first_reminder_at": max(
                float(existing.get("first_reminder_at") or 0),
                created_at + CHANGE_CONFIRMATION_REMINDER_SECONDS,
            ),
            "updated_at": now,
        }

    @classmethod
    def _put_change_confirmation_task(cls, task: dict) -> dict:
        target_record_id = str(task.get("target_record_id") or "").strip()
        if not target_record_id:
            return {}
        task["screenshot_fresh_for_today"] = (
            cls._change_confirmation_screenshot_is_fresh(task)
        )
        cls.state_store.put_document(
            CHANGE_CONFIRMATION_NAMESPACE,
            target_record_id,
            task,
        )
        return task

    @classmethod
    def _notice_ali_confirmation(
        cls, notice_type, action, prepared, has_screenshot, previous_fields=None, *,
        maintenance_mirror=False,
    ):
        if maintenance_mirror:
            return False, MAINTENANCE_ALI_SCOPE_ERROR if has_screenshot else ""
        required = requires_ali_confirmation(notice_type, prepared, previous_fields=previous_fields)
        if notice_type == NOTICE_TYPE_MAINTENANCE and has_screenshot and not required:
            return required, MAINTENANCE_ALI_SCOPE_ERROR
        if (required and action == "end" and not has_screenshot
                and not cls._change_confirmation_attachment_tokens(
                    (previous_fields or {}).get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"])
                )):
            return required, ali_confirmation_end_error(notice_type)
        return required, ""

    @classmethod
    def _track_change_confirmation_payload(cls, payload: dict) -> dict:
        payload = payload if isinstance(payload, dict) else {}
        work_type = str(payload.get("work_type") or "").strip()
        if work_type not in ALI_CONFIRMATION_TYPES:
            return {}
        target_record_id = canonical_target_record_id(payload)
        if not target_record_id:
            return {}
        existing = cls.state_store.get_document(
            CHANGE_CONFIRMATION_NAMESPACE,
            target_record_id,
        ) or {}
        _, notice_type = _ali_kind(cls, target_record_id, existing, work_type)
        if (notice_type == NOTICE_TYPE_MAINTENANCE and not existing
                and not payload.get("ali_confirmation_required")
                and not requires_ali_confirmation(notice_type, payload)):
            return {}
        mapping = get_field_config(notice_type)
        projected_items = (
            payload.get("ali_confirmation_images")
            if isinstance(payload.get("ali_confirmation_images"), list)
            else []
        )
        projected_tokens = cls._change_confirmation_attachment_tokens(
            projected_items
        )
        has_explicit_tokens = "ali_confirmation_file_tokens" in payload
        if existing and not has_explicit_tokens and not projected_tokens:
            existing.update(
                {
                    "active_item_id": str(payload.get("active_item_id") or existing.get("active_item_id") or ""),
                    "title": cls.service._clean_source_text(
                        payload.get("title") or payload.get("name") or existing.get("title") or target_record_id
                    ),
                    "building": str(payload.get("building") or existing.get("building") or ""),
                    "building_codes": cls.service._building_codes_from_value(
                        payload.get("building_codes") or payload.get("building") or existing.get("building_codes") or []
                    ),
                    "updated_at": time.time(),
                }
            )
            return cls._put_change_confirmation_task(existing)
        ali_tokens = cls._merge_change_confirmation_tokens(
            projected_tokens,
            payload.get("ali_confirmation_file_tokens") or [],
        )
        attachment_items = copy.deepcopy(projected_items)
        attachment_items.extend(
            {"file_token": token}
            for token in ali_tokens
            if token not in projected_tokens
        )
        projected_h_confirmed = (
            bool(payload.get("h_building_confirmed"))
            if "h_building_confirmed" in payload
            else bool(existing.get("h_confirmed"))
            if existing and not has_explicit_tokens
            else False
        )
        record = {
            "record_id": target_record_id,
            "display_fields": {
                mapping["title"]: payload.get("title") or payload.get("name") or "",
                "楼栋": payload.get("building") or payload.get("building_codes") or [],
                mapping["status"]: "更新" if str(payload.get("status") or "") == "更新" else "开始",
                ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"]: attachment_items,
                ALI_CONFIRMATION_FIELDS["h_confirmation"]: projected_h_confirmed,
            },
        }
        task = cls._change_confirmation_task_from_record(
            target_record_id,
            record,
            existing=existing,
            work_type=work_type,
        )
        tracking_operation_id = str(
            payload.get("operation_id") or payload.get("job_id") or ""
        ).strip()
        if (
            ali_tokens
            and tracking_operation_id
            and tracking_operation_id
            != str(existing.get("last_today_yes_operation_id") or "").strip()
            and (
                has_explicit_tokens
                or payload.get("web_today_screenshot_required")
            )
        ):
            task["screenshot_uploaded_at"] = time.time()
        if (ali_tokens and task.get("state") == "awaiting_confirmation"
                and task["screenshot_fingerprint"] != existing.get("screenshot_fingerprint")):
            task["ai_pending_fingerprint"] = task["screenshot_fingerprint"]
        task["active_item_id"] = str(payload.get("active_item_id") or task.get("active_item_id") or "")
        return cls._put_change_confirmation_task(task)

    @classmethod
    def _consume_change_confirmation_today_screenshot(
        cls,
        prepared: dict,
        *,
        target_record_id: str,
    ) -> None:
        if not bool((prepared or {}).get("web_today_screenshot_required")):
            return
        task = cls.state_store.get_document(
            CHANGE_CONFIRMATION_NAMESPACE,
            target_record_id,
        ) or {}
        fingerprint = str(task.get("screenshot_fingerprint") or "").strip()
        expected_fingerprint = str(
            prepared.get("ali_confirmation_screenshot_fingerprint") or ""
        ).strip()
        if not expected_fingerprint and prepared.get(
            "ali_confirmation_file_tokens"
        ):
            expected_fingerprint = cls._change_confirmation_fingerprint(
                [
                    {"file_token": token}
                    for token in prepared.get("ali_confirmation_file_tokens") or []
                ]
            )
        if not expected_fingerprint and prepared.get("ali_confirmation_images"):
            expected_fingerprint = cls._change_confirmation_fingerprint(
                prepared.get("ali_confirmation_images")
            )
        if expected_fingerprint and fingerprint != expected_fingerprint:
            raise RuntimeError("本次阿里确认截图状态校验失败。")
        if not fingerprint:
            raise RuntimeError("本次阿里确认截图未写入确认任务。")
        operation_id = str(
            prepared.get("operation_id") or prepared.get("job_id") or ""
        ).strip()
        previous_operation_id = str(
            task.get("last_today_yes_operation_id") or ""
        ).strip()
        if previous_operation_id == operation_id and operation_id:
            cls._patch_change_confirmation_projection(
                target_record_id,
                screenshot_count=int(task.get("screenshot_count") or 0),
                h_confirmed=bool(task.get("h_confirmed")),
                fresh_for_today=False,
            )
            return
        if (
            str(task.get("last_today_yes_screenshot_fingerprint") or "").strip()
            == fingerprint
        ):
            raise RuntimeError("本次阿里确认截图已被上一次进行中动作使用。")
        task.update(
            {
                "last_today_yes_screenshot_fingerprint": fingerprint,
                "last_today_yes_operation_id": operation_id,
                "last_today_yes_at": time.time(),
                "updated_at": time.time(),
            }
        )
        cls._put_change_confirmation_task(task)
        cls._patch_change_confirmation_projection(
            target_record_id,
            screenshot_count=int(task.get("screenshot_count") or 0),
            h_confirmed=bool(task.get("h_confirmed")),
            fresh_for_today=False,
        )

    @classmethod
    def stop_change_confirmation(cls, target_record_id: str, *, reason: str = "") -> None:
        target_record_id = str(target_record_id or "").strip()
        if not target_record_id:
            return
        task = cls.state_store.get_document(
            CHANGE_CONFIRMATION_NAMESPACE,
            target_record_id,
        ) or {}
        if not task:
            return
        task.update(
            {
                "state": "stopped",
                "stopped_at": time.time(),
                "stop_reason": str(reason or "target_terminal"),
                "updated_at": time.time(),
            }
        )
        cls._put_change_confirmation_task(task)

    @classmethod
    def _seed_change_confirmation_tasks(cls) -> None:
        failed = []
        for work_type, notice_type in ALI_CONFIRMATION_TYPES.items():
            try:
                cls._seed_ali_tasks_for_type(work_type, notice_type)
            except Exception:
                failed.append(notice_type)
        if failed:
            raise PortalError("以下通告的截图任务未刷新：" + "、".join(failed))

    @classmethod
    def _maintenance_ali_mirror(cls, target_record_id, fields):
        return cls.service._truthy_flag(fields.get("涉及变更")) or cls.service._is_paired_maintenance_identity(
            cls.state_store.resolve_notice_identity(
                work_type=WORK_TYPE_MAINTENANCE, target_record_id=target_record_id,
            )
        )

    @classmethod
    def _seed_ali_tasks_for_type(cls, work_type, notice_type):
        records = cls.service._target_records_for_notice_type(
            notice_type,
            work_type,
        )
        stopped_rechecks = 0
        for record in records:
            target_record_id = str(record.get("record_id") or "").strip()
            if not target_record_id:
                continue
            lifecycle = cls.service._target_record_lifecycle(
                work_type=work_type,
                notice_type=notice_type,
                target_record=record,
            )
            if not lifecycle.get("active") or lifecycle.get("finished"):
                continue
            if notice_type == NOTICE_TYPE_MAINTENANCE:
                fields = cls._change_confirmation_fields(record)
                if not requires_ali_confirmation(notice_type, fields) or cls._maintenance_ali_mirror(target_record_id, fields):
                    continue
            existing = cls.state_store.get_document(
                CHANGE_CONFIRMATION_NAMESPACE,
                target_record_id,
            ) or {}
            if lifecycle.get("active") and not lifecycle.get("finished"):
                if existing and str(existing.get("state") or "") != "stopped":
                    continue
                active_record = record
                if existing:
                    fingerprint_payload = {
                        "record_id": target_record_id,
                        "updated_at": record.get("updated_at"),
                        "display_fields": record.get("display_fields") or {},
                        "raw_fields": record.get("raw_fields") or {},
                    }
                    candidate_fingerprint = hashlib.sha256(
                        json.dumps(
                            fingerprint_payload,
                            ensure_ascii=False,
                            sort_keys=True,
                            default=str,
                        ).encode("utf-8")
                    ).hexdigest()
                    if (
                        str(existing.get("stopped_seed_fingerprint") or "")
                        == candidate_fingerprint
                        or stopped_rechecks >= 2
                    ):
                        continue
                    stopped_rechecks += 1
                    ok, result = query_record_by_id(
                        target_record_id,
                        notice_type,
                    )
                    if not ok:
                        continue
                    active_record = result if isinstance(result, dict) else record
                seeded = cls._change_confirmation_task_from_record(
                    target_record_id,
                    active_record,
                    existing=existing,
                    work_type=work_type,
                )
                if existing and str(seeded.get("state") or "") == "stopped":
                    seeded["stopped_seed_fingerprint"] = candidate_fingerprint
                else:
                    seeded.pop("stopped_seed_fingerprint", None)
                cls._put_change_confirmation_task(seeded)

    @classmethod
    def list_change_confirmations(cls) -> dict:
        seed_error = ""
        try:
            cls._seed_change_confirmation_tasks()
        except Exception as exc:
            seed_error = str(exc or "通告目标快照读取失败")
        items = [
            cls._with_change_confirmation_local_images(
                dict(document.get("payload") or {})
            )
            for document in cls.state_store.list_documents(
                CHANGE_CONFIRMATION_NAMESPACE
            )
            if isinstance(document.get("payload"), dict)
            and str((document.get("payload") or {}).get("state") or "")
            != "stopped"
        ]
        order = {"missing_screenshot": 1, "awaiting_confirmation": 0, "confirmed": 2}
        items.sort(
            key=lambda item: (
                order.get(str(item.get("state") or ""), 9),
                str(item.get("building") or ""),
                str(item.get("title") or ""),
            )
        )
        return {
            "counts": {
                "missing_screenshot": sum(
                    str(item.get("state") or "") == "missing_screenshot"
                    for item in items
                ),
                "awaiting_confirmation": sum(
                    str(item.get("state") or "") == "awaiting_confirmation"
                    for item in items
                ),
                "confirmed": sum(
                    str(item.get("state") or "") == "confirmed"
                    for item in items
                ),
            },
            "items": items,
            "warning": seed_error,
        }

    @classmethod
    def _change_confirmation_url(
        cls,
        task: dict,
        *,
        confirmation: bool,
        scope: str = "",
    ) -> str:
        base_url = cls.service._critical_guard_public_base_url()
        if not base_url:
            return ""
        target_record_id = str(task.get("target_record_id") or "").strip()
        scope = str(scope or (task.get("building_codes") or ["ALL"])[0] or "ALL")
        query = {
            "scope": "ALL" if confirmation else scope,
            "work_type": task.get("work_type") or WORK_TYPE_CHANGE,
        }
        if confirmation:
            query["change_confirmation"] = target_record_id
        else:
            query["active_item_id"] = str(
                task.get("active_item_id") or target_record_id
            )
        return f"{base_url}/workbench-lite?{urlencode(query)}"

    @classmethod
    def _process_change_confirmation_task(
        cls,
        task: dict,
        *,
        now: float | None = None,
        point_read: bool = True,
    ) -> dict:
        now = float(now or time.time())
        target_record_id = str(task.get("target_record_id") or "").strip()
        if not target_record_id or str(task.get("state") or "") == "stopped":
            return task
        if not point_read:
            # A scheduled worker handles the authoritative read, model call and H delivery.
            return task
        work_type, notice_type = _ali_kind(cls, target_record_id, task)

        def acquire():
            return cls._acquire_event_operation_lock(
                {"work_type": work_type, "notice_type": notice_type, "target_record_id": target_record_id},
                action_type="change_confirmation_reconcile", target_record_id=target_record_id,
            )

        lock_key, lock_owner, lock_error = acquire()
        if lock_error:
            return {**task, "last_error": lock_error}
        try:
            task = cls.state_store.get_document(CHANGE_CONFIRMATION_NAMESPACE, target_record_id) or task
            if task.get("state") == "stopped":
                return task
            _ali_kind(cls, target_record_id, task, work_type)
            ok, result = query_record_by_id(target_record_id, notice_type)
            if not ok:
                if cls._remote_record_not_found(result):
                    cls.stop_change_confirmation(
                        target_record_id,
                        reason="target_not_found",
                    )
                    return cls.state_store.get_document(
                        CHANGE_CONFIRMATION_NAMESPACE,
                        target_record_id,
                    ) or task
                task["last_error"] = str(result or "目标通告读取失败")
                task["updated_at"] = now
                return cls._put_change_confirmation_task(task)
            fields = cls._change_confirmation_fields(result)
            if notice_type == NOTICE_TYPE_MAINTENANCE and (
                not requires_ali_confirmation(notice_type, fields)
                or cls._maintenance_ali_mirror(target_record_id, fields)
            ):
                return cls._put_change_confirmation_task({
                    **task, "state": "stopped", "stopped_at": now,
                    "updated_at": now, "stop_reason": "screenshot_not_required",
                })
            previous = task
            task = cls._change_confirmation_task_from_record(
                target_record_id,
                result if isinstance(result, dict) else {},
                existing=task,
                now=now,
            )
            if (previous.get("state") == "missing_screenshot" and task["state"] == "awaiting_confirmation"
                    and not previous.get("screenshot_fingerprint") and task["screenshot_fingerprint"]):
                task["ai_pending_fingerprint"] = task["screenshot_fingerprint"]
            cls._patch_change_confirmation_projection(
                target_record_id,
                screenshot_count=int(task.get("screenshot_count") or 0),
                h_confirmed=bool(task.get("h_confirmed")),
                fresh_for_today=cls._change_confirmation_screenshot_is_fresh(
                    task
                ),
            )
            if task.get("state") == "stopped":
                task["stopped_at"] = now
                task["stop_reason"] = "target_terminal"
                return cls._put_change_confirmation_task(task)
            if task.get("state") == "confirmed":
                task["last_error"] = ""
                return cls._put_change_confirmation_task(task)
            if task.get("state") == "missing_screenshot":
                due_at = max(
                    float(task.get("first_reminder_at") or 0),
                    float(task.get("next_reminder_at") or 0),
                    float(task.get("created_at") or 0) + CHANGE_CONFIRMATION_REMINDER_SECONDS,
                    float(task.get("last_reminder_at") or 0) + CHANGE_CONFIRMATION_REMINDER_SECONDS,
                )
                if now < due_at:
                    return cls._put_change_confirmation_task(task)
                recipients = list(
                    dict.fromkeys(
                        (
                            str(code or "").strip(),
                            str(BUILDING_OPEN_ID_MAP.get(code) or "").strip(),
                        )
                        for code in task.get("building_codes") or []
                        if str(BUILDING_OPEN_ID_MAP.get(code) or "").strip()
                    )
                )
                if not recipients:
                    task["last_error"] = "未配置对应楼栋的飞书收件人。"
                else:
                    failures: list[str] = []
                    sent = 0
                    for code, open_id in recipients:
                        link = cls._change_confirmation_url(
                            task,
                            confirmation=False,
                            scope=code,
                        )
                        if not link:
                            failures.append(f"{code}楼：未配置可访问门户地址")
                            continue
                        text = "\n".join(
                            (
                                f"【{notice_type}阿里确认截图待上传】",
                                f"名称：{task.get('title') or target_record_id}",
                                f"楼栋：{task.get('building') or '未识别'}",
                                "请上传阿里确认截图。",
                                link,
                            )
                        ).strip()
                        ok_send, message, _results = _send_text_to_open_ids_guarded(
                            text,
                            [open_id],
                        )
                        if ok_send:
                            sent += 1
                        else:
                            failures.append(f"{code}楼：{message or '提醒发送失败'}")
                    task["last_error"] = "；".join(failures)
                    if sent:
                        task["last_reminder_at"] = now
                        task["reminder_count"] = int(task.get("reminder_count") or 0) + 1
                task["next_reminder_at"] = now + CHANGE_CONFIRMATION_REMINDER_SECONDS
                return cls._put_change_confirmation_task(task)
            fingerprint = str(task.get("screenshot_fingerprint") or "")
            if fingerprint:
                if task.get("empty_remote_screenshot_reads"):
                    return cls._put_change_confirmation_task(task)
                if (task.get("ai_review") or {}).get("fingerprint") != fingerprint:
                    from .ali_screenshot_review import review
                    guard = external_real_write_guard()
                    if guard.get("real_write_allowed") and not guard.get("mock_external"):
                        # Do not hold the notice lock during image transfer or model inference.
                        cls._put_change_confirmation_task(task)
                        cls._release_event_operation_lock(lock_key, lock_owner)
                        lock_owner = ""
                        decision = review(cls, task)
                        lock_key, lock_owner, lock_error = acquire()
                        latest = cls.state_store.get_document(CHANGE_CONFIRMATION_NAMESPACE, target_record_id) or {}
                        if (lock_error or latest.get("state") != "awaiting_confirmation"
                                or any(latest.get(k) != task.get(k) for k in (
                                    "work_type", "screenshot_fingerprint", "title", "building_codes", "started_at",
                                    "review_after_end", "ai_review"))):
                            return latest or task
                        task = latest
                    else:
                        decision = {"status": "manual", "reason": "当前环境未启用外部审核"}
                    task["ai_review"] = decision
                    cls._put_change_confirmation_task(task)
                    if decision["status"] == "matched":
                        guard = external_real_write_guard()
                        if not guard.get("real_write_allowed") or guard.get("mock_external"):
                            task.pop("ai_review", None)
                            task["last_error"] = "自动确认写入未启用"
                            return cls._put_change_confirmation_task(task)
                        try:
                            return PortalRuntime._confirm_ali_locked(
                                cls, target_record_id, notice_type, "", "AI 初审", fingerprint,
                                bool(task.get("review_after_end")), auto_task=task,
                            )
                        except Exception:
                            # Never repeat an uncertain checkbox write. Re-read before notifying H.
                            decision.update(status="manual", reason="自动确认未核实，请核对多维记录和截图")
                            task["last_error"] = decision["reason"]
                            task["h_notification_next_at"] = now
                            return cls._put_change_confirmation_task(task)
                if (task.get("ai_review") or {}).get("status") in {"approved", "matched"}:
                    task["ai_review"].update(status="manual", reason="审核回执与当前状态不一致，请核对")
                # A delivered manual-review card remains valid for this screenshot.
                # Reconcile remote fields, but never re-enqueue it on a timer or restart.
                if task.get("h_notification_fingerprint") == fingerprint and task.get("h_notification_sent_at"):
                    return cls._put_change_confirmation_task(task)
                if now < float(task.get("h_notification_next_at") or 0):
                    return cls._put_change_confirmation_task(task)
                h_open_id = str(BUILDING_OPEN_ID_MAP.get("H") or "").strip()
                link = cls._change_confirmation_url(task, confirmation=True)
                if not link:
                    task["last_error"] = "未配置可供H楼访问的门户地址。"
                    task["h_notification_next_at"] = now + CHANGE_CONFIRMATION_REMINDER_SECONDS
                    return cls._put_change_confirmation_task(task)
                from .change_screenshot_cards import send as send_confirmation_card
                ok_send, message, _results = send_confirmation_card(cls,task,h_open_id,link)
                if ok_send:
                    task["h_notification_fingerprint"] = fingerprint
                    task["h_notification_sent_at"] = now
                    task["last_error"] = ""
                else:
                    task["last_error"] = str(message or "H楼确认通知发送失败")
                task["h_notification_next_at"] = (
                    now + CHANGE_CONFIRMATION_REMINDER_SECONDS
                )
            return cls._put_change_confirmation_task(task)
        finally:
            cls._release_event_operation_lock(lock_key, lock_owner)

    @classmethod
    def process_change_confirmation_tasks(cls) -> dict:
        seed_error = ""
        try:
            cls._seed_change_confirmation_tasks()
        except Exception as exc:
            seed_error = str(exc or "通告目标快照读取失败")
        processed = 0
        failed = 0
        for document in cls.state_store.list_documents(
            CHANGE_CONFIRMATION_NAMESPACE
        ):
            task = document.get("payload") if isinstance(document.get("payload"), dict) else {}
            if not task or str(task.get("state") or "") == "stopped":
                continue
            try:
                cls._process_change_confirmation_task(task)
                processed += 1
            except Exception as exc:
                failed += 1
                log_warning(f"通告截图复核失败，后台将重试：{type(exc).__name__}")
        return {
            "processed": processed,
            "failed": failed,
            "seed_error": seed_error,
        }

    @classmethod
    def _polling_work_order_public_base_url(cls) -> str:
        return str(cls.service._critical_guard_public_base_url() or "").rstrip("/")

    @classmethod
    def _send_polling_work_order_links(
        cls,
        group: dict,
        *,
        force: bool = False,
    ) -> dict:
        manager = cls.polling_work_orders()
        target_record_id = str(group.get("target_record_id") or "").strip()
        lock = cls._local_upload_lock_for_key(f"polling-work-order-links:{target_record_id}")
        with lock:
            latest = manager.get_group(target_record_id)
            group = manager.group_with_links(latest, cls._polling_work_order_public_base_url())
            return cls._send_polling_work_order_links_locked(
                manager,
                group,
                force=force,
            )

    @classmethod
    def _send_polling_work_order_links_locked(
        cls,
        manager: PollingWorkOrderService,
        group: dict,
        *,
        force: bool = False,
    ) -> dict:
        if group.get("state") in {"binding_pending", "cancelled", "stopped"}:
            raise PortalConflictError("当前工单链接不可用，请刷新最新工单。")
        if not PollingWorkOrderService.pending_confirmation_roles(group):
            if force:
                raise PortalConflictError("当前工单没有待确认步骤，无需重发链接。")
            return group
        relay_state = group.get("relay") if isinstance(group.get("relay"), dict) else {}
        if str(relay_state.get("mode") or "") in {"public_service", "public_relay"}:
            connector = cls.polling_work_order_relay()
            if connector.enabled and str(
                relay_state.get("registration_state") or ""
            ) != "registered":
                raise PortalConflictError("公网工单正在注册，请稍后重试发送链接。")
        initiator_open_id = str(group.get("initiator_open_id") or "").strip()
        work_order_label = cls._work_order_label(group)
        binding_id = str(group.get("binding_id") or "")
        current = group
        for role, delivery_key, person in PollingWorkOrderService.link_recipients(group):
            if role not in PollingWorkOrderService.pending_confirmation_roles(current):
                continue
            label = "操作人" if role == "operator" else "现场审核人"
            notifications = current.get("notifications") or {}
            previous = notifications.get(delivery_key) if isinstance(notifications.get(delivery_key), dict) else {}
            assigned_open_id = str(person.get("open_id") or "").strip()
            link = str(group.get(f"{role}_link") or "").strip()
            link_fingerprint = (
                hashlib.sha256(link.encode("utf-8")).hexdigest() if link else ""
            )
            parsed_link = urlparse(link)
            capability = parsed_link.fragment or parsed_link.query or link
            capability_hash = hashlib.sha256(capability.encode("utf-8")).hexdigest()
            recipient = assigned_open_id or initiator_open_id
            same_link = (
                previous.get("assigned_recipient", recipient) == recipient and
                (previous.get("capability_hash") == capability_hash
                 or previous.get("link_fingerprint") == link_fingerprint)
            )
            if (
                not force
                and previous.get("sent")
                and same_link
            ):
                continue
            if (
                not force
                and same_link
                and float(previous.get("next_retry_at") or 0) > time.time()
            ):
                continue
            text = "\n".join(
                (
                    f"【{work_order_label}工单{'已重新绑定' if binding_id else '待确认'}】",
                    f"通告：{group.get('title') or group.get('target_record_id') or '-'}",
                    f"SOP：{group.get('sop_name') or '-'}",
                    f"角色：{label} {person.get('name') or ''}",
                    f"工单数：{len(group.get('runs') or [])}",
                    link or "工单链接尚未生成。",
                )
            ).strip()
            if binding_id:
                # Keep existing rebound deliveries compatible with their stored Feishu UUID.
                key = f"polling-binding:{binding_id}:{delivery_key}:{recipient}:{link_fingerprint}"
            else:
                key = f"polling-invite:{group['target_record_id']}:{delivery_key}:{recipient}:{capability_hash}"
            identity = str(uuid.uuid4() if force else uuid.uuid5(uuid.NAMESPACE_URL, key))
            # Once a definite rejection routes the invite to the initiator, retry that delivery.
            retry_fallback = (not force and same_link and previous.get("fallback")
                              and initiator_open_id and initiator_open_id != recipient)
            fallback_id = str(uuid.uuid5(uuid.NAMESPACE_URL, identity + ":fallback"))
            ok_send, message, results = _send_text_to_open_ids_guarded(
                text,
                [initiator_open_id if retry_fallback else recipient] if recipient and link else [],
                message_uuid=fallback_id if retry_fallback else identity,
            )
            fallback = bool(retry_fallback)
            if (
                not ok_send
                and not fallback
                and initiator_open_id
                and initiator_open_id != recipient
                and link
                and results and results[0].get("failure_kind") in {"not_sent", "bot_unavailable", "recipient_unavailable"}
            ):
                fallback = True
                ok_send, message, _results = _send_text_to_open_ids_guarded(
                    text,
                    [initiator_open_id],
                    message_uuid=fallback_id,
                )
            attempts = (
                int(previous.get("attempts") or 0) + 1 if same_link else 1
            )
            receipt = {
                "sent": bool(ok_send),
                "assigned_recipient": recipient,
                "recipient_open_id": initiator_open_id if fallback else recipient,
                "fallback": fallback or not bool(assigned_open_id),
                "capability_hash": capability_hash,
                "link_fingerprint": link_fingerprint,
                "attempts": attempts,
                "next_retry_at": (
                    0
                    if ok_send
                    else time.time() + min(300, 30 * (2 ** min(attempts - 1, 4)))
                ),
                "message": str(message or ""),
                "updated_at": time.time(),
            }
            current = manager.update_notifications(
                group["target_record_id"], {delivery_key: receipt}, binding_id=binding_id
            )
        return current

    @classmethod
    def _create_polling_work_order_group(
        cls,
        prepared: dict,
        target_record_id: str,
    ) -> dict:
        if (
            str(prepared.get("work_type") or "")
            not in {WORK_TYPE_MAINTENANCE, WORK_TYPE_POLLING, WORK_TYPE_ADJUST}
            or str(prepared.get("action") or "").lower() != "start"
            or not prepared.get("polling_work_order_required")
        ):
            return {}
        selected_mode = str(
            prepared.get("polling_work_order_mode") or ""
        ).strip()
        if selected_mode == "public_service":
            selected_mode = "public_relay"
            prepared["polling_work_order_mode"] = selected_mode
        if selected_mode not in {"public_relay", "local", "local_fallback"}:
            selected_mode = (
                "public_relay"
                if cls.polling_work_order_public_relay_enabled()
                else "local"
            )
            prepared["polling_work_order_mode"] = selected_mode
        relay = (
            cls.polling_work_order_relay()
            if selected_mode == "public_relay"
            else None
        )
        use_public_relay = bool(relay and relay.enabled)
        create_kwargs = {
            "target_record_id": target_record_id,
            "title": str(prepared.get("title") or ""),
            "public_base_url": (
                ""
                if use_public_relay
                else cls._polling_work_order_public_base_url()
            ),
        }
        if use_public_relay:
            create_kwargs["public_relay"] = True
        group = cls.polling_work_orders().create_group(
            prepared,
            **create_kwargs,
        )
        if group:
            # Registration and role notifications are durable pending state in the
            # group. The existing relay worker retries them outside the notice
            # projection lock; a slow network must not hold up the whole notice.
            prepared["polling_work_order_group_id"] = target_record_id
        return group

    @classmethod
    def replace_polling_work_order(cls, group_id: str, payload: dict, *, user: dict, professions=None) -> dict:
        from .module_access import professional_record_visible

        operation = str(payload.get("operation_id") or "")
        if not re.fullmatch(r"[A-Za-z0-9_-]{12,120}", operation):
            raise PortalError("重新绑定请求编号无效。")
        manager = cls.polling_work_orders()
        try:
            base = manager.get_group(group_id)
        except PortalNotFoundError:
            if payload.get("work_type") != WORK_TYPE_POLLING or not payload.get("scope"):
                raise
            base = {"work_type": WORK_TYPE_POLLING, "scope": str(payload["scope"]), "state": "missing"}
        kind, scope = str(base.get("work_type") or WORK_TYPE_POLLING), str(base.get("scope") or "")
        if ((payload.get("work_type") and str(payload["work_type"]) != kind)
                or (payload.get("scope") and str(payload["scope"]) != scope)):
            raise PortalConflictError("通告楼栋或类型已变化，请刷新核对。")
        notice_type = cls._work_order_notice_type(base)
        lock_key, owner, error = cls._acquire_event_operation_lock(
            {"work_type": kind, "notice_type": notice_type}, action_type="work_order_rebind", target_record_id=group_id)
        if error:
            raise PortalConflictError(error)
        try:
            try:
                current = manager.get_group(group_id)
            except PortalNotFoundError:
                current = base
            ok, record = query_record_by_id(group_id, notice_type)
            if not ok:
                raise PortalExternalError("目标通告暂未读到，请刷新后再试。")
            fields = cls._change_confirmation_fields(record)
            field_config = cls._work_order_field_config(current)
            scopes = cls.service._building_codes_from_value(fields.get(field_config.get("building", "")))
            professional_row = {"specialty": fields.get(field_config.get("specialty", "")), "fields": fields}
            if scope not in scopes or not professional_record_visible(professions, professional_row):
                raise PortalConflictError("该通告已不在当前楼栋或专业办理范围。")
            slot = {key: payload[key] for key in ("polling_sop_id", "polling_sop_version", "polling_run_count",
                "polling_runs", "polling_operator_record_ids", "polling_reviewer_record_id") if key in payload}
            remove = payload.get("remove") is True
            discard = payload.get("discard_progress") is True
            manage = kind == WORK_TYPE_POLLING
            append_only = payload.get("append_only") is True
            if remove and not manage:
                raise PortalError("仅支持解除轮巡工单关联。")
            if append_only and (not manage or remove or discard):
                raise PortalError("新增轮巡工单时须保留原工单及其进度。")
            fingerprint_data = [group_id, user.get("open_id"), slot]
            original_fingerprint = hashlib.sha256(json.dumps(fingerprint_data, sort_keys=True).encode()).hexdigest()
            if manage:
                fingerprint_data.extend([remove, discard])
            if append_only:
                fingerprint_data.append("append")
            fingerprint = hashlib.sha256(json.dumps(fingerprint_data, sort_keys=True).encode()).hexdigest()
            if current.get("binding_id") == operation:
                if current.get("binding_request") != fingerprint and (remove or discard or append_only or current.get("binding_request") != original_fingerprint):
                    raise PortalConflictError("重新绑定内容已变化，请刷新后再办理。")
                return {"state": current["state"], "sop_name": current["sop_name"], "binding_id": operation, **manager.management_status(current)}
            lifecycle = cls.service._target_record_lifecycle(work_type=kind, notice_type=notice_type,
                target_record={"record_id": group_id, "display_fields": fields})
            expected = str(payload.get("binding_id") or "")
            if not lifecycle.get("active") or lifecycle.get("finished"):
                raise PortalConflictError("只有进行中的通告可重新绑定工单。")
            available = current.get("state") in {"active", "upload_pending", "completed"} or (manage and (
                current.get("state") == "missing" or current.get("state") == "cancelled" and current.get("cancel_reason") == "manual_unbound"))
            if expected != str(current.get("binding_id") or "") or not available:
                raise PortalConflictError("工单状态已变化，请刷新核对。")
            version = int(payload.get("version") or 0) if manage else None
            if manage and version != int(current.get("version") or 0):
                raise PortalConflictError("工单办理进度已变化，请刷新后重新编辑。")
            if current.get("state") == "missing" and cls._change_confirmation_checked(fields.get(field_config["work_order_required"])):
                raise PortalConflictError("原通告已有工单标记，但未找到工单记录，请先核对原工单。")
            if remove:
                with cls._local_upload_lock_for_key(f"polling-work-order-links:{group_id}"):
                    next_group = manager.remove_binding(group_id, binding_id=operation, expected_binding=expected,
                        expected_version=version, binding_request=fingerprint, discard_progress=discard)
                return {"state": next_group["state"], "sop_name": next_group["sop_name"], "binding_id": operation, **manager.management_status(next_group)}
            if manage:
                existing = current.get("state") in {"active", "upload_pending", "completed"}
                status = manager.management_status(current) if existing else {}
                old_pairs = [(run.get("from_unit"), run.get("to_unit")) for run in status.get("runs", [])]
                new_pairs = [(run.get("from_unit"), run.get("to_unit")) for run in slot.get("polling_runs") or [] if isinstance(run, dict)]
                same_settings = (existing and status["sop_id"] == slot.get("polling_sop_id")
                                 and status["sop_version"] == slot.get("polling_sop_version")
                                 and status["operator_record_ids"] == slot.get("polling_operator_record_ids")
                                 and status["reviewer_record_id"] == slot.get("polling_reviewer_record_id"))
                if append_only and (new_pairs[:-1] != old_pairs or len(new_pairs) != len(old_pairs) + 1
                                    or existing and not same_settings):
                    raise PortalConflictError("新增入口只能追加一份轮巡工单。请保留原工单、SOP 和办理人员，刷新后重试。")
                if same_settings and old_pairs == new_pairs:
                    return {"unchanged": True, "state": current["state"], "sop_name": current["sop_name"],
                            "binding_id": current.get("binding_id", ""), **status}
            prepared = manager.prepare_start({**slot, "scope": scope, "work_type": kind, "action": "start",
                "_web_action_request": True, "_auth_open_id": user.get("open_id"), "_auth_user_name": user.get("name")},
                job_id=operation, people=cls.service._load_signature_people())
            relay = current.get("relay") or {}
            if current.get("state") == "missing":
                prepared = cls._resolve_polling_work_order_mode({**prepared, "action": "start", "work_type": kind})
            else:
                mode = str(relay.get("mode") or "local")
                prepared.update(polling_work_order_mode="public_relay" if mode == "public_service" else mode,
                                polling_work_order_relay_url=relay.get("relay_url") or "")
            mode = prepared.get("polling_work_order_mode", "local")
            with cls._local_upload_lock_for_key(f"polling-work-order-links:{group_id}"):
                next_group = manager.create_group(prepared, target_record_id=group_id, title=current.get("title") or fields.get(field_config["title"]) or group_id, public_base_url="",
                    public_relay=mode in {"public_service", "public_relay"}, replace_binding=expected,
                    binding_id=operation, binding_request=fingerprint, expected_version=version,
                    preserve_progress=manage, discard_progress=discard)
            return {"state": next_group["state"], "sop_name": next_group["sop_name"], "binding_id": operation, **manager.management_status(next_group)}
        finally:
            cls._release_event_operation_lock(lock_key, owner)

    @classmethod
    def _sync_polling_work_order_binding(cls, group: dict) -> None:
        target_id = group["target_record_id"]
        kind = group["work_type"]
        notice_type = cls._work_order_notice_type(group)
        lock_key, owner, error = cls._acquire_event_operation_lock(
            {"work_type": kind, "notice_type": notice_type}, action_type="work_order_rebind_sync", target_record_id=target_id)
        if error:
            return
        manager = cls.polling_work_orders()
        try:
            current = manager.get_group(target_id)
            if current.get("state") != "binding_pending" or current.get("binding_id") != group.get("binding_id"):
                return
            ok, record = query_record_by_id(target_id, notice_type)
            if not ok:
                if cls._remote_record_not_found(record):
                    manager.cancel_group(target_id, reason="target_not_found")
                    return
                raise PortalExternalError("目标通告暂未读到。")
            fields = cls._change_confirmation_fields(record)
            lifecycle = cls.service._target_record_lifecycle(work_type=kind, notice_type=notice_type,
                target_record={"record_id": target_id, "display_fields": fields})
            if not lifecycle.get("active") or lifecycle.get("finished"):
                manager.cancel_group(target_id, reason="target_terminal")
                return
            config_fields = cls._work_order_field_config(current)
            if current["scope"] not in cls.service._building_codes_from_value(fields.get(config_fields["building"])):
                raise PortalConflictError("目标通告楼栋已变化，等待核对工单。")
            attachment_field = config_fields["work_order_attachments"]
            old_tokens = set(current.get("binding_cleanup_tokens") or [])
            tokens = cls._change_confirmation_attachment_tokens(fields.get(attachment_field))
            removed = current.get("binding_next_state") == "cancelled"
            patch = {config_fields["work_order_required"]: not removed,
                     config_fields["work_order_operator"]: "" if removed else manager.operator_names(current),
                     config_fields["work_order_reviewer"]: "" if removed else current["reviewer"]["name"]}
            if old_tokens.intersection(tokens):
                patch[attachment_field] = [{"file_token": token} for token in tokens if token not in old_tokens]
            if any(not cls._notice_undo_field_equal(fields.get(name), value) for name, value in patch.items()):
                ok, _ = update_bitable_record_fields(target_id, notice_type, patch)
                if not ok:
                    raise PortalExternalError("目标表更新未确认。")
                ok, row = query_record_by_id(target_id, notice_type)
                verified = cls._change_confirmation_fields(row)
                if not ok or any(
                        (set(cls._change_confirmation_attachment_tokens(verified.get(name))) != {item["file_token"] for item in value})
                        if name == attachment_field else not cls._notice_undo_field_equal(verified.get(name), value)
                        for name, value in patch.items()):
                    raise PortalExternalError("目标表尚未读回新工单资料。")
            manager.finish_binding(target_id, current["binding_id"])
        except PortalError as exc:
            manager.finish_binding(target_id, group["binding_id"], str(exc))
        finally:
            cls._release_event_operation_lock(lock_key, owner)

    @classmethod
    def finalize_polling_work_order_group(cls, target_record_id: str) -> dict:
        manager = cls.polling_work_orders()
        try:
            group = manager.get_group(target_record_id)
        except Exception as exc:
            return {"ok": False, "state": "missing", "error": str(exc)}
        work_type = str(group.get("work_type") or WORK_TYPE_POLLING).strip()
        notice_type = cls._work_order_notice_type(group)
        field_config = cls._work_order_field_config(group)
        label = cls._work_order_label(group)
        lock_key, lock_owner, lock_error = cls._acquire_event_operation_lock(
            {
                "work_type": work_type,
                "notice_type": notice_type,
                "target_record_id": target_record_id,
            },
            action_type="polling_work_order_finalize",
            target_record_id=target_record_id,
        )
        if lock_error:
            return {
                "ok": False,
                "state": "upload_pending",
                "error": "工单附件正在上传，请稍后刷新。",
            }
        try:
            group = manager.get_group(target_record_id)
            group_state = str(group.get("state") or "")
            if group_state not in {"upload_pending", "completed"}:
                return {"ok": False, "state": str(group.get("state") or ""), "error": "工单步骤尚未全部完成。"}
            ok_read, record = query_record_by_id(target_record_id, notice_type)
            if not ok_read:
                if cls._remote_record_not_found(record):
                    manager.cancel_group(
                        target_record_id, reason="target_not_found"
                    )
                    return {"ok": False, "state": "cancelled", "error": f"{label}目标记录不存在。"}
                raise PortalExternalError(str(record or f"{label}目标记录读取失败。"))
            fields = cls._change_confirmation_fields(record)
            if group_state == "completed":
                remote_tokens = set(
                    cls._change_confirmation_attachment_tokens(
                        fields.get(field_config["work_order_attachments"])
                    )
                )
                completed_tokens = {
                    str(token or "").strip()
                    for token in group.get("uploaded_file_tokens") or []
                    if str(token or "").strip()
                }
                if completed_tokens and completed_tokens.issubset(remote_tokens):
                    return {"ok": True, "state": "completed", "group": group}
            lifecycle = cls.service._target_record_lifecycle(
                work_type=work_type,
                notice_type=notice_type,
                target_record={"record_id": target_record_id, "display_fields": fields},
            )
            if not lifecycle.get("finished") and not lifecycle.get("active"):
                manager.cancel_group(
                    target_record_id, reason="target_inactive"
                )
                return {"ok": False, "state": "cancelled", "error": f"{label}通告已失效，工单附件上传已停止。"}
            if work_type == WORK_TYPE_MAINTENANCE:
                cls.service.ensure_maintenance_work_order_schema()
            elif work_type == WORK_TYPE_ADJUST:
                cls.service.ensure_adjust_work_order_schema()
            workbook = manager.build_execution_workbook(target_record_id)
            uploaded_by_hash = dict(group.get("uploaded_by_sha256") or {})
            step_attachment_tokens = dict(group.get("uploaded_step_attachment_by_sha256") or {})
            previous_generated_tokens = {
                str(token or "").strip()
                for token in (*uploaded_by_hash.values(), *step_attachment_tokens.values())
                if str(token or "").strip()
            }
            workbook_digest = str(workbook.get("sha256") or "").strip()
            workbook_name = str(workbook.get("name") or "轮巡操作流程.xlsx")
            workbook_token = (
                str(uploaded_by_hash.get(workbook_digest) or "").strip()
                if str(group.get("uploaded_workbook_name") or "") == workbook_name
                else ""
            )
            if not workbook_token:
                workbook_token = cls.service._upload_bitable_file(
                    file_path=str(workbook.get("path") or ""),
                    file_name=workbook_name,
                    app_token=str(config.app_token or ""),
                )
                uploaded_by_hash[workbook_digest] = workbook_token
                manager.mark_upload_progress(
                    target_record_id,
                    token_by_sha256=uploaded_by_hash,
                    workbook_name=workbook_name,
                )
            new_tokens = [workbook_token]
            for attachment in workbook.get("attachments") or []:
                digest = attachment["sha256"]
                file_token = str(step_attachment_tokens.get(digest) or "").strip()
                if not file_token:
                    file_token = cls.service._upload_bitable_file(
                        file_path=attachment["path"],
                        file_name=attachment["name"],
                        app_token=str(config.app_token or ""),
                    )
                    step_attachment_tokens[digest] = file_token
                    manager.mark_upload_progress(
                        target_record_id,
                        token_by_sha256=uploaded_by_hash,
                        workbook_name=workbook_name,
                        step_attachment_token_by_sha256=step_attachment_tokens,
                    )
                new_tokens.append(file_token)
            existing_tokens = cls._change_confirmation_attachment_tokens(
                fields.get(field_config["work_order_attachments"])
            )
            expected_tokens = list(
                dict.fromkeys(
                    [
                        token
                        for token in existing_tokens
                        if token not in previous_generated_tokens
                    ]
                    + new_tokens
                )
            )
            patch_fields = {
                field_config["work_order_attachments"]: [
                    {"file_token": token} for token in expected_tokens
                ]
            }
            ok_patch, patch_result = update_bitable_record_fields(
                target_record_id,
                notice_type,
                patch_fields,
            )
            if not ok_patch:
                raise PortalExternalError(str(patch_result or "工单附件写入失败。"))
            verified = False
            for attempt in range(3):
                ok_verify, verify_record = query_record_by_id(
                    target_record_id, notice_type
                )
                verify_fields = cls._change_confirmation_fields(verify_record)
                actual_tokens = cls._change_confirmation_attachment_tokens(
                    verify_fields.get(field_config["work_order_attachments"])
                )
                if ok_verify and set(new_tokens).issubset(actual_tokens):
                    verified = True
                    break
                if attempt < 2:
                    time.sleep(0.2 * (attempt + 1))
            if not verified:
                raise PortalExternalError("工单附件已提交，但目标表尚未确认写入。")
            completed = manager.mark_upload_result(
                target_record_id,
                success=True,
                file_tokens=new_tokens,
            )
            return {"ok": True, "state": "completed", "group": completed}
        except Exception as exc:
            with suppress(Exception):
                manager.mark_upload_result(
                    target_record_id,
                    success=False,
                    error=str(exc),
                )
            return {"ok": False, "state": "upload_pending", "error": str(exc)}
        finally:
            cls._release_event_operation_lock(lock_key, lock_owner)

    @classmethod
    def process_polling_work_order_uploads(cls) -> dict:
        processed = 0
        failed = 0
        errors: list[str] = []
        manager = cls.polling_work_orders()
        for group in manager.pending_bindings():
            cls._sync_polling_work_order_binding(group)
        for group in manager.open_groups():
            target_record_id = str(group.get("target_record_id") or "").strip()
            work_type = str(group.get("work_type") or WORK_TYPE_POLLING).strip()
            notice_type = cls._work_order_notice_type(group)
            if str(group.get("state") or "") in {"active", "completed"}:
                ok_read, record = query_record_by_id(
                    target_record_id, notice_type
                )
                if not ok_read and cls._remote_record_not_found(record):
                    manager.cancel_group(
                        target_record_id, reason="target_not_found"
                    )
                elif ok_read:
                    fields = cls._change_confirmation_fields(record)
                    lifecycle = cls.service._target_record_lifecycle(
                        work_type=work_type,
                        notice_type=notice_type,
                        target_record={
                            "record_id": target_record_id,
                            "display_fields": fields,
                        },
                    )
                    if lifecycle.get("finished") or not lifecycle.get("active"):
                        manager.cancel_group(
                            target_record_id, reason="target_terminal"
                        )
                continue
            result = cls.finalize_polling_work_order_group(target_record_id)
            processed += 1
            if not result.get("ok") and result.get("state") != "cancelled":
                failed += 1
                errors.append(str(result.get("error") or target_record_id))
        return {"processed": processed, "failed": failed, "errors": errors[:10]}

    @classmethod
    def _query_active_change_confirmation_record(
        cls,
        target_record_id: str,
        *, allow_recently_ended: bool = False, work_type: str = "",
    ) -> tuple[dict, dict]:
        work_type, notice_type = _ali_kind(cls, target_record_id, work_type=work_type)
        ok, result = query_record_by_id(target_record_id, notice_type)
        if not ok:
            if cls._remote_record_not_found(result):
                cls.stop_change_confirmation(target_record_id, reason="target_not_found")
                raise PortalNotFoundError("通告目标记录不存在。")
            raise PortalExternalError(f"读取通告目标记录失败：{result}")
        record = result if isinstance(result, dict) else {}
        if record.get("record_id") and record["record_id"] != target_record_id:
            raise PortalConflictError("截图任务与目标记录不一致，请重新核对。")
        fields = cls._change_confirmation_fields(record)
        if notice_type == NOTICE_TYPE_MAINTENANCE:
            if not requires_ali_confirmation(notice_type, fields):
                raise PortalConflictError(MAINTENANCE_ALI_SCOPE_ERROR)
            if cls._maintenance_ali_mirror(target_record_id, fields):
                raise PortalConflictError("变更同步的维保记录请在原通告上传并确认截图。")
        lifecycle = cls.service._target_record_lifecycle(
            work_type=work_type,
            notice_type=notice_type,
            target_record={"record_id": target_record_id, "display_fields": fields},
        )
        if allow_recently_ended:
            from .change_screenshot_cards import check_lifetime
            try:check_lifetime(lifecycle)
            except ValueError as exc:raise PortalConflictError(str(exc)) from None
            return record, fields
        if lifecycle.get("finished") or not lifecycle.get("active"):
            raise PortalConflictError("该通告已结束或未在进行中，不能增删截图。")
        return record, fields

    @classmethod
    def _authorize_change_confirmation_record(
        cls,
        fields: dict,
        *,
        allowed_scopes: list[str] | tuple[str, ...] | None,
        privileged: bool,
    ) -> list[str]:
        building_codes = cls.service._building_codes_from_value(fields.get("楼栋"))
        normalized_scopes = {
            cls.service._normalize_scope(scope)
            for scope in (allowed_scopes or [])
            if str(scope or "").strip()
        }
        if privileged or "ALL" in normalized_scopes or "CAMPUS" in normalized_scopes:
            return building_codes
        if building_codes and normalized_scopes.intersection(building_codes):
            return building_codes
        raise PortalError("当前账号无权操作该楼栋的阿里确认截图。")

    @classmethod
    def _patch_change_confirmation_projection(
        cls,
        target_record_id: str,
        *,
        screenshot_count: int,
        h_confirmed: bool,
        screenshot_items: list[dict] | None = None,
        fresh_for_today: bool | None = None,
    ) -> None:
        for row in cls.state_store.list_qt_active_items(include_deleted=False):
            payload = row.get("payload") if isinstance(row.get("payload"), dict) else {}
            if canonical_target_record_id(payload) != target_record_id:
                continue
            normalized_count = max(0, int(screenshot_count or 0))
            if (
                screenshot_items is None
                and int(payload.get("ali_confirmation_screenshot_count") or 0)
                == normalized_count
                and bool(payload.get("h_building_confirmed")) == bool(h_confirmed)
                and (
                    fresh_for_today is None
                    or bool(payload.get("ali_confirmation_fresh_for_today"))
                    == bool(fresh_for_today)
                )
            ):
                continue
            patched = dict(payload)
            patched["ali_confirmation_screenshot_count"] = normalized_count
            patched["h_building_confirmed"] = bool(h_confirmed)
            if fresh_for_today is not None:
                patched["ali_confirmation_fresh_for_today"] = bool(
                    fresh_for_today
                )
            if screenshot_items is not None:
                patched["ali_confirmation_images"] = copy.deepcopy(screenshot_items)
            section = str(row.get("section") or "other")
            sort_order = int(row.get("sort_order") or 0)
            cls.state_store.upsert_qt_active_item(
                patched,
                section=section,
                sort_order=sort_order,
                origin=str(row.get("origin") or "change_confirmation"),
                allow_revive=True,
            )
            cls.state_store.enqueue_outbox_event(
                "qt_action",
                {
                    "kind": "active_upsert",
                    "payload": {
                        "item": {
                            "active_item_id": str(row.get("active_item_id") or patched.get("active_item_id") or ""),
                            "record_id": target_record_id,
                            "notice_type": ALI_CONFIRMATION_TYPES.get(payload.get("work_type"), NOTICE_TYPE_CHANGE),
                            "section": section,
                            "sort_order": sort_order,
                            "origin": "change_confirmation",
                            "payload": patched,
                        },
                        "source": "change_confirmation",
                    },
                },
            )

    @classmethod
    def upload_change_confirmation_screenshot(
        cls,
        target_record_id: str,
        *,
        upload_id: str,
        local_image_id: str = "",
        work_type: str = "",
        actor_open_id: str,
        actor_name: str,
        allowed_scopes: list[str] | tuple[str, ...] | None,
        privileged: bool,
        ding_proof_id: str = "",
    ) -> dict:
        target_record_id = str(target_record_id or "").strip()
        upload_id = str(upload_id or "").strip()
        local_image_id = str(local_image_id or "").strip()
        if not target_record_id or is_local_record_id(target_record_id):
            raise PortalError("缺少有效的通告目标记录ID。")
        if not upload_id and not local_image_id:
            raise PortalError("请选择要上传的阿里确认截图。")
        query_options = {"work_type": work_type} if work_type else {}
        work_type, notice_type = _ali_kind(cls, target_record_id, work_type=work_type)
        lock_key, lock_owner, lock_error = cls._acquire_event_operation_lock(
            {"work_type": work_type, "notice_type": notice_type, "target_record_id": target_record_id},
            action_type="change_confirmation_upload",
            target_record_id=target_record_id,
        )
        if lock_error:
            raise PortalConflictError(lock_error)
        task: dict = {}
        try:
            record, fields = cls._query_active_change_confirmation_record(target_record_id, **query_options)
            building_codes = cls._authorize_change_confirmation_record(
                fields,
                allowed_scopes=allowed_scopes,
                privileged=privileged,
            )
            local_item = {}
            if local_image_id:
                local_item = cls.local_notice_images().get(local_image_id)
                if local_item.get("kind") != "ali" or local_item.get("work_type") not in (None, "", work_type):
                    raise PortalError("请选择当前通告的阿里确认截图。")
                bound_target = str(local_item.get("target_record_id") or "").strip()
                if bound_target and bound_target != target_record_id:
                    raise PortalError("本地截图与当前通告记录不一致。")
                if (
                    not privileged
                    and str(local_item.get("owner_open_id") or "").strip()
                    not in {"", str(actor_open_id or "").strip()}
                ):
                    raise PortalError("不能使用其他账号暂存的截图。")
                duplicate = cls.local_notice_images().find_written_duplicate(
                    target_record_id,
                    kind="ali",
                    sha256=str(local_item.get("sha256") or ""),
                    exclude_image_id=local_image_id,
                )
                if duplicate:
                    pending_image_id = local_image_id
                    local_image_id = str(
                        duplicate.get("local_image_id") or ""
                    ).strip()
                    local_item = duplicate
                    with suppress(Exception):
                        cls.local_notice_images().delete(pending_image_id)
            attachment = (
                cls.state_store.get_notice_upload_attachment(upload_id)
                if upload_id
                else None
            )
            if not attachment and local_image_id:
                try:
                    local_content, local_type, local_name = (
                        cls.local_notice_images().content(local_image_id)
                    )
                    attachment = {
                        "content": local_content,
                        "mime_type": local_type,
                        "file_name": local_name,
                    }
                except Exception:
                    attachment = None
            if not attachment:
                raise PortalError("截图已过期或不存在，请重新选择。")
            attachment_owner = str(attachment.get("open_id") or "").strip()
            if not privileged and attachment_owner and attachment_owner != str(actor_open_id or "").strip():
                raise PortalError("不能使用其他账号上传的截图。")
            content = bytes(attachment.get("content") or b"")
            if not content:
                raise PortalError("截图内容为空，请重新选择。")
            if not local_image_id:
                saved_local = cls.local_notice_images().save(
                    identity=f"{work_type}:{target_record_id}",
                    kind="ali",
                    content=content,
                    file_name=str(
                        attachment.get("file_name") or "ali_confirmation.png"
                    ).strip(),
                    mime_type=str(attachment.get("mime_type") or "image/png"),
                    owner_open_id=str(actor_open_id or ""),
                    scope=building_codes[0] if len(building_codes) == 1 else "CAMPUS",
                    target_record_id=target_record_id,
                    work_type=work_type,
                    building_codes=building_codes,
                )
                local_image_id = str(saved_local.get("local_image_id") or "").strip()
                local_item = cls.local_notice_images().get(local_image_id)
            current_tokens = cls._change_confirmation_attachment_tokens(
                fields.get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"])
            )
            file_token = str(local_item.get("feishu_file_token") or "").strip()
            if not file_token:
                ok_upload, upload_result = upload_media_to_feishu(
                    content,
                    file_name=str(
                        attachment.get("file_name") or "ali_confirmation.png"
                    ).strip(),
                )
                if not ok_upload or not str(upload_result or "").strip():
                    raise PortalExternalError(
                        str(upload_result or "阿里确认截图上传失败。")
                    )
                file_token = str(upload_result).strip()
            cls.local_notice_images().mark_feishu_uploaded(
                local_image_id,
                file_token=file_token,
                target_written=bool(
                    local_item.get("target_written") and file_token in current_tokens
                ),
                target_record_id=target_record_id,
                work_type=work_type,
                building_codes=building_codes,
            )
            expected_tokens = cls._merge_change_confirmation_tokens(
                current_tokens,
                [file_token],
            )
            newly_written = file_token not in current_tokens
            if ding_proof_id and newly_written and (
                current_tokens or cls._change_confirmation_checked(fields.get(ALI_CONFIRMATION_FIELDS['h_confirmation']))
            ):
                raise PortalConflictError('已存在其它许可凭证或确认结果，请人工核对。')
            verified_record = record
            verified_fields = fields
            if newly_written:
                ok_patch, patch_result = update_bitable_record_fields(
                    target_record_id,
                    notice_type,
                    {
                        ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"]: [
                            {"file_token": token} for token in expected_tokens
                        ],
                        ALI_CONFIRMATION_FIELDS["h_confirmation"]: False,
                    },
                )
                if not ok_patch:
                    raise PortalExternalError(
                        str(patch_result or "阿里确认截图写入失败。")
                    )
                verified_record = {}
                verified_fields = {}
                for attempt in range(3):
                    ok_verify, verify_result = query_record_by_id(
                        target_record_id, notice_type
                    )
                    if ok_verify and isinstance(verify_result, dict):
                        candidate_fields = cls._change_confirmation_fields(
                            verify_result
                        )
                        actual_tokens = cls._change_confirmation_attachment_tokens(
                            candidate_fields.get(
                                ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"]
                            )
                        )
                        if set(expected_tokens).issubset(
                            actual_tokens
                        ) and not cls._change_confirmation_checked(
                            candidate_fields.get(
                                ALI_CONFIRMATION_FIELDS["h_confirmation"]
                            )
                        ):
                            verified_record = verify_result
                            verified_fields = candidate_fields
                            break
                    if attempt < 2:
                        time.sleep(0.2 * (attempt + 1))
                if not verified_record:
                    raise PortalExternalError(
                        "截图已提交，但目标表尚未确认写入，请稍后重试。"
                    )
            if upload_id:
                cls.state_store.mark_notice_upload_attachment_used(upload_id)
            if local_image_id:
                cls.local_notice_images().mark_feishu_uploaded(
                    local_image_id,
                    file_token=file_token,
                    target_written=True,
                    target_record_id=target_record_id,
                    work_type=work_type,
                    building_codes=building_codes,
                )
            existing = cls.state_store.get_document(CHANGE_CONFIRMATION_NAMESPACE, target_record_id) or {}
            task = cls._change_confirmation_task_from_record(
                target_record_id,
                verified_record,
                existing=existing,
                work_type=work_type,
            )
            task.update(
                {
                    "screenshot_uploaded_at": (
                        time.time()
                        if newly_written
                        else float(existing.get("screenshot_uploaded_at") or 0)
                    ),
                    "screenshot_uploaded_by_open_id": str(actor_open_id or ""),
                    "screenshot_uploaded_by_name": str(actor_name or ""),
                    "last_error": "",
                }
            )
            if ding_proof_id:
                task['ding_proof_id'] = ding_proof_id
                task.pop('ai_pending_fingerprint', None)
            elif newly_written:
                task.pop('ding_proof_id', None)
                task["ai_pending_fingerprint"] = task["screenshot_fingerprint"]
            cls._put_change_confirmation_task(task)
            cls._patch_change_confirmation_projection(
                target_record_id,
                screenshot_count=cls._change_confirmation_attachment_count(verified_fields.get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"])),
                h_confirmed=cls._change_confirmation_checked(
                    verified_fields.get(ALI_CONFIRMATION_FIELDS["h_confirmation"])
                ),
                screenshot_items=verified_fields.get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"])
                if isinstance(verified_fields.get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"]), list)
                else [],
                fresh_for_today=(
                    True
                    if newly_written
                    else cls._change_confirmation_screenshot_is_fresh(task)
                ),
            )
        finally:
            cls._release_event_operation_lock(lock_key, lock_owner)
        return cls._with_change_confirmation_local_images(task)

    @classmethod
    def get_change_confirmation_screenshot_bytes(
        cls,
        target_record_id: str,
        *,
        file_token: str,
        allowed_scopes: list[str] | tuple[str, ...] | None,
        privileged: bool,
    ) -> tuple[bytes, str, str]:
        target_record_id = str(target_record_id or "").strip()
        file_token = str(file_token or "").strip()
        if not target_record_id or is_local_record_id(target_record_id) or not file_token:
            raise PortalNotFoundError("阿里确认截图不存在。")
        _record, fields = cls._query_active_change_confirmation_record(
            target_record_id, allow_recently_ended=True
        )
        cls._authorize_change_confirmation_record(
            fields,
            allowed_scopes=allowed_scopes,
            privileged=privileged,
        )
        attachments = fields.get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"])
        if not isinstance(attachments, list):
            attachments = [attachments] if isinstance(attachments, dict) else []
        attachment = next(
            (
                item
                for item in attachments
                if isinstance(item, dict)
                and str(item.get("file_token") or item.get("token") or "").strip() == file_token
            ),
            None,
        )
        if not attachment:
            raise PortalNotFoundError("阿里确认截图不存在或已被替换。")
        content, content_type = cls.service._download_mop_attachment(attachment)
        file_name = str(attachment.get("name") or attachment.get("file_name") or "ali_confirmation.png").strip()
        resolved_type = str(content_type or attachment.get("type") or attachment.get("mime_type") or "").split(";", 1)[0].strip()
        if not resolved_type.startswith("image/"):
            guessed_type = mimetypes.guess_type(file_name)[0] or ""
            resolved_type = guessed_type if guessed_type.startswith("image/") else "image/png"
        return content, resolved_type, file_name

    @classmethod
    def delete_change_confirmation_screenshot(
        cls,
        target_record_id: str,
        *,
        file_token: str = "",
        actor_open_id: str,
        actor_name: str,
        allowed_scopes: list[str] | tuple[str, ...] | None,
        privileged: bool,
    ) -> dict:
        target_record_id = str(target_record_id or "").strip()
        if not target_record_id or is_local_record_id(target_record_id):
            raise PortalError("缺少有效的通告目标记录ID。")
        work_type, notice_type = _ali_kind(cls, target_record_id)
        lock_key, lock_owner, lock_error = cls._acquire_event_operation_lock(
            {"work_type": work_type, "notice_type": notice_type, "target_record_id": target_record_id},
            action_type="change_confirmation_delete",
            target_record_id=target_record_id,
        )
        if lock_error:
            raise PortalConflictError(lock_error)
        try:
            record, fields = cls._query_active_change_confirmation_record(target_record_id)
            cls._authorize_change_confirmation_record(
                fields,
                allowed_scopes=allowed_scopes,
                privileged=privileged,
            )
            screenshot_field = ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"]
            confirmation_field = ALI_CONFIRMATION_FIELDS["h_confirmation"]
            file_token = str(file_token or "").strip()
            current_tokens = cls._change_confirmation_attachment_tokens(
                fields.get(screenshot_field)
            )
            if file_token and file_token not in current_tokens:
                raise PortalNotFoundError("阿里确认截图不存在或已被删除。")
            remaining_tokens = [
                token for token in current_tokens if not file_token or token != file_token
            ]
            if cls._change_confirmation_attachment_count(fields.get(screenshot_field)) or cls._change_confirmation_checked(fields.get(confirmation_field)):
                ok_patch, patch_result = update_bitable_record_fields(
                    target_record_id,
                    notice_type,
                    {
                        screenshot_field: [
                            {"file_token": token} for token in remaining_tokens
                        ],
                        confirmation_field: False,
                    },
                )
                if not ok_patch:
                    raise PortalExternalError(str(patch_result or "阿里确认截图删除失败。"))
                verified = False
                for attempt in range(3):
                    ok_verify, verify_result = query_record_by_id(target_record_id, notice_type)
                    verify_fields = (
                        cls._change_confirmation_fields(verify_result)
                        if ok_verify and isinstance(verify_result, dict)
                        else {}
                    )
                    actual_tokens = cls._change_confirmation_attachment_tokens(
                        verify_fields.get(screenshot_field)
                    )
                    if (
                        ok_verify
                        and set(remaining_tokens).issubset(actual_tokens)
                        and (
                            file_token not in actual_tokens
                            if file_token
                            else not actual_tokens
                        )
                        and not cls._change_confirmation_checked(
                            verify_fields.get(confirmation_field)
                        )
                    ):
                        fields = verify_fields
                        record = verify_result
                        verified = True
                        break
                    if attempt < 2:
                        time.sleep(0.2 * (attempt + 1))
                if not verified:
                    raise PortalExternalError("截图删除已提交，但目标表尚未确认，请稍后重试。")
            existing = cls.state_store.get_document(CHANGE_CONFIRMATION_NAMESPACE, target_record_id) or {}
            now = time.time()
            task = cls._change_confirmation_task_from_record(
                target_record_id,
                record,
                existing=existing,
                now=now,
                preserve_verified_screenshot_on_empty=False,
                work_type=work_type,
            )
            task.update(
                {
                    "screenshot_deleted_at": now,
                    "screenshot_deleted_by_open_id": str(actor_open_id or ""),
                    "screenshot_deleted_by_name": str(actor_name or ""),
                    "next_reminder_at": now + CHANGE_CONFIRMATION_REMINDER_SECONDS,
                    "last_error": "",
                }
            )
            cls._put_change_confirmation_task(task)
            cls._patch_change_confirmation_projection(
                target_record_id,
                screenshot_count=int(task.get("screenshot_count") or 0),
                h_confirmed=False,
                screenshot_items=list(task.get("screenshot_items") or []),
                fresh_for_today=False,
            )
            return task
        finally:
            cls._release_event_operation_lock(lock_key, lock_owner)

    @classmethod
    def confirm_change_confirmation(
        cls,
        target_record_id: str,
        *,
        actor_open_id: str,
        actor_name: str,
        expected_fingerprint: str | None = None,
        expected_work_type: str | None = None,
        allow_recently_ended: bool = False,
    ) -> dict:
        target_record_id = str(target_record_id or "").strip()
        if not target_record_id or is_local_record_id(target_record_id):
            raise PortalError("缺少有效的通告目标记录ID。")
        work_type, notice_type = _ali_kind(cls, target_record_id)
        lock_key, lock_owner, lock_error = cls._acquire_event_operation_lock(
            {"work_type": work_type, "notice_type": notice_type, "target_record_id": target_record_id},
            action_type="change_confirmation_confirm",
            target_record_id=target_record_id,
        )
        if lock_error:
            raise PortalConflictError(lock_error)
        try:
            # Old cards refer exclusively to changes. Never follow a token to another table.
            if (expected_work_type and work_type != expected_work_type) or _ali_kind(cls, target_record_id)[0] != work_type:
                raise PortalConflictError("确认卡与当前通告类型不一致，请重新核对。")
            return PortalRuntime._confirm_ali_locked(
                cls, target_record_id, notice_type, actor_open_id, actor_name,
                expected_fingerprint, allow_recently_ended or bool(
                    (cls.state_store.get_document(CHANGE_CONFIRMATION_NAMESPACE, target_record_id) or {}).get("review_after_end")
                )
            )
        finally:
            cls._release_event_operation_lock(lock_key, lock_owner)

    @staticmethod
    def _confirm_ali_locked(cls, target_record_id, notice_type, actor_open_id, actor_name,
                            expected_fingerprint, allow_recently_ended, *, auto_task=None):
        record, fields = (cls._query_active_change_confirmation_record(target_record_id, allow_recently_ended=True)
                          if allow_recently_ended else cls._query_active_change_confirmation_record(target_record_id))
        if expected_fingerprint is not None and expected_fingerprint != cls._change_confirmation_fingerprint(fields.get(ALI_CONFIRMATION_FIELDS['ali_confirmation_snapshot'])):
            raise PortalConflictError('截图已变更，请查看最新卡片或打开灯塔重新核对。')
        if auto_task:
            current = cls._change_confirmation_task_from_record(target_record_id, record, existing=auto_task)
            if (not fields.get(get_field_config(notice_type)["title"]) or not fields.get("楼栋")
                    or current["state"] != "awaiting_confirmation"
                    or any(current[k] != auto_task[k] for k in ("title", "building_codes", "started_at", "target_status"))):
                raise PortalConflictError("通告信息已变化，需重新核对。")
        screenshot_count = cls._change_confirmation_attachment_count(fields.get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"]))
        if not screenshot_count:
            raise PortalConflictError("尚未上传阿里确认截图，不能确认。")
        if not cls._change_confirmation_checked(fields.get(ALI_CONFIRMATION_FIELDS["h_confirmation"])):
            ok_patch, patch_result = update_bitable_record_fields(
                target_record_id,
                notice_type,
                {ALI_CONFIRMATION_FIELDS["h_confirmation"]: True},
            )
            if not ok_patch:
                raise PortalExternalError(str(patch_result or "H楼确认写入失败。"))
            verified = False
            for attempt in range(3):
                ok_verify, verify_result = query_record_by_id(
                    target_record_id,
                    notice_type,
                )
                verify_fields = (
                    cls._change_confirmation_fields(verify_result)
                    if ok_verify and isinstance(verify_result, dict)
                    else {}
                )
                if cls._change_confirmation_checked(
                    verify_fields.get(ALI_CONFIRMATION_FIELDS["h_confirmation"])
                ):
                    if (expected_fingerprint is not None and expected_fingerprint !=
                            cls._change_confirmation_fingerprint(verify_fields.get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"]))):
                        raise PortalConflictError("截图已变更，请核对最新截图。")
                    fields = verify_fields
                    record = verify_result
                    verified = True
                    break
                if attempt < 2:
                    time.sleep(0.2 * (attempt + 1))
            if not verified:
                raise PortalExternalError("H楼确认已提交，但目标表尚未确认写入，请稍后重试。")
        existing = cls.state_store.get_document(CHANGE_CONFIRMATION_NAMESPACE, target_record_id) or {}
        task = cls._change_confirmation_task_from_record(
            target_record_id,
            record,
            existing=existing,
        )
        if auto_task:
            task["ai_review"] = {**auto_task["ai_review"], "status": "approved"}
        if task.get('ding_proof_id') and actor_name == '钉钉引用回复核验':
            task['confirmation_method'] = 'dingtalk_reply'
        else:
            task.setdefault("confirmation_method", "ai" if auto_task else "manual")
        task.update(
            {
                "confirmed_at": float(existing.get("confirmed_at") or time.time()),
                "confirmed_by_open_id": str(existing.get("confirmed_by_open_id") or actor_open_id or ""),
                "confirmed_by_name": str(existing.get("confirmed_by_name") or actor_name or ""),
                "last_error": "",
            }
        )
        cls._put_change_confirmation_task(task)
        cls._patch_change_confirmation_projection(
            target_record_id,
            screenshot_count=screenshot_count,
            h_confirmed=True,
            fresh_for_today=cls._change_confirmation_screenshot_is_fresh(
                task
            ),
        )
        return task



    @staticmethod
    def _bounded_int(value, default: int, minimum: int, maximum: int) -> int:
        try:
            number = int(value)
        except Exception:
            number = int(default)
        return max(int(minimum), min(int(maximum), number))

    @staticmethod
    def _bounded_float(value, default: float, minimum: float, maximum: float) -> float:
        try:
            number = float(value)
        except Exception:
            number = float(default)
        return max(float(minimum), min(float(maximum), number))

    @classmethod
    def runtime_limits(cls) -> dict:
        return {
            "message_worker_count": int(cls.message_worker_count or 0),
            "message_batch_wait_seconds": float(
                getattr(cls, "message_batch_wait_seconds", 1.2)
            ),
            "message_batch_max_jobs": int(getattr(cls, "message_batch_max_jobs", 20)),
            "qt_items_per_tick": 1,
            "qt_tick_interval_ms": int(getattr(cls, "qt_action_interval_ms", 250) or 250),
            "upload_seconds_per_record": float(getattr(cls, "upload_seconds_per_record", 2.0)),
            "upload_batch_wait_seconds": float(getattr(cls, "upload_batch_wait_seconds", 30.0)),
            "upload_batch_max_records": int(getattr(cls, "upload_batch_max_records", 5)),
            "source_refresh_minutes": 30,
            "frontend_snapshot_refresh_minutes": 10,
            "source_refresh_defer_when_busy": bool(
                getattr(cls, "source_refresh_defer_when_busy", True)
            ),
        }

    @classmethod
    def apply_runtime_settings(cls) -> dict:
        try:
            settings = cls.state_store.get_settings() or {}
        except Exception:
            settings = {}
        low_performance = (
            str(settings.get("lan_low_performance_mode") or "").strip() in {"1", "true", "是", "开启"}
            or os.environ.get("CLIPFLOW_LOW_PERFORMANCE_MODE") == "1"
        )
        cls.message_worker_count = cls._bounded_int(
            settings.get("lan_message_worker_count"),
            5,
            1,
            5,
        )
        cls.message_batch_wait_seconds = cls._bounded_float(
            settings.get("lan_message_batch_wait_seconds"),
            1.2,
            0.0,
            5.0,
        )
        cls.message_batch_max_jobs = cls._bounded_int(
            settings.get("lan_message_batch_max_jobs"),
            20,
            1,
            100,
        )
        cls.upload_seconds_per_record = cls._bounded_float(
            settings.get("lan_upload_seconds_per_record"),
            5.0 if low_performance else 2.0,
            0.5,
            10.0,
        )
        cls.upload_batch_wait_seconds = cls._bounded_float(
            settings.get("lan_upload_batch_wait_seconds"),
            30.0,
            1.0,
            30.0,
        )
        cls.upload_batch_max_records = cls._bounded_int(
            settings.get("lan_upload_batch_max_records"),
            100,
            1,
            100,
        )
        cls.qt_action_interval_ms = cls._bounded_int(
            settings.get("lan_qt_action_interval_ms"),
            500 if low_performance else 250,
            100,
            3000,
        )
        cls.source_refresh_defer_when_busy = (
            str(settings.get("lan_source_refresh_defer_when_busy") or "").strip()
            not in {"0", "false", "否", "关闭"}
        )
        return cls.runtime_limits()

    @classmethod
    def runtime_pressure(cls, *, runtime_counts=None) -> dict:
        message_queue_size = 0
        qt_queue_size = 0
        upload_wait_size = 0
        if runtime_counts is None:
            try:
                runtime_counts = cls.state_store.runtime_queue_details()
            except Exception:
                runtime_counts = {}
        queued_due = 0
        processing_active = 0
        for details in (runtime_counts or {}).values():
            if not isinstance(details, dict):
                continue
            queued_due += int(details.get("queued_due") or 0)
            processing_active += int(details.get("processing_active") or 0)
        message_details = (runtime_counts or {}).get("message")
        if isinstance(message_details, dict):
            message_queue_size = int(message_details.get("queued_due") or 0) + int(
                message_details.get("queued_future") or 0
            )
        qt_details = (runtime_counts or {}).get("qt_action")
        if isinstance(qt_details, dict):
            qt_queue_size = int(qt_details.get("queued_due") or 0) + int(
                qt_details.get("queued_future") or 0
            )
        upload_wait_details = (runtime_counts or {}).get("upload_wait")
        if isinstance(upload_wait_details, dict):
            upload_wait_size = int(upload_wait_details.get("queued_due") or 0) + int(
                upload_wait_details.get("queued_future") or 0
            ) + int(upload_wait_details.get("processing_active") or 0)
        active_jobs = 0
        try:
            with cls.service._jobs_lock:
                for job in cls.service._jobs.values():
                    if str((job or {}).get("phase") or "") not in {"success", "failed"}:
                        active_jobs += 1
        except Exception:
            active_jobs = 0
        busy = any(
            value > 0
            for value in (
                message_queue_size,
                qt_queue_size,
                upload_wait_size,
                queued_due,
                processing_active,
                active_jobs,
            )
        )
        return {
            "busy": bool(busy),
            "message_queue_size": message_queue_size,
            "qt_queue_size": qt_queue_size,
            "upload_wait_size": upload_wait_size,
            "runtime_queue_due": queued_due,
            "runtime_queue_processing": processing_active,
            "active_jobs": active_jobs,
        }

    @classmethod
    def should_defer_source_refresh(cls) -> bool:
        if not bool(getattr(cls, "source_refresh_defer_when_busy", True)):
            return False
        return bool(cls.runtime_pressure().get("busy"))

    @staticmethod
    def _is_client_disconnect(exc: BaseException) -> bool:
        if isinstance(exc, (BrokenPipeError, ConnectionAbortedError, ConnectionResetError)):
            return True
        return isinstance(exc, OSError) and getattr(exc, "winerror", None) in CLIENT_DISCONNECT_WINERRORS

    def _write_response(self, status: int, headers: dict[str, str], body: bytes) -> None:
        try:
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except OSError as exc:
            if not self._is_client_disconnect(exc):
                raise

    def _send_json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self._write_response(
            status,
            {
                "Content-Type": "application/json; charset=utf-8",
                "Cache-Control": "no-store",
            },
            body,
        )

    @classmethod
    def _with_runtime_warnings(cls, payload: dict) -> dict:
        if cls.last_ongoing_error and isinstance(payload, dict):
            warnings = payload.setdefault("warnings", [])
            if isinstance(warnings, list) and cls.last_ongoing_error not in warnings:
                warnings.append(cls.last_ongoing_error)
        return payload

    def _send_html(self, path: Path) -> None:
        body = path.read_bytes()
        self._write_response(
            HTTPStatus.OK,
            {"Content-Type": "text/html; charset=utf-8"},
            body,
        )

    def _send_static_file(self, path: Path) -> None:
        resolved = path.resolve()
        allowed = False
        for static_root in portal_static_roots():
            try:
                resolved.relative_to(static_root)
                allowed = True
                break
            except ValueError:
                continue
        if not allowed:
            return self._send_json(404, {"ok": False, "error": "Not Found"})
        if not resolved.is_file():
            return self._send_json(404, {"ok": False, "error": "Not Found"})
        body = resolved.read_bytes()
        content_type = {".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8",
                        ".json": "application/json", ".html": "text/html; charset=utf-8"}.get(resolved.suffix.lower()) \
            or mimetypes.guess_type(str(resolved))[0] or "application/octet-stream"
        self._write_response(
            HTTPStatus.OK,
            {
                "Content-Type": content_type,
                "Cache-Control": "no-store" if resolved.suffix.lower() == ".html" or resolved.name == "entry.json"
                                 else "no-cache" if resolved.name == "page-navigation.css" else "public, max-age=86400",
            },
            body,
        )

    def _read_json_body(self, *, max_bytes: int | None = None) -> dict:
        raw_length = self.headers.get("Content-Length", "0") or "0"
        try:
            length = int(raw_length)
        except ValueError as exc:
            raise ValueError("请求体长度无效。") from exc
        if length < 0:
            raise ValueError("请求体长度无效。")
        limit = int(max_bytes or MAX_JSON_BODY_BYTES)
        if length > limit:
            raise ValueError("请求体过大，请减少粘贴内容后重试。")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            payload = json.loads(raw.decode("utf-8"))
        except UnicodeDecodeError as exc:
            raise ValueError("请求体必须是 UTF-8 JSON。") from exc
        if not isinstance(payload, dict):
            raise ValueError("请求体必须是 JSON 对象。")
        return payload

    def _cookie_value(self, name: str) -> str:
        raw_cookie = self.headers.get("Cookie", "") or ""
        prefix = f"{name}="
        for part in raw_cookie.split(";"):
            text = part.strip()
            if text.startswith(prefix):
                return text[len(prefix) :]
        return ""

    def _current_session(self) -> dict | None:
        return PortalRuntime.auth_manager.get_session(
            self._cookie_value(AUTH_COOKIE_NAME)
        )

    def _fallback_request_host(self) -> str:
        host, port = self.server.server_address[:2]
        host = str(host or "127.0.0.1")
        if host in {"0.0.0.0", "::"}:
            host = "127.0.0.1"
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        return f"{host}:{port}"

    @staticmethod
    def _safe_proto_value(raw_proto: str) -> str:
        proto = str(raw_proto or "http").split(",", 1)[0].strip().lower()
        return proto if proto in {"http", "https"} else "http"

    @staticmethod
    def _safe_host_value(raw_host: str, fallback: str) -> str:
        text = str(raw_host or "").strip()
        if (
            not text
            or "@" in text
            or any(ch.isspace() for ch in text)
            or any(ch in text for ch in "/\\")
            or any(ord(ch) < 32 for ch in text)
        ):
            return fallback
        try:
            parsed = urlparse(f"http://{text}")
            if not parsed.hostname:
                return fallback
            if parsed.hostname in {"0.0.0.0", "::"}:
                return fallback
            _ = parsed.port
        except ValueError:
            return fallback
        return parsed.netloc or fallback

    def _request_base_url(self) -> str:
        host = self._safe_host_value(
            self.headers.get("Host", ""),
            self._fallback_request_host(),
        )
        proto = self._safe_proto_value(self.headers.get("X-Forwarded-Proto", "http"))
        return f"{proto}://{host}"

    def _request_target(self) -> str:
        target = self.path or "/"
        if not target.startswith("/"):
            return "/"
        return target

    def _send_redirect(self, location: str, *, set_cookie: str = "") -> None:
        headers = {"Location": location}
        if set_cookie:
            headers["Set-Cookie"] = set_cookie
        self._write_response(302, headers, b"")

    def _redirect_root_oauth_callback(self, parsed) -> bool:
        if parsed.path != "/":
            return False
        qs = parse_qs(parsed.query)
        code = (qs.get("code") or [""])[0]
        state = (qs.get("state") or [""])[0]
        if not code or not state:
            return False
        sanitized_query = {
            key: value
            for key, value in qs.items()
            if key not in {"code", "state"}
        }
        sanitized = "/"
        if sanitized_query:
            sanitized = f"/?{urlencode(sanitized_query, doseq=True)}"
        if self._current_session() is not None:
            self._send_redirect(sanitized)
            return True
        redirect_uri = f"{self._request_base_url()}/api/auth/feishu/callback"
        try:
            session_id, next_path = PortalRuntime.auth_manager.complete_login(
                code=code,
                state=state,
                redirect_uri=redirect_uri,
            )
        except PortalError as exc:
            self._send_html_message(400, "飞书登录失败", PortalAuthManager.public_login_error(exc))
            return True
        self._send_redirect(
            next_path or sanitized,
            set_cookie=PortalRuntime.auth_manager.cookie_header(session_id),
        )
        return True

    def _send_html_message(self, status: int, title: str, message: str) -> None:
        body = (
            "<!doctype html><html lang=\"zh-CN\"><head><meta charset=\"utf-8\">"
            "<meta name=\"viewport\" content=\"width=device-width,initial-scale=1,viewport-fit=cover\">"
            f"<title>{html.escape(title)}</title><link rel=\"stylesheet\" href=\"/assets/page-navigation.css\"><style>*{{box-sizing:border-box}}body{{margin:0;min-height:100dvh;display:grid;place-items:center;padding:16px;background:#eef5ff;color:#0c244d;font-family:'Microsoft YaHei',Arial,sans-serif}}main{{width:min(480px,100%);border:1px solid #d8e5f7;border-radius:18px;padding:24px;background:#fff;box-shadow:0 18px 48px rgba(15,73,153,.14)}}h2{{margin:0;font-size:22px}}p{{margin:14px 0;color:#5b6f8b;line-height:1.65;overflow-wrap:anywhere}}a{{display:inline-flex;min-height:44px;align-items:center;justify-content:center;border-radius:12px;padding:0 18px;background:#155fff;color:#fff;text-decoration:none;font-weight:800}}</style></head><body class=\"page-message\"><header id=\"page-navigation\" class=\"page-navigation-standalone\"><div id=\"page-back-slot\"><a class=\"vnet-back-button\" href=\"/\" aria-label=\"返回\" title=\"返回\"><span aria-hidden=\"true\">&#8592;</span>返回</a></div></header><main>"
            f"<h2>{html.escape(title)}</h2><p>{html.escape(message)}</p>"
            "</main></body></html>"
        ).encode("utf-8")
        self._write_response(
            status,
            {"Content-Type": "text/html; charset=utf-8"},
            body,
        )

    def _send_signature_usage_confirmation_page(
        self,
        *,
        token: str,
        data: dict,
        result_message: str = "",
    ) -> None:
        payload = data.get("payload") if isinstance(data.get("payload"), dict) else {}
        status = str(data.get("status") or "pending")
        signer_name = str(data.get("signer_name") or "签名人员")
        role_text = str(payload.get("role_text") or "")
        if not role_text:
            role_text = "维护审核人" if str(data.get("role") or "") == "auditor" else "维护实施人"
        notice_title = str(payload.get("notice_title") or "未命名维保通告")
        mop_attachment_name = str(payload.get("mop_attachment_name") or "当前选中附件")
        requested_by = str(data.get("requested_by_name") or "未知操作人")
        requested_by_openid = str(data.get("requested_by_openid") or "")
        operator_text = requested_by
        if requested_by_openid:
            operator_text = f"{requested_by}（{requested_by_openid}）"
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
        body = f"""<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>MOP签名使用确认</title>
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
    dl {{ display: grid; gap: 12px; margin: 0; padding: 0; }}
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
<body>
  <main class="card">
    <span class="badge">MOP签名使用确认</span>
    <h1>是否允许本次使用你的已保存签名？</h1>
    {result_html}
    <div class="status {html.escape(status_class, quote=True)}">{html.escape(status_label)}</div>
    <dl>
      <div class="row"><dt>签名人员</dt><dd>{html.escape(signer_name)}</dd></div>
      <div class="row"><dt>签名角色</dt><dd>{html.escape(role_text)}</dd></div>
      <div class="row"><dt>维护通告</dt><dd>{html.escape(notice_title)}</dd></div>
      <div class="row"><dt>MOP附件</dt><dd>{html.escape(mop_attachment_name)}</dd></div>
      <div class="row"><dt>操作人</dt><dd>{html.escape(operator_text)}</dd></div>
    </dl>
    {action_html}
  </main>
</body>
</html>""".encode("utf-8")
        self._write_response(
            200,
            {"Content-Type": "text/html; charset=utf-8"},
            body,
        )

    def _require_auth(self) -> dict | None:
        session = self._current_session()
        if session is not None:
            return session
        return None

    def _require_auth_json(self) -> dict | None:
        session = self._require_auth()
        if session is not None:
            return session
        self._send_json(
            401,
            {
                "ok": False,
                "error": "请先使用飞书扫码登录。",
                "auth_required": True,
            },
        )
        return None

    def _require_admin_json(self, session: dict) -> bool:
        if PortalRuntime.auth_manager.is_admin(session):
            return True
        self._send_json(403, {"ok": False, "error": "只有管理员可以执行该操作。"})
        return False

    def _authorized_scope_or_error(self, session: dict, scope: str) -> str:
        normalized = PortalRuntime.auth_manager.normalize_scope(scope)
        if not PortalRuntime.auth_manager.scope_allowed(session, normalized):
            raise PortalError(
                f"当前飞书账号无权访问 {PortalRuntime.auth_manager.scope_label(normalized)}。"
            )
        return normalized

    def _with_auth_context(self, payload: dict, session: dict) -> dict:
        if not isinstance(payload, dict):
            return payload
        result = dict(payload)
        result["auth"] = PortalRuntime.auth_manager.public_status(
            session,
            next_path=self._request_target(),
            redirect_uri=f"{self._request_base_url()}/api/auth/feishu/callback",
        )
        scope_options = result.get("scope_options")
        if isinstance(scope_options, list):
            result["scope_options"] = PortalRuntime.auth_manager.filter_scope_options(
                scope_options, session
            )
        return result

    def _job_visible_to_session(self, job: dict, session: dict) -> bool:
        if PortalRuntime.auth_manager.is_admin(session):
            return True
        open_id = str((session.get("user") or {}).get("open_id") or "")
        request = job.get("request") if isinstance(job.get("request"), dict) else {}
        return bool(open_id and str(request.get("_auth_open_id") or "") == open_id)

    @classmethod
    def clear_payload_cache(cls) -> None:
        with cls.payload_cache_lock:
            cls.payload_cache_generation += 1
            cls.payload_cache.clear()
            for request in cls.payload_cache_inflight.values():
                request.cancel()
            cls.payload_cache_inflight.clear()
            cls.payload_cache_inflight_started.clear()

    @classmethod
    def restore_live_portal_active_items(cls) -> dict:
        source_result: dict = {}
        try:
            source_result = cls.service.reconcile_source_ongoing_items()
        except Exception as exc:
            log_warning(f"源表未结束通告对账失败: {exc}")
        try:
            result = cls.state_store.restore_live_portal_qt_active_items()
        except Exception as exc:
            log_warning(f"网页进行中通告自愈失败: {exc}")
            return {"restored": 0, "items": [], "error": str(exc)}
        items = [
            item
            for item in (result.get("items") or [])
            if isinstance(item, dict)
        ]
        source_changed = bool(
            source_result.get("upserted") or source_result.get("removed")
        )
        result["source_reconcile"] = source_result
        if not items and not source_changed:
            return result
        for item in items:
            try:
                cls.state_store.enqueue_outbox_event(
                    "qt_action",
                    {
                        "kind": "active_upsert",
                        "payload": {
                            "item": item,
                            "source": "portal_active_repair",
                        },
                    },
                )
            except Exception as exc:
                log_warning(
                    "恢复的网页进行中通告通知 Qt 失败: "
                    f"active_item_id={item.get('active_item_id')}, error={exc}"
                )
        cls.clear_payload_cache()
        try:
            cls.service._touch_state_cache_version()
        except Exception:
            pass
        return result

    @classmethod
    def _projection_record(cls, payload, record_id, notice_type, operation_id="", *, allow_accepted=False):
        fields = payload.get("_accepted_target_fields") or {}
        accepted_at = float(payload.get("_accepted_target_at") or 0)
        # Persisted write results describe that attempt, not the current cloud lifecycle.
        if allow_accepted and fields and accepted_at:
            newer = any(
                item.get("operation_id") != operation_id
                and float(item.get("updated_at") or 0) > accepted_at
                and item.get("status") in {"executing", "remote_written", "verified", "completed"}
                for item in cls.state_store.list_notice_remote_operations_for_target(record_id)
            )
            if not newer:
                return True, {"record_id": record_id, "fields": fields}
        return query_record_by_id(record_id, notice_type)

    @classmethod
    def _stage_source_end_sync(cls, payload, record_id, notice_type, *, awaiting_target=False, start_only=False):
        source_id = canonical_source_record_id(payload)
        work_type = str(payload.get("source_work_type") or payload.get("converted_from_work_type") or payload.get("work_type") or "")
        if work_type not in {WORK_TYPE_MAINTENANCE, WORK_TYPE_CHANGE} or not source_id or source_id == record_id or is_local_record_id(source_id):
            return '', {}
        if start_only and (not record_id or is_local_record_id(record_id)
                           or not MaintenancePortalService.notice_source_uses_actual_start(cls.service, payload)):
            return '', {}
        from .notice_actions import CURRENT_NOTICE_JOB
        job_id = str(CURRENT_NOTICE_JOB.get() or payload.get('job_id') or '')
        operation_id = str(payload.get('_remote_operation_id') or payload.get('operation_id') or job_id)
        identity = [source_id, record_id, work_type, operation_id]
        if start_only:
            identity.append('actual_start')
        recovery_id = hashlib.sha256(json.dumps(identity).encode()).hexdigest()
        document = cls.state_store.get_document('notice_source_recovery', recovery_id)
        if document:
            return recovery_id, document
        job = (cls.service.get_job(job_id) or {}) if job_id else {}
        if not job or record_id not in {job.get('remote_record_id'), job.get('target_record_id'), canonical_target_record_id(job.get('prepared') or {})}:
            job_id = ''
        saved = {key: copy.deepcopy(payload[key]) for key in (
            'work_type', 'source_work_type', 'converted_from_work_type', 'source_app_token', 'source_table_id',
            'scope', 'active_item_id', 'end_time', 'ended_at', '_auth_open_id', '_topic_delegation_id') if key in payload}
        period = payload.get('_source_period')
        if not isinstance(period, dict):
            period = cls.service.notice_source_period_snapshot(payload, use_local=start_only and work_type == WORK_TYPE_CHANGE)
        saved.update(source_record_id=source_id, target_record_id=record_id, notice_type=notice_type,
                     _source_period=copy.deepcopy(period),
                     _source_recovery_id=recovery_id, _source_job_id=job_id, idempotency_key=recovery_id)
        if CURRENT_NOTICE_JOB.get():
            saved['_admin_notice_job_id'] = CURRENT_NOTICE_JOB.get()
        if start_only:
            saved['_source_actual_start_only'] = True
            if payload.get('_source_binding_actor'):
                saved['_source_binding_actor'] = payload['_source_binding_actor']
        document = {'created_at': time.time(), 'state': 'awaiting_target' if awaiting_target else 'staging_pending',
                    'reason': '关联源表实际开始时间待核验。' if start_only else '关联源表结束状态待核验。',
                    'source_record_id': source_id, 'target_record_id': record_id,
                    'job_id': job_id, 'operation_id': operation_id, 'next_check_at': 0, 'payload': saved}
        # Save the immutable intent before the cloud end write / outbox insert.
        cls.state_store.put_document('notice_source_recovery', recovery_id, document)
        if job_id:
            cls.service.set_notice_followup(job_id, 'source_sync', document['state'], '')
        return recovery_id, document

    @classmethod
    def _enqueue_source_end_intent(cls, recovery_id, document):
        reason = '关联源表实际开始时间待核验。' if document['payload'].get('_source_actual_start_only') else '关联源表结束状态待核验。'
        pending = {**document, 'state': 'pending', 'reason': reason, 'next_check_at': 0}
        pending['outbox_id'] = cls.state_store.enqueue_outbox_event('notice_source_finalize', document['payload'],
            documents={('notice_source_recovery', recovery_id): pending})
        cls.state_store.put_document('notice_source_recovery', recovery_id, pending)
        return pending

    @classmethod
    def _queue_source_end_sync(cls, payload, record_id, notice_type, *, start_only=False):
        try:
            recovery_id, document = cls._stage_source_end_sync(payload, record_id, notice_type, start_only=start_only)
            if not recovery_id or document.get('state') in {'done', 'superseded'}:
                return ''
            try:
                document = cls._enqueue_source_end_intent(recovery_id, document)
            except Exception as exc:
                document.update(state='staging_pending', next_check_at=time.time() + 60)
                cls._source_sync_result(document['payload'], document, 'staging_pending',
                    '原源表同步快照已保存，入队暂未完成，后台将仅恢复入队：' + str(exc))
                return '关联源表的实际时间待同步，后台将恢复原任务。' if start_only else '通告已结束，原源表同步快照已保存，后台等待恢复入队。'
            cls._source_sync_result(document['payload'], document, 'pending', document['reason'])
            return '关联源表的实际开始时间正在后台同步。' if start_only else '通告已结束，关联事项正在后台同步。'
        except Exception as exc:
            log_warning(f"通告源表同步任务暂未保存: {record_id}: {exc}")
            return '关联源表的实际时间同步暂未提交，请刷新核验。' if start_only else '通告已结束，关联事项同步暂未提交，请刷新核验。'

    @classmethod
    def _resume_source_end_staging(cls):
        due = sorted((item for item in cls.state_store.list_documents('notice_source_recovery')
                      if item['payload'].get('state') in {'awaiting_target', 'staging_pending'}
                      and float(item['payload'].get('next_check_at') or 0) <= time.time()),
                     key=lambda item: float(item['payload'].get('next_check_at') or 0))
        for item in due[:3]:
            document = item['payload']
            if document.get('state') == 'awaiting_target':
                operation = (cls.state_store.get_notice_remote_operation(document['operation_id']) or {}) if document.get('operation_id') else {}
                job = (cls.service.get_job(document['job_id']) or {}) if document.get('job_id') else {}
                if operation.get('status') not in {'remote_written', 'verified', 'completed'} and job.get('phase') != 'success':
                    document['next_check_at'] = time.time() + 60
                    confirmed = False
                    if time.time() - float(document.get('created_at') or time.time()) >= 180:
                        try:
                            ok, record = query_record_by_id(document['target_record_id'], document['payload']['notice_type'])
                            fields = record.get('fields') if ok and isinstance(record, dict) else None
                            confirmed = bool(fields and cls.service._target_record_lifecycle(
                                work_type=document['payload'].get('work_type', ''), notice_type=document['payload']['notice_type'],
                                target_record={'record_id': document['target_record_id'], 'display_fields': fields}).get('finished'))
                        except Exception as exc:
                            document['reason'] = '原目标结束结果仍待只读核验：' + str(exc)
                    if not confirmed:
                        cls.state_store.put_document('notice_source_recovery', item['key'], document)
                        continue
            try:
                pending = cls._enqueue_source_end_intent(item['key'], document)
                cls._source_sync_result(pending['payload'], pending, 'pending', pending['reason'])
            except Exception as exc:
                document['next_check_at'] = time.time() + 60
                cls._source_sync_result(document['payload'], document, 'staging_pending', '原源表同步快照保留，等待恢复入队：' + str(exc))

    @classmethod
    def _source_end_payload(cls, payload, fields, notice_type):
        config = get_field_config(notice_type)
        value = fields.get(config.get("actual_end") or config.get("end_time") or "实际结束时间")
        ended_ms = cls.service._repair_management_datetime_ms(value)
        if not ended_ms:
            raise RuntimeError("目标记录缺少实际结束时间，未使用当前时间代替。")
        # Preserve the precise source timestamp: dropping milliseconds makes
        # the later exact readback check reject an otherwise matching record.
        return {**payload, "ended_at": dt.datetime.fromtimestamp(ended_ms / 1000).isoformat(sep=" ", timespec="milliseconds"),
                '_target_maintenance_key': cls.service._maintenance_binding_key(fields)
                if payload.get('work_type') == WORK_TYPE_MAINTENANCE else None,
                '_target_actual_start_ms': cls.service._target_record_actual_started_ms(
                    notice_type=notice_type, target_record={'raw_fields': fields})}

    @classmethod
    def queue_manual_finished_binding(cls, payload, actor):
        source = canonical_source_record_id(payload)
        target = canonical_target_record_id(payload)
        kind = str(payload.get('work_type') or '')
        period = payload.get('_source_period')
        if (not actor or not source or not target or kind not in {WORK_TYPE_MAINTENANCE, WORK_TYPE_CHANGE}
                or not isinstance(period, dict) or period.get('source_record_id') != source
                or not cls.service._repair_management_datetime_ms(payload.get('ended_at'))):
            raise PortalError('无法保存完整的关联核验信息，请重新选择通告。')
        key = hashlib.sha256(json.dumps([kind, source], ensure_ascii=False).encode()).hexdigest()
        fingerprint = hashlib.sha256(json.dumps([kind, source, target, period, actor, payload.get('ended_at')],
            ensure_ascii=False, sort_keys=True).encode()).hexdigest()
        allowed = ('scope', 'work_type', 'notice_type', 'source_record_id', 'target_record_id',
                   'record_id', 'active_item_id', 'source_work_type', 'source_app_token',
                   'source_table_id', '_source_period', '_target_actual_start_ms', 'status', 'ended_at', 'title', 'start_time', 'end_time')
        saved = {name: copy.deepcopy(payload[name]) for name in allowed if name in payload}
        document = {'operation_id': uuid.uuid4().hex, 'fingerprint': fingerprint, 'actor': actor,
                    'payload': saved, 'state': 'pending', 'reason': '等待飞书引用表同步。',
                    'created_at': time.time(), 'next_check_at': 0}
        try:
            return cls.state_store.queue_manual_notice_binding(key, document)
        except ValueError as exc:
            raise PortalError(str(exc)) from exc

    @classmethod
    def completed_manual_binding(cls, document, identity):
        if document.get('state') != 'done':
            return {}
        payload = document.get('payload') or {}
        expected_end = cls.service._repair_management_datetime_ms(payload.get('ended_at'))
        if (not expected_end or canonical_source_record_id(identity) != canonical_source_record_id(payload)
                or canonical_target_record_id(identity) != canonical_target_record_id(payload)
                or not cls.service._target_status_is_finished(identity.get('status'))
                or cls.service._repair_management_datetime_ms((identity.get('payload') or {}).get('ended_at')) != expected_end):
            return {}
        return {'source_record_id': canonical_source_record_id(payload),
                'target_record_id': canonical_target_record_id(payload), 'target_finished': True,
                'target_ended_at': payload.get('ended_at'), 'target_status': identity.get('status')}

    @classmethod
    def process_manual_finished_bindings(cls, *, retry=None):
        """Resume explicit binding requests without writing to the source table."""
        from .module_access import allowed_modules
        from .portal_service import NoticeSourcePending, NoticeSourceSuperseded
        due = [retry] if retry else cls.state_store.list_due_manual_notice_bindings(time.time(), limit=3)
        for row in due:
            key, document = row['key'], row['payload']
            op = str(document.get('operation_id') or '')
            payload = document.get('payload') or {}
            actor = str(document.get('actor') or '')
            session = {'user': {'open_id': actor}}
            scope, kind = str(payload.get('scope') or ''), str(payload.get('work_type') or '')
            try:
                if (not actor or not cls.auth_manager.scope_allowed(session, scope)
                        or kind not in allowed_modules(cls.auth_manager, session)):
                    cls.state_store.update_manual_notice_binding(key, op, {
                        'state': 'blocked', 'reason': '发起人的楼栋或通告权限已变化，请重新核对。'})
                    continue
                existing = cls.state_store.resolve_notice_identity(
                    work_type=kind, source_record_id=canonical_source_record_id(payload)) or {}
                existing_target = canonical_target_record_id(existing)
                if existing_target and existing_target != canonical_target_record_id(payload):
                    cls.state_store.update_manual_notice_binding(key, op, {
                        'state': 'blocked', 'reason': '计划已关联其他目标通告，请重新核对。'})
                    continue
                validation = cls.service.validate_notice_identity_binding(
                    scope=scope, work_type=kind, notice_type=str(payload.get('notice_type') or ''),
                    source_record_id=canonical_source_record_id(payload),
                    target_record_id=canonical_target_record_id(payload),
                    active_item_id=str(payload.get('active_item_id') or ''), allow_finished=True,
                    allow_unscoped_target=cls.auth_manager.is_admin(session), fresh_target=True)
                expected = cls.service._repair_management_datetime_ms(payload.get('ended_at'))
                actual = cls.service._repair_management_datetime_ms(validation.get('target_ended_at'))
                if not validation.get('target_finished') or not expected or actual != expected:
                    cls.state_store.update_manual_notice_binding(key, op, {
                        'state': 'blocked', 'reason': '目标通告状态或结束时间已变化，请重新核对。'})
                    continue
                if validation.get('_source_period') != payload.get('_source_period'):
                    cls.state_store.update_manual_notice_binding(key, op, {
                        'state': 'blocked', 'reason': '计划周期已变化，请重新核对。'})
                    continue
                if validation.get('target_building_codes'):
                    codes = validation['target_building_codes']
                    payload = {**payload, 'building_codes': codes, 'building': cls.service._building_label_from_codes(codes)}
                if document.get('state') in {'pending', 'attention_required'}:
                    started = validation.get('target_actual_start_ms')
                    if kind == WORK_TYPE_MAINTENANCE and payload.get('_target_actual_start_ms', started) != started:
                        raise NoticeSourceSuperseded('目标通告实际开始时间已变化，请重新核对。')
                    verified = {**payload, '_target_actual_start_ms': started,
                                '_target_maintenance_key': validation.get('_target_maintenance_key')}
                    if not cls.service.sync_notice_source_ended_fields(verified, read_only=True):
                        raise NoticeSourceSuperseded('计划周期或源记录已变化，不能继续绑定。')
                    # Check authorization and the target again immediately before commit.
                    if (not cls.auth_manager.scope_allowed(session, scope)
                            or kind not in allowed_modules(cls.auth_manager, session)):
                        raise NoticeSourceSuperseded('发起人的权限已变化。')
                    fresh = cls.service.validate_notice_identity_binding(
                        scope=scope, work_type=kind, notice_type=str(payload.get('notice_type') or ''),
                        source_record_id=canonical_source_record_id(payload),
                        target_record_id=canonical_target_record_id(payload),
                        active_item_id=str(payload.get('active_item_id') or ''), allow_finished=True,
                        allow_unscoped_target=cls.auth_manager.is_admin(session), fresh_target=True)
                    if (not fresh.get('target_finished') or fresh.get('_source_period') != payload.get('_source_period')
                            or kind == WORK_TYPE_MAINTENANCE and (
                                fresh.get('target_actual_start_ms') != started
                                or fresh.get('_target_maintenance_key') != validation.get('_target_maintenance_key'))
                            or cls.service._repair_management_datetime_ms(fresh.get('target_ended_at')) != expected):
                        raise NoticeSourceSuperseded('目标通告或计划周期已变化。')
                    if not cls.state_store.commit_manual_notice_binding(key, op, payload):
                        continue
                    document['state'] = 'bound'
                # Bound marker and identity are committed together. Projection is
                # idempotent and retried after a crash until it succeeds.
                for item in cls.state_store.list_qt_active_items(include_deleted=False):
                    item_payload = item.get('payload') if isinstance(item.get('payload'), dict) else {}
                    if str(item_payload.get('work_type') or '') != kind:
                        continue
                    if (canonical_target_record_id(item_payload) == canonical_target_record_id(payload)
                            or canonical_source_record_id(item_payload) == canonical_source_record_id(payload)):
                        cls.service._enqueue_target_snapshot_active_delete(
                            payload=item_payload, reason='manual_finished_target_binding')
                cls.service._mark_local_notice_finished_from_target(payload, ended_at=str(payload.get('ended_at') or ''))
                cls._queue_source_end_sync({**payload, 'operation_id': op, '_source_binding_actor': actor},
                                           canonical_target_record_id(payload), str(payload.get('notice_type') or ''), start_only=True)
                cls.clear_payload_cache()
                cls.state_store.update_manual_notice_binding(key, op, {'state': 'done', 'reason': '', 'next_check_at': 0})
            except (NoticeSourceSuperseded, ValueError) as exc:
                cls.state_store.update_manual_notice_binding(key, op, {'state': 'blocked', 'reason': str(exc)})
            except Exception as exc:
                if isinstance(exc, PortalError) and any(text in str(exc) for text in (
                        '目标多维记录不存在', '目标多维记录不属于当前楼栋', '源表事项不属于当前楼栋',
                        '源记录关联的目标通告已变化')):
                    cls.state_store.update_manual_notice_binding(key, op, {'state': 'blocked', 'reason': str(exc)})
                    continue
                age = time.time() - float(document.get('created_at') or time.time())
                cls.state_store.update_manual_notice_binding(key, op, {
                    'state': 'attention_required' if age >= 1800 and document.get('state') != 'bound' else document.get('state', 'pending'),
                    'reason': str(exc) or '等待核验', 'next_check_at': time.time() + (300 if age >= 1800 else 60)})

    @classmethod
    def _sync_confirmed_source_end(cls, payload):
        from .notice_actions import notice_job_impersonation
        job_id = payload.get('_admin_notice_job_id')
        with notice_job_impersonation(cls, job_id, required=True) if job_id else nullcontext():
            return cls._sync_confirmed_source_end_impl(payload)

    @classmethod
    def _sync_confirmed_source_end_impl(cls, payload):
        target_id = canonical_target_record_id(payload)
        notice_type = str(payload.get("notice_type") or "")
        start_only = bool(payload.get('_source_actual_start_only'))
        actor = payload.get('_source_binding_actor')
        if actor:
            from .module_access import allowed_modules
            from .notice_actions import NoticeJobPermissionDenied
            session = {'user': {'open_id': actor}}
            if (not cls.auth_manager.scope_allowed(session, payload.get('scope') or 'ALL')
                    or payload.get('work_type') not in allowed_modules(cls.auth_manager, session)):
                raise NoticeJobPermissionDenied('绑定发起人的楼栋或通告权限已变化，实际时间暂未同步。')
        key, owner, error = cls._acquire_event_operation_lock(
            payload, action_type="source_finalize", target_record_id=target_id,
        )
        if error:
            raise PortalError(error)

        def check_lock():
            from .notice_actions import CURRENT_NOTICE_JOB, check_notice_job_impersonation
            if CURRENT_NOTICE_JOB.get():
                check_notice_job_impersonation(cls, CURRENT_NOTICE_JOB.get())
            if key and owner and not cls.state_store.renew_notice_operation_lock(key, owner):
                raise PortalError("通告操作锁已过期，保留源表同步任务等待重试。")

        try:
            ok, record = query_record_by_id(target_id, notice_type)
            if not ok and cls._remote_record_not_found(record):
                return False
            if not ok:
                raise RuntimeError(str(record))
            fields = record.get("fields") if isinstance(record, dict) else None
            if not isinstance(fields, dict) or not fields:
                raise PortalError("目标记录未完整读取，保留源表同步任务等待重试。")
            lifecycle = cls.service._target_record_lifecycle(
                work_type=str(payload.get("work_type") or ""), notice_type=notice_type,
                target_record={"record_id": target_id, "display_fields": fields},
            )
            source_id = canonical_source_record_id(payload)
            source_kind = payload.get('source_work_type') or payload.get('converted_from_work_type') or payload.get('work_type')
            source_lock = cls.service._change_plan_time_lock(source_id) if source_id and source_kind == WORK_TYPE_CHANGE else nullcontext()
            with source_lock:
                if start_only:
                    if not (lifecycle.get('active') or lifecycle.get('finished')):
                        raise NoticeSourcePending('目标通告的发送状态尚未读回，等待核验。')
                    return cls.service.sync_notice_source_ended_fields({**payload,
                        '_target_actual_start_ms': cls.service._target_record_actual_started_ms(
                            notice_type=notice_type, target_record={'raw_fields': fields})},
                        start_only=True, before_write=check_lock)
                if not lifecycle.get("finished"):
                    return False
                return cls.service.sync_notice_source_ended_fields(
                    cls._source_end_payload(payload, fields, notice_type),
                    before_write=check_lock,
                )
        finally:
            cls._release_event_operation_lock(key, owner)

    @classmethod
    def process_source_end_sync(cls):
        from .portal_service import NoticeSourcePending, NoticeSourceSuperseded
        cls._resume_repair_end_undos()
        cls._resume_source_end_staging()
        due = sorted((row['payload'] for row in cls.state_store.list_documents('notice_source_recovery')
                      if row['payload'].get('state') in {'pending', 'attention_required'}
                      and row['payload'].get('outbox_id') and float(row['payload'].get('next_check_at') or 0) <= time.time()),
                     key=lambda doc: float(doc.get('next_check_at') or 0))
        for document in due[:3]:
            cls.state_store.mark_outbox_event(document['outbox_id'], 'pending', count_attempt=False)
        for task in cls.state_store.lease_outbox_events("notice_source_finalize", limit=3, lease_seconds=60):
            payload = task["payload"]
            recovery_id = payload.get('_source_recovery_id')
            document = cls.state_store.get_document('notice_source_recovery', recovery_id) or {} if recovery_id else {}
            if not document:
                # Older queued ends have no recovery document. Preserve their
                # original payload and original outbox row before deferring.
                recovery_id, document = cls._stage_source_end_sync(
                    {**payload, 'operation_id': payload.get('operation_id') or f"legacy-source-outbox:{task['id']}"},
                    canonical_target_record_id(payload), str(payload.get('notice_type') or ''))
                if not document:
                    cls.state_store.mark_outbox_event(task['id'], 'failed', error='原源表同步任务缺少有效关联标识，未重建或执行通告。')
                    continue
            payload = document.get('payload') or payload
            document['outbox_id'] = task['id']
            document.setdefault('payload', payload)
            if float(document.get('next_check_at') or 0) > time.time():
                if recovery_id:
                    cls.state_store.put_document('notice_source_recovery', recovery_id, document)
                cls.state_store.mark_outbox_event(task['id'], 'deferred', count_attempt=False)
                continue
            try:
                if cls._sync_confirmed_source_end(payload):
                    cls._reconcile_source_ongoing_after_target_terminal()
                    cls.clear_payload_cache()
                    state = 'done'
                else:
                    state = 'superseded'
                cls._source_sync_result(payload, document, state, '')
                cls.state_store.mark_outbox_event(task["id"], "done")
            except Exception as exc:
                from .notice_actions import NoticeJobPermissionDenied
                if isinstance(exc, NoticeSourceSuperseded):
                    cls._source_sync_result(payload, document, 'superseded', str(exc))
                    cls.state_store.mark_outbox_event(task['id'], 'done')
                    continue
                if isinstance(exc, NoticeJobPermissionDenied):
                    cls._source_sync_result(payload, document, 'blocked', str(exc))
                    cls.state_store.mark_outbox_event(task['id'], 'failed', error=str(exc))
                    continue
                if isinstance(exc, NoticeSourcePending):
                    delayed = time.time() - float(document.get('created_at') or time.time()) >= 1800
                    reason = str(exc) + (' 已等待超过30分钟，请管理员核对源表状态公式或字段；后台继续低频核验。' if delayed else '')
                    document['next_check_at'] = time.time() + (300 if delayed else 60)
                    cls._source_sync_result(payload, document, 'attention_required' if delayed else 'pending', reason)
                    cls.state_store.mark_outbox_event(task['id'], 'deferred', error=reason, count_attempt=False)
                    continue
                delayed = time.time() - float(document.get('created_at') or time.time()) >= 1800
                reason = str(exc) + (' 已等待超过30分钟，请管理员核验源表连接、权限和字段；后台继续低频重试。' if delayed else '')
                document['next_check_at'] = time.time() + (300 if delayed else 60)
                cls._source_sync_result(payload, document, 'attention_required' if delayed else 'pending', reason)
                cls.state_store.mark_outbox_event(task['id'], 'deferred', error=reason, count_attempt=False)
                log_warning(f"通告关联事项同步待重试: {exc}")

    @classmethod
    def _source_sync_result(cls, payload, document, state, reason):
        if payload.get('_source_recovery_id'):
            document.update(state=state, reason=reason, updated_at=time.time())
            cls.state_store.put_document('notice_source_recovery', payload['_source_recovery_id'], document)
        job_id = payload.get('_source_job_id')
        if job_id:
            cls.service.set_notice_followup(job_id, 'source_sync', state, '源表同步：' + reason if reason else '')
        operation_id = document.get('operation_id')
        operation = cls.state_store.get_notice_remote_operation(operation_id) if operation_id else None
        if operation:
            cls._mark_notice_remote_operation(operation_id, status=operation['status'], result={
                'source_sync_state': state, 'source_sync_warning': reason})

    @classmethod
    def _sync_confirmed_ended_source_fields(cls, *, limit: int = 200) -> dict:
        """Repair source rows left ongoing by an older successful end action."""
        synced = 0
        errors: list[str] = []
        for identity in cls.state_store.list_notice_identities(limit=limit):
            if str(identity.get("status") or "").strip() not in {"结束", "已结束"}:
                continue
            source_record_id = canonical_source_record_id(identity)
            target_record_id = canonical_target_record_id(identity)
            work_type = str(identity.get("work_type") or "").strip()
            notice_type = str(identity.get("notice_type") or "").strip()
            if (
                work_type not in {WORK_TYPE_MAINTENANCE, WORK_TYPE_CHANGE}
                or not source_record_id
                or not target_record_id
                or source_record_id == target_record_id
            ):
                continue
            try:
                if not cls.service.has_ongoing_source_snapshot(identity):
                    continue
                if cls._sync_confirmed_source_end(identity):
                    synced += 1
            except Exception as exc:
                errors.append(f"{source_record_id}: {exc}")
        if synced:
            cls.service.reconcile_source_ongoing_items()
        return {"synced": synced, "errors": errors}

    @classmethod
    def _reconcile_source_ongoing_after_target_terminal(cls) -> dict:
        if getattr(cls.service, "_state_store", None) is not cls.state_store:
            return {}
        last_error: Exception | None = None
        for attempt in range(3):
            try:
                return cls.service.reconcile_source_ongoing_items()
            except Exception as exc:
                last_error = exc
                if attempt < 2:
                    time.sleep(0.05 * (attempt + 1))
        raise RuntimeError(f"源表未结束通告恢复失败：{last_error}") from last_error

    @classmethod
    def _prune_payload_cache_locked(cls, now: float) -> None:
        expired_keys = [
            key for key, (expires_at, _payload) in cls.payload_cache.items()
            if expires_at <= now
        ]
        for key in expired_keys:
            cls.payload_cache.pop(key, None)
        stale_inflight_keys = [
            key
            for key, started_at in cls.payload_cache_inflight_started.items()
            if now - float(started_at or 0.0) > 30.0
        ]
        for key in stale_inflight_keys:
            request = cls.payload_cache_inflight.pop(key, None)
            cls.payload_cache_inflight_started.pop(key, None)
            if request is not None:
                request.cancel()
        extra = len(cls.payload_cache) - int(cls.payload_cache_max_entries)
        if extra <= 0:
            return
        ordered = sorted(
            cls.payload_cache.items(),
            key=lambda item: item[1][0],
        )
        for key, _value in ordered[:extra]:
            cls.payload_cache.pop(key, None)

    @staticmethod
    def _ongoing_items_marker(ongoing: list[dict] | None) -> tuple:
        marker = []
        for item in ongoing or []:
            if not isinstance(item, dict):
                continue
            try:
                payload_hash = hashlib.sha1(
                    json.dumps(
                        item,
                        ensure_ascii=False,
                        sort_keys=True,
                        default=str,
                        separators=(",", ":"),
                    ).encode("utf-8")
                ).hexdigest()
            except Exception:
                payload_hash = hashlib.sha1(
                    str(item).encode("utf-8", errors="ignore")
                ).hexdigest()
            marker.append(
                (
                    str(item.get("work_type") or ""),
                    str(item.get("active_item_id") or ""),
                    str(item.get("record_id") or item.get("target_record_id") or ""),
                    str(item.get("source_record_id") or ""),
                    str(item.get("status") or ""),
                    str(item.get("updated_at") or item.get("last_updated_at") or ""),
                    payload_hash,
                )
            )
        return tuple(sorted(marker))

    def _cached_service_payload(self, key_parts: tuple, builder, *, fresh: bool = False) -> dict:
        # Share one read even when its result exceeds the persistent cache limit.
        deadline = time.monotonic() + 30.0
        while True:
            try:
                service_version = self.service.state_cache_version()
            except Exception:
                service_version = 0
            with PortalRuntime.payload_cache_lock:
                now = time.monotonic()
                PortalRuntime._prune_payload_cache_locked(now)
                key = (PortalRuntime.payload_cache_generation, service_version,
                       str(getattr(self.service, "_last_loaded_at", "") or ""), *key_parts)
                if fresh:
                    PortalRuntime.payload_cache.pop(key, None)
                cached = PortalRuntime.payload_cache.get(key)
                request = PortalRuntime.payload_cache_inflight.get(key)
                if cached is None and request is None:
                    request = Future()
                    PortalRuntime.payload_cache_inflight[key] = request
                    PortalRuntime.payload_cache_inflight_started[key] = now
                    break
            if cached is not None:
                return copy.deepcopy(cached[1])
            try:
                snapshot = request.result(timeout=max(0.0, deadline - time.monotonic()))
            except CancelledError:
                # Invalidation wakes all waiters. Recheck the version before joining the new read.
                if not request.cancelled() or time.monotonic() >= deadline:
                    raise
                fresh = False
                continue
            return copy.deepcopy(snapshot)

        try:
            payload = builder()
            cacheable = False
            if isinstance(payload, dict):
                try:
                    size = len(json.dumps(payload, ensure_ascii=False, separators=(",", ":"),
                                          default=str).encode("utf-8"))
                    cacheable = size <= int(PortalRuntime.payload_cache_max_payload_bytes)
                except (ValueError, TypeError, OverflowError):
                    pass
            snapshot = copy.deepcopy(payload) if isinstance(payload, dict) else payload
        except BaseException as exc:
            with PortalRuntime.payload_cache_lock:
                if PortalRuntime.payload_cache_inflight.get(key) is request:
                    PortalRuntime.payload_cache_inflight.pop(key)
                    PortalRuntime.payload_cache_inflight_started.pop(key, None)
                    request.set_exception(exc)
            raise
        with PortalRuntime.payload_cache_lock:
            # A timed-out or invalidated read cannot evict its successor or publish stale data.
            if PortalRuntime.payload_cache_inflight.get(key) is request:
                PortalRuntime.payload_cache_inflight.pop(key)
                PortalRuntime.payload_cache_inflight_started.pop(key, None)
                if cacheable:
                    completed_at = time.monotonic()
                    PortalRuntime.payload_cache[key] = (
                        completed_at + float(PortalRuntime.payload_cache_ttl_s), snapshot,
                    )
                    PortalRuntime._prune_payload_cache_locked(completed_at)
                request.set_result(snapshot)
        return payload

    @classmethod
    def start_maintenance_source_refresh(cls) -> dict:
        """Start a background refresh of this month's maintenance plans."""
        if os.environ.get("CLIPFLOW_BACKEND_MOCK_EXTERNAL") == "1":
            return {
                "maintenance_refresh_started": False,
                "maintenance_refresh_inflight": False,
                "maintenance_refresh_reused": False,
                "mock_external": True,
            }
        now = time.monotonic()
        month = MaintenancePortalService._current_month_label()
        with cls.maintenance_refresh_lock:
            if cls.maintenance_refresh_inflight:
                return {
                    "maintenance_refresh_started": False,
                    "maintenance_refresh_inflight": True,
                    "maintenance_refresh_reused": True,
                }
            if (
                cls.maintenance_refresh_last_result
                and cls.maintenance_refresh_last_result.get("maintenance_refresh_month") == month
                and now - float(cls.maintenance_refresh_last_finished or 0)
                <= float(cls.maintenance_refresh_reuse_window_s)
            ):
                result = copy.deepcopy(cls.maintenance_refresh_last_result)
                result.update(
                    {
                        "maintenance_refresh_started": False,
                        "maintenance_refresh_inflight": False,
                        "maintenance_refresh_reused": True,
                    }
                )
                return result
            event = threading.Event()
            cls.maintenance_refresh_event = event
            cls.maintenance_refresh_inflight = True
            cls.maintenance_refresh_last_result = {}
            cls.maintenance_refresh_last_error = ""
            cls.maintenance_refresh_started_at = time.time()
            cls.maintenance_refresh_completed_at = 0.0

        def _worker() -> None:
            try:
                result = cls.service.refresh_maintenance_source(month=month)
                if not isinstance(result, dict):
                    result = {}
                result = copy.deepcopy(result)
                result.update(
                    {
                        "maintenance_refresh_started": True,
                        "maintenance_refresh_inflight": False,
                        "maintenance_refresh_reused": False,
                        "maintenance_refresh_month": month,
                    }
                )
                cls.clear_payload_cache()
                with cls.maintenance_refresh_lock:
                    cls.maintenance_refresh_last_result = copy.deepcopy(result)
                    cls.maintenance_refresh_last_error = ""
                    cls.maintenance_refresh_last_finished = time.monotonic()
                    cls.maintenance_refresh_completed_at = time.time()
            except Exception as exc:
                error = str(exc)
                with cls.maintenance_refresh_lock:
                    cls.maintenance_refresh_last_error = error
                    cls.maintenance_refresh_last_finished = time.monotonic()
                    cls.maintenance_refresh_completed_at = time.time()
                logging.warning("维保源表后台刷新失败: %s", error)
            finally:
                with cls.maintenance_refresh_lock:
                    cls.maintenance_refresh_inflight = False
                    event.set()

        try:
            threading.Thread(
                target=_worker,
                name="LANMaintenanceRefresh",
                daemon=True,
            ).start()
        except Exception as exc:
            with cls.maintenance_refresh_lock:
                cls.maintenance_refresh_inflight = False
                cls.maintenance_refresh_last_error = str(exc)
                cls.maintenance_refresh_completed_at = time.time()
                event.set()
            raise PortalError(f"维保源表刷新启动失败: {exc}") from exc
        return {
            "maintenance_refresh_started": True,
            "maintenance_refresh_inflight": True,
            "maintenance_refresh_reused": False,
            "maintenance_refresh_month": month,
        }

    @classmethod
    def _refresh_repair_source_singleflight(cls) -> dict:
        now = time.monotonic()
        with cls.repair_refresh_lock:
            if (
                cls.repair_refresh_last_result
                and now - float(cls.repair_refresh_last_finished or 0)
                <= float(cls.repair_refresh_reuse_window_s)
            ):
                result = copy.deepcopy(cls.repair_refresh_last_result)
                result["repair_refresh_reused"] = True
                return result
            if cls.repair_refresh_inflight:
                event = cls.repair_refresh_event
                owner = False
            else:
                event = threading.Event()
                cls.repair_refresh_event = event
                cls.repair_refresh_inflight = True
                cls.repair_refresh_last_error = ""
                cls.repair_refresh_started_at = time.time()
                cls.repair_refresh_completed_at = 0.0
                owner = True

        if not owner:
            if not event.wait(timeout=120):
                raise PortalError("检修源表刷新仍在进行，请稍后查看。")
            with cls.repair_refresh_lock:
                if cls.repair_refresh_last_error:
                    raise PortalError(cls.repair_refresh_last_error)
                if not cls.repair_refresh_last_result:
                    raise PortalError("检修源表刷新未返回结果，请稍后重试。")
                result = copy.deepcopy(cls.repair_refresh_last_result)
                result["repair_refresh_reused"] = True
                return result

        try:
            result = cls.service.refresh_repair_source()
            if not isinstance(result, dict):
                result = {}
            result = copy.deepcopy(result)
            result["repair_refresh_reused"] = False
            cls.clear_payload_cache()
            with cls.repair_refresh_lock:
                cls.repair_refresh_last_result = copy.deepcopy(result)
                cls.repair_refresh_last_error = ""
                cls.repair_refresh_last_finished = time.monotonic()
                cls.repair_refresh_completed_at = time.time()
            return result
        except Exception as exc:
            error = str(exc)
            with cls.repair_refresh_lock:
                cls.repair_refresh_last_error = error
                cls.repair_refresh_last_finished = time.monotonic()
                cls.repair_refresh_completed_at = time.time()
            if isinstance(exc, PortalError):
                raise
            raise PortalError(error) from exc
        finally:
            with cls.repair_refresh_lock:
                cls.repair_refresh_inflight = False
                event.set()

    @classmethod
    def request_repair_source_refresh(cls) -> dict:
        """Start repair source refresh in the background and return immediately."""
        if os.environ.get("CLIPFLOW_BACKEND_MOCK_EXTERNAL") == "1":
            return {
                "repair_refresh_started": False,
                "repair_refresh_inflight": False,
                "repair_refresh_reused": False,
                "mock_external": True,
            }
        now = time.monotonic()
        with cls.repair_refresh_lock:
            if (
                cls.repair_refresh_last_result
                and now - float(cls.repair_refresh_last_finished or 0)
                <= float(cls.repair_refresh_reuse_window_s)
            ):
                result = copy.deepcopy(cls.repair_refresh_last_result)
                result["repair_refresh_started"] = False
                result["repair_refresh_inflight"] = False
                result["repair_refresh_reused"] = True
                return result
            if cls.repair_refresh_inflight:
                return {
                    "repair_refresh_started": False,
                    "repair_refresh_inflight": True,
                    "repair_refresh_reused": True,
                }
            event = threading.Event()
            cls.repair_refresh_event = event
            cls.repair_refresh_inflight = True
            cls.repair_refresh_last_error = ""
            cls.repair_refresh_started_at = time.time()
            cls.repair_refresh_completed_at = 0.0

        def _worker() -> None:
            try:
                result = cls.service.refresh_repair_source()
                if not isinstance(result, dict):
                    result = {}
                result = copy.deepcopy(result)
                result["repair_refresh_reused"] = False
                cls.clear_payload_cache()
                with cls.repair_refresh_lock:
                    cls.repair_refresh_last_result = copy.deepcopy(result)
                    cls.repair_refresh_last_error = ""
                    cls.repair_refresh_last_finished = time.monotonic()
                    cls.repair_refresh_completed_at = time.time()
            except Exception as exc:
                error = str(exc)
                with cls.repair_refresh_lock:
                    cls.repair_refresh_last_error = error
                    cls.repair_refresh_last_finished = time.monotonic()
                    cls.repair_refresh_completed_at = time.time()
                logging.warning("检修源表后台刷新失败: %s", error)
            finally:
                with cls.repair_refresh_lock:
                    cls.repair_refresh_inflight = False
                    event.set()

        try:
            threading.Thread(
                target=_worker,
                name="LANRepairRefresh",
                daemon=True,
            ).start()
        except Exception as exc:
            with cls.repair_refresh_lock:
                cls.repair_refresh_inflight = False
                cls.repair_refresh_last_error = str(exc)
                cls.repair_refresh_completed_at = time.time()
                event.set()
            raise PortalError(f"检修源表刷新启动失败: {exc}") from exc
        return {
            "repair_refresh_started": True,
            "repair_refresh_inflight": True,
            "repair_refresh_reused": False,
        }

    @classmethod
    def request_change_source_refresh(cls) -> dict:
        """Refresh change and Zhihang change source tables with singleflight."""
        if os.environ.get("CLIPFLOW_BACKEND_MOCK_EXTERNAL") == "1":
            return {
                "change_refresh_started": False,
                "change_refresh_inflight": False,
                "change_refresh_reused": False,
                "mock_external": True,
            }
        now = time.monotonic()
        with cls.change_refresh_lock:
            if (
                cls.change_refresh_last_result
                and now - float(cls.change_refresh_last_finished or 0)
                <= float(cls.change_refresh_reuse_window_s)
            ):
                result = copy.deepcopy(cls.change_refresh_last_result)
                result["change_refresh_started"] = False
                result["change_refresh_inflight"] = False
                result["change_refresh_reused"] = True
                return result
            if cls.change_refresh_inflight:
                event = cls.change_refresh_event
                owner = False
            else:
                event = threading.Event()
                cls.change_refresh_event = event
                cls.change_refresh_inflight = True
                cls.change_refresh_last_error = ""
                cls.change_refresh_started_at = time.time()
                cls.change_refresh_completed_at = 0.0
                owner = True

        if not owner:
            if not event.wait(timeout=120):
                raise PortalError("变更源表刷新仍在进行，请稍后查看。")
            with cls.change_refresh_lock:
                if cls.change_refresh_last_error:
                    raise PortalError(cls.change_refresh_last_error)
                if not cls.change_refresh_last_result:
                    raise PortalError("变更源表刷新未返回结果，请稍后重试。")
                result = copy.deepcopy(cls.change_refresh_last_result)
                result["change_refresh_started"] = False
                result["change_refresh_inflight"] = False
                result["change_refresh_reused"] = True
                return result

        try:
            result = cls.service.refresh_change_source()
            if not isinstance(result, dict):
                result = {}
            result = copy.deepcopy(result)
            result["change_refresh_started"] = True
            result["change_refresh_inflight"] = False
            result["change_refresh_reused"] = False
            cls.clear_payload_cache()
            with cls.change_refresh_lock:
                cls.change_refresh_last_result = copy.deepcopy(result)
                cls.change_refresh_last_error = ""
                cls.change_refresh_last_finished = time.monotonic()
                cls.change_refresh_completed_at = time.time()
            return result
        except Exception as exc:
            error = str(exc)
            with cls.change_refresh_lock:
                cls.change_refresh_last_error = error
                cls.change_refresh_last_finished = time.monotonic()
                cls.change_refresh_completed_at = time.time()
            if isinstance(exc, PortalError):
                raise
            raise PortalError(error) from exc
        finally:
            with cls.change_refresh_lock:
                cls.change_refresh_inflight = False
                event.set()

    @classmethod
    def request_event_month_refresh(cls, month: str = "") -> dict:
        """Refresh event monthly snapshot with singleflight."""
        if os.environ.get("CLIPFLOW_BACKEND_MOCK_EXTERNAL") == "1":
            return {
                "event_refresh_started": False,
                "event_refresh_inflight": False,
                "event_refresh_reused": False,
                "mock_external": True,
            }
        month_key = cls.service._normalize_event_month(month)
        now = time.monotonic()
        with cls.event_refresh_lock:
            if (
                cls.event_refresh_last_result
                and cls.event_refresh_last_month == month_key
                and now - float(cls.event_refresh_last_finished or 0)
                <= float(cls.event_refresh_reuse_window_s)
            ):
                result = copy.deepcopy(cls.event_refresh_last_result)
                result["event_refresh_started"] = False
                result["event_refresh_inflight"] = False
                result["event_refresh_reused"] = True
                return result
            if cls.event_refresh_inflight and cls.event_refresh_last_month == month_key:
                event = cls.event_refresh_event
                owner = False
            else:
                event = threading.Event()
                cls.event_refresh_event = event
                cls.event_refresh_inflight = True
                cls.event_refresh_last_error = ""
                cls.event_refresh_last_month = month_key
                cls.event_refresh_started_at = time.time()
                cls.event_refresh_completed_at = 0.0
                owner = True

        if not owner:
            if not event.wait(timeout=120):
                raise PortalError("事件表刷新仍在进行，请稍后查看。")
            with cls.event_refresh_lock:
                if cls.event_refresh_last_error:
                    raise PortalError(cls.event_refresh_last_error)
                if not cls.event_refresh_last_result:
                    raise PortalError("事件表刷新未返回结果，请稍后重试。")
                result = copy.deepcopy(cls.event_refresh_last_result)
                result["event_refresh_started"] = False
                result["event_refresh_inflight"] = False
                result["event_refresh_reused"] = True
                return result

        try:
            result = cls.service.refresh_event_month_snapshot(month_key)
            if not isinstance(result, dict):
                result = {}
            result = copy.deepcopy(result)
            result["event_refresh_started"] = True
            result["event_refresh_inflight"] = False
            result["event_refresh_reused"] = False
            with cls.event_refresh_lock:
                cls.event_refresh_last_result = copy.deepcopy(result)
                cls.event_refresh_last_error = ""
                cls.event_refresh_last_finished = time.monotonic()
                cls.event_refresh_last_month = month_key
                cls.event_refresh_completed_at = time.time()
            return result
        except Exception as exc:
            error = str(exc)
            with cls.event_refresh_lock:
                cls.event_refresh_last_error = error
                cls.event_refresh_last_finished = time.monotonic()
                cls.event_refresh_last_month = month_key
                cls.event_refresh_completed_at = time.time()
            if isinstance(exc, PortalError):
                raise
            raise PortalError(error) from exc
        finally:
            with cls.event_refresh_lock:
                cls.event_refresh_inflight = False
                event.set()

    @classmethod
    def start_change_source_refresh(cls) -> dict:
        """Start change source refresh in the background and return immediately."""
        if os.environ.get("CLIPFLOW_BACKEND_MOCK_EXTERNAL") == "1":
            return {
                "change_refresh_started": False,
                "change_refresh_inflight": False,
                "change_refresh_reused": False,
                "mock_external": True,
            }
        with cls.change_refresh_lock:
            if cls.change_refresh_inflight:
                return {
                    "change_refresh_started": False,
                    "change_refresh_inflight": True,
                    "change_refresh_reused": True,
                }
            event = threading.Event()
            cls.change_refresh_event = event
            cls.change_refresh_inflight = True
            cls.change_refresh_last_error = ""
            cls.change_refresh_started_at = time.time()
            cls.change_refresh_completed_at = 0.0

        def _worker() -> None:
            try:
                result = cls.service.refresh_change_source()
                if not isinstance(result, dict):
                    result = {}
                if (
                    result.get("change_target_refreshed") is False
                    and str(result.get("change_target_warning") or "").strip()
                ):
                    raise PortalError(str(result["change_target_warning"]))
                result = copy.deepcopy(result)
                result.update(
                    {
                        "change_refresh_started": True,
                        "change_refresh_inflight": False,
                        "change_refresh_reused": False,
                    }
                )
                cls.clear_payload_cache()
                with cls.change_refresh_lock:
                    cls.change_refresh_last_result = copy.deepcopy(result)
                    cls.change_refresh_last_error = ""
                    cls.change_refresh_last_finished = time.monotonic()
                    cls.change_refresh_completed_at = time.time()
            except Exception as exc:
                error = str(exc)
                with cls.change_refresh_lock:
                    cls.change_refresh_last_error = error
                    cls.change_refresh_last_finished = time.monotonic()
                    cls.change_refresh_completed_at = time.time()
                logging.warning("变更源表后台刷新失败: %s", error)
            finally:
                with cls.change_refresh_lock:
                    cls.change_refresh_inflight = False
                    event.set()

        try:
            threading.Thread(
                target=_worker,
                name="LANChangeRefresh",
                daemon=True,
            ).start()
        except Exception as exc:
            with cls.change_refresh_lock:
                cls.change_refresh_inflight = False
                cls.change_refresh_last_error = str(exc)
                cls.change_refresh_completed_at = time.time()
                event.set()
            raise PortalError(f"变更源表刷新启动失败: {exc}") from exc
        return {
            "change_refresh_started": True,
            "change_refresh_inflight": True,
            "change_refresh_reused": False,
        }

    @classmethod
    def start_event_month_refresh(cls, month: str = "") -> dict:
        """Start event source refresh in the background and return immediately."""
        if os.environ.get("CLIPFLOW_BACKEND_MOCK_EXTERNAL") == "1":
            return {
                "event_refresh_started": False,
                "event_refresh_inflight": False,
                "event_refresh_reused": False,
                "mock_external": True,
            }
        month_key = MaintenancePortalService._normalize_event_month(month)
        now = time.monotonic()
        with cls.event_refresh_lock:
            if (
                cls.event_refresh_last_result
                and cls.event_refresh_last_month == month_key
                and now - float(cls.event_refresh_last_finished or 0)
                <= float(cls.event_refresh_reuse_window_s)
            ):
                result = copy.deepcopy(cls.event_refresh_last_result)
                result.update(
                    {
                        "event_refresh_started": False,
                        "event_refresh_inflight": False,
                        "event_refresh_reused": True,
                        "event_refresh_month": month_key,
                    }
                )
                return result
            if cls.event_refresh_inflight:
                return {
                    "event_refresh_started": False,
                    "event_refresh_inflight": True,
                    "event_refresh_reused": True,
                    "event_refresh_month": cls.event_refresh_last_month,
                }
            event = threading.Event()
            cls.event_refresh_event = event
            cls.event_refresh_inflight = True
            cls.event_refresh_last_error = ""
            cls.event_refresh_last_month = month_key
            cls.event_refresh_started_at = time.time()
            cls.event_refresh_completed_at = 0.0

        def _worker() -> None:
            try:
                result = cls.service.refresh_event_month_snapshot(month_key)
                if not isinstance(result, dict):
                    result = {}
                result = copy.deepcopy(result)
                result.update(
                    {
                        "event_refresh_started": True,
                        "event_refresh_inflight": False,
                        "event_refresh_reused": False,
                        "event_refresh_month": month_key,
                    }
                )
                cls.clear_payload_cache()
                with cls.event_refresh_lock:
                    cls.event_refresh_last_result = copy.deepcopy(result)
                    cls.event_refresh_last_error = ""
                    cls.event_refresh_last_finished = time.monotonic()
                    cls.event_refresh_last_month = month_key
                    cls.event_refresh_completed_at = time.time()
            except Exception as exc:
                error = str(exc)
                with cls.event_refresh_lock:
                    cls.event_refresh_last_error = error
                    cls.event_refresh_last_finished = time.monotonic()
                    cls.event_refresh_last_month = month_key
                    cls.event_refresh_completed_at = time.time()
                logging.warning("事件表后台刷新失败: %s", error)
            finally:
                with cls.event_refresh_lock:
                    cls.event_refresh_inflight = False
                    event.set()

        try:
            threading.Thread(
                target=_worker,
                name="LANEventRefresh",
                daemon=True,
            ).start()
        except Exception as exc:
            with cls.event_refresh_lock:
                cls.event_refresh_inflight = False
                cls.event_refresh_last_error = str(exc)
                cls.event_refresh_completed_at = time.time()
                event.set()
            raise PortalError(f"事件表刷新启动失败: {exc}") from exc
        return {
            "event_refresh_started": True,
            "event_refresh_inflight": True,
            "event_refresh_reused": False,
            "event_refresh_month": month_key,
        }

    @classmethod
    def source_refresh_status(cls, kind: str, *, month: str = "") -> dict:
        """Return a lightweight terminal/running state for remote source refreshes."""
        normalized_kind = str(kind or "").strip().lower()
        if normalized_kind == "maintenance":
            lock = cls.maintenance_refresh_lock
            with lock:
                inflight = bool(cls.maintenance_refresh_inflight)
                result = copy.deepcopy(cls.maintenance_refresh_last_result)
                error = str(cls.maintenance_refresh_last_error or "")
                started_at = float(cls.maintenance_refresh_started_at or 0)
                completed_at = float(cls.maintenance_refresh_completed_at or 0)
        elif normalized_kind == "repair":
            lock = cls.repair_refresh_lock
            with lock:
                inflight = bool(cls.repair_refresh_inflight)
                result = copy.deepcopy(cls.repair_refresh_last_result)
                error = str(cls.repair_refresh_last_error or "")
                started_at = float(cls.repair_refresh_started_at or 0)
                completed_at = float(cls.repair_refresh_completed_at or 0)
        elif normalized_kind == "change":
            lock = cls.change_refresh_lock
            with lock:
                inflight = bool(cls.change_refresh_inflight)
                result = copy.deepcopy(cls.change_refresh_last_result)
                error = str(cls.change_refresh_last_error or "")
                started_at = float(cls.change_refresh_started_at or 0)
                completed_at = float(cls.change_refresh_completed_at or 0)
        elif normalized_kind == "event":
            month_key = MaintenancePortalService._normalize_event_month(month)
            lock = cls.event_refresh_lock
            with lock:
                inflight = bool(cls.event_refresh_inflight)
                current_month = str(cls.event_refresh_last_month or "")
                same_month = current_month == month_key
                result = (
                    copy.deepcopy(cls.event_refresh_last_result)
                    if same_month
                    else {}
                )
                error = str(cls.event_refresh_last_error or "") if same_month else ""
                started_at = float(cls.event_refresh_started_at or 0) if same_month else 0.0
                completed_at = (
                    float(cls.event_refresh_completed_at or 0) if same_month else 0.0
                )
                if inflight and not same_month:
                    result = {"event_refresh_month": current_month}
        else:
            raise PortalError("不支持的刷新类型。")

        if inflight:
            status = "refreshing"
        elif error:
            status = "failed"
        elif result or completed_at > 0:
            status = "success"
        else:
            status = "idle"
        # Result payloads can have their own business-level ``status`` value
        # (event snapshots use ``active``). Keep refresh protocol fields
        # authoritative so clients always observe success/failed terminal states.
        payload = dict(result)
        payload.update({
            "refresh_kind": normalized_kind,
            "status": status,
            "inflight": inflight,
            "error": error,
            "started_at": started_at,
            "completed_at": completed_at,
            "result": result,
        })
        payload[f"{normalized_kind}_refresh_inflight"] = inflight
        payload[f"{normalized_kind}_refresh_error"] = error
        return payload

    def _reconcile_orphan_started_items(
        self, scope: str, ongoing: list[dict] | None, *, force: bool = False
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
                result = self.service.reconcile_orphan_started_items(
                    scope=scope, ongoing_items=ongoing_copy
                )
                if int((result or {}).get("removed") or 0) > 0:
                    PortalRuntime.clear_payload_cache()
            except Exception as exc:
                warning = f"本地已开始状态清理失败: {exc}"
                if warning not in self.service._load_warnings:
                    self.service._load_warnings.append(warning)
            finally:
                with PortalRuntime.orphan_reconcile_lock:
                    PortalRuntime.orphan_reconcile_pending.discard(scope)

        try:
            threading.Thread(
                target=_worker,
                name=f"LANOrphanReconcile-{scope}",
                daemon=True,
            ).start()
        except Exception as exc:
            with PortalRuntime.orphan_reconcile_lock:
                PortalRuntime.orphan_reconcile_pending.discard(scope)
            warning = f"本地已开始状态清理启动失败: {exc}"
            if warning not in self.service._load_warnings:
                self.service._load_warnings.append(warning)

    def _signature_management_response(self, parsed, method):
        from .signature_management import dispatch, SignatureManagementError
        try:
            session = self._current_session()
            payload = ({k: v[0] for k, v in parse_qs(parsed.query).items()} if method == "GET"
                       else self._read_json_body(max_bytes=4 * 1024 * 1024))
            if method == "GET" and self.headers.get("X-Signature-Token"):
                payload["token"] = self.headers["X-Signature-Token"]
            operation = parsed.path.rsplit("/", 1)[-1]
            actor = str(((session or {}).get("user") or {}).get("open_id") or "")
            if method == "POST" and operation in {"requests", "mop-invite"}:
                from .signature_usage_cards import enqueue_management_delivery
                result = enqueue_management_delivery(self.service, operation, payload,
                                                     actor=actor, base_url=self._request_base_url())
                return self._send_json(202, {"ok": True, "data": result})
            result = dispatch(
                self.service.signature_management, method, operation, payload,
                actor=actor,
                is_admin=bool(session and PortalRuntime.auth_manager.is_admin(session)),
                base_url=self._request_base_url(), send_text=_send_text_to_open_ids_guarded,
                auth=PortalRuntime.auth_manager,
            )
            if isinstance(result, tuple):
                return self._write_response(200, {"Content-Type": result[1], "Cache-Control": "private, no-store"}, result[0])
            return self._send_json(200, {"ok": True, "data": result})
        except SignatureManagementError as exc:
            return self._send_json(exc.status, {"ok": False, "error": str(exc)})
        except (PortalError, ValueError) as exc:
            return self._send_json(400, {"ok": False, "error": str(exc)})

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path.startswith("/api/signatures/management/"):
            return self._signature_management_response(parsed, "GET")
        if self._redirect_root_oauth_callback(parsed):
            return
        if parsed.path.rstrip("/") == "/signature" and not any(
            (parse_qs(parsed.query).get(key) or [""])[0]
            for key in ("request_id", "record_id", "temporary_id")
        ):
            return self._send_redirect("/signature-management")
        if parsed.path in {
            "/",
            "/signature",
            "/signature/",
            "/signature-management",
            "/signature-management/",
            "/life-guide",
            "/life-guide/",
            "/engineer/mop",
            "/engineer/mop/",
        }:
            return self._send_html(portal_index_file())
        if parsed.path.startswith("/api/signatures/usage-confirmations/"):
            from .signature_usage_cards import get_delivery
            session = self._require_auth_json()
            if session is None:
                return
            try:
                owner = str((session.get("user") or {}).get("open_id") or "")
                result = get_delivery(self.service, parsed.path.rsplit("/", 1)[-1], owner)
                return self._send_json(200, {"ok": True, "data": result})
            except PortalError as exc:
                return self._send_json(404, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/signatures/usage-confirm":
            try:
                token = (parse_qs(parsed.query).get("token") or [""])[0]
                data = self.service.signature_usage_confirmation(token=token)
                return self._send_signature_usage_confirmation_page(
                    token=token,
                    data=data,
                )
            except (PortalError, ValueError) as exc:
                return self._send_html_message(400, "签名确认失败", str(exc))
        if parsed.path.startswith("/assets/"):
            relative_text = parsed.path[len("/assets/") :]
            relative = Path(*relative_text.split("/")) if relative_text else Path()
            return self._send_static_file(portal_asset_file(relative))
        if parsed.path == "/favicon.ico":
            return self._send_static_file(portal_asset_file(Path("clipflow-favicon.svg")))
        if parsed.path == "/api/engineer/mop/bootstrap":
            session = self._require_auth_json()
            if session is None:
                return
            try:
                from .module_access import profession_query

                qs = parse_qs(parsed.query)
                scope = self._authorized_scope_or_error(
                    session, (qs.get("scope") or ["ALL"])[0]
                )
                ongoing = self._get_ongoing(scope)
                data = self.service.engineer_mop_bootstrap(
                    scope=scope,
                    ongoing_items=ongoing,
                    month=(qs.get("month") or [""])[0],
                    todo_only=(qs.get("view") or [""])[0] == "todos",
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(data, session),
                    },
                )
            except (PortalError, ValueError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/engineer/mop/history" or parsed.path.startswith("/api/engineer/mop/history/"):
            session = self._require_auth_json()
            if session is None:
                return
            try:
                from .module_access import (profession_query, professional_record_visible,
                                            require_module, session_engineer_professions)
                require_module(PortalRuntime.auth_manager, session, "engineer_mop")
                query = parse_qs(parsed.query)
                scope = self._authorized_scope_or_error(session, (query.get("scope") or ["ALL"])[0])
                if parsed.path != "/api/engineer/mop/history":
                    record_id, attachment_id = parsed.path.removeprefix("/api/engineer/mop/history/").split("/")
                    content, content_type, name = self.service.download_engineer_mop_history(
                        scope=scope, record_id=record_id, attachment_id=attachment_id,
                        **profession_query(PortalRuntime.auth_manager, session),
                    )
                    return self._write_response(200, {
                        "Content-Type": content_type or "application/octet-stream",
                        "Content-Disposition": "attachment; filename*=UTF-8''" + quote(name, safe=""),
                        "Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff",
                    }, content)
                app_id = PortalRuntime.auth_manager.current_feishu_app_id()
                data = self._cached_service_payload(("mop_history", app_id, scope),
                    lambda: self.service.engineer_mop_history(scope=scope), fresh=query.get('refresh') == ['1'])
                professions = session_engineer_professions(PortalRuntime.auth_manager, session)
                records = [item for item in data["records"] if professional_record_visible(professions, item)]
                page = self.service.engineer_mop_history_page(records, scope=scope,
                    search=(query.get("search") or [""])[0], specialty=(query.get("specialty") or [""])[0],
                    page=(query.get("page") or ["1"])[0])
                return self._send_json(200, {"ok": True, "data": self._with_auth_context(page, session)})
            except (PortalError, ValueError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/engineer/mop/preview":
            session = self._require_auth_json()
            if session is None:
                return
            try:
                from .module_access import profession_query

                qs = parse_qs(parsed.query)
                scope = self._authorized_scope_or_error(
                    session, (qs.get("scope") or ["ALL"])[0]
                )
                data = self.service.preview_engineer_mop_attachment(
                    scope=scope,
                    mop_record_id=(qs.get("mop_record_id") or [""])[0],
                    file_token=(qs.get("file_token") or [""])[0],
                    **profession_query(PortalRuntime.auth_manager, session),
                    file_name=(qs.get("file_name") or [""])[0],
                    upload_id=(qs.get("upload_id") or [""])[0],
                )
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(data, session),
                    },
                )
            except (PortalError, ValueError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/signatures/people":
            try:
                qs = parse_qs(parsed.query)
                session = self._current_session()
                record_id = (qs.get("record_id") or [""])[0]
                link_token = (qs.get("token") or [""])[0]
                if session is None and not self.service.validate_signature_link_token(
                    record_id=record_id,
                    token=link_token,
                ):
                    return self._send_json(403, {"ok": False, "error": "签名链接无效或已过期。"})
                data = self.service.signature_people(
                    all_people=str((qs.get("all_people") or [""])[0]).lower() in {"1", "true", "yes"},
                    scope=(qs.get("scope") or [""])[0],
                    query=(qs.get("q") or [""])[0],
                    record_id=record_id,
                    notice_key=(qs.get("notice_key") or [""])[0],
                    operator_open_id=str((session.get("user") or {}).get("open_id") or "") if isinstance(session, dict) and isinstance(session.get("user"), dict) else "",
                    limit=int((qs.get("limit") or ["80"])[0] or 80),
                    refresh=str((qs.get("refresh") or [""])[0]).lower() in {"1", "true", "yes"},
                )
                return self._send_json(200, {"ok": True, "data": data})
            except (PortalError, ValueError) as exc:
                return self._send_json(500, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/signatures/image":
            return self._send_json(404, {"ok": False, "error": "签名图片仅供后端生成文件使用。"})
        if parsed.path == "/api/signatures/temporary/session":
            try:
                qs = parse_qs(parsed.query)
                data = self.service.temporary_signature_session(
                    temp_id=(qs.get("temporary_id") or [""])[0],
                    token=(qs.get("token") or [""])[0],
                )
                return self._send_json(200, {"ok": True, "data": data})
            except (PortalError, ValueError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/signatures/temporary/image":
            return self._send_json(404, {"ok": False, "error": "签名图片仅供后端生成文件使用。"})
        if parsed.path == "/api/signatures/temporary/list":
            session = self._require_auth_json()
            if session is None:
                return
            try:
                qs = parse_qs(parsed.query)
                scope = self._authorized_scope_or_error(
                    session,
                    (qs.get("scope") or ["ALL"])[0],
                )
                data = self.service.list_temporary_signatures(
                    scope=scope,
                    notice_key=(qs.get("notice_key") or [""])[0],
                    created_by=str(
                        (session.get("user") or {}).get("open_id")
                        if isinstance(session.get("user"), dict)
                        else ""
                    ),
                )
                return self._send_json(
                    200,
                    {"ok": True, "data": self._with_auth_context(data, session)},
                )
            except (PortalError, ValueError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/signatures/temporary/people":
            session = self._require_auth_json()
            if session is None:
                return
            try:
                qs = parse_qs(parsed.query)
                scope = self._authorized_scope_or_error(
                    session,
                    (qs.get("scope") or ["ALL"])[0],
                )
                data = self.service.temporary_signature_people(
                    all_people=str((qs.get("all_people") or [""])[0]).lower() in {"1", "true", "yes"},
                    scope=scope,
                    query=(qs.get("q") or [""])[0],
                    notice_key=(qs.get("notice_key") or [""])[0],
                    limit=int((qs.get("limit") or ["80"])[0] or 80),
                    refresh=str((qs.get("refresh") or [""])[0]).lower() in {"1", "true", "yes"},
                )
                return self._send_json(
                    200,
                    {"ok": True, "data": self._with_auth_context(data, session)},
                )
            except (PortalError, ValueError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/auth/status":
            session = self._current_session()
            data = PortalRuntime.auth_manager.public_status(
                session,
                next_path=(parse_qs(parsed.query).get("next") or [self._request_target()])[0],
                redirect_uri=f"{self._request_base_url()}/api/auth/feishu/callback",
            )
            return self._send_json(200, {"ok": True, "data": data})
        if parsed.path == "/api/auth/login":
            qs = parse_qs(parsed.query)
            next_path = (qs.get("next") or ["/"])[0]
            redirect_uri = f"{self._request_base_url()}/api/auth/feishu/callback"
            try:
                login_url = PortalRuntime.auth_manager.start_login(
                    redirect_uri=redirect_uri,
                    next_path=next_path,
                )
            except PortalError as exc:
                return self._send_html_message(500, "飞书登录未启用", PortalAuthManager.public_login_error(exc))
            return self._send_redirect(login_url)
        if parsed.path == "/api/auth/feishu/callback":
            qs = parse_qs(parsed.query)
            code = (qs.get("code") or [""])[0]
            state = (qs.get("state") or [""])[0]
            redirect_uri = f"{self._request_base_url()}/api/auth/feishu/callback"
            try:
                session_id, next_path = PortalRuntime.auth_manager.complete_login(
                    code=code,
                    state=state,
                    redirect_uri=redirect_uri,
                )
            except PortalError as exc:
                return self._send_html_message(400, "飞书登录失败", PortalAuthManager.public_login_error(exc))
            return self._send_redirect(
                next_path,
                set_cookie=PortalRuntime.auth_manager.cookie_header(session_id),
            )
        if parsed.path == "/api/auth/logout":
            PortalRuntime.auth_manager.clear_session(
                self._cookie_value(AUTH_COOKIE_NAME)
            )
            return self._send_redirect(
                "/",
                set_cookie=PortalRuntime.auth_manager.clear_cookie_header(),
            )
        session = self._require_auth_json()
        if session is None:
            return
        if parsed.path == "/api/bootstrap":
            qs = parse_qs(parsed.query)
            scope = (qs.get("scope") or ["ALL"])[0]
            try:
                scope = self._authorized_scope_or_error(session, scope)
                ongoing = self._get_ongoing(scope)
                self._reconcile_orphan_started_items(scope, ongoing)
                open_id = str((session.get("user") or {}).get("open_id") or "")
                from .module_access import profession_query
                professional_scope = profession_query(PortalRuntime.auth_manager, session)
                data = self._cached_service_payload(
                    (
                        "bootstrap",
                        open_id,
                        professional_scope.get('professions'),
                        scope,
                        self._ongoing_items_marker(ongoing),
                    ),
                    lambda: self.service.get_bootstrap(
                        scope=scope, ongoing_items=ongoing, **professional_scope
                    ),
                )
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(
                            self._with_runtime_warnings(data), session
                        ),
                    },
                )
            except PortalError as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/scope-overview":
            try:
                ongoing = self._get_ongoing("ALL")
                self._reconcile_orphan_started_items("ALL", ongoing)
                allowed_options = PortalRuntime.auth_manager.filter_scope_options(
                    SCOPE_OPTIONS, session
                )
                allowed_scopes = [
                    str(option.get("value") or "")
                    for option in allowed_options
                    if str(option.get("value") or "").strip()
                ]
                open_id = str((session.get("user") or {}).get("open_id") or "")
                from .module_access import profession_query
                professional_scope = profession_query(PortalRuntime.auth_manager, session)
                data = self._cached_service_payload(
                    (
                        "scope-overview",
                        open_id,
                        professional_scope.get('professions'),
                        tuple(sorted(allowed_scopes)),
                        self._ongoing_items_marker(ongoing),
                    ),
                    lambda: self.service.get_scope_overview(
                        ongoing_items=ongoing,
                        scopes=allowed_scopes,
                        include_prepared=False,
                        **professional_scope,
                    ),
                )
                data = PortalRuntime.auth_manager.filter_scope_overview(data, session)
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(
                            self._with_runtime_warnings(data), session
                        ),
                    },
                )
            except PortalError as exc:
                return self._send_json(500, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/daily-tasks":
            qs = parse_qs(parsed.query)
            try:
                from .module_access import profession_query

                scope = self._authorized_scope_or_error(
                    session, (qs.get("scope") or ["ALL"])[0]
                )
                data = self.service.get_daily_task_checklist(
                    scope=scope,
                    date=(qs.get("date") or [""])[0],
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(
                            self._with_runtime_warnings(data), session
                        ),
                    },
                )
            except PortalError as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/history-summary":
            qs = parse_qs(parsed.query)
            try:
                from .module_access import profession_query

                scope = self._authorized_scope_or_error(
                    session, (qs.get("scope") or ["ALL"])[0]
                )
                payload = self.service.get_history_summary(
                    scope=scope,
                    month=(qs.get("month") or [""])[0],
                    work_type=(qs.get("work_type") or ["all"])[0],
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(
                            self._with_runtime_warnings(payload), session
                        ),
                    },
                )
            except PortalError as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/handover-links":
            try:
                data = PortalRuntime.auth_manager.filter_handover_links(
                    self.service.get_handover_links(), session
                )
                return self._send_json(
                    200,
                    {"ok": True, "data": self._with_auth_context(data, session)},
                )
            except PortalError as exc:
                return self._send_json(500, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/events/monthly":
            qs = parse_qs(parsed.query)
            try:
                scope = self._authorized_scope_or_error(
                    session, (qs.get("scope") or ["ALL"])[0]
                )
                month = (qs.get("month") or [""])[0]
                from .module_access import profession_query
                data = PortalRuntime.service.get_event_monthly_snapshot(
                    scope=scope,
                    month=month,
                    date_field=(qs.get("date_field") or [""])[0],
                    **profession_query(PortalRuntime.auth_manager, session),
                )
                return self._send_json(
                    200,
                    {"ok": True, "data": self._with_auth_context(data, session)},
                )
            except PortalError as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/events/overview":
            qs = parse_qs(parsed.query)
            try:
                month = (qs.get("month") or [""])[0]
                from .module_access import profession_query
                data = PortalRuntime.service.get_event_monthly_overview(month=month, **profession_query(PortalRuntime.auth_manager, session))
                return self._send_json(
                    200,
                    {"ok": True, "data": self._with_auth_context(data, session)},
                )
            except PortalError as exc:
                return self._send_json(500, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/auth/permissions":
            if not self._require_admin_json(session):
                return
            data = PortalRuntime.auth_manager.get_permissions_payload()
            return self._send_json(
                200,
                {"ok": True, "data": self._with_auth_context(data, session)},
            )
        if parsed.path == "/api/auth/permission-directory":
            if not self._require_admin_json(session):
                return
            try:
                qs = parse_qs(parsed.query)
                data = self.service.get_permission_directory_people(
                    force_refresh=(qs.get("refresh") or [""])[0]
                    in {"1", "true", "True"},
                    query=(qs.get("q") or [""])[0],
                )
                permissions = PortalRuntime.auth_manager.get_permissions_payload()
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
                return self._send_json(
                    200,
                    {"ok": True, "data": self._with_auth_context(data, session)},
                )
            except Exception as exc:
                return self._send_json(500, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/auth/permission-requests/current":
            user = session.get("user") if isinstance(session.get("user"), dict) else {}
            request = PortalRuntime.auth_manager.get_current_permission_request(
                str(user.get("open_id") or "")
            )
            data = {"request": request or None}
            return self._send_json(
                200,
                {"ok": True, "data": self._with_auth_context(data, session)},
            )
        if parsed.path == "/api/records":
            qs = parse_qs(parsed.query)
            try:
                scope = self._authorized_scope_or_error(
                    session, (qs.get("scope") or ["ALL"])[0]
                )
                ongoing = self._get_ongoing(scope)
                self._reconcile_orphan_started_items(scope, ongoing)
                month = (qs.get("month") or [""])[0]
                specialty = (qs.get("specialty") or [""])[0]
                open_id = str((session.get("user") or {}).get("open_id") or "")
                from .module_access import profession_query
                professional_scope = profession_query(PortalRuntime.auth_manager, session)
                payload = self._cached_service_payload(
                    (
                        "records",
                        open_id,
                        professional_scope.get('professions'),
                        scope,
                        month,
                        specialty,
                        self._ongoing_items_marker(ongoing),
                    ),
                    lambda: self.service.query_records(
                        month=month,
                        specialty=specialty,
                        scope=scope,
                        ongoing_items=ongoing,
                        ongoing_items_authoritative=True,
                        **professional_scope,
                    ),
                )
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(
                            self._with_runtime_warnings(payload), session
                        ),
                    },
                )
            except PortalError as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/workbench":
            qs = parse_qs(parsed.query)
            try:
                scope = self._authorized_scope_or_error(
                    session, (qs.get("scope") or ["ALL"])[0]
                )
                ongoing = self._get_ongoing(scope)
                self._reconcile_orphan_started_items(scope, ongoing)
                month = (qs.get("month") or [""])[0]
                specialty = (qs.get("specialty") or [""])[0]
                search = (qs.get("search") or [""])[0]
                work_type = str((qs.get("work_type") or [""])[0] or "").strip()
                raw_sections = str((qs.get("sections") or [""])[0] or "").strip()
                sections = tuple(
                    item.strip().lower()
                    for item in raw_sections.split(",")
                    if item.strip()
                )
                open_id = str((session.get("user") or {}).get("open_id") or "")
                from .module_access import profession_query
                professional_scope = profession_query(PortalRuntime.auth_manager, session)
                payload = self._cached_service_payload(
                    (
                        "workbench",
                        open_id,
                        professional_scope.get('professions'),
                        scope,
                        month,
                        specialty,
                        search,
                        work_type,
                        sections,
                        self._ongoing_items_marker(ongoing),
                    ),
                    lambda: self.service.query_records(
                        month=month,
                        specialty=specialty,
                        search=search,
                        scope=scope,
                        ongoing_items=ongoing,
                        work_type=work_type,
                        sections=sections,
                        ongoing_items_authoritative=True,
                        **professional_scope,
                    ),
                )
                if work_type and isinstance(payload, dict):
                    payload = dict(payload)
                    payload["records"] = [
                        item
                        for item in (payload.get("records") or [])
                        if str((item or {}).get("work_type") or "maintenance") == work_type
                    ]
                    type_count = 0
                    with suppress(Exception):
                        type_count = int(float((payload.get("record_type_counts") or {}).get(work_type, 0)))
                    if not payload["records"] and type_count > 0:
                        broad_payload = self.service.query_records(
                            month=month,
                            specialty=specialty,
                            search=search,
                            scope=scope,
                            ongoing_items=ongoing,
                            work_type="",
                            sections=sections,
                            ongoing_items_authoritative=True,
                            **professional_scope,
                        )
                        if isinstance(broad_payload, dict):
                            payload["records"] = [
                                item
                                for item in (broad_payload.get("records") or [])
                                if str((item or {}).get("work_type") or "maintenance") == work_type
                            ]
                            payload["record_type_counts"] = (
                                broad_payload.get("record_type_counts")
                                or payload.get("record_type_counts")
                                or {}
                            )
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(
                            self._with_runtime_warnings(payload), session
                        ),
                    },
                )
            except PortalError as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/refresh":
            if not self._require_admin_json(session):
                return
            qs = parse_qs(parsed.query)
            try:
                scope = self._authorized_scope_or_error(
                    session, (qs.get("scope") or ["ALL"])[0]
                )
                refresh_result = PortalRuntime.request_source_refresh(force=True)
                refreshed = bool(refresh_result.get("refreshed", False))
                ongoing = self._get_ongoing(scope)
                self._reconcile_orphan_started_items(scope, ongoing, force=True)
                data = self.service.get_bootstrap(
                    scope=scope, ongoing_items=ongoing
                )
                data["source_refresh_triggered"] = refreshed
                data.update(refresh_result)
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(
                            self._with_runtime_warnings(data), session
                        ),
                    },
                )
            except PortalError as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/maintenance-refresh":
            qs = parse_qs(parsed.query)
            try:
                self._authorized_scope_or_error(
                    session, (qs.get("scope") or ["ALL"])[0]
                )
                data = PortalRuntime.start_maintenance_source_refresh()
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(
                            self._with_runtime_warnings(data), session
                        ),
                    },
                )
            except PortalError as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/repair-refresh":
            qs = parse_qs(parsed.query)
            try:
                self._authorized_scope_or_error(
                    session, (qs.get("scope") or ["ALL"])[0]
                )
                data = PortalRuntime.request_repair_source_refresh()
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(
                            self._with_runtime_warnings(data), session
                        ),
                    },
                )
            except PortalError as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/change-refresh":
            qs = parse_qs(parsed.query)
            try:
                self._authorized_scope_or_error(
                    session, (qs.get("scope") or ["ALL"])[0]
                )
                data = PortalRuntime.start_change_source_refresh()
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(
                            self._with_runtime_warnings(data), session
                        ),
                    },
                )
            except PortalError as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/source-refresh-status":
            qs = parse_qs(parsed.query)
            try:
                self._authorized_scope_or_error(
                    session, (qs.get("scope") or ["ALL"])[0]
                )
                data = PortalRuntime.source_refresh_status(
                    (qs.get("kind") or [""])[0],
                    month=(qs.get("month") or [""])[0],
                )
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(
                            self._with_runtime_warnings(data), session
                        ),
                    },
                )
            except PortalError as exc:
                return self._send_json(400, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/workbench-actions/receipt":
            operation_id = (parse_qs(parsed.query).get("operation_id") or [""])[0]
            job = self.service.notice_job_for_operation(operation_id, session)
            visible = job and self._job_visible_to_session(job, session)
            return self._send_json(200, {"ok": True, "data": {"job_id": job["job_id"] if visible else ""}})
        if parsed.path.startswith("/api/jobs/"):
            job_id = parsed.path.rsplit("/", 1)[-1].strip()
            job = self.service.get_job(job_id)
            if not job:
                return self._send_json(404, {"ok": False, "error": "任务不存在"})
            if not self._job_visible_to_session(job, session):
                return self._send_json(403, {"ok": False, "error": "无权查看该任务。"})
            return self._send_json(200, {"ok": True, "data": job})
        return self._send_json(404, {"ok": False, "error": "Not Found"})

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path.startswith("/api/signatures/management/"):
            return self._signature_management_response(parsed, "POST")
        if parsed.path == "/api/auth/logout":
            PortalRuntime.auth_manager.clear_session(
                self._cookie_value(AUTH_COOKIE_NAME)
            )
            body = json.dumps({"ok": True, "data": {}}, ensure_ascii=False).encode(
                "utf-8"
            )
            return self._write_response(
                200,
                {
                    "Content-Type": "application/json; charset=utf-8",
                    "Set-Cookie": PortalRuntime.auth_manager.clear_cookie_header(),
                },
                body,
            )
        if parsed.path == "/api/signatures/usage-confirm":
            try:
                length = int(self.headers.get("Content-Length") or "0")
                if length > 16 * 1024:
                    raise ValueError("签名确认请求过大。")
                raw = self.rfile.read(max(0, length)).decode("utf-8", errors="ignore")
                form = parse_qs(raw)
                token = (form.get("token") or [""])[0]
                decision = (form.get("decision") or form.get("action") or [""])[0]
                data = self.service.decide_signature_usage(
                    token=token,
                    decision=decision,
                )
                return self._send_signature_usage_confirmation_page(
                    token=token,
                    data=data,
                    result_message="已确认允许使用签名。"
                    if str(data.get("status") or "") == "confirmed"
                    else "已拒绝本次使用签名。",
                )
            except (PortalError, ValueError) as exc:
                return self._send_html_message(400, "签名确认失败", str(exc))
        if parsed.path == "/api/events/refresh":
            session = self._require_auth_json()
            if session is None:
                return
            qs = parse_qs(parsed.query)
            try:
                scope = self._authorized_scope_or_error(
                    session, (qs.get("scope") or ["ALL"])[0]
                )
                month = (qs.get("month") or [""])[0]
                data = PortalRuntime.start_event_month_refresh(month)
                data["scope"] = scope
                return self._send_json(
                    200,
                    {"ok": True, "data": self._with_auth_context(data, session)},
                )
            except PortalError as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/signatures/save":
            try:
                session = self._current_session()
                payload = self._read_json_body(max_bytes=4 * 1024 * 1024)
                record_id = str(payload.get("record_id") or "")
                link_token = str(payload.get("token") or "")
                token_consumed = False
                if not link_token:
                    return self._send_json(403, {"ok": False, "error": "请从首页指纹入口发送签名链接。"})
                if link_token:
                    token_consumed = self.service.consume_signature_link_token(
                        record_id=record_id,
                        token=link_token,
                    )
                    if not token_consumed:
                        return self._send_json(403, {"ok": False, "error": "签名链接无效或已过期。"})
                user = session.get("user") if isinstance(session, dict) and isinstance(session.get("user"), dict) else {}
                try:
                    data = self.service.save_signature_for_person(
                        record_id=record_id,
                        signature_png=str(payload.get("signature_png") or ""),
                        signer_name=str(payload.get("signer_name") or ""),
                        operator_open_id=str(user.get("open_id") or ""),
                        operator_name=str(user.get("name") or user.get("en_name") or ""),
                        require_operator_match=False,
                    )
                except Exception:
                    if token_consumed:
                        self.service.release_signature_link_token(
                            record_id=record_id,
                            token=link_token,
                        )
                    raise
                return self._send_json(200, {"ok": True, "data": data})
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(400, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/signatures/external/save":
            return self._send_json(410, {"ok": False, "error": "签名采集已统一到首页指纹入口，请刷新页面。"})
        if parsed.path == "/api/signatures/temporary/create":
            return self._send_json(410, {"ok": False, "error": "签名采集已统一到首页指纹入口，请刷新页面。"})
        if parsed.path == "/api/signatures/temporary/save":
            try:
                payload = self._read_json_body(max_bytes=4 * 1024 * 1024)
                temp_id = str(payload.get("temporary_id") or "")
                token = str(payload.get("token") or "")
                if not token:
                    return self._send_json(403, {"ok": False, "error": "请从首页指纹入口发送签名链接。"})
                data = self.service.save_temporary_signature(
                    temp_id=temp_id,
                    token=token,
                    signature_png=str(payload.get("signature_png") or ""),
                )
                return self._send_json(200, {"ok": True, "data": data})
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(400, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/signatures/send-link":
            return self._send_json(410, {"ok": False, "error": "签名采集已统一到首页指纹入口，请刷新页面。"})
        if parsed.path == "/api/signatures/usage-confirmations/send":
            from .signature_usage_cards import enqueue_delivery
            session = self._require_auth_json()
            if session is None:
                return
            try:
                payload = self._read_json_body(max_bytes=256 * 1024)
                scope = self._authorized_scope_or_error(
                    session,
                    str(payload.get("scope") or "ALL"),
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = enqueue_delivery(
                    self.service,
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
                    or self._request_base_url(),
                    operator_open_id=str(user.get("open_id") or ""),
                    operator_name=str(user.get("name") or user.get("en_name") or ""),
                )
                return self._send_json(202, {"ok": True, "data": data})
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(400, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/signatures/temporary/send-link":
            return self._send_json(410, {"ok": False, "error": "签名采集已统一到首页指纹入口，请刷新页面。"})
        if parsed.path == "/api/engineer/mop/bind":
            try:
                payload = self._read_json_body(max_bytes=512 * 1024)
                scope = self._authorized_scope_or_error(
                    session, str(payload.get("scope") or "ALL")
                )
                payload["scope"] = scope
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = self.service.bind_engineer_mop_notice(
                    payload=payload,
                    updated_by=str(user.get("open_id") or ""),
                )
                PortalRuntime.clear_payload_cache()
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(data, session),
                    },
                )
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/engineer/mop/fill":
            try:
                payload = self._read_json_body(max_bytes=4 * 1024 * 1024)
                scope = self._authorized_scope_or_error(
                    session, str(payload.get("scope") or "ALL")
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = self.service.fill_engineer_mop_file(
                    **engineer_mop_fill_kwargs_from_payload(payload, scope=scope),
                    operator_open_id=str(user.get("open_id") or ""),
                )
                if parse_qs(parsed.query).get("download", [""])[0] == "1":
                    return self._write_response(
                        200,
                        {
                            "Content-Type": mimetypes.guess_type(str(data["file_name"]))[0] or "application/octet-stream",
                            "Content-Disposition": "attachment; filename*=UTF-8''" + quote(str(data["file_name"]), safe=""),
                            "Cache-Control": "no-store",
                        },
                        Path(str(data["path"])).read_bytes(),
                    )
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(data, session),
                    },
                )
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/engineer/mop/upload-signed":
            try:
                payload = self._read_json_body(max_bytes=4 * 1024 * 1024)
                scope = self._authorized_scope_or_error(
                    session, str(payload.get("scope") or "ALL")
                )
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = self.service.upload_signed_engineer_mop_file(
                    **engineer_mop_upload_signed_kwargs_from_payload(
                        payload,
                        scope=scope,
                        operator_open_id=str(user.get("open_id") or ""),
                        operator_name=str(user.get("name") or ""),
                    ),
                )
                PortalRuntime.clear_payload_cache()
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(data, session),
                    },
                )
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/engineer/mop/reset":
            try:
                payload = self._read_json_body(max_bytes=256 * 1024)
                scope = self._authorized_scope_or_error(
                    session, str(payload.get("scope") or "ALL")
                )
                data = self.service.reset_engineer_mop_file(
                    scope=scope,
                    filled_file_path=str(payload.get("filled_file_path") or ""),
                    mop_record_id=str(payload.get("mop_record_id") or ""),
                    file_token=str(payload.get("file_token") or ""),
                    file_name=str(payload.get("file_name") or ""),
                )
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(data, session),
                    },
                )
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path in {"/api/maintenance-actions", "/api/workbench-actions"}:
            try:
                payload = self._read_json_body()
                from .account_policy import require_notice_delete
                from .module_access import require_module
                work_type = str(payload.get("work_type") or "maintenance").strip()
                require_module(PortalRuntime.auth_manager, session, work_type)
                if str(payload.get("action", "")).startswith(("delete", "remove")):
                    require_notice_delete(PortalRuntime.auth_manager, session, work_type)
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                payload["scope"] = scope
                payload["_auth_open_id"] = str((session.get("user") or {}).get("open_id") or "")
                payload["_auth_user_name"] = str(
                    (session.get("user") or {}).get("name")
                    or (session.get("user") or {}).get("en_name")
                    or ""
                )
                from .notice_actions import bind_notice_job, workbench_draft_admission
                admission = workbench_draft_admission(PortalRuntime, session, payload)
                job_id, should_start = self.service.create_action_job(payload, **admission)
                try:
                    bind_notice_job(PortalRuntime, job_id)
                except (OSError, sqlite3.Error):
                    if not ((self.service.get_job(job_id) or {}).get('request') or {}).get('_admin_impersonation_id'):
                        raise
                job = self.service.get_job(job_id) or {}
                if should_start or (admission and job.get("phase") in {"accepted", "queued", "event_waiting"}):
                    PortalRuntime.clear_payload_cache()
                    if admission:
                        PortalRuntime.enqueue_action_job(job_id, if_missing=True)
                    else:
                        PortalRuntime.enqueue_initial_message_or_upload_job(job_id)
                job = self.service.get_job(job_id) or {}
                return self._send_json(
                    202,
                    {
                        "ok": True,
                        "data": {
                            "job_id": job_id,
                            "accepted_at": job.get("accepted_at") or 0,
                            "draft_version": (job.get('request') or {}).get('draft_version') or 0,
                            "supersedes_job_ids": job.get("supersedes_job_ids") or [],
                            "initial_phase": job.get("phase") or "accepted",
                        },
                    },
                )
            except PortalConfirmationRequiredError as exc:
                return self._send_json(exc.status_code, {"ok": False, "error": str(exc),
                    "error_code": exc.error_code, "details": exc.details})
            except PortalConflictError as exc:
                return self._send_json(409, {"ok": False, "error": str(exc)})
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path in {"/api/change-target-candidates", "/api/notice-target-candidates"}:
            try:
                from .module_access import profession_query

                professional_scope = profession_query(PortalRuntime.auth_manager, session)
                payload = self._read_json_body()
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
                if parsed.path == "/api/change-target-candidates":
                    data = self.service.lookup_change_target_candidates(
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
                        **professional_scope,
                    )
                else:
                    data = self.service.lookup_notice_target_candidates(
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
                        **({
                            "view": "picker",
                            "include_current_month_finished": lookup_context == "planned_target_table",
                            "allow_unscoped_target": PortalRuntime.auth_manager.is_admin(session),
                        } if payload.get("view") == "picker" else {}),
                        **professional_scope,
                    )
                return self._send_json(200, {"ok": True, "data": data})
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/ongoing-items/delete":
            try:
                payload = self._read_json_body()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                payload["scope"] = scope
                payload["_auth_open_id"] = str((session.get("user") or {}).get("open_id") or "")
                payload["_auth_user_name"] = str(
                    (session.get("user") or {}).get("name")
                    or (session.get("user") or {}).get("en_name")
                    or ""
                )
                self.service.validate_ongoing_delete_item(payload, scope=scope)
                from .account_policy import require_notice_delete
                require_notice_delete(PortalRuntime.auth_manager, session, str(payload.get("work_type") or "maintenance").strip())
                callback = PortalRuntime.ongoing_delete_callback
                if callback is None:
                    return self._send_json(
                        503,
                        {"ok": False, "error": "主窗口删除通道未连接，请确认 Qt 主程序仍在运行。"},
                    )
                try:
                    accepted = callback(payload)
                except Exception as exc:
                    return self._send_json(500, {"ok": False, "error": str(exc)})
                if isinstance(accepted, dict):
                    qt_deleted = bool(accepted.get("ok"))
                    error = str(
                        accepted.get("error")
                        or accepted.get("message")
                        or ""
                    ).strip()
                else:
                    qt_deleted = bool(accepted)
                    error = ""
                if not qt_deleted:
                    return self._send_json(
                        409,
                        {
                            "ok": False,
                            "error": error or "Qt 主界面拒绝删除该条目。",
                            "data": (
                                dict(accepted)
                                if isinstance(accepted, dict)
                                else {}
                            ),
                        },
                    )
                cleanup_payload = dict(payload)
                if isinstance(accepted, dict):
                    for identity_field in ("source_record_id", "work_type"):
                        resolved_value = str(
                            accepted.get(identity_field) or ""
                        ).strip()
                        if resolved_value:
                            cleanup_payload[identity_field] = resolved_value
                data = {"deleted": True, "scope": scope}
                if isinstance(accepted, dict):
                    for field_name in (
                        "work_status_removed",
                        "daily_summary_removed",
                        "source_plan_reset",
                    ):
                        if field_name in accepted:
                            data[field_name] = accepted[field_name]
                if not bool(
                    accepted.get("local_cleanup_completed")
                    if isinstance(accepted, dict)
                    else False
                ):
                    data.update(
                        self.service.discard_deleted_ongoing_state(
                            cleanup_payload,
                            scope=scope,
                            reset_source_plan=bool(
                                accepted.get("remote_deleted")
                                if isinstance(accepted, dict)
                                else False
                            ),
                        )
                    )
                PortalRuntime.clear_payload_cache()
                data["qt_deleted"] = True
                data["remote_deleted"] = bool(
                    accepted.get("remote_deleted")
                    if isinstance(accepted, dict)
                    else False
                )
                return self._send_json(200, {"ok": True, "data": data})
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/ongoing-items/remove-local":
            return self._send_json(
                410,
                {
                    "ok": False,
                    "error": "“移除显示”功能已下线，请使用“删除通告”。",
                },
            )
            try:
                payload = self._read_json_body()
                payload = normalize_notice_identity_payload(payload)
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or "ALL"
                )
                payload["scope"] = scope
                payload["_auth_open_id"] = str((session.get("user") or {}).get("open_id") or "")
                payload["_auth_user_name"] = str(
                    (session.get("user") or {}).get("name")
                    or (session.get("user") or {}).get("en_name")
                    or ""
                )
                self.service.validate_ongoing_delete_item(payload, scope=scope)
                result = PortalRuntime.execute_local_remove_active_item(
                    {"data_dict": payload}
                )
                if not bool((result or {}).get("ok")):
                    return self._send_json(
                        409,
                        {"ok": False, "error": str((result or {}).get("message") or "本地移除失败。")},
                    )
                data: dict[str, Any] = {"deleted": True, "scope": scope}
                if not bool((result or {}).get("local_cleanup_completed")):
                    data.update(
                        self.service.hide_ongoing_item(
                            payload,
                            scope=scope,
                            deleted_by=payload["_auth_open_id"],
                        )
                    )
                    data.update(
                        self.service.discard_deleted_ongoing_state(payload, scope=scope)
                    )
                for field_name in (
                    "work_status_removed",
                    "daily_summary_removed",
                    "source_plan_reset",
                ):
                    if field_name in (result or {}):
                        data[field_name] = result[field_name]
                PortalRuntime.clear_payload_cache()
                event_id = (result or {}).get("qt_event_id") or ""
                if not event_id:
                    event_id = PortalRuntime.state_store.enqueue_outbox_event(
                        "qt_action",
                        {
                            "kind": "active_delete",
                            "payload": {
                                "active_item_id": str(payload.get("active_item_id") or ""),
                                "record_id": str(
                                    (result or {}).get("record_id")
                                    or payload.get("target_record_id")
                                    or ""
                                ),
                                "source_record_id": str(payload.get("source_record_id") or ""),
                                "work_type": str(payload.get("work_type") or ""),
                                "notice_type": str(payload.get("notice_type") or ""),
                            },
                        },
                    )
                data["qt_deleted"] = bool(
                    result.get("qt_removed") or result.get("already_absent")
                )
                data["qt_event_id"] = event_id
                data["remote_deleted"] = False
                return self._send_json(200, {"ok": True, "data": data})
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/handover-links":
            if not self._require_admin_json(session):
                return
            try:
                payload = self._read_json_body()
                data = self.service.save_handover_links(
                    payload.get("links") or {},
                    password=str(payload.get("password") or ""),
                )
                data = PortalRuntime.auth_manager.filter_handover_links(data, session)
                return self._send_json(
                    200, {"ok": True, "data": self._with_auth_context(data, session)}
                )
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(400, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/handover-links-auth":
            if not self._require_admin_json(session):
                return
            try:
                payload = self._read_json_body()
                ok = self.service.verify_handover_settings_password(
                    str(payload.get("password") or "")
                )
                if not ok:
                    return self._send_json(403, {"ok": False, "error": "设置密码错误。"})
                return self._send_json(200, {"ok": True, "data": {"authorized": True}})
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(400, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/handover-password-reset/request":
            if not self._require_admin_json(session):
                return
            try:
                data = self.service.request_handover_password_reset()
                return self._send_json(200, {"ok": True, "data": data})
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(400, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/handover-password-reset/confirm":
            if not self._require_admin_json(session):
                return
            try:
                payload = self._read_json_body()
                data = self.service.reset_handover_password_with_code(
                    reset_id=str(payload.get("reset_id") or ""),
                    code=str(payload.get("code") or ""),
                    new_password=str(payload.get("new_password") or ""),
                )
                return self._send_json(200, {"ok": True, "data": data})
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(400, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/auth/permission-requests":
            try:
                payload = self._read_json_body()
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                data = PortalRuntime.auth_manager.create_permission_request(
                    open_id=str(user.get("open_id") or ""),
                    name=str(user.get("name") or user.get("en_name") or "飞书用户"),
                    scopes=payload.get("scopes") or [],
                    reason=str(payload.get("reason") or ""),
                )
                code = str(data.pop("code") or "")
                recipients = PortalRuntime.auth_manager.admin_open_ids()
                labels = "、".join(data.get("requested_scope_labels") or [])
                reason = str(data.get("reason") or "").strip() or "未填写"
                text = (
                    "南通基地-运维灯塔工作台权限申请。\n"
                    f"申请人：{data.get('name') or '飞书用户'}\n"
                    f"openid：{data.get('open_id') or ''}\n"
                    f"申请范围：{labels}\n"
                    f"申请原因：{reason}\n"
                    f"申请编号：{data.get('request_id') or ''}\n"
                    f"验证码：{code}\n"
                    f"有效期至：{data.get('expires_at') or ''}\n"
                    "请管理员确认申请人身份和申请范围后，再将验证码告知申请人。"
                )
                ok, message, _ = _send_text_to_open_ids_guarded(text, recipients)
                if not ok:
                    PortalRuntime.auth_manager.mark_permission_request_notify_failed(
                        str(data.get("request_id") or "")
                    )
                    raise PortalError(f"通知管理员失败: {message}")
                activated = PortalRuntime.auth_manager.activate_permission_request(
                    str(data.get("request_id") or "")
                )
                data.update(activated)
                PortalRuntime.auth_manager.supersede_other_permission_requests(
                    open_id=str(data.get("open_id") or ""),
                    keep_request_id=str(data.get("request_id") or ""),
                )
                data["notification"] = {
                    "ok": True,
                    "recipients_count": len(recipients),
                    "message": "已发送给管理员",
                }
                return self._send_json(
                    200,
                    {"ok": True, "data": self._with_auth_context({"request": data}, session)},
                )
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(400, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/auth/permission-requests/confirm":
            try:
                payload = self._read_json_body()
                user = session.get("user") if isinstance(session.get("user"), dict) else {}
                permissions = PortalRuntime.auth_manager.confirm_permission_request(
                    open_id=str(user.get("open_id") or ""),
                    request_id=str(payload.get("request_id") or ""),
                    code=str(payload.get("code") or ""),
                    updated_by=str(user.get("open_id") or "permission_request"),
                )
                refreshed_session = self._current_session() or session
                data = {
                    "approved": True,
                    "permissions": permissions,
                }
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(data, refreshed_session),
                    },
                )
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(400, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/auth/permissions":
            if not self._require_admin_json(session):
                return
            try:
                payload = self._read_json_body()
                actor = session.get("user") if isinstance(session.get("user"), dict) else {}
                data, changed_open_ids = PortalRuntime.auth_manager.save_permissions_payload(
                    payload.get("users") or [],
                    updated_by=str(actor.get("open_id") or ""),
                )
                if changed_open_ids:
                    actor_name = str(actor.get("name") or actor.get("en_name") or "管理员")
                    text = (
                        "南通基地-运维灯塔工作台权限已更新。\n"
                        f"操作人：{actor_name}\n"
                        "请重新进入门户或刷新页面查看最新楼栋权限。"
                    )
                    threading.Thread(
                        target=_send_text_to_open_ids_guarded,
                        args=(text, changed_open_ids),
                        name="LANPortalPermissionNotify",
                        daemon=True,
                    ).start()
                    notify_message = "已加入飞书通知队列"
                else:
                    notify_message = "无权限变更通知"
                data["changed_open_ids"] = changed_open_ids
                data["notification"] = {
                    "ok": True,
                    "message": notify_message,
                    "recipients_count": len(changed_open_ids),
                }
                return self._send_json(
                    200,
                    {"ok": True, "data": self._with_auth_context(data, session)},
                )
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(400, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/auth/permission-directory/grant":
            if not self._require_admin_json(session):
                return
            try:
                payload = self._read_json_body()
                resolved = self.service.resolve_permission_directory_grants(
                    payload.get("record_ids") or [],
                    payload.get("scopes") or [],
                )
                grants = resolved.get("grants") or []
                if not grants:
                    failed = resolved.get("failed") or []
                    raise PortalError(
                        str((failed[0] if failed else {}).get("error") or "没有可授权的人员")
                    )
                actor = session.get("user") if isinstance(session.get("user"), dict) else {}
                data, changed_open_ids, items = (
                    PortalRuntime.auth_manager.bulk_merge_permission_users(
                        grants,
                        updated_by=str(actor.get("open_id") or ""),
                    )
                )
                if changed_open_ids:
                    actor_name = str(actor.get("name") or actor.get("en_name") or "管理员")
                    text = (
                        "南通基地-运维灯塔工作台权限已更新。\n"
                        f"操作人：{actor_name}\n"
                        "请重新进入门户或刷新页面查看最新楼栋权限。"
                    )
                    threading.Thread(
                        target=_send_text_to_open_ids_guarded,
                        args=(text, changed_open_ids),
                        name="LANPortalPermissionDirectoryNotify",
                        daemon=True,
                    ).start()
                response = {
                    "permissions": data,
                    "items": items,
                    "failed": resolved.get("failed") or [],
                    "changed_count": len(changed_open_ids),
                    "selected_count": int(resolved.get("selected_count") or 0),
                }
                return self._send_json(
                    200,
                    {"ok": True, "data": self._with_auth_context(response, session)},
                )
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(400, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/auth/permissions/remove":
            if not self._require_admin_json(session):
                return
            try:
                payload = self._read_json_body()
                open_id = str(payload.get("open_id") or "").strip()
                actor = session.get("user") if isinstance(session.get("user"), dict) else {}
                actor_open_id = str(actor.get("open_id") or "").strip()
                if open_id and open_id == actor_open_id:
                    raise PortalError("不能删除当前登录管理员自己的权限。")
                permissions, removed = PortalRuntime.auth_manager.remove_permission_user(
                    open_id,
                    updated_by=actor_open_id,
                )
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": self._with_auth_context(
                            {"permissions": permissions, "removed": removed},
                            session,
                        ),
                    },
                )
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(400, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/generate":
            try:
                payload = self._read_json_body()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or PortalRuntime.auth_manager.default_scope(session) or "ALL"
                )
                drafts = payload.get("drafts") or []
                self.service.assert_generated_drafts_allowed(drafts, scope=scope)
                generated = self.service.generate_templates(drafts)
                return self._send_json(200, {"ok": True, "data": {"items": generated}})
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        if parsed.path == "/api/send-generated":
            if PortalRuntime.notice_callback is None:
                return self._send_json(
                    503,
                    {
                        "ok": False,
                        "error": "主窗口未连接，无法发送后回填主界面。",
                    },
                )
            try:
                payload = self._read_json_body()
                scope = self._authorized_scope_or_error(
                    session, payload.get("scope") or PortalRuntime.auth_manager.default_scope(session) or "ALL"
                )
                items = payload.get("items") or []
                self.service.assert_generated_items_allowed(items, scope=scope)
                results = self.service.send_generated_templates(
                    items, notice_callback=PortalRuntime.notice_callback
                )
                return self._send_json(200, {"ok": True, "data": {"items": results}})
            except (PortalError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(403, {"ok": False, "error": str(exc)})
        return self._send_json(404, {"ok": False, "error": "Not Found"})

    def _get_ongoing(self, scope: str) -> list[dict]:
        def _is_ended(item: dict) -> bool:
            return is_notice_confirmed_ended(item)

        def _qt_active_payloads(
            *, include_deleted: bool = False
        ) -> tuple[list[dict], bool]:
            payloads: list[dict] = []
            try:
                if include_deleted:
                    rows = PortalRuntime.state_store.list_qt_active_items(
                        include_deleted=True
                    )
                else:
                    # Qt loads this canonical projection as well.  Project before
                    # applying the browser scope filter so stale aliases of the
                    # same target record cannot expose different titles per UI.
                    rows = PortalRuntime.state_store.list_visible_qt_active_items()
            except Exception:
                return payloads, False
            for row in rows:
                if not isinstance(row, dict):
                    continue
                payload = row.get("payload") if isinstance(row.get("payload"), dict) else {}
                if not isinstance(payload, dict):
                    continue
                copied = dict(payload)
                copied.setdefault("active_item_id", str(row.get("active_item_id") or ""))
                copied.setdefault("target_record_id", str(row.get("record_id") or ""))
                copied.setdefault("record_id", str(row.get("record_id") or ""))
                if row.get("deleted_at") is not None:
                    copied["_qt_deleted_at"] = row.get("deleted_at")
                payloads.append(PortalRuntime._with_local_notice_images(copied))
            return payloads, True

        def _deleted_identity_keys(
            active_items: list[dict] | None = None,
            all_items: list[dict] | None = None,
        ) -> set[str]:
            active_keys: set[str] = set()
            for item in active_items or []:
                try:
                    active_keys.update(self.service._ongoing_merge_identity_keys(item))
                except Exception:
                    continue
            keys: set[str] = set()
            for item in all_items or []:
                if item.get("_qt_deleted_at") is None:
                    continue
                try:
                    keys.update(self.service._ongoing_merge_identity_keys(item))
                except Exception:
                    continue
            return {key for key in keys if key not in active_keys}

        def _not_deleted_by_qt(item: dict, deleted_keys: set[str]) -> bool:
            if not deleted_keys:
                return True
            try:
                return not bool(
                    self.service._ongoing_merge_identity_keys(item) & deleted_keys
                )
            except Exception:
                return True

        def _filter_items(items: list[dict], deleted_keys: set[str]) -> list[dict]:
            return [
                PortalRuntime._with_local_notice_images(item)
                for item in items
                if isinstance(item, dict)
                and not _is_ended(item)
                and _not_deleted_by_qt(item, deleted_keys)
                and self.service._scope_matches_item(scope, item)
            ]

        try:
            active_items, active_items_loaded = _qt_active_payloads()
            all_items, _ = _qt_active_payloads(include_deleted=True)
            deleted_keys = _deleted_identity_keys(active_items, all_items)
            if active_items_loaded:
                PortalRuntime.last_ongoing_error = ""
                return _filter_items(active_items, deleted_keys)
            snapshot = PortalRuntime.state_store.get_ongoing_snapshot()
            if snapshot.get("exists"):
                PortalRuntime.last_ongoing_error = ""
                return _filter_items(snapshot.get("items", []), deleted_keys)
        except Exception as exc:
            warning = f"SQLite 进行中状态读取失败: {exc}"
            PortalRuntime.last_ongoing_error = warning
            logging.warning(warning)
        callback = PortalRuntime.ongoing_callback
        if callback is None:
            if not PortalRuntime.last_ongoing_error:
                PortalRuntime.last_ongoing_error = ""
            return []
        try:
            result = callback("ALL")
            if isinstance(result, list):
                try:
                    PortalRuntime.state_store.replace_ongoing_items(result)
                except Exception as store_exc:
                    logging.warning(f"SQLite 进行中状态写入失败: {store_exc}")
            PortalRuntime.last_ongoing_error = ""
        except Exception as exc:
            warning = f"主界面进行中状态读取失败: {exc}"
            PortalRuntime.last_ongoing_error = warning
            logging.warning(warning)
            return []
        if not isinstance(result, list):
            return []
        filtered = [
            PortalRuntime._with_local_notice_images(item)
            for item in result
            if isinstance(item, dict)
            and not _is_ended(item)
            and self.service._scope_matches_item(scope, item)
        ]
        return filtered

    @classmethod
    def ensure_source_refresh_worker(cls) -> None:
        with cls.source_refresh_lock:
            if cls.source_refresh_thread and cls.source_refresh_thread.is_alive():
                return
            cls.source_refresh_stop = False
            cls.source_refresh_event.clear()
            cls.source_refresh_thread = threading.Thread(
                target=cls._source_refresh_loop,
                name="LANSourceSnapshotRefresh",
                daemon=True,
            )
            cls.source_refresh_thread.start()

    @classmethod
    def stop_source_refresh_worker(cls) -> None:
        with cls.source_refresh_lock:
            cls.source_refresh_stop = True
            cls.source_refresh_event.set()
            worker = cls.source_refresh_thread
        if worker and worker.is_alive():
            try:
                worker.join(timeout=2)
            except Exception:
                pass

    @classmethod
    def wake_source_refresh_worker(cls) -> None:
        cls.source_refresh_event.set()

    @classmethod
    def refresh_sources_once(
        cls,
        *,
        force: bool = False,
        min_interval_seconds: int = 60,
        defer_if_busy: bool = False,
    ) -> dict:
        if os.environ.get("CLIPFLOW_BACKEND_MOCK_EXTERNAL") == "1":
            return {"refreshed": False, "warnings": [], "mock_external": True}
        if defer_if_busy and cls.should_defer_source_refresh():
            pressure = cls.runtime_pressure()
            return {
                "refreshed": False,
                "warnings": [],
                "source_refresh_inflight": False,
                "source_refresh_reused": True,
                "source_refresh_deferred": True,
                "source_refresh_defer_reason": "当前存在待发送/待显示/待上传任务，后台源表刷新已避让。",
                "runtime_pressure": pressure,
            }
        if not cls.source_refresh_run_lock.acquire(blocking=False):
            return {
                "refreshed": False,
                "warnings": [],
                "source_refresh_inflight": True,
                "source_refresh_reused": True,
            }
        return cls._run_source_refresh_with_reserved_lock(
            force=force,
            min_interval_seconds=min_interval_seconds,
        )

    @classmethod
    def _run_source_refresh_with_reserved_lock(
        cls, *, force: bool, min_interval_seconds: int = 60
    ) -> dict:
        try:
            with cls.source_refresh_lock:
                cls.source_refresh_inflight = True
            refreshed = False
            warnings: list[str] = []
            try:
                if force:
                    cls.service.refresh()
                    refreshed = True
                else:
                    refreshed = bool(
                        cls.service.refresh_if_interval_elapsed(
                            min_interval_seconds=min_interval_seconds
                        )
                    )
                if refreshed and hasattr(
                    cls.service,
                    "refresh_notice_target_replicas",
                ):
                    target_refresh_result = (
                        cls.service.refresh_notice_target_replicas()
                    )
                    for target_warning in (
                        target_refresh_result.get("warnings") or []
                    ):
                        target_warning = str(target_warning or "").strip()
                        if target_warning and target_warning not in warnings:
                            warnings.append(target_warning)
                if refreshed:
                    try:
                        service_warnings = (
                            cls.service._current_load_warnings()
                            if hasattr(cls.service, "_current_load_warnings")
                            else list(getattr(cls.service, "_load_warnings", []) or [])
                        )
                    except Exception:
                        service_warnings = []
                    for service_warning in service_warnings or []:
                        service_warning = str(service_warning or "").strip()
                        if service_warning and service_warning not in warnings:
                            warnings.append(service_warning)
                if refreshed:
                    cls.clear_payload_cache()
                    source_end_result = cls._sync_confirmed_ended_source_fields()
                    for source_end_error in source_end_result.get("errors") or []:
                        warning = f"已结束通告源字段补写失败: {source_end_error}"
                        if warning not in warnings:
                            warnings.append(warning)
                    try:
                        cls.service.refresh_event_month_snapshot()
                    except Exception as exc:
                        warning = f"事件通告表后台同步失败: {exc}"
                        warnings.append(warning)
                        logging.warning(warning)
            except Exception as exc:
                warning = f"源表后台同步失败: {exc}"
                warnings.append(warning)
                load_warnings = getattr(cls.service, "_load_warnings", None)
                if isinstance(load_warnings, list) and warning not in load_warnings:
                    load_warnings.append(warning)
                try:
                    meta = (
                        cls.service._snapshot_meta()
                        if hasattr(cls.service, "_snapshot_meta")
                        else {"warnings": [warning]}
                    )
                    source_statuses = getattr(
                        cls.service,
                        "_source_refresh_status",
                        {},
                    )
                    recorded_failure = False
                    for source_key in getattr(
                        cls.state_store,
                        "SOURCE_TABLE_KEYS",
                        (),
                    ):
                        source_status = (
                            source_statuses.get(source_key)
                            if isinstance(source_statuses, dict)
                            else {}
                        )
                        source_error = (
                            str((source_status or {}).get("error") or "").strip()
                            if isinstance(source_status, dict)
                            else ""
                        )
                        if source_error:
                            cls.state_store.record_failed_source_table_snapshot(
                                source_key,
                                meta=meta,
                                error=source_error,
                            )
                            recorded_failure = True
                    if not recorded_failure:
                        for source_key in getattr(
                            cls.state_store,
                            "SOURCE_TABLE_KEYS",
                            (),
                        ):
                            cls.state_store.record_failed_source_table_snapshot(
                                source_key,
                                meta=meta,
                                error=warning,
                            )
                except Exception:
                    pass
                logging.warning(warning)
            try:
                cls.service.process_due_repair_link_tasks(limit=3)
            except Exception as exc:
                warning = f"检修源表关联补写失败: {exc}"
                warnings.append(warning)
                load_warnings = getattr(cls.service, "_load_warnings", None)
                if isinstance(load_warnings, list) and warning not in load_warnings:
                    load_warnings.append(warning)
                logging.warning(warning)
            result = {
                "refreshed": refreshed,
                "warnings": warnings,
                "source_refresh_inflight": False,
                "source_refresh_reused": False,
            }
            with cls.source_refresh_lock:
                cls.source_refresh_last_result = copy.deepcopy(result)
                cls.source_refresh_last_finished = time.monotonic()
            return result
        finally:
            with cls.source_refresh_lock:
                cls.source_refresh_inflight = False
            cls.source_refresh_run_lock.release()

    @classmethod
    def source_snapshot_ready(cls, scope: str = "ALL") -> bool:
        try:
            return bool(cls.service._source_snapshot_exists(scope or "ALL"))
        except Exception:
            return False

    @classmethod
    def ensure_source_snapshot_refresh_started(cls) -> dict:
        """Start one background source refresh when no SQLite source snapshot exists."""
        if cls.source_snapshot_ready("ALL"):
            return {"source_snapshot_ready": True, "source_refresh_started": False}
        with cls.source_refresh_lock:
            if cls.source_refresh_inflight:
                return {
                    "source_snapshot_ready": False,
                    "source_refresh_started": False,
                    "source_refresh_inflight": True,
                }
        try:
            result = cls.request_source_refresh(force=True)
        except Exception as exc:
            warning = f"源表快照缺失，后台刷新启动失败: {exc}"
            load_warnings = getattr(cls.service, "_load_warnings", None)
            if isinstance(load_warnings, list) and warning not in load_warnings:
                load_warnings.append(warning)
            logging.warning(warning)
            return {
                "source_snapshot_ready": False,
                "source_refresh_started": False,
                "error": warning,
            }
        result["source_snapshot_ready"] = False
        return result

    @classmethod
    def request_source_refresh(cls, *, force: bool = True) -> dict:
        """Start source refresh in the background and return immediately."""
        if os.environ.get("CLIPFLOW_BACKEND_MOCK_EXTERNAL") == "1":
            return {"refreshed": False, "source_refresh_started": False, "mock_external": True}
        if not cls.source_refresh_run_lock.acquire(blocking=False):
            return {
                "refreshed": False,
                "source_refresh_started": False,
                "source_refresh_inflight": True,
                "source_refresh_reused": True,
            }
        with cls.source_refresh_lock:
            cls.source_refresh_inflight = True

        def _worker() -> None:
            try:
                cls._run_source_refresh_with_reserved_lock(force=force)
            except Exception as exc:
                warning = f"源表后台刷新启动后失败: {exc}"
                if warning not in cls.service._load_warnings:
                    cls.service._load_warnings.append(warning)
                logging.warning(warning)

        try:
            threading.Thread(
                target=_worker,
                name="LANSourceRefresh",
                daemon=True,
            ).start()
        except Exception as exc:
            with cls.source_refresh_lock:
                cls.source_refresh_inflight = False
            try:
                cls.source_refresh_run_lock.release()
            except Exception:
                pass
            raise PortalError(f"源表刷新启动失败: {exc}") from exc
        return {
            "refreshed": False,
            "source_refresh_started": True,
            "source_refresh_inflight": True,
            "source_refresh_reused": False,
        }

    @classmethod
    def _source_refresh_loop(cls) -> None:
        try:
            next_wait = float(os.environ.get("CLIPFLOW_SOURCE_REFRESH_STARTUP_DELAY_SECONDS", "") or 60.0)
        except Exception:
            next_wait = 60.0
        next_wait = max(0.0, min(next_wait, 120.0))
        while True:
            if cls.source_refresh_event.wait(timeout=next_wait):
                cls.source_refresh_event.clear()
            with cls.source_refresh_lock:
                if cls.source_refresh_stop:
                    return
            has_snapshot = cls.source_snapshot_ready("ALL")
            try:
                ttl = int(cls.service._source_cache_ttl_seconds())
            except Exception:
                ttl = SOURCE_CACHE_TTL_SECONDS
            cls.refresh_sources_once(
                force=not has_snapshot,
                min_interval_seconds=max(60, int(ttl or SOURCE_CACHE_TTL_SECONDS)),
                defer_if_busy=has_snapshot,
            )
            next_wait = max(60.0, float(ttl or SOURCE_CACHE_TTL_SECONDS))

    @classmethod
    def ensure_event_repair_worker(cls) -> None:
        with cls.event_repair_queue_lock:
            worker = cls.event_repair_worker_thread
            if worker and worker.is_alive():
                return
            try:
                cls.state_store.requeue_failed_outbox_events(
                    cls.event_repair_queue_channel,
                    max_attempts=cls.event_repair_max_attempts,
                )
            except Exception as exc:
                log_warning(f"恢复待创建的转检修维修单任务失败: {exc}")
            cls.event_repair_worker_stop = False
            cls.event_repair_queue_event.clear()
            cls.event_repair_worker_thread = threading.Thread(
                target=cls._event_repair_worker_loop,
                name="LANEventRepairProjectQueue",
                daemon=True,
            )
            cls.event_repair_worker_thread.start()
            if cls.state_store.list_outbox_events(
                cls.event_repair_queue_channel,
                status="pending",
                limit=1,
            ):
                cls.event_repair_queue_event.set()

    @classmethod
    def stop_event_repair_worker(cls) -> None:
        with cls.event_repair_queue_lock:
            cls.event_repair_worker_stop = True
            cls.event_repair_queue_event.set()
            worker = cls.event_repair_worker_thread
        if worker and worker.is_alive():
            try:
                worker.join(timeout=2)
            except Exception:
                pass
        with cls.event_repair_queue_lock:
            cls.event_repair_worker_thread = None

    @classmethod
    def enqueue_event_repair_project(
        cls,
        *,
        event_record_id: str,
        notice_data: dict[str, Any],
        remote_fields: dict[str, Any],
        scope: str,
        source_month: str,
    ) -> int:
        event_record_id = str(event_record_id or "").strip()
        if not event_record_id or is_local_record_id(event_record_id):
            raise PortalError("事件结束缺少有效的目标记录 ID，无法排队创建维修单。")
        event_id = cls.state_store.enqueue_outbox_event(
            cls.event_repair_queue_channel,
            {
                "idempotency_key": f"event_repair:{event_record_id}",
                "event_record_id": event_record_id,
                "notice_data": dict(notice_data or {}),
                "remote_fields": dict(remote_fields or {}),
                "scope": str(scope or "ALL").strip() or "ALL",
                "source_month": str(source_month or "").strip(),
            },
        )
        if event_id <= 0:
            raise PortalError("转检修任务未写入本地队列。")
        cls.ensure_event_repair_worker()
        cls.event_repair_queue_event.set()
        return event_id

    @classmethod
    def _enqueue_unlinked_event_repair_project(cls) -> int:
        try:
            candidates = cls.service.list_unlinked_transferred_events_for_repair(
                limit=20
            )
        except Exception as exc:
            log_warning(f"检查遗漏的事件转检修维修单失败: {exc}")
            return 0
        if not candidates:
            return 0
        blocked_ids: set[str] = set()
        for status in ("pending", "leased"):
            for item in cls.state_store.list_outbox_events(
                cls.event_repair_queue_channel,
                status=status,
                limit=500,
            ):
                payload = item.get("payload") if isinstance(item.get("payload"), dict) else {}
                event_record_id = str(payload.get("event_record_id") or "").strip()
                if event_record_id:
                    blocked_ids.add(event_record_id)
        retry_cutoff = time.time() - 15 * 60
        for item in cls.state_store.list_outbox_events(
            cls.event_repair_queue_channel,
            status="failed",
            limit=500,
        ):
            if float(item.get("updated_at") or 0) < retry_cutoff:
                continue
            payload = item.get("payload") if isinstance(item.get("payload"), dict) else {}
            event_record_id = str(payload.get("event_record_id") or "").strip()
            if event_record_id:
                blocked_ids.add(event_record_id)
        candidate = next(
            (
                item
                for item in candidates
                if str(item.get("event_record_id") or "").strip() not in blocked_ids
                and not cls.state_store.has_outbox_event_payload(
                    cls.event_repair_queue_channel,
                    "event_record_id",
                    str(item.get("event_record_id") or "").strip(),
                    statuses=("pending", "leased", "done", "failed"),
                )
            ),
            None,
        )
        if not candidate:
            return 0
        event_id = cls.state_store.enqueue_outbox_event(
            cls.event_repair_queue_channel,
            {
                "idempotency_key": "event_repair:" + str(candidate.get("event_record_id") or ""),
                **{
                    key: candidate.get(key)
                    for key in (
                        "event_record_id",
                        "notice_data",
                        "remote_fields",
                        "scope",
                        "source_month",
                    )
                },
            },
        )
        if event_id > 0:
            logging.info(
                "已自动补排遗漏的事件转检修维修单: "
                f"event_record_id={candidate.get('event_record_id')}"
            )
        return event_id

    @classmethod
    def _process_event_repair_queue_once(cls) -> dict[str, Any]:
        tasks = cls.state_store.lease_outbox_events(
            cls.event_repair_queue_channel,
            limit=1,
            lease_seconds=5 * 60,
        )
        if not tasks:
            return {"processed": False, "status": "idle"}
        task = tasks[0]
        event_id = int(task.get("id") or 0)
        payload = task.get("payload") if isinstance(task.get("payload"), dict) else {}
        event_record_id = str(payload.get("event_record_id") or "").strip()
        try:
            result = cls.service.ensure_repair_management_record_for_event_notice(
                event_record_id=event_record_id,
                notice_data=(
                    payload.get("notice_data")
                    if isinstance(payload.get("notice_data"), dict)
                    else {}
                ),
                remote_fields=(
                    payload.get("remote_fields")
                    if isinstance(payload.get("remote_fields"), dict)
                    else {}
                ),
                scope=str(payload.get("scope") or "ALL"),
                source_month=str(payload.get("source_month") or ""),
            )
            repair_record_id = str(result.get("record_id") or "").strip()
            if result.get("skipped"):
                cls.state_store.mark_outbox_event(event_id, "done")
                return {"processed": True, "status": "skipped", "event_id": event_id,
                        "event_record_id": event_record_id, "reason": result.get("reason", "")}
            if not repair_record_id:
                raise PortalError("维修单创建未返回记录 ID。")
            cls.clear_payload_cache()
            cls.state_store.mark_outbox_event(event_id, "done")
            cls.state_store.append_event_async(
                "event_repair_project_result",
                {
                    "event_id": event_id,
                    "event_record_id": event_record_id,
                    "repair_record_id": repair_record_id,
                    "created": bool(result.get("created")),
                    "status": "success",
                },
            )
            return {
                "processed": True,
                "status": "success",
                "event_id": event_id,
                "event_record_id": event_record_id,
                "repair_record_id": repair_record_id,
            }
        except Exception as exc:
            marked = cls.state_store.mark_outbox_event(
                event_id,
                "pending",
                error=str(exc),
                max_attempts=cls.event_repair_max_attempts,
            ) or {}
            status = str(marked.get("status") or "failed")
            attempts = max(1, int(marked.get("attempts") or 1))
            retry_after = min(30.0, float(2 ** min(attempts, 5)))
            cls.state_store.append_event_async(
                "event_repair_project_result",
                {
                    "event_id": event_id,
                    "event_record_id": event_record_id,
                    "status": status,
                    "attempts": attempts,
                    "error": str(exc),
                },
            )
            log_warning(
                "事件已正常结束，但转检修维修单创建失败: "
                f"event_record_id={event_record_id}, status={status}, error={exc}"
            )
            return {
                "processed": True,
                "status": status,
                "event_id": event_id,
                "event_record_id": event_record_id,
                "attempts": attempts,
                "retry_after": retry_after if status == "pending" else 0.0,
                "error": str(exc),
            }

    @classmethod
    def _event_repair_worker_loop(cls) -> None:
        next_wait = 5 * 60.0
        while True:
            cls.event_repair_queue_event.wait(timeout=next_wait)
            cls.event_repair_queue_event.clear()
            with cls.event_repair_queue_lock:
                if cls.event_repair_worker_stop:
                    return
            result = cls._process_event_repair_queue_once()
            if result.get("status") == "idle":
                queued_id = cls._enqueue_unlinked_event_repair_project()
                if queued_id > 0:
                    cls.event_repair_queue_event.set()
                    next_wait = 1.0
                    continue
            if result.get("status") == "pending":
                next_wait = max(1.0, float(result.get("retry_after") or 1.0))
            elif result.get("status") == "idle":
                next_wait = 5 * 60.0
            else:
                next_wait = 1.0
            if result.get("processed") and result.get("status") != "pending":
                cls.event_repair_queue_event.set()

    @classmethod
    def ensure_cabinet_notice_worker(cls) -> None:
        if cls.cabinet_power_service is None:
            return
        with cls.cabinet_notice_queue_lock:
            worker = cls.cabinet_notice_worker_thread
            if worker and worker.is_alive():
                return
            try:
                cls.state_store.requeue_failed_outbox_events(
                    cls.cabinet_notice_queue_channel,
                    max_attempts=cls.cabinet_notice_max_attempts,
                )
            except Exception as exc:
                log_warning(f"恢复上下电通告待办任务失败: {exc}")
            try:
                cls.cabinet_power_service.batches.store.requeue_failed_notice_handoffs()
            except Exception as exc:
                log_warning(f"恢复上下电通告兜底任务失败: {exc}")
            cls.cabinet_notice_worker_stop = False
            cls.cabinet_notice_queue_event.clear()
            cls.cabinet_notice_worker_thread = threading.Thread(
                target=cls._cabinet_notice_worker_loop,
                name="LANCabinetPowerNoticeQueue",
                daemon=True,
            )
            cls.cabinet_notice_worker_thread.start()
            cls.start_cabinet_notice_rollback_recovery()
            pending = False
            try:
                pending = bool(cls.state_store.list_outbox_events(
                    cls.cabinet_notice_queue_channel, status="pending", limit=1,
                ))
            except Exception as exc:
                log_warning(f"读取上下电通告联动队列失败: {exc}")
            try:
                pending = pending or bool(cls.cabinet_power_service.batches.store.next_notice_handoff())
            except Exception as exc:
                log_warning(f"读取上下电通告兜底队列失败: {exc}")
            if pending:
                cls.cabinet_notice_queue_event.set()

    @classmethod
    def start_cabinet_notice_rollback_recovery(cls) -> bool:
        if cls.cabinet_power_service is None:
            return False
        with cls.cabinet_notice_queue_lock:
            if cls.cabinet_notice_rollback_thread is not None and cls.cabinet_notice_rollback_thread.is_alive():
                return False
            cls.cabinet_notice_rollback_thread = threading.Thread(
                target=cls._recover_cabinet_notice_rollbacks,
                name="LANCabinetNoticeRollback", daemon=True,
            )
            cls.cabinet_notice_rollback_thread.start()
            return True

    @classmethod
    def _recover_cabinet_notice_rollbacks(cls) -> None:
        try:
            batches = cls.cabinet_power_service.batches
            # Old deletion handoffs exhausted their retries before tombstones were supported.
            for task in cls.state_store.list_outbox_events(cls.cabinet_notice_queue_channel, status="failed", limit=500):
                payload = task.get("payload") or {}
                if (payload.get("event_action") == "delete"
                        and task.get("last_error") == "来源通告待办尚未创建，请稍后重试"):
                    try:
                        batches.apply_notice_event(payload)
                        cls.state_store.mark_outbox_event(task["id"], "done")
                    except Exception as exc:
                        log_warning(f"恢复来源通告删除状态失败: {exc}")
            for batch in batches.store.notice_batches():
                if (batch.get("source_notice") or {}).get("rollback_error"):
                    batches._resume_notice_rollback_after_confirm(batch["batch_id"])
        except Exception as exc:
            log_warning(f"恢复上下电通告待办回退失败: {exc}")

    @classmethod
    def stop_cabinet_notice_worker(cls) -> None:
        with cls.cabinet_notice_queue_lock:
            cls.cabinet_notice_worker_stop = True
            cls.cabinet_notice_queue_event.set()
            worker = cls.cabinet_notice_worker_thread
        if worker and worker.is_alive():
            with suppress(Exception):
                worker.join(timeout=2)
        with cls.cabinet_notice_queue_lock:
            cls.cabinet_notice_worker_thread = None

    @classmethod
    def enqueue_notice_alert_tags(cls, notice, *, operation_id, target_record_id, request=None):
        # This post-upload handoff never waits for a model or changes notice success.
        try:
            tagging = getattr(cls, 'notice_alert_tags', None)
            if tagging is not None and not external_real_write_guard()['mock_external']:
                tagging.enqueue(notice, operation_id=operation_id, target_record_id=target_record_id, request=request)
                paired = notice.get('paired_maintenance_upload')
                if notice.get('paired_upload_status') == 'success' and isinstance(paired, dict):
                    tagging.enqueue(paired, operation_id=operation_id + ':paired-maintenance',
                        target_record_id=notice.get('paired_maintenance_target_record_id') or paired.get('target_record_id'), request=request)
        except Exception as exc:
            log_warning(f'通告已成功，推荐标签后台投递失败: {type(exc).__name__}')
        try:
            checks = getattr(cls, 'notice_plan_checks', None)
            if checks is not None and not external_real_write_guard()['mock_external']:
                checks.enqueue(notice, operation_id=operation_id, target_record_id=target_record_id, request=request)
        except Exception as exc:
            log_warning(f'通告已成功，检修自动核对投递失败: {type(exc).__name__}')

    @classmethod
    def _enqueue_qt_notice_followups(cls, data, request, operation_id, target_record_id, action):
        if action in {'start', 'update'}:
            notice_type = str(data.get('notice_type') or '')
            cls._queue_source_end_sync({**data, 'operation_id': operation_id,
                'work_type': data.get('work_type') or cls._notice_work_type_from_notice_type(notice_type)},
                target_record_id, notice_type, start_only=True)
        cls.enqueue_notice_alert_tags({**data, 'action': action}, operation_id=operation_id,
                                      target_record_id=target_record_id, request=request)
        cls._enqueue_qt_power_notice(data, request, operation_id, target_record_id, action)

    @classmethod
    def _enqueue_qt_power_notice(
        cls, data: dict, request: dict, operation_id: str, target_record_id: str, action: str,
    ) -> None:
        if data.get("notice_type") not in {NOTICE_TYPE_POWER_UP, NOTICE_TYPE_POWER_DOWN}:
            return
        try:
            cls.enqueue_cabinet_notice_batch(
                {**data, "work_type": WORK_TYPE_POWER,
                 "action": {"upload": "start", "upload_replace": "update"}.get(action, action),
                 "operation_id": operation_id,
                 "response_time": str(request.get("response_time") or data.get("response_time") or ""),
                 "text": str(data.get("text") or data.get("content") or "")},
                job_id=operation_id, target_record_id=target_record_id, request_payload=request,
            )
        except Exception as exc:
            log_warning(f"通告已成功，上下电待办投递待恢复: {operation_id}: {exc}")

    @classmethod
    def enqueue_cabinet_notice_batch(
        cls,
        prepared: dict[str, Any] | None,
        *,
        job_id: str,
        target_record_id: str,
        request_payload: dict[str, Any] | None = None,
    ) -> int:
        """Best-effort handoff after a power notice action has succeeded."""
        event_payload: dict[str, Any] | None = None
        try:
            notice = dict(prepared or {})
            action = str(notice.get("action") or "").lower()
            if (
                str(notice.get("work_type") or "") != WORK_TYPE_POWER
                or action not in {"start", "update", "end", "undo_end", "undo_delete", "delete"}
                or str(notice.get("notice_type") or "")
                not in {NOTICE_TYPE_POWER_UP, NOTICE_TYPE_POWER_DOWN}
            ):
                return 0
            record_id = str(target_record_id or "").strip()
            if not record_id:
                return 0
            request = dict(request_payload or {})
            notice_type = str(notice.get("notice_type") or "")
            text = str(notice.get("text") or notice.get("content") or "")
            handler = get_notice_handler(notice_type)
            from .cabinet_power_batches import notice_field_text

            cabinet = notice_field_text(notice.get("cabinet")) or handler._extract_section(text, "柜号")
            quantity = notice_field_text(notice.get("quantity")) or handler._extract_section(text, "数量")
            time_range = handler._extract_section(text, "时间")
            start_dt, end_dt = parse_time_range(time_range) if time_range else (None, None)
            operation_key = str(notice.get("operation_id") or job_id or notice.get("response_time") or notice_type)
            event_payload = {
                    "idempotency_key": f"cabinet_power_notice:{action}:{notice_type}:{record_id}:"
                                       f"{record_id if action == 'start' else operation_key}",
                    "event_at": time.time(),
                    "event_action": action,
                    "job_id": str(job_id or ""),
                    "target_record_id": record_id,
                    "prior_record_id": str(notice.get("prior_record_id") or ""),
                    "notice_type": notice_type,
                    "title": str(notice.get("title") or ""),
                    "scope": str(notice.get("scope") or request.get("scope") or ""),
                    "start_time": str(notice.get("start_time") or (start_dt.strftime("%Y-%m-%d %H:%M:%S") if start_dt else "")),
                    "end_time": str(notice.get("end_time") or (end_dt.strftime("%Y-%m-%d %H:%M:%S") if end_dt else "")),
                    "cabinet": cabinet,
                    "quantity": quantity,
                    "sender_open_id": str(request.get("_auth_open_id") or ""),
                    "sender_name": str(request.get("_auth_user_name") or ""),
                    "owner_id": str(request.get("_auth_open_id") or "system"),
                    "sent_at": str(notice.get("response_time") or ""),
                }
            from .notice_actions import CURRENT_NOTICE_JOB
            if CURRENT_NOTICE_JOB.get():
                event_payload['_admin_notice_job_id'] = CURRENT_NOTICE_JOB.get()
            event_id = cls.state_store.enqueue_outbox_event(cls.cabinet_notice_queue_channel, event_payload)
            if event_id > 0:
                cls.ensure_cabinet_notice_worker()
                cls.cabinet_notice_queue_event.set()
            return event_id
        except Exception as exc:
            # The notice is already complete. This integration must never alter
            # its result or put it back into the notice upload queue.
            if event_payload is not None and cls.cabinet_power_service is not None:
                try:
                    cls.cabinet_power_service.batches.store.queue_notice_handoff(event_payload)
                    with suppress(Exception):
                        cls.ensure_cabinet_notice_worker()
                    cls.cabinet_notice_queue_event.set()
                    return -1
                except Exception as fallback_exc:
                    log_warning(f"上下电通告兜底投递也失败: {fallback_exc}")
            with suppress(Exception):
                log_warning(
                    "上下电通告已成功，但待办异步投递失败: "
                    f"job_id={job_id}, error={exc}"
                )
            return 0

    @classmethod
    def _process_cabinet_notice_queue_once(cls) -> dict[str, Any]:
        lease_error = ""
        try:
            tasks = cls.state_store.lease_outbox_events(
                cls.cabinet_notice_queue_channel, limit=1, lease_seconds=5 * 60,
            )
        except Exception as exc:
            tasks = []
            lease_error = str(exc)
        fallback = None
        if not tasks and cls.cabinet_power_service is not None:
            try:
                fallback = cls.cabinet_power_service.batches.store.next_notice_handoff()
            except Exception as exc:
                log_warning(f"读取上下电通告兜底队列失败: {exc}")
                return {"processed": False, "status": "pending", "retry_after": 5}
        if not tasks:
            if fallback is None:
                return {"processed": False, "status": "pending" if lease_error else "idle", "retry_after": 5}
        task = tasks[0] if tasks else {"id": 0, "payload": fallback["payload"]}
        event_id = int(task.get("id") or 0)
        payload = task.get("payload") if isinstance(task.get("payload"), dict) else {}
        try:
            service = cls.cabinet_power_service
            if service is None:
                raise RuntimeError("机柜上下电服务尚未就绪")
            existing = service.batches.store.notice_by_target(str(payload.get("target_record_id") or ""))
            deleted = bool(((existing or {}).get("source_notice") or {}).get("deleted_at"))
            if payload.get("event_action") == "end" and not deleted:
                ok, record = query_record_by_id(str(payload.get("target_record_id") or ""), str(payload.get("notice_type") or ""))
                if not ok or not isinstance(record, dict):
                    raise RuntimeError(f"核对结束通告目标记录失败: {record}")
                fields = record.get("fields") if isinstance(record.get("fields"), dict) else record
                config = get_field_config(payload["notice_type"])
                if "结束" not in str(fields.get(config["status"]) or ""):
                    raise RuntimeError("结束通告目标记录尚未更新为结束状态")
                cabinet = str(fields.get(config["cabinet"]) or "").strip()
                if not cabinet:
                    raise RuntimeError("结束通告目标记录缺少柜号")
                payload["cabinet"] = cabinet
                payload["quantity"] = str(fields.get(config["quantity"]) or "")
                payload["sent_at"] = fields.get(config["actual_end"], "")
                payload["start_sent_at"] = fields.get(config["actual_start"], "")
                payload["cabinet_verified"] = True
            from .notice_actions import notice_job_impersonation
            impersonated_job = payload.get('_admin_notice_job_id')
            with notice_job_impersonation(cls, impersonated_job, required=True) if impersonated_job else nullcontext():
                batch = service.batches.apply_notice_event(payload)
            batch_id = str(batch.get("batch_id") or "")
            if not batch_id:
                raise RuntimeError("待办创建未返回批次ID")
            if fallback:
                cls.cabinet_power_service.batches.store.finish_notice_handoff(fallback["key"])
            else:
                cls.state_store.mark_outbox_event(event_id, "done")
            with suppress(Exception):
                cls.state_store.append_event_async("cabinet_power_notice_result", {
                    "event_id": event_id,
                    "job_id": str(payload.get("job_id") or ""),
                    "target_record_id": str(payload.get("target_record_id") or ""),
                    "batch_id": batch_id,
                    "created": not bool(batch.get("duplicate_source")),
                    "status": "success",
                })
            return {
                "processed": True,
                "status": "success",
                "event_id": event_id,
                "batch_id": batch_id,
            }
        except Exception as exc:
            try:
                marked = (cls.cabinet_power_service.batches.store.finish_notice_handoff(fallback["key"], str(exc))
                          if fallback else cls.state_store.mark_outbox_event(
                              event_id, "pending", error=str(exc), max_attempts=cls.cabinet_notice_max_attempts,
                          )) or {}
            except Exception as mark_exc:
                marked = {"status": "pending", "attempts": 1}
                log_warning(f"上下电通告联动失败状态保存异常: {mark_exc}")
            status = str(marked.get("status") or "failed")
            attempts = max(1, int(marked.get("attempts") or 1))
            retry_after = min(30.0, float(2 ** min(attempts, 5)))
            with suppress(Exception):
                cls.state_store.append_event_async("cabinet_power_notice_result", {
                    "event_id": event_id,
                    "job_id": str(payload.get("job_id") or ""),
                    "target_record_id": str(payload.get("target_record_id") or ""),
                    "status": status,
                    "attempts": attempts,
                    "error": str(exc),
                })
            log_warning(
                "上下电通告不受影响，关联待办创建失败: "
                f"target_record_id={payload.get('target_record_id')}, "
                f"status={status}, error={exc}"
            )
            return {
                "processed": True,
                "status": status,
                "event_id": event_id,
                "attempts": attempts,
                "retry_after": retry_after if status == "pending" else 0.0,
                "error": str(exc),
            }

    @classmethod
    def _cabinet_notice_worker_loop(cls) -> None:
        next_wait = 5 * 60.0
        while True:
            cls.cabinet_notice_queue_event.wait(timeout=next_wait)
            cls.cabinet_notice_queue_event.clear()
            with cls.cabinet_notice_queue_lock:
                if cls.cabinet_notice_worker_stop:
                    return
            result = cls._process_cabinet_notice_queue_once()
            if result.get("status") == "pending":
                next_wait = max(1.0, float(result.get("retry_after") or 1.0))
            elif result.get("status") == "idle":
                next_wait = 5 * 60.0
            else:
                next_wait = 1.0
            if result.get("processed") and result.get("status") != "pending":
                cls.cabinet_notice_queue_event.set()

    @classmethod
    def _effective_event_transfer_to_overhaul(
        cls,
        data: dict[str, Any] | None,
        remote_fields: dict[str, Any] | None,
    ) -> bool:
        from .event_notice_web import repair_decision
        current = dict(data or {})
        if repair_decision(str(current.get("text") or "")):
            return True
        remote = dict(remote_fields or {})
        local_value = MaintenancePortalService._truthy_flag(
            current.get("transfer_to_overhaul")
        )
        if MaintenancePortalService._truthy_flag(
            current.get("_transfer_to_overhaul_explicit")
        ):
            return local_value
        return local_value or MaintenancePortalService._truthy_flag(
            remote.get(EVENT_NOTICE_FIELDS["transfer_to_overhaul"])
        )

    @classmethod
    def ensure_message_workers(cls) -> None:
        with cls.message_queue_lock:
            cls.message_worker_threads = [
                worker
                for worker in cls.message_worker_threads
                if worker and worker.is_alive()
            ]
            if len(cls.message_worker_threads) >= cls.message_worker_count:
                return
            cls.message_worker_stop = False
            if not cls.message_worker_threads:
                cls.message_worker_generation += 1
            generation = cls.message_worker_generation
            for worker_index in range(len(cls.message_worker_threads), cls.message_worker_count):
                worker = threading.Thread(
                    target=cls._message_worker_loop,
                    args=(worker_index, generation),
                    name=f"LANPersonalMessageQueue-{worker_index + 1}",
                    daemon=True,
                )
                cls.message_worker_threads.append(worker)
                worker.start()

    @classmethod
    def stop_message_workers(cls) -> None:
        with cls.message_queue_lock:
            cls.message_worker_stop = True
            cls.message_worker_generation += 1
            cls.message_queue_event.set()
            workers = list(cls.message_worker_threads)
        for worker in workers:
            if worker and worker.is_alive():
                try:
                    worker.join(timeout=2)
                except Exception:
                    pass
        with cls.message_queue_lock:
            cls.message_worker_threads = []

    @classmethod
    def enqueue_initial_message_or_upload_job(cls, job_id: str) -> None:
        # Preparation and validation run in the action queue. Web notices stage
        # durable delivery there, then synchronize Bitable independently.
        cls.enqueue_action_job(job_id)

    @classmethod
    def enqueue_message_job(cls, job_id: str) -> None:
        job_id = str(job_id or "").strip()
        if not job_id:
            return
        try:
            cls.state_store.upsert_runtime_queue_item("message", job_id)
        except Exception:
            pass
        with cls.message_queue_lock:
            cls._update_message_queue_positions_locked()
        cls.ensure_message_workers()
        cls.message_queue_event.set()

    @classmethod
    def _update_message_queue_positions_locked(cls) -> None:
        try:
            queued_items = cls.state_store.list_runtime_queue_items(
                "message",
                statuses=("queued",),
                due_only=False,
                limit=500,
            )
        except Exception:
            queued_items = []
        total = len(queued_items)
        for index, item in enumerate(queued_items, start=1):
            queued_job_id = str((item or {}).get("job_id") or "").strip()
            if not queued_job_id:
                continue
            fields = {"message_queue_position": index, "message_queue_size": total}
            # Delivery position cannot rewind the independently advancing archive.
            if not (cls.service.get_job(queued_job_id) or {}).get('message_first'):
                fields['phase'] = 'accepted'
            cls.service.mark_job(queued_job_id, **fields, _persist=False)

    @classmethod
    def _message_worker_loop(
        cls, worker_index: int = 0, generation: int | None = None
    ) -> None:
        generation = cls.message_worker_generation if generation is None else generation
        while True:
            signaled = cls.message_queue_event.wait(timeout=5)
            if cls.message_worker_stop or generation != cls.message_worker_generation:
                return
            if not signaled and worker_index:
                continue
            job_id = cls._dequeue_runtime_job("message")
            if not job_id:
                continue
            with cls.message_queue_lock:
                if cls.message_worker_stop or generation != cls.message_worker_generation:
                    cls.state_store.requeue_runtime_queue_item(
                        "message", job_id, available_at=time.time()
                    )
                    scope = cls._message_job_scope(job_id)
                    if scope:
                        cls.message_scope_inflight.discard(scope)
                    return
                cls.message_running_job_ids.add(job_id)
            try:
                cls.state_store.mark_runtime_queue_item("message", job_id, "processing")
            except Exception:
                pass
            cls._process_initial_message_job(job_id)

    @classmethod
    def _message_job_scope(cls, job_id: str) -> str:
        job = cls.service.get_job(job_id) or {}
        request = job.get("request") if isinstance(job.get("request"), dict) else {}
        return str((request or {}).get("scope") or "").strip().upper()

    @classmethod
    def _collect_message_batch_job_ids(cls, primary_job_id: str) -> list[str]:
        primary_job_id = str(primary_job_id or "").strip()
        if not primary_job_id:
            return []
        primary_job = cls.service.get_job(primary_job_id) or {}
        request = primary_job.get("request") if isinstance(primary_job.get("request"), dict) else {}
        if str((request or {}).get("work_type") or "").strip() != "maintenance":
            return [primary_job_id]
        scope = str((request or {}).get("scope") or "").strip().upper()
        if not scope:
            return [primary_job_id]
        # 只合并明确单楼入口的维保个人消息。ALL/园区等汇总入口可能包含
        # 不同楼栋、不同 openid 收件人，合并会造成误发或漏发。
        if scope not in {"110", "A", "B", "C", "D", "E", "H"}:
            return [primary_job_id]
        wait_seconds = float(getattr(cls, "message_batch_wait_seconds", 0.0) or 0.0)
        if wait_seconds > 0:
            time.sleep(wait_seconds)
        batch = [primary_job_id]
        max_jobs = max(1, int(getattr(cls, "message_batch_max_jobs", 20) or 20))
        with cls.message_queue_lock:
            try:
                queued_items = cls.state_store.list_runtime_queue_items(
                    "message",
                    statuses=("queued",),
                    due_only=True,
                    limit=max_jobs * 4,
                )
            except Exception:
                queued_items = []
            if not queued_items:
                return batch
            for item in queued_items:
                queued_job_id = str((item or {}).get("job_id") or "").strip()
                if not queued_job_id:
                    continue
                if len(batch) >= max_jobs:
                    break
                if cls._message_job_scope(queued_job_id) == scope:
                    if not cls._runtime_queue_job_processable("message", queued_job_id):
                        continue
                    try:
                        leased = cls.state_store.lease_runtime_queue_item(
                            "message",
                            queued_job_id,
                            lease_seconds=30,
                        )
                    except Exception:
                        leased = False
                    if leased:
                        batch.append(queued_job_id)
            cls._update_message_queue_positions_locked()
        return batch

    @classmethod
    def _release_message_scope(cls, job_id: str) -> None:
        scope = cls._message_job_scope(job_id)
        with cls.message_queue_lock:
            cls.message_running_job_ids.discard(job_id)
            if scope:
                cls.message_scope_inflight.discard(scope)
            cls.message_queue_event.set()

    @classmethod
    def _process_message_batch(cls, batched_prepared: list[tuple[str, dict]]) -> None:
        if not batched_prepared:
            return
        # Historical message queue entries are drained into the action queue only.
        # The action worker writes the target bitable record first, then sends
        # personal openid messages.  Keeping message sending here would re-open
        # the failure mode where Feishu text is sent but the bitable write fails.
        for job_id, _prepared in batched_prepared:
            cls.service.mark_job(
                job_id,
                phase="upload_queued",
                message_sent=False,
                message_queue_position=0,
                queue_position=0,
            )
            try:
                cls.state_store.mark_runtime_queue_item("message", job_id, "done")
            except Exception:
                pass
            cls.enqueue_action_job(job_id)

    @classmethod
    def _dequeue_runtime_job(cls, queue_name: str, *, exclude_job_ids: tuple[str, ...] = ()) -> str:
        queue_name = str(queue_name or "").strip()
        if queue_name == "message":
            with cls.message_queue_lock:
                for _attempt in range(10):
                    try:
                        leased = cls.state_store.lease_runtime_queue_items(
                            "message",
                            limit=1,
                            lease_seconds=30,
                            exclude_job_ids=tuple(cls.message_running_job_ids),
                        )
                    except Exception:
                        leased = []
                    if not leased:
                        cls.message_queue_event.clear()
                        return ""
                    job_id = str((leased[0] or {}).get("job_id") or "").strip()
                    if not cls._runtime_queue_job_processable("message", job_id):
                        continue
                    scope = cls._message_job_scope(job_id)
                    if scope and scope in cls.message_scope_inflight:
                        try:
                            cls.state_store.requeue_runtime_queue_item(
                                "message",
                                job_id,
                                available_at=time.time() + 0.5,
                                error="waiting_for_same_scope_message_batch",
                            )
                        except Exception:
                            pass
                        continue
                    if scope:
                        cls.message_scope_inflight.add(scope)
                    cls._update_message_queue_positions_locked()
                    return job_id
                cls.message_queue_event.clear()
                return ""
        for _attempt in range(5):
            try:
                leased = cls.state_store.lease_runtime_queue_items(
                    queue_name,
                    limit=1,
                    lease_seconds=30,
                    **({"exclude_job_ids": exclude_job_ids} if exclude_job_ids else {}),
                )
            except Exception:
                leased = []
            if not leased:
                return ""
            job_id = str((leased[0] or {}).get("job_id") or "").strip()
            if cls._runtime_queue_job_processable(queue_name, job_id):
                return job_id
        return ""

    @classmethod
    def _runtime_queue_job_processable(cls, queue_name: str, job_id: str) -> bool:
        queue_name = str(queue_name or "").strip()
        job_id = str(job_id or "").strip()
        if not job_id:
            return False
        try:
            job = cls.service.get_job(job_id) or {}
        except Exception:
            logging.exception("任务状态读取失败，保留原队列: job_id=%s", job_id)
            try:
                cls.state_store.requeue_runtime_queue_item(queue_name, job_id, available_at=time.time() + 5)
            except Exception:
                logging.exception("任务状态等待原队列租约恢复: job_id=%s", job_id)
            return False
        phase = str((job or {}).get("phase") or "").strip()
        if not job:
            try:
                cls.state_store.mark_runtime_queue_item(
                    queue_name,
                    job_id,
                    "cancelled",
                    error="任务记录不存在，已跳过队列项。",
                )
            except Exception:
                pass
            return False
        if queue_name == 'qt_action' and job.get('impersonation_audit_pending'):
            return True
        if queue_name == "qt_action" and job.get("execution_origin") == "qt_local" and job.get("qt_result"):
            # Reconcile the saved outcome locally, even if a new event is active.
            return True
        if queue_name == "qt_action" and phase in {"remote_intent", "uploading"}:
            try:
                operation = cls._get_notice_remote_operation(
                    str(job.get("remote_operation_id") or f"notice_action:{job_id}")
                ) or {}
            except Exception:
                operation = {}
            if (
                str(operation.get("status") or "") == "failed"
                and not cls._remote_operation_outcome_uncertain(operation)
            ):
                error = str(operation.get("error") or "多维写入已失败。")
                cls.service.mark_job(job_id, phase="failed", error=error)
                try:
                    cls.state_store.mark_runtime_queue_item(
                        queue_name, job_id, "failed", error=error
                    )
                except Exception:
                    pass
                return False
        if phase in {"success", "failed"} and not (queue_name == 'message' and job.get('message_first')):
            try:
                cls.state_store.mark_runtime_queue_item(
                    queue_name,
                    job_id,
                    "done" if phase == "success" else "failed",
                    error=str((job or {}).get("error") or ""),
                )
            except Exception:
                pass
            return False
        if queue_name == "qt_action":
            try:
                if cls._hold_for_active_event(job_id):
                    return False
            except Exception:
                logging.exception("事件状态检查失败，通告保留原队列")
                cls.state_store.requeue_runtime_queue_item(queue_name, job_id,
                    available_at=time.time() + 5, error="事件状态暂不可用，等待恢复后核验")
                return False
        depends_on_job_id = str((job or {}).get("depends_on_job_id") or "").strip()
        if depends_on_job_id and depends_on_job_id != job_id:
            try:
                depends_on_job = cls.service.get_job(depends_on_job_id) or {}
            except Exception:
                depends_on_job = {}
            depends_on_phase = str((depends_on_job or {}).get("phase") or "").strip()
            if depends_on_job and depends_on_phase not in {"success", "failed"}:
                cls.service.mark_job(
                    job_id,
                    depends_on_phase=depends_on_phase,
                    _persist=False,
                )
                try:
                    cls.state_store.requeue_runtime_queue_item(
                        queue_name,
                        job_id,
                        available_at=time.time() + 1.5,
                        error=(
                            f"waiting_for:{depends_on_job_id}:{depends_on_phase}"
                        ),
                    )
                except Exception:
                    pass
                return False
            if str((job or {}).get("depends_on_phase") or "").strip():
                cls.service.mark_job(job_id, depends_on_phase="", _persist=False)
        return True

    @classmethod
    def _process_initial_message_job(cls, job_id: str) -> None:
        try:
            job = cls.service.get_job(job_id) or {}
            if job.get('message_first'):
                # All content and destinations were durably frozen by the
                # validated action worker. Delivery cannot re-enter upload.
                cls.process_notice_robot_messages()
                cls.state_store.mark_runtime_queue_item('message', job_id, 'done')
                return
            # Older jobs retain their upload-first ordering.
            try:
                cls.state_store.mark_runtime_queue_item("message", job_id, "done")
            except Exception:
                pass
            cls.enqueue_action_job(job_id)
        except Exception as exc:
            if (cls.service.get_job(job_id) or {}).get('message_first'):
                cls.state_store.requeue_runtime_queue_item('message', job_id,
                    available_at=time.time() + 10, error='消息队列等待恢复')
                cls.message_queue_event.set()
                return
            cls.service.mark_job(job_id, phase="failed", error=str(exc))
            try:
                cls.state_store.mark_runtime_queue_item(
                    "message",
                    job_id,
                    "failed",
                    error=str(exc),
                )
            except Exception:
                pass
        finally:
            cls._release_message_scope(job_id)

    @classmethod
    def ensure_action_worker(cls) -> None:
        with cls.action_queue_lock:
            if cls.action_worker_thread and cls.action_worker_thread.is_alive():
                return
            cls.action_worker_stop = False
            cls.action_worker_generation += 1
            generation = cls.action_worker_generation
            cls.action_queue_event.clear()
            cls.action_worker_thread = threading.Thread(
                target=cls._action_worker_loop,
                args=(generation,),
                name="LANMaintenanceActionQueue",
                daemon=True,
            )
            cls.action_worker_thread.start()

    @classmethod
    def stop_action_worker(cls) -> None:
        with cls.action_queue_lock:
            cls.action_worker_stop = True
            cls.action_worker_generation += 1
            cls._update_queue_positions_locked()
            cls.action_queue_event.set()
            worker = cls.action_worker_thread
        if worker and worker.is_alive():
            try:
                worker.join(timeout=2)
            except Exception:
                pass
        with cls.action_queue_lock:
            if cls.action_worker_thread is worker:
                cls.action_worker_thread = None

    @classmethod
    def enqueue_action_job(cls, job_id: str, *, if_missing=False) -> None:
        from .notice_actions import bind_notice_job
        from .account_impersonation import CURRENT_IMPERSONATION
        if CURRENT_IMPERSONATION.get():
            try:
                bind_notice_job(cls, job_id)
            except (OSError, sqlite3.Error):
                if not ((cls.service.get_job(job_id) or {}).get('request') or {}).get('_admin_impersonation_id'):
                    raise
        job_id = str(job_id or "").strip()
        if not job_id:
            return
        if if_missing:
            cls.state_store.queue_accepted_notice_if_missing(job_id)
        else:
            try:
                cls.state_store.upsert_runtime_queue_item("qt_action", job_id)
            except Exception:
                pass
        with cls.action_queue_lock:
            cls._update_queue_positions_locked()
        cls.ensure_action_worker()
        cls.action_queue_event.set()

    @classmethod
    def _update_queue_positions_locked(cls) -> None:
        try:
            queued_items = cls.state_store.list_runtime_queue_items(
                "qt_action",
                statuses=("queued",),
                due_only=False,
                limit=500,
            )
        except Exception:
            queued_items = []
        total = len(queued_items)
        for index, item in enumerate(queued_items, start=1):
            queued_job_id = str((item or {}).get("job_id") or "").strip()
            if not queued_job_id:
                continue
            get_job = getattr(cls.service, "get_job", None)
            job = get_job(queued_job_id) or {} if callable(get_job) else {}
            # Queue position is presentation metadata, not the execution phase.
            # In particular, never overwrite remote_written/failed on retries.
            phase_patch = (
                {"phase": "qt_queued", "qt_phase": "queued"}
                if str(job.get("phase") or "") in {"accepted", "queued", "qt_queued"}
                else {}
            )
            cls.service.mark_job(
                queued_job_id,
                **phase_patch,
                qt_queue_position=index,
                qt_queue_size=total,
                queue_position=index,
                queue_size=total,
                upload_queue_position=0,
                upload_queue_size=0,
                _persist=False,
            )

    @classmethod
    def _action_job_identity_keys(cls, job: dict) -> set[str]:
        request = dict(job.get("request") or {})
        prepared = dict(job.get("prepared") or {})
        work_type = str(prepared.get("work_type") or request.get("work_type") or "")
        if work_type == WORK_TYPE_EVENT or str(prepared.get("notice_type") or request.get("notice_type") or "") == "事件通告":
            # Event actions retain their existing single serial lane.
            return {"event:serial"}
        keys = {str(job.get("target_key") or "")}
        for payload in (request, prepared, job):
            for field in ("source_record_id", "active_item_id", "target_record_id", "remote_record_id"):
                value = str(payload.get(field) or "").strip()
                if value:
                    kind = "target_record_id" if field == "remote_record_id" else field
                    keys.add(f"{work_type}:{kind}:{value}")
        return keys - {""} or {str(job.get("job_id") or "")}

    @classmethod
    def _action_future_done(cls, job_id: str, future, service, state_store) -> None:
        try:
            future.result()
        except Exception as exc:
            logging.exception("通告任务执行异常: job_id=%s", job_id)
            try:
                job = service.get_job(job_id) or {}
                if job.get("execution_origin") == "qt_local" and job.get("qt_result"):
                    state_store.requeue_runtime_queue_item(
                        "qt_action", job_id, available_at=time.time() + 5, error=str(exc)
                    )
                    return
                service.mark_job(job_id, phase="failed", error=str(exc))
            except Exception:
                pass
            try:
                state_store.mark_runtime_queue_item(
                    "qt_action", job_id, "failed", error=str(exc)
                )
            except Exception:
                pass
        finally:
            with cls.action_queue_lock:
                cls.action_running_job_ids.discard(job_id)
            cls.action_queue_event.set()

    @classmethod
    def _action_worker_loop(cls, generation: int | None = None) -> None:
        # Bounded concurrency prevents a slow unrelated notice blocking all
        # uploads without flooding Feishu or the desktop with unbounded threads.
        generation = cls.action_worker_generation if generation is None else generation
        pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="NoticeUpload")
        with cls.action_queue_lock:
            if generation == cls.action_worker_generation and not cls.action_worker_stop:
                cls.action_executor = pool
        try:
            running = {}
            wait_seconds = 5.0
            while generation == cls.action_worker_generation and not cls.action_worker_stop:
                for job_id, future in list(running.items()):
                    if future.done():
                        del running[job_id]
                cls.action_queue_event.wait(timeout=wait_seconds)
                cls.action_queue_event.clear()
                wait_seconds = 5.0
                if (
                    generation != cls.action_worker_generation
                    or cls.action_worker_stop
                ):
                    continue
                try:
                    waiting = cls.state_store.list_runtime_queue_items("qt_action", statuses=("event_waiting",), limit=1)
                    if waiting and cls.service.release_event_waiting_jobs():
                        cls.action_queue_event.set()
                except Exception:
                    logging.exception("事件等待状态读取失败，保留队列，未自动放行")
                    continue
                with cls.action_queue_lock:
                    if len(cls.action_running_job_ids) >= 4:
                        continue
                    excluded = tuple(set(running) | cls.action_running_job_ids)
                job_id = cls._dequeue_runtime_job("qt_action", exclude_job_ids=excluded)
                if not job_id:
                    try:
                        deferred = cls.state_store.list_runtime_queue_items("qt_action", statuses=("queued",), due_only=False, limit=1)
                        if deferred:
                            wait_seconds = max(0.5, min(5.0, float(deferred[0]["available_at"]) - time.time()))
                    except Exception:
                        pass
                    continue
                with cls.action_queue_lock:
                    if generation != cls.action_worker_generation or cls.action_worker_stop:
                        cls.state_store.requeue_runtime_queue_item(
                            "qt_action", job_id, available_at=time.time()
                        )
                        continue
                    cls.action_running_job_ids.add(job_id)
                service = cls.service
                state_store = cls.state_store
                try:
                    job = service.get_job(job_id) or {}
                    keys = cls._action_job_identity_keys(job)
                    with cls.action_queue_lock:
                        other_running = cls.action_running_job_ids - {job_id}
                    if any(
                        keys & cls._action_job_identity_keys(service.get_job(other) or {})
                        for other in other_running
                    ):
                        state_store.requeue_runtime_queue_item(
                            "qt_action", job_id, available_at=time.time() + 0.5,
                            error="等待同一通告上一条操作完成",
                        )
                        with cls.action_queue_lock:
                            cls.action_running_job_ids.discard(job_id)
                        cls.action_queue_event.set()
                        continue
                    service.mark_job(
                        job_id,
                        queue_position=0, qt_queue_position=0, upload_queue_position=0,
                        **({"qt_phase": "preparing"} if str(job.get("phase") or "") in {"accepted", "queued", "qt_queued"} and "event:serial" not in keys else {}),
                    )
                    future = pool.submit(cls._process_maintenance_action_job, job_id)
                except Exception as exc:
                    with cls.action_queue_lock:
                        cls.action_running_job_ids.discard(job_id)
                    try:
                        state_store.requeue_runtime_queue_item(
                            "qt_action", job_id, available_at=time.time() + 1.0,
                            error=str(exc),
                        )
                    except Exception:
                        pass
                    logging.exception("通告任务准备失败，已重新排队: job_id=%s", job_id)
                    continue
                future.add_done_callback(
                    lambda completed, current_job_id=job_id, current_service=service, current_store=state_store: cls._action_future_done(
                        current_job_id, completed, current_service, current_store
                    )
                )
                running[job_id] = future
                if len(running) < 4:
                    cls.action_queue_event.set()
        finally:
            with cls.action_queue_lock:
                if cls.action_executor is pool:
                    cls.action_executor = None
            pool.shutdown(wait=True, cancel_futures=False)

    @classmethod
    def ensure_upload_wait_worker(cls) -> None:
        with cls.upload_wait_lock:
            if cls.upload_wait_thread and cls.upload_wait_thread.is_alive():
                return
            cls.upload_wait_stop = False
            cls.upload_wait_event.clear()
            cls.upload_wait_thread = threading.Thread(
                target=cls._upload_wait_worker_loop,
                name="LANUploadResultMonitor",
                daemon=True,
            )
            cls.upload_wait_thread.start()

    @classmethod
    def stop_upload_wait_worker(cls) -> None:
        with cls.upload_wait_lock:
            cls.upload_wait_stop = True
            cls.upload_wait_event.set()
            worker = cls.upload_wait_thread
        if worker and worker.is_alive():
            try:
                worker.join(timeout=2)
            except Exception:
                pass
        with cls.upload_wait_lock:
            cls.upload_wait_thread = None
            cls.upload_wait_event.clear()

    @classmethod
    def track_upload_wait_job(cls, job_id: str) -> None:
        job_id = str(job_id or "").strip()
        if not job_id:
            return
        job = cls.service.get_job(job_id) or {}
        if str(job.get("phase") or "") != "uploading":
            return
        cls.ensure_upload_wait_worker()
        deadline_at = time.time() + cls.action_upload_timeout_s
        try:
            cls.state_store.upsert_runtime_queue_item(
                "upload_wait",
                job_id,
                payload={"deadline_at": deadline_at},
                available_at=deadline_at,
            )
        except Exception:
            logging.exception("上传超时监控登记失败")
            return
        # Publish the wake-up only after the queue item is visible.
        cls.upload_wait_event.set()

    @classmethod
    def _upload_wait_worker_loop(cls) -> None:
        interval = 5.0
        while True:
            cls.upload_wait_event.wait(timeout=interval)
            # Consume the notification, not the pending state. An upload may take
            # minutes. A notification arriving during the scan wakes the next pass.
            cls.upload_wait_event.clear()
            if cls.upload_wait_stop or cls.action_worker_stop:
                return
            interval = 1.0 if cls._scan_upload_wait_queue_once() else 5.0

    @classmethod
    def _scan_upload_wait_queue_once(cls) -> int:
        now = time.time()
        pending_count = 0
        timed_out: list[str] = []
        try:
            items = cls.state_store.list_runtime_queue_items(
                "upload_wait",
                statuses=("queued", "processing"),
                due_only=False,
                limit=500,
            )
        except Exception:
            items = []
        for item in items:
            job_id = str((item or {}).get("job_id") or "").strip()
            if not job_id:
                continue
            job = cls.service.get_job(job_id) or {}
            phase = str(job.get("phase") or "")
            payload = (item or {}).get("payload") if isinstance(item, dict) else {}
            payload = payload if isinstance(payload, dict) else {}
            try:
                deadline_at = float(payload.get("deadline_at") or item.get("available_at") or 0)
            except Exception:
                deadline_at = 0.0
            if phase in {"success", "failed"} or phase != "uploading":
                try:
                    cls.state_store.mark_runtime_queue_item(
                        "upload_wait",
                        job_id,
                        "done" if phase == "success" else "failed" if phase == "failed" else "cancelled",
                    )
                except Exception:
                    pass
                continue
            if deadline_at and now >= deadline_at:
                timed_out.append(job_id)
                continue
            pending_count += 1
        for job_id in timed_out:
            cls.service.mark_job(
                job_id,
                phase="failed",
                error="上传多维超时，请在主界面确认实际结果后重试。",
            )
            try:
                cls.state_store.mark_runtime_queue_item(
                    "upload_wait",
                    job_id,
                    "failed",
                    error="上传多维超时，请在主界面确认实际结果后重试。",
                )
            except Exception:
                pass
        return pending_count

    @staticmethod
    def _existing_tokens_for_notice_type(notice_type: str, fields: dict) -> tuple[list[str], list[str], str]:
        notice_type = str(notice_type or "").strip()
        fields = fields if isinstance(fields, dict) else {}
        existing_tokens: list[str] = []
        existing_extra_tokens: list[str] = []
        if notice_type == "事件通告":
            for item in fields.get("进展更新截图", []) or []:
                if "file_token" in item:
                    existing_tokens.append(item["file_token"])
            for item in fields.get("事件恢复截图", []) or []:
                if "file_token" in item:
                    existing_extra_tokens.append(item["file_token"])
        elif notice_type == "维保通告":
            for item in fields.get("过程通告图片", []) or []:
                if "file_token" in item:
                    existing_tokens.append(item["file_token"])
            for item in fields.get("过程现场图片", []) or []:
                if "file_token" in item:
                    existing_extra_tokens.append(item["file_token"])
        elif notice_type == "设备检修":
            for item in fields.get("过程通告截图", []) or []:
                if "file_token" in item:
                    existing_tokens.append(item["file_token"])
            for item in fields.get("过程现场图片", []) or []:
                if "file_token" in item:
                    existing_extra_tokens.append(item["file_token"])
        elif notice_type == "变更通告":
            for item in fields.get("过程更新钉钉截图", []) or []:
                if "file_token" in item:
                    existing_tokens.append(item["file_token"])
            for item in fields.get("过程现场图片", []) or []:
                if "file_token" in item:
                    existing_extra_tokens.append(item["file_token"])
        elif notice_type in ("上下电通告", "上电通告", "下电通告", "设备轮巡", "设备调整"):
            for item in fields.get("过程通告截图", []) or []:
                if "file_token" in item:
                    existing_tokens.append(item["file_token"])
        else:
            for item in fields.get("截图", []) or []:
                if "file_token" in item:
                    existing_tokens.append(item["file_token"])
        if notice_type == "变更通告":
            existing_response_time = fields.get("过程更新时间", "")
        else:
            existing_response_time = fields.get("进展更新时间", "")
        return existing_tokens, existing_extra_tokens, existing_response_time

    @classmethod
    def _event_local_fields(cls, record_id: str, data: dict) -> dict:
        namespace = "event_notice_local_fields"
        cached = cls.state_store.get_document(namespace, record_id)
        has_cache = isinstance(cached, dict) and cached.get("complete") and isinstance(cached.get("fields"), dict) and bool(cached["fields"])
        fields: dict[str, Any] = copy.deepcopy(cached["fields"]) if has_cache else {}
        snapshot_time = float(cached.get("updated_at") or 0) if has_cache else 0.0
        if not has_cache:
            time_text = str(data.get("time_str") or data.get("occurrence_date") or "")
            match = re.search(r"(\d{4})[-/年](\d{1,2})", time_text)
            month = f"{int(match.group(1)):04d}-{int(match.group(2)):02d}" if match else time.strftime("%Y-%m")
            snapshot = cls.state_store.get_event_month_snapshot(month)
            snapshot_time = float(snapshot.get("updated_at") or 0)
            for item in snapshot.get("records") or []:
                if str(item.get("source_record_id") or item.get("record_id") or "") == record_id:
                    raw = item.get("raw_fields")
                    if isinstance(raw, dict) and raw:
                        fields = copy.deepcopy(raw)
                    break
        for operation in cls.state_store.list_notice_remote_operations_for_target(record_id):
            if str((operation.get("request") or {}).get("notice_type") or "") != "事件通告":
                continue
            if str(operation.get("status") or "") not in {"completed", "remote_written"}:
                continue
            result = operation.get("result") or {}
            if str(operation.get("status") or "") == "remote_written" and result.get("remote_verified") is False:
                continue
            written = result.get("written_fields") if isinstance(result, dict) else None
            if not isinstance(written, dict) or not written:
                continue
            if not fields and str(operation.get("operation_type") or "") not in {"start", "upload"}:
                continue
            operation_time = float(operation.get("created_at" if has_cache else "updated_at") or 0)
            if not fields or operation_time > snapshot_time:
                fields.update(copy.deepcopy(written))
        if not fields:
            raise PortalError("本地缺少该事件通告的完整历史基线，已阻止覆盖式更新。请先恢复本地事件资料。")
        if has_cache and fields == cached["fields"]:
            return fields
        cls.state_store.put_document(namespace, record_id, {
            "complete": True, "fields": fields, "updated_at": time.time(),
        })
        return copy.deepcopy(fields)

    @classmethod
    def _save_event_local_fields(cls, record_id: str, fields: dict, operation_id: str) -> None:
        cls.state_store.put_document("event_notice_local_fields", record_id, {
            "complete": True,
            "fields": copy.deepcopy(fields),
            "operation_id": operation_id,
            "updated_at": time.time(),
        })

    @staticmethod
    def _prepared_to_notice_payload(
        prepared: dict,
        *,
        file_tokens: list[str] | None = None,
        extra_file_tokens: list[str] | None = None,
        ali_confirmation_file_tokens: list[str] | None = None,
        existing_ali_confirmation_file_tokens: list[str] | None = None,
        existing_file_tokens: list[str] | None = None,
        existing_extra_file_tokens: list[str] | None = None,
        existing_response_time: str | None = None,
    ) -> NoticePayload:
        prepared = prepared if isinstance(prepared, dict) else {}
        notice_type = str(prepared.get("notice_type") or "").strip()
        level = str(prepared.get("level") or "").strip()
        if notice_type == "变更通告":
            level = PortalRuntime._normalize_change_notice_level(
                text=str(prepared.get("text") or ""),
                level=level,
            )
        raw_buildings = prepared.get("buildings")
        if isinstance(raw_buildings, str):
            raw_buildings = [raw_buildings]
        elif not isinstance(raw_buildings, (list, tuple, set)):
            raw_buildings = []
        buildings = [
            str(item or "").strip()
            for item in raw_buildings
            if str(item or "").strip()
        ]
        if notice_type == "维保通告":
            building_codes = MaintenancePortalService._clean_building_codes(
                prepared.get("building_codes")
            )
            if building_codes:
                buildings = [
                    MaintenancePortalService._building_label_from_code(code)
                    for code in building_codes
                ]
        if not buildings and str(prepared.get("building") or "").strip():
            buildings = [str(prepared.get("building") or "").strip()]
        return NoticePayload(
            text=str(prepared.get("text") or ""),
            level=level or None,
            buildings=buildings or None,
            specialty=str(prepared.get("specialty") or "").strip() or None,
            event_source=str(
                prepared.get("event_source") or prepared.get("source") or ""
            ).strip() or None,
            response_time=str(prepared.get("response_time") or "").strip() or None,
            occurrence_date=str(prepared.get("time_str") or "").strip() or None,
            file_tokens=list(file_tokens or []) or None,
            extra_file_tokens=list(extra_file_tokens or []) or None,
            ali_confirmation_file_tokens=list(ali_confirmation_file_tokens or []) or None,
            existing_ali_confirmation_file_tokens=list(
                existing_ali_confirmation_file_tokens or []
            )
            or None,
            existing_file_tokens=list(existing_file_tokens or []) or None,
            existing_extra_file_tokens=list(existing_extra_file_tokens or []) or None,
            existing_response_time=existing_response_time or None,
            transfer_to_overhaul=prepared.get("transfer_to_overhaul"),
            recover=bool(prepared.get("recover_selected", False)),
            robot_group_choice=(
                str(prepared.get("robot_group_choice") or "auto").strip() or "auto"
            ),
            maintenance_cycle=str(prepared.get("maintenance_cycle") or "").strip() or None,
            execution_party=str(prepared.get("execution_party") or "").strip() or None,
            involves_change=(
                True
                if prepared.get("involves_change")
                or str(prepared.get("paired_target_role") or "").strip()
                == "maintenance_mirror"
                else None
            ),
            polling_work_order_required=(
                True if prepared.get("polling_work_order_required") else None
            ),
            polling_operator_name=(
                str(prepared.get("polling_operator_name") or "").strip() or None
            ),
            polling_reviewer_name=(
                str(prepared.get("polling_reviewer_name") or "").strip() or None
            ),
            operation_id=str(prepared.get("operation_id") or prepared.get("job_id") or "").strip() or None,
            dingtalk_robot_ids=list(prepared.get("dingtalk_robot_ids") or []),
        )

    @staticmethod
    def _normalize_change_notice_level(*, text: str = "", level: str = "") -> str:
        explicit_level = str(level or "").strip()
        if explicit_level:
            return explicit_level
        info = extract_event_info(text or "") or {}
        raw_level = str(info.get("level") or "").strip()
        if not raw_level:
            match = re.search(
                r"【等级】(?P<value>.*?)(?=【[^】]+】|$)",
                text or "",
                re.S,
            )
            raw_level = str(match.group("value") if match else "").strip()
        normalized = raw_level.upper()
        if normalized in {"I3", "I2", "I1", "E0", "/"}:
            return normalized
        if "超低" in raw_level:
            return "I3"
        if "低" in raw_level:
            return "I3"
        if "中" in raw_level:
            return "I2"
        if "高" in raw_level:
            return "I1"
        return "I3"

    @staticmethod
    def _notice_supports_site_image_field(notice_type: str) -> bool:
        return MaintenancePortalService._end_site_photo_required(
            notice_type=notice_type,
        )

    @staticmethod
    def _end_site_photo_required(notice_type: str) -> bool:
        return MaintenancePortalService._end_site_photo_required(
            notice_type=notice_type,
        )

    @classmethod
    def _has_extra_images_payload(cls, payload: dict) -> bool:
        if not isinstance(payload, dict):
            return False
        images = payload.get("extra_images")
        if not isinstance(images, list) or not images:
            images = payload.get("site_photos")
        if not isinstance(images, list):
            try:
                return int(payload.get("site_photo_count") or 0) > 0
            except (TypeError, ValueError):
                return False
        for item in images:
            if isinstance(item, dict):
                if str(
                    item.get("upload_id")
                    or item.get("local_image_id")
                    or item.get("file_token")
                    or item.get("token")
                    or ""
                ).strip():
                    return True
        try:
            return int(payload.get("site_photo_count") or 0) > 0
        except (TypeError, ValueError):
            return False
        return False

    @classmethod
    def _has_cumulative_site_photo_for_notice(
        cls,
        payload: dict,
        notice_type: str,
    ) -> bool:
        """Return whether the notice already has any required site photo.

        The business rule is cumulative: for maintenance/change/repair, a site
        photo uploaded during start, update, or end is enough to allow ending the
        notice.  The final execution layer must therefore check both the current
        request and the backend active/work-status projection.
        """
        payload = payload if isinstance(payload, dict) else {}
        if cls._has_extra_images_payload(payload):
            return True
        try:
            if cls.service._has_site_photo_payload(payload):
                return True
        except Exception:
            pass
        try:
            if int(payload.get("site_photo_count") or 0) > 0:
                return True
        except Exception:
            pass
        try:
            work_type = str(payload.get("work_type") or "").strip()
            if not work_type:
                work_type = cls._notice_work_type_from_notice_type(notice_type)
            return bool(
                cls.service._has_existing_site_photo_for_notice(
                    payload,
                    work_type=work_type,
                )
            )
        except Exception:
            return False

    @classmethod
    def _upload_extra_images_for_notice(
        cls,
        payload: dict,
        notice_type: str,
    ) -> tuple[bool, str, list[str], list[str]]:
        images = payload.get("extra_images") if isinstance(payload, dict) else []
        if (not isinstance(images, list) or not images) and isinstance(payload, dict):
            images = payload.get("site_photos")
        if not isinstance(images, list):
            return True, "", [], []
        uploaded_tokens: list[str] = []
        for index, entry in enumerate(images, start=1):
            entry = entry if isinstance(entry, dict) else {}
            existing_token = str(entry.get("file_token") or entry.get("token") or "").strip()
            if existing_token:
                uploaded_tokens.append(existing_token)
                continue
            local_image_id = str(entry.get("local_image_id") or "").strip()
            local_image = {}
            if local_image_id:
                try:
                    local_image = cls.local_notice_images().get(local_image_id)
                except Exception:
                    local_image = {}
                existing_token = str(
                    local_image.get("feishu_file_token") or ""
                ).strip()
                if existing_token:
                    uploaded_tokens.append(existing_token)
                    continue
            upload_id = str(entry.get("upload_id") or "").strip()
            if upload_id or local_image_id:
                attachment = (
                    cls.state_store.get_notice_upload_attachment(upload_id)
                    if upload_id
                    else None
                )
                if not attachment and local_image_id:
                    try:
                        content, mime_type, local_name = (
                            cls.local_notice_images().content(local_image_id)
                        )
                        attachment = {
                            "content": content,
                            "mime_type": mime_type,
                            "file_name": local_name,
                        }
                    except Exception:
                        attachment = None
                if not attachment:
                    return False, "现场照片已过期或不存在，请重新添加。", [], []
                cached_token = str(attachment.get("file_token") or "").strip()
                if cached_token:
                    uploaded_tokens.append(cached_token)
                    continue
                image_bytes = bytes(attachment.get("content") or b"")
                file_name = str(
                    entry.get("file_name")
                    or attachment.get("file_name")
                    or f"site_photo_{index}.png"
                ).strip()
                if not image_bytes:
                    return False, "现场照片内容为空，请重新添加。", [], []
                success, result = upload_media_to_feishu(image_bytes, file_name=file_name)
                if not success:
                    return False, str(result or "现场照片上传失败。"), [], []
                if upload_id:
                    cls.state_store.mark_notice_upload_attachment_uploaded(
                        upload_id,
                        str(result or ""),
                    )
                if local_image_id:
                    cls.local_notice_images().mark_feishu_uploaded(
                        local_image_id,
                        file_token=str(result or ""),
                        target_written=False,
                    )
                uploaded_tokens.append(str(result or "").strip())
                continue
        if not uploaded_tokens:
            return True, "", [], []
        if cls._notice_supports_site_image_field(notice_type):
            return True, "", [], uploaded_tokens
        return True, "", uploaded_tokens, []

    @classmethod
    def _upload_change_confirmation_images(
        cls,
        payload: dict,
    ) -> tuple[bool, str, list[str], list[str]]:
        entries = payload.get("ali_confirmation_images") if isinstance(payload, dict) else []
        if not isinstance(entries, list) or not entries:
            return True, "", [], []
        entry = entries[0] if isinstance(entries[0], dict) else {}
        existing_token = str(entry.get("file_token") or entry.get("token") or "").strip()
        if existing_token:
            return True, "", [existing_token], []
        local_image_id = str(entry.get("local_image_id") or "").strip()
        if local_image_id:
            try:
                local_item = cls.local_notice_images().get(local_image_id)
            except Exception:
                local_item = {}
            existing_token = str(local_item.get("feishu_file_token") or "").strip()
            if existing_token:
                return True, "", [existing_token], []
        upload_id = str(entry.get("upload_id") or "").strip()
        attachment = (
            cls.state_store.get_notice_upload_attachment(upload_id)
            if upload_id
            else None
        )
        if not attachment and local_image_id:
            try:
                content, mime_type, local_name = cls.local_notice_images().content(
                    local_image_id
                )
                attachment = {
                    "content": content,
                    "mime_type": mime_type,
                    "file_name": local_name,
                }
            except Exception:
                attachment = None
        if not attachment:
            return False, "阿里确认截图已过期或不存在，请重新添加。", [], []
        if upload_id and attachment.get("file_token"):
            return True, "", [str(attachment["file_token"])], [upload_id]
        content = bytes(attachment.get("content") or b"")
        if not content:
            return False, "阿里确认截图内容为空，请重新添加。", [], []
        ok, result = upload_media_to_feishu(
            content,
            file_name=str(
                entry.get("file_name")
                or attachment.get("file_name")
                or "ali_confirmation.png"
            ).strip(),
        )
        if not ok or not str(result or "").strip():
            return False, str(result or "阿里确认截图上传失败。"), [], []
        if upload_id and attachment.get("upload_id"):
            cls.state_store.mark_notice_upload_attachment_uploaded(upload_id, str(result))
        if local_image_id:
            cls.local_notice_images().mark_feishu_uploaded(
                local_image_id,
                file_token=str(result),
                target_written=False,
            )
        return True, "", [str(result).strip()], [upload_id]

    @classmethod
    def _mark_local_notice_images_target_written(
        cls,
        payload: dict,
        *,
        kinds: tuple[str, ...] = ("site", "ali"),
    ) -> None:
        entries: list[dict] = []
        if "site" in kinds:
            site_entries = payload.get("extra_images") or payload.get("site_photos") or []
            if isinstance(site_entries, list):
                entries.extend(item for item in site_entries if isinstance(item, dict))
        if "ali" in kinds:
            ali_entries = payload.get("ali_confirmation_images") or []
            if isinstance(ali_entries, list):
                entries.extend(item for item in ali_entries if isinstance(item, dict))
        for entry in entries:
            image_id = str(entry.get("local_image_id") or "").strip()
            if not image_id:
                continue
            with suppress(Exception):
                local_item = cls.local_notice_images().get(image_id)
                token = str(
                    entry.get("file_token")
                    or local_item.get("feishu_file_token")
                    or ""
                ).strip()
                if token:
                    cls.local_notice_images().mark_feishu_uploaded(
                        image_id,
                        file_token=token,
                        target_written=True,
                        target_record_id=canonical_target_record_id(payload),
                        work_type=str(payload.get("work_type") or "").strip(),
                        building_codes=cls.service._building_codes_from_value(
                            payload.get("building_codes")
                            or payload.get("building")
                        ),
                    )

    @classmethod
    def _polling_work_order_remote_fields_match(
        cls, fields: dict, prepared: dict
    ) -> bool:
        field_config = cls._work_order_field_config(prepared)
        return bool(
            cls._change_confirmation_checked(
                fields.get(field_config["work_order_required"])
            )
            and str(
                fields.get(field_config["work_order_operator"]) or ""
            ).strip()
            == str(prepared.get("polling_operator_name") or "").strip()
            and str(
                fields.get(field_config["work_order_reviewer"]) or ""
            ).strip()
            == str(prepared.get("polling_reviewer_name") or "").strip()
        )

    @staticmethod
    def _work_order_field_config(payload: dict) -> dict[str, str]:
        work_type = str((payload or {}).get("work_type") or "polling").strip()
        if work_type == WORK_TYPE_ADJUST:
            return ADJUST_NOTICE_FIELDS
        return (
            MAINTENANCE_NOTICE_FIELDS
            if work_type == WORK_TYPE_MAINTENANCE
            else POLLING_NOTICE_FIELDS
        )

    @staticmethod
    def _work_order_notice_type(payload: dict) -> str:
        if str((payload or {}).get("work_type") or "").strip() == WORK_TYPE_ADJUST:
            return NOTICE_TYPE_ADJUST
        return (
            NOTICE_TYPE_MAINTENANCE
            if str((payload or {}).get("work_type") or "polling").strip()
            == WORK_TYPE_MAINTENANCE
            else NOTICE_TYPE_POLLING
        )

    @staticmethod
    def _work_order_label(payload: dict) -> str:
        if str((payload or {}).get("work_type") or "").strip() == WORK_TYPE_ADJUST:
            return "设备调整"
        return (
            "维保"
            if str((payload or {}).get("work_type") or "polling").strip()
            == WORK_TYPE_MAINTENANCE
            else "轮巡"
        )

    @classmethod
    def _work_order_end_error(
        cls,
        *,
        target_record_id: str,
        work_type: str,
        fields: dict,
    ) -> str:
        context = {"work_type": str(work_type or WORK_TYPE_POLLING).strip()}
        field_config = cls._work_order_field_config(context)
        label = cls._work_order_label(context)
        remote_required = cls._change_confirmation_checked(
            (fields or {}).get(field_config["work_order_required"])
        )
        try:
            group = cls.polling_work_orders().get_group(target_record_id)
        except Exception:
            group = None
        if (isinstance(group, dict) and group.get("state") == "cancelled"
                and group.get("cancel_reason") == "target_terminal" and "state_before_cancel" not in group):
            # Old releases may already have applied undo without reopening the work order.
            try:
                snapshot = cls.service._find_qt_active_snapshot({**context, "target_record_id": target_record_id})
                active = (snapshot or {}).get("payload") or {}
                undo = cls.state_store.get_notice_undo_action(str(active.get("undo_restored_id") or "")) or {}
                if (active.get("undo_restored_from_action") == "end"
                        and str(active.get("target_record_id") or active.get("record_id") or "") == target_record_id
                        and undo.get("status") == "undone" and undo.get("action_type") == "end"
                        and undo.get("target_record_id") == target_record_id
                        and (undo.get("restored_target_record_id") or target_record_id) == target_record_id
                        and undo.get("notice_type") == cls._work_order_notice_type(context)
                        and (undo.get("work_type") or context["work_type"]) == context["work_type"]):
                    cls.polling_work_orders().restore_ended_group(target_record_id, work_type=context["work_type"])
                    group = cls.polling_work_orders().get_group(target_record_id)
            except Exception:
                return f"无法核验{label}工单完成状态，不能发送结束。"
        local_required = bool(
            isinstance(group, dict)
            and str(group.get("state") or "")
            in {"active", "upload_pending", "completed", "binding_pending"}
            and str(group.get("work_type") or WORK_TYPE_POLLING).strip()
            == context["work_type"]
        )
        if not (remote_required or local_required):
            return ""
        if not isinstance(group, dict) or str(
            group.get("work_type") or WORK_TYPE_POLLING
        ).strip() != context["work_type"]:
            return f"无法核验{label}工单完成状态，不能发送结束。"
        if group.get("state") == "binding_pending":
            return f"{label}工单正在更换，核验并完成新工单后可发送结束。"
        # upload_pending is entered only after execution finishes; attachment sync is separate.
        if str(group.get("state") or "") not in {"upload_pending", "completed"}:
            return f"{label}工单尚未全部完成，不能发送结束。"
        delay = cls.polling_work_orders().end_delay_status(group)
        if not delay["ready"]:
            if delay["due_at_ts"] <= 0:
                return f"{label}工单延时提醒缺少完成时间，不能发送结束。"
            return f"{label}工单延时提醒尚未到期，还需等待 {delay['remaining_seconds']} 秒。"
        return ""

    @staticmethod
    def _remote_record_not_found(message: object) -> bool:
        text = str(message or "")
        normalized = re.sub(r"[\s_\-:：]+", "", text).lower()
        return any(
            token in normalized
            for token in (
                "1254043",
                "recordidnotfound",
                "recordidnotfo",
                "recordldnotfound",
                "recordldnotfo",
                "recordnotfound",
                "记录不存在",
            )
        )

    @staticmethod
    def _remote_record_data_not_ready(message: object) -> bool:
        text = str(message or "").lower()
        return (
            "1254607" in text
            or "data not ready" in text
            or "数据未就绪" in text
            or "数据暂时未准备好" in text
            or "多维表正在计算" in text
        )

    @staticmethod
    def _candidate_target_record_id(candidate: dict) -> str:
        if not isinstance(candidate, dict):
            return ""
        return str(
            candidate.get("target_record_id")
            or candidate.get("record_id")
            or ""
        ).strip()

    @staticmethod
    def _notice_work_type_from_notice_type(notice_type: str) -> str:
        notice_type = str(notice_type or "").strip()
        return {
            "事件通告": "event",
            "维保通告": "maintenance",
            "变更通告": "change",
            "设备检修": "repair",
            "上电通告": "power",
            "下电通告": "power",
            "上下电通告": "power",
            "设备轮巡": "polling",
            "设备调整": "adjust",
        }.get(notice_type, "")

    @classmethod
    def _local_upload_lock_for_key(cls, key: str) -> threading.RLock:
        key = str(key or "").strip()
        with cls.local_upload_locks_lock:
            lock = cls.local_upload_locks.get(key)
            if lock is None:
                lock = threading.RLock()
                cls.local_upload_locks[key] = lock
            return lock

    @classmethod
    def _release_local_upload_lock_for_key(cls, key: str, lock: threading.RLock) -> None:
        # Keep the lock object around. Removing it immediately can let a third
        # request create a new lock while a second request is still waiting on
        # the old one, which would reopen the duplicate-create race.
        return

    @classmethod
    def _event_robot_lock_for_operation(
        cls,
        operation_id: str,
        *,
        target_record_id: str = "",
    ) -> threading.RLock:
        target_key = str(target_record_id or "").strip()
        key = (
            f"target:{target_key}"
            if target_key
            else f"operation:{str(operation_id or '').strip()}"
        )
        with cls.event_robot_locks_lock:
            lock = cls.event_robot_locks.get(key)
            if lock is None:
                lock = threading.RLock()
                cls.event_robot_locks[key] = lock
            return lock

    @classmethod
    def _local_upload_dedupe_key(cls, data: dict, notice_type: str) -> str:
        data = data if isinstance(data, dict) else {}
        notice_type = str(notice_type or data.get("notice_type") or "").strip()
        if notice_type == "事件通告":
            event_identity_key = cls._event_notice_identity_key(data)
            if event_identity_key:
                return f"{notice_type}:event:{hashlib.sha256(event_identity_key.encode('utf-8', errors='ignore')).hexdigest()}"
        active_item_id = str(data.get("active_item_id") or "").strip()
        if active_item_id and not is_local_record_id(active_item_id):
            return f"{notice_type}:active:{active_item_id}"
        record_id = str(data.get("record_id") or "").strip()
        if record_id and not is_local_record_id(record_id):
            return f"{notice_type}:record:{record_id}"
        info = extract_notice_info(str(data.get("text") or "")) or {}
        unique_key = str(info.get("unique_key") or "").strip()
        if unique_key:
            return f"{notice_type}:unique:{hashlib.sha256(unique_key.encode('utf-8', errors='ignore')).hexdigest()}"
        if active_item_id:
            return f"{notice_type}:active:{active_item_id}"
        if record_id:
            return f"{notice_type}:record:{record_id}"
        return ""

    @classmethod
    def _event_notice_title_key(cls, data: dict) -> str:
        data = data if isinstance(data, dict) else {}
        text = str(data.get("text") or "")
        info = extract_event_info(text) or {}
        summary = ""
        if text:
            match = re.search(r"【(?:概述|告警描述)】(.*?)(?:【|$)", text, re.DOTALL)
            if match:
                summary = str(match.group(1) or "").strip()
        title = str(
            summary
            or data.get("alarm_desc")
            or data.get("告警描述")
            or info.get("alarm_desc")
            or info.get("summary")
            or info.get("title")
            or data.get("title")
            or data.get("name")
            or data.get("event_title")
            or ""
        ).strip()
        if not title:
            return ""
        return re.sub(r"[\s　:：;；,，。.\-_/\\()（）【】\\[\\]~～至]+", "", title).lower()

    @classmethod
    def _event_notice_time_key(cls, data: dict) -> str:
        data = data if isinstance(data, dict) else {}
        info = extract_event_info(str(data.get("text") or "")) or {}
        raw_time = str(
            info.get("time_str")
            or data.get("time_str")
            or data.get("occurrence_date")
            or data.get("event_time")
            or data.get("start_time")
            or ""
        ).strip()
        if not raw_time:
            return ""
        try:
            start_dt, _ = parse_time_range(raw_time.replace("T", " "))
        except Exception:
            start_dt = None
        if start_dt is not None:
            try:
                return start_dt.strftime("%Y%m%d%H%M")
            except Exception:
                pass
        return re.sub(r"\D+", "", raw_time)

    @classmethod
    def _event_notice_building_key(cls, data: dict) -> str:
        data = data if isinstance(data, dict) else {}
        explicit_values: list[Any] = []
        for key in ("building_codes", "buildings", "building", "机楼", "楼栋"):
            raw = data.get(key)
            if isinstance(raw, list):
                explicit_values.extend(raw)
            elif raw:
                explicit_values.append(raw)

        def collect_codes(values: list[Any]) -> list[str]:
            found: list[str] = []
            for value in values:
                try:
                    for code in cls.service._building_codes_from_value(value):
                        normalized = str(code or "").strip().upper()
                        if normalized and normalized not in found:
                            found.append(normalized)
                except Exception:
                    continue
            return found

        # Explicit fields are authoritative. A title or description may contain
        # equipment-area text such as "A区" even when the event belongs to B楼.
        codes = collect_codes(explicit_values)
        if codes:
            return ",".join(sorted(codes))
        if any(str(value or "").strip().upper() in {"园区", "CAMPUS", "PARK"} for value in explicit_values):
            return "A,B,C,D,E"

        fallback_values = [
            data.get(key)
            for key in ("title", "name", "event_title")
            if data.get(key)
        ]
        text = str(data.get("text") or "")
        parsed_title = str((extract_event_info(text) or {}).get("title") or "").strip()
        if parsed_title:
            fallback_values.append(parsed_title)
        codes = collect_codes(fallback_values)
        if codes:
            return ",".join(sorted(codes))
        if any("园区" in str(value or "") for value in fallback_values):
            return "A,B,C,D,E"
        if text:
            try:
                for code in cls.service._building_codes_from_value(text):
                    normalized = str(code or "").strip().upper()
                    if normalized and normalized not in codes:
                        codes.append(normalized)
            except Exception:
                pass
        return ",".join(sorted(codes))

    @classmethod
    def _event_notice_source_key(cls, data: dict) -> str:
        data = data if isinstance(data, dict) else {}
        text = str(data.get("text") or "")
        source = str(
            data.get("event_source")
            or data.get("source")
            or data.get("事件发现来源")
            or data.get("来源")
            or ""
        ).strip()
        if not source and text:
            match = re.search(r"【(?:来源|事件发现来源)】(.*?)(?:【|$)", text, re.DOTALL)
            source = str(match.group(1) if match else "").strip()
        source = re.sub(r"[;；]+$", "", source).strip()
        return event_source_match_key(source)

    @classmethod
    def _event_notice_level_key(cls, data: dict) -> str:
        data = data if isinstance(data, dict) else {}
        text = str(data.get("text") or "")
        level = str(
            data.get("level")
            or data.get("事件等级")
            or data.get("等级")
            or (extract_event_info(text) or {}).get("level")
            or ""
        ).strip()
        if not level and text:
            match = re.search(r"【(?:等级|事件等级)】(.*?)(?:【|$)", text, re.DOTALL)
            level = str(match.group(1) if match else "").strip()
        level_pattern = r"(I3\s*[→>\-]\s*I2|I3\s*[→>\-]\s*I1|I3|I2|I1|E4|E3|E2|E1|E0)"
        match = re.search(level_pattern, level.upper())
        if match:
            return re.sub(r"\s+", "", match.group(1).upper())
        if level:
            return re.sub(r"\s+", "", level).upper()
        title = str(
            data.get("title")
            or data.get("name")
            or data.get("event_title")
            or ""
        ).strip()
        if not title and text:
            match = re.search(r"【标题】(.*?)(?:【|$)", text, re.DOTALL)
            title = str(match.group(1) if match else "").strip()
        match = re.search(level_pattern, title.upper())
        if match:
            return re.sub(r"\s+", "", match.group(1).upper())
        return ""

    @classmethod
    def _event_notice_identity_key(cls, data: dict) -> str:
        title_key = cls._event_notice_title_key(data)
        time_key = cls._event_notice_time_key(data)
        building_key = cls._event_notice_building_key(data)
        source_key = cls._event_notice_source_key(data)
        level_key = cls._event_notice_level_key(data)
        if not (title_key and time_key and building_key and source_key and level_key):
            return ""
        return f"{title_key}|{time_key}|{building_key}|{source_key}|{level_key}"

    @classmethod
    def _event_match_fields(cls, data: dict) -> dict[str, str]:
        return {
            "title": cls._event_notice_title_key(data),
            "time": cls._event_notice_time_key(data),
            "building": cls._event_notice_building_key(data),
            "source": cls._event_notice_source_key(data),
            "level": cls._event_notice_level_key(data),
        }

    @classmethod
    def _resolved_event_match_fields(cls, data: dict) -> dict[str, str]:
        data = data if isinstance(data, dict) else {}
        computed = cls._event_match_fields(data)
        stored = data.get("event_match_fields")
        stored = stored if isinstance(stored, dict) else {}
        explicit_building = any(data.get(key) for key in ("building_codes", "buildings", "building", "机楼", "楼栋"))
        return {
            key: str(
                (computed.get(key) or stored.get(key) or "")
                if key == "time" or key == "building" and explicit_building
                else (stored.get(key) or computed.get(key) or "")
            ).strip()
            for key in ("title", "time", "building", "source", "level")
        }

    @classmethod
    def _event_partial_identity_matches(cls, incoming: dict, candidate: dict) -> bool:
        """Match a sparse event update without falling back to title-only routing."""

        incoming_fields = cls._resolved_event_match_fields(incoming)
        candidate_fields = cls._resolved_event_match_fields(candidate)
        status = (extract_event_info(str(incoming.get("text") or "")) or {}).get("status")
        if status in {"新增", "开始"} and incoming_fields["title"] != candidate_fields["title"]:
            return False
        return event_lifecycle_fields_match(incoming_fields, candidate_fields)

    @classmethod
    def _event_operation_lock_key(
        cls,
        data: dict,
        *,
        target_record_id: str = "",
        record_id: str = "",
    ) -> str:
        data = data if isinstance(data, dict) else {}
        target_record_id = str(
            target_record_id
            or data.get("target_record_id")
            or ""
        ).strip()
        if target_record_id and not is_local_record_id(target_record_id):
            return f"event:target:{target_record_id}"
        record_id = str(record_id or data.get("record_id") or "").strip()
        if record_id and not is_local_record_id(record_id):
            return f"event:target:{record_id}"
        active_item_id = str(data.get("active_item_id") or "").strip()
        if active_item_id:
            return f"event:active:{active_item_id}"
        event_identity_key = (
            cls._event_notice_identity_key(data)
            or str(data.get("event_identity_key") or "").strip()
        )
        if event_identity_key:
            digest = hashlib.sha256(event_identity_key.encode("utf-8", errors="ignore")).hexdigest()
            return f"event:key:{digest}"
        return ""

    @classmethod
    def _acquire_event_operation_lock(
        cls,
        data: dict,
        *,
        action_type: str,
        target_record_id: str = "",
        record_id: str = "",
    ) -> tuple[str, str, str]:
        data = data if isinstance(data, dict) else {}
        notice_type = str(data.get("notice_type") or "").strip()
        if notice_type == "事件通告":
            lock_key = cls._event_operation_lock_key(
                data,
                target_record_id=target_record_id,
                record_id=record_id,
            )
        else:
            work_type = str(
                data.get("work_type")
                or cls._notice_work_type_from_notice_type(notice_type)
                or "notice"
            ).strip()
            target_id = str(
                target_record_id
                or data.get("target_record_id")
                or record_id
                or data.get("record_id")
                or ""
            ).strip()
            if target_id and not is_local_record_id(target_id):
                lock_key = f"{work_type}:target:{target_id}"
            else:
                active_item_id = str(data.get("active_item_id") or "").strip()
                source_record_id = str(data.get("source_record_id") or "").strip()
                if active_item_id:
                    lock_key = f"{work_type}:active:{active_item_id}"
                elif source_record_id and not is_local_record_id(source_record_id):
                    lock_key = f"{work_type}:source:{source_record_id}"
                else:
                    identity_text = "\n".join(
                        (
                            notice_type,
                            str(data.get("text") or data.get("content") or ""),
                        )
                    )
                    digest = hashlib.sha256(
                        identity_text.encode("utf-8", errors="ignore")
                    ).hexdigest()
                    lock_key = f"{work_type}:payload:{digest}"
        if not lock_key:
            return "", "", ""
        held = _request_notice_locks.get()
        for held_key, held_owner in held or ():
            if held_key == lock_key:
                renew = getattr(cls.state_store, "renew_notice_operation_lock", None)
                if callable(renew) and not renew(lock_key, held_owner):
                    return lock_key, "", "通告操作锁已过期，未使用旧数据写入，请重新提交。"
                return lock_key, held_owner, ""
        acquire_lock = getattr(cls.state_store, "acquire_notice_operation_lock", None)
        if not callable(acquire_lock):
            acquire_lock = getattr(
                cls.state_store,
                "acquire_event_notice_operation_lock",
                None,
            )
        if not callable(acquire_lock):
            return "", "", ""
        owner = uuid.uuid4().hex
        ok, result = acquire_lock(
            lock_key,
            owner=owner,
            action=action_type,
            ttl_seconds=180,
            payload={
                "record_id": record_id or data.get("record_id"),
                "target_record_id": target_record_id or data.get("target_record_id"),
                "active_item_id": data.get("active_item_id"),
                "event_identity_key": (
                    cls._event_notice_identity_key(data)
                    or str(data.get("event_identity_key") or "")
                ),
            },
        )
        if not ok:
            return lock_key, "", str(result or "该通告正在处理，请稍后再试。")
        if held is not None:
            held.append((lock_key, result))
        return lock_key, result, ""

    @classmethod
    def _check_request_notice_locks(cls) -> None:
        renew = getattr(cls.state_store, "renew_notice_operation_lock", None)
        if callable(renew):
            for key, owner in tuple(_request_notice_locks.get() or ()):
                if not renew(key, owner):
                    raise PortalError("通告操作锁已过期，未使用旧数据写入，请重新提交。")

    @classmethod
    def _release_event_operation_lock(cls, lock_key: str, owner: str) -> None:
        if not lock_key or not owner:
            return
        try:
            release_lock = getattr(
                cls.state_store,
                "release_notice_operation_lock",
                None,
            )
            if not callable(release_lock):
                release_lock = getattr(
                    cls.state_store,
                    "release_event_notice_operation_lock",
                    None,
                )
            if callable(release_lock):
                release_lock(lock_key, owner)
            held = _request_notice_locks.get()
            if held is not None and (lock_key, owner) in held:
                held.remove((lock_key, owner))
        except Exception as exc:
            log_warning(f"通告操作锁释放失败: {exc}")

    @classmethod
    def _begin_notice_remote_operation(cls, **kwargs: Any) -> dict[str, Any]:
        begin = getattr(
            cls.state_store,
            "begin_notice_remote_operation",
            None,
        )
        if callable(begin):
            operation = begin(**kwargs)
            if operation.get("conflict") and cls._event_remote_requests_compatible(
                operation.get("request"),
                kwargs.get("request"),
            ):
                return {
                    **operation,
                    "conflict": False,
                    "created": False,
                    "replay": str(operation.get("status") or "")
                    in {"remote_written", "completed"},
                    "legacy_request_compatible": True,
                }
            return operation
        return {
            "operation_id": str(kwargs.get("operation_id") or ""),
            "operation_type": str(kwargs.get("operation_type") or ""),
            "status": "intent",
            "target_record_id": str(kwargs.get("target_record_id") or ""),
            "expected_record_version": str(
                kwargs.get("expected_record_version") or ""
            ),
            "result": {},
            "conflict": False,
            "replay": False,
            "created": True,
        }

    @staticmethod
    def _event_remote_requests_compatible(stored: Any, current: Any) -> bool:
        stored = stored if isinstance(stored, dict) else {}
        current = current if isinstance(current, dict) else {}
        if (
            str(stored.get("notice_type") or "").strip() != "事件通告"
            or str(current.get("notice_type") or "").strip() != "事件通告"
            or len(stored) >= len(current)
        ):
            return False
        return all(
            key in current and current.get(key) == value
            for key, value in stored.items()
        )

    @staticmethod
    def _expected_remote_record_version(
        data: dict | None,
        *,
        request: dict | None = None,
        operation: dict | None = None,
    ) -> str:
        """Return the latest version observed by this client.

        ``expected_record_version`` is the version used by the previous write.
        After a successful write ``record_version`` is newer, so it must win
        when both are present.  A top-level request value remains an explicit
        caller override.
        """
        request = request if isinstance(request, dict) else {}
        data = data if isinstance(data, dict) else {}
        operation = operation if isinstance(operation, dict) else {}
        return str(
            request.get("expected_record_version")
            or data.get("record_version")
            or data.get("expected_record_version")
            or operation.get("observed_record_version")
            or operation.get("expected_record_version")
            or ""
        ).strip()

    @staticmethod
    def _rebase_remote_record_version(data: dict | None, version: Any) -> str:
        if not isinstance(data, dict):
            return ""
        normalized = str(version or "").strip()
        if normalized:
            data["record_version"] = normalized
            data["expected_record_version"] = normalized
        else:
            data.pop("record_version", None)
            data.pop("expected_record_version", None)
        return normalized

    @classmethod
    def _mark_notice_remote_operation(
        cls, operation_id: str, **kwargs: Any
    ) -> dict[str, Any]:
        from .notice_actions import CURRENT_NOTICE_JOB
        if CURRENT_NOTICE_JOB.get():
            kwargs['result'] = {**(kwargs.get('result') or {}), '_admin_notice_job_id': CURRENT_NOTICE_JOB.get()}
        mark = getattr(
            cls.state_store,
            "mark_notice_remote_operation",
            None,
        )
        if callable(mark):
            return mark(operation_id, **kwargs)
        return {
            "operation_id": str(operation_id or ""),
            "status": str(kwargs.get("status") or ""),
            "target_record_id": str(kwargs.get("target_record_id") or ""),
            "result": dict(kwargs.get("result") or {}),
        }

    @classmethod
    def _get_notice_remote_operation(
        cls, operation_id: str
    ) -> dict[str, Any] | None:
        get_operation = getattr(
            cls.state_store,
            "get_notice_remote_operation",
            None,
        )
        if callable(get_operation):
            return get_operation(operation_id)
        return None

    @classmethod
    def _adopt_matching_event_remote_operation(
        cls,
        operation: dict,
    ) -> dict:
        if not bool((operation or {}).get("created")):
            return operation
        operation_id = str(operation.get("operation_id") or "").strip()
        request = dict(operation.get("request") or {})
        if str(request.get("notice_type") or "").strip() != "事件通告":
            return operation
        candidates = cls.state_store.list_notice_remote_operations(
            limit=1000,
            newest_first=True,
        )
        for candidate in candidates:
            if str(candidate.get("operation_id") or "").strip() == operation_id:
                continue
            if str(candidate.get("operation_type") or "").strip() != str(
                operation.get("operation_type") or ""
            ).strip():
                continue
            candidate_request = dict(candidate.get("request") or {})
            if candidate_request != request and not cls._event_remote_requests_compatible(
                candidate_request,
                request,
            ):
                continue
            if str(candidate.get("status") or "").strip() not in {
                "executing",
                "remote_written",
                "completed",
            }:
                continue
            candidate_status = str(candidate.get("status") or "").strip()
            candidate_type = str(candidate.get("operation_type") or "").strip()
            if candidate_status == "completed" and candidate_type == "start":
                candidate_target = str(
                    candidate.get("target_record_id")
                    or (candidate.get("result") or {}).get("record_id")
                    or ""
                ).strip()
                if not candidate_target:
                    continue
                guard = external_real_write_guard()
                if not guard.get("mock_external"):
                    ok_query, query_result = query_record_by_id(
                        candidate_target,
                        "事件通告",
                    )
                    if not ok_query or not isinstance(query_result, dict):
                        continue
                    fields = (
                        query_result.get("fields")
                        if isinstance(query_result.get("fields"), dict)
                        else {}
                    )
                    end_field = str(
                        EVENT_NOTICE_FIELDS.get("end_time") or "事件结束时间"
                    )
                    if not fields or bool(fields.get(end_field)):
                        continue
            adopted = cls._mark_notice_remote_operation(
                operation_id,
                status=str(candidate.get("status") or "remote_written"),
                target_record_id=str(candidate.get("target_record_id") or ""),
                expected_record_version=str(
                    candidate.get("expected_record_version") or ""
                ),
                observed_record_version=str(
                    candidate.get("observed_record_version") or ""
                ),
                result=dict(candidate.get("result") or {}),
                error=str(candidate.get("error") or ""),
            )
            return {
                **adopted,
                "created": False,
                "replay": True,
                "adopted_from_operation_id": str(
                    candidate.get("operation_id") or ""
                ),
            }
        return operation

    @staticmethod
    def _robot_result_from_notice_payload(payload: NoticePayload) -> dict:
        robot_sent = bool(getattr(payload, "_clipflow_robot_sent", False))
        robot_error = str(getattr(payload, "_clipflow_robot_error", "") or "").strip()
        robot_skipped = bool(getattr(payload, "_clipflow_robot_skipped", False))
        result = {
            "robot_sent": robot_sent,
            "robot_skipped": robot_skipped,
            "last_robot_error": robot_error,
            "remote_written": True,
            "remote_verified": True,
        }
        if robot_error:
            result["message_warning"] = f"多维已上传，群消息发送失败：{robot_error}"
        if getattr(payload, "_clipflow_robot_background", False):
            result["robot_pending"] = True
        return result

    @classmethod
    def _stage_notice_robot_delivery(
        cls, operation_id: str, notice_type: str, payload: NoticePayload,
    ) -> None:
        operation = cls._get_notice_remote_operation(operation_id) or {}
        if not operation:
            return
        payload.operation_id = operation_id
        payload._clipflow_defer_robot_message = True
        payload._clipflow_robot_background = True
        previous = operation.get('result') or {}
        fields = {}
        if 'dingtalk_targets' not in previous:
            from .dingtalk_notices import DingTalkNotices
            fields['dingtalk_targets'] = DingTalkNotices(cls.state_store).snapshot(notice_type, asdict(payload))
        if not previous.get('robot_delivery_state'):
            fields.update(robot_background=True, robot_delivery_state='pending',
                          robot_message_uuid=cls._event_robot_message_uuid(operation_id),
                          robot_payload=asdict(payload), robot_notice_type=notice_type)
        if fields:
            cls._mark_notice_remote_operation(operation_id, status=None, result=fields)

    @classmethod
    def _validate_message_first_notice(cls, prepared, *, archive_record=None):
        """Read-only delivery checks before any channel receives a notice."""
        if external_real_write_guard().get('mock_external'):
            return
        action, notice_type = prepared['action'], prepared['notice_type']
        if action == 'start':
            _, error = cls._notice_ali_confirmation(
                notice_type, action, prepared, bool(prepared.get("ali_confirmation_images"))
            )
            if error:
                raise PortalError(error)
            cls._existing_target_for_prepared_start(prepared, notice_type)
            return
        record_id = str(prepared.get('target_record_id') or prepared.get('record_id') or '')
        if not record_id or is_local_record_id(record_id):
            raise PortalError('缺少已核实的目标通告，未投递消息。')
        record = archive_record
        if record is None:
            ok, record = query_record_by_id(record_id, notice_type)
            if not ok or not isinstance(record, dict):
                raise PortalError(f'目标通告暂未核实，未投递消息：{record}')
        expected = cls._expected_remote_record_version(prepared)
        current = str(record.get('record_version') or '')
        if expected and current and expected != current:
            raise PortalError('目标多维记录已被其他用户修改，请刷新后重新提交。')
        fields = record.get('fields') or {}
        lifecycle = cls.service._target_record_lifecycle(work_type=prepared['work_type'],
            notice_type=notice_type, target_record={'display_fields': {
                key: cls._remote_compare_value(value) for key, value in fields.items()}})
        if lifecycle.get('finished'):
            raise PortalError('目标通告已结束，请刷新后核对，未投递消息。')
        if action == 'end' and archive_record is None:
            _, site_tokens, _ = cls._existing_tokens_for_notice_type(notice_type, fields)
            if (cls._end_site_photo_required(notice_type)
                    and not cls._has_cumulative_site_photo_for_notice(prepared, notice_type) and not site_tokens):
                raise PortalError('结束通告前必须添加至少一张现场照片。')

            if notice_type in {NOTICE_TYPE_MAINTENANCE, NOTICE_TYPE_POLLING, NOTICE_TYPE_ADJUST}:
                error = cls._work_order_end_error(target_record_id=record_id,
                    work_type=prepared['work_type'], fields=fields)
                if error:
                    raise PortalError(error)
        _, error = cls._notice_ali_confirmation(
            notice_type, action, prepared, bool(prepared.get("ali_confirmation_images")), fields
        )
        if error:
            raise PortalError(error)

    @classmethod
    def _stage_message_first_notice(cls, job_id, prepared, operation, *, archive_record=None, start_verified=False):
        job = cls.service.get_job(job_id) or {}
        request = job.get('request') or {}
        if (not request.get('_web_action_request') or prepared.get('work_type') == WORK_TYPE_EVENT
                or request.get('execution_origin') == 'qt_local'):
            return
        guard = external_real_write_guard()
        if guard.get('mock_external') or not guard.get('real_write_allowed'):
            return
        from .notice_actions import check_notice_job_impersonation
        check_notice_job_impersonation(cls, job_id)
        if request.get('_auth_open_id'):
            from .module_access import require_module
            session = {'user': {'open_id': request['_auth_open_id']}}
            require_module(cls.auth_manager, session, request.get('work_type'))
            if not cls.auth_manager.scope_allowed(session, request.get('scope') or 'ALL'):
                raise PortalError('当前楼栋权限已变化，未投递通告。')
        if cls._hold_for_active_event(job_id):
            return False
        if prepared.get('action') not in {'start', 'update', 'end'}:
            raise PortalError('通告操作状态无效，未投递消息。')
        if not job.get('message_first') and not start_verified:
            cls._validate_message_first_notice(prepared, archive_record=archive_record)
        prepared = cls.service._synchronize_prepared_notice_text(prepared)
        operation_id = operation['operation_id']
        cls._stage_notice_robot_delivery(operation_id, prepared['notice_type'],
                                         cls._prepared_to_notice_payload(prepared))
        cls.service.mark_job(job_id, message_first=True, archive_state='pending', prepared=prepared)
        if prepared.get('skip_personal_message'):
            cls.service.set_notice_followup(job_id, 'message_delivery', 'skipped', '')
        if not prepared.get('skip_personal_message'):
            try:
                cls.service.send_action_personal_message(prepared, recipient_limit=0)
            except Exception:
                logging.exception('个人消息快照暂未保存，后台继续恢复原任务: job_id=%s', job_id)
        cls._mark_notice_remote_operation(operation_id, status=None, result={'message_first': True})
        if not prepared.get('skip_personal_message'):
            cls.dispatch_notice_personal_messages()
        cls.enqueue_message_job(job_id)

    @classmethod
    def _defer_message_first_archive(cls, job_id, prepared, error):
        job = cls.service.get_job(job_id) or {}
        if not job.get('message_first'):
            return False
        operation = cls._get_notice_remote_operation(f'notice_action:{job_id}') or {}
        category = cls.service.classify_job_error(str(error)).get('error_category')
        if category in {'permission_denied', 'token_or_auth', 'field_or_payload', 'remote_record_missing'}:
            cls.service.mark_job(job_id, archive_state='failed')
            return False
        if any(value in str(error) for value in ('已被其他用户修改', '不能更新', '不能发送', '必须上传',
                                                '缺少目标', '已结束', '未全部完成', '尚未到期', '已被替换或删除')):
            cls.service.mark_job(job_id, archive_state='failed')
            return False
        uncertain = cls._remote_operation_outcome_uncertain(operation)
        temporary = category in {'network_timeout', 'network_error', 'remote_rate_limited'} or any(
            value in str(error).lower() for value in ('502', '503', '504', 'temporarily unavailable'))
        if not (temporary or uncertain):
            cls.service.mark_job(job_id, archive_state='failed')
            return False
        attempts = int(job.get('archive_retry_count') or 0) + 1
        cls.service.mark_job(job_id, phase='archive_pending', archive_state='verification_required' if uncertain else 'pending',
                             archive_retry_count=attempts, prepared=prepared, error='',
                             message='消息投递与多维同步分别处理，多维同步等待后台核验并重试。',
                             archive_warning=str(error))
        cls.state_store.requeue_runtime_queue_item('qt_action', job_id,
            available_at=time.time() + min(300, 5 * 2 ** min(attempts, 6)), error=str(error))
        cls.action_queue_event.set()
        return True

    @classmethod
    def _notice_robot_impersonation(cls, operation):
        from .notice_actions import notice_job_impersonation
        job_id = (operation.get('result') or {}).get('_admin_notice_job_id')
        if not job_id and str(operation.get('operation_id') or '').startswith('notice_action:'):
            candidate = operation['operation_id'].removeprefix('notice_action:')
            job = cls.service.get_job(candidate) or {}
            if (job.get('request') or {}).get('_admin_impersonation_id'):
                job_id = candidate
        return notice_job_impersonation(cls, job_id, required=True) if job_id else nullcontext()

    @classmethod
    def process_notice_robot_messages(cls) -> None:
        cls.dispatch_notice_personal_messages()
        try:
            from .event_notice_delivery import dispatch as dispatch_event_messages
            dispatch_event_messages(cls)
        except Exception:
            log_warning('网页事件投递任务暂未完成，原消息和资料保留。')
        try:
            from .dingtalk_notices import dispatch
            dispatch(cls)
        except Exception:
            log_warning('钉钉通告队列暂未完成处理，原任务保留。')
        # Staging or completion queues these atomically. Delivery never uploads.
        for task in cls.state_store.lease_outbox_events("notice_robot", limit=3, lease_seconds=900):
            operation_id = str(task["payload"].get("operation_id") or "")
            key, owner = f"notice_robot:{operation_id}", uuid.uuid4().hex
            acquired, _ = cls.state_store.acquire_notice_operation_lock(key, owner=owner, action="robot", ttl_seconds=900)
            if not acquired:
                continue
            operation = {}
            receipt_saved = False
            try:
                operation = cls._get_notice_remote_operation(operation_id) or {}
                previous = operation.get("result") or {}
                if (operation_id.startswith("notice_action:") and cls.state_store.get_document(
                        'ding_recalled_notice_jobs',operation_id.removeprefix('notice_action:'))):
                    cls.state_store.mark_outbox_event(task["id"], "done")
                    continue
                if previous.get("robot_notice_type") != "事件通告":
                    from .event_priority import delivery_waits_for_event
                    if delivery_waits_for_event(cls.state_store, operation_id):
                        cls.state_store.mark_outbox_event(task["id"], "pending",
                            error="等待事件结束后发送", count_attempt=False)
                        continue
                if previous.get("robot_notice_type") != "事件通告" and operation_id.startswith("notice_action:"):
                    job = cls.state_store.get_document(STATE_NS_ACTION_JOB, operation_id.removeprefix("notice_action:")) or {}
                    if job.get("superseded_by_job_id"):
                        cls._mark_notice_remote_operation(operation_id, status="superseded",
                            result={"robot_delivery_state": "superseded"})
                        cls.state_store.mark_outbox_event(task["id"], "done")
                        continue
                delivery_state = previous.get("robot_delivery_state")
                if delivery_state == "superseded":
                    cls.state_store.mark_outbox_event(task["id"], "done")
                    continue
                if delivery_state in {"sent", "skipped"} or previous.get("robot_sent") or previous.get("robot_skipped"):
                    receipt_saved = True
                    if operation_id.startswith('notice_action:'):
                        confirmed = delivery_state if delivery_state in {"sent", "skipped"} else (
                            "sent" if previous.get("robot_sent") else "skipped")
                        cls.service.set_notice_followup(operation_id.removeprefix('notice_action:'), 'feishu_group', confirmed, '')
                    cls.state_store.mark_outbox_event(task["id"], "done")
                    continue
                if operation.get("status") != "completed" and not previous.get('message_first'):
                    raise RuntimeError("通告尚未完成本地同步，群消息暂缓发送。")
                reason, error = (
                    cls._event_robot_retry_guard(operation, check_remote=False)
                    if previous.get("robot_notice_type") == "事件通告" else ("", "")
                )
                if error:
                    raise RuntimeError(error)
                if reason:
                    cls._finish_superseded_event_robot(operation, reason)
                else:
                    with cls._notice_robot_impersonation(operation):
                        result = send_robot_message_by_payload(
                            previous["robot_notice_type"], NoticePayload(**previous["robot_payload"]),
                            message_uuid=previous["robot_message_uuid"],
                        )
                    if not (result.get("robot_sent") or result.get("robot_skipped")):
                        raise RuntimeError(result.get("last_robot_error") or "群消息未确认发送成功。")
                    cls._mark_notice_remote_operation(
                        operation_id, status=None,
                        result={**result, "robot_delivery_state": "sent" if result.get("robot_sent") else "skipped",
                                **({"robot_sent_at": time.time()} if result.get("robot_sent") else {})},
                    )
                    receipt_saved = True
                    if operation_id.startswith('notice_action:'):
                        cls.service.set_notice_followup(operation_id.removeprefix('notice_action:'),
                            'feishu_group', 'sent' if result.get('robot_sent') else 'skipped', '')
                cls.state_store.mark_outbox_event(task["id"], "done")
            except Exception as exc:
                from .notice_actions import NoticeJobPermissionDenied, NoticeImpersonationPending
                if isinstance(exc, (NoticeJobPermissionDenied, NoticeImpersonationPending)):
                    blocked = isinstance(exc, NoticeJobPermissionDenied)
                    cls.state_store.mark_outbox_event(task['id'], 'failed' if blocked else 'pending',
                                                     error=str(exc), count_attempt=False)
                    if blocked and operation:
                        cls._mark_notice_remote_operation(operation_id, status=operation['status'],
                            result={'robot_delivery_state': 'blocked_permission', 'last_robot_error': str(exc)})
                        if operation_id.startswith('notice_action:'):
                            cls.service.set_notice_followup(operation_id.removeprefix('notice_action:'),
                                'feishu_group', 'blocked_permission', '飞书群消息权限待核验。')
                    continue
                if receipt_saved:
                    cls.state_store.mark_outbox_event(task["id"], "pending", error=str(exc),
                        count_attempt=False, retry_at=time.time() + 5)
                    log_warning(f"飞书群已返回回执，页面状态稍后同步: {operation_id}: {exc}")
                    continue
                marked = cls.state_store.mark_outbox_event(task["id"], "pending", error=str(exc), max_attempts=8) or {}
                state = "failed" if marked.get("status") == "failed" else "pending"
                if operation:
                    cls._mark_notice_remote_operation(
                        operation_id, status=None,
                        result={"last_robot_error": str(exc), "robot_delivery_state": state},
                    )
                if state == "failed" and operation_id.startswith('notice_action:'):
                    cls.service.set_notice_followup(operation_id.removeprefix('notice_action:'),
                        'feishu_group', state, '飞书群消息发送失败，请核验。')
                log_warning(f"通告写入不受影响，群消息后台发送失败: {operation_id}: {exc}")
            finally:
                cls.state_store.release_notice_operation_lock(key, owner)

    @classmethod
    def dispatch_notice_personal_messages(cls) -> bool:
        # Reuse the existing four-slot upload executor, never the robot scheduler
        # thread. Only one worker sends personal messages, in durable outbox order.
        with cls.notice_personal_dispatch_lock:
            if cls.notice_personal_future is not None and not cls.notice_personal_future.done():
                return False
            with cls.action_queue_lock:
                pool = cls.action_executor
                if pool is None or cls.action_worker_stop:
                    return False
                try:
                    future = pool.submit(cls._drain_notice_personal_messages)
                except RuntimeError:
                    return False
            cls.notice_personal_future = future
            future.add_done_callback(cls._notice_personal_future_done)
            return True

    @staticmethod
    def _notice_personal_future_done(future):
        if not future.cancelled() and future.exception() is not None:
            log_warning('个人消息补偿暂未完成，保留原任务：' + str(future.exception()))

    @classmethod
    def _drain_notice_personal_messages(cls):
        for _ in range(8):
            if cls.action_worker_stop or cls.process_notice_personal_messages(limit=1, recipient_limit=1) is not True:
                break

    @classmethod
    def process_notice_personal_messages(cls, *, limit=3, recipient_limit=None) -> bool:
        from .notice_actions import notice_job_impersonation, NoticeJobPermissionDenied
        from .feishu_delivery import NoticePersonalUnavailable
        from .module_access import require_module
        from .portal_auth import TOPIC_EXECUTION, TopicDelegations
        with cls.service._jobs_lock:
            staging = sorted((copy.deepcopy(job['_notice_personal_staging_pending']) for job in cls.service._jobs.values()
                       if (job.get('phase') == 'success' or job.get('message_first')) and job.get('_notice_personal_staging_pending')
                       and float(job['_notice_personal_staging_pending'].get('next_check_at') or 0) <= time.time()),
                       key=lambda snapshot: float(snapshot.get('next_check_at') or 0))[:limit]
        tasks = []
        for snapshot in staging:
            if cls.state_store.get_document('notice_personal_delivery', snapshot['job_id']):
                cls.service.mark_job(snapshot['job_id'], _notice_personal_staging_pending=None)
            else:
                snapshot['next_check_at'] = time.time() + 60
                cls.service.mark_job(snapshot['job_id'], _notice_personal_staging_pending=snapshot)
                tasks.append({'id': 0, 'payload': {'job_id': snapshot['job_id']}, 'snapshot': snapshot})
        if len(tasks) < limit:
            tasks.extend(cls.state_store.lease_outbox_events('notice_personal', limit=limit - len(tasks), lease_seconds=60))
        if not tasks:
            now = time.time()
            promoted = 0
            for document in cls.state_store.list_due_notice_personal_deliveries(now):
                job = cls.service.get_job(document['job_id']) or {}
                if (job.get('phase') not in {'success', 'message_sent'} and not job.get('message_first')) or job.get('message_delivery_state') == 'blocked':
                    continue
                if float(job.get('_notice_personal_retry_after') or 0) > now:
                    continue
                promoted += cls.state_store.requeue_deferred_notice_personal(document['outbox_id'])
                if promoted >= limit - len(tasks):
                    break
            if promoted:
                tasks.extend(cls.state_store.lease_outbox_events('notice_personal', limit=limit - len(tasks), lease_seconds=60))
        for task in tasks:
            job_id = task['payload'].get('job_id')
            document = cls.state_store.get_document('notice_personal_delivery', job_id) or task.get('snapshot') or {}
            if not document:
                cls.state_store.mark_outbox_event(task['id'], 'failed', error='原个人投递快照缺失，未重建或发送。')
                continue
            if task['id'] and not document.get('outbox_id'):
                document['outbox_id'] = task['id']
                cls.state_store.put_document('notice_personal_delivery', job_id, document)
            if document.get('state') == 'sent':
                # The receipt document can commit before the job summary does.
                # Complete that local bookkeeping before consuming the outbox.
                complete, _ = cls.service._notice_personal_result(document)
                if complete:
                    cls.state_store.mark_outbox_event(task['id'], 'done')
                    continue
            job = cls.service.get_job(job_id) or {}
            if not task.get('snapshot'):
                if job.get('message_delivery_state') == 'blocked':
                    cls.state_store.mark_outbox_event(task['id'], 'failed', count_attempt=False)
                    continue
                if max(float(document.get('next_check_at') or 0),
                       float(job.get('_notice_personal_retry_after') or 0)) > time.time():
                    cls.state_store.mark_outbox_event(task['id'], 'deferred', count_attempt=False)
                    continue
            topic_token = None
            try:
                if not job or (job.get('phase') not in {'success', 'message_sent'} and not job.get('message_first')):
                    raise PortalError('原目标写入尚未确认完成，个人消息暂缓；不会重新执行通告。')
                if job.get('execution_origin') == 'dingtalk':
                    from .dingtalk_import import personal_source_allowed
                    if not personal_source_allowed(cls, job):
                        cls.service.mark_job(job_id, _notice_personal_staging_pending=None)
                        raise NoticeJobPermissionDenied('钉钉原消息已撤回或监听授权已变化，已停止个人通知。')
                if job.get('message_first') and cls._hold_for_active_event(job_id):
                    raise PortalError('等待进行中事件结束后发送。')
                request = document.get('request') or {}
                if request.get('_topic_delegation_id'):
                    registry = getattr(cls.auth_manager, '_topic_delegations', None)
                    if registry is None:
                        registry = cls.auth_manager._topic_delegations = TopicDelegations(cls.auth_manager, cls.state_store)
                    delegated = registry.resume(request['_topic_delegation_id'], request.get('_auth_open_id'))
                    delegated.check_job(request)
                    topic_token = TOPIC_EXECUTION.set(delegated)
                with notice_job_impersonation(cls, job_id, required=True):
                    if request.get('_auth_open_id'):
                        session = {'user': {'open_id': request['_auth_open_id']}}
                        require_module(cls.auth_manager, session, request.get('work_type'))
                        if not cls.auth_manager.scope_allowed(session, request.get('scope') or 'ALL'):
                            raise NoticeJobPermissionDenied('个人补投前当前楼栋权限核验未通过。')
                    cls.service.send_action_personal_message({
                        'job_id': job_id, 'text': document['text'], 'recipients': document['recipients'],
                        '_notice_delivery_text': document.get('delivery_text') or document['text'],
                        'message_signature': document['signature']}, recipient_limit=recipient_limit, from_queue=True)
            except Exception as exc:
                blocked = isinstance(exc, NoticeJobPermissionDenied)
                state = 'blocked' if blocked else 'pending' if isinstance(exc, NoticePersonalUnavailable) else 'verification_required'
                cls.service.set_notice_followup(job_id, 'message_delivery', state, '个人消息：' + str(exc),
                                               _notice_personal_retry_after=time.time() + 60)
                if task['id']:
                    cls.state_store.mark_outbox_event(task['id'], 'failed' if blocked else 'deferred', error=str(exc), count_attempt=False)
            finally:
                if topic_token is not None:
                    TOPIC_EXECUTION.reset(topic_token)
        return bool(tasks)

    @staticmethod
    def _event_robot_message_uuid(operation_id: str) -> str:
        return str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"clipflow:event-notice:{str(operation_id or '').strip()}",
            )
        )

    @staticmethod
    def _event_robot_retry_payload(payload: NoticePayload) -> dict[str, Any]:
        return {
            "text": str(payload.text or ""),
            "level": str(payload.level or ""),
            "buildings": list(payload.buildings or []),
            "specialty": str(payload.specialty or ""),
            "event_source": str(payload.event_source or ""),
            "occurrence_date": str(payload.occurrence_date or ""),
            "transfer_to_overhaul": payload.transfer_to_overhaul,
            "robot_group_choice": str(payload.robot_group_choice or "auto"),
        }

    @staticmethod
    def _event_robot_notice_payload(
        retry_data: dict,
        fallback: NoticePayload | None = None,
    ) -> NoticePayload:
        retry_data = retry_data if isinstance(retry_data, dict) else {}
        if not retry_data and fallback is not None:
            return fallback
        return NoticePayload(
            text=str(retry_data.get("text") or ""),
            level=str(retry_data.get("level") or "") or None,
            buildings=list(retry_data.get("buildings") or []) or None,
            specialty=str(retry_data.get("specialty") or "") or None,
            event_source=str(retry_data.get("event_source") or "") or None,
            occurrence_date=str(retry_data.get("occurrence_date") or "") or None,
            transfer_to_overhaul=retry_data.get("transfer_to_overhaul"),
            robot_group_choice=str(
                retry_data.get("robot_group_choice") or "auto"
            ),
        )

    @staticmethod
    def _event_robot_retry_patch(previous: dict, error: str) -> dict[str, Any]:
        try:
            retry_count = int((previous or {}).get("robot_retry_count") or 0) + 1
        except (TypeError, ValueError):
            retry_count = 1
        delay_seconds = min(600, 30 * (2 ** min(retry_count - 1, 5)))
        return {
            "robot_retry_count": retry_count,
            "robot_next_retry_at": time.time() + delay_seconds,
            "last_robot_error": str(error or "群消息未确认发送成功。"),
        }

    @staticmethod
    def _event_attachment_tokens(value: Any) -> set[str]:
        items = value if isinstance(value, list) else [value]
        return {
            str(item.get("file_token") or "").strip()
            for item in items
            if isinstance(item, dict) and str(item.get("file_token") or "").strip()
        }

    @classmethod
    def _event_remote_fields_match_payload(
        cls,
        payload: NoticePayload,
        query_result: dict,
        *,
        action: str,
        expected_fields: dict | None = None,
    ) -> tuple[bool, str]:
        remote_fields = (
            query_result.get("fields")
            if isinstance(query_result, dict)
            and isinstance(query_result.get("fields"), dict)
            else {}
        )
        if not remote_fields:
            return False, "目标记录回读未返回字段。"
        expected_fields = dict(
            expected_fields
            or getattr(payload, "_clipflow_written_fields", {})
            or {}
        )
        if not expected_fields:
            handler = get_notice_handler("事件通告")
            expected_fields = (
                handler.build_create_fields(payload)
                if str(action or "").strip().lower() == "start"
                else handler.build_update_fields(payload)
            )
        compared = 0
        for field_name, desired_value in (expected_fields or {}).items():
            if desired_value in (None, "", [], {}):
                continue
            if field_name not in remote_fields:
                return False, f"目标记录回读缺少字段「{field_name}」。"
            desired_tokens = cls._event_attachment_tokens(desired_value)
            if desired_tokens:
                remote_tokens = cls._event_attachment_tokens(
                    remote_fields.get(field_name)
                )
                if not desired_tokens.issubset(remote_tokens):
                    return False, f"目标记录回读的「{field_name}」附件未写入完整。"
                compared += 1
                continue
            normalized_desired = cls._remote_compare_value(desired_value)
            normalized_remote = cls._remote_compare_value(
                remote_fields.get(field_name)
            )
            append_match = cls._remote_append_field_matches(
                field_name,
                normalized_desired,
                normalized_remote,
            )
            matches = (
                append_match
                if append_match is not None
                else cls._remote_values_equal(
                    normalized_desired,
                    normalized_remote,
                )
            )
            if not matches:
                return False, f"目标记录回读字段「{field_name}」与本次提交不一致。"
            compared += 1
        if compared == 0:
            return False, "本次事件通告没有可核验的目标字段。"
        return True, ""

    @classmethod
    def _verify_event_remote_write(
        cls,
        record_id: str,
        payload: NoticePayload,
        *,
        action: str,
        expected_fields: dict | None = None,
    ) -> tuple[bool, dict, str]:
        last_error = ""
        for attempt, delay in enumerate((0.0, 0.25, 0.75)):
            if delay:
                time.sleep(delay)
            ok_query, query_result = query_record_by_id(record_id, "事件通告")
            if not ok_query or not isinstance(query_result, dict):
                return (
                    False,
                    {},
                    str(query_result or "目标记录回读失败。"),
                )
            matched, mismatch = cls._event_remote_fields_match_payload(
                payload,
                query_result,
                action=action,
                expected_fields=expected_fields,
            )
            if matched:
                return True, query_result, ""
            last_error = mismatch
            if attempt == 2:
                break
        return False, {}, last_error or "目标记录回读校验失败。"

    @classmethod
    def _send_deferred_event_robot(
        cls,
        operation_id: str,
        payload: NoticePayload,
        *,
        target_record_id: str,
        result_message: str,
    ) -> dict:
        from .qt_event_delivery import OPERATIONS
        delivery = cls.state_store.get_document(OPERATIONS, operation_id) or {}
        if delivery.get("delivery_state") in {"sent", "skipped"}:
            result = {"robot_sent": delivery["delivery_state"] == "sent",
                      "robot_skipped": delivery["delivery_state"] == "skipped",
                      "last_robot_error": "", "remote_written": True}
            cls._mark_notice_remote_operation(operation_id, status=None,
                result={**result, "robot_delivery_state": delivery["delivery_state"]})
            return result
        lock = cls._event_robot_lock_for_operation(
            operation_id,
            target_record_id=target_record_id,
        )
        with lock:
            operation = cls._get_notice_remote_operation(operation_id) or {}
            previous = dict(operation.get("result") or {})
            delivery_state = str(previous.get("robot_delivery_state") or "").strip()
            if not delivery_state:
                # Operations written before durable robot delivery was introduced
                # may already have sent their message. Never guess and duplicate it.
                return {
                    "robot_sent": bool(previous.get("robot_sent")),
                    "robot_skipped": bool(previous.get("robot_skipped")),
                    "last_robot_error": "",
                    "robot_delivery_uncertain": True,
                    "remote_written": True,
                }
            if bool(previous.get("robot_sent") or previous.get("robot_skipped")):
                return {
                    "robot_sent": bool(previous.get("robot_sent")),
                    "robot_skipped": bool(previous.get("robot_skipped")),
                    "last_robot_error": "",
                    "remote_written": True,
                }
            message_uuid = str(previous.get("robot_message_uuid") or "").strip()
            if not message_uuid:
                message_uuid = cls._event_robot_message_uuid(operation_id)
            retry_payload = dict(previous.get("robot_payload") or {})
            if not retry_payload:
                retry_payload = cls._event_robot_retry_payload(payload)
            message_payload = cls._event_robot_notice_payload(
                retry_payload,
                fallback=payload,
            )
            cls._mark_notice_remote_operation(
                operation_id,
                status="remote_written",
                target_record_id=target_record_id,
                result={
                    "record_id": target_record_id,
                    "message": str(result_message or target_record_id),
                    "remote_verified": True,
                    "robot_message_uuid": message_uuid,
                    "robot_payload": retry_payload,
                    "written_fields": dict(
                        previous.get("written_fields")
                        or getattr(payload, "_clipflow_written_fields", {})
                        or {}
                    ),
                    "robot_delivery_state": "pending",
                },
            )
            with cls._notice_robot_impersonation(operation):
                robot_result = send_robot_message_by_payload(
                    "事件通告",
                    message_payload,
                    message_uuid=message_uuid,
                )
            robot_result = {
                **robot_result,
                "remote_written": True,
            }
            robot_error = str(robot_result.get("last_robot_error") or "").strip()
            delivered = bool(
                robot_result.get("robot_sent") or robot_result.get("robot_skipped")
            )
            if not delivered and not robot_error:
                robot_error = "群消息未确认发送成功。"
                robot_result["last_robot_error"] = robot_error
            if robot_error:
                robot_result["message_warning"] = (
                    f"多维已上传，群消息发送失败，将自动补发：{robot_error}"
                )
            latest = cls._get_notice_remote_operation(operation_id) or {}
            latest_result = dict(latest.get("result") or {})
            if bool(latest_result.get("robot_sent") or latest_result.get("robot_skipped")):
                return {
                    "robot_sent": bool(latest_result.get("robot_sent")),
                    "robot_skipped": bool(latest_result.get("robot_skipped")),
                    "last_robot_error": "",
                    "remote_written": True,
                }
            cls._mark_notice_remote_operation(
                operation_id,
                status="remote_written",
                target_record_id=target_record_id,
                result={
                    "robot_sent": bool(robot_result.get("robot_sent")),
                    "robot_skipped": bool(robot_result.get("robot_skipped")),
                    "robot_message_uuid": message_uuid,
                    "robot_payload": retry_payload,
                    "last_robot_error": robot_error,
                    **(
                        {
                            "robot_retry_count": 0,
                            "robot_next_retry_at": 0,
                        }
                        if delivered
                        else cls._event_robot_retry_patch(previous, robot_error)
                    ),
                    "robot_delivery_state": (
                        "sent"
                        if bool(robot_result.get("robot_sent"))
                        else "skipped"
                        if bool(robot_result.get("robot_skipped"))
                        else "pending"
                    ),
                },
                error=robot_error,
            )
            return robot_result

    @classmethod
    def _verify_and_send_event_remote_write(
        cls,
        operation_id: str,
        payload: NoticePayload,
        *,
        target_record_id: str,
        action: str,
        result_message: str,
        send_message: bool = True,
    ) -> tuple[bool, dict, str, dict]:
        operation_result = dict(
            ((cls._get_notice_remote_operation(operation_id) or {}).get("result") or {})
        )
        expected_fields = dict(
            operation_result.get("written_fields")
            or getattr(payload, "_clipflow_written_fields", {})
            or {}
        )
        if action in {"start", "end"} and expected_fields and not getattr(payload, "_qt_verify_restoration", False):
            verified = True
            query_result = {
                "record_id": target_record_id,
                "fields": copy.deepcopy(expected_fields),
            }
            verify_error = ""
        else:
            verified, query_result, verify_error = cls._verify_event_remote_write(
                target_record_id,
                payload,
                action=action,
                expected_fields=expected_fields,
            )
            if verified and getattr(payload, "_qt_verify_restoration", False) and (
                query_result.get("record_id") != target_record_id or
                (query_result.get("fields") or {}).get(EVENT_NOTICE_FIELDS["end_time"])
            ):
                verified, verify_error = False, "恢复的记录 ID 或结束状态与预期不一致，请核对。"
        if not verified:
            cls._mark_notice_remote_operation(
                operation_id,
                status="remote_written",
                target_record_id=target_record_id,
                result={
                    "record_id": target_record_id,
                    "message": str(result_message or target_record_id),
                    "remote_verified": False,
                    "verification_error": verify_error,
                    "written_fields": expected_fields,
                    "robot_payload": dict(operation_result.get("robot_payload") or {})
                    or cls._event_robot_retry_payload(payload),
                    "robot_message_uuid": cls._event_robot_message_uuid(operation_id),
                },
                error=verify_error,
            )
            return False, {}, verify_error, {}
        if action == "start":
            try:
                cls._save_event_local_fields(
                    target_record_id,
                    dict(query_result.get("fields") or {}),
                    operation_id,
                )
            except Exception as exc:
                log_warning(f"事件通告本地历史快照保存失败，将在首次更新前从本地资料恢复: {exc}")
        if send_message:
            robot_result = cls._send_deferred_event_robot(
                operation_id,
                payload,
                target_record_id=target_record_id,
                result_message=result_message,
            )
        else:
            previous = dict(
                ((cls._get_notice_remote_operation(operation_id) or {}).get("result") or {})
            )
            cls._mark_notice_remote_operation(
                operation_id,
                status="remote_written",
                target_record_id=target_record_id,
                result={
                    "record_id": target_record_id,
                    "message": str(result_message or target_record_id),
                    "remote_verified": True,
                    "robot_message_uuid": str(
                        previous.get("robot_message_uuid")
                        or cls._event_robot_message_uuid(operation_id)
                    ),
                    "robot_payload": dict(previous.get("robot_payload") or {})
                    or cls._event_robot_retry_payload(payload),
                    "written_fields": dict(
                        previous.get("written_fields")
                        or getattr(payload, "_clipflow_written_fields", {})
                        or {}
                    ),
                },
                error="",
            )
            robot_result = {
                "remote_written": True,
                "remote_verified": True,
            }
        return True, query_result, "", robot_result

    @classmethod
    def _finish_superseded_event_robot(
        cls,
        operation: dict,
        reason: str,
    ) -> None:
        operation_id = str(operation.get("operation_id") or "").strip()
        if not operation_id:
            return
        cls._mark_notice_remote_operation(
            operation_id,
            status="completed",
            target_record_id=str(operation.get("target_record_id") or ""),
            result={
                "robot_sent": False,
                "robot_skipped": True,
                "robot_delivery_state": "superseded",
                "robot_superseded_reason": str(reason or "后续状态已覆盖。"),
                "robot_next_retry_at": 0,
            },
            error="",
        )

    @classmethod
    def _event_robot_retry_guard(cls, operation: dict, *, check_remote: bool = True) -> tuple[str, str]:
        """Return ``(superseded_reason, retry_error)`` before a delayed send."""

        operation_id = str(operation.get("operation_id") or "").strip()
        operation_type = str(operation.get("operation_type") or "").strip()
        notice_type = str((operation.get("request") or {}).get("notice_type") or "事件通告")
        target_record_id = str(
            operation.get("target_record_id")
            or (operation.get("result") or {}).get("record_id")
            or ""
        ).strip()
        if not target_record_id:
            return "目标记录标识不存在。", ""
        seen_current = False
        for newer in cls.state_store.list_notice_remote_operations_for_target(
            target_record_id,
            limit=1000,
        ):
            if str(newer.get("operation_id") or "").strip() == operation_id:
                seen_current = True
                continue
            if not seen_current:
                continue
            newer_request = dict(newer.get("request") or {})
            if str(newer_request.get("notice_type") or "").strip() != notice_type:
                continue
            newer_type = str(newer.get("operation_type") or "").strip()
            if newer_type not in {"update", "end", "delete"}:
                continue
            newer_status = str(newer.get("status") or "").strip()
            newer_result = dict(newer.get("result") or {})
            if newer_status == "completed" or bool(
                newer_result.get("remote_verified")
                and newer_result.get("local_projection_completed")
            ):
                return f"已被后续{newer_type}操作覆盖。", ""
            if newer_status in {"executing", "remote_written"}:
                return "", "后续事件操作仍在核验，已暂缓旧消息补发。"

        if not check_remote:
            return "", ""
        ok_query, query_result = query_record_by_id(target_record_id, "事件通告")
        if not ok_query:
            if cls._remote_record_not_found(query_result):
                return "目标记录已不存在。", ""
            return "", f"目标状态核验失败：{query_result}"
        fields = (
            query_result.get("fields")
            if isinstance(query_result, dict)
            and isinstance(query_result.get("fields"), dict)
            else {}
        )
        lifecycle = cls.service._target_record_lifecycle(
            work_type=WORK_TYPE_EVENT,
            notice_type="事件通告",
            target_record={
                "record_id": target_record_id,
                "display_fields": fields,
            },
        )
        if bool(lifecycle.get("finished")) and operation_type != "end":
            return "目标事件已经结束。", ""
        return "", ""

    @classmethod
    def retry_pending_event_robot_messages(cls, *, limit: int = 20) -> dict:
        from .qt_event_delivery import OPERATIONS
        retried = sent = failed = superseded = 0
        for operation in cls.state_store.list_pending_event_robot_operations(
            limit=max(1, int(limit or 20)),
        ):
            if cls.state_store.get_document(OPERATIONS, operation["operation_id"]):
                continue
            result = dict(operation.get("result") or {})
            retry_data = dict(result.get("robot_payload") or {})
            target_record_id = str(
                operation.get("target_record_id") or result.get("record_id") or ""
            ).strip()
            if not retry_data or not target_record_id:
                cls._finish_superseded_event_robot(
                    operation,
                    "补发任务缺少消息内容或目标记录标识。",
                )
                superseded += 1
                continue
            if retried >= max(1, int(limit or 20)):
                break
            try:
                superseded_reason, retry_error = cls._event_robot_retry_guard(
                    operation
                )
            except Exception as exc:
                superseded_reason, retry_error = "", f"目标状态核验异常：{exc}"
            if superseded_reason:
                cls._finish_superseded_event_robot(operation, superseded_reason)
                superseded += 1
                continue
            if retry_error:
                cls._mark_notice_remote_operation(
                    str(operation.get("operation_id") or ""),
                    status="remote_written",
                    target_record_id=target_record_id,
                    result={
                        **cls._event_robot_retry_patch(result, retry_error),
                        "robot_delivery_state": "pending",
                    },
                    error=retry_error,
                )
                failed += 1
                continue
            payload = cls._event_robot_notice_payload(retry_data)
            retried += 1
            robot_result = cls._send_deferred_event_robot(
                str(operation.get("operation_id") or ""),
                payload,
                target_record_id=target_record_id,
                result_message=str(result.get("message") or target_record_id),
            )
            if bool(robot_result.get("robot_sent") or robot_result.get("robot_skipped")):
                sent += 1
                cls._mark_notice_remote_operation(
                    str(operation.get("operation_id") or ""),
                    status="completed",
                    target_record_id=target_record_id,
                    result={**robot_result, "local_projection_completed": True},
                    error="",
                )
            else:
                failed += 1
        return {
            "retried": retried,
            "sent": sent,
            "failed": failed,
            "superseded": superseded,
        }

    @classmethod
    def _record_event_notice_operation_result(
        cls,
        data: dict,
        *,
        action_type: str,
        success: bool,
        record_id: str = "",
        message: str = "",
        robot_result: dict | None = None,
    ) -> None:
        if str((data or {}).get("notice_type") or "").strip() != "事件通告":
            return
        from .qt_event_delivery import ARCHIVING
        robot_result = robot_result if isinstance(robot_result, dict) else {}
        if success and not ARCHIVING.get() and action_type in {"upload", "start", "update", "end"} and robot_result.get("remote_verified", True):
            from .event_priority import record_result
            record_result(cls.state_store, data, action_type, record_id)
            cls.action_queue_event.set()
        try:
            cls.state_store.append_event_async(
                "event_notice_operation_result",
                {
                    "action_type": str(action_type or ""),
                    "success": bool(success),
                    "record_id": str(record_id or ""),
                    "active_item_id": str((data or {}).get("active_item_id") or ""),
                    "target_record_id": str(
                        record_id
                        or (data or {}).get("target_record_id")
                        or (data or {}).get("record_id")
                        or ""
                    ),
                    "event_identity_key": (
                        cls._event_notice_identity_key(data)
                        or str((data or {}).get("event_identity_key") or "")
                    ),
                    "remote_written": bool(
                        robot_result.get("remote_written")
                        if "remote_written" in robot_result
                        else success
                    ),
                    "remote_verified": bool(
                        robot_result.get("remote_verified", success)
                    ),
                    "robot_sent": bool(robot_result.get("robot_sent")),
                    "robot_skipped": bool(robot_result.get("robot_skipped")),
                    "last_robot_error": str(robot_result.get("last_robot_error") or ""),
                    "message": str(message or ""),
                    "created_at": time.time(),
                },
            )
        except Exception as exc:
            log_warning(f"事件通告操作结果记录失败: {exc}")

    @classmethod
    def _existing_event_target_for_local_notice(cls, data: dict, notice_type: str) -> str:
        if str(notice_type or "").strip() != "事件通告":
            return ""
        identity_key = (
            cls._event_notice_identity_key(data)
            or str((data or {}).get("event_identity_key") or "").strip()
        )
        try:
            active_items = cls.state_store.list_qt_active_items(include_deleted=False)
        except Exception:
            active_items = []
        matched_targets: list[str] = []
        partial_targets: list[str] = []
        for row in active_items:
            if not isinstance(row, dict):
                continue
            payload = row.get("payload") if isinstance(row.get("payload"), dict) else {}
            if str(payload.get("notice_type") or row.get("notice_type") or "").strip() != "事件通告":
                continue
            payload_identity_key = (
                cls._event_notice_identity_key(payload)
                or str(payload.get("event_identity_key") or "").strip()
            )
            target_record_id = (
                canonical_target_record_id(payload)
                or str(row.get("record_id") or "").strip()
            )
            if not target_record_id or is_local_record_id(target_record_id):
                continue
            if identity_key and payload_identity_key == identity_key:
                if target_record_id not in matched_targets:
                    matched_targets.append(target_record_id)
            if cls._event_partial_identity_matches(data, payload):
                if target_record_id not in partial_targets:
                    partial_targets.append(target_record_id)
        if len(matched_targets) == 1:
            return matched_targets[0]
        if len(matched_targets) > 1:
            log_warning(
                "事件通告目标记录匹配到多条，已阻止自动复用: "
                f"event_identity_key={identity_key} targets={matched_targets[:5]}"
            )
            return ""
        identity_target = cls._event_target_from_identity_map(data)
        if identity_target:
            return identity_target
        partial_targets = list(dict.fromkeys([*partial_targets, *cls._event_partial_identity_targets(data)]))
        if len(partial_targets) == 1:
            return partial_targets[0]
        if len(partial_targets) > 1:
            log_warning(
                "事件通告稀疏活动记录匹配到多条，已阻止自动复用: "
                f"fields={cls._resolved_event_match_fields(data)} "
                f"targets={partial_targets[:5]}"
            )
            return ""
        return ""

    @classmethod
    def _event_target_from_identity_map(cls, data: dict) -> str:
        """Resolve a previously bound event target from the SQLite identity map.

        Event notices cannot be matched by title alone.  This resolver only
        trusts the strict event identity key: alarm/title + occurrence time +
        building + source + level.  It returns a target only when exactly one
        non-local target is found.
        """

        if str((data or {}).get("notice_type") or "").strip() != "事件通告":
            return ""
        identity_key = (
            cls._event_notice_identity_key(data)
            or str((data or {}).get("event_identity_key") or "").strip()
        )
        if not identity_key:
            return ""
        try:
            identities = cls.state_store.list_notice_identities(
                include_deleted=False,
                limit=5000,
            )
        except Exception as exc:
            log_warning(f"事件通告身份映射读取失败: {exc}")
            return ""
        matched_targets: list[str] = []
        for identity in identities:
            if not isinstance(identity, dict):
                continue
            if str(identity.get("notice_type") or "").strip() != "事件通告":
                continue
            payload = identity.get("payload") if isinstance(identity.get("payload"), dict) else {}
            merged = {
                **payload,
                "notice_type": "事件通告",
                "target_record_id": str(identity.get("target_record_id") or payload.get("target_record_id") or ""),
                "record_id": str(identity.get("target_record_id") or payload.get("record_id") or ""),
            }
            current_key = (
                cls._event_notice_identity_key(merged)
                or str(payload.get("event_identity_key") or identity.get("event_identity_key") or "").strip()
            )
            if current_key != identity_key:
                continue
            target_record_id = str(identity.get("target_record_id") or "").strip()
            if target_record_id and not is_local_record_id(target_record_id):
                if target_record_id not in matched_targets:
                    matched_targets.append(target_record_id)
        if len(matched_targets) == 1:
            return matched_targets[0]
        if len(matched_targets) > 1:
            log_warning(
                "事件通告身份映射匹配到多条目标记录，已阻止自动复用: "
                f"event_identity_key={identity_key} targets={matched_targets[:5]}"
            )
        return ""

    @classmethod
    def _event_partial_identity_targets(cls, data: dict) -> list[str]:
        if str((data or {}).get("notice_type") or "").strip() != "事件通告":
            return []
        incoming_fields = cls._resolved_event_match_fields(data)
        if not all(incoming_fields.get(key) for key in ("title", "time", "source")):
            return []
        try:
            identities = cls.state_store.list_notice_identities(
                include_deleted=False,
                limit=5000,
            )
        except Exception as exc:
            log_warning(f"事件通告身份映射读取失败: {exc}")
            return []
        matched_targets: list[str] = []
        for identity in identities:
            if not isinstance(identity, dict):
                continue
            if str(identity.get("notice_type") or "").strip() != "事件通告":
                continue
            payload = identity.get("payload") if isinstance(identity.get("payload"), dict) else {}
            candidate = {
                **payload,
                "notice_type": "事件通告",
                "target_record_id": str(
                    identity.get("target_record_id")
                    or payload.get("target_record_id")
                    or ""
                ),
                "record_id": str(
                    identity.get("target_record_id")
                    or payload.get("record_id")
                    or ""
                ),
            }
            if not cls._event_partial_identity_matches(data, candidate):
                continue
            target_record_id = str(identity.get("target_record_id") or "").strip()
            if (
                target_record_id
                and not is_local_record_id(target_record_id)
                and target_record_id not in matched_targets
            ):
                matched_targets.append(target_record_id)
        return matched_targets

    @classmethod
    def _event_target_from_partial_identity_map(cls, data: dict) -> str:
        """Resolve a sparse clipboard update only when one target is unambiguous."""
        matched_targets = cls._event_partial_identity_targets(data)
        if len(matched_targets) == 1:
            return matched_targets[0]
        if len(matched_targets) > 1:
            log_warning(
                "事件通告稀疏身份匹配到多条目标记录，已阻止自动复用: "
                f"targets={matched_targets[:5]}"
            )
        return ""

    @classmethod
    def _event_identity_payload_patch(cls, data: dict) -> dict:
        if str((data or {}).get("notice_type") or "").strip() != "事件通告":
            return {}
        existing_key = str((data or {}).get("event_identity_key") or "").strip()
        try:
            computed_key = cls._event_notice_identity_key(data)
        except Exception:
            computed_key = ""
        existing_fields = (data or {}).get("event_match_fields")
        existing_fields = existing_fields if isinstance(existing_fields, dict) else {}
        try:
            computed_fields = cls._event_match_fields(data)
        except Exception:
            computed_fields = {}
        explicit_building = any((data or {}).get(key) for key in ("building_codes", "buildings", "building", "机楼", "楼栋"))
        building_changed = bool(explicit_building and computed_fields.get("building") and existing_fields.get("building") != computed_fields["building"])
        identity_key = computed_key if building_changed else existing_key or computed_key
        if not identity_key:
            return {}
        patch: dict[str, Any] = {"event_identity_key": identity_key}
        try:
            patch["event_match_fields"] = {
                key: str(
                    computed_fields.get(key) or existing_fields.get(key) or ""
                    if key == "building" and explicit_building
                    else existing_fields.get(key) or computed_fields.get(key) or ""
                ).strip()
                for key in ("title", "time", "building", "source", "level")
            }
        except Exception:
            pass
        return patch

    @classmethod
    def _apply_event_group_robot_policy(
        cls,
        data: dict,
        *,
        action_type: str,
        remote_fields: dict | None = None,
    ) -> bool:
        if str((data or {}).get("notice_type") or "").strip() != "事件通告":
            return False
        suppressed = bool((data or {}).get("event_group_robot_suppressed"))
        identity_payload: dict[str, Any] = {}
        try:
            identity = cls.state_store.resolve_notice_identity(
                work_type="event",
                active_item_id=str((data or {}).get("active_item_id") or "").strip(),
                source_record_id=str((data or {}).get("source_record_id") or "").strip(),
                target_record_id=str((data or {}).get("target_record_id") or "").strip(),
            )
            if isinstance(identity, dict) and isinstance(identity.get("payload"), dict):
                identity_payload = identity["payload"]
        except Exception:
            identity_payload = {}
        suppressed = suppressed or bool(
            identity_payload.get("event_group_robot_suppressed")
        )
        suppressed = suppressed or (
            str((data or {}).get("specialty") or "").strip() == SPECIALTY_FIRE
        )
        suppressed = suppressed or (
            str(identity_payload.get("specialty") or "").strip() == SPECIALTY_FIRE
        )
        suppressed = suppressed or (
            str((remote_fields or {}).get(EVENT_NOTICE_FIELDS["specialty"]) or "").strip()
            == SPECIALTY_FIRE
        )
        if suppressed:
            data["event_group_robot_suppressed"] = True
            data["robot_group_choice"] = "skip"
        return suppressed

    @classmethod
    def _remote_event_time_key_from_fields(cls, fields: dict | None) -> str:
        if not isinstance(fields, dict):
            return ""
        value = fields.get(EVENT_NOTICE_FIELDS["occurrence_time"])
        if value in (None, ""):
            return ""
        try:
            if isinstance(value, (int, float)):
                timestamp = float(value)
                if timestamp > 10_000_000_000:
                    timestamp = timestamp / 1000.0
                return dt.datetime.fromtimestamp(timestamp).strftime("%Y%m%d%H%M")
            raw = str(value).strip()
            if raw.isdigit():
                timestamp = float(raw)
                if timestamp > 10_000_000_000:
                    timestamp = timestamp / 1000.0
                return dt.datetime.fromtimestamp(timestamp).strftime("%Y%m%d%H%M")
            try:
                parsed = dt.datetime.fromisoformat(raw.replace("Z", "+00:00"))
                return parsed.astimezone().strftime("%Y%m%d%H%M")
            except Exception:
                return re.sub(r"\D+", "", raw)
        except Exception:
            return ""

    @classmethod
    def _event_followup_target_error(
        cls, data: dict, record_id: str, fields: dict, *, allow_finished: bool = False
    ) -> str:
        from .event_priority import NAMESPACE
        from .qt_event_delivery import ARCHIVING

        lifecycle = cls.service._target_record_lifecycle(
            work_type=WORK_TYPE_EVENT,
            notice_type="事件通告",
            target_record={"record_id": record_id, "display_fields": fields},
        )
        local_lifecycle = cls.state_store.get_document(NAMESPACE, record_id) or {}
        if not allow_finished and (
            lifecycle["finished"]
            or fields.get(EVENT_NOTICE_FIELDS["end_time"])
            or (local_lifecycle.get("state") == "ended" and local_lifecycle.get("web_event_id"))
            or (local_lifecycle.get("state") == "ended" and local_lifecycle.get("qt_event_id") and not ARCHIVING.get())
        ):
            return "目标事件已结束，不能再上传更新或结束。请刷新并核对事件记录。"
        incoming_time = cls._event_notice_time_key(data)
        remote_time = cls._remote_event_time_key_from_fields(fields)
        if incoming_time and remote_time and incoming_time != remote_time:
            return "通告发生时间与目标事件不一致，请核对发生时间和所选记录。"
        incoming_building = cls._event_notice_building_key(data)
        remote_building = cls._event_notice_building_key(
            {"building": fields.get(EVENT_NOTICE_FIELDS["building"])}
        )
        if incoming_building and remote_building and incoming_building != remote_building:
            return "通告楼栋与目标事件不一致，请重新选择对应事件。"
        return ""

    @classmethod
    def _validate_event_delete_target(
        cls, payload: dict, remote_fields: dict | None
    ) -> tuple[bool, str]:
        if str((payload or {}).get("notice_type") or "").strip() != "事件通告":
            return True, ""
        if not isinstance(remote_fields, dict) or not remote_fields:
            return (
                False,
                "已阻止删除：无法读取目标多维记录，不能确认该记录就是当前事件。请刷新或重新绑定后重试。",
            )
        remote_payload = {
            "title": remote_fields.get(EVENT_NOTICE_FIELDS["alarm_desc"]),
            "building": remote_fields.get(EVENT_NOTICE_FIELDS["building"]),
            "source": remote_fields.get(EVENT_NOTICE_FIELDS["source"]),
            "level": remote_fields.get(EVENT_NOTICE_FIELDS["level"]),
        }
        local_fields = cls._event_match_fields(payload)
        remote_fields_for_match = cls._event_match_fields(remote_payload)
        remote_fields_for_match["time"] = cls._remote_event_time_key_from_fields(remote_fields)
        labels = {
            "title": "告警描述",
            "time": "事件发生时间",
            "building": "机楼",
            "source": "事件发现来源",
            "level": "事件等级",
        }
        for key, label in labels.items():
            if not local_fields.get(key):
                return False, f"已阻止删除：当前事件缺少{label}，不能安全删除目标多维记录。"
            if not remote_fields_for_match.get(key):
                return False, f"已阻止删除：目标多维记录缺少{label}，不能确认删除对象。"
            if local_fields.get(key) != remote_fields_for_match.get(key):
                return False, f"已阻止删除：当前事件与目标多维记录的{label}不一致，请先核对绑定记录。"
        return True, ""

    @classmethod
    def _validate_notice_delete_target(
        cls, payload: dict, remote_fields: dict | None
    ) -> tuple[bool, str]:
        target_record_id = canonical_target_record_id(payload)
        if not target_record_id or is_local_record_id(target_record_id):
            return False, "当前通告没有可删除的目标多维记录。"
        field_config = get_field_config(str(payload.get("notice_type") or ""))
        fields = remote_fields or {}
        building_codes = MaintenancePortalService._building_codes_from_value(
            fields.get(field_config.get("building") or "楼栋")
        )
        if payload.get("_web_event_delete"):
            from .module_access import professional_record_visible
            bound = payload["_web_event_delete"]
            if (target_record_id != bound["target"] or set(building_codes) - set(bound["scopes"])
                    or not professional_record_visible(bound.get("professions"), {"fields": fields})):
                return False, "事件目标、楼栋或专业已变化，请核对绑定记录后再删除。"
        if building_codes and not MaintenancePortalService._scope_matches_buildings(
            payload.get("scope"), building_codes
        ):
            return False, "目标通告不属于当前楼栋，未执行删除。"
        return True, ""

    @classmethod
    def _existing_target_for_local_upload(cls, data: dict, notice_type: str) -> str:
        data = normalize_notice_identity_payload(dict(data or {}), action="upload")

        def event_target_finished(target_id: str, query_result: dict) -> bool:
            if str(notice_type or "").strip() != "事件通告":
                return False
            fields = (
                query_result.get("fields")
                if isinstance(query_result, dict)
                and isinstance(query_result.get("fields"), dict)
                else {}
            )
            lifecycle = cls.service._target_record_lifecycle(
                work_type=WORK_TYPE_EVENT,
                notice_type="事件通告",
                target_record={
                    "record_id": target_id,
                    "display_fields": fields,
                },
            )
            return bool(lifecycle.get("finished"))

        event_target = cls._existing_event_target_for_local_notice(data, notice_type)
        if event_target:
            guard = external_real_write_guard()
            if guard.get("mock_external"):
                return event_target
            try:
                ok_query, query_result = query_record_by_id(
                    event_target,
                    notice_type,
                )
            except Exception as exc:
                log_warning(
                    "已有事件目标记录暂时无法回读，已沿用本地绑定避免重复创建: "
                    f"record_id={event_target}, error={exc}"
                )
                return event_target
            if ok_query and isinstance(query_result, dict):
                if event_target_finished(event_target, query_result):
                    return ""
                fields = (
                    query_result.get("fields", {})
                    if isinstance(query_result.get("fields"), dict)
                    else {}
                )
                allowed, _message = cls._validate_event_delete_target(data, fields)
                if allowed:
                    return event_target
            if not ok_query and not cls._remote_record_not_found(query_result):
                log_warning(
                    "已有事件目标记录暂时无法回读，已沿用本地绑定避免重复创建: "
                    f"record_id={event_target}, error={query_result}"
                )
                return event_target
            return ""
        work_type = str(data.get("work_type") or data.get("lan_work_type") or "").strip()
        if not work_type:
            work_type = cls._notice_work_type_from_notice_type(notice_type)
        try:
            identity = cls.state_store.resolve_notice_identity(
                work_type=work_type,
                active_item_id=str(data.get("active_item_id") or "").strip(),
                source_record_id=str(data.get("source_record_id") or "").strip(),
                target_record_id="",
            )
        except Exception:
            identity = None
        target_record_id = (
            str((identity or {}).get("target_record_id") or "").strip()
            if isinstance(identity, dict)
            else ""
        )
        if not target_record_id:
            return ""
        guard = external_real_write_guard()
        if guard.get("mock_external"):
            return target_record_id
        try:
            ok_query, query_result = query_record_by_id(
                target_record_id,
                notice_type,
            )
        except Exception as exc:
            log_warning(
                "事件目标记录暂时无法回读，已沿用本地绑定避免重复创建: "
                f"record_id={target_record_id}, error={exc}"
            )
            return target_record_id
        if ok_query:
            if event_target_finished(target_record_id, query_result):
                return ""
            return target_record_id
        if cls._remote_record_not_found(query_result):
            return ""
        if str(notice_type or "").strip() == "事件通告":
            log_warning(
                "事件目标记录暂时无法回读，已沿用本地绑定避免重复创建: "
                f"record_id={target_record_id}, error={query_result}"
            )
        return target_record_id

    @classmethod
    def _remember_local_upload_target(
        cls,
        data: dict,
        *,
        notice_type: str,
        target_record_id: str,
        action: str = "",
        confirm_remote_state: bool = False,
        skip_remote_read: bool = False,
    ) -> str:
        target_record_id = str(target_record_id or "").strip()
        if not target_record_id:
            return ""
        normalized_action = (
            str(action or "").strip().lower()
            or str((data or {}).get("action") or "").strip().lower()
            or "update"
        )
        queued_payload: dict[str, Any] = {}
        if str(notice_type or "").strip() == "事件通告" or data.get("_event_deferred_upload"):
            uploaded_text = str((data or {}).get("text") or "").strip()
            active_item_id = str((data or {}).get("active_item_id") or "").strip()
            for row in cls.state_store.list_qt_active_items(include_deleted=False):
                current = (
                    dict(row.get("payload"))
                    if isinstance(row.get("payload"), dict)
                    else {}
                )
                if str(
                    current.get("notice_type") or row.get("notice_type") or ""
                ).strip() != notice_type:
                    continue
                if active_item_id and str(
                    current.get("active_item_id") or row.get("active_item_id") or ""
                ).strip() != active_item_id:
                    continue
                if (
                    not active_item_id
                    and canonical_target_record_id(current) != target_record_id
                ):
                    continue
                current_text = str(current.get("text") or "").strip()
                if (
                    bool(current.get("_has_unuploaded_changes") or current.get("_event_wait_job_id"))
                    and current_text
                    and re.sub(r"\s+", "", current_text)
                    != re.sub(r"\s+", "", uploaded_text)
                ):
                    queued_payload = current
                break
        payload_source = dict(data or {})
        if queued_payload:
            payload_source.update(queued_payload)
        payload = normalize_notice_identity_payload(
            {
                **payload_source,
                "record_id": target_record_id,
                "target_record_id": target_record_id,
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": bool(queued_payload),
                "_upload_in_progress": False,
                "_last_upload_error": "",
                "binding_status": "bound",
            },
            action=normalized_action,
        )
        payload["action"] = (
            str(queued_payload.get("action") or "").strip().lower()
            or normalized_action
        )
        if queued_payload:
            payload["_queued_after_upload"] = True
            payload["_queued_action"] = (
                "end"
                if str(payload.get("status") or "").strip() == "结束"
                else "update"
            )
        cls._apply_change_today_in_progress_state(
            payload,
            notice_type=notice_type,
            action=normalized_action,
        )
        record_version = cls._expected_remote_record_version(payload)
        guard = external_real_write_guard()
        if (
            not skip_remote_read
            and (confirm_remote_state or not record_version)
            and not is_local_record_id(target_record_id)
            and not guard.get("mock_external")
        ):
            ok_query, query_result = query_record_by_id(
                target_record_id,
                notice_type,
            )
            if ok_query and isinstance(query_result, dict):
                record_version = str(
                    query_result.get("record_version") or record_version or ""
                ).strip()
            if confirm_remote_state:
                latest_fields = (
                    query_result.get("fields")
                    if ok_query
                    and isinstance(query_result, dict)
                    and isinstance(query_result.get("fields"), dict)
                    else {}
                )
                work_type = str(
                    payload.get("work_type")
                    or payload.get("lan_work_type")
                    or cls._notice_work_type_from_notice_type(notice_type)
                    or ""
                ).strip()
                lifecycle = (
                    cls.service._target_record_lifecycle(
                        work_type=work_type,
                        notice_type=notice_type,
                        target_record={
                            "record_id": target_record_id,
                            "display_fields": latest_fields,
                        },
                    )
                    if latest_fields
                    else {}
                )
                if not ok_query and cls._remote_record_not_found(query_result):
                    cls._enqueue_active_delete_for_ended_notice(
                        payload,
                        remote_record_id=target_record_id,
                    )
                    cls.state_store.mark_notice_identity_deleted(
                        work_type=work_type,
                        active_item_id=str(payload.get("active_item_id") or ""),
                        source_record_id=canonical_source_record_id(payload),
                        target_record_id=target_record_id,
                    )
                    cls._reconcile_source_ongoing_after_target_terminal()
                    return record_version
                if lifecycle.get("finished"):
                    cls.service._reconcile_notice_target_snapshot(
                        work_type=work_type,
                        notice_type=notice_type,
                        records=[
                            {
                                "record_id": target_record_id,
                                "display_fields": latest_fields,
                            }
                        ],
                    )
                    return record_version
                if not lifecycle.get("active"):
                    return record_version
                payload = cls.service._target_snapshot_active_payload(
                    work_type=work_type,
                    notice_type=notice_type,
                    target_record={
                        "record_id": target_record_id,
                        "display_fields": latest_fields,
                    },
                    current_payload=payload,
                )
                payload["action"] = (
                    str(queued_payload.get("action") or "").strip().lower()
                    or normalized_action
                )
        cls._rebase_remote_record_version(
            payload,
            record_version,
        )
        if str(notice_type or "").strip() == "事件通告":
            payload.update(cls._event_identity_payload_patch(payload))
            payload["last_remote_write_at"] = time.time()
        if not str(payload.get("status") or "").strip():
            payload["status"] = "开始" if str(payload.get("action") or "") == "start" else str(payload.get("action") or "")
        if not str(payload.get("work_type") or "").strip():
            payload["work_type"] = (
                str(payload.get("lan_work_type") or "").strip()
                or cls._notice_work_type_from_notice_type(notice_type)
            )
        payload["notice_type"] = notice_type
        section = "event" if notice_type == "事件通告" else "other"
        ended_before_archive = False
        if section == "event":
            from .qt_event_delivery import ARCHIVING, EVENTS, OPERATIONS
            if ARCHIVING.get():
                delivery = cls.state_store.get_document(OPERATIONS, ARCHIVING.get()) or {}
                event = cls.state_store.get_document(EVENTS, delivery.get("event_id", "")) or {}
                ended_before_archive = event.get("state") == "ended"
                if ended_before_archive:
                    payload.update(status="已结束", action="end")
        try:
            cls.state_store.upsert_notice_identity(payload, origin="qt_upload")
        except Exception as exc:
            log_warning(f"Qt 上传目标 ID 写入身份表失败: {exc}")
        active_item_id = str(payload.get("active_item_id") or "").strip()
        if not active_item_id or ended_before_archive:
            return record_version
        try:
            cls.state_store.upsert_qt_active_item(
                payload,
                section=section,
                sort_order=0,
                origin="qt_upload",
                allow_revive=True,
            )
            cls.state_store.enqueue_outbox_event(
                "qt_action",
                {
                    "kind": "active_upsert",
                    "payload": {
                        "item": {
                            "active_item_id": active_item_id,
                            "record_id": target_record_id,
                            "notice_type": notice_type,
                            "section": section,
                            "sort_order": 0,
                            "origin": "qt_upload",
                            "payload": payload,
                        },
                        "source": "qt_upload_result",
                    },
                },
            )
        except Exception as exc:
            log_warning(f"Qt 上传目标 ID 回写 active item 失败: {exc}")
            raise
        if str(payload.get("work_type") or "").strip() in ALI_CONFIRMATION_TYPES:
            try:
                task = cls._track_change_confirmation_payload(payload)
                if task:
                    cls._process_change_confirmation_task(task, point_read=False)
            except Exception as exc:
                log_warning(f"Qt 通告截图确认任务登记失败: {exc}")
        return record_version

    @classmethod
    def _source_record_id_from_prepared_start(cls, prepared: dict) -> str:
        prepared = prepared if isinstance(prepared, dict) else {}
        source_record_id = str(prepared.get("source_record_id") or "").strip()
        return "" if is_local_record_id(source_record_id) else source_record_id

    @classmethod
    def _manual_start_target_key_from_payload(cls, payload: dict, work_type: str) -> str:
        if not isinstance(payload, dict):
            return ""
        candidate = dict(payload)
        candidate["action"] = "start"
        candidate["work_type"] = str(work_type or candidate.get("work_type") or "").strip()
        return cls.service._manual_start_target_key(candidate, candidate["work_type"])

    @classmethod
    def _existing_manual_active_target_for_start(cls, prepared: dict, work_type: str) -> str:
        target_key = cls._manual_start_target_key_from_payload(prepared, work_type)
        if not target_key:
            return ""
        try:
            items = cls.state_store.list_qt_active_items(include_deleted=False)
        except Exception:
            return ""
        for item in items:
            payload = item.get("payload") if isinstance(item, dict) else {}
            if not isinstance(payload, dict):
                continue
            item_work_type = str(payload.get("work_type") or "").strip() or cls._notice_work_type_from_notice_type(
                str(payload.get("notice_type") or "")
            )
            if work_type and item_work_type and item_work_type != work_type:
                continue
            item_key = cls._manual_start_target_key_from_payload(payload, item_work_type or work_type)
            if item_key != target_key:
                continue
            target_record_id = canonical_target_record_id(payload) or str(item.get("record_id") or "").strip()
            if target_record_id and not is_local_record_id(target_record_id):
                return target_record_id
        return ""

    @classmethod
    def _existing_target_for_prepared_start(
        cls, prepared: dict, notice_type: str, *, verified_records: dict | None = None,
    ) -> str:
        prepared = normalize_notice_identity_payload(dict(prepared or {}), action="start")
        work_type = str(prepared.get("work_type") or "").strip()
        if not work_type:
            work_type = cls._notice_work_type_from_notice_type(notice_type)
        active_item_id = str(prepared.get("active_item_id") or "").strip()
        source_record_id = cls._source_record_id_from_prepared_start(prepared)

        target_record_id = canonical_target_record_id(prepared)
        if (
            is_local_record_id(target_record_id)
            or target_record_id == source_record_id
        ):
            target_record_id = ""
        try:
            identity = (
                cls.state_store.resolve_notice_identity(
                    work_type=work_type,
                    active_item_id=active_item_id,
                    source_record_id=source_record_id,
                    target_record_id="",
                )
                if source_record_id or active_item_id
                else None
            )
        except Exception:
            identity = None
        bound_target_id = ""
        if isinstance(identity, dict) and (
            (source_record_id and canonical_source_record_id(identity) == source_record_id)
            or (not source_record_id and active_item_id and identity.get("active_item_id") == active_item_id)
        ):
            bound_target_id = canonical_target_record_id(identity)
            if target_record_id and bound_target_id and target_record_id != bound_target_id:
                raise PortalError(START_TARGET_VALIDATION_ERRORS[2])
            target_record_id = target_record_id or bound_target_id
        if not target_record_id and (active_item_id or source_record_id):
            try:
                target_record_id = cls.service._target_record_id_from_work_status(
                    work_type=work_type,
                    active_item_id=active_item_id,
                    source_record_id=source_record_id,
                )
            except Exception:
                target_record_id = ""
        if not target_record_id and not source_record_id and notice_type == "事件通告":
            target_record_id = cls._existing_manual_active_target_for_start(
                prepared,
                work_type,
            )
        if not target_record_id:
            return ""
        guard = external_real_write_guard()
        if guard.get("mock_external"):
            return target_record_id
        if notice_type != "事件通告":
            try:
                ok_query, query_result = query_record_by_id(target_record_id, notice_type)
            except Exception as exc:
                raise PortalError("原关联目标暂时无法读取，未重复新增通告，请稍后重试。") from exc
            if not ok_query or not isinstance(query_result, dict):
                raise PortalError(f"原关联目标核验失败，未重复新增通告：{query_result}")
            if query_result.get("record_id") and query_result["record_id"] != target_record_id:
                raise PortalError(START_TARGET_VALIDATION_ERRORS[2])
            fields = {name: cls._remote_compare_value(value) for name, value in
                      cls._change_confirmation_fields(query_result).items()}
            lifecycle = cls.service._target_record_lifecycle(
                work_type=work_type, notice_type=notice_type,
                target_record={"display_fields": fields},
            )
            if lifecycle.get("finished") or not lifecycle.get("active"):
                raise PortalError(START_TARGET_VALIDATION_ERRORS[0])
            field_config = get_field_config(notice_type)
            target = {
                "title": fields.get(field_config.get("title") or field_config.get("name") or "名称"),
                "building_codes": cls.service._target_record_building_codes(fields, field_config),
            }
            if (cls.service._semantic_notice_building_key(prepared)
                    != cls.service._semantic_notice_building_key(target)):
                raise PortalError(START_TARGET_VALIDATION_ERRORS[1])
            if bound_target_id != target_record_id:
                title_key = cls.service._semantic_notice_title(prepared)
                if not title_key or title_key != cls.service._semantic_notice_title(target):
                    raise PortalError(START_TARGET_VALIDATION_ERRORS[1])
            if verified_records is not None:
                verified_records[target_record_id] = query_result
            return target_record_id
        try:
            ok_query, query_result = query_record_by_id(
                target_record_id,
                notice_type,
            )
        except Exception as exc:
            log_warning(
                "事件开始目标暂时无法回读，已沿用本地绑定避免重复创建: "
                f"record_id={target_record_id}, error={exc}"
            )
            return target_record_id
        if ok_query:
            return target_record_id
        if cls._remote_record_not_found(query_result):
            return ""
        if str(notice_type or "").strip() == "事件通告":
            log_warning(
                "事件开始目标暂时无法回读，已沿用本地绑定避免重复创建: "
                f"record_id={target_record_id}, error={query_result}"
            )
        return target_record_id

    @staticmethod
    def _target_candidate_score(prepared: dict, candidate: dict) -> int:
        prepared = prepared if isinstance(prepared, dict) else {}
        candidate = candidate if isinstance(candidate, dict) else {}
        score = 0
        if candidate.get("date_matched"):
            score += 30
        if candidate.get("title_matched"):
            score += 35
        score += int(candidate.get("business_match_count") or 0) * 18
        source_codes = {
            str(item or "").strip().upper()
            for item in (prepared.get("building_codes") or [])
            if str(item or "").strip()
        }
        candidate_codes = {
            str(item or "").strip().upper()
            for item in (candidate.get("building_codes") or [])
            if str(item or "").strip()
        }
        if source_codes and candidate_codes and source_codes & candidate_codes:
            score += 20
        if str(candidate.get("status") or "").strip() not in {"结束", "已结束"}:
            score += 10
        if str(prepared.get("level") or "").strip() and str(prepared.get("level") or "").strip() in str(candidate.get("fields") or ""):
            score += 5
        if str(prepared.get("specialty") or "").strip() and str(prepared.get("specialty") or "").strip() in str(candidate.get("fields") or ""):
            score += 5
        return score

    @classmethod
    def _enrich_prepared_notice_lookup_fields(cls, prepared: dict) -> dict:
        prepared = normalize_notice_identity_payload(dict(prepared or {}))
        text = str(prepared.get("text") or prepared.get("content") or "").strip()
        if not text:
            return prepared
        sections = {}
        try:
            sections = cls.service._parse_notice_sections(text)
        except Exception:
            sections = {}
        parsed = extract_notice_info(text) or {}

        def section_value(*names: str) -> str:
            for name in names:
                value = str(sections.get(name) or "").strip()
                if value:
                    return value
            return ""

        if not str(prepared.get("title") or "").strip():
            prepared["title"] = (
                str(parsed.get("title") or "").strip()
                or section_value("名称", "标题", "检修通告名称", "维修名称", "事件描述", "通告名称")
            )
        if not str(prepared.get("start_time") or "").strip() and not str(
            prepared.get("end_time") or ""
        ).strip():
            time_text = str(parsed.get("time_str") or "").strip() or section_value("时间")
            if time_text:
                prepared["start_time"] = time_text
        if not str(prepared.get("content") or "").strip():
            prepared["content"] = section_value("内容") or text
        if not str(prepared.get("reason") or "").strip():
            prepared["reason"] = (
                str(parsed.get("reason") or "").strip()
                or section_value("原因", "故障原因（事件发生原因）", "故障原因")
            )
        if not str(prepared.get("impact") or "").strip():
            prepared["impact"] = section_value("影响", "影响范围")
        if not str(prepared.get("progress") or "").strip():
            prepared["progress"] = section_value(
                "进度", "完成情况", "解决方案（事件解决措施）", "解决方案"
            )
        return prepared

    @classmethod
    def _target_selection_response(
        cls,
        prepared: dict,
        *,
        stale_record_id: str,
        message: str,
        action_name: str,
    ) -> dict:
        prepared = cls._enrich_prepared_notice_lookup_fields(prepared)
        work_type = str(prepared.get("work_type") or "").strip()
        if not work_type:
            work_type = cls._notice_work_type_from_notice_type(
                str(prepared.get("notice_type") or "")
            )
        title = str(prepared.get("title") or "").strip()
        candidates: list[dict] = []
        lookup_error = ""
        if title:
            try:
                result = cls.service.lookup_notice_target_candidates(
                    work_type=work_type,
                    scope=str(prepared.get("scope") or "ALL").strip() or "ALL",
                    title=title,
                    start_time=str(prepared.get("start_time") or ""),
                    end_time=str(prepared.get("end_time") or ""),
                    action=str(prepared.get("action") or "update"),
                    content=str(prepared.get("content") or ""),
                    reason=str(prepared.get("reason") or ""),
                    impact=str(prepared.get("impact") or ""),
                    progress=str(prepared.get("progress") or ""),
                    text=str(prepared.get("text") or ""),
                    limit=20,
                )
                for item in result.get("candidates") or []:
                    if not isinstance(item, dict):
                        continue
                    target_record_id = cls._candidate_target_record_id(item)
                    if not target_record_id or target_record_id == stale_record_id:
                        continue
                    copied = dict(item)
                    copied["target_record_id"] = target_record_id
                    copied["record_id"] = target_record_id
                    copied["match_score"] = cls._target_candidate_score(prepared, copied)
                    candidates.append(copied)
            except Exception as exc:
                lookup_error = str(exc)
        candidates.sort(
            key=lambda item: (
                -int(item.get("match_score") or 0),
                0 if item.get("date_matched") else 1,
                str(item.get("start_time") or ""),
            )
        )
        detail = str(message or "目标多维记录不存在。")
        if lookup_error:
            detail = f"{detail} 候选查询失败：{lookup_error}"
        elif candidates:
            detail = f"{detail} 已找到 {len(candidates)} 条可能相关记录，请选择后重试。"
        else:
            detail = f"{detail} 未找到可选择的相关记录。"
        return {
            "ok": False,
            "name": action_name,
            "message": detail,
            "record_id": stale_record_id,
            "real_record_id": "",
            "needs_target_selection": bool(candidates),
            "target_record_missing": True,
            "target_candidates": candidates,
        }

    @classmethod
    def _rebind_missing_target_record(
        cls,
        prepared: dict,
        *,
        stale_record_id: str,
    ) -> tuple[str, str]:
        prepared = normalize_notice_identity_payload(dict(prepared or {}))
        stale_record_id = str(stale_record_id or "").strip()
        active_item_id = str(prepared.get("active_item_id") or "").strip()
        source_record_id = canonical_source_record_id(prepared)
        if not active_item_id:
            return "", "原多维记录已不存在，请重新选择并确认目标记录。"
        work_type = str(prepared.get("work_type") or "").strip()
        if not work_type:
            notice_type = str(prepared.get("notice_type") or "").strip()
            work_type = cls._notice_work_type_from_notice_type(notice_type)
        try:
            identity = cls.state_store.resolve_notice_identity(
                work_type=work_type,
                active_item_id=active_item_id,
                source_record_id=source_record_id,
                target_record_id="",
            )
        except Exception:
            identity = None
        rebound_record_id = canonical_target_record_id(identity)
        if (rebound_record_id and rebound_record_id != stale_record_id
                and identity.get("active_item_id") == active_item_id
                and (not source_record_id or canonical_source_record_id(identity) == source_record_id)):
            return rebound_record_id, ""
        return "", "原多维记录已不存在，请重新选择并确认目标记录。"

    @staticmethod
    def _undo_restore_fields(notice_type: str, fields: dict) -> dict:
        fields = fields if isinstance(fields, dict) else {}
        writable_names = {
            str(name or "").strip()
            for name in get_field_config(notice_type).values()
            if str(name or "").strip()
        }
        handler = get_notice_handler(notice_type)
        restored = {}
        for name, value in fields.items():
            if writable_names and str(name or "").strip() not in writable_names:
                continue
            # batch_get returns text segments; record writes require a string.
            text_segments = isinstance(value, list) and bool(value) and all(
                isinstance(item, dict) and isinstance(item.get("text"), str)
                for item in value
            )
            if text_segments or (isinstance(value, dict) and isinstance(value.get("text"), str)):
                value = handler._normalize_response_text(value)
            restored[str(name)] = value
        return restored

    @classmethod
    def _notice_undo_target_fields(cls, undo: dict, target_id: str, notice_type: str, before: dict,
                                   *, current_fields: dict | None = None) -> dict:
        written = undo.get("target_written_fields")
        if not isinstance(written, dict) or not written:
            return before
        if current_fields is None:
            ok, row = query_record_by_id(target_id, notice_type)
            if not ok or not isinstance(row, dict) or row.get("record_id", target_id) != target_id or not isinstance(row.get("fields"), dict):
                raise PortalError("目标通告字段尚未读回，请重试原回退。")
            current_fields = row["fields"]
        current = cls._undo_restore_fields(notice_type, current_fields)
        restore = {}
        for name, after in cls._undo_restore_fields(notice_type, written).items():
            old, actual = before.get(name), current.get(name)
            if cls._notice_undo_field_equal(actual, old):
                continue
            if not cls._notice_undo_field_equal(actual, after):
                raise PortalError(f"目标通告的「{name}」已另行修改，请核对后再回退。")
            restore[name] = old
        return restore

    @classmethod
    def _notice_undo_field_equal(cls, left, right) -> bool:
        empty = (None, "", [], {})
        if left in empty or right in empty:
            return left in empty and right in empty
        left_tokens, right_tokens = cls._event_attachment_tokens(left), cls._event_attachment_tokens(right)
        if left_tokens or right_tokens:
            return left_tokens == right_tokens
        return cls._remote_values_equal(cls._remote_compare_value(left), cls._remote_compare_value(right))

    @classmethod
    def _create_backend_undo_checkpoint(
        cls,
        action_type: str,
        context: dict,
        *,
        remote_fields: dict | None = None,
        remote_missing: bool = False,
        job_id: str = "",
    ) -> str:
        if getattr(cls.service, "_state_store", None) is not cls.state_store:
            return ""
        creator = getattr(cls.service, "create_notice_undo_checkpoint", None)
        if not callable(creator):
            return ""
        try:
            return creator(
                action_type,
                context,
                remote_fields=remote_fields or {},
                remote_missing=remote_missing,
                job_id=job_id,
                created_by=str((context or {}).get("_auth_open_id") or ""),
                scope=str((context or {}).get("scope") or "ALL"),
            )
        except Exception as exc:
            raise PortalError(f"创建回退点失败: {exc}") from exc

    @classmethod
    def execute_notice_undo(cls, undo_id: str, *, job_id: str = "", requested_by: str = "") -> dict:
        undo = cls.state_store.get_notice_undo_action(undo_id) or {}
        if undo and not (undo.get("action_type") == "end" and undo.get("work_type") == WORK_TYPE_REPAIR):
            with ExitStack() as locks:
                for item in cls.service.paired_notice_undo(undo):
                    if item is None:
                        continue
                    key, owner, error = cls._acquire_event_operation_lock(item, action_type="notice_undo")
                    if error:
                        raise PortalError(error)
                    locks.callback(cls._release_event_operation_lock, key, owner)
                return cls._execute_notice_undo(undo_id, job_id=job_id, requested_by=requested_by)
        if undo.get("action_type") != "end" or undo.get("work_type") != WORK_TYPE_REPAIR:
            return cls._execute_notice_undo(undo_id, job_id=job_id, requested_by=requested_by)
        target_id = str(undo.get("target_record_id") or "")
        if not target_id.startswith("rec"):
            raise PortalError("检修结束回退缺少目标多维记录 ID。")
        scope = str(((cls.service.get_job(job_id) or {}).get("request") or {}).get("scope")
                    or undo.get("scope") or "ALL") if job_id else str(undo.get("scope") or "ALL")
        source_id = cls.service._repair_undo_source_id(undo)
        source_lock = cls.service._repair_management_record_lock(source_id) if source_id else nullcontext()
        key, owner, error = cls._acquire_event_operation_lock(
            undo, action_type="repair_end_undo", target_record_id=target_id,
        )
        if error:
            raise PortalError(error)
        try:
            with source_lock, cls.service._repair_management_record_lock(f"repair-target:{target_id}"):
                return cls._execute_notice_undo(
                    undo_id, job_id=job_id, requested_by=requested_by, repair_scope=scope,
                )
        finally:
            cls._release_event_operation_lock(key, owner)

    @classmethod
    def _resume_repair_end_undos(cls) -> None:
        from .module_access import allowed_modules

        now = time.time()
        due = [row["payload"] for row in cls.state_store.list_documents(REPAIR_END_UNDO_NAMESPACE)
               if row["payload"].get("state") in {"pending", "write_rejected"}
               and float(row["payload"].get("next_check_at") or 0) <= now]
        for receipt in due[:3]:
            undo_id, job_id, actor = (str(receipt.get(name) or "") for name in ("undo_id", "job_id", "actor"))
            undo = cls.state_store.get_notice_undo_action(undo_id) or {}
            if not undo:
                continue
            if actor != "qt":
                session = {"user": {"open_id": actor}}
                if (not actor or not cls.auth_manager.scope_allowed(session, receipt.get("scope"))
                        or WORK_TYPE_REPAIR not in allowed_modules(cls.auth_manager, session)):
                    target_id = str(undo.get("target_record_id") or "")
                    with cls.service._repair_management_record_lock(f"repair-target:{target_id}"):
                        current = cls.state_store.get_document(REPAIR_END_UNDO_NAMESPACE, target_id) or {}
                        if current.get("undo_id") == undo_id and current.get("state") in {"pending", "write_rejected"}:
                            cls.state_store.put_document(REPAIR_END_UNDO_NAMESPACE, target_id, {
                                **current, "next_check_at": now + 300,
                                "last_error": "发起人的楼栋或检修权限已变化，等待有权人员核验。",
                            })
                    continue
            try:
                if undo.get("status") == "undone":
                    target_id = str(undo.get("target_record_id") or "")
                    with cls.service._repair_management_record_lock(f"repair-target:{target_id}"):
                        current = cls.state_store.get_document(REPAIR_END_UNDO_NAMESPACE, target_id) or {}
                        if current.get("undo_id") == undo_id and current.get("state") in {"pending", "write_rejected"}:
                            cls.state_store.put_document(REPAIR_END_UNDO_NAMESPACE, target_id, {
                                **current, "state": "restored", "next_check_at": 0,
                            })
                    result = {"record_id": target_id, "message": str(undo.get("remote_message") or "回退成功")}
                else:
                    result = cls.execute_notice_undo(undo_id, job_id=job_id, requested_by=actor)
                cls.clear_payload_cache()
                if job_id:
                    cls.service.mark_job(job_id, phase="success", record_id=result["record_id"],
                                         upload_message=result["message"], error="", error_retryable=False)
            except Exception as exc:
                target_id = str(undo.get("target_record_id") or "")
                with cls.service._repair_management_record_lock(f"repair-target:{target_id}"):
                    current = cls.state_store.get_document(REPAIR_END_UNDO_NAMESPACE, target_id) or {}
                    if current.get("undo_id") == undo_id and current.get("state") in {"pending", "write_rejected"}:
                        cls.state_store.put_document(REPAIR_END_UNDO_NAMESPACE, target_id, {
                            **current, "next_check_at": now + 60, "last_error": str(exc),
                        })

    @classmethod
    def _restore_repair_undo_target(
        cls, undo: dict, target_id: str, fields: dict, *,
        scope: str, job_id: str, actor: str,
    ) -> None:
        notice_type = str(undo["notice_type"])
        field_config = get_field_config(notice_type)
        status_field = field_config["status"]
        end_field = field_config["actual_end"]
        expected_status = cls.service._clean_source_text(fields.get(status_field))
        if not cls.service._target_status_is_active(expected_status):
            raise PortalError("检修结束回退缺少可核验的进行中目标快照。")
        ok, record = query_record_by_id(target_id, notice_type)
        if not ok or not isinstance(record, dict) or not isinstance(record.get("fields"), dict):
            raise PortalError("无法读取检修目标记录，未完成回退。")
        if record.get("record_id", target_id) != target_id:
            raise PortalError("回读返回了其他检修记录。")
        current = record["fields"]
        restore_fields = cls._notice_undo_target_fields(
            undo, target_id, notice_type, fields, current_fields=current,
        ) if undo.get("target_written_fields") else {**fields, end_field: fields.get(end_field)}
        buildings = cls.service._target_record_building_codes(current, field_config)
        original_buildings = cls.service._target_record_building_codes(fields, field_config)
        if scope != "ALL" and (
            not cls.service._scope_matches_buildings(scope, buildings)
            or (original_buildings and not cls.service._scope_matches_buildings(scope, original_buildings))
        ):
            raise PortalError("当前账号无权回退该楼栋检修通告。")
        receipt = cls.state_store.get_document(REPAIR_END_UNDO_NAMESPACE, target_id) or {}
        same_undo = receipt.get("undo_id") == undo.get("undo_id") and receipt.get("state") != "write_rejected"
        if receipt.get("undo_id") == undo.get("undo_id") and receipt.get("scope") != scope:
            raise PortalError("当前楼栋与原回退申请不一致。")
        if not same_undo:
            if receipt.get("state") in {"pending", "write_rejected"} and receipt.get("undo_id") != undo.get("undo_id"):
                raise PortalError("该通告已有回退正在核验。")
            current_status = cls.service._clean_source_text(current.get(status_field))
            already_restored = (
                not receipt and not cls.service._repair_undo_source_id(undo)
                and current_status == expected_status
                and cls.service._repair_management_datetime_ms(current.get(end_field))
                == cls.service._repair_management_datetime_ms(fields.get(end_field))
                and bool(cls.service._clean_source_text(current.get(end_field)))
                == bool(cls.service._clean_source_text(fields.get(end_field)))
                and "未恢复关联源表" in str(undo.get("error") or "")
            )
            if not already_restored and not cls.service._target_status_is_finished(current_status):
                raise PortalError("目标检修已不处于结束状态，请核验原通告。")
            receipt = {"undo_id": undo["undo_id"], "state": "pending", "scope": scope,
                       "actor": actor, "job_id": job_id, "started_at": (
                           float(receipt.get("started_at") or 0)
                           if receipt.get("undo_id") == undo.get("undo_id") else time.time()
                       ),
                       "next_check_at": time.time() + 60}
            cls.state_store.put_document(REPAIR_END_UNDO_NAMESPACE, target_id, receipt)
            if already_restored:
                return
            ok, result = update_bitable_record_fields(
                target_id, notice_type, restore_fields,
            )
            if not ok and cls._remote_record_data_not_ready(result):
                # This response confirms the write was rejected before execution.
                cls.state_store.put_document(REPAIR_END_UNDO_NAMESPACE, target_id, {
                    **receipt, "state": "write_rejected",
                })
                raise NoticeSourcePending("关联状态待核验，目标表暂未接受回退，后台将重试原任务。")
            if ok and result and result != target_id:
                raise PortalError("回退返回了其他检修记录。")
            ok, record = query_record_by_id(target_id, notice_type)
            current = record.get("fields") if ok and isinstance(record, dict) and record.get("record_id", target_id) == target_id else None
        if (not isinstance(current, dict)
                or cls.service._clean_source_text(current.get(status_field)) != expected_status
                or cls.service._repair_management_datetime_ms(current.get(end_field))
                != cls.service._repair_management_datetime_ms(fields.get(end_field))
                or bool(cls.service._clean_source_text(current.get(end_field)))
                != bool(cls.service._clean_source_text(fields.get(end_field)))
                or (undo.get("target_written_fields") and cls._notice_undo_target_fields(
                    undo, target_id, notice_type, fields, current_fields=current))):
            raise NoticeSourcePending("关联状态待核验，目标检修尚未读回，后台将继续确认。")

    @classmethod
    def _execute_notice_undo(cls, undo_id: str, *, job_id: str = "", requested_by: str = "",
                             repair_scope: str = "ALL") -> dict:
        undo = cls.state_store.get_notice_undo_action(undo_id)
        if not undo:
            raise PortalError("回退记录不存在。")
        if str(undo.get("status") or "") != "available":
            raise PortalError("该回退记录不可用或已处理。")
        repair_receipt = (
            cls.state_store.get_document(REPAIR_END_UNDO_NAMESPACE, str(undo.get("target_record_id") or "")) or {}
            if undo.get("action_type") == "end" and undo.get("work_type") == WORK_TYPE_REPAIR else {}
        )
        if (float(undo.get("expires_at") or 0) <= time.time()
                and not (repair_receipt.get("undo_id") == undo_id
                         and repair_receipt.get("state") in {"pending", "write_rejected"})):
            cls.state_store.mark_notice_undo_action(undo_id, "expired", error="回退记录已过期")
            raise PortalError("该回退记录已过期。")
        undo, paired_undo = cls.service.paired_notice_undo(undo)
        undo_id = str(undo.get("undo_id") or undo_id)
        notice_type = str(undo.get("notice_type") or "").strip()
        action_type = str(undo.get("action_type") or "").strip().lower()
        target_record_id = str(
            (
                undo.get("restored_target_record_id")
                if action_type == "delete"
                else ""
            )
            or undo.get("target_record_id")
            or ""
        ).strip()
        remote = undo.get("remote") if isinstance(undo.get("remote"), dict) else {}
        remote_fields = cls._undo_restore_fields(
            notice_type,
            remote.get("fields") if isinstance(remote.get("fields"), dict) else {},
        )
        undo_kind = str(undo.get("work_type") or "").strip()
        if action_type in {"update", "end"} and undo_kind in {WORK_TYPE_MAINTENANCE, WORK_TYPE_POLLING, WORK_TYPE_ADJUST}:
            bound = cls.state_store.get_document(POLLING_WORK_ORDER_NAMESPACE, target_record_id) or {}
            if bound.get("binding_id"):
                config_fields = cls._work_order_field_config({"work_type": undo_kind})
                binding_fields = {config_fields[name] for name in (
                    "work_order_required", "work_order_operator", "work_order_reviewer", "work_order_attachments")}
                remote_fields = {name: value for name, value in remote_fields.items() if name not in binding_fields}
                undo = {**undo, "target_written_fields": {name: value for name, value in
                    (undo.get("target_written_fields") or {}).items() if name not in binding_fields}}
        paired_target_id = str((paired_undo or {}).get("target_record_id") or "")
        paired_remote = (paired_undo or {}).get("remote") or {}
        paired_fields = cls._undo_restore_fields(NOTICE_TYPE_MAINTENANCE, paired_remote.get("fields") or {})
        paired_before = paired_fields
        if paired_undo and (not target_record_id or not paired_target_id or (action_type != "start" and
                (not paired_fields or paired_remote.get("missing") or not remote_fields or remote.get("missing")))):
            raise PortalError("双表回退缺少完整目标快照，未执行回退。")
        if action_type == "end" and remote_fields:
            config = get_field_config(notice_type)
            end_field = config.get("actual_end") or config.get("end_time")
            if end_field and cls.service._target_status_is_active(remote_fields.get(config.get("status"))):
                remote_fields.setdefault(end_field, None)
        restored_record_id = target_record_id
        remote_message = ""
        related_remote_result: dict[str, Any] = {
            "restored": False,
            "skipped": True,
            "warnings": [],
        }
        guard = external_real_write_guard()
        is_repair_end = (
            action_type == "end"
            and str(undo.get("work_type") or "").strip() == WORK_TYPE_REPAIR
        )
        has_source_end_snapshot = bool(
            action_type == "end"
            and isinstance(undo.get("source_remote"), dict)
            and (undo["source_remote"].get("track_end_write") or undo["source_remote"].get("fields"))
        )
        work_type = str(undo.get("work_type") or cls._notice_work_type_from_notice_type(notice_type)).strip()
        work_order_end = bool(action_type == "end" and target_record_id and not paired_undo
            and work_type in {WORK_TYPE_MAINTENANCE, WORK_TYPE_POLLING, WORK_TYPE_ADJUST}
            and notice_type == cls._work_order_notice_type({"work_type": work_type}))
        if work_order_end:
            field = cls._work_order_field_config({"work_type": work_type})["work_order_required"]
            required = cls._change_confirmation_checked(remote_fields.get(field))
            if not required:
                try:
                    group = cls.polling_work_orders().get_group(target_record_id)
                except PortalNotFoundError:
                    group = None
                work_order_end = bool(isinstance(group, dict)
                    and str(group.get("target_record_id") or target_record_id) == target_record_id
                    and str(group.get("group_id") or target_record_id) == target_record_id
                    and str(group.get("work_type") or "polling").strip() == work_type)
        remote_done = False
        if work_order_end:
            receipt_binding = {"target_record_id": target_record_id, "notice_type": notice_type,
                "mock_external": bool(guard["mock_external"]), "snapshot": hashlib.sha256(json.dumps(
                    [remote_fields, undo.get("source_remote")], sort_keys=True, ensure_ascii=False).encode()).hexdigest()}
            receipt = undo.get("work_order_end_remote_receipt")
            if receipt is not None:
                if not isinstance(receipt, dict) or any(receipt.get(key) != value for key, value in receipt_binding.items()):
                    raise PortalError("工单结束回退的远端回执与当前任务不一致，请核验原回退。")
                if receipt.get("state") != "restored" and not undo.get("target_written_fields"):
                    raise PortalError("远端回退结果尚未确认，请核验原回退；未重复修改远端。")
                remote_done = receipt.get("state") == "restored"
            else:
                if remote_fields and not remote.get("missing") and not guard["mock_external"] and not guard["real_write_allowed"]:
                    raise PortalError(str(guard["reason"] or "真实外部写入未确认。"))
                if not cls.state_store.mark_notice_undo_action(undo_id, "available", payload_patch={
                        "work_order_end_remote_receipt": {**receipt_binding, "state": "pending"}}):
                    raise PortalError("回退远端执行标记保存失败，未修改远端。")
        if (
            is_repair_end
            and not guard["mock_external"]
            and (not remote_fields or bool(remote.get("missing")))
        ):
            raise PortalError("检修结束回退缺少目标多维快照，未执行回退。")
        target_restore = remote_fields
        if not remote_done and action_type in {"update", "end"} and not guard["mock_external"] and guard["real_write_allowed"]:
            if not is_repair_end:
                target_restore = cls._notice_undo_target_fields(undo, target_record_id, notice_type, remote_fields)
            if paired_undo:
                paired_fields = cls._notice_undo_target_fields(
                    paired_undo, paired_target_id, NOTICE_TYPE_MAINTENANCE, paired_fields,
                )
        if remote_done:
            remote_message = receipt["remote_message"]
            related_remote_result = receipt["related_remote"]
        elif action_type == "start":
            if not target_record_id:
                raise PortalError("开始回退缺少目标多维记录 ID。")
            if guard["mock_external"]:
                remote_message = "mock external undo skipped"
            elif not guard["real_write_allowed"]:
                raise PortalError(str(guard["reason"] or "真实外部写入未确认。"))
            else:
                ok_query, query_result = query_record_by_id(
                    target_record_id, notice_type
                )
                if ok_query:
                    ok_delete, delete_result = delete_bitable_record(
                        target_record_id, notice_type
                    )
                    if not ok_delete:
                        raise PortalError(str(delete_result or "回退开始通告失败。"))
                elif not cls._remote_record_not_found(query_result):
                    raise PortalError(str(query_result or "读取开始通告失败。"))
                remote_message = "开始创建的多维记录已删除"
        elif remote_fields and not bool(remote.get("missing")):
            if guard["mock_external"]:
                remote_message = "mock external undo skipped"
            elif not guard["real_write_allowed"]:
                raise PortalError(str(guard["reason"] or "真实外部写入未确认。"))
            elif action_type in {"update", "end"}:
                if is_repair_end:
                    cls._restore_repair_undo_target(
                        undo, target_record_id, remote_fields,
                        scope=repair_scope, job_id=job_id, actor=requested_by,
                    )
                elif target_restore:
                    ok, result = update_bitable_record_fields(target_record_id, notice_type, target_restore)
                    if not ok:
                        raise PortalError(str(result or "回退多维失败。"))
                    if result and result != target_record_id:
                        raise PortalError("回退返回了其他目标通告。")
                    if undo.get("target_written_fields") and cls._notice_undo_target_fields(
                            undo, target_record_id, notice_type, remote_fields):
                        raise NoticeSourcePending("目标通告回退尚未完整读回，请重试原回退。")
                remote_message = "多维已恢复"
            elif action_type == "delete":
                ok, query_result = query_record_by_id(target_record_id, notice_type)
                if ok:
                    if undo.get("restored_target_record_id"):
                        current = query_result.get("fields") if isinstance(query_result, dict) else None
                        if not isinstance(current, dict) or any(not cls._notice_undo_field_equal(current.get(name), value)
                                for name, value in remote_fields.items()):
                            raise NoticeSourcePending("已重建的通告字段尚未核对一致，请核验原恢复记录。")
                    else:
                        ok_update, result = update_bitable_record_fields(target_record_id, notice_type, remote_fields)
                        if not ok_update:
                            raise PortalError(str(result or "回退多维失败。"))
                    restored_record_id = target_record_id
                    remote_message = "多维已恢复"
                else:
                    if not cls._remote_record_not_found(query_result):
                        raise PortalError(str(query_result or "读取待恢复多维记录失败。"))
                    if undo.get("restored_target_record_id"):
                        raise NoticeSourcePending("已重建的目标通告尚未读回，请重试原回退。")
                    ok_create, result = create_bitable_record_fields(
                        notice_type,
                        remote_fields,
                        client_token=undo_id,
                    )
                    if not ok_create:
                        raise PortalError(str(result or "重建多维记录失败。"))
                    restored_record_id = str(result or "").strip()
                    if not restored_record_id:
                        raise PortalError("重建多维记录成功但未返回记录 ID。")
                    if not cls.state_store.mark_notice_undo_action(
                        undo_id,
                        "available",
                        payload_patch={
                            "restored_target_record_id": restored_record_id,
                        },
                    ):
                        raise PortalError("重建记录已返回，保存回执未完成，请重试原回退。")
                    restored_visible = False
                    restored_query_result: Any = ""
                    for delay in (0.0, 0.25, 0.75):
                        if delay:
                            time.sleep(delay)
                        restored_visible, restored_query_result = query_record_by_id(
                            restored_record_id,
                            notice_type,
                        )
                        if restored_visible:
                            break
                        if not (
                            cls._remote_record_not_found(restored_query_result)
                            or cls._remote_record_data_not_ready(restored_query_result)
                        ):
                            break
                    current = restored_query_result.get("fields") if restored_visible and isinstance(restored_query_result, dict) else None
                    if not isinstance(current, dict) or restored_query_result.get("record_id", restored_record_id) != restored_record_id or any(
                        not cls._notice_undo_field_equal(current.get(name), value) for name, value in remote_fields.items()
                    ):
                        raise PortalError(
                            "多维记录已重建但字段尚未完整读回，系统已保留新记录 ID；"
                            "请稍后重试本次回退。"
                        )
                    remote_message = "多维已重建"
        else:
            remote_message = "远端记录不可恢复，仅恢复本地状态。"

        if paired_undo:
            if not guard["mock_external"]:
                if not guard["real_write_allowed"]:
                    raise PortalError(str(guard["reason"] or "真实外部写入未确认。"))
                if action_type == "start":
                    ok, result = query_record_by_id(paired_target_id, NOTICE_TYPE_MAINTENANCE)
                    if ok:
                        ok, result = delete_bitable_record(paired_target_id, NOTICE_TYPE_MAINTENANCE)
                    elif cls._remote_record_not_found(result):
                        ok = True
                elif paired_fields:
                    ok, result = update_bitable_record_fields(paired_target_id, NOTICE_TYPE_MAINTENANCE, paired_fields)
                else:
                    ok, result = True, ""
                if not ok:
                    raise PortalError(f"维保目标表回退失败：{result}；双表回退未完成，可重试原回退。")
                if action_type != "start" and paired_undo.get("target_written_fields") and cls._notice_undo_target_fields(
                        paired_undo, paired_target_id, NOTICE_TYPE_MAINTENANCE, paired_before):
                    raise NoticeSourcePending("维保目标表尚未完整读回，请重试原回退。")
            remote_message = "变更与维保目标表已恢复" if action_type != "start" else "变更与维保开始记录已删除"

        if action_type == 'start' and not guard['mock_external']:
            for start_undo in (undo, paired_undo):
                if start_undo and start_undo.get('work_type') in {WORK_TYPE_MAINTENANCE, WORK_TYPE_CHANGE}:
                    warning = cls.service.undo_notice_source_start(start_undo)
                    if warning:
                        related_remote_result['warnings'].append(warning)
                        remote_message += '；' + warning

        if action_type == 'delete' and work_type == WORK_TYPE_CHANGE and not guard['mock_external']:
            warning = cls.service.reconcile_deleted_change_plan_times(
                canonical_source_record_id(undo), canonical_target_record_id(undo),
                checkpoint_key=undo_id, restored_target_id=restored_record_id,
            )
            if warning:
                related_remote_result['warnings'].append(warning)
                remote_message += '；' + warning

        if (is_repair_end or has_source_end_snapshot) and not remote_done:
            if guard["mock_external"]:
                related_remote_result = {
                    "restored": False,
                    "skipped": True,
                    "mock_external": True,
                    "warnings": [],
                }
            elif not guard["real_write_allowed"]:
                raise PortalError(str(guard["reason"] or "真实外部写入未确认。"))
            else:
                source_remote = undo.get("source_remote") or {}
                source_id = source_remote.get("record_id")
                source_lock = (cls.service._change_plan_time_lock(source_id)
                               if source_id and source_remote.get("work_type") == WORK_TYPE_CHANGE else nullcontext())
                with source_lock:
                    related_remote_result = cls.service.restore_notice_undo_related_remote(
                        {**undo, "scope": repair_scope} if is_repair_end else undo,
                        target_record_id=restored_record_id,
                    )
                no_repair_source = (
                    is_repair_end and related_remote_result.get("reason") == "no_source_at_end"
                    and not cls.service._repair_undo_source_id(undo)
                )
                source_skipped = not is_repair_end and related_remote_result.get("reason") in {"source_changed", "no_source_write"}
                if not (related_remote_result.get("restored") or no_repair_source or source_skipped):
                    raise PortalError("结束回退未恢复关联源表，未完成本次回退。")
                remote_message = "；".join(
                    item
                    for item in (
                        remote_message,
                        "结束时未关联维修项目，已跳过源表恢复"
                        if no_repair_source
                        else "；".join(related_remote_result.get("warnings") or ["未找到本次结束的源表写入凭据，已保留源表现值"])
                        if source_skipped
                        else "维修单及跟进记录已恢复" if is_repair_end
                        else "关联源表已恢复",
                    )
                    if item
                )

        if work_order_end and not remote_done:
            if restored_record_id != target_record_id:
                raise PortalError("远端回退返回了其他通告标识，未恢复工单。")
            if not cls.state_store.mark_notice_undo_action(undo_id, "available", payload_patch={
                    "work_order_end_remote_receipt": {**receipt_binding, "state": "restored",
                        "remote_message": remote_message, "related_remote": related_remote_result}}):
                raise PortalError("回退远端回执保存失败，请核验原回退；未标记为已完成。")
        if is_repair_end and not guard["mock_external"]:
            cls.service._upsert_repair_snapshot_fields(
                source_key=REPAIR_SNAPSHOT_SOURCE_NOTICES,
                record_id=target_record_id,
                fields={**remote_fields, get_field_config(notice_type)["actual_end"]:
                        remote_fields.get(get_field_config(notice_type)["actual_end"])},
            )
        if job_id:
            cls.service.mark_job(job_id, phase="undoing_local", upload_message=remote_message)
        if action_type == "start":
            cls.state_store.mark_notice_identity_deleted(
                work_type=str(undo.get("work_type") or ""),
                active_item_id=str(undo.get("active_item_id") or ""),
                source_record_id=str(undo.get("source_record_id") or ""),
                target_record_id=target_record_id,
            )
            if paired_undo:
                cls.state_store.mark_notice_identity_deleted(
                    work_type=WORK_TYPE_MAINTENANCE, active_item_id=str(paired_undo.get("active_item_id") or ""),
                    source_record_id=str(paired_undo.get("source_record_id") or ""), target_record_id=paired_target_id)
            if work_type in {WORK_TYPE_MAINTENANCE, WORK_TYPE_POLLING, WORK_TYPE_ADJUST}:
                cls.polling_work_orders().cancel_group(target_record_id, reason="target_deleted")
        if action_type == "delete" and work_type in {WORK_TYPE_MAINTENANCE, WORK_TYPE_POLLING, WORK_TYPE_ADJUST}:
            cls.polling_work_orders().restore_deleted_group(
                str(undo.get("target_record_id") or ""), restored_record_id, work_type=work_type, undo_id=undo_id)
        local_result = cls.service.restore_notice_undo_local(
            undo,
            target_record_id=restored_record_id,
            applied_by=requested_by,
            job_id=job_id,
        )
        if work_order_end:
            cls.polling_work_orders().restore_ended_group(target_record_id, work_type=work_type)
        if (
            notice_type in ALI_CONFIRMATION_TYPES.values()
            and action_type != "start"
            and restored_record_id
        ):
            try:
                ok_change, restored_change = query_record_by_id(
                    restored_record_id,
                    notice_type,
                )
                if ok_change and requires_ali_confirmation(
                    notice_type, cls._change_confirmation_fields(restored_change)
                ):
                    existing_task = cls.state_store.get_document(
                        CHANGE_CONFIRMATION_NAMESPACE,
                        restored_record_id,
                    ) or {}
                    cls._put_change_confirmation_task(
                        cls._change_confirmation_task_from_record(
                            restored_record_id,
                            restored_change
                            if isinstance(restored_change, dict)
                            else {},
                            existing=existing_task,
                            work_type=work_type,
                        )
                    )
            except Exception as exc:
                log_warning(f"变更回退后恢复截图确认任务失败: {exc}")
        completion = {
            "restored_target_record_id": restored_record_id,
            "remote_message": remote_message,
            "applied_by": requested_by,
            "applied_job_id": job_id,
            "related_remote": related_remote_result,
        }
        related_actions = {paired_undo["undo_id"]: {**completion, "restored_target_record_id": paired_target_id}} if paired_undo else {}
        if not cls.state_store.mark_notice_undo_action(
            undo_id,
            "undone",
            payload_patch=completion,
            **({"related_actions": related_actions} if related_actions else {}),
        ):
            raise PortalError("通告已恢复，但回退状态保存未完成，请继续原回退。")
        if is_repair_end and not guard["mock_external"]:
            receipt = cls.state_store.get_document(REPAIR_END_UNDO_NAMESPACE, target_record_id) or {}
            cls.state_store.put_document(REPAIR_END_UNDO_NAMESPACE, target_record_id, {
                **receipt, "state": "restored", "next_check_at": 0,
            })
        if notice_type in {NOTICE_TYPE_POWER_UP, NOTICE_TYPE_POWER_DOWN}:
            undo_action = {"start": "delete", "update": "update", "end": "undo_end", "delete": "undo_delete"}.get(action_type)
            if undo_action:
                field_config = get_field_config(notice_type)
                cls.enqueue_cabinet_notice_batch(
                    {"work_type": WORK_TYPE_POWER, "action": undo_action, "notice_type": notice_type,
                     "target_record_id": restored_record_id, "prior_record_id": str(undo.get("target_record_id") or ""),
                     "operation_id": undo_id, "cabinet": remote_fields.get(field_config.get("cabinet", ""), ""),
                     "quantity": remote_fields.get(field_config.get("quantity", ""), "")},
                    job_id=undo_id, target_record_id=restored_record_id,
                )
        event_payload = local_result.get("active_payload") if isinstance(local_result, dict) else {}
        if notice_type == "事件通告":
            from .event_priority import record_result
            restored = (event_payload or {}).get("item", event_payload or {})
            restored = restored.get("payload", restored)
            record_result(cls.state_store, {**restored, "notice_type": notice_type},
                          "delete" if action_type == "start" else "update", restored_record_id)
            if target_record_id != restored_record_id:
                record_result(cls.state_store, {"notice_type": notice_type}, "delete", target_record_id)
            cls.action_queue_event.set()
        if isinstance(event_payload, dict) and event_payload:
            cls.state_store.enqueue_outbox_event(
                "qt_action",
                {
                    "kind": "active_upsert",
                    "payload": event_payload,
                },
            )
        elif not int((local_result or {}).get("qt_event_id") or 0):
            cls.state_store.enqueue_outbox_event(
                "qt_action",
                {
                    "kind": "active_delete",
                    "payload": {
                        "active_item_id": str(undo.get("active_item_id") or ""),
                        "record_id": restored_record_id,
                        "source_record_id": str(undo.get("source_record_id") or ""),
                        "work_type": str(undo.get("work_type") or ""),
                        "notice_type": notice_type,
                    },
                },
            )
        return {
            "ok": True,
            "undo_id": undo_id,
            "record_id": restored_record_id,
            "message": remote_message,
            "related_remote": related_remote_result,
            **(local_result if isinstance(local_result, dict) else {}),
        }

    @staticmethod
    def _notice_remote_operation_request(
        prepared: dict,
        *,
        payload: NoticePayload | None = None,
    ) -> dict:
        prepared = prepared if isinstance(prepared, dict) else {}
        text = str(prepared.get("text") or prepared.get("content") or "")
        action = str(prepared.get("action") or "").strip().lower()

        def payload_value(name: str, *prepared_names: str, default: Any = "") -> Any:
            if payload is not None:
                value = getattr(payload, name, None)
                if value is not None:
                    return value
            for prepared_name in prepared_names or (name,):
                if prepared_name in prepared:
                    return prepared.get(prepared_name)
            return default

        def attachment_refs(*values: Any) -> list[str]:
            refs: list[str] = []
            for value in values:
                items = value if isinstance(value, (list, tuple)) else [value]
                for item in items:
                    if isinstance(item, str):
                        ref = item.strip()
                    elif isinstance(item, dict):
                        ref = ""
                        for key in (
                            "file_token",
                            "token",
                            "upload_id",
                            "local_image_id",
                            "sha256",
                        ):
                            candidate = str(item.get(key) or "").strip()
                            if candidate:
                                ref = (
                                    candidate
                                    if key in {"file_token", "token"}
                                    else f"{key}:{candidate}"
                                )
                                break
                    else:
                        ref = ""
                    if ref and ref not in refs:
                        refs.append(ref)
            return sorted(refs)

        file_tokens = attachment_refs(
            payload_value("file_tokens", "file_tokens", "new_file_tokens", default=[]),
            prepared.get("screenshot_upload_id"),
        )
        extra_file_tokens = attachment_refs(
            payload_value("extra_file_tokens", "extra_file_tokens", default=[]),
            prepared.get("extra_images"),
            prepared.get("site_photos"),
        )
        return {
            "action": action,
            "notice_type": str(prepared.get("notice_type") or "").strip(),
            "work_type": str(prepared.get("work_type") or "").strip(),
            "scope": str(prepared.get("scope") or "").strip(),
            "active_item_id": (
                ""
                if action == "start"
                else str(prepared.get("active_item_id") or "").strip()
            ),
            "source_record_id": str(prepared.get("source_record_id") or "").strip(),
            "target_record_id": (
                ""
                if action == "start"
                else str(
                    prepared.get("target_record_id")
                    or prepared.get("record_id")
                    or ""
                ).strip()
            ),
            "text_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
            **({'dingtalk_robot_ids':sorted(payload_value('dingtalk_robot_ids',default=[]) or [])} if payload_value('dingtalk_robot_ids',default=[]) else {}),
            "title": str(prepared.get("title") or "").strip(),
            "start_time": str(prepared.get("start_time") or "").strip(),
            "end_time": str(prepared.get("end_time") or "").strip(),
            "specialty": str(
                payload_value("specialty", "specialty") or ""
            ).strip(),
            "buildings": list(
                payload_value("buildings", "buildings", default=[]) or []
            ),
            "level": str(payload_value("level", "level") or "").strip(),
            "event_source": str(
                payload_value("event_source", "event_source", "source") or ""
            ).strip(),
            "occurrence_date": str(
                payload_value("occurrence_date", "occurrence_date", "time_str") or ""
            ).strip(),
            "response_time": str(
                payload_value(
                    "response_time",
                    "response_time",
                    "last_response_time",
                )
                or ""
            ).strip(),
            "recover": bool(
                payload_value("recover", "recover", "recover_selected", default=False)
            ),
            "transfer_to_overhaul": payload_value(
                "transfer_to_overhaul",
                "transfer_to_overhaul",
                default=None,
            ),
            "robot_group_choice": str(
                payload_value(
                    "robot_group_choice",
                    "robot_group_choice",
                    default="auto",
                )
                or "auto"
            ).strip(),
            "maintenance_cycle": str(
                payload_value("maintenance_cycle", "maintenance_cycle") or ""
            ).strip(),
            "file_tokens": file_tokens,
            "extra_file_tokens": extra_file_tokens,
            "ali_confirmation_attachments": attachment_refs(
                prepared.get("ali_confirmation_file_tokens"),
                prepared.get("ali_confirmation_images"),
            ),
        }

    @staticmethod
    def _remote_compare_value(value: Any) -> Any:
        if isinstance(value, list):
            if any(
                isinstance(item, dict) and item.get("file_token")
                for item in value
            ):
                return None
            if value and all(
                isinstance(item, dict) and "text" in item for item in value
            ):
                return "".join(
                    str(item.get("text") or "") for item in value
                ).strip()
            parts: list[Any] = []
            for item in value:
                if isinstance(item, dict):
                    if "text" in item:
                        parts.append(str(item.get("text") or "").strip())
                    elif "name" in item:
                        parts.append(str(item.get("name") or "").strip())
                    else:
                        parts.append(
                            json.dumps(
                                item,
                                ensure_ascii=False,
                                sort_keys=True,
                                default=str,
                            )
                        )
                else:
                    parts.append(item)
            return parts
        if isinstance(value, dict):
            if value.get("file_token"):
                return None
            if "text" in value:
                return str(value.get("text") or "").strip()
            return json.dumps(
                value,
                ensure_ascii=False,
                sort_keys=True,
                default=str,
            )
        if isinstance(value, str):
            return value.strip()
        return value

    @staticmethod
    def _remote_datetime_minute_keys(value: Any) -> set[str]:
        if isinstance(value, (int, float)):
            timestamp = float(value)
            if timestamp > 10_000_000_000:
                timestamp /= 1000.0
            with suppress(ValueError, OSError, OverflowError):
                return {dt.datetime.fromtimestamp(timestamp).strftime("%Y%m%d%H%M")}
        text = str(value or "")
        stripped = text.strip()
        if stripped.isdigit():
            timestamp = float(stripped)
            if timestamp > 10_000_000_000:
                timestamp /= 1000.0
            with suppress(ValueError, OSError, OverflowError):
                return {dt.datetime.fromtimestamp(timestamp).strftime("%Y%m%d%H%M")}
        keys: set[str] = set()
        for match in re.finditer(
            r"(20\d{2})\D+(\d{1,2})\D+(\d{1,2})"
            r"\D+(\d{1,2})\D+(\d{1,2})",
            text,
        ):
            try:
                parsed = dt.datetime(
                    int(match.group(1)),
                    int(match.group(2)),
                    int(match.group(3)),
                    int(match.group(4)),
                    int(match.group(5)),
                )
            except (TypeError, ValueError):
                continue
            keys.add(parsed.strftime("%Y%m%d%H%M"))
        return keys

    @classmethod
    def _remote_append_field_matches(
        cls,
        field_name: str,
        desired_value: Any,
        remote_value: Any,
    ) -> bool | None:
        append_fields = {
            str(CHANGE_NOTICE_FIELDS.get("update_time") or "").strip(),
            str(EVENT_NOTICE_FIELDS.get("progress_update") or "").strip(),
        }
        if str(field_name or "").strip() not in append_fields:
            return None
        desired_keys = cls._remote_datetime_minute_keys(desired_value)
        remote_keys = cls._remote_datetime_minute_keys(remote_value)
        if desired_keys:
            return desired_keys.issubset(remote_keys)
        desired_text = re.sub(r"^\s*\d+\s*[、.．]\s*", "", str(desired_value or ""))
        desired_text = re.sub(r"\s+", "", desired_text)
        remote_text = re.sub(r"\s+", "", str(remote_value or ""))
        return bool(desired_text and desired_text in remote_text)

    @staticmethod
    def _remote_values_equal(desired_value: Any, remote_value: Any) -> bool:
        if isinstance(desired_value, list) and isinstance(remote_value, list):
            desired_items = sorted(str(item or "").strip() for item in desired_value)
            remote_items = sorted(str(item or "").strip() for item in remote_value)
            return desired_items == remote_items
        if isinstance(desired_value, list) and len(desired_value) == 1:
            return str(desired_value[0] or "").strip() == str(
                remote_value or ""
            ).strip()
        if isinstance(remote_value, list) and len(remote_value) == 1:
            return str(desired_value or "").strip() == str(
                remote_value[0] or ""
            ).strip()
        return desired_value == remote_value

    @classmethod
    def _remote_record_matches_prepared(
        cls, prepared: dict, query_result: dict
    ) -> bool:
        notice_type = str(prepared.get("notice_type") or "").strip()
        action = str(prepared.get("action") or "").strip().lower()
        remote_fields = (
            query_result.get("fields")
            if isinstance(query_result, dict)
            and isinstance(query_result.get("fields"), dict)
            else {}
        )
        if not notice_type or not remote_fields:
            return False
        try:
            handler = get_notice_handler(notice_type)
            payload = cls._prepared_to_notice_payload(prepared)
            desired_fields = (
                handler.build_create_fields(payload)
                if action == "start"
                else handler.build_update_fields(payload)
            )
        except Exception:
            return False
        if action == 'end':
            # Two matching descriptive fields alone cannot establish that an
            # end operation actually succeeded. Require its end marker too.
            from upload_event_module.config import get_field_config
            try:field_config = get_field_config(notice_type)
            except Exception:return False
            markers = [str(field_config.get(key) or '').strip() for key in ('actual_end','end_time')]
            markers = [key for key in markers if key and key in (desired_fields or {}) and desired_fields[key] not in (None, '', [], {})]
            if not markers or not any(key in remote_fields and cls._remote_values_equal(
                    cls._remote_compare_value(desired_fields[key]), cls._remote_compare_value(remote_fields[key])) for key in markers):
                return False
        compared = 0
        for field_name, desired_value in (desired_fields or {}).items():
            normalized_desired = cls._remote_compare_value(desired_value)
            if normalized_desired in (None, "", [], {}):
                continue
            if field_name not in remote_fields:
                continue
            normalized_remote = cls._remote_compare_value(
                remote_fields.get(field_name)
            )
            append_match = cls._remote_append_field_matches(
                field_name,
                normalized_desired,
                normalized_remote,
            )
            if append_match is not None:
                if not append_match:
                    return False
                compared += 1
                continue
            if not cls._remote_values_equal(
                normalized_desired,
                normalized_remote,
            ):
                return False
            compared += 1
        return compared >= 2

    @staticmethod
    def _remote_operation_outcome_uncertain(operation: dict) -> bool:
        saved = (operation or {}).get('result') or {}
        if (saved.get('message_first') and operation.get('operation_type') == 'start'
                and not operation.get('target_record_id')
                and not any(saved.get(key) for key in ('create_fields', 'create_client_token', 'created_record_id', 'record_id', 'written_fields'))):
            # This path always checkpoints the create before HTTP submission.
            # Message receipts alone do not mean a record write was attempted.
            return False
        status = str((operation or {}).get("status") or "").strip().lower()
        if status == "executing":
            return True
        if status != "failed":
            return False
        error = str((operation or {}).get("error") or "").strip().lower()
        if not error:
            return True
        uncertain_markers = (
            "timeout",
            "timed out",
            "超时",
            "connection",
            "network",
            "handshake",
            "连接",
            "网络",
            "ssl",
            "eof",
            "reset",
            "502",
            "503",
            "504",
        )
        return any(marker in error for marker in uncertain_markers)

    @classmethod
    def _find_replayed_start_target(
        cls,
        prepared: dict,
        notice_type: str,
    ) -> tuple[str, str]:
        prepared = cls._enrich_prepared_notice_lookup_fields(prepared)
        title = str(prepared.get("title") or "").strip()
        if not title:
            return "", "开始通告重放时缺少标题，无法安全核对远端记录。"
        work_type = str(prepared.get("work_type") or "").strip()
        if not work_type:
            work_type = cls._notice_work_type_from_notice_type(notice_type)
        try:
            result = cls.service.lookup_notice_target_candidates(
                work_type=work_type,
                scope=str(prepared.get("scope") or "ALL").strip() or "ALL",
                title=title,
                start_time=str(prepared.get("start_time") or ""),
                end_time=str(prepared.get("end_time") or ""),
                action="start",
                content=str(prepared.get("content") or ""),
                reason=str(prepared.get("reason") or ""),
                impact=str(prepared.get("impact") or ""),
                progress=str(prepared.get("progress") or ""),
                text=str(prepared.get("text") or ""),
                limit=80,
            )
        except Exception as exc:
            return "", f"开始通告远端结果核对失败：{exc}"
        matched_ids: list[str] = []
        query_errors: list[str] = []
        for candidate in result.get("candidates") or []:
            if not isinstance(candidate, dict):
                continue
            record_id = cls._candidate_target_record_id(candidate)
            if not record_id or record_id in matched_ids:
                continue
            ok_query, query_result = query_record_by_id(record_id, notice_type)
            if not ok_query or not isinstance(query_result, dict):
                query_errors.append(str(query_result or record_id))
                continue
            if cls._remote_record_matches_prepared(prepared, query_result):
                matched_ids.append(record_id)
        if len(matched_ids) == 1:
            return matched_ids[0], ""
        if len(matched_ids) > 1:
            return (
                "",
                "开始通告远端结果存在多条完全匹配记录，"
                "已停止自动重写，避免重复创建。",
            )
        if query_errors:
            return "", f"开始通告候选记录核对失败：{query_errors[0]}"
        if bool(result.get("limited")):
            return (
                "",
                "开始通告候选记录超过安全核对范围，"
                "已停止自动重写，避免重复创建。",
            )
        return "", ""

    @classmethod
    def _reconcile_notice_remote_intent(
        cls, prepared: dict, operation: dict
    ) -> tuple[bool, str, str, bool]:
        notice_type = str(prepared.get("notice_type") or "").strip()
        action = str(prepared.get("action") or "").strip().lower()
        outcome_uncertain = cls._remote_operation_outcome_uncertain(operation)
        target_record_id = str(
            operation.get("target_record_id")
            or prepared.get("target_record_id")
            or (prepared.get("record_id") if action != "start" else "")
            or ""
        ).strip()
        if action == "start" and (
            is_local_record_id(target_record_id)
            or target_record_id in {
                canonical_source_record_id(prepared),
                canonical_source_record_id(operation.get("request")),
            }
        ):
            target_record_id = ""
        if action == "start" and not target_record_id:
            target_record_id = cls._existing_target_for_prepared_start(
                prepared,
                notice_type,
            )
            if not target_record_id and outcome_uncertain:
                target_record_id, replay_error = cls._find_replayed_start_target(
                    prepared,
                    notice_type,
                )
                if replay_error:
                    return False, "", replay_error, True
                saved = operation.get('result') or {}
                if (not target_record_id and saved.get('message_first')
                        and isinstance(saved.get('create_fields'), dict) and saved['create_fields']
                        and saved.get('create_client_token')):
                    # Replay the exact accepted create with its persisted
                    # idempotency token. No new token or rebuilt fields.
                    from upload_event_module.services.feishu_service import create_bitable_record_fields
                    guard = external_real_write_guard()
                    if not guard.get('real_write_allowed'):
                        return False, '', str(guard.get('reason') or '后台补传暂未获准。'), True
                    cls._check_current_notice_actor()
                    ok, replay = create_bitable_record_fields(notice_type, saved['create_fields'],
                        client_token=saved['create_client_token'], audit_action='通告后台补传')
                    if not ok:
                        return False, '', str(replay), True
                    target_record_id = str(replay or '').strip()
                    if target_record_id:
                        cls._mark_notice_remote_operation(operation['operation_id'], status='executing',
                            target_record_id=target_record_id, result={'created_record_id': target_record_id})
                if not target_record_id:
                    return (
                        False,
                        "",
                        "开始通告的远端写入结果暂时无法确认，"
                        "已停止自动重写，避免重复创建；请稍后重试。",
                        True,
                    )
        if not target_record_id or is_local_record_id(target_record_id):
            return False, "", "", False
        guard = external_real_write_guard()
        if guard.get("mock_external"):
            return True, target_record_id, "测试环境已确认远端写入。", False
        ok_query, query_result = query_record_by_id(
            target_record_id,
            notice_type,
        )
        if not ok_query or not isinstance(query_result, dict):
            return (
                False,
                "",
                str(query_result or ""),
                outcome_uncertain,
            )
        if not cls._remote_record_matches_prepared(prepared, query_result):
            return (
                False,
                "",
                "远端记录存在，但内容尚未达到本次操作目标。",
                False,
            )
        prepared["record_version"] = str(
            query_result.get("record_version") or ""
        ).strip()
        prepared["remote_last_modified_time"] = str(
            query_result.get("last_modified_time") or ""
        ).strip()
        return (
            True,
            target_record_id,
            "已核对远端记录，本次操作不再重复提交。",
            False,
        )

    @classmethod
    def _replacement_start_target(
        cls, prepared: dict, notice_type: str, original_id: str,
        *, latest_payload: NoticePayload | None = None,
    ) -> str:
        from upload_event_module.services.feishu_service import (
            create_bitable_record_fields, _notice_create_client_token, _filter_missing_optional_fields,
        )
        operation = cls._get_notice_remote_operation(original_id) or {}
        saved = operation.get("result") or {}
        source_id = canonical_source_record_id(operation.get("request"))
        # Older start attempts incorrectly stored their plan ID as a created target.
        target = next((str(value).strip() for value in (
            saved.get("created_record_id"), operation.get("target_record_id"), saved.get("record_id")
        ) if value and not is_local_record_id(str(value)) and str(value).strip() != source_id), "")
        fields, token = saved.get("create_fields"), saved.get("create_client_token")
        if not target or is_local_record_id(target):
            if not isinstance(fields, dict) or not fields:
                original_payload = saved.get("robot_payload")
                if not isinstance(original_payload, dict) or not original_payload.get("text"):
                    # These legacy errors occur before any target write. Unknown
                    # outcomes still need their original frozen create evidence.
                    validation_failed = saved.get("start_validation_failed") is True or (
                        source_id and operation.get("error") in START_TARGET_VALIDATION_ERRORS
                    )
                    no_create = not any(key in saved for key in (
                        "create_fields", "create_client_token", "robot_payload", "written_fields", "record_id",
                    ))
                    if (operation.get("status") not in {"failed", "superseded"}
                            or not validation_failed or not no_create
                            or latest_payload is None or not latest_payload.text):
                        raise PortalError("原创建内容缺失，无法安全核验；请核对原任务的目标记录后继续，勿重复新增。")
                    original_payload = copy.deepcopy(latest_payload)
                else:
                    original_payload = NoticePayload(**original_payload)
                handler = get_notice_handler(notice_type)
                fields = _filter_missing_optional_fields(notice_type, handler.build_create_fields(original_payload))
                original_payload.operation_id = original_id
                token = _notice_create_client_token(original_payload, notice_type, handler.get_table_id(config))
            if not token:
                raise PortalError("原创建标识缺失，未重复创建通告。")
            # Reuse the exact original create, then write the latest fields by ID.
            # A lost create response must never mint a second client_token.
            cls._mark_notice_remote_operation(original_id, status=operation.get("status") or "failed",
                result={"create_fields": fields, "create_client_token": token})
            cls._check_current_notice_actor()
            ok, result = create_bitable_record_fields(notice_type, fields, client_token=token)
            if not ok:
                raise PortalError(str(result or "原创建结果尚未取得。"))
            target = str(result or "")
        if not target or is_local_record_id(target):
            raise PortalError("未取得有效的通告记录 ID。")
        cls._mark_notice_remote_operation(original_id, status="superseded", target_record_id=target,
            result={"created_record_id": target, "robot_delivery_state": "superseded",
                    "superseded_by_operation_id": prepared.get("_remote_operation_id", "")})
        cls._mark_notice_remote_operation(str(prepared.get("_remote_operation_id") or ""), status="executing",
            target_record_id=target, result={"created_record_id": target})
        return target

    @classmethod
    def _execute_backend_prepared_upload(
        cls, prepared: dict, *, on_target_verified=None, read_locked_target=None, check_target_lock=None
    ) -> tuple[bool, str, str]:
        prepared = prepared if isinstance(prepared, dict) else {}
        notice_type = str(prepared.get("notice_type") or "").strip()
        action = str(prepared.get("action") or "").strip().lower()
        if not notice_type or action not in {"start", "update", "end"}:
            return False, "后端上传缺少必要字段。", ""
        from upload_event_module.services.notice_cycle_warnings import maintenance_cycle_error
        cycle_error = maintenance_cycle_error(notice_type, prepared.get('maintenance_cycle'), prepared.get('text'))
        if cycle_error:
            return False, cycle_error, ""
        needs_remote_site_photo = (
            action == "end"
            and cls._end_site_photo_required(notice_type)
            and not cls._has_cumulative_site_photo_for_notice(prepared, notice_type)
        )
        guard = external_real_write_guard()
        if guard["mock_external"]:
            if needs_remote_site_photo:
                return False, "结束通告前必须添加至少一张现场照片。", ""
            job_id = str(prepared.get("job_id") or "").strip() or "mock"
            record_id = (
                str(prepared.get("target_record_id") or "").strip()
                or f"mock_backend_{job_id[:12]}"
            )
            return True, record_id, record_id
        if not guard["real_write_allowed"]:
            return False, str(guard["reason"] or "真实外部写入未确认。"), ""
        work_order_notice = notice_type in {
            NOTICE_TYPE_MAINTENANCE,
            NOTICE_TYPE_POLLING,
            NOTICE_TYPE_ADJUST,
        }
        # Only the server-generated archive copy carries this role.
        maintenance_mirror = (
            notice_type == NOTICE_TYPE_MAINTENANCE
            and prepared.get("paired_target_role") == "maintenance_mirror"
        )
        work_order_fields = cls._work_order_field_config(prepared)
        work_order_label = cls._work_order_label(prepared)
        if action == "start":
            ali_required, ali_error = cls._notice_ali_confirmation(
                notice_type, action, prepared, bool(prepared.get("ali_confirmation_images")),
                maintenance_mirror=maintenance_mirror,
            )
            if ali_error:
                return False, ali_error, ""
            if notice_type == NOTICE_TYPE_MAINTENANCE:
                prepared["ali_confirmation_required"] = ali_required
            replacement = str(prepared.get("replacement_create_operation_id") or "")
            verified_records = {}
            if prepared.get("_remote_operation_id"):
                cls._mark_notice_remote_operation(prepared["_remote_operation_id"],
                    status="executing", result={"start_validation_failed": False})
            try:
                if replacement:
                    existing_target = ""
                elif on_target_verified is not None:
                    existing_target = cls._existing_target_for_prepared_start(
                        prepared, notice_type, verified_records=verified_records,
                    )
                else:
                    existing_target = cls._existing_target_for_prepared_start(prepared, notice_type)
            except PortalError as exc:
                if prepared.get("_remote_operation_id") and str(exc) in START_TARGET_VALIDATION_ERRORS:
                    cls._mark_notice_remote_operation(prepared["_remote_operation_id"],
                        status="executing", result={"start_validation_failed": True})
                raise
            if on_target_verified is not None and on_target_verified(None) is False:
                return False, "等待事件结束后继续办理", existing_target
            if existing_target:
                if cls._has_extra_images_payload(prepared):
                    existing_image_record = verified_records.get(existing_target)
                    ok_existing_images = existing_image_record is not None
                    if not ok_existing_images:
                        ok_existing_images, existing_image_record = query_record_by_id(existing_target, notice_type)
                    if not ok_existing_images or not isinstance(
                        existing_image_record, dict
                    ):
                        return (
                            False,
                            str(existing_image_record or "目标记录读取失败。"),
                            existing_target,
                        )
                    existing_image_fields = cls._change_confirmation_fields(
                        existing_image_record
                    )
                    existing_tokens, existing_site_tokens, _response_time = (
                        cls._existing_tokens_for_notice_type(
                            notice_type, existing_image_fields
                        )
                    )
                    images_ok, images_error, image_tokens, site_tokens = (
                        cls._upload_extra_images_for_notice(
                            prepared, notice_type
                        )
                    )
                    if not images_ok:
                        return (
                            False,
                            images_error or "现场照片上传失败。",
                            existing_target,
                        )
                    field_config = get_field_config(notice_type)
                    field_key = (
                        "site_images"
                        if cls._notice_supports_site_image_field(notice_type)
                        else "notice_images"
                    )
                    final_tokens = list(
                        dict.fromkeys(
                            (
                                existing_site_tokens + site_tokens
                                if field_key == "site_images"
                                else existing_tokens + image_tokens
                            )
                        )
                    )
                    field_name = str(field_config.get(field_key) or "").strip()
                    if final_tokens and not field_name:
                        return False, "目标表未配置现场图片字段。", existing_target
                    if final_tokens:
                        ok_patch, patch_result = update_bitable_record_fields(
                            existing_target,
                            notice_type,
                            {
                                field_name: [
                                    {"file_token": token}
                                    for token in final_tokens
                                ]
                            },
                        )
                        if not ok_patch:
                            return (
                                False,
                                str(patch_result or "现场照片写入失败。"),
                                existing_target,
                            )
                        verified_images = False
                        for attempt in range(3):
                            ok_verify, verify_record = query_record_by_id(
                                existing_target, notice_type
                            )
                            verify_fields = cls._change_confirmation_fields(
                                verify_record
                            )
                            verify_tokens = cls._change_confirmation_attachment_tokens(
                                verify_fields.get(field_name)
                            )
                            if ok_verify and set(final_tokens).issubset(
                                verify_tokens
                            ):
                                verified_images = True
                                break
                            if attempt < 2:
                                time.sleep(0.2 * (attempt + 1))
                        if not verified_images:
                            return (
                                False,
                                "现场照片已提交，但目标表尚未确认写入。",
                                existing_target,
                            )
                    cls._mark_local_notice_images_target_written(
                        prepared, kinds=("site",)
                    )
                ali_ok, ali_error, ali_tokens, ali_upload_ids = (
                    cls._upload_change_confirmation_images(prepared)
                )
                if not ali_ok:
                    return False, ali_error or "阿里确认截图上传失败。", existing_target
                if ali_tokens:
                    ok_existing, existing_record = query_record_by_id(
                        existing_target,
                        notice_type,
                    )
                    if not ok_existing or not isinstance(existing_record, dict):
                        return False, str(existing_record or "目标通告读取失败。"), existing_target
                    existing_ali_tokens = cls._change_confirmation_attachment_tokens(
                        cls._change_confirmation_fields(existing_record).get(
                            ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"]
                        )
                    )
                    expected_ali_tokens = cls._merge_change_confirmation_tokens(
                        existing_ali_tokens,
                        ali_tokens,
                    )
                    if expected_ali_tokens != existing_ali_tokens:
                        ok_patch, patch_result = update_bitable_record_fields(
                            existing_target,
                            notice_type,
                            {
                                ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"]: [
                                    {"file_token": token}
                                    for token in expected_ali_tokens
                                ],
                                ALI_CONFIRMATION_FIELDS["h_confirmation"]: False,
                            },
                        )
                        if not ok_patch:
                            return False, str(patch_result or "阿里确认截图写入失败。"), existing_target
                        verified, _verify_result = (
                            cls._verify_change_confirmation_remote_fields(
                                existing_target,
                                notice_type,
                                expected_ali_tokens,
                            )
                        )
                        if not verified:
                            prepared["ali_confirmation_remote_pending"] = True
                    prepared["ali_confirmation_file_tokens"] = list(
                        expected_ali_tokens
                    )
                    prepared["ali_confirmation_expected_tokens"] = list(
                        expected_ali_tokens
                    )
                    for upload_id in ali_upload_ids:
                        cls.state_store.mark_notice_upload_attachment_used(upload_id)
                if (
                    work_order_notice
                    and prepared.get("polling_work_order_required")
                ):
                    work_order_patch = {
                        work_order_fields["work_order_required"]: True,
                        work_order_fields["work_order_operator"]: str(
                            prepared.get("polling_operator_name") or ""
                        ).strip(),
                        work_order_fields["work_order_reviewer"]: str(
                            prepared.get("polling_reviewer_name") or ""
                        ).strip(),
                    }
                    ok_patch, patch_result = update_bitable_record_fields(
                        existing_target,
                        notice_type,
                        work_order_patch,
                    )
                    if not ok_patch:
                        return (
                            False,
                            str(patch_result or f"{work_order_label}工单人员写入失败。"),
                            existing_target,
                        )
                    verified_work_order = False
                    for attempt in range(3):
                        ok_verify, verify_record = query_record_by_id(
                            existing_target, notice_type
                        )
                        verify_fields = cls._change_confirmation_fields(
                            verify_record
                        )
                        if (
                            ok_verify
                            and cls._polling_work_order_remote_fields_match(
                                verify_fields, prepared
                            )
                        ):
                            verified_work_order = True
                            break
                        if attempt < 2:
                            time.sleep(0.2 * (attempt + 1))
                    if not verified_work_order:
                        return (
                            False,
                            f"{work_order_label}工单人员已提交，但目标表尚未确认写入。",
                            existing_target,
                        )
                elif (
                    work_order_notice
                    and prepared.get("polling_work_order_exempt")
                ):
                    cleared_work_order_fields = {
                        work_order_fields["work_order_required"]: False,
                        work_order_fields["work_order_operator"]: "",
                        work_order_fields["work_order_reviewer"]: "",
                    }
                    ok_patch, patch_result = update_bitable_record_fields(
                        existing_target,
                        notice_type,
                        cleared_work_order_fields,
                    )
                    if not ok_patch:
                        return (
                            False,
                            str(patch_result or "轮巡工单标记清除失败。"),
                            existing_target,
                        )
                    cleared_verified = False
                    for attempt in range(3):
                        ok_verify, verify_record = query_record_by_id(
                            existing_target, notice_type
                        )
                        verify_fields = cls._change_confirmation_fields(
                            verify_record
                        )
                        if (
                            ok_verify
                            and not cls._change_confirmation_checked(
                                verify_fields.get(
                                    work_order_fields["work_order_required"]
                                )
                            )
                            and not str(
                                verify_fields.get(
                                    work_order_fields["work_order_operator"]
                                )
                                or ""
                            ).strip()
                            and not str(
                                verify_fields.get(
                                    work_order_fields["work_order_reviewer"]
                                )
                                or ""
                            ).strip()
                        ):
                            cleared_verified = True
                            break
                        if attempt < 2:
                            time.sleep(0.2 * (attempt + 1))
                    if not cleared_verified:
                        return (
                            False,
                            f"{work_order_label}工单标记已提交，但目标表尚未确认清除。",
                            existing_target,
                        )
                    try:
                        cls.polling_work_orders().cancel_group(
                            existing_target,
                            reason="work_order_exempt",
                        )
                    except PortalNotFoundError:
                        pass
                    except Exception as exc:
                        return (
                            False,
                            f"目标表工单标记已清除，但本地工单停止失败：{exc}",
                            existing_target,
                        )
                start_undo_id = str(
                    prepared.get("undo_checkpoint_id") or ""
                ).strip()
                if not start_undo_id:
                    start_undo_id = cls._create_backend_undo_checkpoint(
                        "start",
                        prepared,
                        remote_missing=True,
                        job_id=str(prepared.get("job_id") or ""),
                    )
                    if start_undo_id:
                        prepared["undo_checkpoint_id"] = start_undo_id
                prepared["target_record_id"] = existing_target
                if start_undo_id and not cls.state_store.bind_notice_undo_target(
                    start_undo_id, existing_target
                ):
                    return False, "开始通告已存在，但回退记录绑定失败。", existing_target
                cls._mark_local_notice_images_target_written(
                    prepared,
                    kinds=("ali",),
                )
                return True, existing_target, existing_target
            images_ok, images_error, image_file_tokens, image_extra_file_tokens = (
                cls._upload_extra_images_for_notice(prepared, notice_type)
            )
            if not images_ok:
                return False, images_error or "现场照片上传失败。", ""
            ali_ok, ali_error, ali_tokens, ali_upload_ids = (
                cls._upload_change_confirmation_images(prepared)
            )
            if not ali_ok:
                return False, ali_error or "阿里确认截图上传失败。", ""
            start_undo_id = str(prepared.get("undo_checkpoint_id") or "").strip()
            if not start_undo_id:
                start_undo_id = cls._create_backend_undo_checkpoint(
                    "start",
                    prepared,
                    remote_missing=True,
                    job_id=str(prepared.get("job_id") or ""),
                )
                if start_undo_id:
                    prepared["undo_checkpoint_id"] = start_undo_id
            payload = cls._prepared_to_notice_payload(
                prepared,
                file_tokens=image_file_tokens,
                extra_file_tokens=image_extra_file_tokens,
                ali_confirmation_file_tokens=ali_tokens,
            )
            remote_operation_id = str(prepared.get("_remote_operation_id") or "")
            cls._stage_notice_robot_delivery(remote_operation_id, notice_type, payload)
            if remote_operation_id:
                payload._clipflow_create_checkpoint = lambda fields, token: cls._mark_notice_remote_operation(
                    remote_operation_id, status="executing", result={"create_fields": fields, "create_client_token": token})
            if replacement:
                target = cls._replacement_start_target(prepared, notice_type, replacement, latest_payload=payload)
                cls._check_current_notice_actor()
                ok, result = create_bitable_record_by_payload(notice_type, payload, target_record_id=target)
            else:
                cls._check_current_notice_actor()
                ok, result = create_bitable_record_by_payload(notice_type, payload)
            record_id = str(result or "").strip() if ok else ""
            if ok and record_id and remote_operation_id:
                reuse_checkpoint = on_target_verified is not None and notice_type != "事件通告"
                cls._mark_notice_remote_operation(remote_operation_id, status="remote_written",
                    target_record_id=record_id, observed_record_version="" if reuse_checkpoint else None,
                    result={"record_id": record_id, "written_fields": dict(getattr(payload, "_clipflow_written_fields", {}) or {}),
                            **({"undo_checkpoint_id": start_undo_id} if start_undo_id else {}),
                            **({"message": str(result or "")} if reuse_checkpoint else {})})
                if reuse_checkpoint:
                    prepared["_backend_write_checkpoint"] = (remote_operation_id, record_id)
            if not ok and start_undo_id:
                cls.state_store.mark_notice_undo_action(
                    start_undo_id,
                    "failed",
                    error=str(result or "多维创建失败。"),
                )
            if ok and not record_id:
                if start_undo_id:
                    cls.state_store.mark_notice_undo_action(
                        start_undo_id,
                        "failed",
                        error="多维创建未返回 record_id。",
                    )
                return False, "多维创建未返回 record_id，已阻止标记上传成功。", ""
            if ok and record_id:
                prepared["target_record_id"] = record_id
                if start_undo_id and not cls.state_store.bind_notice_undo_target(
                    start_undo_id, record_id
                ):
                    return False, "开始通告已创建，但回退记录绑定失败。", record_id
                prepared["ali_confirmation_file_tokens"] = list(ali_tokens)
                prepared["ali_confirmation_expected_tokens"] = list(ali_tokens)
                for upload_id in ali_upload_ids:
                    cls.state_store.mark_notice_upload_attachment_used(upload_id)
                if notice_type == "事件通告":
                    ok_created, created_result = query_record_by_id(record_id, notice_type)
                    if ok_created and isinstance(created_result, dict):
                        prepared["record_version"] = str(
                            created_result.get("record_version") or ""
                        ).strip()
                        prepared["remote_last_modified_time"] = str(
                            created_result.get("last_modified_time") or ""
                        ).strip()
                else:
                    cls._rebase_remote_record_version(prepared, "")
                if ali_tokens and notice_type == "事件通告":
                    verified, _verified_record = (
                        cls._verify_change_confirmation_remote_fields(
                            record_id,
                            notice_type,
                            ali_tokens,
                        )
                    )
                    prepared["ali_confirmation_remote_pending"] = not verified
                elif ali_tokens:
                    prepared["ali_confirmation_remote_pending"] = True
                cls._mark_local_notice_images_target_written(prepared)
            return bool(ok), str(result or ""), record_id

        record_id = str(
            prepared.get("target_record_id")
            or prepared.get("record_id")
            or ""
        ).strip()
        if not record_id:
            return False, "缺少目标多维 record_id。", ""
        if read_locked_target is not None:
            target_read_at, (ok_query, query_result) = read_locked_target()
        else:
            ok_query, query_result = query_record_by_id(record_id, notice_type)
            target_read_at = time.monotonic()
        if (not ok_query and notice_type != "事件通告" and on_target_verified is None
                and cls._remote_record_not_found(query_result)):
            rebound_record_id, rebound_error = cls._rebind_missing_target_record(
                prepared,
                stale_record_id=record_id,
            )
            if rebound_record_id:
                record_id = rebound_record_id
                prepared["target_record_id"] = record_id
                prepared["record_id"] = record_id
                cls._rebase_remote_record_version(prepared, "")
                ok_query, query_result = query_record_by_id(record_id, notice_type)
            elif rebound_error:
                return False, rebound_error, record_id
        if not ok_query:
            return False, f"查询失败: {query_result}", record_id
        current_record_version = str(
            (query_result or {}).get("record_version") or ""
        ).strip()
        expected_record_version = cls._expected_remote_record_version(prepared)
        if (
            expected_record_version
            and current_record_version
            and expected_record_version != current_record_version
        ):
            return (
                False,
                "目标多维记录已被其他用户修改，请刷新后重新提交。",
                record_id,
            )
        cls._rebase_remote_record_version(
            prepared,
            current_record_version or expected_record_version,
        )
        fields = query_result.get("fields", {}) if isinstance(query_result, dict) else {}
        if notice_type == "事件通告" and action in {"update", "end"}:
            event_error = cls._event_followup_target_error(prepared, record_id, fields)
            if event_error:
                return False, event_error, record_id
        # Hidden maintenance mirrors may have remote photos but no local projection.
        existing_tokens, existing_extra_tokens, existing_response_time = (
            cls._existing_tokens_for_notice_type(notice_type, fields)
        )
        if needs_remote_site_photo and not existing_extra_tokens:
            return False, "结束通告前必须添加至少一张现场照片。", record_id
        if action == "end" and work_order_notice:
            end_error = cls._work_order_end_error(
                target_record_id=record_id,
                work_type=str(prepared.get("work_type") or "").strip(),
                fields=fields,
            )
            if end_error:
                return False, end_error, record_id
        ali_required, ali_error = cls._notice_ali_confirmation(
            notice_type, action, prepared, bool(prepared.get("ali_confirmation_images")), fields,
            maintenance_mirror=maintenance_mirror,
        )
        if ali_error:
            return False, ali_error, record_id
        if notice_type == NOTICE_TYPE_MAINTENANCE:
            prepared["ali_confirmation_required"] = ali_required
        if (
            prepared.get("web_today_screenshot_required")
            and prepared.get("ali_confirmation_source") == "standalone"
        ):
            expected_fingerprint = str(
                prepared.get("ali_confirmation_screenshot_fingerprint") or ""
            ).strip()
            actual_fingerprint = cls._change_confirmation_fingerprint(
                fields.get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"])
            )
            if not expected_fingerprint or actual_fingerprint != expected_fingerprint:
                return (
                    False,
                    "本次阿里确认截图已被替换或删除，请重新上传后再发送。",
                    record_id,
                )
        if notice_type == NOTICE_TYPE_REPAIR and not external_real_write_guard()["mock_external"]:
            cls.service.verify_repair_notice_before_write(prepared, record_id, action=action)
        if check_target_lock is not None:
            check_target_lock()
        if on_target_verified is not None and on_target_verified(query_result) is False:
            return False, "等待事件结束后继续办理", record_id
        checkpoint_id = cls._create_backend_undo_checkpoint(
            "end" if action == "end" else "update",
            {
                **prepared,
                "target_record_id": record_id,
            },
            remote_fields=fields,
            remote_missing=False,
            job_id=str(prepared.get("job_id") or ""),
        )
        images_ok, images_error, image_file_tokens, image_extra_file_tokens = (
            cls._upload_extra_images_for_notice(prepared, notice_type)
        )
        if not images_ok:
            return False, images_error or "现场照片上传失败。", record_id
        ali_ok, ali_error, ali_tokens, ali_upload_ids = (
            cls._upload_change_confirmation_images(prepared)
        )
        if (
            not ali_ok
            and "已过期或不存在" in str(ali_error or "")
            and ali_required
            and cls._change_confirmation_attachment_count(
                fields.get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"])
            )
        ):
            prepared["ali_confirmation_images"] = []
            ali_ok, ali_error, ali_tokens, ali_upload_ids = True, "", [], []
        if not ali_ok:
            return False, ali_error or "阿里确认截图上传失败。", record_id
        if ali_tokens:
            prepared["ali_confirmation_expected_tokens"] = list(ali_tokens)
            prepared["ali_confirmation_remote_pending"] = True
            try:
                if check_target_lock is not None:
                    check_target_lock()
                cls._repair_pending_change_confirmation_remote_fields(
                    prepared,
                    target_record_id=record_id,
                )
            except Exception as exc:
                return False, str(exc or "阿里确认截图写入失败。"), record_id
            for upload_id in ali_upload_ids:
                cls.state_store.mark_notice_upload_attachment_used(upload_id)
        payload = cls._prepared_to_notice_payload(
            prepared,
            file_tokens=image_file_tokens,
            extra_file_tokens=image_extra_file_tokens,
            existing_file_tokens=existing_tokens,
            existing_extra_file_tokens=existing_extra_tokens,
            existing_response_time=existing_response_time if action == "update" else "",
        )
        if maintenance_mirror:
            payload._clipflow_maintenance_mirror = True
        remote_operation_id = str(prepared.get("_remote_operation_id") or "")
        cls._stage_notice_robot_delivery(remote_operation_id, notice_type, payload)
        cls._check_current_notice_actor()
        if check_target_lock is not None:
            payload._clipflow_write_guard = check_target_lock
            if action == "end" and not ali_tokens and (ali_required or notice_type == NOTICE_TYPE_MAINTENANCE):
                payload._clipflow_locked_target = query_result
                payload._clipflow_locked_target_until = target_read_at + .5
        ok, result = update_bitable_record_by_payload(record_id, notice_type, payload)
        if ok:
            written = dict(getattr(payload, "_clipflow_written_fields", {}) or {})
            if written:
                prepared["_accepted_target_fields"] = {**fields, **written}
                prepared["_accepted_target_at"] = time.time()
                if checkpoint_id:
                    cls.state_store.mark_notice_undo_action(
                        checkpoint_id, "available", payload_patch={"target_written_fields": written},
                    )
            if remote_operation_id:
                reuse_checkpoint = on_target_verified is not None and notice_type != "事件通告"
                cls._mark_notice_remote_operation(remote_operation_id, status="remote_written",
                    target_record_id=record_id, observed_record_version="" if reuse_checkpoint else None,
                    result={"record_id": record_id, "written_fields": written,
                            **({"undo_checkpoint_id": checkpoint_id} if checkpoint_id else {}),
                            **({"message": str(result or "")} if reuse_checkpoint else {})})
                if reuse_checkpoint:
                    prepared["_backend_write_checkpoint"] = (remote_operation_id, record_id)
            cls._mark_local_notice_images_target_written(prepared)
        if not ok and checkpoint_id:
            cls.state_store.mark_notice_undo_action(
                checkpoint_id,
                "failed",
                error=str(result or "多维更新失败。"),
            )
        if ok:
            # The next write reads a fresh version; no extra GET is needed here.
            cls._rebase_remote_record_version(prepared, "")
        return bool(ok), str(result or ""), record_id

    @classmethod
    def _execute_durable_prepared_upload(
        cls,
        prepared: dict,
        *,
        operation_id: str,
        operation_type: str,
    ) -> tuple[bool, str, str]:
        prepared = prepared if isinstance(prepared, dict) else {}
        operation_id = str(operation_id or "").strip()
        if not operation_id:
            return False, "远端写入缺少操作编号。", ""
        prepared["_remote_operation_id"] = operation_id
        target_record_id = str(
            prepared.get("target_record_id")
            or (
                prepared.get("record_id")
                if str(prepared.get("action") or "").strip().lower() != "start"
                else ""
            )
            or ""
        ).strip()
        lock_key, lock_owner, lock_error = cls._acquire_event_operation_lock(
            prepared,
            action_type=operation_type,
            target_record_id=target_record_id,
            record_id=target_record_id,
        )
        if lock_error:
            return False, lock_error, target_record_id
        try:
            operation = cls._begin_notice_remote_operation(
                operation_id=operation_id,
                operation_type=operation_type,
                lock_key=lock_key,
                request=cls._notice_remote_operation_request(prepared),
                target_record_id=target_record_id,
                expected_record_version=cls._expected_remote_record_version(
                    prepared
                ),
            )
            if operation.get("conflict"):
                return (
                    False,
                    str(operation.get("message") or "远端操作编号冲突。"),
                    target_record_id,
                )
            if str(prepared.get('action') or '') == 'end':
                cls._stage_source_end_sync(prepared, target_record_id, str(prepared.get('notice_type') or ''), awaiting_target=True)
            operation_status = str(operation.get("status") or "")
            operation_result = (
                operation.get("result")
                if isinstance(operation.get("result"), dict)
                else {}
            )
            operation_record_id = str(
                operation.get("target_record_id")
                or operation_result.get("record_id")
                or target_record_id
                or ""
            ).strip()
            if operation_status in {"remote_written", "completed"}:
                return (
                    True,
                    str(
                        operation_result.get("message")
                        or operation_record_id
                        or "远端写入已完成。"
                    ),
                    operation_record_id,
                )
            if not operation.get("created"):
                (
                    reconciled,
                    reconciled_record_id,
                    reconciled_message,
                    reconcile_blocked,
                ) = (
                    cls._reconcile_notice_remote_intent(prepared, operation)
                )
                if reconciled:
                    cls._mark_notice_remote_operation(
                        operation_id,
                        status="completed",
                        target_record_id=reconciled_record_id,
                        observed_record_version=str(
                            prepared.get("record_version") or ""
                        ),
                        result={
                            "record_id": reconciled_record_id,
                            "message": reconciled_message,
                            "reconciled": True,
                        },
                        error="",
                    )
                    return True, reconciled_message, reconciled_record_id
                if reconcile_blocked:
                    cls._mark_notice_remote_operation(
                        operation_id,
                        status="failed",
                        target_record_id=operation_record_id,
                        error=reconciled_message,
                    )
                    return False, reconciled_message, operation_record_id
            cls._mark_notice_remote_operation(
                operation_id,
                status="executing",
                error="",
            )
            ok, message, record_id = cls._execute_backend_prepared_upload(
                prepared
            )
            if not ok:
                cls._mark_notice_remote_operation(
                    operation_id,
                    status="failed",
                    target_record_id=record_id or target_record_id,
                    error=str(message or "远端写入失败。"),
                )
                return False, message, record_id
            cls._mark_notice_remote_operation(
                operation_id,
                status="completed",
                target_record_id=record_id,
                observed_record_version=str(
                    prepared.get("record_version") or ""
                ),
                result={
                    "record_id": record_id,
                    "message": str(message or ""),
                },
                error="",
            )
            return True, message, record_id
        finally:
            cls._release_event_operation_lock(lock_key, lock_owner)

    @classmethod
    def _execute_paired_maintenance_upload(
        cls,
        prepared: dict,
        *,
        operation_id: str,
    ) -> tuple[bool, str, str]:
        prepared = prepared if isinstance(prepared, dict) else {}
        if not prepared.get("sync_maintenance_target"):
            return True, "未开启维保多维同步。", ""
        paired = prepared.get("paired_maintenance_upload")
        if not isinstance(paired, dict) or not paired:
            return True, "没有需要同步的维保多维。", ""
        paired = dict(paired)
        action = str(paired.get("action") or "").strip().lower()
        if action not in {"start", "update", "end"}:
            return False, "维保多维同步动作无效。", ""
        target_record_id = str(
            paired.get("target_record_id")
            or prepared.get("paired_maintenance_target_record_id")
            or ""
        ).strip()
        paired["target_record_id"] = target_record_id
        if action == "start":
            return cls._execute_durable_prepared_upload(
                paired,
                operation_id=f"{operation_id}:start",
                operation_type="paired_maintenance_start",
            )
        if target_record_id:
            ok_existing, message_existing, record_existing = (
                cls._execute_durable_prepared_upload(
                    paired,
                    operation_id=f"{operation_id}:{action}",
                    operation_type=f"paired_maintenance_{action}",
                )
            )
            if ok_existing or not cls._remote_record_not_found(message_existing):
                return ok_existing, message_existing, record_existing

        actual_start_time = str(
            paired.get("paired_maintenance_actual_start_time")
            or prepared.get("paired_maintenance_actual_start_time")
            or paired.get("response_time")
            or ""
        ).strip()
        create_prepared = {
            **paired,
            "action": "start",
            "target_record_id": "",
            "record_id": str(paired.get("source_record_id") or paired.get("record_id") or ""),
            "response_time": actual_start_time or str(paired.get("response_time") or ""),
        }
        ok, message, created_record_id = cls._execute_durable_prepared_upload(
            create_prepared,
            operation_id=f"{operation_id}:recovery-start",
            operation_type="paired_maintenance_recovery_start",
        )
        if not ok:
            return ok, message, created_record_id
        if action != "end":
            return True, message, created_record_id

        end_prepared = {
            **paired,
            "action": "end",
            "target_record_id": created_record_id,
            "record_id": created_record_id,
        }
        ok_end, message_end, end_record_id = cls._execute_durable_prepared_upload(
            end_prepared,
            operation_id=f"{operation_id}:recovery-end",
            operation_type="paired_maintenance_recovery_end",
        )
        return ok_end, message_end, end_record_id or created_record_id

    @classmethod
    def _apply_paired_maintenance_upload_result(
        cls,
        prepared: dict,
        *,
        success: bool,
        message: str,
        record_id: str,
    ) -> dict:
        prepared = dict(prepared or {})
        paired = prepared.get("paired_maintenance_upload")
        if isinstance(paired, dict):
            paired = dict(paired)
            if record_id:
                paired["target_record_id"] = record_id
            prepared["paired_maintenance_upload"] = paired
        if record_id:
            prepared["paired_maintenance_target_record_id"] = record_id
        prepared["paired_upload_status"] = "success" if success else "failed"
        if success:
            prepared["paired_upload_warning"] = ""
            if record_id and isinstance(paired, dict):
                cls.state_store.upsert_notice_identity(
                    {
                        **paired,
                        "work_type": "maintenance",
                        "notice_type": "维保通告",
                        "target_record_id": record_id,
                        "record_id": record_id,
                        "status": (
                            "已结束"
                            if str(paired.get("action") or "").strip().lower()
                            == "end"
                            else "进行中"
                        ),
                    },
                    origin="paired_maintenance_upload",
                )
        else:
            prepared["paired_upload_warning"] = str(message or "维保多维同步失败。")
        return prepared

    @classmethod
    def confirm_change_target_candidate(
        cls,
        *,
        scope: str,
        title: str,
        start_time: str = "",
        end_time: str = "",
        action: str = "update",
        record_id: str = "",
    ) -> dict:
        action = str(action or "update").strip().lower()
        if action != "update":
            raise PortalError("只有更新通告需要确认目标变更记录。")
        record_id = str(record_id or "").strip()
        if not record_id:
            raise PortalError("请选择要关联的变更通告记录。")
        result = cls.service.lookup_change_target_candidates(
            scope=scope,
            title=title,
            start_time=start_time,
            end_time=end_time,
            action=action,
            limit=50,
        )
        candidates = [
            item
            for item in result.get("candidates", [])
            if str(item.get("record_id") or item.get("target_record_id") or "").strip()
            == record_id
        ]
        if not candidates:
            raise PortalError("选择的变更通告记录不在当前入口可关联范围内。")
        candidate = candidates[0]
        fields = candidate.get("fields") if isinstance(candidate.get("fields"), dict) else {}
        field_config = get_field_config("变更通告")
        clear_field_names: list[str] = []
        for field_name in (
            "实际结束时间",
            field_config.get("actual_end", ""),
            field_config.get("end_time", ""),
        ):
            field_name = str(field_name or "").strip()
            if not field_name or field_name in clear_field_names:
                continue
            value = fields.get(field_name)
            if value in (None, "", [], {}):
                continue
            if str(value).strip():
                clear_field_names.append(field_name)

        clear_result = {"cleared": False, "fields": [], "message": ""}
        if clear_field_names:
            guard = external_real_write_guard()
            if guard.get("mock_external"):
                clear_result = {
                    "cleared": True,
                    "fields": clear_field_names,
                    "message": "mock external update skipped",
                }
            elif not guard.get("real_write_allowed"):
                raise PortalError(str(guard.get("reason") or "真实外部写入未确认。"))
            else:
                ok, update_result = update_bitable_record_fields(
                    record_id,
                    "变更通告",
                    {field_name: None for field_name in clear_field_names},
                )
                if not ok:
                    raise PortalError(f"清空变更通告实际结束时间失败：{update_result}")
                cls.service.clear_target_record_cache()
                clear_result = {
                    "cleared": True,
                    "fields": clear_field_names,
                    "message": str(update_result or ""),
                }

        return {
            "ok": True,
            "candidate": candidate,
            "record_id": record_id,
            "target_record_id": record_id,
                "clear_actual_end": clear_result,
            "source_candidates": result.get("source_candidates") or [],
        }

    @classmethod
    def _prepared_to_qt_ui_payload(
        cls, prepared: dict, *, remote_record_id: str = ""
    ) -> dict:
        prepared = normalize_notice_identity_payload(dict(prepared or {}))
        cls._apply_change_today_in_progress_state(
            prepared,
            notice_type=str(prepared.get("notice_type") or "").strip(),
            action=str(prepared.get("action") or "").strip(),
        )
        target_record_id = (
            str(remote_record_id or "").strip()
            or str(prepared.get("target_record_id") or "").strip()
        )
        source_record_id = str(prepared.get("source_record_id") or "").strip()
        prepared["ui_only"] = True
        prepared["source_record_id"] = source_record_id
        prepared["record_id"] = target_record_id
        prepared["target_record_id"] = target_record_id
        active_item_id = str(prepared.get("active_item_id") or "").strip()
        if target_record_id and (
            str(prepared.get("action") or "").strip().lower() == "start"
            or not active_item_id
            or is_local_record_id(active_item_id)
        ):
            prepared["active_item_id"] = target_record_id
        prepared.setdefault("origin", "portal")
        prepared["lan_created_from_portal"] = True
        prepared["_is_placeholder_record"] = False
        prepared["_upload_in_progress"] = False
        prepared["_has_unuploaded_changes"] = False
        cls._merge_existing_site_photo_projection(prepared)
        return prepared

    @staticmethod
    def _apply_change_today_in_progress_state(
        payload: dict,
        *,
        notice_type: str,
        action: str,
    ) -> str:
        if not isinstance(payload, dict) or str(notice_type or "").strip() != "变更通告":
            return ""
        normalized_action = str(action or "").strip().lower()
        if not normalized_action:
            status = str(payload.get("status") or "").strip()
            if status in {"开始", "新增"}:
                normalized_action = "start"
            elif status == "结束":
                normalized_action = "end"
            elif status:
                normalized_action = "update"
        if not normalized_action:
            text = str(payload.get("text") or "")
            status_match = re.search(r"状态\s*[：:]\s*(开始|新增|更新|结束)", text)
            if status_match:
                normalized_action = (
                    "start"
                    if status_match.group(1) in {"开始", "新增"}
                    else "end" if status_match.group(1) == "结束" else "update"
                )
        progress = str(payload.get("progress") or "").strip()
        if not progress:
            progress_match = re.search(
                r"【进度】(.*?)(?=\n?【|$)",
                str(payload.get("text") or ""),
                re.DOTALL,
            )
            if progress_match:
                progress = progress_match.group(1).strip()
        state = (
            "yes"
            if change_today_in_progress_value(normalized_action, progress) == "是"
            else "no"
        )
        payload["today_in_progress_state"] = state
        payload.pop("_today_in_progress_syncing", None)
        payload.pop("_today_in_progress_error", None)
        return state

    @classmethod
    def _merge_existing_site_photo_projection(cls, prepared: dict) -> None:
        if not isinstance(prepared, dict):
            return
        if cls.service._has_site_photo_payload(prepared) or int(prepared.get("site_photo_count") or 0) > 0:
            return
        active_item_id = str(prepared.get("active_item_id") or "").strip()
        target_record_id = canonical_target_record_id(prepared)
        source_record_id = str(prepared.get("source_record_id") or "").strip()
        work_type = str(prepared.get("work_type") or "").strip()
        try:
            active_items = cls.state_store.list_qt_active_items(include_deleted=False)
        except Exception:
            active_items = []
        for row in active_items:
            if not isinstance(row, dict):
                continue
            payload = row.get("payload") if isinstance(row.get("payload"), dict) else {}
            if not isinstance(payload, dict):
                continue
            row_target = canonical_target_record_id(payload) or str(row.get("record_id") or "").strip()
            row_active = str(payload.get("active_item_id") or row.get("active_item_id") or "").strip()
            row_source = str(payload.get("source_record_id") or "").strip()
            row_work_type = str(payload.get("work_type") or "").strip()
            if work_type and row_work_type and row_work_type != work_type:
                continue
            matched = (
                bool(active_item_id and row_active == active_item_id)
                or bool(target_record_id and row_target == target_record_id)
                or bool(source_record_id and row_source == source_record_id)
            )
            if not matched:
                continue
            if cls.service._has_site_photo_payload(payload):
                for key in ("extra_images", "site_photos", "process_site_images"):
                    value = payload.get(key)
                    if isinstance(value, list) and value:
                        prepared[key] = copy.deepcopy(value)
                prepared["site_photo_count"] = max(
                    int(prepared.get("site_photo_count") or 0),
                    len(prepared.get("extra_images") or prepared.get("site_photos") or []),
                )
                return
            count = int(payload.get("site_photo_count") or 0)
            if count > 0:
                prepared["site_photo_count"] = count
                return

    @classmethod
    def _upsert_backend_active_notice(
        cls, prepared: dict, *, remote_record_id: str = "", job_id: str = "",
        previous_active_item_id: str = "",
        submitted_at: float = 0.0,
    ) -> int | str:
        event_payload = cls._prepared_to_qt_ui_payload(
            prepared,
            remote_record_id=remote_record_id,
        )
        notice_type = str(event_payload.get("notice_type") or "").strip()
        section = "event" if notice_type == "事件通告" else "other"
        active_item_id = str(event_payload.get("active_item_id") or "").strip()
        target_record_id = str(event_payload.get("target_record_id") or "").strip()
        source_record_id = canonical_source_record_id(event_payload)
        work_type = str(event_payload.get("work_type") or "").strip()
        polling_group = cls._create_polling_work_order_group(
            prepared,
            target_record_id,
        )
        if polling_group:
            polling_relay = (
                polling_group.get("relay")
                if isinstance(polling_group.get("relay"), dict)
                else {}
            )
            event_payload.update(
                {
                    "polling_work_order_group_id": target_record_id,
                    "polling_work_order_state": str(
                        polling_group.get("state") or "active"
                    ),
                    "polling_work_order_operator_link": str(
                        polling_group.get("operator_link") or ""
                    ),
                    "polling_work_order_reviewer_link": str(
                        polling_group.get("reviewer_link") or ""
                    ),
                    "polling_work_order_mode": str(
                        polling_relay.get("mode") or "local"
                    ),
                    "polling_work_order_fallback_reason": str(
                        polling_relay.get("fallback_reason") or ""
                    ),
                    "polling_work_order_registration_state": str(
                        polling_relay.get("registration_state") or ""
                    ),
                    "polling_work_order_last_error": str(
                        polling_relay.get("last_error") or ""
                    ),
                }
            )
        superseded_active_ids: list[str] = []
        previous_active_item_id = str(previous_active_item_id or "").strip()
        if (
            notice_type != "事件通告"
            and str(prepared.get("action") or "").strip().lower() == "start"
            and previous_active_item_id
            and previous_active_item_id != active_item_id
        ):
            for row in cls.state_store.find_qt_active_items(
                active_item_id=previous_active_item_id
            ):
                old = row.get("payload") if isinstance(row.get("payload"), dict) else {}
                if (
                    row.get("deleted_at") is None
                    and str(row.get("active_item_id") or "") == previous_active_item_id
                    and str(row.get("notice_type") or "") == notice_type
                    and is_local_record_id(str(row.get("record_id") or old.get("record_id") or ""))
                    and (
                        (
                            submitted_at > 0
                            and float(row.get("updated_at") or 0) <= submitted_at
                        )
                        or re.sub(r"\s+", "", str(old.get("text") or ""))
                        == re.sub(r"\s+", "", str(event_payload.get("text") or ""))
                    )
                    and str(old.get("text") or "").strip()
                ):
                    superseded_active_ids.append(previous_active_item_id)
                    break
        if source_record_id and active_item_id:
            for row in cls.state_store.list_qt_active_items(include_deleted=False):
                row_payload = row.get("payload") if isinstance(row.get("payload"), dict) else {}
                row_active_id = str(row.get("active_item_id") or "").strip()
                row_target_id = canonical_target_record_id(row_payload)
                if (
                    row_active_id
                    and row_active_id != active_item_id
                    and canonical_source_record_id(row_payload) == source_record_id
                    and (not work_type or str(row_payload.get("work_type") or "").strip() == work_type)
                    and (not row_target_id or row_target_id == target_record_id)
                ):
                    superseded_active_ids.append(row_active_id)
        last_error: Exception | None = None
        for attempt in range(3):
            try:
                cls.state_store.upsert_qt_active_item(
                    event_payload,
                    section=section,
                    sort_order=0,
                    origin=str(event_payload.get("origin") or "portal"),
                    allow_revive=True,
                )
                last_error = None
                break
            except Exception as exc:
                last_error = exc
                if attempt < 2:
                    time.sleep(0.05 * (attempt + 1))
        if last_error is not None:
            log_warning(
                f"后端 active item 投影失败: job_id={job_id}, error={last_error}"
            )
            raise last_error
        try:
            cls.clear_payload_cache()
            if hasattr(cls.service, "_touch_state_cache_version"):
                cls.service._touch_state_cache_version()
        except Exception:
            pass
        projected_item = {
            "active_item_id": active_item_id,
            "record_id": target_record_id,
            "notice_type": notice_type,
            "section": section,
            "sort_order": 0,
            "origin": str(event_payload.get("origin") or "portal"),
            "payload": event_payload,
        }
        try:
            event_id = cls.state_store.enqueue_outbox_event(
                "qt_action",
                {
                    "idempotency_key": f"qt_action:{job_id}:active_upsert" if job_id else "",
                    "kind": "active_upsert",
                    "job_id": str(job_id or event_payload.get("job_id") or ""),
                    "payload": {
                        "item": projected_item,
                        "source": "portal",
                    },
                },
            )
        except Exception as exc:
            log_warning(f"Qt active 通知投递失败: job_id={job_id}, error={exc}")
            raise
        for old_active_item_id in superseded_active_ids:
            try:
                deleted, _delete_event_id = cls.state_store.delete_qt_active_item_and_enqueue(
                    active_item_id=old_active_item_id,
                    channel="qt_action",
                    payload={
                        "kind": "active_delete",
                        "job_id": str(job_id or event_payload.get("job_id") or ""),
                        "payload": {
                            "active_item_id": old_active_item_id,
                            "record_id": "",
                            "target_record_id": "",
                            "source": "portal_identity_migration",
                        },
                    },
                )
                if not deleted:
                    continue
            except Exception as exc:
                log_warning(
                    "Qt 旧 active 身份清理通知投递失败: "
                    f"active_item_id={old_active_item_id}, error={exc}"
                )
        if work_type in ALI_CONFIRMATION_TYPES and target_record_id:
            try:
                task_payload = dict(event_payload)
                if prepared.get("ali_confirmation_required"):
                    task_payload["ali_confirmation_required"] = True
                if "ali_confirmation_file_tokens" in prepared:
                    task_payload["ali_confirmation_file_tokens"] = list(
                        prepared.get("ali_confirmation_file_tokens") or []
                    )
                task = cls._track_change_confirmation_payload(
                    task_payload
                )
                if task:
                    cls._process_change_confirmation_task(task, point_read=False)
            except Exception as exc:
                log_warning(f"网页通告截图确认任务登记失败: {exc}")
        return event_id

    @classmethod
    def _enqueue_active_delete_for_ended_notice(
        cls,
        prepared: dict,
        *,
        remote_record_id: str = "",
        job_id: str = "",
        enqueue_if_missing: bool = True,
    ) -> str:
        prepared = normalize_notice_identity_payload(dict(prepared or {}))
        target_record_id = (
            str(remote_record_id or "").strip()
            or str(prepared.get("target_record_id") or "").strip()
        )
        active_item_id = str(prepared.get("active_item_id") or "").strip()
        _deleted, event_id = cls.state_store.delete_qt_active_item_and_enqueue(
            active_item_id=active_item_id,
            record_id=target_record_id,
            channel="qt_action",
            payload={
                "kind": "active_delete",
                "job_id": str(job_id or prepared.get("job_id") or ""),
                "payload": {
                    "active_item_id": active_item_id,
                    "record_id": target_record_id,
                    "target_record_id": target_record_id,
                    "source_record_id": str(
                        prepared.get("source_record_id")
                        or (
                            prepared.get("record_id")
                            if str(prepared.get("record_id") or "").strip()
                            != target_record_id
                            else ""
                        )
                        or ""
                    ),
                    "work_type": str(
                        prepared.get("work_type") or prepared.get("lan_work_type") or ""
                    ),
                    "notice_type": str(prepared.get("notice_type") or ""),
                },
            },
            enqueue_if_missing=enqueue_if_missing,
        )
        work = str(prepared.get("work_type") or "").strip()
        if work in ALI_CONFIRMATION_TYPES and target_record_id:
            pending = cls.state_store.get_document(CHANGE_CONFIRMATION_NAMESPACE, target_record_id) or {}
            if prepared.get("ali_confirmation_file_tokens"):
                pending = cls._track_change_confirmation_payload(
                    {**prepared, "target_record_id": target_record_id})
            if pending.get("state") == "awaiting_confirmation":
                cls._put_change_confirmation_task({**pending, "review_after_end": True})
            else:
                cls.stop_change_confirmation(target_record_id, reason="target_terminal")
        if (
            str(prepared.get("work_type") or "").strip()
            in {WORK_TYPE_MAINTENANCE, WORK_TYPE_POLLING, WORK_TYPE_ADJUST}
            or str(prepared.get("notice_type") or "").strip()
            in {NOTICE_TYPE_MAINTENANCE, NOTICE_TYPE_POLLING, NOTICE_TYPE_ADJUST}
        ):
            cls.polling_work_orders().cancel_group(
                target_record_id,
                reason="target_terminal",
            )
        return event_id

    @classmethod
    def execute_local_notice_upload(cls, request_payload: dict, *, _queued_job_id: str = "") -> dict:
        from .event_priority import blockers, is_event, send_confirmation
        from .notice_actions import (trusted_notice_request, check_notice_job_owner,
                                     bind_notice_job, notice_job_impersonation)
        # This endpoint and its deferred queue are exclusively for Qt. Ignore
        # robot choices left by older Qt drafts; web submissions use a separate path.
        request_payload = copy.deepcopy(request_payload or {})
        request_payload.pop('dingtalk_robot_ids', None)
        if isinstance(request_payload.get('data_dict'), dict):
            request_payload['data_dict'].pop('dingtalk_robot_ids', None)
        if not _queued_job_id:
            request_payload = trusted_notice_request(request_payload)
            request_payload['data_dict'] = trusted_notice_request(request_payload.get('data_dict') or {})
        data = request_payload.get("data_dict") or {}
        if not _queued_job_id and (not is_event(data) or data.get('_admin_impersonation_id')):
            operation_id = request_payload.get("operation_id") or data.get("operation_id")
            existing = cls.state_store.find_qt_event_wait_job(operation_id) if operation_id else None
            if request_payload.get("active_event_prompt") is True and not existing and not data.get('_admin_impersonation_id'):
                warning = send_confirmation(cls.state_store, None, None, {
                    "operation_id": operation_id, "action": request_payload.get("action_type"), "scope": data.get("scope"),
                }, request_payload.get("active_event_confirmation"))
                if warning:
                    return {"ok": False, "event_send_confirmation": warning, "record_id": data.get("record_id") or ""}
                events = []
            else:
                events = blockers(cls.state_store)
            if events or existing or data.get('_admin_impersonation_id'):
                job = existing or cls.service.create_qt_event_wait_job(request_payload, events)
                check_notice_job_owner(job.get('request') or {}, data)
                try:
                    bind_notice_job(cls, job['job_id'])
                except (OSError, sqlite3.Error):
                    if not (job.get('request') or {}).get('_admin_impersonation_id'):
                        raise
                if job.get('phase') == 'cancelled' and (job.get('request') or {}).get('_admin_impersonation_id'):
                    return {'ok': False, 'cancelled': True, 'job_id': job['job_id'],
                            'message': job.get('error') or '原代办任务已停止，请核对原任务。'}
                if job.get("qt_result") and job.get("phase") in {"success", "failed"}:
                    result = job["qt_result"]
                    can_resume = (job.get("phase") == "failed" and data.get("_event_wait_resume_job_id") == job["job_id"]
                        and any(result.get(key) for key in ("needs_target_selection", "confirmation_required", "remote_written", "retry_same_operation")))
                    if not can_resume:
                        return copy.deepcopy(result)
                    job = cls.service.resume_qt_event_wait_job(job["job_id"], request_payload, events)
                cls.ensure_action_worker()
                cls.action_queue_event.set()
                return {"ok": False, "queued": True, "event_waiting": job.get("phase") == "event_waiting",
                        "job_id": job["job_id"], "event_wait": job.get("event_wait") or {},
                        "event_wait_attempt": int(job.get("event_wait_attempt") or 0),
                        "record_id": data.get("record_id") or "", "message": "已排队，等待事件结束" if job.get("phase") == "event_waiting" else "原排队任务已继续，正在后台处理"}
        if _queued_job_id:
            request_payload = copy.deepcopy(request_payload)
            request_payload["data_dict"]["_event_deferred_upload"] = True
        held = []
        token = _request_notice_locks.set(held)
        try:
            if _queued_job_id:
                with notice_job_impersonation(cls, _queued_job_id, required=True):
                    return cls._execute_local_notice_upload(request_payload)
            return cls._execute_local_notice_upload(request_payload)
        finally:
            for key, owner in reversed(tuple(held)):
                cls._release_event_operation_lock(key, owner)
            _request_notice_locks.reset(token)

    @classmethod
    def _execute_local_notice_upload(cls, request_payload: dict) -> dict:
        payload = dict(request_payload or {})
        data = payload.get("data_dict")
        data = dict(data) if isinstance(data, dict) else {}
        if not data:
            raise PortalError("Qt 上传请求缺少 data_dict。")
        data.pop("_accepted_target_fields", None)
        data.pop("_accepted_target_at", None)
        action_type = str(payload.get("action_type") or "").strip().lower()
        if action_type not in {"upload", "update", "end", "upload_replace"}:
            raise PortalError("Qt 上传请求 action_type 不支持。")
        data = normalize_notice_identity_payload(data, action=action_type)
        notice_type = str(data.get("notice_type") or "").strip()
        if not notice_type:
            raise PortalError("Qt 上传请求缺少 notice_type。")
        if notice_type == NOTICE_TYPE_CHANGE:
            data["work_type"] = WORK_TYPE_CHANGE
        from upload_event_module.services.notice_cycle_warnings import maintenance_cycle_error
        cycle_error = maintenance_cycle_error(notice_type, data.get('maintenance_cycle'), data.get('text'))
        if cycle_error:
            raise PortalError(cycle_error)
        record_id = str(data.get("record_id") or "").strip()
        if not record_id:
            raise PortalError("Qt 上传请求缺少 record_id。")
        if notice_type != "事件通告":
            buildings = data.get("buildings") or data.get("building_codes") or data.get("building")
            try:
                data["text"] = canonical_notice_text(data.get("text") or "", notice_type, buildings)
            except ValueError as exc:
                raise PortalError(str(exc)) from exc
            data["title"] = MaintenancePortalService._manual_payload_title_text({"text": data["text"]})
            # Qt submits the confirmed selection in buildings. An older row can still carry previous codes.
            if data.get("buildings") and data.get("building_codes"):
                selected = MaintenancePortalService._building_codes_from_value(data["buildings"])
                if selected:
                    data["building_codes"] = selected
        requested_action_type = action_type
        original_record_id = record_id
        coerced_upload_to_update = False
        source_record_id = str(data.get("source_record_id") or "").strip()
        target_record_id = str(data.get("target_record_id") or "").strip()
        request_operation_id = str(
            payload.get("operation_id") or data.get("operation_id") or ""
        ).strip()
        resume_remote_written = False
        resume_operation: dict[str, Any] = {}
        if (
            notice_type == "事件通告"
            and request_operation_id
            and bool(data.get("_remote_written_pending_verification"))
        ):
            resume_operation = cls._get_notice_remote_operation(
                request_operation_id
            ) or {}
            resume_target = str(
                resume_operation.get("target_record_id")
                or (resume_operation.get("result") or {}).get("record_id")
                or target_record_id
                or ""
            ).strip()
            expected_resume_type = (
                "start" if action_type == "upload" else action_type
            )
            resume_request = dict(resume_operation.get("request") or {})
            stored_action = str(resume_request.get("action") or "").strip().lower()
            stored_text_hash = str(
                resume_request.get("text_sha256") or ""
            ).strip().lower()
            current_text = str(data.get("text") or data.get("content") or "")
            current_text_hash = hashlib.sha256(
                current_text.encode("utf-8")
            ).hexdigest()
            if (
                (stored_action and stored_action != expected_resume_type)
                or (stored_text_hash and stored_text_hash != current_text_hash)
            ):
                raise PortalError(
                    "目标多维已写入的待核验操作与当前通告内容不一致；"
                    "已阻止用旧操作覆盖当前正文，请保留当前正文并重新发送。"
                )
            if (
                str(resume_operation.get("status") or "").strip()
                == "remote_written"
                and str(resume_operation.get("operation_type") or "").strip()
                == expected_resume_type
                and str(
                    (resume_operation.get("request") or {}).get("notice_type")
                    or ""
                ).strip()
                == "事件通告"
                and resume_target
            ):
                if target_record_id and target_record_id != resume_target:
                    raise PortalError("原待核验任务与当前目标事件不一致，请刷新后核对。")
                resume_remote_written = True
                target_record_id = resume_target
                record_id = resume_target
                data["record_id"] = resume_target
                data["target_record_id"] = resume_target
                data["_is_placeholder_record"] = False
        prequery_result: dict | None = None
        if (
            action_type == "upload"
            and target_record_id
            and str(data.get("_remote_written_retry_action") or "").strip()
            != "upload"
        ):
            coerced_upload_to_update = True
            action_type = "update"
            data["action_type"] = action_type
            data["record_id"] = target_record_id
            data["target_record_id"] = target_record_id
            data["_is_placeholder_record"] = False
            record_id = target_record_id
        direct_event_update = (
            notice_type == "事件通告"
            and (
                requested_action_type == "update"
                or (
                    coerced_upload_to_update
                    and (extract_event_info(str(data.get("text") or "")) or {}).get("status") == "更新"
                )
            )
        )
        previous_attempt = {}
        if direct_event_update and request_operation_id:
            previous_attempt = cls._get_notice_remote_operation(request_operation_id) or {}
            if (
                str(previous_attempt.get("status") or "") == "failed"
                and bool((previous_attempt.get("result") or {}).get("retry_same_operation"))
            ):
                payload["response_time"] = str(
                    (previous_attempt.get("request") or {}).get("response_time") or ""
                )
        if action_type in {"update", "end"} and not target_record_id:
            identity = cls.state_store.resolve_notice_identity(
                work_type=str(data.get("work_type") or "").strip(),
                active_item_id=str(data.get("active_item_id") or "").strip(),
                source_record_id=source_record_id,
                target_record_id="",
            )
            if isinstance(identity, dict):
                target_record_id = str(identity.get("target_record_id") or "").strip()
        if action_type in {"update", "end"} and not target_record_id:
            target_record_id = cls._existing_event_target_for_local_notice(data, notice_type)
            if target_record_id:
                data["target_record_id"] = target_record_id
                data["record_id"] = target_record_id
                data["_is_placeholder_record"] = False
        if notice_type == "事件通告":
            data.update(cls._event_identity_payload_patch(data))
            if action_type in {"update", "end"} and not target_record_id:
                target_record_id = (
                    cls._event_target_from_identity_map(data)
                    or cls._event_target_from_partial_identity_map(data)
                )
                if target_record_id:
                    data["target_record_id"] = target_record_id
                    data["record_id"] = target_record_id
                    data["_is_placeholder_record"] = False
                    data["binding_status"] = "bound"
        if not previous_attempt and action_type in {'upload','update','end'}:
            from .dingtalk_import import earlier
            proof = earlier(cls,data.get('text'),'start' if action_type=='upload' else action_type,target_record_id)
            if proof:
                if proof.get('personal_job') or action_type=='upload' and (proof.get('record') or proof.get('event')):
                    raise PortalError('这条钉钉通告已关联原记录，请刷新进行中列表，勿重复上传。')
                payload['response_time'] = proof['at']
        # Read cumulative fields only while owning the same lock used for writing.
        lock_target = target_record_id or record_id
        if action_type in {"update", "end", "upload_replace"} and lock_target and not is_local_record_id(lock_target):
            _, _, lock_error = cls._acquire_event_operation_lock(
                data, action_type=action_type, target_record_id=lock_target, record_id=record_id,
            )
            if lock_error:
                return {"ok": False, "name": "结束" if action_type == "end" else "更新",
                        "message": lock_error, "record_id": record_id, "real_record_id": ""}
        if action_type in {"update", "end"} and not target_record_id:
            if record_id and not is_local_record_id(record_id):
                ok_query, query_result = query_record_by_id(record_id, notice_type)
                action_name = "结束" if action_type == "end" else "更新"
                if ok_query:
                    target_record_id = record_id
                    data["target_record_id"] = target_record_id
                    data["record_id"] = target_record_id
                    data["_is_placeholder_record"] = False
                    prequery_result = query_result if isinstance(query_result, dict) else {}
                elif cls._remote_record_not_found(query_result):
                    return cls._target_selection_response(
                        data,
                        stale_record_id=record_id,
                        message=f"查询失败: {query_result}",
                        action_name=action_name,
                    )
            if not target_record_id:
                raise PortalError("Qt 更新/结束缺少目标多维 target_record_id。")

        query_record_id_for_action = str(target_record_id or record_id or "").strip()
        has_remote_record_for_action = bool(
            query_record_id_for_action and not is_local_record_id(query_record_id_for_action)
        )
        if has_remote_record_for_action and action_type in {
            "update",
            "end",
            "upload_replace",
        }:
            query_record_id = query_record_id_for_action
            if prequery_result is None:
                ok_query, query_result = query_record_by_id(query_record_id, notice_type)
                if not ok_query:
                    action_name = "结束" if action_type == "end" else "更新" if action_type == "update" else "归档"
                    remote_not_found = cls._remote_record_not_found(query_result)
                    if (remote_not_found and coerced_upload_to_update
                            and requested_action_type == "upload" and notice_type != "事件通告"):
                        action_type = "upload"
                        target_record_id = ""
                        record_id = original_record_id or record_id
                        data["action_type"] = action_type
                        data["record_id"] = record_id
                        data.pop("target_record_id", None)
                        data["_is_placeholder_record"] = bool(is_local_record_id(record_id))
                        prequery_result = None
                    elif remote_not_found:
                        return cls._target_selection_response(
                            data,
                            stale_record_id=query_record_id,
                            message=f"查询失败: {query_result}",
                            action_name=action_name,
                        )
                    else:
                        return {
                            "ok": False,
                            "name": action_name,
                            "message": f"查询失败: {query_result}",
                            "record_id": query_record_id,
                            "real_record_id": "",
                        }
                if action_type != "upload":
                    prequery_result = query_result if isinstance(query_result, dict) else {}
        qt_target_read_at = time.monotonic()
        if notice_type == NOTICE_TYPE_CHANGE and target_record_id and action_type in {"update", "end", "upload_replace"}:
            identity = cls.state_store.resolve_notice_identity(
                work_type=WORK_TYPE_CHANGE, target_record_id=target_record_id,
            ) or {}
            if canonical_target_record_id(identity) == target_record_id and canonical_source_record_id(identity):
                source_record_id = canonical_source_record_id(identity)
                data["source_record_id"] = source_record_id
                stored = identity.get("payload") or {}
                for name in ("source_work_type", "converted_from_work_type", "source_app_token", "source_table_id"):
                    if name in stored:
                        data[name] = stored[name]
        if notice_type == "事件通告" and action_type in {"update", "end", "upload_replace"}:
            fields = (prequery_result or {}).get("fields")
            if not isinstance(fields, dict):
                raise PortalError("目标事件状态暂未核实，请刷新后重试。")
            prior = (cls._get_notice_remote_operation(request_operation_id) or {}
                     if request_operation_id and action_type == "end" else {})
            same_end = (
                prior.get("operation_type") == "end"
                and prior.get("target_record_id") == target_record_id
                and prior.get("status") in {"executing", "remote_written", "completed"}
            )
            event_error = cls._event_followup_target_error(
                data, target_record_id, fields, allow_finished=same_end
            )
            if event_error:
                raise PortalError(event_error)
        if (
            action_type in {"update", "end", "upload_replace"}
            and not direct_event_update
            and isinstance(prequery_result, dict)
            and prequery_result
        ):
            current_record_version = str(
                prequery_result.get("record_version") or ""
            ).strip()
            expected_record_version = cls._expected_remote_record_version(
                data,
                request=payload,
            )
            if (
                expected_record_version
                and current_record_version
                and expected_record_version != current_record_version
            ):
                log_warning(
                    "Qt 通告携带的本地记录版本已过期，已按目标 record_id "
                    "自动采用远端当前版本继续执行: "
                    f"record_id={query_record_id_for_action}"
                )
                data["_record_version_rebased"] = True
            cls._rebase_remote_record_version(
                data,
                current_record_version or expected_record_version,
            )

        if action_type == "end" and notice_type in {
            NOTICE_TYPE_MAINTENANCE,
            NOTICE_TYPE_POLLING,
            NOTICE_TYPE_ADJUST,
        }:
            end_fields = (
                prequery_result.get("fields")
                if isinstance(prequery_result, dict)
                and isinstance(prequery_result.get("fields"), dict)
                else {}
            )
            end_error = cls._work_order_end_error(
                target_record_id=query_record_id_for_action,
                work_type=str(
                    data.get("work_type")
                    or cls._notice_work_type_from_notice_type(notice_type)
                    or ""
                ).strip(),
                fields=end_fields,
            )
            if end_error:
                return {
                    "ok": False,
                    "name": "结束",
                    "message": end_error,
                    "record_id": query_record_id_for_action,
                    "real_record_id": "",
                }

        if action_type == "end" and notice_type == "事件通告":
            end_probe = cls._prepared_to_notice_payload(data)
            end_probe.response_time = (
                str(payload.get("response_time") or "").strip() or None
            )
            end_probe.occurrence_date = (
                str(data.get("time_str") or "").strip() or None
            )
            end_field = str(
                EVENT_NOTICE_FIELDS.get("end_time") or "事件结束时间"
            )
            end_fields = get_notice_handler(notice_type).build_update_fields(
                end_probe
            )
            if not end_fields.get(end_field):
                return {
                    "ok": False,
                    "name": "结束",
                    "message": (
                        "事件结束时间为空或格式无效，已阻止发送结束通告。"
                        "请重新选择有效的结束时间。"
                    ),
                    "record_id": target_record_id or record_id,
                    "real_record_id": "",
                }

        today_in_progress_state = cls._apply_change_today_in_progress_state(
            data,
            notice_type=notice_type,
            action=action_type,
        )

        extra_images = payload.get("extra_images")
        if not isinstance(extra_images, list):
            extra_images = payload.get("site_photos")
        if not isinstance(extra_images, list):
            extra_images = []
        if resume_remote_written:
            extra_images = []
        ali_entries = [entry for entry in extra_images if isinstance(entry, dict) and entry.get("kind") == "ali"]
        if ali_entries:
            if (len(ali_entries) != 1 or notice_type not in ALI_CONFIRMATION_TYPES.values()
                    or not ali_entries[0].get("upload_id")):
                raise PortalError("阿里确认截图类型或数量不正确。")
            extra_images = [entry for entry in extra_images if entry not in ali_entries]
        if notice_type == NOTICE_TYPE_MAINTENANCE:
            ali_required, ali_error = cls._notice_ali_confirmation(
                notice_type, action_type, data, bool(ali_entries),
                cls._change_confirmation_fields(prequery_result),
            )
            data["ali_confirmation_required"] = ali_required
            if ali_error:
                return {
                    "ok": False, "name": "阿里确认截图", "message": ali_error,
                    "record_id": target_record_id or record_id, "real_record_id": "",
                }
        if (
            action_type == "end"
            and cls._end_site_photo_required(notice_type)
            and not cls._has_cumulative_site_photo_for_notice(
                {
                    **data,
                    "extra_images": extra_images,
                },
                notice_type,
            )
        ):
            return {
                "ok": False,
                "name": "结束",
                "message": "结束通告前必须添加至少一张现场照片。",
                "record_id": target_record_id or record_id,
                "real_record_id": "",
            }

        extra_file_tokens: list[str] = []
        file_tokens: list[str] = []

        screenshot_upload_id = str(payload.get("screenshot_upload_id") or "").strip()
        if (
            (action_type == "update" or (notice_type == "事件通告" and action_type == "end"))
            and not screenshot_upload_id
            and not resume_remote_written
        ):
            return {
                "ok": False,
                "name": "结束" if action_type == "end" else "更新",
                "message": "Qt 更新通告或事件结束必须上传通告截图，未检测到截图。请重新点击并完成截图。",
                "record_id": target_record_id or record_id,
                "real_record_id": "",
            }
        screenshot_bytes = b""
        screenshot_file_token = ""
        screenshot_file_name = str(
            payload.get("screenshot_file_name") or "notice_screenshot.png"
        ).strip()
        if screenshot_upload_id and not resume_remote_written:
            attachment = cls.state_store.get_notice_upload_attachment(screenshot_upload_id)
            if not attachment:
                return {
                    "ok": False,
                    "name": "截图上传",
                    "message": "截图已过期或不存在，请重新选择。",
                    "record_id": record_id,
                    "real_record_id": "",
                }
            screenshot_bytes = bytes(attachment.get("content") or b"")
            screenshot_file_token = str(
                attachment.get("file_token") or ""
            ).strip()
            screenshot_file_name = str(
                attachment.get("file_name") or screenshot_file_name
            ).strip()
        if screenshot_file_token:
            file_tokens.append(screenshot_file_token)
        elif screenshot_bytes:
            success, result = upload_media_to_feishu(
                screenshot_bytes,
                file_name=screenshot_file_name,
            )
            if not success:
                return {
                    "ok": False,
                    "name": "截图上传",
                    "message": str(result or ""),
                    "record_id": record_id,
                    "real_record_id": "",
                }
            if screenshot_upload_id:
                cls.state_store.mark_notice_upload_attachment_uploaded(
                    screenshot_upload_id,
                    str(result or ""),
                )
            file_tokens.append(str(result or "").strip())
        images_ok, images_error, image_file_tokens, image_extra_file_tokens = (
            cls._upload_extra_images_for_notice({"extra_images": extra_images}, notice_type)
        )
        if not images_ok:
            return {
                "ok": False,
                "name": "截图上传",
                "message": images_error or "现场照片上传失败。",
                "record_id": record_id,
                "real_record_id": "",
            }
        file_tokens.extend(image_file_tokens)
        extra_file_tokens.extend(image_extra_file_tokens)
        uploaded_site_photo_count = len(image_extra_file_tokens)
        if uploaded_site_photo_count:
            previous_count = 0
            try:
                previous_count = int(data.get("site_photo_count") or 0)
            except (TypeError, ValueError):
                previous_count = 0
            try:
                previous_extra_count = int(data.get("extra_image_count") or 0)
            except (TypeError, ValueError):
                previous_extra_count = 0
            data["site_photo_count"] = max(previous_count, uploaded_site_photo_count)
            data["extra_image_count"] = max(
                previous_extra_count,
                uploaded_site_photo_count,
            )

        if notice_type == "事件通告" and action_type == "upload":
            from .event_notice_web import repair_decision
            if repair_decision(str(data.get("text") or "")):
                data["transfer_to_overhaul"] = True
        if notice_type == "事件通告" and action_type in {"update", "end"}:
            prequery_fields = (
                prequery_result.get("fields")
                if isinstance(prequery_result, dict)
                and isinstance(prequery_result.get("fields"), dict)
                else {}
            )
            data["transfer_to_overhaul"] = cls._effective_event_transfer_to_overhaul(
                data,
                prequery_fields,
            )

        event_group_robot_suppressed = cls._apply_event_group_robot_policy(
            data,
            action_type=action_type,
            remote_fields=(
                prequery_result.get("fields")
                if isinstance(prequery_result, dict)
                and isinstance(prequery_result.get("fields"), dict)
                else {}
            ),
        )

        notice_payload = cls._prepared_to_notice_payload(data)
        notice_payload._clipflow_write_guard = cls._check_request_notice_locks
        if notice_type == NOTICE_TYPE_MAINTENANCE and prequery_result:
            notice_payload._clipflow_locked_target = prequery_result
            notice_payload._clipflow_locked_target_until = qt_target_read_at + .5
        notice_payload.file_tokens = file_tokens or None
        notice_payload.extra_file_tokens = extra_file_tokens or None
        if ali_entries:
            receipt = {"upload_id": ali_entries[0]["upload_id"]}
            ok, error, ali_tokens, _ = cls._upload_change_confirmation_images({"ali_confirmation_images": [receipt]})
            if not ok or not ali_tokens:
                raise PortalError(error or "阿里确认截图上传失败。")
            notice_payload.ali_confirmation_file_tokens = ali_tokens
            data["ali_confirmation_file_tokens"] = ali_tokens
            data["work_type"] = cls._notice_work_type_from_notice_type(notice_type)
        notice_payload.response_time = str(payload.get("response_time") or "").strip() or None
        notice_payload.recover = bool(payload.get("recover_selected", False))
        notice_payload.robot_group_choice = (
            str(payload.get("robot_group_choice") or "auto").strip() or "auto"
        )
        if event_group_robot_suppressed:
            notice_payload.robot_group_choice = "skip"
        notice_payload.transfer_to_overhaul = data.get("transfer_to_overhaul")
        notice_payload.occurrence_date = str(data.get("time_str") or "").strip() or None
        if notice_type == "事件通告":
            # Event messages are sent only after the target record is point-read
            # and verified below.
            setattr(notice_payload, "_clipflow_defer_robot_message", True)

        if action_type == "upload":
            from .qt_event_delivery import ARCHIVING, OPERATIONS, RECREATED_START, QtEventDelivery
            qt_generation = RECREATED_START.get()
            restore = (cls.state_store.get_document(OPERATIONS, qt_generation) or {}
                       if qt_generation and ARCHIVING.get() == qt_generation else {})
            restore_from = restore.get("restore_from")
            if restore_from:
                notice_payload._qt_verify_restoration = True
            # Only a server-confirmed replacement starts a separate archive lineage.
            dedupe_key = qt_generation or cls._local_upload_dedupe_key(data, notice_type)
            lock = cls._local_upload_lock_for_key(dedupe_key) if dedupe_key else None

            def _run_create_once() -> dict:
                operation_prepared = {
                    **data,
                    "action": "start",
                    "notice_type": notice_type,
                }
                fallback_operation_key = hashlib.sha256(
                    json.dumps(
                        cls._notice_remote_operation_request(
                            operation_prepared,
                            payload=notice_payload,
                        ),
                        ensure_ascii=False,
                        sort_keys=True,
                    ).encode("utf-8")
                ).hexdigest()
                operation_id = str(
                    payload.get("operation_id")
                    or data.get("operation_id")
                    or f"qt_upload:{fallback_operation_key}"
                ).strip()
                notice_payload.operation_id = operation_id
                if resume_remote_written and operation_id == request_operation_id:
                    operation = {
                        **resume_operation,
                        "created": False,
                        "replay": True,
                    }
                else:
                    operation = cls._begin_notice_remote_operation(
                        operation_id=operation_id,
                        operation_type="start",
                        lock_key=str(
                            data.get("active_item_id")
                            or data.get("source_record_id")
                            or fallback_operation_key
                        ),
                        request=cls._notice_remote_operation_request(
                            operation_prepared,
                            payload=notice_payload,
                        ),
                    )
                    if not qt_generation:
                        operation = cls._adopt_matching_event_remote_operation(operation)
                if operation.get("conflict"):
                    return {
                        "ok": False,
                        "name": "上传",
                        "message": str(
                            operation.get("message") or "上传操作编号冲突。"
                        ),
                        "record_id": record_id,
                        "real_record_id": "",
                    }
                operation_target = str(
                    operation.get("target_record_id")
                    or (operation.get("result") or {}).get("record_id")
                    or ""
                ).strip()

                def _finish_start_target(
                    target: str,
                    message: str,
                    *,
                    deduped: bool,
                ) -> dict:
                    robot_result: dict = {}
                    if notice_type == "事件通告":
                        if str(operation.get("status") or "") not in {"remote_written", "completed"}:
                            cls._mark_notice_remote_operation(
                                operation_id,
                                status="remote_written",
                                target_record_id=target,
                                result={
                                    "record_id": target,
                                    "message": message,
                                    "written_fields": dict(getattr(notice_payload, "_clipflow_written_fields", {}) or {}),
                                },
                            )
                        try:
                            verified, verified_query, verify_error, robot_result = (
                                cls._verify_and_send_event_remote_write(
                                    operation_id,
                                    notice_payload,
                                    target_record_id=target,
                                    action="start",
                                    result_message=message,
                                    send_message=False,
                                )
                            )
                        except Exception as exc:
                            verified, verified_query, verify_error = False, {}, str(exc)
                            cls._mark_notice_remote_operation(
                                operation_id,
                                status="remote_written",
                                target_record_id=target,
                                result={"remote_verified": False, "verification_error": verify_error},
                                error=verify_error,
                            )
                        if not verified:
                            failure_message = (
                                f"多维写入后回读校验失败：{verify_error}"
                                "；本次未发送群消息。"
                            )
                            cls._record_event_notice_operation_result(
                                data,
                                action_type=action_type,
                                success=False,
                                record_id="",
                                message=failure_message,
                                robot_result={
                                    "remote_written": True,
                                    "remote_verified": False,
                                },
                            )
                            return {
                                "ok": False,
                                "name": "上传",
                                "message": failure_message,
                                "record_id": record_id,
                                "real_record_id": target,
                                "target_record_id": target,
                                "operation_id": operation_id,
                                "remote_written": True,
                                "remote_result_uncertain": True,
                            }
                        data["record_version"] = str(
                            verified_query.get("record_version") or ""
                        ).strip()
                    if dedupe_key:
                        cls.local_upload_created_targets[dedupe_key] = target
                    record_version = cls._remember_local_upload_target(
                        data,
                        notice_type=notice_type,
                        target_record_id=target,
                        action="start",
                        confirm_remote_state=(
                            deduped and notice_type != "事件通告"
                        ),
                        skip_remote_read=notice_type == "事件通告",
                    )
                    if notice_type == "事件通告":
                        cls._mark_notice_remote_operation(
                            operation_id,
                            status="remote_written",
                            target_record_id=target,
                            result={"remote_verified": True, "local_projection_completed": True},
                        )
                        robot_result = cls._send_deferred_event_robot(
                            operation_id,
                            notice_payload,
                            target_record_id=target,
                            result_message=str(message or target),
                        )
                    cls._mark_notice_remote_operation(
                        operation_id,
                        status=(
                            "remote_written"
                            if str(robot_result.get("last_robot_error") or "").strip()
                            else "completed"
                        ),
                        target_record_id=target,
                        observed_record_version=str(
                            data.get("record_version") or record_version or ""
                        ),
                        result={
                            "record_id": target,
                            "message": str(message or target),
                            "deduped": bool(deduped),
                            "local_projection_completed": True,
                            "operation_settled": True,
                            **robot_result,
                        },
                        error=str(robot_result.get("last_robot_error") or ""),
                    )
                    cls._record_event_notice_operation_result(
                        data,
                        action_type=action_type,
                        success=True,
                        record_id=target,
                        message=str(message or target),
                        robot_result=robot_result,
                    )
                    cls._enqueue_qt_notice_followups(data, payload, operation_id, target, "start")
                    return {
                        "ok": True,
                        "name": "上传",
                        "message": str(message or target),
                        "record_id": record_id,
                        "real_record_id": target,
                        "target_record_id": target,
                        "operation_id": operation_id,
                        "deduped": bool(deduped),
                        "record_version": record_version,
                        "today_in_progress_state": today_in_progress_state,
                        **robot_result,
                    }
                if (
                    str(operation.get("status") or "")
                    in {"remote_written", "completed"}
                    and operation_target
                ):
                    return _finish_start_target(
                        operation_target,
                        str((operation.get("result") or {}).get("message") or operation_target),
                        deduped=True,
                    )
                reconciled = False
                reconciled_record_id = ""
                reconcile_message = ""
                reconcile_blocked = False
                if not operation.get("created") and not restore_from:
                    (
                        reconciled,
                        reconciled_record_id,
                        reconcile_message,
                        reconcile_blocked,
                    ) = (
                        cls._reconcile_notice_remote_intent(
                            operation_prepared,
                            operation,
                        )
                    )
                if reconciled:
                    cls._rebase_remote_record_version(
                        data,
                        operation_prepared.get("record_version"),
                    )
                    return _finish_start_target(
                        reconciled_record_id,
                        reconcile_message,
                        deduped=True,
                    )
                if reconcile_blocked:
                    cls._mark_notice_remote_operation(
                        operation_id,
                        status="failed",
                        target_record_id=operation_target,
                        error=reconcile_message,
                    )
                    return {
                        "ok": False,
                        "name": "上传",
                        "message": reconcile_message,
                        "record_id": record_id,
                        "real_record_id": operation_target,
                        "remote_result_uncertain": True,
                    }
                if dedupe_key:
                    cached_target = str(
                        cls.local_upload_created_targets.get(dedupe_key) or ""
                    ).strip()
                    if cached_target:
                        return _finish_start_target(
                            cached_target,
                            cached_target,
                            deduped=True,
                        )
                if restore_from:
                    QtEventDelivery.verify_deleted(restore_from)
                    mapped = cls._existing_event_target_for_local_notice(data, notice_type)
                    if mapped and mapped != restore_from:
                        raise PortalError("事件已关联另一条多维记录，请核对，未补建。")
                    baseline = cls._event_local_fields(restore_from, data)
                    notice_payload._qt_restored_fields = baseline
                    notice_payload._qt_restore_only = restore.get("restore_only")
                    (notice_payload.existing_file_tokens, notice_payload.existing_extra_file_tokens,
                     notice_payload.existing_response_time) = cls._existing_tokens_for_notice_type(notice_type, baseline)
                    existing_target = ""
                else:
                    existing_target = cls._existing_target_for_local_upload(data, notice_type)
                if existing_target:
                    return _finish_start_target(
                        existing_target,
                        existing_target,
                        deduped=True,
                    )
                cls._mark_notice_remote_operation(
                    operation_id,
                    status="executing",
                    result=(
                        {
                            "robot_delivery_state": "pending",
                            "robot_message_uuid": cls._event_robot_message_uuid(
                                operation_id
                            ),
                            "robot_payload": cls._event_robot_retry_payload(
                                notice_payload
                            ),
                        }
                        if notice_type == "事件通告"
                        else None
                    ),
                )
                if notice_type != "事件通告":
                    cls._stage_notice_robot_delivery(operation_id, notice_type, notice_payload)
                cls._check_current_notice_actor()
                success, result = create_bitable_record_by_payload(
                    notice_type,
                    notice_payload,
                )
                real_record_id = str(result or "").strip() if success else ""
                if success and not real_record_id:
                    success = False
                    result = "多维创建未返回 record_id，已阻止标记上传成功。"
                if success:
                    if notice_type == "事件通告":
                        return _finish_start_target(
                            real_record_id,
                            str(result or real_record_id),
                            deduped=False,
                        )
                    # Persist the successful create before local projection can fail.
                    cls._mark_notice_remote_operation(
                        operation_id,
                        status="remote_written",
                        target_record_id=real_record_id,
                        result={"record_id": real_record_id, "message": str(result or "")},
                    )
                    cls._rebase_remote_record_version(data, "")
                    if dedupe_key:
                        cls.local_upload_created_targets[dedupe_key] = real_record_id
                    record_version = cls._remember_local_upload_target(
                        data, notice_type=notice_type, target_record_id=real_record_id,
                        action="start", skip_remote_read=True,
                    )
                    cls._mark_notice_remote_operation(
                        operation_id,
                        status="completed",
                        target_record_id=real_record_id,
                        observed_record_version=str(data.get("record_version") or ""),
                        result={"record_id": real_record_id, "message": str(result or ""),
                                "local_projection_completed": True},
                    )
                    cls._enqueue_qt_notice_followups(data, payload, operation_id, real_record_id, "start")
                else:
                    cls._mark_notice_remote_operation(
                        operation_id,
                        status="failed",
                        error=str(result or "多维创建失败。"),
                    )
                robot_result = (
                    cls._robot_result_from_notice_payload(notice_payload)
                    if success
                    else {}
                )
                cls._record_event_notice_operation_result(
                    data,
                    action_type=action_type,
                    success=bool(success),
                    record_id=real_record_id,
                    message=str(result or ""),
                    robot_result=robot_result,
                )
                return {
                    "ok": bool(success),
                    "name": "上传",
                    "message": str(result or ""),
                    "record_id": record_id,
                    "real_record_id": real_record_id,
                    "record_version": (
                        record_version if success else ""
                    ),
                    "today_in_progress_state": (
                        today_in_progress_state if success else ""
                    ),
                    **robot_result,
                }

            event_lock_key, event_lock_owner, event_lock_error = cls._acquire_event_operation_lock(
                data,
                action_type=action_type,
                target_record_id=target_record_id,
                record_id=record_id,
            )
            if event_lock_error:
                return {
                    "ok": False,
                    "name": "上传",
                    "message": event_lock_error,
                    "record_id": record_id,
                    "real_record_id": "",
                }
            try:
                if lock is None:
                    return _run_create_once()
                with lock:
                    try:
                        return _run_create_once()
                    finally:
                        cls._release_local_upload_lock_for_key(dedupe_key, lock)
            finally:
                cls._release_event_operation_lock(event_lock_key, event_lock_owner)

        existing_tokens: list[str] = []
        existing_extra_tokens: list[str] = []
        existing_response_time = ""
        remote_fields_for_action: dict[str, Any] = {}
        checkpoint_id = ""
        query_record_id = str(target_record_id or record_id or "").strip()
        has_remote_record_for_update = bool(
            query_record_id and not is_local_record_id(query_record_id)
        )
        if has_remote_record_for_update:
            if prequery_result is None:
                ok_query, query_result = query_record_by_id(query_record_id, notice_type)
                if not ok_query:
                    action_name = "结束" if action_type == "end" else "更新" if action_type == "update" else "归档"
                    if cls._remote_record_not_found(query_result):
                        return cls._target_selection_response(
                            data,
                            stale_record_id=query_record_id,
                            message=f"查询失败: {query_result}",
                            action_name=action_name,
                        )
                    return {
                        "ok": False,
                        "name": action_name,
                        "message": f"查询失败: {query_result}",
                        "record_id": query_record_id,
                        "real_record_id": "",
                    }
            else:
                query_result = prequery_result
            fields = query_result.get("fields", {}) if isinstance(query_result, dict) else {}
            remote_fields_for_action = dict(fields) if isinstance(fields, dict) else {}
            if action_type in {"update", "end"}:
                if notice_type == NOTICE_TYPE_REPAIR and not external_real_write_guard()["mock_external"]:
                    cls.service.verify_repair_notice_before_write(data, query_record_id, action=action_type)
            (
                existing_tokens,
                existing_extra_tokens,
                existing_response_time,
            ) = cls._existing_tokens_for_notice_type(notice_type, fields)
        if ali_entries:
            current = (remote_fields_for_action or {}).get(ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"])
            previous = cls._change_confirmation_attachment_tokens(current)
            notice_payload.existing_ali_confirmation_file_tokens = previous
            data["ali_confirmation_file_tokens"] = cls._merge_change_confirmation_tokens(previous, ali_tokens)
        notice_payload.existing_file_tokens = existing_tokens or None
        notice_payload.existing_extra_file_tokens = existing_extra_tokens or None
        notice_payload.existing_response_time = (
            existing_response_time if action_type in {"update", "upload_replace"} else None
        )

        if action_type == "upload_replace" and bool(data.get("_is_placeholder_record")):
            archive_operation_id = ""
            archive_operation: dict = {}
            archive_prepared = {**data, "action": "start", "notice_type": notice_type}
            if notice_type == "事件通告":
                archive_operation_id = str(
                    payload.get("operation_id")
                    or data.get("operation_id")
                    or f"qt_archive:{uuid.uuid4().hex}"
                ).strip()
                notice_payload.operation_id = archive_operation_id
                archive_operation = cls._begin_notice_remote_operation(
                    operation_id=archive_operation_id,
                    operation_type="upload_replace",
                    lock_key=str(data.get("active_item_id") or record_id),
                    request=cls._notice_remote_operation_request(
                        archive_prepared,
                        payload=notice_payload,
                    ),
                )
                archive_operation = cls._adopt_matching_event_remote_operation(
                    archive_operation
                )
                if archive_operation.get("conflict"):
                    return {
                        "ok": False,
                        "name": "归档",
                        "message": str(
                            archive_operation.get("message") or "归档操作编号冲突。"
                        ),
                        "record_id": record_id,
                        "real_record_id": "",
                    }
            event_lock_key, event_lock_owner, event_lock_error = cls._acquire_event_operation_lock(
                data,
                action_type=action_type,
                target_record_id=target_record_id,
                record_id=record_id,
            )
            if event_lock_error:
                return {
                    "ok": False,
                    "name": "归档",
                    "message": event_lock_error,
                    "record_id": record_id,
                    "real_record_id": "",
                }
            operation_target = str(
                archive_operation.get("target_record_id")
                or (archive_operation.get("result") or {}).get("record_id")
                or ""
            ).strip()
            if archive_operation and str(archive_operation.get("status") or "") in {
                "remote_written",
                "completed",
            } and operation_target:
                success, result, real_record_id = True, operation_target, operation_target
                cls._release_event_operation_lock(event_lock_key, event_lock_owner)
            else:
                reconciled = False
                reconciled_message = ""
                if archive_operation and not archive_operation.get("created"):
                    reconciled, operation_target, reconciled_message, blocked = (
                        cls._reconcile_notice_remote_intent(
                            archive_prepared,
                            archive_operation,
                        )
                    )
                    if blocked:
                        cls._release_event_operation_lock(event_lock_key, event_lock_owner)
                        return {
                            "ok": False,
                            "name": "归档",
                            "message": reconciled_message,
                            "record_id": record_id,
                            "real_record_id": "",
                        }
                if reconciled:
                    success, result, real_record_id = (
                        True,
                        reconciled_message,
                        operation_target,
                    )
                    cls._release_event_operation_lock(event_lock_key, event_lock_owner)
                else:
                    if archive_operation_id:
                        cls._mark_notice_remote_operation(
                            archive_operation_id,
                            status="executing",
                            result={
                                "robot_delivery_state": "pending",
                                "robot_message_uuid": cls._event_robot_message_uuid(
                                    archive_operation_id
                                ),
                                "robot_payload": cls._event_robot_retry_payload(
                                    notice_payload
                                ),
                            },
                        )
                    try:
                        cls._check_current_notice_actor()
                        success, result = create_bitable_record_by_payload(
                            notice_type,
                            notice_payload,
                        )
                    finally:
                        cls._release_event_operation_lock(event_lock_key, event_lock_owner)
                    real_record_id = str(result or "").strip() if success else ""
            if success and not real_record_id:
                success = False
                result = "多维创建未返回 record_id，已阻止标记归档成功。"
            robot_result = {}
            if success and notice_type == "事件通告":
                verified, _query, verify_error, robot_result = (
                    cls._verify_and_send_event_remote_write(
                        archive_operation_id,
                        notice_payload,
                        target_record_id=real_record_id,
                        action="start",
                        result_message=str(result or real_record_id),
                        send_message=False,
                    )
                )
                if not verified:
                    success = False
                    result = (
                        f"多维写入后回读校验失败：{verify_error}"
                        "；本次未发送群消息。"
                    )
                else:
                    cls._mark_notice_remote_operation(
                        archive_operation_id,
                        status="remote_written",
                        target_record_id=real_record_id,
                        result={"local_projection_completed": True},
                    )
                    robot_result = cls._send_deferred_event_robot(
                        archive_operation_id,
                        notice_payload,
                        target_record_id=real_record_id,
                        result_message=str(result or real_record_id),
                    )
                    cls._mark_notice_remote_operation(
                        archive_operation_id,
                        status=(
                            "remote_written"
                            if str(robot_result.get("last_robot_error") or "").strip()
                            else "completed"
                        ),
                        target_record_id=real_record_id,
                        result={
                            "record_id": real_record_id,
                            "message": str(result or real_record_id),
                            "local_projection_completed": True,
                            **robot_result,
                        },
                        error=str(robot_result.get("last_robot_error") or ""),
                    )
            elif success:
                robot_result = cls._robot_result_from_notice_payload(notice_payload)
            elif archive_operation_id and not operation_target:
                cls._mark_notice_remote_operation(
                    archive_operation_id,
                    status="failed",
                    error=str(result or "多维创建失败。"),
                )
            cls._record_event_notice_operation_result(
                data,
                action_type=action_type,
                success=bool(success),
                record_id=real_record_id,
                message=str(result or ""),
                robot_result=robot_result,
            )
            return {
                "ok": bool(success),
                "name": "归档",
                "message": str(result or ""),
                "record_id": record_id,
                "real_record_id": real_record_id,
                "target_record_id": real_record_id,
                "operation_id": archive_operation_id,
                **robot_result,
            }

        action_name = "结束" if action_type == "end" else "更新" if action_type == "update" else "归档"
        operation_prepared = {
            **data,
            "action": "end" if action_type == "end" else "update",
            "notice_type": notice_type,
            "target_record_id": target_record_id,
            "record_id": target_record_id,
        }
        operation_request = cls._notice_remote_operation_request(
            operation_prepared,
            payload=notice_payload,
        )
        if direct_event_update:
            # A manual retry may replace this attempt's screenshot, but not its logical update.
            operation_request["file_tokens"] = []
            operation_request["extra_file_tokens"] = []
        fallback_operation_key = hashlib.sha256(
            json.dumps(
                operation_request,
                ensure_ascii=False,
                sort_keys=True,
            ).encode("utf-8")
        ).hexdigest()
        operation_id = str(
            payload.get("operation_id")
            or data.get("operation_id")
            or f"qt_{action_type}:{fallback_operation_key}"
        ).strip()
        notice_payload.operation_id = operation_id
        if resume_remote_written and operation_id == request_operation_id:
            operation = {
                **resume_operation,
                "created": False,
                "replay": True,
            }
        else:
            operation = cls._begin_notice_remote_operation(
                operation_id=operation_id,
                operation_type=action_type,
                lock_key=str(target_record_id or fallback_operation_key),
                request=operation_request,
                target_record_id=target_record_id,
                expected_record_version=cls._expected_remote_record_version(data),
            )
            if not direct_event_update:
                operation = cls._adopt_matching_event_remote_operation(operation)
        if operation.get("conflict"):
            return {
                "ok": False,
                "name": action_name,
                "message": str(
                    operation.get("message") or "通告操作编号冲突。"
                ),
                "record_id": target_record_id or record_id,
                "real_record_id": "",
            }
        if action_type == 'end' and canonical_source_record_id(data):
            original_period = (operation.get('result') or {}).get('source_period')
            if original_period is None:
                if operation.get('created'):
                    original_period = cls.service.notice_source_period_snapshot({
                        key: data[key] for key in ('source_record_id', 'work_type', 'source_work_type', 'converted_from_work_type') if key in data
                    }, use_local=True)
                    cls._mark_notice_remote_operation(operation_id, status=operation['status'], result={'source_period': original_period})
                else:
                    original_period = {}
            data['_source_period'] = copy.deepcopy(original_period)
            cls._stage_source_end_sync({**data, 'job_id': '', 'operation_id': operation_id}, target_record_id, notice_type, awaiting_target=True)
        event_lock_key, event_lock_owner, event_lock_error = cls._acquire_event_operation_lock(
            data,
            action_type=action_type,
            target_record_id=target_record_id,
            record_id=record_id,
        )
        if event_lock_error:
            return {
                "ok": False,
                "name": action_name,
                "message": event_lock_error,
                "record_id": target_record_id or record_id,
                "real_record_id": "",
            }
        operation_status = str(operation.get("status") or "")
        if has_remote_record_for_update and action_type in {"update", "end"} and notice_type != "事件通告":
            checkpoint_id = str((operation.get("result") or {}).get("undo_id") or "")
            checkpoint = cls.state_store.get_notice_undo_action(checkpoint_id) if checkpoint_id else None
            if (not checkpoint or checkpoint.get("status") == "failed") and operation_status not in {"remote_written", "completed"}:
                try:
                    checkpoint_id = cls._create_backend_undo_checkpoint(
                        action_type, {**data, "target_record_id": target_record_id},
                        remote_fields=remote_fields_for_action, job_id=str(payload.get("job_id") or operation_id),
                    )
                    if checkpoint_id:
                        cls._mark_notice_remote_operation(operation_id, status=operation_status, result={"undo_id": checkpoint_id})
                except Exception:
                    cls._release_event_operation_lock(event_lock_key, event_lock_owner)
                    raise
        robot_result: dict = {}
        remote_write_unverified = False
        verified_event_query: dict = {}
        already_applied = False
        if operation_status in {"remote_written", "completed"}:
            success, result = True, str(
                (operation.get("result") or {}).get("message")
                or target_record_id
            )
        else:
            reconciled = False
            reconciled_record_id = ""
            reconcile_message = ""
            reconcile_blocked = False
            if not operation.get("created") and not direct_event_update:
                try:
                    (
                        reconciled,
                        reconciled_record_id,
                        reconcile_message,
                        reconcile_blocked,
                    ) = cls._reconcile_notice_remote_intent(
                        operation_prepared,
                        operation,
                    )
                except Exception:
                    cls._release_event_operation_lock(
                        event_lock_key,
                        event_lock_owner,
                    )
                    event_lock_key = ""
                    event_lock_owner = ""
                    raise
            if reconciled:
                success, result = True, reconcile_message
                target_record_id = reconciled_record_id
                data["target_record_id"] = target_record_id
                data["record_id"] = target_record_id
                data["record_version"] = str(
                    operation_prepared.get("record_version") or ""
                )
            elif reconcile_blocked:
                success, result = False, (
                    reconcile_message
                    or "远端写入结果暂时无法确认，已停止重复提交。"
                )
            else:
                if (
                    notice_type == "事件通告"
                    and isinstance(prequery_result, dict)
                    and prequery_result
                ):
                    previous_fields = (
                        (previous_attempt.get("result") or {}).get("uncertain_written_fields")
                        if previous_attempt.get("status") == "failed" else None
                    )
                    already_applied, _already_error = (
                        cls._event_remote_fields_match_payload(
                            notice_payload,
                            prequery_result,
                            action="end" if action_type == "end" else "update",
                            expected_fields=previous_fields,
                        )
                    )
                if already_applied:
                    if previous_fields:
                        notice_payload._clipflow_written_fields = previous_fields
                    success, result = True, "已核对目标记录，本次不重复写入。"
                else:
                    if notice_type == "事件通告":
                        event_error = cls._event_followup_target_error(
                            data, target_record_id, (prequery_result or {}).get("fields") or {}
                        )
                        if event_error:
                            cls._release_event_operation_lock(event_lock_key, event_lock_owner)
                            return {"ok": False, "name": action_name, "message": event_error,
                                    "record_id": target_record_id, "real_record_id": ""}
                    try:
                        cls._mark_notice_remote_operation(
                            operation_id,
                            status="executing",
                            result=(
                                {
                                    "robot_delivery_state": "pending",
                                    "robot_message_uuid": cls._event_robot_message_uuid(
                                        operation_id
                                    ),
                                    "robot_payload": cls._event_robot_retry_payload(
                                        notice_payload
                                    ),
                                }
                                if notice_type == "事件通告"
                                else None
                            ),
                        )
                        if notice_type != "事件通告":
                            cls._stage_notice_robot_delivery(operation_id, notice_type, notice_payload)
                        cls._check_current_notice_actor()
                        success, result = update_bitable_record_by_payload(
                            target_record_id,
                            notice_type,
                            notice_payload,
                        )
                    except BitableWriteUncertainError as exc:
                        cls._mark_notice_remote_operation(
                            operation_id,
                            status="failed",
                            target_record_id=target_record_id,
                            result={
                                "retry_same_operation": bool(direct_event_update),
                                "uncertain_written_fields": (
                                    getattr(notice_payload, "_clipflow_written_fields", {})
                                    if direct_event_update else {}
                                ),
                            },
                            error=str(exc),
                        )
                        cls._release_event_operation_lock(event_lock_key, event_lock_owner)
                        event_lock_key = ""
                        event_lock_owner = ""
                        if direct_event_update:
                            return {
                                "ok": False,
                                "name": "更新",
                                "message": "上传失败：飞书更新响应超时，结果未确认。请重新截图后继续同一次更新。",
                                "record_id": target_record_id,
                                "target_record_id": target_record_id,
                                "operation_id": operation_id,
                                "retry_same_operation": True,
                                "remote_written": False,
                            }
                        raise
                    except Exception:
                        cls._release_event_operation_lock(
                            event_lock_key,
                            event_lock_owner,
                        )
                        event_lock_key = ""
                        event_lock_owner = ""
                        raise
        updated_record_version = ""
        if success and notice_type != "事件通告" and not resume_remote_written:
            written = dict(getattr(notice_payload, "_clipflow_written_fields", {}) or {})
            if written:
                data["_accepted_target_fields"] = {**remote_fields_for_action, **written}
                data["_accepted_target_at"] = time.time()
        if success:
            if direct_event_update:
                previous_result = operation.get("result") if isinstance(operation.get("result"), dict) else {}
                written_fields = dict((
                    previous_result.get("written_fields")
                    if operation_status in {"remote_written", "completed"}
                    else getattr(notice_payload, "_clipflow_written_fields", {})
                ) or {})
                if not written_fields:
                    written_fields = get_notice_handler(notice_type).build_update_fields(notice_payload)
                if not already_applied:
                    remote_fields_for_action = {**remote_fields_for_action, **written_fields}
                cls._mark_notice_remote_operation(
                    operation_id,
                    status="remote_written",
                    target_record_id=target_record_id,
                    result={
                        "record_id": target_record_id,
                        "message": str(result or target_record_id),
                        "written_fields": written_fields,
                        "remote_verified": True,
                    },
                )
                cls._save_event_local_fields(target_record_id, remote_fields_for_action, operation_id)
                verified_event_query = {"record_id": target_record_id, "fields": remote_fields_for_action}
                cls._rebase_remote_record_version(data, "")
            elif notice_type == "事件通告":
                try:
                    verified, updated_query, verify_error, robot_result = (
                        cls._verify_and_send_event_remote_write(
                            operation_id,
                            notice_payload,
                            target_record_id=target_record_id,
                            action="end" if action_type == "end" else "update",
                            result_message=str(result or target_record_id),
                            send_message=False,
                        )
                    )
                except Exception:
                    cls._release_event_operation_lock(
                        event_lock_key,
                        event_lock_owner,
                    )
                    event_lock_key = ""
                    event_lock_owner = ""
                    raise
                if verified:
                    verified_event_query = dict(updated_query or {})
                    remote_fields_for_action = dict(
                        updated_query.get("fields") or {}
                    )
                    updated_record_version = str(
                        updated_query.get("record_version") or ""
                    ).strip()
                    cls._rebase_remote_record_version(data, updated_record_version)
                else:
                    success = False
                    remote_write_unverified = True
                    result = (
                        f"多维写入后回读校验失败：{verify_error}"
                        "；本次未发送群消息。"
                    )
            else:
                cls._rebase_remote_record_version(data, "")
                cls._mark_notice_remote_operation(
                    operation_id,
                    status="remote_written",
                    target_record_id=target_record_id,
                    observed_record_version=updated_record_version,
                    result={
                        "record_id": target_record_id,
                        "message": str(result or ""),
                        "written_fields": dict(getattr(notice_payload, "_clipflow_written_fields", {}) or {}),
                    },
                )
        if not success:
            cls._release_event_operation_lock(event_lock_key, event_lock_owner)
            event_lock_key = ""
            event_lock_owner = ""
        if not success and not remote_write_unverified:
            cls._mark_notice_remote_operation(
                operation_id,
                status="failed",
                target_record_id=target_record_id,
                error=str(result or "多维更新失败。"),
            )
        if not success and checkpoint_id and not remote_write_unverified:
            cls.state_store.mark_notice_undo_action(
                checkpoint_id,
                "failed",
                error=str(result or "多维更新失败。"),
            )
        elif success and checkpoint_id:
            written = getattr(notice_payload, "_clipflow_written_fields", None)
            if written:
                cls.state_store.mark_notice_undo_action(
                    checkpoint_id, "available", payload_patch={"target_written_fields": written},
                )
        repair_project_queue_id = 0
        repair_project_queued = False
        repair_project_warning = ""
        repair_project_request: dict[str, Any] = {}
        target_end_confirmed = False
        if success and action_type == "end" and notice_type == "事件通告":
            transfer_requested = MaintenancePortalService._truthy_flag(
                data.get("transfer_to_overhaul")
            )
            if transfer_requested:
                scope_value: Any = data.get("scope")
                if not str(scope_value or "").strip():
                    building_values = (
                        data.get("building_codes")
                        or data.get("buildings")
                        or data.get("building")
                        or "ALL"
                    )
                    if isinstance(building_values, (list, tuple)):
                        scope_value = next(
                            (
                                str(item or "").strip()
                                for item in building_values
                                if str(item or "").strip()
                            ),
                            "ALL",
                        )
                    else:
                        scope_value = building_values
                time_text = str(
                    data.get("time_str")
                    or data.get("occurrence_date")
                    or ""
                ).strip()
                month_match = re.search(r"(\d{4})[-/年](\d{1,2})", time_text)
                source_month = (
                    f"{int(month_match.group(1)):04d}-{int(month_match.group(2)):02d}"
                    if month_match
                    else time.strftime("%Y-%m")
                )
                repair_project_request = {
                    "event_record_id": target_record_id,
                    "notice_data": data,
                    "remote_fields": remote_fields_for_action,
                    "scope": str(scope_value or "ALL"),
                    "source_month": source_month,
                }
        active_projection_warning = ""
        if success and action_type in {"end", "update"}:
            updated_active_payload = {
                **data,
                "record_id": target_record_id,
                "target_record_id": target_record_id,
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": False,
                "_upload_in_progress": False,
                "_last_upload_error": "",
                "binding_status": "bound",
            }
            if event_lock_owner:
                projection_lock_key = event_lock_key
                projection_lock_owner = event_lock_owner
                projection_lock_error = ""
                event_lock_key = ""
                event_lock_owner = ""
            else:
                projection_lock_key, projection_lock_owner, projection_lock_error = (
                    cls._acquire_event_operation_lock(
                        data,
                        action_type=f"{action_type}_projection",
                        target_record_id=target_record_id,
                        record_id=target_record_id,
                    )
                )
            try:
                if projection_lock_error:
                    active_projection_warning = projection_lock_error
                else:
                    work_type = str(
                        data.get("work_type")
                        or cls._notice_work_type_from_notice_type(notice_type)
                        or ""
                    ).strip()
                    if (
                        notice_type == "事件通告"
                        and verified_event_query
                    ):
                        ok_latest, latest_result = True, verified_event_query
                    else:
                        try:
                            ok_latest, latest_result = cls._projection_record(data, target_record_id, notice_type, operation_id,
                                allow_accepted=True)
                        except Exception as exc:
                            ok_latest, latest_result = False, str(exc)
                    latest_fields = (
                        latest_result.get("fields")
                        if ok_latest and isinstance(latest_result, dict)
                        else {}
                    )
                    if not ok_latest and cls._remote_record_not_found(latest_result):
                        cls._enqueue_active_delete_for_ended_notice(
                            data,
                            remote_record_id=target_record_id,
                            job_id=str(payload.get("job_id") or ""),
                        )
                        cls.state_store.mark_notice_identity_deleted(
                            work_type=work_type,
                            active_item_id=str(data.get("active_item_id") or ""),
                            source_record_id=canonical_source_record_id(data),
                            target_record_id=target_record_id,
                        )
                        cls._reconcile_source_ongoing_after_target_terminal()
                        active_projection_warning = (
                            "目标记录已被后续操作删除，未恢复目标未结束显示。"
                        )
                    elif not isinstance(latest_fields, dict) or not latest_fields:
                        active_projection_warning = (
                            "目标最新状态读取失败，已保留当前未结束显示等待对账。"
                        )
                        if action_type == "update" and ok_latest:
                            cls._remember_local_upload_target(
                                updated_active_payload,
                                notice_type=notice_type,
                                target_record_id=target_record_id,
                                action="update",
                                skip_remote_read=True,
                            )
                    else:
                        lifecycle = cls.service._target_record_lifecycle(
                            work_type=work_type,
                            notice_type=notice_type,
                            target_record={
                                "record_id": target_record_id,
                                "display_fields": latest_fields,
                            },
                        )
                        if lifecycle.get("finished"):
                            target_end_confirmed = True
                            if notice_type == "事件通告" and action_type == "end":
                                remote_fields_for_action = dict(latest_fields)
                                if repair_project_request:
                                    repair_project_request["remote_fields"] = dict(
                                        latest_fields
                                    )
                            active_projection_warning = cls._queue_source_end_sync({**data, 'operation_id': operation_id}, target_record_id, notice_type)
                            cls._enqueue_active_delete_for_ended_notice(
                                data,
                                remote_record_id=target_record_id,
                                job_id=str(payload.get("job_id") or ""),
                            )
                            cls.state_store.upsert_notice_identity(
                                {
                                    **data,
                                    "record_id": target_record_id,
                                    "target_record_id": target_record_id,
                                    "status": "已结束",
                                    "action": "end",
                                },
                                origin="qt_target_confirmed_finished",
                            )
                            cls._reconcile_source_ongoing_after_target_terminal()
                            if action_type == "update":
                                active_projection_warning = (
                                    "本次更新已被后续结束覆盖，未恢复未结束显示。"
                                )
                        elif lifecycle.get("active"):
                            if action_type == "end":
                                active_projection_warning = (
                                    "本次结束已被后续更新覆盖，通告仍在进行中。"
                                )
                            else:
                                latest_active_payload = (
                                    cls.service._target_snapshot_active_payload(
                                        work_type=work_type,
                                        notice_type=notice_type,
                                        target_record={
                                            "record_id": target_record_id,
                                            "display_fields": latest_fields,
                                        },
                                        current_payload=updated_active_payload,
                                    )
                                )
                                if notice_type == "事件通告":
                                    latest_active_payload["text"] = str(
                                        updated_active_payload.get("text") or ""
                                    )
                                    if str(updated_active_payload.get("progress") or "").strip():
                                        latest_active_payload["progress"] = str(
                                            updated_active_payload.get("progress") or ""
                                        )
                                latest_active_payload["action"] = "update"
                                cls._remember_local_upload_target(
                                    latest_active_payload,
                                    notice_type=notice_type,
                                    target_record_id=target_record_id,
                                    action="update",
                                    skip_remote_read=True,
                                )
                        else:
                            active_projection_warning = (
                                "目标最新状态无法确认，已保留当前未结束显示等待对账。"
                            )
            finally:
                cls._release_event_operation_lock(
                    projection_lock_key,
                    projection_lock_owner,
                )
        cls._release_event_operation_lock(event_lock_key, event_lock_owner)
        event_lock_key = ""
        event_lock_owner = ""
        if repair_project_request and target_end_confirmed:
            find_active_items = getattr(
                cls.state_store,
                "find_qt_active_items",
                None,
            )
            later_active = callable(find_active_items) and any(
                row.get("deleted_at") is None
                and str(row.get("notice_type") or "").strip() == "事件通告"
                for row in find_active_items(
                    active_item_id=str(data.get("active_item_id") or "").strip(),
                    record_id=target_record_id,
                )
            )
            if later_active:
                target_end_confirmed = False
                success = False
                result = "结束回读校验失败：已被后续更新覆盖，通告仍在进行中。"
                active_projection_warning = "未创建转检修维修单。"
                robot_result = {
                    "remote_written": True,
                    "remote_verified": False,
                    "robot_sent": False,
                    "robot_skipped": True,
                    "last_robot_error": "",
                }
                cls._finish_superseded_event_robot(
                    operation,
                    "本次结束已被后续更新覆盖。",
                )
        if repair_project_request and target_end_confirmed:
            try:
                repair_project_queue_id = cls.enqueue_event_repair_project(
                    **repair_project_request
                )
                repair_project_queued = repair_project_queue_id > 0
            except Exception as exc:
                repair_project_warning = (
                    f"事件已正常结束，但转检修任务创建失败：{exc}"
                )
        if notice_type != "事件通告":
            if success:
                cls._mark_notice_remote_operation(
                    operation_id, status="completed", target_record_id=target_record_id,
                    result={"local_projection_completed": True},
                )
            robot_result = (
                cls._robot_result_from_notice_payload(notice_payload)
                if success
                else {}
            )
        elif remote_write_unverified:
            robot_result = {
                "remote_written": True,
                "remote_verified": False,
            }
        result_message = str(result or "")
        if active_projection_warning:
            result_message = "；".join(
                item for item in (result_message, active_projection_warning) if item
            )
        if repair_project_queued:
            result_message = "；".join(
                item
                for item in (result_message, "转检修维修单已进入后台创建。")
                if item
            )
        if repair_project_warning:
            result_message = "；".join(
                item for item in (result_message, repair_project_warning) if item
            )
            robot_result["message_warning"] = "；".join(
                item
                for item in (
                    str(robot_result.get("message_warning") or "").strip(),
                    repair_project_warning,
                )
                if item
            )
        if success and notice_type == "事件通告":
            cls._mark_notice_remote_operation(
                operation_id,
                status="remote_written",
                target_record_id=target_record_id,
                result={"local_projection_completed": True},
            )
            robot_result = cls._send_deferred_event_robot(
                operation_id,
                notice_payload,
                target_record_id=target_record_id,
                result_message=result_message,
            )
            cls._mark_notice_remote_operation(
                operation_id,
                status=(
                    "remote_written"
                    if str(robot_result.get("last_robot_error") or "").strip()
                    else "completed"
                ),
                target_record_id=target_record_id,
                observed_record_version=updated_record_version,
                result={
                    "record_id": target_record_id,
                    "message": result_message,
                    "local_projection_completed": True,
                    **robot_result,
                },
                error=str(robot_result.get("last_robot_error") or ""),
            )
        cls._record_event_notice_operation_result(
            data,
            action_type=action_type,
            success=bool(success),
            record_id=target_record_id if success else "",
            message=result_message,
            robot_result=robot_result,
        )
        if success:
            cls._enqueue_qt_notice_followups(data, payload, operation_id, target_record_id, action_type)
        source_followup = {}
        if success and action_type == 'end' and canonical_source_record_id(data):
            operation = cls.state_store.get_notice_remote_operation(operation_id) or {}
            source_followup = {key: value for key, value in (operation.get('result') or {}).items()
                               if key in {'source_sync_state', 'source_sync_warning'}}
        return {
            "ok": bool(success),
            "name": action_name,
            "message": result_message,
            "record_id": target_record_id or record_id,
            "real_record_id": target_record_id if success else "",
            "target_record_id": target_record_id,
            "operation_id": operation_id,
            "remote_written": bool(success or remote_write_unverified),
            "repair_project_created": False,
            "repair_project_record_id": "",
            "repair_project_queued": repair_project_queued,
            "repair_project_queue_id": repair_project_queue_id,
            "repair_project_status": (
                "queued"
                if repair_project_queued
                else "failed" if repair_project_warning else "not_requested"
            ),
            "repair_project_warning": repair_project_warning,
            "record_version": updated_record_version,
            "today_in_progress_state": (
                today_in_progress_state if success else ""
            ),
            **robot_result,
            **source_followup,
        }

    @classmethod
    def _finalize_local_delete_after_remote(
        cls,
        *,
        operation_id: str,
        work_type: str,
        notice_type: str,
        active_item_id: str,
        source_record_id: str,
        target_record_id: str,
        checkpoint_id: str,
    ) -> dict:
        cleanup_result: dict[str, Any] = {}
        source_warning = ""
        try:
            if work_type == WORK_TYPE_CHANGE and source_record_id and not external_real_write_guard()['mock_external']:
                source_warning = cls.service.reconcile_deleted_change_plan_times(
                    source_record_id, target_record_id, checkpoint_key=checkpoint_id or operation_id,
                )
            cleanup_result = cls.service.discard_deleted_ongoing_state(
                {
                    "active_item_id": active_item_id,
                    "source_record_id": source_record_id,
                    "target_record_id": target_record_id,
                    "record_id": target_record_id,
                    "work_type": work_type,
                },
                scope="ALL",
                reset_source_plan=bool(source_record_id),
            )
            cls.state_store.mark_notice_identity_deleted(
                work_type=work_type,
                active_item_id=active_item_id,
                source_record_id=source_record_id,
                target_record_id=target_record_id,
            )
            _qt_deleted, qt_event_id = cls.state_store.delete_qt_active_item_and_enqueue(
                active_item_id=active_item_id,
                record_id=target_record_id,
                channel="qt_action",
                enqueue_if_missing=True,
                payload={
                    "kind": "active_delete",
                    "payload": {
                        "active_item_id": active_item_id,
                        "record_id": target_record_id,
                        "target_record_id": target_record_id,
                        "source_record_id": source_record_id,
                        "work_type": work_type,
                        "source": "remote_delete_finalize",
                    },
                },
            )
            if work_type in ALI_CONFIRMATION_TYPES:
                cls.stop_change_confirmation(
                    target_record_id,
                    reason="target_deleted",
                )
            if work_type in {WORK_TYPE_MAINTENANCE, WORK_TYPE_POLLING, WORK_TYPE_ADJUST}:
                cls.polling_work_orders().cancel_group(
                    target_record_id,
                    reason="target_deleted",
                )
            cls.delete_workbench_notice_drafts_for_target(target_record_id)
            from .event_priority import record_result
            deleted_payload = {"notice_type": notice_type, "work_type": work_type,
                               "active_item_id": active_item_id, "source_record_id": source_record_id,
                               "target_record_id": target_record_id}
            record_result(cls.state_store, deleted_payload, "delete", target_record_id)
            cls._cancel_waiting_notice(deleted_payload)
            cls.action_queue_event.set()
        except Exception as exc:
            if work_type == WORK_TYPE_CHANGE and source_record_id:
                message = f"目标多维记录已删除，关联计划时间或本地状态仍待核对。请重试原删除操作。{exc}"
            else:
                message = f"目标多维记录已删除，但本地显示清理失败；请再次点击删除完成本地清理：{exc}"
            cls._mark_notice_remote_operation(
                operation_id,
                status="remote_written",
                target_record_id=target_record_id,
                result={
                    "undo_id": checkpoint_id,
                    "remote_deleted": True,
                    "local_cleanup_error": str(exc),
                },
                error=str(exc),
            )
            return {
                "ok": False,
                "message": message,
                "operation_id": operation_id,
                "record_id": target_record_id,
                "active_item_id": active_item_id,
                "source_record_id": source_record_id,
                "work_type": work_type,
                "remote_deleted": True,
                "undo_id": checkpoint_id,
                "undo_available": bool(checkpoint_id),
            }
        cls._mark_notice_remote_operation(
            operation_id,
            status="completed",
            target_record_id=target_record_id,
            result={
                "undo_id": checkpoint_id,
                "remote_deleted": True,
                "message": source_warning,
                "local_cleanup_completed": True,
                "qt_event_id": qt_event_id,
                **cleanup_result,
            },
            error="",
        )
        if work_type == WORK_TYPE_POWER:
            cls.enqueue_cabinet_notice_batch(
                {"work_type": work_type, "notice_type": notice_type, "action": "delete",
                 "operation_id": operation_id},
                job_id=operation_id, target_record_id=target_record_id,
            )
        return {
            "ok": True,
            "message": source_warning,
            "operation_id": operation_id,
            "record_id": target_record_id,
            "active_item_id": active_item_id,
            "source_record_id": source_record_id,
            "work_type": work_type,
            "remote_deleted": True,
            "undo_id": checkpoint_id,
            "undo_available": bool(checkpoint_id),
            "local_cleanup_completed": True,
            "qt_event_id": qt_event_id,
            **cleanup_result,
        }

    @classmethod
    def execute_local_delete_active_item(cls, payload: dict) -> dict:
        payload = dict(payload or {})
        nested = payload.get("data_dict")
        if isinstance(nested, dict):
            payload = dict(nested)
        elif isinstance(payload.get("data"), dict):
            payload = dict(payload.get("data") or {})
        payload = normalize_notice_identity_payload(payload)
        target_record_id = canonical_target_record_id(payload)
        source_record_id = str(payload.get("source_record_id") or "").strip()
        active_item_id = str(payload.get("active_item_id") or "").strip()
        work_type = str(payload.get("work_type") or "").strip()
        try:
            identity = cls.state_store.resolve_notice_identity(
                work_type=work_type,
                active_item_id=active_item_id,
                source_record_id=source_record_id,
                target_record_id=(
                    target_record_id
                    if target_record_id and not is_local_record_id(target_record_id)
                    else ""
                ),
            )
        except Exception:
            identity = None
        if isinstance(identity, dict):
            identity_payload = (
                identity.get("payload")
                if isinstance(identity.get("payload"), dict)
                else {}
            )
            for key, value in identity_payload.items():
                current = payload.get(key)
                if current in (None, "", [], {}):
                    payload[key] = copy.deepcopy(value)
            resolved_target = str(identity.get("target_record_id") or "").strip()
            if payload.get("_web_event_delete") and resolved_target and resolved_target != target_record_id:
                return {"ok": False, "conflict": True, "remote_deleted": False,
                        "message": "网页事件的目标绑定已变化，请刷新后核对。"}
            if ((work_type or identity.get("work_type")) in {"maintenance", "change", "repair", "power", "polling", "adjust"}
                    and target_record_id and not is_local_record_id(target_record_id)
                    and resolved_target and resolved_target != target_record_id):
                return {
                    "ok": False, "conflict": True, "remote_deleted": False,
                    "record_id": target_record_id, "active_item_id": active_item_id,
                    "message": "通告目标关联已变化，请重新打开当前未结束通告后删除，未执行删除。",
                }
            identity_finished = any(
                MaintenancePortalService._target_status_is_finished(value)
                for value in (
                    identity.get("status"),
                    identity_payload.get("status"),
                    identity_payload.get("target_record_status"),
                )
            )
            if identity_finished and not target_record_id:
                for field_name in ("record_id", "target_record_id"):
                    if str(payload.get(field_name) or "").strip() == resolved_target:
                        payload.pop(field_name, None)
            if resolved_target and not identity_finished:
                target_record_id = resolved_target
            active_item_id = active_item_id or str(
                identity.get("active_item_id") or ""
            ).strip()
            source_record_id = source_record_id or str(
                identity.get("source_record_id") or ""
            ).strip()
            work_type = work_type or str(identity.get("work_type") or "").strip()
        payload = normalize_notice_identity_payload(payload)
        target_record_id = (
            target_record_id or canonical_target_record_id(payload)
        )
        source_record_id = (
            source_record_id
            or str(payload.get("source_record_id") or "").strip()
        )
        active_item_id = (
            active_item_id
            or str(payload.get("active_item_id") or "").strip()
        )
        work_type = work_type or str(payload.get("work_type") or "").strip()
        notice_type = str(payload.get("notice_type") or "").strip()
        if not target_record_id and notice_type == "事件通告":
            target_record_id = cls._event_target_from_identity_map(payload)
            if target_record_id:
                payload["target_record_id"] = target_record_id
                payload["record_id"] = target_record_id
        if (
            not notice_type
            or not target_record_id
            or is_local_record_id(target_record_id)
            or bool(payload.get("_is_placeholder_record"))
        ):
            if notice_type:
                local_result = cls.execute_local_remove_active_item(
                    {"data_dict": payload}
                )
                if bool(local_result.get("ok")):
                    return {
                        **local_result,
                        "message": "",
                        "local_only_removed": True,
                        "local_cleanup_completed": True,
                    }
                return local_result
            return {
                "ok": False,
                "message": (
                    "当前通告缺少通告类型，不能安全执行删除。"
                ),
                "record_id": target_record_id,
                "active_item_id": active_item_id,
                "remote_deleted": False,
            }
        payload["target_record_id"] = target_record_id
        payload["record_id"] = target_record_id
        operation_id = str(
            payload.get("operation_id")
            or payload.get("job_id")
            or f"delete:{uuid.uuid4().hex}"
        ).strip()
        recoverable_lookup = getattr(
            cls.state_store,
            "find_recoverable_notice_remote_operation",
            None,
        )
        recoverable_operation = (
            recoverable_lookup(
                operation_type="delete",
                target_record_id=target_record_id,
            )
            if callable(recoverable_lookup)
            else None
        )
        if isinstance(recoverable_operation, dict):
            recoverable_operation_id = str(
                recoverable_operation.get("operation_id") or ""
            ).strip()
            if recoverable_operation_id:
                operation_id = recoverable_operation_id
        lock_key, lock_owner, lock_error = cls._acquire_event_operation_lock(
            payload,
            action_type="delete",
            target_record_id=target_record_id,
            record_id=target_record_id,
        )
        if lock_error:
            return {
                "ok": False,
                "conflict": True,
                "message": lock_error,
                "record_id": target_record_id,
                "active_item_id": active_item_id,
                "remote_deleted": False,
            }
        supports_undo = callable(
            getattr(cls.service, "create_notice_undo_checkpoint", None)
        )
        checkpoint_id = ""
        remote_deleted = False
        try:
            operation = cls._begin_notice_remote_operation(
                operation_id=operation_id,
                operation_type="delete",
                lock_key=lock_key,
                request={
                    "notice_type": notice_type,
                    "work_type": work_type,
                    "active_item_id": active_item_id,
                    "source_record_id": source_record_id,
                    "target_record_id": target_record_id,
                },
                target_record_id=target_record_id,
                expected_record_version=cls._expected_remote_record_version(payload),
            )
            if operation.get("conflict"):
                return {
                    "ok": False,
                    "message": str(
                        operation.get("message") or "删除操作编号冲突。"
                    ),
                    "record_id": target_record_id,
                    "active_item_id": active_item_id,
                    "remote_deleted": False,
                }
            operation_status = str(operation.get("status") or "")
            if operation_status == "completed":
                result_payload = (
                    operation.get("result")
                    if isinstance(operation.get("result"), dict)
                    else {}
                )
                return {
                    "ok": True,
                    "message": str(result_payload.get("message") or ""),
                    "record_id": target_record_id,
                    "active_item_id": active_item_id,
                    "source_record_id": source_record_id,
                    "work_type": work_type,
                    "remote_deleted": True,
                    "undo_id": str(result_payload.get("undo_id") or ""),
                    "undo_available": bool(result_payload.get("undo_id")),
                    "local_cleanup_completed": bool(
                        result_payload.get("local_cleanup_completed")
                    ),
                    "work_status_removed": int(
                        result_payload.get("work_status_removed") or 0
                    ),
                    "daily_summary_removed": int(
                        result_payload.get("daily_summary_removed") or 0
                    ),
                    "source_plan_reset": bool(
                        result_payload.get("source_plan_reset")
                    ),
                    "qt_event_id": int(result_payload.get("qt_event_id") or 0),
                    "deduped": True,
                }
            if operation_status == "remote_written":
                remote_deleted = True
                checkpoint_id = str(
                    (operation.get("result") or {}).get("undo_id") or ""
                )
            else:
                guard = external_real_write_guard()
                checkpoint_fields: dict[str, Any] = {}
                query_result: dict[str, Any] = {}
                if guard.get("mock_external"):
                    current_record_version = ""
                else:
                    ok_query, raw_query_result = query_record_by_id(
                        target_record_id,
                        notice_type,
                    )
                    if not ok_query or not isinstance(raw_query_result, dict):
                        prior_result = (
                            operation.get("result")
                            if isinstance(operation.get("result"), dict)
                            else {}
                        )
                        if cls._remote_record_not_found(raw_query_result):
                            checkpoint_id = str(
                                prior_result.get("undo_id") or ""
                            )
                            cls._mark_notice_remote_operation(
                                operation_id,
                                status="remote_written",
                                target_record_id=target_record_id,
                                result={
                                    "undo_id": checkpoint_id,
                                    "remote_deleted": True,
                                    "reconciled_missing_remote": True,
                                },
                                error="",
                            )
                            cls._record_event_notice_operation_result(
                                payload,
                                action_type="delete",
                                success=True,
                                record_id=target_record_id,
                                message=(
                                    "目标记录已不存在，已直接清理本地通告。"
                                ),
                            )
                            return cls._finalize_local_delete_after_remote(
                                operation_id=operation_id,
                                work_type=work_type,
                                notice_type=notice_type,
                                active_item_id=active_item_id,
                                source_record_id=source_record_id,
                                target_record_id=target_record_id,
                                checkpoint_id=checkpoint_id,
                            )
                        if cls._remote_record_data_not_ready(raw_query_result):
                            message = (
                                "删除暂未执行：飞书多维表正在计算，系统已自动重试但数据仍未就绪。"
                                "目标多维记录和本地显示均未删除，请稍后重试。"
                            )
                        else:
                            message = (
                                "已阻止删除：无法读取目标多维记录，"
                                f"本地显示已保留。查询结果：{raw_query_result}"
                            )
                        cls._mark_notice_remote_operation(
                            operation_id,
                            status="failed",
                            error=message,
                        )
                        return {
                            "ok": False,
                            "message": message,
                            "record_id": target_record_id,
                            "active_item_id": active_item_id,
                            "remote_deleted": False,
                        }
                    query_result = raw_query_result
                    checkpoint_fields = (
                        query_result.get("fields")
                        if isinstance(query_result.get("fields"), dict)
                        else {}
                    )
                    current_record_version = str(
                        query_result.get("record_version") or ""
                    ).strip()
                    expected_record_version = cls._expected_remote_record_version(
                        payload,
                        operation=operation,
                    )
                    if (
                        expected_record_version
                        and current_record_version
                        and expected_record_version != current_record_version
                    ):
                        log_warning(
                            "删除请求携带的本地记录版本已过期，已先按业务身份"
                            "核对目标记录，再采用远端当前版本继续执行: "
                            f"record_id={target_record_id}"
                        )
                        payload["_record_version_rebased"] = True
                    cls._rebase_remote_record_version(
                        payload,
                        current_record_version or expected_record_version,
                    )
                    delete_allowed, delete_guard_message = (
                        cls._validate_notice_delete_target(
                            payload,
                            checkpoint_fields,
                        )
                    )
                    if not delete_allowed:
                        cls._mark_notice_remote_operation(
                            operation_id,
                            status="failed",
                            observed_record_version=current_record_version,
                            error=delete_guard_message,
                        )
                        return {
                            "ok": False,
                            "message": delete_guard_message,
                            "record_id": target_record_id,
                            "active_item_id": active_item_id,
                            "remote_deleted": False,
                        }
                if supports_undo:
                    checkpoint_payload = dict(payload)
                    checkpoint_payload.pop("operation_id", None)
                    checkpoint_payload.pop("expected_record_version", None)
                    checkpoint_id = cls._create_backend_undo_checkpoint(
                        "delete",
                        checkpoint_payload,
                        remote_fields=checkpoint_fields,
                        remote_missing=False,
                        job_id=str(payload.get("job_id") or operation_id),
                    )
                cls._mark_notice_remote_operation(
                    operation_id,
                    status="verified",
                    observed_record_version=current_record_version,
                    result={"undo_id": checkpoint_id},
                )
                if guard.get("mock_external"):
                    ok, result = True, target_record_id
                else:
                    ok, result = delete_bitable_record(
                        target_record_id,
                        notice_type,
                    )
                if not ok:
                    result_message = str(result or "多维记录删除失败。")
                    if cls._remote_record_data_not_ready(result_message):
                        result_message = (
                            "删除暂未执行：飞书多维表正在计算，系统已自动重试但仍未完成。"
                            "目标多维记录和本地显示均未删除，请稍后重试。"
                        )
                    if checkpoint_id:
                        cls.state_store.mark_notice_undo_action(
                            checkpoint_id,
                            "failed",
                            error=result_message,
                        )
                    cls._mark_notice_remote_operation(
                        operation_id,
                        status="failed",
                        error=result_message,
                    )
                    cls._record_event_notice_operation_result(
                        payload,
                        action_type="delete",
                        success=False,
                        record_id=target_record_id,
                        message=result_message,
                    )
                    return {
                        "ok": False,
                        "message": result_message,
                        "record_id": target_record_id,
                        "active_item_id": active_item_id,
                        "remote_deleted": False,
                    }
                remote_deleted = True
                cls._mark_notice_remote_operation(
                    operation_id,
                    status="remote_written",
                    target_record_id=target_record_id,
                    observed_record_version=current_record_version,
                    result={
                        "undo_id": checkpoint_id,
                        "remote_deleted": True,
                    },
                )
                cls._record_event_notice_operation_result(
                    payload,
                    action_type="delete",
                    success=True,
                    record_id=target_record_id,
                    message="远端记录已删除。",
                )
            return cls._finalize_local_delete_after_remote(
                operation_id=operation_id,
                work_type=work_type,
                notice_type=notice_type,
                active_item_id=active_item_id,
                source_record_id=source_record_id,
                target_record_id=target_record_id,
                checkpoint_id=checkpoint_id,
            )
        finally:
            cls._release_event_operation_lock(lock_key, lock_owner)

    @classmethod
    def execute_local_remove_active_item(cls, payload: dict) -> dict:
        payload = dict(payload or {})
        nested = payload.get("data_dict")
        if isinstance(nested, dict):
            payload = dict(nested)
        elif isinstance(payload.get("data"), dict):
            payload = dict(payload.get("data") or {})
        payload = normalize_notice_identity_payload(payload)
        target_record_id = canonical_target_record_id(payload)
        source_record_id = str(payload.get("source_record_id") or "").strip()
        active_item_id = str(payload.get("active_item_id") or "").strip()
        work_type = str(payload.get("work_type") or "").strip()
        if not target_record_id:
            try:
                identity = cls.state_store.resolve_notice_identity(
                    work_type=work_type,
                    active_item_id=active_item_id,
                    source_record_id=source_record_id,
                    target_record_id="",
                )
            except Exception:
                identity = None
            if isinstance(identity, dict):
                target_record_id = str(identity.get("target_record_id") or "").strip()
                active_item_id = active_item_id or str(identity.get("active_item_id") or "").strip()
        elif not active_item_id:
            try:
                identity = cls.state_store.resolve_notice_identity(
                    work_type=work_type,
                    active_item_id="",
                    source_record_id=source_record_id,
                    target_record_id=target_record_id,
                )
            except Exception:
                identity = None
            if isinstance(identity, dict):
                active_item_id = str(identity.get("active_item_id") or "").strip()
        if not active_item_id and not target_record_id and not source_record_id:
            return {"ok": False, "message": "缺少本地移除所需的通告标识。"}
        cleanup_result: dict[str, Any] = {}
        local_cleanup_completed = True
        if source_record_id:
            try:
                cleanup_result = cls.service.discard_deleted_ongoing_state(
                    payload,
                    scope=str(payload.get("scope") or "ALL"),
                    reset_source_plan=True,
                )
            except Exception as exc:
                return {
                    "ok": False,
                    "message": f"恢复源表事项可点击状态失败: {exc}",
                    "record_id": "",
                    "active_item_id": active_item_id,
                    "remote_deleted": False,
                }
        try:
            qt_removed, qt_event_id = cls.state_store.delete_qt_active_item_and_enqueue(
                active_item_id=active_item_id,
                record_id=target_record_id,
                channel="qt_action",
                payload={
                    "kind": "active_delete",
                    "payload": {
                        "active_item_id": active_item_id,
                        "record_id": target_record_id,
                        "target_record_id": target_record_id,
                        "source_record_id": source_record_id,
                        "work_type": work_type,
                        "source": "local_remove",
                    },
                },
            )
        except Exception as exc:
            return {
                "ok": False,
                "message": f"本地活动通告移除失败: {exc}",
                "record_id": target_record_id,
                "active_item_id": active_item_id,
                "remote_deleted": False,
            }
        already_absent = False
        if not qt_removed:
            try:
                matching_rows = []
                for row in cls.state_store.list_qt_active_items():
                    row_payload = (
                        row.get("payload")
                        if isinstance(row.get("payload"), dict)
                        else {}
                    )
                    row_active_id = str(
                        row.get("active_item_id")
                        or row_payload.get("active_item_id")
                        or ""
                    ).strip()
                    row_target_id = str(
                        canonical_target_record_id(row_payload)
                        or row.get("record_id")
                        or ""
                    ).strip()
                    row_source_id = str(
                        canonical_source_record_id(row_payload) or ""
                    ).strip()
                    if (
                        (active_item_id and row_active_id == active_item_id)
                        or (target_record_id and row_target_id == target_record_id)
                        or (source_record_id and row_source_id == source_record_id)
                    ):
                        matching_rows.append(row)
                if matching_rows:
                    return {
                        "ok": False,
                        "message": "本地活动通告仍然存在，未完成删除。",
                        "record_id": target_record_id,
                        "active_item_id": active_item_id,
                        "remote_deleted": False,
                    }
                already_absent = True
            except Exception as exc:
                return {
                    "ok": False,
                    "message": f"本地活动通告移除结果校验失败: {exc}",
                    "record_id": target_record_id,
                    "active_item_id": active_item_id,
                    "remote_deleted": False,
                }
        identity_removed = False
        try:
            identity_removed = cls.state_store.mark_notice_identity_deleted(
                work_type=work_type,
                active_item_id=active_item_id,
                source_record_id=source_record_id,
                target_record_id=target_record_id,
            )
        except Exception:
            identity_removed = False
        cls.delete_workbench_notice_drafts_for_target(target_record_id)
        from .event_priority import record_result
        record_result(cls.state_store, payload, "remove", target_record_id)
        cls._cancel_waiting_notice(payload)
        cls.action_queue_event.set()
        return {
            "ok": True,
            "message": "",
            "record_id": target_record_id,
            "active_item_id": active_item_id,
            "qt_removed": bool(qt_removed),
            "already_absent": bool(already_absent),
            "identity_removed": bool(identity_removed),
            "remote_deleted": False,
            "qt_event_id": qt_event_id,
            "local_cleanup_completed": local_cleanup_completed,
            **cleanup_result,
        }

    @classmethod
    def execute_local_today_progress_update(cls, payload: dict) -> dict:
        payload = dict(payload or {})
        record_id = str(
            payload.get("target_record_id") or payload.get("record_id") or ""
        ).strip()
        notice_type = str(payload.get("notice_type") or "").strip()
        field_name = str(payload.get("field_name") or "").strip()
        field_value = payload.get("field_value")
        if not record_id or not notice_type or not field_name:
            return {
                "ok": False,
                "message": "缺少今日是否进行所需参数。",
                "record_id": record_id,
            }
        ok, result = update_bitable_record_fields(
            record_id,
            notice_type,
            {field_name: field_value},
        )
        projection_warning = ""
        event_ids: list[str] = []
        if ok:
            state_text = str(field_value or "").strip()
            if state_text == "是":
                normalized_state = "yes"
            elif state_text == "否":
                normalized_state = "no"
            else:
                normalized_state = "unknown"
            try:
                active_item_id = str(payload.get("active_item_id") or "").strip()
                for item in cls.state_store.list_qt_active_items():
                    item_record_id = str(item.get("record_id") or "").strip()
                    item_active_id = str(item.get("active_item_id") or "").strip()
                    if (
                        (record_id and item_record_id == record_id)
                        or (active_item_id and item_active_id == active_item_id)
                    ):
                        event_payload = dict(item.get("payload") or {})
                        event_payload.setdefault("active_item_id", item_active_id)
                        event_payload["record_id"] = record_id
                        event_payload["target_record_id"] = record_id
                        event_payload["today_in_progress_state"] = normalized_state
                        event_payload.pop("_today_in_progress_syncing", None)
                        cls.state_store.upsert_qt_active_item(
                            event_payload,
                            section=str(item.get("section") or "other"),
                            sort_order=int(item.get("sort_order") or 0),
                            origin=str(item.get("origin") or event_payload.get("origin") or "qt"),
                        )
                        event_ids.append(
                            cls.state_store.enqueue_outbox_event(
                                "qt_action",
                                {
                                    "kind": "active_upsert",
                                    "payload": {
                                        "item": {
                                            "active_item_id": str(
                                                event_payload.get("active_item_id")
                                                or item_active_id
                                            ),
                                            "record_id": record_id,
                                            "notice_type": notice_type,
                                            "section": str(item.get("section") or "other"),
                                            "sort_order": int(item.get("sort_order") or 0),
                                            "origin": str(
                                                item.get("origin")
                                                or event_payload.get("origin")
                                                or "qt"
                                            ),
                                            "payload": event_payload,
                                        },
                                        "source": "qt",
                                    },
                                },
                            )
                        )
                cls.clear_payload_cache()
                if hasattr(cls.service, "_touch_state_cache_version"):
                    cls.service._touch_state_cache_version()
            except Exception as exc:
                projection_warning = str(exc)
        return {
            "ok": bool(ok),
            "message": str(result or ""),
            "record_id": record_id,
            "today_in_progress_state": (
                "yes" if str(field_value or "").strip() == "是"
                else "no" if str(field_value or "").strip() == "否"
                else "unknown"
            ),
            "event_ids": event_ids,
            "projection_warning": projection_warning,
        }

    @classmethod
    def _check_current_notice_actor(cls):
        from .notice_actions import CURRENT_NOTICE_JOB, check_notice_job_impersonation
        if CURRENT_NOTICE_JOB.get():
            check_notice_job_impersonation(cls, CURRENT_NOTICE_JOB.get())

    @classmethod
    def _hold_for_active_event(cls, job_id: str) -> bool:
        return cls.service.hold_action_job_for_event(job_id)

    @classmethod
    def _cancel_waiting_notice(cls, payload: dict) -> None:
        jobs = cls.state_store.list_documents(STATE_NS_ACTION_JOB)
        if any(row["payload"].get("was_event_waiting") and row["payload"].get("phase") not in {"success", "failed", "cancelled"} for row in jobs):
            cls.service.cancel_event_waiting_notice(payload)

    @classmethod
    def _process_qt_event_wait_job(cls, job_id: str, job: dict) -> None:
        command = copy.deepcopy(job["qt_request"])
        prior = cls.service.get_job(job.get("depends_on_job_id") or "") or {}
        prior_result = prior.get("qt_result") or {}
        if prior.get("phase") == "success" and prior_result.get("real_record_id"):
            command["data_dict"].update(target_record_id=prior_result["real_record_id"],
                record_version=prior_result.get("record_version") or "")
        try:
            cls.service.mark_job(job_id, phase="uploading")
        except Exception:
            logging.exception("排队通告执行状态保存失败，保留原任务: job_id=%s", job_id)
            try:
                cls.state_store.requeue_runtime_queue_item("qt_action", job_id, available_at=time.time() + 5)
            except Exception:
                logging.exception("排队通告等待原队列租约恢复: job_id=%s", job_id)
            return
        try:
            result = cls.execute_local_notice_upload(command, _queued_job_id=job_id)
        except Exception as exc:
            from .notice_actions import NoticeJobPermissionDenied, NoticeImpersonationPending
            if isinstance(exc, (NoticeJobPermissionDenied, NoticeImpersonationPending)):
                raise
            result = {"ok": False, "message": str(exc),
                      "record_id": (command.get("data_dict") or {}).get("record_id") or ""}
        cls._finish_qt_event_wait_job(job_id, command, result)

    @classmethod
    def _finish_qt_event_wait_job(cls, job_id: str, command: dict, result: dict) -> None:
        # Keep explicit user resumes from racing an older attempt's bookkeeping.
        with cls.service._jobs_lock:
            job = cls.service._jobs[job_id]
            if job.get("qt_result"):
                result = job["qt_result"]
                command = job["qt_request"]
            else:
                job.update(qt_result=copy.deepcopy(result), qt_request=copy.deepcopy(command),
                           qt_completion_pending=True, upload_finished_at=time.time())
            terminal = {**job, "phase": "success" if result.get("ok") else "failed",
                "qt_completion_pending": True,
                "message_warning": "" if job.get("qt_completion_pending") else job.get("message_warning") or "",
                "error": "" if result.get("ok") else result.get("message") or "上传未完成",
                "record_id": result.get("real_record_id") or result.get("record_id") or "",
                "updated_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M")}
            terminal.update(cls.service.classify_job_error(terminal["error"]))
            try:
                # A terminal job and its Qt completion receipt commit together.
                cls.state_store.enqueue_outbox_event("qt_action", {
                    "kind": "notice_wait_result", "idempotency_key": f"event_wait:{job_id}:result:{int(job.get('event_wait_attempt') or 0)}",
                    "payload": {"job_id": job_id, "attempt": int(job.get("event_wait_attempt") or 0), "command": command, "result": result},
                }, documents={(STATE_NS_ACTION_JOB, job_id): terminal})
                job.update(terminal)
                if job.get("business_audit_id"):
                    from .operation_audit import finish_business_audit
                    audit = finish_business_audit(cls.state_store, job["business_audit_id"], success=bool(result.get("ok")),
                        result=result, error=terminal["error"],
                        remote_written=bool(result.get("ok") or result.get("remote_written")))
                    if not audit:
                        raise OSError("通告结果已保存，审计记录待恢复")
                cls.state_store.put_action_job_with_queue({**job, "qt_completion_pending": False})
                job["qt_completion_pending"] = False
            except Exception:
                logging.exception("排队通告结果记账待恢复，不重复发送: job_id=%s", job_id)
                if job.get("phase") not in {"success", "failed"}:
                    job.update(phase="upload_waiting", wait_reason="", message_warning="发送结果待本地确认，请勿重复提交。")
                    try:
                        cls.state_store.put_document(STATE_NS_ACTION_JOB, job_id, job)
                    except Exception:
                        logging.exception("排队通告结果暂存失败，将按原操作标识恢复: job_id=%s", job_id)
                try:
                    cls.state_store.requeue_runtime_queue_item("qt_action", job_id, available_at=time.time() + 5)
                except Exception:
                    logging.exception("排队通告结果等待原队列租约恢复: job_id=%s", job_id)

    @classmethod
    def _process_maintenance_action_job(cls, job_id: str) -> None:
        from .notice_actions import (notice_job_impersonation, NoticeImpersonationPending,
                                     NoticeJobPermissionDenied, finish_notice_job_audit)
        try:
            job = cls.service.get_job(job_id) or {}
            if job.get('impersonation_audit_pending') and job.get('phase') in {'success', 'failed', 'cancelled'}:
                finish_notice_job_audit(cls, job_id)
                if job.get('execution_origin') == 'qt_local' and job.get('qt_completion_pending') and job.get('qt_result'):
                    cls._finish_qt_event_wait_job(job_id, job['qt_request'], job['qt_result'])
                    if (cls.service.get_job(job_id) or {}).get('qt_completion_pending'):
                        raise NoticeImpersonationPending('Qt 通告结果已保存，原结果回执待恢复。')
                cls.state_store.mark_runtime_queue_item('qt_action', job_id, 'done' if job['phase'] == 'success' else 'failed')
                return
            request = job.get('request') or {}
            use_idle_connection = (isinstance(cls.state_store, LanPortalStateStore)
                and request.get('_web_action_request') and request.get('work_type') != WORK_TYPE_EVENT
                and request.get('action') in {'start', 'update', 'end'})
            with notice_job_impersonation(cls, job_id), (
                cls.state_store.keep_wal_open() if use_idle_connection else nullcontext()
            ):
                cls._process_maintenance_action_job_impl(job_id)
                finish_notice_job_audit(cls, job_id)
        except NoticeImpersonationPending as exc:
            # No remote work has started on this attempt; retain the accepted job/receipt.
            cls.state_store.requeue_runtime_queue_item('qt_action', job_id,
                available_at=time.time() + 5, error=str(exc))
        except (NoticeJobPermissionDenied, PortalError) as exc:
            job = cls.service.get_job(job_id) or {}
            if not (job.get('request') or {}).get('_admin_impersonation_id'):
                raise
            receipt = cls._get_notice_remote_operation(f'notice_action:{job_id}') or {}
            written = bool(job.get('remote_written') or job.get('message_sent')
                           or receipt.get('status') in {'remote_written', 'completed'}
                           or (job.get('qt_result') or {}).get('ok'))
            message = ('原任务已部分完成，' if written else '原任务尚未执行，') + '代登录双方当前权限或任务绑定核验未通过，后续执行已停止；已发生结果保留，请勿重复发送。'
            cls.service.mark_job(job_id, phase='cancelled', partial=written,
                error=message, error_category='permission_denied', error_retryable=False,
                message_warning=message, impersonation_blocked=True, qt_phase='cancelled',
                queue_position=0, qt_queue_position=0, upload_queue_position=0)
            cls.state_store.mark_runtime_queue_item('qt_action', job_id, 'failed', error=message)
            if job.get('business_audit_id'):
                try:
                    finish_notice_job_audit(cls, job_id)
                except NoticeImpersonationPending as audit_error:
                    cls.state_store.requeue_runtime_queue_item('qt_action', job_id,
                        available_at=time.time() + 5, error=str(audit_error))

    @classmethod
    def _prefetch_web_end_target(cls, job, stack):
        request = job.get('request') or {}
        target = canonical_target_record_id(request)
        notice_type = request.get('notice_type')
        actor = request.get('_auth_open_id')
        if (not isinstance(cls.state_store, LanPortalStateStore)
                or not target or is_local_record_id(target) or not actor
                or request.get('action') != 'end' or not request.get('_web_action_request')
                or request.get('work_type') not in {WORK_TYPE_MAINTENANCE, WORK_TYPE_CHANGE, WORK_TYPE_REPAIR}
                or notice_type not in {NOTICE_TYPE_MAINTENANCE, NOTICE_TYPE_CHANGE, NOTICE_TYPE_REPAIR}
                or job.get('remote_intent') or job.get('message_first') or job.get('restart_recovered')
                or job.get('execution_origin') == 'qt_local' or job.get('was_event_waiting')
                or request.get('_admin_impersonation_id') or request.get('_topic_delegation_id')):
            return None
        guard = external_real_write_guard()
        if guard['mock_external'] or not guard['real_write_allowed']:
            return None
        from .module_access import require_module
        session = {'user': {'open_id': actor}}
        require_module(cls.auth_manager, session, request['work_type'])
        if not cls.auth_manager.scope_allowed(session, request.get('scope') or 'ALL'):
            raise PortalError('当前楼栋权限已变化，未投递通告。')
        key, owner, error = cls._acquire_event_operation_lock(
            request, action_type='end', target_record_id=target, record_id=target,
        )
        if error or not key or not owner:
            return None
        stack.callback(cls._release_event_operation_lock, key, owner)

        def fetch():
            result = query_record_by_id(target, notice_type)
            return time.monotonic(), result

        # The action queue bounds concurrent jobs, with one target read per job.
        executor = stack.enter_context(ThreadPoolExecutor(max_workers=1, thread_name_prefix='NoticeEndTarget'))
        future = executor.submit(fetch)

        def check_lock():
            if not cls.state_store.renew_notice_operation_lock(key, owner):
                raise PortalError('通告操作锁已过期，未使用旧数据写入，请重新提交。')

        def read():
            finished_at, result = future.result()
            # Slow local preparation can outlive the usefulness of the response.
            return (finished_at, result) if time.monotonic() - finished_at <= .5 else fetch()

        return (request['work_type'], notice_type, target), read, check_lock

    @classmethod
    def _process_maintenance_action_job_impl(cls, job_id: str) -> None:
        remote_operation_id = f"notice_action:{job_id}"
        topic_token, topic_check_pending = None, False
        end_target = ExitStack()
        prefetched_end = None
        use_prefetched_end = False
        try:
            current_job = cls.service.get_job(job_id) or {}
            queued_request = current_job.get('request') or {}
            grant_id = queued_request.get('_topic_delegation_id')
            if grant_id:
                topic_check_pending = True
                from .portal_auth import TOPIC_EXECUTION, TopicDelegations
                registry = getattr(cls.auth_manager, '_topic_delegations', None)
                if registry is None:
                    registry = cls.auth_manager._topic_delegations = TopicDelegations(cls.auth_manager, cls.state_store)
                delegated = registry.resume(grant_id, queued_request.get('_auth_open_id'))
                delegated.check_job(queued_request)
                delegated.audit('queue_execution', operation_id=job_id)
                topic_token = TOPIC_EXECUTION.set(delegated)
                topic_check_pending = False
            if current_job.get("execution_origin") == "qt_local" and current_job.get("qt_result"):
                cls._finish_qt_event_wait_job(job_id, current_job["qt_request"], current_job["qt_result"])
                return
            try:
                held = cls._hold_for_active_event(job_id)
            except Exception:
                logging.exception("事件状态保存失败，保留原通告队列: job_id=%s", job_id)
                try:
                    cls.state_store.requeue_runtime_queue_item("qt_action", job_id, available_at=time.time() + 5)
                except Exception:
                    logging.exception("通告等待原队列租约恢复: job_id=%s", job_id)
                return
            if held:
                return
            if current_job.get("was_event_waiting"):
                request = current_job.get("request") or {}
                if request.get("_web_action_request"):
                    session = {"user": {"open_id": request.get("_auth_open_id")}}
                    from .module_access import require_module
                    require_module(cls.auth_manager, session, request.get("work_type"))
                    if not cls.auth_manager.scope_allowed(session, request.get("scope") or "ALL"):
                        raise PortalError("排队期间楼栋权限已变化，请重新核对。")
                dependency = current_job.get("depends_on_job_id") or ""
                predecessor = cls.service.get_job(dependency) or {}
                if dependency and (not predecessor or predecessor.get("phase") != "success"):
                    raise PortalError("同一通告前序操作未成功，已停止自动执行，请核对原任务。")
                if current_job.get("execution_origin") == "qt_local":
                    cls._process_qt_event_wait_job(job_id, current_job)
                    return
            if current_job.get("superseded_by_job_id"):
                cls.state_store.mark_runtime_queue_item("qt_action", job_id, "failed", error="旧任务已被最新提交替代。")
                return
            remote_record_id = str(
                current_job.get("remote_record_id")
                or current_job.get("target_record_id")
                or current_job.get("record_id")
                or ""
            ).strip()
            remote_already_written = bool(current_job.get("remote_written")) and bool(
                remote_record_id
            )
            if remote_already_written:
                stored_prepared = current_job.get("prepared")
                if not isinstance(stored_prepared, dict) or not stored_prepared:
                    raise RuntimeError(
                        "远端写入已完成，但本地缺少可重放的通告参数，请联系管理员核对。"
                    )
                prepared = dict(stored_prepared)
                prepared["message_sent"] = bool(
                    current_job.get("message_sent")
                    or prepared.get("message_sent")
                )
                stored_operation = (
                    cls._get_notice_remote_operation(remote_operation_id) or {}
                )
                existing_operation = cls._begin_notice_remote_operation(
                    operation_id=remote_operation_id,
                    operation_type=str(prepared.get("action") or "notice_action"),
                    lock_key=str(
                        remote_record_id
                        or prepared.get("active_item_id")
                        or job_id
                    ),
                    request=(
                        stored_operation.get("request")
                        if isinstance(stored_operation.get("request"), dict)
                        and stored_operation.get("request")
                        else cls._notice_remote_operation_request(prepared)
                    ),
                    target_record_id=remote_record_id,
                    expected_record_version=cls._expected_remote_record_version(
                        prepared
                    ),
                )
                if existing_operation.get("conflict"):
                    raise RuntimeError(
                        str(
                            existing_operation.get("message")
                            or "通告远端操作记录冲突。"
                        )
                    )
                if str(existing_operation.get("status") or "") not in {
                    "remote_written",
                    "completed",
                }:
                    cls._mark_notice_remote_operation(
                        remote_operation_id,
                        status="remote_written",
                        target_record_id=remote_record_id,
                        observed_record_version=str(
                            prepared.get("record_version") or ""
                        ),
                        result={
                            "record_id": remote_record_id,
                            "message": str(
                                current_job.get("remote_result_message") or ""
                            ),
                            "recovered_from_job": True,
                        },
                    )
                result_message = str(
                    current_job.get("remote_result_message")
                    or "多维已写入，正在恢复本地状态。"
                )
                ok = True
            else:
                prefetched_end = cls._prefetch_web_end_target(current_job, end_target)
                prepared = (copy.deepcopy(current_job['prepared'])
                            if current_job.get('message_first') and current_job.get('prepared')
                            else cls.service.prepare_action_job(job_id))
                prepared.pop("_accepted_target_fields", None)
                prepared.pop("_accepted_target_at", None)
                stored_prepared = (
                    current_job.get("prepared")
                    if isinstance(current_job.get("prepared"), dict)
                    and current_job.get("prepared")
                    else current_job.get("request")
                    if isinstance(current_job.get("request"), dict)
                    else None
                )
                prepared = cls._resolve_polling_work_order_mode(
                    prepared,
                    previous_prepared=stored_prepared,
                )
                prepared = cls.service._synchronize_prepared_notice_text(prepared)
                for key in ("supersedes_job_ids", "replacement_create_operation_id"):
                    if current_job.get(key):
                        prepared[key] = copy.deepcopy(current_job[key])
                previous_operation = cls._get_notice_remote_operation(remote_operation_id) or {}
                frozen_time = (previous_operation.get("request") or {}).get("response_time")
                if frozen_time:
                    prepared["response_time"] = frozen_time
                elif not previous_operation:
                    from .dingtalk_import import earlier
                    proof = earlier(cls,prepared.get('text'),prepared.get('action'),canonical_target_record_id(prepared))
                    if proof:
                        if proof.get('personal_job') or prepared.get('action')=='start' and proof.get('record'):
                            raise PortalError('钉钉原通告已登记并绑定，请刷新列表后从原记录继续办理。')
                        prepared['response_time'] = prepared['actual_action_time'] = proof['at']
                message_signature = cls.service._action_message_signature(prepared)
                prepared["message_signature"] = message_signature
                prepared["message_sent"] = bool(current_job.get("message_sent")) and (
                    str(current_job.get("message_signature") or "")
                    == message_signature
                )
                frozen_request = dict(current_job.get("request") or {})
                for key in (
                    "polling_work_order_mode",
                    "polling_work_order_fallback_reason",
                    "polling_work_order_relay_checked_at",
                    "polling_work_order_relay_url",
                ):
                    if key in prepared:
                        frozen_request[key] = copy.deepcopy(prepared[key])
                cls.service.mark_job(
                    job_id,
                    prepared=prepared,
                    request=frozen_request,
                    message_signature=message_signature,
                )
                operation_request = cls._notice_remote_operation_request(prepared)
                if cls._hold_for_active_event(job_id):
                    return
                operation_lock_key = str(
                    prepared.get("target_record_id")
                    or prepared.get("active_item_id")
                    or prepared.get("source_record_id")
                    or job_id
                ).strip()
                operation = cls._begin_notice_remote_operation(
                    operation_id=remote_operation_id,
                    operation_type=str(prepared.get("action") or "notice_action"),
                    lock_key=operation_lock_key,
                    request=operation_request,
                    target_record_id=str(
                        prepared.get("target_record_id")
                        or (prepared.get("record_id") if prepared.get("action") != "start" else "")
                        or ""
                    ),
                    expected_record_version=cls._expected_remote_record_version(
                        prepared
                    ),
                )
                if operation.get("conflict"):
                    raise RuntimeError(
                        str(operation.get("message") or "通告操作编号冲突。")
                    )
                use_prefetched_end = bool(prefetched_end and operation.get('created') and prepared.get('action') == 'end'
                    and prefetched_end[0] == (prepared.get('work_type'), prepared.get('notice_type'), canonical_target_record_id(prepared)))
                if not use_prefetched_end:
                    end_target.close()
                if prepared.get("skip_personal_message"):
                    cls.service.mark_job(
                        job_id,
                        phase="qt_queued",
                        qt_phase="queued",
                        queue_position=0,
                        message_sent=True,
                        message_signature=str(prepared.get("message_signature") or ""),
                        _persist=not use_prefetched_end,
                    )
                else:
                    cls.service.mark_job(
                        job_id,
                        phase="qt_queued",
                        qt_phase="queued",
                        queue_position=0,
                        _persist=not use_prefetched_end,
                    )
                if not prepared.get("skip_personal_message"):
                    cls.service.mark_job(
                        job_id,
                        phase="upload_waiting",
                        qt_phase="backend_upload",
                        message_sent=bool(prepared.get("message_sent")),
                        message_signature=str(prepared.get("message_signature") or ""),
                        _persist=not use_prefetched_end,
                    )
                cls.service.mark_job(
                    job_id,
                    phase="remote_intent",
                    qt_phase="backend_upload",
                    qt_queue_position=0,
                    qt_queue_size=0,
                    upload_queue_position=0,
                    upload_queue_size=0,
                    remote_operation_id=remote_operation_id,
                    remote_intent=True,
                    remote_intent_at=time.time(),
                    prepared=prepared,
                )
                verified_target_id = canonical_target_record_id(prepared)
                action = prepared.get('action')
                verify_start_before_send = action == 'start' and not prepared.get('replacement_create_operation_id')
                share_target_read = (
                    operation.get('created') and queued_request.get('_web_action_request')
                    and queued_request.get('execution_origin') != 'qt_local'
                    and prepared.get('work_type') != WORK_TYPE_EVENT
                    and (verify_start_before_send or (
                        action in {'update', 'end'} and verified_target_id and not is_local_record_id(verified_target_id)
                    ))
                )
                if not share_target_read:
                    cls._stage_message_first_notice(job_id, prepared, operation)
                operation_status = str(operation.get("status") or "")
                operation_target_id = str(
                    operation.get("target_record_id")
                    or (operation.get("result") or {}).get("record_id")
                    or ""
                ).strip()
                if (
                    operation_status in {"remote_written", "completed"}
                    and operation_target_id
                ):
                    ok = True
                    remote_record_id = operation_target_id
                    result_message = str(
                        (operation.get("result") or {}).get("message")
                        or "远端写入已完成，正在恢复本地状态。"
                    )
                    remote_already_written = True
                else:
                    reconciled = False
                    reconciled_record_id = ""
                    reconcile_message = ""
                    reconcile_blocked = False
                    if not operation.get("created"):
                        (
                            reconciled,
                            reconciled_record_id,
                            reconcile_message,
                            reconcile_blocked,
                        ) = cls._reconcile_notice_remote_intent(
                            prepared,
                            operation,
                        )
                    if reconciled:
                        ok = True
                        remote_record_id = reconciled_record_id
                        result_message = reconcile_message
                        remote_already_written = True
                        cls._mark_notice_remote_operation(
                            remote_operation_id,
                            status="remote_written",
                            target_record_id=remote_record_id,
                            observed_record_version=str(
                                prepared.get("record_version") or ""
                            ),
                            result={
                                "record_id": remote_record_id,
                                "message": result_message,
                                "reconciled": True,
                            },
                        )
                    elif reconcile_blocked or (
                        current_job.get("restart_recovered")
                        and current_job.get("remote_intent")
                        and str(prepared.get("work_type") or "") != WORK_TYPE_EVENT
                        and not current_job.get('message_first')
                    ):
                        ok = False
                        remote_record_id = str(
                            operation_target_id
                            or prepared.get("target_record_id")
                            or prepared.get("record_id")
                            or ""
                        ).strip()
                        result_message = (
                            reconcile_message
                            or "程序重启后未能确认上次写入结果，已停止自动发送；请核对目标记录。"
                        )
                        cls._mark_notice_remote_operation(
                            remote_operation_id,
                            status="failed",
                            target_record_id=remote_record_id,
                            error=result_message,
                        )
                    else:
                        cls._mark_notice_remote_operation(
                            remote_operation_id,
                            status="executing",
                        )
                        cls.service.mark_job(
                            job_id,
                            phase="uploading",
                            qt_phase="backend_upload",
                        )
                        cls.track_upload_wait_job(job_id)
                        if use_prefetched_end:
                            operation_lock_key, operation_lock_owner, operation_lock_error = '', '', ''
                        else:
                            (
                                operation_lock_key,
                                operation_lock_owner,
                                operation_lock_error,
                            ) = cls._acquire_event_operation_lock(
                                prepared,
                                action_type=str(prepared.get("action") or ""),
                                target_record_id=str(prepared.get("target_record_id") or ""),
                                record_id=str(prepared.get("record_id") or ""),
                            )
                        if operation_lock_error:
                            ok = False
                            result_message = operation_lock_error
                            remote_record_id = str(
                                prepared.get("target_record_id")
                                or prepared.get("record_id")
                                or ""
                            )
                        else:
                            try:
                                from .notice_actions import check_notice_job_impersonation
                                check_notice_job_impersonation(cls, job_id)
                                prepared["_remote_operation_id"] = remote_operation_id
                                prepared.pop("_backend_write_checkpoint", None)
                                if share_target_read:
                                    # Stage delivery after the same locked target read used by archive.
                                    target_read_args = ({'read_locked_target': prefetched_end[1],
                                                         'check_target_lock': prefetched_end[2]} if use_prefetched_end else {})
                                    ok, result_message, remote_record_id = cls._execute_backend_prepared_upload(
                                        prepared, on_target_verified=lambda record: cls._stage_message_first_notice(
                                            job_id, prepared, operation, archive_record=record, start_verified=verify_start_before_send),
                                        **target_read_args)
                                else:
                                    ok, result_message, remote_record_id = cls._execute_backend_prepared_upload(prepared)
                            finally:
                                cls._release_event_operation_lock(
                                    operation_lock_key,
                                    operation_lock_owner,
                                )
                        if share_target_read and (cls.service.get_job(job_id) or {}).get('phase') == 'event_waiting':
                            return
                        if not ok:
                            end_target.close()
                            use_prefetched_end = False
                        saved_checkpoint = prepared.pop("_backend_write_checkpoint", None)
                        if ok and saved_checkpoint != (remote_operation_id, str(remote_record_id or "").strip()):
                            cls._mark_notice_remote_operation(
                                remote_operation_id,
                                status="remote_written",
                                target_record_id=str(remote_record_id or ""),
                                observed_record_version=str(
                                    prepared.get("record_version") or ""
                                ),
                                result={
                                    "record_id": str(remote_record_id or ""),
                                    "message": str(result_message or ""),
                                },
                            )
                        elif not ok:
                            cls._mark_notice_remote_operation(
                                remote_operation_id,
                                status="failed",
                                target_record_id=str(remote_record_id or ""),
                                error=str(result_message or ""),
                            )
                if remote_already_written:
                    cls.service.mark_job(
                        job_id,
                        phase="remote_written",
                        remote_written=True,
                        remote_record_id=str(remote_record_id or ""),
                        target_record_id=str(remote_record_id or ""),
                        remote_result_message=str(result_message or ""),
                        remote_operation_id=remote_operation_id,
                        remote_intent=False,
                        prepared=prepared,
                        target_key=cls.service._action_target_key(
                            {
                                **prepared,
                                "action": "update",
                                "target_record_id": str(remote_record_id or ""),
                            }
                        ),
                        restart_recovered=True,
                    )
            if not ok and str(prepared.get('action') or '').lower() == 'end':
                # Recover only an uncertain, staged original operation after
                # reading the target and checking its actual end marker.
                failed_operation = cls._get_notice_remote_operation(remote_operation_id) or {}
                evidence = failed_operation.get('result') or {}
                if cls._remote_operation_outcome_uncertain(failed_operation) and evidence.get('robot_payload'):
                    try:
                        verified, verified_id, verified_message, _blocked = cls._reconcile_notice_remote_intent(prepared, failed_operation)
                    except Exception:
                        verified = False
                    if verified:
                        ok=True;remote_record_id=verified_id;result_message=verified_message
                        cls._mark_notice_remote_operation(remote_operation_id,status='remote_written',target_record_id=verified_id,
                            result={'record_id':verified_id,'message':verified_message,'reconciled':True})
            if not ok:
                if cls._defer_message_first_archive(job_id, prepared, result_message):
                    return
                target_selection = None
                if cls._remote_record_not_found(result_message) or (
                    "目标多维记录不存在" in str(result_message or "")
                ):
                    try:
                        action_label = (
                            "结束"
                            if str(prepared.get("action") or "").strip().lower() == "end"
                            else "更新"
                        )
                        target_selection = cls._target_selection_response(
                            prepared,
                            stale_record_id=str(
                                remote_record_id
                                or prepared.get("target_record_id")
                                or prepared.get("record_id")
                                or ""
                            ),
                            message=result_message,
                            action_name=action_label,
                        )
                    except Exception:
                        target_selection = None
                cls.service.mark_action_upload_result(
                    job_id,
                    success=False,
                    message=result_message,
                    record_id=str(remote_record_id or prepared.get("target_record_id") or prepared.get("record_id") or ""),
                    active_item_id=str(prepared.get("active_item_id") or ""),
                    target_selection=target_selection,
                )
                try:
                    cls.state_store.mark_runtime_queue_item(
                        "qt_action",
                        job_id,
                        "failed",
                        error=result_message,
                    )
                except Exception:
                    pass
                try:
                    cls._mark_notice_remote_operation(
                        remote_operation_id,
                        status="failed",
                        target_record_id=str(remote_record_id or ""),
                        error=str(result_message or ""),
                    )
                except Exception:
                    pass
                return
            resolved_remote_record_id = str(
                remote_record_id
                or prepared.get("target_record_id")
                or prepared.get("record_id")
                or ""
            ).strip()
            if not resolved_remote_record_id:
                raise RuntimeError(
                    "多维接口返回成功，但未返回目标记录 ID，已停止后续本地投影。"
                )
            if not remote_already_written:
                cls.service.mark_job(
                    job_id,
                    phase="remote_written",
                    remote_written=True,
                    remote_record_id=resolved_remote_record_id,
                    target_record_id=resolved_remote_record_id,
                    remote_result_message=str(result_message or ""),
                    prepared=prepared,
                    target_key=cls.service._action_target_key(
                        {
                            **prepared,
                            "action": "update",
                            "target_record_id": resolved_remote_record_id,
                        }
                    ),
                    restart_recovered=False,
                )
                current_job = cls.service.get_job(job_id) or {}
            paired_warning = ""
            paired_upload_completed = bool(current_job.get("paired_upload_completed"))
            if prepared.get("sync_maintenance_target") and not paired_upload_completed:
                from .notice_actions import check_notice_job_impersonation
                check_notice_job_impersonation(cls, job_id)
                paired_ok, paired_message, paired_record_id = (
                    cls._execute_paired_maintenance_upload(
                        prepared,
                        operation_id=f"{remote_operation_id}:paired-maintenance",
                    )
                )
                prepared = cls._apply_paired_maintenance_upload_result(
                    prepared,
                    success=paired_ok,
                    message=paired_message,
                    record_id=paired_record_id,
                )
                if not paired_ok:
                    paired_warning = f"维保多维同步失败：{paired_message}"
                paired_retry_count = (
                    0
                    if paired_ok
                    else int(current_job.get("paired_upload_retry_count") or 0) + 1
                )
                cls.service.mark_job(
                    job_id,
                    phase="remote_written",
                    prepared=prepared,
                    paired_upload_completed=paired_ok,
                    paired_upload_pending=not paired_ok,
                    paired_upload_retry_count=paired_retry_count,
                    paired_upload_status=str(prepared.get("paired_upload_status") or ""),
                    paired_upload_warning=str(prepared.get("paired_upload_warning") or ""),
                    paired_maintenance_target_record_id=str(
                        prepared.get("paired_maintenance_target_record_id") or ""
                    ),
                )
                if not paired_ok:
                    if paired_retry_count >= 3:
                        cls.service.mark_job(
                            job_id,
                            phase="failed",
                            error=f"主通告已写入，{paired_warning}。可继续原任务，不要重新新增。",
                            error_category="paired_upload",
                            error_retryable=True,
                        )
                        cls.state_store.mark_runtime_queue_item(
                            "qt_action", job_id, status="failed", error=paired_warning
                        )
                        return
                    if cls.state_store.requeue_runtime_queue_item(
                        "qt_action",
                        job_id,
                        available_at=time.time()
                        + min(60.0, float(2 ** min(paired_retry_count, 5))),
                        error=paired_warning,
                    ):
                        cls.action_queue_event.set()
                        return
                    raise RuntimeError(paired_warning)
            elif paired_upload_completed:
                stored_prepared = current_job.get("prepared")
                if isinstance(stored_prepared, dict) and stored_prepared:
                    prepared = dict(stored_prepared)
                paired_warning = str(
                    current_job.get("paired_upload_warning") or ""
                ).strip()

            action = str(prepared.get("action") or "").strip().lower()
            if action in {"start", "update"} and resolved_remote_record_id:
                prepared["target_record_id"] = resolved_remote_record_id
                # A pure-manual form used to reuse one local active ID for every
                # notice of the same scope/type. Once a start has created the
                # remote row, its record ID is the canonical ongoing identity.
                # Updates keep their established active ID for Qt compatibility.
                if action == "start" or not str(
                    prepared.get("active_item_id") or ""
                ).strip():
                    prepared["active_item_id"] = resolved_remote_record_id

            # The target write is already durable at this point. Persist the
            # browser/Qt ongoing projection before any optional personal-message
            # delivery so a messaging timeout cannot leave both interfaces stale.
            qt_event_id: int | str = ""
            projection_warning = ""
            projection_notice = ""
            if action in {"start", "update"}:
                try:
                    projection_payload = prepared
                    projection_readback_required = bool(
                        remote_already_written
                        or current_job.get("projection_pending")
                        or current_job.get("restart_recovered")
                    )
                    projection_lock_key = ""
                    projection_lock_owner = ""
                    try:
                        if resolved_remote_record_id:
                            (
                                projection_lock_key,
                                projection_lock_owner,
                                projection_lock_error,
                            ) = cls._acquire_event_operation_lock(
                                prepared,
                                action_type="projection_retry",
                                target_record_id=resolved_remote_record_id,
                                record_id=resolved_remote_record_id,
                            )
                            if projection_lock_error:
                                raise RuntimeError(projection_lock_error)
                            from .notice_actions import check_notice_job_impersonation
                            check_notice_job_impersonation(cls, job_id)
                            cls._repair_pending_change_confirmation_remote_fields(
                                prepared,
                                target_record_id=resolved_remote_record_id,
                            )
                            if projection_readback_required:
                                try:
                                    ok_latest, latest_result = query_record_by_id(
                                        resolved_remote_record_id,
                                        str(prepared.get("notice_type") or ""),
                                    )
                                except Exception as exc:
                                    ok_latest, latest_result = False, str(exc)
                            else:
                                ok_latest, latest_result = True, {}
                            latest_fields = (
                                latest_result.get("fields")
                                if ok_latest and isinstance(latest_result, dict)
                                else {}
                            )
                            target_missing = bool(
                                not ok_latest
                                and cls._remote_record_not_found(latest_result)
                            )
                            terminal_projection = False
                            if not projection_readback_required:
                                pass
                            elif target_missing:
                                cls._enqueue_active_delete_for_ended_notice(
                                    prepared,
                                    remote_record_id=resolved_remote_record_id,
                                    job_id=job_id,
                                )
                                cls.state_store.mark_notice_identity_deleted(
                                    work_type=str(prepared.get("work_type") or ""),
                                    active_item_id=str(
                                        prepared.get("active_item_id") or ""
                                    ),
                                    source_record_id=canonical_source_record_id(
                                        prepared
                                    ),
                                    target_record_id=resolved_remote_record_id,
                                )
                                cls._reconcile_source_ongoing_after_target_terminal()
                                terminal_projection = True
                                projection_notice = (
                                    "目标记录已被后续操作删除，本次旧的开始/更新投影"
                                    "未再恢复。"
                                )
                            elif not isinstance(latest_fields, dict) or not latest_fields:
                                log_warning(
                                    "目标记录回读暂不可用，已按成功写入的本地内容恢复界面: "
                                    f"job_id={job_id}, error={latest_result}"
                                )
                            if projection_readback_required and latest_fields and not target_missing:
                                lifecycle = cls.service._target_record_lifecycle(
                                    work_type=str(prepared.get("work_type") or ""),
                                    notice_type=str(
                                        prepared.get("notice_type") or ""
                                    ),
                                    target_record={
                                        "record_id": resolved_remote_record_id,
                                        "display_fields": latest_fields,
                                    },
                                )
                                if lifecycle.get("finished"):
                                    cls.service._reconcile_notice_target_snapshot(
                                        work_type=str(
                                            prepared.get("work_type") or ""
                                        ),
                                        notice_type=str(
                                            prepared.get("notice_type") or ""
                                        ),
                                        records=[
                                            {
                                                "record_id": resolved_remote_record_id,
                                                "display_fields": latest_fields,
                                            }
                                        ],
                                    )
                                    terminal_projection = True
                                    projection_notice = (
                                        "目标记录已被后续操作结束，本次旧的开始/更新投影"
                                        "未再恢复。"
                                    )
                                elif not lifecycle.get("active"):
                                    raise RuntimeError(
                                        "目标记录当前是否未结束尚无法确认，稍后继续恢复"
                                    )
                                else:
                                    original_action = action
                                    projection_payload = (
                                        cls.service._target_snapshot_active_payload(
                                            work_type=str(
                                                prepared.get("work_type") or ""
                                            ),
                                            notice_type=str(
                                                prepared.get("notice_type") or ""
                                            ),
                                            target_record={
                                                "record_id": resolved_remote_record_id,
                                                "display_fields": latest_fields,
                                            },
                                            current_payload=prepared,
                                        )
                                    )
                                    projection_payload["action"] = original_action
                                    prepared = projection_payload
                                    cls.service.mark_job(job_id, prepared=prepared)
                            if terminal_projection:
                                prepared["projection_superseded_by_terminal"] = True
                                prepared["skip_personal_message"] = True
                                prepared["message_sent"] = True
                                source_record_id = canonical_source_record_id(prepared)
                                zhihang_record_id = str(
                                    prepared.get("zhihang_record_id") or ""
                                ).strip()
                                prepared[
                                    "projection_terminal_source_fallback"
                                ] = bool(
                                    (source_record_id or zhihang_record_id)
                                    and any(
                                        (
                                            source_record_id
                                            and canonical_source_record_id(
                                                row.get("payload")
                                                if isinstance(row.get("payload"), dict)
                                                else {}
                                            )
                                            == source_record_id
                                            or zhihang_record_id
                                            and str(
                                                (
                                                    row.get("payload")
                                                    if isinstance(
                                                        row.get("payload"), dict
                                                    )
                                                    else {}
                                                ).get("zhihang_record_id")
                                                or ""
                                            ).strip()
                                            == zhihang_record_id
                                        )
                                        and not canonical_target_record_id(
                                            row.get("payload")
                                            if isinstance(row.get("payload"), dict)
                                            else {}
                                        )
                                        for row in cls.state_store.list_visible_qt_active_items()
                                    )
                                )
                        if not prepared.get("projection_superseded_by_terminal"):
                            qt_event_id = cls._upsert_backend_active_notice(
                                projection_payload,
                                remote_record_id=resolved_remote_record_id,
                                job_id=job_id,
                                previous_active_item_id=str(
                                    (current_job.get("request") or {}).get("active_item_id") or ""
                                ),
                                submitted_at=float(current_job.get("accepted_at") or 0),
                            )
                            cls._consume_change_confirmation_today_screenshot(
                                projection_payload,
                                target_record_id=resolved_remote_record_id,
                            )
                    finally:
                        cls._release_event_operation_lock(
                            projection_lock_key,
                            projection_lock_owner,
                        )
                    if current_job.get("projection_pending") or int(
                        current_job.get("projection_retry_count") or 0
                    ):
                        cls.service.mark_job(
                            job_id,
                            projection_pending=False,
                            projection_retry_count=0,
                            message_warning="",
                        )
                        current_job = cls.service.get_job(job_id) or {}
                except Exception as exc:
                    from .notice_actions import NoticeJobPermissionDenied, NoticeImpersonationPending
                    if isinstance(exc, (NoticeJobPermissionDenied, NoticeImpersonationPending)):
                        raise
                    projection_warning = f"界面进行中状态同步失败：{exc}"
                    log_warning(
                        f"通告远端已成功，但本地进行中状态同步失败: "
                        f"job_id={job_id}, error={exc}"
                    )
                    retry_count = int(
                        (cls.service.get_job(job_id) or {}).get(
                            "projection_retry_count"
                        )
                        or 0
                    ) + 1
                    if retry_count >= 3:
                        raise RuntimeError(projection_warning) from exc
                    cls.service.mark_job(
                        job_id,
                        phase="remote_written",
                        remote_written=True,
                        prepared=prepared,
                        projection_pending=True,
                        projection_retry_count=retry_count,
                        qt_phase="sync_failed",
                        message_warning=projection_warning,
                    )
                    if not cls.state_store.requeue_runtime_queue_item(
                        "qt_action",
                        job_id,
                        available_at=time.time()
                        + min(60.0, float(2 ** min(retry_count, 5))),
                        error=projection_warning,
                    ):
                        raise RuntimeError("进行中状态同步失败，且重试任务保存失败") from exc
                    cls.action_queue_event.set()
                    return
            if cls._hold_for_active_event(job_id):
                return
            message_delivery_uncertain = bool(
                current_job.get("message_delivery_uncertain")
            )
            if (
                message_delivery_uncertain
                and not prepared.get("skip_personal_message")
                and not prepared.get("message_sent")
            ):
                warning = (
                    "多维上传成功；程序重启前个人消息发送结果无法确认，"
                    "为避免重复通知未自动重发，可复制通告文本。"
                )
                cls.service.mark_job(
                    job_id,
                    message_warning=warning,
                    message_failed=True,
                    message_failed_continue=True,
                    message_sent=False,
                    message_queue_position=0,
                    queue_position=0,
                )
            elif not current_job.get('message_first') and not prepared.get("skip_personal_message") and not prepared.get("message_sent"):
                from .notice_actions import check_notice_job_impersonation
                check_notice_job_impersonation(cls, job_id)
                cls.service.mark_job(
                    job_id,
                    phase="sending_message",
                    message_queue_position=0,
                    queue_position=0,
                )
                try:
                    message_ok, message_result = (
                        cls.service.send_action_personal_message(prepared)
                    )
                except Exception as exc:
                    message_ok = False
                    message_result = str((cls.service.get_job(job_id) or {}).get('message_delivery_warning') or exc)
                    log_warning(
                        f"个人消息发送异常，远端写入和进行中状态继续保留: "
                        f"job_id={job_id}, error={exc}"
                    )
                if message_ok:
                    cls.service.mark_job(
                        job_id,
                        phase="message_sent",
                        message_sent=True,
                        message_signature=str(prepared.get("message_signature") or ""),
                        message_queue_position=0,
                        queue_position=0,
                    )
                    prepared["message_sent"] = True
                else:
                    warning = str(message_result or '个人消息：完整送达结果尚未确认。')
                    cls.service.mark_job(
                        job_id,
                        message=str(warning),
                        message_error=str(message_result or ""),
                        message_warning=warning,
                        message_failed=True,
                        message_failed_continue=True,
                        message_sent=False,
                        message_signature=str(prepared.get("message_signature") or ""),
                        message_queue_position=0,
                        queue_position=0,
                    )
            current_job = cls.service.get_job(job_id) or {}
            existing_message_warning = str(
                current_job.get("message_warning") or ""
            ).strip()
            result_warnings = list(
                dict.fromkeys(
                    item
                    for item in (
                        existing_message_warning,
                        paired_warning,
                        projection_warning,
                        projection_notice,
                    )
                    if item
                )
            )
            cls.service.mark_job(
                job_id,
                prepared=prepared,
                paired_upload_status=str(prepared.get("paired_upload_status") or ""),
                paired_upload_warning=str(prepared.get("paired_upload_warning") or ""),
                paired_maintenance_target_record_id=str(
                    prepared.get("paired_maintenance_target_record_id") or ""
                ),
                qt_phase=(
                    "outbox"
                    if action in {"start", "update"}
                    and not projection_warning
                    and qt_event_id
                    else "persisted"
                    if action in {"start", "update"} and not projection_warning
                    else "sync_failed"
                    if projection_warning
                    else str(current_job.get("qt_phase") or "")
                ),
                qt_event_id=qt_event_id,
                projection_pending=False,
                projection_retry_count=0,
                message_warning="；".join(result_warnings),
                _persist=not use_prefetched_end,
            )
            finalize_lock_key = ""
            finalize_lock_owner = ""
            try:
                if action == "end":
                    finalize_lock_error = ""
                    if use_prefetched_end:
                        prefetched_end[2]()
                    else:
                        (
                            finalize_lock_key,
                            finalize_lock_owner,
                            finalize_lock_error,
                        ) = cls._acquire_event_operation_lock(
                            prepared,
                            action_type="end_finalize",
                            target_record_id=resolved_remote_record_id,
                            record_id=resolved_remote_record_id,
                        )
                    terminal_warning = ""
                    source_fallback_active = False
                    if finalize_lock_error:
                        terminal_warning = (
                            "结束后的本地状态核对遇到并发操作，已保留进行中显示。"
                        )
                    else:
                        ok_latest, latest_result = cls._projection_record(prepared, resolved_remote_record_id,
                            str(prepared.get("notice_type") or ""), remote_operation_id,
                            allow_accepted=not remote_already_written)
                        latest_fields = (
                            latest_result.get("fields")
                            if ok_latest and isinstance(latest_result, dict)
                            else {}
                        )
                        lifecycle = (
                            cls.service._target_record_lifecycle(
                                work_type=str(
                                    prepared.get("work_type")
                                    or cls._notice_work_type_from_notice_type(
                                        str(prepared.get("notice_type") or "")
                                    )
                                    or ""
                                ),
                                notice_type=str(
                                    prepared.get("notice_type") or ""
                                ),
                                target_record={
                                    "record_id": resolved_remote_record_id,
                                    "display_fields": latest_fields,
                                },
                            )
                            if isinstance(latest_fields, dict) and latest_fields
                            else {}
                        )
                        target_missing = bool(
                            not ok_latest
                            and cls._remote_record_not_found(latest_result)
                        )
                        if lifecycle.get("finished"):
                            from .notice_actions import check_notice_job_impersonation
                            check_notice_job_impersonation(cls, job_id)
                            sync_warning = cls._queue_source_end_sync(prepared, resolved_remote_record_id, str(prepared.get("notice_type") or ""))
                            if sync_warning:
                                result_warnings.append(sync_warning)
                            source_fallback_active = False
                        elif target_missing:
                            source_fallback_active = False
                        else:
                            terminal_warning = (
                                "结束写入已被后续更新覆盖或当前状态无法确认，"
                                "已保留进行中显示。"
                            )
                    if terminal_warning:
                        prepared["skip_local_terminal_projection"] = True
                        prepared.pop(
                            "preserve_ongoing_source_after_target_end", None
                        )
                        result_warnings.append(terminal_warning)
                        cls.service.mark_job(
                            job_id,
                            prepared=prepared,
                            message_warning="；".join(result_warnings),
                        )
                    elif source_fallback_active:
                        prepared.pop("skip_local_terminal_projection", None)
                        prepared[
                            "preserve_ongoing_source_after_target_end"
                        ] = True
                        result_warnings.append(
                            "目标通告已结束，但源表仍为未结束；"
                            "已继续保留在未结束通告中。"
                        )
                        cls.service.mark_job(
                            job_id,
                            prepared=prepared,
                            message_warning="；".join(result_warnings),
                        )
                    else:
                        prepared.pop("skip_local_terminal_projection", None)
                        prepared.pop(
                            "preserve_ongoing_source_after_target_end", None
                        )
                if action in {'start', 'update'}:
                    source_time_warning = cls._queue_source_end_sync(
                        prepared, resolved_remote_record_id, str(prepared.get('notice_type') or ''), start_only=True,
                    )
                    if source_time_warning:
                        result_warnings.append(source_time_warning)
                cls.enqueue_notice_alert_tags(prepared, operation_id=job_id,
                    target_record_id=resolved_remote_record_id, request=current_job.get('request') or {})
                cls.service.mark_action_upload_result(
                    job_id,
                    success=True,
                    message=(
                        f"{result_message}；{'；'.join(result_warnings)}"
                        if result_warnings
                        else result_message
                    ),
                    record_id=resolved_remote_record_id,
                    active_item_id=str(prepared.get("active_item_id") or ""),
                )
            finally:
                end_target.close()
                cls._release_event_operation_lock(
                    finalize_lock_key,
                    finalize_lock_owner,
                )
            if action == "update" and current_job.get("workbench_draft_saved"):
                try:
                    grant_id = queued_request.get("_admin_impersonation_id")
                    cls.delete_workbench_notice_draft(
                        open_id=f"impersonation:{grant_id}" if grant_id else str(queued_request.get("_auth_open_id") or ""),
                        work_type=str(queued_request.get("work_type") or ""),
                        target_record_id=canonical_target_record_id(queued_request) or resolved_remote_record_id,
                        expected_version=int(queued_request["draft_version"]),
                        expected_submission_job_id=job_id,
                    )
                except Exception as exc:
                    log_warning(f"更新通告草稿清理失败: job_id={job_id}, error={exc}")
            cls._mark_notice_remote_operation(
                remote_operation_id,
                status="completed",
                target_record_id=resolved_remote_record_id,
                observed_record_version=str(
                    prepared.get("record_version") or ""
                ),
                result={
                    "record_id": resolved_remote_record_id,
                    "message": str(result_message or ""),
                    "action": str(prepared.get("action") or ""),
                    "dingtalk_paired_target": str(prepared.get('paired_maintenance_target_record_id') or ''),
                    "dingtalk_paired_start": str(prepared.get('paired_maintenance_actual_start_time') or prepared.get('response_time') or ''),
                },
            )
            if (
                action == "end"
                and not prepared.get("skip_local_terminal_projection")
                and not prepared.get(
                    "preserve_ongoing_source_after_target_end"
                )
            ):
                try:
                    event_id = cls._enqueue_active_delete_for_ended_notice(
                        prepared,
                        remote_record_id=remote_record_id,
                        job_id=job_id,
                        enqueue_if_missing=False,
                    )
                    cls.service.mark_job(
                        job_id,
                        qt_phase="outbox",
                        qt_queue_position=0,
                        qt_queue_size=0,
                        qt_event_id=event_id,
                    )
                except Exception as exc:
                    log_warning(f"Qt 结束删除事件投递失败: job_id={job_id}, error={exc}")
                try:
                    cls.state_store.mark_runtime_queue_item("qt_action", job_id, "done")
                except Exception:
                    pass
                cls.delete_workbench_notice_drafts_for_target(
                    resolved_remote_record_id
                )
                cls.enqueue_cabinet_notice_batch(
                    prepared, job_id=job_id, target_record_id=resolved_remote_record_id,
                    request_payload=(current_job.get("request") if isinstance(current_job.get("request"), dict) else {}),
                )
                return
            try:
                cls.state_store.mark_runtime_queue_item("qt_action", job_id, "done")
            except Exception:
                pass
            cls.enqueue_cabinet_notice_batch(
                prepared,
                job_id=job_id,
                target_record_id=resolved_remote_record_id,
                request_payload=(
                    current_job.get("request")
                    if isinstance(current_job.get("request"), dict)
                    else {}
                ),
            )
        except Exception as exc:
            from .notice_actions import NoticeJobPermissionDenied, NoticeImpersonationPending
            if isinstance(exc, (NoticeJobPermissionDenied, NoticeImpersonationPending)):
                raise
            operation = None
            current = cls.service.get_job(job_id) or {}
            if topic_check_pending:
                receipt = cls._get_notice_remote_operation(remote_operation_id) or {}
                written = bool(current.get('remote_written') or current.get('message_sent') or receipt.get('status') in {'remote_written', 'completed'})
                message = ('原任务已部分完成，' if written else '原任务尚未执行，') + '话题委派已失效，后续执行已停止；已发生结果保留，请勿重复发送。'
                cls.service.mark_job(job_id, phase='cancelled', partial=written,
                    error=message, error_category='permission_denied', error_retryable=False,
                    message_warning=message, delegation_blocked=True, qt_phase='cancelled',
                    queue_position=0, qt_queue_position=0, upload_queue_position=0)
                cls.state_store.mark_runtime_queue_item('qt_action', job_id, 'failed', error=message)
                return
            if current.get("execution_origin") == "qt_local":
                cls._finish_qt_event_wait_job(job_id, current["qt_request"], {"ok": False, "message": str(exc)})
                return
            if current.get('message_first') and not current.get('remote_written'):
                if cls._defer_message_first_archive(job_id, current.get('prepared') or {}, exc):
                    return
            try:
                operation = cls._get_notice_remote_operation(
                    remote_operation_id
                )
            except Exception:
                operation = None
            if str((operation or {}).get("status") or "") == "remote_written":
                retry_count = int(
                    (cls.service.get_job(job_id) or {}).get(
                        "projection_retry_count"
                    )
                    or 0
                ) + 1
                warning = f"远端已成功，本地状态收敛失败，稍后重试：{exc}"
                current = cls.service.get_job(job_id) or {}
                if retry_count >= 3:
                    error = f"多维已写入，但页面同步连续失败，已停止自动重试，请勿重新发送。原因：{exc}"
                    cls.service.mark_job(
                        job_id, phase="failed", remote_written=True,
                        projection_pending=True, projection_retry_count=retry_count,
                        error=error,
                    )
                    cls.state_store.mark_runtime_queue_item("qt_action", job_id, "failed", error=error)
                    return
                cls.service.mark_job(
                    job_id,
                    phase="remote_written",
                    remote_written=True,
                    projection_pending=True,
                    projection_retry_count=retry_count,
                    message_warning=warning,
                    error="",
                )
                if cls.state_store.requeue_runtime_queue_item(
                    "qt_action",
                    job_id,
                    available_at=time.time()
                    + min(60.0, float(2 ** min(retry_count, 5))),
                    error=warning,
                ):
                    cls.action_queue_event.set()
                    return
            cls.service.mark_job(job_id, phase="failed", error=str(exc))
            try:
                if operation and str(operation.get("status") or "") not in {
                    "remote_written",
                    "completed",
                }:
                    cls._mark_notice_remote_operation(
                        remote_operation_id,
                        status="failed",
                        error=str(exc),
                    )
            except Exception:
                pass
            try:
                cls.state_store.mark_runtime_queue_item(
                    "qt_action",
                    job_id,
                    "failed",
                    error=str(exc),
                )
            except Exception:
                pass

        finally:
            end_target.close()
            if topic_token is not None:
                TOPIC_EXECUTION.reset(topic_token)

    def log_message(self, format: str, *args) -> None:  # noqa: A003
        return


class PortalServerController:
    def __init__(
        self,
        *,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        app_token: str = DEFAULT_APP_TOKEN,
        table_id: str = DEFAULT_TABLE_ID,
        start_source_refresh_worker: bool = True,
    ) -> None:
        self.host = str(host or DEFAULT_HOST).strip() or DEFAULT_HOST
        self.preferred_port = int(port or DEFAULT_PORT)
        self.app_token = str(app_token or DEFAULT_APP_TOKEN).strip()
        self.table_id = str(table_id or DEFAULT_TABLE_ID).strip()
        self.start_source_refresh_worker = bool(start_source_refresh_worker)
        self.server = None
        self.thread: threading.Thread | None = None
        self.bound_port: int | None = None
        self.notice_callback = None
        self.ongoing_callback = None
        self.ongoing_delete_callback = None
        self.maintenance_action_callback = None

    def start(self) -> str:
        raise RuntimeError(
            "旧 ThreadingHTTPServer 门户入口已移除，请通过 "
            "clipflow_backend.process_controller 启动 FastAPI 后端。"
        )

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

    def mark_job_upload_result(
        self,
        job_id: str,
        *,
        success: bool,
        message: str = "",
        record_id: str = "",
        active_item_id: str = "",
    ) -> None:
        if not job_id:
            return
        PortalRuntime.service.mark_action_upload_result(
            job_id,
            success=success,
            message=message,
            record_id=record_id,
            active_item_id=active_item_id,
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

    def stop(self) -> None:
        self.server = None
        self.thread = None
        self.bound_port = None
        PortalRuntime.stop_message_workers()
        PortalRuntime.stop_action_worker()
        PortalRuntime.stop_upload_wait_worker()
        PortalRuntime.stop_event_repair_worker()
        PortalRuntime.stop_cabinet_notice_worker()
        if self.start_source_refresh_worker:
            PortalRuntime.stop_source_refresh_worker()
        PortalRuntime.notice_callback = None
        PortalRuntime.ongoing_callback = None
        PortalRuntime.ongoing_delete_callback = None
        PortalRuntime.maintenance_action_callback = None
        try:
            PortalRuntime.state_store.shutdown_write_worker(timeout=2.0)
        except Exception as exc:
            log_warning(f"SQLite写入队列停止失败: {exc}")


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="局域网多维表模板生成门户")
    parser.add_argument("--host", default=DEFAULT_HOST, help="监听地址，默认 0.0.0.0")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="监听端口，默认 18766")
    parser.add_argument(
        "--app-token",
        default=MaintenancePortalService().app_token,
        help="飞书多维表 app_token",
    )
    parser.add_argument(
        "--table-id",
        default=MaintenancePortalService().table_id,
        help="飞书多维表 table_id",
    )
    parser.add_argument(
        "--allow-real-external",
        action="store_true",
        help="允许直接命令行启动的旧门户执行真实飞书/多维写入。",
    )
    return parser


def main() -> None:
    build_arg_parser().parse_args()
    raise SystemExit(
        "旧局域网门户命令行入口已移除。请启动 clipflow_backend.main "
        "或通过 Qt 主程序自动拉起 FastAPI 后端。"
    )


if __name__ == "__main__":
    main()
