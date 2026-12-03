# -*- coding: utf-8 -*-
import os
import json
import threading
import queue
import time
import re
import uuid
from PyQt6.QtWidgets import QMessageBox
from PyQt6.QtCore import Qt, QTimer, QUrl, QThread
from PyQt6.QtGui import QDesktopServices

from ..config import config
from ..logger import log_info, log_error, log_warning
from ..utils import BASE_DIR
from ..hot_reload.manager import HotReloadManager
from ..services.system_alert_webhook import send_system_alert
from ..core.parser import extract_event_info
from ..core.speech import speech_manager
from ..time_parser import parse_time_range
from lan_bitable_template_portal.identity_utils import canonical_target_record_id

DEFAULT_DISPLAY_VERSION = "V1.0.20260210"
LAN_ONGOING_SNAPSHOT_REFRESH_MS = 5000
LAN_ONGOING_SNAPSHOT_STALE_SECONDS = 3.0

class MainWindowRuntimeMixin:
    def request_active_cache_save(self, delay_ms: int = 800, *, force: bool = False):
        save = getattr(self, "save_active_cache", None)
        if force:
            if callable(save):
                save()
            return
        schedule = getattr(self, "schedule_active_cache_save", None)
        if callable(schedule):
            schedule(delay_ms)
            return
        if callable(save):
            save()

    def _lan_portal_deferred_store(self) -> dict:
        store = getattr(self, "_lan_portal_deferred_start_jobs", None)
        if not isinstance(store, dict):
            store = {}
            self._lan_portal_deferred_start_jobs = store
        return store

    def _lan_portal_materialize_store(self) -> dict:
        store = getattr(self, "_lan_portal_materialize_jobs", None)
        if not isinstance(store, dict):
            store = {}
            self._lan_portal_materialize_jobs = store
        return store

    def _lan_qt_materialize_wait_ms(self) -> int:
        cached = getattr(self, "_lan_qt_materialize_wait_cached_ms", None)
        cached_at = float(getattr(self, "_lan_qt_materialize_wait_cached_at", 0.0) or 0.0)
        if cached is not None and time.monotonic() - cached_at < 30.0:
            return int(cached)
        wait_seconds = 30.0
        try:
            from lan_bitable_template_portal.state_store import LanPortalStateStore

            settings = LanPortalStateStore(busy_timeout_ms=75).get_settings() or {}
            wait_seconds = max(
                1.0,
                min(
                    60.0,
                    float(
                        settings.get("lan_qt_materialize_batch_wait_seconds")
                        or 30.0
                    ),
                ),
            )
        except Exception:
            pass
        wait_ms = max(1000, int(wait_seconds * 1000))
        self._lan_qt_materialize_wait_cached_ms = wait_ms
        self._lan_qt_materialize_wait_cached_at = time.monotonic()
        return wait_ms

    def _update_lan_portal_materialize_positions(self) -> None:
        store = self._lan_portal_materialize_store()
        total = len(store)
        for index, job_id in enumerate(list(store.keys()), start=1):
            self._mark_lan_portal_job_progress(
                str(job_id or "").strip(),
                phase="qt_displaying",
                qt_phase="materialize_wait",
                qt_queue_position=index,
                qt_queue_size=total,
                _persist=False,
            )

    def _queue_lan_portal_materialization(
        self,
        job_id: str,
        *,
        placeholder_record_id: str = "",
        real_record_id: str = "",
    ) -> None:
        job_id = str(job_id or "").strip()
        if not job_id:
            return
        store = self._lan_portal_materialize_store()
        store[job_id] = {
            "job_id": job_id,
            "placeholder_record_id": str(placeholder_record_id or ""),
            "real_record_id": str(real_record_id or ""),
        }
        self._update_lan_portal_materialize_positions()
        if not getattr(self, "_lan_portal_materialize_scheduled", False):
            self._lan_portal_materialize_scheduled = True
            QTimer.singleShot(
                self._lan_qt_materialize_wait_ms(),
                self._flush_lan_portal_materialize_batch,
            )

    def _flush_lan_portal_materialize_batch(self) -> None:
        if getattr(self, "_lan_portal_materialize_processing", False):
            return
        store = self._lan_portal_materialize_store()
        if not store:
            self._lan_portal_materialize_scheduled = False
            return
        job_id, payload = next(iter(store.items()))
        payload = dict(payload or {})
        store.pop(job_id, None)
        self._lan_portal_materialize_processing = True
        self._update_lan_portal_materialize_positions()
        try:
            try:
                active_item_id = self._materialize_deferred_lan_portal_start(
                    job_id,
                    placeholder_record_id=str(
                        payload.get("placeholder_record_id") or ""
                    ),
                    real_record_id=str(payload.get("real_record_id") or ""),
                )
            except Exception as exc:
                log_warning(
                    "局域网维保延迟落地Qt条目失败: "
                    f"job_id={job_id}, error={exc}"
                )
            else:
                final_record_id = str(
                    payload.get("real_record_id")
                    or payload.get("placeholder_record_id")
                    or ""
                ).strip()
                log_info(
                    "局域网维保延迟落地Qt条目已完成: "
                    f"job_id={job_id} record_id={final_record_id} active_item_id={active_item_id}"
                )
        finally:
            self._lan_portal_materialize_processing = False
        if store:
            self._lan_portal_materialize_scheduled = True
            QTimer.singleShot(
                self._lan_qt_action_interval_ms(),
                self._flush_lan_portal_materialize_batch,
            )
        else:
            self._lan_portal_materialize_scheduled = False

    def _should_defer_lan_portal_start_item(self, work_type: str) -> bool:
        if str(work_type or "").strip() not in {"maintenance", "change", "repair"}:
            return False
        pending_batch = len(getattr(self, "_lan_action_batch", []) or [])
        if pending_batch >= 2:
            return True
        try:
            from lan_bitable_template_portal.state_store import LanPortalStateStore

            details = LanPortalStateStore(busy_timeout_ms=75).runtime_queue_details() or {}
            qt_action = details.get("qt_action") if isinstance(details, dict) else {}
            queued = int((qt_action or {}).get("queued") or 0)
            processing = int((qt_action or {}).get("processing") or 0)
            return queued + processing >= 3
        except Exception:
            return False

    def _remember_deferred_lan_portal_start(self, job_id: str, data: dict) -> None:
        job_id = str(job_id or "").strip()
        if not job_id or not isinstance(data, dict):
            return
        self._lan_portal_deferred_store()[job_id] = dict(data)

    def _pop_deferred_lan_portal_start(self, job_id: str) -> dict | None:
        job_id = str(job_id or "").strip()
        if not job_id:
            return None
        store = self._lan_portal_deferred_store()
        value = store.pop(job_id, None)
        return dict(value) if isinstance(value, dict) else None

    def _materialize_deferred_lan_portal_start(
        self, job_id: str, placeholder_record_id: str = "", real_record_id: str = ""
    ) -> str:
        deferred = self._pop_deferred_lan_portal_start(job_id)
        if not isinstance(deferred, dict):
            return ""
        data = dict(deferred)
        if real_record_id:
            data["record_id"] = str(real_record_id or "").strip()
        elif placeholder_record_id:
            data["record_id"] = str(placeholder_record_id or "").strip()
        data["_is_placeholder_record"] = False
        data["_has_unuploaded_changes"] = False
        data["_pending_upload_hash"] = None
        data["_upload_in_progress"] = False
        self._ensure_payload_for_data(data)
        item, _widget = self.add_active_item(data)
        if not item or not self._is_valid_list_item(item):
            return ""
        list_widget = item.listWidget()
        try:
            committed = item.data(Qt.ItemDataRole.UserRole) or data
        except Exception:
            committed = data
        self._rebuild_active_item_widget(
            list_widget,
            item,
            committed,
            force_status="update",
            upload_in_progress=False,
            pending_upload_hash=None,
            has_unuploaded_changes=False,
        )
        self.request_active_cache_save()
        return str(committed.get("active_item_id") or "")

    def _lan_qt_action_interval_ms(self) -> int:
        cached = getattr(self, "_lan_qt_action_interval_cached_ms", None)
        cached_at = float(getattr(self, "_lan_qt_action_interval_cached_at", 0.0) or 0.0)
        if cached is not None and time.monotonic() - cached_at < 30.0:
            return int(cached)
        interval = 500 if os.environ.get("CLIPFLOW_LOW_PERFORMANCE_MODE") == "1" else 250
        try:
            from lan_bitable_template_portal.state_store import LanPortalStateStore

            settings = LanPortalStateStore(busy_timeout_ms=75).get_settings() or {}
            low_performance = (
                str(settings.get("lan_low_performance_mode") or "").strip()
                in {"1", "true", "是", "开启"}
            )
            default_interval = 500 if low_performance else interval
            raw = settings.get("lan_qt_action_interval_ms")
            interval = int(raw if raw not in (None, "") else default_interval)
        except Exception:
            pass
        interval = max(100, min(int(interval or 250), 3000))
        self._lan_qt_action_interval_cached_ms = interval
        self._lan_qt_action_interval_cached_at = time.monotonic()
        return interval

    def _build_display_version(self) -> str:
        meta_path = os.path.join(BASE_DIR, "build_meta.json")
        try:
            with open(meta_path, "r", encoding="utf-8") as f:
                meta = json.load(f)
        except Exception:
            return "未知版本"

        display_version = (meta.get("display_version") or "").strip()
        if display_version:
            return display_version

        major = meta.get("major_version")
        patch = meta.get("patch_version")
        if isinstance(major, int) and isinstance(patch, int):
            return f"v{major}.{patch}"

        build_id = (meta.get("build_id") or "").strip()
        return build_id or "未知版本"

    def _emit_system_alert(
        self,
        event_code: str,
        title: str,
        detail: str,
        *,
        severity: str = "error",
        dedup_key: str = "",
        extra: dict | None = None,
    ):
        try:
            send_system_alert(
                event_code=event_code,
                title=title,
                detail=detail,
                severity=severity,
                dedup_key=dedup_key,
                extra=extra or {},
            )
        except Exception as exc:
            log_warning(f"系统告警发送失败(本地异常): {exc}")

    def _on_clipboard_entry_received(self, entry: dict):
        if self._is_clipboard_listener_disabled():
            return
        if not entry:
            return
        entry_id = entry.get("entry_id", "")
        if entry_id and not self._has_clipboard_pending_entry(entry_id):
            if not self._add_clipboard_pending_entry(entry):
                return
        screenshot_dialog = getattr(self, "screenshot_dialog", None)
        if getattr(self, "current_screenshot_record_id", None) or (
            screenshot_dialog and screenshot_dialog.isVisible()
        ):
            self._defer_event(
                {
                    "content": entry.get("content", ""),
                    "status": entry.get("status", ""),
                    "title": entry.get("title", ""),
                    "notice_type": entry.get("notice_type", ""),
                    "entry_id": entry_id,
                }
            )
            return
        self._process_event(
            entry.get("content", ""),
            entry.get("status", ""),
            entry.get("notice_type", ""),
            entry=entry,
        )
        self._remove_clipboard_pending_entry(entry.get("entry_id", ""))

    def _submit_notice_text_to_backend_projection(
        self, content: str, *, source: str = "qt", target_record_id: str = "", source_record_id: str = ""
    ) -> dict:
        text = str(content or "").strip()
        if not text:
            return {"ok": False, "error": "内容为空"}
        controller = getattr(self, "lan_template_portal_controller", None)
        if controller is None or not hasattr(controller, "post_local_clipboard_event"):
            message = "本机后端未连接，无法投影通告。"
            self.show_message(message)
            return {"ok": False, "error": message}
        try:
            result = controller.post_local_clipboard_event(
                text,
                ts=int(time.time() * 1000),
                source=source,
                target_record_id=target_record_id,
                **({"source_record_id": source_record_id} if source_record_id else {}),
            )
            if not isinstance(result, dict):
                return {"ok": False, "error": "后端返回格式异常"}
            if not result.get("ok", True):
                return {"ok": False, "error": str(result.get("error") or "后端未接受")}
            projection = (
                result.get("projection") if isinstance(result.get("projection"), dict) else {}
            )
            if result.get("ignored") or projection.get("ignored"):
                return {
                    "ok": False,
                    "error": str(
                        result.get("reason")
                        or projection.get("reason")
                        or "不是支持的通告文本。"
                    ),
                }
            try:
                applied = self._apply_clipboard_projection_result(result)
                if isinstance(applied, dict) and not applied.get("ok", True):
                    return {
                        "ok": False,
                        "error": str(applied.get("error") or "Qt 事件列表更新失败。"),
                    }
            except Exception as exc:
                log_warning(f"剪贴板投影即时回填 Qt 失败，将等待事件流兜底: {exc}")
            return {"ok": True, "data": result, "source": source}
        except Exception as exc:
            self.show_message(f"通告提交后端失败：{exc}")
            return {"ok": False, "error": str(exc)}

    def _apply_clipboard_projection_result(self, result: dict | None) -> dict:
        result = result if isinstance(result, dict) else {}
        projection = (
            result.get("projection") if isinstance(result.get("projection"), dict) else {}
        )
        if projection.get("ignored") and projection.get("reason"):
            show_message = getattr(self, "show_message", None)
            if callable(show_message):
                show_message(f"剪贴板通告未更新：{projection['reason']}")
        if not projection or projection.get("ignored"):
            return {"ok": True, "skipped": True}
        item = projection.get("item") if isinstance(projection.get("item"), dict) else None
        if not item:
            return {"ok": True, "skipped": True}
        payload = {
            "item": item,
            "source": "clipboard_direct",
            "_qt_canonical_checked": True,
            "_qt_canonical_row": item,
        }
        enqueue = getattr(self, "_enqueue_ui_mutation", None)
        if callable(enqueue):
            accepted = enqueue(
                "clipboard_projection",
                lambda p=dict(payload): self._apply_backend_active_upsert(p),
            )
            if accepted is False:
                return {"ok": False, "error": "Qt 实时更新队列已满，请稍后重试。"}
            return {"ok": True, "queued": True}
        return self._apply_backend_active_upsert(payload)

    def _build_backend_clipboard_entry(self, payload: dict | None) -> dict | None:
        payload = payload if isinstance(payload, dict) else {}
        nested = payload.get("payload") if isinstance(payload.get("payload"), dict) else {}
        content = str(payload.get("content") or nested.get("content") or "").strip()
        if not content:
            return None
        info = extract_event_info(content) or {}
        if not info:
            return None
        entry = {
            "content": info.get("content") or content,
            "status": info.get("status", ""),
            "title": info.get("title", ""),
            "notice_type": info.get("notice_type", ""),
            "level": info.get("level"),
            "source": info.get("source", ""),
            "time_str": info.get("time_str", ""),
            "unique_key": info.get("unique_key", ""),
            "ts": int(payload.get("ts") or nested.get("ts") or time.time() * 1000),
            "entry_id": str(payload.get("candidate_id") or "").strip(),
        }
        if not entry["entry_id"] and hasattr(self, "_build_clipboard_entry_id"):
            try:
                entry["entry_id"] = self._build_clipboard_entry_id(entry)
            except Exception:
                entry["entry_id"] = ""
        return entry

    def _consume_backend_clipboard_candidate(
        self, payload: dict | None, *, source: str = "event"
    ) -> dict:
        entry = self._build_backend_clipboard_entry(payload)
        if not isinstance(entry, dict):
            return {"ok": True, "ignored": True}
        entry_id = str(entry.get("entry_id") or "").strip()
        if entry_id:
            try:
                if self._is_recent_clipboard_entry(entry_id):
                    return {"ok": True, "duplicate": True}
                self._mark_recent_clipboard_entry(entry_id)
            except Exception:
                pass
        if entry_id and not self._has_clipboard_pending_entry(entry_id):
            self._add_clipboard_pending_entry(entry)
        enqueue = getattr(self, "_enqueue_ui_mutation", None)
        if callable(enqueue):
            enqueue(
                "clipboard_entry",
                lambda e=dict(entry): self._on_clipboard_entry_received(e),
            )
        else:
            self._on_clipboard_entry_received(dict(entry))
        return {"ok": True, "source": source, "entry_id": entry_id}

    def _remember_backend_dialog_session(self, payload: dict | None) -> dict:
        payload = payload if isinstance(payload, dict) else {}
        session_id = str(payload.get("session_id") or "").strip()
        if not session_id:
            return {"ok": False, "error": "缺少 session_id"}
        sessions = getattr(self, "_qt_shell_dialog_sessions", None)
        if not isinstance(sessions, list):
            sessions = []
        filtered = [
            item
            for item in sessions
            if str((item or {}).get("session_id") or "").strip() != session_id
        ]
        filtered.insert(0, dict(payload))
        self._qt_shell_dialog_sessions = filtered[:200]
        return {"ok": True, "session_id": session_id}

    @staticmethod
    def _backend_active_row_payload(row: dict) -> dict:
        data = (
            dict(row.get("payload"))
            if isinstance(row.get("payload"), dict)
            else {}
        )
        data.setdefault("active_item_id", row.get("active_item_id"))
        data.setdefault("record_id", row.get("record_id"))
        return data

    def _backend_active_identity_matches(self, incoming: dict, candidate: dict) -> bool:
        incoming_work_type = str(
            incoming.get("work_type") or incoming.get("lan_work_type") or ""
        ).strip()
        candidate_work_type = str(
            candidate.get("work_type") or candidate.get("lan_work_type") or ""
        ).strip()
        if (
            incoming_work_type
            and candidate_work_type
            and incoming_work_type != candidate_work_type
        ):
            return False
        incoming_notice_type = str(incoming.get("notice_type") or "").strip()
        candidate_notice_type = str(candidate.get("notice_type") or "").strip()
        if (
            incoming_notice_type
            and candidate_notice_type
            and incoming_notice_type != candidate_notice_type
        ):
            return False
        shared_strong_id = False
        for incoming_value, candidate_value in (
            (
                incoming.get("target_record_id") or incoming.get("record_id"),
                candidate.get("target_record_id") or candidate.get("record_id"),
            ),
            (incoming.get("source_record_id"), candidate.get("source_record_id")),
            (incoming.get("zhihang_record_id"), candidate.get("zhihang_record_id")),
        ):
            incoming_id = str(incoming_value or "").strip()
            candidate_id = str(candidate_value or "").strip()
            if incoming_id and candidate_id:
                if incoming_id != candidate_id:
                    return False
                shared_strong_id = True
        incoming_active_id = str(incoming.get("active_item_id") or "").strip()
        candidate_active_id = str(candidate.get("active_item_id") or "").strip()
        return shared_strong_id or bool(
            incoming_active_id
            and candidate_active_id
            and incoming_active_id == candidate_active_id
        )

    def _canonical_backend_active_payload(
        self,
        data: dict,
        *,
        prefer_incoming: bool = True,
    ) -> dict:
        """Merge one live Qt delta with the shared SQLite projection."""

        cache_store = getattr(self, "cache_store", None)
        state_store = getattr(cache_store, "_state_store", None)
        if state_store is None:
            return dict(data)
        try:
            enriched = state_store._enrich_notice_payload_from_text(dict(data))
            canonical_rows = state_store.list_visible_qt_active_items()
            canonical_row = next(
                (
                    row
                    for row in canonical_rows
                    if self._backend_active_identity_matches(
                        enriched,
                        self._backend_active_row_payload(row),
                    )
                ),
                None,
            )
            if not isinstance(canonical_row, dict):
                return dict(data)
            canonical_data = (
                dict(canonical_row.get("payload"))
                if isinstance(canonical_row.get("payload"), dict)
                else dict(data)
            )
            if not prefer_incoming:
                return canonical_data
            merged = dict(canonical_data)
            for key, value in enriched.items():
                if value not in (None, "", [], {}):
                    merged[key] = value
            return merged
        except Exception as exc:
            log_warning(f"Qt 活动通告权威投影失败，保留当前更新: {exc}")
            return dict(data)

    def _prepare_backend_active_upsert(self, payload: dict | None) -> dict:
        """Resolve SQLite authority before the mutation reaches the Qt thread."""
        prepared = dict(payload or {})
        if prepared.get("_qt_canonical_checked") is True:
            return prepared
        item = prepared.get("item") if isinstance(prepared.get("item"), dict) else prepared
        data = item.get("payload") if isinstance(item.get("payload"), dict) else None
        if data is None:
            data = item.get("data") if isinstance(item.get("data"), dict) else item
        if not isinstance(data, dict) or not data.get("text"):
            return prepared
        state_store = getattr(getattr(self, "cache_store", None), "_state_store", None)
        if state_store is None:
            return prepared
        active_item_id = str(
            data.get("active_item_id") or item.get("active_item_id") or ""
        ).strip()
        record_id = str(
            data.get("target_record_id")
            or item.get("target_record_id")
            or data.get("record_id")
            or item.get("record_id")
            or ""
        ).strip()
        try:
            find_rows = (
                getattr(state_store, "find_qt_active_items", None)
                if str(data.get("notice_type") or "").strip() == "事件通告"
                else None
            )
            candidates = (
                find_rows(active_item_id=active_item_id, record_id=record_id)
                if callable(find_rows)
                else []
            )
            rows = (
                state_store.project_visible_qt_active_items(candidates)
                if candidates
                else state_store.list_visible_qt_active_items()
            )
            prepared["_qt_canonical_row"] = next(
                (
                    row
                    for row in rows
                    if self._backend_active_identity_matches(
                        data, self._backend_active_row_payload(row)
                    )
                ),
                None,
            )
            prepared["_qt_canonical_checked"] = True
        except Exception as exc:
            prepared["_qt_canonical_error"] = str(exc)
            log_warning(f"Qt 活动通告后台权威状态核对失败，等待后端重试: {exc}")
        return prepared

    def _prepare_backend_active_delete(self, payload: dict | None) -> dict:
        prepared = dict(payload or {})
        state_store = getattr(getattr(self, "cache_store", None), "_state_store", None)
        if state_store is None:
            return prepared
        active_item_id = str(prepared.get("active_item_id") or "").strip()
        incoming_target_id = canonical_target_record_id(prepared)
        try:
            canonical_row = None
            for row in state_store.list_visible_qt_active_items():
                data = self._backend_active_row_payload(row)
                if (
                    active_item_id
                    and str(data.get("active_item_id") or "").strip()
                    == active_item_id
                    and incoming_target_id
                    and incoming_target_id != canonical_target_record_id(data)
                ) or self._backend_active_identity_matches(prepared, data):
                    canonical_row = row
                    break
            prepared["_qt_canonical_checked"] = True
            prepared["_qt_canonical_row"] = canonical_row
        except Exception as exc:
            prepared["_qt_canonical_error"] = str(exc)
            log_warning(f"Qt 删除事件后台权威状态核对失败，等待后端重试: {exc}")
        return prepared

    def _apply_backend_active_upsert(self, payload: dict | None) -> dict:
        payload = payload if isinstance(payload, dict) else {}
        item_payload = payload.get("item") if isinstance(payload.get("item"), dict) else payload
        data = item_payload.get("payload") if isinstance(item_payload.get("payload"), dict) else None
        if data is None:
            data = item_payload.get("data") if isinstance(item_payload.get("data"), dict) else None
        if data is None and isinstance(item_payload, dict):
            data = item_payload
        if not isinstance(data, dict) or not data.get("text"):
            return {"ok": False, "error": "active_upsert 缺少有效数据"}
        data = dict(data)
        active_item_id = str(
            data.get("active_item_id") or item_payload.get("active_item_id") or ""
        ).strip()
        record_id = str(data.get("record_id") or item_payload.get("record_id") or "").strip()
        if active_item_id and not data.get("active_item_id"):
            data["active_item_id"] = active_item_id
        if record_id and not data.get("record_id"):
            data["record_id"] = record_id
        target_record_id = str(
            data.get("target_record_id")
            or item_payload.get("target_record_id")
            or ""
        ).strip()
        if target_record_id and target_record_id.startswith("rec"):
            data["target_record_id"] = target_record_id
            data["record_id"] = target_record_id
            data["_is_placeholder_record"] = False
            record_id = target_record_id
        data = self._ensure_active_item_identity(data)
        event_origin = str(
            item_payload.get("origin") or data.get("origin") or ""
        ).strip()
        canonical_supersedes = False
        cache_store = getattr(self, "cache_store", None)
        state_store = getattr(cache_store, "_state_store", None)
        canonical_checked = payload.get("_qt_canonical_checked") is True
        if canonical_checked:
            canonical_row = payload.get("_qt_canonical_row")
            if not isinstance(canonical_row, dict):
                return {"ok": True, "stale": True, "created": False}
            data = (
                dict(canonical_row.get("payload"))
                if isinstance(canonical_row.get("payload"), dict)
                else data
            )
            canonical_supersedes = True
        elif state_store is not None:
            try:
                find_rows = (
                    getattr(state_store, "find_qt_active_items", None)
                    if str(data.get("notice_type") or "").strip() == "事件通告"
                    else None
                )
                candidate_rows = (
                    find_rows(
                        active_item_id=active_item_id,
                        record_id=record_id,
                    )
                    if callable(find_rows)
                    else []
                )
                canonical_rows = (
                    state_store.project_visible_qt_active_items(candidate_rows)
                    if candidate_rows
                    else state_store.list_visible_qt_active_items()
                )
                canonical_row = next(
                    (
                        row
                        for row in canonical_rows
                        if self._backend_active_identity_matches(
                            data,
                            self._backend_active_row_payload(row),
                        )
                    ),
                    None,
                )
                if canonical_row is None:
                    return {"ok": True, "stale": True, "created": False}
                canonical_data = (
                    dict(canonical_row.get("payload"))
                    if isinstance(canonical_row.get("payload"), dict)
                    else {}
                )
                data = canonical_data
                canonical_supersedes = True
            except Exception as exc:
                log_warning(f"Qt 活动通告权威状态核对失败，已延后应用: {exc}")
                return {"ok": False, "error": str(exc)}
        list_widget = None
        item = None
        visible_active_item_id = ""
        if active_item_id:
            list_widget, item = self._find_active_item_by_active_item_id(active_item_id)
        if (not item or not self._is_valid_list_item(item)) and record_id:
            list_widget, item = self._find_active_item_by_record_id(record_id)
        if item and self._is_valid_list_item(item):
            existing_data = self._active_item_data(item)
            if isinstance(existing_data, dict):
                visible_active_item_id = str(
                    existing_data.get("active_item_id") or ""
                ).strip()
                existing_text = str(existing_data.get("text") or "").strip()
                incoming_text = str(data.get("text") or "").strip()
                is_event = str(
                    data.get("notice_type")
                    or existing_data.get("notice_type")
                    or ""
                ).strip() == "事件通告"
                candidate_fn = getattr(
                    self,
                    "_upload_completion_record_id_candidates",
                    None,
                )
                candidate_record_id = str(
                    existing_data.get("record_id") or record_id or ""
                ).strip()
                candidate_ids = (
                    candidate_fn(candidate_record_id)
                    if callable(candidate_fn)
                    else [candidate_record_id]
                    if candidate_record_id
                    else []
                )
                pending_action_ids = set(
                    getattr(self, "pending_action_record_ids", set()) or set()
                )
                confirmed = getattr(self, "pending_update_after_upload", {})
                current_upload_busy = (
                    existing_data.get("_upload_in_progress")
                    or existing_data.get("_event_delivery_pending")
                    or any(candidate_id in pending_action_ids for candidate_id in candidate_ids)
                    or any(candidate_id in confirmed for candidate_id in candidate_ids)
                )
                inflight = existing_data.get("_event_inflight_retry_snapshot") or {}
                if (
                    is_event
                    and bool(existing_data.get("_queued_after_upload"))
                    and incoming_text
                    and incoming_text != existing_text
                    and (not data.get("_has_unuploaded_changes")
                         or incoming_text == str(inflight.get("text") or "").strip())
                ):
                    return {"ok": True, "stale": True, "queued": True}
                if (
                    is_event
                    and current_upload_busy
                    and incoming_text
                    and incoming_text != existing_text
                ):
                    info = extract_event_info(incoming_text) or {}
                    queued = self._queue_pending_content(
                        str(existing_data.get("record_id") or record_id),
                        incoming_text,
                        str(info.get("status") or data.get("status") or ""),
                        active_item_id=visible_active_item_id,
                    )
                    if queued:
                        return {"ok": True, "updated": True, "queued": True}
                clear_retry_state = bool(
                    is_event
                    and (
                        (
                            incoming_text
                            and incoming_text != existing_text
                            and bool(data.get("_has_unuploaded_changes"))
                        )
                        or data.get("_has_unuploaded_changes") is False
                    )
                )
                data = self._inherit_active_runtime_fields(data, existing_data)
                if clear_retry_state:
                    data = self._clear_remote_written_retry_state(data)
        if not canonical_supersedes:
            data = self._canonical_backend_active_payload(
                data,
                prefer_incoming=(event_origin != "target_snapshot_refresh"),
            )
        if visible_active_item_id and not canonical_supersedes:
            data["active_item_id"] = visible_active_item_id
        active_item_id = str(data.get("active_item_id") or "").strip()
        record_id = str(
            data.get("target_record_id") or data.get("record_id") or ""
        ).strip()
        if (
            (not item or not self._is_valid_list_item(item))
            and str(data.get("source_record_id") or "").strip()
        ):
            list_widget, item = self._find_lan_ongoing_item_for_payload(data)
        if not item or not self._is_valid_list_item(item):
            list_widget = None
            item = None
            if active_item_id:
                list_widget, item = self._find_active_item_by_active_item_id(
                    active_item_id
                )
            if (not item or not self._is_valid_list_item(item)) and record_id:
                list_widget, item = self._find_active_item_by_record_id(record_id)
        if item and self._is_valid_list_item(item):
            self._set_active_item_data(list_widget, item, data)
            self._upsert_active_notice_model_item(list_widget, item, data)
            source_record_id = str(data.get("source_record_id") or "").strip()
            if source_record_id and str(data.get("target_record_id") or "").strip():
                try:
                    for old_list, old_item, old_data in self._active_notice_store().candidates_by_source_record_id(
                        source_record_id
                    ):
                        if (
                            old_item == item
                            or not self._is_valid_list_item(old_item)
                            or str(old_data.get("target_record_id") or "").strip()
                        ):
                            continue
                        self._remove_active_item_from_source(old_list, old_item)
                except Exception as exc:
                    log_warning(f"Qt 源目标重复行清理失败，等待下次同步: {exc}")
            self._maybe_update_detail_dialog(data, record_id)
            return {"ok": True, "updated": True}
        added_item, _ = self.add_active_item(data, insert_top=True, skip_cache=True)
        return {"ok": bool(added_item), "created": bool(added_item)}

    def _apply_backend_active_delete(self, payload: dict | None) -> dict:
        payload = payload if isinstance(payload, dict) else {}
        active_item_id = str(payload.get("active_item_id") or "").strip()
        record_id = str(payload.get("record_id") or "").strip()
        source_record_id = str(payload.get("source_record_id") or "").strip()
        zhihang_record_id = str(payload.get("zhihang_record_id") or "").strip()
        cache_store = getattr(self, "cache_store", None)
        state_store = getattr(cache_store, "_state_store", None)
        canonical_checked = payload.get("_qt_canonical_checked") is True
        if canonical_checked:
            canonical_row = payload.get("_qt_canonical_row")
            if isinstance(canonical_row, dict):
                self._apply_backend_active_upsert(
                    {
                        "item": canonical_row,
                        "_qt_canonical_checked": True,
                        "_qt_canonical_row": canonical_row,
                    }
                )
                return {"ok": True, "stale": True, "deleted": False}
        elif state_store is not None:
            try:
                incoming_target_id = canonical_target_record_id(payload)
                for canonical_row in state_store.list_visible_qt_active_items():
                    canonical_data = self._backend_active_row_payload(canonical_row)
                    canonical_active_id = str(
                        canonical_data.get("active_item_id") or ""
                    ).strip()
                    canonical_target_id = canonical_target_record_id(canonical_data)
                    if (
                        active_item_id
                        and canonical_active_id == active_item_id
                        and incoming_target_id
                        and incoming_target_id != canonical_target_id
                    ):
                        self._apply_backend_active_upsert({"item": canonical_row})
                        return {"ok": True, "stale": True, "deleted": False}
                    if not self._backend_active_identity_matches(
                        {
                            **payload,
                            "active_item_id": active_item_id,
                            "record_id": record_id,
                            "source_record_id": source_record_id,
                            "zhihang_record_id": zhihang_record_id,
                        },
                        canonical_data,
                    ):
                        continue
                    self._apply_backend_active_upsert({"item": canonical_row})
                    return {"ok": True, "stale": True, "deleted": False}
            except Exception as exc:
                log_warning(f"Qt 删除事件权威状态核对失败，已延后删除: {exc}")
                return {"ok": False, "error": str(exc), "deleted": False}
        list_widget = None
        item = None
        if active_item_id:
            list_widget, item = self._find_active_item_by_active_item_id(active_item_id)
        if (not item or not self._is_valid_list_item(item)) and record_id:
            list_widget, item = self._find_active_item_by_record_id(record_id)
        item_data = (
            item.data(Qt.ItemDataRole.UserRole) or {}
            if item and self._is_valid_list_item(item)
            else {}
        )
        cleanup_ids = set()
        candidate_fn = getattr(self, "_upload_completion_record_id_candidates", None)
        for value in (
            record_id,
            canonical_target_record_id(payload),
            str(item_data.get("record_id") or "").strip(),
            canonical_target_record_id(item_data),
        ):
            value = str(value or "").strip()
            if not value:
                continue
            cleanup_ids.update(
                candidate_fn(value) if callable(candidate_fn) else [value]
            )
        for mapping_name in (
            "pending_replace_by_record_id",
            "pending_upload_rollback_by_record_id",
            "pending_end_rollback_by_record_id",
            "pending_new_by_record_id",
            "pending_update_after_upload",
            "pending_action_types",
        ):
            mapping = getattr(self, mapping_name, None)
            if isinstance(mapping, dict):
                for cleanup_id in cleanup_ids:
                    mapping.pop(cleanup_id, None)
        pending_ids = getattr(self, "pending_action_record_ids", None)
        if isinstance(pending_ids, set):
            pending_ids.difference_update(cleanup_ids)
        retry_operations = getattr(self, "_remote_written_retry_operations", None)
        if isinstance(retry_operations, dict):
            for retry_id, retry_meta in list(retry_operations.items()):
                retry_meta = retry_meta if isinstance(retry_meta, dict) else {}
                if {
                    str(retry_meta.get("target_record_id") or "").strip(),
                    str(retry_meta.get("original_record_id") or "").strip(),
                }.intersection(cleanup_ids):
                    retry_operations.pop(retry_id, None)
        if item and self._is_valid_list_item(item):
            self._remove_active_item_from_source(list_widget, item)
            return {"ok": True, "deleted": True}
        return {"ok": True, "missing": True}

    def _enqueue_confirmed_active_mutation(self, tag: str, callback) -> dict:
        enqueue = getattr(self, "_enqueue_ui_mutation", None)
        if not callable(enqueue):
            return callback()
        completed = threading.Event()
        result: dict = {}

        def _run():
            try:
                applied = callback()
                result.update(applied if isinstance(applied, dict) else {})
            except Exception as exc:
                result.update({"ok": False, "error": str(exc)})
            finally:
                completed.set()

        accepted = enqueue(tag, _run)
        if accepted is False:
            return {"ok": False, "error": "Qt 实时更新队列已满，请稍后重试。"}
        if not completed.wait(5.0):
            return {"ok": False, "error": "Qt 实时更新执行超时，请稍后重试。"}
        return result or {"ok": False, "error": "Qt 实时更新未返回执行结果。"}

    def _consume_qt_shell_bootstrap_state(self, payload: dict | None):
        payload = payload if isinstance(payload, dict) else {}
        clipboard_candidates = (
            payload.get("clipboard_candidates")
            if isinstance(payload.get("clipboard_candidates"), list)
            else []
        )
        dialog_sessions = (
            payload.get("dialog_sessions")
            if isinstance(payload.get("dialog_sessions"), list)
            else []
        )
        controller = getattr(self, "lan_template_portal_controller", None)
        candidate_ids = []
        for candidate in clipboard_candidates:
            if not isinstance(candidate, dict):
                continue
            candidate_id = str(candidate.get("candidate_id") or "").strip()
            if (
                candidate_id
                and controller is not None
                and hasattr(controller, "acknowledge_clipboard_candidate")
            ):
                candidate_ids.append(candidate_id)

        def acknowledge_candidates():
            for candidate_id in candidate_ids:
                try:
                    controller.acknowledge_clipboard_candidate(
                        candidate_id,
                        ok=True,
                        status="backend_projected",
                    )
                except Exception:
                    pass

        if candidate_ids:
            executor = getattr(self, "_qt_backend_command_executor", None)
            if executor is not None:
                try:
                    executor.submit(acknowledge_candidates)
                except RuntimeError:
                    pass
            else:
                acknowledge_candidates()
        for session in dialog_sessions:
            if not isinstance(session, dict):
                continue
            self._remember_backend_dialog_session(session)

    def handle_qt_shell_event(self, kind: str, payload: dict | None = None) -> dict:
        kind = str(kind or "").strip()
        if kind == "notice_wait_result":
            return self._enqueue_confirmed_active_mutation("notice_wait_result",
                lambda: self._apply_event_wait_result(payload or {}))
        if kind == "clipboard_candidate":
            return {"ok": True, "ignored": True, "reason": "clipboard 解析由后端投影"}
        if kind == "dialog_request":
            return self._remember_backend_dialog_session(payload)
        if kind == "clipboard_status":
            if isinstance(payload, dict):
                try:
                    self._clipboard_last_restore_failure_reason = str(
                        payload.get("detail") or ""
                    ).strip()
                    self._refresh_clipboard_toggle_ui()
                except Exception:
                    pass
            return {"ok": True}
        if kind == "active_upsert":
            payload = self._prepare_backend_active_upsert(payload)
            if payload.get("_qt_canonical_error"):
                return {"ok": False, "error": payload["_qt_canonical_error"]}
            source = str((payload or {}).get("source") or "").strip()
            tag = "backend_active_sync" if source == "backend_active_sync" else "active_upsert"
            if source == "backend_active_sync":
                accepted = self._enqueue_ui_mutation(
                    tag,
                    lambda p=dict(payload or {}): self._apply_backend_active_upsert(p),
                )
                return {
                    "ok": bool(accepted),
                    "queued": bool(accepted),
                    "error": "" if accepted else "Qt 实时更新队列已满，请稍后重试。",
                }
            return self._enqueue_confirmed_active_mutation(
                tag,
                lambda: self._apply_backend_active_upsert(payload),
            )
        if kind == "active_delete":
            payload = self._prepare_backend_active_delete(payload)
            if payload.get("_qt_canonical_error"):
                return {"ok": False, "error": payload["_qt_canonical_error"]}
            return self._enqueue_confirmed_active_mutation(
                "active_delete",
                lambda p=dict(payload or {}): self._apply_backend_active_delete(p),
            )
        if kind in {"history_append", "status_banner"}:
            return {"ok": True}
        return {"ok": True, "ignored": True}

    def _init_hot_reload(self):
        if getattr(self, "_closing", False):
            return
        started_at = time.perf_counter()
        try:
            from pathlib import Path

            disabled = bool(config.disable_hot_reload)
            if disabled:
                self._applied_disable_hot_reload = True
                log_info("HotReload: 已禁用")
                return

            project_root = Path(__file__).resolve().parents[3]
            self.hot_reload_manager = HotReloadManager(project_root, ui_host=self)
            self.hot_reload_manager.start()
            self._applied_disable_hot_reload = False
        except Exception as exc:
            self._applied_disable_hot_reload = None
            log_error(f"HotReload: 初始化失败: {exc}")
        finally:
            log_info(
                f"Startup[qt]: hot_reload_ms={(time.perf_counter() - started_at) * 1000:.1f}"
            )

    def refresh_hot_reload_setting(self):
        try:
            from pathlib import Path

            disabled = bool(config.disable_hot_reload)
            if getattr(self, "_applied_disable_hot_reload", None) == disabled:
                return
            self._applied_disable_hot_reload = disabled
            if disabled:
                if hasattr(self, "hot_reload_manager") and self.hot_reload_manager:
                    self.hot_reload_manager.stop()
                self.hot_reload_manager = None
                log_info("HotReload: 已禁用")
                return

            project_root = Path(__file__).resolve().parents[3]
            if (
                not hasattr(self, "hot_reload_manager")
                or self.hot_reload_manager is None
            ):
                self.hot_reload_manager = HotReloadManager(project_root, ui_host=self)
            self.hot_reload_manager.start()
            log_info("HotReload: 已启用")
        except Exception as exc:
            self._applied_disable_hot_reload = None
            log_error(f"HotReload: 重新初始化失败: {exc}")

    def refresh_alert_setting(self):
        try:
            speech_manager.set_enabled(
                not bool(getattr(config, "disable_alerts", False))
                and not bool(getattr(config, "disable_speech", True))
            )
        except Exception as exc:
            log_error(f"提醒设置更新失败: {exc}")

    def _build_table_url(self, table_id: str) -> str:
        app_token = (config.app_token or "").strip()
        if not app_token:
            return ""
        if app_token.startswith("http://") or app_token.startswith("https://"):
            base_url = app_token
        else:
            base_url = f"https://feishu.cn/base/{app_token}"
        table_id = (table_id or "").strip()
        if not table_id:
            return base_url
        sep = "&" if "?" in base_url else "?"
        return f"{base_url}{sep}table={table_id}"

    def _show_info_message(self, title: str, text: str):
        msg = QMessageBox(self)
        msg.setWindowTitle(title)
        msg.setText(text)
        msg.setStandardButtons(QMessageBox.StandardButton.Ok)
        msg.button(QMessageBox.StandardButton.Ok).setText("确定")
        msg.exec()

    def _open_table_link(self, table_attr: str):
        table_id = getattr(config, table_attr, "")
        url = self._build_table_url(table_id)
        if not url:
            self._show_info_message("未配置表格", "请先在设置中填写表格ID或App Token。")
            return
        QDesktopServices.openUrl(QUrl(url))

    def _build_lan_template_portal_url_from_config(self) -> str:
        host = str(
            getattr(config, "lan_template_portal_host", "0.0.0.0") or "0.0.0.0"
        ).strip()
        port = int(getattr(config, "lan_template_portal_port", 18766) or 18766)
        display_host = "127.0.0.1" if host == "0.0.0.0" else host
        return f"http://{display_host}:{port}"

    def _build_lan_template_portal_url(self) -> str:
        url = str(getattr(self, "lan_template_portal_url", "") or "").strip()
        if url:
            return url
        return self._build_lan_template_portal_url_from_config()

    def _open_lan_template_portal(self):
        url = self._build_lan_template_portal_url()
        if not url:
            self._show_info_message("局域网页面不可用", "局域网模板页面服务未启动。")
            return
        QDesktopServices.openUrl(QUrl(url))

    def enqueue_lan_template_notice(self, payload: dict) -> bool:
        if getattr(self, "_closing", False):
            return False
        text = str((payload or {}).get("text") or "").strip()
        if not text:
            return False
        self.lan_template_notice_received.emit(dict(payload or {}))
        return True

    def _on_lan_template_notice_received(self, payload: dict):
        text = str((payload or {}).get("text") or "").strip()
        if not text:
            log_warning("局域网模板通告回填失败: 文本为空")
            return
        info = extract_event_info(text) or {}
        if not info:
            log_warning("局域网模板通告回填失败: 无法解析为通告")
            self.show_message("局域网模板通告无法解析，未加入主界面。")
            return
        self._submit_notice_text_to_backend_projection(
            info.get("content") or text,
            source="lan_template_notice",
            source_record_id=str(payload.get("source_record_id") or payload.get("record_id") or "").strip(),
        )
        log_info(
            "局域网模板通告已加入主界面: "
            f"title={(payload or {}).get('title', '')} "
            f"target_building={(payload or {}).get('target_building', '')}"
        )

    @staticmethod
    def _lan_scope_code(value) -> str:
        text = str(value or "").strip().upper()
        if text in {"ALL", "全部"}:
            return "ALL"
        if text in {"CAMPUS", "园区", "PARK"}:
            return "CAMPUS"
        if "110" in text:
            return "110"
        match = re.search(r"[ABCDEH]", text)
        return match.group(0) if match else ""

    @classmethod
    def _lan_building_codes(cls, value) -> list[str]:
        values = value if isinstance(value, (list, tuple, set)) else [value]
        codes: list[str] = []
        for raw in values:
            text = str(raw or "").strip().upper()
            if not text:
                continue
            if "110" in text and "110" not in codes:
                codes.append("110")
            for code in re.findall(r"[ABCDEH]", text):
                if code not in codes:
                    codes.append(code)
        return [code for code in ("110", "A", "B", "C", "D", "E", "H") if code in codes]

    @classmethod
    def _lan_scope_matches(cls, scope, building) -> bool:
        scope_code = cls._lan_scope_code(scope)
        if not scope_code or scope_code == "ALL":
            return True
        codes = cls._lan_building_codes(building)
        if scope_code == "CAMPUS":
            return len(codes) >= 2
        return len(codes) == 1 and codes[0] == scope_code

    @staticmethod
    def _lan_work_type_for_notice_type(notice_type: str) -> str:
        text = str(notice_type or "").strip()
        mapping = {
            "维保通告": "maintenance",
            "变更通告": "change",
            "设备检修": "repair",
            "上下电通告": "power",
            "上电通告": "power",
            "下电通告": "power",
            "设备轮巡": "polling",
            "设备轮询": "polling",
            "设备调整": "adjust",
        }
        return mapping.get(text, "")

    def _lan_notice_sections(self, text: str) -> dict:
        return {
            "title": self._extract_section_text(text, ("名称", "标题", "事件描述", "维修名称")),
            "time": self._extract_section_text(text, ("时间", "计划时间", "变更时间", "维护时间")),
            "start_time": self._extract_section_text(
                text,
                ("开始时间", "计划开始时间", "维护开始时间", "变更开始时间", "维修开始时间"),
            ),
            "end_time": self._extract_section_text(
                text,
                ("结束时间", "计划结束时间", "维护结束时间", "变更结束时间", "维修结束时间"),
            ),
            "level": self._extract_section_text(text, ("等级", "紧急程度")),
            "specialty": self._extract_section_text(text, ("专业", "专业类别")),
            "location": self._extract_section_text(text, ("位置", "地点")),
            "content": self._extract_section_text(text, ("内容",)),
            "reason": self._extract_section_text(
                text,
                ("原因", "故障原因（事件发生原因）", "故障原因", "故障维修原因"),
            ),
            "impact": self._extract_section_text(text, ("影响", "影响范围")),
            "progress": self._extract_section_text(text, ("进度", "完成情况")),
            "repair_device": self._extract_section_text(text, ("维修设备",)),
            "repair_fault": self._extract_section_text(text, ("维修故障",)),
            "fault_type": self._extract_section_text(text, ("故障类型",)),
            "repair_mode": self._extract_section_text(text, ("维修方式",)),
            "discovery": self._extract_section_text(text, ("故障发现方式",)),
            "symptom": self._extract_section_text(text, ("故障现象", "故障发生现象描述")),
            "solution": self._extract_section_text(
                text, ("解决方案（事件解决措施）", "解决方案")
            ),
            "fault_time": self._extract_section_text(text, ("发现故障时间", "故障发生时间")),
            "expected_time": self._extract_section_text(text, ("期望完成时间",)),
            "device": self._extract_section_text(text, ("设备", "设备名称", "巡检设备")),
            "cabinet": self._extract_section_text(text, ("机柜", "柜号")),
            "quantity": self._extract_section_text(text, ("数量",)),
        }

    @staticmethod
    def _lan_normalize_datetime_text(value) -> str:
        text = str(value or "").strip()
        if not text:
            return ""
        try:
            start_dt, _ = parse_time_range(text)
        except Exception:
            start_dt = None
        if start_dt is not None:
            try:
                return start_dt.strftime("%Y-%m-%d %H:%M")
            except Exception:
                return text
        return text

    def _lan_notice_time_fields(self, sections: dict, info: dict, data: dict) -> tuple[str, str, str]:
        raw_time = str(
            (sections or {}).get("time")
            or (info or {}).get("time_str")
            or (data or {}).get("time_str")
            or ""
        ).strip()
        raw_start = str(
            (sections or {}).get("start_time")
            or (data or {}).get("start_time")
            or ""
        ).strip()
        raw_end = str(
            (sections or {}).get("end_time")
            or (data or {}).get("end_time")
            or ""
        ).strip()

        start_time = ""
        end_time = ""
        if raw_time:
            try:
                start_dt, end_dt = parse_time_range(raw_time)
            except Exception:
                start_dt, end_dt = None, None
            if start_dt is not None:
                start_time = start_dt.strftime("%Y-%m-%d %H:%M")
            if end_dt is not None:
                end_time = end_dt.strftime("%Y-%m-%d %H:%M")

        if not start_time and raw_start:
            start_time = self._lan_normalize_datetime_text(raw_start)
        if not end_time and raw_end:
            end_time = self._lan_normalize_datetime_text(raw_end)

        time_text = raw_time
        if start_time or end_time:
            time_text = f"{start_time}~{end_time}" if end_time else start_time
        return start_time, end_time, time_text

    def _copy_lan_ongoing_items(self, items) -> list[dict]:
        return [dict(item) for item in (items or []) if isinstance(item, dict)]

    def _filter_lan_ongoing_items_for_scope(self, items, scope: str = "ALL") -> list[dict]:
        scoped: list[dict] = []
        for item in items or []:
            if not isinstance(item, dict):
                continue
            building_value = item.get("building_codes") or item.get("building") or ""
            if self._lan_scope_matches(scope, building_value):
                scoped.append(dict(item))
        return scoped

    def _get_lan_ongoing_snapshot(self) -> tuple[list[dict], float]:
        lock = getattr(self, "_lan_ongoing_snapshot_lock", None)
        if lock is None:
            return [], 0.0
        with lock:
            return (
                self._copy_lan_ongoing_items(
                    getattr(self, "_lan_ongoing_snapshot_all", [])
                ),
                float(getattr(self, "_lan_ongoing_snapshot_at", 0.0) or 0.0),
            )

    def _set_lan_ongoing_snapshot(self, items) -> list[dict]:
        copied = self._copy_lan_ongoing_items(items)
        lock = getattr(self, "_lan_ongoing_snapshot_lock", None)
        if lock is None:
            return copied
        with lock:
            changed = copied != getattr(self, "_lan_ongoing_snapshot_all", [])
            self._lan_ongoing_snapshot_all = copied
            self._lan_ongoing_snapshot_at = time.time()
        if not changed:
            return copied

        def persist():
            try:
                store = getattr(self, "_lan_portal_state_store", None)
                if store is None:
                    from lan_bitable_template_portal.state_store import (
                        LanPortalStateStore,
                    )

                    store = LanPortalStateStore(busy_timeout_ms=75)
                    self._lan_portal_state_store = store
                store.replace_ongoing_items(copied)
            except Exception as exc:
                log_warning(f"SQLite 进行中状态写入失败: {exc}")

        executor = getattr(self, "_qt_backend_command_executor", None)
        if executor is not None:
            try:
                executor.submit(persist)
            except RuntimeError:
                pass
        else:
            try:
                persist()
            except Exception as exc:
                log_warning(f"SQLite 进行中状态写入失败: {exc}")
        return copied

    def _refresh_lan_ongoing_snapshot_now(self) -> list[dict]:
        if getattr(self, "_closing", False):
            return []
        try:
            if QThread.currentThread() != self.thread():
                self._request_lan_ongoing_snapshot_refresh()
                items, _ = self._get_lan_ongoing_snapshot()
                return items
        except Exception:
            pass
        try:
            return self._set_lan_ongoing_snapshot(
                self._collect_lan_maintenance_ongoing_notices("ALL")
            )
        except Exception as exc:
            log_warning(f"刷新局域网进行中快照失败: {exc}")
            items, _ = self._get_lan_ongoing_snapshot()
            return items

    def _request_lan_ongoing_snapshot_refresh(self):
        lock = getattr(self, "_lan_ongoing_snapshot_lock", None)
        if lock is not None:
            with lock:
                if getattr(self, "_lan_ongoing_snapshot_refresh_pending", False):
                    return
                self._lan_ongoing_snapshot_refresh_pending = True
        try:
            self.lan_maintenance_ongoing_query_received.emit(
                {"scope": "ALL", "snapshot_refresh": True}
            )
        except Exception:
            if lock is not None:
                with lock:
                    self._lan_ongoing_snapshot_refresh_pending = False
            pass

    def _schedule_lan_ongoing_snapshot_refresh(self, delay_ms: int = LAN_ONGOING_SNAPSHOT_REFRESH_MS):
        if getattr(self, "_closing", False):
            return
        lock = getattr(self, "_lan_ongoing_snapshot_lock", None)
        if lock is not None:
            with lock:
                if getattr(self, "_lan_ongoing_snapshot_refresh_pending", False):
                    return
                self._lan_ongoing_snapshot_refresh_pending = True
        elif getattr(self, "_lan_ongoing_snapshot_refresh_pending", False):
            return
        else:
            self._lan_ongoing_snapshot_refresh_pending = True

        def _run():
            try:
                if hasattr(self, "_set_last_ui_op"):
                    self._set_last_ui_op("lan_ongoing_snapshot_refresh")
                self._refresh_lan_ongoing_snapshot_now()
            finally:
                lock_inner = getattr(self, "_lan_ongoing_snapshot_lock", None)
                if lock_inner is not None:
                    with lock_inner:
                        self._lan_ongoing_snapshot_refresh_pending = False
                else:
                    self._lan_ongoing_snapshot_refresh_pending = False

        try:
            QTimer.singleShot(max(0, int(delay_ms)), _run)
        except Exception:
            if lock is not None:
                with lock:
                    self._lan_ongoing_snapshot_refresh_pending = False
            else:
                self._lan_ongoing_snapshot_refresh_pending = False

    def get_lan_maintenance_ongoing_notices(self, scope: str = "ALL") -> list[dict]:
        try:
            if QThread.currentThread() == self.thread():
                return self._filter_lan_ongoing_items_for_scope(
                    self._refresh_lan_ongoing_snapshot_now(), scope
                )
        except Exception:
            pass
        cached_items, cached_at = self._get_lan_ongoing_snapshot()
        if cached_at:
            try:
                stale_seconds = float(
                    os.environ.get(
                        "CLIPFLOW_LAN_ONGOING_SNAPSHOT_STALE_SECONDS",
                        str(LAN_ONGOING_SNAPSHOT_STALE_SECONDS),
                    )
                    or LAN_ONGOING_SNAPSHOT_STALE_SECONDS
                )
            except Exception:
                stale_seconds = LAN_ONGOING_SNAPSHOT_STALE_SECONDS
            if time.time() - float(cached_at or 0) >= max(0.5, stale_seconds):
                self._request_lan_ongoing_snapshot_refresh()
            return self._filter_lan_ongoing_items_for_scope(cached_items, scope)
        event = threading.Event()
        result = {"items": []}
        self.lan_maintenance_ongoing_query_received.emit(
            {"scope": scope, "event": event, "result": result}
        )
        if event.wait(timeout=0.8):
            items = result.get("items")
            return items if isinstance(items, list) else []
        result["_timed_out"] = True
        self._request_lan_ongoing_snapshot_refresh()
        return []

    def _on_lan_maintenance_ongoing_query_received(self, payload: dict):
        result = (payload or {}).get("result")
        event = (payload or {}).get("event")
        snapshot_refresh = bool((payload or {}).get("snapshot_refresh"))
        try:
            scope = (payload or {}).get("scope", "ALL")
            items = self._refresh_lan_ongoing_snapshot_now()
            if snapshot_refresh:
                return
            if isinstance(result, dict):
                result["items"] = self._filter_lan_ongoing_items_for_scope(items, scope)
        except Exception as exc:
            if isinstance(result, dict):
                result["items"] = []
                result["error"] = str(exc)
        finally:
            if snapshot_refresh:
                lock = getattr(self, "_lan_ongoing_snapshot_lock", None)
                if lock is not None:
                    with lock:
                        self._lan_ongoing_snapshot_refresh_pending = False
                else:
                    self._lan_ongoing_snapshot_refresh_pending = False
            try:
                if event:
                    event.set()
            except Exception:
                pass

    def delete_lan_ongoing_notice(self, payload: dict):
        if getattr(self, "_closing", False):
            return {"ok": False, "error": "主程序正在关闭。"}
        if not isinstance(payload, dict):
            return {"ok": False, "error": "请求格式错误。"}
        try:
            if QThread.currentThread() == self.thread():
                return self._execute_lan_ongoing_delete(payload)
        except Exception:
            pass
        event = threading.Event()
        result = {"ok": False, "error": "主界面删除请求超时。"}
        self.lan_ongoing_delete_received.emit(
            {"payload": dict(payload), "event": event, "result": result}
        )
        if not event.wait(timeout=5):
            result["_timed_out"] = True
            return {"ok": False, "error": str(result.get("error") or "主界面删除请求超时。")}
        return {key: value for key, value in result.items() if key != "_timed_out"}

    def _on_lan_ongoing_delete_received(self, payload: dict):
        result = (payload or {}).get("result")
        event = (payload or {}).get("event")
        try:
            if isinstance(result, dict) and result.get("_timed_out"):
                return
            action_payload = (payload or {}).get("payload") or {}
            outcome = self._execute_lan_ongoing_delete(action_payload)
            if isinstance(result, dict):
                result.clear()
                result.update(outcome)
        except Exception as exc:
            if isinstance(result, dict):
                result.clear()
                result.update({"ok": False, "error": str(exc)})
        finally:
            try:
                if event:
                    event.set()
            except Exception:
                pass

    def _find_lan_ongoing_item_for_payload(self, payload: dict):
        active_item_id = str((payload or {}).get("active_item_id") or "").strip()
        if active_item_id:
            list_widget, item = self._find_active_item_by_active_item_id(active_item_id)
            if item and self._is_valid_list_item(item):
                return list_widget, item

        for key in ("target_record_id",):
            record_id = str((payload or {}).get(key) or "").strip()
            if not record_id:
                continue
            list_widget, item = self._find_active_item_by_record_id(record_id)
            if item and self._is_valid_list_item(item):
                return list_widget, item

        source_record_id = str((payload or {}).get("source_record_id") or "").strip()
        notice_type = str((payload or {}).get("notice_type") or "").strip()
        title_key = re.sub(r"\s+", "", str((payload or {}).get("title") or ""))
        reason_key = re.sub(r"\s+", "", str((payload or {}).get("reason") or ""))
        try:
            store = self._active_notice_store()
        except Exception:
            store = None
        if source_record_id and store is not None:
            try:
                source_candidates = store.candidates_by_source_record_id(source_record_id)
            except Exception:
                source_candidates = []
            for list_widget, item, data in source_candidates:
                if notice_type and str(data.get("notice_type") or "").strip() != notice_type:
                    continue
                return list_widget, item
        try:
            active_entries = store.entries() if store is not None else []
        except Exception:
            active_entries = []
        for list_widget, item, data in active_entries:
            try:
                if not self._is_valid_list_item(item):
                    continue
            except Exception:
                continue
            if notice_type and str(data.get("notice_type") or "").strip() != notice_type:
                continue
            if source_record_id and str(data.get("source_record_id") or "") == source_record_id:
                return list_widget, item
            if not title_key:
                continue
            text = str(data.get("text") or "")
            info = extract_event_info(text) or {}
            sections = self._lan_notice_sections(text)
            current_title = re.sub(
                r"\s+",
                "",
                str(info.get("title") or sections["title"] or ""),
            )
            current_reason = re.sub(r"\s+", "", str(info.get("reason") or sections["reason"] or ""))
            if (
                current_title
                and current_title == title_key
                and (
                    notice_type != "维保通告"
                    or not reason_key
                    or current_reason == reason_key
                )
            ):
                return list_widget, item
        return None, None

    def _execute_lan_ongoing_delete(self, payload: dict):
        if self._is_screenshot_dialog_active():
            return {"ok": False, "error": "截图上传进行中，暂时不能删除条目。"}
        try:
            self._recover_stale_upload_states()
        except Exception:
            pass
        list_widget, item = self._find_lan_ongoing_item_for_payload(payload or {})
        if not item or not self._is_valid_list_item(item):
            return {"ok": False, "error": "主界面未找到对应进行中条目。"}
        data = dict(item.data(Qt.ItemDataRole.UserRole) or {})
        request_active_id = str((payload or {}).get("active_item_id") or "").strip()
        request_source_id = str((payload or {}).get("source_record_id") or "").strip()
        request_target_id = str((payload or {}).get("target_record_id") or "").strip()
        identity_aligned = bool(
            (
                request_active_id
                and request_active_id == str(data.get("active_item_id") or "").strip()
            )
            or (
                request_source_id
                and request_source_id == str(data.get("source_record_id") or "").strip()
            )
            or (
                request_target_id
                and request_target_id
                in {
                    str(data.get("target_record_id") or "").strip(),
                    str(data.get("record_id") or "").strip(),
                }
            )
        )
        if request_target_id and not identity_aligned:
            return {"ok": False, "error": "页面与主界面通告身份不一致，请刷新页面后重试。"}
        for identity_field in (
            "active_item_id",
            "source_record_id",
            "target_record_id",
            "work_type",
            "notice_type",
        ):
            resolved_value = str((payload or {}).get(identity_field) or "").strip()
            if resolved_value:
                data[identity_field] = resolved_value
        if str(data.get("target_record_id") or "").strip():
            data["record_id"] = str(data["target_record_id"]).strip()
        scope = str((payload or {}).get("scope") or "ALL").strip()
        text = str(data.get("text") or "")
        buildings = self._normalize_buildings_value(data.get("buildings"))
        if not buildings:
            buildings = self._infer_buildings_from_notice_text(text)
        if not self._lan_scope_matches(scope, buildings):
            return {"ok": False, "error": "当前账号无权删除该楼栋的进行中通告。"}
        record_id = str(data.get("record_id") or "").strip()
        candidate_fn = getattr(self, "_upload_completion_record_id_candidates", None)
        candidate_ids = set(
            candidate_fn(record_id) if callable(candidate_fn) else [record_id]
        )
        if (
            bool(data.get("_upload_in_progress"))
            or bool(
                candidate_ids.intersection(
                    set(getattr(self, "pending_action_record_ids", set()) or set())
                )
            )
            or (record_id and self._has_pending_upload(record_id))
        ):
            return {"ok": False, "error": "该条目正在上传，请等待完成后再删除。"}
        remote_deleted = False
        remote_message = ""
        delete_operation_id = str(
            data.get("_delete_operation_id") or f"qt-delete:{uuid.uuid4().hex}"
        )
        data["_delete_operation_id"] = delete_operation_id
        item.setData(Qt.ItemDataRole.UserRole, dict(data))
        controller = getattr(self, "lan_template_portal_controller", None)
        if controller is None or not hasattr(controller, "submit_qt_command"):
            return {"ok": False, "error": "本机后端未连接，Qt 不再直接执行多维删除。"}
        try:
            result = self._submit_qt_command(
                "delete_active_item",
                {
                    "data_dict": {
                        **dict(data),
                        "operation_id": delete_operation_id,
                    }
                },
                timeout=30.0,
            )
        except Exception as exc:
            return {"ok": False, "error": f"本机后端删除失败：{exc}"}
        if not bool((result or {}).get("ok")):
            return {
                "ok": False,
                "error": f"多维记录删除失败，Qt 条目已保留：{str((result or {}).get('message') or '')}",
            }
        remote_deleted = bool((result or {}).get("remote_deleted"))
        remote_message = str((result or {}).get("message") or "")
        self._clear_upload_queue(record_id)
        self._today_in_progress_pending_record_ids.discard(record_id)
        self._today_in_progress_synced_record_ids.discard(record_id)
        self.pending_new_by_record_id.pop(record_id, None)
        self.pending_replace_by_record_id.pop(record_id, None)
        self.pending_update_after_upload.pop(record_id, None)
        self.pending_action_record_ids.discard(record_id)
        self.pending_action_types.pop(record_id, None)
        if list_widget is None:
            try:
                list_widget = item.listWidget()
            except Exception:
                list_widget = None
        self._remove_active_item_widget_only(list_widget, item)
        self.request_active_cache_save()
        log_info(
            "局域网页面删除进行中条目: "
            f"record_id={record_id or '-'} active_item_id={data.get('active_item_id') or '-'} "
            f"remote_deleted={remote_deleted}"
        )
        return {
            **dict(result or {}),
            "ok": True,
            "remote_deleted": remote_deleted,
            "remote_message": remote_message,
        }

    def _collect_lan_maintenance_ongoing_notices(self, scope: str = "ALL") -> list[dict]:
        items: list[dict] = []
        try:
            self._recover_stale_upload_states()
        except Exception:
            pass
        try:
            active_entries = self._active_notice_store().entries()
        except Exception:
            active_entries = []
        for _list_widget, _item, data in active_entries:
            if not isinstance(data, dict):
                continue
            notice_type = str(data.get("notice_type") or "").strip()
            work_type = self._lan_work_type_for_notice_type(notice_type)
            if not work_type:
                continue
            text = str(data.get("text") or "").strip()
            info = extract_event_info(text) or {}
            if str(info.get("status") or "").strip() == "结束":
                continue
            sections = self._lan_notice_sections(text)
            cache_fields = {}
            cache_store = getattr(self, "cache_store", None)
            cache_record_id = (
                str(data.get("target_record_id") or "").strip()
                or str(data.get("record_id") or "").strip()
            )
            get_cached_fields = getattr(
                cache_store, "get_cached_record_fields", None
            )
            if callable(get_cached_fields) and (
                cache_record_id or str(data.get("active_item_id") or "").strip()
            ):
                try:
                    cache_fields = get_cached_fields(
                        record_id=cache_record_id,
                        active_item_id=str(data.get("active_item_id") or "").strip(),
                        fields=[
                            "buildings",
                            "specialty",
                            "maintenance_cycle",
                            "level",
                            "event_source",
                            "device",
                            "cabinet",
                            "quantity",
                        ],
                    )
                except Exception:
                    cache_fields = {}
            payload_fields = {}
            try:
                payload = self._ensure_payload_for_data(data)
            except Exception:
                payload = None
            if payload is not None:
                payload_fields = {
                    "buildings": getattr(payload, "buildings", None),
                    "specialty": getattr(payload, "specialty", None),
                    "maintenance_cycle": getattr(payload, "maintenance_cycle", None),
                    "level": getattr(payload, "level", None),
                    "event_source": getattr(payload, "event_source", None),
                }
            buildings = self._normalize_buildings_value(
                data.get("buildings")
                or cache_fields.get("buildings")
                or payload_fields.get("buildings")
            )
            if not buildings:
                buildings = self._infer_buildings_from_notice_text(text)
            building = "、".join(buildings) if buildings else ""
            if not self._lan_scope_matches(scope, buildings or building):
                continue
            start_time, end_time, time_text = self._lan_notice_time_fields(sections, info, data)
            fault_time = self._lan_normalize_datetime_text(sections.get("fault_time", ""))
            expected_time = self._lan_normalize_datetime_text(sections.get("expected_time", ""))
            if notice_type == "设备检修":
                if expected_time or fault_time:
                    start_time = expected_time or start_time
                    end_time = fault_time or end_time
                    time_text = f"{fault_time}~{expected_time}" if fault_time or expected_time else time_text
            record_id = str(data.get("record_id") or "").strip()
            active_item_id = str(data.get("active_item_id") or "")
            upload_busy = bool(data.get("_upload_in_progress")) or (
                record_id and self._has_pending_upload(record_id)
            )
            blocked = (
                not active_item_id
                or self._is_placeholder_record(data)
                or upload_busy
                or self._is_record_binding_conflicted(data)
                or self._is_routing_conflicted(data)
            )
            block_reason = ""
            if not active_item_id:
                block_reason = "条目缺少本地身份，请刷新主界面"
            elif self._is_placeholder_record(data):
                block_reason = "开始上传未完成，暂不能更新/结束"
            elif upload_busy:
                block_reason = "正在上传，请稍候"
            elif self._is_record_binding_conflicted(data):
                block_reason = self._record_binding_error_text(data)
            elif self._is_routing_conflicted(data):
                block_reason = self._routing_error_text(data)
            origin_label = "网页工作台" if data.get("lan_created_from_portal") else "Qt主界面"
            items.append(
                {
                    "active_item_id": active_item_id,
                    "record_id": "" if self._is_placeholder_record(data) else record_id,
                    "source_record_id": str(data.get("source_record_id") or ""),
                    "source_app_token": str(data.get("lan_source_app_token") or ""),
                    "source_table_id": str(data.get("lan_source_table_id") or ""),
                    "maintenance_cycle": str(
                        data.get("maintenance_cycle")
                        or cache_fields.get("maintenance_cycle")
                        or payload_fields.get("maintenance_cycle")
                        or ""
                    ),
                    "zhihang_involved": bool(data.get("lan_zhihang_record_id")),
                    "zhihang_record_id": str(data.get("lan_zhihang_record_id") or ""),
                    "zhihang_title": str(data.get("lan_zhihang_title") or ""),
                    "zhihang_progress": str(data.get("lan_zhihang_progress") or ""),
                    "origin": "frontend" if data.get("lan_created_from_portal") else "qt",
                    "origin_label": origin_label,
                    "work_type": work_type,
                    "notice_type": notice_type,
                    "title": sections["title"] or info.get("title") or "",
                    "status": info.get("status") or "",
                    "building": building,
                    "building_codes": self._lan_building_codes(buildings or building),
                    "specialty": str(
                        data.get("specialty")
                        or cache_fields.get("specialty")
                        or payload_fields.get("specialty")
                        or sections.get("specialty")
                        or ""
                    ),
                    "level": str(
                        data.get("level")
                        or cache_fields.get("level")
                        or payload_fields.get("level")
                        or sections.get("level")
                        or info.get("level")
                        or ""
                    ),
                    "time": time_text,
                    "start_time": start_time,
                    "end_time": end_time,
                    "location": sections["location"],
                    "content": sections["content"],
                    "reason": sections["reason"],
                    "impact": sections["impact"],
                    "progress": sections["progress"],
                    "repair_device": sections.get("repair_device", ""),
                    "repair_fault": sections.get("repair_fault", ""),
                    "fault_type": sections.get("fault_type", ""),
                    "repair_mode": sections.get("repair_mode", ""),
                    "discovery": sections.get("discovery", ""),
                    "symptom": sections.get("symptom", ""),
                    "solution": sections.get("solution", ""),
                    "fault_time": fault_time,
                    "expected_time": expected_time,
                    "event_source": str(
                        data.get("event_source")
                        or cache_fields.get("event_source")
                        or payload_fields.get("event_source")
                        or ""
                    ),
                    "device": str(data.get("device") or cache_fields.get("device") or sections.get("device") or ""),
                    "cabinet": str(data.get("cabinet") or cache_fields.get("cabinet") or sections.get("cabinet") or ""),
                    "quantity": str(data.get("quantity") or cache_fields.get("quantity") or sections.get("quantity") or ""),
                    "can_update": not blocked,
                    "can_end": not blocked,
                    "block_reason": block_reason,
                    "upload_state": (
                        f"{origin_label} / 上传中"
                        if upload_busy
                        else (
                            f"{origin_label} / 已上传"
                            if record_id and not self._is_placeholder_record(data)
                            else f"{origin_label} / 未上传"
                        )
                    ),
                }
            )
        return items

    def enqueue_lan_maintenance_action(self, payload: dict):
        if getattr(self, "_closing", False):
            return {"ok": False, "error": "主程序正在关闭。"}
        if not isinstance(payload, dict):
            return {"ok": False, "error": "请求格式错误。"}
        self.lan_maintenance_action_received.emit(dict(payload))
        return {"ok": True}

    def _on_lan_maintenance_action_received(self, payload: dict):
        if not hasattr(self, "_lan_action_batch"):
            self._lan_action_batch = []
            self._lan_action_batch_scheduled = False
            self._lan_action_batch_processing = False
        self._lan_action_batch.append(dict(payload or {}))
        self._update_lan_action_batch_positions()
        if not getattr(self, "_lan_action_batch_scheduled", False):
            self._lan_action_batch_scheduled = True
            QTimer.singleShot(0, self._flush_lan_maintenance_action_batch)

    def _update_lan_action_batch_positions(self) -> None:
        batch = list(getattr(self, "_lan_action_batch", []) or [])
        total = len(batch)
        for index, payload in enumerate(batch, start=1):
            job_id = str((payload or {}).get("job_id") or "").strip()
            self._mark_lan_portal_job_progress(
                job_id,
                phase="qt_queued",
                qt_phase="queued",
                qt_queue_position=index,
                qt_queue_size=total,
                _persist=False,
            )

    def _flush_lan_maintenance_action_batch(self):
        if getattr(self, "_lan_action_batch_processing", False):
            return
        batch = getattr(self, "_lan_action_batch", []) or []
        if not batch:
            self._lan_action_batch_scheduled = False
            return
        payload = batch.pop(0)
        self._lan_action_batch = batch
        self._lan_action_batch_processing = True
        self._update_lan_action_batch_positions()
        cache_dirty = False
        job_id = str((payload or {}).get("job_id") or "").strip()
        self._mark_lan_portal_job_progress(
            job_id,
            phase="qt_displaying",
            qt_phase="displaying",
            qt_queue_position=0,
            qt_queue_size=len(batch),
        )
        result_active_item_id = ""
        if hasattr(self, "_begin_defer_active_cache_save"):
            self._begin_defer_active_cache_save()
        try:
            try:
                result = self._execute_lan_maintenance_action(payload or {})
                if isinstance(result, dict):
                    result_active_item_id = str(result.get("active_item_id") or "")
                cache_dirty = True
                if bool((payload or {}).get("ui_only")):
                    final_record_id = str(
                        (payload or {}).get("target_record_id")
                        or (payload or {}).get("record_id")
                        or ""
                    ).strip()
                    self._mark_lan_portal_job_result(
                        job_id,
                        success=True,
                        message=final_record_id,
                        record_id=final_record_id,
                        active_item_id=result_active_item_id,
                    )
            except Exception as exc:
                log_error(f"局域网维保动作执行失败: job_id={job_id}, error={exc}")
                self._mark_lan_portal_job_result(
                    job_id,
                    success=False,
                    message=str(exc),
                    record_id=str((payload or {}).get("record_id") or ""),
                )
            if cache_dirty:
                self._active_cache_save_deferred = True
        finally:
            if hasattr(self, "_end_defer_active_cache_save"):
                self._end_defer_active_cache_save()
            self._lan_action_batch_processing = False
        if cache_dirty and not hasattr(self, "_end_defer_active_cache_save"):
            try:
                self.request_active_cache_save()
            except Exception:
                pass
        if getattr(self, "_lan_action_batch", None):
            self._lan_action_batch_scheduled = True
            QTimer.singleShot(
                self._lan_qt_action_interval_ms(),
                self._flush_lan_maintenance_action_batch,
            )
        else:
            self._lan_action_batch_scheduled = False

    def _register_lan_portal_upload_job(
        self, job_id: str, record_id: str = "", active_item_id: str = ""
    ) -> None:
        job_id = str(job_id or "").strip()
        record_id = str(record_id or "").strip()
        active_item_id = str(active_item_id or "").strip()
        if not job_id:
            return
        if record_id:
            self._lan_portal_jobs_by_record_id[record_id] = job_id
        if active_item_id:
            self._lan_portal_jobs_by_active_item_id[active_item_id] = job_id

    def _peek_lan_portal_upload_job(
        self, record_id: str = "", active_item_id: str = ""
    ) -> str:
        record_id = str(record_id or "").strip()
        active_item_id = str(active_item_id or "").strip()
        if record_id:
            job_id = self._lan_portal_jobs_by_record_id.get(record_id, "")
            if job_id:
                return job_id
        if active_item_id:
            return self._lan_portal_jobs_by_active_item_id.get(active_item_id, "")
        return ""

    def _mark_lan_portal_job_progress(self, job_id: str, **patch) -> None:
        job_id = str(job_id or "").strip()
        if not job_id:
            return
        controller = getattr(self, "lan_template_portal_controller", None)
        if controller and hasattr(controller, "mark_job_progress"):
            try:
                controller.mark_job_progress(job_id, **patch)
            except Exception as exc:
                log_warning(f"局域网维保任务进度回写失败: job_id={job_id}, error={exc}")

    def _pop_lan_portal_upload_job(self, record_id: str = "", active_item_id: str = "") -> str:
        record_id = str(record_id or "").strip()
        active_item_id = str(active_item_id or "").strip()
        job_id = ""
        if record_id:
            job_id = self._lan_portal_jobs_by_record_id.pop(record_id, "")
        if not job_id and active_item_id:
            job_id = self._lan_portal_jobs_by_active_item_id.pop(active_item_id, "")
        if job_id:
            for rid, mapped in list(self._lan_portal_jobs_by_record_id.items()):
                if mapped == job_id:
                    self._lan_portal_jobs_by_record_id.pop(rid, None)
            for aid, mapped in list(self._lan_portal_jobs_by_active_item_id.items()):
                if mapped == job_id:
                    self._lan_portal_jobs_by_active_item_id.pop(aid, None)
        return job_id

    def _mark_lan_portal_job_result(
        self,
        job_id: str,
        *,
        success: bool,
        message: str = "",
        record_id: str = "",
        active_item_id: str = "",
    ) -> None:
        job_id = str(job_id or "").strip()
        if not job_id:
            return
        controller = getattr(self, "lan_template_portal_controller", None)
        if controller and hasattr(controller, "mark_job_upload_result"):
            try:
                controller.mark_job_upload_result(
                    job_id,
                    success=bool(success),
                    message=str(message or ""),
                    record_id=str(record_id or ""),
                    active_item_id=str(active_item_id or ""),
                )
            except Exception as exc:
                log_warning(f"局域网维保任务状态回写失败: job_id={job_id}, error={exc}")

    def _notify_lan_portal_upload_result(
        self,
        name: str,
        success: bool,
        msg: str,
        record_id: str = "",
        real_record_id: str = "",
    ) -> None:
        if name not in {"上传", "更新", "结束"}:
            return
        record_id = str(record_id or "").strip()
        real_record_id = str(real_record_id or "").strip()
        active_item_id = ""
        for candidate_id in (real_record_id, record_id):
            if not candidate_id:
                continue
            try:
                _, item = self._find_active_item_by_record_id(candidate_id)
                if item and self._is_valid_list_item(item):
                    data = item.data(Qt.ItemDataRole.UserRole) or {}
                    active_item_id = str(data.get("active_item_id") or "").strip()
                    if active_item_id:
                        break
            except Exception:
                continue
        job_id = ""
        for candidate_id in (record_id, real_record_id):
            if candidate_id:
                job_id = self._pop_lan_portal_upload_job(record_id=candidate_id)
                if job_id:
                    break
        if not job_id:
            if active_item_id:
                job_id = self._pop_lan_portal_upload_job(active_item_id=active_item_id)
        if not job_id:
            log_warning(
                "局域网维保任务状态回写跳过: 未找到任务映射 "
                f"name={name} record_id={record_id} real_record_id={real_record_id}"
            )
            return
        if success and name == "上传" and not active_item_id:
            self._queue_lan_portal_materialization(
                job_id,
                placeholder_record_id=record_id,
                real_record_id=real_record_id,
            )
        else:
            self._pop_deferred_lan_portal_start(job_id)
        final_record_id = str(real_record_id or record_id or "").strip()
        self._mark_lan_portal_job_result(
            job_id,
            success=bool(success),
            message=str(msg or ""),
            record_id=final_record_id,
            active_item_id=active_item_id,
        )
        log_info(
            "局域网维保任务状态已回写: "
            f"job_id={job_id} success={bool(success)} record_id={final_record_id}"
        )

    def _find_lan_maintenance_duplicate_start(
        self,
        source_record_id: str = "",
        title: str = "",
        notice_type: str = "维保通告",
        reason: str = "",
    ) -> dict | None:
        source_record_id = str(source_record_id or "").strip()
        normalized_title = re.sub(r"\s+", "", str(title or ""))
        normalized_reason = re.sub(r"\s+", "", str(reason or ""))
        notice_type = str(notice_type or "维保通告").strip()
        try:
            store = self._active_notice_store()
        except Exception:
            store = None
        if source_record_id and store is not None:
            try:
                source_candidates = store.candidates_by_source_record_id(source_record_id)
            except Exception:
                source_candidates = []
            for _list_widget, _item, data in source_candidates:
                if not isinstance(data, dict):
                    continue
                if str(data.get("notice_type") or "").strip() != notice_type:
                    continue
                text = str(data.get("text") or "")
                info = extract_event_info(text) or {}
                if str(info.get("status") or "").strip() != "结束":
                    return data
        try:
            active_entries = store.entries() if store is not None else []
        except Exception:
            active_entries = []
        for _list_widget, _item, data in active_entries:
            if not isinstance(data, dict):
                continue
            if str(data.get("notice_type") or "").strip() != notice_type:
                continue
            text = str(data.get("text") or "")
            info = extract_event_info(text) or {}
            if str(info.get("status") or "").strip() == "结束":
                continue
            if source_record_id and str(data.get("source_record_id") or "") == source_record_id:
                return data
            if source_record_id and data.get("source_record_id"):
                continue
            if normalized_title:
                sections = self._lan_notice_sections(text)
                current_title = re.sub(
                    r"\s+", "", str(info.get("title") or sections["title"] or "")
                )
                current_reason = re.sub(r"\s+", "", str(info.get("reason") or sections["reason"] or ""))
                if (
                    current_title == normalized_title
                    and (
                        notice_type != "维保通告"
                        or not normalized_reason
                        or current_reason == normalized_reason
                    )
                ):
                    return data
        return None

    def _apply_lan_portal_ui_only_action(
        self,
        *,
        payload: dict,
        action: str,
        text: str,
        info: dict,
        notice_type: str,
        work_type: str,
        buildings: list[str],
        specialty: str,
        level: str,
    ) -> None:
        time_str = info.get("time_str") or ""
        source_record_id = str(
            payload.get("source_record_id") or payload.get("record_id") or ""
        ).strip()
        target_record_id = str(
            payload.get("target_record_id") or payload.get("record_id") or ""
        ).strip()
        base_data = {
            "record_id": target_record_id,
            "text": info.get("content") or text,
            "notice_type": notice_type,
            "time_str": time_str,
            "buildings": buildings,
            "specialty": specialty,
            "level": level,
            "maintenance_cycle": str(payload.get("maintenance_cycle") or ""),
            "_has_unuploaded_changes": False,
            "_pending_upload_hash": None,
            "_upload_in_progress": False,
            "_is_placeholder_record": False,
                "source_record_id": source_record_id,
            "lan_source_app_token": str(payload.get("source_app_token") or ""),
            "lan_source_table_id": str(payload.get("source_table_id") or ""),
            "lan_work_type": work_type,
            "lan_created_from_portal": True,
            "lan_zhihang_record_id": str(payload.get("zhihang_record_id") or ""),
            "lan_zhihang_title": str(payload.get("zhihang_title") or ""),
            "lan_zhihang_progress": str(payload.get("zhihang_progress") or ""),
            "device": str(payload.get("device") or ""),
            "cabinet": str(payload.get("cabinet") or ""),
            "quantity": str(payload.get("quantity") or ""),
        }
        self._ensure_payload_for_data(base_data)
        active_item_id = str(payload.get("active_item_id") or "").strip()
        list_widget = None
        item = None
        if active_item_id:
            list_widget, item = self._find_active_item_by_active_item_id(active_item_id)
        if (not item or not self._is_valid_list_item(item)) and target_record_id:
            list_widget, item = self._find_active_item_by_record_id(target_record_id)
        if action == "start":
            if item and self._is_valid_list_item(item):
                committed = self._commit_active_record(
                    {**dict(item.data(Qt.ItemDataRole.UserRole) or {}), **base_data},
                    refresh_detail=False,
                    rebuild_widget=True,
                    list_widget=list_widget,
                    item=item,
                ) or base_data
            else:
                item, _widget = self.add_active_item(base_data)
                if not item or not self._is_valid_list_item(item):
                    raise RuntimeError("Qt 主界面创建门户条目失败。")
                committed = item.data(Qt.ItemDataRole.UserRole) or base_data
            self.request_active_cache_save()
            return {"active_item_id": str((committed or {}).get("active_item_id") or "")}

        if (
            (not item or not self._is_valid_list_item(item))
            and target_record_id
        ):
            item, _widget = self.add_active_item(base_data)
            if item and self._is_valid_list_item(item):
                list_widget = item.listWidget()
        if not item or not self._is_valid_list_item(item):
            raise RuntimeError("Qt 主界面未找到待更新条目。")
        current = dict(item.data(Qt.ItemDataRole.UserRole) or {})
        current.update(base_data)
        committed = self._commit_active_record(
            current,
            refresh_detail=False,
            rebuild_widget=True,
            list_widget=list_widget,
            item=item,
        ) or current
        if action == "end":
            self._do_move_to_history(item, committed, track_rollback=False)
        else:
            self.request_active_cache_save()
        return {"active_item_id": str((committed or {}).get("active_item_id") or active_item_id)}

    def _execute_lan_maintenance_action(self, payload: dict):
        job_id = str(payload.get("job_id") or "").strip()
        action = str(payload.get("action") or "").strip().lower()
        text = str(payload.get("text") or "").strip()
        if action not in {"start", "update", "end"}:
            raise RuntimeError("动作必须是 start/update/end。")
        if not text:
            raise RuntimeError("通告文本为空。")
        info = extract_event_info(text) or {}
        notice_type = str(info.get("notice_type") or "").strip()
        work_type = self._lan_work_type_for_notice_type(notice_type)
        if not work_type:
            raise RuntimeError("只能处理非事件类通告。")
        response_time = str(payload.get("response_time") or "").strip()
        building = str(payload.get("building") or "").strip()
        specialty = str(payload.get("specialty") or "").strip()
        payload_building_codes = [
            str(code or "").strip().upper()
            for code in (payload.get("building_codes") or [])
            if str(code or "").strip()
        ]
        if payload_building_codes:
            buildings = [
                "110站" if code == "110" else f"{code}楼"
                for code in payload_building_codes
            ]
        else:
            buildings = self._normalize_buildings_value([building])
        if not buildings:
            buildings = [building] if building else []
        level = str(payload.get("level") or info.get("level") or "").strip()

        if bool(payload.get("ui_only")):
            return self._apply_lan_portal_ui_only_action(
                payload=payload,
                action=action,
                text=text,
                info=info,
                notice_type=notice_type,
                work_type=work_type,
                buildings=buildings,
                specialty=specialty,
                level=level,
            )
            return

        if action == "start":
            duplicate = self._find_lan_maintenance_duplicate_start(
                str(payload.get("record_id") or ""),
                str(payload.get("title") or ""),
                notice_type,
                str(payload.get("reason") or info.get("reason") or self._lan_notice_sections(text)["reason"] or ""),
            )
            if duplicate:
                duplicate_id = str(duplicate.get("record_id") or "").strip()
                if self._is_placeholder_record(duplicate):
                    raise RuntimeError("该通告已在主界面发起，开始上传未完成。")
                raise RuntimeError(f"该通告已存在进行中记录: {duplicate_id}")
            placeholder_id = f"local_{uuid.uuid4().hex}"
            data = {
                "record_id": placeholder_id,
                "_is_placeholder_record": True,
                "text": info.get("content") or text,
                "notice_type": notice_type,
                "time_str": info.get("time_str") or "",
                "buildings": buildings,
                "specialty": specialty,
                "level": level,
                "maintenance_cycle": str(payload.get("maintenance_cycle") or ""),
                "_has_unuploaded_changes": False,
                "_pending_upload_hash": None,
                "_upload_in_progress": False,
                "source_record_id": str(payload.get("source_record_id") or ""),
                "lan_source_app_token": str(payload.get("source_app_token") or ""),
                "lan_source_table_id": str(payload.get("source_table_id") or ""),
                "lan_work_type": work_type,
                "lan_created_from_portal": True,
                "lan_zhihang_record_id": str(payload.get("zhihang_record_id") or ""),
                "lan_zhihang_title": str(payload.get("zhihang_title") or ""),
                "lan_zhihang_progress": str(payload.get("zhihang_progress") or ""),
                "device": str(payload.get("device") or ""),
                "cabinet": str(payload.get("cabinet") or ""),
                "quantity": str(payload.get("quantity") or ""),
            }
            self._ensure_payload_for_data(data)
            active_item_id = ""
            committed = data
            if self._should_defer_lan_portal_start_item(work_type):
                self._remember_deferred_lan_portal_start(job_id, data)
            else:
                item, _ = self.add_active_item(data)
                if not item:
                    raise RuntimeError("主界面创建通告条目失败。")
                committed = item.data(Qt.ItemDataRole.UserRole) or data
                active_item_id = str(committed.get("active_item_id") or "")
            self._register_lan_portal_upload_job(job_id, placeholder_id, active_item_id)
            self.do_feishu_upload(
                committed,
                None,
                "upload",
                response_time=response_time,
                buildings=buildings,
                specialty=specialty,
                change_level=level if work_type == "change" else "",
                robot_group_choice="auto",
            )
            return

        active_item_id = str(payload.get("active_item_id") or "").strip()
        target_record_id = canonical_target_record_id(payload)
        list_widget, item = self._find_active_item_by_active_item_id(active_item_id)
        if (
            (not item or not self._is_valid_list_item(item))
            and work_type in {"maintenance", "change", "repair", "power", "polling", "adjust"}
            and target_record_id
        ):
            list_widget, item = self._find_active_item_by_record_id(target_record_id)
            if item and self._is_valid_list_item(item):
                data = item.data(Qt.ItemDataRole.UserRole) or {}
                active_item_id = str(data.get("active_item_id") or active_item_id)
            else:
                item = None
                list_widget = None
        if (
            (not item or not self._is_valid_list_item(item))
            and work_type in {"maintenance", "change", "repair", "power", "polling", "adjust"}
            and target_record_id
        ):
            data = {
                "record_id": target_record_id,
                "target_record_id": target_record_id,
                "text": info.get("content") or text,
                "notice_type": notice_type,
                "time_str": info.get("time_str") or "",
                "buildings": buildings,
                "specialty": specialty,
                "level": level,
                "maintenance_cycle": str(payload.get("maintenance_cycle") or ""),
                "_has_unuploaded_changes": False,
                "_pending_upload_hash": None,
                "_upload_in_progress": False,
                "source_record_id": str(payload.get("source_record_id") or ""),
                "lan_source_app_token": str(payload.get("source_app_token") or ""),
                "lan_source_table_id": str(payload.get("source_table_id") or ""),
                "lan_work_type": work_type,
                "lan_created_from_portal": True,
                "lan_zhihang_record_id": str(payload.get("zhihang_record_id") or ""),
                "lan_zhihang_title": str(payload.get("zhihang_title") or ""),
                "lan_zhihang_progress": str(payload.get("zhihang_progress") or ""),
                "device": str(payload.get("device") or ""),
                "cabinet": str(payload.get("cabinet") or ""),
                "quantity": str(payload.get("quantity") or ""),
            }
            self._ensure_payload_for_data(data)
            item, _ = self.add_active_item(data)
            if item and self._is_valid_list_item(item):
                data = item.data(Qt.ItemDataRole.UserRole) or data
                active_item_id = str(data.get("active_item_id") or active_item_id)
                list_widget, item = self._find_active_item_by_active_item_id(
                    active_item_id
                )
        if not item or not self._is_valid_list_item(item):
            raise RuntimeError("未找到主界面进行中的通告条目。")
        data = dict(item.data(Qt.ItemDataRole.UserRole) or {})
        if str(data.get("notice_type") or "").strip() != notice_type:
            raise RuntimeError("请求通告类型与主界面当前条目不一致。")
        if self._is_placeholder_record(data):
            raise RuntimeError("开始上传未完成，暂不能更新/结束。")
        if self._is_record_binding_conflicted(data):
            raise RuntimeError(self._record_binding_error_text(data))
        if self._is_routing_conflicted(data):
            raise RuntimeError(self._routing_error_text(data))
        record_id = canonical_target_record_id(data) or str(data.get("record_id") or "").strip()
        if not record_id:
            raise RuntimeError("该条目缺少真实 record_id。")
        if target_record_id and target_record_id != record_id:
            raise RuntimeError("请求的多维记录 ID 与主界面当前条目不一致。")
        source_record_id = str(payload.get("source_record_id") or "").strip()
        if source_record_id and data.get("source_record_id") not in (None, "", source_record_id):
            raise RuntimeError("请求的计划记录 ID 与主界面当前条目不一致。")
        if bool(data.get("_upload_in_progress")) or self._has_pending_upload(record_id):
            raise RuntimeError("该条目正在上传，请等待完成后再操作。")
        current_info = extract_event_info(str(data.get("text") or "")) or {}
        current_status = str(current_info.get("status") or "").strip()
        if current_status == "结束":
            raise RuntimeError("该通告已结束，不能继续更新。")
        current_buildings = self._normalize_buildings_value(data.get("buildings"))
        if not current_buildings:
            current_buildings = self._infer_buildings_from_notice_text(
                str(data.get("text") or "")
            )
        requested_codes = self._lan_building_codes(buildings)
        current_codes = self._lan_building_codes(current_buildings)
        if requested_codes and current_codes and requested_codes != current_codes:
            raise RuntimeError("请求楼栋与主界面当前条目不一致。")
        data["text"] = info.get("content") or text
        data["record_id"] = record_id
        data["target_record_id"] = record_id
        data["notice_type"] = notice_type
        data["time_str"] = info.get("time_str") or data.get("time_str") or ""
        data["buildings"] = buildings
        if specialty:
            data["specialty"] = specialty
        if level:
            data["level"] = level
        if payload.get("maintenance_cycle"):
            data["maintenance_cycle"] = str(payload.get("maintenance_cycle") or "")
        data["lan_work_type"] = work_type
        if payload.get("source_record_id") and not data.get("source_record_id"):
            data["source_record_id"] = str(payload.get("source_record_id") or "")
        if payload.get("source_app_token") and not data.get("lan_source_app_token"):
            data["lan_source_app_token"] = str(payload.get("source_app_token") or "")
        if payload.get("source_table_id") and not data.get("lan_source_table_id"):
            data["lan_source_table_id"] = str(payload.get("source_table_id") or "")
        if payload.get("zhihang_record_id"):
            data["lan_zhihang_record_id"] = str(payload.get("zhihang_record_id") or "")
        if payload.get("zhihang_title"):
            data["lan_zhihang_title"] = str(payload.get("zhihang_title") or "")
        if payload.get("zhihang_progress"):
            data["lan_zhihang_progress"] = str(payload.get("zhihang_progress") or "")
        if "device" in payload:
            data["device"] = str(payload.get("device") or "")
        if "cabinet" in payload:
            data["cabinet"] = str(payload.get("cabinet") or "")
        if "quantity" in payload:
            data["quantity"] = str(payload.get("quantity") or "")
        data["_has_unuploaded_changes"] = False
        data["_pending_upload_hash"] = None
        data["_upload_in_progress"] = False
        committed = self._commit_active_record(
            data,
            refresh_detail=False,
            rebuild_widget=True,
            list_widget=list_widget,
            item=item,
        ) or data
        self.request_active_cache_save()
        self._register_lan_portal_upload_job(job_id, record_id, active_item_id)
        self.do_feishu_upload(
            committed,
            None,
            "end" if action == "end" else "update",
            response_time=response_time,
            buildings=buildings,
            specialty=specialty,
            change_level=level if work_type == "change" else "",
            robot_group_choice="auto",
        )

    def refresh_lan_template_portal_link(self):
        if hasattr(self, "lan_template_portal_btn"):
            controller = getattr(self, "lan_template_portal_controller", None)
            lan_urls = []
            if controller is not None and hasattr(controller, "get_lan_urls"):
                try:
                    lan_urls = list(controller.get_lan_urls() or [])
                except Exception:
                    lan_urls = []
            details = [f"本机：{self._build_lan_template_portal_url()}"]
            if lan_urls:
                details.append("局域网：" + "、".join(lan_urls))
            else:
                details.append("局域网：未识别到可用的本机局域网 IPv4 地址")
            self.lan_template_portal_btn.setToolTip(
                "打开通告工作台\n" + "\n".join(details)
            )

    def refresh_lan_template_portal_setting(self):
        host = str(
            getattr(config, "lan_template_portal_host", "0.0.0.0") or "0.0.0.0"
        ).strip()
        port = int(getattr(config, "lan_template_portal_port", 18766) or 18766)
        controller = getattr(self, "lan_template_portal_controller", None)
        if controller is None:
            self.lan_template_portal_url = self._build_lan_template_portal_url_from_config()
            self.refresh_lan_template_portal_link()
            return
        current_host = str(getattr(controller, "host", "") or "").strip()
        current_port = int(getattr(controller, "preferred_port", 0) or 0)
        if current_host == host and current_port == port:
            self.lan_template_portal_url = controller.get_url()
            self.refresh_lan_template_portal_link()
            return
        if getattr(self, "_lan_portal_restart_in_progress", False):
            self._lan_portal_restart_pending = True
            return
        self._lan_portal_restart_in_progress = True
        previous_url = controller.get_url()

        def restart():
            try:
                controller.stop()
                controller.host, controller.preferred_port = host, port
                return controller.start(), ""
            except Exception as exc:
                controller.host, controller.preferred_port = current_host, current_port
                try:
                    return controller.start(), str(exc)
                except Exception:
                    return previous_url, str(exc)

        def restarted(future):
            url, restart_error = future.result()

            def apply_result():
                self._lan_portal_restart_in_progress = False
                self.lan_template_portal_url = url
                self._bind_lan_template_portal_callbacks(controller)
                self.refresh_lan_template_portal_link()
                if restart_error:
                    log_error(f"局域网模板页面服务重启失败: {restart_error}")
                    self._show_info_message("局域网页面重启失败", f"请确认该 IP 属于本机网卡，或重启程序后再试。\n{restart_error}")
                else:
                    log_info(f"局域网模板页面服务已按设置重启: {url}")
                    if hasattr(self, "refresh_clipboard_backend_url"):
                        self.refresh_clipboard_backend_url()
                if getattr(self, "_lan_portal_restart_pending", False):
                    self._lan_portal_restart_pending = False
                    QTimer.singleShot(0, self.refresh_lan_template_portal_setting)

            self._enqueue_ui_mutation("portal_restart", apply_result)

        self._qt_backend_command_executor.submit(restart).add_done_callback(restarted)

    def _bind_lan_template_portal_callbacks(self, controller):
        callbacks = (
            ("set_notice_callback", self.enqueue_lan_template_notice),
            ("set_ongoing_callback", self.get_lan_maintenance_ongoing_notices),
            ("set_ongoing_delete_callback", self.delete_lan_ongoing_notice),
            ("set_maintenance_action_callback", self.enqueue_lan_maintenance_action),
            ("set_shell_event_callback", getattr(self, "handle_qt_shell_event", None)),
        )
        for name, callback in callbacks:
            if callback is not None and hasattr(controller, name):
                getattr(controller, name)(callback)

    def refresh_table_links(self):
        if not hasattr(self, "table_link_buttons"):
            return
        for btn, attr in self.table_link_buttons:
            table_id = getattr(config, attr, "")
            url = self._build_table_url(table_id)
            if url:
                btn.setToolTip(url)
            else:
                btn.setToolTip("未配置")

    def _enqueue_ui_mutation(self, tag: str, fn):
        if self._closing:
            return False
        tag = str(tag or "unknown")
        priority_tags = {"active_upsert", "active_delete", "clipboard_projection"}
        target_queue = self._ui_mutation_queue
        if tag in priority_tags:
            target_queue = getattr(self, "_ui_priority_mutation_queue", target_queue)
        try:
            target_queue.put_nowait((tag, fn, time.time()))
            self._wake_ui_mutations()
            return True
        except queue.Full:
            self._ui_mutation_drop_count = (
                int(getattr(self, "_ui_mutation_drop_count", 0) or 0) + 1
            )
            if tag in {"record_binding_validation", "today_in_progress_sync"}:
                return False
            try:
                target_queue.put((tag, fn, time.time()), timeout=0.05)
                self._wake_ui_mutations()
                return True
            except Exception:
                if tag in priority_tags:
                    log_warning(f"Qt 实时 UI 变更队列已满，等待后端重试: tag={tag}")
                return False
        except Exception:
            return False

    def _drain_ui_mutations(self):
        if self._closing or self._ui_update_in_progress:
            return
        backlog = self._ui_mutation_queue.qsize() + getattr(
            self, "_ui_priority_mutation_queue", self._ui_mutation_queue
        ).qsize()
        max_count = min(
            max(1, int(self._ui_mutation_max_per_tick or 1)),
            max(1, backlog),
        )
        tick_started = time.perf_counter()
        tick_budget_ms = max(4.0, float(getattr(self, "_ui_mutation_budget_ms", 8.0) or 8.0))
        self._ui_update_in_progress = True
        try:
            for _ in range(max_count):
                if (time.perf_counter() - tick_started) * 1000.0 >= tick_budget_ms:
                    break
                source_queue = getattr(
                    self,
                    "_ui_priority_mutation_queue",
                    self._ui_mutation_queue,
                )
                try:
                    tag, fn, _ = source_queue.get_nowait()
                except queue.Empty:
                    source_queue = self._ui_mutation_queue
                    try:
                        tag, fn, _ = source_queue.get_nowait()
                    except queue.Empty:
                        break
                try:
                    self._set_last_ui_op(f"ui_mutation:{tag}")
                    started = time.perf_counter()
                    fn()
                    elapsed_ms = (time.perf_counter() - started) * 1000.0
                    if elapsed_ms >= float(getattr(self, "_ui_slow_threshold_ms", 120.0)):
                        self._record_slow_ui_operation(f"ui_mutation:{tag}", elapsed_ms)
                except Exception as exc:
                    log_error(f"UI变更执行失败({tag}): {exc}")
                finally:
                    try:
                        source_queue.task_done()
                    except Exception:
                        pass
        finally:
            self._ui_update_in_progress = False
        if not self._ui_priority_mutation_queue.empty() or not self._ui_mutation_queue.empty():
            self._wake_ui_mutations()

    def _wake_ui_mutations(self):
        signal = getattr(self, "ui_mutation_wakeup", None)
        if signal is not None and callable(getattr(signal, "emit", None)):
            signal.emit()

    def _wake_ui_signals(self):
        signal = getattr(self, "ui_signal_wakeup", None)
        if signal is not None and callable(getattr(signal, "emit", None)):
            signal.emit()

    def _post_request_finished(
        self, name, success, msg, record_id, operation_id=""
    ):
        item = (name, bool(success), msg, record_id, str(operation_id or ""))
        try:
            self._ui_signal_queue.put_nowait(item)
            self._wake_ui_signals()
            return
        except queue.Full:
            self._ui_signal_drop_count = (
                int(getattr(self, "_ui_signal_drop_count", 0) or 0) + 1
            )
            try:
                if QThread.currentThread() == self.thread():
                    self.request_finished.emit(*item)
                    return
            except Exception:
                pass
            try:
                self._ui_signal_queue.put(item, timeout=0.25)
                self._wake_ui_signals()
                return
            except queue.Full:
                pass
            except Exception:
                pass
            try:
                self.request_finished.emit(*item)
                log_warning(
                    "UI完成信号队列已满，已直接投递完成信号: "
                    f"name={name}, record_id={record_id}"
                )
                return
            except Exception as exc:
                log_error(
                    "UI完成信号投递失败，上传状态可能延迟恢复: "
                    f"name={name}, record_id={record_id}, error={exc}"
                )
        except Exception as exc:
            log_error(
                "UI完成信号入队失败，上传状态可能延迟恢复: "
                f"name={name}, record_id={record_id}, error={exc}"
            )

    def _drain_ui_signal_queue(self):
        if self._closing or self._ui_update_in_progress:
            return
        max_count = max(1, int(self._ui_signal_max_per_tick or 1))
        for _ in range(max_count):
            try:
                item = self._ui_signal_queue.get_nowait()
            except queue.Empty:
                break
            try:
                if len(item) == 4:
                    name, success, msg, record_id = item
                    operation_id = ""
                else:
                    name, success, msg, record_id, operation_id = item
            except Exception:
                continue
            try:
                started = time.perf_counter()
                self.request_finished.emit(
                    name, success, msg, record_id, operation_id
                )
                elapsed_ms = (time.perf_counter() - started) * 1000.0
                if elapsed_ms >= float(getattr(self, "_ui_slow_threshold_ms", 120.0)):
                    self._record_slow_ui_operation(f"ui_signal:{name}", elapsed_ms)
            except Exception:
                pass
        if not self._ui_signal_queue.empty():
            self._wake_ui_signals()
