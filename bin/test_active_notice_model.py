import os
import sys
import time
import unittest
from unittest.mock import patch

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from PyQt6.QtCore import QEvent, QPointF, QRect, Qt
from PyQt6.QtGui import QMouseEvent
from PyQt6.QtWidgets import QApplication, QListWidget, QListWidgetItem, QStyleOptionViewItem


current_dir = os.path.dirname(os.path.abspath(__file__))
sys.path.append(current_dir)

from upload_event_module.ui.active_notice_model import (
    ActiveNoticeListRoute,
    ActiveNoticeModel,
    ActiveNoticeModelItem,
)
from upload_event_module.ui.active_notice_delegate import ActiveNoticeDelegate
from upload_event_module.ui.display_state import (
    build_notice_display_snapshot,
    persistent_active_item_data,
)
from upload_event_module.ui.main_window_cache import ActiveCacheMixin
from upload_event_module.ui.main_window_records import MainWindowRecordsMixin
from upload_event_module.ui.main_window_runtime import MainWindowRuntimeMixin
from upload_event_module.ui.main_window_workflow import MainWindowWorkflowMixin


class _RecordsFlagHarness(MainWindowRecordsMixin):
    def __init__(self, model_view_visible=False):
        self._model_view_visible = model_view_visible

    def _active_model_view_visible(self):
        return self._model_view_visible


class _AddItemHarness(MainWindowRecordsMixin):
    def __init__(self, model_view_visible=True):
        self._model_view_visible = model_view_visible
        if model_view_visible:
            self.list_active_event = ActiveNoticeListRoute("event")
            self.list_active_other = ActiveNoticeListRoute("other")
        else:
            self.list_active_event = QListWidget()
            self.list_active_other = QListWidget()
        self._delete_interaction_enabled = True
        self.scheduled = []

    def _active_model_view_visible(self):
        return self._model_view_visible

    def _ensure_active_item_identity(self, data):
        data = dict(data or {})
        data.setdefault("active_item_id", "aid-test")
        data.setdefault("target_record_id", "rid-test")
        data.setdefault("record_id", data["target_record_id"])
        return data

    def _ensure_payload_for_data(self, data, *_args, **_kwargs):
        return data

    @staticmethod
    def _build_clipboard_entry(text):
        return {"content": str(text or "")}

    def _schedule_today_in_progress_sync(self, data):
        self.scheduled.append("today")

    def _schedule_record_binding_validation(self, data):
        self.scheduled.append("binding")

    def _schedule_active_route_reconcile(self, data=None, **_kwargs):
        self.scheduled.append("route")


class _ActiveCacheHarness(ActiveCacheMixin, _AddItemHarness):
    pass


class _TodayProgressController:
    def __init__(self):
        self.calls = []

    def submit_qt_command(self, command, payload):
        self.calls.append((command, dict(payload or {})))
        return {"ok": True, "message": ""}


class _TodayProgressHarness(_AddItemHarness):
    def __init__(self):
        super().__init__(model_view_visible=True)
        self.cache_store = None
        self.lan_template_portal_controller = _TodayProgressController()
        self._today_in_progress_pending_record_ids = set()
        self._today_in_progress_synced_record_ids = set()
        self.messages = []

    def _enqueue_ui_mutation(self, _label, func):
        func()

    def _build_clipboard_entry(self, raw_text):
        return {"content": raw_text}

    def _ensure_payload_for_data(self, data, entry=None):
        return dict(entry or {"content": data.get("text", "")})

    def _maybe_update_detail_dialog(self, *args, **kwargs):
        return None

    def show_message(self, message):
        self.messages.append(str(message))


class _RenameCacheStore:
    def __init__(self):
        self.renamed = []

    def rename_record_id(self, old_id, new_id):
        self.renamed.append((old_id, new_id))


class _CommitCacheStore:
    def __init__(self):
        self.upserts = []

    def upsert_record(self, data):
        self.upserts.append(dict(data or {}))
        return True


class _ReplaceRecordIdHarness(MainWindowWorkflowMixin, MainWindowRecordsMixin):
    def __init__(self):
        self.list_active_event = QListWidget()
        self.list_active_other = QListWidget()
        self.pending_replace_by_record_id = {"placeholder-1": {"x": 1}}
        self.pending_upload_rollback_by_record_id = {}
        self.pending_end_rollback_by_record_id = {}
        self.pending_new_by_record_id = {}
        self.pending_update_after_upload = {}
        self.pending_action_types = {}
        self.pending_action_record_ids = {"placeholder-1"}
        self._today_in_progress_pending_record_ids = set()
        self._today_in_progress_synced_record_ids = set()
        self._record_binding_validation_pending_ids = set()
        self._record_binding_validated_ids = set()
        self._lan_portal_jobs_by_record_id = {}
        self._payload_alias = {}
        self._payload_store = {}
        self._pending_force_uploads = [{"record_id": "placeholder-1"}]
        self.current_screenshot_record_id = "placeholder-1"
        self.cache_store = _RenameCacheStore()
        self.detail_dialog = None

    def _active_model_view_visible(self):
        return False

    def _upsert_active_notice_model_item(self, *_args, **_kwargs):
        return None

    def _rebuild_active_item_widget(self, *_args, **_kwargs):
        return None

    def _should_defer_ui_refresh(self):
        return False

    def _mark_cache_refresh_needed(self):
        return None


class _RuntimeOngoingStore:
    def __init__(self, records):
        self._records = records

    def entries(self):
        return [(None, None, record) for record in self._records]


class _RuntimeCacheStore:
    def __init__(self, fields_by_record_id):
        self._fields_by_record_id = fields_by_record_id

    def get_record_fields(self, record_id="", active_item_id="", fields=None):
        raise AssertionError("进行中快照不得在 Qt 线程读取 SQLite")

    def get_cached_record_fields(self, record_id="", active_item_id="", fields=None):
        values = dict(self._fields_by_record_id.get(record_id, {}) or {})
        if not fields:
            return values
        return {key: values[key] for key in fields if key in values}


class _RuntimeOngoingHarness(MainWindowRuntimeMixin):
    def __init__(self, records, cache_fields=None):
        self._records = records
        self.cache_store = _RuntimeCacheStore(cache_fields or {})
        self._payload_store = {}

        self._payload_alias = {}

    def _active_notice_store(self):
        return _RuntimeOngoingStore(self._records)

    @staticmethod
    def _extract_section_text(text, labels):
        return MainWindowRecordsMixin._extract_section_text(text, labels)

    @staticmethod
    def _normalize_buildings_value(value):
        return MainWindowRecordsMixin._normalize_buildings_value(value)

    @classmethod
    def _infer_buildings_from_notice_text(cls, text):
        return MainWindowRecordsMixin._infer_buildings_from_notice_text(text)

    @staticmethod
    def _is_placeholder_record(_data):
        return False

    @staticmethod
    def _has_pending_upload(_record_id):
        return False

    @staticmethod
    def _is_record_binding_conflicted(_data):
        return False

    @staticmethod
    def _is_routing_conflicted(_data):
        return False

    @staticmethod
    def _record_binding_error_text(_data):
        return ""

    @staticmethod
    def _routing_error_text(_data):
        return ""


class _QtDeleteOperationHarness(MainWindowRuntimeMixin):
    def __init__(self):
        self.item = QListWidgetItem()
        self.item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "active-delete-operation",
                "record_id": "rec-delete-operation",
                "target_record_id": "rec-delete-operation",
                "operation_id": "upload-operation-must-not-be-reused",
                "notice_type": "维保通告",
                "work_type": "maintenance",
                "buildings": ["A"],
                "text": "【维保通告】状态：开始\n【名称】A楼删除幂等测试",
            },
        )
        self.lan_template_portal_controller = _TodayProgressController()
        self.command_results = [
            {"ok": False, "message": "temporary failure"},
            {"ok": True, "message": "deleted"},
        ]
        self.submitted_payloads = []
        self.removed = False
        self.cache_save_requests = 0
        self._today_in_progress_pending_record_ids = set()
        self._today_in_progress_synced_record_ids = set()
        self.pending_new_by_record_id = {}
        self.pending_replace_by_record_id = {}
        self.pending_update_after_upload = {}
        self.pending_action_record_ids = set()
        self.pending_action_types = {}

    @staticmethod
    def _is_screenshot_dialog_active():
        return False

    @staticmethod
    def _recover_stale_upload_states():
        return {}

    def _find_lan_ongoing_item_for_payload(self, _payload):
        return None, self.item

    @staticmethod
    def _is_valid_list_item(item):
        return item is not None

    @staticmethod
    def _normalize_buildings_value(value):
        return list(value or [])

    @staticmethod
    def _infer_buildings_from_notice_text(_text):
        return []

    @staticmethod
    def _lan_scope_matches(_scope, _buildings):
        return True

    @staticmethod
    def _has_pending_upload(_record_id):
        return False

    def _submit_qt_command(self, command, payload, *, timeout=120.0):
        self.submitted_payloads.append(
            {"command": command, "payload": dict(payload), "timeout": timeout}
        )
        return self.command_results.pop(0)

    @staticmethod
    def _clear_upload_queue(_record_id):
        return None

    def _remove_active_item_widget_only(self, _list_widget, _item):
        self.removed = True

    def request_active_cache_save(self, *_args, **_kwargs):
        self.cache_save_requests += 1


class _ActiveCacheScheduleHarness(ActiveCacheMixin):
    def __init__(self):
        self._is_restoring_cache = False
        self._active_cache_dirty = False
        self._active_cache_full_replace_enabled = False
        self._defer_active_cache_save_count = 0
        self.save_calls = 0

    def save_active_cache(self):
        self.save_calls += 1


class _RuntimeActiveUpsertHarness(MainWindowRuntimeMixin, MainWindowRecordsMixin):
    def __init__(self, record):
        self.list_active_event = ActiveNoticeListRoute("event")
        self.list_active_other = ActiveNoticeListRoute("other")
        self._active_notice_event_model = ActiveNoticeModel()
        self._active_notice_other_model = ActiveNoticeModel()
        self._active_notice_event_model.replace_records([dict(record)])
        self.cache_store = None
        self.detail_dialog = None

    @staticmethod
    def _active_model_view_visible():
        return True

    @staticmethod
    def _maybe_update_detail_dialog(*_args, **_kwargs):
        return None


class ActiveNoticeRouteIdentityTests(unittest.TestCase):
    def setUp(self):
        self.harness = _RecordsFlagHarness()

    def _match_key(self, text):
        _, key = self.harness._build_match_identity(text=text)
        return key

    def test_repair_same_title_different_faults_do_not_conflict(self):
        first = (
            "【设备检修】状态：开始\n"
            "【标题】EA118_C01机房C楼C-345-HVDC-112、C-345-HVDC-2通信中断检修\n"
            "【地点】C-345配电室\n"
            "【发现故障时间】2026-06-18 09:30\n"
            "【期望完成时间】2026-06-18 18:30\n"
            "【维修设备】C-345-HVDC-112\n"
            "【维修故障】C-345-HVDC-112通讯中断\n"
            "【故障现象】C-345-HVDC-112通讯中断\n"
            "【故障原因】AU采集器串口故障\n"
            "【完成情况】准备工作已完成"
        )
        second = (
            "【设备检修】状态：开始\n"
            "【标题】EA118_C01机房C楼C-345-HVDC-112、C-345-HVDC-2通信中断检修\n"
            "【地点】C-345配电室\n"
            "【发现故障时间】2026-06-18 09:30\n"
            "【期望完成时间】2026-06-18 18:30\n"
            "【维修设备】C-345-HVDC-2\n"
            "【维修故障】C-345-HVDC-2通讯中断\n"
            "【故障现象】C-345-HVDC-2通讯中断\n"
            "【故障原因】AU采集器串口故障\n"
            "【完成情况】准备工作已完成"
        )

        self.assertNotEqual(self._match_key(first), self._match_key(second))

    def test_repair_progress_only_change_keeps_same_route(self):
        base = (
            "【设备检修】状态：开始\n"
            "【标题】EA118_C01机房C楼C-345-HVDC-112通信中断检修\n"
            "【地点】C-345配电室\n"
            "【发现故障时间】2026-06-18 09:30\n"
            "【期望完成时间】2026-06-18 18:30\n"
            "【维修设备】C-345-HVDC-112\n"
            "【维修故障】C-345-HVDC-112通讯中断\n"
            "【故障现象】C-345-HVDC-112通讯中断\n"
            "【故障原因】AU采集器串口故障\n"
            "【完成情况】准备工作已完成"
        )
        updated = base.replace("准备工作已完成", "现场正在更换串口")

        self.assertEqual(self._match_key(base), self._match_key(updated))

    def test_maintenance_reason_or_time_change_is_distinct(self):
        base = (
            "【维保通告】状态：开始\n"
            "【名称】EA118机房C楼交直流列头柜及PDU维护\n"
            "【时间】2026-06-18 09:30~2026-06-18 18:30\n"
            "【位置】C楼\n"
            "【内容】按计划对C栋直流列头柜及PDU季度维护\n"
            "【原因】按计划对C栋直流列头柜及PDU季度维护，保证供电正常\n"
            "【进度】准备工作已完成"
        )
        monthly = base.replace("季度维护", "月度维护")
        shifted = base.replace("09:30", "10:30")
        progress = base.replace("准备工作已完成", "人员已到场")

        self.assertNotEqual(self._match_key(base), self._match_key(monthly))
        self.assertNotEqual(self._match_key(base), self._match_key(shifted))
        self.assertEqual(self._match_key(base), self._match_key(progress))


class ActiveNoticeModelTests(unittest.TestCase):
    def test_event_draft_header_wins_over_previous_unconfirmed_queue_action(self):
        record = {
            "notice_type": "事件通告", "record_id": "recB221",
            "_is_placeholder_record": False, "_has_unuploaded_changes": True,
            "_queued_after_upload": True, "_queued_upload_requested": False,
        }
        for header, stale, action, label in (
            ("状态：结束", "update", "end", "结束"),
            ("状态：更新", "end", "update", "更新"),
        ):
            draft = dict(record, _queued_action=stale,
                         text=f"【事件通告】{header}\n【标题】B楼I3级事件通报\n【进展】排查结束")
            self.assertEqual(ActiveNoticeModel.action_for_record(draft), action)
            self.assertEqual(ActiveNoticeModel.action_label_for_record(draft), label)
            draft["_queued_upload_requested"] = True
            self.assertEqual(ActiveNoticeModel.action_for_record(draft), "")

    def test_textless_bound_event_uses_structured_fields_for_display(self):
        normalized = persistent_active_item_data(
            {
                "active_item_id": "target-event-rec-display",
                "target_record_id": "rec-event-display",
                "record_id": "rec-event-display",
                "notice_type": "事件通告",
                "work_type": "event",
                "status": "开始",
                "title": "A楼空调压差过大告警",
                "event_source": "巡检发现",
                "start_time": "2026-08-11T11:05",
                "content": "巡检发现A楼空调压差过大",
                "text": "",
                "_is_placeholder_record": False,
            }
        )
        snapshot = build_notice_display_snapshot(normalized)

        self.assertIn("【事件通告】状态：更新", normalized["text"])
        self.assertIn("【标题】A楼空调压差过大告警", normalized["text"])
        self.assertIn("【时间】2026-08-11 11:05", normalized["text"])
        self.assertNotIn("rec-event-display", normalized["text"])
        self.assertEqual(snapshot["title"], "A楼空调压差过大告警")

    @classmethod
    def setUpClass(cls):
        cls._app = QApplication.instance() or QApplication([])

    def test_replace_and_roles(self):
        model = ActiveNoticeModel()
        model.replace_records(
            [
                {
                    "active_item_id": "aid-1",
                    "record_id": "rid-1",
                    "target_record_id": "rid-1",
                    "notice_type": "维保通告",
                    "text": "【维保通告】状态：开始\n\n【标题】A楼维保",
                    "lan_created_from_portal": True,
                    "_has_unuploaded_changes": False,
                }
            ]
        )

        index = model.index(0, 0)

        self.assertEqual(model.rowCount(), 1)
        self.assertEqual(index.data(ActiveNoticeModel.RecordIdRole), "rid-1")
        self.assertEqual(index.data(ActiveNoticeModel.OriginRole), "portal")
        self.assertTrue(index.data(ActiveNoticeModel.UploadedRole))
        self.assertIn("A楼维保", index.data(Qt.ItemDataRole.DisplayRole))

    def test_roles_and_lookup_use_target_record_id(self):
        model = ActiveNoticeModel()
        model.replace_records(
            [
                {
                    "record_id": "src-old",
                    "source_record_id": "src-old",
                    "target_record_id": "target-real",
                    "notice_type": "变更通告",
                    "text": "【变更通告】状态：更新\n\n【名称】A楼变更",
                    "_is_placeholder_record": False,
                }
            ]
        )

        index = model.index(0, 0)

        self.assertEqual(index.data(ActiveNoticeModel.RecordIdRole), "target-real")
        self.assertEqual(model.row_for_record_id("target-real"), 0)
        self.assertEqual(model.row_for_record_id("src-old"), -1)
        self.assertEqual(model.row_for_source_record_id("src-old"), 0)

    def test_lookup_indexes_update_after_target_and_source_change(self):
        model = ActiveNoticeModel()
        model.replace_records(
            [
                {
                    "active_item_id": "aid-1",
                    "source_record_id": "source-old",
                    "target_record_id": "target-old",
                    "record_id": "target-old",
                    "notice_type": "变更通告",
                    "text": "【变更通告】状态：更新\n\n【名称】A楼变更",
                }
            ]
        )

        self.assertEqual(model.row_for_active_item_id("aid-1"), 0)
        self.assertEqual(model.row_for_source_record_id("source-old"), 0)
        self.assertEqual(model.row_for_record_id("target-old"), 0)

        model.upsert_record(
            {
                "active_item_id": "aid-1",
                "source_record_id": "source-new",
                "target_record_id": "target-new",
                "record_id": "target-new",
                "notice_type": "变更通告",
                "text": "【变更通告】状态：更新\n\n【名称】A楼变更",
            }
        )

        self.assertEqual(model.row_for_active_item_id("aid-1"), 0)
        self.assertEqual(model.row_for_source_record_id("source-new"), 0)
        self.assertEqual(model.row_for_record_id("target-new"), 0)
        self.assertEqual(model.row_for_source_record_id("source-old"), -1)
        self.assertEqual(model.row_for_record_id("target-old"), -1)

    def test_upsert_move_and_remove(self):
        model = ActiveNoticeModel()
        first = {"active_item_id": "aid-1", "text": "one"}
        second = {"active_item_id": "aid-2", "text": "two"}

        self.assertTrue(model.upsert_record(first))
        self.assertTrue(model.upsert_record(second))
        self.assertTrue(model.upsert_record({"active_item_id": "aid-1", "text": "one-new"}))
        self.assertEqual(model.rowCount(), 2)
        self.assertEqual(model.record_at(0)["text"], "one-new")

        identity = ActiveNoticeModel.identity_for_record({"active_item_id": "aid-2"})
        self.assertTrue(model.move_record(identity, 0))
        self.assertEqual(model.record_at(0)["active_item_id"], "aid-2")
        self.assertTrue(model.remove_record(second))
        self.assertEqual(model.rowCount(), 1)
        self.assertEqual(model.record_at(0)["active_item_id"], "aid-1")

    def test_append_and_same_identity_update_do_not_rebuild_all_indexes(self):
        model = ActiveNoticeModel()
        rebuild = model._rebuild_index
        rebuild_calls = []
        model._rebuild_index = lambda: rebuild_calls.append(True) or rebuild()

        for index in range(100):
            self.assertTrue(
                model.upsert_record({"active_item_id": f"aid-{index}", "text": "old"})
            )
        self.assertTrue(
            model.upsert_record({"active_item_id": "aid-50", "text": "new"})
        )

        self.assertEqual(rebuild_calls, [])
        self.assertEqual(model.record_by_active_item_id("aid-50")["text"], "new")

    def test_model_item_identity_repair_replaces_row_without_duplicate(self):
        model = ActiveNoticeModel()
        route = ActiveNoticeListRoute("event")
        original = {
            "active_item_id": "local-event-id",
            "target_record_id": "rec-event-id",
            "record_id": "rec-event-id",
            "notice_type": "事件通告",
            "text": "【事件通告】状态：新增\n【概述】旧进展",
        }
        model.replace_records([original])
        item = ActiveNoticeModelItem(
            route,
            model,
            ActiveNoticeModel.identity_for_record(original),
        )

        self.assertTrue(
            item.setData(
                Qt.ItemDataRole.UserRole,
                {
                    **original,
                    "active_item_id": "rec-event-id",
                    "text": "【事件通告】状态：更新\n【概述】最新进展",
                },
            )
        )
        self.assertEqual(model.rowCount(), 1)
        self.assertEqual(model.record_at(0)["active_item_id"], "rec-event-id")
        self.assertIn("最新进展", model.record_at(0)["text"])

    def test_runtime_upsert_repairs_target_id_churn_in_place(self):
        initial = {
            "active_item_id": "stable-event-ui-id",
            "target_record_id": "recqXV62LUkuK",
            "record_id": "recqXV62LUkuK",
            "notice_type": "事件通告",
            "work_type": "event",
            "text": (
                "【事件通告】状态：新增\n"
                "【标题】EA118机房C楼I3级事件通报\n"
                "【来源】BMS发现\n"
                "【时间】2026-08-11 13:24分\n"
                "【概述】BMS发现C楼311空调间漏水告警"
            ),
        }
        harness = _RuntimeActiveUpsertHarness(initial)

        result = harness._apply_backend_active_upsert(
            {
                "item": {
                    "active_item_id": "recqXV62LUkuK",
                    "record_id": "recqXV62LUkuK",
                    "origin": "clipboard",
                    "payload": {
                        **initial,
                        "active_item_id": "recqXV62LUkuK",
                        "status": "更新",
                        "text": initial["text"].replace(
                            "状态：新增",
                            "状态：更新",
                        )
                        + "\n【进展】2、现场正在处理积水中",
                    },
                }
            }
        )

        records = harness._active_notice_event_model.records()
        self.assertTrue(result["ok"])
        self.assertTrue(result["updated"])
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["active_item_id"], "stable-event-ui-id")
        self.assertIn("状态：更新", records[0]["text"])
        self.assertIn("现场正在处理积水中", records[0]["text"])

    def test_stale_delete_cannot_remove_recreated_event_with_new_target(self):
        current = {
            "active_item_id": "stable-recreated-event",
            "record_id": "rec-new-event-target",
            "target_record_id": "rec-new-event-target",
            "notice_type": "事件通告",
            "work_type": "event",
            "_is_placeholder_record": False,
            "text": "【事件通告】状态：新增\n【标题】E楼重新新增事件",
        }
        canonical_row = {
            "active_item_id": current["active_item_id"],
            "record_id": current["record_id"],
            "notice_type": current["notice_type"],
            "payload": dict(current),
        }

        class StateStore:
            @staticmethod
            def list_visible_qt_active_items():
                return [canonical_row]

        harness = _RuntimeActiveUpsertHarness(current)
        harness.cache_store = type(
            "CacheStore", (), {"_state_store": StateStore()}
        )()

        result = harness._apply_backend_active_delete(
            {
                "active_item_id": current["active_item_id"],
                "record_id": "rec-deleted-old-target",
                "target_record_id": "rec-deleted-old-target",
                "notice_type": "事件通告",
                "work_type": "event",
                "source": "remote_delete_finalize",
            }
        )

        records = harness._active_notice_event_model.records()
        self.assertTrue(result["stale"])
        self.assertFalse(result["deleted"])
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["target_record_id"], "rec-new-event-target")

    def test_runtime_upsert_routes_new_event_text_to_serial_queue_while_uploading(self):
        old_text = (
            "【事件通告】状态：更新\n【标题】EA118机房A楼I3级事件通报\n"
            "【来源】BMS\n【时间】2026-08-21 10:00\n【概述】旧上传内容"
        )
        new_text = old_text.replace("状态：更新", "状态：结束").replace(
            "旧上传内容",
            "新复制的结束内容",
        )
        harness = _RuntimeActiveUpsertHarness(
            {
                "active_item_id": "aid-runtime-serial",
                "record_id": "rec-runtime-serial",
                "target_record_id": "rec-runtime-serial",
                "notice_type": "事件通告",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": False,
                "_upload_in_progress": True,
                "_upload_operation_id": "qt_notice:runtime-old",
                "text": old_text,
            }
        )
        harness.pending_action_record_ids = {"rec-runtime-serial"}
        captured = {}

        def queue_content(record_id, content, status, *, active_item_id=""):
            captured.update(
                {
                    "record_id": record_id,
                    "content": content,
                    "status": status,
                    "active_item_id": active_item_id,
                }
            )
            return True

        harness._queue_pending_content = queue_content

        result = harness._apply_backend_active_upsert(
            {
                "item": {
                    "active_item_id": "aid-runtime-serial",
                    "record_id": "rec-runtime-serial",
                    "payload": {
                        "active_item_id": "aid-runtime-serial",
                        "record_id": "rec-runtime-serial",
                        "target_record_id": "rec-runtime-serial",
                        "notice_type": "事件通告",
                        "_is_placeholder_record": False,
                        "text": new_text,
                    },
                }
            }
        )

        self.assertTrue(result["queued"])
        self.assertEqual(captured["record_id"], "rec-runtime-serial")
        self.assertEqual(captured["content"], new_text)
        self.assertEqual(captured["status"], "结束")
        self.assertEqual(captured["active_item_id"], "aid-runtime-serial")

    def test_runtime_upsert_does_not_replace_queued_event_with_old_success_projection(self):
        old_text = "【事件通告】状态：更新\n【标题】A楼事件\n【概述】旧上传"
        next_text = "【事件通告】状态：结束\n【标题】A楼事件\n【概述】新结束"
        harness = _RuntimeActiveUpsertHarness(
            {
                "active_item_id": "aid-runtime-stale",
                "record_id": "rec-runtime-stale",
                "target_record_id": "rec-runtime-stale",
                "notice_type": "事件通告",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": True,
                "_queued_after_upload": True,
                "_queued_action": "end",
                "_upload_operation_id": "qt_notice:old",
                "text": next_text,
            }
        )
        harness.pending_action_record_ids = {"rec-runtime-stale"}
        harness._queue_pending_content = lambda *_args, **_kwargs: self.fail(
            "旧成功投影不应重新进入下一代队列"
        )

        result = harness._apply_backend_active_upsert(
            {
                "item": {
                    "active_item_id": "aid-runtime-stale",
                    "record_id": "rec-runtime-stale",
                    "payload": {
                        "active_item_id": "aid-runtime-stale",
                        "record_id": "rec-runtime-stale",
                        "target_record_id": "rec-runtime-stale",
                        "notice_type": "事件通告",
                        "_is_placeholder_record": False,
                        "_has_unuploaded_changes": False,
                        "text": old_text,
                    },
                }
            }
        )

        self.assertTrue(result["stale"])
        self.assertEqual(
            harness._active_notice_event_model.records()[0]["text"],
            next_text,
        )

    def test_action_state_helpers_match_legacy_widget_rules(self):
        placeholder = {
            "active_item_id": "aid-1",
            "record_id": "local-1",
            "_is_placeholder_record": True,
            "_has_unuploaded_changes": True,
            "text": "【维保通告】状态：开始\n\n【标题】待上传",
        }
        uploaded = dict(placeholder, _has_unuploaded_changes=False)
        update = dict(
            placeholder,
            record_id="real-1",
            _is_placeholder_record=False,
            _has_unuploaded_changes=True,
        )
        end = dict(update, text="【维保通告】状态：结束\n\n【标题】结束\n\n【时间】2026-01-01")

        self.assertEqual(ActiveNoticeModel.action_for_record(placeholder), "upload")
        self.assertEqual(ActiveNoticeModel.action_label_for_record(placeholder), "上传")
        self.assertEqual(ActiveNoticeModel.action_for_record(update), "update")
        self.assertEqual(ActiveNoticeModel.action_label_for_record(update), "更新")
        self.assertEqual(ActiveNoticeModel.action_for_record(end), "end")
        self.assertEqual(ActiveNoticeModel.action_label_for_record(end), "结束")
        self.assertEqual(ActiveNoticeModel.action_for_record(uploaded), "")
        self.assertEqual(ActiveNoticeModel.action_label_for_record(uploaded), "已上传")
        queued_update = dict(
            placeholder,
            _queued_after_upload=True,
            _queued_action="update",
        )
        self.assertEqual(ActiveNoticeModel.action_for_record(queued_update), "update")
        queued_update["_queued_upload_requested"] = True
        self.assertEqual(ActiveNoticeModel.action_for_record(queued_update), "")
        self.assertEqual(
            ActiveNoticeModel.action_label_for_record(queued_update),
            "已排队",
        )

    def test_today_progress_helpers(self):
        change = {
            "notice_type": "变更通告",
            "record_id": "rid-1",
            "target_record_id": "rid-1",
            "_is_placeholder_record": False,
            "today_in_progress_state": "yes",
        }
        maintenance = dict(change, notice_type="维保通告")

        self.assertTrue(ActiveNoticeModel.supports_today_progress(change))
        self.assertFalse(ActiveNoticeModel.supports_today_progress(maintenance))
        self.assertEqual(ActiveNoticeModel.today_progress_label(change), "在进行")
        self.assertEqual(ActiveNoticeModel.next_today_progress_state(change), "no")

    def test_today_progress_supports_target_record_id(self):
        change = {
            "notice_type": "变更通告",
            "record_id": "",
            "target_record_id": "target-1",
            "_is_placeholder_record": False,
            "today_in_progress_state": "unknown",
        }

        self.assertTrue(ActiveNoticeModel.supports_today_progress(change))

    def test_active_cache_schedule_does_not_full_scan_by_default(self):
        harness = _ActiveCacheScheduleHarness()

        harness.schedule_active_cache_save()

        self.assertTrue(harness._active_cache_dirty)
        self.assertEqual(harness.save_calls, 0)

        harness.request_active_cache_save(force=True)

        self.assertEqual(harness.save_calls, 1)

    def test_replace_record_id_updates_placeholder_item_without_target_index(self):
        harness = _ReplaceRecordIdHarness()
        item = QListWidgetItem("placeholder")
        harness.list_active_event.addItem(item)
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-1",
                "record_id": "placeholder-1",
                "payload_key": "placeholder-1",
                "_is_placeholder_record": True,
                "notice_type": "事件通告",
                "text": "【事件通告】状态：开始\n【标题】测试",
            },
        )

        changed = harness._replace_record_id_everywhere("placeholder-1", "rec-real")

        self.assertTrue(changed)
        data = item.data(Qt.ItemDataRole.UserRole)
        self.assertEqual(data["record_id"], "rec-real")
        self.assertEqual(data["target_record_id"], "rec-real")
        self.assertEqual(data["payload_key"], "rec-real")
        self.assertFalse(data["_is_placeholder_record"])
        self.assertEqual(harness.current_screenshot_record_id, "rec-real")
        self.assertIn("rec-real", harness.pending_action_record_ids)
        self.assertEqual(harness._pending_force_uploads[0]["record_id"], "rec-real")
        self.assertEqual(harness.cache_store.renamed, [("placeholder-1", "rec-real")])

    def test_event_update_does_not_reuse_title_match_when_event_time_differs(self):
        harness = _ReplaceRecordIdHarness()
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-event",
                "record_id": "rec-event-target",
                "target_record_id": "rec-event-target",
                "payload_key": "rec-event-target",
                "_is_placeholder_record": False,
                "notice_type": "事件通告",
                "text": (
                    "【事件通告】状态：开始\n"
                    "【标题】D楼直流屏系统总故障\n"
                    "【时间】2026-06-24 10:00"
                ),
                "match_title": "D楼直流屏系统总故障",
                "match_key": "事件通告|D楼直流屏系统总故障|2026-06-24 10:00",
            },
        )

        list_widget, found = harness._find_active_item_by_content_or_title(
            (
                "【事件通告】状态：更新\n"
                "【标题】D楼直流屏系统总故障\n"
                "【时间】2026-06-24 10:30"
            ),
            title="D楼直流屏系统总故障",
            notice_type="事件通告",
            unique_key="事件通告|D楼直流屏系统总故障|2026-06-24 10:30",
        )

        self.assertIsNone(list_widget)
        self.assertIsNone(found)

    def test_event_update_does_not_reuse_parsed_title_when_event_time_differs(self):
        harness = _ReplaceRecordIdHarness()
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-event",
                "record_id": "rec-event-target",
                "target_record_id": "rec-event-target",
                "payload_key": "rec-event-target",
                "_is_placeholder_record": False,
                "notice_type": "事件通告",
                "text": (
                    "【事件通告】状态：开始\n"
                    "【标题】D楼直流屏系统总故障\n"
                    "【时间】2026-06-24 10:00"
                ),
            },
        )

        list_widget, found = harness._find_active_item_by_content_or_title(
            (
                "【事件通告】状态：更新\n"
                "【标题】D楼直流屏系统总故障\n"
                "【时间】2026-06-24 10:30"
            ),
            title="D楼直流屏系统总故障",
            notice_type="事件通告",
            unique_key="事件通告|D楼直流屏系统总故障|2026-06-24 10:30",
        )

        self.assertIsNone(list_widget)
        self.assertIsNone(found)

    def test_event_update_without_dialog_level_reuses_unique_active_item(self):
        harness = _ReplaceRecordIdHarness()
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-event",
                "record_id": "rec-event-target",
                "target_record_id": "rec-event-target",
                "_is_placeholder_record": False,
                "notice_type": "事件通告",
                "buildings": ["B楼"],
                "level": "I3",
                "source": "BMS系统",
                "event_source": "BMS系统",
                "text": (
                    "【事件通告】状态：开始\n"
                    "【标题】EA118机房B楼I3级事件通报\n"
                    "【来源】BMS系统\n"
                    "【时间】2026-06-24 10:00\n"
                    "【概述】BMS报B-301支路功率过高报警"
                ),
            },
        )

        list_widget, found = harness._find_active_item_by_content_or_title(
            (
                "【事件通告】状态：更新\n"
                "【标题】EA118机房B楼I3级事件通报\n"
                "【来源】BMS系统\n"
                "【时间】2026-06-24 10:00\n"
                "【概述】BMS报B-301支路功率过高报警\n"
                "【进展】继续排查"
            ),
            title="EA118机房B楼I3级事件通报",
            notice_type="事件通告",
        )

        self.assertIs(list_widget, harness.list_active_event)
        self.assertIs(found, item)

    def test_event_update_allows_summary_correction_when_lifecycle_is_unique(self):
        harness = _ReplaceRecordIdHarness()
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-event-summary",
                "record_id": "rec-event-summary",
                "target_record_id": "rec-event-summary",
                "_is_placeholder_record": False,
                "notice_type": "事件通告",
                "buildings": ["A楼"],
                "level": "I3",
                "source": "BMS系统",
                "event_source": "BMS系统",
                "text": (
                    "【事件通告】状态：新增\n"
                    "【标题】EA118机房A楼I3级事件通报\n"
                    "【来源】BMS系统\n"
                    "【时间】2026-08-21 10:00\n"
                    "【概述】A楼空调压差告警"
                ),
            },
        )
        update_text = (
            "【事件通告】状态：更新\n"
            "【标题】EA118机房A楼I3级事件通报\n"
            "【来源】BMS系统\n"
            "【时间】2026-08-21 10:00\n"
            "【概述】经现场确认改为A楼过滤器堵塞告警"
        )

        list_widget, found = harness._find_active_item_by_content_or_title(
            update_text,
            title="EA118机房A楼I3级事件通报",
            notice_type="事件通告",
        )

        self.assertIs(list_widget, harness.list_active_event)
        self.assertIs(found, item)

    def test_manual_event_detail_save_enables_update_and_end(self):
        harness = _ReplaceRecordIdHarness()
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        base = {
            "active_item_id": "aid-event-manual-edit",
            "record_id": "rec-event-manual-edit",
            "target_record_id": "rec-event-manual-edit",
            "_is_placeholder_record": False,
            "_has_unuploaded_changes": False,
            "notice_type": "事件通告",
            "status": "新增",
            "text": (
                "【事件通告】状态：新增\n"
                "【标题】EA118机房A楼I3级事件通报\n"
                "【来源】BMS系统\n"
                "【时间】2026-08-21 10:00\n"
                "【概述】A楼空调压差告警"
            ),
        }
        item.setData(Qt.ItemDataRole.UserRole, base)

        for status, action in (("更新", "update"), ("结束", "end")):
            text = (
                f"【事件通告】状态：{status}\n"
                "【标题】EA118机房A楼I3级事件通报\n"
                "【来源】BMS系统\n"
                "【时间】2026-08-21 10:00\n"
                "【概述】现场手动修正后的事件详情\n"
                f"【进展】准备发送{status}"
            )
            harness.sync_content_to_widget(
                "aid-event-manual-edit",
                "rec-event-manual-edit",
                {"text": text},
            )
            saved = item.data(Qt.ItemDataRole.UserRole)

            self.assertEqual(saved["target_record_id"], "rec-event-manual-edit")
            self.assertEqual(saved["status"], status)
            self.assertTrue(saved["_has_unuploaded_changes"])
            self.assertEqual(saved["content"], "现场手动修正后的事件详情")
            self.assertEqual(ActiveNoticeModel.action_for_record(saved), action)

    def test_event_copy_during_upload_is_visible_and_actionable_as_next_generation(self):
        harness = _ReplaceRecordIdHarness()
        harness.pending_action_record_ids = {"rec-event-serial"}
        harness.pending_action_types = {"rec-event-serial": "update"}
        harness.pending_upload_rollback_by_record_id = {}
        harness.pending_update_after_upload = {}
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        old_text = (
            "【事件通告】状态：更新\n"
            "【标题】EA118机房A楼I3级事件通报\n"
            "【来源】BMS系统\n"
            "【时间】2026-08-21 10:00\n"
            "【概述】当前正在上传的内容"
        )
        new_text = old_text.replace("状态：更新", "状态：结束").replace(
            "当前正在上传的内容",
            "上传期间复制的新结束内容",
        )
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-event-serial",
                "record_id": "rec-event-serial",
                "target_record_id": "rec-event-serial",
                "notice_type": "事件通告",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": False,
                "_upload_in_progress": True,
                "_upload_operation_id": "qt_notice:old",
                "text": old_text,
            },
        )

        queued = harness._queue_pending_content(
            "rec-event-serial",
            new_text,
            "结束",
            active_item_id="aid-event-serial",
        )
        data = item.data(Qt.ItemDataRole.UserRole)

        self.assertTrue(queued)
        self.assertEqual(data["text"], new_text)
        self.assertTrue(data["_queued_after_upload"])
        self.assertEqual(data["_queued_action"], "end")
        self.assertFalse(data["_upload_in_progress"])
        self.assertTrue(data["_has_unuploaded_changes"])
        self.assertEqual(data["_upload_operation_id"], "qt_notice:old")
        self.assertEqual(ActiveNoticeModel.action_for_record(data), "end")
        self.assertEqual(
            harness.pending_upload_rollback_by_record_id[
                "rec-event-serial"
            ]["old_data"]["text"],
            old_text,
        )

    def test_event_queue_action_uses_new_text_status_not_stale_caller_status(self):
        harness = _ReplaceRecordIdHarness()
        harness.pending_action_record_ids = {"rec-event-end"}
        harness.pending_upload_rollback_by_record_id = {}
        harness.pending_update_after_upload = {}
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-event-end",
                "record_id": "rec-event-end",
                "target_record_id": "rec-event-end",
                "notice_type": "事件通告",
                "_is_placeholder_record": False,
                "_upload_in_progress": True,
                "_upload_operation_id": "qt_notice:old",
                "text": "【事件通告】状态：更新\n【标题】A楼事件\n【概述】处理中",
            },
        )

        queued = harness._queue_pending_content(
            "rec-event-end",
            "【事件通告】状态：结束\n【标题】A楼事件\n【概述】处理完成",
            "更新",
        )
        data = item.data(Qt.ItemDataRole.UserRole)

        self.assertTrue(queued)
        self.assertEqual(data["status"], "结束")
        self.assertEqual(data["action"], "end")
        self.assertEqual(data["_queued_action"], "end")
        self.assertEqual(ActiveNoticeModel.action_label_for_record(data), "结束")

    def test_same_event_text_is_not_queued_again_while_uploading(self):
        harness = _ReplaceRecordIdHarness()
        harness.pending_action_record_ids = {"rec-event-same"}
        harness.pending_upload_rollback_by_record_id = {}
        harness.pending_update_after_upload = {}
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        text = (
            "【事件通告】状态：新增\n"
            "【标题】EA118机房E楼I2级事件通报\n"
            "【来源】BMS\n【概述】冷机故障"
        )
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-event-same",
                "record_id": "rec-event-same",
                "target_record_id": "rec-event-same",
                "notice_type": "事件通告",
                "_upload_in_progress": True,
                "text": text,
            },
        )

        queued = harness._queue_pending_content(
            "rec-event-same",
            text.replace("\n", "\r\n "),
            "新增",
        )

        data = item.data(Qt.ItemDataRole.UserRole)
        self.assertFalse(queued)
        self.assertNotIn("_queued_after_upload", data)
        self.assertFalse(harness.pending_upload_rollback_by_record_id)

    def test_recreated_event_keeps_confirmed_update_when_end_is_copied(self):
        harness = _ReplaceRecordIdHarness()
        record_id = "local_recreated_event"
        harness.pending_action_record_ids = {record_id}
        harness.pending_action_types = {record_id: "upload"}
        harness.pending_upload_rollback_by_record_id = {}
        harness.pending_update_after_upload = {}
        harness._pending_update_after_upload_scheduled = False
        item = QListWidgetItem("recreated-event")
        harness.list_active_event.addItem(item)
        start_text = (
            "【事件通告】状态：新增\n【标题】E楼事件\n"
            "【来源】BMS\n【时间】2026-08-26 17:00\n【概述】重新新增"
        )
        update_text = start_text.replace("状态：新增", "状态：更新").replace(
            "重新新增", "正在处理"
        )
        end_text = start_text.replace("状态：新增", "状态：结束").replace(
            "重新新增", "工作已完成"
        )
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "active-recreated-event",
                "record_id": record_id,
                "target_record_id": "",
                "notice_type": "事件通告",
                "origin": "clipboard_recreated_after_delete",
                "_is_placeholder_record": True,
                "_has_unuploaded_changes": False,
                "_upload_in_progress": True,
                "_upload_operation_id": "qt_notice:recreated-start",
                "text": start_text,
            },
        )

        queued = harness._queue_pending_content(
            record_id,
            update_text,
            "更新",
            active_item_id="active-recreated-event",
        )
        self.assertTrue(queued)
        self.assertTrue(
            harness._queue_confirmed_upload_if_busy(
                item.data(Qt.ItemDataRole.UserRole),
                screenshot_bytes=b"update-image",
                action_type="update",
                response_time="",
                buildings=["E楼"],
                extra_images=[],
                specialty="电气",
                change_level="",
                event_level="I3",
                event_source="BMS",
                recover_selected=False,
                robot_group_choice="auto",
            )
        )
        queued = harness._queue_pending_content(
            record_id,
            end_text,
            "结束",
            active_item_id="active-recreated-event",
        )
        data = item.data(Qt.ItemDataRole.UserRole)

        self.assertTrue(queued)
        self.assertEqual(data["text"], end_text)
        self.assertEqual(data["_queued_action"], "end")
        self.assertTrue(data["_queued_after_upload"])
        self.assertFalse(data["_queued_upload_requested"])
        self.assertEqual(harness.pending_update_after_upload[record_id]["data"]["text"], update_text)
        self.assertEqual(
            harness.pending_upload_rollback_by_record_id[record_id]["old_data"][
                "text"
            ],
            start_text,
        )
        self.assertEqual(ActiveNoticeModel.action_label_for_record(data), "结束")

    def test_queued_event_upload_success_keeps_next_text_and_dispatch_request(self):
        harness = _ReplaceRecordIdHarness()
        harness._closing = False
        harness._set_last_ui_op = lambda *_args, **_kwargs: None
        harness.pending_action_record_ids = {"rec-event-serial-success"}
        harness.pending_action_types = {"rec-event-serial-success": "update"}
        harness.pending_upload_rollback_by_record_id = {}
        harness.pending_update_after_upload = {}
        harness.current_screenshot_record_id = ""
        harness.current_screenshot_action_type = None
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        old_text = (
            "【事件通告】状态：更新\n【标题】A楼I3事件\n"
            "【来源】BMS\n【时间】2026-08-21 10:00\n【概述】旧上传"
        )
        new_text = old_text.replace("【概述】旧上传", "【概述】下一条更新")
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-event-serial-success",
                "record_id": "rec-event-serial-success",
                "target_record_id": "rec-event-serial-success",
                "notice_type": "事件通告",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": False,
                "_upload_in_progress": True,
                "_upload_operation_id": "qt_notice:old-success",
                "text": old_text,
            },
        )
        harness._queue_pending_content(
            "rec-event-serial-success",
            new_text,
            "更新",
        )
        captured = {}
        harness._queue_update_after_upload = (
            lambda record_id, request: captured.update(
                {"record_id": record_id, "request": request}
            )
        )

        queued = harness._queue_confirmed_upload_if_busy(
            item.data(Qt.ItemDataRole.UserRole),
            screenshot_bytes=b"image",
            action_type="update",
            response_time="",
            buildings=["A楼"],
            extra_images=[],
            specialty="电气",
            change_level="",
            event_level="I3",
            event_source="BMS",
            recover_selected=False,
            robot_group_choice="auto",
        )
        harness.restore_button_state(
            True,
            "更新",
            "rec-event-serial-success",
        )
        data = item.data(Qt.ItemDataRole.UserRole)

        self.assertTrue(queued)
        self.assertEqual(captured["record_id"], "rec-event-serial-success")
        self.assertEqual(captured["request"]["data"]["text"], new_text)
        self.assertNotIn(
            "_upload_operation_id",
            captured["request"]["data"],
        )
        self.assertEqual(data["text"], new_text)
        self.assertTrue(data["_has_unuploaded_changes"])
        self.assertFalse(data["_queued_upload_requested"])
        self.assertEqual(ActiveNoticeModel.action_label_for_record(data), "更新")
        self.assertFalse(harness.pending_action_record_ids)

    def test_queued_event_probe_resumes_written_target_without_new_create(self):
        harness = _ReplaceRecordIdHarness()
        harness._closing = False
        harness._event_upload_probe_last = {}
        harness._event_upload_probe_active = set()
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        original = {
            "record_id": "local_event_probe",
            "notice_type": "事件通告",
            "text": "【事件通告】状态：开始\n【标题】A楼事件\n【概述】初次上传",
        }
        current = {
            **original,
            "record_id": "rec-event-probe",
            "target_record_id": "rec-event-probe",
            "text": "【事件通告】状态：更新\n【标题】A楼事件\n【概述】下一条",
            "_upload_operation_id": "qt_notice:probe",
            "_queued_after_upload": True,
            "_queued_upload_requested": True,
            "_event_inflight_retry_snapshot": original,
        }
        item.setData(Qt.ItemDataRole.UserRole, current)
        seen = []

        class Controller:
            def get_qt_notice_operation(self, operation_id):
                return {
                    "status": "remote_written",
                    "operation_type": "start",
                    "target_record_id": "rec-event-probe",
                    "updated_at": 0,
                    "result": {"local_projection_completed": False},
                }

            def execute_qt_notice_upload(self, payload):
                seen.append(payload)
                return {"ok": True, "real_record_id": "rec-event-probe"}

        class InlineThread:
            def __init__(self, *, target, **_kwargs):
                self.target = target

            def start(self):
                self.target()

        harness.lan_template_portal_controller = Controller()
        harness._enqueue_ui_mutation = lambda _tag, fn: fn()
        harness._post_request_finished = lambda *args: seen.append(args)
        with patch("upload_event_module.ui.main_window_records.threading.Thread", InlineThread):
            harness._probe_event_upload(current)

        self.assertEqual(len(seen), 2)
        self.assertEqual(seen[0]["operation_id"], "qt_notice:probe")
        self.assertEqual(seen[0]["data_dict"]["text"], original["text"])
        self.assertEqual(seen[0]["data_dict"]["target_record_id"], "rec-event-probe")
        self.assertTrue(seen[0]["data_dict"]["_remote_written_pending_verification"])
        self.assertEqual(seen[1], ("上传", True, "rec-event-probe", "local_event_probe", "qt_notice:probe"))
        self.assertEqual(ActiveNoticeModel.action_label_for_record(item.data(Qt.ItemDataRole.UserRole)), "待核验")
        self.assertEqual(ActiveNoticeModel.action_for_record(item.data(Qt.ItemDataRole.UserRole)), "")

    def test_queued_event_without_uploading_flag_is_still_probed(self):
        harness = _ReplaceRecordIdHarness()
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        item.setData(Qt.ItemDataRole.UserRole, {
            "record_id": "rec-queued-probe",
            "notice_type": "事件通告",
            "_upload_operation_id": "qt_notice:queued-probe",
            "_upload_in_progress": False,
            "_queued_upload_requested": True,
        })
        seen = []
        harness._probe_event_upload = lambda data: seen.append(data["_upload_operation_id"])
        harness._recover_stale_upload_states()
        self.assertEqual(seen, ["qt_notice:queued-probe"])

    def test_event_probe_releases_queued_update_after_cloud_completion(self):
        harness = _ReplaceRecordIdHarness()
        harness._event_upload_probe_last = {}
        harness._event_upload_probe_active = set()
        seen = []

        class Controller:
            def get_qt_notice_operation(self, _operation_id):
                return {
                    "status": "completed",
                    "operation_type": "start",
                    "target_record_id": "rec-already-created",
                    "result": {"record_id": "rec-already-created"},
                }

            def execute_qt_notice_upload(self, _payload):
                raise AssertionError("already completed operation must not write again")

        class InlineThread:
            def __init__(self, *, target, **_kwargs):
                self.target = target

            def start(self):
                self.target()

        harness.lan_template_portal_controller = Controller()
        harness._post_request_finished = lambda *args: seen.append(args)
        with patch("upload_event_module.ui.main_window_records.threading.Thread", InlineThread):
            harness._probe_event_upload({
                "record_id": "local-event-created",
                "notice_type": "事件通告",
                "_upload_operation_id": "qt_notice:already-created",
            })
        self.assertEqual(seen, [(
            "上传", True, "rec-already-created", "local-event-created",
            "qt_notice:already-created",
        )])

    def test_legacy_executing_event_does_not_remain_labeled_queued(self):
        harness = _ReplaceRecordIdHarness()
        harness._event_upload_probe_last = {}
        harness._event_upload_probe_first_seen = {
            "qt_notice:legacy": time.monotonic() - 301,
        }
        harness._event_upload_probe_active = set()
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        data = {
            "record_id": "local-event-legacy",
            "notice_type": "事件通告",
            "_upload_operation_id": "qt_notice:legacy",
            "_queued_upload_requested": True,
        }
        item.setData(Qt.ItemDataRole.UserRole, data)

        class InlineThread:
            def __init__(self, *, target, **_kwargs):
                self.target = target

            def start(self):
                self.target()

        harness.lan_template_portal_controller = type("Controller", (), {
            "get_qt_notice_operation": lambda _self, _id: {"status": "executing"},
        })()
        harness._enqueue_ui_mutation = lambda _tag, fn: fn()
        with patch("upload_event_module.ui.main_window_records.threading.Thread", InlineThread):
            harness._probe_event_upload(data)
        self.assertEqual(ActiveNoticeModel.action_label_for_record(item.data(Qt.ItemDataRole.UserRole)), "待核验")

    def test_event_waiting_without_uploading_flag_has_bounded_recovery(self):
        class InlineThread:
            def __init__(self, *, target, **_kwargs):
                self.target = target

            def start(self):
                self.target()

        for status, queued in (
            ("executing", True), ("remote_written", True),
            ("unavailable", True), ("remote_written", False),
        ):
            with self.subTest(status=status, queued=queued):
                harness = _ReplaceRecordIdHarness()
                harness._closing = False
                harness.current_screenshot_record_id = ""
                harness._upsert_active_cache_record = lambda _data: True
                harness.request_active_cache_save = lambda *_args, **_kwargs: None
                harness._enqueue_ui_mutation = lambda _tag, fn: fn()
                harness.list_active_event.itemChanged.connect(
                    lambda _item: harness._active_notice_store().invalidate()
                )
                operation_id = "qt_notice:waiting-timeout"
                record_id = "rec-waiting-timeout"
                original = {
                    "record_id": record_id,
                    "target_record_id": record_id,
                    "notice_type": "事件通告",
                    "text": "【事件通告】状态：更新\n【标题】A楼事件\n【概述】原提交",
                }
                if status == "executing":
                    original["_upload_started_monotonic"] = time.monotonic() - 301
                item = QListWidgetItem("waiting")
                harness.list_active_event.addItem(item)
                item.setData(Qt.ItemDataRole.UserRole, {
                    **original,
                    "text": original["text"].replace("原提交", "下一条") if queued else original["text"],
                    "_upload_in_progress": False,
                    "_upload_operation_id": operation_id,
                    "_queued_after_upload": queued,
                    "_queued_upload_requested": queued,
                    "_event_inflight_retry_snapshot": original,
                    "_upload_verification_pending": status == "remote_written",
                })
                harness.pending_action_record_ids = {record_id}
                harness.pending_action_types = {record_id: "update"}
                if queued:
                    harness.pending_upload_rollback_by_record_id[record_id] = {"old_data": original}
                    harness.pending_update_after_upload[record_id] = {"data": {"text": "下一条"}}
                harness._event_upload_probe_first_seen = {
                    operation_id: time.monotonic() - (0 if status == "executing" else 301),
                }
                resumed = []
                finished = []
                harness._post_request_finished = lambda *args: finished.append(args)

                def get_operation(_id):
                    if status == "unavailable":
                        raise TimeoutError("backend temporarily unavailable")
                    return {
                        "status": status, "operation_type": "update",
                        "target_record_id": record_id, "updated_at": 0,
                    }

                harness.lan_template_portal_controller = type("Controller", (), {
                    "get_qt_notice_operation": staticmethod(get_operation),
                    "execute_qt_notice_upload": staticmethod(
                        lambda payload: resumed.append(payload) or {"ok": False}
                    ),
                })()
                with patch("upload_event_module.ui.main_window_records.threading.Thread", InlineThread):
                    result = harness._recover_stale_upload_states()
                    data = item.data(Qt.ItemDataRole.UserRole)
                    self.assertEqual(result["stale_upload_recovered"], 1)
                    self.assertEqual(data["text"], original["text"])
                    self.assertEqual(data["_upload_operation_id"], operation_id)
                    self.assertTrue(data["_remote_written_pending_verification"])
                    self.assertEqual(data["_remote_written_retry_action"], "update")
                    self.assertEqual(ActiveNoticeModel.action_label_for_record(data), "失败可重试")
                    self.assertEqual(ActiveNoticeModel.action_for_record(data), "update")
                    self.assertNotIn(record_id, harness.pending_action_record_ids)
                    self.assertNotIn(record_id, harness.pending_update_after_upload)
                    resume_count = len(resumed)
                    harness._event_upload_probe_last = {}
                    self.assertEqual(harness._recover_stale_upload_states()["stale_upload_recovered"], 0)
                    self.assertEqual(ActiveNoticeModel.action_for_record(item.data(Qt.ItemDataRole.UserRole)), "update")
                    self.assertEqual(len(resumed), resume_count)
                    harness.lan_template_portal_controller.get_qt_notice_operation = lambda _id: {
                        "status": "completed", "operation_type": "update",
                        "target_record_id": record_id,
                    }
                    harness._event_upload_probe_last = {}
                    harness._recover_stale_upload_states()
                    self.assertEqual(finished, [("更新", True, record_id, record_id, operation_id)])

    def test_event_queue_watchdog_preserves_request_before_deadline(self):
        harness = _ReplaceRecordIdHarness()
        harness.current_screenshot_record_id = ""
        item = QListWidgetItem("waiting")
        harness.list_active_event.addItem(item)
        item.setData(Qt.ItemDataRole.UserRole, {
            "record_id": "rec-still-running",
            "notice_type": "事件通告",
            "_upload_operation_id": "qt_notice:still-running",
            "_upload_in_progress": False,
            "_queued_after_upload": True,
            "_queued_upload_requested": True,
            "_event_inflight_retry_snapshot": {"_upload_started_monotonic": time.monotonic()},
        })
        harness.pending_action_record_ids = {"rec-still-running"}
        harness.pending_update_after_upload["rec-still-running"] = {"data": {"text": "next"}}
        self.assertEqual(harness._recover_stale_upload_states()["stale_upload_recovered"], 0)
        self.assertEqual(ActiveNoticeModel.action_label_for_record(item.data(Qt.ItemDataRole.UserRole)), "已排队")
        self.assertIn("rec-still-running", harness.pending_update_after_upload)
        self.assertIn("rec-still-running", harness.pending_action_record_ids)

    def test_queued_event_upload_failure_rolls_back_and_discards_next_generation(self):
        harness = _ReplaceRecordIdHarness()
        harness._closing = False
        harness._set_last_ui_op = lambda *_args, **_kwargs: None
        harness.pending_action_record_ids = {"rec-event-serial-fail"}
        harness.pending_action_types = {"rec-event-serial-fail": "update"}
        harness.pending_upload_rollback_by_record_id = {}
        harness.pending_update_after_upload = {}
        harness.current_screenshot_record_id = ""
        harness.current_screenshot_action_type = None
        persisted = []
        harness._upsert_active_cache_record = (
            lambda data: persisted.append(dict(data)) or True
        )
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        old_text = (
            "【事件通告】状态：更新\n【标题】A楼I3事件\n"
            "【来源】BMS\n【时间】2026-08-21 10:00\n【概述】失败的当前上传"
        )
        new_text = old_text.replace("失败的当前上传", "应被丢弃的下一条")
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-event-serial-fail",
                "record_id": "rec-event-serial-fail",
                "target_record_id": "rec-event-serial-fail",
                "notice_type": "事件通告",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": False,
                "_upload_in_progress": True,
                "_upload_operation_id": "qt_notice:old-fail",
                "text": old_text,
            },
        )
        harness._queue_pending_content(
            "rec-event-serial-fail",
            new_text,
            "更新",
        )
        harness.pending_update_after_upload["rec-event-serial-fail"] = {
            "data": {"text": new_text},
            "action_type": "update",
        }

        harness.restore_button_state(
            False,
            "更新",
            "rec-event-serial-fail",
        )
        data = item.data(Qt.ItemDataRole.UserRole)

        self.assertEqual(data["text"], old_text)
        self.assertNotIn("_queued_after_upload", data)
        self.assertNotIn("_queued_upload_requested", data)
        self.assertTrue(data["_has_unuploaded_changes"])
        self.assertFalse(data["_upload_in_progress"])
        self.assertIn("失败", data["_last_upload_error"])
        self.assertFalse(harness.pending_update_after_upload)
        self.assertFalse(harness.pending_upload_rollback_by_record_id)
        self.assertEqual(persisted[-1]["text"], old_text)

    def test_queued_event_dispatches_automatically_after_current_upload_finishes(self):
        harness = _ReplaceRecordIdHarness()
        harness._closing = False
        harness._pending_update_after_upload_scheduled = True
        harness.pending_action_record_ids = set()
        harness.pending_action_types = {}
        harness.current_screenshot_record_id = ""
        harness.screenshot_dialog = type(
            "HiddenDialog",
            (),
            {"isVisible": lambda self: False},
        )()
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        text = (
            "【事件通告】状态：结束\n【标题】A楼I3事件\n"
            "【来源】BMS\n【时间】2026-08-21 10:00\n【概述】排队结束"
        )
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-event-auto-dispatch",
                "record_id": "rec-event-auto-dispatch",
                "target_record_id": "rec-event-auto-dispatch",
                "notice_type": "事件通告",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": True,
                "_queued_after_upload": True,
                "_queued_action": "end",
                "_queued_upload_requested": True,
                "text": text,
            },
        )
        harness.pending_update_after_upload = {
            "rec-event-auto-dispatch": {
                "data": {
                    "active_item_id": "aid-event-auto-dispatch",
                    "record_id": "local_event_auto_dispatch",
                    "target_record_id": "",
                    "notice_type": "事件通告",
                    "_is_placeholder_record": False,
                    "_has_unuploaded_changes": True,
                    "text": text,
                },
                "action_type": "end",
                "event_level": "I3",
                "event_source": "BMS",
            }
        }
        harness._resolve_upload_fields_from_cache = (
            lambda _data, _fields: {
                "buildings": ["A楼"],
                "specialty": "电气",
                "level": "I3",
                "event_source": "BMS",
            }
        )
        captured = {}

        def upload(data, screenshot, action, **kwargs):
            captured.update(
                {
                    "data": dict(data),
                    "screenshot": screenshot,
                    "action": action,
                    "kwargs": kwargs,
                }
            )

        harness.do_feishu_upload = upload

        harness._try_process_pending_update_after_upload()

        self.assertEqual(captured["action"], "end")
        self.assertEqual(captured["data"]["text"], text)
        self.assertEqual(
            captured["data"]["target_record_id"],
            "rec-event-auto-dispatch",
        )
        self.assertTrue(captured["data"]["_upload_operation_id"].startswith("qt_notice:"))
        self.assertNotEqual(captured["data"]["_upload_operation_id"], "qt_notice:finished-old")
        self.assertFalse(harness.pending_update_after_upload)
        current = item.data(Qt.ItemDataRole.UserRole)
        self.assertNotIn("_queued_after_upload", current)
        self.assertNotIn("_queued_upload_requested", current)
        self.assertNotIn("_upload_operation_id", current)

    def test_pending_event_dispatch_only_waits_for_the_same_event(self):
        harness = _ReplaceRecordIdHarness()
        harness._closing = False
        harness._pending_update_after_upload_scheduled = True
        harness.pending_action_record_ids = {"rec-event-busy"}
        harness.pending_action_types = {"rec-event-busy": "update"}
        harness.current_screenshot_record_id = ""
        harness.screenshot_dialog = type(
            "HiddenDialog",
            (),
            {"isVisible": lambda self: False},
        )()
        pending = {}
        for suffix in ("busy", "ready-a", "ready-b"):
            record_id = f"rec-event-{suffix}"
            item = QListWidgetItem(suffix)
            harness.list_active_event.addItem(item)
            text = (
                "【事件通告】状态：更新\n"
                f"【标题】{suffix}\n【来源】BMS\n"
                "【时间】2026-08-26 15:00\n【概述】并发上传测试"
            )
            item.setData(
                Qt.ItemDataRole.UserRole,
                {
                    "active_item_id": f"aid-event-{suffix}",
                    "record_id": record_id,
                    "target_record_id": record_id,
                    "notice_type": "事件通告",
                    "_is_placeholder_record": False,
                    "_upload_in_progress": suffix == "busy",
                    "text": text,
                },
            )
            pending[record_id] = {
                "data": dict(item.data(Qt.ItemDataRole.UserRole)),
                "action_type": "update",
                "event_level": "I3",
                "event_source": "BMS",
            }
        harness.pending_update_after_upload = pending
        harness._resolve_upload_fields_from_cache = (
            lambda _data, _fields: {
                "buildings": ["A楼"],
                "specialty": "电气",
                "level": "I3",
                "event_source": "BMS",
            }
        )
        dispatched = []
        harness.do_feishu_upload = (
            lambda data, _screenshot, _action, **_kwargs: dispatched.append(
                data["record_id"]
            )
        )
        scheduled = []
        harness._schedule_pending_update_after_upload = (
            lambda delay=300: scheduled.append(delay)
        )

        harness._try_process_pending_update_after_upload()

        self.assertEqual(
            dispatched,
            ["rec-event-ready-a", "rec-event-ready-b"],
        )
        self.assertEqual(
            set(harness.pending_update_after_upload),
            {"rec-event-busy"},
        )
        self.assertEqual(scheduled, [500])

    def test_sparse_event_update_does_not_choose_between_two_active_items(self):
        harness = _ReplaceRecordIdHarness()
        for code in ("A", "B"):
            item = QListWidgetItem(f"event-{code}")
            harness.list_active_event.addItem(item)
            item.setData(
                Qt.ItemDataRole.UserRole,
                {
                    "active_item_id": f"aid-event-{code}",
                    "record_id": f"rec-event-{code}",
                    "target_record_id": f"rec-event-{code}",
                    "_is_placeholder_record": False,
                    "notice_type": "事件通告",
                    "buildings": [f"{code}楼"],
                    "level": "I3",
                    "source": "BMS系统",
                    "event_source": "BMS系统",
                    "text": (
                        "【事件通告】状态：开始\n"
                        "【标题】EA118机房事件通报\n"
                        "【来源】BMS系统\n"
                        "【时间】2026-06-24 10:00\n"
                        "【概述】公共告警描述"
                    ),
                },
            )

        list_widget, found = harness._find_active_item_by_content_or_title(
            (
                "【事件通告】状态：更新\n"
                "【标题】EA118机房事件通报\n"
                "【来源】BMS系统\n"
                "【时间】2026-06-24 10:00\n"
                "【概述】公共告警描述\n"
                "【进展】继续排查"
            ),
            title="EA118机房事件通报",
            notice_type="事件通告",
        )

        self.assertIsNone(list_widget)
        self.assertIsNone(found)

    def test_runtime_collects_all_non_event_notice_types_for_portal(self):
        records = [
            {
                "active_item_id": "aid-power",
                "record_id": "rid-power",
                "notice_type": "上下电通告",
                "buildings": ["A楼"],
                "text": "【上下电通告】状态：开始\n\n【名称】A楼上电\n\n【机柜】A-101\n\n【数量】1",
            },
            {
                "active_item_id": "aid-polling",
                "record_id": "rid-polling",
                "notice_type": "设备轮巡",
                "buildings": ["B楼"],
                "text": "【设备轮巡】状态：开始\n\n【名称】B楼轮巡\n\n【设备】冷机",
            },
            {
                "active_item_id": "aid-adjust",
                "record_id": "rid-adjust",
                "notice_type": "设备调整",
                "buildings": ["C楼"],
                "text": "【设备调整】状态：开始\n\n【名称】C楼调整",
            },
            {
                "active_item_id": "aid-event",
                "record_id": "rid-event",
                "notice_type": "事件通告",
                "buildings": ["D楼"],
                "text": "【事件通告】状态：开始\n\n【标题】D楼事件",
            },
        ]

        ongoing = _RuntimeOngoingHarness(records)._collect_lan_maintenance_ongoing_notices("ALL")
        by_title = {item["title"]: item for item in ongoing}

        self.assertEqual({item["work_type"] for item in ongoing}, {"power", "polling", "adjust"})
        self.assertEqual(by_title["A楼上电"]["cabinet"], "A-101")
        self.assertEqual(by_title["A楼上电"]["quantity"], "1")
        self.assertEqual(by_title["B楼轮巡"]["device"], "冷机")
        self.assertNotIn("D楼事件", by_title)

    def test_runtime_ongoing_projection_uses_cached_dialog_fields(self):
        records = [
            {
                "active_item_id": "aid-maint",
                "record_id": "rid-maint",
                "notice_type": "维保通告",
                "text": "【维保通告】状态：开始\n\n【名称】A楼维保",
            }
        ]
        cache_fields = {
            "rid-maint": {
                "buildings": ["A楼"],
                "specialty": "暖通",
                "maintenance_cycle": "每月",
            }
        }

        ongoing = _RuntimeOngoingHarness(records, cache_fields)._collect_lan_maintenance_ongoing_notices("A")

        self.assertEqual(len(ongoing), 1)
        self.assertEqual(ongoing[0]["specialty"], "暖通")
        self.assertEqual(ongoing[0]["maintenance_cycle"], "每月")
        self.assertEqual(ongoing[0]["building"], "A楼")

    def test_model_view_mode_disables_widget_virtualization(self):
        self.assertFalse(_RecordsFlagHarness(True)._active_item_widgets_required())
        self.assertFalse(_RecordsFlagHarness(True)._active_list_virtualization_enabled())
        self.assertFalse(_RecordsFlagHarness(False)._active_item_widgets_required())

    def test_delegate_emits_action_today_and_delete_signals(self):
        model = ActiveNoticeModel()
        record = {
            "active_item_id": "aid-1",
            "record_id": "rid-1",
            "target_record_id": "rid-1",
            "notice_type": "变更通告",
            "_is_placeholder_record": False,
            "_has_unuploaded_changes": True,
            "today_in_progress_state": "yes",
            "text": "【变更通告】状态：开始\n\n【标题】A楼变更\n\n【时间】2026-01-01",
        }
        model.replace_records([record])
        index = model.index(0, 0)
        option = QStyleOptionViewItem()
        option.rect = QRect(0, 0, 420, 88)
        delegate = ActiveNoticeDelegate()
        buttons = ActiveNoticeDelegate._button_rects(option, index)
        emitted = []
        model.actionRequested.connect(lambda data, action: emitted.append(("action", action)))
        model.todayProgressRequested.connect(lambda data, state: emitted.append(("today", state)))
        model.deleteRequested.connect(lambda data: emitted.append(("delete", data.get("record_id"))))

        def click_button(name):
            center = buttons[name].center()
            event = QMouseEvent(
                QEvent.Type.MouseButtonRelease,
                QPointF(center),
                Qt.MouseButton.LeftButton,
                Qt.MouseButton.LeftButton,
                Qt.KeyboardModifier.NoModifier,
            )
            self.assertTrue(delegate.editorEvent(event, model, option, index))

        click_button("action")
        click_button("today")
        click_button("delete")
        click_button("delete")

        self.assertIn(("action", "update"), emitted)
        self.assertIn(("today", "no"), emitted)
        self.assertIn(("delete", "rid-1"), emitted)

    def test_model_view_add_active_item_uses_lightweight_item_only(self):
        harness = _AddItemHarness(model_view_visible=True)
        item, widget = harness.add_active_item(
            {
                "notice_type": "维保通告",
                "text": "【维保通告】状态：开始\n\n【标题】A楼维保\n\n【时间】2026-01-01",
                "_is_placeholder_record": True,
                "_has_unuploaded_changes": True,
            },
            skip_cache=True,
        )

        self.assertIsNotNone(item)
        self.assertIsNone(widget)
        self.assertIsInstance(harness.list_active_other, ActiveNoticeListRoute)
        self.assertEqual(harness.list_active_other.count(), 0)
        model = harness._active_notice_model_for_list(harness.list_active_other)
        self.assertEqual(model.rowCount(), 1)
        list_widget, found = harness._find_active_item_by_record_id("rid-test")
        self.assertIs(list_widget, harness.list_active_other)
        self.assertTrue(harness._is_valid_list_item(found))
        self.assertEqual(found.data(Qt.ItemDataRole.UserRole)["active_item_id"], "aid-test")
        self.assertEqual(harness.scheduled, [])

    def test_active_cache_restore_replaces_model_in_one_batch(self):
        harness = _ActiveCacheHarness(model_view_visible=True)
        payload = {
            "event": [
                {
                    "active_item_id": f"aid-{index}",
                    "target_record_id": f"rid-{index}",
                    "notice_type": "事件通告",
                    "text": f"【事件通告】状态：更新\n【标题】事件 {index}",
                }
                for index in range(100)
            ],
            "other": [],
        }

        harness._restore_active_cache(payload)

        model = harness._active_notice_model_for_list(harness.list_active_event)
        self.assertEqual(model.rowCount(), 100)
        self.assertEqual(harness.scheduled, [])

    def test_restore_button_state_matches_upload_aliases(self):
        harness = _AddItemHarness(model_view_visible=True)
        harness._closing = False
        harness.pending_action_record_ids = {"placeholder-1"}
        harness.pending_action_types = {"placeholder-1": "update"}
        harness.pending_upload_rollback_by_record_id = {}
        harness.current_screenshot_record_id = "target-1"
        harness.current_screenshot_action_type = "update"
        harness._payload_alias = {"placeholder-1": "target-1", "target-1": "target-1"}
        harness._upload_key_alias = {"target-1": "placeholder-1"}
        harness.save_active_cache = lambda: None
        harness._set_last_ui_op = lambda *args, **kwargs: None
        harness._maybe_update_detail_dialog = lambda *args, **kwargs: None

        item, _widget = harness.add_active_item(
            {
                "active_item_id": "aid-upload",
                "record_id": "target-1",
                "target_record_id": "target-1",
                "notice_type": "维保通告",
                "text": "【维保通告】状态：更新\n\n【标题】A楼维保\n\n【时间】2026-01-01",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": False,
                "_upload_in_progress": True,
                "_pending_upload_hash": "hash-1",
            },
            skip_cache=True,
        )

        harness.restore_button_state(True, "更新", "placeholder-1")

        updated = item.data(Qt.ItemDataRole.UserRole)
        self.assertFalse(updated.get("_upload_in_progress"))
        self.assertIsNone(updated.get("_pending_upload_hash"))
        self.assertNotIn("placeholder-1", harness.pending_action_record_ids)
        self.assertNotIn("placeholder-1", harness.pending_action_types)
        self.assertIsNone(harness.current_screenshot_record_id)
        self.assertIsNone(harness.current_screenshot_action_type)

    def test_remote_written_failure_keeps_target_and_operation_for_retry(self):
        harness = _ReplaceRecordIdHarness()
        harness._closing = False
        harness._set_last_ui_op = lambda *_args, **_kwargs: None
        harness.current_screenshot_record_id = "local-event-pending"
        harness.current_screenshot_action_type = "upload"
        operation_id = "qt_notice:pending-verification"
        harness._remote_written_retry_operations = {
            operation_id: {
                "operation_id": operation_id,
                "target_record_id": "rec-event-pending",
                "original_record_id": "local-event-pending",
                "action_type": "upload",
            }
        }
        item = QListWidgetItem("event")
        harness.list_active_event.addItem(item)
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-event-pending",
                "record_id": "local-event-pending",
                "notice_type": "事件通告",
                "text": "【事件通告】状态：开始",
                "_is_placeholder_record": True,
                "_has_unuploaded_changes": True,
                "_upload_in_progress": True,
                "_upload_operation_id": operation_id,
            },
        )

        harness.restore_button_state(
            False,
            "上传",
            "local-event-pending",
            operation_id=operation_id,
        )

        data = item.data(Qt.ItemDataRole.UserRole)
        self.assertEqual(data["record_id"], "rec-event-pending")
        self.assertEqual(data["target_record_id"], "rec-event-pending")
        self.assertEqual(data["_upload_operation_id"], operation_id)
        self.assertEqual(data["_remote_written_retry_action"], "upload")
        self.assertTrue(data["_remote_written_pending_verification"])
        self.assertIn("可安全重试", data["_last_upload_error"])
        self.assertEqual(
            harness._coerce_upload_action_for_existing_target(data, "upload"),
            "upload",
        )
        self.assertEqual(
            harness._coerce_upload_action_for_existing_target(data, "update"),
            "upload",
        )

    def test_handle_action_reuses_pending_event_operation_id(self):
        harness = _ReplaceRecordIdHarness()
        harness.pending_action_record_ids = set()
        harness.pending_action_types = {}
        harness._dialog_block_reason = lambda _kind: ""
        harness._is_record_binding_conflicted = lambda _data: False
        harness._is_routing_conflicted = lambda _data: False
        harness._has_pending_upload = lambda _record_id: False
        harness.show_message = lambda _message: None
        captured = {}
        harness._show_screenshot_dialog = (
            lambda data, action: captured.update(
                {"data": dict(data), "action": action}
            )
        )
        operation_id = "qt_notice:reuse-pending"
        data = {
            "active_item_id": "aid-reuse-pending",
            "record_id": "rec-reuse-pending",
            "target_record_id": "rec-reuse-pending",
            "notice_type": "事件通告",
            "_is_placeholder_record": False,
            "_has_unuploaded_changes": True,
            "_upload_operation_id": operation_id,
            "_remote_written_retry_action": "upload",
            "_remote_written_pending_verification": True,
            "text": "【事件通告】状态：新增\n【标题】A楼事件",
        }
        item = QListWidgetItem("retry")
        harness.list_active_event.addItem(item)
        item.setData(Qt.ItemDataRole.UserRole, data)

        harness.handle_action(data, "update")

        self.assertEqual(captured["action"], "upload")
        self.assertEqual(captured["data"]["_upload_operation_id"], operation_id)

    def test_cancelled_retry_dialog_keeps_pending_event_operation_id(self):
        harness = _ReplaceRecordIdHarness()
        harness._closing = False
        harness._set_last_ui_op = lambda *_args, **_kwargs: None
        harness.pending_action_record_ids = {"rec-cancel-retry"}
        harness.pending_action_types = {"rec-cancel-retry": "upload"}
        harness.current_screenshot_record_id = "rec-cancel-retry"
        harness.current_screenshot_action_type = "upload"
        harness._remote_written_retry_operations = {}
        operation_id = "qt_notice:cancel-retry"
        item = QListWidgetItem("retry")
        harness.list_active_event.addItem(item)
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-cancel-retry",
                "record_id": "rec-cancel-retry",
                "target_record_id": "rec-cancel-retry",
                "notice_type": "事件通告",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": False,
                "_upload_in_progress": True,
                "_upload_operation_id": operation_id,
                "_remote_written_retry_action": "upload",
                "_remote_written_pending_verification": True,
                "text": "【事件通告】状态：新增\n【标题】A楼事件",
            },
        )

        harness.restore_button_state(
            False,
            "上传",
            "rec-cancel-retry",
            mark_failed=False,
        )

        restored = item.data(Qt.ItemDataRole.UserRole)
        self.assertEqual(restored["_upload_operation_id"], operation_id)
        self.assertTrue(restored["_remote_written_pending_verification"])
        self.assertEqual(restored["_remote_written_retry_action"], "upload")

    def test_event_operation_id_survives_cache_snapshot_for_idempotent_retry(self):
        operation_id = "qt_notice:restart-safe"
        cached = persistent_active_item_data(
            {
                "active_item_id": "aid-restart-safe",
                "record_id": "rec-restart-safe",
                "target_record_id": "rec-restart-safe",
                "notice_type": "事件通告",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": False,
                "_upload_in_progress": True,
                "_upload_operation_id": operation_id,
                "text": (
                    "【事件通告】状态：新增\n【标题】A楼事件\n"
                    "【来源】BMS\n【时间】2026-08-31 12:00\n【概述】测试"
                ),
            }
        )

        self.assertEqual(cached["_upload_operation_id"], operation_id)
        self.assertTrue(cached["_remote_written_pending_verification"])
        self.assertEqual(cached["_remote_written_retry_action"], "update")
        self.assertTrue(cached["_has_unuploaded_changes"])

    def test_pending_verification_action_uses_original_start_action(self):
        record = {
            "record_id": "rec-retry-start",
            "target_record_id": "rec-retry-start",
            "notice_type": "事件通告",
            "_is_placeholder_record": False,
            "_has_unuploaded_changes": True,
            "_remote_written_pending_verification": True,
            "_remote_written_retry_action": "upload",
            "text": "【事件通告】状态：新增\n【标题】A楼事件",
        }

        self.assertEqual(ActiveNoticeModel.action_for_record(record), "upload")

    def test_cache_restart_discards_queued_generation_and_keeps_inflight_event(self):
        operation_id = "qt_notice:queued-restart"
        inflight = {
            "active_item_id": "aid-queued-restart",
            "record_id": "local-event-queued-restart",
            "notice_type": "事件通告",
            "_is_placeholder_record": True,
            "_has_unuploaded_changes": False,
            "_upload_in_progress": True,
            "_upload_operation_id": operation_id,
            "text": "【事件通告】状态：新增\n【标题】原开始正文",
        }
        queued = {
            **inflight,
            "text": "【事件通告】状态：结束\n【标题】后复制的结束正文",
            "_upload_in_progress": False,
            "_has_unuploaded_changes": True,
            "_queued_after_upload": True,
            "_queued_action": "end",
            "_event_inflight_retry_snapshot": inflight,
        }

        cached = persistent_active_item_data(queued)

        self.assertEqual(cached["text"], inflight["text"])
        self.assertEqual(cached["_upload_operation_id"], operation_id)
        self.assertEqual(cached["_remote_written_retry_action"], "upload")
        self.assertNotIn("_event_inflight_retry_snapshot", cached)

    def test_transport_failure_keeps_event_operation_for_same_id_retry(self):
        harness = _ReplaceRecordIdHarness()
        operation_id = "qt_notice:transport-timeout"

        class _TimeoutController:
            @staticmethod
            def execute_qt_notice_upload(_payload):
                raise TimeoutError("timed out")

        harness.lan_template_portal_controller = _TimeoutController()
        finished = {}
        harness._post_request_finished = (
            lambda name, success, message, record_id, operation_id="": finished.update(
                {
                    "name": name,
                    "success": success,
                    "message": message,
                    "record_id": record_id,
                    "operation_id": operation_id,
                }
            )
        )
        harness._delegate_qt_notice_upload_to_backend(
            data_snapshot={
                "active_item_id": "aid-transport-timeout",
                "record_id": "local-transport-timeout",
                "notice_type": "事件通告",
                "_is_placeholder_record": True,
                "_upload_operation_id": operation_id,
                "text": "【事件通告】状态：新增\n【标题】A楼事件",
            },
            screenshot_bytes=None,
            extra_images=[],
            action_type="upload",
            response_time="",
            recover_selected=False,
            robot_group_choice="auto",
        )

        self.assertFalse(finished["success"])
        self.assertEqual(finished["operation_id"], operation_id)
        retry = harness._remote_written_retry_operations[operation_id]
        self.assertEqual(retry["action_type"], "upload")
        self.assertFalse(retry["remote_written"])

    def test_uncertain_event_update_keeps_operation_without_claiming_remote_write(self):
        harness = _ReplaceRecordIdHarness()
        operation_id = "qt_notice:uncertain-update"

        class _UncertainController:
            @staticmethod
            def execute_qt_notice_upload(_payload):
                return {
                    "ok": False,
                    "name": "更新",
                    "message": "飞书写入结果未确认",
                    "record_id": "rec-uncertain-update",
                    "target_record_id": "rec-uncertain-update",
                    "operation_id": operation_id,
                    "retry_same_operation": True,
                    "remote_written": False,
                }

        harness.lan_template_portal_controller = _UncertainController()
        harness._post_request_finished = lambda *_args, **_kwargs: None
        harness._delegate_qt_notice_upload_to_backend(
            data_snapshot={
                "record_id": "rec-uncertain-update",
                "target_record_id": "rec-uncertain-update",
                "notice_type": "事件通告",
                "_upload_operation_id": operation_id,
                "text": "【事件通告】状态：更新\n【标题】A楼事件",
            },
            screenshot_bytes=None,
            extra_images=[],
            action_type="update",
            response_time="",
            recover_selected=False,
            robot_group_choice="auto",
        )
        retry = harness._remote_written_retry_operations[operation_id]
        self.assertEqual(retry["operation_id"], operation_id)
        self.assertFalse(retry["remote_written"])

    def test_monotonic_clock_rollback_recovers_event_without_losing_operation(self):
        harness = _ReplaceRecordIdHarness()
        harness._closing = False
        harness._upsert_active_cache_record = lambda _data: True
        harness.request_active_cache_save = lambda *_args, **_kwargs: None
        harness.current_screenshot_record_id = ""
        harness.pending_action_record_ids = set()
        harness.pending_action_types = {}
        old_text = "【事件通告】状态：更新\n【标题】A楼事件\n【概述】旧上传"
        new_text = old_text.replace("旧上传", "应丢弃的新队列")
        item = QListWidgetItem("clock-rollback")
        harness.list_active_event.addItem(item)
        operation_id = "qt_notice:clock-rollback"
        item.setData(
            Qt.ItemDataRole.UserRole,
            {
                "active_item_id": "aid-clock-rollback",
                "record_id": "rec-clock-rollback",
                "target_record_id": "rec-clock-rollback",
                "notice_type": "事件通告",
                "_is_placeholder_record": False,
                "_upload_in_progress": True,
                "_upload_started_monotonic": time.monotonic() + 100000,
                "_upload_operation_id": operation_id,
                "_queued_after_upload": True,
                "_queued_action": "update",
                "_queued_upload_requested": True,
                "text": new_text,
            },
        )
        harness.pending_upload_rollback_by_record_id["rec-clock-rollback"] = {
            "old_data": {
                "active_item_id": "aid-clock-rollback",
                "record_id": "rec-clock-rollback",
                "target_record_id": "rec-clock-rollback",
                "notice_type": "事件通告",
                "_is_placeholder_record": False,
                "text": old_text,
            }
        }
        harness.pending_update_after_upload["rec-clock-rollback"] = {
            "data": {"text": new_text},
            "action_type": "update",
        }

        result = harness._recover_stale_upload_states()
        data = item.data(Qt.ItemDataRole.UserRole)

        self.assertEqual(result["stale_upload_recovered"], 1)
        self.assertFalse(data["_upload_in_progress"])
        self.assertEqual(data["_upload_operation_id"], operation_id)
        self.assertTrue(data["_remote_written_pending_verification"])
        self.assertEqual(data["_remote_written_retry_action"], "update")
        self.assertEqual(data["text"], old_text)
        self.assertNotIn("_queued_after_upload", data)
        self.assertNotIn("rec-clock-rollback", harness.pending_update_after_upload)

    def test_success_projection_clears_remote_written_retry_metadata(self):
        text = (
            "【事件通告】状态：更新\n【标题】A楼事件\n"
            "【来源】BMS\n【时间】2026-08-31 12:00\n【概述】处理中"
        )
        harness = _RuntimeActiveUpsertHarness(
            {
                "active_item_id": "aid-retry-success",
                "record_id": "rec-retry-success",
                "target_record_id": "rec-retry-success",
                "notice_type": "事件通告",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": True,
                "_upload_operation_id": "qt_notice:retry-success",
                "_remote_written_retry_action": "update",
                "_remote_written_pending_verification": True,
                "text": text,
            }
        )
        harness.pending_action_record_ids = set()

        result = harness._apply_backend_active_upsert(
            {
                "item": {
                    "active_item_id": "aid-retry-success",
                    "record_id": "rec-retry-success",
                    "payload": {
                        "active_item_id": "aid-retry-success",
                        "record_id": "rec-retry-success",
                        "target_record_id": "rec-retry-success",
                        "notice_type": "事件通告",
                        "_is_placeholder_record": False,
                        "_has_unuploaded_changes": False,
                        "text": text,
                    },
                }
            }
        )

        self.assertTrue(result["ok"])
        data = harness._active_notice_event_model.record_by_active_item_id(
            "aid-retry-success"
        )
        self.assertNotIn("_upload_operation_id", data)
        self.assertNotIn("_remote_written_retry_action", data)
        self.assertNotIn("_remote_written_pending_verification", data)

    def test_new_clipboard_generation_clears_previous_retry_metadata(self):
        old_text = (
            "【事件通告】状态：更新\n【标题】A楼事件\n"
            "【来源】BMS\n【时间】2026-08-31 12:00\n【概述】旧进展"
        )
        new_text = old_text.replace("旧进展", "新进展")
        harness = _RuntimeActiveUpsertHarness(
            {
                "active_item_id": "aid-retry-generation",
                "record_id": "rec-retry-generation",
                "target_record_id": "rec-retry-generation",
                "notice_type": "事件通告",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": True,
                "_upload_operation_id": "qt_notice:old-generation",
                "_remote_written_retry_action": "update",
                "_remote_written_pending_verification": True,
                "text": old_text,
            }
        )
        harness.pending_action_record_ids = set()

        result = harness._apply_backend_active_upsert(
            {
                "item": {
                    "active_item_id": "aid-retry-generation",
                    "record_id": "rec-retry-generation",
                    "payload": {
                        "active_item_id": "aid-retry-generation",
                        "record_id": "rec-retry-generation",
                        "target_record_id": "rec-retry-generation",
                        "notice_type": "事件通告",
                        "_is_placeholder_record": False,
                        "_has_unuploaded_changes": True,
                        "text": new_text,
                    },
                }
            }
        )

        self.assertTrue(result["ok"])
        data = harness._active_notice_event_model.record_by_active_item_id(
            "aid-retry-generation"
        )
        self.assertEqual(data["text"], new_text)
        self.assertNotIn("_upload_operation_id", data)
        self.assertNotIn("_remote_written_retry_action", data)
        self.assertNotIn("_remote_written_pending_verification", data)

    def test_active_delete_clears_only_deleted_event_queue(self):
        harness = _RuntimeActiveUpsertHarness(
            {
                "active_item_id": "aid-delete-a",
                "record_id": "rec-delete-a",
                "target_record_id": "rec-delete-a",
                "notice_type": "事件通告",
                "text": "【事件通告】状态：更新\n【标题】A",
            }
        )
        harness._active_notice_event_model.upsert_record(
            {
                "active_item_id": "aid-delete-b",
                "record_id": "rec-delete-b",
                "target_record_id": "rec-delete-b",
                "notice_type": "事件通告",
                "text": "【事件通告】状态：更新\n【标题】B",
            }
        )
        for name in (
            "pending_replace_by_record_id",
            "pending_upload_rollback_by_record_id",
            "pending_end_rollback_by_record_id",
            "pending_new_by_record_id",
            "pending_update_after_upload",
            "pending_action_types",
        ):
            setattr(harness, name, {"rec-delete-a": {"a": 1}, "rec-delete-b": {"b": 1}})
        harness.pending_action_record_ids = {"rec-delete-a", "rec-delete-b"}

        result = harness._apply_backend_active_delete(
            {"active_item_id": "aid-delete-a", "record_id": "rec-delete-a"}
        )

        self.assertTrue(result["deleted"])
        self.assertIsNone(
            harness._active_notice_event_model.record_by_active_item_id("aid-delete-a")
        )
        self.assertIsNotNone(
            harness._active_notice_event_model.record_by_active_item_id("aid-delete-b")
        )
        self.assertEqual(harness.pending_action_record_ids, {"rec-delete-b"})
        self.assertNotIn("rec-delete-a", harness.pending_update_after_upload)
        self.assertIn("rec-delete-b", harness.pending_update_after_upload)

    def test_event_delete_does_not_treat_different_remote_targets_as_siblings(self):
        harness = _ReplaceRecordIdHarness()
        shared_text = (
            "【事件通告】状态：更新\n【标题】{title}\n"
            "【来源】BMS\n【时间】2026-08-31 12:00\n【概述】处理中"
        )
        first = {
            "active_item_id": "aid-sibling-a",
            "record_id": "rec-sibling-a",
            "target_record_id": "rec-sibling-a",
            "notice_type": "事件通告",
            "buildings": ["A楼"],
            "level": "I3",
            "source": "BMS",
            "text": shared_text.format(title="事件A"),
        }
        second = {
            **first,
            "active_item_id": "aid-sibling-b",
            "record_id": "rec-sibling-b",
            "target_record_id": "rec-sibling-b",
            "text": shared_text.format(title="事件B"),
        }
        for data in (first, second):
            item = QListWidgetItem(data["active_item_id"])
            harness.list_active_event.addItem(item)
            item.setData(Qt.ItemDataRole.UserRole, data)

        self.assertEqual(harness._event_delete_live_sibling(first), {})

    def test_runtime_upload_fields_are_inherited_during_cache_refresh(self):
        harness = _RecordsFlagHarness()
        merged = harness._inherit_active_runtime_fields(
            {
                "record_id": "target-runtime",
                "_has_unuploaded_changes": True,
            },
            {
                "record_id": "target-runtime",
                "_upload_in_progress": True,
                "_upload_pending_dialog": False,
                "_upload_started_monotonic": 123.0,
                "_pending_upload_hash": "hash-runtime",
                "_upload_operation_id": "qt_notice:current",
                "_has_unuploaded_changes": False,
            },
        )

        self.assertTrue(merged["_upload_in_progress"])
        self.assertEqual(merged["_upload_operation_id"], "qt_notice:current")
        self.assertEqual(merged["_pending_upload_hash"], "hash-runtime")
        self.assertFalse(merged["_has_unuploaded_changes"])

    def test_commit_runtime_only_state_does_not_write_active_cache(self):
        harness = _AddItemHarness(model_view_visible=True)
        harness.cache_store = _CommitCacheStore()
        item, _widget = harness.add_active_item(
            {
                "active_item_id": "aid-runtime-only",
                "record_id": "target-runtime-only",
                "target_record_id": "target-runtime-only",
                "notice_type": "事件通告",
                "text": "【事件通告】状态：更新\n【标题】运行态测试",
                "_is_placeholder_record": False,
                "_upload_in_progress": True,
                "_upload_operation_id": "qt_notice:runtime-only",
                "_has_unuploaded_changes": False,
            },
            skip_cache=True,
        )
        harness.cache_store.upserts.clear()

        committed = harness._commit_active_record(
            item.data(Qt.ItemDataRole.UserRole),
            persist_cache=False,
            refresh_detail=False,
            rebuild_widget=False,
            list_widget=harness.list_active_event,
            item=item,
        )

        self.assertEqual(harness.cache_store.upserts, [])
        self.assertTrue(committed["_upload_in_progress"])
        self.assertEqual(
            committed["_upload_operation_id"],
            "qt_notice:runtime-only",
        )

    def test_upload_result_generation_rejects_stale_callback(self):
        harness = _AddItemHarness(model_view_visible=True)
        harness.pending_action_record_ids = {"target-generation"}
        harness._payload_alias = {}
        harness._upload_key_alias = {}
        harness.add_active_item(
            {
                "active_item_id": "aid-generation",
                "record_id": "target-generation",
                "target_record_id": "target-generation",
                "notice_type": "事件通告",
                "text": "【事件通告】状态：更新\n【标题】代次测试",
                "_is_placeholder_record": False,
                "_upload_in_progress": True,
                "_upload_operation_id": "qt_notice:new",
            },
            skip_cache=True,
        )

        self.assertTrue(
            harness._is_current_upload_operation(
                "target-generation", "qt_notice:new"
            )
        )
        self.assertFalse(
            harness._is_current_upload_operation(
                "target-generation", "qt_notice:old"
            )
        )

    def test_clear_upload_runtime_state_covers_old_and_real_record_ids(self):
        harness = _AddItemHarness(model_view_visible=True)
        harness.pending_action_record_ids = {"placeholder-2", "target-2"}
        harness.pending_action_types = {
            "placeholder-2": "upload",
            "target-2": "update",
        }
        harness.pending_upload_rollback_by_record_id = {
            "placeholder-2": {"old_data": {}},
            "target-2": {"old_data": {}},
        }
        harness._payload_alias = {"placeholder-2": "target-2"}
        harness._upload_key_alias = {"target-2": "placeholder-2"}
        harness.save_active_cache = lambda: None
        harness.schedule_active_cache_save = lambda *_args, **_kwargs: None

        item, _widget = harness.add_active_item(
            {
                "active_item_id": "aid-upload-clear",
                "record_id": "target-2",
                "target_record_id": "target-2",
                "notice_type": "维保通告",
                "text": "【维保通告】状态：开始\n\n【标题】A楼维保\n\n【时间】2026-01-01",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": False,
                "_upload_in_progress": True,
                "_pending_upload_hash": "hash-2",
                "_upload_started_monotonic": 123.0,
            },
            skip_cache=True,
        )

        harness.clear_upload_runtime_state_for_ids("placeholder-2", "target-2")

        updated = item.data(Qt.ItemDataRole.UserRole)
        self.assertFalse(updated.get("_upload_in_progress"))
        self.assertIsNone(updated.get("_pending_upload_hash"))
        self.assertNotIn("_upload_started_monotonic", updated)
        self.assertFalse(harness.pending_action_record_ids)
        self.assertFalse(harness.pending_action_types)
        self.assertFalse(harness.pending_upload_rollback_by_record_id)

    def test_recover_stale_upload_state_without_pending_queue(self):
        harness = _AddItemHarness(model_view_visible=True)
        harness.pending_action_record_ids = set()
        harness.pending_action_types = {}
        harness.pending_upload_rollback_by_record_id = {}
        harness.pending_new_by_record_id = {}
        harness.pending_update_after_upload = {}
        harness.current_screenshot_record_id = ""
        harness._payload_alias = {}
        harness._upload_key_alias = {}
        harness.save_active_cache = lambda: None
        harness.schedule_active_cache_save = lambda *_args, **_kwargs: None

        item, _widget = harness.add_active_item(
            {
                "active_item_id": "aid-stale-upload",
                "record_id": "target-stale",
                "target_record_id": "target-stale",
                "notice_type": "维保通告",
                "text": "【维保通告】状态：更新\n\n【标题】A楼维保\n\n【时间】2026-01-01",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": False,
                "_upload_in_progress": True,
                "_pending_upload_hash": "hash-stale",
                "_upload_started_monotonic": time.monotonic() - 30.0,
            },
            skip_cache=True,
        )

        result = harness._recover_stale_upload_states()

        updated = item.data(Qt.ItemDataRole.UserRole)
        self.assertEqual(result["stale_upload_recovered"], 1)
        self.assertFalse(updated.get("_upload_in_progress"))
        self.assertIsNone(updated.get("_pending_upload_hash"))
        self.assertNotIn("_upload_started_monotonic", updated)

    def test_recover_stale_upload_state_clears_orphan_pending_after_hard_timeout(self):
        harness = _AddItemHarness(model_view_visible=True)
        harness.pending_action_record_ids = {"target-hard-timeout"}
        harness.pending_action_types = {"target-hard-timeout": "update"}
        harness.pending_upload_rollback_by_record_id = {
            "target-hard-timeout": {"old_data": {}}
        }
        harness.pending_new_by_record_id = {}
        harness.pending_update_after_upload = {}
        harness.current_screenshot_record_id = ""
        harness._payload_alias = {}
        harness._upload_key_alias = {}
        harness.save_active_cache = lambda: None
        harness.schedule_active_cache_save = lambda *_args, **_kwargs: None

        item, _widget = harness.add_active_item(
            {
                "active_item_id": "aid-stale-hard",
                "record_id": "target-hard-timeout",
                "target_record_id": "target-hard-timeout",
                "notice_type": "维保通告",
                "text": "【维保通告】状态：更新\n\n【标题】A楼维保\n\n【时间】2026-01-01",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": False,
                "_upload_in_progress": True,
                "_pending_upload_hash": "hash-hard",
                "_upload_started_monotonic": time.monotonic() - 600.0,
            },
            skip_cache=True,
        )

        result = harness._recover_stale_upload_states()

        updated = item.data(Qt.ItemDataRole.UserRole)
        self.assertEqual(result["stale_upload_recovered"], 1)
        self.assertFalse(updated.get("_upload_in_progress"))
        self.assertFalse(harness.pending_action_record_ids)
        self.assertFalse(harness.pending_action_types)

    def test_today_progress_toggle_updates_model_and_uses_target_record_id(self):
        harness = _TodayProgressHarness()
        item, _widget = harness.add_active_item(
            {
                "active_item_id": "aid-change",
                "record_id": "source-1",
                "target_record_id": "target-1",
                "notice_type": "变更通告",
                "today_in_progress_state": "unknown",
                "_is_placeholder_record": False,
                "_has_unuploaded_changes": False,
                "text": "【变更通告】状态：开始\n\n【标题】A楼变更\n\n【时间】2026-01-01",
            },
            skip_cache=True,
        )

        harness._handle_today_in_progress_toggle(
            item.data(Qt.ItemDataRole.UserRole),
            "yes",
        )

        model = harness._active_notice_model_for_list(harness.list_active_other)
        deadline = time.time() + 2.0
        updated = model.record_by_active_item_id("aid-change")
        while (
            time.time() < deadline
            and (updated or {}).get("today_in_progress_state") != "yes"
        ):
            app = QApplication.instance()
            if app is not None:
                app.processEvents()
            time.sleep(0.01)
            updated = model.record_by_active_item_id("aid-change")
        self.assertEqual(updated["today_in_progress_state"], "yes")
        self.assertEqual(
            harness.lan_template_portal_controller.calls[0][1]["record_id"],
            "target-1",
        )

    def test_qt_delete_retry_uses_stable_id_separate_from_upload_operation(self):
        harness = _QtDeleteOperationHarness()

        first = harness._execute_lan_ongoing_delete(
            {"scope": "A", "active_item_id": "active-delete-operation"}
        )
        second = harness._execute_lan_ongoing_delete(
            {"scope": "A", "active_item_id": "active-delete-operation"}
        )

        self.assertFalse(first["ok"])
        self.assertTrue(second["ok"])
        operation_ids = [
            item["payload"]["data_dict"]["operation_id"]
            for item in harness.submitted_payloads
        ]
        self.assertEqual(len(set(operation_ids)), 1)
        self.assertTrue(operation_ids[0].startswith("qt-delete:"))
        self.assertNotEqual(operation_ids[0], "upload-operation-must-not-be-reused")
        item_data = harness.item.data(Qt.ItemDataRole.UserRole)
        self.assertEqual(item_data["operation_id"], "upload-operation-must-not-be-reused")
        self.assertEqual(item_data["_delete_operation_id"], operation_ids[0])
        self.assertTrue(harness.removed)
        self.assertEqual(harness.cache_save_requests, 1)


class QtEventQueueRecoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._app = QApplication.instance() or QApplication([])

    def setUp(self):
        error_log = patch("upload_event_module.ui.main_window_workflow.log_error")
        self.error_log = error_log.start()
        self.addCleanup(error_log.stop)
        self.h = _ReplaceRecordIdHarness()
        h = self.h
        h._closing = False
        h._pending_update_after_upload_scheduled = False
        h.pending_action_record_ids = set()
        h.pending_replace_by_record_id = {}
        h.current_screenshot_record_id = None
        h.current_screenshot_action_type = None
        h.screenshot_dialog = type("Dialog", (), {"isVisible": lambda self: False})()
        h.cache_store = None
        h._upsert_active_cache_record = lambda *_: True
        h._set_last_ui_op = lambda *args, **kwargs: None
        h._enqueue_ui_mutation = lambda _tag, fn: fn()
        h._notify_lan_portal_upload_result = lambda *args: None
        h._try_process_deferred_events = lambda: None
        h._do_move_to_history = lambda *args, **kwargs: None
        h._post_request_finished = h.on_request_finished
        h._event_upload_probe_last = {}
        h._event_upload_probe_active = set()
        h._resolve_upload_fields_from_cache = lambda *args: {
            "buildings": ["A楼"], "level": "I3", "event_source": "日常巡检发现",
        }
        self.scheduled = []
        h._schedule_pending_update_after_upload = lambda delay=300: self.scheduled.append(delay)
        self.sent = []
        h.do_feishu_upload = lambda *args, **kwargs: self.sent.append((args, kwargs))
        self.item = QListWidgetItem("event")
        h.list_active_event.addItem(self.item)
        h.list_active_event.itemChanged.connect(lambda _: h._active_notice_store().invalidate())
        self.data = {
            "active_item_id": "aid-queue-recovery", "record_id": "rec-queue-recovery",
            "target_record_id": "rec-queue-recovery", "notice_type": "事件通告",
            "_is_placeholder_record": False, "_has_unuploaded_changes": True,
            "_queued_after_upload": True, "_queued_upload_requested": True, "_queued_action": "end",
            "text": "【事件通告】状态：结束\n【标题】A楼I3事件\n【概述】温控仪故障\n【进展】事件转检修",
        }
        self.item.setData(Qt.ItemDataRole.UserRole, self.data)
        self.request = {
            "data": dict(self.data), "action_type": "end", "screenshot_bytes": b"confirmed-image",
            "extra_images": [{"file_name": "site.png", "upload_id": "site-id"}],
            "response_time": "2026-10-23 14:20", "robot_group_choice": "skip",
        }
        h.pending_update_after_upload = {self.data["record_id"]: self.request}

    def test_orphan_queue_marker_restores_end_without_uploading(self):
        self.h.pending_update_after_upload.clear()
        self.h._recover_stale_upload_states()
        current = self.item.data(Qt.ItemDataRole.UserRole)
        self.assertEqual(ActiveNoticeModel.action_for_record(current), "end")
        self.assertEqual(current["text"], self.data["text"])
        self.assertFalse(current.get("_queued_upload_requested"))
        self.assertEqual(self.sent, [])

    def test_watchdog_wakes_real_queue_without_marking_it_failed(self):
        self.h._recover_stale_upload_states()
        self.assertTrue(self.scheduled)
        self.assertIs(self.h.pending_update_after_upload[self.data["record_id"]], self.request)
        self.assertNotIn("_last_upload_error", self.item.data(Qt.ItemDataRole.UserRole))

    def test_cache_error_preserves_confirmed_end_and_retries(self):
        from sqlite3 import OperationalError
        resolve = self.h._resolve_upload_fields_from_cache
        with patch.object(self.h, "_resolve_upload_fields_from_cache", side_effect=OperationalError("locked")):
            self.h._try_process_pending_update_after_upload()
            self.h._try_process_pending_update_after_upload()
        self.error_log.assert_called_once()
        self.assertIs(self.h.pending_update_after_upload[self.data["record_id"]], self.request)
        self.assertTrue(self.scheduled)
        self.assertFalse(self.sent)
        self.h._resolve_upload_fields_from_cache = resolve
        self.h._try_process_pending_update_after_upload()
        self.assertEqual(len(self.sent), 1)
        args, kwargs = self.sent[0]
        self.assertEqual(args[0]["text"], self.data["text"])
        self.assertEqual(args[1:], (b"confirmed-image", "end"))
        self.assertEqual(kwargs["extra_images"], self.request["extra_images"])
        self.assertEqual(kwargs["response_time"], self.request["response_time"])
        self.assertFalse(self.h.pending_update_after_upload)

    def test_ready_queue_retry_is_not_discarded_as_predecessor_timeout(self):
        self.h._event_upload_probe_first_seen = {self.data["record_id"]: time.monotonic() - 601}
        self.h._recover_stale_upload_states()
        self.assertIs(self.h.pending_update_after_upload[self.data["record_id"]], self.request)
        self.assertEqual(self.item.data(Qt.ItemDataRole.UserRole)["text"], self.data["text"])
        self.assertNotIn("_last_upload_error", self.item.data(Qt.ItemDataRole.UserRole))
        self.assertFalse(self.sent)

    def test_unrelated_screenshot_does_not_block_confirmed_end(self):
        self.h.current_screenshot_record_id = "rec-another-event"
        self.h.screenshot_dialog.isVisible = lambda: True
        self.h.pending_action_record_ids.add("rec-another-event")
        self.h._try_process_pending_update_after_upload()
        self.assertEqual(len(self.sent), 1)
        self.assertIn("rec-another-event", self.h.pending_action_record_ids)
        self.assertEqual(self.h.current_screenshot_record_id, "rec-another-event")

    def test_same_record_screenshot_still_waits(self):
        self.h.current_screenshot_record_id = self.data["record_id"]
        self.h.screenshot_dialog.isVisible = lambda: True
        self.h._try_process_pending_update_after_upload()
        self.assertFalse(self.sent)
        self.assertTrue(self.h.pending_update_after_upload)
        self.assertTrue(self.scheduled)

    def test_closed_screenshot_does_not_hold_confirmed_end(self):
        self.h.current_screenshot_record_id = self.data["record_id"]
        self.h._try_process_pending_update_after_upload()
        self.assertEqual([args[2] for args, _ in self.sent], ["end"])
        self.assertFalse(self.h.pending_update_after_upload)

    def test_pending_end_checks_predecessor_before_placeholder_is_rebound(self):
        self.item.setData(Qt.ItemDataRole.UserRole, {
            **self.data, "_is_placeholder_record": True, "_upload_operation_id": "qt_notice:previous",
        })
        seen = []
        self.h._probe_event_upload = lambda data: seen.append(data["_upload_operation_id"])
        self.h._try_process_pending_update_after_upload()
        self.assertEqual(seen, ["qt_notice:previous"])
        self.assertEqual(self.sent, [])
        self.item.setData(Qt.ItemDataRole.UserRole, self.data)
        self.h._try_process_pending_update_after_upload()
        self.assertEqual([args[2] for args, _ in self.sent], ["end"])

    def test_one_preparation_failure_does_not_hold_another_confirmed_end(self):
        self.h.pending_update_after_upload = {"rec-other": {}, **self.h.pending_update_after_upload}
        dispatch = self.h._dispatch_pending_update

        def prepare(key, screenshot):
            if key == "rec-other":
                raise RuntimeError("temporary preparation failure")
            dispatch(key, screenshot)

        self.h._dispatch_pending_update = prepare
        self.h._try_process_pending_update_after_upload()
        self.assertEqual([args[2] for args, _ in self.sent], ["end"])
        self.assertEqual(list(self.h.pending_update_after_upload), ["rec-other"])

    def test_timeout_waiting_for_predecessor_preserves_confirmed_end(self):
        data = {**self.data, "_upload_operation_id": "qt_notice:previous",
                "_upload_started_monotonic": time.monotonic() - 3601}
        self.item.setData(Qt.ItemDataRole.UserRole, data)
        seen = []
        self.h._probe_event_upload = lambda current: seen.append(current["_upload_operation_id"])
        self.h._recover_stale_upload_states()
        self.assertEqual(seen, ["qt_notice:previous"])
        self.assertIs(self.h.pending_update_after_upload[self.data["record_id"]], self.request)
        data = self.item.data(Qt.ItemDataRole.UserRole)
        self.assertEqual(ActiveNoticeModel.action_label_for_record(data), "待核验")
        self.assertFalse(self.sent)

    def test_repeated_click_before_dispatch_keeps_original_confirmed_end(self):
        self.h._dialog_block_reason = lambda *_: ""
        self.h._is_record_binding_conflicted = lambda *_: False
        self.h._is_routing_conflicted = lambda *_: False
        self.h.show_message = lambda *_: None
        self.h._show_screenshot_dialog = lambda *_: self.fail("duplicate confirmation must not open")
        self.h.handle_action(dict(self.data), "end")
        self.assertIs(self.h.pending_update_after_upload[self.data["record_id"]], self.request)
        self.assertFalse(self.sent)
        self.assertNotIn("_upload_operation_id", self.item.data(Qt.ItemDataRole.UserRole))

    def test_dispatch_exception_reuses_operation_not_previous_snapshot(self):
        seen = []
        self.request["data"].update(
            _upload_operation_id="qt_notice:previous",
            _event_inflight_retry_snapshot={"text": "previous version"},
        )
        def upload(data, *args, **kwargs):
            seen.append(dict(data))
            if len(seen) == 1:
                raise RuntimeError("dispatch interrupted")
        self.h.do_feishu_upload = upload
        self.h._try_process_pending_update_after_upload()
        self.assertTrue(self.h.pending_update_after_upload)
        self.assertTrue(self.item.data(Qt.ItemDataRole.UserRole)["_queued_upload_requested"])
        self.h._try_process_pending_update_after_upload()
        self.assertEqual(len(seen), 2)
        self.assertEqual(seen[0]["_upload_operation_id"], seen[1]["_upload_operation_id"])
        self.assertNotEqual(seen[0]["_upload_operation_id"], "qt_notice:previous")
        self.assertNotIn("_event_inflight_retry_snapshot", seen[0])
        self.assertFalse(self.h.pending_update_after_upload)

    def test_snapshot_refresh_keeps_original_operation_evidence(self):
        original = {"text": "original start", "record_id": "local-original", "_upload_operation_id": "qt_notice:previous"}
        queued = {**self.data, "_upload_operation_id": "qt_notice:previous", "_event_inflight_retry_snapshot": original}
        refreshed = self.h._inherit_active_runtime_fields(dict(self.data), queued)
        self.assertEqual(refreshed["_event_inflight_retry_snapshot"], original)
        self.assertEqual(refreshed["_upload_operation_id"], "qt_notice:previous")

    def test_missing_callback_completed_probe_releases_end_once(self):
        operation_id = "qt_notice:previous"
        current = {**self.data, "_upload_operation_id": operation_id}
        self.item.setData(Qt.ItemDataRole.UserRole, current)
        self.h.pending_action_record_ids = {self.data["record_id"]}
        self.h.pending_action_types = {self.data["record_id"]: "update"}
        self.h.lan_template_portal_controller = type("Controller", (), {
            "get_qt_notice_operation": lambda _self, _id: {
                "status": "completed", "operation_type": "update", "target_record_id": self.data["record_id"],
            },
        })()
        class InlineThread:
            def __init__(self, *, target, **kwargs): self.target = target
            def start(self): self.target()
        with patch("upload_event_module.ui.main_window_records.threading.Thread", InlineThread):
            self.h._probe_event_upload(current)
        self.assertFalse(self.h.pending_action_record_ids)
        self.assertTrue(self.scheduled)
        self.h._try_process_pending_update_after_upload()
        self.h._try_process_pending_update_after_upload()
        self.assertEqual(len(self.sent), 1)
        self.assertEqual(self.sent[0][0][2], "end")

    def test_late_previous_callback_does_not_clear_new_end_operation(self):
        current = {**self.data, "_upload_operation_id": "qt_notice:new-end", "_upload_in_progress": True,
                   "_event_inflight_retry_snapshot": {"_upload_operation_id": "qt_notice:previous"}}
        current.pop("_queued_upload_requested")
        current.pop("_queued_after_upload")
        self.item.setData(Qt.ItemDataRole.UserRole, current)
        self.h.pending_action_record_ids = {self.data["record_id"]}
        self.h.pending_update_after_upload.clear()
        self.h.on_request_finished("更新", True, self.data["record_id"], self.data["record_id"], "qt_notice:previous")
        self.assertTrue(self.item.data(Qt.ItemDataRole.UserRole)["_upload_in_progress"])
        self.assertIn(self.data["record_id"], self.h.pending_action_record_ids)
        self.assertFalse(self.sent)

    def test_refresh_cleared_top_level_operation_still_reconciles_original(self):
        original = {**self.data, "_upload_operation_id": "qt_notice:previous"}
        current = {**self.data, "_event_inflight_retry_snapshot": original}
        self.item.setData(Qt.ItemDataRole.UserRole, current)
        checked = []
        def read_operation(operation_id):
            checked.append(operation_id)
            return {"status": "completed", "operation_type": "update",
                    "target_record_id": self.data["record_id"]}
        self.h.lan_template_portal_controller = type("Controller", (), {
            "get_qt_notice_operation": staticmethod(read_operation),
        })()
        class InlineThread:
            def __init__(self, *, target, **kwargs): self.target = target
            def start(self): self.target()
        with patch("upload_event_module.ui.main_window_records.threading.Thread", InlineThread):
            self.h._probe_event_upload(current)
        self.assertEqual(checked, ["qt_notice:previous"])
        self.assertNotIn("_event_inflight_retry_snapshot", self.item.data(Qt.ItemDataRole.UserRole))
        self.h._try_process_pending_update_after_upload()
        self.assertEqual(len(self.sent), 1)

    def test_unknown_predecessor_does_not_release_end(self):
        current = {**self.data, "_upload_operation_id": "qt_notice:previous"}
        self.item.setData(Qt.ItemDataRole.UserRole, current)
        self.h.pending_action_record_ids = set()
        self.h.lan_template_portal_controller = type("Controller", (), {
            "get_qt_notice_operation": lambda *_: None,
        })()
        class InlineThread:
            def __init__(self, *, target, **kwargs): self.target = target
            def start(self): self.target()
        with patch("upload_event_module.ui.main_window_records.threading.Thread", InlineThread):
            self.h._probe_event_upload(current)
        self.h._try_process_pending_update_after_upload()
        self.assertFalse(self.sent)
        self.assertIs(self.h.pending_update_after_upload[self.data["record_id"]], self.request)

    def test_completion_after_dispatch_exception_removes_only_same_operation(self):
        def upload(data, *args, **kwargs):
            self.item.setData(Qt.ItemDataRole.UserRole, {**data, "_upload_in_progress": True})
            self.h.pending_action_record_ids.add(data["record_id"])
            raise RuntimeError("after command accepted")
        self.h.do_feishu_upload = upload
        self.h._try_process_pending_update_after_upload()
        operation_id = self.request["dispatch_operation_id"]
        self.h.pending_update_after_upload["rec-other"] = {"dispatch_operation_id": "qt_notice:other"}
        self.h.on_request_finished("结束", True, self.data["record_id"], self.data["record_id"], operation_id)
        self.assertNotIn(self.data["record_id"], self.h.pending_update_after_upload)
        self.assertIn("rec-other", self.h.pending_update_after_upload)


if __name__ == "__main__":
    unittest.main()
