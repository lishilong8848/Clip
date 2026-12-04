import gc
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

BIN_DIR = Path(__file__).resolve().parent
if str(BIN_DIR) not in sys.path:
    sys.path.insert(0, str(BIN_DIR))

from lan_bitable_template_portal.portal_service import (  # noqa: E402
    MaintenancePortalService,
    NOTICE_TYPE_MAINTENANCE,
    PortalError,
    STATE_NS_DAILY_SUMMARY,
    STATE_NS_WORK_STATUS,
    WORK_TYPE_MAINTENANCE,
)
from lan_bitable_template_portal.state_store import LanPortalStateStore  # noqa: E402
from lan_bitable_template_portal.server import PortalRuntime  # noqa: E402
from clipflow_backend.main import FastAPIPortalController  # noqa: E402


class NoticeUndoTests(unittest.TestCase):
    def _service(self, tmpdir: str) -> MaintenancePortalService:
        service = MaintenancePortalService()
        service._state_store = LanPortalStateStore(Path(tmpdir) / "state.sqlite3")
        service._summary_dir = Path(tmpdir) / "summary"
        service._summary_dir.mkdir(parents=True, exist_ok=True)
        service._work_status_dir = Path(tmpdir) / "work_status"
        service._work_status_dir.mkdir(parents=True, exist_ok=True)
        service._hidden_ongoing_path = Path(tmpdir) / "hidden.json"
        return service

    def test_unbound_end_reverts_empty_fields_and_preserves_independent_changes(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = self._service(tmpdir)
            store = service._state_store
            context = {"scope": "A", "work_type": WORK_TYPE_MAINTENANCE, "notice_type": NOTICE_TYPE_MAINTENANCE,
                       "active_item_id": "active-alone", "target_record_id": "rec-alone",
                       "building_codes": ["A"], "progress": "本次完工", "ended_at": "2026-11-23 09:30"}
            before = {"名称": "独立维保", "维保状态": "开始", "原因": "原原因"}
            after = {"维保状态": "结束", "实际结束时间": 1795397400000, "进度": "本次完工", "过程现场图片": [{"file_token": "added"}]}
            remote = {**before, **after, "原因": "后来补充的原因"}
            try:
                undo_id = service.create_notice_undo_checkpoint("end", context, remote_fields=before, scope="A")
                store.mark_notice_undo_action(undo_id, "available", payload_patch={"target_written_fields": after})
                def read_target(*_args):
                    return True, {"record_id": "rec-alone", "fields": dict(remote)}
                def write_target(record_id, _notice_type, fields):
                    remote.update(fields)
                    return True, record_id
                with patch.object(PortalRuntime, "service", service), patch.object(PortalRuntime, "state_store", store), patch(
                    "lan_bitable_template_portal.server.external_real_write_guard",
                    return_value={"mock_external": False, "real_write_allowed": True},
                ), patch("lan_bitable_template_portal.server.query_record_by_id", side_effect=read_target), patch(
                    "lan_bitable_template_portal.server.update_bitable_record_fields", side_effect=write_target,
                ) as update, patch.object(service, "restore_notice_undo_related_remote") as source, patch.object(
                    PortalRuntime, "polling_work_orders",
                ) as polling:
                    polling.return_value.get_group.return_value = None
                    remote["进度"] = "另一人的修改"
                    with self.assertRaisesRegex(PortalError, "进度.*另行修改"):
                        PortalRuntime.execute_notice_undo(undo_id)
                    update.assert_not_called()
                    remote["进度"] = after["进度"]
                    self.assertTrue(PortalRuntime.execute_notice_undo(undo_id)["ok"])
                    source.assert_not_called()
                self.assertEqual(update.call_args.args[2], {"维保状态": "开始", "实际结束时间": None,
                    "进度": None, "过程现场图片": None})
                self.assertEqual(remote["原因"], "后来补充的原因")
                local = store.list_qt_active_items()[0]["payload"]
                self.assertNotIn("ended_at", local)
                self.assertFalse(local.get("source_record_id"))
                self.assertEqual(local["progress"], "")
            finally:
                store.shutdown_write_worker(timeout=1.0)

    def test_renamed_bound_notice_updates_ends_and_undoes_in_place(self):
        from lan_bitable_template_portal import portal_service, server

        with tempfile.TemporaryDirectory() as tmpdir:
            service = self._service(tmpdir)
            store = service._state_store
            source_id, target_id, active_id = "rec-fixture-plan", "rec-fixture-notice", "localid-fixture-notice"
            old_title, title = "EA118机房隔离风冷空调维护", "EA118_C01机房B楼隔离风冷空调维护"
            start = (datetime.now() - timedelta(hours=2)).replace(second=0, microsecond=0)
            end = start + timedelta(hours=2)
            start_ms = int(start.timestamp() * 1000)
            source_fields = {"维护总项": title, "楼栋": "B楼", "计划维护月份": f"{start.month}月",
                             "维护周期": "每月", "维护实施状态": "进行中", "实际开始时间": start_ms}
            target_fields = {"名称": old_title, "楼栋": "B楼", "维保状态": "开始", "实际开始时间": start_ms,
                             "进度": "开始前核验", "现场图片": [{"file_token": "fixture-photo"}]}
            identity = {"scope": "B", "work_type": WORK_TYPE_MAINTENANCE, "notice_type": NOTICE_TYPE_MAINTENANCE,
                        "record_id": target_id, "target_record_id": target_id, "source_record_id": source_id,
                        "source_work_type": WORK_TYPE_MAINTENANCE, "plan_month": source_fields["计划维护月份"],
                        "maintenance_cycle": source_fields["维护周期"],
                        "active_item_id": active_id, "title": old_title, "building": "B楼", "building_codes": ["B"]}
            store.upsert_notice_identity(identity, origin="isolated fixture")
            store.upsert_qt_active_item(identity, section="other", origin="isolated fixture")
            service._records = [{"record_id": source_id, "display_fields": dict(source_fields)}]
            meta = {
                "维护实施状态": portal_service.FieldMeta("state", "维护实施状态", "SingleSelect", 3, False, {},
                                                       ["进行中", "已结束"], False),
                "实际开始时间": portal_service.FieldMeta("start", "实际开始时间", "DateTime", 5, False, {}, [], False),
                "实际结束时间": portal_service.FieldMeta("end", "实际结束时间", "DateTime", 5, False, {}, [], False),
            }

            def read_source(endpoint, **_kwargs):
                self.assertEqual(endpoint, f"records/{source_id}")
                return {"code": 0, "data": {"record": {"record_id": source_id, "fields": dict(source_fields)}}}

            def write_source(*, record_id, fields, **_kwargs):
                self.assertEqual(record_id, source_id)
                source_fields.update(fields)
                return {"code": 0}

            def read_target(record_id, _notice_type):
                self.assertEqual(record_id, target_id)
                return True, {"record_id": target_id, "fields": dict(target_fields)}

            def write_target_fields(record_id, _notice_type, fields):
                self.assertEqual(record_id, target_id)
                target_fields.update(fields)
                return True, record_id

            def write_target_payload(record_id, notice_type, payload):
                fields = server.get_notice_handler(notice_type).build_update_fields(payload)
                payload._clipflow_written_fields = dict(fields)
                return write_target_fields(record_id, notice_type, fields)

            def request(action, state, progress, at, screenshot):
                return {"action_type": action, "operation_id": f"qt_notice:renamed-fixture-{action}",
                        "response_time": at.strftime("%Y-%m-%d %H:%M"), "screenshot_upload_id": screenshot,
                        "data_dict": {**identity, "title": old_title,
                                      "text": f"【维保通告】状态：{state}\n【名称】{old_title}\n【位置】B楼\n【进度】{progress}"}}

            guard = {"mock_external": False, "real_write_allowed": True}
            try:
                with patch("requests.sessions.Session.request", side_effect=AssertionError("isolated test attempted network")), (
                    patch.multiple(PortalRuntime, service=service, state_store=store, local_upload_locks={},
                                   local_upload_created_targets={})
                ), patch.object(server, "external_real_write_guard", return_value=guard), patch.object(
                    portal_service, "external_real_write_guard", return_value=guard
                ), patch.object(service, "_request_json", side_effect=read_source), patch.object(
                    service, "_load_table_fields", return_value=(list(meta.values()), meta)
                ), patch.object(service, "_patch_record_fields", side_effect=write_source) as source_write, patch.object(
                    service, "_has_existing_site_photo_for_notice", return_value=True
                ), patch.object(server, "query_record_by_id", side_effect=read_target), patch.object(
                    server, "update_bitable_record_by_payload", side_effect=write_target_payload
                ) as update, patch.object(
                    server, "update_bitable_record_fields", side_effect=write_target_fields
                ) as undo_write, patch.object(
                    server, "create_bitable_record_by_payload", side_effect=AssertionError("created a second notice")
                ) as create, patch.object(
                    server, "upload_media_to_feishu", return_value=(True, "fixture-screenshot")
                ), patch.object(server, "send_robot_message_by_payload", return_value={"robot_sent": True}), patch.object(
                    PortalRuntime, "polling_work_orders"
                ) as polling:
                    polling.return_value.get_group.return_value = None
                    screenshot = store.put_notice_upload_attachment(open_id="qt-local", file_name="isolated.png",
                        mime_type="image/png", content=b"isolated")["upload_id"]
                    self.assertTrue(service._source_candidate_title_matches(old_title, title, WORK_TYPE_MAINTENANCE))
                    self.assertEqual(service._target_record_id_from_identity_map(work_type=WORK_TYPE_MAINTENANCE,
                        source_record_id=source_id, active_item_id=active_id), target_id)
                    updated = PortalRuntime.execute_local_notice_upload(request("update", "更新", "执行中", start, screenshot))
                    self.assertTrue(updated["ok"], updated)
                    self.assertEqual(updated["real_record_id"], target_id)
                    self.assertEqual(target_fields["进度"], "执行中")
                    self.assertFalse(source_fields.get("实际结束时间"))
                    ending = request("end", "结束", "已完成", end, screenshot)
                    ended = PortalRuntime.execute_local_notice_upload(ending)
                    self.assertTrue(ended["ok"], ended)
                    self.assertEqual(ended["real_record_id"], target_id)
                    PortalRuntime.process_source_end_sync()
                    recovery = store.list_documents("notice_source_recovery")
                    self.assertEqual(source_fields.get("实际结束时间"), int(end.timestamp() * 1000),
                        [(row["payload"].get("state"), row["payload"].get("reason")) for row in recovery])
                    self.assertEqual(source_fields["维护实施状态"], "已结束")
                    self.assertTrue(PortalRuntime.execute_local_notice_upload(ending)["ok"])
                    undo = next(row for row in store.list_notice_undo_actions(scope="B") if row["action_type"] == "end")
                    self.assertTrue(PortalRuntime.execute_notice_undo(undo["undo_id"])["ok"])
                    with self.assertRaisesRegex(PortalError, "已处理"):
                        PortalRuntime.execute_notice_undo(undo["undo_id"])
                    self.assertEqual(target_fields["进度"], "执行中")
                    self.assertFalse(target_fields["实际结束时间"])
                    self.assertFalse(source_fields["实际结束时间"])
                    self.assertEqual(source_fields["维护实施状态"], "进行中")
                    self.assertEqual(source_fields["实际开始时间"], start_ms)
                    self.assertEqual(target_fields["名称"], title)
                    self.assertEqual(source_fields["维护总项"], title)
                    self.assertEqual(store.resolve_notice_identity(work_type=WORK_TYPE_MAINTENANCE,
                        source_record_id=source_id)["target_record_id"], target_id)
                    self.assertEqual(len(store.list_qt_active_items()), 1)
                    self.assertEqual(update.call_count, 2)
                    self.assertEqual(source_write.call_count, 2)
                    undo_write.assert_called_once()
                    create.assert_not_called()
            finally:
                store.shutdown_write_worker(timeout=1.0)

    def test_delete_does_not_remove_another_execution_of_the_same_plan(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = self._service(tmpdir)
            store = service._state_store
            common = {"scope": "A", "work_type": WORK_TYPE_MAINTENANCE, "title": "同名通告",
                      "building": "A楼", "source_record_id": "rec-shared-plan"}
            old = {**common, "target_record_id": "rec-older", "active_item_id": "older"}
            live = {**common, "target_record_id": "rec-current", "active_item_id": "current"}
            try:
                store.put_document(STATE_NS_WORK_STATUS, "A", {"items": [old, live]})
                store.upsert_notice_identity(live, origin="test")
                deleted = service.discard_deleted_ongoing_state(old, scope="A", reset_source_plan=True)
                self.assertEqual(deleted["work_status_removed"], 1)
                self.assertFalse(deleted["source_plan_reset"])
                self.assertEqual(store.get_document(STATE_NS_WORK_STATUS, "A")["items"], [live])
                self.assertFalse(store.mark_notice_identity_deleted(work_type=WORK_TYPE_MAINTENANCE,
                    source_record_id=common["source_record_id"], target_record_id=old["target_record_id"]))
                self.assertEqual(store.resolve_notice_identity(work_type=WORK_TYPE_MAINTENANCE,
                    source_record_id=common["source_record_id"])["target_record_id"], live["target_record_id"])
            finally:
                store.shutdown_write_worker(timeout=1.0)

    def test_checkpoint_snapshot_prefers_strong_identity_over_same_title(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = self._service(tmpdir)
            try:
                common = {
                    "work_type": WORK_TYPE_MAINTENANCE,
                    "notice_type": NOTICE_TYPE_MAINTENANCE,
                    "title": "A楼同名维保",
                    "building": "A楼",
                    "building_codes": ["A"],
                }
                for sort_order, active_id, target_id in (
                    (0, "stale-same-title", "stale-target"),
                    (1, "current-same-title", "current-target"),
                ):
                    service._state_store.upsert_qt_active_item(
                        {
                            **common,
                            "active_item_id": active_id,
                            "target_record_id": target_id,
                            "record_id": target_id,
                        },
                        section="other",
                        sort_order=sort_order,
                        origin="test",
                    )

                snapshot = service._find_qt_active_snapshot(
                    service._undo_identity_from_context(
                        {
                            **common,
                            "active_item_id": "current-same-title",
                            "target_record_id": "current-target",
                        },
                        action_type="delete",
                    )
                )

                self.assertEqual(snapshot["active_item_id"], "current-same-title")
            finally:
                service._state_store.shutdown_write_worker(timeout=1.0)

    def test_checkpoint_supersedes_prior_available(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            store = LanPortalStateStore(Path(tmpdir) / "state.sqlite3")
            try:
                first = store.create_notice_undo_action(
                    {
                        "identity_key": "maintenance:active:aid-1",
                        "action_type": "update",
                        "scope": "A",
                        "work_type": "maintenance",
                        "notice_type": "维保通告",
                        "active_item_id": "aid-1",
                        "payload": {"n": 1},
                    }
                )
                second = store.create_notice_undo_action(
                    {
                        "identity_key": "maintenance:active:aid-1",
                        "action_type": "end",
                        "scope": "A",
                        "work_type": "maintenance",
                        "notice_type": "维保通告",
                        "active_item_id": "aid-1",
                        "payload": {"n": 2},
                    }
                )

                self.assertTrue(first)
                self.assertTrue(second)
                available = store.list_notice_undo_actions(scope="A")
                self.assertEqual([item["undo_id"] for item in available], [second])
                self.assertEqual(store.get_notice_undo_action(first)["status"], "superseded")
            finally:
                store.shutdown_write_worker(timeout=1.0)

    def test_history_delete_list_filters_in_sql_and_reuses_identity_snapshots(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = self._service(tmpdir)
            store = service._state_store
            now = time.time()
            try:
                recent_delete_ids = []
                for index in range(3):
                    recent_delete_ids.append(
                        store.create_notice_undo_action(
                            {
                                "identity_key": f"maintenance:active:recent-{index}",
                                "action_type": "delete",
                                "scope": "A",
                                "work_type": "maintenance",
                                "notice_type": "维保通告",
                                "active_item_id": f"recent-{index}",
                                "target_record_id": f"rec-recent-{index}",
                                "title": f"近期删除 {index}",
                                "building": "A楼",
                                "building_codes": ["A"],
                                "created_at": now - index,
                                "expires_at": now + 86400,
                            }
                        )
                    )
                store.create_notice_undo_action(
                    {
                        "identity_key": "maintenance:active:recent-update",
                        "action_type": "update",
                        "scope": "A",
                        "work_type": "maintenance",
                        "notice_type": "维保通告",
                        "active_item_id": "recent-update",
                        "target_record_id": "rec-recent-update",
                        "title": "近期更新",
                        "building_codes": ["A"],
                        "created_at": now,
                        "expires_at": now + 86400,
                    }
                )

                with patch.object(
                    store,
                    "list_qt_active_items",
                    wraps=store.list_qt_active_items,
                ) as active_rows, patch.object(
                    store,
                    "list_notice_identities",
                    wraps=store.list_notice_identities,
                ) as identities:
                    items = service.list_available_notice_undos(
                        scope="ALL",
                        action_type="delete",
                        since_seconds=3 * 24 * 60 * 60,
                    )

                self.assertEqual(
                    {item["undo_id"] for item in items},
                    set(recent_delete_ids),
                )
                self.assertEqual(active_rows.call_count, 1)
                self.assertEqual(identities.call_count, 1)
            finally:
                store.shutdown_write_worker(timeout=1.0)

    def test_backend_runtime_reuses_service_state_store(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            shared_store = LanPortalStateStore(Path(tmpdir) / "state.sqlite3")
            fake_service = MagicMock()
            fake_service._state_store = shared_store
            controller = object.__new__(FastAPIPortalController)
            controller.app_token = "app"
            controller.table_id = "table"
            controller.notice_callback = None
            controller.ongoing_callback = None
            controller.ongoing_delete_callback = None
            controller.maintenance_action_callback = None
            previous = (
                PortalRuntime.service,
                PortalRuntime.state_store,
                PortalRuntime.auth_manager,
            )
            try:
                class TestService:
                    def __new__(cls, **kwargs):
                        return fake_service
                with patch("clipflow_backend.main.MaintenancePortalService", TestService), patch.object(PortalRuntime, "apply_runtime_settings"):
                    controller._initialize_portal_handler_state()
                self.assertIs(PortalRuntime.state_store, shared_store)
                self.assertIs(PortalRuntime.service._state_store, shared_store)
                self.assertIs(controller._state_store, shared_store)
            finally:
                (
                    PortalRuntime.service,
                    PortalRuntime.state_store,
                    PortalRuntime.auth_manager,
                ) = previous
                shared_store.shutdown_write_worker(timeout=1.0)

    def test_restore_local_snapshot_returns_ended_item_to_ongoing(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = self._service(tmpdir)
            try:
                item = {
                    "key": "maintenance:source:src-1",
                    "active_item_id": "aid-1",
                    "source_record_id": "src-1",
                    "target_record_id": "rec-1",
                    "work_type": WORK_TYPE_MAINTENANCE,
                    "notice_type": NOTICE_TYPE_MAINTENANCE,
                    "title": "A楼测试维保",
                    "building": "A楼",
                    "building_codes": ["A"],
                    "status": "进行中",
                    "started_at": "2026-05-26 09:30",
                }
                service._state_store.upsert_qt_active_item(
                    {**item, "record_id": "rec-1"},
                    section="other",
                    origin="portal",
                )
                service._state_store.put_document(
                    STATE_NS_DAILY_SUMMARY,
                    "2026-05-26",
                    {"date": "2026-05-26", "items": [dict(item)]},
                )
                service._state_store.put_document(
                    STATE_NS_WORK_STATUS,
                    "A",
                    {"version": 1, "items": [dict(item)]},
                )
                undo_id = service.create_notice_undo_checkpoint(
                    "end",
                    item,
                    remote_fields={"名称": "A楼测试维保", "维保状态": "开始"},
                    scope="A",
                )
                undo = service._state_store.get_notice_undo_action(undo_id)

                ended_item = {**item, "status": "已结束", "ended_at": "2026-05-26 18:30"}
                service._state_store.delete_qt_active_item(active_item_id="aid-1")
                service._state_store.put_document(
                    STATE_NS_DAILY_SUMMARY,
                    "2026-05-26",
                    {"date": "2026-05-26", "items": [ended_item]},
                )
                service._state_store.put_document(
                    STATE_NS_WORK_STATUS,
                    "A",
                    {"version": 1, "items": [ended_item]},
                )

                result = service.restore_notice_undo_local(undo, target_record_id="rec-1")
                self.assertTrue(result["restored_active"])
                active = service._state_store.list_qt_active_items()
                self.assertEqual(len(active), 1)
                self.assertEqual(active[0]["payload"]["status"], "更新")
                summary = service._state_store.get_document(STATE_NS_DAILY_SUMMARY, "2026-05-26")
                self.assertEqual(summary["items"][0]["status"], "进行中")
            finally:
                service._state_store.shutdown_write_worker(timeout=1.0)
                del service
                gc.collect()

    def test_checkpoint_enriches_scope_and_reason_from_qt_active_item(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = self._service(tmpdir)
            try:
                service._state_store.upsert_qt_active_item(
                    {
                        "active_item_id": "aid-reason",
                        "record_id": "rec-reason",
                        "work_type": WORK_TYPE_MAINTENANCE,
                        "notice_type": NOTICE_TYPE_MAINTENANCE,
                        "title": "EA118机房C楼冷却塔清洗",
                        "reason": "5#冷却塔脏堵",
                        "building": "C楼",
                        "building_codes": ["C"],
                        "text": (
                            "【维保通告】状态：开始\n\n"
                            "【名称】EA118机房C楼冷却塔清洗\n\n"
                            "【原因】5#冷却塔脏堵"
                        ),
                    },
                    section="other",
                    origin="portal",
                )

                undo_id = service.create_notice_undo_checkpoint(
                    "delete",
                    {
                        "active_item_id": "aid-reason",
                        "target_record_id": "rec-reason",
                        "work_type": WORK_TYPE_MAINTENANCE,
                        "notice_type": NOTICE_TYPE_MAINTENANCE,
                    },
                    remote_fields={"名称": "EA118机房C楼冷却塔清洗"},
                    scope="C",
                )
                undo = service._state_store.get_notice_undo_action(undo_id)
                available = service.list_available_notice_undos(scope="C")

                self.assertEqual(undo["building_codes"], ["C"])
                self.assertEqual(undo["reason"], "5#冷却塔脏堵")
                self.assertEqual(len(available), 1)
                self.assertTrue(service.create_notice_undo_job(undo_id, scope="C"))
            finally:
                service._state_store.shutdown_write_worker(timeout=1.0)
                del service
                gc.collect()

    def test_multibuilding_undo_is_visible_to_each_related_building(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = self._service(tmpdir)
            try:
                undo_id = service.create_notice_undo_checkpoint(
                    "update",
                    {
                        "scope": "A",
                        "work_type": WORK_TYPE_MAINTENANCE,
                        "notice_type": NOTICE_TYPE_MAINTENANCE,
                        "active_item_id": "aid-multi",
                        "target_record_id": "rec-multi",
                        "title": "A、B楼联合维保",
                        "building": "A楼、B楼",
                        "building_codes": ["A", "B"],
                    },
                    remote_fields={"名称": "A、B楼联合维保"},
                    scope="A",
                )
                self.assertEqual(
                    [item["undo_id"] for item in service.list_available_notice_undos(scope="B")],
                    [undo_id],
                )
            finally:
                service._state_store.shutdown_write_worker(timeout=1.0)

    def test_undo_profession_filters_legacy_snapshots_and_direct_actions(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = self._service(tmpdir)
            try:
                scope = "A"
                ids = {}
                for name, specialty in (("electrical", "电气"), ("hvac", "暖通"), ("shared", "")):
                    ids[name] = service.create_notice_undo_checkpoint(
                        "update", {"scope": scope, "work_type": WORK_TYPE_MAINTENANCE,
                                   "target_record_id": "rec-" + name, "building_codes": [scope]},
                        remote_fields={"名称": "同名维保", "专业": specialty}, scope=scope)
                visible = service.list_available_notice_undos(scope=scope, professions=("电气",))
                self.assertEqual({row["undo_id"] for row in visible}, {ids["electrical"], ids["shared"]})
                with self.assertRaisesRegex(PortalError, "当前专业无权"):
                    service.create_notice_undo_job(ids["hvac"], scope=scope, professions=("电气",))
                available = service._available_undo_map(scope, professions=("电气",))
                self.assertNotIn(ids["hvac"], {row["undo_id"] for row in available.values()})
                self.assertEqual(len(service.list_available_notice_undos(scope=scope)), 3)
                job_id = service.create_notice_undo_job(ids["electrical"], scope=scope, professions=("电气",))
                self.assertEqual(service.get_job(job_id)["request"]["specialty"], "电气")
            finally:
                service._state_store.shutdown_write_worker(timeout=1.0)

    def test_expired_undo_is_rejected_before_job_creation(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = self._service(tmpdir)
            try:
                undo_id = service._state_store.create_notice_undo_action(
                    {
                        "identity_key": "maintenance:active:expired",
                        "action_type": "update",
                        "scope": "A",
                        "work_type": WORK_TYPE_MAINTENANCE,
                        "notice_type": NOTICE_TYPE_MAINTENANCE,
                        "active_item_id": "expired",
                        "created_at": time.time() - 100,
                        "expires_at": time.time() - 1,
                    }
                )
                with self.assertRaisesRegex(Exception, "已过期"):
                    service.create_notice_undo_job(undo_id, scope="A")
                self.assertEqual(
                    service._state_store.get_notice_undo_action(undo_id)["status"],
                    "expired",
                )
            finally:
                service._state_store.shutdown_write_worker(timeout=1.0)

    def test_delete_undo_does_not_recreate_on_transient_query_failure(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = self._service(tmpdir)
            previous = (PortalRuntime.service, PortalRuntime.state_store)
            PortalRuntime.service = service
            PortalRuntime.state_store = service._state_store
            try:
                undo_id = service._state_store.create_notice_undo_action(
                    {
                        "identity_key": "maintenance:target:rec-transient",
                        "action_type": "delete",
                        "scope": "A",
                        "work_type": WORK_TYPE_MAINTENANCE,
                        "notice_type": NOTICE_TYPE_MAINTENANCE,
                        "target_record_id": "rec-transient",
                        "remote": {
                            "missing": False,
                            "fields": {"名称": "A楼瞬时失败测试"},
                        },
                    }
                )
                with patch(
                    "lan_bitable_template_portal.server.external_real_write_guard",
                    return_value={
                        "mock_external": False,
                        "real_write_allowed": True,
                        "reason": "",
                    },
                ), patch(
                    "lan_bitable_template_portal.server.query_record_by_id",
                    return_value=(False, "Data not ready"),
                ), patch(
                    "lan_bitable_template_portal.server.create_bitable_record_fields"
                ) as create_record:
                    with self.assertRaisesRegex(Exception, "Data not ready"):
                        PortalRuntime.execute_notice_undo(undo_id)
                create_record.assert_not_called()
            finally:
                PortalRuntime.service, PortalRuntime.state_store = previous
                service._state_store.shutdown_write_worker(timeout=1.0)

    def test_delete_undo_retry_reuses_recreated_target(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = self._service(tmpdir)
            previous = (PortalRuntime.service, PortalRuntime.state_store)
            PortalRuntime.service = service
            PortalRuntime.state_store = service._state_store
            try:
                undo_id = service._state_store.create_notice_undo_action(
                    {
                        "identity_key": "maintenance:target:rec-deleted",
                        "action_type": "delete",
                        "scope": "A",
                        "work_type": WORK_TYPE_MAINTENANCE,
                        "notice_type": NOTICE_TYPE_MAINTENANCE,
                        "target_record_id": "rec-deleted",
                        "remote": {
                            "missing": False,
                            "fields": {"名称": "A楼重建幂等测试"},
                        },
                    }
                )
                with patch(
                    "lan_bitable_template_portal.server.external_real_write_guard",
                    return_value={
                        "mock_external": False,
                        "real_write_allowed": True,
                        "reason": "",
                    },
                ), patch(
                    "lan_bitable_template_portal.server.query_record_by_id",
                    side_effect=[
                        (False, "RecordIdNotFound"),
                        (True, {"fields": {"名称": "A楼重建幂等测试"}}),
                        (True, {"fields": {"名称": "A楼重建幂等测试"}}),
                    ],
                ), patch(
                    "lan_bitable_template_portal.server.create_bitable_record_fields",
                    return_value=(True, "rec-recreated"),
                ) as create_record, patch(
                    "lan_bitable_template_portal.server.update_bitable_record_fields",
                    return_value=(True, "rec-recreated"),
                ) as update_record, patch.object(
                    service,
                    "restore_notice_undo_local",
                    side_effect=[PortalError("本地恢复暂时失败"), {"restored_active": True}],
                ):
                    with self.assertRaisesRegex(PortalError, "本地恢复暂时失败"):
                        PortalRuntime.execute_notice_undo(undo_id)
                    stored = service._state_store.get_notice_undo_action(undo_id)
                    self.assertEqual(
                        stored["restored_target_record_id"], "rec-recreated"
                    )
                    result = PortalRuntime.execute_notice_undo(undo_id)
                self.assertTrue(result["ok"])
                create_record.assert_called_once()
                self.assertEqual(create_record.call_args.kwargs["client_token"], undo_id)
                update_record.assert_not_called()
            finally:
                PortalRuntime.service, PortalRuntime.state_store = previous
                service._state_store.shutdown_write_worker(timeout=1.0)


if __name__ == "__main__":
    unittest.main()
