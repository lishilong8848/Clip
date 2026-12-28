import sys
import tempfile
import threading
import time
import unittest
from contextlib import closing
from types import SimpleNamespace
from unittest import mock
from pathlib import Path


BIN_DIR = Path(__file__).resolve().parent
if str(BIN_DIR) not in sys.path:
    sys.path.insert(0, str(BIN_DIR))

from lan_bitable_template_portal.portal_service import MaintenancePortalService  # noqa: E402
from lan_bitable_template_portal.portal_service import PortalError  # noqa: E402
from lan_bitable_template_portal.portal_service import NoticeSourcePending  # noqa: E402
from lan_bitable_template_portal.portal_auth import AUTH_COOKIE_NAME, PortalAuthManager  # noqa: E402
from clipflow_backend.main import FastAPIPortalController  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from lan_bitable_template_portal.identity_utils import (  # noqa: E402
    notice_payload_matches_month,
)
from lan_bitable_template_portal.server import PortalRuntime  # noqa: E402
from lan_bitable_template_portal.state_store import LanPortalStateStore  # noqa: E402
from lan_bitable_template_portal import workbench_lite  # noqa: E402
from upload_event_module.config import (  # noqa: E402
    EVENT_NOTICE_FIELDS,
    MAINTENANCE_NOTICE_FIELDS,
    get_field_config,
)
from upload_event_module.building_normalizer import extract_building_codes  # noqa: E402
from upload_event_module.core.parser import extract_event_info  # noqa: E402
from upload_event_module.services.handlers.base import NoticePayload  # noqa: E402
from upload_event_module.services.handlers.event_notice import EventNoticeHandler  # noqa: E402
from upload_event_module.services import feishu_service  # noqa: E402


class NoticeIdentityBoundaryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.service = object.__new__(MaintenancePortalService)

    def test_pasted_independent_update_recovers_only_same_occurrence(self):
        self.service._state_store = mock.Mock()
        self.service._state_store.list_qt_active_items.return_value = []
        self.service._state_store.resolve_notice_identity.return_value = None
        title = "EA118机房A楼电力安全工器具维护"
        fields = {"work_type": "maintenance", "notice_type": "维保通告",
                  "title": title, "building_codes": ["A"], "building": "A楼",
                  "start_time": "2026-11-18T09:30", "end_time": "2026-11-18T18:30"}
        target = {**fields, "status": "开始", "target_record_id": "recFixtureA20261118",
                  "active_item_id": "active-fixture-A"}
        old = {**target, "target_record_id": "recFixtureOld", "active_item_id": "active-fixture-old",
               "start_time": "2026-10-18T09:30", "end_time": "2026-10-18T18:30"}
        wrong_building = {**target, "target_record_id": "recFixtureOther", "active_item_id": "active-fixture-other",
                          "building_codes": ["B"], "building": "B楼"}
        command = {"command_format": "notice_command", "work_type": "maintenance",
                   "_web_action_request": True, "patch": {**fields, "manual": True, "progress": "进度已填写"}}
        for action in ("update", "end"):
            with self.subTest(action=action):
                expanded = self.service.expand_workbench_action_command(
                    {**command, "action": action}, scope="A", ongoing_items=[old, wrong_building, target],
                )
                self.assertEqual(expanded["target_record_id"], target["target_record_id"])
                self.assertEqual(expanded["action"], action)
                self.assertEqual(expanded["progress"], "进度已填写")
                self.assertFalse(expanded.get("source_record_id"))
                html = workbench_lite._detail_form(
                    record=None, ongoing_item=target, scope="A", work_type="maintenance",
                    manual=True, parsed_draft=command["patch"], parsed_action=action,
                )
                self.assertIn(f'data-action="{action}"', html)
                self.assertIn('name="target_record_id" value="recFixtureA20261118"', html)
                self.assertIn('name="active_item_id" value="active-fixture-A"', html)
                self.assertIn('进度已填写', html)
        duplicate = {**target, "target_record_id": "recFixtureSecond", "active_item_id": "active-fixture-second"}
        finished = {**target, "status": "已结束"}
        for rows in ([old, wrong_building], [target, duplicate], [finished]):
            with self.subTest(rows=rows), self.assertRaisesRegex(PortalError, "尚未定位到原通告"):
                self.service.expand_workbench_action_command(
                    {**command, "action": "update"}, scope="A", ongoing_items=rows,
                )

    def test_native_planned_ended_bind_pending_source_is_truthful_and_retry_preserves_end(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        # public_status and the retry worker must check the same fixture account as the POST.
        with mock.patch("lan_bitable_template_portal.portal_auth.get_data_file_path", side_effect=lambda name: str(root / name)):
            auth = PortalAuthManager()
        store = auth._state_store
        self.addCleanup(store.shutdown_write_worker, timeout=2.0)
        self.addCleanup(auth.shutdown)
        self.service._state_store = store
        self.service._work_status_dir = root / "work-status"
        self.service._summary_dir = root / "summaries"
        self.service._legacy_summary_migrated = True
        self.service._summary_lock = threading.RLock()
        self.service._state_version_lock = threading.RLock()
        self.service._state_version = 0
        ended_at = "2026-10-28 10:23:47"
        request = {
            "scope": "A", "binding_context": "planned", "work_type": "maintenance", "notice_type": "维保通告",
            "source_record_id": "rec-source-bind", "target_record_id": "rec-ended-bind",
            "active_item_id": "active-ended-bind", "title": "A楼计划维保", "building": "A楼", "building_code": "A",
        }
        store.upsert_qt_active_item({**request, "record_id": request["target_record_id"], "status": "更新"},
            section="other", origin="portal")
        store.delete_qt_active_item(active_item_id=request["active_item_id"])
        before_identities = store.list_notice_identities(include_deleted=True)
        period = self.service.notice_source_period_snapshot({**request, "plan_month": "10月", "maintenance_cycle": "月"})
        validation = {**request, "_source_period": period, "source_found": True, "target_active": False, "target_finished": True,
            "target_actual_start_ms": self.service._repair_management_datetime_ms("2026-10-28 09:18:22.845"),
            "_target_maintenance_key": ("计划维保", ("A",), "monthly"),
            "target_status": "已结束", "target_ended_at": ended_at, "target_building_codes": ["A"], "_target_active_payload": {}}
        actor = "fixture-bind-user"
        grant = {"access_version": 1, "module_grants_version": 2, "enabled": True,
                 "level": "L4", "scopes": ["A"], "modules": []}
        store.put_auth_permissions({"users": {actor: grant}})
        session_id = "fixture-bind-session"
        store.put_auth_session(auth._secret_hash(session_id), {
            "session_id": session_id, "user": {"open_id": actor}, "expires_at": time.time() + 3600,
        })
        with (
            mock.patch.object(PortalRuntime, "state_store", store),
            mock.patch.object(PortalRuntime, "service", self.service),
            mock.patch.object(PortalRuntime, "auth_manager", auth),
            mock.patch("clipflow_backend.main.LanPortalStateStore", return_value=store),
            mock.patch.object(auth, "scope_allowed", wraps=auth.scope_allowed) as scope_allowed,
            mock.patch.object(self.service, "validate_notice_identity_binding", return_value=validation) as validate,
            mock.patch.object(self.service, "_source_record_in_scope_snapshot", return_value={
                "record_id": request["source_record_id"], "work_type": "maintenance",
                "display_fields": {"计划维护月份": "10月", "维护周期": "月"},
            }),
            mock.patch.object(self.service, "sync_notice_source_ended_fields", side_effect=[
                NoticeSourcePending("源表状态字段元信息缺失，后台将重新读取字段定义后重试，未猜测写入。"), True,
            ]) as sync,
            mock.patch.object(self.service, "_mark_local_notice_finished_from_target", wraps=self.service._mark_local_notice_finished_from_target) as finish,
            mock.patch.object(store, "upsert_notice_identity", wraps=store.upsert_notice_identity) as save_identity,
            mock.patch.object(store, "upsert_qt_active_item", wraps=store.upsert_qt_active_item) as revive,
            mock.patch.object(store, "enqueue_outbox_event", wraps=store.enqueue_outbox_event) as enqueue,
            mock.patch.object(store, "upsert_runtime_queue_item", wraps=store.upsert_runtime_queue_item) as queue,
            mock.patch.object(PortalRuntime, "enqueue_initial_message_or_upload_job") as background,
        ):
            controller = FastAPIPortalController(host="127.0.0.1", port=18766)
            with closing(TestClient(controller._build_app())) as client:
                client.cookies.set(AUTH_COOKIE_NAME, session_id)
                denied = client.post("/api/notice-identity/bind", json=request)
                self.assertEqual(denied.status_code, 403, denied.text)
                self.assertEqual(denied.json()["error_code"], "module_access_denied")
                with auth._lock:
                    auth._save_permissions_locked({"users": {actor: {**grant, "modules": ["maintenance"]}}})
                denied = client.post("/api/notice-identity/bind", json={**request, "scope": "B"})
                self.assertEqual(denied.status_code, 403, denied.text)
                self.assertIn("无权访问", denied.json()["error"])
                # A directory cannot be opened as a database, even if an auth cleanup worker runs.
                with mock.patch.object(auth, "_state_store", LanPortalStateStore(root)):
                    unavailable = client.post("/api/notice-identity/bind", json=request)
                self.assertEqual(unavailable.status_code, 503, unavailable.text)
                self.assertEqual(store.list_documents("notice_manual_binding_wait"), [])
                validate.assert_not_called()
                sync.assert_not_called()

                pending = client.post("/api/notice-identity/bind", json={
                    **request, "_target_actual_start_ms": 42, "_target_maintenance_key": ["other"],
                })
                self.assertEqual(pending.status_code, 200, pending.text)
                self.assertTrue(pending.json()["data"]["binding_pending"])
                self.assertEqual(pending.json()["data"]["auth"]["allowed_scopes"], ["A"])
                operation = pending.json()["data"]["binding_id"]
                wait, = store.list_documents("notice_manual_binding_wait")
                self.assertEqual((wait["payload"]["operation_id"], wait["payload"]["state"]), (operation, "pending"))
                query = {key: request[key] for key in ("scope", "work_type", "source_record_id")}
                status = client.get("/api/notice-identity/bind-wait", params=query)
                self.assertEqual(status.json()["data"]["state"], "pending")
                self.assertEqual(sync.call_args.args[0]["ended_at"], ended_at)
                self.assertEqual(sync.call_args.args[0]["_target_actual_start_ms"], validation["target_actual_start_ms"])
                self.assertEqual(sync.call_args.args[0]["_target_maintenance_key"], validation["_target_maintenance_key"])
                save_identity.assert_not_called()
                finish.assert_not_called()
                revive.assert_not_called()
                enqueue.assert_not_called()
                queue.assert_not_called()
                background.assert_not_called()
                self.assertEqual(store.list_notice_identities(include_deleted=True), before_identities)
                self.assertEqual(store.list_documents("notice_action_job"), [])
                self.assertEqual(store.list_visible_qt_active_items(), [])

                retried = client.post("/api/notice-identity/bind", json=request)
                self.assertEqual(retried.status_code, 200, retried.text)
                data = retried.json()["data"]
                self.assertTrue(data["target_finished"])
                self.assertEqual(data["target_ended_at"], ended_at)
                self.assertEqual(sync.call_count, 2)
                self.assertEqual(sync.call_args.args[0]["ended_at"], ended_at)
                self.assertEqual(sync.call_args.args[0]["_target_actual_start_ms"], validation["target_actual_start_ms"])
                self.assertEqual(sync.call_args.args[0]["_target_maintenance_key"], validation["_target_maintenance_key"])
                self.assertEqual(sync.call_args.kwargs, {"read_only": True})
                save_identity.assert_not_called()
                finish.assert_called_once()
                self.assertEqual(finish.call_args.kwargs["ended_at"], ended_at)
                identity = store.resolve_notice_identity(work_type="maintenance", source_record_id=request["source_record_id"])
                self.assertEqual(identity["payload"]["ended_at"], ended_at)
                self.assertEqual(identity["payload"]["status"], "已结束")
                status = client.get("/api/notice-identity/bind-wait", params=query).json()["data"]
                self.assertEqual(status["state"], "done")
                wait, = store.list_documents("notice_manual_binding_wait")
                self.assertEqual((wait["payload"]["operation_id"], wait["payload"]["state"]), (operation, "done"))
                self.assertEqual(status["target_record_id"], request["target_record_id"])
                self.assertTrue(status["target_finished"])
                with mock.patch.object(store, "resolve_notice_identity", return_value={
                    **identity, "target_record_id": "rec-rebound",
                }):
                    self.assertEqual(client.get("/api/notice-identity/bind-wait", params=query).json()["data"]["state"], "")
                local = self.service._load_work_status_locked(building_code="A")["items"]
                self.assertEqual([(row["status"], row["ended_at"]) for row in local], [("已结束", ended_at)])
                restored = store.restore_live_portal_qt_active_items(force=True, grace_seconds=0)
                self.assertEqual(restored["restored"], 0)
                self.assertEqual(store.list_visible_qt_active_items(), [])
                revive.assert_not_called()
                enqueue.assert_not_called()
                queue.assert_not_called()
                background.assert_not_called()
                self.assertGreaterEqual(sum(
                    s["user"]["open_id"] == actor and scope == "A"
                    for (s, scope), _ in scope_allowed.call_args_list
                ), 2)
                for call in validate.call_args_list:
                    self.assertEqual(call.kwargs["scope"], "A")
                    self.assertTrue(call.kwargs["allow_finished"])
                    self.assertTrue(call.kwargs["fresh_target"])
                    self.assertFalse(call.kwargs["allow_unscoped_target"])

    def test_start_never_reuses_missing_ended_or_unrelated_target(self):
        prepared = {"action": "start", "work_type": "maintenance", "notice_type": "维保通告",
                    "source_record_id": "rec-source", "target_record_id": "rec-old",
                    "title": "EA118机房C栋BA系统软件维护", "building_codes": ["C"]}
        cases = [
            (False, "RecordIdNotFound"),
            (False, "timeout"),
            (True, {"fields": {"名称": "EA118机房C楼电池内阻刷新维护", "楼栋": "C楼", "维保状态": "结束"}}),
            (True, {"fields": {"名称": "EA118机房C楼电池内阻刷新维护", "楼栋": "C楼", "维保状态": "开始"}}),
            (True, {"fields": {"名称": "EA118机房D楼BA系统软件维护", "楼栋": "D楼", "维保状态": "开始"}}),
            (True, {"fields": {"名称": "EA118机房C楼BA系统软件维护", "楼栋": "C楼", "维保状态": "未开始"}}),
        ]
        with mock.patch.object(PortalRuntime, "service", self.service), \
                mock.patch("lan_bitable_template_portal.server.external_real_write_guard", return_value={
                    "mock_external": False, "real_write_allowed": True}), \
                mock.patch("lan_bitable_template_portal.server.create_bitable_record_by_payload") as create, \
                mock.patch("lan_bitable_template_portal.server.update_bitable_record_fields") as update:
            for response in cases:
                with self.subTest(response=response), mock.patch(
                        "lan_bitable_template_portal.server.query_record_by_id", return_value=response) as query:
                    with self.assertRaises(PortalError):
                        PortalRuntime._execute_backend_prepared_upload(dict(prepared))
                    query.assert_called_once_with("rec-old", "维保通告")
            create.assert_not_called()
            update.assert_not_called()

    def test_start_reuses_live_matching_target_for_each_non_event_type(self):
        for notice_type in ("维保通告", "变更通告", "设备检修", "设备轮巡", "设备调整", "上电通告", "下电通告"):
            work_type = PortalRuntime._notice_work_type_from_notice_type(notice_type)
            config = get_field_config(notice_type)
            fields = {config.get("title") or config.get("name") or "名称": [{"text": "EA118机房C楼同一操作"}],
                      config.get("building") or config.get("building_codes") or "楼栋": ["C楼"],
                      config["status"]: "开始"}
            prepared = {"work_type": work_type, "target_record_id": "rec-live", "title": "EA118机房C栋同一操作",
                        "building_codes": ["C"], "action": "start"}
            with self.subTest(type=notice_type), mock.patch.object(PortalRuntime, "service", self.service), \
                    mock.patch("lan_bitable_template_portal.server.external_real_write_guard", return_value={"mock_external": False}), \
                    mock.patch("lan_bitable_template_portal.server.query_record_by_id", return_value=(True, {"fields": fields})) as query:
                self.assertEqual(PortalRuntime._existing_target_for_prepared_start(prepared, notice_type), "rec-live")
                query.assert_called_once()

    def test_start_uses_saved_target_even_when_titles_no_longer_match(self):
        prepared = {"action": "start", "work_type": "maintenance",
                    "source_record_id": "rec-plan", "active_item_id": "active-notice",
                    "target_record_id": "rec-live", "title": "EA118_C01机房C楼重新命名", "building_codes": ["C"]}
        store = mock.Mock()
        store.resolve_notice_identity.return_value = {
            "source_record_id": "rec-plan", "active_item_id": "active-notice", "target_record_id": "rec-live",
        }
        fields = {"名称": "EA118机房C楼原维护名称", "楼栋": ["C楼"], "维保状态": "开始"}
        with mock.patch.object(PortalRuntime, "service", self.service), mock.patch.object(
                PortalRuntime, "state_store", store), mock.patch(
                "lan_bitable_template_portal.server.external_real_write_guard",
                return_value={"mock_external": False}), mock.patch(
                "lan_bitable_template_portal.server.query_record_by_id",
                return_value=(True, {"record_id": "rec-live", "fields": fields})) as query:
            for request in (prepared, {**prepared, "target_record_id": ""}):
                self.assertEqual(PortalRuntime._existing_target_for_prepared_start(request, "维保通告"), "rec-live")
            self.assertEqual(query.call_args_list, [mock.call("rec-live", "维保通告")] * 2)
            query.reset_mock()
            with self.assertRaisesRegex(PortalError, "记录ID不一致"):
                PortalRuntime._existing_target_for_prepared_start({**prepared, "target_record_id": "rec-other"}, "维保通告")
            query.assert_not_called()
            fields["楼栋"] = ["D楼"]
            with self.assertRaisesRegex(PortalError, "楼栋不一致"):
                PortalRuntime._existing_target_for_prepared_start(prepared, "维保通告")

    def test_generated_maintenance_passes_plan_id_with_edited_title(self):
        service = self.service
        service.ensure_snapshot_loaded = mock.Mock()
        service._records = [{"record_id": "rec-plan", "display_fields": {"楼栋": "C楼", "维护总项": "旧标题"}}]
        service._recipients_for_building = mock.Mock(return_value=("C", ["fixture-recipient"], ""))
        callback = mock.Mock()
        item = {"record_id": "rec-plan", "text": "【维保通告】状态：开始\n【名称】C楼新标题"}
        with mock.patch("lan_bitable_template_portal.portal_service.external_real_write_guard",
                        return_value={"mock_external": True}):
            service.assert_generated_items_allowed([item], scope="C")
            result, = service.send_generated_templates([item], notice_callback=callback)
        self.assertTrue(result["ok"], result)
        callback.assert_called_once()
        self.assertEqual(callback.call_args.args[0]["source_record_id"], "rec-plan")
        self.assertEqual(callback.call_args.args[0]["title"], "EA118_C01机房C楼新标题")
        self.assertIn("【名称】EA118_C01机房C楼新标题", callback.call_args.args[0]["text"])
        with self.assertRaisesRegex(PortalError, "无权"):
            service.assert_generated_items_allowed([item], scope="D")

    def test_source_binding_reads_only_live_target_without_stale_snapshot_fallback(self):
        service = self.service
        service._state_store = mock.Mock()
        service._state_store.get_repair_snapshot_meta.return_value = {}
        service._state_store.list_visible_qt_active_items.return_value = []
        service._state_store.resolve_notice_identity.return_value = None
        service._source_record_in_scope_snapshot = mock.Mock(return_value={"record_id": "rec-source"})
        service._load_table_fields = mock.Mock(return_value=([], {}))
        service._target_snapshot_active_payload = mock.Mock(return_value={"active_item_id": "active-live"})
        stale = {"record_id": "rec-target", "display_fields": {"名称": "旧缓存", "维保状态": "开始", "楼栋": "C楼"}}
        service._target_records_for_notice_type = mock.Mock(return_value=[stale])
        service._load_table_records_by_ids = mock.Mock()
        with mock.patch("lan_bitable_template_portal.portal_service.config") as config:
            config.app_token = "app-test"
            config.get_table_id.return_value = "table-test"
            for records in ([], [{**stale, "display_fields": {"维保状态": "开始", "楼栋": "D楼"}}]):
                with self.subTest(records=records):
                    service._load_table_records_by_ids.return_value = records
                    with self.assertRaises(PortalError):
                        service.validate_notice_identity_binding(scope="C", work_type="maintenance",
                            source_record_id="rec-source", target_record_id="rec-target", fresh_target=True)
            service._load_table_records_by_ids.side_effect = OSError("offline")
            with self.assertRaisesRegex(PortalError, "关联未修改"):
                service.validate_notice_identity_binding(scope="C", work_type="maintenance",
                    source_record_id="rec-source", target_record_id="rec-target", fresh_target=True)
            service._load_table_records_by_ids.side_effect = None
            service._load_table_records_by_ids.return_value = [stale]
            result = service.validate_notice_identity_binding(scope="C", work_type="maintenance",
                source_record_id="rec-source", target_record_id="rec-target", fresh_target=True)
        self.assertTrue(result["target_active"])
        self.assertEqual(result["target_record_id"], "rec-target")
        self.assertEqual(service._load_table_records_by_ids.call_args.kwargs["record_ids"], ["rec-target"])
        service._target_records_for_notice_type.assert_not_called()
        service._state_store.upsert_notice_identity.assert_not_called()

    def test_delete_never_replaces_explicit_target_after_identity_rebind(self):
        for work in ('maintenance', 'change', 'repair', 'power', 'polling', 'adjust'):
            with self.subTest(work=work):
                store = mock.Mock()
                store.resolve_notice_identity.return_value = {
                    'work_type': work, 'active_item_id': 'same-active', 'target_record_id': 'rec-new', 'payload': {}}
                with mock.patch.object(PortalRuntime, 'state_store', store), \
                        mock.patch('lan_bitable_template_portal.server.delete_bitable_record') as delete, \
                        mock.patch('lan_bitable_template_portal.server.query_record_by_id') as query:
                    result = PortalRuntime.execute_local_delete_active_item({'work_type': work,
                        'active_item_id': 'same-active', 'target_record_id': 'rec-confirmed', 'record_id': 'rec-confirmed'})
                self.assertFalse(result['ok'])
                self.assertTrue(result['conflict'])
                self.assertFalse(result['remote_deleted'])
                self.assertEqual(result['record_id'], 'rec-confirmed')
                delete.assert_not_called()
                query.assert_not_called()

    def test_bitable_data_not_ready_retries_idempotent_request(self) -> None:
        class FakeResponse:
            def __init__(self, code: int) -> None:
                self.code = code

            def success(self) -> bool:
                return self.code == 0

        responses = [FakeResponse(1254607), FakeResponse(0)]
        with mock.patch.object(feishu_service.time, "sleep") as sleep_mock:
            result = feishu_service._with_bitable_data_ready_retry(
                lambda _token: responses.pop(0)
            )

        self.assertTrue(result.success())
        sleep_mock.assert_called_once_with(1.0)

    def test_bitable_data_not_ready_remains_distinct_from_missing_record(self) -> None:
        class FakeResponse:
            code = 1254607

            @staticmethod
            def success() -> bool:
                return False

        with mock.patch.object(feishu_service.time, "sleep") as sleep_mock:
            result = feishu_service._with_bitable_data_ready_retry(
                lambda _token: FakeResponse()
            )

        self.assertEqual(result.code, 1254607)
        self.assertEqual(sleep_mock.call_count, 3)
        self.assertTrue(
            PortalRuntime._remote_record_data_not_ready(
                "查询记录失败: 1254607 - Data not ready, please try again later"
            )
        )
        self.assertFalse(
            PortalRuntime._remote_record_not_found(
                "查询记录失败: 1254607 - Data not ready, please try again later"
            )
        )

    def test_qt_active_notice_month_visibility_uses_business_dates(self) -> None:
        current = {
            "text": "【维保通告】状态：开始\n【时间】2026-07-08 09:00~2026-07-08 18:00"
        }
        old = {
            "text": "【变更通告】状态：更新\n【时间】2026-04-08 09:00~2026-04-08 18:00"
        }
        cross_month = {
            "start_time": "2026-06-28 09:00",
            "end_time": "2026-08-02 18:00",
        }
        updated_this_month = {
            "start_time": "2026-04-08 09:00",
            "end_time": "2026-04-08 18:00",
            "actions": [{"action": "update", "time": "2026-07-08 10:00"}],
        }

        self.assertTrue(
            notice_payload_matches_month(current, month_key="2026-07")
        )
        self.assertFalse(notice_payload_matches_month(old, month_key="2026-07"))
        self.assertTrue(
            notice_payload_matches_month(cross_month, month_key="2026-07")
        )
        self.assertTrue(
            notice_payload_matches_month(updated_this_month, month_key="2026-07")
        )
        self.assertTrue(
            notice_payload_matches_month(
                {"text": "【维保通告】状态：开始\n【名称】无日期通告"},
                month_key="2026-07",
            )
        )

    def test_qt_active_notice_month_visibility_ignores_root_cache_timestamp(self) -> None:
        payload = {
            "time_str": "2026-04-08 09:00~2026-04-08 18:00",
            "created_at": "2026-07-08 09:00",
            "last_updated_at": "2026-07-08 10:00",
        }

        self.assertFalse(
            notice_payload_matches_month(payload, month_key="2026-07")
        )

    def test_source_record_id_is_not_treated_as_target_record_id(self) -> None:
        payload = {
            "action": "update",
            "source_record_id": "recSource123",
            "target_record_id": "recSource123",
            "record_id": "recSource123",
        }

        result = self.service._target_record_id_from_request_payload(
            payload,
            source_record_id="recSource123",
            action="update",
        )

        self.assertEqual(result, "")

    def test_explicit_target_record_id_is_preserved(self) -> None:
        payload = {
            "action": "end",
            "source_record_id": "recSource123",
            "target_record_id": "recTarget456",
            "record_id": "recSource123",
        }

        result = self.service._target_record_id_from_request_payload(
            payload,
            source_record_id="recSource123",
            action="end",
        )

        self.assertEqual(result, "recTarget456")

    def test_record_id_alias_can_supply_target_for_update(self) -> None:
        payload = {
            "action": "update",
            "source_record_id": "recSource123",
            "record_id": "recTarget456",
        }

        result = self.service._target_record_id_from_request_payload(
            payload,
            source_record_id="recSource123",
            action="update",
        )

        self.assertEqual(result, "recTarget456")

    def test_local_record_id_alias_is_ignored(self) -> None:
        payload = {
            "action": "update",
            "source_record_id": "recSource123",
            "record_id": "localid-abc",
        }

        result = self.service._target_record_id_from_request_payload(
            payload,
            source_record_id="recSource123",
            action="update",
        )

        self.assertEqual(result, "")

    def test_stale_qt_snapshot_preserves_all_portal_ongoing_notice_types(self) -> None:
        notice_types = (
            ("maintenance", "维保通告"),
            ("change", "变更通告"),
            ("repair", "设备检修"),
            ("power", "上电通告"),
            ("power", "下电通告"),
            ("polling", "设备轮巡"),
            ("adjust", "设备调整"),
        )
        with tempfile.TemporaryDirectory() as tmp:
            store = LanPortalStateStore(Path(tmp) / "state.sqlite3")
            expected_ids = set()
            for index, (work_type, notice_type) in enumerate(notice_types, start=1):
                active_item_id = f"portal-active-{index}"
                expected_ids.add(active_item_id)
                self.assertTrue(
                    store.upsert_qt_active_item(
                        {
                            "active_item_id": active_item_id,
                            "target_record_id": f"recPortal{index}",
                            "work_type": work_type,
                            "notice_type": notice_type,
                            "status": "开始",
                            "text": f"【{notice_type}】状态：开始\n【名称】后端最新通告{index}",
                            "lan_created_from_portal": True,
                        },
                        section="other",
                        origin="portal",
                    )
                )
            self.assertTrue(
                store.upsert_qt_active_item(
                    {
                        "active_item_id": "qt-active-1",
                        "target_record_id": "recQt1",
                        "work_type": "maintenance",
                        "notice_type": "维保通告",
                        "status": "开始",
                        "text": "【维保通告】状态：开始\n【名称】Qt通告",
                    },
                    section="other",
                    origin="qt",
                )
            )

            result = store.replace_qt_active_items_from_payload(
                {
                    "version": 2,
                    "event": [],
                    "other": [
                        {
                            "data": {
                                "active_item_id": "qt-active-1",
                                "target_record_id": "recQt1",
                                "work_type": "maintenance",
                                "notice_type": "维保通告",
                                "status": "更新",
                                "text": "【维保通告】状态：更新\n【名称】Qt通告",
                            }
                        },
                        {
                            "data": {
                                "active_item_id": "portal-active-3",
                                "target_record_id": "recPortal3",
                                "work_type": "repair",
                                "notice_type": "设备检修",
                                "status": "开始",
                                "text": "【设备检修】状态：开始\n【标题】过期的检修快照",
                                "lan_created_from_portal": True,
                            }
                        },
                    ],
                }
            )

            active_rows = store.list_qt_active_items(include_deleted=False)
            active_by_id = {
                str(row.get("active_item_id") or ""): row for row in active_rows
            }
            self.assertTrue(expected_ids.issubset(active_by_id))
            self.assertIn("qt-active-1", active_by_id)
            self.assertEqual(result["deleted"], 0)
            self.assertEqual(
                active_by_id["portal-active-3"]["payload"]["text"],
                "【设备检修】状态：开始\n【名称】后端最新通告3",
            )

    def test_stale_qt_snapshot_does_not_restore_explicitly_deleted_item(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = LanPortalStateStore(Path(tmp) / "state.sqlite3")
            payload = {
                "active_item_id": "qt-deleted-1",
                "target_record_id": "recQtDeleted1",
                "work_type": "maintenance",
                "notice_type": "维保通告",
                "status": "开始",
                "text": "【维保通告】状态：开始\n【名称】已结束通告",
            }
            self.assertTrue(
                store.upsert_qt_active_item(
                    payload,
                    section="other",
                    origin="qt",
                )
            )
            self.assertTrue(
                store.delete_qt_active_item(active_item_id="qt-deleted-1")
            )

            result = store.replace_qt_active_items_from_payload(
                {
                    "version": 2,
                    "event": [],
                    "other": [{"data": payload}],
                }
            )

            self.assertEqual(store.list_qt_active_items(include_deleted=False), [])
            deleted_rows = store.list_qt_active_items(include_deleted=True)
            self.assertEqual(len(deleted_rows), 1)
            self.assertIsNotNone(deleted_rows[0]["deleted_at"])
            self.assertEqual(result["preserved"], 1)

    def test_stale_qt_delta_does_not_revive_explicitly_deleted_item(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = LanPortalStateStore(Path(tmp) / "state.sqlite3")
            payload = {
                "active_item_id": "qt-delta-deleted-1",
                "target_record_id": "recQtDeltaDeleted1",
                "work_type": "maintenance",
                "notice_type": "维保通告",
                "status": "更新",
                "text": "【维保通告】状态：更新\n【名称】已结束旧通告",
            }
            self.assertTrue(
                store.upsert_qt_active_item(
                    payload,
                    section="other",
                    origin="qt",
                )
            )
            self.assertTrue(
                store.delete_qt_active_item(active_item_id="qt-delta-deleted-1")
            )

            self.assertFalse(
                store.upsert_qt_active_item(
                    payload,
                    section="other",
                    origin="qt",
                )
            )
            self.assertEqual(store.list_qt_active_items(include_deleted=False), [])

            self.assertTrue(
                store.upsert_qt_active_item(
                    payload,
                    section="other",
                    origin="notice_undo",
                    allow_revive=True,
                )
            )
            self.assertEqual(
                {
                    row["active_item_id"]
                    for row in store.list_qt_active_items(include_deleted=False)
                },
                {"qt-delta-deleted-1"},
            )

    def test_live_portal_identity_repairs_snapshot_deleted_items_for_all_types(self) -> None:
        notice_types = (
            ("maintenance", "维保通告"),
            ("change", "变更通告"),
            ("repair", "设备检修"),
            ("power", "上电通告"),
            ("power", "下电通告"),
            ("polling", "设备轮巡"),
            ("adjust", "设备调整"),
        )
        with tempfile.TemporaryDirectory() as tmp:
            store = LanPortalStateStore(Path(tmp) / "state.sqlite3")
            expected_ids = set()
            for index, (work_type, notice_type) in enumerate(notice_types, start=1):
                active_item_id = f"repairable-portal-{index}"
                expected_ids.add(active_item_id)
                payload = {
                    "active_item_id": active_item_id,
                    "target_record_id": f"recRepairable{index}",
                    "work_type": work_type,
                    "notice_type": notice_type,
                    "status": "更新",
                    "text": f"【{notice_type}】状态：更新\n【名称】待恢复通告{index}",
                    "lan_created_from_portal": True,
                }
                self.assertTrue(
                    store.upsert_qt_active_item(
                        payload,
                        section="other",
                        origin="portal",
                    )
                )
                self.assertTrue(
                    store.delete_qt_active_item(active_item_id=active_item_id)
                )
                store.upsert_notice_identity(
                    payload,
                    origin="newer_live_confirmation",
                )

            result = store.restore_live_portal_qt_active_items(
                force=True,
                grace_seconds=0,
            )

            active_ids = {
                str(row.get("active_item_id") or "")
                for row in store.list_qt_active_items(include_deleted=False)
            }
            self.assertEqual(result["restored"], len(notice_types))
            self.assertEqual(active_ids, expected_ids)

    def test_stale_live_identity_does_not_restore_deleted_portal_item(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = LanPortalStateStore(Path(tmp) / "state.sqlite3")
            payload = {
                "active_item_id": "stale-live-portal-1",
                "target_record_id": "recStaleLivePortal1",
                "work_type": "repair",
                "notice_type": "设备检修",
                "status": "更新",
                "text": "【设备检修】状态：更新\n【标题】旧版本已结束检修",
                "lan_created_from_portal": True,
            }
            self.assertTrue(
                store.upsert_qt_active_item(
                    payload,
                    section="other",
                    origin="portal",
                )
            )
            self.assertTrue(
                store.delete_qt_active_item(active_item_id="stale-live-portal-1")
            )

            result = store.restore_live_portal_qt_active_items(
                force=True,
                grace_seconds=0,
            )

            self.assertEqual(result["restored"], 0)
            self.assertEqual(store.list_qt_active_items(include_deleted=False), [])

    def test_live_portal_identity_does_not_restore_ended_item(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = LanPortalStateStore(Path(tmp) / "state.sqlite3")
            payload = {
                "active_item_id": "ended-portal-1",
                "target_record_id": "recEndedPortal1",
                "work_type": "repair",
                "notice_type": "设备检修",
                "status": "更新",
                "text": "【设备检修】状态：更新\n【标题】已结束检修",
                "lan_created_from_portal": True,
            }
            self.assertTrue(
                store.upsert_qt_active_item(
                    payload,
                    section="other",
                    origin="portal",
                )
            )
            self.assertTrue(
                store.delete_qt_active_item(active_item_id="ended-portal-1")
            )
            store.upsert_notice_identity(
                {
                    **payload,
                    "status": "已结束",
                    "text": "【设备检修】状态：结束\n【标题】已结束检修",
                },
                origin="action_success",
            )

            result = store.restore_live_portal_qt_active_items(
                force=True,
                grace_seconds=0,
            )

            self.assertEqual(result["restored"], 0)
            self.assertEqual(store.list_qt_active_items(include_deleted=False), [])

    def test_live_portal_identity_does_not_restore_discarded_route_duplicate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = LanPortalStateStore(Path(tmp) / "state.sqlite3")
            base = {
                "work_type": "repair",
                "notice_type": "设备检修",
                "status": "更新",
                "match_key": "repair-route-1",
                "text": "【设备检修】状态：更新\n【标题】同一路由检修",
                "lan_created_from_portal": True,
            }
            store.upsert_qt_active_item(
                {
                    **base,
                    "active_item_id": "route-survivor",
                    "target_record_id": "recRouteSurvivor",
                },
                section="other",
                origin="portal",
            )
            store.upsert_qt_active_item(
                {
                    **base,
                    "active_item_id": "route-discarded",
                    "target_record_id": "recRouteDiscarded",
                },
                section="other",
                origin="portal",
            )
            store.delete_qt_active_item(active_item_id="route-discarded")

            result = store.restore_live_portal_qt_active_items(
                force=True,
                grace_seconds=0,
            )

            self.assertEqual(result["restored"], 0)
            self.assertEqual(
                {
                    row["active_item_id"]
                    for row in store.list_qt_active_items(include_deleted=False)
                },
                {"route-survivor"},
            )

    def test_command_expansion_keeps_source_for_later_target_resolution(self) -> None:
        payload = {
            "command_format": "notice_command",
            "action": "update",
            "scope": "C",
            "work_type": "maintenance",
            "source_record_id": "recSource123",
            "record_id": "recSource123",
            "patch": {
                "title": "测试维保",
                "source_record_id": "recSource123",
                "record_id": "recSource123",
            },
        }

        result = self.service.expand_workbench_action_command(
            payload,
            scope="C",
            ongoing_items=[],
        )

        self.assertEqual(result.get("source_record_id"), "recSource123")
        self.assertFalse(result.get("target_record_id"))

    def test_command_expansion_recovers_cross_day_target_from_identity_map(self) -> None:
        class IdentityStore:
            @staticmethod
            def resolve_notice_identity(**_kwargs):
                return {
                    "work_type": "maintenance",
                    "notice_type": "维保通告",
                    "active_item_id": "active-maintenance-1",
                    "source_record_id": "recSource123",
                    "target_record_id": "recTarget456",
                    "building_codes": ["C"],
                    "payload": {
                        "title": "昨天已更新的维保通告",
                        "building": "C楼",
                        "maintenance_cycle": "每月",
                    },
                }

        self.service._state_store = IdentityStore()
        payload = {
            "command_format": "notice_command",
            "action": "update",
            "scope": "C",
            "work_type": "maintenance",
            "source_record_id": "recSource123",
            "record_id": "recSource123",
            "patch": {
                "title": "今天再次更新的维保通告",
                "source_record_id": "recSource123",
                "record_id": "recSource123",
                "progress": "今天继续更新",
            },
        }

        result = self.service.expand_workbench_action_command(
            payload,
            scope="C",
            ongoing_items=[],
        )

        self.assertEqual(result.get("target_record_id"), "recTarget456")
        self.assertEqual(result.get("record_id"), "recTarget456")
        self.assertEqual(result.get("active_item_id"), "active-maintenance-1")
        self.assertEqual(result.get("title"), "今天再次更新的维保通告")
        self.assertEqual(result.get("maintenance_cycle"), "每月")

    def test_command_expansion_recovers_cross_day_target_from_work_status(self) -> None:
        class EmptyIdentityStore:
            @staticmethod
            def resolve_notice_identity(**_kwargs):
                return None

        self.service._state_store = EmptyIdentityStore()
        self.service._summary_lock = threading.RLock()
        self.service._load_work_status_items_locked = lambda _scope: [
            {
                "work_type": "maintenance",
                "source_record_id": "recSource123",
                "target_record_id": "recTarget456",
                "status": "进行中",
            }
        ]

        result = self.service.expand_workbench_action_command(
            {
                "command_format": "notice_command",
                "action": "update",
                "scope": "C",
                "work_type": "maintenance",
                "source_record_id": "recSource123",
                "patch": {
                    "title": "跨天维保更新",
                    "source_record_id": "recSource123",
                    "progress": "今天继续更新",
                },
            },
            scope="C",
            ongoing_items=[],
        )

        self.assertEqual(result.get("target_record_id"), "recTarget456")
        self.assertEqual(result.get("record_id"), "recTarget456")

    def test_command_expansion_unwraps_sqlite_qt_active_row(self) -> None:
        self.service._is_ongoing_hidden = lambda _item: False
        result = self.service.expand_workbench_action_command(
            {
                "command_format": "notice_command",
                "action": "update",
                "scope": "C",
                "work_type": "maintenance",
                "active_item_id": "active-maintenance-1",
                "patch": {"progress": "继续更新"},
            },
            scope="C",
            ongoing_items=[
                {
                    "active_item_id": "active-maintenance-1",
                    "record_id": "recTarget456",
                    "notice_type": "维保通告",
                    "payload": {
                        "work_type": "maintenance",
                        "source_record_id": "recSource123",
                        "building": "C楼",
                        "building_codes": ["C"],
                        "title": "跨天维保更新",
                    },
                }
            ],
        )

        self.assertEqual(result.get("target_record_id"), "recTarget456")
        self.assertEqual(result.get("record_id"), "recTarget456")
        self.assertEqual(result.get("source_record_id"), "recSource123")

    def test_all_notice_types_recover_cross_day_update_and_end_target(self) -> None:
        notice_types = {
            "maintenance": "维保通告",
            "change": "变更通告",
            "repair": "设备检修",
            "power": "上电通告",
            "polling": "设备轮巡",
            "adjust": "设备调整",
        }

        class IdentityStore:
            @staticmethod
            def resolve_notice_identity(**kwargs):
                work_type = str(kwargs.get("work_type") or "")
                return {
                    "work_type": work_type,
                    "notice_type": notice_types[work_type],
                    "active_item_id": f"active-{work_type}",
                    "source_record_id": (
                        f"source-{work_type}"
                        if work_type in {"maintenance", "change", "repair"}
                        else ""
                    ),
                    "target_record_id": f"target-{work_type}",
                    "building_codes": ["C"],
                    "status": "进行中",
                    "payload": {
                        "title": f"跨天{notice_types[work_type]}",
                        "building": "C楼",
                        "updated_at": "2026-07-14 18:00",
                    },
                }

        self.service._state_store = IdentityStore()
        for work_type, notice_type in notice_types.items():
            for action in ("update", "end"):
                with self.subTest(work_type=work_type, action=action):
                    source_record_id = (
                        f"source-{work_type}"
                        if work_type in {"maintenance", "change", "repair"}
                        else ""
                    )
                    result = self.service.expand_workbench_action_command(
                        {
                            "command_format": "notice_command",
                            "action": action,
                            "scope": "C",
                            "work_type": work_type,
                            "notice_type": notice_type,
                            "active_item_id": f"active-{work_type}",
                            "source_record_id": source_record_id,
                            "patch": {
                                "title": f"今天继续{notice_type}",
                                "progress": "今天继续处理",
                                "manual": work_type in {"power", "polling", "adjust"},
                            },
                        },
                        scope="C",
                        ongoing_items=[],
                    )

                    self.assertEqual(
                        result.get("target_record_id"), f"target-{work_type}"
                    )
                    self.assertEqual(result.get("record_id"), f"target-{work_type}")
                    self.assertEqual(result.get("active_item_id"), f"active-{work_type}")
                    self.assertEqual(result.get("title"), f"今天继续{notice_type}")

    def test_command_expansion_preserves_explicit_target_record(self) -> None:
        payload = {
            "command_format": "notice_command",
            "action": "update",
            "scope": "C",
            "work_type": "maintenance",
            "source_record_id": "recSource123",
            "target_record_id": "recTarget456",
            "record_id": "recSource123",
            "patch": {
                "title": "测试维保",
                "source_record_id": "recSource123",
                "record_id": "recSource123",
            },
        }

        result = self.service.expand_workbench_action_command(
            payload,
            scope="C",
            ongoing_items=[],
        )

        self.assertEqual(result.get("source_record_id"), "recSource123")
        self.assertEqual(result.get("target_record_id"), "recTarget456")
        self.assertEqual(result.get("record_id"), "recTarget456")

    def test_action_response_time_uses_web_actual_action_time(self) -> None:
        self.assertEqual(
            MaintenancePortalService._action_response_time(
                {"actual_action_time": "2026-07-06T09:15"}
            ),
            "2026-07-06 09:15",
        )

    def test_command_expansion_preserves_actual_action_time_patch(self) -> None:
        payload = {
            "command_format": "notice_command",
            "action": "start",
            "scope": "C",
            "work_type": "maintenance",
            "source_record_id": "recSource123",
            "record_id": "recSource123",
            "patch": {
                "scope": "C",
                "work_type": "maintenance",
                "title": "测试维保",
                "source_record_id": "recSource123",
                "record_id": "recSource123",
                "actual_action_time": "2026-07-06T10:30",
            },
        }

        result = self.service.expand_workbench_action_command(
            payload,
            scope="C",
            ongoing_items=[],
        )

        self.assertEqual(result.get("actual_action_time"), "2026-07-06T10:30")

    def test_existing_site_photo_count_satisfies_end_check(self) -> None:
        class EmptyStateStore:
            def list_qt_active_items(self, include_deleted: bool = False) -> list[dict]:
                return []

        self.service._summary_lock = threading.RLock()
        self.service._state_store = EmptyStateStore()
        self.service._load_work_status_items_locked = lambda scope: [
            {
                "work_type": "maintenance",
                "target_record_id": "recTarget456",
                "record_id": "recTarget456",
                "site_photo_count": "2",
            }
        ]

        self.service._require_end_site_photo_cumulative(
            {
                "work_type": "maintenance",
                "target_record_id": "recTarget456",
                "record_id": "recTarget456",
            },
            "end",
            work_type="maintenance",
        )

    def test_existing_site_photo_on_same_target_is_verified_even_with_stale_projection(self):
        from lan_bitable_template_portal.local_notice_images import LOCAL_NOTICE_IMAGE_NAMESPACE
        from lan_bitable_template_portal.portal_service import PortalNoticePhotoRequiredError

        self.service._summary_lock = threading.RLock()
        with tempfile.TemporaryDirectory() as directory:
            store = self.service._state_store = LanPortalStateStore(Path(directory) / "isolated.sqlite3")
            self.service._load_work_status_items_locked = lambda _scope: [{
                "work_type": "maintenance", "source_record_id": "recPlan", "target_record_id": "recPrior",
                "site_photo_count": 3,
            }]
            request = {"work_type": "maintenance", "source_record_id": "recPlan", "target_record_id": "recCurrent"}
            pending = {"target_record_id": "recCurrent", "kind": "site", "target_written": False}
            store.put_document(LOCAL_NOTICE_IMAGE_NAMESPACE, "pending", pending)
            store.put_document(LOCAL_NOTICE_IMAGE_NAMESPACE, "screenshot", {**pending, "kind": "ali", "target_written": True})
            with self.assertRaises(PortalNoticePhotoRequiredError):
                self.service._require_end_site_photo_cumulative(request, "end", work_type="maintenance")
            store.put_document(LOCAL_NOTICE_IMAGE_NAMESPACE, "receipt", {**pending, "target_written": True})
            self.service._require_end_site_photo_cumulative(request, "end", work_type="maintenance")

            self.assertEqual(workbench_lite._site_photo_count({
                **request, "site_photo_count": 0,
                "local_site_images": [{"local_image_id": "site", "target_written": True}],
            }), 1)
            self.assertEqual(workbench_lite._site_photo_count({
                "site_photo_count": 0,
                "display_fields": {"过程现场图片": [{"file_token": "fixture"}]},
            }), 1)

    def test_reopened_site_photo_survives_end_and_retry(self):
        import datetime as dt
        from lan_bitable_template_portal import local_notice_images as local
        from lan_bitable_template_portal.dingtalk_notices import DingTalkNotices
        from test_lan_template_work_status import _TestMaintenancePortalService

        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(mock.patch.object(local, "get_data_file_path", return_value=str(directory / "images")))
        service = _TestMaintenancePortalService()
        store = service._state_store = LanPortalStateStore(directory / "isolated.sqlite3")
        self.enterContext(mock.patch.object(PortalRuntime, "state_store", store))
        self.enterContext(mock.patch.object(DingTalkNotices, "snapshot", return_value={}))
        self.enterContext(mock.patch.object(service, "_remember_draft_fields"))
        upload = self.enterContext(mock.patch("lan_bitable_template_portal.server.upload_media_to_feishu",
                                              return_value=(True, "isolated-file-token")))
        images = local.LocalNoticeImageStore(store)
        at = dt.datetime(2026, 12, 16, 14).timestamp()
        binary = dict(content=b"isolated image bytes", file_name="site.png", mime_type="image/png")
        identity = "maintenance:manual-E"
        with mock.patch("time.time", return_value=at):
            local_photo = images.save(identity=identity, kind="site", owner_open_id="owner", scope="E", **binary)
            temporary = store.put_notice_upload_attachment(open_id="owner", **binary)
        fields = dict(scope="E", manual=True, manual_id="manual-E", work_type="maintenance",
                      action="end", title="EA118_C01机房E楼消防排烟系统维护", building="E楼",
                      building_codes=["E"], specialty="消防", maintenance_cycle="每月", execution_party="自维",
                      start_time="2026-12-16T09:30", end_time="2026-12-16T18:30", location="E楼",
                      content="隔离复测", reason="例行", impact="无", progress="工作完成")
        command = dict(command_format="notice_command", scope="E", work_type="maintenance", action="end",
                       target_record_id="recE", record_id="recE", active_item_id="active-E")
        with mock.patch("time.time", return_value=at + 3*3600):
            restored = images.list(identity, scope="E", kind="site", owner_open_id="owner")
            self.assertNotIn("upload_id", restored[0])
            self.assertIsNotNone(store.get_notice_upload_attachment(temporary["upload_id"]))
            self.assertFalse(images.list(identity, scope="E", owner_open_id="other"))
            request = service.expand_workbench_action_command(
                {**command, "patch": {**fields, "site_photos": restored, "extra_images": []}}, scope="E",
                ongoing_items=[{**fields, **command, "extra_images":[{"upload_id":"stale"}]}])
            request.update(_auth_open_id="owner", _web_action_request=True, dingtalk_robot_ids=["mock"])
            self.assertEqual(request["extra_images"][0]["local_image_id"],local_photo["local_image_id"])
            kept_open = {**request, "extra_images":[{**local_photo, "upload_id":temporary["upload_id"]}]}
            current = service.prepare_workbench_action(kept_open, job_id="kept-open")
            self.assertEqual(current["extra_images"][0]["upload_id"], temporary["upload_id"])
            ali = images.save(identity=identity, kind="ali", owner_open_id="owner", scope="E", **binary)
            with self.assertRaisesRegex(PortalError, "现场照片与当前"):
                service.prepare_workbench_action({**request, "extra_images":[ali]}, job_id="ali")
            with mock.patch("time.time", return_value=at + 25*3600):
                self.assertIsNone(store.get_notice_upload_attachment(temporary["upload_id"]))
                recovered = service.prepare_workbench_action(kept_open, job_id="expired")
                self.assertNotIn("upload_id", recovered["extra_images"][0])
                self.assertEqual(recovered["extra_images"][0]["local_image_id"],local_photo["local_image_id"])
            for change in (dict(_auth_open_id="other"), dict(scope="D"), dict(manual_id="other")):
                with self.assertRaisesRegex(PortalError, "现场照片与当前"):
                    service.prepare_workbench_action({**request, **change}, job_id="blocked")
            for attempt in range(2):
                prepared = service.prepare_workbench_action(request, job_id="end")
                self.assertEqual(prepared["status"],"结束")
                self.assertEqual(prepared["target_record_id"],"recE")
                ok, error, tokens, site = PortalRuntime._upload_extra_images_for_notice(prepared, prepared["notice_type"])
                self.assertTrue(ok,error)
                self.assertEqual(tokens+site,["isolated-file-token"])
            upload.assert_called_once_with(binary["content"], file_name="site.png")
            PortalRuntime._mark_local_notice_images_target_written(prepared)
            self.assertEqual(len(images.list_for_target("recE", kind="site",target_written=True)), 1)
            with self.assertRaisesRegex(PortalError,"现场照片与当前"):
                service.prepare_workbench_action({**request, "target_record_id":"recOther"},job_id="other")

    def test_workbench_lite_preserves_site_photo_upload_id(self) -> None:
        workbench_lite = (BIN_DIR / "lan_bitable_template_portal" / "workbench_lite.py").read_text(
            encoding="utf-8",
            errors="ignore",
        )

        self.assertIn("'upload_id', 'file_token', 'token'", workbench_lite)

    def test_qt_runtime_accepts_site_photos_alias_and_count(self) -> None:
        self.assertTrue(
            PortalRuntime._has_extra_images_payload(
                {"site_photos": [{"upload_id": "upload123"}]}
            )
        )
        self.assertTrue(PortalRuntime._has_extra_images_payload({"site_photo_count": "1"}))

    def test_qt_runtime_records_uploaded_site_photo_count(self) -> None:
        server_text = (BIN_DIR / "lan_bitable_template_portal" / "server.py").read_text(
            encoding="utf-8",
            errors="ignore",
        )

        self.assertIn('extra_images = payload.get("site_photos")', server_text)
        self.assertIn('data["site_photo_count"] = max(previous_count, uploaded_site_photo_count)', server_text)

    def test_notice_type_is_projected_as_matching_ongoing_work_type(self) -> None:
        self.service._is_ongoing_hidden = lambda item: False
        self.service._normalize_scope = MaintenancePortalService._normalize_scope
        self.service._scope_matches_item = MaintenancePortalService._scope_matches_item
        cases = [
            ("维保通告", "maintenance", "EA118机房E楼维保通告"),
            ("变更通告", "change", "EA118机房E楼变更通告"),
            ("设备检修", "repair", "EA118机房E楼检修通告"),
            ("下电通告", "power", "EA118机房E楼测试下电通告"),
            ("设备轮巡", "polling", "EA118机房E楼制冷单元轮巡通告"),
            ("设备调整", "adjust", "EA118机房E楼空调调整通告"),
        ]
        for notice_type, expected_work_type, title in cases:
            with self.subTest(notice_type=notice_type):
                item = {
                    "notice_type": notice_type,
                    "title": title,
                    "building": "E楼",
                    "building_codes": ["E"],
                    "updated_at": "2026-07-14 18:00",
                    "record_id": f"rec-{expected_work_type}",
                    "target_record_id": f"rec-{expected_work_type}",
                    "active_item_id": f"active-{expected_work_type}",
                }

                projected = self.service._project_ongoing_items("E", [item])
                counts = MaintenancePortalService._work_type_counts(projected)

                self.assertEqual(projected[0]["work_type"], expected_work_type)
                self.assertEqual(counts[expected_work_type], 1)

    def test_workbench_lite_infers_work_type_from_notice_type(self) -> None:
        cases = [
            ("维保通告", "maintenance"),
            ("变更通告", "change"),
            ("设备检修", "repair"),
            ("上电通告", "power"),
            ("下电通告", "power"),
            ("设备轮巡", "polling"),
            ("设备调整", "adjust"),
        ]
        for notice_type, expected_work_type in cases:
            with self.subTest(notice_type=notice_type):
                self.assertEqual(
                    workbench_lite._item_work_type({"notice_type": notice_type}),
                    expected_work_type,
                )

    def test_multi_building_notice_matches_any_included_building_scope(self) -> None:
        self.assertTrue(MaintenancePortalService._scope_matches_buildings("A", ["A", "B"]))
        self.assertTrue(MaintenancePortalService._scope_matches_buildings("B", ["A", "B"]))
        self.assertTrue(MaintenancePortalService._scope_matches_buildings("A", ["A", "B", "C"]))
        self.assertTrue(MaintenancePortalService._scope_matches_buildings("B", ["A", "B", "C"]))
        self.assertTrue(MaintenancePortalService._scope_matches_buildings("C", ["A", "B", "C"]))
        self.assertTrue(MaintenancePortalService._scope_matches_buildings("CAMPUS", ["A", "B"]))
        self.assertTrue(MaintenancePortalService._scope_matches_buildings("ALL", ["A", "B"]))
        self.assertFalse(MaintenancePortalService._scope_matches_buildings("C", ["A", "B"]))
        self.assertFalse(MaintenancePortalService._scope_matches_buildings("D", ["A", "B", "C"]))

    def test_multi_building_notice_submit_is_allowed_from_included_scope(self) -> None:
        building, codes = self.service._resolve_notice_submit_building(
            scope="B",
            request_payload={"building_codes": ["A", "B"], "building": "A楼、B楼"},
            building_codes=["A", "B"],
            work_type_label="检修通告",
        )

        self.assertEqual(codes, ["A", "B"])
        self.assertIn("A", building)
        self.assertIn("B", building)

    def test_multi_building_notice_submit_rejects_unrelated_scope(self) -> None:
        with self.assertRaises(PortalError):
            self.service._resolve_notice_submit_building(
                scope="C",
                request_payload={"building_codes": ["A", "B"], "building": "A楼、B楼"},
                building_codes=["A", "B"],
                work_type_label="检修通告",
            )

    def test_compact_campus_building_text_extracts_all_explicit_buildings(self) -> None:
        cases = {
            "EA118园区ABCDE楼": ["A", "B", "C", "D", "E"],
            "A-E楼": ["A", "B", "C", "D", "E"],
            "A、B、C楼": ["A", "B", "C"],
            "A楼、B楼、C楼": ["A", "B", "C"],
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                self.assertEqual(extract_building_codes(text), expected)
                self.assertEqual(
                    MaintenancePortalService._building_codes_from_notice_text(text),
                    expected,
                )

    def test_change_location_can_resolve_compact_campus_buildings(self) -> None:
        building, codes = self.service._resolve_notice_submit_building(
            scope="CAMPUS",
            request_payload={"location": "EA118园区ABCDE楼"},
            title="EA118园区蓄电池测试变更",
            location="EA118园区ABCDE楼",
            work_type_label="变更通告",
        )

        self.assertEqual(codes, ["A", "B", "C", "D", "E"])
        self.assertEqual(building, "A楼、B楼、C楼、D楼、E楼")

    def test_change_content_is_last_resort_for_building_resolution(self) -> None:
        building, codes = self.service._resolve_notice_submit_building(
            scope="CAMPUS",
            request_payload={"content": "本次操作覆盖EA118园区ABCDE楼"},
            title="园区蓄电池测试变更",
            content="本次操作覆盖EA118园区ABCDE楼",
            work_type_label="变更通告",
        )

        self.assertEqual(codes, ["A", "B", "C", "D", "E"])
        self.assertEqual(building, "A楼、B楼、C楼、D楼、E楼")

    def test_event_identity_requires_event_time(self) -> None:
        base_text = (
            "【事件通告】状态：新增\n"
            "【标题】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
            "【时间】{time}\n"
            "【机楼】E楼\n"
            "【来源】BMS\n"
            "【等级】I2\n"
            "【进展】测试"
        )
        first = {"notice_type": "事件通告", "text": base_text.format(time="2026-06-24 17:20")}
        second = {"notice_type": "事件通告", "text": base_text.format(time="2026-06-24 18:20")}

        self.assertNotEqual(
            PortalRuntime._event_notice_identity_key(first),
            PortalRuntime._event_notice_identity_key(second),
        )
        self.assertNotEqual(
            PortalRuntime._local_upload_dedupe_key(first, "事件通告"),
            PortalRuntime._local_upload_dedupe_key(second, "事件通告"),
        )

    def test_event_identity_uses_summary_before_generic_title(self) -> None:
        base_text = (
            "【事件通告】状态：新增\n"
            "【标题】EA118机房E楼I2级事件通报\n"
            "【时间】2026-06-24 17:20\n"
            "【机楼】E楼\n"
            "【来源】BMS\n"
            "【等级】I2\n"
            "【概述】{summary}\n"
            "【进展】测试"
        )
        first = {
            "notice_type": "事件通告",
            "text": base_text.format(summary="BMS报E-217-CRAC-02压缩机高压报警: 告警"),
        }
        second = {
            "notice_type": "事件通告",
            "text": base_text.format(summary="BMS报E-217-CRAC-03压缩机高压报警: 告警"),
        }

        self.assertNotEqual(
            PortalRuntime._event_notice_identity_key(first),
            PortalRuntime._event_notice_identity_key(second),
        )

    def test_event_identity_reuses_target_snapshot_with_area_text_and_punctuation(self) -> None:
        text = (
            "【事件通告】状态：更新\n"
            "【标题】EA118机房B楼I3级事件通报；\n"
            "【来源】巡检发现；\n"
            "【时间】2026年8月11日09:37分；\n"
            "【概述】巡检发现B-127冷冻站A区变频补水环网管道有渗水现象\n"
            "【影响】对IT业务暂无影响；\n"
            "【进展】人员已经到达现场，正在排查"
        )
        incoming = {"notice_type": "事件通告", "text": text}
        target_snapshot = {
            "notice_type": "事件通告",
            "title": "巡检发现B-127冷冻站A区变频补水环网管道有渗水现象",
            "start_time": "2026-08-11T09:37",
            "building": "B楼",
            "building_codes": ["B"],
            "source": "巡检发现",
            "event_source": "巡检发现",
            "level": "I3",
        }

        parsed = extract_event_info(text) or {}

        self.assertEqual(parsed.get("source"), "巡检发现")
        self.assertEqual(parsed.get("time_str"), "2026年8月11日09:37分")
        self.assertEqual(parsed.get("level"), "I3")
        self.assertEqual(PortalRuntime._event_notice_building_key(incoming), "B")
        self.assertEqual(
            PortalRuntime._event_notice_identity_key(incoming),
            PortalRuntime._event_notice_identity_key(target_snapshot),
        )

    def test_event_title_only_does_not_build_remote_reuse_identity(self) -> None:
        payload = {
            "notice_type": "事件通告",
            "text": (
                "【事件通告】状态：新增\n"
                "【标题】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
                "【进展】测试"
            ),
        }

        self.assertEqual(PortalRuntime._event_notice_identity_key(payload), "")

    def test_event_occurrence_time_label_builds_identity(self) -> None:
        text = (
            "【事件通告】状态：新增\n"
            "【标题】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
            "【事件发生时间】2026-06-24 17:20\n"
            "【机楼】E楼\n"
            "【来源】BMS\n"
            "【等级】I2\n"
            "【进展】测试"
        )

        info = extract_event_info(text) or {}

        self.assertEqual(info.get("time_str"), "2026-06-24 17:20")
        self.assertTrue(PortalRuntime._event_notice_identity_key({"notice_type": "事件通告", "text": text}))

    def test_event_notice_payload_uses_source_alias_for_robot_and_remote_fields(self) -> None:
        payload = PortalRuntime._prepared_to_notice_payload(
            {
                "notice_type": "事件通告",
                "text": "【事件通告】状态：更新\n【标题】A楼冷机告警",
                "source": "BMS",
            }
        )

        self.assertEqual(payload.event_source, "BMS")

    def test_event_create_fields_use_title_when_summary_missing(self) -> None:
        text = (
            "【事件通告】状态：新增\n"
            "【标题】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
            "【时间】2026-06-24 17:20\n"
            "【进展】测试"
        )

        fields = EventNoticeHandler("事件通告").build_create_fields(
            NoticePayload(text=text)
        )

        self.assertEqual(
            fields.get(EVENT_NOTICE_FIELDS["alarm_desc"]),
            "BMS报E-217-CRAC-02压缩机高压报警: 告警",
        )

    def test_event_create_fields_use_alarm_description(self) -> None:
        text = (
            "【事件通告】状态：新增\n"
            "【告警描述】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
            "【事件发生时间】2026-06-24 17:20\n"
            "【进展】测试"
        )

        fields = EventNoticeHandler("事件通告").build_create_fields(
            NoticePayload(text=text)
        )

        self.assertEqual(
            fields.get(EVENT_NOTICE_FIELDS["alarm_desc"]),
            "BMS报E-217-CRAC-02压缩机高压报警: 告警",
        )

    def test_event_delete_requires_remote_fields(self) -> None:
        payload = {
            "notice_type": "事件通告",
            "text": (
                "【事件通告】状态：新增\n"
                "【标题】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
                "【时间】2026-06-24 17:20\n"
                "【进展】测试"
            ),
        }

        allowed, message = PortalRuntime._validate_event_delete_target(payload, {})

        self.assertFalse(allowed)
        self.assertIn("已阻止删除", message)

    def test_event_delete_requires_same_remote_identity(self) -> None:
        payload = {
            "notice_type": "事件通告",
            "text": (
                "【事件通告】状态：新增\n"
                "【标题】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
                "【时间】2026-06-24 17:20\n"
                "【机楼】E楼\n"
                "【来源】BMS\n"
                "【等级】I2\n"
                "【进展】测试"
            ),
        }
        remote_fields = {
            EVENT_NOTICE_FIELDS["alarm_desc"]: "BMS报E-217-CRAC-02压缩机高压报警: 告警",
            EVENT_NOTICE_FIELDS["occurrence_time"]: "2026-06-24 17:20",
            EVENT_NOTICE_FIELDS["building"]: "E楼",
            EVENT_NOTICE_FIELDS["source"]: "BMS",
            EVENT_NOTICE_FIELDS["level"]: "I2",
        }
        other_remote_fields = {
            EVENT_NOTICE_FIELDS["alarm_desc"]: "BMS报E-217-CRAC-02压缩机高压报警: 告警",
            EVENT_NOTICE_FIELDS["occurrence_time"]: "2026-06-24 18:20",
            EVENT_NOTICE_FIELDS["building"]: "E楼",
            EVENT_NOTICE_FIELDS["source"]: "BMS",
            EVENT_NOTICE_FIELDS["level"]: "I2",
        }

        self.assertTrue(PortalRuntime._validate_event_delete_target(payload, remote_fields)[0])
        self.assertFalse(PortalRuntime._validate_event_delete_target(payload, other_remote_fields)[0])

    def test_event_delete_matches_local_summary_to_remote_alarm_desc(self) -> None:
        payload = {
            "notice_type": "事件通告",
            "text": (
                "【事件通告】状态：新增\n"
                "【标题】EA118机房E楼I2级事件通报\n"
                "【时间】2026-06-24 17:20\n"
                "【机楼】E楼\n"
                "【来源】BMS\n"
                "【等级】I2\n"
                "【概述】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
                "【进展】测试"
            ),
        }
        remote_fields = {
            EVENT_NOTICE_FIELDS["alarm_desc"]: "BMS报E-217-CRAC-02压缩机高压报警: 告警",
            EVENT_NOTICE_FIELDS["occurrence_time"]: "2026-06-24 17:20",
            EVENT_NOTICE_FIELDS["building"]: "E楼",
            EVENT_NOTICE_FIELDS["source"]: "BMS",
            EVENT_NOTICE_FIELDS["level"]: "I2",
        }

        self.assertTrue(PortalRuntime._validate_event_delete_target(payload, remote_fields)[0])

    def test_notice_delete_uses_bound_target_id_without_field_matching(self) -> None:
        payload = {
            "notice_type": "维保通告",
            "target_record_id": "recBoundTarget",
            "title": "EA118机房A楼同名维保",
            "building": "A楼",
            "buildings": ["A楼"],
            "specialty": "电气",
            "start_time": "2026-07-30 09:00",
        }
        matching_fields = {
            MAINTENANCE_NOTICE_FIELDS["name"]: "EA118机房A楼同名维保",
            MAINTENANCE_NOTICE_FIELDS["building"]: "A楼",
            MAINTENANCE_NOTICE_FIELDS["specialty"]: "电气",
            MAINTENANCE_NOTICE_FIELDS["plan_start"]: "2026-07-30 09:00",
        }
        other_time_fields = {
            **matching_fields,
            MAINTENANCE_NOTICE_FIELDS["plan_start"]: "2026-07-30 10:00",
        }

        for remote_fields in (matching_fields, other_time_fields, {}):
            with self.subTest(remote_fields=remote_fields):
                self.assertTrue(
                    PortalRuntime._validate_notice_delete_target(
                        payload,
                        remote_fields,
                    )[0]
                )
        self.assertFalse(
            PortalRuntime._validate_notice_delete_target(
                {**payload, "scope": "B"}, matching_fields
            )[0]
        )
        self.assertTrue(
            PortalRuntime._validate_notice_delete_target(
                {
                    "notice_type": "事件通告",
                    "target_record_id": "recBoundEvent",
                    "title": "本地名称",
                },
                {EVENT_NOTICE_FIELDS["alarm_desc"]: "远端其他名称"},
            )[0]
        )
        self.assertFalse(
            PortalRuntime._validate_notice_delete_target(
                {"notice_type": "维保通告"},
                matching_fields,
            )[0]
        )

    def test_event_existing_target_requires_same_event_time(self) -> None:
        class FakeStateStore:
            def list_qt_active_items(self, include_deleted: bool = False) -> list[dict]:
                return [
                    {
                        "record_id": "recOldEvent",
                        "notice_type": "事件通告",
                        "payload": {
                            "notice_type": "事件通告",
                            "target_record_id": "recOldEvent",
                            "record_id": "recOldEvent",
                            "text": (
                                "【事件通告】状态：新增\n"
                                "【标题】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
                                "【时间】2026-06-24 17:20\n"
                                "【机楼】E楼\n"
                                "【来源】BMS\n"
                                "【等级】I2\n"
                                "【进展】测试"
                            ),
                        },
                    }
                ]

        old_state_store = PortalRuntime.state_store
        PortalRuntime.state_store = FakeStateStore()
        try:
            same_title_different_time = {
                "notice_type": "事件通告",
                "text": (
                    "【事件通告】状态：新增\n"
                    "【标题】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
                    "【时间】2026-06-24 18:20\n"
                    "【机楼】E楼\n"
                    "【来源】BMS\n"
                    "【等级】I2\n"
                    "【进展】测试"
                ),
            }
            same_title_same_time = {
                **same_title_different_time,
                "text": same_title_different_time["text"].replace("18:20", "17:20"),
            }

            self.assertEqual(
                PortalRuntime._existing_event_target_for_local_notice(
                    same_title_different_time,
                    "事件通告",
                ),
                "",
            )
            self.assertEqual(
                PortalRuntime._existing_event_target_for_local_notice(
                    same_title_same_time,
                    "事件通告",
                ),
                "recOldEvent",
            )
        finally:
            PortalRuntime.state_store = old_state_store

    def test_event_existing_target_does_not_auto_pick_duplicate_targets(self) -> None:
        text = (
            "【事件通告】状态：新增\n"
            "【标题】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
            "【时间】2026-06-24 17:20\n"
            "【机楼】E楼\n"
            "【来源】BMS\n"
            "【等级】I2\n"
            "【进展】测试"
        )

        class FakeStateStore:
            def list_qt_active_items(self, include_deleted: bool = False) -> list[dict]:
                return [
                    {
                        "record_id": "recEventA",
                        "notice_type": "事件通告",
                        "payload": {
                            "notice_type": "事件通告",
                            "target_record_id": "recEventA",
                            "record_id": "recEventA",
                            "text": text,
                        },
                    },
                    {
                        "record_id": "recEventB",
                        "notice_type": "事件通告",
                        "payload": {
                            "notice_type": "事件通告",
                            "target_record_id": "recEventB",
                            "record_id": "recEventB",
                            "text": text,
                        },
                    },
                ]

        old_state_store = PortalRuntime.state_store
        PortalRuntime.state_store = FakeStateStore()
        try:
            self.assertEqual(
                PortalRuntime._existing_event_target_for_local_notice(
                    {"notice_type": "事件通告", "text": text},
                    "事件通告",
                ),
                "",
            )
        finally:
            PortalRuntime.state_store = old_state_store

    def test_event_existing_target_ignores_missing_remote_record(self) -> None:
        text = (
            "【事件通告】状态：新增\n"
            "【标题】EA118机房E楼I2级事件通报\n"
            "【时间】2026-06-24 17:20\n"
            "【机楼】E楼\n"
            "【来源】BMS\n"
            "【等级】I2\n"
            "【概述】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
            "【进展】测试"
        )

        class FakeStateStore:
            def list_qt_active_items(self, include_deleted: bool = False) -> list[dict]:
                return [
                    {
                        "record_id": "recMissingEvent",
                        "notice_type": "事件通告",
                        "payload": {
                            "notice_type": "事件通告",
                            "target_record_id": "recMissingEvent",
                            "record_id": "recMissingEvent",
                            "text": text,
                        },
                    }
                ]

        old_state_store = PortalRuntime.state_store
        PortalRuntime.state_store = FakeStateStore()
        try:
            with mock.patch("lan_bitable_template_portal.server.external_real_write_guard", return_value={"mock_external": False}), mock.patch(
                "lan_bitable_template_portal.server.query_record_by_id",
                return_value=(False, "查询记录失败:1254043-RecordIdNotFound"),
            ) as query:
                self.assertEqual(
                    PortalRuntime._existing_target_for_local_upload(
                        {"notice_type": "事件通告", "text": text},
                        "事件通告",
                    ),
                    "",
                )
                query.assert_called_once_with("recMissingEvent", "事件通告")
        finally:
            PortalRuntime.state_store = old_state_store

    def test_event_existing_target_keeps_local_binding_on_read_timeout(self) -> None:
        text = (
            "【事件通告】状态：新增\n"
            "【标题】EA118机房E楼I2级事件通报\n"
            "【时间】2026-06-24 17:20\n"
            "【机楼】E楼\n"
            "【来源】BMS\n"
            "【等级】I2\n"
            "【概述】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
            "【进展】测试"
        )

        class FakeStateStore:
            def list_qt_active_items(self, include_deleted: bool = False) -> list[dict]:
                return [{
                    "record_id": "recExistingEvent",
                    "notice_type": "事件通告",
                    "payload": {
                        "notice_type": "事件通告",
                        "target_record_id": "recExistingEvent",
                        "record_id": "recExistingEvent",
                        "text": text,
                    },
                }]

        old_state_store = PortalRuntime.state_store
        PortalRuntime.state_store = FakeStateStore()
        try:
            with mock.patch("lan_bitable_template_portal.server.external_real_write_guard", return_value={"mock_external": False}), mock.patch(
                "lan_bitable_template_portal.server.query_record_by_id",
                side_effect=RuntimeError("查询飞书记录超时"),
            ) as query:
                self.assertEqual(
                    PortalRuntime._existing_target_for_local_upload(
                        {"notice_type": "事件通告", "text": text},
                        "事件通告",
                    ),
                    "recExistingEvent",
                )
                query.assert_called_once_with("recExistingEvent", "事件通告")
        finally:
            PortalRuntime.state_store = old_state_store

    def test_event_upload_with_stale_target_requires_selecting_an_existing_record(self) -> None:
        class FakeStateStore:
            def __init__(self) -> None:
                self.identities = []
                self.active_items = []
                self.events = []
                self.documents = {}

            def get_document(self, namespace, key):
                return self.documents.get((namespace, key))

            def put_document(self, namespace, key, payload):
                self.documents[(namespace, key)] = dict(payload)

            def resolve_notice_identity(self, **_kwargs):
                return None

            def list_qt_active_items(self, include_deleted: bool = False) -> list[dict]:
                return []

            def upsert_notice_identity(self, payload, origin: str = ""):
                self.identities.append((dict(payload), origin))
                return {}

            def upsert_qt_active_item(self, payload, **kwargs):
                self.active_items.append((dict(payload), kwargs))
                return True

            def enqueue_outbox_event(self, queue_name: str, payload: dict) -> str:
                self.events.append((queue_name, payload))
                return "event-1"

        text = (
            "【事件通告】状态：新增\n"
            "【标题】EA118机房E楼I2级事件通报\n"
            "【时间】2026-06-24 17:20\n"
            "【机楼】E楼\n"
            "【来源】BMS\n"
            "【等级】I2\n"
            "【概述】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
            "【进展】测试"
        )
        request_payload = {
            "action_type": "upload",
            "data_dict": {
                "notice_type": "事件通告",
                "work_type": "event",
                "active_item_id": "active-event-1",
                "record_id": "recMissingEvent",
                "target_record_id": "recMissingEvent",
                "text": text,
                "_is_placeholder_record": False,
            },
        }
        old_state_store = PortalRuntime.state_store
        old_service = PortalRuntime.service
        old_created_targets = dict(getattr(PortalRuntime, "local_upload_created_targets", {}) or {})
        fake_state = FakeStateStore()
        PortalRuntime.state_store = fake_state
        lookup = mock.Mock(return_value={'candidates': [{'record_id': 'recExistingEvent', 'title': '隔离候选通告'}]})
        PortalRuntime.service = SimpleNamespace(lookup_notice_target_candidates=lookup)
        PortalRuntime.local_upload_created_targets = {}
        try:
            with mock.patch(
                "lan_bitable_template_portal.server.query_record_by_id",
                return_value=(False, '查询记录失败:1254043-RecordIdNotFound'),
            ), mock.patch("lan_bitable_template_portal.server.create_bitable_record_by_payload") as create_record:
                result = PortalRuntime.execute_local_notice_upload(request_payload)

            self.assertFalse(result.get('ok'), result)
            self.assertTrue(result.get('target_record_missing'))
            self.assertTrue(result.get('needs_target_selection'))
            self.assertEqual([row['target_record_id'] for row in result['target_candidates']], ['recExistingEvent'])
            self.assertFalse(fake_state.active_items)
            create_record.assert_not_called()
        finally:
            PortalRuntime.state_store = old_state_store
            PortalRuntime.service = old_service
            PortalRuntime.local_upload_created_targets = old_created_targets

    def test_event_delete_missing_remote_cleans_local_item(self) -> None:
        class FakeStateStore:
            def __init__(self) -> None:
                self.deleted = []
                self.identity_deleted = []

            def resolve_notice_identity(self, **_kwargs):
                return None

            def delete_qt_active_item(self, *, active_item_id: str = "", record_id: str = "") -> bool:
                self.deleted.append((active_item_id, record_id))
                return True

            def mark_notice_identity_deleted(self, **kwargs) -> bool:
                self.identity_deleted.append(kwargs)
                return True

        text = (
            "【事件通告】状态：新增\n"
            "【标题】BMS报E-217-CRAC-02压缩机高压报警: 告警\n"
            "【时间】2026-06-24 17:20\n"
            "【机楼】E楼\n"
            "【来源】BMS\n"
            "【等级】I2\n"
            "【进展】测试"
        )
        payload = {
            "notice_type": "事件通告",
            "work_type": "event",
            "active_item_id": "active-event-1",
            "record_id": "recMissingEvent",
            "target_record_id": "recMissingEvent",
            "text": text,
        }
        old_state_store = PortalRuntime.state_store
        old_service = PortalRuntime.service
        fake_state = FakeStateStore()
        PortalRuntime.state_store = fake_state
        PortalRuntime.service = object()
        try:
            with mock.patch(
                "lan_bitable_template_portal.server.query_record_by_id",
                return_value=(False, "查询记录失败:1254043-RecordIdNotFound"),
            ), mock.patch(
                "lan_bitable_template_portal.server.delete_bitable_record"
            ) as delete_record, mock.patch.object(
                PortalRuntime,
                "_finalize_local_delete_after_remote",
                return_value={
                    "ok": True,
                    "remote_deleted": True,
                    "local_cleanup_completed": True,
                },
            ) as finalize_local:
                result = PortalRuntime.execute_local_delete_active_item(payload)

            self.assertTrue(result.get("ok"))
            self.assertTrue(result.get("remote_deleted"))
            finalize_local.assert_called_once()
            self.assertEqual(
                finalize_local.call_args.kwargs["target_record_id"],
                "recMissingEvent",
            )
            delete_record.assert_not_called()
        finally:
            PortalRuntime.state_store = old_state_store
            PortalRuntime.service = old_service


if __name__ == "__main__":
    unittest.main()
