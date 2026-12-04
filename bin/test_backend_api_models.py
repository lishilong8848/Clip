import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch


BIN_DIR = Path(__file__).resolve().parent
if str(BIN_DIR) not in sys.path:
    sys.path.insert(0, str(BIN_DIR))

from clipflow_backend.api_models import (  # noqa: E402
    OngoingDeleteRequest,
    JobMarkStuckFailedRequest,
    PermissionRequestBulkReviewRequest,
    PermissionRequestCreate,
    PermissionRequestReviewRequest,
    RepairManagementPrefillRequest,
    RepairManagementRecordRequest,
    RepairScopeRequest,
    RepairFollowupBindRequest,
    RepairFollowupRecordRequest,
    QtClipboardAckRequest,
    QtActiveItemsDeltaRequest,
    QtCommandRequest,
    QtDialogSessionRequest,
    QtEventAckRequest,
    QtJobProgressRequest,
    WorkbenchActionRequest,
    parse_api_model,
)
from clipflow_backend.main import FastAPIPortalController  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from lan_bitable_template_portal.portal_auth import AUTH_COOKIE_NAME, PortalAuthManager, LI_SHILONG_OPEN_ID, BUILDING_OPEN_ID_MAP  # noqa: E402
from lan_bitable_template_portal.server import PortalRuntime  # noqa: E402
from lan_bitable_template_portal.state_store import LanPortalStateStore  # noqa: E402


class _FakeRepairEventRouteService:
    def __init__(self):
        self.calls: list[tuple] = []

    def get_repair_management_records(
        self,
        scope: str = "ALL",
        query: str = "",
        state: str = "all",
        period: str = "all",
        limit: int = 200,
        offset: int = 0,
        focus_record_id: str = "",
        force_refresh: bool = False,
        summary_only: bool = False,
    ) -> dict:
        self.calls.append(("list_repair", scope, query, state, limit, focus_record_id))
        return {
            "records": [],
            "fields": [{"field_name": "维修名称", "readonly": False}],
            "total": 0,
        }

    def get_repair_management_status(
        self,
        *,
        scope: str = "ALL",
        query: str = "",
        state: str = "all",
        period: str = "all",
        limit: int = 100,
        offset: int = 0,
        force_refresh: bool = False,
    ) -> dict:
        self.calls.append(
            (
                "repair_status",
                scope,
                query,
                state,
                period,
                limit,
                offset,
                force_refresh,
            )
        )
        return {
            "records": [],
            "total": 0,
            "stats": {
                "total": 0,
                "without_followup": 0,
                "in_progress": 0,
                "average_progress": 0,
            },
        }

    def create_repair_management_record(
        self,
        fields: dict,
        *,
        operation_id: str = "",
        source_event_id: str = "",
        source_repair_ids: list[str] | None = None,
        source_month: str = "",
        scope: str = "ALL",
    ) -> dict:
        self.calls.append(
            (
                "create_repair",
                scope,
                dict(fields or {}),
                source_event_id,
                tuple(source_repair_ids or []),
                source_month,
            )
        )
        return {"record_id": "rec-new", "fields": dict(fields or {})}

    def update_repair_management_record(
        self,
        record_id: str,
        fields: dict,
        *,
        source_event_id: str = "",
        source_repair_ids: list[str] | None = None,
        replace_source_relations: bool = False,
        source_month: str = "",
        operation_id: str = "",
        expected_version: str = "",
        scope: str = "ALL",
    ) -> dict:
        self.calls.append(
            (
                "update_repair",
                scope,
                record_id,
                dict(fields or {}),
                source_event_id,
                tuple(source_repair_ids or []),
                replace_source_relations,
                source_month,
                operation_id,
                expected_version,
            )
        )
        return {"record_id": record_id, "fields": dict(fields or {})}

    def delete_repair_management_record(self, record_id: str, *, scope: str = "ALL") -> dict:
        self.calls.append(("delete_repair", scope, record_id))
        return {"record_id": record_id, "deleted": True}

    def list_repair_management_changes(
        self,
        *,
        scope: str = "ALL",
        after_id: int = 0,
        limit: int = 100,
    ) -> list[dict]:
        self.calls.append(("repair_changes", scope, after_id, limit))
        return [
            {
                "id": after_id + 1,
                "entity_type": "project",
                "action": "upsert",
                "record_id": "rec-change",
            }
        ]

    def list_repair_management_failures(
        self,
        *,
        scope: str = "ALL",
    ) -> dict:
        self.calls.append(("repair_failures", scope))
        return {
            "scope": scope,
            "status": "ready",
            "failed_count": 0,
            "pending_count": 0,
            "items": [],
        }

    def check_repair_management_integration(
        self,
        *,
        scope: str = "ALL",
    ) -> dict:
        self.calls.append(("repair_integration_check", scope))
        return {
            "scope": scope,
            "status": "ready",
            "read_verified": True,
            "remote_write_performed": False,
            "warnings": [],
        }

    def reconcile_repair_management_remote(
        self,
        *,
        scope: str = "ALL",
    ) -> dict:
        self.calls.append(("repair_reconcile", scope))
        return {
            "scope": scope,
            "status": "ready",
            "changed_count": 0,
            "remote_write_performed": False,
        }

    def list_repair_management_event_candidates(
        self,
        *,
        scope: str = "ALL",
        month: str = "",
        query: str = "",
        limit: int = 50,
    ) -> dict:
        self.calls.append(("repair_events", scope, month, query, limit))
        return {"records": [{"record_id": "rec-event"}], "total": 1}

    def repair_management_event_prefill(
        self,
        *,
        scope: str = "ALL",
        record_id: str = "",
        month: str = "",
    ) -> dict:
        self.calls.append(("repair_prefill", scope, record_id, month))
        return {"event": {"record_id": record_id}, "fields": {"维修名称": "事件检修"}}

    def list_repair_management_repair_candidates(
        self,
        *,
        scope: str = "ALL",
        event_record_id: str = "",
        month: str = "",
        query: str = "",
        limit: int = 80,
    ) -> dict:
        self.calls.append(("repair_candidates", scope, event_record_id, month, query, limit))
        return {"records": [{"record_id": "rec-repair"}], "auto_selected_ids": ["rec-repair"]}

    def repair_management_combined_prefill(
        self,
        *,
        scope: str = "ALL",
        event_record_id: str = "",
        repair_record_ids: list[str] | None = None,
        month: str = "",
    ) -> dict:
        self.calls.append(
            (
                "combined_prefill",
                scope,
                event_record_id,
                tuple(repair_record_ids or []),
                month,
            )
        )
        return {"fields": {"维修名称": "组合预填"}, "warnings": []}

    def list_repair_management_cmdb_candidates(
        self,
        *,
        scope: str = "ALL",
        query: str = "",
        limit: int = 160,
    ) -> dict:
        self.calls.append(("cmdb_candidates", scope, query, limit))
        return {"records": [{"record_id": "rec-cmdb"}], "total": 1}

    def repair_management_cmdb_cache_status(self) -> dict:
        self.calls.append(("cmdb_cache_status",))
        return {
            "table_id": "tblJTRguSUij2RUM",
            "status": "ready",
            "ready": True,
            "refreshing": False,
            "record_count": 123,
        }

    def start_repair_management_cmdb_cache_refresh(self) -> dict:
        self.calls.append(("cmdb_cache_refresh",))
        return {
            "table_id": "tblJTRguSUij2RUM",
            "status": "refreshing",
            "ready": True,
            "refreshing": True,
            "record_count": 123,
            "started": True,
        }

    def list_repair_followup_people(
        self,
        *,
        scope: str = "ALL",
        query: str = "",
        limit: int = 80,
        refresh: bool = False,
    ) -> dict:
        self.calls.append(("followup_people", scope, query, limit, refresh))
        return {
            "people": [{"user_id": "ou-zhang", "name": "张宇航"}],
            "total": 1,
        }

    def get_repair_followup_records(
        self,
        *,
        summary_record_id: str,
        scope: str = "ALL",
        query: str = "",
        limit: int = 100,
        offset: int = 0,
        focus_record_id: str = "",
        force_refresh: bool = False,
    ) -> dict:
        self.calls.append(("list_followups", scope, summary_record_id, query, limit))
        return {"records": [{"record_id": "rec-followup"}], "fields": [], "total": 1}

    def list_repair_followup_bind_candidates(
        self,
        *,
        summary_record_id: str,
        scope: str = "ALL",
        query: str = "",
        limit: int = 200,
        force_refresh: bool = False,
    ) -> dict:
        self.calls.append(
            (
                "followup_bind_candidates",
                scope,
                summary_record_id,
                query,
                limit,
                force_refresh,
            )
        )
        return {"records": [{"record_id": "rec-unbound"}], "total": 1}

    def bind_repair_followup_records(
        self,
        *,
        summary_record_id: str,
        followup_record_ids: list[str],
        scope: str = "ALL",
    ) -> dict:
        self.calls.append(
            (
                "bind_followups",
                scope,
                summary_record_id,
                tuple(followup_record_ids),
            )
        )
        return {
            "summary_record_id": summary_record_id,
            "bound_record_ids": list(followup_record_ids),
            "bound_count": len(followup_record_ids),
        }

    def create_repair_followup_record(
        self,
        *,
        summary_record_id: str,
        fields: dict,
        cmdb_record_ids: list[str] | None = None,
        ledger_device_ids: list[str] | None = None,
        operation_id: str = "",
        scope: str = "ALL",
    ) -> dict:
        self.calls.append(
            (
                "create_followup",
                scope,
                summary_record_id,
                tuple(cmdb_record_ids or []),
                dict(fields or {}),
                tuple(ledger_device_ids or []),
            )
        )
        return {"record_id": "rec-followup-new"}

    def update_repair_followup_record(
        self,
        record_id: str,
        *,
        summary_record_id: str,
        fields: dict,
        cmdb_record_ids: list[str] | None = None,
        ledger_device_ids: list[str] | None = None,
        operation_id: str = "",
        expected_version: str = "",
        scope: str = "ALL",
    ) -> dict:
        self.calls.append(
            (
                "update_followup",
                scope,
                record_id,
                summary_record_id,
                tuple(cmdb_record_ids or []),
                dict(fields or {}),
                operation_id,
                expected_version,
                tuple(ledger_device_ids or []),
            )
        )
        return {"record_id": record_id}

    def delete_repair_followup_record(
        self,
        record_id: str,
        *,
        summary_record_id: str,
        operation_id: str = "",
        expected_version: str = "",
        scope: str = "ALL",
    ) -> dict:
        self.calls.append(
            (
                "delete_followup",
                scope,
                record_id,
                summary_record_id,
                operation_id,
                expected_version,
            )
        )
        return {"record_id": record_id, "deleted": True}

    def mark_event_transferred_to_repair(self, record_id: str = "", month: str = "", *, refresh_snapshot: bool = True) -> dict:
        self.calls.append(("transfer_repair", record_id, month))
        return {"record_id": record_id, "transfer_to_overhaul": True}


class _FakeCriticalGuardTemplateRouteService:
    def __init__(self):
        self.calls: list[dict] = []

    def update_critical_guard_scope_template(self, **kwargs) -> dict:
        self.calls.append(dict(kwargs))
        return {
            "template": {
                "scope": kwargs.get("scope"),
                "sheet_type": kwargs.get("sheet_type"),
                "revision": 1,
                "customized": True,
            },
            "response": None,
            "reset": bool(kwargs.get("reset_to_default")),
            "idempotent_replay": False,
        }

    @staticmethod
    def get_critical_guard_image_bytes(
        response_id: str,
        *,
        allow_all_scopes: bool = False,
    ) -> tuple[bytes, str]:
        return b"test-image", f"{response_id}.png"

    @staticmethod
    def get_critical_guard_workbook_bytes(
        response_id: str,
        *,
        allow_all_scopes: bool = False,
    ) -> tuple[bytes, str]:
        return b"test-workbook", f"{response_id}.xlsx"


class _FakeSignatureUsageRouteService:
    def __init__(self):
        self.calls: list[dict] = []
        self.started = threading.Event()
        self.finish = threading.Event()

    def build_signature_usage_confirmation_messages(
        self,
        *,
        scope: str,
        notice_key: str,
        notice_title: str,
        signatures: list[dict],
        mop_attachment_name: str = "",
        context_type: str = "mop",
        request_base_url: str = "",
        operator_open_id: str = "",
        operator_name: str = "",
    ) -> dict:
        self.calls.append(
            {
                "scope": scope,
                "notice_key": notice_key,
                "notice_title": notice_title,
                "signatures": signatures,
                "mop_attachment_name": mop_attachment_name,
                "context_type": context_type,
                "request_base_url": request_base_url,
                "operator_open_id": operator_open_id,
                "operator_name": operator_name,
            }
        )
        self.started.set()
        if not self.finish.wait(5):
            raise AssertionError("签名发送测试未释放后台任务")
        return {"messages": [], "skipped": []}


class _FakeMopSignatureRouteService:
    def __init__(self):
        self.calls: list[dict] = []

    def fill_engineer_mop_file(self, **kwargs) -> dict:
        self.calls.append(dict(kwargs))
        return {"file_name": "filled.xlsx", "inserted": 2}


class BackendApiModelTests(unittest.TestCase):
    def setUp(self):
        self.temp_auth = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_auth.cleanup)
        with patch("lan_bitable_template_portal.portal_auth.get_data_file_path",
                   side_effect=lambda name: str(Path(self.temp_auth.name) / name)):
            auth = PortalAuthManager()
        self.addCleanup(auth._state_store.shutdown_write_worker)
        self.addCleanup(auth._cleanup_executor.shutdown, wait=True, cancel_futures=True)
        self.addCleanup(auth.shutdown)
        self.enterContext(patch.object(PortalRuntime, "auth_manager", auth))
        self.enterContext(patch.object(PortalRuntime, "state_store", auth._state_store))
        # Seed trusted grants in the isolated store, as startup now does. Raw
        # session role/scope strings are intentionally not permission grants.
        self.enterContext(patch.object(auth, "current_feishu_app_id", return_value="test-app"))
        def grant(scopes, modules, level="L4"):
            return {"enabled": True, "access_version": 1, "level": level,
                    "category": "duty", "scopes": scopes, "modules": modules}
        auth._save_permissions_locked({"version": 2, "users": {
            LI_SHILONG_OPEN_ID: grant(["ALL"], [], "L0"),
            BUILDING_OPEN_ID_MAP["A"]: grant(["A"], ["critical_guard"]),
            BUILDING_OPEN_ID_MAP["E"]: grant(["E"], ["repair_management", "event"]),
            "ou_test": grant(["E"], ["engineer_mop"]),
            "ou_mop_operator": grant(["A"], ["engineer_mop"]),
            "ou_signature_test": grant(["A"], ["signatures"]),
            "ou-allowed": grant(["A"], ["maintenance"]),
        }})

    def test_mop_download_uses_authenticated_fill_and_returns_attachment(self):
        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        original_sessions = dict(PortalRuntime.auth_manager._sessions)
        session_id = "mop-download-test"
        with PortalRuntime.auth_manager._lock:
            PortalRuntime.auth_manager._sessions[session_id] = {
                "session_id": session_id, "user": {"name": "下载测试", "open_id": "ou_test"},
                "role": "engineer", "allowed_scopes": ["A"], "expires_at": 9999999999,
            }
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                file = Path(tmpdir) / "当前填写MOP.xlsx"
                file.write_bytes(b"workbook-with-current-signatures")
                with patch.object(PortalRuntime.service, "fill_engineer_mop_file", return_value={"path": str(file), "file_name": file.name}) as fill:
                    client = TestClient(controller._build_app())
                    body = {"scope": "A", "sheet_name": "填写页", "cell_edits": [{"row": 1, "col": 2, "value": "当前填写"}]}
                    unauthorized = client.post("/api/engineer/mop/fill?download=1", json=body)
                    self.assertEqual(unauthorized.status_code, 401)
                    fill.assert_not_called()
                    denied = client.post("/api/engineer/mop/fill?download=1", json=body,
                        headers={"Cookie": f"{AUTH_COOKIE_NAME}={session_id}"})
                    self.assertEqual(denied.status_code, 403)
                    fill.assert_not_called()
                    with patch.object(controller, "_authorized_scope_or_error", return_value="A"):
                        response = client.post("/api/engineer/mop/fill?download=1", json=body,
                            headers={"Cookie": f"{AUTH_COOKIE_NAME}={session_id}"})
                    self.assertEqual(response.status_code, 200, response.text)
                    self.assertEqual(response.content, file.read_bytes())
                    self.assertIn("attachment;", response.headers["content-disposition"])
                    self.assertEqual(response.headers["cache-control"], "no-store")
                    self.assertEqual(fill.call_args.kwargs["operator_open_id"], "ou_test")
                    self.assertEqual(fill.call_args.kwargs["cell_edits"], body["cell_edits"])
        finally:
            with PortalRuntime.auth_manager._lock:
                PortalRuntime.auth_manager._sessions = original_sessions

    def test_signature_images_are_never_exposed_to_browser(self):
        client = TestClient(
            FastAPIPortalController(host="127.0.0.1", port=18766)._build_app()
        )

        for path in (
            "/api/signatures/image?record_id=person-1&token=secret",
            "/api/signatures/temporary/image?temporary_id=temp-1&token=secret",
        ):
            response = client.get(path)
            self.assertEqual(response.status_code, 404, response.text)
            self.assertIn("仅供后端生成文件", response.json()["error"])

    def test_mop_fill_route_forwards_operator_and_signature_context(self):
        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        original_service = PortalRuntime.service
        original_sessions = dict(PortalRuntime.auth_manager._sessions)
        service = _FakeMopSignatureRouteService()
        session_id = "mop-signature-route-session"
        PortalRuntime.service = service
        with PortalRuntime.auth_manager._lock:
            PortalRuntime.auth_manager._sessions[session_id] = {
                "session_id": session_id,
                "user": {"name": "MOP操作人", "open_id": "ou_mop_operator"},
                "role": "admin",
                "allowed_scopes": ["A"],
                "expires_at": 9999999999,
            }
        client = TestClient(controller._build_app())
        headers = {"Cookie": f"{AUTH_COOKIE_NAME}={session_id}"}
        try:
            with patch.object(controller, "_authorized_scope_or_error", return_value="A"):
                response = client.post(
                    "/api/engineer/mop/fill",
                    headers=headers,
                    json={
                        "scope": "A",
                        "notice_key": "notice-1",
                        "signature_context_key": "notice-1|mop:mop-1|attachment:file-1",
                        "local_file_path": "local.xlsx",
                        "signatures": [
                            {"source": "staff", "role": "implementer", "record_id": "person-1"}
                        ],
                    },
                )
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(len(service.calls), 1)
            self.assertEqual(service.calls[0]["operator_open_id"], "ou_mop_operator")
            self.assertEqual(service.calls[0]["notice_key"], "notice-1")
            self.assertEqual(
                service.calls[0]["signature_context_key"],
                "notice-1|mop:mop-1|attachment:file-1",
            )
        finally:
            PortalRuntime.service = original_service
            with PortalRuntime.auth_manager._lock:
                PortalRuntime.auth_manager._sessions = original_sessions

    def test_deletion_audit_failure_never_changes_business_result(self):
        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        with patch.object(
            PortalRuntime.service,
            "record_deletion_log",
            side_effect=RuntimeError("删除日志表暂时不可用"),
        ):
            controller._record_deletion_audit(
                source="网页",
                deletion_type="删除通告",
                business_type="维保通告",
                record_name="A楼删除日志隔离测试",
                target_record_id="rec-delete-audit-isolation",
                remote_deleted=True,
            )

    def test_repair_scope_request_rejects_unknown_fields(self):
        parsed = parse_api_model(RepairScopeRequest, {"scope": "E"})
        self.assertEqual(parsed.scope, "E")
        with self.assertRaises(ValueError):
            parse_api_model(
                RepairScopeRequest,
                {"scope": "E", "summary_record_id": "rec-unexpected"},
            )

    def test_repair_management_relations_are_single_select(self):
        for model in (RepairManagementRecordRequest, RepairManagementPrefillRequest):
            with self.assertRaises(ValueError):
                parse_api_model(
                    model,
                    {
                        "source_repair_ids": ["rec-repair-1", "rec-repair-2"],
                    },
                )
            with self.assertRaises(ValueError):
                parse_api_model(
                    model,
                    {
                        "source_followup_ids": ["rec-followup-1"],
                    },
                )

        with self.assertRaises(ValueError):
            parse_api_model(RepairFollowupRecordRequest, {"scope": "E"})
        with self.assertRaises(ValueError):
            parse_api_model(RepairFollowupBindRequest, {"scope": "E"})

    def test_critical_guard_scope_template_route_forwards_operation_id(self):
        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        original_service = PortalRuntime.service
        original_sessions = dict(PortalRuntime.auth_manager._sessions)
        service = _FakeCriticalGuardTemplateRouteService()
        session_id = "critical-guard-template-route-session"
        PortalRuntime.service = service
        with PortalRuntime.auth_manager._lock:
            PortalRuntime.auth_manager._sessions[session_id] = {
                "session_id": session_id,
                "user": {"name": "测试管理员", "open_id": LI_SHILONG_OPEN_ID},
                "role": "admin",
                "allowed_scopes": ["A"],
                "expires_at": 9999999999,
            }
            PortalRuntime.auth_manager._sessions["critical-guard-user-session"] = {
                "session_id": "critical-guard-user-session",
                "user": {"name": "普通用户", "open_id": BUILDING_OPEN_ID_MAP["A"]},
                "role": "user",
                "allowed_scopes": ["A"],
                "expires_at": 9999999999,
            }
        client = TestClient(controller._build_app())
        headers = {"Cookie": f"{AUTH_COOKIE_NAME}={session_id}"}
        try:
            response = client.put(
                "/api/critical-guard/scope-template",
                headers=headers,
                json={
                    "scope": "A",
                    "sheet_type": "设备安全",
                    "items": [
                        {
                            "key": "row-1",
                            "category": "供配电",
                            "content": "检查设备运行状态",
                        }
                    ],
                    "expected_revision": 0,
                    "operation_id": "scope-template-route-operation",
                },
            )
            self.assertEqual(response.status_code, 200, response.text)
            self.assertTrue(response.json().get("ok"), response.text)
            self.assertEqual(len(service.calls), 1)
            self.assertEqual(
                service.calls[0]["operation_id"],
                "scope-template-route-operation",
            )
            with patch.object(
                PortalRuntime.state_store,
                "get_critical_guard_response",
                return_value={"response_id": "guard-response", "scope": "E"},
            ):
                image = client.get(
                    "/api/critical-guard/images/guard-response",
                    headers=headers,
                )
                workbook = client.get(
                    "/api/critical-guard/workbooks/guard-response",
                    headers=headers,
                )
                denied = client.get(
                    "/api/critical-guard/images/guard-response",
                    headers={
                        "Cookie": (
                            f"{AUTH_COOKIE_NAME}=critical-guard-user-session"
                        )
                    },
                )
            self.assertEqual(image.status_code, 200, image.text)
            self.assertEqual(image.content, b"test-image")
            self.assertEqual(workbook.status_code, 200, workbook.text)
            self.assertEqual(workbook.content, b"test-workbook")
            self.assertEqual(denied.status_code, 404, denied.text)
        finally:
            PortalRuntime.service = original_service
            with PortalRuntime.auth_manager._lock:
                PortalRuntime.auth_manager._sessions = original_sessions

    def test_signature_usage_confirmation_route_matches_service_contract(self):
        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        original_service = PortalRuntime.service
        original_sessions = dict(PortalRuntime.auth_manager._sessions)
        service = _FakeSignatureUsageRouteService()
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        service._state_store = LanPortalStateStore(Path(folder.name) / "state.sqlite")
        session_id = "signature-usage-route-session"
        PortalRuntime.service = service
        with PortalRuntime.auth_manager._lock:
            PortalRuntime.auth_manager._sessions[session_id] = {
                "session_id": session_id,
                "user": {"name": "测试人员", "open_id": "ou_signature_test"},
                "role": "user",
                "allowed_scopes": ["A"],
                "expires_at": 9999999999,
            }
        client = TestClient(controller._build_app())
        headers = {"Cookie": f"{AUTH_COOKIE_NAME}={session_id}"}
        try:
            payload = {
                    "scope": "A",
                    "notice_key": "critical-guard:task:A",
                    "notice_title": "暴雨蓝色预警",
                    "mop_attachment_name": "设备安全",
                    "context_type": "critical_guard",
                    "signatures": [
                        {
                            "source": "staff",
                            "record_id": "staff-record",
                            "role": "inspector",
                        }
                    ],
            }
            with patch("lan_bitable_template_portal.portal_service.external_real_write_guard",
                       return_value={"real_write_allowed": True}):
                response = client.post("/api/signatures/usage-confirmations/send", headers=headers, json=payload)
                self.assertEqual(response.status_code, 202, response.text)
                queued = response.json()["data"]
                self.assertEqual(queued["status"], "queued")
                self.assertEqual(queued["sent_count"], 0)
                self.assertTrue(service.started.wait(2))
                retry = client.post("/api/signatures/usage-confirmations/send", headers=headers, json=payload)
                self.assertEqual(retry.json()["data"]["delivery_id"], queued["delivery_id"])
                url = "/api/signatures/usage-confirmations/" + queued["delivery_id"]
                self.assertEqual(client.get(url, headers=headers).json()["data"]["status"], "running")
                service.finish.set()
                for _ in range(60):
                    result = client.get(url, headers=headers).json()["data"]
                    if result["status"] == "completed":
                        break
                    time.sleep(0.05)
                self.assertEqual(result["status"], "completed", result)
            self.assertEqual(len(service.calls), 1)
            self.assertEqual(service.calls[0]["context_type"], "critical_guard")
            self.assertEqual(service.calls[0]["operator_name"], "测试人员")
            self.assertEqual(service.calls[0]["signatures"][0]["role"], "inspector")
        finally:
            service.finish.set()
            PortalRuntime.service = original_service
            with PortalRuntime.auth_manager._lock:
                PortalRuntime.auth_manager._sessions = original_sessions

    def test_repair_management_and_event_transfer_routes_are_native_and_authorized(self):
        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        original_service = PortalRuntime.service
        original_sessions = dict(PortalRuntime.auth_manager._sessions)
        service = _FakeRepairEventRouteService()
        session_id = "repair-event-route-session"
        PortalRuntime.service = service
        with PortalRuntime.auth_manager._lock:
            PortalRuntime.auth_manager._sessions[session_id] = {
                "session_id": session_id,
                "user": {"name": "测试管理员", "open_id": LI_SHILONG_OPEN_ID},
                "role": "admin",
                "allowed_scopes": ["E"],
                "expires_at": 9999999999,
            }
            PortalRuntime.auth_manager._sessions["repair-e-duty"] = {
                "user": {"name": "E楼值班", "open_id": BUILDING_OPEN_ID_MAP["E"]},
                "role": "building", "allowed_scopes": ["E"], "expires_at": 9999999999,
            }
        client = TestClient(controller._build_app())
        headers = {"Cookie": f"{AUTH_COOKIE_NAME}={session_id}"}
        deletion_audits: list[dict] = []
        try:
            with (
                patch.object(
                    controller,
                    "_proxy_request",
                    side_effect=AssertionError("proxy used"),
                ),
                patch.object(
                    PortalRuntime.state_store,
                    "latest_repair_management_change_id",
                    return_value=7,
                ),
                patch.object(
                    controller,
                    "_record_deletion_audit",
                    side_effect=lambda **payload: deletion_audits.append(payload),
                ),
            ):
                unauth = client.get("/api/repair-management/records?scope=E")
                denied = client.get(
                    "/api/repair-management/records?scope=A",
                    headers={"Cookie": f"{AUTH_COOKIE_NAME}=repair-e-duty"},
                )
                listed = client.get(
                    "/api/repair-management/records?scope=E&q=冷站&state=completed&limit=3&focus_record_id=rec-focus",
                    headers=headers,
                )
                repair_status = client.get(
                    "/api/repair-management/status?scope=E&q=冷站&state=in_progress&limit=12&offset=3&refresh=1",
                    headers=headers,
                )
                repair_changes = client.get(
                    "/api/repair-management/changes?scope=E&after_id=2&limit=25",
                    headers=headers,
                )
                repair_failures = client.get(
                    "/api/repair-management/failures?scope=E",
                    headers=headers,
                )
                repair_integration_check = client.post(
                    "/api/repair-management/integration-check",
                    headers=headers,
                    json={"scope": "E"},
                )
                repair_reconcile = client.post(
                    "/api/repair-management/reconcile",
                    headers=headers,
                    json={"scope": "E"},
                )
                created = client.post(
                    "/api/repair-management/records",
                    headers=headers,
                    json={
                        "scope": "E",
                        "source_event_id": "rec-event",
                        "source_repair_ids": ["rec-repair"],
                        "source_month": "2026-06",
                        "fields": {"维修名称": "测试检修"},
                    },
                )
                updated = client.put(
                    "/api/repair-management/records/rec-1",
                    headers=headers,
                    json={
                        "scope": "E",
                        "source_event_id": "rec-event",
                        "source_repair_ids": ["rec-repair"],
                        "replace_source_relations": True,
                        "operation_id": "project-update-op",
                        "expected_version": "project-version-1",
                        "source_month": "2026-06",
                        "fields": {"专业": "电气"},
                    },
                )
                deleted = client.delete(
                    "/api/repair-management/records/rec-1"
                    "?scope=E&operation_id=project-delete-op",
                    headers=headers,
                )
                repair_events = client.get(
                    "/api/repair-management/event-candidates?scope=E&month=2026-06&q=告警&limit=5",
                    headers=headers,
                )
                repair_prefill = client.get(
                    "/api/repair-management/event-prefill?scope=E&month=2026-06&record_id=rec-event",
                    headers=headers,
                )
                repair_candidates = client.get(
                    "/api/repair-management/repair-candidates?scope=E&month=2026-06&event_record_id=rec-event&q=压缩机&limit=6",
                    headers=headers,
                )
                cmdb_candidates = client.get(
                    "/api/repair-management/cmdb-candidates?scope=E&q=CRAH&limit=8",
                    headers=headers,
                )
                cmdb_cache_status = client.get(
                    "/api/repair-management/cmdb-cache/status",
                    headers=headers,
                )
                cmdb_cache_refresh = client.post(
                    "/api/repair-management/cmdb-cache/refresh",
                    headers=headers,
                )
                followup_people = client.get(
                    "/api/repair-management/people?scope=E&q=张宇&limit=7",
                    headers=headers,
                )
                followups = client.get(
                    "/api/repair-management/followups?scope=E&summary_record_id=rec-summary&q=进展&limit=9",
                    headers=headers,
                )
                followup_bind_candidates = client.get(
                    "/api/repair-management/followup-bind-candidates?scope=E&summary_record_id=rec-summary&q=UPS&limit=15&refresh=1",
                    headers=headers,
                )
                followup_bound = client.post(
                    "/api/repair-management/followups/bind",
                    headers=headers,
                    json={
                        "scope": "E",
                        "summary_record_id": "rec-summary",
                        "followup_record_ids": [
                            "rec-unbound-1",
                            "rec-unbound-2",
                        ],
                    },
                )
                followup_created = client.post(
                    "/api/repair-management/followups",
                    headers=headers,
                    json={
                        "scope": "E",
                        "summary_record_id": "rec-summary",
                        "cmdb_record_ids": ["rec-cmdb-1", "rec-cmdb-2"],
                        "ledger_device_ids": ["rec-ledger-1"],
                        "fields": {"维修进展描述": "处理中"},
                    },
                )
                followup_updated = client.put(
                    "/api/repair-management/followups/rec-followup",
                    headers=headers,
                    json={
                        "scope": "E",
                        "summary_record_id": "rec-summary",
                        "cmdb_record_ids": ["rec-cmdb-1", "rec-cmdb-2"],
                        "ledger_device_ids": ["rec-ledger-2"],
                        "operation_id": "followup-update-op",
                        "expected_version": "followup-version-1",
                        "fields": {"维修进度": 1},
                    },
                )
                followup_deleted = client.delete(
                    "/api/repair-management/followups/rec-followup"
                    "?scope=E&summary_record_id=rec-summary"
                    "&operation_id=followup-delete-op"
                    "&expected_version=followup-version-2",
                    headers=headers,
                )
                combined_prefill = client.post(
                    "/api/repair-management/prefill",
                    headers=headers,
                    json={
                        "scope": "E",
                        "source_event_id": "rec-event",
                        "source_repair_ids": ["rec-repair"],
                        "source_month": "2026-06",
                    },
                )
                transferred = client.post(
                    "/api/events/transfer-repair",
                    headers=headers,
                    json={"scope": "E", "record_id": "rec-event", "month": "2026-06"},
                )

            self.assertEqual(unauth.status_code, 401)
            self.assertEqual(denied.status_code, 403)
            for response in [
                listed,
                repair_status,
                repair_changes,
                repair_failures,
                repair_integration_check,
                repair_reconcile,
                created,
                updated,
                deleted,
                repair_events,
                repair_prefill,
                repair_candidates,
                cmdb_candidates,
                cmdb_cache_status,
                cmdb_cache_refresh,
                followup_people,
                followups,
                followup_bind_candidates,
                followup_bound,
                followup_created,
                followup_updated,
                followup_deleted,
                combined_prefill,
                transferred,
            ]:
                self.assertEqual(response.status_code, 200, response.text)
                self.assertTrue(response.json().get("ok"), response.text)
            self.assertEqual(
                service.calls,
                [
                    ("list_repair", "E", "冷站", "completed", 3, "rec-focus"),
                    (
                        "repair_status",
                        "E",
                        "冷站",
                        "in_progress",
                        "all",
                        12,
                        3,
                        True,
                    ),
                    ("repair_changes", "E", 2, 25),
                    ("repair_failures", "E"),
                    ("repair_integration_check", "E"),
                    ("repair_reconcile", "E"),
                    (
                        "create_repair",
                        "E",
                        {"维修名称": "测试检修"},
                        "rec-event",
                        ("rec-repair",),
                        "2026-06",
                    ),
                    (
                        "update_repair",
                        "E",
                        "rec-1",
                        {"专业": "电气"},
                        "rec-event",
                        ("rec-repair",),
                        True,
                        "2026-06",
                        "project-update-op",
                        "project-version-1",
                    ),
                    ("delete_repair", "E", "rec-1"),
                    ("repair_events", "E", "2026-06", "告警", 5),
                    ("repair_prefill", "E", "rec-event", "2026-06"),
                    ("repair_candidates", "E", "rec-event", "2026-06", "压缩机", 6),
                    ("cmdb_candidates", "E", "CRAH", 8),
                    ("cmdb_cache_status",),
                    ("cmdb_cache_refresh",),
                    ("followup_people", "E", "张宇", 7, False),
                    ("list_followups", "E", "rec-summary", "进展", 9),
                    (
                        "followup_bind_candidates",
                        "E",
                        "rec-summary",
                        "UPS",
                        15,
                        True,
                    ),
                    (
                        "bind_followups",
                        "E",
                        "rec-summary",
                        ("rec-unbound-1", "rec-unbound-2"),
                    ),
                    (
                        "create_followup",
                        "E",
                        "rec-summary",
                        ("rec-cmdb-1", "rec-cmdb-2"),
                        {"维修进展描述": "处理中"},
                        ("rec-ledger-1",),
                    ),
                    (
                        "update_followup",
                        "E",
                        "rec-followup",
                        "rec-summary",
                        ("rec-cmdb-1", "rec-cmdb-2"),
                        {"维修进度": 1},
                        "followup-update-op",
                        "followup-version-1",
                        ("rec-ledger-2",),
                    ),
                    (
                        "delete_followup",
                        "E",
                        "rec-followup",
                        "rec-summary",
                        "followup-delete-op",
                        "followup-version-2",
                    ),
                    ("combined_prefill", "E", "rec-event", ("rec-repair",), "2026-06"),
                    ("transfer_repair", "rec-event", "2026-06"),
                ],
            )
            self.assertTrue(transferred.json()["data"]["transfer_to_overhaul"])
            self.assertEqual(
                [item["deletion_type"] for item in deletion_audits],
                ["删除维修项目", "删除维修跟进记录"],
            )
            self.assertEqual(
                [item["operation_id"] for item in deletion_audits],
                ["project-delete-op", "followup-delete-op"],
            )
        finally:
            PortalRuntime.service = original_service
            with PortalRuntime.auth_manager._lock:
                PortalRuntime.auth_manager._sessions = original_sessions

    def test_workbench_action_keeps_extra_fields_for_compatibility(self):
        model = parse_api_model(
            WorkbenchActionRequest,
            {
                "scope": "A",
                "action": "start",
                "record_id": "rec-1",
                "custom_field": "kept",
            },
        )
        payload = model.to_payload()
        self.assertEqual(payload["scope"], "A")
        self.assertEqual(payload["record_id"], "rec-1")
        self.assertEqual(payload["custom_field"], "kept")

    def test_permission_request_requires_scope_list_shape(self):
        with self.assertRaises(ValueError):
            parse_api_model(PermissionRequestCreate, {"scopes": "A"})

    def test_permission_review_models_keep_safe_defaults(self):
        review = parse_api_model(PermissionRequestReviewRequest, {}).to_payload()
        with self.assertRaises(ValueError):
            parse_api_model(PermissionRequestBulkReviewRequest, {})
        with self.assertRaises(ValueError):
            parse_api_model(PermissionRequestBulkReviewRequest, {"request_ids": []})
        bulk = parse_api_model(PermissionRequestBulkReviewRequest, {"request_ids": ["request-test"]}).to_payload()
        self.assertEqual(review["scopes"], [])
        self.assertEqual(review["reason"], "")
        self.assertEqual(bulk["request_ids"], ["request-test"])
        self.assertEqual(bulk["scopes_by_request_id"], {})

    def test_ongoing_delete_defaults_are_stable(self):
        payload = parse_api_model(OngoingDeleteRequest, {}).to_payload()
        self.assertEqual(payload["scope"], "ALL")
        self.assertEqual(payload["work_type"], "maintenance")

    def test_job_mark_stuck_failed_default_reason_is_stable(self):
        payload = parse_api_model(JobMarkStuckFailedRequest, {}).to_payload()
        self.assertIn("卡住任务", payload["reason"])

    def test_qt_command_payload_must_be_object(self):
        with self.assertRaises(ValueError):
            parse_api_model(QtCommandRequest, {"command": "x", "payload": "bad"})

    def test_qt_local_models_keep_safe_defaults(self):
        dialog = parse_api_model(QtDialogSessionRequest, {}).to_payload()
        clipboard_ack = parse_api_model(QtClipboardAckRequest, {}).to_payload()
        event_ack = parse_api_model(QtEventAckRequest, {}).to_payload()
        self.assertEqual(dialog["payload"], {})
        self.assertTrue(clipboard_ack["ok"])
        self.assertTrue(event_ack["ok"])

    def test_qt_delta_requires_list_shapes(self):
        with self.assertRaises(ValueError):
            parse_api_model(QtActiveItemsDeltaRequest, {"upserts": {"bad": True}})

    def test_qt_progress_keeps_extra_fields_for_bridge_compatibility(self):
        payload = parse_api_model(
            QtJobProgressRequest,
            {"phase": "uploading", "custom": "kept"},
        ).to_payload()
        self.assertEqual(payload["phase"], "uploading")
        self.assertEqual(payload["custom"], "kept")

    def test_qt_notice_upload_command_is_pass_through(self):
        payload = parse_api_model(
            QtCommandRequest,
            {
                "command": "notice_upload",
                "payload": {"data_dict": {"record_id": "rid-1"}, "action_type": "upload"},
            },
        ).to_payload()
        self.assertEqual(payload["command"], "notice_upload")
        self.assertEqual(payload["payload"]["data_dict"]["record_id"], "rid-1")
        self.assertEqual(payload["payload"]["action_type"], "upload")

    def test_inline_image_payload_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "upload_id"):
            FastAPIPortalController._reject_large_inline_images(
                {"extra_images": [{"bytes_b64": "a" * (260 * 1024)}]}
            )
        with self.assertRaisesRegex(ValueError, "base64"):
            FastAPIPortalController._reject_large_inline_images(
                {"extra_images": [{"upload_id": "up-1", "bytes_b64": "small"}]}
            )
        FastAPIPortalController._reject_large_inline_images({"extra_images": [{"upload_id": "up-1"}]})

    def test_notice_upload_attachment_stats(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = LanPortalStateStore(Path(tmp) / "state.sqlite3")
            store.put_notice_upload_attachment(
                open_id="ou-test",
                file_name="site.png",
                mime_type="image/png",
                content=b"12345",
            )
            stats = store.notice_upload_attachment_stats()
            self.assertEqual(stats["total"], 1)
            self.assertEqual(stats["pending"], 1)
            self.assertEqual(stats["total_bytes"], 5)

    def test_notice_upload_attachment_capacity_limit(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = LanPortalStateStore(Path(tmp) / "state.sqlite3")
            store.put_notice_upload_attachment(content=b"12345", max_pending_bytes=10)
            with self.assertRaisesRegex(ValueError, "暂存空间已满"):
                store.put_notice_upload_attachment(content=b"678901", max_pending_bytes=10)

    def test_batch_job_visibility_uses_auth_open_id(self):
        session = {"user": {"open_id": "ou-allowed"}, "role": "user", "is_admin": False}
        visible_job = {"request": {"_auth_open_id": "ou-allowed"}}
        denied_job = {"request": {"_auth_open_id": "ou-other"}}
        self.assertTrue(FastAPIPortalController._job_visible_to_session(visible_job, session))
        self.assertFalse(FastAPIPortalController._job_visible_to_session(denied_job, session))
        self.assertFalse(FastAPIPortalController._job_visible_to_session(
            {"request": {"_auth_open_id": "ou-allowed", "work_type": "change"}}, session))

    def test_engineer_job_visibility_and_retry_follow_current_profession(self):
        auth = PortalRuntime.auth_manager
        session = {"user": {"open_id": "ou-allowed"}, "role": "user"}
        profile = {**auth.account_profile("ou-allowed"), "category": "engineer", "level": "L2",
                   "specialties": ["电气"]}
        request = {"_auth_open_id": "ou-allowed", "_web_action_request": True, "work_type": "maintenance",
                   "action": "end", "scope": "A"}
        with patch.object(auth, "account_profile", return_value=profile):
            for specialty, expected in (("电气", True), ("暖通", False), ("", True)):
                job = {"request": {**request, "specialty": specialty}}
                self.assertEqual(FastAPIPortalController._job_visible_to_session(job, session), expected)
                self.assertEqual(FastAPIPortalController._can_retry_notice_job(job, session), expected)
            job = {"request": request, "retry_request": {**request, "specialty": "暖通"}}
            self.assertFalse(FastAPIPortalController._can_retry_notice_job(job, session))


if __name__ == "__main__":
    unittest.main()
