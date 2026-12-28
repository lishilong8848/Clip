from __future__ import annotations

import io
import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from fastapi.testclient import TestClient


BIN_DIR = Path(__file__).resolve().parent
if str(BIN_DIR) not in sys.path:
    sys.path.insert(0, str(BIN_DIR))

os.environ.setdefault("CLIPFLOW_MOCK_EXTERNAL", "1")

from clipflow_backend.main import FastAPIPortalController, PortalRuntime  # noqa: E402
from lan_bitable_template_portal.portal_auth import AUTH_COOKIE_NAME  # noqa: E402
from lan_bitable_template_portal.portal_service import (  # noqa: E402
    DRILL_ARCHIVE_SIMPLE_UPLOAD_MAX_BYTES,
    MaintenancePortalService,
    PortalConflictError,
    PortalError,
)


class DrillBackendIntegrationTests(unittest.TestCase):
    def test_http_routes_filter_drafts_and_create_empty_execution(self):
        self.enterContext(patch.object(PortalRuntime.auth_manager, "account_profile", return_value={"modules": ["drills"]}))
        self.enterContext(patch.object(PortalRuntime.auth_manager, "is_admin", side_effect=lambda session: (session or {}).get("role") == "admin"))
        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        definitions = [
            {
                "drill_id": "draft-drill",
                "status": "draft",
                "source": {"path": r"D:\private\draft.xlsx", "name": "draft.xlsx"},
            },
            {
                "drill_id": "published-drill",
                "status": "published",
                "source": {
                    "path": r"D:\private\published.xlsx",
                    "name": "published.xlsx",
                },
            },
            {"drill_id": "restricted-drill", "status": "published", "assigned_scopes": ["A"]},
        ]
        drills = Mock()
        drills._execution_status_rows.return_value = []
        drills.list_definitions.return_value = definitions
        drills.pending_counts.return_value = {"A": 1, "E": 1}
        drills.get_definition.side_effect = lambda drill_id: next(
            item for item in definitions if item["drill_id"] == drill_id
        )
        drills.get_execution.return_value = {
            "drill_id": "published-drill",
            "scope": "E",
            "version": 0,
            "status": "draft",
            "generated": {},
        }
        controller._drills = drills
        previous_sessions = dict(PortalRuntime.auth_manager._sessions)
        with PortalRuntime.auth_manager._lock:
            PortalRuntime.auth_manager._sessions.update(
                {
                    "drill-user": {
                        "session_id": "drill-user",
                        "user": {"name": "E楼用户", "open_id": ""},
                        "role": "user",
                        "allowed_scopes": ["E"],
                        "expires_at": 9_999_999_999,
                    },
                    "drill-admin": {
                        "session_id": "drill-admin",
                        "user": {"name": "管理员", "open_id": ""},
                        "role": "admin",
                        "allowed_scopes": ["A"],
                        "expires_at": 9_999_999_999,
                    },
                }
            )
        client = TestClient(controller._build_app())
        try:
            with patch.object(PortalRuntime.service, "_load_external_signature_people", return_value=[]), patch.object(
                PortalRuntime.service,
                "_load_signature_people",
                return_value=[
                    {"record_id": "person-a", "name": "A楼人员", "building": "A楼"},
                    {"record_id": "person-e", "name": "E楼人员", "building": "E楼"},
                ],
            ) as people_loader:
                user = client.get(
                    "/api/drills/bootstrap?scope=E&month=2026-08&refresh_people=1&include_execution=1",
                    headers={"Cookie": f"{AUTH_COOKIE_NAME}=drill-user"},
                )
                people_loader.assert_called_once_with(force=True)
                drills._execution_status_rows.assert_called_once_with()
                drills.list_definitions.assert_called_once_with("2026-08", include_archived=False, execution_rows=[])
                drills.pending_counts.assert_called_once_with(definitions, ["E"], execution_rows=[])
                other_building = client.get(
                    "/api/drills/bootstrap?scope=A&month=2026-08",
                    headers={"Cookie": f"{AUTH_COOKIE_NAME}=drill-user"},
                )
                admin = client.get(
                    "/api/drills/bootstrap?month=2026-08",
                    headers={"Cookie": f"{AUTH_COOKIE_NAME}=drill-admin"},
                )
                denied = client.get(
                    "/api/drills/draft-drill/execution?scope=E",
                    headers={"Cookie": f"{AUTH_COOKIE_NAME}=drill-user"},
                )
                allowed = client.get(
                    "/api/drills/published-drill/execution?scope=E",
                    headers={"Cookie": f"{AUTH_COOKIE_NAME}=drill-user"},
                )
                listing = client.get(
                    "/api/drills?scope=E&month=2026-08",
                    headers={"Cookie": f"{AUTH_COOKIE_NAME}=drill-user"},
                )
                for action in ("execution", "preview", "print-model", "download"):
                    restricted = client.get(
                        f"/api/drills/restricted-drill/{action}?scope=E",
                        headers={"Cookie": f"{AUTH_COOKIE_NAME}=drill-user"},
                    )
                    self.assertEqual(restricted.status_code, 403, restricted.text)
                    self.assertIn("未分配", restricted.json()["error"])
                with patch.object(controller, "_queue_drill_job") as enqueue:
                    restricted = client.post(
                        "/api/drills/restricted-drill/retry-sync?scope=E",
                        headers={"Cookie": f"{AUTH_COOKIE_NAME}=drill-user"},
                    )
                    self.assertGreaterEqual(restricted.status_code, 400)
                    enqueue.assert_not_called()
            self.assertEqual(user.status_code, 200, user.text)
            self.assertEqual(
                [item["drill_id"] for item in user.json()["data"]["drills"]],
                ["published-drill"],
            )
            self.assertEqual(user.json()["data"]["scopes"][0]["pending"], 1)
            self.assertEqual(
                [person["record_id"] for person in user.json()["data"]["people"]],
                ["person-a", "person-e"],
            )
            self.assertEqual(other_building.status_code, 403, other_building.text)
            self.assertNotIn("path", user.json()["data"]["drills"][0]["source"])
            self.assertEqual(
                {item["drill_id"] for item in admin.json()["data"]["drills"]},
                {"draft-drill", "published-drill", "restricted-drill"},
            )
            self.assertEqual(listing.status_code, 200, listing.text)
            self.assertTrue(user.json()["data"]["includes_execution"])
            self.assertEqual(user.json()["data"]["drills"], listing.json()["data"]["items"])
            self.assertFalse(admin.json()["data"]["includes_execution"])
            self.assertEqual([item["drill_id"] for item in listing.json()["data"]["items"]], ["published-drill"])
            self.assertEqual(denied.status_code, 403, denied.text)
            self.assertIn("尚未发布", denied.json()["error"])
            self.assertEqual(allowed.status_code, 200, allowed.text)
            drills.get_execution.assert_called_with(
                "published-drill", "E", create=False
            )
            drills.create_definition.return_value = {"drill_id": "new", "assigned_scopes": ["A", "C"]}
            created = client.post(
                "/api/drills",
                headers={"Cookie": f"{AUTH_COOKIE_NAME}=drill-admin"},
                data={"name": "指定楼栋", "year": "2026", "month": "9", "assigned_scopes": '["A","C"]'},
                files={"file": ("test.xlsx", b"test", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")},
            )
            self.assertEqual(created.status_code, 200, created.text)
            self.assertEqual(drills.create_definition.call_args.kwargs["assigned_scopes"], ["A", "C"])
            for scopes in ("[]", '["H"]', "not-json"):
                with self.subTest(scopes=scopes):
                    rejected = client.post(
                        "/api/drills",
                        headers={"Cookie": f"{AUTH_COOKIE_NAME}=drill-admin"},
                        data={"name": "指定楼栋", "year": "2026", "month": "9", "assigned_scopes": scopes},
                        files={"file": ("test.xlsx", b"test")},
                    )
                    self.assertEqual(rejected.status_code, 400, rejected.text)
            self.assertEqual(drills.create_definition.call_count, 1)
        finally:
            with PortalRuntime.auth_manager._lock:
                PortalRuntime.auth_manager._sessions = previous_sessions

    def test_public_payload_hides_local_paths_and_file_tokens(self):
        payload = FastAPIPortalController._public_drill_payload(
            {
                "drill_id": "d1",
                "source": {
                    "path": r"D:\private\source.xlsx",
                    "name": "source.xlsx",
                    "sha256": "abc",
                },
                "generated": {"file_path": r"D:\private\current.xlsx"},
                "sync": {"file_token": "secret", "status": "synced"},
            }
        )
        self.assertEqual(payload["source"], {"name": "source.xlsx", "sha256": "abc"})
        self.assertEqual(payload["generated"], {})
        self.assertEqual(payload["sync"], {"status": "synced"})

    def test_archive_retry_reuses_verified_remote_version_without_reupload(self):
        service = object.__new__(MaintenancePortalService)
        service._drill_archive_lock = threading.RLock()
        existing = {
            "record_id": "rec-1",
            "fields": {
                "本地演练ID": "drill-1:A",
                "生成版本": 4,
                "演练文件名": "演练.xlsx",
                "演练记录表": [{"file_token": "file-1"}],
            },
        }
        with (
            patch.object(service, "_ensure_drill_archive_schema", return_value={}),
            patch.object(service, "_find_drill_archive_records", return_value=[existing]),
            patch.object(service, "_upload_drill_archive_file") as upload,
        ):
            result = service.sync_drill_archive(
                drill_id="drill-1",
                scope="A",
                year=2026,
                month=8,
                generated_version=4,
                file_path="unused.xlsx",
                file_name="演练.xlsx",
            )
        self.assertTrue(result["reused"])
        self.assertEqual(result["record_id"], "rec-1")
        self.assertEqual(result["file_token"], "file-1")
        upload.assert_not_called()

    def test_upload_dispatches_large_file_to_multipart(self):
        service = object.__new__(MaintenancePortalService)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "large.xlsx"
            with path.open("wb") as handle:
                handle.truncate(DRILL_ARCHIVE_SIMPLE_UPLOAD_MAX_BYTES + 1)
            with (
                patch.object(service, "_upload_large_bitable_file", return_value="large") as large,
                patch.object(service, "_upload_drive_media_file", return_value="small") as small,
            ):
                token = service._upload_drill_archive_file(
                    file_path=path,
                    file_name=path.name,
                    parent_node="canonical-app-token",
                )
        self.assertEqual(token, "large")
        large.assert_called_once()
        self.assertEqual(large.call_args.kwargs["app_token"], "canonical-app-token")
        small.assert_not_called()

    def test_archive_resolves_wiki_alias_to_canonical_bitable_token(self):
        service = object.__new__(MaintenancePortalService)
        service._http_client = Mock()
        with (
            patch.object(service, "_auth_headers", return_value={}),
            patch.object(
                service,
                "_request_payload",
                return_value={"code": 0, "data": {"app": {"app_token": "canonical-app-token"}}},
            ) as request,
        ):
            self.assertEqual(
                service._canonical_bitable_app_token("wiki-alias-token"),
                "canonical-app-token",
            )
            self.assertEqual(
                service._canonical_bitable_app_token("wiki-alias-token"),
                "canonical-app-token",
            )
        request.assert_called_once()

    def test_archive_refuses_to_replace_a_newer_remote_version(self):
        service = object.__new__(MaintenancePortalService)
        service._drill_archive_lock = threading.RLock()
        existing = {
            "record_id": "rec-newer",
            "fields": {
                "本地演练ID": "drill-1:A",
                "生成版本": 5,
                "演练文件名": "演练.xlsx",
                "演练记录表": [{"file_token": "file-newer"}],
            },
        }
        with (
            patch.object(service, "_ensure_drill_archive_schema", return_value={}),
            patch.object(service, "_find_drill_archive_records", return_value=[existing]),
            patch.object(service, "_upload_drill_archive_file") as upload,
        ):
            with self.assertRaisesRegex(PortalConflictError, "高于本机"):
                service.sync_drill_archive(
                    drill_id="drill-1",
                    scope="A",
                    year=2026,
                    month=8,
                    generated_version=4,
                    file_path="unused.xlsx",
                    file_name="演练.xlsx",
                )
        upload.assert_not_called()

    def test_preview_and_print_return_names_without_reading_signatures(self):
        self.enterContext(patch.object(PortalRuntime.auth_manager, "account_profile", return_value={"modules": ["drills"]}))
        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        model = {"signature_cells": [{"range": "H14", "signers": [{"record_id": "rec-1", "name": "甲"}]}]}
        controller._drills = Mock()
        controller._drills.get_definition.return_value = {"status": "published", "assigned_scopes": ["E"]}
        controller._drills.preview_model.return_value = model
        controller._drills.print_model.return_value = model
        sessions = dict(PortalRuntime.auth_manager._sessions)
        with PortalRuntime.auth_manager._lock:
            PortalRuntime.auth_manager._sessions["drill-preview-user"] = {
                "session_id": "drill-preview-user", "user": {"name": "E楼用户"},
                "role": "user", "allowed_scopes": ["E"], "expires_at": 9_999_999_999,
            }
        try:
            client = TestClient(controller._build_app())
            with patch.object(PortalRuntime.service, "drill_signature_image_bytes", side_effect=AssertionError("signature read forbidden")) as read:
                for endpoint in ("preview", "print-model"):
                    response = client.get(
                        f"/api/drills/drill-1/{endpoint}?scope=E&sheet=record",
                        headers={"Cookie": f"{AUTH_COOKIE_NAME}=drill-preview-user"},
                    )
                    self.assertEqual(response.status_code, 200, response.text)
                    payload = response.json()["data"]["model"]
                    self.assertEqual(payload["signature_cells"][0]["signers"][0]["name"], "甲")
                    self.assertNotIn("image_data_url", response.text)
                read.assert_not_called()
        finally:
            with PortalRuntime.auth_manager._lock:
                PortalRuntime.auth_manager._sessions = sessions

    def test_draft_can_save_incomplete_but_generate_cannot(self):
        controller = object.__new__(FastAPIPortalController)
        controller._drill_people = lambda scope, refresh=False: []
        definition = {
            "configuration": {
                "steps": [{"row": 13, "location": "ECC", "signature_slots": 2}]
            }
        }
        execution = {"commander": {}, "participants": [], "step_signers": {}}
        controller._validate_drill_people_payload(
            "A",
            definition,
            execution,
            require_complete=False,
            require_signatures=False,
        )
        with self.assertRaisesRegex(PortalError, "指挥人"):
            controller._validate_drill_people_payload(
                "A",
                definition,
                execution,
                require_complete=True,
                require_signatures=True,
            )

    def test_non_admin_cannot_read_unpublished_drill_by_id(self):
        controller = object.__new__(FastAPIPortalController)
        controller._drills = Mock()
        controller._drills.get_definition.return_value = {
            "drill_id": "d1",
            "status": "draft",
        }
        with patch.object(PortalRuntime.auth_manager, "is_admin", return_value=False):
            with self.assertRaisesRegex(PortalError, "尚未发布"):
                controller._require_drill_visible({}, "d1")

    def test_drill_people_include_all_buildings_beyond_first_500_without_raw_signatures(self):
        controller = object.__new__(FastAPIPortalController)
        people = [
            {
                "record_id": f"person-{index}",
                "building": ("A楼", "E楼", "H楼", "110站", "")[index % 5],
                "has_signature": index % 2 == 0,
                "raw_fields": {"签名": "must-stay-private"},
            }
            for index in range(502)
        ]
        with patch.object(PortalRuntime.service, "_load_external_signature_people", return_value=[]), patch.object(PortalRuntime.service, "_load_signature_people", return_value=people) as load:
            for scope in ("A", "E", ""):
                result = controller._drill_people(scope, refresh=True)
                self.assertEqual(len(result), 502)
                self.assertEqual(result[-1]["record_id"], "person-501")
                self.assertTrue(all("raw_fields" not in person for person in result))
            load.assert_called_with(force=True)
        self.assertIn("raw_fields", people[0])

    def test_failed_drill_refresh_does_not_publish_a_partial_directory(self):
        service = object.__new__(MaintenancePortalService)
        with patch.object(service, "_load_signature_people", return_value=[{"record_id": "s1", "name": "测试甲"}]), \
                patch.object(service, "_load_external_signature_people", side_effect=TimeoutError("offline")):
            with self.assertRaisesRegex(PortalError, "刷新不完整"):
                service.drill_signature_people(refresh=True)

    def test_cross_building_people_can_save_and_generate_but_still_require_valid_signatures(self):
        controller = object.__new__(FastAPIPortalController)
        people = [
            {"record_id": "a", "name": "A楼指挥人", "building": "A楼", "has_signature": True},
            {"record_id": "b", "name": "B楼参演人", "building": "B楼", "has_signature": True},
        ]
        definition = {"configuration": {"steps": [{"row": 13, "location": "ECC", "signature_slots": 2}]}}
        execution = {
            "commander": {"record_id": "a", "name": "不可采信的姓名"},
            "participants": [{"record_id": "b"}],
            "step_signers": {"13": ["a", "b"]},
        }
        with patch.object(PortalRuntime.service, "_load_external_signature_people", return_value=[]), patch.object(PortalRuntime.service, "_load_signature_people", return_value=people):
            controller._validate_drill_people_payload(
                "E", definition, execution, require_complete=True, require_signatures=True,
            )
            self.assertEqual(execution["commander"]["name"], "A楼指挥人")
            self.assertEqual([person["record_id"] for person in execution["participants"]], ["a", "b"])
            people[1]["has_signature"] = False
            with self.assertRaisesRegex(PortalError, "尚未保存可用签名"):
                controller._validate_drill_people_payload(
                    "E", definition, execution, require_complete=True, require_signatures=True,
                )
            execution["participants"].append({"record_id": "deleted-person"})
            with self.assertRaisesRegex(PortalError, "不在当前候选目录"):
                controller._validate_drill_people_payload(
                    "E", definition, execution, require_complete=False, require_signatures=False,
                )

    def test_evaluator_can_be_outside_participants_and_must_have_signature(self):
        controller = object.__new__(FastAPIPortalController)
        people = [
            {"record_id": "actor", "name": "参演人", "has_signature": True},
            {"record_id": "reviewer", "name": "评估人", "has_signature": True},
        ]
        controller._drill_people = lambda scope, refresh=False: people
        definition = {"configuration": {"steps": [], "mapping": {
            "reviewer_signature": "C18:E18", "review_time": "G18:I18",
            "assessment": {"evaluator_signature": "D12:F12", "evaluation_time": "H12:K12"},
        }}}
        execution = {
            "commander": {"record_id": "actor"}, "participants": [{"record_id": "actor"}],
            "evaluator": {"record_id": "reviewer", "name": "untrusted"}, "step_signers": {},
        }
        controller._validate_drill_people_payload("A", definition, execution, require_complete=True, require_signatures=True)
        self.assertEqual(execution["participants"], [{"record_id": "actor", "name": "参演人"}])
        self.assertEqual(execution["evaluator"], {"record_id": "reviewer", "name": "评估人"})
        people[1]["has_signature"] = False
        with self.assertRaisesRegex(PortalError, "评估人"):
            controller._validate_drill_people_payload("A", definition, execution, require_complete=True, require_signatures=True)
        execution["evaluator"] = {}
        controller._validate_drill_people_payload("A", definition, execution, require_complete=True, require_signatures=True)
        self.assertEqual(execution["evaluator"], {})
        people[0]["has_signature"] = False
        with self.assertRaisesRegex(PortalError, "参演人"):
            controller._validate_drill_people_payload("A", definition, execution, require_complete=True, require_signatures=True)

    def test_step_signer_slots_keep_empty_middle_position(self):
        controller = object.__new__(FastAPIPortalController)
        people = [
            {"record_id": "a", "name": "甲", "has_signature": True},
            {"record_id": "b", "name": "乙", "has_signature": True},
        ]
        definition = {"configuration": {"steps": [{"row": 14, "location": "机房", "signature_slots": 3}]}}
        execution = {
            "commander": people[0], "participants": people,
            "step_signers": {"14": ["a", "", "b"]},
        }
        with patch.object(controller, "_drill_people", return_value=people):
            controller._validate_drill_people_payload(
                "A", definition, execution, require_complete=True, require_signatures=True,
            )
        self.assertEqual(execution["step_signers"]["14"], ["a", "", "b"])

    def test_zero_signature_ecc_step_does_not_require_commander_assignment(self):
        controller = object.__new__(FastAPIPortalController)
        person = {"record_id": "a", "name": "指挥人", "has_signature": True}
        definition = {"configuration": {"steps": [{"row": 17, "location": "ECC", "signature_slots": 0}]}}
        with patch.object(controller, "_drill_people", return_value=[person]):
            execution = {"commander": person, "participants": [person], "step_signers": {"17": []}}
            controller._validate_drill_people_payload("A", definition, execution, require_complete=True, require_signatures=True)
            self.assertEqual(execution["step_signers"]["17"], [])
            execution["step_signers"]["17"] = ["a"]
            with self.assertRaisesRegex(PortalError, "最多选择 0"):
                controller._validate_drill_people_payload("A", definition, execution, require_complete=True, require_signatures=True)

    def test_ecc_step_accepts_commander_in_any_signature_slot(self):
        controller = object.__new__(FastAPIPortalController)
        people = [
            {"record_id": "a", "name": "指挥人", "has_signature": True},
            {"record_id": "b", "name": "执行人", "has_signature": True},
        ]
        definition = {"configuration": {"steps": [{"row": 19, "location": "ECC", "signature_slots": 3}]}}
        with patch.object(controller, "_drill_people", return_value=people):
            for assigned in (["b", "a"], ["b", "", "a"]):
                execution = {
                    "commander": people[0], "participants": people,
                    "step_signers": {"19": assigned},
                }
                controller._validate_drill_people_payload(
                    "A", definition, execution, require_complete=True, require_signatures=True,
                )
                self.assertEqual(execution["step_signers"]["19"], assigned)
            for assigned in ([], ["b", ""]):
                execution = {
                    "commander": people[0], "participants": people,
                    "step_signers": {"19": assigned},
                }
                with self.assertRaisesRegex(PortalError, "任意签名位选择指挥人"):
                    controller._validate_drill_people_payload(
                        "A", definition, execution, require_complete=True, require_signatures=True,
                    )

    def test_drill_jobs_use_the_dedicated_single_worker_executor(self):
        controller = object.__new__(FastAPIPortalController)
        controller._shutdown_event = threading.Event()
        controller._drill_jobs_lock = threading.RLock()
        controller._drill_jobs = set()
        controller._drill_executor = Mock()
        controller._background_executor = Mock()
        controller._run_drill_job = Mock()
        self.assertTrue(
            controller._queue_drill_job(
                "drill-1",
                "A",
                generate=True,
                expected_execution_version=3,
            )
        )
        controller._drill_executor.submit.assert_called_once_with(
            controller._run_drill_job,
            "drill-1",
            "A",
            True,
            3,
        )
        controller._background_executor.submit.assert_not_called()

    def test_drill_directory_prefers_signed_people_but_keeps_distinct_namesakes(self):
        service = object.__new__(MaintenancePortalService)
        staff = [
            {"record_id": "s1", "name": "张 三", "building": "E楼", "employee_no": "001", "has_signature": False, "raw_fields": {"secret": "private"}},
            {"record_id": "s2", "name": "李四", "building": "E楼", "has_signature": True},
            {"record_id": "s3", "name": "王五", "building": "B楼", "employee_no": "002", "has_signature": False},
            {"record_id": "s4", "name": "赵六", "building": "A楼", "has_signature": False},
            {"record_id": "s5", "name": "同名", "building": "E楼", "has_signature": False},
            {"record_id": "s6", "name": "同名", "building": "E楼", "has_signature": False},
            {"record_id": "same-id", "name": "正式独立人员", "has_signature": True},
        ]
        external = [
            {"record_id": "e1", "name": "张三", "building": "南通E楼", "employee_no": "001", "has_signature": True, "signature_file_token": "private-token", "origin_staff_record_id": "s1"},
            {"record_id": "e2", "name": "李四", "building": "E楼", "has_signature": True, "origin_staff_record_id": "s2"},
            {"record_id": "e3", "name": "王五", "building": "B楼", "employee_no": "999", "has_signature": True},
            {"record_id": "e4", "name": "赵六", "building": "C楼", "has_signature": True},
            {"record_id": "e5", "name": "同名", "building": "E楼", "has_signature": True},
            {"record_id": "same-id", "name": "临时独立人员", "has_signature": True},
            {"record_id": "unsigned", "name": "临时需补签", "has_signature": False},
        ]
        with patch.object(service, "_load_signature_people", return_value=staff) as load_staff, patch.object(service, "_load_external_signature_people", return_value=external) as load_external:
            people = service.drill_signature_people(refresh=True)
        load_staff.assert_called_once_with(force=True)
        load_external.assert_called_once_with(force=True)
        ids = {person["record_id"] for person in people}
        self.assertNotIn("s1", ids)
        self.assertIn("external:e1", ids)
        self.assertIn("s2", ids)
        self.assertNotIn("external:e2", ids)
        self.assertTrue({"s3", "external:e3", "s4", "external:e4", "s5", "s6", "external:e5", "same-id", "external:same-id"}.issubset(ids))
        self.assertIn("external:unsigned", ids)
        self.assertTrue(all("raw_fields" not in person and "signature_file_token" not in person for person in people))
        self.assertEqual(staff[0]["record_id"], "s1")
        self.assertIn("raw_fields", staff[0])

    def test_temporary_drill_signatures_validate_and_generate_from_correct_source(self):
        from PIL import Image
        service = object.__new__(MaintenancePortalService)
        controller = object.__new__(FastAPIPortalController)
        controller._drill_jobs_lock = threading.RLock()
        controller._drill_jobs = {("drill", "E")}
        controller._drills = Mock()
        controller._sync_drill_output = Mock()
        definition = {"configuration": {"steps": [{"row": 13, "location": "ECC", "signature_slots": 2}]}}
        execution = {"commander": {"record_id": "external:temp", "name": "不可采信的姓名"}, "participants": [{"record_id": "staff"}], "step_signers": {"13": ["external:temp", "staff"]}}
        controller._drills.get_definition.return_value = definition
        controller._drills.get_execution.return_value = execution
        png = io.BytesIO()
        Image.new("RGBA", (40, 20), (0, 0, 0, 255)).save(png, format="PNG")
        signature = (png.getvalue(), "image/png")
        staff = [{"record_id": "staff", "name": "正式参演人", "has_signature": True}]
        external = [{"record_id": "temp", "name": "临时指挥人", "has_signature": True}]
        with patch.object(PortalRuntime, "service", service), patch.object(service, "_load_signature_people", return_value=staff), patch.object(service, "_load_external_signature_people", return_value=external), patch.object(service, "signature_image_bytes", return_value=signature) as staff_image, patch.object(service, "external_signature_image_bytes", return_value=signature) as external_image:
            controller._validate_drill_people_payload("E", definition, execution, require_complete=True, require_signatures=True)
            self.assertEqual(execution["commander"]["name"], "临时指挥人")
            external_image.assert_not_called()
            staff_image.assert_not_called()
            def generate(_drill_id, _scope, *, signature_resolver, **kwargs):
                self.assertEqual(signature_resolver("external:temp"), signature[0])
                self.assertEqual(signature_resolver("staff"), signature[0])
            controller._drills.generate.side_effect = generate
            controller._run_drill_job("drill", "E", True, 1)
            controller._drills.generate.assert_called_once()
            controller._sync_drill_output.assert_called_once_with("drill", "E")
            self.assertEqual(external_image.call_count, 1)
            self.assertEqual(staff_image.call_count, 1)


if __name__ == "__main__":
    unittest.main()
