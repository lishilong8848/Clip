import os
import sys
import tempfile
import unittest
import datetime as dt
import json
import threading
import time
from itertools import groupby
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

BIN_DIR = Path(__file__).resolve().parent
if str(BIN_DIR) not in sys.path:
    sys.path.insert(0, str(BIN_DIR))

from lan_bitable_template_portal.portal_service import (  # noqa: E402
    DEFAULT_APP_TOKEN,
    DEFAULT_TABLE_ID,
    MOP_ENGINEER_CONFIRM_FIELD,
    MOP_SIGNED_ATTACHMENT_FIELD,
    MOP_SUPERVISOR_CONFIRM_FIELD,
    MaintenancePortalService,
    PortalError,
    WORK_TYPE_MAINTENANCE,
)
from lan_bitable_template_portal.state_store import LanPortalStateStore  # noqa: E402
from upload_event_module.config import config  # noqa: E402


def _opaque_column_gaps(image) -> list[int]:
    """Widths (px) of fully transparent columns between opaque signature blocks."""
    alpha = image.getchannel("A")
    width, height = image.size
    occupied = [
        any(alpha.getpixel((x, y)) > 0 for y in range(height))
        for x in range(width)
    ]
    blocks = []
    for present, cols in groupby(range(width), key=lambda x: occupied[x]):
        if present:
            cols = list(cols)
            blocks.append((cols[0], cols[-1]))
    if len(blocks) < 2:
        return []
    return [blocks[i + 1][0] - blocks[i][1] - 1 for i in range(len(blocks) - 1)]


class FakeMopUploadService(MaintenancePortalService):
    def __init__(self, tmpdir: str, *, missing_auditor_open_id: bool = False):
        super().__init__()
        self.tmpdir = Path(tmpdir)
        self.missing_auditor_open_id = missing_auditor_open_id
        self.upload_calls = []
        self.patch_calls = []
        self.external_image_calls = []
        self._state_store = LanPortalStateStore(self.tmpdir / "state.sqlite3")
        self._records = [{**self._find_record_by_id('src-1', WORK_TYPE_MAINTENANCE),
                          'work_type': WORK_TYPE_MAINTENANCE}]

    def ensure_snapshot_loaded(self, *, refresh_if_expired: bool = False) -> None:
        return None

    def _find_record_by_id(self, record_id: str, work_type: str) -> dict:
        assert record_id == "src-1"
        assert work_type == WORK_TYPE_MAINTENANCE
        return {
            "record_id": "src-1",
            "display_fields": {
                "楼栋": "A楼",
                "维护周期": "每月",
                "维护总项": "测试维保",
            },
        }

    def _load_signature_people(self, *, force: bool = False) -> list[dict]:
        return [
            {
                "record_id": "person-1",
                "name": "实施人",
                "open_id": "ou_impl",
                "can_receive_message": True,
                "has_signature": True,
            },
            {
                "record_id": "person-2",
                "name": "审核人",
                "open_id": "" if self.missing_auditor_open_id else "ou_audit",
                "can_receive_message": not self.missing_auditor_open_id,
                "has_signature": True,
            },
        ]

    def _load_external_signature_people(self, *, force: bool = False) -> list[dict]:
        return [
            {
                "source": "external",
                "record_id": "external-rec-1",
                "name": "外部人员",
                "building": "A楼",
                "has_signature": True,
            }
        ]

    def _load_engineer_mop_candidates(self, *, force: bool = False):
        return [], [], {
            "app_token": "mop-app",
            "table_id": "mop-table",
            "view_id": "",
            "title_field": "文件名",
            "attachment_field": "文件",
        }

    def external_signature_image_bytes(self, *, record_id: str):
        self.external_image_calls.append(record_id)
        if record_id != "external-rec-1":
            raise PortalError("其他人员签名不存在")
        return b"fake png", "image/png"

    def fill_engineer_mop_file(self, **kwargs) -> dict:
        output = self.tmpdir / "测试_已签名.xlsx"
        output.write_bytes(b"fake signed mop")
        return {
            "path": str(output),
            "file_name": output.name,
            "relative_path": output.name,
        }

    def _upload_bitable_file(self, **kwargs) -> str:
        self.upload_calls.append(dict(kwargs))
        return "file-token-1"

    def _patch_record_fields(self, **kwargs) -> dict:
        self.patch_calls.append(dict(kwargs))
        return {"ok": True}


class EngineerMopUploadTests(unittest.TestCase):
    def setUp(self):
        self._old_mock = os.environ.get("CLIPFLOW_BACKEND_MOCK_EXTERNAL")
        os.environ["CLIPFLOW_BACKEND_MOCK_EXTERNAL"] = "1"

    def test_filled_records_find_older_files_and_recheck_scope_and_attachment_on_download(self):
        signed = {"file_token":"fixtureOldMop", "name":"既有维保单.xlsx"}
        rows = {
            "recAHistory":{"楼栋":"A楼","维护总项":"历史巡视","专业":"电气","计划开始维护时间":"2025-04-01",
                           MOP_SIGNED_ATTACHMENT_FIELD:[signed]},
            "recOther":{"楼栋":"B楼","维护总项":"别楼","专业":"暖通",MOP_SIGNED_ATTACHMENT_FIELD:[signed]},
            "recUnscoped":{"维护总项":"未选楼栋",MOP_SIGNED_ATTACHMENT_FIELD:[signed]},
            "recPhotoOnly":{"楼栋":"A楼","照片":[{"file_token":"fixturePhoto","name":"照片.png"}]},
        }

        def read(path, *, app_token, table_id, params=None):
            self.assertEqual((app_token, table_id),(DEFAULT_APP_TOKEN, DEFAULT_TABLE_ID))
            if path.startswith("records/"):
                return {"data":{"record":{"fields":rows[path.split("/")[-1]]}}}
            self.assertIn(MOP_SIGNED_ATTACHMENT_FIELD, json.loads(params['field_names']))
            self.assertNotIn('照片', json.loads(params['field_names']))
            if not params.get("page_token"):
                return {"data":{"items":[{"record_id":"recPhotoOnly","fields":rows["recPhotoOnly"]}],
                                "has_more":True,"page_token":"second"}}
            return {"data":{"items":[{"record_id":key,"fields":rows[key]} for key in ("recAHistory","recOther","recUnscoped")],"has_more":False}}

        with tempfile.TemporaryDirectory() as tmp:
            service=FakeMopUploadService(tmp)
            field_catalog = dict.fromkeys(['楼栋', '维护总项', '专业', '计划开始维护时间', MOP_SIGNED_ATTACHMENT_FIELD])
            with patch.object(service,"_request_json",side_effect=read), \
                 patch.object(service,"_load_table_fields",return_value=([],field_catalog)), \
                 patch.object(service,"_download_mop_attachment",return_value=(b"file","application/octet-stream")) as download:
                records=service.engineer_mop_history(scope="A")["records"]
                self.assertEqual([(row["record_id"],row["specialty"],row["planned"]) for row in records],
                                 [("recAHistory","电气","2025-04-01")])
                attachment_id=records[0]["attachments"][0]["id"]
                with self.assertRaises(PortalError):
                    service.download_engineer_mop_history(scope="A",record_id="recOther",attachment_id=attachment_id)
                with self.assertRaises(PortalError):
                    service.download_engineer_mop_history(scope="A",record_id="recUnscoped",attachment_id=attachment_id)
                download.assert_not_called()
                self.assertEqual(service.download_engineer_mop_history(scope="A",record_id="recAHistory",attachment_id=attachment_id),
                                 (b"file","application/octet-stream","既有维保单.xlsx"))
                rows["recAHistory"][MOP_SIGNED_ATTACHMENT_FIELD]=[]
                with self.assertRaises(PortalError):
                    service.download_engineer_mop_history(scope="A",record_id="recAHistory",attachment_id=attachment_id)

    def test_filled_records_explicit_refresh_replaces_the_cached_list(self):
        from clipflow_backend.main import FastAPIPortalController
        from lan_bitable_template_portal.server import PortalRuntime

        key = ('mop_history', 'isolated-refresh', 'A')
        with patch.object(PortalRuntime, 'payload_cache', {}):
            cache = FastAPIPortalController._cached_service_payload
            self.assertEqual(cache(key, lambda: {'records': ['old']}), {'records': ['old']})
            self.assertEqual(cache(key, lambda: {'records': ['new']}), {'records': ['old']})
            self.assertEqual(cache(key, lambda: {'records': ['new']}, fresh=True), {'records': ['new']})
            self.assertEqual(cache(key, lambda: {'records': []}), {'records': ['new']})

    def tearDown(self):
        if self._old_mock is None:
            os.environ.pop("CLIPFLOW_BACKEND_MOCK_EXTERNAL", None)
        else:
            os.environ["CLIPFLOW_BACKEND_MOCK_EXTERNAL"] = self._old_mock

    def _signatures(self) -> list[dict]:
        return [
            {"role": "implementer", "record_id": "person-1"},
            {"role": "auditor", "record_id": "person-2"},
        ]

    def test_attachment_cache_retries_source_scan_failure_after_delay(self):
        class ImmediateThread:
            def __init__(self, *, target, args=(), **_kwargs):
                self.target = target
                self.args = args

            def start(self):
                self.target(*self.args)

        with tempfile.TemporaryDirectory() as tmpdir:
            marker_path = Path(tmpdir) / "attachment_cache_daily_scan.json"
            marker_path.write_text(
                json.dumps(
                    {
                        "date": dt.date.today().isoformat(),
                        "status": "partial",
                        "failed_items": [],
                        "next_retry_at": time.time() - 1,
                    }
                ),
                encoding="utf-8",
            )
            service = object.__new__(MaintenancePortalService)
            service._attachment_cache_refresh_lock = threading.Lock()
            service._attachment_cache_refresh_running = False
            service._attachment_cache_daily_marker_path = lambda: marker_path
            calls = []
            service._refresh_attachment_cache_daily = (
                lambda today, retry_items: calls.append((today, retry_items))
            )

            with patch(
                "lan_bitable_template_portal.portal_service.threading.Thread",
                ImmediateThread,
            ):
                service._maybe_start_daily_attachment_cache_refresh()

            self.assertEqual(
                calls,
                [(dt.date.today().isoformat(), [])],
            )

    def _confirm_staff_usage(
        self,
        service: FakeMopUploadService,
        *,
        requested_by: str = "ou_operator",
        notice_key: str = "",
        records: list[tuple[str, str]] | None = None,
    ) -> None:
        people = {
            str(item.get("record_id") or ""): item
            for item in service._load_signature_people(force=False)
        }
        for role, record_id in records or [
            ("implementer", "person-1"),
            ("auditor", "person-2"),
        ]:
            person = people[record_id]
            confirmation = service._state_store.create_mop_signature_usage_confirmation(
                scope="A",
                notice_key=notice_key,
                role=role,
                signer_record_id=record_id,
                signer_open_id=str(person.get("open_id") or ""),
                signer_name=str(person.get("name") or ""),
                requested_by_openid=requested_by,
                requested_by_name="操作人",
            )
            service._state_store.decide_mop_signature_usage(
                token=confirmation["token"],
                decision="confirmed",
            )

    def test_upload_signed_mop_overwrites_attachment_and_confirms(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            self._confirm_staff_usage(service)
            service._records = [
                {
                    "record_id": "src-1",
                    "work_type": WORK_TYPE_MAINTENANCE,
                    "display_fields": {
                        "楼栋": "A楼",
                        "维护总项": "A楼测试维保",
                    },
                }
            ]
            result = service.upload_signed_engineer_mop_file(
                scope="A",
                source_record_id="src-1",
                notice_title="A楼测试维保",
                operator_open_id="ou_operator",
                operator_name="操作人",
                local_file_path=str(Path(tmpdir) / "source.xlsx"),
                mop_record_id="mop-1",
                mop_title="MOP",
                sheet_name="Sheet1",
                signatures=self._signatures(),
            )

            self.assertEqual(result["file_token"], "file-token-1")
            self.assertEqual(result["notification_warning"], "")
            self.assertEqual(len(service.upload_calls), 1)
            self.assertEqual(len(service.patch_calls), 1)
            patch = service.patch_calls[0]
            self.assertEqual(patch["app_token"], DEFAULT_APP_TOKEN)
            self.assertEqual(patch["table_id"], DEFAULT_TABLE_ID)
            self.assertEqual(patch["record_id"], "src-1")
            self.assertEqual(
                patch["fields"][MOP_SIGNED_ATTACHMENT_FIELD],
                [{"file_token": "file-token-1"}],
            )
            self.assertIs(patch["fields"][MOP_ENGINEER_CONFIRM_FIELD], True)
            self.assertIs(patch["fields"][MOP_SUPERVISOR_CONFIRM_FIELD], True)
            local_fields = service._records[0]["display_fields"]
            self.assertEqual(
                local_fields[MOP_SIGNED_ATTACHMENT_FIELD],
                [{"file_token": "file-token-1"}],
            )
            self.assertIs(local_fields[MOP_ENGINEER_CONFIRM_FIELD], True)
            self.assertIs(local_fields[MOP_SUPERVISOR_CONFIRM_FIELD], True)

    def test_missing_required_signature_blocks_upload(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            with self.assertRaises(PortalError):
                service.upload_signed_engineer_mop_file(
                    scope="A",
                    source_record_id="src-1",
                    local_file_path=str(Path(tmpdir) / "source.xlsx"),
                    signatures=[{"role": "implementer", "record_id": "person-1"}],
                )
            self.assertEqual(service.upload_calls, [])
            self.assertEqual(service.patch_calls, [])

    def test_notification_failure_does_not_block_upload(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            self._confirm_staff_usage(service)

            def fake_notifications(**kwargs):
                return [
                    {
                        "open_id": "ou_impl",
                        "name": "实施人",
                        "roles": "维护实施人",
                        "ok": False,
                        "message": "模拟通知失败",
                    }
                ], "签名人员通知失败：实施人(维护实施人)：模拟通知失败"

            service._send_mop_signature_upload_notifications = fake_notifications
            result = service.upload_signed_engineer_mop_file(
                scope="A",
                source_record_id="src-1",
                notice_title="A楼测试维保",
                operator_open_id="ou_operator",
                local_file_path=str(Path(tmpdir) / "source.xlsx"),
                signatures=self._signatures(),
            )

            self.assertEqual(result["file_token"], "file-token-1")
            self.assertIn("签名人员通知失败", result["notification_warning"])
            self.assertEqual(len(service.patch_calls), 1)

    def test_temporary_signature_counts_for_required_roles_without_notification(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            context_key = "notice-1|mop:mop-1|attachment:file-1"
            session = service._state_store.create_mop_temporary_signature_session(
                scope="A",
                notice_key=context_key,
                role="implementer",
                display_name="临时人员1",
                recipient_open_ids=["ou_impl"],
                created_by="ou_audit",
                payload={"notice_title": "A楼测试维保", "specialty": "电气"},
            )
            service._state_store.update_mop_temporary_signature_session(
                temp_id=session["temp_id"],
                status="signed",
                temporary_record_id="temp-rec-1",
                signature_file_token="temp-file-token",
            )

            result = service.upload_signed_engineer_mop_file(
                scope="A",
                source_record_id="src-1",
                notice_title="A楼测试维保",
                notice_key="notice-1",
                signature_context_key=context_key,
                operator_open_id="ou_audit",
                local_file_path=str(Path(tmpdir) / "source.xlsx"),
                signatures=[
                    {
                        "source": "temporary",
                        "role": "implementer",
                        "temp_id": session["temp_id"],
                        "record_id": "temp-rec-1",
                    },
                    {"source": "staff", "role": "auditor", "record_id": "person-2"},
                ],
            )

            self.assertEqual(result["file_token"], "file-token-1")
            self.assertEqual(result["notification_warning"], "")
            self.assertEqual(len(result["notification_results"]), 1)
            self.assertEqual(result["notification_results"][0]["open_id"], "ou_audit")

    def test_external_signature_counts_for_required_roles_without_notification(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            result = service.upload_signed_engineer_mop_file(
                scope="A",
                source_record_id="src-1",
                notice_title="A楼测试维保",
                notice_key="notice-1",
                signature_context_key="notice-1|mop:mop-1|attachment:file-1",
                operator_open_id="ou_audit",
                local_file_path=str(Path(tmpdir) / "source.xlsx"),
                signatures=[
                    {
                        "source": "external",
                        "role": "implementer",
                        "record_id": "external-rec-1",
                    },
                    {"source": "staff", "role": "auditor", "record_id": "person-2"},
                ],
            )

            self.assertEqual(result["file_token"], "file-token-1")
            self.assertEqual(result["notification_warning"], "")
            self.assertEqual(service.external_image_calls, ["external-rec-1"])
            self.assertEqual(len(result["notification_results"]), 1)
            self.assertEqual(result["notification_results"][0]["open_id"], "ou_audit")

    def test_temporary_signature_cannot_cross_mop_context(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            session = service._state_store.create_mop_temporary_signature_session(
                scope="A",
                notice_key="notice-1|mop:mop-1|attachment:file-1",
                role="implementer",
                display_name="临时人员1",
                recipient_open_ids=[],
                created_by="ou_audit",
            )
            service._state_store.update_mop_temporary_signature_session(
                temp_id=session["temp_id"],
                status="signed",
                temporary_record_id="temp-rec-1",
                signature_file_token="temp-file-token",
            )

            with self.assertRaisesRegex(PortalError, "不属于当前通告和 MOP 附件"):
                service.upload_signed_engineer_mop_file(
                    scope="A",
                    source_record_id="src-1",
                    notice_key="notice-1",
                    signature_context_key="notice-1|mop:mop-2|attachment:file-2",
                    operator_open_id="ou_audit",
                    local_file_path=str(Path(tmpdir) / "source.xlsx"),
                    signatures=[
                        {
                            "source": "temporary",
                            "role": "implementer",
                            "temp_id": session["temp_id"],
                        },
                        {"source": "staff", "role": "auditor", "record_id": "person-2"},
                    ],
                )
            self.assertEqual(service.upload_calls, [])
            self.assertEqual(service.patch_calls, [])

    def test_staff_confirmation_uses_signature_context_not_base_notice_key(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            context_key = "notice-1|mop:mop-1|attachment:file-1"
            self._confirm_staff_usage(service, notice_key=context_key)

            result = service.upload_signed_engineer_mop_file(
                scope="A",
                source_record_id="src-1",
                notice_key="notice-1",
                signature_context_key=context_key,
                operator_open_id="ou_operator",
                local_file_path=str(Path(tmpdir) / "source.xlsx"),
                signatures=self._signatures(),
            )

            self.assertEqual(result["file_token"], "file-token-1")

    def test_external_signature_overwrite_requires_task_context_and_matching_scope(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            service._decode_signature_png = lambda _value: b"raw-png"
            service._transparent_signature_png = lambda value: value

            with self.assertRaisesRegex(PortalError, "缺少签名上下文"):
                service.save_external_signature_for_person(
                    record_id="external-rec-1",
                    signature_png="ignored",
                    scope="A",
                    operator_open_id="ou_operator",
                )
            with self.assertRaisesRegex(PortalError, "不属于当前楼栋"):
                service.save_external_signature_for_person(
                    record_id="external-rec-1",
                    signature_png="ignored",
                    scope="B",
                    notice_key="notice-1|mop:mop-1|attachment:file-1",
                    role="implementer",
                    operator_open_id="ou_operator",
                )

    def test_temporary_and_external_signatures_do_not_require_operator_openid(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            service._ensure_mop_staff_signature_usage_confirmed(
                signatures=[
                    {"source": "temporary", "role": "implementer", "record_id": "temp-rec-1"},
                    {"source": "external", "role": "auditor", "record_id": "external-rec-1"},
                ],
                scope="A",
                notice_key="notice-1",
                operator_open_id="",
            )

    def test_temporary_signature_link_uses_custom_display_name(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            data = service.build_temporary_signature_link_message(
                scope="A",
                notice_key="notice-1",
                role="implementer",
                recipient_open_ids=["ou_impl"],
                notice_title="A楼测试维保",
                display_name="张三",
                request_base_url="http://192.168.224.130:18766",
            )

            self.assertEqual(data["signature"]["display_name"], "张三")
            self.assertIn("临时人员：张三", data["text"])

    def test_temporary_signature_rolls_back_new_record_when_encrypted_save_fails(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            session = service._state_store.create_mop_temporary_signature_session(
                scope="A",
                notice_key="notice-rollback",
                role="implementer",
                display_name="临时人员1",
                recipient_open_ids=[],
                payload={"notice_title": "A楼测试维保", "specialty": "电气"},
            )
            deleted: list[dict] = []
            service._decode_signature_png = lambda _value: b"raw-png"
            service._transparent_signature_png = lambda value: value
            service._load_table_fields = lambda **_kwargs: (
                [],
                {
                    "手写签名": SimpleNamespace(
                        field_type=17,
                        has_formula=False,
                        option_names=[],
                    ),
                    "密钥": SimpleNamespace(
                        field_type=1,
                        has_formula=False,
                        option_names=[],
                    ),
                },
            )
            service._create_record_fields = lambda **_kwargs: {
                "data": {"record": {"record_id": "temporary-record-1"}}
            }
            service._delete_record_fields = lambda **kwargs: deleted.append(dict(kwargs)) or {}

            def fail_encrypted_save(**_kwargs):
                raise PortalError("模拟加密附件保存失败")

            service._save_encrypted_signature_record = fail_encrypted_save

            with self.assertRaisesRegex(PortalError, "模拟加密附件保存失败"):
                service.save_temporary_signature(
                    temp_id=session["temp_id"],
                    token="",
                    signature_png="data:image/png;base64,ignored",
                )

            self.assertEqual(
                [item["record_id"] for item in deleted],
                ["temporary-record-1"],
            )
            persisted = service._state_store.get_mop_temporary_signature_session(
                temp_id=session["temp_id"],
            )
            self.assertNotEqual(persisted.get("status"), "signed")
            self.assertFalse(persisted.get("temporary_record_id"))

    def test_temporary_signature_rejects_missing_key_field_before_record_creation(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            session = service._state_store.create_mop_temporary_signature_session(
                scope="A",
                notice_key="notice-missing-key",
                role="implementer",
                display_name="临时人员1",
                recipient_open_ids=[],
                payload={"notice_title": "A楼测试维保", "specialty": "电气"},
            )
            created: list[dict] = []
            service._decode_signature_png = lambda _value: b"raw-png"
            service._transparent_signature_png = lambda value: value
            service._load_table_fields = lambda **_kwargs: (
                [],
                {
                    "手写签名": SimpleNamespace(
                        field_type=17,
                        has_formula=False,
                        option_names=[],
                    ),
                },
            )
            service._create_record_fields = lambda **kwargs: created.append(dict(kwargs)) or {}

            with self.assertRaisesRegex(PortalError, "字段【密钥】必须是可写文本字段"):
                service.save_temporary_signature(
                    temp_id=session["temp_id"],
                    token="",
                    signature_png="data:image/png;base64,ignored",
                )

            self.assertEqual(created, [])

    def test_signature_link_prefers_configured_handover_origin(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            service.get_handover_links = lambda: {"links": {"A": "http://10.0.0.8:18766/audit"}}
            old_public_host = getattr(config, "lan_template_public_host", "")
            config.lan_template_public_host = ""
            try:
                base_url = service._signature_public_base_url(
                    scope="A",
                    request_base_url="http://192.168.224.130:18766",
                )
            finally:
                config.lan_template_public_host = old_public_host

            self.assertEqual(base_url, "http://10.0.0.8:18766")

    def test_signature_link_prefers_qt_public_lan_host(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            service.get_handover_links = lambda: {"links": {"A": "http://10.0.0.8:18766/audit"}}
            old_public_host = getattr(config, "lan_template_public_host", "")
            old_bind_host = getattr(config, "lan_template_portal_host", "")
            config.lan_template_public_host = "192.168.224.130"
            config.lan_template_portal_host = "0.0.0.0"
            try:
                base_url = service._signature_public_base_url(
                    scope="A",
                    request_base_url="http://127.0.0.1:18766",
                )
            finally:
                config.lan_template_public_host = old_public_host
                config.lan_template_portal_host = old_bind_host

            self.assertEqual(base_url, "http://192.168.224.130:18766")

    def test_signature_open_id_detection_accepts_nested_and_text_values(self):
        self.assertEqual(
            MaintenancePortalService._signature_open_id_from_any(
                {"user_id": "ou_nested_user_id"}
            ),
            "ou_nested_user_id",
        )
        self.assertEqual(
            MaintenancePortalService._signature_open_id_from_any(
                "人员 openid: ou_text_field"
            ),
            "ou_text_field",
        )

    def test_mop_signature_fields_use_cell_right_of_merged_label(self):
        targets = MaintenancePortalService._extract_mop_sheet_targets(
            sheet_name="Sheet1",
            rows=[["维护实施人：", "", "", "维护审核人：", "", ""]],
            merges=[
                {"row": 0, "col": 0, "rowspan": 1, "colspan": 2},
                {"row": 0, "col": 3, "rowspan": 1, "colspan": 2},
            ],
        )
        fields = {
            item["label"]: item
            for item in targets["maintenance_fields"]
            if item["label"] in {"维护实施人", "维护审核人"}
        }

        self.assertEqual(fields["维护实施人"]["value_col"], 2)
        self.assertEqual(fields["维护实施人"]["value_cell_ref"], "C1")
        self.assertEqual(fields["维护审核人"]["value_col"], 5)
        self.assertEqual(fields["维护审核人"]["value_cell_ref"], "F1")

    def test_mop_preview_column_count_includes_empty_signature_target(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            try:
                from openpyxl import Workbook
            except Exception as exc:
                self.skipTest(f"openpyxl unavailable: {exc}")

            workbook = Workbook()
            sheet = workbook.active
            sheet.title = "MOP"
            sheet.merge_cells("A1:B1")
            sheet.merge_cells("D1:E1")
            sheet["A1"] = "维护实施人："
            sheet["D1"] = "维护审核人："
            path = Path(tmpdir) / "mop.xlsx"
            workbook.save(path)

            parsed = service._parse_xlsx_preview(path.read_bytes())
            sheet_data = parsed["sheets"][0]
            self.assertGreaterEqual(sheet_data["column_count"], 6)
            fields = {
                item["label"]: item
                for item in sheet_data["maintenance_fields"]
                if item["label"] in {"维护实施人", "维护审核人"}
            }
            self.assertEqual(fields["维护实施人"]["value_cell_ref"], "C1")
            self.assertEqual(fields["维护审核人"]["value_cell_ref"], "F1")

    def test_mop_signature_height_uses_row_height_limit(self):
        try:
            from openpyxl import Workbook
        except Exception as exc:
            self.skipTest(f"openpyxl unavailable: {exc}")

        workbook = Workbook()
        sheet = workbook.active
        sheet.row_dimensions[1].height = 15
        sheet.row_dimensions[2].height = 24

        self.assertEqual(MaintenancePortalService._mop_signature_max_height_px(sheet, row=1), 16)
        self.assertEqual(MaintenancePortalService._mop_signature_max_height_px(sheet, row=2), 28)

    def test_generated_mop_signatures_fit_single_and_merged_cells(self):
        import io
        from openpyxl import Workbook, load_workbook
        from openpyxl.styles import PatternFill
        from PIL import Image, ImageDraw

        signature = Image.new("RGBA", (320, 150), "white")
        ImageDraw.Draw(signature).line((5, 140, 150, 5, 310, 125), fill="black", width=9)
        buffer = io.BytesIO()
        signature.save(buffer, format="PNG")

        for merged, count, roomy, role in (
            (False, 1, False, "implementer"), (False, 8, False, "implementer"),
            (True, 1, False, "implementer"), (True, 8, False, "implementer"),
            (False, 2, True, "implementer"), (True, 3, True, "implementer"),
            (True, 2, True, "auditor"),
        ):
            with self.subTest(merged=merged, count=count, roomy=roomy, role=role), tempfile.TemporaryDirectory() as tmpdir:
                service = FakeMopUploadService(tmpdir)
                service._signature_management = SimpleNamespace(references=lambda items: items)
                service._ensure_mop_staff_signature_usage_confirmed = lambda **kwargs: None
                service._ensure_mop_non_staff_signature_context = lambda **kwargs: None
                service.signature_image_bytes = lambda **kwargs: (buffer.getvalue(), "image/png")
                workbook = Workbook()
                sheet = workbook.active
                sheet.title = "MOP"
                sheet.merge_cells("A2:B2")
                label = "维护审核人" if role == "auditor" else "维护实施人"
                sheet["A2"] = label + "："
                sheet["C2"].fill = PatternFill("solid", fgColor="CCE8F0")
                sheet.column_dimensions["C"].width = 40 if roomy else 3
                sheet.column_dimensions["D"].width = 40 if roomy else 5
                sheet.row_dimensions[2].height = 12
                sheet.row_dimensions[3].height = 9
                if merged:
                    sheet.merge_cells("C2:D3")
                source = Path(tmpdir) / "mop.xlsx"
                workbook.save(source)
                fields = [{"label": label, "row": 1, "label_col": 0, "value_col": 2}]
                with patch("lan_bitable_template_portal.portal_service.get_data_file_path", side_effect=lambda name: str(Path(tmpdir) / name)):
                    result = MaintenancePortalService.fill_engineer_mop_file(
                        service, scope="A", local_file_path=str(source), sheet_name="MOP", fields=fields,
                        signatures=[{"role": role, "record_id": f"person-{i}"} for i in range(count)],
                    )
                output = load_workbook(result["path"])
                signed = output["MOP"]
                self.assertEqual(result["inserted"], count)
                self.assertEqual(signed["A2"].value, label + "：")
                self.assertEqual(signed["C2"].fill.fgColor.rgb[-6:], "CCE8F0")
                self.assertEqual(signed.row_dimensions[2].height, 12)
                self.assertEqual(len(signed._images), 1)
                anchor = signed._images[0].anchor
                row, col, width, height = service._mop_signature_cell_bounds(signed, row=2, col=3)
                self.assertEqual((anchor._from.row, anchor._from.col), (row-1, col-1))
                self.assertGreater(anchor.ext.cx, 0)
                self.assertGreater(anchor.ext.cy, 0)
                self.assertLessEqual(anchor._from.colOff + anchor.ext.cx, width * 9525)
                self.assertLessEqual(anchor._from.rowOff + anchor.ext.cy, height * 9525)
                self.assertGreaterEqual(anchor._from.colOff, 0)
                self.assertGreaterEqual(anchor._from.rowOff, 0)
                with Image.open(io.BytesIO(signed._images[0]._data())) as printed:
                    self.assertEqual(printed.mode, "RGBA")
                    self.assertEqual(set(printed.getchannel("A").getdata()), {0, 255})
                    if roomy:
                        gaps = _opaque_column_gaps(printed)
                        self.assertEqual(len(gaps), count - 1)
                        for gap in gaps:
                            self.assertGreaterEqual(gap, 8)
                output.close()

    def test_mop_preview_includes_row_heights_for_signature_preview(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            try:
                from openpyxl import Workbook
            except Exception as exc:
                self.skipTest(f"openpyxl unavailable: {exc}")

            workbook = Workbook()
            sheet = workbook.active
            sheet.title = "MOP"
            sheet.row_dimensions[1].height = 15
            sheet["A1"] = "维护实施人："
            path = Path(tmpdir) / "mop.xlsx"
            workbook.save(path)

            parsed = service._parse_xlsx_preview(path.read_bytes())
            sheet_data = parsed["sheets"][0]
            self.assertEqual(sheet_data["default_row_height_px"], 20)
            self.assertEqual(sheet_data["row_heights"]["0"], 20)

    def test_engineer_mop_bootstrap_includes_current_month_source_records_first(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            service = FakeMopUploadService(tmpdir)
            previous_month = dt.datetime.now().replace(day=1) - dt.timedelta(days=1)
            previous_month_label = f"{previous_month.month}月"
            service._records = [
                {
                    "record_id": "src-bound",
                    "work_type": WORK_TYPE_MAINTENANCE,
                    "notice_type": "维保通告",
                    "display_fields": {
                        "楼栋": "A楼",
                        "计划维护月份": service._current_month_label(),
                        "维护周期": "每月",
                        "维护总项": "已绑定已上传",
                        MOP_SIGNED_ATTACHMENT_FIELD: [{"file_token": "file-1", "name": "mop.xlsx"}],
                        MOP_ENGINEER_CONFIRM_FIELD: True,
                        MOP_SUPERVISOR_CONFIRM_FIELD: True,
                    },
                },
                {
                    "record_id": "src-ended",
                    "work_type": WORK_TYPE_MAINTENANCE,
                    "notice_type": "维保通告",
                    "display_fields": {
                        "楼栋": "A楼",
                        "计划维护月份": service._current_month_label(),
                        "维护周期": "每月",
                        "维护总项": "正常结束未绑定未上传",
                        "维护实施状态": "正常结束",
                    },
                },
                {
                    "record_id": "src-pending",
                    "work_type": WORK_TYPE_MAINTENANCE,
                    "notice_type": "维保通告",
                    "display_fields": {
                        "楼栋": "A楼",
                        "计划维护月份": service._current_month_label(),
                        "维护周期": "每月",
                        "维护总项": "未绑定未上传",
                        "计划开始维护时间": dt.datetime.now().strftime("%Y-%m-%d 08:00"),
                        "计划结束维护时间": dt.datetime.now().strftime("%Y-%m-%d 18:00"),
                    },
                },
                {
                    "record_id": "src-delayed-ended",
                    "work_type": WORK_TYPE_MAINTENANCE,
                    "notice_type": "维保通告",
                    "display_fields": {
                        "楼栋": "A楼",
                        "计划维护月份": previous_month_label,
                        "计划延迟结束日期": dt.datetime.now().strftime("%Y-%m-%d 18:00"),
                        "维护周期": "每月",
                        "维护总项": "延迟结束本月完成",
                        "维护实施状态": "延迟结束",
                    },
                },
                {
                    "record_id": "src-old-month-touched",
                    "work_type": WORK_TYPE_MAINTENANCE,
                    "notice_type": "维保通告",
                    "last_modified_time": int(dt.datetime.now().timestamp() * 1000),
                    "display_fields": {
                        "楼栋": "A楼",
                        "计划维护月份": previous_month_label,
                        "维护周期": "每月",
                        "维护总项": "上月计划但本月同步",
                        "维护实施状态": "正常结束",
                    },
                },
            ]
            pending_notice = service._serialize_engineer_source_maintenance_notice(service._records[2])
            assert pending_notice is not None
            service._state_store.upsert_mop_notice_binding(
                {
                    "scope": "A",
                    "notice_key": service._serialize_engineer_source_maintenance_notice(service._records[0])["notice_key"],
                    "template_key": service._serialize_engineer_source_maintenance_notice(service._records[0])["mop_template_key"],
                    "notice_title": "已绑定已上传",
                    "mop_record_id": "mop-1",
                    "mop_title": "MOP",
                }
            )

            data = service.engineer_mop_bootstrap(scope="A", ongoing_items=[])
            notices = data["notices"]

            self.assertGreaterEqual(len(notices), 2)
            ended = next(item for item in notices if item["source_record_id"] == "src-ended")
            self.assertEqual(ended["status"], "正常结束")
            self.assertFalse(ended["mop_uploaded"])
            delayed = next(item for item in notices if item["source_record_id"] == "src-delayed-ended")
            self.assertEqual(delayed["status"], "延迟结束")
            self.assertFalse(delayed["mop_uploaded"])
            pending = next(item for item in notices if item["source_record_id"] == "src-pending")
            self.assertFalse(pending["mop_uploaded"])
            self.assertFalse(
                any(
                    item["source_record_id"] == "src-old-month-touched"
                    for item in notices
                )
            )
            uploaded = next(item for item in notices if item["source_record_id"] == "src-bound")
            self.assertTrue(uploaded["mop_uploaded"])
            self.assertEqual(uploaded["mop_attachment_count"], 1)
            self.assertTrue(uploaded["mop_binding"])
            uploaded_index = notices.index(uploaded)
            self.assertLess(notices.index(ended), uploaded_index)
            self.assertLess(notices.index(delayed), uploaded_index)
            with patch.object(service, '_load_engineer_mop_candidates') as load_candidates, \
                 patch.object(service, '_maybe_start_daily_attachment_cache_refresh') as refresh_attachments:
                summary = service.engineer_mop_bootstrap(scope='A', ongoing_items=[], todo_only=True)
            self.assertEqual([row['notice_key'] for row in summary['notices']], [pending['notice_key']])
            self.assertFalse(summary['notices'][0]['mop_binding'])
            self.assertEqual(summary['notices'][0]['plan_start_time'], service._records[2]['display_fields']['计划开始维护时间'])
            self.assertEqual(summary['notices'][0]['plan_end_time'], service._records[2]['display_fields']['计划结束维护时间'])
            load_candidates.assert_not_called()
            refresh_attachments.assert_not_called()


if __name__ == "__main__":
    unittest.main()
