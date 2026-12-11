"""Offline contracts for the drill target, grants, typed fills, and ambiguous receipts."""
import copy
from contextlib import ExitStack
from datetime import datetime, timedelta
from io import BytesIO
import json
from pathlib import Path
import re
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).parent))
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from openpyxl import Workbook

from lan_bitable_template_portal import dingtalk_drill as drill
from lan_bitable_template_portal.account_policy import default_modules
from lan_bitable_template_portal.dingtalk_sync import Conflict, DrillSync, DrillTarget, Refused
from lan_bitable_template_portal.dingtalk_sync_routes import API, MODULE, XLSX, install_dingtalk_sync
from lan_bitable_template_portal.module_access import expand_legacy_modules, required_modules
from lan_bitable_template_portal.state_store import LanPortalStateStore

DATE = datetime(2026, 11, 10)
KEY = "WT-D楼-暖通专业-2026/11/10"
DESC = drill.MAPPING["演练&问题内容描述"]
ROW = ["D", "暖通专业", DATE, "演练描述", 0]


def workbook(rows=None, headers=None):
    book = Workbook()
    sheet = book.active
    sheet.title = drill.SHEET
    sheet.append(headers or list(drill.MAPPING))
    for row in rows if rows is not None else [ROW]:
        sheet.append(row)
    data = BytesIO()
    book.save(data)
    return data.getvalue()


class Target:
    base = "testBase"

    def __init__(self):
        self.fields = [{"field_name": k, "type": t} for k, t in [
            (drill.KEY, 20), (DESC, 1), ("演练机楼", 3), ("专业", 3), ("风险等级", 3), ("演练日期", 5), ("阿里打分", 2)]]
        for field, choices in zip(self.fields[2:5], [["D楼", "E楼", "园区", "110站"], ["暖通专业"], ["低"]]):
            field["property"] = {"options": [{"name": n} for n in choices]}
        self.records, self.writes = {}, []
        self.lose_response = False

    def all(self, resource, *, key=None):
        return copy.deepcopy(self.fields if resource == "fields" else list(self.records.values()))

    def get(self, record_id):
        return copy.deepcopy(self.records[record_id])

    def write(self, key, fields, record_id):
        assert drill.KEY not in fields
        self.writes.append((record_id, copy.deepcopy(fields)))
        record_id = record_id or f"rec{len(self.records) + 1}"
        record = self.records.setdefault(record_id, {"record_id": record_id, "fields": {
            drill.KEY: {"type": 1, "value": [{"text": key}]}}})
        record["fields"].update(fields)
        if self.lose_response:
            raise TimeoutError
        return record_id


class DrillTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.store = LanPortalStateStore(Path(folder.name) / "fixture.db")
        self.target = Target()
        self.sync = DrillSync(self.store, lambda: self.target)

    def preview(self, rows=None, scopes=("D",), headers=None):
        return self.sync.preview("actor", scopes, workbook(rows, headers))

    def confirm(self, preview):
        return self.sync.confirm("actor", ["D"], preview["id"])

    def seed(self, rid="recD", **values):
        self.target.records[rid] = {"record_id": rid, "fields": {drill.KEY: [{"text": KEY}], **values}}

    def test_typed_create_formula_readback_and_replay(self):
        p = self.preview()
        row = p["rows"][0]
        self.assertEqual((p["remaining"], row["key"], self.target.writes), (1, KEY, []))
        self.assertEqual(row["fields"], {"演练机楼": "D楼", "专业": "暖通专业", "演练日期": 1794240000000,
                                       DESC: "演练描述", "阿里打分": 0, "风险等级": "低"})
        self.assertEqual(self.confirm(p)["remaining"], 0)
        self.assertEqual(self.confirm(p)["remaining"], 0)
        self.assertEqual(self.preview()["counts"], {"skip": 1})
        self.assertEqual(len(self.target.writes), 1)

    def test_allowlisted_empty_fields_and_concurrent_change(self):
        self.seed(**{DESC: "已有文字", "阿里打分": 0, "其它": "保留"})
        p = self.preview()
        self.assertEqual(set(p["rows"][0]["fields"]), {"演练机楼", "专业", "演练日期", "风险等级"})
        self.target.records["recD"]["fields"]["风险等级"] = "高"
        self.assertEqual(self.confirm(p)["counts"], {"conflict": 1})
        self.assertFalse(self.target.writes)
        self.confirm(self.preview())
        self.assertEqual(set(self.target.writes[0][1]), {"演练机楼", "专业", "演练日期"})
        self.assertEqual(self.target.get("recD")["fields"]["其它"], "保留")

    def test_duplicates_and_invalid_keys(self):
        self.assertEqual(self.preview([ROW, ROW])["counts"], {"create": 1, "skip": 1})
        self.assertEqual(self.preview([ROW, [*ROW[:3], "另一问题", 1]])["counts"], {"conflict": 2})
        self.seed()
        self.seed("recX")
        self.assertEqual(self.preview()["counts"], {"conflict": 1})
        self.assertEqual(self.preview([["D", "", DATE, "问题"]])["counts"], {"conflict": 1})
        self.assertEqual(self.preview([["D", "暖通专业", "错误", "问题"]])["counts"], {"conflict": 1})
        self.assertFalse(self.target.writes)

    def test_lost_create_response_restart_hidden_and_visible(self):
        p = self.preview()
        self.target.lose_response = True
        with self.assertRaises(TimeoutError):
            self.confirm(p)
        self.sync = DrillSync(self.store, lambda: self.target)
        saved = self.target.records.pop("rec1")
        self.assertEqual(self.confirm(p)["counts"], {"conflict": 1})
        self.assertEqual(self.confirm(self.preview())["counts"], {"conflict": 1})
        self.target.records["rec1"] = saved
        self.assertEqual(self.preview()["counts"], {"skip": 1})
        self.assertEqual(len(self.target.writes), 1)

    def test_visible_lost_response_is_reconciled(self):
        p = self.preview()
        self.target.lose_response = True
        with self.assertRaises(TimeoutError):
            self.confirm(p)
        self.assertEqual(self.confirm(p)["rows"][0]["done"], True)
        self.assertEqual(len(self.target.writes), 1)

    def test_owner_scope_schema_stale_and_busy(self):
        p = self.preview([ROW, ["E", *ROW[1:]]])
        self.assertEqual(len(p["rows"]), 1)
        for owner, scopes in [("other", ["ALL"]), ("actor", ["E"])]:
            with self.assertRaises(Conflict):
                self.sync.confirm(owner, scopes, p["id"])
        with self.sync.exclusive(), self.assertRaises(Conflict):
            self.confirm(p)
        self.target.fields[0]["type"] = 1
        with self.assertRaisesRegex(ValueError, "问题编码"):
            self.confirm(p)
        self.assertFalse(self.target.writes)

    def test_same_china_date_for_excel_epoch_and_fractional_iso_instant(self):
        instant = "2026-11-09T16:10:00.123+00:00"
        milliseconds = int(datetime.fromisoformat(instant).timestamp() * 1000)
        self.assertEqual(drill.drill_date(instant), drill.drill_date(milliseconds))
        self.assertEqual(drill.drill_date(instant).strftime("%Y/%m/%d"), "2026/11/10")
        self.assertEqual(drill.drill_date("2026/11").strftime("%Y/%m/%d"), "2026/11/01")

    def test_source_contract(self):
        p = self.preview([ROW[:-1]], headers=list(drill.MAPPING)[:-1])
        self.assertNotIn("阿里打分", p["rows"][0]["fields"])
        self.assertEqual([drill.building(x) for x in ("园区级", "110", "e")], ["园区", "110站", "E楼"])
        with self.assertRaisesRegex(ValueError, "表头"):
            self.preview(headers=[*drill.MAPPING, "楼栋"])
        with self.assertRaisesRegex(ValueError, "公式"):
            self.preview([["D", "暖通专业", DATE, "=1+1"]])
        raw = BytesIO()
        with ZipFile(BytesIO(workbook())) as src, ZipFile(raw, "w") as dest:
            for name in src.namelist():
                data = src.read(name)
                if name == "xl/worksheets/sheet1.xml":
                    data = re.sub(b'<dimension ref="[^"]+"', b'<dimension ref="A1:A1"', data)
                dest.writestr(name, data)
        self.assertEqual(drill.read_export(raw.getvalue())[0][1]["演练得分"], 0)

    def test_fixed_remote_denial_incomplete_page_and_write_guard(self):
        request = Mock(side_effect=[{"code": 0, "data": {"node": {"obj_type": "bitable", "obj_token": "testBase"}}},
                                    {"code": 1254302}, {"code": 0, "data": {"items": []}}])
        target = DrillTarget(SimpleNamespace(_request_payload=request, _auth_headers=lambda: {}))
        with self.assertRaisesRegex(Refused, "1254302"):
            target.all("fields")
        self.assertTrue(request.call_args.args[1].endswith("/tables/" + drill.TABLE + "/fields"))
        with self.assertRaisesRegex(ValueError, "分页"):
            target.all("records")
        with patch("lan_bitable_template_portal.portal_service.external_real_write_guard",
                   return_value={"real_write_allowed": False, "reason": "mock"}), self.assertRaises(Refused):
            target.write(KEY, {}, None)
        self.assertEqual(request.call_count, 3)

    def route_fixture(self, stack, *, full_admin=False, real_worker=False):
        session = {"user": {"open_id": "actor"}}
        profile = {"enabled": True, "role": "admin" if full_admin else "building", "modules": [MODULE]}
        async def body(request, limit):
            value = await request.body()
            assert len(value) <= limit
            return value
        async def payload(request, max_bytes):
            return json.loads(await body(request, max_bytes))
        controller = SimpleNamespace(_current_session=lambda r: session, _request_base_url=lambda r: "http://testserver",
            _auth_required_response=lambda: JSONResponse({}, 401), _read_bounded_body=body, _read_json_request=payload)
        scopes = ["ALL"] if full_admin else ["D"]
        runtime = SimpleNamespace(state_store=self.store, service=None, auth_manager=SimpleNamespace(
            account_profile=lambda owner: profile, session_scopes=lambda session: scopes,
            scopes_for_open_id=lambda owner: scopes, _has_full_scope_access=lambda values: False,
            _permission_user=lambda owner: {"enabled":True, "access_version":1, "modules":profile["modules"]}))
        automation = None
        if not real_worker:
            factory = stack.enter_context(patch("lan_bitable_template_portal.dingtalk_sync_routes.DrillAutomation"))
            automation = factory.return_value
            automation.status.return_value = {"enabled": False, "interval_minutes": 30, "state": "idle",
                "busy": False, "message": "", "last_run": 0, "next_run": 0, "waiting_review": False, "last_counts": {}}
        stack.enter_context(patch("lan_bitable_template_portal.dingtalk_sync_routes.DrillTarget", return_value=self.target))
        app = FastAPI()
        install_dingtalk_sync(app, controller, runtime)
        client = stack.enter_context(TestClient(app))
        if automation:
            automation.start.assert_called_once_with()
        return client, session, profile, automation, scopes

    def test_routes_and_grants(self):
        self.assertNotIn(MODULE, default_modules("L4"))
        self.assertIn(MODULE, default_modules("L0"))
        self.assertNotIn(MODULE, expand_legacy_modules(["accounts", "drills", "dingtalk_settings"], "L1"))
        self.assertEqual(required_modules(API + "/confirm"), {MODULE})
        headers = {"Origin": "http://testserver", "Content-Type": XLSX}
        with ExitStack() as stack:
            client, session, profile, auto, _ = self.route_fixture(stack)
            profile["modules"] = ["drills"]
            self.assertEqual(client.get(API).status_code, 403)
            profile["modules"].append(MODULE)
            self.assertEqual(client.get(API).json()["data"]["target"], drill.TARGET)
            self.assertFalse(client.get(API).json()["data"]["can_automate"])
            self.assertEqual(client.post(API + "/host-export", headers=headers).status_code, 404)
            for method, suffix in (("get", ""), ("put", ""), ("post", "/authorize"), ("post", "/run")):
                self.assertEqual(getattr(client, method)(API + "/automation" + suffix, headers=headers).status_code, 403)
            auto.status.assert_not_called()
            p = client.post(API + "/preview", content=workbook(), headers=headers).json()["data"]
            confirm = {"preview_id": p["id"], "confirm": True}
            self.assertEqual(client.post(API + "/confirm", json={**confirm, "table": "other"}, headers=headers).status_code, 400)
            profile["modules"].clear()
            self.assertEqual(client.post(API + "/confirm", json=confirm, headers=headers).status_code, 403)
            self.assertFalse(self.target.writes)
            profile["modules"].append(MODULE)
            self.assertEqual(client.post(API + "/confirm", json=confirm, headers=headers).json()["data"]["remaining"], 0)
            session["impersonation"] = True
            self.assertEqual(client.get(API).status_code, 403)
            session.clear()
            self.assertEqual(client.get(API).status_code, 401)
        auto.stop.assert_called_once_with()

    def test_paged_preview_preserves_full_confirm_and_checks_identity(self):
        with ExitStack() as stack:
            client, session, _, _, _ = self.route_fixture(stack, full_admin=True)
            self.assertIn("automation", client.get(API + "?page=1").json()["data"])
            rows = [[*ROW[:2], DATE + timedelta(days=i), *ROW[3:]] for i in range(64)]
            headers = {"Origin": "http://testserver", "Content-Type": XLSX}
            first = client.post(API + "/preview?page=1", content=workbook(rows), headers=headers).json()["data"]
            self.assertEqual((first["total_rows"], len(first["rows"]), first["remaining"]), (64, 30, 64))
            last = client.get(API + "/preview", params={"page": 3, "id": first["id"]}).json()["data"]
            self.assertEqual([row["row"] for row in last["rows"]], [62, 63, 64, 65])
            self.assertEqual(client.get(API + "/preview?page=2&id=stale").status_code, 409)
            self.assertEqual(client.get(API + "?page=0").status_code, 400)
            result = client.post(API + "/confirm?page=1", headers={"Origin":"http://testserver"},
                                 json={"preview_id":first["id"], "confirm":True}).json()["data"]
            self.assertEqual((result["remaining"], len(result["rows"]), len(self.target.writes)), (0, 30, 64))
            self.assertEqual(result["outcomes"], {"written": 64})
            filtered = client.get(API + "/preview", params={
                "page": 1, "id": first["id"], "filter": "written", "q": str(last["rows"][-1]["key"]),
            }).json()["data"]
            self.assertEqual((filtered["total_rows"], filtered["visible_rows"]), (64, 1))
            self.assertEqual(filtered["rows"][0]["row"], 65)
            self.assertEqual(filtered["outcomes"], {"written": 64})
            self.assertEqual(client.get(API + "/preview?filter=unknown").status_code, 400)
            session["user"]["open_id"] = "other"
            self.assertEqual(client.get(API + "/preview", params={"page": 2, "id": first["id"]}).status_code, 409)

    def test_automation_scope_origin_input_and_queue(self):
        path = API + "/automation"
        headers = {"Origin": "http://testserver"}
        with ExitStack() as stack:
            client, session, profile, auto, scopes = self.route_fixture(stack, full_admin=True)
            self.assertTrue(client.get(API).json()["data"]["can_automate"])
            self.assertEqual(client.get(path).json()["data"]["interval_minutes"], 30)
            config = {"enabled": True, "interval_minutes": 15}
            for data in ({**config, "url": "other"}, {**config, "enabled": 1},
                         *({**config, "interval_minutes": n} for n in (None, "30", True, 14, 1441, 30.1))):
                self.assertEqual(client.put(path, headers=headers, json=data).status_code, 400)
            auto.configure.assert_not_called()
            self.assertEqual(client.put(path, headers=headers, json=config).status_code, 200)
            auto.configure.assert_called_once_with("actor", True, 15)
            for action, call in (("authorize", auto.authorize), ("run", auto.run_now)):
                self.assertEqual(client.post(path + "/" + action, json={}).status_code, 403)
                self.assertEqual(client.post(path + "/" + action, headers=headers, json={"owner": "other"}).status_code, 400)
                call.assert_not_called()
                auto.status.return_value.update(state="queued", busy=True)
                response = client.post(path + "/" + action, headers=headers, json={})
                self.assertEqual(response.status_code, 202)
                self.assertTrue(response.json()["data"]["busy"])
                call.assert_called_once_with("actor")
            scopes[:] = ["D"]
            self.assertEqual(client.get(path).status_code, 403)
            self.assertEqual(client.get(path + "/preview?page=1").status_code, 403)
            self.assertEqual(client.post(path + "/run", headers=headers, json={}).status_code, 403)
            self.assertEqual(auto.run_now.call_count, 1)
            session["impersonation"] = True
            scopes[:] = ["ALL"]
            self.assertEqual(client.get(path).status_code, 403)
            self.assertEqual(self.target.writes, [])
        auto.stop.assert_called_once_with()

    def test_background_authorization_then_scheduled_write_to_fixture_only(self):
        entered, release = threading.Event(), threading.Event()
        def export(profile, *, interactive):
            self.assertTrue(Path(profile).is_relative_to(self.store.db_path.parent))
            if interactive:
                entered.set()
                if not release.wait(5):
                    raise AssertionError("登录等待阻塞了授权 HTTP 请求")
            return workbook()
        path = API + "/automation"
        headers = {"Origin": "http://testserver"}
        def wait_for_state(client, wanted):
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                status = client.get(path).json()["data"]
                if status["state"] == wanted and not status["busy"]:
                    return status
                time.sleep(.05)
            self.fail(f"后台状态未进入 {wanted}，当前状态 {status}")
        with ExitStack() as stack:
            download = stack.enter_context(patch("lan_bitable_template_portal.dingtalk_export.download", side_effect=export))
            client, *_ = self.route_fixture(stack, full_admin=True, real_worker=True)
            stack.callback(release.set)
            manual_before = client.post(API + "/preview?page=1", content=workbook(),
                                        headers={**headers, "Content-Type": XLSX}).json()["data"]
            self.assertEqual(client.get(path).json()["data"]["enabled"], False)
            self.assertEqual(client.post(path + "/authorize", json={}, headers=headers).status_code, 202)
            self.assertTrue(entered.wait(2))
            self.assertTrue(client.get(path).json()["data"]["busy"])
            self.assertEqual(client.post(path + "/run", json={}, headers=headers).status_code, 409)
            release.set()
            wait_for_state(client, "ready")
            self.assertFalse(self.target.writes)
            config = {"enabled": True, "interval_minutes": 15}
            self.assertEqual(client.put(path, json=config, headers=headers).status_code, 200)
            result = wait_for_state(client, "success")
            self.assertEqual(result["last_counts"], {"create": 1})
            self.assertTrue(result["owned_by_viewer"])
            self.assertTrue(result["has_review"])
            review = client.get(path + "/preview?page=1&filter=written").json()["data"]
            self.assertEqual((review["total_rows"], review["outcomes"], review["remaining"]), (1, {"written": 1}, 0))
            self.assertEqual(client.get(path + "/preview?page=1&id=outdated").status_code, 409)
            manual_after = client.get(API + "?page=1").json()["data"]["preview"]
            self.assertEqual(manual_after["id"], manual_before["id"])
            self.assertEqual(manual_after["remaining"], 1)
            self.assertAlmostEqual(result["next_run"] - result["last_run"], 900, delta=2)
            self.assertEqual(client.put(path, json={**config, "enabled": False}, headers=headers).status_code, 200)
            self.assertEqual(client.post(path + "/run", json={}, headers=headers).status_code, 202)
            self.assertEqual(wait_for_state(client, "success")["last_counts"], {"skip": 1})
            self.assertEqual(len(self.target.writes), 1)
            self.assertEqual(download.call_count, 3)
