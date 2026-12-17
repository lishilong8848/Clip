"""Qt + built workspace -> confirmation worker -> real card callback, with isolated transports."""
import asyncio
import copy
import json
import mimetypes
import socket
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from fastapi import FastAPI
from fastapi.testclient import TestClient
from clipflow_backend import main as backend
from lan_bitable_template_portal import change_screenshot_cards as cards, feishu_delivery, portal_service, server
from lan_bitable_template_portal.ali_screenshot_review import _image
from lan_bitable_template_portal.server import CHANGE_CONFIRMATION_NAMESPACE as TASKS
from lan_bitable_template_portal.state_store import LanPortalStateStore
from openclaw_service.assistant import lighthouse_ali_review as reviewer
from upload_event_module.services import feishu_service, robot_webhook as robot
from upload_event_module.config import ALI_CONFIRMATION_TYPES as TYPES, get_field_config
from test_ali_confirmation import HANDLERS, TITLE, WATER_CYCLE_CONTENT, case_title, evidence, screenshot


class Runtime(server.PortalRuntime):
    """Isolate service hooks installed by the web application."""


class DualPathTests(unittest.TestCase):
    @staticmethod
    def _deny_external(address):
        raise AssertionError("test does not use network connections")

    def setUp(self):
        real_connect = socket.socket.connect
        def offline(sock, address):
            if isinstance(address, tuple) and address[0] in {"127.0.0.1", "::1"}:
                return real_connect(sock, address)
            self._deny_external(address)
        self.enterContext(patch.object(socket.socket, "connect", offline))
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.store = LanPortalStateStore(self.tmp / "state.sqlite3")
        self.rows, self.media, self.posted, self.checked = {}, {}, [], []
        self.specs = {}
        self.bind(Runtime, "state_store", self.store)
        self.bind(Runtime, "service", portal_service.MaintenancePortalService())
        self.bind(Runtime.service, "_state_store", self.store)
        self.bind(Runtime, "_enqueue_qt_notice_followups", Mock())
        self.bind(Runtime, "_existing_target_for_local_upload", Mock(return_value=""))
        self.bind(Runtime.service, "_critical_guard_public_base_url", lambda: "https://fixture.invalid")
        self.bind(Runtime.service, "_download_mop_attachment", lambda item:(self.media[item["file_token"]], "image/png"))
        self.bind(Runtime, "review_ali_screenshot", self.review, create=True)
        self.bind(Runtime, "clear_payload_cache", Mock())
        images = server.LocalNoticeImageStore(self.store)
        images.root = self.tmp / "images"
        self.bind(Runtime, "local_notice_images", Mock(return_value=images))
        self.bind(server, "create_bitable_record_by_payload", self.create)
        # Resolve tables and build batch_get/PUT requests with the production handlers.
        self.bind(feishu_service, "config", SimpleNamespace(
            app_token="isolated", user_token="fixture", table_id_biangeng="change", table_id_weibao="maintenance",
            table_id_overhaul="repair", table_id_polling="polling", table_id_tiaozheng="adjust"))
        self.bind(feishu_service, "check_token_status", lambda:True)
        self.bind(feishu_service, "_feishu_request", self.bitable_request)
        self.bind(feishu_service, "_log_record_action", Mock())
        self.bind(feishu_service, "log_info", Mock())
        self.bind(server, "upload_media_to_feishu", self.upload)
        self.bind(server, "update_bitable_record_by_payload", Mock(side_effect=AssertionError("unexpected record update")))
        self.enterContext(patch.dict(server.BUILDING_OPEN_ID_MAP, {"H":"fixture-h", "E":"fixture-e"}))
        for module in (server, portal_service):
            self.bind(module, "external_real_write_guard", lambda:{"mock_external":False, "real_write_allowed":True})
        self.bind(Runtime.auth_manager, "_open_id_explicitly_disabled", lambda _:False)
        self.bind(Runtime.auth_manager, "role_for_open_id", lambda _:"building")
        self.bind(Runtime.auth_manager, "is_admin", lambda _:False)
        self.bind(Runtime.auth_manager, "session_scopes", lambda _:["E"])
        self.bind(Runtime.auth_manager, "scope_allowed", lambda _, scope:scope=="E")
        self.bind(feishu_delivery,"current_recipient_open_id",lambda _,sender,app:sender)
        self.bind(robot, "current_app_credentials", lambda **kw:("fixture-app","fixture"))
        self.bind(cards.token_manager, "get_tenant_token", lambda: "fixture")
        self.bind(cards._HTTP, "request", self.upload_preview)
        self.sender = feishu_delivery.PublicFeishuSender(Runtime)
        self.bind(self.sender, "_send", self.post)
        self.bind(robot, "_AGENT_SENDER", lambda *args:asyncio.run(self.sender.send(*args)))
        self.bind(robot, "send_interactive_to_chat_id", Mock(side_effect=AssertionError("group send")))
        self.bind(robot, "send_text_to_chat_id", Mock(side_effect=AssertionError("group send")))

    def bind(self, obj, attr, value, **kwargs):
        self.enterContext(patch.object(obj, attr, value, **kwargs))

    def upload(self, content, file_name=""):
        token = "file-" + str(len(self.media))
        self.media[token] = content
        return True, token

    def bitable_request(self, method, path, token, *, body):
        self.assertEqual(token, "fixture")
        prefix, table, endpoint, rid = path.rsplit("/", 3)
        self.assertEqual((prefix, endpoint), ("bitable/v1/apps/isolated/tables", "records"))
        kind = TYPES[table]
        result = SimpleNamespace(success=lambda:True, data=SimpleNamespace())
        if method == "POST" and rid == "batch_get":
            rid, = body["record_ids"]
            # A same-title decoy must not be selected even if returned first.
            target = self.rows.get((kind, rid))
            result.data.records = [SimpleNamespace(record_id="recOther",
                fields={get_field_config(kind)["title"]:TITLE, "H楼确认":True})]
            if target:
                result.data.records.append(SimpleNamespace(**copy.deepcopy(target)))
        else:
            self.assertEqual(method, "PUT")
            self.assertEqual(set(body), {"fields"})
            self.write(rid, kind, body["fields"])
        return result

    def test_unrelated_record_cannot_satisfy_missing_id(self):
        for kind in TYPES.values():
            ok, _ = server.query_record_by_id("recMissing", kind)
            self.assertFalse(ok)
        self.assertEqual(self.checked, [])

    def create(self, kind, payload):
        self.assertEqual(kind, TYPES[self.work])
        self.assertNotIn((kind, self.rid), self.rows)
        fields = HANDLERS[self.work](kind).build_create_fields(payload)
        self.assertEqual(fields.get(get_field_config(kind)["title"]),case_title(self.work))
        self.assertEqual(fields["阿里确认截图"], [{"file_token":payload.ali_confirmation_file_tokens[0]}])
        self.assertFalse(fields["H楼确认"])
        self.assertEqual(self.media[fields["阿里确认截图"][0]["file_token"]], self.raw)
        self.add_row(fields)
        return True, self.rid

    def add_row(self, fields):
        fields["重要操作H楼确认"] = True
        self.rows[TYPES[self.work], self.rid] = {"fields":fields, "record_id":self.rid, "record_version":"v1"}

    def write(self, rid, kind, values):
        row = self.rows[kind,rid]["fields"]
        if values == {"H楼确认":True}:
            self.checked.append((kind,rid))
        else:
            self.assertEqual(set(values), {"阿里确认截图","H楼确认"})
            self.assertFalse(values["H楼确认"])
            self.assertEqual(rid,self.rid)
        row.update(values)

    def upload_preview(self, method, url, **kwargs):
        self.assertEqual(method, "POST")
        self.assertEqual(kwargs["files"]["image"][1], self.raw)
        return SimpleNamespace(status_code=200,json=lambda:{"code":0,"data":{"image_key":"img_"+self.rid}})

    async def post(self, receiver, kind, card, receiver_type, message_uuid, *a):
        self.assertEqual((receiver,kind,receiver_type), ("fixture-h","interactive","open_id"))
        self.posted.append((message_uuid,card))
        return robot.DeliveryAttempt("sent","ok",{"sender_app_id":"fixture-app","message_id":"synthetic-"+message_uuid})

    def review(self, image):
        work, approve = self.specs[image["id"]]
        reply = evidence(work, reply="可以操作" if approve else "收到")
        reply.update(header=TYPES[work],single=True, clear=True, facility_reply=True, same_account=True, unconditional=approve)
        model = Mock()
        model.profile.return_value = {"image_input": True}
        model.complete.return_value = json.dumps(reply if approve else {"decision":"manual"})
        result = reviewer.inspect_screenshot(model, image)
        model.complete.assert_called_once()
        return result

    def select_case(self, entry, work, approve):
        self.work = work
        self.rid = f"rec{entry}{work}{int(approve)}"
        self.raw = screenshot(self.rid)
        self.specs[_image(self.raw)["id"]] = (work,approve)

    def run_qt(self):
        from PyQt6.QtWidgets import QApplication, QFileDialog
        from upload_event_module.ui.dialogs import ScreenshotConfirmDialog
        from upload_event_module.ui.main_window_workflow import MainWindowWorkflowMixin
        app = QApplication.instance() or QApplication([])
        dialog = ScreenshotConfirmDialog(theme="dark")
        self.addCleanup(lambda:(dialog.close(),dialog.deleteLater(),app.processEvents()))
        client = MainWindowWorkflowMixin()
        client.lan_template_portal_controller = SimpleNamespace(
            execute_qt_notice_upload=Runtime.execute_local_notice_upload,
            upload_notice_attachment=lambda blob, **kw:self.store.put_notice_upload_attachment(
                open_id="qt-local",content=blob,**kw))
        client._apply_backend_notice_upload_result = Mock(return_value=True)
        client._post_request_finished = Mock()
        for work,kind in TYPES.items():
            for approve in (True,False):
                self.select_case("Qt",work,approve)
                label = "标题" if work in ("repair","polling") else "名称"
                data = {"work_type":work,"notice_type":kind,"operation_id":"op-"+self.rid,
                    "record_id":"local-"+self.rid,"active_item_id":"active-"+self.rid,
                    "_is_placeholder_record":True,"buildings":["E楼"],"specialty":"电气",
                    "text":f"【{kind}】状态：开始\n【{label}】{case_title(work)}\n【进度】准备完成"}
                if work == "maintenance":
                    data["text"] += f"\n【内容】{WATER_CYCLE_CONTENT}"
                dialog.set_data(data,action_type="upload")
                self.assertFalse(dialog.ali_row.isHidden())
                path = self.tmp / (self.rid+".png")
                path.write_bytes(self.raw)
                with patch.object(QFileDialog,"getOpenFileName",return_value=(str(path),"")):
                    dialog._select_ali_image("file")
                self.raw = dialog.ali_image
                self.assertTrue(self.raw)
                client._apply_backend_notice_upload_result.reset_mock()
                client._delegate_qt_notice_upload_to_backend(data_snapshot=data, screenshot_bytes=None,
                    extra_images=dialog._submission_images(), action_type="upload",response_time="2026-12-17 09:00",
                    recover_selected=False,robot_group_choice="skip")
                client._post_request_finished.assert_not_called()
                result = client._apply_backend_notice_upload_result.call_args.kwargs["result"]
                self.assertEqual(result.get("real_record_id"), self.rid, result.get("message"))
                self.verify(approve)

    def run_web(self):
        from playwright.sync_api import sync_playwright
        self.bind(backend, "PortalRuntime", Runtime)
        controller = backend.FastAPIPortalController(host="127.0.0.1",port=18766)
        session = {"user":{"open_id":"fixture-e","name":"隔离值班"}, "role":"building","allowed_scopes":["E"]}
        self.bind(controller, "_current_session", lambda req:session)
        self.bind(controller, "_with_auth_context", lambda data,*a:data)
        app = FastAPI()
        app.router.routes.extend(r for r in controller._build_app().routes if r.path in {
            "/api/notice-attachments","/api/change-confirmations/{record_id}/screenshot"})
        # App construction installs the real resident connection. Keep the model
        # transport offline for both entry points, even after installing routes.
        self.bind(Runtime, "review_ali_screenshot", self.review, create=True)
        self.api = TestClient(app)
        self.addCleanup(self.api.close)
        self.dist = Path(server.__file__).parent / "frontend/dist"
        self.assertTrue((self.dist/"assets/workspace-v2/index.html").is_file())
        for work, kind in TYPES.items():
            for approve in (True,False):
                self.select_case("Web",work,approve)
                mapping = get_field_config(kind)
                content = WATER_CYCLE_CONTENT if work == "maintenance" else ""
                self.add_row({mapping["title"]:case_title(work), mapping["status"]:"开始","楼栋":["E楼"],
                              "H楼确认":False, "阿里确认截图":[], **({"内容": content} if content else {})})
                Runtime._track_change_confirmation_payload({"work_type":work,"notice_type":kind,
                    "target_record_id":self.rid, "building_codes":["E"], "title":case_title(work), "content":content})
        with sync_playwright() as driver:
            browser = driver.chromium.launch(headless=True)
            page = browser.new_page(service_workers="block")
            page.set_default_timeout(15000)
            page.route("**/*",self.web_request)
            try:
                for work in TYPES:
                    for approve in (True,False):
                        self.select_case("Web",work,approve)
                        page.goto("http://127.0.0.1:18979/assets/workspace-v2/index.html?__page=/workbench-lite&scope=E&work_type="
                                  +work+"&active_item_id="+self.rid)
                        page.get_by_label("添加阿里确认截图",exact=True).set_input_files({
                            "name":"proof.png","mimeType":"image/png","buffer":self.raw})
                        page.get_by_role("button",name="仅上传确认截图",exact=True).click()
                        page.get_by_text("确认截图已上传，未发送通告",exact=True).wait_for()
            finally:
                browser.close()
        for work in TYPES:
            for approve in (True,False):
                self.select_case("Web",work,approve)
                self.verify(approve)

    def web_request(self, route):
        req = route.request
        url = urlsplit(req.url)
        if url.netloc != "127.0.0.1:18979":
            return route.abort()
        if url.path.startswith("/assets/"):
            f = (self.dist/url.path.lstrip("/")).resolve()
            if f.is_relative_to(self.dist.resolve()) and f.is_file():
                return route.fulfill(path=f, content_type=mimetypes.guess_type(f.name)[0] or "application/octet-stream")
            return route.abort()
        def ok(data):
            route.fulfill(json={"ok":True,"data":data})
        if url.path == "/api/auth/status":
            return ok({"logged_in":True,"user":{"open_id":"fixture-e","name":"隔离值班","role":"user",
                "level":"L4","modules":list(TYPES)},"scope_options":[{"value":"E","label":"E楼"}]})
        if url.path == "/api/health":
            return route.fulfill(json={"ok":True,"service":"clipflow_backend","instance_id":"isolated"})
        if url.path == "/api/workbench/lite-detail":
            rid = parse_qs(url.query)["active_item_id"][0]
            work = parse_qs(url.query)["work_type"][0]
            content = (f'<label><span>内容</span><textarea name="content">{WATER_CYCLE_CONTENT}</textarea></label>'
                       if work == "maintenance" else "")
            form = (f'<form id="lite-notice-form" data-detail-mode="ongoing" data-action="update">'
                    + ''.join(f'<input type="hidden" name="{key}" value="{value}">' for key,value in dict(
                        scope="E",work_type=work,notice_type=TYPES[work],active_item_id=rid,target_record_id=rid).items())
                    + f'<input name="building_codes" type="checkbox" checked value="E"><label><span>名称</span>'
                      f'<input name="title" value="{case_title(work)}"></label><label><span>进度</span><textarea name="progress">已检查</textarea></label>'
                      + content + '<section data-ali-confirmation-panel data-required="1" data-existing-images="[]"></section>'
                      '<button name="submit_action" value="update">更新</button></form>')
            return ok({"fragments":{"detail":form}})
        if url.path == "/api/workbench/dingtalk-options":
            return ok({"robots":[],"selected_robot_ids":[]})
        if url.path == "/api/workbench/draft":
            return ok({"draft":None})
        if url.path == "/api/notice-attachments" or url.path.endswith("/screenshot"):
            response = self.api.post(url.path+"?"+url.query,content=req.post_data_buffer,
                                     headers={"Content-Type":req.headers["content-type"]})
            self.assertEqual(response.status_code,200,response.text[:150])
            return route.fulfill(status=200,json=response.json())
        if req.method != "GET" and url.path not in {
                "/api/usage/events","/api/workbench/notice-convergence-preview"}:
            raise AssertionError("unexpected request "+url.path)
        return ok({"items":[],"records":[],"available":False})

    def verify(self, approve):
        kind, rid = TYPES[self.work], self.rid
        initial = self.store.get_document(TASKS,rid)
        self.assertEqual(initial["work_type"],self.work)
        fields = self.rows[kind,rid]["fields"]
        self.assertEqual(len(fields["阿里确认截图"]),1)
        self.assertEqual(self.media[fields["阿里确认截图"][0]["file_token"]],self.raw)
        self.assertFalse(fields["H楼确认"])
        count = len(self.posted)
        before = copy.deepcopy(self.rows)
        now = time.time()
        with patch.object(cards, "send", wraps=cards.send) as invoked:
            for elapsed in (0, 1):
                outcome = Runtime._process_change_confirmation_task(initial, now=now+elapsed)
            # Reopen persistent state like a restarted scheduler and replay the stale queue item.
            reopened = LanPortalStateStore(self.store.db_path)
            try:
                with patch.object(Runtime, "state_store", reopened):
                    for elapsed in (610, 1250):
                        outcome = Runtime._process_change_confirmation_task(initial, now=now+elapsed)
            finally:
                reopened.shutdown_write_worker()
            self.assertEqual(invoked.call_count, int(not approve))
        self.assertEqual(len(self.posted)-count,int(not approve), (rid,outcome.get("ai_review")))
        self.assertEqual(fields["H楼确认"],approve)
        if not approve:
            card = self.posted[-1][1]
            self.assertIn(rid, str(card))
            self.assertIn("work_type="+self.work,str(card))
            value = next(el["behaviors"][0]["value"] for el in card["body"]["elements"]
                         if el["tag"]=="button" and el["behaviors"][0]["type"]=="callback")
            event = {"header":{"app_id":"fixture-app","event_type":"card.action.trigger"},
                     "event":{"operator":{"open_id":"fixture-h"},"action":{"value":value}}}
            with self.assertRaises(ValueError):
                cards.apply(Runtime,{**event,"event":{**event["event"],"operator":{"open_id":"fixture-e"}}},"fixture-app")
            stale_type = "change" if self.work != "change" else "repair"
            current = self.store.get_document(TASKS, rid)
            self.store.put_document(TASKS, rid, {**current, "work_type":stale_type, "notice_type":TYPES[stale_type]})
            with self.assertRaises(server.PortalConflictError):
                cards.apply(Runtime,event,"fixture-app")
            self.store.put_document(TASKS, rid, current)
            fields["阿里确认截图"], saved = [{"file_token":"new-proof"}], fields["阿里确认截图"]
            with self.assertRaises(server.PortalConflictError):
                cards.apply(Runtime,event,"fixture-app")
            fields["阿里确认截图"] = saved
            self.assertEqual(self.rows, before)
            for _ in range(2):
                self.assertTrue(cards.apply(Runtime,event,"fixture-app")["ok"])
            self.assertTrue(fields["H楼确认"])
        self.assertEqual(self.checked.count((kind,rid)),1)
        before[kind,rid]["fields"]["H楼确认"] = True
        self.assertEqual(self.rows,before)
        self.assertEqual(self.store.get_document(TASKS,rid)["confirmation_method"],"ai" if approve else "manual")

    def test_qt_and_web_replay(self):
        self.run_qt()
        self.run_web()
        self.assertEqual(len(self.rows),20)
        self.assertEqual(len(set(self.checked)),20)
        self.assertEqual(len(self.checked),20)
        self.assertEqual(len({uuid for uuid,_ in self.posted}),10)
        self.assertEqual(len(self.posted),10)
        robot.send_interactive_to_chat_id.assert_not_called()
        robot.send_text_to_chat_id.assert_not_called()
        print("Qt 10 + Web 10 | AI 10 | H 10 | checkbox writes 20 | group sends 0")
