"""Offline screenshot approval regression tests. All Feishu reads, writes and messages are stubs."""
import copy
import io
import json
from types import SimpleNamespace
import datetime as dt
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from lan_bitable_template_portal import ali_screenshot_review as ai
from lan_bitable_template_portal import change_screenshot_cards as cards
from lan_bitable_template_portal import server
from lan_bitable_template_portal.portal_service import MaintenancePortalService
from lan_bitable_template_portal.state_store import LanPortalStateStore
from upload_event_module.config import ALI_CONFIRMATION_TYPES, get_field_config
from upload_event_module.services import feishu_service
from upload_event_module.services.ali_confirmation import requires_ali_confirmation
from upload_event_module.services.feishu_service import _change_end_confirmation_error
from upload_event_module.services.handlers.base import NoticePayload
from upload_event_module.services.handlers.change_notice import ChangeNoticeHandler
from upload_event_module.services.handlers.maintenance_notice import MaintenanceNoticeHandler
from upload_event_module.services.handlers.device_adjust_notice import AdjustNoticeHandler
from upload_event_module.services.handlers.overhaul_notice import OverhaulNoticeHandler
from upload_event_module.services.handlers.polling_notice import PollingNoticeHandler

HANDLERS = dict(change=ChangeNoticeHandler, repair=OverhaulNoticeHandler,
                adjust=AdjustNoticeHandler, polling=PollingNoticeHandler, maintenance=MaintenanceNoticeHandler)
TITLE = "EA118_C01机房E楼2#风机切换（第三阶段）"
WATER_CYCLE_CONTENT = "检查水质循环运行情况"
HEADER = dict(maintenance="维保通告", change="变更通告", repair="检修通告", polling="设备轮巡", adjust="设备调整")


def case_title(work):
    return "EA118_C01机房E楼水质维护（非计划性）" if work == "maintenance" else TITLE


def evidence(work="change", title=None, reply="可以操作"):
    title = case_title(work) if title is None else title
    return {"decision": "approve", "header": HEADER[work], "building": "E楼", "status": "开始",
            "title": title, "reply": reply}


def screenshot(seed):
    from PIL import Image
    import hashlib
    out = io.BytesIO()
    Image.new("RGB", (120, 100), tuple(hashlib.sha256(seed.encode()).digest()[:3])).save(out, "PNG")
    return out.getvalue()


class Review(unittest.TestCase):
    def setUp(self):
        store = LanPortalStateStore(Path(self.enterContext(tempfile.TemporaryDirectory())) / "state.sqlite3")

        class Runtime(server.PortalRuntime):
            state_store = store
            service = MaintenancePortalService()

        self.runtime = Runtime
        self.rows = {}
        self.read = self.enterContext(patch.object(server, "query_record_by_id",
            side_effect=lambda rid, kind: (True, copy.deepcopy(self.rows[rid, kind]))))
        self.write = self.enterContext(patch.object(server, "update_bitable_record_fields", side_effect=self.update))
        self.enterContext(patch.object(server, "external_real_write_guard",
            return_value={"real_write_allowed": True, "mock_external": False}))
        self.send = self.enterContext(patch.object(cards, "send", return_value=(True, "fixture", [])))
        self.enterContext(patch.object(Runtime.service, "_critical_guard_public_base_url", return_value="https://example.invalid"))
        self.download = self.enterContext(patch.object(Runtime.service, "_download_mop_attachment",
            side_effect=lambda item: (screenshot(item["file_token"]), "image/png")))
        self.model = self.enterContext(patch.object(Runtime, "review_ali_screenshot", return_value=evidence(), create=True))

    def update(self, rid, kind, fields):
        self.rows[rid, kind]["fields"].update(fields)
        return True, {}

    def setup_task(self, work, token="proof", *, ended=False, suffix=""):
        kind = ALI_CONFIRMATION_TYPES[work]
        rid = "recFixture" + work + suffix
        mapping = get_field_config(kind)
        now = dt.datetime.now(dt.timezone.utc)
        fields = {mapping["title"]: case_title(work), mapping["status"]: "结束" if ended else "开始",
                  mapping.get("actual_start") or mapping["start_time"]: int(now.timestamp() * 1000) - 100000,
                  "楼栋": ["E楼"], "阿里确认截图": [{"file_token": token}], "H楼确认": False,
                  "重要操作H楼确认": True}
        if work == "maintenance":
            fields["内容"] = WATER_CYCLE_CONTENT
        if ended:
            fields[mapping.get("actual_end") or mapping["end_time"]] = int(now.timestamp() * 1000)
        self.rows[rid, kind] = {"fields": fields, "record_id": rid}
        payload = dict(target_record_id=rid, work_type=work, title=case_title(work), building_codes=["E"],
                       notice_type=kind, ali_confirmation_file_tokens=[token], operation_id=rid)
        if work == "maintenance":
            payload["content"] = WATER_CYCLE_CONTENT
        task = self.runtime._track_change_confirmation_payload(payload)
        if ended:
            self.runtime._enqueue_active_delete_for_ended_notice(payload)
        return task

    def test_all_tables_use_correct_fields_and_original_record(self):
        for work, kind in ALI_CONFIRMATION_TYPES.items():
            with self.subTest(work=work):
                self.model.return_value = evidence(work)
                task = self.setup_task(work, "proof-" + work)
                rid = task["target_record_id"]
                result = self.runtime._process_change_confirmation_task(task)
                self.assertEqual(result["state"], "confirmed", result)
                self.assertEqual(result["confirmation_method"], "ai")
                self.assertEqual(result["ai_review"]["status"], "approved")
                self.assertTrue(self.rows[rid, kind]["fields"]["重要操作H楼确认"])
                self.runtime._process_change_confirmation_task(task)
                self.write.assert_called_once_with(rid, kind, {"H楼确认": True})
                self.send.assert_not_called()
                self.write.reset_mock()

    def test_invalid_or_ambiguous_evidence_never_auto_checked(self):
        task = self.setup_task("change")
        for sample in (evidence(reply="收到"), evidence(reply="暂时不可以操作"), evidence(reply="可以操作？"),
                       evidence(reply="可以操作，等通知"), evidence("repair"), evidence(title=TITLE[:-3]+"..."),
                       evidence(title=TITLE.replace("E楼", "D楼")), dict(evidence(), building="D楼"),
                       dict(evidence(), decision="manual"), {"decision": "approve"}, None, []):
            self.assertFalse(ai.evaluate(task, sample)[0], sample)
        self.assertFalse(ai.evaluate({**task, "building_codes": ["D","E"]}, evidence())[0])

    def test_model_failure_and_stale_card(self):
        self.model.side_effect = TimeoutError("private upstream detail")
        task = self.setup_task("repair")
        rid, kind = task["target_record_id"], task["notice_type"]
        manual = self.runtime._process_change_confirmation_task(task)
        self.assertEqual(manual["ai_review"]["status"], "manual")
        self.assertNotIn("private", str(manual))
        self.assertEqual(self.send.call_args.args[2], server.BUILDING_OPEN_ID_MAP["H"])
        self.assertIn("work_type=repair", self.send.call_args.args[3])
        self.runtime._process_change_confirmation_task(task)
        self.send.assert_called_once()
        self.model.assert_called_once()
        self.rows[rid, kind]["fields"]["阿里确认截图"] = [{"file_token": "another"}]
        with self.assertRaisesRegex(Exception, "截图已变更"):
            self.runtime.confirm_change_confirmation(rid, actor_open_id="H", actor_name="H",
                                                      expected_fingerprint=task["screenshot_fingerprint"])
        self.write.assert_not_called()
        refreshed = self.runtime._process_change_confirmation_task(task)
        self.assertEqual(self.send.call_count, 2)
        result = self.runtime.confirm_change_confirmation(rid, actor_open_id="H", actor_name="H",
                                                          expected_fingerprint=refreshed["screenshot_fingerprint"])
        self.assertEqual(result["confirmation_method"], "manual")
        self.write.assert_called_once_with(rid, kind, {"H楼确认": True})

    def test_mismatch_during_model_review_cannot_approve(self):
        task = self.setup_task("adjust")
        def changed(_):
            fields = self.rows[task["target_record_id"], task["notice_type"]]["fields"]
            fields["名称"] = TITLE+"改"
            return evidence("adjust")
        self.model.side_effect = changed
        self.runtime._process_change_confirmation_task(task)
        self.runtime._process_change_confirmation_task(task)
        self.write.assert_not_called()
        self.send.assert_called_once()

    def test_manual_confirmation_can_finish_while_model_is_busy(self):
        task = self.setup_task("change")
        def take_over(_):
            current = self.runtime.confirm_change_confirmation(
                task["target_record_id"], actor_open_id="fixture", actor_name="H",
                expected_fingerprint=task["screenshot_fingerprint"])
            self.assertEqual(current["state"], "confirmed")
            return evidence()
        self.model.side_effect = take_over
        result = self.runtime._process_change_confirmation_task(task)
        self.assertEqual(result["confirmation_method"], "manual")
        self.write.assert_called_once()
        self.send.assert_not_called()

    def test_upload_at_end_remains_reviewable(self):
        task = self.setup_task("change", ended=True)
        result = self.runtime._process_change_confirmation_task(task)
        self.assertTrue(result["h_confirmed"])
        self.assertEqual(result["state"], "stopped")
        self.write.assert_called_once()
        self.send.assert_not_called()

    def test_confirm_receipt_is_not_written_twice_after_timeout(self):
        task = self.setup_task("change")
        def lost_response(*args):
            self.update(*args)
            raise TimeoutError
        self.write.side_effect = lost_response
        self.runtime._process_change_confirmation_task(task)
        refreshed = self.runtime._process_change_confirmation_task(task)
        self.assertTrue(refreshed["h_confirmed"])
        self.write.assert_called_once()
        self.send.assert_not_called()

    def test_cross_record_reuse_and_old_pending(self):
        first = self.setup_task("change")
        self.runtime._process_change_confirmation_task(first)
        second = self.setup_task("change", suffix="2")
        self.assertEqual(self.runtime._process_change_confirmation_task(second)["ai_review"]["status"], "manual")
        old = self.setup_task("change", token="pre-migration", suffix="3")
        old.pop("ai_pending_fingerprint")
        self.runtime._put_change_confirmation_task(old)
        self.assertEqual(self.runtime._process_change_confirmation_task(old)["ai_review"]["status"], "manual")
        self.write.assert_called_once()
        self.assertEqual(self.send.call_count, 2)

    def test_required_at_end_and_independent_of_site_photos(self):
        for work, kind in ALI_CONFIRMATION_TYPES.items():
            with self.subTest(work=work):
                handler = HANDLERS[work](kind)
                text = f"【{HEADER[work]}】状态：开始\n【名称】{case_title(work)}\n【进度】准备完成"
                if work == "maintenance":
                    text += f"\n【内容】{WATER_CYCLE_CONTENT}"
                payload = NoticePayload(text=text, buildings=["E楼"], specialty="电气",
                                        ali_confirmation_file_tokens=["new"])
                fields = handler.build_create_fields(payload)
                self.assertEqual(fields["阿里确认截图"], [{"file_token":"new"}])
                self.assertFalse(fields["H楼确认"])
                payload.text = payload.text.replace("开始", "更新")
                payload.existing_ali_confirmation_file_tokens = ["old"]
                self.assertEqual(handler.build_update_fields(payload)["阿里确认截图"],
                                 [{"file_token":"old"}, {"file_token":"new"}])
                mapping = get_field_config(kind)
                end = {mapping["status"]: "结束", mapping["title"]: case_title(work),
                       "过程现场图片": [{"file_token": "site"}]}
                if work == "maintenance":
                    self.assertFalse(_change_end_confirmation_error("", kind, end))
                    end["内容"] = WATER_CYCLE_CONTENT
                self.assertIn("阿里确认截图", _change_end_confirmation_error("", kind, end))
                self.assertFalse(_change_end_confirmation_error("", kind, {**end, "阿里确认截图": [{"file_token":"ok"}]}))
        self.assertFalse(_change_end_confirmation_error("", "维保通告", {}))

    def test_maintenance_options_and_short_followups_use_the_same_record(self):
        kind = ALI_CONFIRMATION_TYPES["maintenance"]
        original_pair = {"名称": [{"text": "E楼水质"}, {"text": "维护"}], "原因": "非计划性"}
        split_fields = {**original_pair, "内容": [{"text": "检查水质"}, {"text": "循环运行情况"}]}
        for fields in (
            {},
            original_pair,
            {**original_pair, "原因": "非计划性水质循环"},
            {**split_fields, "名称": "保养"},
            {**split_fields, "原因": "计划内"},
            {"text": "【名称】水质维护（非计划性）\n【进度】水质循环"},
        ):
            with self.subTest(fields=fields):
                self.assertFalse(requires_ali_confirmation(kind, fields))
        self.assertTrue(requires_ali_confirmation(kind, split_fields))
        self.assertTrue(requires_ali_confirmation(
            kind, {"text": f"【名称】水质维护（非计划性）\n【内容】{WATER_CYCLE_CONTENT}"}
        ))
        self.assertFalse(requires_ali_confirmation(
            kind, {"title": "非计划性"}, previous_fields={"名称": "水质维护"}
        ))
        self.assertTrue(requires_ali_confirmation(
            kind, {"progress": "已处理完毕"}, previous_fields=split_fields
        ))
        self.assertTrue(requires_ali_confirmation(
            kind, {"title": "水质维护", "reason": ""}, previous_fields={"原因": "非计划性", "内容": WATER_CYCLE_CONTENT}
        ))
        fields = {"维保状态": "结束", "进度": "已处理完毕", "过程现场图片": [{"file_token": "site"}]}
        target = {"record_id": "recWater", "fields": split_fields}
        with patch.object(feishu_service, "query_record_by_id", side_effect=AssertionError("reuse locked target")):
            self.assertIn("必须上传", _change_end_confirmation_error("recWater", kind, fields, locked_target=target))
            target["fields"]["阿里确认截图"] = [{"file_token": "ali"}]
            self.assertFalse(_change_end_confirmation_error("recWater", kind, fields, locked_target=target))
        self.assertFalse(_change_end_confirmation_error("", kind, fields))

    def test_ordinary_maintenance_never_accepts_an_ali_attachment(self):
        kind = ALI_CONFIRMATION_TYPES["maintenance"]
        row = {"record_id": "recOrdinary", "fields": {"名称": "E楼水质维护", "维保状态": "开始", "楼栋": ["E楼"]}}
        self.rows["recOrdinary", kind] = row
        self.assertEqual(self.runtime._track_change_confirmation_payload({
            "work_type": "maintenance", "notice_type": kind, "target_record_id": "recOrdinary",
            "title": row["fields"]["名称"], "ali_confirmation_file_tokens": ["forged"],
        }), {})
        with self.assertRaisesRegex(server.PortalConflictError, "非计划性"):
            self.runtime.upload_change_confirmation_screenshot(
                "recOrdinary", upload_id="forged", work_type="maintenance",
                actor_open_id="e", actor_name="隔离用户", allowed_scopes=["E"], privileged=False,
            )
        self.write.assert_not_called()
        self.send.assert_not_called()

    def test_qt_proof_and_site_and_notice_uploads_stay_separate(self):
        from upload_event_module.ui.main_window_workflow import MainWindowWorkflowMixin
        from upload_event_module.ui.dialogs import ScreenshotConfirmDialog
        from PyQt6.QtWidgets import QApplication
        from PyQt6.QtGui import QImage
        app = QApplication.instance() or QApplication([])
        dialog = ScreenshotConfirmDialog(theme="dark")
        def cleanup():
            dialog.close()
            dialog.deleteLater()
            app.processEvents()
        self.addCleanup(cleanup)
        store = self.runtime.state_store
        def stage(content, **kwargs):
            return store.put_notice_upload_attachment(open_id="qt-local", content=content, **kwargs)
        client = MainWindowWorkflowMixin()
        client.lan_template_portal_controller = SimpleNamespace(execute_qt_notice_upload=Mock(), upload_notice_attachment=stage)
        client._submit_prepared_qt_notice = Mock(return_value=True)
        image = QImage(20, 20, QImage.Format.Format_RGB32)
        image.fill(0xffffff)
        png = dialog._qimage_to_bytes(image)
        self.enterContext(patch.object(self.runtime, "_enqueue_qt_notice_followups"))
        self.enterContext(patch.object(self.runtime, "_existing_target_for_local_upload", return_value=""))
        self.read.side_effect = None
        self.read.return_value = True, {"fields": {}, "record_version": "v1"}
        self.enterContext(patch.object(server, "upload_media_to_feishu",
            side_effect=lambda blob, **kw: (True, "proof" if blob == png else blob.decode())))
        created = self.enterContext(patch.object(server, "create_bitable_record_by_payload",
            side_effect=lambda kind, payload: (True, "recQt" + payload.operation_id[:8] if payload.operation_id else "recQt" + str(len(kind)))))
        for work, kind in ALI_CONFIRMATION_TYPES.items():
            with self.subTest(work=work):
                row = {"notice_type": kind, "work_type": work, "active_item_id": "active-"+work,
                       "record_id": "local-"+work, "buildings": ["E楼"], "specialty": "电气",
                       "text": f"【{HEADER[work]}】状态：开始\n【名称】{case_title(work)}\n【进度】准备完成",
                       "operation_id": work+"-fixture-op", "_is_placeholder_record": True}
                if work == "maintenance":
                    row["text"] += f"\n【内容】{WATER_CYCLE_CONTENT}"
                dialog.set_data(row, action_type="upload")
                self.assertFalse(dialog.ali_row.isHidden())
                self.assertFalse(dialog.ali_image)
                dialog.ali_image = png
                dialog.extra_images = [(b"site", "site.png")]
                client._delegate_qt_notice_upload_to_backend(
                    data_snapshot=row, screenshot_bytes=b"notice", extra_images=dialog._submission_images(),
                    action_type="upload", response_time="2026-12-17 09:00", recover_selected=False, robot_group_choice="skip")
                command = client._submit_prepared_qt_notice.call_args.kwargs["request_payload"]
                self.assertNotIn("image_bytes", str(command))
                result = self.runtime.execute_local_notice_upload(command)
                self.assertTrue(result.get("ok"), result)
                payload = created.call_args.args[1]
                if work in ("repair", "change", "maintenance"):
                    self.assertEqual(payload.file_tokens, ["notice"])
                    self.assertEqual(payload.extra_file_tokens, ["site"])
                else:
                    # These two tables share a single general attachment field.
                    self.assertEqual(payload.file_tokens, ["notice", "site"])
                    self.assertFalse(payload.extra_file_tokens)
                self.assertEqual(payload.ali_confirmation_file_tokens, ["proof"])
                self.assertEqual(self.runtime.state_store.get_document(server.CHANGE_CONFIRMATION_NAMESPACE,
                    result["real_record_id"])["work_type"], work)
        for title in ("水质维护", "非计划性常规维护"):
            dialog.set_data({"notice_type": "维保通告", "text": f"【维保通告】状态：开始\n【名称】{title}"},
                            action_type="upload")
            self.assertTrue(dialog.ali_row.isHidden())
            self.assertEqual(dialog._submission_images(), [])
        dialog.set_data({
            "notice_type": "维保通告", "target_record_id": "recOldRule", "ali_confirmation_required": True,
            "text": f"【名称】{case_title('maintenance')}\n【原因】水质循环\n【内容】检查设备",
        }, action_type="update")
        self.assertTrue(dialog.ali_row.isHidden())
        dialog.set_data({"notice_type":"事件通告", "text":"【事件通告】状态：开始"}, action_type="upload")
        self.assertTrue(dialog.ali_row.isHidden())
        self.assertEqual(dialog._submission_images(), [])
        app.processEvents()

    def test_standalone_upload_verifies_target_and_only_queues_review(self):
        for work, kind in ALI_CONFIRMATION_TYPES.items():
            with self.subTest(work=work):
                task = self.setup_task(work)
                rid = task["target_record_id"]
                self.rows[rid, kind]["fields"]["阿里确认截图"] = []
                receipt = self.runtime.state_store.put_notice_upload_attachment(
                    open_id="fixture", file_name="proof.png", mime_type="image/png", content=work.encode())
                with patch.object(server, "upload_media_to_feishu", return_value=(True, work+"-proof")):
                    result = self.runtime.upload_change_confirmation_screenshot(
                        rid, upload_id=receipt["upload_id"], actor_open_id="fixture", actor_name="test",
                        allowed_scopes=["E"], privileged=False)
                self.assertEqual(result["state"], "awaiting_confirmation")
                self.assertEqual(result["ai_pending_fingerprint"], result["screenshot_fingerprint"])
                self.write.assert_called_with(rid, kind, {"阿里确认截图":[{"file_token":work+"-proof"}], "H楼确认":False})
                self.model.assert_not_called()
                self.send.assert_not_called()
                with self.assertRaisesRegex(Exception, "无权"):
                    self.runtime.delete_change_confirmation_screenshot(rid, file_token=work+"-proof",
                        actor_open_id="fixture", actor_name="test", allowed_scopes=["A"], privileged=False)

class SharedModelTests(unittest.TestCase):
    def setUp(self):
        from openclaw_service.assistant import lighthouse_ali_review as worker
        from openclaw_service.assistant.lighthouse_ai import CustomModel
        self.worker = worker
        self.client = Mock()
        self.settings = {"enabled": True, "image_input_default_version": 1,
                         "active_model_id": "current", "models": [
                         {"id": "current", "name": "shared", "model": "WanWu/Deepseek-Auto",
                          "endpoint": "https://example.invalid/v1/chat/completions",
                          "key_cipher": "fixture", "image_input": False}]}
        store = Mock()
        store.get_document.side_effect = lambda ns, key: copy.deepcopy(self.settings) if key == "model" else None
        self.model = CustomModel(store, client=self.client, unprotect=lambda _: "fixture")
        self.upload = ai._image(screenshot("proof"))
        self.words = [(word, .93) for word in (
            "EA118-设施-测试员", "09:07", "世纪互联-E楼-13900000001:", "【变更通告】状态：开始",
            "【名称】" + TITLE, "@世纪互联-E楼-13900000001", "可以操作", "收到", "回复")]
        self.reader = self.enterContext(patch.object(worker, "_read_text", side_effect=lambda _: worker._redacted_text(self.words)))
        self.answer = dict(evidence(), single=True, clear=True, facility_reply=True,
                           same_account=True, unconditional=True)
        self.set_response(json.dumps(self.answer, ensure_ascii=False))

    def set_response(self, raw):
        self.client.request_json.return_value = {"choices": [{"finish_reason":"stop", "message":{"content":raw}}]}

    def test_default_model_receives_minimal_anonymous_text_and_must_approve(self):
        self.assertEqual(self.worker.inspect_screenshot(self.model, self.upload), evidence())
        request = self.client.request_json.call_args.kwargs["json_payload"]
        self.assertEqual(request["model"], "WanWu/Deepseek-Auto")
        self.assertIn("可以操作", str(request["messages"]))
        self.assertNotIn("13900000001", str(request))
        self.assertNotIn("测试员", str(request))
        self.assertNotIn("base64", str(request))
        self.assertNotIn("tools", request)
        for key, value in (("decision", "manual"), ("single", 1), ("clear", "true"), ("same_account", False),
                           ("facility_reply", False), ("unconditional", False), ("title", TITLE+"改"), ("reply", "同意操作")):
            self.set_response(json.dumps({**self.answer, key:value}, ensure_ascii=False))
            self.assertEqual(self.worker.inspect_screenshot(self.model, self.upload)["decision"], "manual")
        for malformed in ("可以", "{}", '{"decision":"manual","decision":"approve"}'):
            self.set_response(malformed)
            self.assertEqual(self.worker.inspect_screenshot(self.model, self.upload)["decision"], "manual")

    def test_manual_for_ambiguous_or_low_quality_text_and_disabled_shared_model(self):
        for words in (self.words * 2, self.words[1:], self.words[:6]+[("可以操作", .48)],
                      self.words[:5]+[("@世纪互联-E楼-13900000002", .98)]+self.words[6:],
                      self.words[:6]+[("不能操作", .95)], []):
            self.reader.side_effect = lambda _, values=words: self.worker._redacted_text(values)
            self.assertEqual(self.worker.inspect_screenshot(self.model, self.upload)["decision"], "manual")
        self.settings["enabled"] = False
        self.reader.side_effect = lambda _: self.worker._redacted_text(self.words)
        self.assertEqual(self.worker.inspect_screenshot(self.model, self.upload)["decision"], "manual")
        self.client.request_json.assert_not_called()

    def test_vision_uses_only_configured_shared_model_and_never_supplies_expected_title(self):
        self.settings["models"][0].update(model="fixture-vision", image_input=True)
        self.assertEqual(self.worker.inspect_screenshot(self.model, self.upload), evidence())
        self.reader.assert_not_called()
        request = self.client.request_json.call_args.kwargs["json_payload"]
        self.assertEqual(request["model"], "fixture-vision")
        self.assertEqual(request["messages"][1]["content"][1]["image_url"]["url"], self.upload["data_url"])
        self.assertNotIn(TITLE, str(request))

    def test_resident_route_requires_loopback_auth_and_current_lease(self):
        import asyncio
        import httpx
        from openclaw_service import server as resident
        from openclaw_service.assistant import routes
        host = SimpleNamespace(manager=SimpleNamespace(), store=self.model.store, portal_bridge=Mock(),
                               key="isolated", instance="fixture", closing=False,
                               lease={"id":"lease","pid":10,"process_stamp":"stamp"})
        host.current_lease = lambda payload: resident.Host.current_lease(host, payload)
        endpoint = "/review-ali-screenshot"
        async def run():
            app = resident.build_app(host)
            transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 9001))
            async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as http:
                payload = {"instance":"fixture","lease":"lease","image":self.upload}
                headers = {"Authorization":"Bearer isolated"}
                self.assertEqual((await http.post(endpoint, json=payload)).status_code, 403)
                self.assertEqual((await http.post(endpoint, headers=headers, json={**payload,"lease":"stale"})).status_code,409)
                self.assertEqual((await http.post(endpoint, headers=headers, json={**payload,"image":{"data_url":"https://example.invalid"}})).json()["data"]["decision"],"manual")
                self.client.request_json.assert_not_called()
                response = await http.post(endpoint, headers=headers, json=payload)
                self.assertEqual(response.json(), {"ok":True,"data":evidence()})
                self.client.request_json.assert_called_once()
                self.set_response(json.dumps({'specialty':'暖通','confidence':0.97,'evidence':'冷水机组'}))
                path='/classify-event-specialty'
                event={'instance':'fixture','lease':'lease','material':'冷水机组故障'}
                self.assertEqual((await http.post(path,json=event)).status_code,403)
                self.assertEqual((await http.post(path,headers=headers,json={**event,'lease':'old'})).status_code,409)
                self.assertEqual((await http.post(path,headers=headers,json=event)).json(),{'ok':True,'data':'暖通'})
                self.assertEqual(self.client.request_json.call_count,2)
        with patch.object(resident,"process_stamp",return_value="stamp"), patch.object(
                routes,"LighthouseAssistant",return_value=SimpleNamespace(model=self.model)):
            asyncio.run(run())
