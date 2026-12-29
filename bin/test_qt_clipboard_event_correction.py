"""Qt clipboard -> local HTTP -> Qt confirmation -> delivery/archive, without external I/O."""
import importlib
import os
import socket
import sys
import unittest
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from PyQt6.QtCore import QTimer
from PyQt6.QtWidgets import QApplication, QMessageBox, QWidget
from fastapi.testclient import TestClient
import test_qt_event_delivery as delivery_fixture
from clipflow_backend.main import FastAPIPortalController
from clipflow_backend.process_controller import BackendProcessPortalController
from lan_bitable_template_portal import portal_service
from test_active_notice_model import _ReplaceRecordIdHarness
from upload_event_module.config import EVENT_NOTICE_FIELDS
from upload_event_module.services import system_alert_webhook
from upload_event_module.services.handlers import get_notice_handler
from upload_event_module.ui.dialogs import ScreenshotConfirmDialog
from upload_event_module.ui.main_window_runtime import MainWindowRuntimeMixin
from upload_event_module.ui.main_window_ui import MainWindowUiMixin


class ClipboardWindow(_ReplaceRecordIdHarness, MainWindowRuntimeMixin, QWidget):
    def __init__(self):
        QWidget.__init__(self)
        _ReplaceRecordIdHarness.__init__(self)
        self._closing = self._pending_cache_refresh = False
        self.current_screenshot_record_id = self.cache_store = None
        self.pending_action_record_ids.clear()
        self.pending_replace_by_record_id.clear()
        self._pending_force_uploads.clear()
        self.show_message = Mock()
        for name in ("_init_deferred_dialogs", "_try_process_deferred_events", "_set_last_ui_op",
                     "_position_screenshot_dialog", "_set_delete_interaction_enabled", "_pause_clipboard_timer",
                     "_resume_clipboard_timer", "request_active_cache_save", "_notify_lan_portal_upload_result",
                     "_maybe_update_detail_dialog", "_schedule_pending_update_after_upload"):
            setattr(self, name, Mock())
        self._active_model_view_visible = lambda: True
        self._dialog_block_reason = lambda _: ""
        self._dispatch_backend_notice_upload = lambda _, task, **kwargs: task()
        self._enqueue_ui_mutation = lambda _, task: task()
        self._post_request_finished = self.on_request_finished
        self._do_move_to_history = lambda item, data, **kwargs: self._remove_active_notice_model_record(data)
        self._show_screenshot_dialog = MainWindowUiMixin._show_screenshot_dialog.__get__(self)
        self.screenshot_dialog = ScreenshotConfirmDialog()


class MultiEventClipboardCorrection(unittest.TestCase):
    def setUp(self):
        self.app = QApplication.instance() or QApplication([])
        self.assertEqual(self.app.platformName(), "offscreen", "Requires a process-private Qt clipboard")
        self.forbidden = Mock(side_effect=AssertionError("unexpected network connection"))
        connect = socket.socket.connect
        def isolated_connect(sock, address):
            # Windows asyncio creates its internal socketpair over loopback.
            if sys._getframe(1).f_code is socket.socketpair.__code__ and address[0] in ("127.0.0.1", "::1"):
                return connect(sock, address)
            return self.forbidden(address)
        self.enterContext(patch.object(socket.socket, "connect", isolated_connect))
        self.enterContext(patch.object(system_alert_webhook.config, "relay_webhook", ""))
        f = self.fixture = delivery_fixture.QtEventDeliveryTests()
        self.addCleanup(f.doCleanups)
        f.setUp()
        with patch.object(portal_service, "get_data_file_path", side_effect=lambda n: str(Path(f.directory)/n)), \
             patch.object(portal_service, "LanPortalStateStore", return_value=f.store):
            service = portal_service.MaintenancePortalService(app_token="fixture", table_id="fixture")
        self.enterContext(patch.object(f.runtime, "service", service))
        self.http = TestClient(FastAPIPortalController(host="127.0.0.1", port=18766)._build_app())
        self.addCleanup(self.http.close)
        self.window = w = ClipboardWindow()
        self.addCleanup(w.deleteLater)
        self.addCleanup(w.screenshot_dialog.deleteLater)
        w._lan_portal_state_store = f.store
        self.model = w._active_notice_model_for_list(w.list_active_event)
        self.transport = c = BackendProcessPortalController.__new__(BackendProcessPortalController)
        self.calls = []

        def request(method, path, *, payload, **kwargs):
            result = self.http.request(method, path, json=payload)
            result.raise_for_status()
            if path == "/api/qt/commands":
                self.calls.append((deepcopy(payload), result.json()["data"]))
            return result.json()

        c._request_json = request
        c._request_binary_json = lambda method, path, *, content, content_type, **kwargs: self.http.request(
            method, path, content=content, headers={"Content-Type": content_type}).json()
        w.lan_template_portal_controller = c
        self.signal_errors = []

        def protected(fn):
            def slot(*args):
                try:
                    fn(*args)
                except Exception as exc:
                    self.signal_errors.append(exc)
            return slot

        w.screenshot_dialog.upload_confirmed.connect(protected(w.on_screenshot_upload_confirmed))
        self.records, self.creates, self.writes = {}, [], []
        handler = get_notice_handler("事件通告")

        def create(_, payload):
            rid = f"recFixture{len(self.creates)+1}"
            self.creates.append(rid)
            self.records[rid] = handler.build_create_fields(payload)
            payload._clipflow_written_fields = deepcopy(self.records[rid])
            return True, rid

        def update(rid, _, payload):
            self.writes.append(rid)
            payload._clipflow_written_fields = handler.build_update_fields(payload)
            self.records[rid].update(deepcopy(payload._clipflow_written_fields))
            return True, rid

        f.create.side_effect, f.update.side_effect = create, update
        f.query.side_effect = lambda rid, _: ((True, {"record_id": rid, "fields": deepcopy(self.records[rid])})
                                               if rid in self.records else (False, "查询记录失败: 1254043 - RecordIdNotFound"))
        f.upload.side_effect = lambda *args, **kwargs: (True, f"fixtureShot{f.upload.call_count}")
        monitor_class = importlib.import_module("upload_event_module.ui.剪贴板监听测试").StableClipboardMonitor
        monitor = monitor_class.__new__(monitor_class)
        self.clip = self.app.clipboard()
        self.clip.setText("隔离剪贴板初始内容")
        monitor._safe_get_clipboard_text = self.clip.text
        monitor._init_baseline_hash()
        monitor.backend_url = "http://isolated.invalid/api/qt/local/clipboard-event"
        self.projections = []

        def post(payload):
            result = c.post_local_clipboard_event(**payload)
            projection = result["projection"]
            if projection.get("ignored"):
                recent = [f.runtime._event_match_fields(row["payload"]) for row in f.store.list_qt_active_items()]
                self.fail(f"{projection}; incoming={payload['content']}; active={recent}")
            self.assertTrue(w._apply_clipboard_projection_result(result)["ok"])
            self.projections.append(projection)
            return True

        monitor._post_backend_event = post
        listener = protected(monitor._handle_clipboard_change)
        self.clip.dataChanged.connect(listener)
        self.addCleanup(self.clip.dataChanged.disconnect, listener)

    def clipboard_step(self, building, minute, summary, status, progress):
        body = (f"【事件通告】状态：{status}\n【标题】EA118机房{building}楼I3级事件通报\n"
                f"【来源】盯屏发现\n【时间】2026年12月11日04：{minute}分\n【概述】{summary}\n【进展】{progress}")
        before = len(self.projections)
        self.clip.setText(body)
        self.app.processEvents()
        if self.signal_errors:
            raise self.signal_errors[0]
        self.assertEqual(len(self.projections), before+1)
        active = self.projections[-1]["active_item_id"]
        card = self.model.record_by_active_item_id(active)
        self.assertIn(progress, card["text"])
        return active

    def confirm(self, active, *, restore=False, later=False):
        w, f = self.window, self.fixture
        card = self.model.record_by_active_item_id(active)
        action = self.model.action_for_record(card)
        self.assertIn(action, {"upload","update","end"}, card)
        w.handle_action(card, action)
        dialog = w.screenshot_dialog
        self.assertTrue(dialog.isVisible(), w.show_message.call_args)
        self.assertEqual(dialog.data_dict["active_item_id"], active)
        dialog.screenshot_bytes = b"isolated evidence"
        dialog.selected_specialty = "暖通"
        dialog.time_input.setText(f"2026-12-11 05:{len(self.calls):02d}")
        dialog._refresh_submit_state()
        self.assertTrue(dialog.btn_confirm.isEnabled(), dialog.btn_confirm.toolTip())
        accepted = []
        native_exec = QMessageBox.exec
        def click_restore_or_cancel(box):
            accepted.append(box.windowTitle())
            caption = "暂等" if later else "确认恢复"
            button = next((b for b in box.buttons() if b.text() == caption), None)
            if restore:
                self.assertIn("重新发送", box.informativeText())
            QTimer.singleShot(0, button.click if restore and button else box.reject)
            return native_exec(box)
        count = len(self.calls)
        with patch.object(QMessageBox, "exec", click_restore_or_cancel):
            dialog.btn_confirm.click()
        if self.signal_errors:
            raise self.signal_errors[0]
        self.assertEqual(accepted, ["恢复已删除的事件记录"] if restore else [])
        if later:
            self.assertEqual(len(self.calls) - count, 1)
            self.assertIsNone(f.delivery.operation(self.calls[-1][0]["payload"]["operation_id"]))
            return
        self.assertEqual(len(self.calls)-count, 2 if restore else 1, w.show_message.call_args)
        command, reply = self.calls[-1]
        self.assertTrue(reply.get("event_delivery_pending"), reply)
        op_id = command["payload"]["operation_id"]
        self.assertEqual(self.http.post("/api/qt/commands", json=command).json()["data"]["job_id"], op_id)
        f.delivery.process_messages()
        f.delivery.process_archives()
        f.delivery.process_messages()
        f.delivery.process_archives()
        receipt = self.http.post("/api/qt/commands", json=command).json()["data"]
        self.assertEqual(receipt.get("archive_state"), "synced", (receipt,f.delivery.operation(op_id).get("error")))
        for task in f.store.list_outbox_events("qt_action"):
            event = task["payload"]
            payload = event["payload"]
            if event["kind"] == "notice_wait_result":
                w._apply_event_wait_result(payload)
                self.assertTrue(w._apply_event_wait_result(payload)["ignored"])
            elif event["kind"] in ("active_upsert", "active_delete"):
                with patch.object(w, "cache_store", SimpleNamespace(_state_store=f.store)):
                    prepared = getattr(w, "_prepare_backend_" + event["kind"])(payload)
                result = getattr(w, "_apply_backend_" + event["kind"])(prepared)
                self.assertTrue(result["ok"], result)
            f.store.mark_outbox_event(task["id"],"done")
        return receipt["real_record_id"]

    def test_ding_i2_initial_update_edit_end_project_to_qt_without_clipboard_or_send(self):
        from test_dingtalk_inbox import InboxTests
        inbox = InboxTests()
        self.addCleanup(inbox.doCleanups)
        inbox.setUp()
        window = self.window
        active = None
        for index, stage in enumerate(("新增", "更新", "更新", "结束")):
            body = inbox.text.replace("I3", "I2").replace("新增", stage).replace("已通知", f"已核查{index}")
            msg = inbox.msg(stage, (1 if index == 2 else index)*30, body)
            if index == 2:
                msg["_edits"] = [1]
            result = inbox.worker.process([msg])
            self.assertEqual(result["edited" if index == 2 else "event"], 1, result)
            for task in inbox.store.list_outbox_events("qt_action"):
                if task.get("status") == "done":
                    continue
                event = task["payload"]
                with patch.object(window,"cache_store",SimpleNamespace(_state_store=inbox.store)):
                    prepared = getattr(window,"_prepare_backend_"+event["kind"])(event["payload"])
                getattr(window,"_apply_backend_"+event["kind"])(prepared)
                inbox.store.mark_outbox_event(task["id"],"done")
            if index == 0:
                active = inbox.store.list_qt_active_items(events_only=True)[0]["active_item_id"]
            item = self.model.record_by_active_item_id(active)
            if stage == "结束":
                self.assertIsNone(item)
            else:
                self.assertEqual(item["text"], body)
                self.assertEqual(item["status"], stage)
        self.assertEqual(self.calls, [])
        self.forbidden.assert_not_called()

    def test_b221_copied_end_uses_end_action_and_bound_record(self):
        event = ("B", "56", "巡检发现B-221-HUM-01恒湿机温湿度显示异常")
        active = self.clipboard_step(*event, "新增", "已通知工程师")
        rid = self.confirm(active)
        other = self.clipboard_step("D", "46", "其他事件", "新增", "排查中")
        for status, progress, label, action in (
            ("更新", "排查结束，继续观察", "更新", "update"),
            ("结\u200b束；", "探头故障，后续转检修处理", "结束", "end"),
        ):
            self.assertEqual(self.clipboard_step(*event, status, progress), active)
            card = self.model.record_by_active_item_id(active)
            self.assertEqual(self.model.action_label_for_record(card), label)
            self.assertEqual(self.model.action_for_record(card), action)
            self.assertEqual(self.confirm(active), rid)
        self.assertTrue(self.records[rid][EVENT_NOTICE_FIELDS["end_time"]])
        self.assertIsNone(self.model.record_by_active_item_id(active))
        self.assertEqual(self.model.action_for_record(self.model.record_by_active_item_id(other)), "upload")
        self.assertEqual(self.creates, [rid])
        self.assertEqual(self.writes, [rid, rid])
        self.forbidden.assert_not_called()

    def test_b_building_recopy_start_then_restore_reposts_current_notice(self):
        from upload_event_module.services import feishu_service, robot_webhook

        self.enterContext(patch.object(robot_webhook.config, "group_name_event_i3", "隔离I3群"))
        self.enterContext(patch.object(robot_webhook, "_find_chat_id_by_name", return_value=("isolated-i3", "")))
        post = self.enterContext(patch.object(robot_webhook, "send_text_to_chat_id", return_value=(True, "ok")))
        self.fixture.send.side_effect = feishu_service.send_robot_message_by_payload
        event = ("B", "25", "隔离水泵告警")
        target = self.clipboard_step(*event, "新增", "正在排查")
        first_id = self.confirm(target)
        self.clipboard_step(*event, "结束", "现场初判结束")
        self.assertEqual(self.confirm(target), first_id)
        original = self.records.pop(first_id)
        self.assertEqual(self.clipboard_step(*event, "新增", "正在排查"), target)
        self.confirm(target, restore=True, later=True)
        self.fixture.delivery.process_messages()
        self.fixture.delivery.process_archives()
        self.assertEqual(self.fixture.send.call_count, 2)
        self.assertEqual(post.call_count, 2)
        self.assertEqual(self.records, {})
        new_id = self.confirm(target, restore=True)
        self.assertNotEqual(new_id, first_id)
        self.assertEqual(self.creates, [first_id, new_id])
        self.assertEqual(list(self.records), [new_id])
        self.assertEqual(self.records[new_id][EVENT_NOTICE_FIELDS["response_time"]], original[EVENT_NOTICE_FIELDS["response_time"]])
        self.assertNotIn(EVENT_NOTICE_FIELDS["end_time"], self.records[new_id])
        sent = self.fixture.send.call_args_list
        self.assertEqual(len(sent), 3)
        self.assertEqual(sent[2].args[1].text, sent[0].args[1].text)
        self.assertEqual(len({call.kwargs["message_uuid"] for call in sent}), 3)
        self.assertEqual(post.call_count, 3)
        self.assertEqual(post.call_args.args, post.call_args_list[0].args)
        self.assertEqual(post.call_args.args[1], "isolated-i3")
        self.assertNotEqual(post.call_args.kwargs["message_uuid"], post.call_args_list[0].kwargs["message_uuid"])
        for status, progress, count in (("更新", "恢复后继续排查", 4), ("结束", "恢复后现场处置完毕", 5)):
            with self.subTest(status=status):
                self.assertEqual(self.clipboard_step(*event, status, progress), target)
                self.assertEqual(self.confirm(target), new_id)
                self.assertEqual(post.call_count, count)
                message, chat = post.call_args.args
                self.assertEqual(chat, "isolated-i3")
                self.assertIn(progress, message)
                self.assertEqual(self.writes[-1], new_id)
                record = self.records[new_id]
                if status == "更新":
                    self.assertTrue(record[EVENT_NOTICE_FIELDS["progress_update"]])
                    self.assertTrue(record[EVENT_NOTICE_FIELDS["progress_snapshot"]])
                    self.assertFalse(record.get(EVENT_NOTICE_FIELDS["end_time"]))
                else:
                    self.assertTrue(record[EVENT_NOTICE_FIELDS["end_time"]])
                    self.assertTrue(record[EVENT_NOTICE_FIELDS["end_snapshot"]])
        self.assertEqual(len({c.kwargs["message_uuid"] for c in post.call_args_list}), 5)
        self.assertEqual(self.creates, [first_id, new_id])
        self.assertEqual(self.writes, [first_id, new_id, new_id])
        self.assertIsNone(self.model.record_by_active_item_id(target))
        self.forbidden.assert_not_called()

    def test_b_building_correction_with_neighbouring_events(self):
        primary = ("B","25","隔离冷却泵一号告警")
        similar = ("B","25","隔离冷却泵二号告警")
        other = ("C","25",primary[2])
        target, neighbour, cross = [self.clipboard_step(*case,"新增","待核查") for case in (primary,similar,other)]
        self.assertEqual(len({target,neighbour,cross}), 3, self.model.records())
        ids = [self.confirm(active) for active in (target,neighbour,cross)]
        self.assertEqual(len(set(ids)), 3)
        fields = EVENT_NOTICE_FIELDS
        for rid, (building, _, summary) in zip(ids, (primary, similar, other), strict=True):
            self.assertEqual(self.records[rid][fields["alarm_desc"]], summary)
            self.assertIn(building+"楼", self.records[rid][fields["building"]])
        unchanged = {rid:deepcopy(self.records[rid]) for rid in ids[1:]}
        for status, progress in (("更新","正在检修"),("结束","初判结束")):
            self.assertEqual(self.clipboard_step(*primary,status,progress),target)
            self.assertEqual(self.confirm(target), ids[0])
        old = self.records.pop(ids[0])
        self.assertTrue(old[fields["end_time"]])
        self.assertIsNone(self.model.record_by_active_item_id(target))
        ambiguous_body = self.projections[-1]["item"]["payload"]["text"].replace("状态：结束","状态：更新").replace(primary[2],"设备告警待核查")
        before = deepcopy(self.fixture.store.list_qt_active_items())
        ambiguous = self.transport.post_local_clipboard_event(ambiguous_body)
        self.assertTrue(ambiguous["projection"].get("ignored"), "同分钟两台设备均可能对应，不应猜测剩余的在办卡片")
        self.assertEqual(self.fixture.store.list_qt_active_items(), before)
        self.assertEqual(self.clipboard_step(*primary,"更新","更正：继续观察"),target)
        replacement = self.confirm(target,restore=True)
        self.assertNotIn(replacement,ids)
        self.assertEqual(self.model.record_by_active_item_id(target)["target_record_id"],replacement)
        self.assertEqual([self.model.record_by_active_item_id(a)["target_record_id"] for a in (neighbour,cross)],ids[1:])
        for key in ("occurrence_time","response_time","response_snapshot"):
            self.assertEqual(self.records[replacement][fields[key]], old[fields[key]])
        self.assertNotIn(fields["end_time"],self.records[replacement])
        self.assertNotIn(fields["end_snapshot"], self.records[replacement])
        self.assertEqual(self.records[replacement][fields["progress_snapshot"]][:-1],
                         old[fields["progress_snapshot"]])
        self.assertEqual(self.clipboard_step(*primary,"结束","最终处置完毕"),target)
        self.assertEqual(self.confirm(target), replacement)
        self.assertTrue(self.records[replacement][fields["end_time"]])
        self.assertEqual(self.writes, [ids[0],ids[0],replacement])
        self.assertEqual(self.creates, [*ids,replacement])
        self.assertEqual({rid:self.records[rid] for rid in ids[1:]}, unchanged)
        self.assertEqual({r["active_item_id"] for r in self.model.records()}, {neighbour,cross})
        sent = self.fixture.send.call_args_list
        self.assertEqual(self.fixture.send.call_count, 7)
        self.assertEqual([c.args[1].text for c in sent],
                         [p["item"]["payload"]["text"] for p in self.projections])
        self.assertEqual(len({c.kwargs["message_uuid"] for c in sent}),7)
        self.forbidden.assert_not_called()
