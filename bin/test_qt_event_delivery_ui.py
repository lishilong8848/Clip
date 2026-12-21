"""Qt delivery receipts with a local card, mocked transport and no live backend."""
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
sys.path.insert(0, str(Path(__file__).resolve().parent))

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QApplication, QListWidgetItem
from clipflow_backend.process_controller import BackendProcessPortalController
from test_active_notice_model import _ReplaceRecordIdHarness
from upload_event_module.ui.active_notice_model import ActiveNoticeModel
from upload_event_module.ui.display_state import persistent_active_item_data
from upload_event_module.ui.main_window_ui import MainWindowUiMixin


class QtEventDeliveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = QApplication.instance() or QApplication([])

    def setUp(self):
        self.window = w = _ReplaceRecordIdHarness()
        self.local = "local_event_card"
        self.op = "qt_notice:fixture-start"
        self.data = {"notice_type": "事件通告", "text": "【事件通告】状态：开始\n【标题】隔离事件",
                     "active_item_id": "fixture-active", "record_id": self.local,
                     "_is_placeholder_record": True, "_has_unuploaded_changes": True,
                     "_upload_operation_id": self.op}
        self.card = QListWidgetItem()
        w.list_active_event.addItem(self.card)
        self.write(self.data)
        w.list_active_event.itemChanged.connect(lambda _: w._active_notice_store().invalidate())
        w._closing = False
        w.cache_store = None
        w.current_screenshot_record_id = None
        w.pending_action_record_ids = {self.local}
        w.pending_replace_by_record_id.clear()
        w._set_last_ui_op = w._try_process_deferred_events = w.request_active_cache_save = Mock()
        w._upsert_active_cache_record = Mock(return_value=True)
        w.show_message = Mock()
        w._do_move_to_history = Mock()
        w._emit_system_alert = Mock()
        w._schedule_pending_update_after_upload = Mock()
        w._notify_lan_portal_upload_result = Mock()
        w._enqueue_ui_mutation = lambda _, callback: callback()
        w._post_request_finished = w.on_request_finished
        w.lan_template_portal_controller = self.client = Mock()
        self.errors = self.enterContext(patch("upload_event_module.ui.main_window_workflow.log_error"))
        self.addCleanup(self.errors.assert_not_called)

    def read(self):
        return self.card.data(Qt.ItemDataRole.UserRole)

    def write(self, data):
        self.card.setData(Qt.ItemDataRole.UserRole, dict(data))

    def pending(self):
        return dict(queued=True, event_delivery_pending=True, job_id=self.op,
                    event_wait_attempt=0, record_id=self.local, message="正在发送事件群消息")

    def final(self, **changes):
        return {"qt_event_delivery": True, "ok": True, "robot_sent": True,
                "remote_written": False, "archive_state": "pending", "record_id": self.local,
                "real_record_id": "", "message": "群消息已发送，多维表后台同步", **changes}

    def submit(self, reply, action="upload"):
        self.client.execute_qt_notice_upload.return_value = reply
        self.window._delegate_qt_notice_upload_to_backend(data_snapshot=self.data,
            screenshot_bytes=None, extra_images=[], action_type=action,
            response_time="", recover_selected=False, robot_group_choice="auto")

    def deliver(self, result, action="upload"):
        command = dict(operation_id=self.op, action_type=action, data_dict=self.data)
        return self.window._apply_event_wait_result(dict(job_id=self.op, attempt=0, command=command, result=result))

    def test_group_receipt_releases_card_and_keeps_local_identity(self):
        self.submit(self.pending())
        self.assertEqual(ActiveNoticeModel.action_label_for_record(self.read()), "正在发送事件群消息")
        self.assertEqual(ActiveNoticeModel.action_for_record(self.read()), "")
        self.deliver(self.final())
        record = self.read()
        self.assertEqual(record["record_id"], self.local)
        self.assertFalse(record.get("target_record_id"))
        self.assertTrue(record["_is_placeholder_record"])
        self.assertEqual(ActiveNoticeModel.action_label_for_record(record), "群消息已发送")
        self.assertNotIn("_event_wait_job_id", record)
        self.assertNotIn(self.local, self.window.pending_action_record_ids)
        self.assertEqual(ActiveNoticeModel.action_for_record({**record, "_has_unuploaded_changes":True}), "update")
        self.assertTrue(self.deliver(self.final())["ignored"])

    def test_delete_waits_for_archive_without_removing_the_sent_card(self):
        self.submit(self.pending())
        for label in ("pending", "sent"):
            if label == "sent":
                self.deliver(self.final())
            self.window._delete_active_item(self.read())
            self.assertIn("归档", self.window.show_message.call_args.args[0])
            self.assertEqual(self.window.list_active_event.count(),1)
            self.client.submit_qt_command.assert_not_called()

    def test_old_ack_and_receipt_do_not_claim_a_recreated_clipboard_card(self):
        self.write({**self.data,"_upload_operation_id":"","origin":"clipboard_recreated_after_delete"})
        self.window._mark_event_delivery_pending(self.op,self.local,"旧任务")
        self.assertFalse(self.read().get("_event_delivery_pending"))
        self.assertTrue(self.deliver(self.final())["ignored"])
        self.assertFalse(self.read().get("_event_delivery_sent"))

    def test_delete_callback_preserves_recreated_card_with_reused_active_id(self):
        from test_qt_shell_backend_events import _ImmediateDeleteHarness
        w = _ImmediateDeleteHarness(remote_deleted=True)
        old = {**self.data, "_is_placeholder_record":False, "record_id":"recOld", "target_record_id":"recOld"}
        self.write(old)
        w._find_active_item_by_active_item_id = Mock(return_value=(self.window.list_active_event,self.card))
        w._is_valid_list_item = Mock(return_value=True)
        w._remove_active_item_widget_only = Mock()
        w._delete_active_item(old)
        self.assertTrue(w.backend_started.wait(1))
        self.write({**self.data, "origin":"clipboard_recreated_after_delete"})
        w.backend_release.set()
        self.assertTrue(w.backend_finished.wait(1))
        w._remove_active_item_widget_only.assert_not_called()
        self.assertEqual(w.cache_delete_count,0)

    def test_recreated_draft_delete_ack_removes_only_the_confirmed_projection(self):
        from test_qt_shell_backend_events import _ImmediateDeleteHarness

        old = {**self.data, "origin": "clipboard_recreated_after_delete", "_upload_operation_id": ""}
        for name, replacement in (
            ("same draft", None),
            ("newly copied draft", {**old, "text": old["text"] + "（重新复制）"}),
            ("newly uploaded event", {**old, "record_id": "recNext", "target_record_id": "recNext",
                                     "_is_placeholder_record": False}),
        ):
            with self.subTest(name=name):
                self.write(old)
                w = _ImmediateDeleteHarness(remote_deleted=False)
                w._find_active_item_by_active_item_id = Mock(return_value=(self.window.list_active_event, self.card))
                w._is_valid_list_item = Mock(return_value=True)
                w._remove_active_item_widget_only = Mock()
                def submit(data):
                    w.backend_started.set()
                    self.assertTrue(w.backend_release.wait(2))
                    return True, "", {"remote_deleted": False, "local_only_removed": True,
                                      "recreated_draft_removed": True}
                w._submit_delete_active_item_to_backend = submit
                w._delete_active_item(old)
                self.assertTrue(w.backend_started.wait(2))
                if replacement is not None:
                    self.write(replacement)
                w.backend_release.set()
                self.assertTrue(w.backend_finished.wait(2))
                self.assertEqual(w.cache_delete_count, 0)
                self.assertEqual(w._remove_active_item_widget_only.call_count, int(replacement is None))

    def test_receipt_before_ack_and_replayed_http_final_finish_end_once(self):
        self.deliver(self.final(name="结束"), "end")
        self.window._do_move_to_history.assert_called_once()
        self.submit(self.pending(), "end")
        self.submit(self.final(name="结束"), "end")
        self.window._do_move_to_history.assert_called_once()
        self.assertNotIn("_event_wait_job_id", self.read())

    def test_reopened_card_polls_original_id_and_can_retry_failed_end(self):
        self.submit(self.pending(), "end")
        self.write(persistent_active_item_data({**self.read(), "text":"【事件通告】状态：结束\n【标题】隔离事件"}))
        self.window.pending_action_record_ids.clear()
        self.client.get_qt_notice_operation.return_value = {"operation_type":"end", "status":"failed", "result":{
            "qt_event_delivery":True, "qt_result":self.final(ok=False, name="结束", robot_sent=False, message="隔离失败")}}
        with patch("upload_event_module.ui.main_window_records.threading.Thread",
                   side_effect=lambda *,target,**_: Mock(start=target)):
            self.window._recover_stale_upload_states()
        self.client.get_qt_notice_operation.assert_called_once_with(self.op)
        self.window._do_move_to_history.assert_not_called()
        self.assertFalse(self.read().get("_event_delivery_pending"))
        self.assertEqual(ActiveNoticeModel.action_for_record(self.read()), "end")
        self.client.execute_qt_notice_upload.assert_called_once()

    def test_queued_end_dispatches_after_start_without_remote_id(self):
        self.submit(self.pending())
        end = {**self.read(), "text":"【事件通告】状态：结束\n【标题】隔离事件",
               "_queued_after_upload":True,"_queued_upload_requested":False,"_queued_action":"end"}
        self.write(end)
        self.window._resolve_upload_fields_from_cache = Mock(return_value={"buildings":["A楼"]})
        self.deliver(self.final())
        self.window._dialog_block_reason = Mock(return_value="")
        self.window._show_screenshot_dialog = Mock()
        self.window.handle_action(self.read(), "end")
        self.window._show_screenshot_dialog.assert_called_once()
        self.assertFalse(self.window.pending_action_record_ids)
        self.assertTrue(self.window._queue_confirmed_upload_if_busy(
            end, screenshot_bytes=b"end", action_type="end", response_time="",
            buildings=["A楼"], extra_images=[], specialty="电气", change_level="",
            event_level="I3", event_source="BMS", recover_selected=False, robot_group_choice="auto",
        ))
        self.window.do_feishu_upload = Mock()
        self.window._dispatch_pending_update(self.local, "")
        self.window.do_feishu_upload.assert_called_once()
        payload, _, action = self.window.do_feishu_upload.call_args.args
        self.assertEqual(action, "end")
        self.assertEqual(payload["record_id"], self.local)
        self.assertFalse(payload.get("target_record_id"))
        self.assertNotEqual(payload["_upload_operation_id"], self.op)
        self.assertNotIn("_event_wait_job_id", payload)
        self.assertNotIn("_event_delivery_pending", payload)

    def test_failed_predecessor_holds_confirmed_end_for_retry(self):
        self.submit(self.pending())
        end = {**self.read(), "text": self.data["text"].replace("开始", "结束")}
        self.window.pending_update_after_upload[self.local] = {"data": end, "action_type": "end"}
        self.deliver(self.final(ok=False, robot_sent=False))
        self.window.do_feishu_upload = Mock()
        self.window._dispatch_pending_update(self.local, "")
        self.window.do_feishu_upload.assert_not_called()
        self.assertTrue(self.window.pending_update_after_upload[self.local]["waiting_for_retry"])
        self.assertEqual(ActiveNoticeModel.action_for_record(self.read()), "upload")
        self.op = "qt_notice:fixture-start-retry"
        self.write({**self.read(), "_upload_operation_id": self.op})
        self.deliver(self.final())
        self.window._dispatch_pending_update(self.local, "")
        self.assertEqual(self.window.do_feishu_upload.call_args.args[2], "end")

    def test_two_confirmed_updates_and_end_keep_their_own_text_screenshot_and_receipt(self):
        w = self.window
        w._pending_cache_refresh = False
        w._try_process_pending_force_uploads = Mock()
        w._resolve_upload_fields_from_cache = Mock(return_value={"buildings": ["A楼"], "level": "I3"})
        w._set_delete_interaction_enabled = w._resume_clipboard_timer = Mock()
        w._apply_cache_to_item = w._schedule_record_binding_validation = w._schedule_active_route_reconcile = Mock()
        w._dispatch_backend_notice_upload = lambda _, task, **kwargs: task()
        w._upload_qt_notice_attachment = Mock(side_effect=lambda _, raw, __: {"upload_id": raw.decode()})

        def backend(command):
            return {**self.pending(), "job_id": command["operation_id"]}

        self.submit(self.pending())
        self.client.execute_qt_notice_upload.side_effect = backend
        queued = [
            ("update", "更新", "第二条更新", b"update-2"),
            ("update", "更新", "第三条更新", b"update-3"),
            ("end", "结束", "确认结束", b"end"),
        ]
        w._dialog_block_reason = Mock(return_value="")
        w._show_screenshot_dialog = Mock()
        for action, status, content, screenshot in queued:
            text = self.data["text"].replace("状态：开始", "状态：" + status) + "\n【进展】" + content
            self.assertTrue(w._queue_pending_content(self.local, text, status, active_item_id=self.data["active_item_id"]))
            w.handle_action(self.read(), action)
            w._show_screenshot_dialog.assert_called_with(self.read(), action)
            w.do_feishu_upload(self.read(), screenshot, action)
            self.assertEqual(self.client.execute_qt_notice_upload.call_count, 1)

        self.deliver(self.final())
        for index, (action, _, content, screenshot) in enumerate(queued, 2):
            w._dispatch_pending_update(self.local, "")
            command = self.client.execute_qt_notice_upload.call_args.args[0]
            op = command["operation_id"]
            self.assertEqual(self.client.execute_qt_notice_upload.call_count, index)
            self.assertEqual(command["action_type"], action)
            self.assertTrue(command["data_dict"]["text"].endswith(content))
            self.assertEqual(command["screenshot_upload_id"], screenshot.decode())
            self.assertEqual(self.read()["_event_wait_job_id"], op)
            self.assertIn("确认结束", self.read()["text"])
            self.assertEqual(w._apply_event_wait_result({
                "job_id": op, "attempt": 0, "command": command, "result": self.final(
                    name="结束" if action == "end" else "更新"),
            }), {"ok": True})
        w._do_move_to_history.assert_called_once()
        self.assertEqual(w.pending_update_after_upload, {})

    def test_recovered_response_uses_authoritative_receipt(self):
        command = {"data_dict":self.data}
        recover = BackendProcessPortalController._recover_qt_notice_upload_result
        for status,terminal in [("executing",None),("completed",self.final()),
                                ("failed",self.final(ok=False,robot_sent=False))]:
            with self.subTest(status=status):
                self.client.get_qt_notice_operation.return_value = {"status":status, "result":{
                    "qt_event_delivery":True,"qt_result":terminal}}
                self.assertEqual(recover(self.client,command,action_type="end",operation_id=self.op),
                                 terminal or self.pending())
        self.client.execute_qt_notice_upload.assert_not_called()

    def test_preflight_failure_is_immediately_actionable(self):
        self.submit({"ok":False,"name":"上传","message":"请核对事件时间","record_id":self.local})
        self.assertFalse(self.read().get("_event_wait_job_id"))
        self.assertEqual(ActiveNoticeModel.action_for_record(self.read()), "upload")
        self.assertTrue(any("请核对事件时间" in str(call) for call in self.window.show_message.call_args_list))

    def prepare_local_retry(self):
        w = self.window
        w._active_model_view_visible = lambda: True
        model = w._active_notice_model_for_list(w.list_active_event)
        model.replace_records([self.data])
        self.card = w._active_model_item_for_row(w.list_active_event, 0)
        self.submit({"ok": False, "name": "上传", "record_id": self.local, "message": "隔离失败"})
        self.assertEqual(ActiveNoticeModel.action_label_for_record(self.read()), "失败可重试")
        w._dialog_block_reason = lambda _: ""
        w._show_screenshot_dialog = MainWindowUiMixin._show_screenshot_dialog.__get__(w)
        w.on_screenshot_cancelled = MainWindowUiMixin.on_screenshot_cancelled.__get__(w)
        w._init_deferred_dialogs = w._position_screenshot_dialog = Mock()
        w._set_delete_interaction_enabled = Mock()
        w._pause_clipboard_timer = Mock()
        w._resume_clipboard_timer = Mock()
        w._flush_pending_cache_refresh = w._try_process_pending_force_uploads = w.show = Mock()
        w.screenshot_dialog = Mock()
        w.screenshot_dialog.isVisible.return_value = False
        w.screenshot_dialog.isMinimized.return_value = False
        w.screenshot_dialog._suppress_ocr_cancel_on_hide = False
        self.client.create_qt_dialog_session.return_value = {"session_id": "fixture-dialog"}
        return w

    def test_retry_local_event_updates_model_and_reactivates_existing_dialog(self):
        w = self.prepare_local_retry()
        w.handle_action(self.read(), "upload")
        self.assertTrue(self.read().get("_upload_pending_dialog"))
        self.assertNotIn("_last_upload_error", self.read())
        self.assertEqual(ActiveNoticeModel.action_label_for_record(self.read()), "返回确认")
        cached = persistent_active_item_data(self.read())
        self.assertNotIn("_upload_operation_id", cached)
        self.assertTrue(cached["_has_unuploaded_changes"])
        operation = self.read()["_upload_operation_id"]
        w.screenshot_dialog.isVisible.return_value = True
        w.handle_action(self.read(), ActiveNoticeModel.action_for_record(self.read()))
        w.screenshot_dialog.raise_.assert_called()
        w.screenshot_dialog.set_data.assert_called_once()
        self.assertEqual(self.read()["_upload_operation_id"], operation)
        w.on_screenshot_cancelled()
        self.assertNotIn(self.local, w.pending_action_record_ids)
        self.assertFalse(self.read().get("_upload_in_progress"))
        w._resume_clipboard_timer.assert_called_once()
        self.client.execute_qt_notice_upload.assert_called_once()

    def test_failed_event_retry_recovers_orphan_marker_without_resending(self):
        w = self.prepare_local_retry()
        w.pending_action_record_ids.add(self.local)
        w.pending_action_types[self.local] = "upload"
        w.current_screenshot_record_id = self.local
        w.current_screenshot_action_type = "upload"
        w.handle_action(self.read(), "upload")
        w.screenshot_dialog.set_data.assert_called_once()
        self.assertTrue(self.read().get("_upload_pending_dialog"))
        self.client.execute_qt_notice_upload.assert_called_once()

    def test_failed_dialog_setup_releases_retry_and_clipboard(self):
        w = self.prepare_local_retry()
        w.screenshot_dialog.set_data.side_effect = ValueError("fixture")
        w.handle_action(self.read(), "upload")
        self.errors.assert_called_once_with("截图确认窗口打开失败: ValueError")
        self.errors.reset_mock()
        self.assertNotIn(self.local, w.pending_action_record_ids)
        self.assertIsNone(w.current_screenshot_record_id)
        w._resume_clipboard_timer.assert_called_once()
        w._set_delete_interaction_enabled.assert_called_with(True)
        self.assertEqual(ActiveNoticeModel.action_for_record(self.read()), "upload")
        self.client.execute_qt_notice_upload.assert_called_once()

    def test_failed_local_card_confirm_sends_once_then_waits_for_receipt(self):
        w = self.prepare_local_retry()
        w._pending_cache_refresh = False
        w._dispatch_backend_notice_upload = lambda _, task, **kwargs: task()
        w._resolve_upload_fields_from_cache = Mock(return_value={"buildings": ["B楼"], "level": "I3"})
        self.client.upload_notice_attachment.return_value = {"upload_id": "isolated-image"}
        w.handle_action(self.read(), "upload")
        data, action = w.screenshot_dialog.set_data.call_args.args
        self.op = data["_upload_operation_id"]
        self.client.execute_qt_notice_upload.return_value = self.pending()
        w.on_screenshot_upload_confirmed(data, b"fixture", action)
        command = self.client.execute_qt_notice_upload.call_args.args[0]
        self.assertEqual(command["operation_id"], self.op)
        self.assertEqual(command["screenshot_upload_id"], "isolated-image")
        self.assertEqual(ActiveNoticeModel.action_for_record(self.read()), "")
        self.assertFalse(self.read().get("_upload_pending_dialog"))
        w.handle_action(self.read(), "upload")
        self.assertEqual(self.client.execute_qt_notice_upload.call_count, 2)  # failed preflight and one retry
        w.screenshot_dialog.set_data.assert_called_once()
        self.deliver(self.final())
        self.assertEqual(ActiveNoticeModel.action_label_for_record(self.read()), "群消息已发送")
        self.assertNotIn(self.local, w.pending_action_record_ids)

    def test_retry_preserves_unverified_operation_and_ignores_another_active_card(self):
        w = self.prepare_local_retry()
        model = w._active_notice_model_for_list(w.list_active_event)
        other = {**self.data, "record_id": "local_other", "active_item_id": "another-card",
                 "_upload_operation_id": "qt_notice:other", "_upload_in_progress": True}
        model.upsert_record(other)
        w.pending_action_record_ids.update((self.local, "local_other"))
        self.write({**self.read(), "_remote_written_pending_verification": True,
                    "_upload_operation_id": self.op, "_remote_written_retry_action": "upload"})
        w.handle_action(self.read(), "update")
        data, action = w.screenshot_dialog.set_data.call_args.args
        self.assertEqual((data["_upload_operation_id"], action), (self.op, "upload"))
        self.assertEqual(persistent_active_item_data(self.read())["_upload_operation_id"], self.op)
        self.assertEqual(model.record_by_active_item_id("another-card"), other)
        self.assertIn("local_other", w.pending_action_record_ids)

    def test_late_receipt_cannot_finish_a_newer_operation(self):
        self.write({**self.read(), "_upload_operation_id":"qt_notice:new", "_event_wait_job_id":"qt_notice:new"})
        self.assertTrue(self.deliver(self.final(name="结束"), "end")["ignored"])
        self.window._do_move_to_history.assert_not_called()
        self.assertEqual(self.read()["_event_wait_job_id"], "qt_notice:new")

    def test_reopen_after_group_delivery_uses_receipt_without_target_or_resend(self):
        self.submit(self.pending())
        self.write(persistent_active_item_data(self.read()))
        self.window.pending_action_record_ids.clear()
        self.client.get_qt_notice_operation.return_value = {"status":"completed","operation_type":"start",
            "result":{"qt_event_delivery":True, "qt_result":self.final()}}
        with patch("upload_event_module.ui.main_window_records.threading.Thread",
                   side_effect=lambda *,target,**_: Mock(start=target)):
            self.window._recover_stale_upload_states()
        self.assertEqual(ActiveNoticeModel.action_label_for_record(self.read()), "群消息已发送")
        self.assertFalse(self.read().get("target_record_id"))
        self.client.execute_qt_notice_upload.assert_called_once()

    def test_explicit_skip_waits_for_archive_and_binds_only_real_id(self):
        self.submit(self.pending())
        self.assertFalse(self.read().get("_event_delivery_sent"))
        self.deliver(self.final(robot_sent=False,robot_skipped=True,remote_written=True,
                               real_record_id="recFixture",archive_state="completed",message="归档成功"))
        self.assertEqual(self.read()["record_id"],"recFixture")
        self.assertFalse(self.read().get("_event_delivery_sent"))
        self.assertNotIn("_event_wait_job_id",self.read())

