import sys
import tempfile
import threading
import time
import unittest
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import test_event_remote_atomicity as fixture
from lan_bitable_template_portal import event_priority, server
from lan_bitable_template_portal.portal_service import PortalError
from lan_bitable_template_portal.qt_event_delivery import ARCHIVES, MESSAGES, OPERATIONS, QtEventDelivery
from lan_bitable_template_portal.state_store import LanPortalStateStore
from upload_event_module.config import EVENT_NOTICE_FIELDS
from upload_event_module.services.handlers import get_notice_handler


class QtEventDeliveryTests(unittest.TestCase):
    target = "rec-event-atomic"

    def setUp(self):
        self.directory = self.enterContext(tempfile.TemporaryDirectory())
        self.stack = self.enterContext(ExitStack())
        self.db = Path(self.directory) / "test.sqlite3"
        self.runtime = server.PortalRuntime
        self.store = LanPortalStateStore(self.db)
        self.stack.callback(self.store.shutdown_write_worker)
        self.stack.enter_context(patch.object(self.runtime, "state_store", self.store))
        self.stack.enter_context(patch.object(self.runtime, "local_upload_locks", {}))
        self.stack.enter_context(patch.object(self.runtime, "local_upload_created_targets", {}))
        self.delivery = QtEventDelivery(self.runtime)
        remote = self.remote = {}
        self.create = self.stack.enter_context(patch.object(server, "create_bitable_record_by_payload",
            side_effect=fixture.EventRemoteAtomicityTests._fake_create(remote)))
        self.update = self.stack.enter_context(patch.object(server, "update_bitable_record_by_payload",
            side_effect=fixture.EventRemoteAtomicityTests._fake_update(remote)))
        self.query = self.stack.enter_context(patch.object(server, "query_record_by_id",
            side_effect=fixture.EventRemoteAtomicityTests._query(remote)))
        self.upload = self.stack.enter_context(patch.object(server, "upload_media_to_feishu",
            return_value=(True, "isolation-screenshot-token")))
        self.send = self.stack.enter_context(patch.object(server, "send_robot_message_by_payload",
            return_value={"robot_sent": True, "robot_skipped": False}))
        self.stack.enter_context(patch.object(self.runtime, "_enqueue_qt_notice_followups"))

    def request(self, action, *, target=None):
        record = self.target if target is None else target
        request = fixture._request(action, operation_id="qt_notice:" + action, record_id=record)
        if record.startswith("localid"):
            request["data_dict"].pop("target_record_id", None)
            request["data_dict"]["_is_placeholder_record"] = True
        if action != "upload":
            attachment = self.store.put_notice_upload_attachment(file_name="isolated.png", content=b"local")
            request["screenshot_upload_id"] = attachment["upload_id"]
        return request

    def seed_existing(self):
        data = self.request("upload")["data_dict"]
        payload = self.runtime._prepared_to_notice_payload(data)
        payload.occurrence_date = data["time_str"]
        fields = get_notice_handler("事件通告").build_create_fields(payload)
        self.remote["fields"] = fields
        self.runtime._save_event_local_fields(self.target, fields, "seed")
        event_priority.record_result(self.store, data, "start", self.target)
        self.store.upsert_qt_active_item({**data, "target_record_id": self.target, "_is_placeholder_record": False},
                                         section="event", origin="fixture")

    def restart(self):
        self.store.shutdown_write_worker()
        self.store = LanPortalStateStore(self.db)
        self.runtime.state_store = self.store
        self.stack.callback(self.store.shutdown_write_worker)
        self.delivery = QtEventDelivery(self.runtime)

    def make_due(self, operation_id, key):
        row = self.delivery.operation(operation_id)
        row[key] = 0
        self.store.put_document(OPERATIONS, operation_id, row)
        channel = MESSAGES if key == "next_message_at" else ARCHIVES
        task = next(task for task in self.store.list_outbox_events(channel)
                    if task["payload"]["operation_id"] == operation_id)
        self.store.mark_outbox_event(task["id"], "pending", retry_at=0, count_attempt=False)

    def test_deleted_clipboard_start_gets_one_new_generation_and_record(self):
        from clipflow_backend.main import FastAPIPortalController as Controller
        from fastapi.testclient import TestClient
        from lan_bitable_template_portal import portal_service
        from lan_bitable_template_portal.qt_event_delivery import EVENTS

        # Exercise the transport failure branch even if the enclosing suite auto-acks mock deletes.
        # Every group, media, read, create, update and delete call is backed by a local fake.
        delete_call = self.stack.enter_context(patch.object(server, "delete_bitable_record",
                                                 return_value=(False, "隔离删除失败")))
        self.stack.enter_context(patch.object(server, "external_real_write_guard",
            return_value={**server.external_real_write_guard(), "mock_external":False, "real_write_allowed":False}))
        self.stack.enter_context(patch("requests.sessions.Session.request", side_effect=AssertionError("unexpected external HTTP")))
        with patch.object(portal_service,"get_data_file_path",side_effect=lambda name: str(Path(self.directory)/name)), \
             patch.object(portal_service,"LanPortalStateStore",return_value=self.store):
            service = portal_service.MaintenancePortalService(app_token="fixture", table_id="fixture")
        self.stack.enter_context(patch.object(self.runtime, "service", service))
        app = Controller(host="127.0.0.1", port=18766)._build_app()
        client = TestClient(app)
        self.addCleanup(client.close)
        def qt_command(name, payload):
            response = client.post("/api/qt/commands",json={"command":name,"payload":payload})
            self.assertEqual(response.status_code,200,response.text)
            return response.json()["data"]

        text = ("【事件通告】状态：新增\n【标题】EA118机房A楼I3级事件通报\n"
                "【来源】BMS发现\n【时间】2026-08-31 10:00\n【概述】A楼空调告警\n【进展】现场核对中")
        targets, fields = [], {}

        def create(notice_type, payload):
            target = f"recQtGeneration{len(targets)+1}"
            targets.append(target)
            fields[target] = get_notice_handler(notice_type).build_create_fields(payload)
            payload._clipflow_written_fields = dict(fields[target])
            return True, target

        def remove(rid, _):
            del fields[rid]
            return True, rid

        def project(body, operation):
            projection = Controller._project_clipboard_entry_to_active(Controller._clipboard_entry_from_content(body))
            self.assertTrue(projection["ok"], projection)
            row, = self.store.find_qt_active_items(active_item_id=projection["active_item_id"])
            return {"action_type":"upload", "operation_id":operation, "data_dict":deepcopy(row["payload"])}

        self.create.side_effect = create
        self.query.side_effect = lambda rid, nt: ((True, {"record_id":rid, "fields":fields[rid], "record_version":"v1"})
                                                   if rid in fields else (False, "RecordIdNotFound"))
        # A neighbouring unuploaded E-building notice is independently removable.
        ordinary = project(text.replace("A楼", "E楼").replace("2026-08-31 10:00", "2026-12-17 12:16:04"),
                           "qt_notice:ordinary-draft")
        ordinary_delete = qt_command("delete_active_item", {"data_dict": {
            **ordinary["data_dict"], "scope": "E", "operation_id": "qt-delete:ordinary-draft"}})
        self.assertTrue(ordinary_delete["ok"] and ordinary_delete["local_only_removed"], ordinary_delete)
        self.assertFalse(ordinary_delete["remote_deleted"])
        self.assertEqual(self.store.list_visible_qt_active_items(), [])
        delete_call.assert_not_called()
        self.send.assert_not_called()
        start = project(text, "qt_notice:first")
        foreign = TestClient(app, client=("192.0.2.5", 5000))
        self.addCleanup(foreign.close)
        for name in ("notice_upload", "delete_active_item"):
            self.assertEqual(foreign.post("/api/qt/commands",json={"command":name,"payload":start}).status_code,403)
        self.assertIsNone(self.delivery.operation(start["operation_id"]))
        self.assertTrue(qt_command("notice_upload",start)["event_delivery_pending"])
        self.delivery.process_messages()
        self.assertFalse(self.delivery.delete_active_item(start, local_only=True)["ok"])
        self.delivery.process_archives()
        self.assertEqual(targets, ["recQtGeneration1"])
        stale_draft_delete = qt_command("delete_active_item", {"data_dict": {
            **start["data_dict"], "scope": "A", "operation_id": "qt-delete:stale-draft"}})
        self.assertFalse(stale_draft_delete["ok"], stale_draft_delete)
        delete_call.assert_not_called()
        first_event = self.delivery.operation(start["operation_id"])["event_id"]
        duplicate = deepcopy(start)
        duplicate["operation_id"] = "qt_notice:not-deleted"
        duplicate["data_dict"]["text"] += "（补充）"
        duplicate["data_dict"]["origin"] = "clipboard_recreated_after_delete"
        with self.assertRaisesRegex(PortalError, "已经发送开始"):
            self.delivery.submit(duplicate)
        active = start["data_dict"]["active_item_id"]
        row, = self.store.find_qt_active_items(active_item_id=active)
        delete = {"data_dict":{**row["payload"], "scope":"A", "operation_id":"qt-delete:generation"}}
        failed = qt_command("delete_active_item",delete)
        self.assertFalse(failed["ok"],failed)
        self.assertIn("隔离删除失败",failed["message"])
        delete_call.assert_called_once_with(targets[0], "事件通告")
        with self.assertRaisesRegex(PortalError, "已经发送开始"):
            self.delivery.submit(duplicate)
        delete_call.side_effect = remove
        deleted = qt_command("delete_active_item",delete)
        self.assertTrue(deleted["ok"] and deleted["remote_deleted"], deleted)
        self.restart()
        service._state_store = self.store
        discarded = project(text, "qt_notice:unused-draft")
        self.assertEqual(discarded["data_dict"]["active_item_id"], active)
        self.assertFalse(discarded["data_dict"].get("target_record_id"))
        self.assertTrue(discarded["data_dict"]["_is_placeholder_record"])
        original_event = self.store.get_document(EVENTS, first_event)
        original_lifecycle = self.store.get_document(event_priority.NAMESPACE, targets[0])
        draft_delete = {"data_dict": {**discarded["data_dict"], "scope": "A", "operation_id": "qt-delete:unused-draft"}}
        removed_draft = qt_command("delete_active_item", draft_delete)
        self.assertTrue(removed_draft["ok"], removed_draft)
        self.assertTrue(removed_draft["recreated_draft_removed"])
        self.assertFalse(removed_draft.get("remote_deleted"), removed_draft)
        self.assertEqual(delete_call.call_count, 2)
        self.assertEqual(self.send.call_count, 1)
        self.assertEqual(self.store.list_visible_qt_active_items(), [])
        self.assertEqual(self.store.get_document(EVENTS, first_event), original_event)
        self.assertEqual(self.store.get_document(event_priority.NAMESPACE, targets[0]), original_lifecycle)
        project(text, "qt_notice:recopy-before-old-delete-retry")
        retried = qt_command("delete_active_item", draft_delete)
        self.assertTrue(retried["ok"], retried)
        self.assertEqual(retried["qt_event_id"], removed_draft["qt_event_id"])
        self.assertEqual(len(self.store.list_visible_qt_active_items()), 1)
        self.assertEqual(delete_call.call_count, 2)
        for index, body in enumerate((text.replace("现场核对中","现场调整后复核"), text)):
            request = project(body, f"qt_notice:new-{index}")
            self.assertEqual(request["data_dict"]["active_item_id"], active)
            self.assertFalse(request["data_dict"].get("target_record_id"))
            if index == 0:
                # Migrate an existing delete receipt without the new generation marker.
                old = self.store.get_document(EVENTS, first_event)
                self.assertEqual(old.pop("deleted_target"), targets[0])
                self.store.put_document(EVENTS, first_event, old)
            self.assertTrue(qt_command("notice_upload",request)["event_delivery_pending"])
            if index == 0:
                self.send.return_value = {"robot_sent":False,"last_robot_error":"隔离超时"}
                self.delivery.process_messages()
                self.assertEqual(len(targets),1)
                self.restart()
                service._state_store = self.store
                self.assertTrue(qt_command("notice_upload",request)["event_delivery_pending"])
                self.make_due(request["operation_id"],"next_message_at")
                self.send.return_value = {"robot_sent":True}
            self.delivery.process_messages()
            self.delivery.process_archives()
            result = self.delivery.submit(request)
            self.assertEqual(result["real_record_id"], f"recQtGeneration{index+2}", result)
            self.assertEqual(self.delivery.submit(start)["real_record_id"], targets[0])
            self.assertNotEqual(self.delivery.operation(request["operation_id"])["event_id"], first_event)
            with self.assertRaisesRegex(PortalError, "已经发送开始"):
                self.delivery.submit({**request,"operation_id":"qt_notice:duplicate-"+str(index)})
            if index == 0:
                self.assertFalse(qt_command("delete_active_item",delete)["ok"])
                self.assertIn(targets[-1],fields)
                row, = self.store.find_qt_active_items(active_item_id=active)
                delete = {"data_dict":{**row["payload"], "scope":"A", "operation_id":"qt-delete:second"}}
                self.assertTrue(self.delivery.delete_active_item(delete, local_only=False)["ok"])
        self.assertEqual(self.send.call_count, 4)
        message_ids = [call.kwargs["message_uuid"] for call in self.send.call_args_list]
        self.assertEqual(message_ids[1],message_ids[2])
        self.assertEqual(len(set(message_ids)),3)
        self.assertEqual(len(fields), 1)
        self.assertEqual(self.create.call_count, 3)

    def test_removing_local_display_or_ending_does_not_authorize_a_new_start(self):
        start = self.request("upload", target="localid-history-only")
        self.delivery.submit(start)
        self.delivery.process_messages()
        self.delivery.process_archives()
        active = start["data_dict"]["active_item_id"]
        self.assertTrue(self.store.delete_qt_active_item(active_item_id=active))
        new = deepcopy(start)
        new["operation_id"] = "qt_notice:recopy-history"
        new["data_dict"].update(origin="clipboard_recreated_after_delete",text=start["data_dict"]["text"]+"（补充）")
        self.store.upsert_qt_active_item(new["data_dict"],section="event",origin="clipboard",allow_revive=True)
        self.restart()
        for state in ("start","end"):
            event_priority.record_result(self.store,start["data_dict"],state,self.target)
            with self.assertRaisesRegex(PortalError,"已经发送开始"):
                self.delivery.submit(new)
        self.assertEqual(self.send.call_count,1)
        self.assertEqual(self.create.call_count,1)

    def _ended_three_messages(self):
        self.stack.enter_context(patch("requests.sessions.Session.request", side_effect=AssertionError("unexpected network")))
        def body(status):
            return (f"【事件通告】状态：{status}\n【标题】EA118机房A楼I3级事件通报\n"
                    f"【来源】盯屏发现\n【时间】2026-08-31 10:00\n【概述】A楼空调告警\n【进展】{status}")
        for i, action in enumerate(("upload", "update", "end")):
            request = self.request(action, target="localid-first" if not i else self.target)
            request["data_dict"].update(text=body(("新增","更新","结束")[i]), event_source="盯屏发现")
            request["response_time"] = f"2026-08-31 10:{5+i:02d}"
            if not i:
                request["screenshot_upload_id"] = self.store.put_notice_upload_attachment(
                    file_name="first.png", content=b"first")["upload_id"]
            self.upload.return_value = (True, f"shot-{i}")
            self.delivery.submit(request)
            self.delivery.process_messages()
            self.delivery.process_archives()
            self.assertEqual(self.delivery.operation(request["operation_id"])["archive_state"], "synced")
        self.assertTrue(self.remote["fields"][EVENT_NOTICE_FIELDS["end_time"]])
        self.upload.return_value = (True, "corrected")
        request = self.request("update")
        request["data_dict"].update(text=body("更新")+"，仍需继续观察", event_source="盯屏发现")
        request.update(operation_id="qt_notice:corrected", response_time="2026-08-31 10:10")
        return request

    def test_corrected_update_after_external_delete_restores_once_and_can_end_again(self):
        from clipflow_backend.main import FastAPIPortalController as Controller
        request = self._ended_three_messages()
        original = deepcopy(self.remote["fields"])
        self.remote.clear()
        query = fixture.EventRemoteAtomicityTests._query(self.remote)
        self.query.side_effect = lambda rid, nt: ((False, "查询记录失败: 1254043 - RecordIdNotFound")
                                                  if rid == self.target else query(rid, nt))
        replacement = "rec-restored"
        create = self.create.side_effect
        self.create.side_effect = lambda nt, p: (create(nt, p)[0], replacement)
        self.restart()
        entry = Controller._clipboard_entry_from_content(request["data_dict"]["text"])
        projection = Controller._project_clipboard_entry_to_active(entry)
        self.assertFalse(projection.get("ignored"), projection)
        row, = self.store.find_qt_active_items(active_item_id=projection["active_item_id"])
        request["data_dict"].update(row["payload"])
        request["data_dict"].update(event_source="盯屏发现", level="I3", buildings=["A楼"])
        warning = self.delivery.submit(request)["event_send_confirmation"]
        self.assertEqual(self.send.call_count, 3)
        request["active_event_confirmation"] = warning["confirmation"]
        self.assertTrue(self.delivery.submit(request)["queued"])
        self.delivery.process_messages()
        self.restart()
        self.delivery.submit(request)
        self.delivery.process_messages()
        self.query.side_effect = lambda rid, nt: ((False, "RecordIdNotFound") if rid == self.target else (False, "timeout"))
        self.delivery.process_archives()
        self.assertEqual(self.delivery.operation(request["operation_id"])["archive_state"], "retry")
        self.assertTrue(self.delivery.submit(request)["queued"])
        with self.assertRaisesRegex(PortalError, "原事件正在恢复"):
            self.delivery.submit({**request, "operation_id": "qt_notice:another-restore"})
        self.assertEqual((self.send.call_count, self.create.call_count), (4, 2))
        self.query.side_effect = lambda rid, nt: ((False, "RecordIdNotFound") if rid == self.target else query(rid, nt))
        self.make_due(request["operation_id"], "next_archive_at")
        self.delivery.process_archives()
        result = self.delivery.submit(request)
        self.assertEqual(result.get("real_record_id"), replacement, self.delivery.operation(request["operation_id"]).get("error"))
        self.assertEqual((self.send.call_count, self.create.call_count, self.update.call_count), (4, 2, 2))
        self.assertIn("仍需继续观察", self.send.call_args.args[1].text)
        fields = self.remote["fields"]
        for key in ("response_time", "response_snapshot", "occurrence_time"):
            self.assertEqual(fields[EVENT_NOTICE_FIELDS[key]], original[EVENT_NOTICE_FIELDS[key]])
        self.assertNotIn(EVENT_NOTICE_FIELDS["end_time"], fields)
        self.assertNotIn(EVENT_NOTICE_FIELDS["end_snapshot"], fields)
        self.assertEqual([s["file_token"] for s in fields[EVENT_NOTICE_FIELDS["progress_snapshot"]]], ["shot-1", "corrected"])
        self.assertEqual(self.runtime._event_target_from_identity_map(request["data_dict"]), replacement)
        with self.assertRaises(PortalError):
            self.delivery.submit({**request, "operation_id": "qt_notice:stale"})
        end = self.request("end", target=replacement)
        end["operation_id"] = "qt_notice:final"
        end["data_dict"]["active_item_id"] = projection["active_item_id"]
        self.delivery.submit(end)
        self.delivery.process_messages()
        self.delivery.process_archives()
        self.assertEqual(self.delivery.submit(end)["archive_state"], "synced")
        self.assertEqual(self.update.call_args.args[0], replacement)
        self.assertEqual(event_priority.blockers(self.store), [])

    def _recopy_first_after_external_delete(self):
        from clipflow_backend.main import FastAPIPortalController as Controller
        self._ended_three_messages()
        start = deepcopy(self.delivery.operation("qt_notice:upload")["command"])
        projection = Controller._project_clipboard_entry_to_active(Controller._clipboard_entry_from_content(
            start["data_dict"]["text"]))
        self.assertFalse(projection.get("ignored"), projection)
        row, = self.store.find_qt_active_items(active_item_id=projection["active_item_id"])
        start["data_dict"] = row["payload"]
        start["operation_id"] = "qt_notice:restore-first"
        self.query.side_effect = lambda rid, nt: ((False, "RecordIdNotFound") if rid == self.target
                                                  else (True, {"record_id": rid, "fields": self.remote["fields"]}))
        create = self.create.side_effect
        self.create.side_effect = lambda nt, p: (create(nt, p)[0], "rec-restored")
        return start

    def test_recopy_first_after_external_delete_resends_once_across_lost_receipt_and_restart(self):
        start = self._recopy_first_after_external_delete()
        warning = self.delivery.submit(start)["event_send_confirmation"]
        self.assertIn("重新发送", warning["restore_prompt"])
        self.assertIsNone(self.delivery.operation(start["operation_id"]))
        original_message_ids = {call.kwargs["message_uuid"] for call in self.send.call_args_list}
        attempts = []
        def group(_kind, payload, *, message_uuid):
            self.assertEqual(payload.text, start["data_dict"]["text"])
            self.assertEqual(payload.robot_group_choice, "auto")
            attempts.append(message_uuid)
            if len(attempts) == 1:
                raise TimeoutError("隔离群已收，回执超时")
            return {"robot_sent": True}
        self.send.side_effect = group
        start["active_event_confirmation"] = warning["confirmation"]
        self.delivery.submit(start)
        self.delivery.submit(start)
        self.delivery.process_messages()
        self.assertEqual(self.create.call_count, 1)
        self.restart()
        self.make_due(start["operation_id"], "next_message_at")
        self.delivery.process_messages()
        self.delivery.process_archives()
        receipt = self.delivery.submit(start)
        self.assertTrue(receipt["ok"] and receipt["robot_sent"] and not receipt["robot_skipped"], receipt)
        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[0], attempts[1])
        self.assertNotIn(attempts[0], original_message_ids)
        self.assertEqual(self.create.call_count, 2)
        self.assertNotIn(EVENT_NOTICE_FIELDS["end_time"], self.remote["fields"])

    def test_restore_with_explicit_skip_uses_current_delivery_choice(self):
        from upload_event_module.services import feishu_service, robot_webhook

        start = self._recopy_first_after_external_delete()
        first_warning = self.delivery.submit(start)["event_send_confirmation"]
        start.update(robot_group_choice="skip", active_event_confirmation=first_warning["confirmation"])
        warning = self.delivery.submit(start)["event_send_confirmation"]
        self.assertIn("跳过群消息", warning["restore_prompt"])
        self.assertNotEqual(warning["confirmation"], first_warning["confirmation"])
        self.assertIsNone(self.delivery.operation(start["operation_id"]))
        start["active_event_confirmation"] = warning["confirmation"]
        self.delivery.submit(start)
        self.restart()
        self.send.side_effect = feishu_service.send_robot_message_by_payload
        with patch.object(robot_webhook, "send_text_to_chat_id") as post:
            self.delivery.process_messages()
            self.delivery.process_archives()
            post.assert_not_called()
        receipt = self.delivery.submit(start)
        self.assertTrue(receipt["ok"] and receipt["robot_skipped"], receipt)
        self.assertEqual(receipt["real_record_id"], "rec-restored")

    def test_ended_correction_requires_matching_identity_and_verified_absence(self):
        request = self._ended_three_messages()
        with self.assertRaisesRegex(PortalError, "回退"):
            self.delivery.submit(request)
        for error in ("timeout", "查询记录失败: 1254302 - 目标记录无访问权限", "查询未返回目标记录"):
            self.remote["error"] = error
            with self.assertRaisesRegex(PortalError, "核实"):
                self.delivery.submit(request)
        self.remote["error"] = "RecordIdNotFound"
        warning = self.delivery.submit(request)["event_send_confirmation"]
        request["active_event_confirmation"] = warning["confirmation"]
        self.remote.pop("error")
        with self.assertRaisesRegex(PortalError, "回退"):
            self.delivery.submit(request)
        self.remote["error"] = "RecordIdNotFound"
        for changes in ({"buildings": ["B楼"]}, {"time_str": "2026-08-31 11:00"}, {"level": "I2"}):
            bad = deepcopy(request)
            bad["data_dict"].update(changes)
            with self.assertRaises(PortalError):
                self.delivery.submit(bad)
        self.assertIsNone(self.delivery.operation(request["operation_id"]))
        self.assertEqual((self.send.call_count, self.create.call_count), (3, 1))

    def test_start_uses_explicit_i3_from_text_and_waits_for_confirmed_group_delivery(self):
        from upload_event_module.services import feishu_service, robot_webhook

        request = self.request("upload", target="localid-explicit-level")
        request["data_dict"].pop("level")
        request["data_dict"]["text"] += "\n【事件等级】I3级"
        self.send.side_effect = feishu_service.send_robot_message_by_payload
        self.delivery.submit(request)
        with (
            patch.object(robot_webhook.config, "group_name_event_i3", ""),
            patch.object(robot_webhook, "send_text_to_chat_id") as post,
        ):
            self.delivery.process_messages()
            post.assert_not_called()
        operation_id = request["operation_id"]
        self.assertIn("未配置飞书 I3 事件群", self.delivery.status(operation_id)["error"])
        self.assertEqual(self.store.list_outbox_events(ARCHIVES), [])

        self.make_due(operation_id, "next_message_at")
        with (
            patch.object(robot_webhook.config, "group_name_event_i3", "隔离内部群"),
            patch.object(robot_webhook, "_find_chat_id_by_name", return_value=("isolated-chat", "")) as find,
            patch.object(robot_webhook, "send_text_to_chat_id", return_value=(True, "ok")) as post,
        ):
            self.delivery.process_messages()
            find.assert_called_once_with("隔离内部群")
            post.assert_called_once()
            self.assertEqual(post.call_args.args[1], "isolated-chat")
        self.assertTrue(self.delivery.status(operation_id)["result"]["robot_sent"])
        self.create.assert_not_called()

    def test_end_releases_waiters_before_bitable_and_retries_the_original_archive_after_restart(self):
        self.seed_existing()
        request = self.request("end")
        operation_id = request["operation_id"]
        self.remote["error"] = "Bitable read timeout"
        self.assertTrue(self.delivery.submit(request)["event_delivery_pending"])
        self.delivery.process_messages()
        self.assertEqual(event_priority.blockers(self.store), [])
        self.assertEqual(self.store.list_qt_active_items(), [])
        self.query.assert_not_called()
        self.upload.assert_not_called()
        self.update.assert_not_called()
        self.assertTrue(self.delivery.submit(request)["robot_sent"])
        self.assertFalse(self.delivery.submit(request)["remote_written"])
        receipt, = [task["payload"] for task in self.store.list_outbox_events("qt_action")
                    if task["payload"].get("kind") == "notice_wait_result"]
        self.assertTrue(receipt["payload"]["result"]["ok"])
        self.assertEqual(self.store.cleanup_notice_upload_attachments(now=time.time() + 172800), 0)
        self.delivery.process_archives()
        self.assertEqual(self.delivery.status(operation_id)["result"]["archive_state"], "retry")

        self.restart()
        self.make_due(operation_id, "next_archive_at")
        self.remote.pop("error")
        self.delivery.process_messages()
        self.delivery.process_archives()
        self.delivery.process_archives()
        self.send.assert_called_once()
        self.update.assert_called_once()
        self.assertTrue(self.remote["fields"][EVENT_NOTICE_FIELDS["end_time"]])
        self.assertEqual(event_priority.blockers(self.store), [])
        self.assertEqual(self.delivery.submit(request)["archive_state"], "synced")
        self.assertEqual(self.store.cleanup_notice_upload_attachments(now=time.time() + 172800), 1)

    def test_group_failure_keeps_event_open_and_reuses_the_same_send_id(self):
        self.seed_existing()
        request = self.request("end")
        self.send.side_effect = [{"robot_sent": False, "last_robot_error": "temporary group timeout"},
                                 {"robot_sent": True}]
        self.delivery.submit(request)
        self.delivery.process_messages()
        self.assertEqual(len(event_priority.blockers(self.store)), 1)
        self.assertEqual(self.store.list_outbox_events(ARCHIVES), [])
        self.restart()
        self.make_due(request["operation_id"], "next_message_at")
        self.delivery.process_messages()
        self.assertEqual(event_priority.blockers(self.store), [])
        self.assertEqual(self.send.call_args_list[0].kwargs, self.send.call_args_list[1].kwargs)
        self.update.assert_not_called()

    def test_end_delivers_failure_receipt_when_retries_are_exhausted(self):
        self.seed_existing()
        request = self.request("end")
        operation_id = request["operation_id"]
        self.send.return_value = {"robot_sent": False, "last_robot_error": "隔离群发送失败"}
        self.delivery.submit(request)
        for _ in range(5):
            self.make_due(operation_id, "next_message_at")
            self.delivery.process_messages()
        receipt, = self.store.list_outbox_events("qt_action")
        result = receipt["payload"]["payload"]["result"]
        self.assertFalse(result["ok"])
        self.assertIn("隔离群发送失败", result["message"])
        self.assertEqual(self.delivery.status(operation_id)["status"], "failed")
        self.assertEqual(len(event_priority.blockers(self.store)), 1)
        self.update.assert_not_called()

    def test_manual_end_retry_after_lost_receipts_and_restart_reuses_group_message_id(self):
        self.seed_existing()
        request = self.request("end")
        original_id = request["operation_id"]
        accepted = set()
        lose_reply = True

        def send(_kind, _payload, *, message_uuid):
            accepted.add(message_uuid)
            return ({"robot_sent": False, "last_robot_error": "隔离回执丢失"}
                    if lose_reply else {"robot_sent": True})

        self.send.side_effect = send
        self.delivery.submit(request)
        for _ in range(5):
            self.make_due(original_id, "next_message_at")
            self.delivery.process_messages()
        self.assertEqual(self.delivery.status(original_id)["status"], "failed")
        old_operation = self.delivery.operation(original_id)
        old_operation.pop("message_uuid", None)
        self.store.put_document(OPERATIONS, original_id, old_operation)
        self.restart()
        retry = self.request("end")
        retry["operation_id"] = "qt_notice:manual-end-retry"
        retry["response_time"] = "2026-08-31 10:06"
        self.delivery.submit(retry)
        lose_reply = False
        self.delivery.process_messages()
        self.assertEqual(len(accepted), 1)
        self.assertEqual(event_priority.blockers(self.store), [])
        self.delivery.process_archives()
        self.update.assert_called_once()

    def test_independent_send_and_archive_pass_retrying_batches(self):
        requests = []
        for index in range(6):
            request = self.request("upload", target=f"localid-qt-backlog-{index}")
            request["operation_id"] = f"qt_notice:backlog-{index}"
            request["data_dict"]["active_item_id"] = f"active-qt-backlog-{index}"
            requests.append(request)
            self.delivery.submit(request)
        self.send.return_value = {"robot_sent": False, "last_robot_error": "temporary delivery error"}
        self.delivery.process_messages()
        self.assertEqual(self.send.call_count, 5)
        self.send.return_value = {"robot_sent": True}
        self.delivery.process_messages()
        latest = requests[-1]["operation_id"]
        self.assertTrue(self.delivery.status(latest)["result"]["robot_sent"])

        for request in requests[:-1]:
            self.make_due(request["operation_id"], "next_message_at")
        self.delivery.process_messages()
        self.create.side_effect = lambda *args: (False, "temporary archive error")
        self.delivery.process_archives()
        self.assertEqual(self.delivery.status(latest)["result"]["archive_state"], "retry")
        self.create.side_effect = fixture.EventRemoteAtomicityTests._fake_create(self.remote)
        self.delivery.process_archives()
        self.assertEqual(self.delivery.status(requests[4]["operation_id"])["result"]["archive_state"], "synced")

    def test_start_and_end_can_send_before_archive_and_sync_in_order_to_one_record(self):
        local = "localid-delivery-001"
        start = self.request("upload", target=local)
        end = self.request("end", target=local)
        self.delivery.submit(start)
        self.delivery.process_messages()
        self.assertEqual(len(event_priority.blockers(self.store)), 1)
        executing, release = threading.Event(), threading.Event()
        execute = self.runtime.execute_local_notice_upload

        def delayed(command):
            executing.set()
            if not release.wait(8):
                raise AssertionError("archive was not released by the test")
            return execute(command)

        with ThreadPoolExecutor(max_workers=1) as worker, patch.object(self.runtime, "execute_local_notice_upload", side_effect=delayed):
            in_flight = worker.submit(self.delivery.process_archives)
            try:
                self.assertTrue(executing.wait(5))
                self.delivery.submit(end)
                self.delivery.process_messages()
                self.assertEqual(event_priority.blockers(self.store), [])
                self.create.assert_not_called()
            finally:
                release.set()
            in_flight.result(timeout=8)
        self.update.assert_not_called()
        self.delivery.process_archives()
        self.assertEqual(self.send.call_count, 2)
        self.create.assert_called_once()
        self.update.assert_called_once()
        self.assertEqual(self.update.call_args.args[0], self.target)
        self.assertEqual(self.store.list_qt_active_items(), [])
        self.assertEqual(event_priority.blockers(self.store), [])

    def test_skipped_group_does_not_close_event_before_archive(self):
        self.seed_existing()
        request = self.request("end")
        self.send.return_value = {"robot_skipped": True}
        self.delivery.submit(request)
        self.delivery.process_messages()
        self.assertEqual(len(event_priority.blockers(self.store)), 1)
        self.assertTrue(self.delivery.submit(request)["queued"])
        self.delivery.process_archives()
        result = self.delivery.submit(request)
        self.assertTrue(result["ok"] and result["robot_skipped"])
        self.assertEqual(event_priority.blockers(self.store), [])
        self.send.assert_called_once()

    def test_mismatched_event_is_rejected_before_sending(self):
        self.seed_existing()
        request = self.request("end")
        request["data_dict"]["time_str"] = "2026-08-30 09:00"
        with self.assertRaisesRegex(PortalError, "发生时间"):
            self.delivery.submit(request)
        self.send.assert_not_called()

    def test_qt_http_endpoint_returns_receipt_before_archive(self):
        from urllib.parse import quote
        from fastapi.testclient import TestClient
        from clipflow_backend.main import FastAPIPortalController
        from lan_bitable_template_portal.event_notice_delivery import EventNoticeDelivery

        self.seed_existing()
        command = self.request("end")
        operation_id = command["operation_id"]
        client = TestClient(FastAPIPortalController(host="127.0.0.1", port=18766)._build_app())
        self.addCleanup(client.close)
        path = "/api/qt/notice-operations/" + quote(operation_id, safe="")
        body = {"command": "notice_end", "payload": command}
        receipt = client.post("/api/qt/commands", json=body).json()["data"]
        self.assertTrue(receipt["event_delivery_pending"])
        self.assertEqual(client.get(path).json()["data"]["status"], "executing")
        self.delivery.process_messages()
        settled = client.get(path).json()["data"]
        self.assertEqual(settled["status"], "completed")
        self.assertEqual(settled["result"]["archive_state"], "pending")
        self.assertTrue(settled["result"]["qt_result"]["robot_sent"])
        self.update.assert_not_called()
        self.assertEqual(client.post("/api/qt/commands", json=body).json()["data"], settled["result"]["qt_result"])
        web = EventNoticeDelivery(self.runtime).public({"state": "active", "target_record_id": self.target})
        self.assertEqual(web["state"], "ended")

    def test_qt_maintenance_endpoint_checks_clipboard_notice_before_start_update_end(self):
        from clipflow_backend.main import FastAPIPortalController
        from fastapi.testclient import TestClient
        from lan_bitable_template_portal.plan_convergence_send import NoticeConvergenceGuard
        from lan_bitable_template_portal.portal_service import MaintenancePortalService
        from upload_event_module.core.parser import extract_notice_info

        client = TestClient(FastAPIPortalController(host='127.0.0.1', port=18766)._build_app())
        self.addCleanup(client.close)
        matcher = Mock(return_value={'records': [{'hits': [], 'check_status': 'needs_review',
                                                   'check_error': '有两条候选屏蔽记录，请人工核对。'}]})
        guard = NoticeConvergenceGuard(MaintenancePortalService, self.store,
                                       lambda: SimpleNamespace(_check_records=matcher))
        body = ('【维保通告】状态：开始\n【名称】EA118_C01机房B楼BAS-101季度维保\n'
                '【时间】2026-12-08 09:00~10:00\n【内容】BAS-101自检\n【原因】周期维护\n【影响】无')
        with (patch.object(self.runtime.service, '_notice_plan_guard', guard.check),
              patch.object(self.runtime, 'execute_local_notice_upload', return_value={'ok': True}) as upload):
            for command, state in (('notice_upload', '开始'), ('notice_update', '更新'), ('notice_end', '结束')):
                with self.subTest(command=command):
                    upload.reset_mock()
                    data = extract_notice_info(body.replace('状态：开始', '状态：' + state))
                    self.assertNotIn('building', data)
                    payload = {'command': command, 'payload': {'operation_id': 'test-maint:' + command, 'data_dict': data}}
                    first = client.post('/api/qt/commands', json=payload).json()['data']
                    self.assertTrue(first['confirmation_required'])
                    self.assertIn('两条候选', first['details']['reason'])
                    records, stat_key = matcher.call_args.args
                    self.assertEqual(stat_key, 'maintenance_notices')
                    self.assertEqual((records[0]['building'], records[0]['device']), ('B楼', 'BAS-101'))
                    self.assertTrue(records[0]['start_time'].endswith('09:00'))
                    self.assertTrue(records[0]['end_time'].endswith('10:00'))
                    upload.assert_not_called()
                    data['plan_convergence_confirmation'] = first['details']['confirmation']
                    self.assertTrue(client.post('/api/qt/commands', json=payload).json()['data']['ok'])
                    upload.assert_called_once()
            upload.reset_mock()
            matcher.reset_mock()
            archive = {'command': 'notice_archive', 'payload': {'operation_id': 'isolated-maint-archive',
                                                                'data_dict': extract_notice_info(body)}}
            self.assertTrue(client.post('/api/qt/commands', json=archive).json()['data']['ok'])
            upload.assert_called_once()
            matcher.assert_not_called()

    def test_closed_alarm_scan_switch_does_not_block_qt_group_send_or_bitable_upload(self):
        import hmac
        import json
        from urllib.parse import quote

        import httpx
        from fastapi.testclient import TestClient

        from alarm_scan import configuration
        from clipflow_backend.main import FastAPIPortalController
        from public_access.config import Settings as PublicAccessSettings
        from lan_bitable_template_portal import event_notice_delivery as web_delivery
        from upload_event_module.services import feishu_service, robot_webhook

        alarm_directory = Path(self.directory) / "alarm_scan"
        alarm_directory.mkdir()
        key = b"test-local-alarm-switch-key"
        (alarm_directory / "config.json").write_text(json.dumps({
            "enabled": True, "FEISHU_CHAT_ID": "oc_alarm_only_fixture", "SCAN_RELAY_SIGNING_KEY": key.decode(),
        }), encoding="utf-8")
        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        self.send.side_effect = feishu_service.send_robot_message_by_payload
        self.stack.enter_context(patch.object(configuration, "data_dir", return_value=alarm_directory))
        self.stack.enter_context(patch.object(configuration, "qt_credentials",
                                              return_value=("cli_fixture_qt", "fixture-only")))
        self.stack.enter_context(patch.object(PublicAccessSettings, "read", return_value=PublicAccessSettings()))
        self.stack.enter_context(patch.object(web_delivery, "_start_metadata_worker"))
        self.stack.enter_context(patch.object(controller, "_submit_background", return_value=True))
        self.stack.enter_context(patch.object(controller, "_current_session",
                                              return_value={"user": {"open_id": "ou_fixture"}}))
        self.stack.enter_context(patch.object(self.runtime.auth_manager, "is_admin", return_value=True))
        self.stack.enter_context(patch.object(self.runtime.auth_manager, "account_profile",
                                              return_value={"modules": ["alarm_scan_status"]}))
        self.stack.enter_context(patch.object(robot_webhook.config, "group_name_event_i3", "Qt I3 fixture group"))
        find_group = self.stack.enter_context(patch.object(robot_webhook, "_find_chat_id_by_name",
                                                          return_value=("oc_qt_group_fixture", "")))
        delivery = self.stack.enter_context(patch.object(robot_webhook, "_deliver_many",
                                                        return_value=(True, "ok", [])))
        alarm_http = self.stack.enter_context(patch.object(httpx.AsyncHTTPTransport, "handle_async_request",
                                                          side_effect=AssertionError("Unexpected outbound HTTP")))
        self.stack.enter_context(patch("requests.sessions.Session.request",
                                       side_effect=AssertionError("Unexpected external request")))

        app = controller._build_app()
        # Keep the scan receiver lifespan while skipping unrelated portal workers.
        app.router.on_startup.clear()
        app.router.on_shutdown.clear()
        with TestClient(app, client=("127.0.0.1", 5000)) as client:
            origin = {"Origin": "http://testserver"}
            switch = client.put("/api/admin/alarm-scan/status", headers=origin,
                                json={"feishu_send_enabled": False})
            self.assertEqual(switch.status_code, 200, switch.text)
            self.assertIs(switch.json()["feishu_send_enabled"], False)

            building, text = "A", "【事件通告】状态：新增\n【标题】A楼I3扫码隔离告警\n【时间】2026年12月04日 15:00\n【概述】隔离扫码告警"
            body = json.dumps([building, text], ensure_ascii=False, separators=(",", ":")).encode()
            scan = client.post("/api/alarm-scan/events", headers=origin, json={
                "louhao": building, "content": text, "ts": 1, "signature": hmac.digest(key, body, "sha256").hex(),
            })
            self.assertEqual(scan.status_code, 200, scan.text)
            self.assertEqual(scan.json()["feishu"]["status"], "disabled")
            self.assertEqual(scan.json()["archive"]["status"], "pending")
            scan_record, = self.store.list_documents(web_delivery.NS)
            self.assertEqual(scan_record["payload"]["text"], text)
            alarm_http.assert_not_called()
            delivery.assert_not_called()

            command = self.request("upload", target="localid-qt-with-scan-disabled")
            receipt = client.post("/api/qt/commands", json={"command": "notice_upload", "payload": command})
            self.assertEqual(receipt.status_code, 200, receipt.text)
            self.assertTrue(receipt.json()["data"].get("event_delivery_pending"), receipt.text)
            self.delivery.process_messages()
            find_group.assert_called_once_with("Qt I3 fixture group")
            delivery.assert_called_once()
            self.assertEqual(delivery.call_args.args[2:4], (["oc_qt_group_fixture"], "chat_id"))
            self.assertIn("A楼BMS测试事件", delivery.call_args.args[1]["text"])
            self.create.assert_not_called()

            self.delivery.process_archives()
            self.create.assert_called_once()
            self.assertIn("A楼BMS测试事件", self.remote["fields"][EVENT_NOTICE_FIELDS["alarm_desc"]])
            delivery.assert_called_once()
            status = client.get("/api/qt/notice-operations/" + quote(command["operation_id"], safe=""))
            self.assertEqual(status.status_code, 200, status.text)
            result = status.json()["data"]["result"]
            self.assertEqual(result["archive_state"], "synced")
            self.assertTrue(result["qt_result"]["robot_sent"])
            self.assertEqual(result["qt_result"]["real_record_id"], self.target)
            self.assertIs(client.get("/api/admin/alarm-scan/status").json()["feishu_send_enabled"], False)

            scan_target = "recScanQtFixture"
            scan_fields = {}
            def create_scan(_, fields, **kwargs):
                scan_fields.update(fields)
                return True, scan_target
            with patch.object(web_delivery, "external_real_write_guard", return_value={"real_write_allowed": True}), \
                    patch("upload_event_module.services.service_registry.create_bitable_record_fields", side_effect=create_scan) as create_scan_row, \
                    patch("upload_event_module.services.service_registry.query_record_by_id", side_effect=lambda *_: (True, {"fields": scan_fields})):
                web_delivery.EventNoticeDelivery(self.runtime).process_metadata()
                create_scan_row.assert_called_once()
            bootstrap = client.get("/api/qt/shell/bootstrap")
            self.assertEqual(bootstrap.status_code, 200, bootstrap.text)
            active = bootstrap.json()["data"]["active_items"]
            scanned, = [item for item in active if item["record_id"] == scan_target]
            self.assertEqual(scanned["payload"]["web_event_id"], scan_record["key"])
            self.assertEqual(scanned["payload"]["text"], text)
            delivery.assert_called_once()
