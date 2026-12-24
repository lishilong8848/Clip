import datetime as dt
import json
import unittest
from copy import deepcopy
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, patch

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from lan_bitable_template_portal import zhihang_data_routes as routes
from lan_bitable_template_portal.zhihang_data_sources import ZhihangSourceError, identity
from lan_bitable_template_portal import zhihang_h_drill as h_drill
from lan_bitable_template_portal.zhihang_data_sync import NS, TZ, SyncBusy, SyncError, ZhihangBitable, ZhihangSync

TODAY = dt.datetime.now(TZ).date().isoformat()


class Store:
    def __init__(self):
        self.data = {}

    def get_document(self, ns, key):
        return deepcopy(self.data.get((ns, key)))

    def put_document(self, ns, key, payload):
        self.data[ns, key] = deepcopy(payload)

    def put_documents(self, ns, items):
        for key, payload in items.items():
            self.put_document(ns, key, payload)

    def list_documents(self, ns, *, key_prefix):
        return [{"key": key, "payload": deepcopy(payload)} for (namespace, key), payload in self.data.copy().items()
                if namespace == ns and key.startswith(key_prefix)]

    def delete_document(self, ns, key):
        self.data.pop((ns, key), None)

    def zhihang_change_notice_targets(self, app_token, table_id, source_ids):
        return {}


class Cloud:
    def __init__(self):
        self.rows = {"recManual": {"事件ID": "manual", "事件标题": "现场手填", "发生时间": TODAY + " 08:00"}}
        self.created = 0
        self.fail_after_create = False
        self.deleted = []
        self.create_batches = []
        self.update_batches = []

    def list_all(self, path="records"):
        if path == "fields":
            return [{"field_name": field, "type": 1} for field in ("事件ID", "事件标题", "发生时间")]
        return [self.get(key) for key in self.rows]

    def get(self, key):
        return {"record_id": key, "fields": deepcopy(self.rows[key])}

    def request(self, method, path, body, params):
        if path == "records/batch_create":
            self.create_batches.append((deepcopy(body["records"]), params["client_token"]))
            result = [self._create(row["fields"]) for row in body["records"]]
            if self.fail_after_create:
                raise ConnectionError("connection dropped after batch write")
            return {"records": result[::-1]}
        assert (method, path) == ("POST", "records")
        record = self._create(body["fields"])
        if self.fail_after_create:
            raise ConnectionError("connection dropped after write")
        return {"record": record}

    def _create(self, fields):
        self.created += 1
        record = f"recNew{self.created}"
        self.rows[record] = deepcopy(fields)
        return self.get(record)

    def update(self, key, fields):
        self.rows[key].update(deepcopy(fields))

    def batch_update(self, changes):
        self.update_batches.append([row["record_id"] for row in changes])
        for row in changes:
            self.update(row["record_id"], row["fields"])
        return [self.get(row["record_id"]) for row in changes]

    def delete(self, key):
        self.deleted.append(key)
        self.rows.pop(key)

    def batch_get(self, keys):
        return [self.get(key) for key in keys if key in self.rows]


class ZhihangSyncTests(unittest.TestCase):
    def setUp(self):
        self.store, self.cloud = Store(), Cloud()
        self.records = {"event:1": {"事件ID": "1", "事件标题": "事件一", "发生时间": TODAY + " 08:30"}}
        self.notifications = []
        self.worker = self.make_service()
        self.addCleanup(self.worker.close)
        self.worker.configure("event", {"confirmed": True, "notify": True})

    def make_service(self):
        worker = ZhihangSync(
            self.store, cloud=lambda table: self.cloud, pull=lambda kind, now: {"event": self.records},
            notify=lambda *args: self.notifications.append(args) or {"status": "sent"},
        )
        return worker

    def enqueue(self, mode, preview_id=""):
        run, future = self.worker.start_now("event", mode, preview_id)
        if future:
            future.result(5)
        return self.worker.detail(run["id"])

    def test_saved_change_preview_formats_title_without_rewriting_order_keys_or_fields(self):
        run_id = "a" * 32
        original = {"order:ZH-110":{"工单号":"ZH-110", "标题":"设备调整", "楼栋":"C楼"}}
        self.store.put_document(self.worker.namespace, "run:"+run_id, {"id":run_id,"kind":"change"})
        self.store.put_document(self.worker.namespace, "rows:"+run_id, deepcopy(original))
        row, = self.worker.detail(run_id)["rows"]
        self.assertEqual(row, {"工单号":"ZH-110", "标题":"EA118_C01机房C楼设备调整", "楼栋":"C楼"})
        self.assertEqual(self.worker.read("rows:"+run_id), original)

    def test_verified_change_reminders_send_twice_at_beijing_cutoffs_and_recheck_actuals(self):
        from lan_bitable_template_portal.zhihang_change_deadlines import ZhihangChangeDeadlines
        from lan_bitable_template_portal.zhihang_data_sync import CHANGE_REMINDER_SNAPSHOT

        end = dt.datetime.now(TZ).replace(second=0, microsecond=0) + dt.timedelta(hours=2)
        start = end - dt.timedelta(hours=1)
        rows = {}
        entries = {}
        details = {}
        for number in range(1, 6):
            key = f'order:Z-{number}'
            building = 'ABC楼' if number == 1 else 'D楼'
            rows[key] = {'工单号': f'Z-{number}', '标题': f'{building}隔离变更{number}', '提交人': '隔离提交人',
                         '计划开始时间': start.isoformat(), '计划结束时间': end.isoformat(),
                         '实际开始时间': '', '实际结束时间': '', '状态': '实施中'}
            entries[key] = {'order_id': str(number), 'buildings': building, 'submitter': '隔离提交人'}
            details[str(number)] = {'orderCode': f'Z-{number}', 'planEndTime': end.isoformat(), 'status': '2'}
        self.cloud.rows.clear()
        list_all = self.cloud.list_all
        self.cloud.list_all = lambda path='records': (
            [{'field_name': name, 'type': 1} for name in next(iter(rows.values()))] if path == 'fields' else list_all(path)
        )
        self.worker.pull = lambda kind, now: {'change_basic': rows, 'change_workorder': rows, 'change_reminder_index': entries}
        self.worker.configure('change', {'confirmed': True, 'enabled': True, 'notify': False})
        preview, future = self.worker.start_now('change', 'preview')
        self.assertEqual(future.result(5)['status'], 'success')
        self.assertFalse(self.worker.read(CHANGE_REMINDER_SNAPSHOT))
        _, future = self.worker.start_now('change', 'sync', preview['id'])
        self.assertEqual(future.result(5)['status'], 'success')
        orders = self.worker.read(CHANGE_REMINDER_SNAPSHOT)['orders']
        self.assertEqual(len(orders), 5)
        self.assertEqual(self.notifications, [])

        # The reminders must honor updates made after that successful synchronization.
        self.cloud.rows[orders['order:Z-2']['record_id']]['实际开始时间'] = start.isoformat()
        details['3'].update(implementEndTime='null', actualEndTime=end.isoformat())
        details['4']['status'] = '8'
        details['5']['planEndTime'] = (end + dt.timedelta(hours=1)).isoformat()
        people = [
            {'open_id': 'ou_fixture_submitter', 'name': '隔离提交人', 'selectable': True,
             'position': '运维主管', 'scopes': ['B']},
            {'open_id': 'ou_fixture_supervisor_a', 'selectable': True, 'position': '设施运维主管', 'scopes': ['A']},
            {'open_id': 'ou_fixture_other_supervisor', 'selectable': True, 'position': '运维主管', 'scopes': ['D', 'H']},
            {'open_id': 'ou_fixture_unavailable', 'selectable': False, 'position': '运维主管', 'scopes': ['C']},
            {'open_id': 'ou_fixture_shift_leader', 'selectable': True, 'position': '值班长', 'scopes': ['A']},
        ]
        portal = SimpleNamespace(get_permission_directory_people=lambda: {'items': people})
        calls, sent = [], set()
        failed_recipient = 'ou_fixture_supervisor_a'
        failed_once = {failed_recipient}

        def send_card(card, recipients, *, message_uuid):
            recipient, = recipients
            calls.append((card, recipient, message_uuid))
            if recipient in failed_once:
                failed_once.remove(recipient)
                return False, 'fixture unavailable', []
            self.assertNotIn(message_uuid, sent)
            sent.add(message_uuid)
            return True, 'ok', [{'open_id': recipient, 'message_id': 'fixture-receipt'}]

        current = end - dt.timedelta(minutes=31)
        read_details = Mock(side_effect=lambda ids: {key: details[key] for key in ids})
        job_args = {'clock': lambda: current, 'read_details': read_details}
        duty_accounts = {scope: f'ou_fixture_{scope}' for scope in 'ABCDH'}
        expected_targets = {duty_accounts[scope] for scope in 'ABCH'} | {
            'ou_fixture_submitter', 'ou_fixture_supervisor_a', 'ou_fixture_supervisor_c',
        }
        with patch('lan_bitable_template_portal.zhihang_change_deadlines.BUILDING_OPEN_ID_MAP', duty_accounts):
            job = ZhihangChangeDeadlines(self.worker, portal, send_card, **job_args)
            job.tick()
            read_details.assert_not_called()
            current = end - dt.timedelta(minutes=30)
            job.tick()
            self.assertEqual(len(calls), 6)
            self.assertEqual(len(sent), 5)
            people.append({'open_id': 'ou_fixture_supervisor_c', 'selectable': True,
                           'position': '运维主管', 'scopes': ['C']})
            current += dt.timedelta(minutes=1)
            job = ZhihangChangeDeadlines(self.worker, portal, send_card, **job_args)
            job.tick()
            rejected, retried = [call for call in calls if call[1] == failed_recipient]
            self.assertEqual(rejected, retried)
            self.assertEqual(len(sent), 7)
            current = end - dt.timedelta(minutes=10)
            job.tick()
            job.tick()
            self.assertEqual(len(sent), 14)
            self.assertEqual({call[1] for call in calls[:8]}, expected_targets)
            self.assertEqual({call[1] for call in calls[8:]}, expected_targets)
            for card, _, _ in calls:
                elements = card['body']['elements']
                self.assertEqual(card['schema'], '2.0')
                self.assertEqual(elements[0], {'tag': 'markdown', 'text_size': 'heading',
                                               'content': '**工单：Z-1 · ABC楼隔离变更1**'})
                self.assertEqual(elements[2]['content'], f'计划结束：{end:%Y-%m-%d} **{end:%H:%M}** （北京时间）')
                self.assertNotIn('://', json.dumps(card))
            self.assertEqual([card['header']['template'] for card, _, _ in calls], ['orange'] * 8 + ['red'] * 7)
            self.assertIn('截止前10分钟升级', calls[-1][0]['header']['title']['content'])
            self.assertIn('请立即核对', calls[-1][0]['body']['elements'][-1]['text']['content'])
            current = end
            job.tick()
            self.assertEqual(len(calls), 15)
        self.assertTrue(all(set(args.args[0]) <= {'1', '3', '4', '5'} for args in read_details.call_args_list))

    def test_change_delay_replaces_planned_reminders_even_when_added_after_sync(self):
        from lan_bitable_template_portal.zhihang_change_deadlines import ZhihangChangeDeadlines, save_verified_snapshot
        from lan_bitable_template_portal.zhihang_data_sync import CHANGE_REMINDER_SNAPSHOT

        reference = dt.datetime(2026, 12, 23, 18, tzinfo=TZ)
        planned_end = reference + dt.timedelta(hours=4)
        delayed_end = planned_end + dt.timedelta(hours=1)
        rows, record_ids, index, details = {}, {}, {}, {}
        self.cloud.rows.clear()
        for number in range(1, 5):
            key, record_id = f'order:DELAY-{number}', f'recDelay{number}'
            rows[key] = {'工单号': f'DELAY-{number}', '标题': 'D楼隔离变更', '提交人': '隔离主管',
                         '计划结束时间': planned_end.isoformat(), '实际开始时间': '—', '实际结束时间': '', '状态': '实施中'}
            record_ids[key] = record_id
            index[key] = {'order_id': str(number), 'buildings': 'D楼', 'submitter': '隔离主管'}
            details[str(number)] = {'orderCode': f'DELAY-{number}', 'status': '2', 'planEndTime': planned_end.isoformat()}
            if number in {1, 3}:
                rows[key]['计划延时结束时间'] = delayed_end.isoformat()
            if number in {1, 2, 3}:
                details[str(number)]['planDelayEndTime'] = delayed_end.isoformat()
            self.cloud.rows[record_id] = rows[key].copy()

        # This mirror has newer delay data for order 4, but Zhihang has not confirmed it.
        self.cloud.rows['recDelay4']['计划延时结束时间'] = delayed_end.isoformat()
        self.cloud.rows['recDelay3']['实际开始时间'] = reference.isoformat()
        self.worker.configure('change', {'confirmed': True, 'enabled': True})
        save_verified_snapshot(self.worker, rows, record_ids, index, reference)
        snapshot = lambda: self.worker.read(CHANGE_REMINDER_SNAPSHOT)['orders']
        self.assertEqual(snapshot()['order:DELAY-1']['end'], delayed_end.isoformat())
        self.assertEqual(snapshot()['order:DELAY-2']['end'], planned_end.isoformat())

        current = planned_end - dt.timedelta(minutes=30)
        send = Mock(return_value=(True, 'ok', []))
        portal = SimpleNamespace(get_permission_directory_people=lambda: {'items': [
            {'open_id': 'ou_fixture_supervisor', 'name': '隔离主管', 'selectable': True,
             'position': '运维主管', 'scopes': ['D']},
        ]})
        job = ZhihangChangeDeadlines(self.worker, portal, send, clock=lambda: current,
                                     read_details=lambda orders: {key: details[key] for key in orders})
        with patch('lan_bitable_template_portal.zhihang_change_deadlines.BUILDING_OPEN_ID_MAP', {'D': 'ou_fixture_D', 'H': 'ou_fixture_H'}):
            job.tick()
            send.assert_not_called()
            self.assertEqual(snapshot()['order:DELAY-2']['end'], delayed_end.isoformat())
            save_verified_snapshot(self.worker, rows, record_ids, index, current - dt.timedelta(minutes=1))
            self.assertEqual(snapshot()['order:DELAY-2']['end'], delayed_end.isoformat())

            current = planned_end - dt.timedelta(minutes=10)
            job.tick()
            send.assert_not_called()
            current = delayed_end - dt.timedelta(minutes=30)
            job.tick()
            job.tick()
            self.assertEqual(send.call_count, 6)
            details['1']['actual_end_time'] = current.isoformat()
            current = delayed_end - dt.timedelta(minutes=10)
            job.tick()
            job.tick()
            self.assertEqual(send.call_count, 9)

        calls = send.call_args_list
        self.assertEqual(len({call.kwargs['message_uuid'] for call in calls}), 9)
        for call in calls:
            card = call.args[0]
            self.assertEqual(card['body']['elements'][2]['content'], '计划延时结束：2026-12-23 **23:00** （北京时间）')
            self.assertIn('延时截止前', card['header']['title']['content'])
        self.assertTrue(all('DELAY-2' in call.args[0]['body']['elements'][0]['content'] for call in calls[6:]))

    def test_linked_change_notice_escalates_at_30_minutes_until_notice_ends(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory

        from lan_bitable_template_portal.portal_service import MaintenancePortalService, NOTICE_TYPE_CHANGE
        from lan_bitable_template_portal.state_store import LanPortalStateStore
        from lan_bitable_template_portal.zhihang_change_deadlines import ZhihangChangeDeadlines, save_verified_snapshot
        from lan_bitable_template_portal.zhihang_data_sync import BASE

        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = self.worker.store = LanPortalStateStore(Path(tmp.name) / 'reminders.sqlite3')
        self.worker.configure('change', {'confirmed': True, 'enabled': True})
        service = object.__new__(MaintenancePortalService)
        service.get_permission_directory_people = lambda: {'items': [
            {'open_id': 'ou_fixture_manager', 'name': '隔离主管', 'selectable': True, 'position': '运维主管', 'scopes': ['D']},
        ]}
        table_id = self.worker.tasks['change'][2][0]
        planned_end = dt.datetime(2026, 12, 23, 22, tzinfo=TZ)
        delayed_end = planned_end + dt.timedelta(hours=1)
        start = planned_end - dt.timedelta(hours=2)
        rows, record_ids, index, details = {}, {}, {}, {}
        self.cloud.rows.clear()
        for number in range(1, 6):
            key, source, target = f'order:NOTICE-{number}', f'recSource{number}', f'recTarget{number}'
            rows[key] = {'工单号': f'NOTICE-{number}', '标题': '同名隔离变更', '提交人': '隔离主管',
                         '计划结束时间': planned_end.isoformat(), '计划延时结束时间': delayed_end.isoformat(),
                         '实际开始时间': start.isoformat() if number in {1, 2, 5} else '', '状态': '实施中'}
            record_ids[key] = source
            index[key] = {'order_id': str(number), 'buildings': 'D楼', 'submitter': '隔离主管'}
            details[str(number)] = {'orderCode': f'NOTICE-{number}', 'status': '2', 'planEndTime': planned_end.isoformat(),
                                    'planDelayEndTime': delayed_end.isoformat(), 'actualStartTime': rows[key]['实际开始时间']}
            self.cloud.rows[source] = rows[key]
            link = {'work_type': 'change', 'notice_type': NOTICE_TYPE_CHANGE, 'title': '同名隔离变更',
                    'target_record_id': target, 'status': '进行中'}
            if number == 2:
                link.update(source_record_id='recLocalPlan', zhihang_record_id=source,
                            zhihang_source_app_token=BASE, zhihang_source_table_id=table_id)
            else:
                link.update(source_record_id=source, source_app_token=BASE,
                            source_table_id=table_id if number != 5 else 'tblOther')
            store.upsert_notice_identity(link)

        status = {'recTarget1': '开始', 'recTarget2': '更新', 'recTarget3': '结束'}

        def read_notice(target, notice_type):
            self.assertEqual(notice_type, NOTICE_TYPE_CHANGE)
            if target not in status:
                return False, '隔离读取失败'
            # Some legacy active notices have a planned time in the actual-end column.
            return True, {'record_id': target, 'fields': {'变更状态': status[target], '变更结束时间': planned_end.isoformat()}}

        save_verified_snapshot(self.worker, rows, record_ids, index, start)
        current = planned_end - dt.timedelta(minutes=30)
        send = Mock(return_value=(True, 'ok', []))
        job = ZhihangChangeDeadlines(self.worker, service, send, clock=lambda: current,
                                     read_details=lambda orders: {key: details[key] for key in orders})
        with patch('lan_bitable_template_portal.zhihang_change_deadlines.query_record_by_id', side_effect=read_notice) as query, \
             patch('lan_bitable_template_portal.zhihang_change_deadlines.BUILDING_OPEN_ID_MAP', {'D': 'ou_fixture_D', 'H': 'ou_fixture_H'}):
            job.tick()
            send.assert_not_called()
            query.assert_not_called()
            current = delayed_end - dt.timedelta(minutes=30)
            job.tick()
            job.tick()
            self.assertEqual(send.call_count, 6)
            self.assertEqual({call.args[0] for call in query.call_args_list},
                             {'recTarget1', 'recTarget2', 'recTarget3', 'recTarget4'})
            status['recTarget1'] = '结束'
            current = delayed_end - dt.timedelta(minutes=10)
            job.tick()
            self.assertEqual(send.call_count, 9)

        for call in send.call_args_list[:6]:
            card = call.args[0]
            self.assertEqual(card['header']['template'], 'red')
            self.assertIn('延时截止前30分钟升级', card['header']['title']['content'])
            self.assertIn('发送结束通告', card['body']['elements'][-1]['text']['content'])
        self.assertTrue(all('NOTICE-2' in call.args[0]['body']['elements'][0]['content'] for call in send.call_args_list[6:]))

    def test_panorama_tasks_still_sync_after_upgrade_without_sending_cards(self):
        for kind, fields in (("risk", {"楼栋": "A楼", "风险编号": "R1"}),
                             ("drill", {"计划ID": "D1", "演练月份": "11月"})):
            with self.subTest(kind=kind):
                original = {"confirmed": True, "enabled": True, "notify": True, "times": ["08:30"]}
                self.store.put_document(NS, "settings:" + kind, original)
                self.assertEqual(self.worker.settings(kind), {**original, "notify": False})
                self.assertFalse(self.worker.configure(kind, {"notify": True})["notify"])
                cloud = Cloud()
                cloud.rows.clear()
                list_all = cloud.list_all
                cloud.list_all = lambda path="records": (
                    [{"field_name": name, "type": 1} for name in fields] if path == "fields" else list_all(path)
                )
                self.worker.cloud = lambda table: cloud
                self.worker.pull = lambda selected, now: {selected: {identity(selected, fields): fields}}
                with self.worker.lock:
                    run = self.worker.enqueue(kind, "scheduled", slot=TODAY + "T08:30:00+08:00")
                    _, future = self.worker.active[self.worker.tasks[kind][2][0]]
                self.assertEqual(future.result(5)["status"], "success")
                self.assertEqual(list(cloud.rows.values()), [fields])
                self.assertIsNone(self.worker.detail(run["id"]).get("notification"))
        self.assertFalse(self.notifications)

    def test_five_previews_start_together_and_duplicate_reuses_running_batch(self):
        arrived = {kind: Event() for kind in self.worker.tasks}
        release = Event()
        futures = []

        def execute(run):
            arrived[run["kind"]].set()
            self.assertTrue(release.wait(5))

        with patch.object(self.worker, "execute", side_effect=execute):
            try:
                for kind in self.worker.tasks:
                    run, future = self.worker.start_now(kind, "preview")
                    futures.append(future)
                    self.assertEqual(run["status"], "running")
                    if kind == "event":
                        event_run = run, future
                self.assertTrue(all(event.wait(2) for event in arrived.values()))
                self.assertEqual(self.worker.start_now("event", "preview"), event_run)
                with self.assertRaises(SyncBusy):
                    self.worker.enqueue("event", "scheduled", slot=TODAY + "T08:37:00+08:00")
            finally:
                release.set()
            self.assertEqual([item.result(5)["status"] for item in futures], ["success"] * 5)

    def test_old_manual_job_is_claimed_immediately_without_creating_another(self):
        old = self.worker.new_run("event", "preview", "")
        self.worker.persist(dict(old, status="queued"))
        receipt = self.enqueue("preview")
        self.assertEqual((receipt["id"], receipt["status"]), (old["id"], "success"))
        self.assertEqual(len(self.worker.history()), 1)

    def test_schedules_start_on_separate_targets_and_the_same_slot_is_reused(self):
        release = Event()
        scheduled = {}

        def execute(run):
            self.assertTrue(release.wait(5))

        with patch.object(self.worker, "execute", side_effect=execute):
            try:
                slot = TODAY + "T08:30:00+08:00"
                for kind in self.worker.tasks:
                    self.worker.configure(kind, {"confirmed": True})
                    scheduled[kind] = self.worker.enqueue(kind, "scheduled", slot=slot)
                self.assertTrue(all(run["status"] == "running" for run in scheduled.values()))
                self.assertEqual(self.worker.enqueue("risk", "scheduled", slot=slot), scheduled["risk"])
                with self.worker.lock:
                    futures = [future for _, future in self.worker.active.values()]
                self.assertEqual(len(futures), 5)
            finally:
                release.set()
            for future in futures:
                self.assertEqual(future.result(5)["status"], "success")

    def test_manual_http_returns_result_or_running_receipt_for_the_same_batch(self):
        app = FastAPI()
        controller = SimpleNamespace(
            _current_session=lambda request: {"user": {"open_id": "test-admin"}},
            _request_base_url=lambda request: str(request.base_url),
            _json_response=lambda request, session, body: JSONResponse(body),
        )
        runtime = SimpleNamespace(
            state_store=self.store, auth_manager=SimpleNamespace(is_admin=lambda session: True),
            service=Mock(),
        )
        with patch.object(routes, "ZhihangSync", return_value=self.worker), patch.object(
            routes, "BrowserLogin", return_value=Mock()
        ), patch.object(routes, "allowed_modules", return_value={"zhihang_data"}), patch.object(routes.auth, "bind_store"):
            routes.install_zhihang_data(app, controller, runtime, Mock())
            with TestClient(app) as client:
                response = client.post("/api/zhihang-data/event/preview")
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()["data"]["status"], "success")
                release = Event()

                def execute(run):
                    self.assertTrue(release.wait(5))

                with patch.object(routes, "MANUAL_RESULT_WAIT", 0), patch.object(self.worker, "execute", side_effect=execute):
                    try:
                        response = client.post("/api/zhihang-data/risk/preview")
                        receipt = response.json()["data"]
                        self.assertEqual(receipt["status"], "running")
                        with self.worker.lock:
                            _, future = self.worker.active[self.worker.tasks["risk"][2][0]]
                        self.assertEqual(client.post("/api/zhihang-data/risk/preview").json()["data"]["id"], receipt["id"])
                    finally:
                        release.set()
                    self.assertEqual(future.result(5)["status"], "success")
                    detail = client.get("/api/zhihang-data/runs/" + receipt["id"]).json()["data"]
                    self.assertEqual(detail["status"], "success")

    def test_overview_pages_all_retained_runs_without_changing_task_summary(self):
        self.assertEqual(self.worker.overview(history_page=9)["history_pagination"],
                         {"page": 1, "page_size": 10, "total": 0})
        for index in range(54, -1, -1):
            self.worker.persist({"id": f"{index:032x}", "kind": "event", "mode": "preview",
                                 "status": "success", "created_at": TODAY + f"T08:{index:02d}:00+08:00"})
        first = self.worker.overview(history_page=1)
        last = self.worker.overview(history_page=7)
        self.assertEqual(first["history"][0]["id"], f"{54:032x}")
        self.assertEqual(len(first["history"]), 10)
        self.assertEqual(last["history_pagination"], {"page": 6, "page_size": 10, "total": 55})
        self.assertEqual([row["id"] for row in last["history"]], [f"{index:032x}" for index in range(4, -1, -1)])
        self.assertEqual(next(task for task in last["tasks"] if task["kind"] == "event")["last_preview"], first["history"][0])
        self.assertEqual(len(self.worker.overview()["history"]), 50)

    def test_preview_is_read_only_and_confirmed_sync_uses_preview(self):
        preview = self.enqueue("preview")
        self.assertEqual(preview["counts"]["create"], 1)
        self.assertEqual(preview["counts"]["unmanaged"], 1)
        self.assertEqual(self.cloud.created, 0)
        self.assertEqual(self.notifications, [])
        self.records.clear()
        result = self.enqueue("sync", preview["id"])
        self.assertEqual(result["status"], "success")
        self.assertEqual(self.cloud.created, 1)
        self.assertEqual(len(self.notifications), 1)
        self.assertEqual(self.worker.enqueue("event", "sync", preview["id"])["id"], result["id"])

    def test_uncertain_create_resumes_without_claiming_ownership(self):
        preview = self.enqueue("preview")
        self.cloud.fail_after_create = True
        result = self.enqueue("sync", preview["id"])
        self.assertEqual(result["status"], "pending_verify")
        run = self.store.get_document(NS, "run:" + result["id"])
        self.store.put_document(NS, "run:" + result["id"], dict(run, next_attempt=""))
        restarted = self.make_service()
        self.addCleanup(restarted.close)
        for future in restarted.kick():
            future.result(5)
        self.assertEqual(restarted.detail(result["id"])["status"], "success")
        self.assertEqual(self.cloud.created, 1)
        self.cloud.fail_after_create = False
        self.records = {"event:2": {"事件ID": "2", "事件标题": "事件二", "发生时间": TODAY + " 08:30"}}
        preview = self.enqueue("preview")
        self.assertEqual(preview["counts"]["delete"], 0)
        result = self.enqueue("sync", preview["id"])
        self.assertEqual(result["status"], "success")
        self.assertEqual(self.cloud.deleted, [])
        self.assertIn("recManual", self.cloud.rows)

    def test_multirow_create_and_update_use_batches_with_keyed_readback(self):
        self.records = {f"event:{i}": {"事件ID": str(i), "事件标题": f"测试{i}", "发生时间": TODAY + " 08:30"}
                        for i in range(205)}
        preview = self.enqueue("preview")
        self.assertEqual(self.enqueue("sync", preview["id"])["status"], "success")
        self.assertEqual([len(rows) for rows, _ in self.cloud.create_batches], [100, 100, 5])
        self.assertEqual(len(self.worker.managed("event")), 205)
        for fields in self.records.values():
            fields["事件标题"] += "更新"
        preview = self.enqueue("preview")
        result = self.enqueue("sync", preview["id"])
        self.assertEqual(result["status"], "success")
        self.assertEqual(result["checks"]["同步飞书原表"]["已核验更新"], 205)
        self.assertEqual([len(ids) for ids in self.cloud.update_batches], [100, 100, 5])
        self.assertEqual(self.cloud.created, 205)

    def test_scheduled_risk_and_drill_ignore_feishu_read_format_differences(self):
        for kind, key_field, status_field in (("risk", "风险ID", "排查状态"), ("drill", "计划ID", "执行状态")):
            with self.subTest(kind=kind):
                cloud = Cloud()
                before = {key_field: "fixture", status_field: "待处理\n"}
                target = before | {status_field: "已完成"}
                cloud.rows = {"recKnown": before | {"公式编码": ["编码"], "备注": "人工数据"}}
                worker = ZhihangSync(Store(), cloud=lambda _: cloud,
                                     pull=lambda *_: {kind: {identity(kind, target): target}})
                self.addCleanup(worker.close)
                worker.configure(kind, {"confirmed": True})
                list_all = cloud.list_all

                def list_rows(path="records"):
                    return ([{"field_name": name, "type": 1} for name in before]
                            if path == "fields" else list_all(path))

                def read_batch(keys):
                    return [{"record_id": key, "fields": cloud.rows[key] | {
                        status_field: [{"text": cloud.rows[key][status_field][:1], "type": "text"},
                                       {"text": cloud.rows[key][status_field][1:], "type": "text"}],
                        "公式编码": {"value": ["编码"]},
                    }} for key in keys]

                with (
                    patch.object(cloud, "list_all", side_effect=list_rows),
                    patch.object(cloud, "batch_get", side_effect=read_batch),
                    patch.object(cloud, "batch_update", wraps=cloud.batch_update) as write,
                ):
                    run, future = worker.start_now(kind, "scheduled")
                    self.assertEqual(future.result(5)["status"], "success", worker.detail(run["id"]))
                    write.assert_called_once_with([{"record_id": "recKnown", "fields": {status_field: "已完成"}}])
                self.assertEqual(cloud.rows["recKnown"]["备注"], "人工数据")

    def test_plain_text_runs_preserve_internal_newlines_order_and_non_text_changes(self):
        from lan_bitable_template_portal.zhihang_data_sync import matches

        def compare(value, other):
            return matches({"检查项目": value}, {"检查项目": other})

        runs = [{"type": "text", "text": "温度\n"}, {"type": "text", "text": "湿度\n"}]
        self.assertTrue(compare("温度\n湿度", runs))
        self.assertTrue(compare(runs, "温度\n湿度"))
        self.assertFalse(compare("温度湿度", runs))
        self.assertFalse(compare(runs, list(reversed(runs))))
        self.assertFalse(compare("温度", [{"type": "url", "text": "温度", "link": "https://fixture.invalid"}]))
        self.assertTrue(compare(["B", "A"], ["A", "B"]))
        self.assertFalse(compare(["A", "B"], "AB"))

    def test_concurrent_edit_waits_without_writing_and_retries_original_batch(self):
        record_id = "recExisting"
        before = self.records["event:1"] | {"事件标题": "原记录"}
        self.cloud.rows[record_id] = before.copy()

        def edit_before_read(ids):
            self.cloud.rows[record_id]["事件标题"] = "人工修改"
            return [self.cloud.get(key) for key in ids]

        with patch.object(self.cloud, "batch_get", side_effect=edit_before_read):
            receipt, future = self.worker.start_now("event", "scheduled")
            self.assertEqual(future.result(5)["status"], "pending_verify")
        run_id = receipt["id"]
        self.assertEqual(self.cloud.rows[record_id]["事件标题"], "人工修改")
        self.assertEqual(self.cloud.update_batches, [])
        self.assertEqual(self.worker.detail(run_id)["checks"]["同步飞书原表"]["冲突字段"], "事件标题")

        self.cloud.rows[record_id] = before.copy()
        run = self.store.get_document(NS, "run:" + run_id)
        self.store.put_document(NS, "run:" + run_id, dict(run, next_attempt=""))
        self.assertEqual([f.result(5)["status"] for f in self.worker.kick()], ["success"])
        self.assertEqual([row["id"] for row in self.worker.history()], [run_id])
        self.assertEqual(self.cloud.rows[record_id], self.records["event:1"])
        self.assertEqual(self.cloud.update_batches, [[record_id]])
        self.assertEqual(self.cloud.created, 0)

    def test_partial_create_visibility_waits_for_original_receipt(self):
        self.records["event:2"] = self.records["event:1"] | {"事件ID": "2"}
        preview = self.enqueue("preview")
        self.cloud.fail_after_create = True
        interrupted = self.enqueue("sync", preview["id"])
        self.assertEqual(interrupted["status"], "pending_verify")
        delayed = self.cloud.rows.pop("recNew2")
        self.cloud.fail_after_create = False
        self.assertEqual(self.enqueue("sync", preview["id"])["status"], "pending_verify")
        self.cloud.rows["recNew2"] = delayed
        recovered = self.enqueue("sync", preview["id"])
        self.assertEqual((recovered["id"], recovered["status"]), (interrupted["id"], "success"))
        self.assertEqual(len(self.cloud.create_batches), 1)
        self.assertEqual(self.worker.managed("event"), {})
        self.assertIn("recNew1", self.cloud.rows)

    def test_cleans_only_owned_rows_with_verified_creation_receipt(self):
        first = self.enqueue("preview")
        self.assertEqual(self.enqueue("sync", first["id"])["status"], "success")
        self.records = {"event:2": {"事件ID": "2", "事件标题": "事件二", "发生时间": TODAY + " 08:30"}}
        preview = self.enqueue("preview")
        self.assertEqual(preview["counts"]["delete"], 1)
        self.assertEqual(self.enqueue("sync", preview["id"])["status"], "success")
        self.assertEqual(self.cloud.deleted, ["recNew1"])
        self.assertIn("recManual", self.cloud.rows)

    def test_preserves_a_manual_column_changed_during_update_on_later_cleanup(self):
        first = self.enqueue("preview")
        self.assertEqual(self.enqueue("sync", first["id"])["status"], "success")
        self.records["event:1"]["事件标题"] = "更新后的事件标题"

        def read_batch(ids):
            self.cloud.rows["recNew1"]["备注"] = "现场手填"
            return [self.cloud.get(key) for key in ids]

        with patch.object(self.cloud, "batch_get", side_effect=read_batch):
            _, future = self.worker.start_now("event", "scheduled")
            self.assertEqual(future.result(5)["status"], "success")
        self.assertEqual(self.cloud.rows["recNew1"]["事件标题"], "更新后的事件标题")
        self.assertEqual(self.cloud.rows["recNew1"]["备注"], "现场手填")

        self.records = {"event:2": {"事件ID": "2", "事件标题": "事件二", "发生时间": TODAY + " 08:30"}}
        preview = self.enqueue("preview")
        self.assertEqual(preview["counts"]["delete"], 0)
        self.assertEqual(self.enqueue("sync", preview["id"])["status"], "success")
        self.assertIn("recNew1", self.cloud.rows)

    def test_empty_data_and_disabled_settings_leave_cloud_unchanged(self):
        self.records.clear()
        self.assertEqual(self.enqueue("preview")["status"], "failed")
        self.assertEqual(self.cloud.created, 0)
        self.worker.configure("event", {"confirmed": False})
        with self.assertRaises(SyncError):
            self.worker.configure("event", {"enabled": True})
        with self.assertRaises(SyncError):
            self.worker.enqueue("event", "sync", "unconfirmed")

    def test_empty_event_diagnostics_remain_on_failed_receipt_and_cannot_sync(self):
        self.worker.pull = None

        def pull(kind, now, *, report, preview):
            self.assertTrue(preview)
            report("事件近30天结果核验", 有效记录=0)
            raise ZhihangSourceError("empty", "没有可同步记录")

        with patch.object(self.worker, "_pull", side_effect=pull), patch.object(
                self.worker, "cloud", side_effect=AssertionError("empty result reached Bitable")):
            result = self.enqueue("preview")
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["stage"], "事件近30天结果核验")
        self.assertEqual(result["checks"], {"事件近30天结果核验": {"有效记录": 0}})
        self.assertEqual(result["rows"], [])
        with self.assertRaises(SyncError):
            self.worker.enqueue("event", "sync", result["id"])

    def test_inspection_preview_accepts_equivalent_legacy_rows_and_preserves_metadata(self):
        old = {"楼栋": "A楼", "工单名称": "电气日常巡检", "巡检类型": "日常巡检",
               "计划区间": TODAY + " 08:00-" + TODAY + " 09:00", "工单状态": "待巡检"}
        current = old | {"工单状态": "正常完成", "序号": 1}
        self.cloud.rows = {
            "first": old | {"序号": 4, "自动编码": "one"},
            "second": old | {"序号": 8, "自动编码": "two"},
        }
        original_list_all = self.cloud.list_all
        self.cloud.list_all = lambda path="records": (
            [{"field_name": field, "type": 2 if field == "序号" else 1} for field in current]
            if path == "fields" else original_list_all(path))
        self.worker.pull = lambda kind, now: {"inspection": {identity("inspection", current): current}}
        self.worker.configure("inspection", {"confirmed": True})

        def run(mode, preview_id=""):
            started, future = self.worker.start_now("inspection", mode, preview_id)
            if future:
                future.result(5)
            return self.worker.detail(started["id"])

        snapshot = deepcopy(self.cloud.rows)
        preview = run("preview")
        self.assertEqual(preview["status"], "success")
        self.assertEqual(preview["counts"]["update"], 2)
        self.assertEqual(preview["checks"]["核对飞书业务键"]["业务相同的额外原表记录"], 1)
        self.assertEqual(self.cloud.rows, snapshot)

        original_update = self.cloud.update

        def fail_second(record_id, fields):
            if record_id == "second":
                raise ConnectionError("connection dropped before second write")
            original_update(record_id, fields)

        with patch.object(self.cloud, "update", side_effect=fail_second):
            interrupted = run("sync", preview["id"])
        self.assertEqual(interrupted["status"], "pending_verify")
        saved = self.store.get_document(NS, "run:" + interrupted["id"])
        self.store.put_document(NS, "run:" + interrupted["id"], dict(saved, next_attempt=""))
        restarted = self.make_service()
        self.addCleanup(restarted.close)
        restarted.pull = self.worker.pull
        with patch.object(self.cloud, "update", wraps=original_update) as update:
            for future in restarted.kick():
                future.result(5)
        self.assertEqual(restarted.detail(interrupted["id"])["status"], "success")
        update.assert_called_once()
        self.assertEqual(update.call_args.args[0], "second")
        self.assertEqual(self.cloud.created, 0)
        self.assertEqual(self.cloud.deleted, [])
        self.assertEqual(self.cloud.rows, {
            record_id: row | {"工单状态": "正常完成"} for record_id, row in snapshot.items()})
        self.assertEqual(run("preview")["counts"]["update"], 0)

        self.cloud.rows["second"]["工单状态"] = "人工核对"
        snapshot = deepcopy(self.cloud.rows)
        conflict = run("preview")
        self.assertEqual(conflict["status"], "failed")
        self.assertEqual(conflict["checks"]["核对飞书业务键"]["同键原表记录"], 2)
        self.assertEqual(self.cloud.rows, snapshot)

    def test_bitable_pagination_refuses_a_truncated_batch(self):
        client = ZhihangBitable()
        pages = iter([{"items": [{"record_id": "rec1"}], "has_more": True, "total": 3, "page_token": "next"},
                      {"items": [{"record_id": "rec2"}], "has_more": False, "total": 3}])
        client.request = lambda *args, **kwargs: next(pages)
        with self.assertRaisesRegex(SyncError, "分页未读全"):
            client.list_all()

    def test_h_duty_drill_preview_never_creates_schema_and_sync_is_repeatable(self):
        class DrillTable(Cloud):
            def __init__(self):
                super().__init__()
                self.rows = {"empty": {}, "old": {"演练编号": "old", "文本": "历史资料"}}
                self.schema = {"文本": 1}

            def list_all(self, path="records"):
                if path == "fields":
                    return [{"field_name": name, "type": field_type} for name, field_type in self.schema.items()]
                return super().list_all(path)

            def request(self, method, path, body, params=None):
                if path == "fields":
                    self.schema[body["field_name"]] = body["type"]
                    return {}
                return super().request(method, path, body, params)

        cloud = DrillTable()
        current = {"演练编号": "new-drill", "文本": "机柜单路断电", "创建人": h_drill.CREATOR}
        worker = h_drill.HDutyDrillSync(self.store, cloud=lambda table: cloud,
                                       pull=lambda kind, now: {kind: {identity(kind, current): current}})
        self.addCleanup(worker.close)
        worker._session_revision = lambda: "fixture"

        def run(mode, preview_id=""):
            started = worker.enqueue(h_drill.KIND, mode, preview_id=preview_id)
            with worker.lock:
                active = worker.active.get(h_drill.TABLE)
            if active:
                active[1].result(5)
            return worker.detail(started["id"])

        preview = run("preview")
        self.assertEqual(preview["status"], "success")
        self.assertEqual(cloud.schema, {"文本": 1})
        self.assertEqual(cloud.created, 0)
        self.assertEqual(run("sync", preview["id"])["status"], "success")
        self.assertEqual(cloud.created, 1)
        self.assertEqual(cloud.rows["old"], {"演练编号": "old", "文本": "历史资料"})
        self.assertEqual(cloud.rows["empty"], {})
        self.assertEqual(run("preview")["counts"]["create"], 0)
        self.assertEqual(len(worker.settings(h_drill.KIND)["times"]), 48)
        self.assertFalse(worker.settings(h_drill.KIND)["enabled"])

    def test_h_duty_login_does_not_replace_shared_zhihang_session(self):
        worker = h_drill.HDutyDrillSync(self.store)
        self.addCleanup(worker.close)
        shared = h_drill.auth.DEFAULTS | {"token": "shared-token"}
        self.store.put_document("plan_convergence", "credentials", shared)
        with patch.object(h_drill, "_credentials", return_value=({}, {})):
            worker.save_login("h-token")
        revision = worker.config_revision()
        self.assertEqual(self.store.get_document("plan_convergence", "credentials"), shared)
        self.store.put_document("plan_convergence", "credentials", shared | {"token": "new-shared-token"})
        self.assertEqual(worker._config()["token"], "h-token")
        self.assertEqual(worker.config_revision(), revision)
