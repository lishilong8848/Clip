"""Manual-start binding through the production web read and admission routes, with isolated plan data."""
import copy
from datetime import date, timedelta
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fastapi.testclient import TestClient
import test_planned_notices
from clipflow_backend.main import FastAPIPortalController, PortalRuntime
from lan_bitable_template_portal.notice_plan_binding import _title_key
from lan_bitable_template_portal.plan_convergence_send import NoticeConvergenceGuard
from upload_event_module.core.notice_titles import NOTICE_SITE_PREFIX, canonical_notice_text, canonical_notice_title, validated_notice_title


class NoticeTitlePrefixTests(unittest.TestCase):
    def test_scoped_site_separators_find_the_unchanged_physical_key_after_v43(self):
        import json
        import sqlite3
        import tempfile
        from contextlib import closing
        from threading import RLock
        from lan_bitable_template_portal.portal_service import MaintenancePortalService
        from lan_bitable_template_portal.state_store import LanPortalStateStore

        class V42(LanPortalStateStore):
            SCHEMA_VERSION = 42

        entries = {}
        for index, site in enumerate(("EA118-数据中心", "EA118_C01-机房", "EA118－C01—数据中心")):
            raw = f"{site}D楼UPS-{index:02d}检查"
            key = raw.lower() + "|cycle:monthly"
            entries[key] = {"memory_name": raw, "maintenance_cycle": "每月", "content": f"原文{index}"}
            self.assertEqual(canonical_notice_title(raw), NOTICE_SITE_PREFIX + raw)
            self.assertEqual(canonical_notice_title(raw, []), NOTICE_SITE_PREFIX + f"D楼UPS-{index:02d}检查")
            with self.assertRaisesRegex(ValueError, "与所选楼栋不符"):
                validated_notice_title(raw, ["A"])

        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "memory.sqlite"
            V42(db).schema_health()
            with closing(sqlite3.connect(db)) as conn, conn:
                conn.execute("INSERT INTO notice_memory VALUES (?,?,?)",
                             ("D楼", json.dumps({"building": "D楼", "items": entries}, ensure_ascii=False), 1))
            store = LanPortalStateStore(db)
            upgraded = store.get_document("notice_memory", "D楼")
            self.assertEqual(set(upgraded["items"]), set(entries))
            service = object.__new__(MaintenancePortalService)
            service._state_store = store
            service._memory_lock = RLock()
            for n, key in enumerate(entries):
                expected = NOTICE_SITE_PREFIX + f"D楼UPS-{n:02d}检查"
                self.assertEqual(upgraded["items"][key]["memory_name"], expected)
                record = {"work_type": "maintenance", "display_fields": {
                    "楼栋": "D楼", "维护总项": expected, "维护周期": "每月"}}
                self.assertEqual(service._get_record_memory(record)["content"], f"原文{n}")
            self.assertEqual(store.get_document("notice_memory", "D楼"), upgraded)

    def test_selected_scope_only_changes_the_leading_building(self):
        for code in "ABCDEH":
            with self.subTest(code=code):
                expected = NOTICE_SITE_PREFIX + code + "楼核对B楼联络信号"
                for title in ("核对B楼联络信号", "EA118机房" + code + "栋核对B楼联络信号", expected):
                    self.assertEqual(validated_notice_title(title, [code, code]), expected)
                with self.assertRaisesRegex(ValueError, "与所选楼栋不符"):
                    validated_notice_title("EA118机房110站联调", [code])
                with self.assertRaisesRegex(ValueError, "与所选楼栋不符"):
                    validated_notice_title("EA118机房－F楼检查", [code])
                with self.assertRaisesRegex(ValueError, "具体事项"):
                    validated_notice_title(NOTICE_SITE_PREFIX, [code])
        for buildings in (["110"], ["A", "B"], ["A", "110"], ["园区（ABCDE楼）"], []):
            with self.subTest(buildings=buildings):
                for body in ("月度检查", "B楼／110站联调"):
                    self.assertEqual(validated_notice_title(body, buildings), NOTICE_SITE_PREFIX + body)

    def test_upload_all_types_rewrite_only_the_title_section(self):
        for kind in ("维保通告", "变更通告", "上电通告", "下电通告", "上下电通告", "设备调整", "设备轮巡", "设备检修", "事件通告"):
            field = "标题" if kind in {"设备轮巡", "设备检修", "事件通告"} else "名称"
            text = f"【{kind}】状态：更新\r\n【{field}】 月度检查 \r\n【内容】 月度检查，参照H楼记录"
            with self.subTest(kind=kind):
                expected = text if kind == "事件通告" else text.replace(" 月度检查 ", " " + NOTICE_SITE_PREFIX + "C楼月度检查 ", 1)
                self.assertEqual(canonical_notice_text(text, kind, ["C楼"]), expected)

    def test_single_batch_and_deferred_upload_reject_wrong_floor_before_io(self):
        from upload_event_module.services import feishu_service as feishu
        kind = "维保通告"
        wrong = feishu.NoticePayload(text="【名称】B楼月度检查", buildings=["A楼"])
        valid = feishu.NoticePayload(text="【名称】月度检查", buildings=["H楼"])
        with patch.object(feishu, "check_token_status", side_effect=AssertionError("unexpected authentication")), \
             patch.object(feishu, "_send_robot_message", side_effect=AssertionError("unexpected delivery")):
            for ok, error in [feishu.create_bitable_record_by_payload(kind, wrong),
                              feishu.update_bitable_record_by_payload("rec-old", kind, wrong)]:
                self.assertFalse(ok)
                self.assertIn("A楼", error)
            creates = feishu.batch_create_bitable_records_by_payload(kind, [valid, wrong])
            updates = feishu.batch_update_bitable_records_by_payload(kind, [("rec-old", valid), ("rec-other", wrong)])
            for batch in [creates, updates]:
                self.assertEqual(len(batch), 2)
                self.assertFalse(any(ok for ok, _ in batch))
                self.assertIn("A楼", batch[1][1])
            self.assertEqual(valid.text, "【名称】" + NOTICE_SITE_PREFIX + "H楼月度检查")
            self.assertIn("A楼", feishu.send_robot_message_by_payload(kind, wrong)["last_robot_error"])

    def test_qt_final_confirmation_uses_the_current_selection_without_editing_the_copy(self):
        from upload_event_module.ui.main_window_workflow import MainWindowWorkflowMixin
        window = Mock()
        window._pending_cache_refresh = False
        window._resolve_upload_fields_from_cache.side_effect = lambda data, fields: fields
        window._normalize_buildings_value.side_effect = list
        window._resolve_robot_group_choice_for_upload.return_value = None
        data = {"record_id": "rec-original", "notice_type": "设备调整", "text": "【名称】B楼风机检查"}
        MainWindowWorkflowMixin.do_feishu_upload(window, data, None, "update", buildings=["H楼"])
        self.assertIn("机房H楼", window.show_message.call_args.args[0])
        window._resolve_robot_group_choice_for_upload.assert_not_called()
        window._restore_screenshot_dialog_after_group_choice_cancel.assert_called_once()
        self.assertEqual(data["text"], "【名称】B楼风机检查")
        MainWindowWorkflowMixin.do_feishu_upload(window, data, None, "update", buildings=["B楼"])
        payload = window._resolve_robot_group_choice_for_upload.call_args.args[1]
        self.assertEqual(payload.text, "【名称】" + NOTICE_SITE_PREFIX + "B楼风机检查")
        self.assertEqual(data["record_id"], "rec-original")

    def test_existing_qt_notice_uses_structured_scope_for_display_only(self):
        from upload_event_module.ui.display_state import build_notice_display_snapshot
        old = {"record_id":"recOriginal", "target_record_id":"recOriginal", "buildings":["H楼"],
               "notice_type":"维保通告", "text":"【维保通告】状态：更新\n【名称】风机巡查\n【位置】A楼联络点"}
        self.assertEqual(build_notice_display_snapshot(old)["title"], NOTICE_SITE_PREFIX+"H楼风机巡查")
        self.assertIn("【名称】风机巡查", old["text"])

    def test_history_form_uses_building_fields_and_never_the_location_or_entry(self):
        from lan_bitable_template_portal.portal_service import MaintenancePortalService
        service = MaintenancePortalService.__new__(MaintenancePortalService)
        for fields, expected in [({"机楼-L":"C楼"}, "C楼检查"), ({"涉及楼栋":["A楼","H楼"]}, "检查"),
                                 ({"楼栋":"110站"}, "检查"), ({}, "检查")]:
            record = {"record_id":"recOriginal", "scope":"D", "display_fields":{"名称":"检查","位置":"E楼",**fields}}
            form = service._target_record_form_fields(work_type="maintenance", notice_type="维保通告", target_record=record)
            self.assertEqual(form["title"], NOTICE_SITE_PREFIX+expected)
            self.assertEqual(record["display_fields"]["名称"], "检查")

    def test_maintenance_plan_projection_and_explicit_multi_building_titles(self):
        from lan_bitable_template_portal.portal_service import MaintenancePortalService
        from lan_bitable_template_portal.workbench_lite import _draft_from_record
        service = MaintenancePortalService.__new__(MaintenancePortalService)
        record = {"work_type":"maintenance", "display_fields":{"维护总项":"设备联调", "楼栋":"A楼"}}
        record["title"] = service._maintenance_title(record)
        self.assertEqual(record["title"], NOTICE_SITE_PREFIX + "A楼设备联调")
        self.assertEqual(_draft_from_record(record)["title"], NOTICE_SITE_PREFIX + "设备联调")
        for text in ("A楼、B楼联调", "A楼 / 110站联调", "A楼至H楼检查", "A楼、A楼、D楼巡查", "A楼及B／C楼联调"):
            with self.subTest(text=text):
                with self.assertRaisesRegex(ValueError, "多个楼栋"):
                    validated_notice_title(text, ["A"])
                self.assertEqual(validated_notice_title(text, ["A","B"]), NOTICE_SITE_PREFIX + text)
        self.assertEqual(validated_notice_title("A楼设备联调（参考B楼方案）", ["A"]),
                         NOTICE_SITE_PREFIX + "A楼设备联调（参考B楼方案）")

        from lan_bitable_template_portal.portal_service import PortalError
        with self.assertRaisesRegex(PortalError, "多个楼栋"):
            service.create_action_job({"action":"start", "work_type":"maintenance", "manual":True,
                "notice_type":"维保通告", "title":"A楼、B楼联调", "building_codes":["A"]})
        with self.assertRaisesRegex(PortalError, "多个楼栋"):
            PortalRuntime._execute_local_notice_upload({"action_type":"update", "data_dict":{
                "record_id":"recOriginal", "notice_type":"维保通告", "text":"【名称】A楼、B楼联调", "buildings":["A楼"]}})

    def test_title_prefix_and_legacy_plan_matching(self):
        for original, expected in (
            ('消防报警系统维护', 'EA118_C01机房消防报警系统维护'),
            ('EA118机房A栋消防报警系统维护', 'EA118_C01机房A栋消防报警系统维护'),
            ('EA118数据中心AB楼电池检查', 'EA118_C01机房AB楼电池检查'),
            ('EA118-110KV阿里中天变例行维护', 'EA118_C01机房110KV阿里中天变例行维护'),
            ('EA118_C01机房H楼 → A-E楼联调', 'EA118_C01机房H楼 → A-E楼联调'),
            ('EA118_C01机房', 'EA118_C01机房'),
        ):
            with self.subTest(original=original):
                self.assertEqual(canonical_notice_title(original), expected)
                self.assertEqual(canonical_notice_title(expected), expected)
        self.assertEqual(_title_key('EA118机房A楼消防报警系统维护', ['A']),
                         _title_key('EA118_C01机房A楼消防报警系统维护', ['A']))

    def test_clipboard_normalizes_title_without_rewriting_other_sections(self):
        before = '【维保通告】状态：更新\n【名称】  EA118机房A楼维护\n【内容】EA118机房B楼通报\n'
        after = before.replace('EA118机房A楼维护','EA118_C01机房A楼维护')
        self.assertEqual(canonical_notice_text(before, '维保通告'), after)
        event = before.replace('维保通告','事件通告')
        self.assertEqual(canonical_notice_text(event, '事件通告'), event)


class BindingWebTests(unittest.TestCase):
    title = 'EA118机房C楼HVDC均充维护通告（非计划性）'

    def setUp(self):
        self.fixture = test_planned_notices.PlannedNativeTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.service = self.fixture.service
        self.store = self.service._state_store
        self.plan = {'record_id':'recCurrent','work_type':'maintenance','display_fields':{
            '维护总项':'HVDC均充维护','楼栋':'C楼','专业':'电气','维护周期':'每月',
            '计划维护月份':self.fixture.month,'维护实施状态':'未开始'}}
        self.fixture.records = []
        self.count = 0
        self.enterContext(patch.object(PortalRuntime,'state_store',self.store))
        self.enterContext(patch.object(PortalRuntime,'service',self.service))
        self.enterContext(patch('clipflow_backend.main.LanPortalStateStore',return_value=self.store))
        auth = PortalRuntime.auth_manager
        self.enterContext(patch.object(auth,'account_profile',return_value={'modules':['maintenance','change'],'level':'L2',
            'specialties':['电气'],'category':'engineer','can_delete_business':False}))
        self.enterContext(patch.object(auth,'scope_allowed',side_effect=lambda session,scope:scope=='C'))
        self.enterContext(patch.object(auth,'is_admin',return_value=False))
        session = {'user':{'open_id':'ou_fixture','name':'隔离测试'},'role':'building','allowed_scopes':['C']}
        controller = FastAPIPortalController(host='127.0.0.1')
        self.enterContext(patch.object(controller,'_current_session',return_value=session))
        self.enterContext(patch.object(controller,'_get_ongoing',return_value=[]))
        self.controller = controller
        self.enqueue = self.enterContext(patch.object(PortalRuntime,'enqueue_initial_message_or_upload_job'))
        self.client = TestClient(controller._build_app())
        self.addCleanup(self.client.close)
        convergence = Mock()
        convergence._check_records.return_value = {'records':[{'hits':[{'id':'fixture-plan'}]}]}
        guard = NoticeConvergenceGuard(self.service, self.store, lambda: convergence)
        self.enterContext(patch.object(self.service, '_notice_plan_guard', guard.check, create=True))

    def history(self, source='recPrevious', title=None):
        self.store.upsert_notice_identity({'work_type':'maintenance','notice_type':'维保通告','title':title or self.title,
            'building_codes':['C'],'specialty':'电气','source_record_id':source,'target_record_id':'recAlreadySent',
            'status':'结束'})

    def test_paste_start_returns_v2_fragment_and_legacy_html_without_sending(self):
        text = f'【维保通告】状态：开始\n【名称】{self.title}\n【位置】C楼机房'
        form = {'scope':'C', 'work_type':'maintenance', 'month':self.fixture.month, 'paste_text':text}
        with patch.object(self.controller, '_ensure_source_snapshot_background'), \
             patch.object(self.controller, '_reconcile_orphan_started_items'), \
             patch.object(self.service, 'query_records', return_value={'records': [], 'ongoing': []}):
            v2 = self.client.post('/workbench-lite/parse', data=form, headers={'Accept':'application/json'})
            legacy = self.client.post('/workbench-lite/parse', data=form, headers={'Sec-Fetch-Dest':'iframe'})
        self.assertEqual(v2.status_code, 200, v2.text)
        detail = v2.json()['data']['fragments']['detail']
        self.assertIn('id="lite-notice-form"', detail)
        self.assertIn(self.title, detail)
        self.assertEqual(legacy.status_code, 200)
        self.assertIn('text/html', legacy.headers['content-type'])
        self.assertIn('id="lite-notice-form"', legacy.text)
        self.enqueue.assert_not_called()

    def test_wrong_floor_paste_is_a_correctable_request_error(self):
        with patch.object(self.controller, '_ensure_source_snapshot_background'):
            for area in ("", "【位置】C楼机房", "【楼栋/范围】C楼"):
                response = self.client.post('/workbench-lite/parse', data={
                    "scope": "C", "work_type": "change",
                    "paste_text": f"【变更通告】状态：开始\n【名称】EA118机房D楼检查\n{area}",
                }, headers={"Accept": "application/json"})
                self.assertEqual(response.status_code, 400, response.text)
                self.assertIn("EA118_C01机房C楼", response.json()["error"])
        self.enqueue.assert_not_called()

    def match(self, title=None, cycle='非计划性', *, work='maintenance', **options):
        resp=self.client.get('/api/workbench/source-options',params={'scope':'C','work_type':work,
            'binding_match':'1','building_codes':'C','notice_type':'变更通告' if work=='change' else '维保通告',
            'title':title or self.title,'specialty':'电气','maintenance_cycle':cycle,**options})
        self.assertEqual(resp.status_code,200,resp.text)
        return resp.json()['data']

    def start(self, *, source='', title=None, cycle='非计划性', ok=True, work='maintenance', month=None):
        self.count+=1
        day=date.today().isoformat()
        payload={'scope':'C','work_type':work,'action':'start','command_format':'notice_command',
            'manual':True,'manual_id':f'manual_test_{self.count}','operation_id':f'fixture-{self.count}',
            'source_record_id':source,'source_month':month or self.fixture.month,'manual_binding_required':True,
            'manual_binding_choice':'bind' if source else 'unbound','patch':{'title':title or self.title,
            'notice_type':'变更通告' if work=='change' else '维保通告','building_codes':['C'],'maintenance_cycle':cycle,'specialty':'电气','level':'低',
            'execution_party':'自维','start_time':f'{day}T09:00','end_time':f'{day}T09:30',
            'content':'设备维护','reason':'现场处理','impact':'无','progress':'开始'}}
        calls=self.enqueue.call_count
        resp=self.client.post('/api/workbench-actions',json=payload,headers={'Origin':'http://testserver'})
        if not ok:
            self.assertGreaterEqual(resp.status_code,400,resp.text)
            self.assertEqual(calls,self.enqueue.call_count)
            return resp.json()
        self.assertEqual(resp.status_code,202,resp.text)
        job=self.service.get_job(resp.json()['data']['job_id'])
        self.assertEqual(job['request'].get('source_record_id') or '',source)
        self.assertEqual(job['request']['manual_binding_choice'],payload['manual_binding_choice'])
        return job

    def test_unplanned_history_without_current_candidate_can_start_independently(self):
        self.assertFalse(self.match()['required'])
        self.history()
        match=self.match();self.assertFalse(match['required']);self.assertEqual(match['items'],[])
        self.start()

    def test_prefix_variants_find_the_same_current_plan_id(self):
        self.fixture.records = [self.plan]
        self.plan['display_fields']['维护总项'] = 'EA118_C01机房C楼HVDC均充维护'
        for name in ('HVDC均充维护', 'EA118机房C栋HVDC均充维护', 'EA118_C01机房HVDC均充维护',
                     'EA118_C01机房C楼HVDC均充维护通告'):
            with self.subTest(name=name):
                match = self.match(name, cycle='每月')
                self.assertEqual(match['recommended']['source_record_id'], 'recCurrent')
                self.assertTrue(match['required'])
        self.assertIsNone(self.match('EA118_C01机房B楼HVDC均充维护', cycle='每月')['recommended'])
        self.enqueue.assert_not_called()

    def test_unplanned_notice_can_confirm_monthly_candidate_before_first_send(self):
        self.history()
        self.fixture.records=[self.plan]
        match=self.match();self.assertFalse(match['required'])
        self.assertEqual(match['recommended']['source_record_id'],'recCurrent')
        self.start(source='recCurrent')
        self.plan['display_fields']['维护实施状态']='已完成'
        self.assertIsNone(self.match()['recommended'])
        self.start(source='recCurrent',ok=False)

    def test_manual_choice_still_checks_building_profession_and_concrete_interval(self):
        self.fixture.records=[self.plan]
        for key,conflict in [('楼栋','E楼'),('专业','暖通'),('维护周期','每季')]:
            with self.subTest(key=key):
                fields=self.plan['display_fields']
                original=fields[key];fields[key]=conflict
                self.assertFalse(self.match(cycle='每月')['required'])
                self.assertIsNone(self.match(cycle='每月')['recommended'])
                self.start(cycle='每月',source='recCurrent',ok=False)
                fields[key]=original

    def test_manual_search_can_confirm_a_differently_named_monthly_plan(self):
        self.fixture.records=[self.plan]
        title='临时现场检查通告（非计划性）'
        match=self.match(title)
        self.assertFalse(match['required'])
        self.assertIsNone(match['recommended'])
        response=self.client.get('/api/workbench/source-options',params={
            'work_type':'maintenance','scope':'C','month':self.fixture.month,'q':'HVDC'})
        self.assertEqual(response.status_code,200,response.text)
        items=response.json()['data']['items']
        self.assertEqual([item['source_record_id'] for item in items],['recCurrent'])
        self.start(source=items[0]['source_record_id'],title=title)

    def test_diesel_short_title_can_bind_new_current_change_plan(self):
        today=date.today()
        previous=today.replace(day=1)-timedelta(days=1)
        title='EA118机房C楼柴发空载测试'
        def plan(record_id, day, **fields):
            return {'record_id':record_id,'work_type':'change','display_fields':{
                '变更简述':'EA118机房C楼12台柴油发电机组月度空载测试变更','变更楼栋':'C楼',
                '专业':'电气','变更进度':'未开始','计划开始日期（阿里）':f'{day} 09:00',**fields}}
        self.store.upsert_notice_identity({'work_type':'change','notice_type':'变更通告','title':title,
            'building_codes':['C'],'specialty':'电气','source_record_id':'recPrevious',
            'target_record_id':'recPreviousTarget','status':'结束'})
        self.fixture.records=[
            plan('recCurrent',today),plan('recPrevious',previous),
            plan('recWrongScope',today,变更楼栋='D楼'),plan('recWrongProfession',today,专业='暖通'),
            plan('recLoadTest',today,变更简述='C楼柴发带载测试变更'),
        ]
        suggestion=self.match(title,'',work='change')
        self.assertFalse(suggestion['required'])
        self.assertEqual(suggestion['recommended']['source_record_id'],'recCurrent')
        result=self.match(title,'',work='change',manual_plan_options='1',q='柴发空载测试',month=f'{previous.month}月')
        self.assertEqual([item['source_record_id'] for item in result['items']],['recCurrent'])
        job=self.start(source='recCurrent',title=title,cycle='',work='change',month=f'{previous.month}月')
        self.assertEqual(job['request']['source_month'],self.fixture.month)
        self.start(source='recPrevious',title=title,cycle='',work='change',ok=False)
        self.fixture.records.append(plan('recSecond',today,变更简述='C楼6台柴油发电机组空载测试变更'))
        self.assertIsNone(self.match(title,'',work='change')['recommended'])
        self.assertEqual(self.match('C楼12台柴发空载测试','',work='change')['recommended']['source_record_id'],
                         'recCurrent')
        self.store.upsert_notice_identity({'work_type':'change','notice_type':'变更通告',
            'title':'EA118机房C楼12台柴油发电机组月度空载测试变更',
            'building_codes':['C'],'source_record_id':'recCurrent','target_record_id':'recAlreadySent','status':'开始'})
        result=self.match(title,'',work='change',manual_plan_options='1',q='柴发空载测试')
        self.assertEqual([item['source_record_id'] for item in result['items']],['recSecond'])
        self.start(source='recCurrent',title=title,cycle='',work='change',ok=False)

    def test_available_exact_source_does_not_prevent_an_independent_start(self):
        self.plan['display_fields']['维护总项']='HVDC均充维护通告（非计划性）'
        self.fixture.records=[self.plan]
        self.history()
        match=self.match()
        self.assertFalse(match['required'])
        self.assertEqual(match['recommended']['source_record_id'],'recCurrent')
        self.start()

    def test_explicitly_unplanned_exact_same_title_is_optional_even_after_binding(self):
        self.plan['display_fields']['维护总项']='HVDC均充维护通告（非计划性）'
        self.fixture.records=[self.plan]
        match=self.match(cycle='月度')
        self.assertFalse(match['required']);self.assertEqual(match['recommended']['source_record_id'],'recCurrent')
        self.history(source='recCurrent')
        self.assertFalse(self.match(cycle='月度')['required'])
        self.assertIsNone(self.match(cycle='月度')['recommended'])
        self.start(cycle='月度')
        self.start(cycle='月度',source='recCurrent',ok=False)

    def test_real_current_plan_only_accepts_its_eligible_source(self):
        title='EA118机房C楼HVDC均充维护通告（计划内）'
        other=copy.deepcopy(self.plan);other['record_id']='recOther';other['display_fields']['维护总项']='滤网清洁'
        self.fixture.records=[self.plan,other]
        self.assertTrue(self.match(title,cycle='每月')['required'])
        self.start(title=title,cycle='每月',ok=False)
        self.start(title=title,cycle='每月',source='recOther',ok=False)
        self.start(title=title,cycle='每月',source='recCurrent')
        self.history(source='recCurrent',title=title)
        self.assertTrue(self.match(title,cycle='每月')['required'])
        self.assertIsNone(self.match(title,cycle='每月')['recommended'])
        self.start(title=title,cycle='每月',source='recCurrent',ok=False)
        self.start(title=title,cycle='每月',ok=False)

    def test_negations_cycle_only_prior_month_and_unrelated_names(self):
        self.fixture.records=[self.plan]
        for suffix in ('（非计划性）','【非计划】','(计划外)','（不属于本期计划）'):
            with self.subTest(suffix=suffix):
                self.assertFalse(self.match('HVDC均充维护通告'+suffix,cycle='每月')['required'])
        # No affirmative marker or title similarity can fabricate a current plan.
        self.assertFalse(self.match('与历史无关的检查（计划内）',cycle='每月')['required'])
        match=self.match('HVDC均充维护',cycle='非计划性')
        self.assertFalse(match['required']);self.assertIsNotNone(match['recommended'])
        self.plan['display_fields']['维护总项']='非计划停机预防检查'
        self.assertTrue(self.match('非计划停机预防检查',cycle='每月')['required'])
        self.plan['display_fields']['计划维护月份']='2020-01'
        self.assertFalse(self.match('非计划停机预防检查',cycle='每月')['required'])


if __name__=='__main__':
    unittest.main()
