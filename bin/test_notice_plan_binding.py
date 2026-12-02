"""Manual-start binding through the production web read and admission routes, with isolated plan data."""
import copy
from datetime import date
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fastapi.testclient import TestClient
import test_planned_notices
from clipflow_backend.main import FastAPIPortalController, PortalRuntime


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
        self.enterContext(patch.object(auth,'account_profile',return_value={'modules':['maintenance'],'level':'L2',
            'specialties':['电气'],'category':'engineer','can_delete_business':False}))
        self.enterContext(patch.object(auth,'scope_allowed',side_effect=lambda session,scope:scope=='C'))
        self.enterContext(patch.object(auth,'is_admin',return_value=False))
        session = {'user':{'open_id':'ou_fixture','name':'隔离测试'},'role':'building','allowed_scopes':['C']}
        controller = FastAPIPortalController(host='127.0.0.1')
        self.enterContext(patch.object(controller,'_current_session',return_value=session))
        self.enterContext(patch.object(controller,'_get_ongoing',return_value=[]))
        self.enqueue = self.enterContext(patch.object(PortalRuntime,'enqueue_initial_message_or_upload_job'))
        self.client = TestClient(controller._build_app())
        self.addCleanup(self.client.close)

    def history(self, source='recPrevious', title=None):
        self.store.upsert_notice_identity({'work_type':'maintenance','notice_type':'维保通告','title':title or self.title,
            'building_codes':['C'],'specialty':'电气','source_record_id':source,'target_record_id':'recAlreadySent',
            'status':'结束'})

    def match(self, title=None, cycle='非计划性'):
        resp=self.client.get('/api/workbench/source-options',params={'scope':'C','work_type':'maintenance',
            'binding_match':'1','building_codes':'C','notice_type':'维保通告','title':title or self.title,
            'specialty':'电气','maintenance_cycle':cycle})
        self.assertEqual(resp.status_code,200,resp.text)
        return resp.json()['data']

    def start(self, *, source='', title=None, cycle='非计划性', ok=True):
        self.count+=1
        day=date.today().isoformat()
        payload={'scope':'C','work_type':'maintenance','action':'start','command_format':'notice_command',
            'manual':True,'manual_id':f'manual_test_{self.count}','operation_id':f'fixture-{self.count}',
            'source_record_id':source,'source_month':self.fixture.month,'manual_binding_required':True,
            'manual_binding_choice':'bind' if source else 'unbound','patch':{'title':title or self.title,
            'notice_type':'维保通告','building_codes':['C'],'maintenance_cycle':cycle,'specialty':'电气',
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
