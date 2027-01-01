"""Isolated monthly metrics. No contacts, model calls or real Feishu messages."""
import asyncio
import datetime as dt
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lan_bitable_template_portal.assistant_monthly import monthly_progress
from lan_bitable_template_portal.lighthouse_bridge import PortalAuthority
from lan_bitable_template_portal.state_store import LanPortalStateStore
from lan_bitable_template_portal.zhihang_data_sync import NS, WORKBENCH_DRILL_KEY
from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_monthly import monthly_reply, monthly_request, TZ

QUESTION = '月度指标（演练、维护、风险排查等等）这些完成情况发给我'
NOW = dt.datetime(2026, 12, 28, 9, 8, tzinfo=TZ)


class MonthlyTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.store = LanPortalStateStore(Path(root) / 'test.sqlite')
        self.addCleanup(self.store.shutdown_write_worker)
        self.actor = {'id':'tester', 'scopes':['D','E'], 'modules':['maintenance','drills','risk_inspection']}
        self.host = SimpleNamespace(state_store=self.store, auth_manager=SimpleNamespace(account_profile=lambda _: {}))
        self.query = dict(monthly_request({'question':QUESTION}, now=NOW), scopes=['D'])
        plan = {'period':[2026,12], 'id':'test', 'active':True, 'scopes':['D','E'],
                'assigned':['D:A','D:B','E:A'], 'completed':['D:A','E:A']}
        run = {'mode':'scheduled', 'reference_at':NOW.isoformat(), 'status':'success'}
        self.store.put_documents(NS, {
            'run:d':dict(run,id='d',kind='drill'), 'run:r':dict(run,id='r',kind='risk'),
            WORKBENCH_DRILL_KEY+'d':{'p':plan, 'other':dict(plan,id='nov',period=[2026,11]),
                                      'closed':dict(plan,id='void',active=False)},
            'rows:r':{'one':{'楼栋':'D楼','排查状态':'正常排查完成'},'two':{'楼栋':'D楼','排查状态':'未排查'},
                      'other':{'楼栋':'E楼','排查状态':'已完成'}},
        })
        def item(rid, scope, status, month='12月'):
            return {'record_id':rid,'work_type':'maintenance','display_fields':{
                '楼栋':scope+'楼','维护实施状态':status,'计划维护月份':month}}
        self.store.replace_source_table_snapshot('maintenance',{'ALL':[
            item('a','D','正常结束'), item('b','D','延迟结束'), item('c','D','未开始'),
            item('d','E','正常结束'), item('e','D','正常结束','11月'), item('f','D','已取消')]},
            meta={'source_status':{'status':'success','refreshed_at':NOW.timestamp()}})

    def test_exact_question_month_and_exclusions(self):
        self.assertEqual(self.query['metrics'], ['drill','maintenance','risk'])
        self.assertEqual(monthly_request({'question':'上个月D楼维护完成率'}, now=NOW.replace(month=1)),
                         {'month':'2025-12','metrics':['maintenance']})
        for text in ('本月维护发到运维群','把本月演练完成情况发给王主管','月度指标完成情况导出Excel',
                     '本月风险排查完成情况和上月对比','本月维护完成情况按专业统计','帮我结束本月维护'):
            self.assertIsNone(monthly_request({'question':text}, now=NOW), text)
        for key in ('commands','file_ids','_private_request','_research_mode'):
            self.assertIsNone(monthly_request({'question':QUESTION,key:True}, now=NOW))

    def test_attendance_breakdown_is_not_a_quiz_or_a_write(self):
        result=monthly_request({'question':'按楼栋统计本月培训签到和考试成绩'},now=NOW)
        self.assertEqual(result,{'month':'2026-12','metrics':['training'],'by_building':True})
        self.assertIsNone(monthly_request({'question':'帮我把本月培训标记已完成'},now=NOW))
        self.assertIsNone(monthly_request({'question':'把培训成绩发给主管'},now=NOW))

    def test_training_joins_scoped_courses_by_employee_and_requires_two_receipts(self):
        from lan_bitable_template_portal.assistant_monthly_tables import _reconcile_training
        plan=[(('D','空调'),{'考核方式':'理论考核'}),(('E','空调'),{'考核方式':'理论考核'})]
        def grade(code,who,attend,score):
            return ({code},{'课程':'空调','员工 （文本）':who,'签到':attend,'考试分数':score})
        def control(code,expected,signed,scored):
            return ({code},{'本月培训课程数量':1,'考试目标':expected,'本月需签到人次':expected,
                '已完成考核人次':scored,'已签到人次':signed})
        records=[grade('D','甲',True,{'type':2,'value':[80]}),grade('E','乙',True,100)]
        summary=[control('D',1,1,1),control('E',1,1,1)]
        def calc(data,checks=summary,plans=plan):
            return _reconcile_training(plans,data,checks,'考试目标',NOW)
        ok=calc(records+[records[1]])
        self.assertEqual((ok['done'],ok['total'],ok['unknown'],ok['unclosed']),(2,2,0,2))
        self.assertEqual(ok['attendance'],{'expected':2,'signed':2,'scored':2})
        self.assertNotIn('甲',str(ok))
        no_sign=calc([grade('D','甲',False,90),records[1]],[control('D',1,0,1),summary[1]])
        self.assertEqual((no_sign['done'],no_sign['attendance']['signed']),(1,1))
        no_score=calc([records[0],grade('E','乙',True,None)],[summary[0],control('E',1,1,0)])
        self.assertEqual((no_score['done'],no_score['attendance']['scored']),(1,1))
        for bad in (calc(records[:1]),calc(records+[grade('D','甲',False,None)]),
                    calc(records,summary[:1]),calc(records,plans=plan+[plan[0]])):
            self.assertTrue(bad['partial'])
            self.assertGreater(bad['unknown'],0)
            self.assertNotIn('attendance',bad)

    def test_verified_plan_dates_and_cross_month_risk(self):
        from lan_bitable_template_portal.assistant_monthly_tables import _maintenance_plans,_risks,_exercise
        def source(rows):
            return SimpleNamespace(read=lambda *a,**kw:dict(complete=True,observed_at=NOW.timestamp(),
                items=[dict(record_id=str(i),fields=f) for i,f in enumerate(rows)]))
        def scope(title):
            return [{'name':title,'table_id':'only'}]
        plan={'楼栋':'D楼','计划维护月份':'12月','计划开始维护时间':'2026-12-12','维护实施状态':'正常结束'}
        data=_maintenance_plans(source([plan,dict(plan,计划开始维护时间='2027-12-12',维护实施状态='未开始')]),
            self.actor,'2026-12',scope('【配置】年度维护计划'))
        self.assertEqual((data['done'],data['total']),(1,1))
        row={'楼栋':'D楼','风险排查编码':'1','排查状态':'正常排查完成','排查时间':'2026-12-12','审核时间':'2026-12-13'}
        data=_risks(source([row,row,dict(row,风险排查编码='2',排查时间='2026-11-11'),
            dict(row,风险排查编码='3',审核时间='')]),self.actor,'2026-12',scope('智航风险排查数据'))
        self.assertEqual((data['done'],data['total'],data['unknown']),(1,2,1))
        ex={'实施区域':'E楼','计划ID':'d','班组':'A班','审批状态':'审批完成','执行状态':'已执行','演练状态':'完成','演练年份':'2026','演练月份':'Dec'}
        data=_exercise(source([ex,ex,dict(ex,班组='B班'),dict(ex,计划ID='t',演练状态='终止')]),
            self.actor,'2026-12',scope('智航演练数据-定时删除刷新'))
        self.assertEqual((data['done'],data['total']),(2,2))

    def test_monthly_tasks_and_training_in_daily_reports(self):
        question='看下所有月度任务是不是都已经完成了 维护、演练、培训、风险排查等'
        query=monthly_request({'question':question},now=NOW)
        self.assertEqual(set(query['metrics']),{'maintenance','risk','drill','training'})
        self.assertIsNone(monthly_request({'question':'帮我完成本月维护'},now=NOW))
        self.assertIsNone(monthly_request({'question':'本月培训完成情况发到群里'},now=NOW))
        actor=dict(self.actor,modules=self.actor['modules']+['daily'])
        query.update(scopes=['D'])
        denied=monthly_progress(self.host,self.actor,query)
        self.assertIn('权限',denied['training']['error'])
        missing=monthly_progress(self.host,actor,query)
        self.assertIn('没有可核实',missing['training']['error'])
        for n,status in ((1,'未开始'),(2,'已完成')):
            report={'scope':'D','generated_at':f'2026-12-0{n} 18:00:00','tasks':[
                {'category':'training','task_id':'one','status':status},
                {'category':'learning','task_id':'two','status':'已完成'},
                {'category':'training','task_id':'three','status':'已完成','building_codes':['E']}]}
            self.store.put_document('daily_work_report',f'2026-12-0{n}',{'reports':{'D':report}})
        data=monthly_progress(self.host,actor,query)
        self.assertEqual((data['training']['total'],data['training']['done']),(1,1))
        self.assertTrue(data['training']['partial'])
        text=monthly_reply(query,['D'],data)['answer']
        self.assertIn('尚未全部完成',text)
        self.assertIn('已完成 1/1 项培训任务',text)
        self.assertIn('待核实范围',text)
        self.assertNotIn('100.0%',text)

    async def test_bridge_returns_only_in_scope_totals_and_checks_scope_and_identity(self):
        auth = object.__new__(PortalAuthority)
        auth.client = SimpleNamespace(instance='test',lease='test')
        auth.runtime = self.host
        auth.authorize = AsyncMock(return_value=({},self.actor))
        msg = dict(instance='test',lease='test',action='monthly_progress',payload=self.query)
        result = await auth.dispatch(msg)
        reply = monthly_reply(self.query, ['D'], result)
        self.assertIn('已完成 2/3 项计划（66.7%）', reply['answer'])
        self.assertIn('已完成 1/2 项班组任务', reply['answer'])
        self.assertIn('已完成 1/2 条明细', reply['answer'])
        self.assertNotIn('record_id', str(reply))
        with self.assertRaises(AssistantError):
            await auth.dispatch(dict(msg,payload=dict(self.query,scopes=['A'])))
        auth.authorize.side_effect = AssistantError('expired',403)
        with self.assertRaises(AssistantError):
            await auth.dispatch(msg)

    async def test_registered_training_plan_scoped_and_empty_status_not_passed(self):
        from unittest.mock import Mock
        auth=object.__new__(PortalAuthority)
        auth.client=SimpleNamespace(instance='test',lease='test')
        auth.runtime=self.host
        actor=dict(self.actor,modules=[*self.actor['modules'],'daily'],_shared_business_queries=True)
        auth.authorize=AsyncMock(return_value=({},actor))
        auth.tables=Mock()
        auth.tables.directory_rows.return_value=[{'table_id':'plan','name':'在岗员工-培训考核计划'},
                                                  {'table_id':'draft','name':'在岗员工-培训考核计划（草稿）'}]
        def item(i,building,status):
            return {'record_id':str(i),'fields':{'机房名称':'南通机房','培训年份':'2026年','培训月份':'12月',
                    '楼栋/专业':[building+'楼'],'培训状态（此格为系统修改）':status,'未完成考核人员数量':0}}
        rows=[item(1,'D','已完成培训考核'),item(1,'D','已完成培训考核'),
              item(2,'D','培训结束开始考核'),item(3,'D',''),item(4,'E','已完成培训考核')]
        auth.tables.read.return_value={'source':'/local','complete':True,'items':rows,'observed_at':NOW.timestamp()}
        msg=dict(instance='test',lease='test',action='monthly_progress',payload=dict(self.query,metrics=['training','risk']))
        data=await auth.dispatch(msg)
        self.assertEqual([data['training'][k] for k in ('total','done','unknown')],[3,1,1])
        self.assertEqual(auth.tables.read.call_args.args[1]['table_id'],'plan')
        self.assertEqual(auth.tables.read.call_args.args[0]['scopes'],['D'])
        auth.tables.read.return_value['complete']=False
        result=await auth.dispatch(msg)
        self.assertIn('error',result['training'])
        self.assertEqual(result['risk']['done'],1)

    def test_missing_failed_and_unclassified_not_claimed_as_zero(self):
        self.store.delete_document(NS, WORKBENCH_DRILL_KEY+'d')
        self.store.put_document(NS, 'rows:r', {'x':{'楼栋':'D楼','排查状态':'待人工确认'}})
        self.store.put_document(NS, 'run:fail',dict(id='fail',kind='risk',status='failed',
                                  reference_at=(NOW+dt.timedelta(minutes=10)).isoformat()))
        data = monthly_progress(self.host,self.actor,self.query)
        self.assertIn('error',data['drill'])
        self.assertTrue(data['risk']['retained'])
        self.assertEqual(data['risk']['unknown'],1)
        text = monthly_reply(self.query,['D'],data)['answer']
        self.assertIn('完成状态待核实',text)
        self.assertNotIn('0.0%',text)
        self.assertNotIn('0/0',text)
        restricted = monthly_progress(self.host,dict(self.actor,modules=['maintenance']),self.query)
        self.assertNotIn('total', restricted['risk'])
        self.assertNotIn('total', restricted['drill'])

    def test_approval_scope_preview_and_year_boundaries(self):
        old_plan = {'record_id':'past','work_type':'maintenance','display_fields':{
            '楼栋':'D楼','计划维护月份':'12月','计划开始维护时间':'2025-12-05 09:00:00','维护实施状态':'已完成'}}
        self.store.replace_source_table_snapshot('maintenance',{'ALL':[old_plan]},
            meta={'source_status':{'status':'success','refreshed_at':NOW.timestamp()}})
        self.store.put_document(NS, 'run:new', dict(id='new',kind='risk',status='success',mode='preview',
                                reference_at=(NOW+dt.timedelta(minutes=10)).isoformat()))
        self.store.put_document(NS, 'rows:new', {'x':{'楼栋':'D楼','排查状态':'已完成'}})
        result = monthly_progress(self.host,self.actor,self.query)
        self.assertEqual(result['maintenance']['total'],0)
        self.assertEqual(result['risk']['total'],2)
        old = monthly_progress(self.host,self.actor,dict(self.query,month='2025-12'))
        self.assertTrue(all('error' in row for row in old.values()))
        with self.assertRaises(AssistantError):
            monthly_progress(self.host,self.actor,dict(self.query,metrics=['admin']))

    def test_metric_ellipsis_keeps_period_but_not_prior_records(self):
        from openclaw_service.assistant.lighthouse_monthly import metric_followup
        from openclaw_service.assistant.lighthouse_dialog import follow_month
        january = dt.datetime(2027, 1, 1, 11, 38, tzinfo=TZ)
        first = monthly_request({'question': '上个月培训完成率多少'}, now=january)
        self.assertEqual(first, {'month': '2026-12', 'metrics': ['training']})
        previous = {'status': 'completed', '_monthly_query': {**first, 'by_building': True, 'refs': ['old']}}
        for text, metrics in [('演练呢？', ['drill']), ('那应急演练完成率是多少呢', ['drill']),
                              ('风险排查和维保呢', ['maintenance', 'risk']), ('那在岗培训呢', ['training']),
                              ('那D楼呢？', ['training'])]:
            self.assertEqual(follow_month(text, previous), {
                'month': '2026-12', 'metrics': metrics, 'by_building': True}, text)
        self.assertEqual(metric_followup('本月演练呢？', previous, now=january)['month'], '2027-01')
        for text in ('演练同比和环比', '上月与本月演练对比', '演练通知发给主管', '完成演练',
                     '演练计划怎么修改', '演练的记录明细', '维护关联的钉钉通告呢', '巡检呢', '换个问题，演练呢？'):
            self.assertIsNone(metric_followup(text, previous), text)
        for prior in (None, {'status':'completed'}, {**previous, 'status':'failed'}):
            self.assertIsNone(metric_followup('演练呢？', prior))

    async def test_monthly_metric_switch_read_again_on_both_channels_without_gateway(self):
        from bin.test_lighthouse_stream import StreamTests
        for channel in ('web', 'feishu:oc_fixture'):
            stream = StreamTests()
            await stream.asyncSetUp()
            try:
                stream.actor = dict(self.actor, channel=channel, modules=[*self.actor['modules'], 'daily'],
                                    _shared_business_queries=True)
                stream.runtime.slots = asyncio.Semaphore(0)
                calls = []
                async def read(query, scopes):
                    calls.append((query['month'], query['metrics'], scopes))
                    return {key: {'total': 5, 'done': len(calls), 'unknown': 0} for key in query['metrics']}
                stream.runtime.monthly_reader = read
                for text, metric, scopes in [
                        ('2026年12月D楼培训完成率多少', 'training', ['D']),
                        ('演练呢？', 'drill', ['D']), ('那E楼呢？', 'drill', ['E']),
                        ('那风险排查呢？', 'risk', ['E']), ('维保呢', 'maintenance', ['E'])]:
                    await stream.submit(text)
                    await asyncio.wait_for(stream.finish(), 3)
                    turn = (await stream.runtime.conversation(stream.actor))['turns'][-1]
                    self.assertEqual(turn['status'], 'completed', turn.get('error'))
                    self.assertEqual(calls[-1], ('2026-12', [metric], scopes))
                    self.assertIn(f'已完成 {len(calls)}/5', turn['answer'])
                    self.assertNotIn('_monthly_query', turn)
                self.assertEqual(len(calls), 5)
                self.assertEqual(stream.engine.calls, [])
                with self.assertRaises(AssistantError):
                    await stream.submit('那A楼演练呢？')
                self.assertEqual(len(calls), 5)
            finally:
                await stream.asyncTearDown()
                stream.doCleanups()

    async def test_resend_identical_startup_failure_uses_last_completed_month(self):
        from bin.test_lighthouse_stream import StreamTests
        stream = StreamTests()
        await stream.asyncSetUp()
        try:
            stream.actor = dict(self.actor, channel='feishu:oc_fixture', modules=[*self.actor['modules'], 'daily'])
            read = AsyncMock(return_value={'drill': {'done': 1, 'total': 1, 'unknown': 0},
                                           'training': {'done': 2, 'total': 2, 'unknown': 0}})
            stream.runtime.monthly_reader = read
            await stream.submit('2026年12月D楼培训完成率多少')
            await stream.finish()
            failure = AssistantError('连接校验未完成', 503, category='startup_handshake')
            stream.engine.answer = AsyncMock(side_effect=failure)
            stream.runtime.monthly_reader = None
            await stream.submit('演练呢？')
            await stream.finish()
            stream.runtime.monthly_reader = read
            await stream.submit('演练呢？')
            await stream.finish()
            self.assertEqual(stream.engine.answer.await_count, 1)
            read.assert_awaited_with({'month': '2026-12', 'metrics': ['drill']}, ['D'])
            self.assertEqual(read.await_count, 2)
        finally:
            await stream.asyncTearDown()
            stream.doCleanups()

    async def test_stream_no_gateway_or_model_queue_on_both_channels(self):
        from bin.test_lighthouse_stream import StreamTests
        for channel in ('web', 'feishu:oc_fixture'):
            stream = StreamTests()
            await stream.asyncSetUp()
            try:
                stream.actor = dict(self.actor, channel=channel, is_admin=False)
                stream.runtime.slots = asyncio.Semaphore(0)
                async def metrics(query, scopes):
                    return monthly_progress(self.host,self.actor,{**query,'scopes':scopes})
                stream.runtime.monthly_reader = metrics
                with patch('openclaw_service.assistant.lighthouse_monthly.monthly_request',
                           side_effect=lambda t:monthly_request(t,now=NOW)):
                    ack = await stream.submit('看下所有月度任务是不是都已经完成了 维护、演练、培训、风险排查等')
                    await asyncio.wait_for(stream.finish(),3)
                turn = (await stream.runtime.conversation(stream.actor))['turns'][-1]
                self.assertEqual(turn['status'],'completed',turn.get('error'))
                self.assertIn('培训',turn['answer'])
                self.assertIn('尚未全部完成',turn['answer'])
                self.assertIn('已完成 3/4 项计划',turn['answer'])
                self.assertIn('已完成 2/3 项班组任务',turn['answer'])
                self.assertEqual(turn['answer'].count('09:08'),1)
                self.assertEqual(stream.engine.calls,[])
                if channel.startswith('feishu:'):
                    from lan_bitable_template_portal.feishu_assistant import FeishuAssistant
                    assistant = object.__new__(FeishuAssistant)
                    assistant.runtime = self.host
                    reply = await assistant._turn_reply({'chat_type':'p2p'},None,stream.actor,
                        {'conversation_id':ack['conversation_id']},turn,QUESTION)
                    self.assertIn('已完成 2/3 条明细',reply['text'])
                self.store.put_document(NS, 'rows:r', {'new':{'楼栋':'D楼','排查状态':'正常排查完成'}})
                await stream.submit('只看D楼')
                await asyncio.wait_for(stream.finish(),3)
                next_turn = (await stream.runtime.conversation(stream.actor))['turns'][-1]
                self.assertIn('已完成 1/1 条明细',next_turn['answer'])
                self.assertIn('已完成 2/3 项计划',next_turn['answer'])
                self.assertNotIn('_monthly_query',next_turn)
                self.assertEqual(stream.engine.calls,[])
                self.store.put_document(NS, 'rows:r', {
                    'one':{'楼栋':'D楼','排查状态':'正常排查完成'},'two':{'楼栋':'D楼','排查状态':'未排查'},
                    'other':{'楼栋':'E楼','排查状态':'已完成'}})
            finally:
                await stream.asyncTearDown()
                stream.doCleanups()
