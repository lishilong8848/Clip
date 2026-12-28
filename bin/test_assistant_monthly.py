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
                    ack = await stream.submit(QUESTION)
                    await asyncio.wait_for(stream.finish(),3)
                turn = (await stream.runtime.conversation(stream.actor))['turns'][-1]
                self.assertEqual(turn['status'],'completed',turn.get('error'))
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
