"""Isolated checks for both private read channels. No live credentials or sends."""
import io
import unittest
from unittest.mock import patch
from PIL import Image
from openclaw_service.assistant import lighthouse_insights as insights
from openclaw_service.assistant.lighthouse_chart import render_chart
from openclaw_service.assistant.lighthouse_project import route
from openclaw_service.assistant.lighthouse_ai import AssistantError
from lan_bitable_template_portal import assistant_graph as graph
from lan_bitable_template_portal.repair_parts import project_outbound
from lan_bitable_template_portal.assistant_tables import RECHECK, CHECKED_BASES


class Memory:
    def __init__(self):
        self.data={}

    def get_document(self,ns,key):
        return self.data.get((ns,key))

    def put_document(self,ns,key,item):
        self.data[ns,key]=item

    def put_documents(self,ns,items,only_missing=False):
        for k,v in items.items():
            if not only_missing or (ns,k) not in self.data:
                self.put_document(ns,k,v)

    def list_documents(self,ns,key_prefix=''):
        return [{'payload':v} for (n,k),v in self.data.items() if n==ns and k.startswith(key_prefix)]


class Insights(unittest.TestCase):
    def setUp(self):
        self.actor=dict(id='one',scopes=['D','E'],modules=['links'],_shared_business_queries=True)
        self.store=Memory()

    def test_private_preferences_cross_channel_scope_revocation_and_reset(self):
        a=self.actor
        insights.preference(self.store,a,'记住我的偏好 D楼，按专业，图文')
        self.assertEqual(insights.defaults(self.store,dict(a,channel='feishu:p2p'))[1],
                         dict(scopes=['D'],group='专业',style='图文'))
        self.assertFalse(insights.defaults(self.store,dict(a,id='two'))[1])
        self.assertNotIn('scopes',insights.defaults(self.store,dict(a,scopes=['E']))[1])
        with self.assertRaises(AssistantError):
            insights.preference(self.store,a,'记住我的偏好 A楼')
        insights.preference(self.store,a,'清除我的偏好')
        self.assertFalse(insights.defaults(self.store,a)[1])

    def test_rate_contributions_and_missing_baseline(self):
        data={'2026-11':{'maintenance':dict(total=10,done=10,by_building={'D楼':[10,10,0]})},
              '2026-12':{'maintenance':dict(total=20,done=18,by_building={'D楼':[8,10,0],'E楼':[10,10,0]},
                                         unfinished=['项目甲'])}}
        stats=insights.monthly_stats(data,['maintenance'])
        note=''.join(insights.explain(stats))
        self.assertIn('下降 10.00',note)
        self.assertIn('D楼（+10.00',note)
        self.assertIn('项目甲',note)
        data['2026-11']['maintenance']['retained']=True
        stats=insights.monthly_stats(data,['maintenance'])
        self.assertNotIn('下降',''.join(insights.explain(stats,True)))
        self.assertIsNone(insights.chart_for(stats,'D楼',''))

    def test_chart_units_missing_points_and_grouped_comparison(self):
        window={'months':['2026-12'],'grain':'month','comparisons':['yoy','mom']}
        s=insights.table_stat(dict(name='维修',points={'2025-12':0,'2026-11':6,'2026-12':8}),'count','',window)
        chart=insights.chart_for([s],'E楼','同比环比')
        self.assertEqual([a['values'][0] for a in chart['series']],[8,0,6])
        for spec in [chart,dict(kind='trend',labels=['甲','乙','丙'],series=[dict(values=[-1,None,4])]),
                     insights.chart_for([dict(name='工单',groups={'D':5,'E':8},group='楼栋',op='count')],'','排名')]:
            image=Image.open(io.BytesIO(render_chart(spec)))
            self.assertGreater(image.width,700)
            self.assertIsNotNone(image.crop((16,16,500,80)).convert('L').point(lambda v:255-v).getbbox())

    def test_recheck_keeps_evidence_without_learning_user_claim(self):
        old=dict(operation_id='old',status='completed',_stats=[dict(name='演练',op='count',total=1)])
        new=dict(answer='2',_stats=[dict(name='演练',op='count',total=2)])
        run=dict(_turn=dict(operation_id='fresh',question='回答不准确：总计99'),_check_parent=old)
        insights.record_check(self.store,self.actor,run,new)
        self.assertIn('从 1 变为 2',new['answer'])
        self.assertNotIn('99',new['answer'].split('反馈')[0])
        item=self.store.list_documents('lighthouse_ai','query-recheck:')[0]['payload']
        self.assertEqual(item['after'],{'演练':'2'})
        self.assertFalse(self.store.list_documents('lighthouse_ai','source-alias:'))

    def test_trace_exact_edges_permissions_and_deduplication(self):
        def row(rid,**fields):
            return dict(record_id=rid,fields={'楼栋':'D楼',**fields})
        rows={'event':[row('recE',事件发生时间='2026-12-20',事件编号='E7')],
              'repair':[row('recR',维修单号='R7',关联事件单='recE'),row('recBad',关联事件单='recE,recX')],
              'follow':[row('recF',**{'维修汇总记录ID-L':'recR'})],
              'repair_notice':[row('recN',**{'维修汇总记录ID-L':'recOther'})]}
        results={k:(v,k,'') for k,v in rows.items()}
        part=dict(repairId='recR',followupId='recF',scope='D',specialty='暖通',name='部件',specification='',unit='件',
                  lines=[dict(id='row',used=1,quantity=1,documents=dict(purchase='recP',inbound='recI',outbound='recO'))])
        for _ in range(2):
            project_outbound(self.store,{'items':[part]})
        project_outbound(self.store,{'items':[dict(part,followupId='recOther',lines=[
            dict(id='x',documents=dict(purchase='recWrong'))])]})
        actor=dict(self.actor,_parts_professions=None,_business_write_access=dict(scopes=['D'],modules=['repair_management']))
        q=route({'question':'追溯2026年12月事件转检修和采购全流程'},None,actor)
        self.assertEqual(q['months'],['2026-12'])
        with patch.object(graph,'read_graph',return_value=results):
            def read(a):
                return '\n'.join(graph.trace(None,self.store,a,q)['lines'])
            result=read(actor)
            self.assertIn('涉及 1 个项目',result)
            self.assertIn('1 个项目未找到',result)
            self.assertIn('采购 1 张，入库 1 张，出库 1 张',result)
            self.assertNotIn('采购 1 张',read(dict(actor,_parts_professions=('电气',))))
            self.assertNotIn('采购 1 张',read(self.actor))
            with self.assertRaises(AssistantError):
                read(dict(actor,modules=[]))
        self.assertIsNone(route({'question':'删除事件追溯全流程'},None,actor))

    def test_explicit_new_scope_and_ranking_followup(self):
        from openclaw_service.assistant.lighthouse_scope import resolve_scopes
        from openclaw_service.assistant.lighthouse_monthly import monthly_request,monthly_reply
        q='2026年12月各楼维护完成率是多少'
        self.assertEqual(resolve_scopes(self.actor,q,['D']),['D','E'])
        spec=monthly_request({'question':q})
        self.assertEqual(spec['metrics'],['maintenance'])
        self.assertTrue(spec['by_building'])
        self.assertTrue(insights.EXPLAIN.fullmatch('按楼栋排名'))
        data={'maintenance':dict(total=3,done=2,unknown=0,by_building={'D楼':[1,2,0],'E楼':[1,1,0]})}
        answer=monthly_reply(dict(spec,rank=True),['D','E'],data)['answer']
        self.assertLess(answer.index('E楼 1/1'),answer.index('D楼 1/2'))

    def test_supplied_reference_never_returns_unrelated_projects(self):
        q=route(dict(question='追溯事件 SJ261209-501 转检修全流程'),None,self.actor)
        self.assertEqual(q['reference'],'SJ261209-501')
        self.assertEqual(q['months'],['2026-12'])
        rows={k:([],k,'') for k in graph.COLS}
        rows['event'][0].append({'record_id':'recA','fields':{'事件发生时间':'2026-12-09','事件编号':'SJ261209-500'}})
        with patch.object(graph,'read_graph',return_value=rows):
            lines=graph.trace(None,self.store,self.actor,q)['lines']
        self.assertIn('未唯一匹配',lines[-1])

    def test_revision_change_or_missing_revision_invalidates_cached_data(self):
        from bin.test_assistant_tables import TableTests
        t=TableTests()
        t.setUp()
        tables=t.tables
        tables.watch_changes=True
        rev=[11]
        orig=tables.request
        def request(method,url,**kw):
            if url.endswith('/apps/baseABC'):
                return {'app':{'revision':rev[0]}}
            return orig(method,url,**kw)
        tables.request=request
        def read():
            data=tables.read(self.actor,dict(table_id='tblEquipment',fields=['楼栋'],complete=True))
            return len(data['items']),data['freshness']['all_cache_hits']
        self.assertEqual(read(),(1,False))
        self.assertEqual(read(),(1,True))
        rev[0]+=1
        t.records.clear()
        tables._versions.clear()
        self.assertEqual(read(),(0,False))
        t.records.append(dict(record_id='recD2',fields={'楼栋':'D楼'}))
        rev[0]+=1
        token=RECHECK.set(True)
        checked=CHECKED_BASES.set(set())
        try:
            self.assertEqual(read(),(1,False))
        finally:
            CHECKED_BASES.reset(checked)
            RECHECK.reset(token)
        rev[0]=None
        tables._versions.clear()
        self.assertEqual(read(),(1,False))
        t.records.clear()
        self.assertEqual(read(),(0,False))
