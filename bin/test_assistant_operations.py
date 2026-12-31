"""Isolated assistant operational questions, authorization, feedback and audit cases."""
import sys
import datetime as dt
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock,Mock,patch
sys.path.insert(0,str(Path(__file__).resolve().parent))
from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_dialog import (
    follow_month,merge_query,reporting_month,remember,resume,review_command)
from openclaw_service.assistant.lighthouse_project import route,table_answer
from openclaw_service.store import AssistantStore
from lan_bitable_template_portal.assistant_operations import (
    inspect_records, indexed_rows, compare_sources, diagnose, endpoint_performance, TZ)
from lan_bitable_template_portal.assistant_shared_read import shared_query_actor, reader_actor
from lan_bitable_template_portal.assistant_tables import AssistantTables


class Operations(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        home=self.enterContext(tempfile.TemporaryDirectory())
        self.store=AssistantStore(Path(home))
        self.actor=reader_actor(shared_query_actor(dict(id='one',is_admin=False,modules=['links'],scopes=['D','E'])))
        self.table={'kind':'table','filters':[['楼栋','is','D楼'],['状态','is','待确认']],
                    'refs':['private-row'],'table_id':'tblDemo','domain':'risk','scopes':['D']}
        self.prev={'status':'completed','operation_id':'abc','_project_query':self.table}
        self.maintenance={'status':'completed','_project_query':dict(kind='maintenance',month='2025-01'),
                          '_monthly_query':dict(metrics=['maintenance'],month='2025-01')}
        self.now=dt.datetime(2026,12,25,tzinfo=TZ)

    def test_replacing_building_not_intersection(self):
        for q in ['E楼呢？','再按E楼统计','换成E楼']:
            f,refs=merge_query(self.table,q,[['楼栋','is','E楼']],['E'])
            self.assertEqual(refs,[])
            self.assertEqual(f,[['状态','is','待确认'],['楼栋','is','E楼']])
        f,refs=merge_query(self.table,'其中只看未完成的',[],['D'])
        self.assertEqual(refs,['private-row'])

    def test_monthly_domain_switch_and_read_only_only(self):
        for k,n in [('training','培训'),('risk','风险排查'),('drill','演练')]:
            q='再按楼栋列出未完成的'+n
            self.assertEqual(follow_month(q,self.maintenance)['metrics'],[k])
        for q in ['再按班组列出未完成的培训','再按楼栋列出未完成的巡检']:
            self.assertNotEqual((route({'question':q},self.maintenance,self.actor) or {}).get('action'),'detail')
        self.assertIsNone(route({'question':'请将这张统计表发送给负责人'},self.prev,self.actor))
        self.assertEqual(reporting_month('2026年12月与上月环比'),'2026-12')

    def test_cross_client_has_no_history_body_or_grants(self):
        remember(self.store,self.actor,self.prev)
        answer=resume(self.store,{**self.actor,'channel':'feishu:oc_demo'})
        self.assertEqual(answer['table_id'],'tblDemo')
        self.assertNotIn('refs',answer)
        for bad in ({**self.actor,'id':'other'},{**self.actor,'scopes':['E']}):
            with self.assertRaises(AssistantError):
                resume(self.store,bad)
        review_command(self.store,self.actor,dict(question='清除查询记忆'),self.prev)
        with self.assertRaises(AssistantError):
            resume(self.store,self.actor)

    def test_feedback_cannot_approve_self_through_shared_read(self):
        q={'question':'补充依据 别名 当班风险','operation_id':'new'}
        for _ in range(2):
            review_command(self.store,self.actor,q,self.prev)
        records=self.store.list_documents('lighthouse_ai',key_prefix='answer-review:')
        self.assertEqual(len(records),1)
        approve=dict(question='确认纠错 '+records[0]['payload']['id'])
        with self.assertRaises(AssistantError):
            review_command(self.store,self.actor,approve,None)
        self.assertFalse(self.store.list_documents('lighthouse_ai',key_prefix='source-alias:'))
        review_command(self.store,{'id':'admin','is_admin':True},approve,None)
        self.assertEqual(self.store.get_document('lighthouse_ai','source-alias:当班风险'),{'table_id':'tblDemo'})

    def test_personal_and_scheduled_checks(self):
        self.assertEqual(route({'question':'运维体检'},None,dict(self.actor,_scheduled_task='x'))['action'],'scan')
        self.assertIsNone(route({'question':'运维体检并发群'},None,dict(self.actor,_scheduled_task='x')))
        self.assertIsNone(route({'question':'运维体检','feishu_topic':'abc'},None,self.actor))
        with self.assertRaises(AssistantError):
            diagnose(self.store,self.actor,'接口耗时')
        self.assertNotIn('lighthouse',str(diagnose(self.store,self.actor,'权限诊断')))

    def test_anomalies(self):
        rows=[dict(record_id='r1',fields={'变更编码':'BG1','状态':'执行中','实际开始时间':'2026-12-11','实际结束时间':'2026-12-10'}),
              dict(record_id='r2',fields={'变更编码':'BG1','状态':'实施中','计划结束时间':'2026-12-20'}),
              dict(record_id='r3',fields={'状态':'实施中','计划结束时间':'2026-12-20','计划延时结束时间':'2026-12-26'}),
              dict(record_id='r4',fields={'剩余库存':'0','采购状态':'采购完成','入库状态':'未入库'})]
        c,items=inspect_records('采购',rows,self.now)
        for name in ['实际结束早于开始','编号重复','超期未结束','到货待入库','库存低于下限或已用尽']:
            self.assertEqual(c[name],1,name)
        self.assertTrue(items)

    def test_repair_and_latency(self):
        c,_=inspect_records('维修底表',[dict(record_id='r',fields={'维修开始时间':'2026-11-01'})],self.now)
        self.assertEqual(c['至少7天无跟进'],1)
        lines=endpoint_performance({'GET /api/repair/123456':dict(count=1,p95_ms=103.4,status_counts={'503':1})})
        self.assertNotIn('123456',str(lines))
        self.assertIn('服务端错误 1',str(lines))

    def test_projection_revalidation(self):
        service=Mock()
        service.state_cache_version.return_value=1
        tables=AssistantTables(service,Mock())
        tables.read=Mock(return_value={'items':[dict(record_id='r',fields={'状态':'完成'})],'complete':True})
        item=dict(table_id='tblDemo',url='test')
        indexed_rows(tables,self.actor,item,['状态'],[])
        self.assertTrue(indexed_rows(tables,self.actor,item,['状态'],[])[1]['cached'])
        self.assertEqual(tables.read.call_count,1)
        indexed_rows(tables,self.actor,item,['状态'],[],True)
        indexed_rows(tables,dict(self.actor,id='another'),item,['状态'],[])
        service.state_cache_version.return_value=2
        indexed_rows(tables,self.actor,item,['状态'],[])
        self.assertEqual(tables.read.call_count,4)

    def test_compare_no_name_join_or_double_count(self):
        tables=AssistantTables(Mock(),Mock())
        tables.table=lambda i:dict(name=i,table_id=i,url=i,category='设备')
        tables.service.state_cache_version.return_value=1
        def read(actor,q,**kw):
            if q.get('metadata_only'):
                return {'fields':['设备编号','名称','状态']}
            raw=['A','B','B'] if q['table_id']=='甲' else ['A','B','C']
            return dict(complete=True,items=[dict(record_id=str(i),fields={'设备编号':k,'状态':q['table_id']}) for i,k in enumerate(raw)])
        tables.read=read
        spec={'keys':[dict(table_id=t,key='设备编号',value='状态') for t in ['甲','乙']]}
        lines=compare_sources(tables,self.actor,spec)['lines']
        self.assertIn('一一匹配 1 项，多条对应 1 项',str(lines))
        self.assertIn('值不同 1 项',str(lines))
        spec['keys'][0]['key']='名称'
        with self.assertRaises(AssistantError):
            compare_sources(tables,self.actor,spec)

    async def test_preserve_workorder(self):
        code='21V-HD8FOC-BG-20261211-192'
        calls=AsyncMock(side_effect=[
            [dict(name='智航变更数据-定时删除刷新',category='计划',table_id='tableA')],
            dict(name='智航变更数据',fields=['工单号','标题']),
            dict(items=[['x',[code,'测试']]],links=[],notes=[])])
        with patch('openclaw_service.assistant.lighthouse_project.json_model',new=AsyncMock(return_value={'fields':['工单号','标题']})):
            await table_answer(None,self.actor,{'question':'查看变更工单'+code},calls,{})
        self.assertEqual(calls.await_args.args[0]['filters'],[['工单号','is',code]])


    def test_shifted_context_only_when_requested(self):
        from openclaw_service.assistant.lighthouse_dialog import reporting_month,merge_query
        from lan_bitable_template_portal.assistant_evidence import format_cell
        self.assertEqual(reporting_month('2025年11月和上月的环比'),'2025-11')
        self.assertEqual(format_cell('排查时间','2025-10-23T15:00:03'),'2025-10-23 15:00:03')
        self.assertEqual(merge_query(self.table,'改看上月',[],['D'])[1],[])
        self.assertIsNone(route({'question':'【定时提醒】运维体检'},self.prev,dict(self.actor,_scheduled_task='x',_scheduled_mode='reminder')))

    def test_cross_checks_never_join_identical_titles_if_ambiguous(self):
        from lan_bitable_template_portal.assistant_operations import cross_checks
        rows={'maintenance':[{'fields':{'楼栋':'B楼','维护总项':'B楼照明检查','计划开始维护时间':'2026-01-01'}}],
              'maintenance_notice':[{'fields':{'楼栋':'B楼','名称':'B楼照明检查','维保状态':'结束',
                '实际开始时间':'2026-01-11','实际结束时间':'2026-01-12'}}]}
        self.assertEqual(len(cross_checks(rows,'2026-01')),1)
        self.assertEqual(len(cross_checks(rows,'2025-01')),0)
        rows['maintenance_notice']*=2
        self.assertFalse(cross_checks(rows,'2026-01'))

    def test_scan_filters_and_partial_scope(self):
        from lan_bitable_template_portal.assistant_operations import scan,BUSINESS
        catalogue=[dict(table_id=BUSINESS['maintenance'][0],name='园区维护底表')]
        client=SimpleNamespace(directory_rows=lambda:catalogue,read=lambda *a,**kw:{'fields':['维护总项','计划开始维护时间','维护实施状态','实际结束时间']})
        row={'record_id':'test','fields':dict(维护总项='设备保养',计划开始维护时间='2026-02-01',维护实施状态='未开始',实际结束时间='2026-02-02')}
        with patch('lan_bitable_template_portal.assistant_operations.indexed_rows',return_value=([row],{})):
            result=scan(client,None,dict(modules=['links']),'2026年2月运维体检')
            self.assertIn('有结束时间但状态未闭环',str(result))
            self.assertIn('未核对库存',str(result))

    def test_diagnostics_only_sorted_redacted_summaries(self):
        import sqlite3
        with tempfile.TemporaryDirectory() as root:
            path=Path(root)/'test.db'
            conn=sqlite3.connect(path)
            conn.execute('create table event_outbox(status,last_error,updated_at)')
            conn.execute('insert into event_outbox values(?,?,?)',('failed','private-text timeout',dt.datetime.now(TZ).timestamp()))
            conn.commit()
            conn.close()
            result=diagnose(SimpleNamespace(db_path=path),{'is_admin':True},'飞书推送失败')
            self.assertIn('超时',str(result))
            self.assertNotIn('private-text',str(result))
