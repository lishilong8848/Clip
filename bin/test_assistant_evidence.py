"""No network, no outbound messages, real permission and extraction code."""
import io
import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

sys.path.insert(0,str(Path(__file__).resolve().parent))
from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_project import route, statistics, audit, table_answer
from lan_bitable_template_portal.assistant_monthly_tables import _table
from lan_bitable_template_portal.assistant_evidence import (
    full_rows, project_query, resources, ding_evidence, keywords, attachment_parts, SCOPES)
from lan_bitable_template_portal.dingtalk_inbox import digest
from lan_bitable_template_portal.assistant_shared_read import shared_query_actor,reader_actor


def test_actor(modules=('links','dingtalk_messages')):
    return reader_actor(shared_query_actor(dict(id='tester',modules=list(modules),scopes=list(SCOPES),is_admin=False)))


class EvidenceTests(unittest.IsolatedAsyncioTestCase):
    def test_named_source_prefer_registered_id(self):
        catalog=[{'table_id':'tblzk7WrXxNWQy6V','name':'新名称'}, {'name':'年度维护计划','table_id':'tblCopy'}]
        self.assertEqual(_table(catalog,'配置年度维护计划','年度维护计划'),catalog[0])
        with self.assertRaises(ValueError):
            _table([catalog[1],catalog[1]],'年度维护计划')

    def test_no_partial_count(self):
        with self.assertRaises(AssistantError):
            full_rows(SimpleNamespace(read=lambda *a,**kw:{'complete':False}),test_actor(),{'table_id':'test'},['类型'])
        rows=[['r1',['1.23','A']],['r2',['1.27','A']],['r3',['5','B']]]
        self.assertIn('合计 金额合计 7.5（有效 3 条）',statistics(['金额','仓库'],rows,'sum','金额','仓库'))
        self.assertIn('A 2 条',statistics(['金额','仓库'],rows,'count','','仓库'))

    def test_inline_reference_and_write_guards(self):
        old={'status':'completed','_project_query':{'kind':'maintenance','month':'2025-02','refs':['old']}}
        def pick(q,**kw):
            return route({'question':q,**kw},old,test_actor())
        self.assertEqual(pick('这两项未完成的维护具体是哪些')['action'],'detail')
        self.assertEqual(pick('核实这些是否漏同步，不发群')['action'],'audit')
        self.assertIsNone(pick('这两项核对后发给主管'))
        self.assertIsNone(pick('继续核对这些',feishu_topic='elsewhere'))
        self.assertIsNone(pick('继续核对这些',file_ids=['file']))
        self.assertEqual(pick('查多维表“巡检记录”')['kind'],'table')

    def test_old_ids_rechecked_and_permissions_not_inherited(self):
        actor=test_actor()
        tables=Mock()
        with self.assertRaises(AssistantError):
            project_query(tables,None,actor,{'action':'directory'},True)
        with self.assertRaises(AssistantError):
            project_query(tables,None,{}, {'action':'directory'})
        tables.table.return_value={'name':'设备','category':'工程','table_id':'tbl1'}
        tables.read.side_effect=[{'fields':['设备名']},{'complete':True,'items':[]}]
        with self.assertRaises(AssistantError):
            project_query(tables,None,actor,dict(action='rows',table_id='tbl1',fields=['设备名'],refs=['recLost']))
        self.assertFalse(tables.request.called)
        parts,notes=resources(tables,test_actor([]),{},[{}],[])
        self.assertTrue(notes and not parts)
        self.assertFalse(tables.request.called)

    def test_original_ding_permissions_alias_and_recalls(self):
        with tempfile.TemporaryDirectory() as root:
            store=SimpleNamespace(db_path=Path(root)/'state.db')
            store.get_document=lambda *a:dict(profile='u',accounts={'u':{'room':{}}})
            room=digest('u','room')
            store.list_documents=lambda _:[{'payload':dict(room=room,mid='recalled')}]
            c=sqlite3.connect(Path(root)/'dingtalk_inbox.sqlite3')
            c.execute('create table messages(room,mid,raw,stamp)')
            c.execute('create table outcomes(room,mid,result,version)')
            for mid in ('recalled','approved'):
                payload=json.dumps({'conversationId':'room','messageId':mid,'sender':'不得公开',
                    'text':'【设备变更】状态：结束\n【名称】A楼电源切换\n【内容】切换完成\n【进度】设备已恢复'})
                c.execute('insert into messages values(?,?,?,?)',(room,mid,payload,1797094800))
            c.commit()
            c.close()
            def messages(actor):
                return ding_evidence(store,actor,'2026-12',keywords('电源切换'),SCOPES)[0]
            self.assertEqual(messages(test_actor([])),[])
            self.assertEqual(len(messages(test_actor())),1)
            self.assertNotIn('不得公开',str(messages(test_actor())))

    def test_workbook_negation_and_origin(self):
        from openpyxl import Workbook
        book=Workbook()
        for _ in range(29):
            book.active.append(['本次任务完成'])
        book.active.append(['B楼厂家未到场，未进行测试'])
        raw=io.BytesIO()
        book.save(raw)
        content=raw.getvalue()
        table=Mock()
        table.service._http_client.request_bytes.return_value=(content,'application/octet-stream')
        file={'file_token':'fake','size':len(content),'name':'总结.xlsx','url':'https://invalid.example/file'}
        with self.assertRaises(ValueError):
            attachment_parts(table,file,[])
        table.service._http_client.request_bytes.assert_not_called()
        file['url']='https://open.feishu.cn/open-apis/drive/v1/medias/fake/download'
        lines,complete=attachment_parts(table,file,['总结'])
        self.assertTrue(complete)
        self.assertIn('第30行 B楼厂家未到场',lines[0])

    async def test_no_confident_claim_without_proof(self):
        data={'计划':[['WH123','照明','测试','E楼','年','未开始','','']],
              '通告维保统计表':[['A楼','已完成']],'sources':['测试']}
        with patch('openclaw_service.assistant.lighthouse_project.json_model',new=AsyncMock(return_value={
                'items':[dict(id='WH123',status='疑似漏同步',refs=[0],why='A楼完成')]})):
            result=await audit(None,{},dict(question='核实'),AsyncMock(return_value=data),
                               dict(month='2026-01',refs=['R']))
        self.assertIn('待核实',result['answer'])
        self.assertNotIn('疑似漏同步',result['answer'])

    async def test_other_registered_business_followup(self):
        actor=test_actor()
        call=AsyncMock(side_effect=[
            [{'name':'设备质量台账','table_id':'a','category':'资产'}],
            {'name':'设备质量台账','fields':['状态','楼栋']},
            {'name':'设备质量台账','items':[['r1',['完成','A楼']],['r2',['完成','A楼']]],'links':[],'notes':[]}])
        with patch('openclaw_service.assistant.lighthouse_project.json_model',new=AsyncMock(return_value={
                'op':'count','group':'楼栋','fields':['状态','楼栋'],'filters':[]})):
            result=await table_answer(None,actor,{'question':'查多维表设备质量台账，按楼栋统计'},call,{})
        self.assertIn('A楼 2 条',result['answer'])
        state=route({'question':'只看其中待审核的'},dict(status='completed',**result),actor)
        self.assertEqual(state['refs'],['r1','r2'])


    def test_closed_pair_requires_same_subject_time_and_unique_reference(self):
        from openclaw_service.assistant.lighthouse_project import closed_occurrence
        name='B楼转换开关定期测试维护'
        start,end='2026-08-12 10:12:30','2026-08-12 11:31:14'
        row=['BG-260812-102','B楼转换开关定期测试变更','B楼',start,end,'结束',name]
        ding=[[start[5:],row[1],'开始',name,'准备完成'],[end[5:],row[1],'结束',name,'已完成']]
        data={'通告变更统计表':[row],'钉钉':ding}
        self.assertIsNotNone(closed_occurrence(data,'B楼',name))
        self.assertIsNone(closed_occurrence(data,'C楼',name))
        ding[1][0]='08-12 11:31:15'
        self.assertIsNone(closed_occurrence(data,'B楼',name))
        ding[1][0]=end[5:]
        data['通告变更统计表'].append(row)
        self.assertIsNone(closed_occurrence(data,'B楼',name))

    def test_report_results_separate_buildings_and_ignore_unrelated_subject(self):
        from openclaw_service.assistant.lighthouse_project import report_facts
        info={'关联材料':[{'来源':'作业总结','上游':'AB楼切换开关测试',
          '摘录':['第9行 A楼未进行测试','第9行 B楼开关切换时间:23S','第9行 B楼开关切换时间:12S']}],
          '钉钉':[['01-02 12:05:10','B楼切换开关','更新','开关切换','B楼开关切换已完成']]}
        self.assertEqual(report_facts(info,'A楼','A楼切换开关','开关切换')[2],'')
        self.assertEqual(report_facts(info,'B楼','B楼切换开关','开关切换')[2],'01-02 12:05:10')
        self.assertIsNone(report_facts(info,'A楼','A楼水质分析','水质抽查'))

    def test_excerpts_cache_is_owner_and_source_bound(self):
        from lan_bitable_template_portal.assistant_tables import AssistantTables
        tables=AssistantTables(Mock(),Mock())
        fn=Mock(return_value=(['测试证据'],True))
        item={'file_token':'a','size':13,'name':'总结.xlsx'}
        for owner in ('one','one','two'):
            tables.attachment_excerpt(owner,item,['总结'],fn)
        tables.attachment_excerpt('one',dict(item,file_token='b'),['总结'],fn)
        self.assertEqual(fn.call_count,3)
        tables.store.put_document.assert_not_called()

    async def test_completed_batches_not_whole_plan_even_if_model_disagrees(self):
        data={'计划':[['WH123','B楼消防泵月度检测','检测','B楼','月','未开始','','']],
              '通告变更统计表':[['BG-261109-112','B楼消防泵检测第一阶段','B楼','开始','结束','结束','已完成']],
              'sources':['测试']}
        with patch('openclaw_service.assistant.lighthouse_project.json_model',new=AsyncMock(return_value={
                'items':[dict(id='WH123',status='疑似漏同步',refs=[0],why='已完成')]})):
            result=await audit(None,{},dict(question='核实'),AsyncMock(return_value=data),
                               dict(month='2026-11',refs=['R']))
        self.assertIn('待核实',result['answer'])
        self.assertNotIn('疑似漏同步',result['answer'])
