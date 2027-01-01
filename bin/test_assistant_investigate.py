import unittest
import json
import sqlite3
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from lan_bitable_template_portal.assistant_crosscheck import crosscheck
from lan_bitable_template_portal.assistant_operations import BUSINESS
from lan_bitable_template_portal.assistant_shared_read import shared_query_actor, reader_actor
from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_project import route
from openclaw_service.assistant.lighthouse_sources import SCOPES
from lan_bitable_template_portal.assistant_crosscheck import overlap


class TestOverlap(unittest.TestCase):
    def test_same_number_conflicting_statuses_stay_unknown(self):
        current = {"A1": {"Name": "甲", "Status": "运行"}}
        snapshots = [("A1", {"Name": "甲", "Status": "运行"}), ("A1", {"Name": "甲", "Status": "停止"})]
        self.assertEqual(overlap(current, snapshots, ["Name", "Status"]),
                         {"same": set(), "different": set(), "unknown": {"A1"}, "absent": set()})

    def test_same_name_different_ids_and_empty_input(self):
        current = {"A1": {"Name": "同名", "Status": "运行"}}
        snapshots = [("B1", {"Name": "同名", "Status": "运行"})]
        self.assertEqual(overlap(current, snapshots, ["Name", "Status"]),
                         {"same": set(), "different": set(), "unknown": set(), "absent": {"A1"}})
        self.assertEqual(overlap({}, [], ["Name"]),
                         {"same": set(), "different": set(), "unknown": set(), "absent": set()})

    def test_exclusive_partition_and_blank_values(self):
        current = {"same": {"N": "x", "S": "y"}, "diff": {"N": "x", "S": "y"}, "blank": {"N": " ", "S": "y"}, "gone": {"N": "x", "S": "y"}}
        snapshots = [("same", {"N": "x", "S": "y"}), ("diff", {"N": "z", "S": "y"}), ("blank", {"N": "", "S": "y"})]
        result = overlap(current, snapshots, ["N", "S"])
        self.assertEqual(result, {"same": {"same"}, "different": {"diff"}, "unknown": {"blank"}, "absent": {"gone"}})
        groups = [result[k] for k in ("same", "different", "unknown", "absent")]
        self.assertEqual(sum(map(len, groups)), len(set(current)))
        self.assertTrue(all(groups[i].isdisjoint(groups[j]) for i in range(4) for j in range(i + 1, 4)))


class TestEvidence(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = SimpleNamespace(db_path=Path(self.tmp.name)/'local.sqlite3')
        self.actor = reader_actor(shared_query_actor(dict(id='actor',scopes=list(SCOPES),modules=['links'],is_admin=False)))
        self.tables = Mock()
        self.tables.base.return_value='base'
        self.item = dict(table_id=BUSINESS['rounds'][0],name='轮巡',category='业务')
        self.db=sqlite3.connect(self.store.db_path)
        self.addCleanup(self.db.close)
        self.db.execute('CREATE TABLE repair_snapshot_records(source_key,record_id,payload_json,updated_at)')
        self.fields=['轮巡状态','实际开始时间','标题（名称）','楼栋']
        self.rows=[dict(record_id='rec1',fields={'轮巡状态':'结束','实际开始时间':'2026-12-01','楼栋':'A楼'}),
                   dict(record_id='rec2',fields={'轮巡状态':'开始','实际开始时间':'2026-11-01','楼栋':'B楼'})]

    def add(self, rid, base='base', table=None, floor='A楼', label='结束'):
        payload=dict(record_id=rid,source_table_id=table or self.item['table_id'],source_app_token=base,
                     raw_fields={'轮巡状态':'optABC','楼栋':floor},display_fields={'轮巡状态':label})
        self.db.execute('INSERT INTO repair_snapshot_records VALUES(?,?,?,?)',
                        ('notice_target.polling',rid,json.dumps(payload),1785000000))
        self.db.commit()

    def run_check(self,**options):
        with patch('lan_bitable_template_portal.assistant_crosscheck._supplement',return_value=[]):
            return crosscheck(self.tables,self.store,self.actor,self.item,self.rows,self.fields,options)

    def test_visible_label_month_wrong_base_and_unknown(self):
        self.add('rec1')
        self.add('rec2',base='old')
        self.add('rec2',table='tblForeign')
        rows,notes=self.run_check(month='2026-12',focus='same')
        self.assertEqual(rows,self.rows[:1])
        self.assertIn('一致 1',str(notes))
        self.assertNotIn('optABC',str(notes))
        self.assertEqual(self.run_check(focus='absent')[0],self.rows[1:])
        self.add('rec1',label='不同版本')
        self.assertEqual(self.run_check(focus='unknown')[0],self.rows[:1])
        with self.assertRaises(AssistantError):
            self.run_check(month='2026-13')

    def test_unavailable_or_wrong_sources_never_become_zero(self):
        self.add('rec1',base='other')
        with self.assertRaises(AssistantError):
            self.run_check(focus='absent')
        self.actor['_business_write_access']['modules']=[]
        self.add('rec1')
        with self.assertRaises(AssistantError):
            self.run_check(focus='different')

    def test_scoped_local_record_never_crosses_buildings(self):
        self.actor['scopes']=['A']
        self.add('rec1',floor='B楼')
        self.assertEqual(self.run_check(focus='same')[0],[])

    def test_strict_fallback(self):
        from lan_bitable_template_portal.assistant_crosscheck import alternate_numbers
        from lan_bitable_template_portal.assistant_relations import BUSINESS_KEYS
        a,k,b,f=BUSINESS_KEYS[0]
        self.tables.table.return_value=dict(table_id=b,name='备用工单',category='业务')
        with patch('lan_bitable_template_portal.assistant_operations.indexed_rows',
                   return_value=([{'fields':{f:'EX123'}}],{})) as read:
            def search(filters):
                return alternate_numbers(self.tables,self.actor,dict(table_id=a),filters)
            self.assertEqual(search([[k,'contains','EX123']]),[])
            self.assertEqual(search([[k,'is','EX123'],['状态','is','完成']]),[])
            self.assertEqual(search([['名称','is','EX123']]),[])
            read.assert_not_called()
            self.assertIn('命中 1 条',str(search([[k,'is','EX123']])))
            self.actor['_business_write_access']['modules']=[]
            self.assertEqual(search([[k,'is','EX123']]),[])

    def test_source_failure_not_reported_as_zero(self):
        from lan_bitable_template_portal.assistant_evidence import project_query
        self.tables.table.return_value=self.item
        self.tables.read.return_value={'fields':self.fields}
        query={'action':'rows','table_id':self.item['table_id'],'fields':['轮巡状态'],'verify':{}}
        with patch('lan_bitable_template_portal.assistant_operations.indexed_rows',
                   side_effect=AssistantError('unavailable',503)), patch(
                   'lan_bitable_template_portal.assistant_crosscheck.alternate_numbers',return_value=['同号线索']):
            self.assertTrue(project_query(self.tables,self.store,self.actor,query)['unavailable'])
        with patch('lan_bitable_template_portal.assistant_operations.indexed_rows',
                   side_effect=AssistantError('denied',403)), patch(
                   'lan_bitable_template_portal.assistant_crosscheck.alternate_numbers') as alternate:
            with self.assertRaises(AssistantError):
                project_query(self.tables,self.store,self.actor,query)
            alternate.assert_not_called()


class TestInquiry(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.actor={'_shared_business_queries':True,'id':'demo','scopes':sorted(SCOPES)}
        self.directory=[dict(table_id=BUSINESS[k][0],domain=k,name=n,category='业务',aliases=BUSINESS[k][1])
                        for k,n in [('rounds','轮巡统计表'),('adjust','调整统计表')]]

    def test_no_writes_topics_or_guest(self):
        q='设备轮巡和设备调整各有多少，跟本地快照核对'
        self.assertEqual(route({'question':q},None,self.actor)['action'],'inquiry')
        self.assertIsNone(route({'question':q+'，发给主管'},None,self.actor))
        self.assertIsNone(route({'question':q,'feishu_topic':'external'},None,self.actor))
        self.assertIsNone(route({'question':q},None,{}))

    async def test_directory_only_table_switch_keeps_window_not_other_table_filters_or_ids(self):
        from openclaw_service.assistant.lighthouse_investigate import investigate
        directory = [dict(table_id='x1', name='空压机校验台账', category='甲'),
                     dict(table_id='x2', name='负载试验台账', category='乙')]
        requests = []
        async def read(query):
            if query['action'] == 'directory':
                return directory
            if query['action'] == 'schema':
                return {'fields': ['执行日期','机楼','试验状态'], 'date': '执行日期'}
            self.assertEqual(query['action'], 'rows')
            requests.append(query)
            return {'items': [], 'total': 0, 'notes': []}
        step = {'table_id':'x1','filters':[['校验状态','is','已完成']], 'group':'校验状态',
                'op':'count','date':'校验时间','refs':['private-id'],'scopes':['D']}
        previous = {'status':'completed','_project_query':{'kind':'table',**step,'period':'2026-12'}}
        actor = {**self.actor,'scopes':['D']}
        for question, month in [('那负载试验台账呢？','2026-12'),('11月呢？','2026-11')]:
            turn = {'question':question}
            state = route(turn, previous, actor)
            self.assertEqual(state['action'], 'inquiry')
            result = await investigate(None,actor,turn,read,state,AsyncMock())
            self.assertEqual(requests[-1]['table_id'],'x2')
            self.assertEqual(requests[-1]['analysis']['group'],'试验状态')
            self.assertFalse(requests[-1].get('refs') or requests[-1]['filters'])
            self.assertEqual(requests[-1]['verify']['date'],'执行日期')
            self.assertEqual(requests[-1]['verify']['month'],month)
            previous = {'status':'completed', **result}
        directory.pop()
        with self.assertRaises(AssistantError):
            await investigate(None,actor,{'question':'11月呢？'},read,previous['_project_query'],AsyncMock())
        self.assertEqual(len(requests),2)

    def test_short_followup_never_inherits_a_write_or_unrelated_source(self):
        from openclaw_service.assistant.lighthouse_dialog import data_followup
        prev = {'status':'completed','_project_query':{'kind':'table','table_id':'x1'}}
        self.assertTrue(data_followup('按专业分别统计',prev))
        self.assertFalse(data_followup('按专业分别统计',{**prev,'plan':{'status':'pending'}}))
        self.assertFalse(data_followup('那上个月呢？',{'status':'completed','question':'天气','sources':[{}]}))
        for question in ('发布通知', '发给主管', '按之前的数据提交', '换个问题', '修改这三条记录'):
            self.assertFalse(data_followup(question,prev))

    async def test_failure_isolation_verdict_filter_and_plan_boundaries(self):
        from openclaw_service.assistant.lighthouse_investigate import investigate
        seen=[]
        async def read(request):
            if request['action']=='directory':
                return self.directory
            if request['action']=='schema':
                return {'fields':['楼栋','状态']}
            self.assertEqual(request['action'],'rows')
            seen.append(request)
            if request['table_id']==self.directory[0]['table_id']:
                raise AssistantError('timeout',503)
            return {'items':[], 'total':12,'analysis':['A楼 12 条'],'notes':[]}
        state={'kind':'inquiry','steps':[dict(table_id=t['table_id']) for t in self.directory]}
        with patch('openclaw_service.assistant.lighthouse_project.json_model',
                   new=AsyncMock(return_value={'tasks':[{'source':999,'target':-1}]})):
            answer=await investigate(None,self.actor,{'question':'只看其中本地未找到的，分别按楼栋统计。'},read,state,None)
        self.assertEqual(len(seen),2)
        for query in seen:
            self.assertEqual(query['verify']['focus'],'absent')
            self.assertEqual(query['filters'],[])
            self.assertEqual(query['analysis']['group'],'楼栋')
        self.assertIn('A楼 12 条',answer['answer'])
        self.assertIn('未按零条',answer['answer'])
        self.assertEqual(len(answer['_project_query']['steps']),2)

    def test_followup_cannot_invert_previous_table_even_when_model_reverses(self):
        from openclaw_service.assistant.lighthouse_investigate import _pick
        a,b=self.directory
        prior={a['table_id']:dict(group='状态')}
        plan={'tasks':[{'source':1,'target':0}]}
        q='其中本地未找到的，核对关联的调整统计表。'
        self.assertEqual(_pick(q,self.directory,plan,prior,[]),[(a,q,b['table_id'])])
        q='轮巡统计表核对本地快照，不确定的再核对调整统计表。'
        self.assertEqual(_pick(q,self.directory,plan,{},[]),[(a,q,b['table_id'])])
