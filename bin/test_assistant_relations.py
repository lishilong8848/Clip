import unittest

import time
from unittest.mock import AsyncMock, Mock, patch

from lan_bitable_template_portal.assistant_shared_read import shared_query_actor, reader_actor
from lan_bitable_template_portal.assistant_evidence import project_query
from lan_bitable_template_portal.assistant_operations import compare_sources
from lan_bitable_template_portal.assistant_relations import link_ids
from lan_bitable_template_portal.assistant_tables import AssistantTables
from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_sources import SCOPES
from openclaw_service.assistant.lighthouse_scope import resolve_scopes
from openclaw_service.assistant.lighthouse_project import table_answer, route


TARGET = "tblABC"


class LinkIdsTests(unittest.TestCase):
    def test_none_and_empty_inputs_are_complete(self):
        for value in [None, {}, [], {"link_record_ids": [""]}, {"link_record_ids": []}, [{"link_record_ids": []}]]:
            with self.subTest(value=value):
                self.assertEqual(link_ids(value, TARGET), (set(), True))

    def test_supported_shapes_are_aggregated_and_deduplicated(self):
        value = [
            {"link_record_ids": ["recA1", "", {"record_id": "recB2"}]},
            {"record_id": "recB2"},
            {"record_ids": ["recC3", "recA1"]},
            "recD4",
        ]
        self.assertEqual(link_ids(value, TARGET), ({"recA1", "recB2", "recC3", "recD4"}, True))

    def test_direct_and_dict_link_record_ids(self):
        self.assertEqual(link_ids(["recA1", "recA1"], TARGET), ({"recA1"}, True))
        self.assertEqual(
            link_ids({"link_record_ids": ["recA1", "recA2"]}, TARGET),
            ({"recA1", "recA2"}, True),
        )

    def test_wrong_table_id_is_invalid(self):
        self.assertEqual(link_ids([{"record_id": "recA1", "table_id": "tblOther"}], TARGET), (set(), False))

    def test_malformed_value_is_incomplete_and_excluded_from_result(self):
        for value in ["recA1!", ["recA1!"]]:
            with self.subTest(value=value):
                self.assertEqual(link_ids(value, TARGET), (set(), False))

    def test_non_rec_prefixed_alphanumeric_id_is_invalid(self):
        for value in ["idA1", ["idA1"]]:
            with self.subTest(value=value):
                self.assertEqual(link_ids(value, TARGET), (set(), False))

    def test_nested_table_id_must_match(self):
        value = [{"table_id": "tblOther", "record_ids": ["recA1"]}]
        self.assertEqual(link_ids(value, TARGET), (set(), False))


class RelationsTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.actor = reader_actor(shared_query_actor(dict(id='test', scopes=list(SCOPES), modules=['links'], is_admin=False)))
        self.db = AssistantTables(Mock(), Mock())
        self.meta = {
            'tblA': [dict(name='编号', type=1), dict(name='子项', type=18, related_table='tblB')],
            'tblB': [dict(name='楼栋', type=3), dict(name='父项', type=21, related_table='tblA')],
        }
        self.data = {
            'tblA': [{'record_id': 'rec1', 'fields': {'子项': {'link_record_ids':['rec2','rec2','recForeign']}}},
                     {'record_id': 'rec3', 'fields': {'子项': {}}}],
            'tblB': [{'record_id': 'rec2', 'fields': {'父项': [{'record_ids':['rec1']}]}},
                     {'record_id': 'rec4', 'fields': {'父项': [{'record_id':'rec1'}]}}],
        }
        self.items = [dict(name=name, category='业务', table_id=i, url=f'https://vnet.feishu.cn/base/test?table={i}&view=view{i}')
                      for i, name in [('tblA','【数据源表】园区维修底表'), ('tblB','维修项目跟进记录底表')]]
        self.db.directory_rows = lambda: self.items
        self.db.schema = lambda item, **kw: ('base', self.meta[item['table_id']])
        self.db.request = Mock(side_effect=self.page)

    def page(self, method, path, params, body):
        tid = path.split('/')[-3]
        self.assertTrue(path.endswith('/records/search'))
        self.assertEqual(method, 'POST')
        self.assertEqual(body['view_id'], 'view'+tid)
        self.assertTrue(body['field_names'])
        self.assertNotIn('手机号', body['field_names'])
        return dict(total=2, items=self.data[tid], has_more=False)

    def check(self, **overrides):
        return project_query(self.db, None, self.actor, {'action':'relations','table_id':'tblA','target':'tblB',**overrides})

    def test_duplicate_edges_merged_outside_view_and_restricted_ids_excluded(self):
        result = str(self.check())
        self.assertIn('已关联 1 条', result)
        self.assertIn('共 2 对关联', result)
        self.assertIn('不可见', result)
        self.assertNotIn('rec', result)
        self.assertIn('来源 1 条，已关联 0 条', str(self.check(refs=['rec3'])))
        with self.assertRaises(AssistantError):
            self.check(refs=['recUnknown'])

    def test_one_way_reverse_and_live_schema(self):
        self.meta['tblA'].pop()
        self.meta['tblB'].append(dict(name='手机号', type=18, related_table='tblA'))
        with patch('lan_bitable_template_portal.assistant_relations.INCOMING', [('tblB','tblA')]):
            self.assertIn('反向', str(self.check(target='')))
            self.assertIn('共 2 对关联', str(self.check()))
            self.meta['tblB'][1]['related_table'] = 'tblOther'
            self.assertEqual(self.check()['lines'], [])

    def test_ref_list_confirmed_target_only(self):
        self.meta['tblA'] = [dict(name='关联台账记录ID', type=1)]
        self.meta['tblB'].pop()
        self.data['tblA'][0]['fields'] = {'关联台账记录ID': [{'text':'rec2,rec4'}]}
        with patch('lan_bitable_template_portal.assistant_relations.RECORD_REFS',
                   [('tblA','关联台账记录ID','tblB')]):
            self.assertIn('共 2 对关联', str(self.check()))
        self.assertEqual(self.check()['lines'], [])

    def test_pagination_incomplete_does_not_become_zero(self):
        for page in [dict(items=[],has_more=False,total=4),dict(items=[],has_more=True,page_token='again'),
                     dict(items=self.data['tblA']*2,has_more=False,total=4)]:
            self.db.request.side_effect = lambda *a,**kw: page
            with self.assertRaises(AssistantError):
                self.check()

    def test_personal_permissions_and_cross_base(self):
        self.db.schema = lambda item,**kw: (item['table_id'], self.meta[item['table_id']])
        self.assertEqual(self.check()['lines'], [])
        self.items[1]['name'] = '人员名单'
        with self.assertRaises(AssistantError):
            self.check()
        self.actor['_business_write_access']['scopes'] = ['A']
        with self.assertRaises(AssistantError):
            self.check()
        self.db.request.assert_not_called()

    def test_number_comparison_does_not_mix_unrelated_codes(self):
        for a,b in [('维修单号','事件编号'),('编号','编号'),('自增编码','自增编码'),('ID','ID')]:
            with self.assertRaises(AssistantError):
                compare_sources(self.db,self.actor,dict(keys=[dict(table_id='tblA',key=a),dict(table_id='tblB',key=b)]))

    def test_directory_keeps_valid_table_and_new_id_only(self):
        db = AssistantTables(Mock(),Mock())
        db.store.get_document.return_value = dict(updated_at=time.time(),items=[
            dict(name='暖通设备参数 副本',url='https://vnet.feishu.cn/base/demo?table='+tid)
            for tid in ('tblVbt0SSIy1zEVs','tblNew')])
        self.assertEqual([t['table_id'] for t in db.directory_rows() if '暖通' in t['name']], ['tblNew'])

    async def test_current_name_does_not_inherit_previous_table_or_campus_filter(self):
        q = '查多维表园区维修底表关联了哪些表？'
        self.assertEqual(set(resolve_scopes(self.actor,q)), set(SCOPES))
        self.assertEqual(set(resolve_scopes(self.actor,'查看园区所有维修情况')), set('ABCDE'))
        self.assertEqual(resolve_scopes(self.actor,'查A楼园区维修底表'), ['A'])
        state = {'kind':'table','table_id':'tblB','refs':['rec2']}
        action = route({'question':q},{'status':'completed','_project_query':state},self.actor)
        call = AsyncMock(side_effect=[self.items,dict(lines=['测试'],sources=['测试'])])
        await table_answer(None,self.actor,{'question':q},call,action)
        self.assertEqual(call.await_args.args[0],dict(action='relations',table_id='tblA',refs=[]))

    async def test_previous_filter_is_respected(self):
        q = '其中多少条关联了维修项目跟进记录底表？'
        state = {'kind':'table','table_id':'tblA','refs':['rec3']}
        call = AsyncMock(side_effect=[self.items,dict(lines=['测试'],sources=['测试'])])
        await table_answer(None,self.actor,{'question':q},call,state)
        self.assertEqual(call.await_args.args[0],dict(action='relations',table_id='tblA',target='tblB',refs=['rec3']))

    async def test_exact_title_and_duplicate_category(self):
        from openclaw_service.assistant.lighthouse_project import candidates
        rows = [dict(table_id='tblSummary',name='智航风险排查数据统计',category='汇总'),
                dict(table_id='tblActual',name='智航风险排查数据',category='明细')]
        for q in ['查多维表“智航风险排查数据”，统计全部条数','查多维表智航风险排查数据，统计全部条数']:
            self.assertEqual(candidates(rows, q)[0]['table_id'], 'tblActual')
        rows.append(dict(table_id='tblOther',name='智航风险排查数据',category='副本'))
        call = AsyncMock(return_value=rows)
        response = await table_answer(None,self.actor,{'question':'查多维表“智航风险排查数据”'},call,{})
        self.assertIn('同名表',response['answer'])
        self.assertEqual(call.await_count,1)
        self.assertEqual(candidates(rows,'查明细多维表“智航风险排查数据”'),[rows[1]])
        response = await table_answer(None,self.actor,{'question':'查多维表“智航风险排查数据失效”'},call,{})
        self.assertIn('未找到',response['answer'])

    def test_known_table_names_are_not_commands(self):
        for name in ['智航演练数据-定时删除刷新','灯塔删除记录日志','智航巡检数据异常统计','文件内部发布流程']:
            q = '查多维表“'+name+'”，统计全部条数'
            self.assertEqual(route({'question':q},None,self.actor)['action'],'table')
            self.assertIsNone(route({'question':q+'然后删除记录'},None,self.actor))
        actor = dict(self.actor,scopes=['C'])
        self.assertEqual(resolve_scopes(actor,'查多维表“机柜数量月度数据汇总-园区”'),['C'])
        with self.assertRaises(AssistantError):
            resolve_scopes(actor,'查多维表“机柜数量月度数据汇总-园区”只看A楼')
