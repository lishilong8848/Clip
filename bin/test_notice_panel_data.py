"""Local native-draft regression; no Feishu calls or business writes."""
import copy
import datetime as dt
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).parent))
import test_planned_notices as fixtures
from lan_bitable_template_portal import notice_panel_data as data
from lan_bitable_template_portal.portal_service import PortalError


class PanelDataTests(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.PlannedNativeTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.service = self.fixture.service
        self.current = data.now().replace(hour=9, minute=0, second=0, microsecond=0)
        from lan_bitable_template_portal.workbench_lite import _planned_maintenance_times
        # These tests cover SOP/photos/memory, not wall-clock-dependent default windows.
        clock = patch('lan_bitable_template_portal.workbench_lite._planned_maintenance_times',
                      return_value=_planned_maintenance_times(self.current))
        clock.start()
        self.addCleanup(clock.stop)
        self.fixture.records[0]['display_fields'].update({
            '计划开始维护时间': self.current.date().isoformat(),
            '计划结束维护时间': (self.current.date() + dt.timedelta(days=2)).isoformat(),
        })
        self.snapshot = {'exists': True, 'meta': {}, 'records': self.fixture.records}
        self.service._state_store.get_source_scope_snapshot.return_value = self.snapshot

    def items(self):
        return data.build_items(self.service, 'A', 'all', [], self.current)

    def test_one_shared_local_snapshot_and_history_without_old_progress(self):
        self.fixture.remember()
        result = self.items()
        self.assertEqual(len(result), 1)
        self.service._state_store.get_source_scope_snapshot.assert_called_once_with('A')
        self.service._workbench_records.assert_called_once()
        self.assertEqual(result[0]['draft']['content'], '历史内容')
        self.assertEqual(result[0]['draft']['execution_party'], '厂维')
        self.assertEqual(result[0]['draft']['progress'], '')
        self.assertNotIn('old', result[0]['draft'].get('target_record_id', ''))

    def test_next_year_plan_with_same_label_not_offered_as_pending(self):
        current = self.fixture.records[0]
        future = dict(current, record_id='next-year', display_fields=dict(current['display_fields']))
        future['display_fields'].update({'计划维护月份': f'{self.current.month}月',
            '计划开始维护时间': f'{self.current.year+1}-{self.current.month:02d}-01',
            '计划结束维护时间': f'{self.current.year+1}-{self.current.month:02d}-07'})
        self.snapshot['records'] = [current, future]
        self.assertEqual(len(self.items()), 1)

    def test_previous_period_spanning_today_is_only_kept_for_ongoing_notice(self):
        previous = self.current.date().replace(day=1)-dt.timedelta(days=1)
        fields = self.fixture.records[0]['display_fields']
        fields.update({'计划维护月份': f'{previous.month}月','计划开始维护时间':previous.isoformat()})
        self.assertEqual(self.items(), [])
        active = {'work_type':'maintenance','source_record_id':'source-1','target_record_id':'recTarget1',
                  'active_item_id':'active1','building_codes':['A'],'building':'A楼','title':'A楼维保','status':'开始'}
        result = data.build_items(self.service, 'A', 'maintenance', [active], self.current)
        self.assertEqual(len(result), 1)
        self.assertNotEqual(result[0]['action'],'start')

    def test_no_history_is_not_a_ready_to_send_notice(self):
        item = self.items()[0]
        with self.assertRaisesRegex(PortalError, '请填写'):
            data.submission(self.service, item)
        self.assertEqual(item['draft']['content'], '')

    def test_expired_plans_excluded_but_unknown_dates_blocked(self):
        fields = self.fixture.records[0]['display_fields']
        fields.update({'计划开始维护时间': '2000-01-01', '计划结束维护时间': '2000-01-02'})
        self.assertEqual(self.items(), [])
        fields['计划结束维护时间'] = ''
        self.assertEqual(self.items(), [])
        fields['计划开始维护时间'] = self.current.date().isoformat()
        self.assertTrue(self.items()[0]['blocked'])

    def test_incomplete_source_fails_instead_of_empty(self):
        self.snapshot['meta'] = {'source_refresh_status': {'maintenance': {'status': 'partial'}}}
        with self.assertRaisesRegex(PortalError, '读取尚未完成'):
            self.items()

    def test_selected_rows_match_full_plan_and_ongoing_results_with_conflicting_links(self):
        template = self.fixture.records[0]
        self.snapshot['records'] = [dict(template, record_id='recPlan' + str(i)) for i in range(5)]
        def active(number, source):
            return {'work_type': 'maintenance', 'source_record_id': source, 'target_record_id': f'recTarget{number}',
                    'active_item_id': f'active{number}', 'building_codes': ['A'], 'building': 'A楼',
                    'title': f'A楼维保{number}', 'status': '开始'}
        ongoing = [active(1, 'recPlan0'), active(2, 'recPlan1'), active(3, 'recPlan1'), active(4, '')]
        with patch('lan_bitable_template_portal.planned_notice_recommendations.build_recommendations',
                   side_effect=AssertionError('panel never consumes recommendations')):
            full = data.build_items(self.service, 'A', 'maintenance', ongoing, self.current)
            duplicate = next(row for row in full if row['draft']['source_record_id'] == 'recPlan1' and row['action'] == 'start')
            self.assertIn('多个进行中关联', duplicate['blocked'])
            for row in full:
                narrow = data.build_items(self.service, 'A', 'maintenance', ongoing, self.current, selected_keys={row['key']})
                self.assertEqual(narrow, [row])
            bound = next(row for row in full if row['draft'].get('target_record_id') == 'recTarget1')
            self.assertEqual(data.build_items(self.service, 'A', 'maintenance', [active(9, 'recPlan0'), *ongoing[1:]],
                                              self.current, selected_keys={bound['key']}), [])

    def test_ongoing_retains_real_target_and_excludes_progress_for_adjust(self):
        active = {'active_item_id': 'rec-active', 'target_record_id': 'rec-target',
                  'source_record_id': 'rec-source', 'title': 'A楼空调运行模式调整',
                  'building': 'A楼', 'building_codes': ['A'], 'content': '调整模式',
                  'progress': '不应复用', 'status': '开始'}
        item = data.ongoing_item(self.service, 'A', 'adjust', active)
        fields = data.fields_for('adjust', item['draft'], 'update')
        self.assertNotIn('progress', {f['key'] for f in fields})
        self.assertEqual(item['draft']['target_record_id'], 'rec-target')
        self.assertEqual(item['draft']['source_record_id'], 'rec-source')
        self.assertIn('notice_action', {f['key'] for f in fields})

    def test_sop_and_end_photos_not_bypassed(self):
        self.fixture.remember()
        item = self.items()[0]
        item['draft'].update(progress='工程师现场核对', specialty='暖通', work_order_choice='使用网页已配置工单')
        with self.assertRaisesRegex(PortalError, 'SOP'):
            data.submission(self.service, item)
        item['draft']['work_order_choice'] = '本次无需工单'
        item['draft']['notice_action'] = '结束'
        item['action'] = 'update'
        item['fields'] = data.fields_for('maintenance', item['draft'], 'update')
        with patch.object(self.service, '_require_end_site_photo_cumulative', side_effect=PortalError('缺少现场照片')) as guard:
            with self.assertRaisesRegex(PortalError, '现场照片'):
                data.submission(self.service, item)
            guard.assert_called_once()

    def test_plain_preview_does_not_save_memory(self):
        self.fixture.remember()
        item = self.items()[0]
        item['draft'].update(progress='现场已核对', specialty='暖通', work_order_choice='本次无需工单')
        before = copy.deepcopy(self.service._get_record_memory(self.fixture.records[0]))
        body, preview = data.submission(self.service, item)
        self.assertEqual(body['source_record_id'], 'source-1')
        self.assertEqual(body['action'], 'start')
        self.assertIn('现场已核对', preview)
        self.assertEqual(self.service._get_record_memory(self.fixture.records[0]), before)

    def test_cycle_conflict_does_not_block_preview_or_rewrite_fields(self):
        self.fixture.remember()
        item = self.items()[0]
        item['draft'].update(maintenance_cycle='每月', content='季度检验', reason='按半年度计划',
                             progress='现场已核对', specialty='暖通', work_order_choice='本次无需工单')
        original = copy.deepcopy(item['draft'])
        body, preview = data.submission(self.service, item)
        self.assertEqual(body['content'], original['content'])
        self.assertEqual(body['reason'], original['reason'])
        self.assertNotIn('cycle_rules', body)
        self.assertNotIn('周期核对提醒', preview)
        self.assertIn('季度检验', preview)

    def test_events_and_old_card_ui_absent(self):
        with self.assertRaisesRegex(PortalError, 'Qt'):
            data.build_items(self.service, 'A', 'event', [])
        from lan_bitable_template_portal.workbench_lite import render_workbench_lite
        html = render_workbench_lite(payload={}, session={'user': {'name': 'Fixture'}}, scope='A', work_type='maintenance', manual=True)
        self.assertNotIn('/api/notice-cards', html)
        self.assertNotIn('立即发送测试卡片', html)


class CycleFieldMetadataTests(unittest.TestCase):
    def test_only_maintenance_cycle_has_rules_and_options_are_unchanged(self):
        from upload_event_module.services.notice_cycle_warnings import maintenance_cycle_rules
        for action in ('start', 'update', 'end'):
            with self.subTest(action=action):
                draft = {'work_type': 'maintenance', 'notice_type': '维保通告', 'maintenance_cycle': '自定义周期'}
                original = copy.deepcopy(draft)
                fields = data.fields_for('maintenance', draft, action)
                cycle = next(field for field in fields if field['key'] == 'maintenance_cycle')
                self.assertEqual(cycle['cycle_rules'], maintenance_cycle_rules())
                self.assertEqual(cycle['options'], ['自定义周期', *data.MAINTENANCE_CYCLE_OPTIONS])
                self.assertEqual([field['key'] for field in fields if 'cycle_rules' in field], ['maintenance_cycle'])
                self.assertEqual(draft, original)
                cycle['cycle_rules'][0]['aliases'].append('不得持久保存')
                fresh = next(field for field in data.fields_for('maintenance', draft, action) if field['key'] == 'maintenance_cycle')
                self.assertEqual(fresh['cycle_rules'], maintenance_cycle_rules())

    def test_other_types_and_conflicting_identity_never_receive_rules(self):
        for work in ('change', 'repair', 'power', 'polling', 'adjust'):
            for action in ('start', 'update', 'end'):
                with self.subTest(work=work, action=action):
                    self.assertFalse(any('cycle_rules' in field for field in data.fields_for(work, {'notice_type': '维保通告'}, action)))
        for draft in ({'notice_type': '变更通告'}, {'work_type': 'change', 'notice_type': '维保通告'}):
            self.assertFalse(any('cycle_rules' in field for field in data.fields_for('maintenance', draft, 'start')))
        self.assertTrue(any('cycle_rules' in field for field in data.fields_for('maintenance', {}, 'start')))


if __name__ == '__main__':
    unittest.main()
