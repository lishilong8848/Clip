import copy
import datetime as dt
import io
import json
import sqlite3
import sys
import tempfile
import threading
import unittest
from contextlib import closing, nullcontext
from contextvars import ContextVar
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

from openclaw_service.assistant.lighthouse_ai import AssistantError
from lan_bitable_template_portal import portal_service as portal
from lan_bitable_template_portal.event_notice_delivery import NS, OPS
from lan_bitable_template_portal.notice_history import NoticeHistory, ZONE
from lan_bitable_template_portal.notice_history_routes import _photo_preview
from lan_bitable_template_portal.notice_timeline import EDIT, EVENT_END, EVENT_LINK, REPAIR_END, VIEW, NoticeTimeline
from lan_bitable_template_portal.state_store import LanPortalStateStore
from upload_event_module.config import EVENT_NOTICE_FIELDS
from PIL import Image


def stamp(hour):
    return int(dt.datetime(2026, 12, 1, hour, tzinfo=ZONE).timestamp() * 1000)


def field(name, kind, field_id=None):
    return {'field_name': name, 'type': kind, 'field_id': field_id or name}


class FixtureService(portal.MaintenancePortalService):
    def __init__(self, store):
        super().__init__()
        self._state_store = store
        self.event_owners = ['recProject']

    def _event_source_config(self):
        return 'eventbook', 'eventtable', 'event_notice'

    def _load_table_fields(self, **kwargs):
        table = kwargs['table_id']
        metas = self._repair_logical_field_metas(table, self._parse_field_metas(self.fixture.schemas.get(table, [])))
        return metas, {meta.field_name: meta for meta in metas}

    def _search_table_records(self, **kwargs):
        condition = kwargs['filter_payload']['conditions'][0]
        table = kwargs['table_id']
        if condition['field_name'] == EVENT_LINK and condition['value'] == ['recEvent']:
            return [{'record_id': rid} for rid in self.event_owners]
        key = self._repair_physical_field_name(table, condition['field_name'])
        return [{'record_id': rid} for rid, row in self.fixture.records.get(table, {}).items()
                if row['fields'].get(key) == condition['value'][0]]


class Remote:
    def __init__(self, backend, table):
        self.backend, self.table = backend, table

    def fields(self):
        return self.backend.schemas[self.table]

    def get(self, record_id):
        return copy.deepcopy(self.backend.records[self.table].get(record_id))

    def download(self, token, *, record_id, field_id):
        return self.backend.photos[self.table, record_id, field_id, token]

    def update(self, record_id, patch):
        if self.table == self.backend.blocked_table:
            raise TimeoutError('fixture write timeout')
        self.backend.writes.append((self.table, record_id, patch.copy()))
        self.backend.records[self.table][record_id]['fields'].update(patch)


class FixtureTimeline(NoticeTimeline):
    def _remote(self, group):
        return nullcontext(Remote(self.runtime, group['table_id']))


class TimelineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = LanPortalStateStore(Path(self.temp.name) / 'timeline.sqlite3')
        self.session = {'user': {'open_id': 'fixture-admin', 'name': '测试审批人'}}
        self.profile = {'modules': [VIEW, EDIT, 'event', 'repair_management'], 'level': 'L0'}
        auth = SimpleNamespace(account_profile=lambda _: self.profile, scope_allowed=lambda _, code: code == 'A',
                               is_admin=lambda _: False, scope_label=lambda code: code + '楼')
        self.runtime = SimpleNamespace(service=FixtureService(self.store), state_store=self.store, auth_manager=auth,
                                       schemas={}, records={}, photos={}, writes=[], blocked_table='')
        self.runtime.service.fixture = self.runtime
        for name, value in (('app_token', 'fixturebase'), ('table_id_overhaul', 'fixture-repair-target')):
            config_patch = patch.object(portal.config, name, value)
            config_patch.start()
            self.addCleanup(config_patch.stop)
        self.page = FixtureTimeline(None, self.runtime)
        self.project_table = portal.REPAIR_MANAGEMENT_TABLE_ID
        self.event = EVENT_NOTICE_FIELDS
        self.link = self.runtime.service._repair_physical_field_name(self.project_table, EVENT_LINK)
        self.start = self.page._work_mapping('repair_project')['actual_start']
        self.fault = self.page._milestones('repair_project')['fault'][0]
        self.notice_link = portal.REPAIR_MANAGEMENT_REPAIR_LINK_STORAGE_FIELD_NAME
        self.followup_parent = self.runtime.service._repair_physical_field_name(portal.REPAIR_FOLLOWUP_TABLE_ID,
            portal.REPAIR_FOLLOWUP_PARENT_ID_FIELD_NAME)
        self.runtime.schemas['fixture-repair-target'] = [field(portal.REPAIR_TARGET_SUMMARY_ID_FIELD_NAME, 1)]
        self.runtime.records['fixture-repair-target'] = {}
        self.runtime.schemas[portal.REPAIR_FOLLOWUP_TABLE_ID] = [field(self.followup_parent, 1)]
        self.runtime.records[portal.REPAIR_FOLLOWUP_TABLE_ID] = {}
        self.seed('event', 'recEvent', [
            field(self.event['building'], 1), field('告警描述', 1), field('专业', 1),
            field(self.event['occurrence_time'], 5, 'occur'), field(self.event['end_time'], 5, 'ended'),
            field(EVENT_END, 5, 'maintenance-end'), field('建立时间', 1001), field('事件截图', 17, 'photo'),
        ], {self.event['building']: 'A楼', '告警描述': '空调告警', '专业': '暖通', self.event['occurrence_time']: stamp(9),
            self.event['end_time']: stamp(11), EVENT_END: stamp(11),
            '事件截图': [{'file_token': 'testfile', 'name': '照片.png'}]})
        self.seed('repair_project', 'recProject', [
            field('楼栋', 1), field('专业', 1), field(self.link, 1), field(self.start, 5),
            field(REPAIR_END, 5, 'project-end'), field(self.fault, 5), field(self.notice_link, 1),
            field('维修名称', 1), field('维修单编号', 1),
        ], {'楼栋': 'A楼', '专业': '暖通', self.link: 'recEvent', self.start: stamp(10), REPAIR_END: stamp(11),
            self.fault: stamp(9), '维修名称': '空调恢复检查', '维修单编号': 'REPAIR-037'})

    def seed(self, kind, record_id, schema, fields):
        target = self.page._target(kind)
        table = target['table_id']
        self.runtime.records.setdefault(table, {})[record_id] = {'record_id': record_id, 'fields': fields}
        self.runtime.schemas[table] = schema
        snapshot_key = target.get('snapshot_key') or self.runtime.service._notice_target_snapshot_source_key(kind)
        self.store.replace_repair_snapshot(snapshot_key, app_token=target['base_token'], table_id=table,
            fields=schema, records=[
            {'record_id': rid, 'raw_fields': row['fields']} for rid, row in self.runtime.records[table].items()])

    def request(self, kind, record, field_id, value, operation):
        details = self.page.detail(self.session, work_type=kind, record_id=record)
        return {'work_type': kind, 'scope': 'A', 'record_id': record, 'operation_id': operation,
                'expected_revision': details['revision'], 'changes': {'target': {field_id: value}}, 'reason': '隔离核验'}

    def test_snapshot_detail_formats_dates_and_exposes_attachments_without_remote_reads(self):
        row = self.runtime.records['eventtable']['recEvent']['fields']
        schema = self.runtime.schemas['eventtable'] + [field('计划日期', 1), field('预计耗时', 20), field('公式日期', 20)]
        self.seed('event', 'recEvent', schema, {**row, self.event['occurrence_time']: stamp(9) // 1000,
                  '建立时间': {'type': 5, 'value': [stamp(10)]}, '计划日期': '2026年12月1日',
                  '公式日期': 46357.5, '预计耗时': 24000})
        with patch.object(self.page, '_remote', side_effect=AssertionError('snapshot is local')):
            data = self.page.detail(self.session, work_type='event', record_id='recEvent', scope='A', snapshot=True)
            self.assertFalse(data['editable'])
            self.assertEqual(data['record']['start_time'], '2026-12-01 09:00')
            fields = {item['name']: item for item in data['groups'][0]['fields']}
            for name, display in (('建立时间', '2026-12-01 10:00'), ('计划日期', '2026-12-01'),
                                  ('公式日期', '2026-12-01 12:00'), ('预计耗时', '24000')):
                self.assertEqual(fields[name]['display'], display)
            self.assertEqual(len(fields['事件截图']['attachments']), 1)
            with self.assertRaises(AssistantError) as denied:
                self.page.detail(self.session, work_type='event', record_id='recEvent', scope='B', snapshot=True)
            self.assertEqual(denied.exception.status, 403)
            self.assertIsNone(self.page.detail(self.session, work_type='event', record_id='recAbsent', snapshot=True))

    def test_repair_list_returns_saved_records_and_schedules_missing_followups(self):
        service = self.runtime.service
        with patch.object(service, '_repair_snapshots_enabled', True), \
                patch.object(service, '_schedule_repair_snapshot_refresh', return_value=True) as schedule:
            data = self.page.list(self.session, work_type='repair_followup')
            self.assertIn('维修跟进暂未取得同步数据，请稍后刷新。', data['warnings'])
            self.assertTrue(data['refreshing'])
            schedule.assert_called_once()
            self.assertEqual(schedule.call_args.kwargs['source_key'], portal.REPAIR_SNAPSHOT_SOURCE_FOLLOWUPS)
            self.assertTrue(schedule.call_args.kwargs['force_refresh'])
            projects = self.page.list(self.session, work_type='repair_project')
            self.assertEqual([row['record_id'] for row in projects['items']], ['recProject'])
            self.assertFalse(projects['warnings'])
            key = portal.REPAIR_SNAPSHOT_SOURCE_PROJECTS
            refreshed = self.store.get_repair_snapshot_meta(key)['refreshed_at']
            with patch('lan_bitable_template_portal.notice_timeline.time.time',
                       return_value=refreshed + portal.REPAIR_SNAPSHOT_TTL_SECONDS[key] + 1):
                projects = self.page.list(self.session, work_type='repair_project')
            self.assertEqual([row['record_id'] for row in projects['items']], ['recProject'])
            self.assertTrue(projects['refreshing'])
            self.assertEqual(schedule.call_args.kwargs['source_key'], key)

    def test_history_list_and_edit_form_project_legacy_title_without_a_write(self):
        self.profile['modules'].append('maintenance')
        history = NoticeHistory(None, self.runtime)
        old = {'楼栋': 'A楼', '名称': 'EA118机房风机保养', '实际开始时间': stamp(9), '位置': '参照H楼示意图'}
        record_id = 'recOldTitle'
        title = 'EA118_C01机房A楼风机保养'
        with patch.object(portal.config, 'app_token', 'fixturebase'), patch.object(portal.config, 'table_id_weibao', 'fixturetable'):
            self.seed('maintenance', record_id, [field('楼栋', 1), field('名称', 1), field('实际开始时间', 5), field('位置', 1)], old)
            with patch.object(history, '_remote', self.page._remote), patch.object(history, '_relations', return_value=([], [])), \
                 patch.object(history.service, '_target_records_for_notice_type', return_value=[
                     {'record_id': record_id, 'display_fields': old, 'raw_fields': old}]):
                page = history.list(self.session, scope='A', month='2026-12', work_type='maintenance', q=title)
                self.assertEqual([(row['record_id'], row['title']) for row in page['items']], [(record_id, title)])
                detail = history.detail(self.session, work_type='maintenance', record_id=record_id)
                self.assertEqual(detail['record']['title'], title)
                name = next(f for f in detail['groups'][0]['fields'] if f['name'] == '名称')
                self.assertEqual((name['value'], name['display']), (title, title))
                with self.assertRaisesRegex(AssistantError, '与所选楼栋不符'):
                    history.save(self.session, {'work_type':'maintenance', 'record_id':record_id,
                        'operation_id':'fixture-wrong-floor-name', 'expected_revision':detail['revision'],
                        'changes':{'target':{'名称':'H楼风机保养'}}})
        self.assertEqual(old['名称'], 'EA118机房风机保养')
        self.assertEqual(self.runtime.writes, [])

    def test_list_supplies_timeline_values_without_opening_remote_records(self):
        with patch.object(self.page, '_remote', side_effect=AssertionError('list must use its local snapshot')):
            row, = self.page.list(self.session, scope='A', work_type='repair_project')['items']
        self.assertEqual(row['record_id'], 'recProject')
        self.assertIn({'name': REPAIR_END, 'display': '2026-12-01 11:00'}, row['time_fields'])
        self.assertFalse(any(field['name'] in {'专业', '维修单编号'} for field in row['time_fields']))
        self.assertEqual(row['receipts'], [])

    def test_table_and_record_reads_overlap_in_the_request_context(self):
        self.profile['modules'].append('maintenance')
        rendezvous = threading.Barrier(2, timeout=5)
        request = ContextVar('fixture_request')
        def fields(remote):
            self.assertEqual(request.get(), 'current-session')
            rendezvous.wait()
            return remote.backend.schemas[remote.table]
        read = Remote.get
        def record(remote, identity):
            rendezvous.wait()
            return read(remote, identity)
        with patch.object(portal.config, 'app_token', 'fixturebase'), patch.object(portal.config, 'table_id_weibao', 'fixturetable'):
            self.seed('maintenance', 'recOne', [field('楼栋', 1), field('实际开始时间', 5)],
                      {'楼栋': 'A楼', '实际开始时间': stamp(9)})
            token = request.set('current-session')
            try:
                with patch.object(Remote, 'fields', fields), patch.object(Remote, 'get', record):
                    detail = self.page.detail(self.session, work_type='maintenance', record_id='recOne')
            finally:
                request.reset(token)
        self.assertEqual(detail['groups'][0]['record_id'], 'recOne')

    def test_acknowledged_update_requires_matching_readback_before_completion(self):
        self.profile['modules'].append('maintenance')
        with patch.object(portal.config, 'app_token', 'fixturebase'), patch.object(portal.config, 'table_id_weibao', 'fixturetable'):
            self.seed('maintenance', 'recOne', [field('楼栋', 1), field('实际开始时间', 5)],
                      {'楼栋': 'A楼', '实际开始时间': stamp(9)})
            body = self.request('maintenance', 'recOne', '实际开始时间', stamp(10), 'fixture-unconfirmed-update')
            with patch.object(Remote, 'update', return_value=None):
                pending = self.page.save(self.session, body)
            self.assertEqual(pending['status'], 'pending')
            completed = self.page.retry(self.session, body['operation_id'])
            self.assertEqual(completed['status'], 'completed', completed)
            self.assertEqual(self.page.save(self.session, body), completed)
            self.assertEqual(self.runtime.writes, [('fixturetable', 'recOne', {'实际开始时间': stamp(10)})])

    def test_detail_reads_related_project_once(self):
        with patch.object(Remote, 'get', autospec=True, side_effect=Remote.get) as get:
            detail = self.page.detail(self.session, work_type='event', record_id='recEvent', scope='A')
        self.assertEqual([call.args[1] for call in get.call_args_list], ['recEvent', 'recProject'])
        self.assertTrue(any(group['key'] == 'repair_project' for group in detail['groups']))

    def test_event_and_project_sync_in_both_directions(self):
        project = self.request('repair_project', 'recProject', 'project-end', '2026-12-01T12:00', 'timeline-project-change')
        result = self.page.save(self.session, project)
        self.assertEqual(result['status'], 'completed', result)
        self.assertEqual(self.runtime.records['eventtable']['recEvent']['fields'][EVENT_END], stamp(12))
        event = self.request('event', 'recEvent', 'maintenance-end', '2026-12-01T13:00', 'timeline-event-change')
        result = self.page.save(self.session, event)
        self.assertEqual(result['status'], 'completed', result)
        self.assertEqual(self.runtime.records[self.project_table]['recProject']['fields'][REPAIR_END], stamp(13))
        self.assertEqual(len(self.runtime.writes), 4)
        self.page.save(self.session, event)
        self.assertEqual(len(self.runtime.writes), 4)

    def seed_repair_chain(self):
        self.profile['modules'].append('repair')
        repair = {'楼栋': 'A楼', '专业': '暖通', portal.REPAIR_TARGET_SUMMARY_ID_FIELD_NAME: 'recProject',
                  '检修状态': '结束', '发生故障时间': stamp(9), '期望完成时间': stamp(16),
                  '实际开始时间': stamp(10), '实际结束时间': stamp(11)}
        self.seed('repair', 'recRepair', [field(k, 5 if '时间' in k else 1) for k in repair], repair)
        project = self.runtime.records[self.project_table]['recProject']['fields']
        project[self.notice_link] = 'recRepair'
        starts = self.page._milestones('repair_followup')['start']
        ends = self.page._milestones('repair_followup')['end']
        for record_id, created in (('recFollow1', stamp(10)), ('recFollow2', stamp(11))):
            values = {'楼栋': 'A楼', '专业': '暖通', self.followup_parent: 'recProject', '创建时间': created,
                      starts[0]: stamp(10), **dict.fromkeys(ends, stamp(11))}
            self.seed('repair_followup', record_id, [field(k, 1001 if k == '创建时间' else 5 if '时间' in k else 1)
                      for k in values], values)
        return repair, project, starts[0], ends

    def test_repair_chain_milestones_from_each_entry(self):
        repair, project, followup_start, followup_ends = self.seed_repair_chain()
        event = self.runtime.records['eventtable']['recEvent']['fields']
        followups = list(self.runtime.records[portal.REPAIR_FOLLOWUP_TABLE_ID].values())
        # Older completed notices can have their summary ID stored only on the source.
        repair.pop(portal.REPAIR_TARGET_SUMMARY_ID_FIELD_NAME)
        edits = [('repair', 'recRepair', '实际开始时间', stamp(10)+60_000),
                 ('repair_project', 'recProject', 'project-end', stamp(12)),
                 ('event', 'recEvent', 'maintenance-end', stamp(13)),
                 ('repair_followup', 'recFollow2', followup_ends[1], stamp(14)),
                 ('event', 'recEvent', 'occur', stamp(8)),
                 ('repair', 'recRepair', '发生故障时间', stamp(7))]
        for index, (kind, rid, field_id, value) in enumerate(edits):
            with self.subTest(kind=kind, field=field_id):
                request = self.request(kind, rid, field_id, value, f'fixture-chain-time-{index}')
                result = self.page.save(self.session, request)
                self.assertEqual(result['status'], 'completed', result)
        self.assertEqual((event[self.event['occurrence_time']], project[self.fault], repair['发生故障时间']), (stamp(7),)*3)
        self.assertEqual((repair['实际开始时间'], project[self.start]), (stamp(10)+60_000,)*2)
        self.assertEqual((repair['实际结束时间'], project[REPAIR_END], event[EVENT_END]), (stamp(14),)*3)
        self.assertEqual((event[self.event['end_time']], repair['期望完成时间']), (stamp(11), stamp(16)))
        for row, created in zip(followups, (stamp(10), stamp(11))):
            self.assertEqual(row['fields'][followup_start], stamp(10)+60_000)
            self.assertEqual([row['fields'][name] for name in followup_ends], [stamp(14)]*2)
            self.assertEqual(row['fields']['创建时间'], created)

    def test_repair_chain_retries_partial_write_without_duplicate_or_cross_link(self):
        repair, project, _, ends = self.seed_repair_chain()
        request = self.request('repair', 'recRepair', '实际结束时间', stamp(12), 'fixture-repair-chain-retry')
        self.runtime.blocked_table = portal.REPAIR_FOLLOWUP_TABLE_ID
        result = self.page.save(self.session, request)
        self.assertEqual(result['status'], 'pending', result)
        self.runtime.blocked_table = ''
        self.runtime.service.event_owners.append('recOther')
        before = list(self.runtime.writes)
        self.assertEqual(self.page.retry(self.session, request['operation_id'])['status'], 'conflict')
        self.assertEqual(self.runtime.writes, before)
        self.runtime.service.event_owners.pop()
        result = FixtureTimeline(None, self.runtime).retry(self.session, request['operation_id'])
        self.assertEqual(result['status'], 'completed', result)
        self.assertEqual(len(self.runtime.writes), 5)
        self.assertEqual(repair['实际结束时间'], stamp(12))
        self.assertEqual(project[REPAIR_END], stamp(12))
        self.assertEqual(self.runtime.records['eventtable']['recEvent']['fields'][EVENT_END], stamp(12))
        self.assertTrue(all(all(row['fields'][name] == stamp(12) for name in ends)
                            for row in self.runtime.records[portal.REPAIR_FOLLOWUP_TABLE_ID].values()))

    def test_readonly_event_completion_waits_for_verified_formula(self):
        self.seed_repair_chain()
        meta = next(f for f in self.runtime.schemas['eventtable'] if f['field_name'] == EVENT_END)
        meta['type'] = 20
        meta['property'] = {'formula_expression': f'bitable::$table[{self.project_table}].FILTER(CurrentValue.$column[{self.link}]).$column[project-end]'}
        body = self.request('repair_project', 'recProject', 'project-end', stamp(12), 'fixture-computed-event-end')
        result = self.page.save(self.session, body)
        self.assertEqual(result['status'], 'pending', result)
        self.assertFalse(any(table == 'eventtable' for table, _, _ in self.runtime.writes))
        written = list(self.runtime.writes)
        self.runtime.records['eventtable']['recEvent']['fields'][EVENT_END] = stamp(12)
        result = self.page.retry(self.session, body['operation_id'])
        self.assertEqual(result['status'], 'completed', result)
        self.assertEqual(self.runtime.writes, written)

    def test_change_actual_times_update_plan_actual_fields_only(self):
        self.profile['modules'].extend(('change', 'maintenance'))
        service = self.runtime.service
        with patch.object(portal.config, 'table_id_biangeng', 'fixture-change'), \
             patch.object(portal.config, 'table_id_weibao', 'fixture-paired'), \
             patch.object(portal, 'CHANGE_SOURCE_APP_TOKEN', 'sourcebase'), patch.object(portal, 'CHANGE_SOURCE_TABLE_ID', 'sourcechange'):
            main = {'楼栋': 'A楼', '专业': '暖通', '名称': '隔离变更', '变更状态': '结束',
                    '变更开始时间': stamp(10), '变更结束时间': stamp(12)}
            source = {'变更楼栋': 'A楼', '专业': '暖通', '计划开始日期（阿里）': stamp(9),
                      '计划结束日期（阿里）': stamp(15), '实际开始时间': stamp(10), '实际结束时间': stamp(12)}
            self.seed('change', 'recChange', [field(k, 5 if '时间' in k else 1) for k in main], main)
            pair = {'楼栋': 'A楼', '专业': '暖通', '名称': '配对维保', '维保状态': '结束',
                    '计划开始时间': stamp(10), '实际开始时间': stamp(10)+60_000, '实际结束时间': stamp(12)}
            self.seed('maintenance', 'recPaired', [field(k, 5 if '时间' in k else 1) for k in pair], pair)
            self.runtime.schemas['sourcechange'] = [field(k, 5 if '时间' in k or '日期' in k else 1) for k in source]
            self.runtime.records['sourcechange'] = {'recChangePlan': {'record_id': 'recChangePlan', 'fields': source}}
            identity = {'work_type': 'change', 'source_work_type': 'change', 'target_record_id': 'recChange',
                        'target_app_token': 'fixturebase', 'target_table_id': 'fixture-change', 'source_record_id': 'recChangePlan',
                        'source_app_token': 'sourcebase', 'source_table_id': 'sourcechange', 'start_time': stamp(9),
                        'paired_maintenance_target_record_id': 'recPaired'}
            identity['_source_period'] = service.notice_source_period_snapshot(identity, source_fields=source)
            self.store.upsert_notice_identity(identity)
            self.store.upsert_notice_identity({**identity, 'work_type': 'maintenance', 'target_record_id': 'recPaired',
                'target_table_id': 'fixture-paired', 'paired_target_role': 'maintenance_mirror'}, origin='paired_maintenance_upload')
            key = 'change:recChange:recChangePlan'
            self.store.put_document(portal.STATE_NS_NOTICE_SOURCE_START, key, {'started_at_ms': stamp(10), 'period': identity['_source_period']})
            self.store.put_document(portal.STATE_NS_NOTICE_SOURCE_END, key, {'ended_at_ms': stamp(12), 'period': identity['_source_period'],
                'app_token': 'sourcebase', 'table_id': 'sourcechange', 'before': {'实际结束时间': None}, 'after': {'实际结束时间': stamp(12)}})
            with patch.object(service, '_request_json', side_effect=lambda route, *, app_token, table_id:
                    {'data': {'record': copy.deepcopy(self.runtime.records[table_id][route.split('/')[-1]])}}), \
                    patch.object(service, '_load_raw_table_fields', side_effect=lambda *, app_token, table_id: self.runtime.schemas[table_id]):
                for kind, record_id, field_id, value in (('change', 'recChange', '变更开始时间', stamp(11)),
                        ('change', 'recChange', '变更结束时间', stamp(13)), ('maintenance', 'recPaired', '计划开始时间', stamp(10)),
                        ('maintenance', 'recPaired', '实际结束时间', stamp(14))):
                    body = self.request(kind, record_id, field_id, value, 'fixture-change-time-' + str(len(self.runtime.writes)))
                    result = self.page.save(self.session, body)
                    self.assertEqual(result['status'], 'completed', result)
                self.assertEqual((source['实际开始时间'], source['实际结束时间']), (stamp(10), stamp(14)))
                self.assertEqual((source['计划开始日期（阿里）'], source['计划结束日期（阿里）']), (stamp(9), stamp(15)))
                self.assertEqual((main['变更开始时间'], main['变更结束时间']), (stamp(10), stamp(14)))
                self.assertEqual((pair['计划开始时间'], pair['实际开始时间'], pair['实际结束时间']), (stamp(10), stamp(10)+60_000, stamp(14)))
                self.assertEqual(len(self.runtime.writes), 12)
                self.assertEqual(self.store.get_document(portal.STATE_NS_NOTICE_SOURCE_START, key)['started_at_ms'], stamp(10))
                receipt = self.store.get_document(portal.STATE_NS_NOTICE_SOURCE_END, key)
                self.assertEqual((receipt['ended_at_ms'], receipt['original_ended_at_ms'], receipt['after']['实际结束时间']),
                                 (stamp(14), stamp(12), stamp(14)))
                self.assertIsNone(receipt['before']['实际结束时间'])

    def test_legacy_change_uses_same_full_day_and_exact_actual_binding(self):
        self.profile['modules'].append('change')
        service = self.runtime.service
        with patch.object(portal.config, 'table_id_biangeng', 'fixture-legacy-change'), \
             patch.object(portal, 'CHANGE_SOURCE_APP_TOKEN', 'sourcebase'), patch.object(portal, 'CHANGE_SOURCE_TABLE_ID', 'legacychangeplan'):
            main = {'楼栋': 'A楼', '专业': '暖通', '变更状态': '开始', '变更开始时间': stamp(10)}
            source = {'变更楼栋': 'A楼', '专业': '暖通', '计划开始日期（阿里）': stamp(9), '实际开始时间': stamp(10)}
            self.seed('change', 'recLegacyChange', [field(k, 5 if '时间' in k else 1) for k in main], main)
            self.runtime.schemas['legacychangeplan'] = [field(k, 5 if '时间' in k or '日期' in k else 1) for k in source]
            self.runtime.records['legacychangeplan'] = {'recLegacyPlan': {'record_id': 'recLegacyPlan', 'fields': source}}
            self.store.upsert_notice_identity({'work_type': 'change', 'target_record_id': 'recLegacyChange',
                'target_app_token': 'fixturebase', 'target_table_id': 'fixture-legacy-change', 'source_record_id': 'recLegacyPlan',
                'source_work_type': 'change', 'source_app_token': 'sourcebase', 'source_table_id': 'legacychangeplan', 'start_time': stamp(10)})
            with patch.object(service, '_request_json', side_effect=lambda route, *, app_token, table_id:
                    {'data': {'record': copy.deepcopy(self.runtime.records[table_id][route.split('/')[-1]])}}), \
                    patch.object(service, '_load_raw_table_fields', side_effect=lambda *, app_token, table_id: self.runtime.schemas[table_id]):
                source['计划开始日期（阿里）'] = stamp(9) + 365*86_400_000
                detail = self.page.detail(self.session, work_type='change', record_id='recLegacyChange')
                self.assertFalse(detail['editable'])
                source['计划开始日期（阿里）'] = stamp(9)
                request = self.request('change', 'recLegacyChange', '变更开始时间', stamp(11), 'fixture-legacy-change-correction')
                result = self.page.save(self.session, request)
                self.assertEqual(result['status'], 'completed', result)
                self.assertEqual(source['计划开始日期（阿里）'], stamp(9))
                self.assertEqual(source['实际开始时间'], stamp(11))

    def test_bound_maintenance_updates_exact_plan_and_preserves_send_receipts(self):
        self.profile['modules'].append('maintenance')
        service = self.runtime.service
        service.app_token, service.table_id = 'sourcebase', 'sourcetable'
        with patch.object(portal.config, 'app_token', 'targetbase'), patch.object(portal.config, 'table_id_weibao', 'targettable'):
            target = self.page._target('maintenance')
            table = target['table_id']
            main = {'楼栋': 'A楼', '名称': '隔离冷机维保', '专业': '暖通', '维保周期': '月度',
                    '计划开始时间': stamp(9), '计划结束时间': stamp(15), '实际开始时间': stamp(10), '实际结束时间': stamp(12)}
            source = {'楼栋': 'A楼', '专业类别': '暖通', '计划维护月份': '12月', '维护周期': '月度',
                      '计划开始维护时间': stamp(0), '计划结束维护时间': stamp(15),
                      '实际开始时间': stamp(10), '实际结束时间': stamp(12)}
            for name, rid, fields in ((table, 'recNotice', main), ('sourcetable', 'recPlan', source)):
                self.runtime.records[name] = {rid: {'record_id': rid, 'fields': fields}}
                self.runtime.schemas[name] = [field(k, 5 if '时间' in k else 1) for k in fields]
            next(meta for meta in self.runtime.schemas['sourcetable'] if meta['field_name'] == '计划开始维护时间')[
                'property'] = {'date_formatter': 'yyyy/MM/dd'}
            self.store.upsert_notice_identity({
                'work_type': 'maintenance', 'source_work_type': 'maintenance', 'target_record_id': 'recNotice',
                'target_app_token': 'targetbase', 'target_table_id': table, 'source_record_id': 'recPlan',
                'source_app_token': 'sourcebase', 'source_table_id': 'sourcetable', 'start_time': stamp(9),
                'plan_month': '12月', 'maintenance_cycle': '月度',
            })
            self.store.begin_notice_remote_operation(operation_id='fixture-notice-start', operation_type='start',
                request={'action': 'start'}, target_record_id='recNotice')
            self.store.mark_notice_remote_operation('fixture-notice-start', status='completed',
                result={'robot_sent_at': stamp(10)/1000, 'dingtalk_first_sent_at': stamp(10)/1000+5})
            with patch.object(service, '_request_json', side_effect=lambda route, *, app_token, table_id:
                    {'data': {'record': copy.deepcopy(self.runtime.records[table_id][route.split('/')[-1]])}}), \
                    patch.object(service, '_load_raw_table_fields', side_effect=lambda *, app_token, table_id: self.runtime.schemas[table_id]):
                details = self.page.detail(self.session, work_type='maintenance', record_id='recNotice')
                self.assertFalse(details['warnings'], details)
                self.assertEqual({receipt['label'] for receipt in details['deliveries']}, {'飞书开始', '钉钉开始'})
                for wrong_date in (stamp(0) - 86_400_000, stamp(0) + 365 * 86_400_000, stamp(8)):
                    with self.subTest(wrong_date=wrong_date):
                        source['计划开始维护时间'] = wrong_date
                        blocked = self.page.detail(self.session, work_type='maintenance', record_id='recNotice')
                        self.assertIn('完整开始日期不一致', blocked['warnings'][0])
                        self.assertFalse(blocked['editable'])
                source['计划开始维护时间'] = stamp(0)
                request = self.request('maintenance', 'recNotice', '实际结束时间', stamp(13), 'timeline-plan-and-notice')
                result = self.page.save(self.session, request)
                self.assertEqual(result['status'], 'completed', result)
                self.assertEqual(source['实际结束时间'], stamp(13))
                self.assertEqual(source['计划结束维护时间'], stamp(15))
                self.assertEqual(main['实际结束时间'], stamp(13))
                self.assertEqual(len(self.runtime.writes), 2)

    def test_partial_write_recovers_after_restart_and_checks_unique_binding(self):
        self.runtime.blocked_table = 'eventtable'
        project = self.request('repair_project', 'recProject', 'project-end', stamp(12), 'timeline-project-retry')
        result = self.page.save(self.session, project)
        self.assertEqual(result['status'], 'pending', result)
        self.assertEqual(len(self.runtime.writes), 1)
        restarted = FixtureTimeline(None, self.runtime)
        self.runtime.blocked_table = ''
        self.runtime.service.event_owners.append('recSecondProject')
        result = restarted.retry(self.session, project['operation_id'])
        self.assertEqual(result['status'], 'conflict', result)
        self.assertEqual(len(self.runtime.writes), 1)
        self.runtime.service.event_owners.pop()
        result = restarted.retry(self.session, project['operation_id'])
        self.assertEqual(result['status'], 'completed', result)
        self.assertEqual(len(self.runtime.writes), 2)

    def test_scope_and_profession_restrict_list_detail_and_save(self):
        self.profile.update(level='L2', category='engineer', specialties=['电气'], modules=[VIEW, 'event', 'repair_management'])
        self.assertEqual(self.page.list(self.session)['items'], [])
        with self.assertRaisesRegex(AssistantError, '专业'):
            self.page.detail(self.session, work_type='event', record_id='recEvent')
        self.profile['specialties'] = ['暖通']
        data = self.page.list(self.session, scope='A', q='REPAIR-037', profession='暖通')
        self.assertEqual([item['record_id'] for item in data['items']], ['recProject'])
        self.assertEqual(data['items'][0]['end_time'], '2026-12-01 11:00')
        with self.assertRaisesRegex(AssistantError, '楼栋'):
            self.page.list(self.session, scope='B')
        details = self.page.detail(self.session, work_type='event', record_id='recEvent')
        self.assertFalse(details['editable'])
        with self.assertRaisesRegex(AssistantError, '更正权限'):
            self.page.save(self.session, {})

    def test_stale_revision_readonly_and_chronology_are_rejected(self):
        request = self.request('event', 'recEvent', 'occur', stamp(8), 'timeline-event-stale')
        self.runtime.records['eventtable']['recEvent']['fields'][self.event['occurrence_time']] = stamp(10)
        with self.assertRaisesRegex(AssistantError, '字段已变化'):
            self.page.save(self.session, request)
        request = self.request('event', 'recEvent', '建立时间', stamp(8), 'timeline-event-readonly')
        with self.assertRaisesRegex(AssistantError, '只读'):
            self.page.save(self.session, request)
        request = self.request('event', 'recEvent', 'maintenance-end', stamp(8), 'timeline-event-early')
        with self.assertRaisesRegex(AssistantError, '不能早于'):
            self.page.save(self.session, request)
        self.assertEqual(self.runtime.writes, [])

    def test_granted_view_opens_even_without_business_grants_and_impersonation_is_read_only(self):
        self.profile.update(level='L3', category='supervisor', modules=[VIEW, EDIT, 'event'])
        acting = {**self.session, 'impersonation': {'id': 'fixture'}}
        detail = self.page.detail(self.session, work_type='event', record_id='recEvent')
        self.assertTrue(detail['editable'])
        self.assertEqual([row['record_id'] for row in self.page.list(acting, scope='A')['items']], ['recEvent'])
        detail = self.page.detail(acting, work_type='event', record_id='recEvent')
        self.assertFalse(detail['editable'])
        self.assertFalse(any(field['editable'] for group in detail['groups'] for field in group['fields']))
        with self.assertRaisesRegex(AssistantError, '更正权限'):
            self.page.save(acting, {})
        with self.assertRaisesRegex(AssistantError, '楼栋'):
            self.page.list(acting, scope='B')
        self.profile['modules'] = [VIEW, EDIT]
        data = self.page.list(self.session)
        self.assertEqual(data['items'], [])
        self.assertEqual([option['value'] for option in data['types']], ['all'])
        self.assertTrue(data['warnings'])
        with self.assertRaisesRegex(AssistantError, '该类型'):
            self.page.detail(self.session, work_type='event', record_id='recEvent')
        self.profile['modules'] = ['event']
        with self.assertRaisesRegex(AssistantError, '台账权限'):
            self.page.list(acting)
        self.assertEqual(self.runtime.writes, [])

    def test_long_notice_detail_uses_all_confirmed_receipt_times_for_exact_target(self):
        self.profile['modules'].append('maintenance')
        start = stamp(9) // 1000
        rows = [('recLong', 'start', '{}', json.dumps({'dingtalk_first_sent_at': start}))]
        rows.extend(('recLong', 'upload', '{"action":"update"}', json.dumps({'robot_sent_at': start + i}))
                    for i in range(1, 1002))
        rows.extend([
            ('recLong', 'end', '{}', json.dumps({'robot_sent_at': stamp(11) / 1000})),
            ('recLong', 'end', '{}', json.dumps({'robot_sent_at': stamp(12) / 1000})),
            ('recOther', 'update', '{}', json.dumps({'robot_sent_at': stamp(15) / 1000})),
            ('recLong', 'end', '{}', '{"dingtalk_first_sent_at":true}'),
            ('recLong', 'end', '{}', 'not-json'),
            ('recLong', 'update', '{}', '{}'),
        ])
        with closing(sqlite3.connect(self.store.db_path)) as db, db:
            db.executemany('''INSERT INTO notice_remote_operations(operation_id, target_record_id, operation_type,
                request_json, result_json, status, request_hash, created_at, updated_at)
                VALUES(?,?,?,?,?,'completed','fixture',?,?)''',
                [(f'op{i}', *row, i, i) for i, row in enumerate(rows)])
        with patch.object(portal.config, 'app_token', 'fixturebase'), patch.object(portal.config, 'table_id_weibao', 'fixturetable'):
            self.seed('maintenance', 'recLong', [field('楼栋', 1), field('实际开始时间', 5)],
                      {'楼栋': 'A楼', '实际开始时间': stamp(8)})
            detail = self.page.detail(self.session, work_type='maintenance', record_id='recLong')
            with patch.object(self.store, '_connect', wraps=self.store._connect) as opened:
                batch = self.page._notice_receipts_by_target(['recLong','recOther','recLong',''])
                opened.assert_called_once()
            self.assertEqual(batch['recLong'], detail['deliveries'])
            self.assertEqual(batch['recOther'], [{'label': '飞书更新', 'at': '2026-12-01 15:00:00'}])
        self.assertEqual(detail['deliveries'], [
            {'label': '钉钉开始', 'at': '2026-12-01 09:00:00'},
            {'label': '飞书更新', 'at': '2026-12-01 09:16:41'},
            {'label': '飞书结束', 'at': '2026-12-01 11:00:00'},
        ])

    def test_receipt_and_exact_attachment_are_independent_from_business_times(self):
        self.store.put_document(NS, 'local', {'event_id': 'local', 'target_record_id': 'recEvent'})
        self.store.put_document(OPS, 'dispatch', {'intent': {'event_id': 'local', 'action': 'start'},
            'receipts': {'feishu:group': {'state': 'sent', 'sent_at': stamp(10)/1000},
                         'dingtalk:group': {'state': 'failed', 'sent_at': stamp(11)/1000}}})
        row, = self.page.list(self.session, work_type='event')['items']
        self.assertEqual(row['sent_at'], '2026-12-01 10:00:00')
        self.assertEqual(row['start_time'], '2026-12-01 09:00')
        image = io.BytesIO()
        Image.new('RGB', (1000, 500)).save(image, 'PNG')
        self.runtime.photos['eventtable', 'recEvent', 'photo', 'testfile'] = image.getvalue()
        kwargs = {'work_type': 'event', 'record_id': 'recEvent', 'group': 'target', 'field_id': 'photo'}
        content, name = self.page.attachment(self.session, **kwargs, file_token='testfile')
        self.assertEqual((content, name), (image.getvalue(), '照片.png'))
        with Image.open(io.BytesIO(_photo_preview(content))) as preview:
            self.assertEqual((preview.format, preview.size), ('JPEG', (384, 192)))
        with self.assertRaisesRegex(AssistantError, '不属于'):
            self.page.attachment(self.session, **kwargs, file_token='otherfile')


if __name__ == '__main__':
    unittest.main()
