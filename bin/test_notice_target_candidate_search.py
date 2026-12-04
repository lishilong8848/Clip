"""C楼维保核验：真实路由和绑定服务，仅替换飞书传输和登录资料。"""
import copy
import datetime as dt
import json
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient
from bin import test_lan_template_work_status as fixtures
from lan_bitable_template_portal import portal_service as portal


TITLE = 'EA118机房C楼旁滤装置月度维护'
TARGET = 'recFilterC'
SOURCE = 'recPlanC'


class TargetCandidateSearchTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        helper = fixtures.LanTemplateWorkStatusTests()
        self.addCleanup(helper.doCleanups)
        self.service = helper._new_temp_service(root)
        runtime = fixtures.PortalRuntime
        self.enterContext(patch.object(runtime, 'service', self.service))
        self.enterContext(patch.object(runtime, 'state_store', self.service._state_store))
        self.enterContext(patch.object(portal.config, 'app_token', 'fixtureBase'))
        self.enterContext(patch.object(portal.config, 'table_id_weibao', 'fixtureMaintenance'))
        self.enterContext(patch.object(portal.config, 'table_id_biangeng', 'fixtureChange'))
        self.enterContext(patch('lan_bitable_template_portal.portal_auth.get_data_file_path', side_effect=lambda n: str(root / n)))
        auth = fixtures.PortalAuthManager()
        helper._attach_current_account_hr(auth, {'fix1001': helper._person('fix1001', 'fixture-user', '隔离人员',
                                                                           ['C'], '暖通工程师')})
        auth.upsert_permission_user(open_id='fixture-user', name='隔离人员', role='building', scopes=['C'],
                                    enabled=True, updated_by='fixture')
        auth._sessions = {'fixture-session': {'session_id': 'fixture-session', 'user': {'open_id': 'fixture-user'},
                          'role': 'building', 'allowed_scopes': ['C'], 'expires_at': time.time() + 3600}}
        self.enterContext(patch.object(runtime, 'auth_manager', auth))
        directory = auth._account_directory_provider
        self.client = TestClient(fixtures.FastAPIPortalController(host='127.0.0.1', port=18766)._build_app())
        self.addCleanup(self.client.close)
        auth._account_directory_provider = directory
        self.client.cookies.set(fixtures.AUTH_COOKIE_NAME, 'fixture-session')

        day = dt.date.today()
        self.day = day.isoformat()
        class Afternoon(dt.datetime):
            @classmethod
            def now(cls, tz=None):
                return cls.combine(day, dt.time(15, 30), tzinfo=tz)
        self.enterContext(patch.object(portal.dt, 'datetime', Afternoon))
        def row(identity, name, building='C楼', at='09:30', state='开始'):
            return {'record_id': identity, 'fields': {'名称': name, '楼栋': building, '专业': '暖通',
                    '维保状态': state, '实际开始时间': f'{day} {at}', '原因': '月度维护核对'}}
        self.rows = [row(f'recNoise{i}', f'C楼其它维护{i}', at='10:00' if i % 2 else '08:00') for i in range(508)]
        self.rows.extend([row(TARGET, TITLE), row('recOtherFloor', TITLE, 'D楼'), row('recUnstarted', TITLE, state='未开始')])
        self.rows[-1]['fields'].pop('实际开始时间')
        self.tables = {'fixtureMaintenance': self.rows, 'fixtureChange': [
            {'record_id': 'recOtherType', 'fields': {'名称': TITLE, '楼栋': 'C楼', '变更状态': '开始',
                                                     '变更开始时间': f'{day} 09:30'}}]}
        self.pages, self.reads = [], []
        fields = self.service._parse_field_metas([{'field_id': f'fld{i}', 'field_name': name, 'type': 1}
                                                  for i, name in enumerate(self.rows[0]['fields'])])
        self.enterContext(patch.object(self.service, '_load_table_fields', return_value=(fields, {f.field_name: f for f in fields})))
        self.enterContext(patch.object(self.service, '_auth_headers', return_value={}))
        self.enterContext(patch.object(self.service, '_request_payload', side_effect=self.search_page))
        self.enterContext(patch.object(self.service, '_request_json', side_effect=self.read_record))
        self.service._state_store.replace_source_scope_snapshot('C', records=[
            {'record_id': SOURCE, 'work_type': 'maintenance', 'display_fields': {'楼栋': 'C楼',
             '维护总项': '旁滤装置月度维护', '计划维护月份': f'{day.month}月', '维护周期': '每月'}}])
        self.lookup = {'lookup_context': 'planned_target_table', 'scope': 'C', 'work_type': 'maintenance',
                       'title': 'C楼旁滤装置月度维护', 'start_time': f'{day} 15:30', 'action': 'update'}
        self.bind = {'binding_context': 'planned', 'scope': 'C', 'work_type': 'maintenance', 'notice_type': '维保通告',
                     'source_record_id': SOURCE, 'target_record_id': TARGET, 'title': TITLE}

    def search_page(self, method, url, *, params, **kwargs):
        self.assertEqual(method, 'POST')
        table = url.split('/')[-3]
        start, size = int(params.get('page_token', 0)), params['page_size']
        self.pages.append((table, start, size))
        rows = self.tables[table]
        return {'code': 0, 'data': {'items': copy.deepcopy(rows[start:start + size]),
                                    'has_more': start + size < len(rows), 'page_token': str(start + size)}}

    def read_record(self, path, *, table_id, **kwargs):
        self.reads.append((table_id, path))
        matches = [r for r in self.tables[table_id] if path == 'records/' + r['record_id']]
        return {'code': 0, 'data': {'record': copy.deepcopy(matches[0])} if matches else {}}

    def candidates(self, **overrides):
        response = self.client.post('/api/notice-target-candidates', json={**self.lookup, **overrides})
        self.assertEqual(response.status_code, 200, response.text[:300])
        return response.json()['data']

    def test_afternoon_manual_lookup_reads_second_page_and_binds_only_the_selected_id(self):
        listing = self.candidates()
        ids = [item['target_record_id'] for item in listing['candidates']]
        self.assertEqual((len(ids), listing['total_matched'], listing['limited']), (509, 509, False))
        self.assertEqual(ids.index(TARGET) + 1, 255)
        self.assertEqual(self.pages, [('fixtureMaintenance', 0, 500), ('fixtureMaintenance', 500, 500)])
        found, = [r for r in listing['candidates'] if r['title'] == 'EA118_C01机房C楼旁滤装置月度维护']
        self.assertEqual((found['target_record_id'], found['work_type'], found['building_codes'], found['start_time']),
                         (TARGET, 'maintenance', ['C'], self.day + 'T09:30'))
        self.assertTrue(found['target_active'])
        self.assertNotIn('recOtherFloor', ids)
        self.assertNotIn('recUnstarted', ids)
        self.assertNotIn('recOtherType', ids)
        self.assertIsNone(self.service._state_store.resolve_notice_identity(work_type='maintenance', source_record_id=SOURCE))
        response = self.client.post('/api/notice-identity/bind', json=self.bind)
        self.assertEqual(response.status_code, 200, response.text[:500])
        saved = self.service._state_store.resolve_notice_identity(work_type='maintenance', source_record_id=SOURCE)
        self.assertEqual(saved['target_record_id'], TARGET)
        self.assertEqual(saved['work_type'], 'maintenance')
        self.assertEqual(self.reads, [('fixtureMaintenance', 'records/' + TARGET)])

    def test_bounded_match_keeps_exact_title_ahead_of_weaker_same_day_matches(self):
        for options, size in (({}, 30), ({'limit': 500}, 80)):
            with self.subTest(options=options):
                found = self.service.lookup_notice_target_candidates(work_type='maintenance', scope='C',
                    title='C楼旁滤装置月度维护', start_time=self.day + ' 15:30', reason='月度维护核对', **options)
                self.assertTrue(found['limited'])
                self.assertEqual(found['returned_count'], size)
                self.assertIn(TARGET, [r['target_record_id'] for r in found['candidates'] if r['title_matched']])

    def test_confirmation_rereads_current_floor_and_requires_consistent_notice_type(self):
        self.rows[-3]['fields']['楼栋'] = 'D楼'
        for changes, error in (({}, '不属于当前楼栋'), ({'notice_type': '变更通告', 'target_record_id': 'recOtherType'}, '类型不一致')):
            with self.subTest(changes=changes):
                response = self.client.post('/api/notice-identity/bind', json={**self.bind, **changes})
                self.assertNotEqual(response.status_code, 200)
                self.assertIn(error, response.json()['error'])
                self.assertIsNone(self.service._state_store.resolve_notice_identity(work_type='maintenance', source_record_id=SOURCE))
        self.assertEqual(self.reads, [('fixtureMaintenance', 'records/' + TARGET)])

    def projected_source(self, *, latency=0, throughput=None):
        """Simulate the field contract and wire cost at the Feishu transport boundary."""
        self.wire = []
        self.schema = {}
        self.filters = []
        self.page_hook = lambda start, data: None
        def deliver(data):
            body = json.dumps(data, ensure_ascii=False).encode()
            if latency or throughput:
                time.sleep(latency + (len(body) / throughput if throughput else 0))
            return json.loads(body)

        def fields(path, *, table_id, **kwargs):
            if path != 'fields':
                return self.read_record(path, table_id=table_id, **kwargs)
            names = dict.fromkeys(k for row in self.tables[table_id] for k in row['fields'])
            names.update(dict.fromkeys(self.schema))
            items = [{'field_id': f'fld{i}', 'field_name': key, 'type': 1, **self.schema.get(key, {})}
                     for i, key in enumerate(names)]
            return deliver({'code': 0, 'data': {'has_more': False, 'total': len(items), 'items': items}})

        def search(method, url, *, params, json_payload, **kwargs):
            self.assertEqual(method, 'POST')
            self.assertTrue(json_payload['automatic_fields'])
            table = url.split('/')[-3]
            start, size = int(params.get('page_token', 0)), params['page_size']
            keys = json_payload['field_names']
            self.assertTrue(keys)
            rows = self.tables[table]
            if query := json_payload.get('filter'):
                self.filters.append(query)
                self.assertEqual(query['conjunction'], 'or')
                exclude, empty = query['conditions']
                self.assertEqual((exclude['operator'], empty['operator'], empty['value']), ('isNot', 'isEmpty', []))
                self.assertEqual(exclude['field_name'], empty['field_name'])
                rows = [r for r in rows if r['fields'].get(exclude['field_name']) != exclude['value'][0]]
            items = [{**row, 'fields': {k: row['fields'][k] for k in keys if k in row['fields']}}
                     for row in rows[start:start + size]]
            data = {'items': items, 'total': len(rows), 'has_more': start + size < len(rows),
                    'page_token': str(start + size)}
            self.wire.append((table, start, keys))
            self.page_hook(start, data)
            return deliver({'code': 0, 'data': data})

        service = self.service
        self.enterContext(patch.object(service, '_load_table_fields',
                                       type(service)._load_table_fields.__get__(service)))
        self.enterContext(patch.object(service, '_request_json', side_effect=fields))
        self.enterContext(patch.object(service, '_request_payload', side_effect=search))

    def test_picker_reads_current_pages_and_revalidates_selected_id(self):
        self.projected_source()
        old = (dt.date.today().replace(day=1) - dt.timedelta(days=1)).isoformat() + ' 09:00'
        def extra(identity, **fields):
            return {'record_id': identity, 'fields': {**self.rows[0]['fields'], **fields}}
        self.rows.extend([
            extra('recJoint', 楼栋=['C楼', 'E楼'], 实际开始时间=old, 照片=[{'name': '隔离照片'}]),
            extra('recClosedThisMonth', 维保状态='结束', 实际结束时间=self.day + ' 12:00'),
            extra('recOld', 维保状态='结束', 实际结束时间=old),
            extra('recOtherProfession', 专业='电气'), extra('recBlank', 楼栋=''),
        ])
        full = self.candidates()['candidates']
        self.wire.clear()
        # An adapter may return extra columns despite field_names. Even then,
        # unexpected attachment payloads must never enter the normalizer.
        def add_extra_column(start, data):
            data['items'][0]['fields']['意外附件'] = [{'name': 'unused'}]
        self.page_hook = add_extra_column
        normalize = self.service._normalize_field_value
        def only_selected(name, *args, **kwargs):
            self.assertNotIn(name, {'意外附件', '照片', '原因'})
            return normalize(name, *args, **kwargs)
        with (patch.object(self.service, '_normalize_field_value', new=only_selected),
              patch.object(self.service, '_target_record_form_fields', side_effect=AssertionError('built form')),
              patch.object(self.service, '_target_candidate_detail_fields', side_effect=AssertionError('built details')),
              patch.object(self.service, '_load_repair_snapshot_source', side_effect=AssertionError('used full snapshot'))):
            rows = self.candidates(view='picker')['candidates']
            keys = set(rows[0]) - {'active_item_id'}
            self.assertEqual([{k: row[k] for k in keys} for row in rows],
                             [{k: row[k] for k in keys} for row in full])
            self.assertFalse({'form_fields', 'fields', 'field_items'} & keys)
            self.assertFalse(any({'原因', '照片'} & set(names) for _, _, names in self.wire))
            ids = [row['record_id'] for row in rows]
            self.assertIn('recJoint', ids)
            self.assertEqual(ids[-1], 'recClosedThisMonth')
            self.assertTrue({'recBlank','recOld','recOtherProfession','recOtherFloor'}.isdisjoint(ids))
            self.rows.append(extra('recJustSent', 名称='刚发送的新记录'))
            self.rows[0]['fields']['维保状态'] = '结束'
            self.rows[0]['fields']['实际结束时间'] = self.day + ' 15:29'
            self.rows[1]['fields']['楼栋'] = 'E楼'
            active = self.candidates(view='picker', lookup_context='scoped_active_target_table')['candidates']
            ids = {row['record_id'] for row in active}
            self.assertIn('recJustSent', ids)
            self.assertTrue({'recNoise0', 'recNoise1', 'recClosedThisMonth'}.isdisjoint(ids))
            planned = self.candidates(view='picker')['candidates']
            self.assertTrue(next(r for r in planned if r['record_id'] == 'recNoise0')['target_finished'])
        denied = self.client.post('/api/notice-target-candidates', json={**self.lookup, 'scope': 'E', 'view': 'picker'})
        self.assertEqual(denied.status_code, 403)
        self.assertEqual(self.client.post('/api/notice-identity/bind', json=self.bind).status_code, 200)
        self.assertEqual(self.reads, [('fixtureMaintenance', 'records/' + TARGET)])

    def test_picker_refuses_incomplete_pages_after_a_successful_read(self):
        self.service._repair_snapshots_enabled = True
        self.projected_source()
        self.assertEqual(self.candidates()['count'], 509)
        key = self.service._notice_target_snapshot_source_key('maintenance')
        self.assertEqual(len(self.service._state_store.get_repair_snapshot(key)['records']), len(self.rows))
        self.assertEqual(self.candidates(view='picker')['count'], 509)
        def fail_page(data):
            raise portal.PortalError('隔离上游中断')
        for corrupt in (fail_page, lambda d: d.pop('has_more'), lambda d: d.update(total=999),
                        lambda d: d['items'][0].update(record_id=self.rows[0]['record_id']),
                        lambda d: d.update(has_more=True, page_token='500')):
            with self.subTest(corrupt=corrupt):
                self.page_hook = lambda start, data: corrupt(data) if start else None
                response = self.client.post('/api/notice-target-candidates', json={**self.lookup, 'view': 'picker'})
                self.assertGreaterEqual(response.status_code, 400)
                self.assertFalse(response.json()['ok'])
                self.assertNotIn('candidates', response.json().get('data') or {})

    def test_picker_waits_for_delayed_final_page(self):
        self.projected_source()
        self.page_hook = lambda start, data: time.sleep(2.05) if start else None
        begin = time.perf_counter()
        result = self.candidates(view='picker')
        elapsed = time.perf_counter() - begin
        self.assertGreaterEqual(elapsed, 2.05)
        self.assertEqual(result['count'], 509)
        print(f'delayed complete response: {elapsed:.3f}s')

    def test_picker_cold_and_repeat_http_budget(self):
        self.service._repair_snapshots_enabled = True
        self.projected_source(latency=0.065, throughput=4 * 1024**2)
        previous = (dt.date.today().replace(day=1) - dt.timedelta(days=1)).isoformat()
        for i in range(1500):
            self.rows.append({'record_id': f'recHistory{i}', 'fields': {
                **self.rows[0]['fields'], '维保状态': '结束', '实际结束时间': previous + ' 12:00'}})
        for row in self.rows:
            row['fields']['原因'] = '隔离详情' * 170
            row['fields']['现场照片'] = [{'name': f'fixture-{i}.png', 'file_token': f'fixture-{i}'} for i in range(5)]
        def timed(**opts):
            started = time.perf_counter()
            response = self.client.post('/api/notice-target-candidates', json={**self.lookup, **opts})
            self.assertEqual(response.status_code, 200, response.text[:300] if response.status_code != 200 else '')
            data = response.json()['data']
            return time.perf_counter() - started, len(response.content), data
        # Picker first, with a new service. The legacy comparison uses the same source and timing.
        cold, size, listing = timed(view='picker')
        full, full_size, detailed = timed()
        times = [timed(view='picker')[0] for _ in range(3)]
        self.assertEqual([r['record_id'] for r in listing['candidates']], [r['record_id'] for r in detailed['candidates']])
        self.assertEqual(listing['count'], 509)
        print(f'{len(self.rows)} source / {listing["count"]} candidates; full {full:.3f}s {full_size} B; '
              f'picker cold {cold:.3f}s {size} B; repeats {[round(t, 3) for t in times]}s')
        self.assertLess(max(cold, *times), 2)
        self.assertLess(max(cold, *times), full)
        self.assertLess(size, full_size // 4)

        # Active-only context can drop the explicit terminal option before
        # pagination when the live schema confirms a plain single-select column.
        self.schema['维保状态'] = {'type': 3, 'property': {'options': [
            {'id': 'optStart', 'name': '开始'}, {'id': 'optEnd', 'name': '结束'}]}}
        context = {'lookup_context': 'scoped_active_target_table'}
        self.wire.clear()
        baseline, _, expected = timed(**context)
        baseline_pages = len(self.wire)
        self.wire.clear()
        elapsed, _, current = timed(**context, view='picker')
        self.assertEqual([r['record_id'] for r in current['candidates']], [r['record_id'] for r in expected['candidates']])
        self.assertEqual((baseline_pages, len(self.wire)), (5, 2))
        self.assertLess(elapsed, min(baseline, 2))
        print(f'scoped full {baseline:.3f}s ({baseline_pages} pages); picker {elapsed:.3f}s ({len(self.wire)} pages)')

    def test_scoped_pushdown_keeps_empty_and_legacy_statuses(self):
        self.projected_source()
        self.schema['维保状态'] = {'type': 3, 'property': {'options': [
            {'id': 'optStart', 'name': '开始'}, {'id': 'optEnd', 'name': '结束'}]}}
        seed = self.rows[0]['fields']
        self.rows.extend({'record_id': f'closed{i}', 'fields': {**seed, '维保状态': '结束'}}
                         for i in range(1500))
        self.rows.append({'record_id': 'recLegacy', 'fields': {**seed, '维保状态': ''}})
        context = {'lookup_context': 'scoped_active_target_table'}
        expected = self.candidates(**context)['candidates']
        self.assertEqual(len(self.wire), 5)
        self.wire.clear()
        compact = self.candidates(**context, view='picker')['candidates']
        self.assertEqual([r['record_id'] for r in compact], [r['record_id'] for r in expected])
        self.assertIn('recLegacy', {r['record_id'] for r in compact})
        self.assertEqual([start for _, start, _ in self.wire], [0, 500])
        self.assertTrue(all(q['conditions'][0]['value'] == ['结束'] for q in self.filters))
        self.filters.clear()
        self.rows[-2]['last_modified_time'] = self.day + ' 10:45'
        planned = self.candidates(view='picker')['candidates']
        self.assertIn(self.rows[-2]['record_id'], {r['record_id'] for r in planned})
        self.assertFalse(self.filters)

    def test_all_six_table_types_preserve_original_display_time_and_finished_date(self):
        self.projected_source()
        for kind, attr in (('change', 'table_id_biangeng'), ('repair', 'table_id_overhaul'),
                           ('power', 'table_id_power'), ('polling', 'table_id_polling'),
                           ('adjust', 'table_id_tiaozheng'), ('maintenance', 'table_id_weibao')):
            with self.subTest(kind=kind), patch.object(portal.config, attr, 'fixture' + kind):
                table = 'fixture' + kind
                cfg = portal.get_field_config(self.service._notice_type_for_work_type(kind))
                date_key = {'change': 'start_time', 'repair': 'expected_time'}.get(kind, 'plan_start')
                first = {cfg.get('title') or cfg['name']: kind, cfg['building']: ['C楼', 'E楼'],
                         cfg['status']: '开始', cfg[date_key]: self.day + ' 09:30', cfg['specialty']: '暖通'}
                last = {**first, cfg['status']: '结束'}
                if kind == 'change':
                    last[cfg['end_time']] = '2010-01-01 12:00'
                self.tables[table] = [{'record_id': kind + '1', 'fields': first},
                                      {'record_id': kind + '2', 'fields': last, 'last_modified_time': self.day + ' 12:00'}]
                full = self.candidates(work_type=kind)['candidates']
                compact = self.candidates(work_type=kind, view='picker')['candidates']
                self.assertEqual([r['record_id'] for r in compact], [kind + '1', kind + '2'])
                for a, b in zip(full, compact):
                    self.assertEqual({k: a[k] for k in b if k != 'active_item_id'},
                                     {k: b[k] for k in b if k != 'active_item_id'})
                    self.assertEqual(b['start_time'], self.day + 'T09:30')
                    self.assertEqual(b['building_codes'], ['C', 'E'])

    def test_new_send_during_pagination_is_visible_to_a_new_open(self):
        self.projected_source()
        in_first_page, resume = Event(), Event()
        def pause(start, data):
            if start == 0 and not in_first_page.is_set():
                in_first_page.set()
                if not resume.wait(8):
                    raise AssertionError('test did not release the first request')
        self.page_hook = pause
        with ThreadPoolExecutor(max_workers=1) as worker:
            first = worker.submit(self.client.post, '/api/notice-target-candidates',
                                  json={**self.lookup, 'view': 'picker'})
            try:
                self.assertTrue(in_first_page.wait(8))
                self.rows.append({'record_id': 'recNewDuringRead', 'fields': self.rows[0]['fields'].copy()})
                fresh = self.candidates(view='picker')
                self.assertEqual(fresh['count'], 510)
                self.assertIn('recNewDuringRead', {r['record_id'] for r in fresh['candidates']})
            finally:
                resume.set()
            mixed = first.result(8)
            self.assertGreaterEqual(mixed.status_code, 400)
            self.assertIn('分页总数', mixed.json()['error'])

    def test_picker_uses_selected_building_for_multi_building_grant(self):
        self.projected_source()
        seed = self.rows[0]['fields']
        self.rows[:] = [{'record_id': name, 'fields': {**seed, '楼栋': codes}}
                        for name, codes in [('joint', ['C楼', 'E楼']), ('onlyC', ['C楼']),
                                            ('onlyE', ['E楼']), ('onlyD', ['D楼'])]]
        with patch.object(fixtures.PortalRuntime.auth_manager, 'session_scopes', return_value=['C','E']):
            for scope in ('C', 'E'):
                rows = self.candidates(scope=scope, view='picker', lookup_context='scoped_active_target_table')
                self.assertEqual({r['record_id'] for r in rows['candidates']}, {'joint','only' + scope})
            for scope in ('D', 'ALL', 'CAMPUS'):
                response = self.client.post('/api/notice-target-candidates', json={**self.lookup, 'view':'picker', 'scope':scope})
                self.assertEqual(response.status_code, 403)

    def test_verified_empty_table_and_missing_lifecycle_schema(self):
        self.projected_source()
        self.rows.clear()
        self.schema = {'楼栋': {}, '名称': {}, '维保状态': {}}
        self.assertEqual(self.candidates(view='picker')['candidates'], [])
        del self.schema['维保状态']
        result = self.client.post('/api/notice-target-candidates', json={**self.lookup, 'view': 'picker'})
        self.assertGreaterEqual(result.status_code, 400)
        self.assertIn('状态或实际起止时间', result.json()['error'])

    def test_picker_requires_configured_source_for_repair(self):
        with patch.object(portal.config, 'table_id_overhaul', ''):
            response = self.client.post('/api/notice-target-candidates',
                                        json={**self.lookup, 'work_type': 'repair', 'view': 'picker'})
        self.assertGreaterEqual(response.status_code, 400)
        self.assertIn('未配置', response.json()['error'])
        self.assertFalse(self.pages or self.reads)
