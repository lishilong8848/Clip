"""Workbench calendar projection tests using isolated Lighthouse data."""
import asyncio
from contextlib import nullcontext
import datetime as dt
import os
from pathlib import Path
import sys
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

import httpx
from fastapi import FastAPI

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lan_bitable_template_portal.workbench_calendar import (
    CalendarReads, handover_roster, install_workbench_calendar, merge_scheduled_roster, public_schedule, read_changes,
    read_roster, read_scheduled_shifts, read_zhihang_schedule, TZ,
)


class WorkbenchCalendarTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.staff = [
            {'building': 'building_a', 'scheduleDate': '2026-11-18', 'shiftText': '白', 'dutyStaffActual': ['甲']},
            {'building': 'building_b', 'scheduleDate': '2026-11-18', 'shiftText': '白', 'dutyStaffActual': ['乙']},
        ]
        self.seals = [{'sealingName': '封网窗口', 'startDate': '2026-11-18T09:00:00+08:00',
                       'endDate': '2026-11-18T12:00:00+08:00'}]
        self.changes = [{'title': 'A楼窗口', 'buildings': ['A楼'], 'startDate': '2026-11-18T10:00:00+08:00',
                         'endDate': '2026-11-18T14:00:00+08:00'},
                        {'title': 'B楼窗口', 'buildings': ['B楼'], 'startDate': '2026-11-18T10:00:00+08:00',
                         'endDate': '2026-11-18T14:00:00+08:00'}]

    async def test_calendar_keeps_verified_data_while_remote_refresh_is_slow(self):
        reads = CalendarReads()
        key = ('seals', 'app-1', 'table-1')
        reads.cache[key] = (0, self.seals, True)
        ready = threading.Event()

        def refresh():
            ready.wait(3)
            return []

        try:
            self.assertEqual(await asyncio.wait_for(reads.read(key, refresh), timeout=1), (self.seals, False))
            task = reads.pending[key]
            ready.set()
            self.assertEqual(await task, [])
            self.assertEqual(await reads.read(key, refresh), ([], True))
        finally:
            ready.set()
            await reads.close()

    async def test_cached_seal_stays_visible_and_is_marked_stale_when_refresh_fails(self):
        reads = CalendarReads()
        key = ('seals', 'app-1', 'table-1')
        reads.cache[key] = (0, self.seals, True)
        for index in range(35):
            reads.cache[('other', index)] = (0, [], True)

        def unavailable():
            raise RuntimeError('isolated outage')

        self.assertEqual(await reads.read(key, unavailable), (self.seals, False))
        await reads.pending[key]
        self.assertEqual(await reads.read(key, unavailable), (self.seals, False))
        self.assertFalse(reads.pending)

    def test_calendar_distinguishes_future_conflict_and_unstarted_reminder(self):
        def projected(today):
            return public_schedule('2026-11', {'A'}, self.staff, self.seals, self.changes, today)['2026-11-18']
        future = projected(dt.date(2026, 11, 17))
        self.assertEqual(future['staff'], [{'scope': 'A', 'shift': '白', 'names': ['甲']}])
        self.assertEqual([(item['kind'], item['title']) for item in future['items']],
                         [('封网', '封网窗口'), ('冲突', 'A楼窗口')])
        window, change = future['items']
        self.assertEqual(change['seal_notes'], [{
            'title': window['title'], 'start': window['start'], 'end': window['end'],
            'conflict': True, 'text': '与封网 封网窗口 冲突',
        }])
        self.assertEqual(projected(dt.date(2026, 11, 18))['items'][-1]['kind'], '提醒')

    def test_roster_fallback_reuses_only_verified_same_day_records(self):
        from lan_bitable_template_portal.personnel_source import TABLE_ID
        from upload_event_module.config import config

        now = dt.datetime.now(TZ)
        day = now.date().isoformat()
        snapshot = {'date': day, 'app_id': config.app_id, 'source': TABLE_ID, 'complete': True,
                    'observed_at': now.timestamp(), 'people': [{'name': '甲', 'scope': 'A', 'shift': '白'}]}
        snapshots = Mock(return_value={day: snapshot})
        service = SimpleNamespace(_state_store=SimpleNamespace(get_daily_roster_snapshots=snapshots))
        with patch('lan_bitable_template_portal.workbench_calendar.daily_roster', side_effect=OSError):
            rows, covered = read_roster(service, day[:7], now.date())
            self.assertEqual(covered, [day])
            self.assertEqual(rows[0]['dutyStaffActual'], ['甲'])
            first = now.date().replace(day=1) - dt.timedelta(days=1)
            snapshots.assert_called_once_with(first.isoformat(), day)
            snapshot['observed_at'] -= 86400
            self.assertEqual(read_roster(service, day[:7], now.date()), ([], []))

    def test_overnight_actual_change_uses_work_hours_only_for_long_conflicts(self):
        rows = [{'title': title, 'buildings':['A楼'], 'actualStartDate': start,
                 'actualEndDate':'2026-11-18T06:00:00+08:00'}
                for title,start in [('长时变更','2026-11-17T16:00:00+08:00'),
                                    ('短时变更','2026-11-17T20:00:00+08:00')]]
        seals = [{'sealingName':'凌晨封网','buildings':['A'],'startDate':'2026-11-18T03:00:00+08:00',
                  'endDate':'2026-11-18T05:00:00+08:00'}]
        items = public_schedule('2026-11', {'A'}, [], seals, rows, dt.date(2026,11,18))['2026-11-18']['items']
        self.assertEqual([(x['title'],x['kind']) for x in items],
                         [('凌晨封网','封网'),('长时变更','提醒'),('短时变更','冲突')])

    def test_change_calendar_uses_saved_combined_snapshot_until_independent_table_is_ready(self):
        new = {'exists': False, 'records': []}
        old = {'exists': True, 'records': [{'record_id': 'rec-change', 'display_fields': {}}]}
        independent = Mock(return_value=new)
        combined = Mock(return_value=old)
        service = SimpleNamespace(_state_store=SimpleNamespace(get_source_table_scope_snapshot=independent, get_source_scope_snapshot=combined),
                                  _record_work_type=lambda _: 'change', _change_progress_value=lambda _: '已结束',
                                  _change_time_range=lambda _: ('2026-11-18 09:00', '2026-11-18 10:00', None),
                                  _change_title=lambda _: '测试变更', _change_record_building_codes=lambda _: ['D'],
                                  _repair_management_plain_text=lambda value: value or '')
        rows = read_changes(service)
        self.assertEqual([(row['source_id'], row['finished']) for row in rows], [('rec-change', True)])
        self.assertFalse(public_schedule('2026-11', {'D'}, [], [], rows, dt.date(2026,11,18))['2026-11-18']['items'])
        independent.assert_called_once_with('change', 'ALL')
        combined.assert_called_once_with('ALL', prefer_independent=False)
        new['exists'] = True
        self.assertEqual(read_changes(service), [])
        combined.assert_called_once()

    def test_handover_uses_previous_night_and_never_reuses_day_staff_for_tomorrow(self):
        staff = [
            {'building':'A','scheduleDate':'2026-11-17','shiftText':'夜','dutyStaffActual':['昨夜班']},
            {'building':'A','scheduleDate':'2026-11-18','shiftText':'白','dutyStaffActual':['本日白班']},
            {'building':'A','scheduleDate':'2026-11-18','shiftText':'夜','dutyStaffActual':['本日夜班']},
            {'building':'B','scheduleDate':'2026-11-18','shiftText':'白','dutyStaffActual':['其他楼栋']},
        ]
        covered = ['2026-11-17','2026-11-18']
        for hour, names in [(7, ('昨夜班','本日白班')), (17, ('本日白班','本日夜班')), (18, ('本日夜班',None))]:
            result = handover_roster({'A'}, staff, covered, dt.datetime(2026, 11, 18, hour, 55, tzinfo=TZ))
            self.assertEqual(result['current']['staff'][0]['people'][0]['name'], names[0])
            if names[1]:
                self.assertEqual(result['incoming']['staff'], [{'scope':'A','people':[{'name':names[1]}]}])
            else:
                self.assertEqual(result['incoming']['date'], '2026-11-19')
                self.assertFalse(result['incoming']['verified'])
                self.assertFalse(result['incoming']['staff'])

    def test_handover_marks_long_day_staff_only_on_the_day_shift(self):
        person = {'name':'实习验收', 'position':'运维实习生', 'group':'A班'}
        staff = [*self.staff, {'building':'A','scheduleDate':'2026-11-18','shiftText':'长白','people':[person]}]
        result = handover_roster({'A'}, staff, ['2026-11-18'], dt.datetime(2026, 11, 18, 11, tzinfo=TZ))
        self.assertEqual(result['current']['staff'][1]['people'], [{**person, 'duty_kind':'长白'}])
        self.assertEqual(result['incoming']['staff'], [])
        self.assertNotIn('duty_kind', person)

    def test_impersonated_roster_reads_names_without_chat_identifiers(self):
        person = {'name':'隔离值班员', 'position':'运维值班员', 'open_id':'ou_fixture', 'phone':'fixture'}
        staff = [{'building':'A', 'scheduleDate':'2026-11-18', 'shiftText':'白', 'people':[person]}]
        current = dt.datetime(2026, 11, 18, 11, tzinfo=TZ)
        args = ({'A'}, staff, ['2026-11-18'], current)
        self.assertEqual(handover_roster(*args)['current']['staff'][0]['people'], [person])
        self.assertEqual(handover_roster(*args, include_chat_ids=False)['current']['staff'][0]['people'],
                         [{'name':'隔离值班员', 'position':'运维值班员'}])

    async def test_seals_default_to_panorama_and_keep_configured_scope_filtering(self):
        auth = SimpleNamespace(session_scopes=lambda _: ['A','B'], account_profile=lambda _: {'level':'L1'})
        controller = SimpleNamespace(_current_session=lambda _: {'user':{'open_id':'isolated'}})
        app = FastAPI()
        http = SimpleNamespace(request_json=Mock(side_effect=[
            {'sealings': self.seals, 'total': 1, 'sourceStatus': 'stale'},
            {'sealings': self.seals, 'total': 1, 'sourceStatus': 'fresh'},
            OSError('fixture unavailable'),
        ]))
        service = SimpleNamespace(_critical_guard_weather_http_client=http)
        install_workbench_calendar(app, controller, SimpleNamespace(auth_manager=auth, service=service))
        keys = {'CLIPFLOW_CALENDAR_SEALING_APP_TOKEN':'', 'CLIPFLOW_CALENDAR_SEALING_TABLE_ID':''}
        scoped = [dict(self.seals[0], buildings=['B'])]
        with patch('lan_bitable_template_portal.workbench_calendar.allowed_modules', return_value=set()), \
             patch('lan_bitable_template_portal.workbench_calendar.read_roster', return_value=([],[])), \
             patch('lan_bitable_template_portal.workbench_calendar.read_seals', side_effect=[OSError(), scoped]) as read_seals, \
             patch.dict(os.environ, keys):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as client:
                endpoint='/api/personal-calendar?month=2026-11'
                panorama=(await client.get(endpoint+'&scope=A')).json()['data']
                self.assertEqual(panorama['seal_status'],'stale')
                self.assertEqual(panorama['seal_windows'][0]['title'],'封网窗口')
                self.assertEqual(panorama['days']['2026-11-18']['items'][0]['kind'],'封网')
                same_year=(await client.get('/api/personal-calendar?month=2026-12&scope=B')).json()['data']
                self.assertEqual(same_year['seal_status'],'stale')
                http.request_json.assert_called_once()
                self.assertTrue(http.request_json.call_args.args[1].endswith('/api/sealing-info/2026'))
                refreshed=(await client.get(endpoint+'&scope=A&retry=seal')).json()['data']
                self.assertEqual(refreshed['seal_status'],'ready')
                self.assertEqual(http.request_json.call_count,2)
                repeated=(await client.get(endpoint+'&scope=A&retry=seal')).json()['data']
                self.assertEqual(repeated['seal_status'],'ready')
                self.assertEqual(http.request_json.call_count,2)
                incomplete=(await client.get('/api/personal-calendar?month=2027-01&scope=A')).json()['data']
                self.assertEqual(incomplete['seal_status'],'failed')
                self.assertEqual(incomplete['seal_windows'],[])
                read_seals.assert_not_called()
                keys['CLIPFLOW_CALENDAR_SEALING_APP_TOKEN']='synthetic'
                os.environ.update(keys, CLIPFLOW_CALENDAR_SEALING_TABLE_ID='tblUnavailable')
                failure=(await client.get(endpoint+'&scope=A')).json()['data']
                self.assertEqual(failure['seal_status'],'failed')
                os.environ['CLIPFLOW_CALENDAR_SEALING_TABLE_ID']='tblReady'
                a=(await client.get(endpoint+'&scope=A')).json()['data']
                b=(await client.get(endpoint+'&scope=B')).json()['data']
                self.assertEqual(a['seal_status'],'ready')
                self.assertEqual(a['seal_windows'],[])
                self.assertEqual(b['seal_windows'][0]['scopes'],['B'])
        await app.router.shutdown()

    async def test_basic_calendar_shows_only_shift_teams_and_counts_without_business_grants(self):
        profile = {'level': 'L4', 'enabled': True, 'modules': []}
        auth = SimpleNamespace(session_scopes=lambda _: [], account_profile=lambda _: profile)
        session = {'user': {'open_id': 'ou_fixtureBasic'}}
        controller = SimpleNamespace(_current_session=lambda _: session)
        app = FastAPI()
        install_workbench_calendar(app, controller, SimpleNamespace(auth_manager=auth, service=object()))
        path = '/api/personal-calendar?month=2026-11&view='
        shifts = {('2026-11-18', 'A', '白'): [{'name': '私密姓名', 'group': 'B班', 'open_id': 'private'},
                                               {'name': '内部人员', 'group': '姓名和电话'}],
                  ('2026-11-18', 'H', '夜'): [{'name': '夜班测试', 'group': 'A班'}],
                  ('2026-12-01', 'B', '夜'): [{'name': '其他日期', 'group': 'C班'}]}
        with patch('lan_bitable_template_portal.workbench_calendar.read_scheduled_shifts', return_value=shifts) as read, \
             patch('lan_bitable_template_portal.workbench_calendar.read_roster') as roster, \
             patch('lan_bitable_template_portal.workbench_calendar.read_changes') as changes:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as client:
                response = await client.get(path+'shifts')
                self.assertEqual(response.status_code, 200)
                self.assertIn('no-store', response.headers['cache-control'])
                self.assertEqual(response.json()['data'], {'month': '2026-11', 'status': 'ready', 'days': {
                    '2026-11-18': {'A': {'白': {'teams': ['B班'], 'count': 2}},
                                   'H': {'夜': {'teams': ['A班'], 'count': 1}}}}})
                for view in ('agenda', 'roster', 'seals', 'shifts&scope=A'):
                    self.assertEqual((await client.get(path+view)).status_code, 403)
                profile['enabled'] = False
                self.assertEqual((await client.get(path+'shifts')).status_code, 403)
                profile['enabled'] = True
                session['impersonation'] = {'id': 'test'}
                self.assertEqual((await client.get(path+'shifts')).status_code, 403)
                read.assert_called_once()
                roster.assert_not_called()
                changes.assert_not_called()
        await app.router.shutdown()

    async def test_external_calendar_after_explicit_building_grant_stays_within_grant(self):
        profile = {'level': 'L4', 'enabled': True, 'feishu_external': True, 'modules': []}
        auth = SimpleNamespace(session_scopes=lambda _: ['A', 'B'], account_profile=lambda _: profile)
        controller = SimpleNamespace(_current_session=lambda _: {'user': {'open_id': 'ou_fixtureGranted'}})
        app = FastAPI()
        install_workbench_calendar(app, controller, SimpleNamespace(auth_manager=auth, service=object()))
        with patch('lan_bitable_template_portal.workbench_calendar.read_roster', return_value=(self.staff, ['2026-11-18'])), \
             patch('lan_bitable_template_portal.workbench_calendar.read_seals', return_value=[]), \
             patch('lan_bitable_template_portal.workbench_calendar.read_panorama_seals', return_value=([], True)):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as client:
                path = '/api/personal-calendar?month=2026-11'
                self.assertEqual((await client.get(path+'&scope=B')).status_code, 200)
                self.assertEqual((await client.get(path+'&scope=C')).status_code, 403)
                self.assertEqual((await client.get(path+'&view=shifts')).status_code, 403)
        await app.router.shutdown()

    async def test_calendar_projects_only_current_user_scopes(self):
        auth = SimpleNamespace(session_scopes=lambda session: ['A', 'B'],
                               account_profile=lambda _: {'level':'L3', 'home_scope':'A', 'modules':['change']},
                               is_admin=lambda session: False)
        controller = SimpleNamespace(_current_session=lambda request: {'user': {'open_id': 'isolated'}})
        app = FastAPI()
        install_workbench_calendar(app, controller, SimpleNamespace(auth_manager=auth, service=object()))
        with patch('lan_bitable_template_portal.workbench_calendar.read_roster', return_value=(self.staff,['2026-11-18'])), \
             patch('lan_bitable_template_portal.workbench_calendar.read_seals', return_value=self.seals), \
             patch('lan_bitable_template_portal.workbench_calendar.read_changes', return_value=self.changes), \
             patch('lan_bitable_template_portal.workbench_calendar.read_zhihang_schedule', return_value={}), \
             patch('lan_bitable_template_portal.workbench_calendar.allowed_modules', return_value={'change'}), \
             patch.dict(os.environ, {'CLIPFLOW_CALENDAR_SEALING_APP_TOKEN':'fixture', 'CLIPFLOW_CALENDAR_SEALING_TABLE_ID':'tblSource'}):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as client:
                aggregate = await client.get('/api/personal-calendar?month=2026-11')
                wrong = await client.get('/api/personal-calendar?month=2026-11&scope=B')
        await app.router.shutdown()
        self.assertEqual(wrong.status_code, 403)
        self.assertEqual(aggregate.status_code, 200)
        body = aggregate.json()['data']['days']['2026-11-18']
        self.assertEqual([row['scope'] for row in body['staff']], ['A'])
        self.assertEqual([row['title'] for row in body['items']], ['封网窗口','A楼窗口'])

    async def test_roster_endpoint_uses_verified_today_without_reading_agenda(self):
        today = dt.datetime.now(TZ).date().isoformat()
        auth = SimpleNamespace(session_scopes=lambda _: ['A'], account_profile=lambda _: {'level':'L3','home_scope':'A'})
        app = FastAPI()
        controller = SimpleNamespace(_current_session=lambda _: {'user':{'open_id':'isolated'}})
        install_workbench_calendar(app, controller, SimpleNamespace(auth_manager=auth, service=object()))
        staff = [{**row,'scheduleDate':today} for row in self.staff]
        with patch('lan_bitable_template_portal.workbench_calendar.read_roster', return_value=(staff,[today])), \
             patch('lan_bitable_template_portal.workbench_calendar.read_seals') as seals, \
             patch('lan_bitable_template_portal.workbench_calendar.read_changes') as changes, \
             patch('lan_bitable_template_portal.workbench_calendar.allowed_modules', return_value={'change'}):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as client:
                response = await client.get(f'/api/personal-calendar?month={today[:7]}&scope=A&view=roster')
            self.assertEqual(response.status_code, 200)
            body = response.json()['data']
            self.assertEqual(body['days'][today]['staff'], [{'scope':'A','shift':'白','names':['甲']}])
            self.assertEqual(body['unavailable'], [])
            seals.assert_not_called()
            changes.assert_not_called()
        await app.router.shutdown()

    async def test_roster_endpoint_keeps_a_cross_building_substitute_out_of_home_long_day(self):
        from lan_bitable_template_portal.personnel_source import ROSTER_NAMESPACE, TABLE_ID
        from upload_event_module.config import config

        current = dt.datetime(2026, 12, 5, 10, tzinfo=TZ)
        day = current.date().isoformat()

        class FixedClock(dt.datetime):
            @classmethod
            def now(cls, tz=None):
                return current

        profiles = [
            {'name': '替班员', 'scopes': ['E'], 'open_id': 'ou_substitute'},
            {'name': '同名人员', 'scopes': ['C'], 'open_id': 'ou_c'},
            {'name': '同名人员', 'scopes': ['E'], 'open_id': 'ou_e'},
        ]
        long_day = [{'name': '替班员', 'open_id': 'ou_substitute'}, {'name': '同名人员', 'open_id': 'ou_e'},
                    {'name': '正常长白'}]
        staff = [{'building': 'E', 'scheduleDate': day, 'shiftText': '长白', 'people': long_day,
                  'dutyStaffActual': [person['name'] for person in long_day]}]
        snapshot = Mock(return_value={'date': day, 'complete': True, 'source': TABLE_ID, 'app_id': config.app_id,
                                      'observed_at': current.timestamp(), 'calendar_profiles': profiles})
        scheduled = {'schedules': [
            {'scheduleDate': day, 'building': 'building_c', 'shift': 'white',
             'dutyStaffActual': ['替班员', '同名人员'], 'personText': '原白班人员 同名人员'},
            {'scheduleDate': day, 'building': 'building_e', 'shift': 'white', 'dutyStaffActual': ['E楼白班']},
            {'scheduleDate': day, 'building': 'building_e', 'shift': 'night', 'dutyStaffActual': ['E楼夜班']},
        ]}
        http = Mock(return_value=scheduled)
        service = SimpleNamespace(_state_store=SimpleNamespace(get_document=snapshot),
                                  _critical_guard_weather_http_client=SimpleNamespace(request_json=http))
        auth = SimpleNamespace(session_scopes=lambda session: session['scopes'],
                               account_profile=lambda _: {'level': 'L1'})
        controller = SimpleNamespace(_current_session=lambda request: {'user': {'open_id': 'fixture'},
            'scopes': ['E'] if request.headers.get('x-fixture-scope') == 'E' else ['C', 'E']})
        app = FastAPI()
        install_workbench_calendar(app, controller, SimpleNamespace(auth_manager=auth, service=service))

        def names(data, side, scope):
            return [person['name'] for row in data['handover'][side]['staff'] if row['scope'] == scope
                    for person in row['people']]

        try:
            with patch('lan_bitable_template_portal.workbench_calendar.dt.datetime', FixedClock), \
                 patch('lan_bitable_template_portal.workbench_calendar.read_roster', return_value=(staff, [day])), \
                 patch('lan_bitable_template_portal.workbench_calendar.allowed_modules', return_value=set()):
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as client:
                    path = '/api/personal-calendar?month=2026-12&view=roster'
                    aggregate = (await client.get(path)).json()['data']
                    single = (await client.get(path + '&scope=E', headers={'x-fixture-scope': 'E'})).json()['data']
            self.assertEqual(names(aggregate, 'current', 'C'), ['替班员', '同名人员'])
            for data in (aggregate, single):
                self.assertEqual(names(data, 'current', 'E'), ['同名人员', '正常长白', 'E楼白班'])
                self.assertEqual(names(data, 'incoming', 'E'), ['E楼夜班'])
            self.assertEqual(names(single, 'current', 'C'), [])
            self.assertNotIn('替班员', str(single['days'][day]['staff']))
            self.assertIn(unittest.mock.call(ROSTER_NAMESPACE, day), snapshot.call_args_list)
            http.assert_called_once()
        finally:
            await app.router.shutdown()

    async def test_seals_view_reads_only_current_day_and_authorized_buildings(self):
        today = dt.datetime.now(TZ).date()
        yesterday = today - dt.timedelta(days=1)
        tomorrow = today + dt.timedelta(days=1)
        auth = SimpleNamespace(session_scopes=lambda _: ['A', 'B'],
                               account_profile=lambda _: {'level':'L3', 'home_scope':'A'})
        app = FastAPI()
        controller = SimpleNamespace(_current_session=lambda _: {'user':{'open_id':'isolated'}})
        install_workbench_calendar(app, controller, SimpleNamespace(auth_manager=auth, service=object()))
        rows = [
            {'sealingName': title, 'startDate': f'{day}T{start}:00+08:00',
             'endDate': f'{last}T08:00:00+08:00', 'buildings': buildings}
            for title, day, start, last, buildings in (
                ('跨夜封网', yesterday, '22:00', today, ['A']),
                ('其他楼封网', yesterday, '22:00', today, ['B']),
                ('园区封网', today, '00:00', today, []),
                ('明日封网', tomorrow, '00:00', tomorrow, ['A']),
            )
        ]
        with patch('lan_bitable_template_portal.workbench_calendar.read_seals', return_value=rows), \
             patch('lan_bitable_template_portal.workbench_calendar.read_roster') as roster, \
             patch('lan_bitable_template_portal.workbench_calendar.read_changes') as changes, \
             patch('lan_bitable_template_portal.workbench_calendar.allowed_modules', return_value={'maintenance'}), \
             patch.dict(os.environ, {'CLIPFLOW_CALENDAR_SEALING_APP_TOKEN':'fixture', 'CLIPFLOW_CALENDAR_SEALING_TABLE_ID':'tblSource'}):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as client:
                path = f'/api/personal-calendar?month={str(today)[:7]}&view=seals'
                response = await client.get(path + '&scope=ALL')
                self.assertEqual((await client.get(path + '&scope=B')).status_code, 403)
            self.assertEqual(response.status_code, 200)
            result = response.json()['data']
            self.assertEqual(result['day'], str(today))
            self.assertEqual(result['seal_status'], 'ready')
            self.assertEqual([row['title'] for row in result['seal_windows']], ['跨夜封网', '园区封网'])
            roster.assert_not_called()
            changes.assert_not_called()
        await app.router.shutdown()

    async def test_calendar_reads_independent_sources_together_then_deduplicates(self):
        auth = SimpleNamespace(session_scopes=lambda _: ['A'], account_profile=lambda _: {'level': 'L1'})
        controller = SimpleNamespace(_current_session=lambda _: {'user': {'open_id': 'fixture'}})
        app = FastAPI()
        install_workbench_calendar(app, controller, SimpleNamespace(auth_manager=auth, service=object()))
        both_started = threading.Barrier(2, timeout=2)
        native = {**self.changes[0], 'source_id': 'source-a', 'order_number': 'same'}
        finished = {**native, 'source_id': 'source-ended', 'order_number': 'ended', 'finished': True}

        def changes(_service):
            both_started.wait()
            return [native, finished]

        def zhihang(_service, _month, scopes, modules, native_numbers, *, professions):
            both_started.wait()
            self.assertEqual(scopes, {'A'})
            self.assertEqual(modules, {'change'})
            self.assertIsNone(native_numbers)
            self.assertIsNone(professions)
            return {'2026-11-18': [{'title': '智航重复项', '_native_number': 'same'},
                                    {'title': '智航已结束但未同步', '_native_number': 'ended'},
                                    {'title': '智航独立项', '_native_number': 'other'}]}

        patch_root = 'lan_bitable_template_portal.workbench_calendar.'
        with patch(patch_root+'allowed_modules', return_value={'change'}), \
             patch(patch_root+'read_roster', return_value=([], [])), \
             patch(patch_root+'read_panorama_seals', return_value=([], True)), \
             patch(patch_root+'read_changes', side_effect=changes), \
             patch(patch_root+'read_zhihang_schedule', side_effect=zhihang), \
             patch.dict(os.environ, {'CLIPFLOW_CALENDAR_SEALING_APP_TOKEN': '', 'CLIPFLOW_CALENDAR_SEALING_TABLE_ID': ''}):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as client:
                response = await client.get('/api/personal-calendar?month=2026-11&scope=A')
        await app.router.shutdown()
        self.assertEqual(response.status_code, 200)
        data = response.json()['data']
        self.assertEqual(data['unavailable'], [])
        items = data['days']['2026-11-18']['items']
        self.assertEqual([item['title'] for item in items], ['A楼窗口', '智航独立项'])
        self.assertNotIn('_native_number', response.text)

    def test_zhihang_uses_successful_local_rows_with_grants_and_exact_buildings(self):
        documents = {
            'run:success':{'id':'success','kind':'risk','status':'success','created_at':'2026-11-19'},
            'run:failed':{'id':'failed','kind':'risk','status':'failed','created_at':'2026-11-20'},
            'run:change':{'id':'change','kind':'change','status':'success','created_at':'2026-11-20'},
            'run:event':{'id':'event','kind':'event','status':'success','created_at':'2026-11-20'},
            'run:inspection':{'id':'inspection','kind':'inspection','status':'success','created_at':'2026-11-20'},
            'rows:success':{code:{'楼栋':code+'楼','排查时间':'2026-11-18 14:00:00','检查项目':code+'楼排查'} for code in 'AB'},
            'rows:change':{
                'same':{'工单号':'copy','标题':'A楼本地已有','计划开始时间':'2026-11-18 21:00:00'},
                'new':{'工单号':'unique','标题':'A楼夜间变更','计划开始时间':'2026-11-18 21:00:00'},
                'unknown':{'标题':'未标楼栋','计划开始时间':'2026-11-18 21:00:00'},
                'completed':{'标题':'A楼已结束变更','计划开始时间':'2026-11-18 19:00:00','状态':'已结束'},
            },
            'rows:event':{'a':{'事件标题':'没有该模块','专业域编码':'5.1','发生时间':'2026-11-18 12:00:00'}},
            'rows:inspection':{
                'done':{'楼栋':'A楼','工单名称':'电气巡检','计划区间':'2026-11-18 02:30:00','工单状态':'正常完成'},
                'open':{'楼栋':'A楼','工单名称':'暖通巡检','计划区间':'2026-11-18 10:30:00','工单状态':'未完成'},
            },
        }
        store = SimpleNamespace(
            keep_wal_open=nullcontext,
            list_documents=lambda _namespace, key_prefix: [{'payload':row} for key,row in documents.items() if key.startswith(key_prefix)],
            get_document=lambda _namespace,key: documents[key])
        result = read_zhihang_schedule(SimpleNamespace(_state_store=store),'2026-11',{'A'},{'change','risk_inspection','daily'},{'copy'})
        self.assertEqual({row['title']:row['finished'] for row in result['2026-11-18']},
                         {'A楼夜间变更':False,'A楼排查':False,'电气巡检':True,'暖通巡检':False})
        self.assertTrue(all(row['source']=='智航' for row in result['2026-11-18']))

    async def test_guard_reads_the_last_verified_state_without_fetching_forecast(self):
        guard_state = {
            'current_warnings': [{'id':'current','title':'当前大风预警','guard_level':'三级'}],
            'current_guard_level': '三级',
            'last_error': '网络读取失败',
            'paused': True,
            'snapshot': {'authoritative_for_state':False,'warnings':[{'id':'unverified','title':'未经识别的预警'}],
                         'guard_level':'一级','actions':['未经确认的动作']},
        }
        controller = SimpleNamespace(_current_session=lambda request: {'user':{'open_id':'isolated'}})
        store = SimpleNamespace(get_critical_guard_weather_state=lambda: guard_state)
        app = FastAPI()
        app.state.lighthouse_icon_weather = SimpleNamespace(get=AsyncMock(side_effect=OSError('forecast unavailable')))
        install_workbench_calendar(app, controller, SimpleNamespace(service=SimpleNamespace(_state_store=store)))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as client:
            received = (await client.get('/api/personal-calendar/weather')).json()['data']
            self.assertTrue(received['warning_ready'])
            self.assertEqual(received['alerts'], guard_state['current_warnings'])
            self.assertEqual(received['guard_level'], '三级')
            self.assertIn('上次识别结果', received['guard_note'])
            self.assertIn('已暂停', received['guard_note'])
            self.assertEqual(received['guard_actions'], [])
            guard_state.update(current_warnings=[], current_guard_level='', last_error='', paused=False,
                               snapshot={'authoritative_for_state':True, 'source_state':'fresh', 'display_warnings':[]})
            cleared = (await client.get('/api/personal-calendar/weather')).json()['data']
            self.assertTrue(cleared['warning_ready'])
            self.assertEqual((cleared['alerts'], cleared['guard_level'], cleared['guard_note']), ([], '', ''))

            with patch.object(store, 'get_critical_guard_weather_state', side_effect=OSError('store unavailable')):
                unavailable = (await client.get('/api/personal-calendar/weather')).json()['data']
            self.assertFalse(unavailable['warning_ready'])
            self.assertTrue(unavailable['guard_read_failed'])
            self.assertEqual(unavailable['guard_note'], '暂时无法读取重保管理状态')
        app.state.lighthouse_icon_weather.get.assert_not_awaited()

    def test_handover_prefers_actual_dated_shifts_and_projects_staff_roles(self):
        day = '2026-11-28'
        payload = {'schedules': [
            {'scheduleDate': day, 'building': 'building_h', 'shift': 'white', 'teamText': 'B班',
             'dutyStaffActual': ['当班员', '当班长'], 'personText': '原定白班人员'},
            {'scheduleDate': day, 'building': 'building_h', 'shift': 'night', 'teamText': 'A班',
             'dutyStaffActual': [], 'personText': '接班长、接班员'},
            {'scheduleDate': day, 'building': 'building_d', 'shift': 'white',
             'dutyStaffActual': ['D楼值班员']},
        ]}
        service = SimpleNamespace(_critical_guard_weather_http_client=SimpleNamespace(
            request_json=lambda *_args, **_kwargs: payload))
        scheduled = read_scheduled_shifts(service, day[:7])
        legacy = [{'scheduleDate': day, 'building': 'H', 'shiftText': '白',
                   'people': [{'name': '已请假人员'}]}]
        profiles = [{'name': '当班长', 'scopes': ['H'], 'system_position': '运维值班长',
                     'position': '运维值班员', 'open_id': 'ou_leader'}]
        result = handover_roster({'H'}, merge_scheduled_roster(legacy, scheduled, profiles), [day],
                                 dt.datetime(2026, 11, 28, 10, tzinfo=TZ))
        current = result['current']['staff'][0]['people']
        self.assertEqual([person['name'] for person in current], ['当班员', '当班长'])
        self.assertEqual(current[1]['system_position'], '运维值班长')
        self.assertEqual(current[1]['open_id'], 'ou_leader')
        self.assertEqual([person['name'] for person in result['incoming']['staff'][0]['people']], ['接班长', '接班员'])

    async def test_unmatched_weather_warning_remains_visible_without_starting_guard(self):
        from lan_bitable_template_portal.critical_guard_weather import normalize_weather_snapshot

        payload = {
            'schemaVersion': '2.0', 'status':'clear', 'sourceState':'fresh', 'guardDecisionState':'fresh',
            'hasWarning':True, 'hasGuard':False, 'guard': {'required':False},
            'warnings':[{'id':'cold', 'title':'江苏省气象台发布寒潮蓝色预警', 'color':'blue', 'guardRequired':False}],
        }
        snapshot = normalize_weather_snapshot(payload)
        self.assertEqual(snapshot['warnings'], [])
        self.assertFalse(snapshot['fresh_for_publish'])
        controller = SimpleNamespace(_current_session=lambda _request: {'user':{'open_id':'isolated'}})
        store = SimpleNamespace(get_critical_guard_weather_state=lambda: {'current_warnings': [], 'current_guard_level': ''})
        fetch = Mock(side_effect=[{'source_state':'stale'}, snapshot])
        service = SimpleNamespace(_state_store=store, _fetch_critical_guard_weather_snapshot=fetch)
        app = FastAPI()
        install_workbench_calendar(app, controller, SimpleNamespace(service=service))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as client:
            data = (await client.get('/api/personal-calendar/weather')).json()['data']
            self.assertFalse(data['warning_ready'])
            data = (await client.get('/api/personal-calendar/weather?retry=1')).json()['data']
            self.assertEqual(fetch.call_count, 2)
            self.assertEqual(data['alerts'][0]['title'], payload['warnings'][0]['title'])
            self.assertTrue(data['warning_ready'])
            self.assertFalse(data['warning_stale'])
            self.assertEqual(data['guard_level'], '')
            self.assertEqual(data['guard_actions'], [])
            with patch.object(store, 'get_critical_guard_weather_state', side_effect=OSError):
                data = (await client.get('/api/personal-calendar/weather')).json()['data']
            self.assertTrue(data['guard_read_failed'])
            self.assertEqual(len(data['alerts']), 1)
        await app.router.shutdown()


if __name__ == '__main__':
    unittest.main()

