import datetime as dt
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from lan_bitable_template_portal import workbench_drills as desk
from lan_bitable_template_portal import zhihang_data_sources as source
from lan_bitable_template_portal.portal_auth import PortalAuthManager
from lan_bitable_template_portal.portal_service import BUILDING_OPEN_ID_MAP, PortalError
from lan_bitable_template_portal.zhihang_data_sync import NS, WORKBENCH_DRILL_KEY, TZ, ZhihangSync
from test_zhihang_data_sync import Cloud, Store


NOW = dt.datetime(2026, 12, 31, 23, 30, tzinfo=TZ)
DAY = '2026-12-31'
PLAN = {
    'id': 'p1', 'exerciseScenarioName': '切换演练', 'exerciseMajor': '电气',
    'exerciseYear': 2026, 'exerciseMonth': 'Dec', 'approvalStatus': 'COMPLETED',
    'orderStatus': 11, 'executeStatus': 'COMPLETED', 'plannedExerciseEndTime': DAY + ' 23:00:00',
    'exerciseObjectList': [{'datacenterCode': '9', 'classGroup': 'A'},
                           {'datacenterCode': '9', 'classGroup': 'B'},
                           {'datacenterCode': '8', 'classGroup': 'A'}],
    'relatedEventList': [{'eventNumber': 'event-1'}],
}
EVENT = {'drillId': 'plan_id_p1', 'eventNumber': 'event-1', 'domainCode': '9',
         'exerciseObjectStr': 'A班', 'orderStatus': 11, 'happenTime': DAY + ' 23:00:00'}
CREW = {'scope': 'E', 'shift': '夜', 'group': 'A班', 'name': '同名', 'open_id': 'ou_night'}


def batch(*events):
    return desk.project_plan(PLAN, source._drill_map(PLAN, [], ''), events, NOW)


def local_store(plan, reference=NOW):
    store = Store()
    store.put_documents(NS, {'run:r1': {'id': 'r1', 'kind': 'drill', 'status': 'success',
                                        'reference_at': reference.isoformat()},
                             WORKBENCH_DRILL_KEY + 'r1': {'id:p1': plan}})
    return store


@pytest.mark.parametrize('wrong', [
    {'domainCode': '8'}, {'exerciseObjectStr': 'B班'}, {'drillId': 'plan_id_p10'},
    {'drillId': '', 'eventNumber': 'event-10'}, {'orderStatus': 12}, {'orderStatus': 5}, {'orderStatus': 13},
    {'orderStatus': ''}, {'practice': True}, {'drill': False},
    {'happenTime': '2027-01-01 03:01:00'}, {'happenTime': ''},
    {'exerciseObjectStr': 'A班、B班'}, {'exerciseObjectStr': '同名'}, {'dcCode': '8'},
    {'exerciseObjectList': [{'datacenterCode': '9', 'classGroup': 'B'}]},
])
def test_wrong_completion_never_removes_current_group(wrong):
    plan = batch(EVENT | wrong)
    roster = Mock(return_value={'date': DAY, 'complete': True, 'people': [CREW]})
    result = desk.pending_drills(local_store(plan), roster, 'E', NOW, member=CREW)
    assert result['items'][0]['groups'] == ['A班']


def test_unapproved_or_terminated_plan_and_ambiguous_event_numbers():
    for overrides in ({'approvalStatus': 'NOAPPROVAL'}, {'approvalStatus': 'APPROVING'},
                      {'approvalStatus': 'REJECTED'}, {'orderStatus': 13}):
        plan = PLAN | overrides
        assert desk.project_plan(plan, source._drill_map(plan, [], ''), [], NOW)['active'] is False
    linked = EVENT | {'drillId': ''}
    assert batch(linked, linked | {'domainCode': '8'})['completed'] == []
    plan = PLAN | {'createTime': '2027-01-01 00:01:00'}
    assert desk.project_plan(plan, source._drill_map(plan, [], ''), [EVENT], NOW)['completed'] == []


def test_overnight_exact_match_and_no_cross_group_or_month():
    plan = batch(EVENT | {'drillId': ''})  # Exact related event number is also a source key.
    assert plan['completed'] == ['E:A']
    other = CREW | {'group': 'B班', 'open_id': 'ou_other'}
    earlier_day = CREW | {'shift': '白', 'open_id': 'ou_day'}
    roster = Mock(return_value={'date': DAY, 'complete': True, 'people': [CREW, other, earlier_day]})
    store = local_store(plan)
    result = desk.pending_drills(store, roster, 'E', NOW)
    roster.assert_called_once_with(DAY)

    assert (result['date'], result['shift'], result['month'], result['valid_until']) == (
        DAY, '夜', '2026-12', '2027-01-01T00:00:00+08:00')
    assert result['items'][0]['groups'] == ['B班']
    for viewer in (CREW, earlier_day, {'open_id': 'ou_unrelated', 'name': '同名'}):
        assert desk.pending_drills(store, roster, 'E', NOW, member=viewer)['items'] == []
    assert desk.pending_drills(store, roster, 'E', NOW, professions=['暖通'])['items'] == []
    after_midnight = dt.datetime(2027, 1, 1, 3, tzinfo=TZ)
    roster.reset_mock()
    result = desk.pending_drills(store, roster, 'E', after_midnight)
    assert result['month'] == '2027-01' and result['date'] == DAY
    assert result['items'] == [] and not result['partial']
    roster.assert_not_called()
    january = batch() | {'period': [2027, 1]}
    result = desk.pending_drills(local_store(january, after_midnight), roster, 'E', after_midnight, member=CREW)
    assert result['items'][0]['groups'] == ['A班']
    assert result['valid_until'] == '2027-01-01T08:00:00+08:00'
    roster.assert_called_once_with(DAY)


def test_daily_report_uses_actual_closure_and_today_plan():
    from lan_bitable_template_portal.daily_report_drills import report_zhihang_drills
    from lan_bitable_template_portal.portal_service import MaintenancePortalService
    plan = batch(EVENT | {'closeTime': DAY + ' 23:15:00'})
    assert plan['completed_at'] == {'E:A': DAY + 'T23:15:00+08:00'}
    service = object.__new__(MaintenancePortalService)
    service._state_store = local_store(plan)
    rows = report_zhihang_drills(service, 'E', NOW - dt.timedelta(days=1), NOW)
    assert {row['action_summary']: row['status_tone'] for row in rows} == {
        '智航·A班关闭': 'completed', '智航·B班计划': 'ongoing'
    }
    service._state_store = local_store(batch(EVENT))
    rows = report_zhihang_drills(service, 'E', NOW - dt.timedelta(days=1), NOW)
    assert [row['action_summary'] for row in rows] == ['智航·B班计划']

def test_missing_or_fully_completed_plans_skip_roster_but_unavailable_sources_raise():
    roster = Mock(return_value={'date': DAY, 'complete': True, 'people': [CREW]})
    store = local_store(batch())
    store.delete_document(NS, WORKBENCH_DRILL_KEY + 'r1')
    completed = batch(EVENT, EVENT | {'eventNumber': 'event-2', 'exerciseObjectStr': 'B班'},
                      EVENT | {'eventNumber': 'event-3', 'domainCode': '8'})
    assert completed['completed'] == completed['assigned']
    for source_store in (Store(), store, local_store(completed)):
        result = desk.pending_drills(source_store, roster, 'E', NOW)
        assert result['items'] == [] and not result['partial']
    roster.assert_not_called()
    store.put_document(NS, 'run:r1', {'id': 'r1', 'kind': 'drill', 'status': 'failed', 'reference_at': NOW.isoformat()})
    with pytest.raises(desk.DrillSourceUnavailable, match='读取失败'):
        desk.pending_drills(store, roster, 'E', NOW)
    roster.return_value['date'] = '2027-01-01'
    with pytest.raises(desk.DrillSourceUnavailable, match='排班'):
        desk.pending_drills(local_store(batch()), roster, 'E', NOW)
    roster.return_value['date'] = DAY
    plan = batch() | {'assigned': ['D:A']}
    result = desk.pending_drills(local_store(plan), roster, 'E', NOW)
    assert result['partial'] is True and result['items'] == []


@pytest.mark.parametrize(('level', 'category', 'role', 'expected'), [
    ('L3', 'supervisor', 'building', (None, False)),
    ('L3', 'other', 'building', (None, False)),
    ('L2', 'other', 'building', (('暖通',), False)),
    ('L4', 'engineer', 'building', (('暖通',), False)),
    ('L4', 'operator', 'building', (None, True)),
    ('L4', 'duty', 'building', (None, True)),
    ('L4', 'other', 'building', (None, True)),
    ('L1', 'manager', 'admin', (None, False)),
])
def test_credential_classes(level, category, role, expected):
    auth = Mock(spec=PortalAuthManager)
    auth.normalize_scope.side_effect = PortalAuthManager.normalize_scope
    auth.scope_allowed.return_value = True
    auth.account_profile.return_value = {'level': level, 'category': category, 'role': role,
                                         'specialties': ['空调'], 'modules': ['drills'], 'home_scope': 'E'}
    viewer = {'open_id': 'ou_person'}
    scope, professions, member = desk.drill_audience(auth, {'user': viewer, 'role': role}, 'E')
    assert scope == 'E' and (professions, member == viewer) == expected
    with pytest.raises(PortalError):
        desk.drill_audience(auth, {'user': viewer, 'role': 'guest'}, 'E')


def test_fixed_duty_and_unsupported_buildings():
    auth = Mock(spec=PortalAuthManager)
    auth.normalize_scope.side_effect = PortalAuthManager.normalize_scope
    auth.scope_allowed.return_value = True
    auth.account_profile.return_value = {'level': 'L4', 'category': 'duty', 'modules': ['drills']}
    session = {'user': {'open_id': BUILDING_OPEN_ID_MAP['E']}, 'role': 'building'}
    assert desk.drill_audience(auth, session, 'E') == ('E', None, None)
    for scope in ('D', 'H', '110', 'ALL'):
        with pytest.raises(PortalError):
            desk.drill_audience(auth, session, scope)


def test_route_requires_login_module_and_building_scope(monkeypatch):
    from clipflow_backend.main import FastAPIPortalController, PortalRuntime

    auth = PortalRuntime.auth_manager
    controller = FastAPIPortalController(host='127.0.0.1', port=18766)
    session = {'user': {'open_id': 'ou_supervisor'}, 'role': 'building'}
    profile = {'level': 'L3', 'category': 'supervisor', 'home_scope': 'E', 'modules': ['drills']}
    current_session = Mock(return_value=session)
    now = dt.datetime.now(TZ)
    (day, shift), _ = desk.handover_shifts(now)
    roster = Mock(return_value={'date': day.isoformat(), 'complete': True, 'people': [CREW | {'shift': shift}]})
    monkeypatch.setattr(controller, '_current_session', current_session)
    monkeypatch.setattr(controller, '_with_auth_context', lambda payload, *_: payload)
    monkeypatch.setattr(auth, 'account_profile', lambda *_: profile)
    monkeypatch.setattr(auth, 'scope_allowed', lambda _, scope: scope == 'E')
    store = local_store(batch() | {'period': [now.year, now.month]}, now)
    monkeypatch.setattr(PortalRuntime.service, '_state_store', store)
    monkeypatch.setattr('lan_bitable_template_portal.personnel_source.daily_roster', roster)
    client = TestClient(controller._build_app())
    result = client.get('/api/drills/workbench?scope=E')
    assert result.status_code == 200
    assert result.json()['data']['month'] == now.strftime('%Y-%m')
    assert result.json()['data']['items'][0]['groups'] == ['A班']
    store.delete_document(NS, WORKBENCH_DRILL_KEY + 'r1')
    result = client.get('/api/drills/workbench?scope=E')
    assert result.status_code == 200 and result.json()['data']['items'] == []
    assert result.json()['data']['partial'] is False
    run = store.get_document(NS, 'run:r1')
    store.put_document(NS, 'run:r1', run | {'status': 'failed'})
    assert client.get('/api/drills/workbench?scope=E').status_code == 503
    for denied in ('D', 'H', '110'):
        assert client.get('/api/drills/workbench', params={'scope': denied}).status_code == 403
    profile['modules'] = []
    assert client.get('/api/drills/workbench?scope=E').status_code == 403
    current_session.return_value = None
    assert client.get('/api/drills/workbench?scope=E').status_code == 401
    roster.assert_called_once()


def test_partitions_share_only_this_requests_sources_and_filter_each_building(monkeypatch):
    from clipflow_backend.main import FastAPIPortalController, PortalRuntime

    controller = FastAPIPortalController(host='127.0.0.1', port=18766)
    auth = PortalRuntime.auth_manager
    session = {'user': {'open_id': 'ou_night'}, 'role': 'admin'}
    monkeypatch.setattr(controller, '_current_session', lambda *_: session)
    monkeypatch.setattr(controller, '_with_auth_context', lambda payload, *_: payload)
    monkeypatch.setattr(auth, 'account_profile', lambda *_: {'role': 'admin', 'modules': ['drills']})
    monkeypatch.setattr(auth, 'scope_allowed', lambda _, scope: scope in ('D', 'E'))
    now = dt.datetime.now(TZ)
    (day, shift), _ = desk.handover_shifts(now)
    store = local_store(batch() | {'period': [now.year, now.month], 'scopes': ['D', 'E'],
                                    'assigned': ['D:B', 'E:A'], 'completed': []}, now)
    scans = Mock(wraps=store.list_documents)
    monkeypatch.setattr(store, 'list_documents', scans)
    monkeypatch.setattr(PortalRuntime.service, '_state_store', store)
    roster = Mock(return_value={'date': day.isoformat(), 'complete': True, 'people': [
        CREW | {'shift': shift}, CREW | {'shift': shift, 'scope': 'D', 'group': 'B班', 'open_id': 'ou_other'}]})
    monkeypatch.setattr('lan_bitable_template_portal.personnel_source.daily_roster', roster)
    client = TestClient(controller._build_app())
    url = '/api/drills/workbench?scope=D&desk_scopes=D,E,A&note_permissions=1'
    parts = client.get(url).json()['data']['partitions']
    assert parts['A'] == {'status': 403}
    assert parts['D']['data']['items'][0]['groups'] == ['B班']
    assert parts['D']['data']['items'][0]['can_handle'] is False
    assert parts['E']['data']['items'][0]['groups'] == ['A班']
    assert parts['E']['data']['items'][0]['can_handle'] is True
    assert scans.call_count == roster.call_count == 1
    roster.side_effect = TimeoutError()
    parts = client.get(url).json()['data']['partitions']
    assert parts == {'A': {'status': 403}, 'D': {'status': 503}, 'E': {'status': 503}}
    assert scans.call_count == roster.call_count == 2
    store.delete_document(NS, WORKBENCH_DRILL_KEY + 'r1')
    parts = client.get(url).json()['data']['partitions']
    assert parts['E']['data']['items'] == parts['D']['data']['items'] == []
    assert scans.call_count == 3 and roster.call_count == 2
    client.close()


def test_private_projection_is_preserved_on_preview_reuse_without_exporting_fields():
    plan = batch(EVENT)
    fields = {'计划ID': 'p1', '演练月份': '12月'}
    store = Store()
    cloud = Cloud()
    cloud.rows.clear()
    list_all = cloud.list_all
    cloud.list_all = lambda path='records': (
        [{'field_name': name, 'type': 1} for name in fields] if path == 'fields' else list_all(path))
    sender = Mock()
    service = ZhihangSync(store, cloud=lambda _: cloud, notify=sender,
                          pull=lambda *_: {'drill': {'id:p1': fields}, 'workbench_drill': {'id:p1': plan}})
    try:
        service.configure('drill', {'confirmed': True})
        preview, future = service.start_now('drill', 'preview')
        assert future.result(5)['status'] == 'success'
        assert service.detail(preview['id'])['rows'] == [fields]
        assert store.get_document(NS, WORKBENCH_DRILL_KEY + preview['id']) == {'id:p1': plan}
        sync, future = service.start_now('drill', 'sync', preview['id'])
        assert future.result(5)['status'] == 'success'
        assert store.get_document(NS, WORKBENCH_DRILL_KEY + sync['id']) == {'id:p1': plan}
        assert list(cloud.rows.values()) == [fields]
        sender.assert_not_called()
    finally:
        service.close()
