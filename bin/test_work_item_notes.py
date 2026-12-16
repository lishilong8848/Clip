"""Isolated business-record and HTTP acceptance for shared workbench notes."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from lan_bitable_template_portal.module_access import module_denial
from lan_bitable_template_portal.portal_service import PortalConflictError
from lan_bitable_template_portal.state_store import LanPortalStateStore
from lan_bitable_template_portal.work_item_notes import install_work_item_notes, Target, NoteError


@pytest.fixture
def portal(tmp_path):
    app = FastAPI()
    store = LanPortalStateStore(tmp_path / 'notes.sqlite')
    profiles = {actor: {'role': 'building', 'level': 'L2', 'category': 'engineer', 'enabled': True,
                        'modules': ['water'], 'scope_rules': ['D'], 'specialties': ['电气']}
                for actor in ('writer', 'reader', 'colleague', 'impersonated')}
    auth = SimpleNamespace(account_profile=profiles.__getitem__,
                           session_scopes=lambda s: profiles[s['user']['open_id']]['scope_rules'])

    def session(request):
        actor = request.cookies.get('test_session')
        if actor in profiles:
            return {'role': 'building', 'user': {'open_id': actor, 'name': actor.upper()},
                    'source': 'admin_impersonation' if actor == 'impersonated' else 'login'}

    runtime = SimpleNamespace(state_store=store, auth_manager=auth)
    controller = SimpleNamespace(_current_session=session, _request_base_url=lambda r: 'http://testserver',
                                 _read_json_request=lambda r, **kwargs: r.json())
    app.middleware('http')(lambda r, next_: guarded(r, next_))

    async def guarded(request, next_):
        denial = await module_denial(request, controller, runtime)
        return denial if denial is not None else await next_(request)

    rows = {'w1': {'record_id': 'w1', 'scope_code': 'D', 'profession': '供配电', 'title': '水表'}}

    @app.get('/api/capacity/water/records/{record_id}')
    async def water(record_id: str, request: Request):
        row = rows.get(record_id) or {}
        if callback := rows.get('on_read'):
            callback()
        return {'ok': True, 'data': {**row, 'edit_policy': {'can_edit': request.cookies.get('test_session') != 'reader'}}}

    install_work_item_notes(app, controller, runtime)
    client = TestClient(app)

    def call(actor='writer', *, key='water:D:w1', scope='D', body=None, origin='http://testserver', **extra):
        headers = {'origin': origin}
        if actor:
            headers['cookie'] = 'test_session=' + actor
        return client.request('GET' if body is None else 'PUT', '/api/workbench/item-note',
                              params={'kind': 'water', 'scope': scope, 'key': key, **extra},
                              json=body, headers=headers)

    def previews(items, actor='writer'):
        return client.post('/api/workbench/item-note/previews', json=items,
                           headers={'cookie': 'test_session=' + actor} if actor else {})

    call.previews = previews
    return call, rows, profiles, store


def test_read_write_clear_and_authority(portal):
    call, rows, profiles, store = portal
    first = call().json()['data']
    assert first == {'revision': 0, 'text': '', 'updated_by': '', 'updated_at': None, 'can_edit': True}
    saved = call(body={'revision': 0, 'text': '待复核'}).json()['data']
    assert saved['revision'] == 1 and saved['updated_by'] == 'WRITER'
    assert datetime.fromisoformat(saved['updated_at']).utcoffset() is not None
    rows['w1']['title'] = '改名后'
    assert call('reader', scope='CAMPUS').json()['data'] == {**saved, 'can_edit': False}
    assert call('reader', body={'revision': 1, 'text': ''}).status_code == 403
    assert call('colleague', scope='D楼', body={'revision': 1, 'text': ''}).json()['data']['revision'] == 2
    assert call(body={'revision': 1, 'text': '旧页面'}).status_code == 409
    assert call(body={'revision': 0, 'text': '重建'}).status_code == 409
    cleared = call().json()['data']
    assert cleared['updated_by'] == 'COLLEAGUE' and cleared['text'] == '' and cleared['revision'] == 2
    profiles['writer']['modules'] = []
    assert call().status_code == 403
    assert len(store.list_documents('work_item_remark')) == 1


def test_scope_profession_missing_target_and_forgery(portal):
    call, rows, profiles, store = portal
    body = {'revision': 0, 'text': 'test'}
    assert call(None).status_code == 401
    assert call('impersonated', body=body).status_code == 403
    assert call('impersonated').json()['data']['can_edit'] is False
    assert call(body=body, origin='https://foreign.invalid').status_code == 403
    for extra in ({'scope': 'E'}, {'key': 'water:E:w1', 'scope': 'ALL'}, {'key': 'water:D:missing'},
                  {'key': 'notice:maintenance:plan:w1'}, {'key': 'water:D:null'}, {'key': 'water:D:../w1'}):
        assert call(body=body, **extra).status_code == 404
    for field in ('can_edit', 'scope', 'updated_by', 'actor_id', 'target_record_id'):
        assert call(body={**body, field: 'fake'}).status_code == 400
        assert call(**{field: 'fake'}).status_code in {400, 404}
    for invalid in (True, -1, 0.0, '0', None):
        assert call(body={**body, 'revision': invalid}).status_code == 400
    assert call(body={**body, 'text': '字' * 2001}).status_code == 400
    rows['w1']['scope_code'] = 'E'
    assert call().status_code == 404
    rows['w1'].update(scope_code='D', profession='暖通')
    assert call().status_code == 404
    assert call(body=body).status_code == 404
    assert store.list_documents('work_item_remark') == []


def test_preview_batch_reuses_authorized_reads_and_honors_live_record_permissions(portal):
    call, rows, profiles, _ = portal
    full = '待复核' * 70
    assert call(body={'revision': 0, 'text': full}).status_code == 200
    reads = []
    rows['on_read'] = lambda: reads.append(True)
    locator = {'kind': 'water', 'scope': 'D', 'key': 'water:D:w1'}
    items = [locator, locator, {**locator, 'key': 'water:D:not-saved'},
             {**locator, 'scope': 'E'}, {**locator, 'key': 'water:E:w1', 'scope': 'ALL'}]
    response = call.previews(items)
    assert response.headers['cache-control'] == 'private, no-store'
    assert response.json()['data']['notes'] == [{'index': i, 'text': full[:120] + '…'} for i in (0, 1)]
    assert reads == [True]
    assert call.previews(items, 'impersonated').json()['data']['notes']
    assert call.previews(items, None).status_code == 401
    assert call.previews([locator] * 121).status_code == 400
    profiles['writer']['modules'] = []
    assert call.previews(items).json()['data']['notes'] == []
    profiles['writer']['modules'] = ['water']
    rows['w1']['profession'] = '暖通'
    assert call.previews(items).json()['data']['notes'] == []
    rows['w1']['profession'] = '供配电'
    rows['on_read'] = lambda: profiles['writer'].update(scope_rules=['E'])
    assert call.previews([locator]).status_code == 403


def test_independent_connections_after_clear(tmp_path):
    path = tmp_path / 'race.sqlite'
    db = LanPortalStateStore(path)
    barrier = Barrier(6)
    db.save_work_item_remark('one', 'one', 0, 'a', '甲')
    db.save_work_item_remark('one', '', 1, 'b', '乙')

    def write(index):
        peer = LanPortalStateStore(path)
        barrier.wait(timeout=10)
        try:
            return peer.save_work_item_remark('one', str(index), 2, str(index), '丙')
        except PortalConflictError:
            return None

    with ThreadPoolExecutor(max_workers=6) as pool:
        winners = [r for r in pool.map(write, range(6)) if r]
    assert len(winners) == 1 and winners[0]['revision'] == 3
    assert LanPortalStateStore(path).get_work_item_remark('one') == winners[0]
    assert db.get_work_item_remark('other')['revision'] == 0


def test_revoked_scope_during_record_lookup(portal):
    call, rows, profiles, store = portal
    rows['on_read'] = lambda: profiles['writer'].update(scope_rules=['E'])
    assert call(body={'text':'changed','revision':0}).status_code == 403
    assert store.list_documents('work_item_remark') == []


ACCESS = ('ou_1', '工程师', False, {'ALL'}, {'category': 'engineer', 'specialties': ['电气']})


def resolve(kind, key, payload, *, scope='D', access=ACCESS, extra=None):
    async def read(path, **params):
        return (extra or {}).get(path, payload)
    return asyncio.run(Target({'kind': kind, 'scope': scope, 'key': key}, access, read).resolve())


@pytest.mark.parametrize('kind,key,data,editable', [
    ('events', 'event:r', {'scope':'D','snapshot_exists':True,'records':[{'source_record_id':'r','building_codes':['D'],'status':'处理中'}]}, True),
    ('event_notices','event_notices:D:web_id', {'items':[{'event_id':'web_id','access_scopes':['D'],'state':'active'}]}, True),
    ('repair_management','repair:r', {'record':{'record_id':'r','building_codes':['D'],'followup_state_verified':True}}, True),
    ('repair_management','repair:r', {'record':{'record_id':'r','building_codes':['D'],'read_only':True}}, False),
    ('engineer_mop','engineer_mop:D:maintenance:source:r', {'notices':[{'notice_key':'maintenance:source:r','building':'D楼'}]}, True),
    ('critical_guard','guard:D:t', {'task_id':'t','target_scopes':['D'],'template_outdated':False,
        'responses':[{'scope':'D','response_id':'f'}]}, True),
    ('pre_shift','pre_shift:D:2026-01-01:D:白', {'id':'2026-01-01:D:白','scope':'D','can_submit':True}, True),
    ('cabinet','cabinet:D:b', {'batch_id':'b','scopes':['D','E'],'rows':[{'scope':'E','editable':True}]}, False),
    ('accounts','accounts:D:req', {'items':[{'request_id':'req','open_id':'ou_2','requested_scopes':['D'],'status':'pending'}]}, True),
    ('inspection','inspection:D:2026-01-02:白:2', {'duty':{'scope':'D','date':'2026-01-02','shift':'白'},
        'round_limit':2,'round':2,'can_edit':True}, True),
    ('drills','drills:D:2026-01-01:夜:id:B班', {'scope':'D','date':'2026-01-01','shift':'夜',
        'items':[{'id':'id','groups':['B班'],'can_handle':False}]}, False),
    ('tool_external','tool_external:D:asset', {'due_inspections':[{'id':'asset','scope':'D','due':'2026-02-01'}]}, True),
    ('tool_management','tool_management:D:s:a', {'id':'s','kind':'self','items':[{'id':'a','asset':{'scope':'D','id':'a'},
        'can_review':True}]}, True),
    ('risk_inspection','risk:r', {'id':'r','status':'active','self_id':'u','people':[{'id':'u','scope':'D',
        'items':[{'scope':'D','status':'pending'}]}]}, True),
    ('signatures','signature:self', {'person':{'source':'staff','record_id':'p','building':'D楼','is_self':True,'can_request':True}}, True),
])
def test_work_item_sources(kind, key, data, editable):
    identity, can_edit = resolve(kind, key, data)
    assert identity and can_edit is editable


def test_notice_aliases_and_other_record_kinds():
    plan = {'scope':'D','records':[{'record_id':'p','work_type':'maintenance','building_codes':['D','E'],
                                   'linked_ongoing':{'active_item_id':'a','building_codes':['D','E']}}]}
    active = {'scope':'ALL','ongoing':[{'active_item_id':'a','work_type':'maintenance','building_codes':['D','E']}]}
    a = resolve('notices', 'notice:maintenance:plan:p', plan)
    assert resolve('notice_plans','notice:maintenance:plan:p', plan) == a
    assert resolve('notices','notice:maintenance:active:a', active, scope='ALL') == a
    own = {'can_answer':True,'self_person':{'id':'p'}}
    paper = {'id':'one','person_id':'p','scope':'D','status':'pending'}
    assert resolve('learning','learning:one',paper,extra={'/api/learning/bootstrap':own})[1]
    assert not resolve('learning','learning:one',paper,extra={'/api/learning/bootstrap':{'can_answer':True}})[1]
    ali = {'can_confirm':True,'items':[{'target_record_id':'a','state':'awaiting_confirmation'}]}
    assert resolve('ali_confirmation','ali_confirmation:H:a',ali,scope='H')[1]
    signature = {'person':{'is_self':True,'can_request':True,'record_id':'p','source':'staff','building':'D楼'}}
    assert resolve('signatures','signature:self',signature)[0] != resolve('signatures','signature:self',
        signature, access=('ou_2', *ACCESS[1:]))[0]


@pytest.mark.parametrize('kind,key', [
    ('learning','learning:personal'), ('pre_shift','pre_shift:D:history'),
    ('engineer_mop','engineer_mop:D:maintenance:generated:abc'), ('accounts','accounts:D:undefined'),
    ('notices','notice:maintenance:active:null'), ('new_source','new_source:x'),
    ('cabinet','cabinet:D:'), ('inspection','inspection:X:2026-01-02:夜:1'),
])
def test_unaddressable_items_never_open_business_data(kind, key):
    read = AsyncMock()
    with pytest.raises(NoteError):
        asyncio.run(Target({'kind':kind,'scope':'D','key':key}, ACCESS, read).resolve())
    read.assert_not_awaited()


def test_ambiguous_key_does_not_pick_first():
    data = {'scope':'D','records':[{'record_id':'r','building_codes':['D'],'source_table_id':i} for i in ['t1','t2']]}
    with pytest.raises(NoteError):
        resolve('events', 'event:r', data)


def test_unbound_active_display_id_and_malformed_record_scope():
    row = {'record_id':'label-only','work_type':'maintenance','building_codes':['D']}
    with pytest.raises(NoteError):
        resolve('notices','notice:maintenance:active:label-only',{'scope':'D','ongoing':[row]})
    row = {'record_id':'r','work_type':'maintenance','building_codes':'CAMPUS'}
    with pytest.raises(NoteError):
        resolve('notices','notice:maintenance:plan:r',{'scope':'D','records':[row]})


def test_impersonation_uses_the_original_read_allowlist():
    from lan_bitable_template_portal.account_impersonation import request_allowed
    assert request_allowed('/api/workbench/item-note', 'GET')
    assert not request_allowed('/api/workbench/item-note', 'PUT')
    assert not request_allowed('/api/signatures/management/account', 'GET')
    assert not request_allowed('/api/auth/permission-requests/admin', 'GET')


def test_portal_app_with_real_event_snapshot(tmp_path, monkeypatch):
    # Use the normal route registration, middleware, event reader and SQLite projection.
    monkeypatch.setenv('CLIPFLOW_DATA_DIR', str(tmp_path))
    from clipflow_backend.main import FastAPIPortalController, PortalRuntime
    from lan_bitable_template_portal.portal_auth import AUTH_COOKIE_NAME
    controller = FastAPIPortalController(host='127.0.0.1', port=18766)
    store = LanPortalStateStore(tmp_path / 'isolated.sqlite')
    monkeypatch.setattr(PortalRuntime, 'state_store', store)
    monkeypatch.setattr(PortalRuntime.service, '_state_store', store)
    monkeypatch.setattr(PortalRuntime.service, '_event_source_config', lambda: ('fixture', 'table', 'fixture'))
    auth = PortalRuntime.auth_manager
    granted = {'u': ['D'], 'boss': ['ALL']}
    profiles = {u:{'enabled': True, 'level': 'L2', 'category':'engineer', 'role':'building',
                   'modules':['event'], 'scope_rules':scopes, 'specialties':['电气']} for u, scopes in granted.items()}
    monkeypatch.setattr(auth, 'account_profile', profiles.__getitem__)
    monkeypatch.setattr(auth, 'directory_block_reason', lambda _: '')
    monkeypatch.setattr(auth, '_permission_user', lambda actor: profiles.get(actor))
    monkeypatch.setattr(auth, 'get_session', lambda token: {'role':'building','user':{'open_id':token,'name':token}}
                        if token in profiles else None)
    monkeypatch.setattr(controller, '_with_auth_context', lambda data, *_: data)
    client = TestClient(controller._build_app())
    row = {'record_id':'rec1','source_record_id':'rec1','source_table_id':'table',
           'building_codes':['D'], 'title':'相同标题','specialty':'电气','status':'处理中'}
    month = '2026-09'
    rows = [row, {**row, 'record_id':'rec2','source_record_id':'rec2'},
            {**row, 'record_id':'','source_record_id':''}]
    store.replace_event_month_snapshot(month, rows)
    endpoint = '/api/workbench/item-note'
    def request(actor, key='event:rec1', scope='D', body=None):
        return client.request('PUT' if body is not None else 'GET', endpoint, json=body,
                              params={'kind':'events','scope':scope,'key':key,'month':month},
                              headers={'Origin':'http://testserver','Cookie':f'{AUTH_COOKIE_NAME}={actor}'})

    first = request('u', body={'text':'处理摘要','revision':0})
    assert first.status_code == 200, first.text
    assert first.json()['data']['revision'] == 1
    assert request('boss',scope='ALL').json()['data']['text'] == '处理摘要'
    assert request('u',key='event:rec2').json()['data']['revision'] == 0
    assert request('u',key='event:相同标题').status_code == 404
    store.replace_event_month_snapshot(month, [{**row,'title':'已改名'}])
    assert request('u').json()['data']['text'] == '处理摘要'
    for change in ({'specialty':'暖通'}, {'building_codes':['E']}):
        store.replace_event_month_snapshot(month, [{**row, **change}])
        assert request('u').status_code == 404
        assert request('u', body={'text':'','revision':1}).status_code == 404
    assert len(store.list_documents('work_item_remark')) == 1

    # Exercise the normal workbench projection too. Reading a remark must not
    # schedule reconciliation or refresh an external source.
    for profile in profiles.values():
        profile['modules'].append('maintenance')
    notice = {'work_type':'maintenance','notice_type':'维保通告','active_item_id':'active-1',
              'target_record_id':'recTarget','building_codes':['D'],'specialty':'电气',
              'title':'同名维保','status':'进行中'}
    def ongoing(scope, *, require_available, include_images=True):
        assert require_available
        return [notice]
    monkeypatch.setattr(controller, '_get_ongoing', ongoing)
    monkeypatch.setattr(controller, '_reconcile_orphan_started_items', lambda *_: pytest.fail('unexpected reconciliation'))
    monkeypatch.setattr(controller, '_ensure_source_snapshot_background', lambda *_: pytest.fail('unexpected refresh'))
    params = {'kind':'notices','key':'notice:maintenance:active:active-1','scope':'D'}
    write = client.put(endpoint, params=params, headers={'Origin':'http://testserver','Cookie':f'{AUTH_COOKIE_NAME}=u'},
                       json={'text':'维保备注','revision':0})
    assert write.status_code == 200, write.text
    other = client.get(endpoint, params={**params,'scope':'ALL'}, headers={'Cookie':f'{AUTH_COOKIE_NAME}=boss'})
    assert other.json()['data']['text'] == '维保备注'


def test_inspection_round_target_never_uses_previous_shift():
    from lan_bitable_template_portal.daily_inspection import DailyInspection
    duty = {'date':'2026-11-02','shift':'白','scope':'E'}
    state = {'active':{'duty':duty,'round':2}, 'history':[]}
    svc = SimpleNamespace(load=lambda _:state, next_round=lambda *_:1)
    assert DailyInspection.note_target(svc,duty,True)['round'] == 2
    other = DailyInspection.note_target(svc,{**duty,'shift':'夜'},False)
    assert other['round'] == 1 and not other['can_edit']


def test_drill_handler_requires_assigned_roster_identity():
    from test_workbench_drills import CREW, NOW, batch, local_store
    from lan_bitable_template_portal.workbench_drills import pending_drills
    store = local_store(batch())
    def read(actor):
        return pending_drills(store,lambda day:{'date':day,'complete':True,'people':[CREW]},
                              'E',NOW,note_actor=actor)['items'][0]
    assert read(CREW)['can_handle'] is True
    assert read({**CREW,'open_id':'another'})['can_handle'] is False
