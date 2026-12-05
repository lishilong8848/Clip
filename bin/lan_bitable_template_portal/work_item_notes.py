"""Shared workbench notes. WorkItem keys locate business records, never grant access."""
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import json
import logging
import re
from urllib.parse import quote, urlsplit

import httpx
from fastapi import Request
from fastapi.responses import JSONResponse

from .account_impersonation import COOKIE
from .assistant_shared_read import SHARED_READ
from .cabinet_guest import is_cabinet_guest
from .identity_utils import canonical_target_record_id, is_local_record_id
from .module_access import NOTICE_MODULES, engineer_professions, professional_record_visible
from .portal_auth import TOPIC_EXECUTION
from .portal_service import MaintenancePortalService, PortalConflictError


class NoteError(ValueError):
    def __init__(self, status, message):
        self.status = status
        super().__init__(message)


def found(condition):
    if not condition:
        raise NoteError(404, '无法定位有权查看的业务事项。')


def identifier(value):
    found(isinstance(value, str) and 0 < len(value) <= 512 and value.strip() == value
          and value.casefold() not in {'undefined', 'null', 'none', '.', '..'}
          and not re.search(r'[/\\%?#\x00-\x1f\x7f]', value))
    return value


def unique(rows, field, value):
    matches = [r for r in rows if isinstance(r, dict) and r.get(field) == value]
    found(len(matches) == 1)
    return matches[0]


def flags(row, *names):
    return any(row.get(name) is True for name in names)


BUILDINGS = frozenset(('A', 'B', 'C', 'D', 'E', 'H', '110'))
VIEWS = BUILDINGS | {'ALL', 'CAMPUS'}
PREFIXES = {'notices': 'notice', 'notice_plans': 'notice', 'events': 'event',
            'repair_management': 'repair', 'critical_guard': 'guard', 'risk_inspection': 'risk',
            'water': 'water', 'learning': 'learning', 'signatures': 'signature',
            **{kind: kind for kind in ('event_notices', 'drills', 'engineer_mop', 'cabinet',
               'tool_management', 'tool_external', 'accounts', 'ali_confirmation', 'inspection', 'pre_shift')}}
SCOPED_KEYS = {'critical_guard', 'water', 'event_notices', 'drills', 'engineer_mop', 'cabinet',
               'tool_management', 'tool_external', 'accounts', 'ali_confirmation', 'inspection', 'pre_shift'}


def access_snapshot(controller, runtime, request):
    session = controller._current_session(request)
    if not session:
        raise NoteError(401, '请先登录。')
    user = session.get('user') or {}
    actor = user.get('open_id')
    if (not actor or session.get('open_id', actor) != actor or is_cabinet_guest(session)
            or session.get('is_guest') or session.get('temporary')
            or session.get('role') in {'guest', 'temporary'} or TOPIC_EXECUTION.get() or SHARED_READ.get()):
        raise NoteError(403, '需要使用有业务权限的正式账号。')
    profile = runtime.auth_manager.account_profile(actor)
    if profile.get('enabled') is False or profile.get('role') in {'guest', 'temporary'}:
        raise NoteError(403, '当前账号无权使用事项备注。')
    impersonated = bool(request.cookies.get(COOKIE) or session.get('impersonation')
                        or session.get('source') == 'admin_impersonation')
    return (actor, user.get('name') or user.get('en_name') or actor, impersonated,
            frozenset(runtime.auth_manager.session_scopes(session)), profile)


class Target:
    def __init__(self, query, access, read):
        self.actor, _, self.impersonated, self.grants, self.profile = access
        self.read = read
        self.kind = query.get('kind', '')
        self.scope = query.get('scope', '')
        single = re.fullmatch(r'([A-EH])(?:楼|栋)|(?:110)(?:站|[kK][vV]站)', self.scope)
        if single:
            self.scope = single[1] or '110'
        self.month = query.get('month', '')
        prefix, _, tail = query.get('key', '').partition(':')
        found(self.kind in PREFIXES and prefix == PREFIXES[self.kind] and self.scope in VIEWS)
        found(not self.month or re.fullmatch(r'(?:[1-9]|1[0-2])月|\d{4}-(?:0[1-9]|1[0-2])', self.month))
        if self.kind in SCOPED_KEYS:
            key_scope, _, tail = tail.partition(':')
            found(key_scope in VIEWS and (self.scope in {'ALL', 'CAMPUS'} or key_scope in {'ALL', 'CAMPUS', self.scope}))
            if key_scope in BUILDINGS:
                self.scope = key_scope
        self.id = identifier(tail)
        if self.scope in BUILDINGS:
            found(self.scope in self.grants or 'ALL' in self.grants)
        self.path_id = quote(self.id, safe='')
        self.professions = engineer_professions(self.profile)

    def check(self, record, scopes=None):
        found(professional_record_visible(self.professions, record))
        if scopes is None:
            scopes = record.get('building_codes') or MaintenancePortalService._building_codes_from_value(
                record.get('building') or (record.get('display_fields') or {}).get('楼栋')
                or record.get('building_code') or record.get('scope'))
            if not scopes and (record.get('scope') == 'CAMPUS' or record.get('building_code') == 'CAMPUS'):
                scopes = ['CAMPUS']
        found(isinstance(scopes, (list, tuple, set, frozenset)) and
              all(isinstance(code, str) and code in VIEWS - {'ALL'} for code in scopes))
        scopes = set(scopes)
        found(scopes and (self.scope in {'ALL', 'CAMPUS'} or self.scope in scopes)
              and ('ALL' in self.grants or scopes & self.grants or
                   ('CAMPUS' in self.grants and len(scopes & BUILDINGS) > 1 and self.scope == 'CAMPUS')))
        return 'ALL' in self.grants or scopes <= self.grants

    async def resolve(self):
        kind, rid, scope = self.kind, self.id, self.scope
        key = [kind, rid]
        if kind in {'notices', 'notice_plans'}:
            return await self.notice()
        if kind == 'events':
            month = self.month or datetime.now(timezone(timedelta(hours=8))).strftime('%Y-%m')
            found(re.fullmatch(r'\d{4}-\d{2}', month))
            data = await self.read('/api/events/monthly', scope=scope, month=month)
            rows = [r for r in data['records'] if (r.get('source_record_id') or r.get('record_id') or r.get('id')) == rid]
            found(len(rows) == 1 and data.get('scope') == scope)
            row = rows[0]
            edit = (self.check(row) and data.get('snapshot_exists') is True and
                    not (data.get('config_missing') or data.get('last_failed')) and
                    row.get('status') in {'处理中', '已恢复待闭环'})
            key = [kind, row.get('source_table_id') or row.get('source_key') or '', rid]
        elif kind == 'repair_management':
            row = (await self.read('/api/repair-management/records/' + self.path_id, scope=scope))['record']
            found(row.get('record_id') == rid)
            edit = self.check(row) and row.get('followup_state_verified') is True and not (
                row.get('is_completed') or row.get('read_only') or row.get('state_locked'))
        elif kind == 'event_notices':
            data = await self.read('/api/workbench-events', scope=scope, local='1')
            row = unique(data['items'], 'event_id', rid)
            edit = self.check(row, row.get('access_scopes') or []) and row.get('state') == 'active'
        elif kind == 'engineer_mop':
            match = re.fullmatch(r'[^:]+:(active|source|target):(.+)', rid)
            found(match)
            identity = identifier(match[2])
            found(match[1] == 'active' or not is_local_record_id(identity))
            data = await self.read('/api/engineer/mop/bootstrap', scope=scope, month=self.month, view='todos')
            row = unique(data['notices'], 'notice_key', rid)
            edit = self.check(row) and not data.get('snapshot_pending')
        elif kind == 'water':
            row = await self.read('/api/capacity/water/records/' + self.path_id, scope=scope)
            found(row.get('record_id') == rid)
            edit = self.check(row, [row.get('scope_code')]) and flags(row.get('edit_policy') or {}, 'can_edit')
            key = [kind, row['scope_code'], rid]
        elif kind == 'critical_guard':
            row = await self.read('/api/critical-guard/tasks/' + self.path_id, scope=scope)
            found(row.get('task_id') == rid and scope in BUILDINGS and scope in row['target_scopes'])
            self.check(row, [scope])
            edit = row.get('template_outdated') is False and any(
                r.get('scope') == scope and r.get('response_id') for r in row['responses'])
            key = [kind, scope, rid]
        elif kind == 'pre_shift':
            found(rid != 'history')
            row = await self.read('/api/pre-shift-checks/tasks/' + self.path_id)
            found(row.get('id') == rid)
            edit = self.check(row, [row.get('scope')]) and flags(row, 'can_submit', 'can_edit')
        elif kind == 'cabinet':
            row = await self.read('/api/cabinet-power/batches/' + self.path_id)
            found(row.get('batch_id') == rid)
            self.check(row, row.get('scopes') or [])
            edit = any(flags(r, 'editable', 'confirmable', 'rollbackable', 'restorable')
                       and r.get('scope') in BUILDINGS and ('ALL' in self.grants or r['scope'] in self.grants)
                       and (scope not in BUILDINGS or r['scope'] == scope) for r in row['rows'])
        elif kind == 'risk_inspection':
            from .risk_inspection import item_scope
            row = await self.read('/api/risk-inspections/' + self.path_id)
            found(row.get('id') == rid)
            items = [(p, i, item_scope(p, i)) for p in row['people'] for i in p['items']]
            self.check(row, [s for _, _, s in items])
            edit = row.get('status') == 'active' and (flags(row, 'can_manage_release') or
                (flags(row, 'can_claim') and any(scope not in BUILDINGS or scope == s for s in row['claim_scopes'])) or
                any(not p.get('revoked') and (scope not in BUILDINGS or s == scope)
                    and ('ALL' in self.grants or s in self.grants) and
                    ((p['id'] == row['self_id'] and i['status'] in {'pending', 'returned'}) or
                     (flags(row, 'is_reviewer') and i['status'] == 'submitted'))
                    for p, i, s in items))
        elif kind in {'tool_management', 'tool_external'}:
            return await self.tool()
        elif kind == 'learning':
            found(rid != 'personal')
            row = await self.read('/api/learning/papers/' + self.path_id)
            found(row.get('id') == rid and row.get('person_id') and not row.get('legacy'))
            self.check(row, [row.get('scope')])
            own = await self.read('/api/learning/bootstrap')
            edit = (flags(own, 'can_answer') and (own.get('self_person') or {}).get('id') == row['person_id']
                    and row.get('status') == 'pending')
        elif kind == 'signatures':
            found(rid == 'self')
            row = (await self.read('/api/signatures/management/account')).get('person') or {}
            found(flags(row, 'is_self') and row.get('record_id') and row.get('source'))
            edit = self.check(row) and flags(row, 'can_request')
            key = [kind, self.actor, row['source'], row['record_id']]
        elif kind == 'accounts':
            data = await self.read('/api/auth/permission-requests/admin', status='pending', limit=200)
            row = unique(data['items'], 'request_id', rid)
            found(row.get('open_id') and row.get('open_id') != self.actor)
            found(scope not in BUILDINGS or scope in row['requested_scopes'])
            # The reviewer listing is filtered by can_review_permission_request for this actor.
            scopes = row.get('requested_scopes') or []
            edit = bool(scopes and row.get('status') == 'pending' and
                        ('ALL' in self.grants or set(scopes) <= self.grants))
        elif kind == 'ali_confirmation':
            found(scope == 'H')
            data = await self.read('/api/change-confirmations')
            row = unique(data['items'], 'target_record_id', rid)
            edit = self.check(row, ['H']) and flags(data, 'can_confirm') and row.get('state') == 'awaiting_confirmation'
        elif kind == 'drills':
            data = await self.read('/api/drills/workbench', scope=scope, note_permissions='1')
            found(data.get('scope') == scope and data.get('date') and data.get('shift') in {'白', '夜'})
            rows = [r for r in data['items'] if r.get('id') and r.get('groups') and
                    ':'.join([data['date'], data['shift'], r['id'], *r['groups']]) == rid]
            found(len(rows) == 1)
            edit = self.check(rows[0], [scope]) and flags(rows[0], 'can_handle')
            key = [kind, scope, data['date'], data['shift'], rows[0]['id']]
        elif kind == 'inspection':
            data = await self.read('/api/daily-inspection/status', view_scope=scope, note_target='1')
            duty = data.get('duty') or {}
            found(duty.get('scope') == scope and duty.get('date') and duty.get('shift') in {'白', '夜'})
            number = data.get('round')
            found(type(number) is int and 1 <= number <= data['round_limit']
                  and rid == f"{duty['date']}:{duty['shift']}:{number}")
            edit = self.check(duty, [scope]) and flags(data, 'can_edit')
            key = [kind, scope, duty['date'], duty['shift'], number]
        return key, bool(edit)

    async def notice(self):
        work, _, rest = self.id.partition(':')
        stage, _, value = rest.partition(':')
        found(work in NOTICE_MODULES and stage in {'plan', 'active'})
        rid = identifier(value)
        section = 'records' if stage == 'plan' else 'ongoing'
        data = await self.read('/api/workbench', scope=self.scope, month=self.month, work_type=work,
                               sections=section, view='notice-list', note_target='1', **{section + '_page_size': '0'})
        rows = [r for r in data[section] if r.get('work_type') == work and
                (r.get('record_id') if stage == 'plan' else
                 r.get('active_item_id') or r.get('record_id') or r.get('id')) == rid]
        found(len(rows) == 1 and data.get('scope') == self.scope)
        row = rows[0]
        found(not row.get('deleted') and not row.get('deleted_at'))
        edit = self.check(row)
        linked = (row.get('linked_ongoing') or {}) if stage == 'plan' else row
        if linked and linked is not row:
            edit = self.check(linked) and edit
        # A linked plan and its ongoing entry refer to one execution.
        active, target = linked.get('active_item_id'), canonical_target_record_id(linked)
        if target:
            identity = ['target', identifier(target)]
        elif active:
            identity = ['active', identifier(active)]
        else:
            # A bare record_id/id in an ongoing projection can be a display placeholder.
            found(stage == 'plan' and not is_local_record_id(rid))
            identity = ['plan', row.get('source_table_id') or '', rid]
        status = (row.get('work_summary') or {}).get('status') or row.get('status') or row.get('source_status')
        completed = bool((row.get('work_summary') or {}).get('ended_at') or row.get('action') == 'end' or
                         re.search('已完成|已结束|正常结束|延期结束|延迟结束|已闭环|撤销|取消|作废', str(status or '')))
        manager_view = self.profile.get('category') == 'manager' and not self.profile.get('level')
        return ['notices', work, *identity], edit and not (completed or manager_view or row.get('read_only'))

    async def tool(self):
        kind = 'self' if self.kind == 'tool_management' else 'external'
        session_id, separator, asset_id = self.id.partition(':')
        if separator:
            data = await self.read('/api/tool-self-check/workspace/' + quote(identifier(session_id), safe=''))
            found(data.get('kind') == kind and data.get('id') == session_id)
            row = unique(data['items'], 'id', identifier(asset_id))
            asset = row.get('asset') or {}
            found(asset.get('id') == asset_id)
            edit = self.check(asset, [asset.get('scope')]) and flags(row, 'can_edit', 'can_review', 'can_reassign',
                                                                      'can_withdraw', 'can_release')
            return [self.kind, 'session', session_id, asset_id], edit
        found(kind == 'external')
        data = await self.read('/api/tool-self-check/workspace/history', kind='external', include_due='1')
        row = unique(data['due_inspections'], 'id', self.id)
        # Each due date denotes a separate inspection cycle for the same asset.
        found(row.get('due'))
        edit = self.check(row, [row.get('scope')]) and not data.get('inventory_error')
        return [self.kind, 'due', self.id, row['due']], edit


def install_work_item_notes(app, controller, runtime):
    headers = {'Cache-Control': 'private, no-store'}
    query_fields = {'kind', 'scope', 'key', 'month'}

    @asynccontextmanager
    async def business_reader(request):
        # Reuse each authorized business read within this request only.
        forwarded = {k: request.headers[k] for k in ('cookie', 'x-clipflow-impersonation') if k in request.headers}
        peer = request.scope.get('client') or ('0.0.0.0', 0)
        reads = {}
        slots = asyncio.Semaphore(4)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app, client=peer),
                                     base_url='http://work-item.local', headers=forwarded, trust_env=False) as client:
            async def fetch(path, params):
                async with slots:
                    response = await client.get(path, params=params)
                if response.status_code in {401, 403, 404}:
                    raise NoteError(response.status_code, '无法读取该业务事项。')
                if 400 <= response.status_code < 500 and response.status_code != 429:
                    raise NoteError(404, '无法定位有权查看的业务事项。')
                response.raise_for_status()
                message = response.json()
                if message.get('ok') is not True or not isinstance(message.get('data'), dict):
                    raise NoteError(503, '业务记录暂未核验。')
                return message['data']

            async def read(path, **params):
                key = (path, tuple(sorted(params.items())))
                if key not in reads:
                    reads[key] = asyncio.create_task(fetch(path, params))
                return await reads[key]

            try:
                yield read
            finally:
                for task in reads.values():
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*reads.values(), return_exceptions=True)

    @app.post('/api/workbench/item-note/previews')
    async def note_previews(request: Request):
        try:
            access = await asyncio.to_thread(access_snapshot, controller, runtime, request)
            try:
                items = await controller._read_json_request(request, max_bytes=131072)
            except (UnicodeError, ValueError) as exc:
                raise NoteError(400, '备注定位参数无效。') from exc
            if (not isinstance(items, list) or len(items) > 120
                    or any(not isinstance(item, dict) or set(item) - query_fields
                           or any(not isinstance(value, str) for value in item.values()) for item in items)):
                raise NoteError(400, '备注定位参数无效。')

            documents = await asyncio.to_thread(runtime.state_store.list_documents, 'work_item_remark') if items else []
            live = {}
            identifiers = {}
            for document in documents:
                text = document['payload'].get('text')
                if not text:
                    continue
                try:
                    identity = json.loads(document['key'])
                except ValueError:
                    continue
                if not isinstance(identity, list) or not identity or not isinstance(identity[0], str):
                    continue
                identifiers.setdefault(identity[0], set()).update(part for part in identity[1:] if isinstance(part, str))
                live[document['key']] = text

            async with business_reader(request) as read:
                async def preview(index, item):
                    try:
                        target = Target(item, access, read)
                        kind = 'notices' if target.kind == 'notice_plans' else target.kind
                        known = identifiers.get(kind)
                        if known is None:
                            return None
                        # Possible matches only. The original routes below decide visibility and identity.
                        hint = target.id
                        if kind == 'notices':
                            hint = hint.partition(':')[0]
                        elif kind == 'signatures':
                            hint = access[0]
                        elif kind in {'tool_management', 'tool_external'} and ':' in hint:
                            hint = hint.partition(':')[2]
                        if kind not in {'drills', 'inspection'} and hint not in known:
                            return None
                        identity, _ = await target.resolve()
                        text = live.get(json.dumps(identity, ensure_ascii=False, separators=(',', ':')))
                        if text:
                            return {'index': index, 'text': text[:120] + ('…' if len(text) > 120 else '')}
                    except NoteError:
                        return None
                    except (httpx.HTTPError, IndexError, KeyError, TypeError, ValueError):
                        return None
                    return None

                previews = await asyncio.gather(*(preview(index, item) for index, item in enumerate(items)))
            if access != await asyncio.to_thread(access_snapshot, controller, runtime, request):
                raise NoteError(403, '账号权限已变化，请重新读取。')
            return JSONResponse({'ok': True, 'data': {'notes': [note for note in previews if note]}}, headers=headers)
        except NoteError as exc:
            return JSONResponse({'ok': False, 'error': str(exc)}, status_code=exc.status, headers=headers)
        except Exception:
            logging.exception('Work item note previews failed')
            return JSONResponse({'ok': False, 'error': '备注预览暂未读取。'}, status_code=503, headers=headers)

    @app.api_route('/api/workbench/item-note', methods=['GET', 'PUT'])
    async def item_note(request: Request):
        try:
            query = request.query_params
            if set(query) - query_fields or len(query.multi_items()) != len(query):
                raise NoteError(400, '备注定位参数无效。')
            access = await asyncio.to_thread(access_snapshot, controller, runtime, request)
            writing = request.method == 'PUT'
            if writing:
                origin = urlsplit(request.headers.get('origin') or request.headers.get('referer') or '')
                base = urlsplit(controller._request_base_url(request))
                if (access[2] or not origin.netloc or (origin.scheme, origin.netloc) != (base.scheme, base.netloc)
                        or request.headers.get('sec-fetch-site') == 'cross-site'):
                    raise NoteError(403, '请使用本人账号在灯塔页面提交。')
                try:
                    body = await controller._read_json_request(request, max_bytes=32768)
                except (UnicodeError, ValueError) as exc:
                    raise NoteError(400, '备注请求体无效。') from exc
                if (not isinstance(body, dict) or set(body) != {'text', 'revision'} or not isinstance(body['text'], str)
                        or len(body['text']) > 2000 or type(body['revision']) is not int
                        or not 0 <= body['revision'] < 2**53):
                    raise NoteError(400, '请提交有效版本和不超过 2000 字的备注。')
            async with business_reader(request) as read:
                identity, can_edit = await Target(query, access, read).resolve()
            if access != await asyncio.to_thread(access_snapshot, controller, runtime, request):
                raise NoteError(403, '账号权限已变化，请重新读取。')
            can_edit = can_edit and not access[2]
            key = json.dumps(identity, ensure_ascii=False, separators=(',', ':'))
            if writing:
                if not can_edit:
                    raise NoteError(403, '当前账号无此记录的办理权限。')
                text = body['text'] if body['text'].strip() else ''
                saved = await asyncio.to_thread(runtime.state_store.save_work_item_remark, key, text,
                                                body['revision'], access[0], access[1])
            else:
                saved = await asyncio.to_thread(runtime.state_store.get_work_item_remark, key)
            result = {field: saved[field] for field in ('revision', 'text', 'updated_by', 'updated_at')}
            return JSONResponse({'ok': True, 'data': {**result, 'can_edit': can_edit}}, headers=headers)
        except (NoteError, PortalConflictError) as exc:
            return JSONResponse({'ok': False, 'error': str(exc)}, status_code=getattr(exc, 'status', 409), headers=headers)
        except Exception:
            logging.exception('Work item note lookup or storage failed')
            return JSONResponse({'ok': False, 'error': '暂未核验业务记录或备注，请重新读取。'},
                                status_code=503, headers=headers)
