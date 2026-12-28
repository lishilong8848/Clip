"""Current-shift drill tasks from the locally pulled Zhihang batch."""
import datetime as dt
import re
import sqlite3
from collections import Counter

from . import zhihang_data_sources as zhihang
from .module_access import engineer_professions, profession_codes, professional_record_visible, require_module
from .pre_shift_checks import windows
from .workbench_calendar import handover_shifts
from .zhihang_data_sync import NS, WORKBENCH_DRILL_KEY


class DrillSourceUnavailable(ValueError):
    pass


def drill_audience(auth, session, requested_scope):
    from .portal_service import BUILDING_OPEN_ID_MAP, PortalError

    require_module(auth, session, 'drills')
    user = session.get('user') or {}
    identity = user.get('open_id')
    scope = auth.normalize_scope(requested_scope)
    if not identity or session.get('role') in {'guest', 'temporary'}:
        raise PortalError('需要个人工作台账号。')
    if f'{scope}楼' not in zhihang._BUILDINGS.values():
        raise PortalError('智航演练待办仅支持 A–E 楼。')
    if not auth.scope_allowed(session, scope):
        raise PortalError('当前账号无权访问该楼栋的演练待办。')

    profile = auth.account_profile(identity)
    category, level = profile.get('category'), profile.get('level')
    fixed_scope = next((code for code, account in BUILDING_OPEN_ID_MAP.items() if account == identity), '')
    if fixed_scope:
        if scope != fixed_scope:
            raise PortalError('固定值班账号仅可查看本楼班组。')
        return scope, None, None
    if profile.get('role') == 'admin' or level in {'L0', 'L1'}:
        return scope, None, None
    if category in {'operator', 'shift_leader', 'duty'}:
        return scope, None, user
    if category == 'supervisor' or level == 'L3':
        home = profile.get('home_scope')
        if home and scope != home:
            raise PortalError('楼栋主管仅可查看本楼班组。')
        return scope, engineer_professions(profile), None
    if category == 'engineer' or level == 'L2':
        return scope, tuple(sorted(profession_codes(profile.get('specialties')))), None
    return scope, None, user


def group_code(value):
    match = re.fullmatch(r'([A-D])(?:班)?', value.strip()) if isinstance(value, str) else None
    return match[1] if match else ''


def roster_member(person, user):
    identity, record_id = user.get('open_id'), user.get('personnel_record_id')
    return identity and (person.get('open_id') == identity or
                         (record_id and identity == 'person:' + record_id and
                          person.get('record_id') == record_id and not person.get('open_id')))


def building_codes(record):
    area = zhihang._drill_area(record)
    return {label[0] for label in area.split('、') if label in zhihang._BUILDINGS.values()}


def assignments(record, *, event=False):
    # The event's own building must agree with the building of its drill object.
    scopes = building_codes({key: record.get(key) for key in
                            ('dcCode', 'domainCode', 'implementationArea', 'implementationAreaStr')})
    if event:
        scopes |= building_codes({'implementationAreaStr': record.get('dcName')})
        if len(scopes) > 1:
            return set()
    group_fields = ('exerciseObjectStr', 'teamName', 'dutyTeamName', 'groupName') if event else ('exerciseObjectStr',)
    group_labels = {group_code(part) for key in group_fields
                    for part in re.split(r'[、,，;；]', zhihang._first(record, key))} - {''}
    objects = zhihang._objects(record.get('exerciseObjectList'))
    if objects:
        pairs = set()
        for item in objects:
            places = building_codes({'exerciseObjectList': [item]})
            if not places and not zhihang._first(item, 'datacenterCode', 'datacenterName'):
                places = scopes
            group = group_code(item.get('classGroup'))
            if group and len(places) == 1 and (not event or not scopes or places == scopes):
                pairs.add((next(iter(places)), group))
            elif event:
                return set()
        if event and group_labels and group_labels != {group for _, group in pairs}:
            return set()
        return pairs
    if len(scopes) != 1:
        return set()
    return {(next(iter(scopes)), group) for group in group_labels}


def project_plan(plan, fields, events, reference):
    plan_id = fields['计划ID']
    group_assignments = assignments(plan)
    related = {zhihang._first(row, 'eventNumber') for row in zhihang._objects(plan.get('relatedEventList'))} - {''}
    event_numbers = Counter(zhihang._first(event, 'eventNumber') for event in events)
    created = zhihang._date(plan.get('createTime'))
    done = set()
    completed_at = {}
    for event in events:
        event_plan = zhihang._first(event, 'drillId')
        number = zhihang._first(event, 'eventNumber')
        linked = event_plan == f'plan_id_{plan_id}' if event_plan else number in related and event_numbers[number] == 1
        if not plan_id or not linked:
            continue
        happened = zhihang._date(event.get('happenTime'))
        if (zhihang._first(event, 'orderStatus') == '11' and happened and happened <= reference
                and (not created or happened >= created)
                and zhihang._text(event.get('practice')) not in {'1', 'true'}
                and zhihang._text(event.get('drill')) not in {'0', 'false'}):
            event_groups = assignments(event, event=True)
            if len(event_groups) == 1:
                matched = event_groups & group_assignments
                done.update(matched)
                closed = zhihang._date(event.get('closeTime'))
                if closed and happened <= closed <= reference:
                    for scope, group in matched:
                        key = f'{scope}:{group}'
                        completed_at[key] = max(completed_at.get(key, closed.isoformat()), closed.isoformat())
    return {
        'id': plan_id, 'period': list(zhihang._plan_month(fields)),
        'title': fields['演练场景'], 'specialty': fields['专业'],
        'start': fields['计划演练时间'], 'deadline': fields['计划结束时间'],
        'active': fields['审批状态'] == '审批完成' and fields['演练状态'] != '终止',
        'scopes': sorted(building_codes(plan)),
        'assigned': sorted(f'{scope}:{group}' for scope, group in group_assignments),
        'completed': sorted(f'{scope}:{group}' for scope, group in done),
        'completed_at': completed_at,
    }


def read_batch(store, current):
    period = (current.year, current.month)
    runs = (doc['payload'] for doc in store.list_documents(NS, key_prefix='run:'))
    candidates = []
    for run in runs:
        if run.get('kind') != 'drill':
            continue
        reference = zhihang._date(run.get('reference_at') or run.get('created_at'))
        if reference and reference <= current and period in {
                (month.year, month.month) for month in zhihang._drill_months(reference)}:
            candidates.append((reference, run))
    for _, run in sorted(candidates, key=lambda entry: (entry[0], entry[1].get('finished_at') or ''), reverse=True):
        if run.get('status') != 'success':
            continue
        batch = store.get_document(NS, WORKBENCH_DRILL_KEY + run['id'])
        if isinstance(batch, dict):
            return batch.values()
        if batch is not None:
            raise DrillSourceUnavailable('智航演练执行快照无法读取。')
    if any(run.get('status') == 'failed' for _, run in candidates):
        raise DrillSourceUnavailable('本月智航演练数据读取失败。')
    return ()


def pending_drills(store, roster, scope, current, *, professions=None, member=None, note_actor=None,
                   batch_reader=None):
    (day, shift), _ = handover_shifts(current)
    date = day.isoformat()
    _, end = windows(date, shift)
    # A night shift can keep yesterday's crew into the next calendar month.
    next_month = (current.replace(day=1) + dt.timedelta(days=32)).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    result = {'scope': scope, 'date': date, 'shift': shift, 'month': current.strftime('%Y-%m'),
              'valid_until': min(end, next_month).isoformat(), 'items': [], 'partial': False}
    try:
        batch = batch_reader() if batch_reader is not None else read_batch(store, current)
    except (OSError, sqlite3.Error) as exc:
        raise DrillSourceUnavailable('智航演练执行快照无法读取。') from exc
    plans = []
    prefix = scope + ':'
    for plan in batch:
        if (plan['period'] != [current.year, current.month] or not plan['active'] or scope not in plan['scopes']
                or not professional_record_visible(professions, plan)):
            continue
        assigned = {key for key in plan['assigned'] if key.startswith(prefix)}
        if not plan['id'] or not plan['title'] or not assigned:
            result['partial'] = True
            continue
        pending = assigned.difference(plan['completed'])
        if pending:
            plans.append((plan, pending))
    if not plans:
        return result

    try:
        snapshot = roster(date)
    except Exception:
        raise DrillSourceUnavailable('本班排班暂不可用。') from None
    if not isinstance(snapshot, dict) or snapshot.get('date') != date or snapshot.get('complete') is not True:
        raise DrillSourceUnavailable('本班排班尚未核验。')
    staff = [p for p in snapshot['people'] if p.get('scope') == scope and p.get('shift') == shift
             and p.get('duty_kind') != '长白']
    if member is not None:
        staff = [p for p in staff if roster_member(p, member)]
        if len(staff) > 1:
            raise DrillSourceUnavailable('本班排班人员身份待核对。')
    groups = {group_code(p.get('group')) for p in staff}
    if '' in groups or (member is None and not groups):
        raise DrillSourceUnavailable('本班排班班组待核对。')
    keys = {f'{scope}:{group}' for group in groups}
    if note_actor is not None:
        own = [p for p in staff if roster_member(p, note_actor)]
        own_group = f"{scope}:{group_code(own[0].get('group'))}" if len(own) == 1 else None
    for plan, unfinished in plans:
        pending = keys.intersection(unfinished)
        if pending:
            result['items'].append({key: plan[key] for key in ('id', 'title', 'specialty', 'start', 'deadline')}
                                   | {'groups': sorted(key[-1] + '班' for key in pending)})
            if note_actor is not None:
                result['items'][-1]['can_handle'] = own_group in pending
    return result
