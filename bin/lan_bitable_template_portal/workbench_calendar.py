"""Build the workbench calendar from Lighthouse's roster, notice and weather data."""
from __future__ import annotations

import asyncio
from collections import defaultdict
import datetime as dt
import logging
import os
import re
import time
from urllib.parse import urljoin

from fastapi import Request
from fastapi.responses import JSONResponse
from upload_event_module.building_normalizer import extract_building_codes

from .cabinet_guest import is_cabinet_guest
from .module_access import allowed_modules, engineer_professions, professional_record_visible, record_profession
from .personnel_source import ROSTER_NAMESPACE, TABLE_ID as PERSONNEL_TABLE, daily_roster, observed_on_day
from .pre_shift_checks import windows

TZ = dt.timezone(dt.timedelta(hours=8))
BUILDINGS = frozenset((*'ABCDEH', '110'))
LOG = logging.getLogger(__name__)
FINISHED_SCHEDULE_STATUSES = frozenset({
    '完成', '已完成', '正常完成', '结束', '已结束', '正常结束', '延期结束', '延迟结束',
    '已归档', '已关闭', '已闭环', '已结案', '已解决', '审核通过',
    '检修完成', '维修完成', '排查完成', '演练完成', '巡检完成',
    'COMPLETED', 'CLOSED', 'FINISHED', 'ENDED', 'RESOLVED',
})


def building(value):
    value = str(value or '').strip().upper()
    aliases = {'BUILDING_' + code: code for code in 'ABCDEH'}
    aliases.update({'STATION_110': '110', '110站': '110'})
    return aliases.get(value, value.removesuffix('楼').removesuffix('栋'))


def timestamp(value):
    if isinstance(value, (float, int)) and not isinstance(value, bool):
        try:
            return dt.datetime.fromtimestamp(value / 1000 if abs(value) >= 1e11 else value, TZ)
        except (OverflowError, OSError, ValueError):
            return None
    if not value or not isinstance(value, str):
        return None
    try:
        parsed = dt.datetime.fromisoformat(value.replace('Z', '+00:00'))
        return parsed.astimezone(TZ) if parsed.tzinfo is not None else parsed.replace(tzinfo=TZ)
    except ValueError:
        return None


def strings(value):
    return list(dict.fromkeys(part.strip()[:90] for part in value if isinstance(part, str) and part.strip())) if isinstance(value, list) else []


def overlap(left, right):
    return left[0] < right[1] and right[0] < left[1]


def month_dates(month):
    day = dt.date.fromisoformat(month + '-01')
    while day.isoformat().startswith(month):
        yield day
        day += dt.timedelta(days=1)


def change_periods(item):
    planned_start = timestamp(item.get('plannedDelayStartDate') or item.get('startDate'))
    planned_end = timestamp(item.get('plannedDelayEndDate') or item.get('endDate')) or planned_start
    actual_start = timestamp(item.get('actualStartDate'))
    actual_end = timestamp(item.get('actualEndDate')) or planned_end or actual_start

    def period(start, end):
        if not start or not end:
            return None
        return start, end if end > start else start + dt.timedelta(minutes=1)
    return period(planned_start, planned_end), period(actual_start, actual_end)


def clip_period(period, bounds):
    if not period or not overlap(period, bounds):
        return None
    return max(period[0], bounds[0]), min(period[1], bounds[1])


def sealing_windows(scopes, records):
    windows = []
    for item in records or ():
        start, end = timestamp(item.get('startDate')), timestamp(item.get('endDate'))
        title = str(item.get('sealingName') or '').strip()
        buildings = item.get('buildings') or []
        visible = sorted(scopes.intersection(buildings))
        if start and end and end > start and title and (not buildings or visible):
            windows.append({'kind':'封网', 'title':title[:240], 'start':start.isoformat(), 'end':end.isoformat(), 'scopes':visible})
    return sorted(windows, key=lambda entry: entry['start'])


def public_schedule(month, scopes, month_data, seals_data, changes_data, today, *, include_staff=True):
    days = defaultdict(lambda: {'items': [], 'staff': []})
    assignments = defaultdict(lambda: defaultdict(set))
    calendar_dates = list(month_dates(month))
    first, last = calendar_dates[0], calendar_dates[-1]
    previous_day = (dt.date.fromisoformat(month + '-01') - dt.timedelta(days=1)).isoformat()
    for schedule in month_data or ():
        scope = building(schedule.get('building') or schedule.get('buildingText'))
        day = str(schedule.get('scheduleDate') or '')
        if scope not in scopes or not (day.startswith(month + '-') or day == previous_day) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', day):
            continue
        shift = str(schedule.get('shiftText') or schedule.get('shift') or '').strip()
        names = strings(schedule.get('dutyStaffActual'))
        if not names and isinstance(schedule.get('personText'), str):
            names = strings(re.split(r'[，,、\s]+', schedule['personText']))
        if include_staff and day != previous_day:
            days[day]['staff'].append({'scope': scope, 'shift': shift, 'names': names})
        shift_code = {'白班':'white','白':'white','white':'white','夜班':'night','夜':'night','night':'night'}.get(shift, '')
        for name in names:
            if shift_code:
                assignments[(day, shift_code)][name].add(scope)

    seals = [(item, (timestamp(item['start']), timestamp(item['end']))) for item in sealing_windows(scopes, seals_data)]
    changes = defaultdict(list)
    for item in changes_data or ():
        if item.get('finished'):
            continue
        authorized = sorted(scopes.intersection(building(value) for value in strings(item.get('buildings'))))
        title = str(item.get('title') or '').strip()
        if title and authorized:
            risk = ' '.join(str(item.get(field) or '') for field in ('level','type','title','riskSummary'))
            elevated = bool(re.search(r'中风险|中等风险|中级|较高风险|高风险|重大|严重|高危|MEDIUM|HIGH|CRITICAL|(?:I|L|P)[12](?![A-Z0-9])', risk, re.I)
                            or set(re.split(r'[\s,，、/|;；]+', risk)).intersection({'中','中等','中危','高','高等'}))
            planned, actual = change_periods(item)
            for use_actual, span in ((False, planned), (True, actual)):
                if span is None:
                    continue
                start = max(first, span[0].date())
                end = min(last, span[1].date())
                if use_actual:
                    end = min(end, today)
                elif actual is not None:
                    start = max(start, today + dt.timedelta(days=1))
                for offset in range((end - start).days + 1):
                    changes[start + dt.timedelta(days=offset)].append(
                        (item, title[:240], authorized, elevated, span, use_actual))

    for day in calendar_dates:
        key = day.isoformat()
        midnight = dt.datetime.combine(day, dt.time(), TZ)
        day_window = (midnight, midnight + dt.timedelta(days=1))
        work_window = (midnight.replace(hour=9), midnight.replace(hour=18))
        sealing = [(item, window) for item, window in seals if overlap(window, day_window)]
        days[key]['items'].extend(item for item, _ in sealing)
        windows = []
        for item, title, authorized, elevated, span, use_actual in changes.get(day, ()):
            window = clip_period(span, day_window if use_actual else work_window)
            if window:
                # A past plan alone cannot establish an actual sealing conflict.
                compare = window if day > today or use_actual else None
                if use_actual and span[1] - span[0] > dt.timedelta(hours=12):
                    compare = clip_period(span, work_window)
                windows.append((item, title, authorized, elevated, window, compare))
        risks = [(index, name, window) for index, (_, name, _, elevated, window, _) in enumerate(windows) if elevated]
        for index, (item, title, authorized, elevated, window, compare) in enumerate(windows):
            seal_notes = []
            for seal, seal_window in sealing:
                if seal['scopes'] and not set(seal['scopes']).intersection(authorized):
                    continue
                conflict = compare is not None and overlap(compare, seal_window)
                name = seal['title']
                seal_notes.append({
                    'title': name, 'start': seal['start'], 'end': seal['end'], 'conflict': conflict,
                    'text': f'与封网 {name} 冲突' if conflict else f'当日有封网 {name}',
                })
            seal_notes.sort(key=lambda note: not note['conflict'])
            related = ([name for other, name, other_window in risks
                        if other != index and overlap(window, other_window)] if elevated else [])
            notes = [note['text'] for note in seal_notes]
            notes += [f'与变更 {name} 时段重叠' for name in related]
            entry = {'kind': '冲突' if seal_notes and seal_notes[0]['conflict'] else '提醒' if notes else '变更',
                     'title': title, 'scopes': authorized, 'notes': notes,
                     'source_id': item.get('source_id', ''),
                     'start': window[0].isoformat(), 'end': window[1].isoformat()}
            if seal_notes:
                entry['seal_notes'] = seal_notes
            days[key]['items'].append(entry)
        previous = (day - dt.timedelta(days=1)).isoformat()
        for name, staff_scopes in assignments.get((key, 'white'), {}).items():
            for night, label in ((key, '白班后接夜班'), (previous, '夜班后接白班')):
                together = assignments.get((night, 'night'), {}).get(name)
                if together:
                    days[key]['items'].append({'kind': '冲突', 'title': f'{name} · {label}',
                                               'scopes': sorted(staff_scopes | together)})
    return dict(days)


class CalendarReads:
    def __init__(self):
        self.cache = {}
        self.pending = {}
        self.forced_at = {}

    def refresh(self, key, loader, *, force=False):
        cached = self.cache.get(key)
        now = time.monotonic()
        if key in self.pending:
            return self.pending[key]
        force = force and now - self.forced_at.get(key, float('-inf')) >= 5
        if cached and cached[0] > now and not force:
            return
        if force:
            self.forced_at[key] = now
        self.pending[key] = asyncio.create_task(self._read(key, loader))
        return self.pending[key]

    async def read(self, key, loader, *, timeout=4, cached_wait=0, force=False):
        task = self.refresh(key, loader, force=force)
        cached = self.cache.get(key)
        if not task:
            return cached[1], cached[2]
        previous = cached[1] if cached else None
        if previous is not None and not cached_wait:
            return previous, False
        try:
            result = await asyncio.wait_for(asyncio.shield(task), timeout=cached_wait if previous is not None else timeout)
            return (result, True) if result is not None else (previous, False)
        except TimeoutError:
            return previous, False

    async def _read(self, key, loader):
        result = None
        try:
            result = await asyncio.to_thread(loader)
        except Exception:
            LOG.warning('工作台%s数据读取失败', key[0], exc_info=False)
        finally:
            self.pending.pop(key, None)
        previous = self.cache.pop(key, None)
        if len(self.cache) >= 36:
            oldest = next(iter(self.cache))
            self.cache.pop(oldest)
            self.forced_at.pop(oldest, None)
        self.cache[key] = (time.monotonic() + (60 if result is not None else 15),
                           previous[1] if result is None and previous else result, result is not None)
        return result

    async def close(self):
        tasks = list(self.pending.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def read_roster(service, month, today, *, cached_only=False, today_only=False):
    from upload_event_module.config import config

    first = dt.date.fromisoformat(month+'-01')
    rows, covered = [], []
    dates = [day for day in (first-dt.timedelta(days=1), *month_dates(month))
             if day <= today and (not today_only or day >= today-dt.timedelta(days=1))]
    live = None
    if dates and dates[-1] == today and not cached_only:
        try:
            live = daily_roster(service, today.isoformat())
        except Exception:
            pass
    history = dates if live is None else dates[:-1]
    snapshots = (service._state_store.get_daily_roster_snapshots(history[0].isoformat(), history[-1].isoformat())
                 if history else {})
    for day in reversed(dates):
        date = day.isoformat()
        snapshot = live if day == today else None
        if snapshot is None:
            snapshot = snapshots.get(date) or {}
            if snapshot.get('source') != PERSONNEL_TABLE or snapshot.get('app_id') != config.app_id or not observed_on_day(snapshot.get('observed_at'), date):
                continue
        if snapshot.get('date') != date or snapshot.get('complete') is not True:
            continue
        covered.append(date)
        groups = defaultdict(list)
        for person in snapshot.get('people') or []:
            if person.get('name') and person.get('scope') in BUILDINGS:
                shift = person.get('shift') if person.get('duty_kind') != '长白' else '长白'
                groups[(person['scope'], shift)].append({
                    key: str(person.get(key) or '') for key in ('name', 'open_id', 'group', 'position', 'system_position')
                })
        for (scope, shift), people in groups.items():
            rows.append({'building':scope,'scheduleDate':date,'shiftText':shift,
                         'dutyStaffActual':[person['name'] for person in people], 'people':people})
    return rows, covered


def handover_shifts(current):
    today = current.date()
    start, end = windows(today.isoformat(), '白')
    if current < start:
        return ((today-dt.timedelta(days=1), '夜'), (today, '白'))
    if current < end:
        return ((today, '白'), (today, '夜'))
    return ((today, '夜'), (today+dt.timedelta(days=1), '白'))


def read_scheduled_shifts(service, month):
    from .portal_service import CRITICAL_GUARD_WEATHER_URL

    year, number = map(int, month.split('-'))
    url = urljoin(CRITICAL_GUARD_WEATHER_URL, f'/api/monthly-schedules/{year}/{number}')
    result = service._critical_guard_weather_http_client.request_json('GET', url, retries=0)
    rows = result.get('schedules') if isinstance(result, dict) else None
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError('值班概览未完整返回。')
    groups = defaultdict(list)
    for row in rows:
        day = row.get('scheduleDate')
        scope = building(row.get('building') or row.get('buildingText'))
        shift = {'white':'白','night':'夜','白':'白','夜':'夜','白班':'白','夜班':'夜'}.get(row.get('shift'))
        shift = shift or {'白':'白','夜':'夜','白班':'白','夜班':'夜'}.get(row.get('shiftText'))
        if scope not in BUILDINGS or not shift or not isinstance(day, str) or not day.startswith(month + '-'):
            continue
        actual = strings(row.get('dutyStaffActual'))
        names = [part for value in (actual or strings([row.get('personText')]))
                 for part in re.split(r'[、，,；;\s]+', value) if part]
        group = str(row.get('teamText') or row.get('team') or '').strip()
        groups[(day, scope, shift)].extend({'name': name, 'group': group} for name in names)
    return dict(groups)


def shift_summary(month, scheduled):
    """Project only known shift codes and headcounts, never the personnel records."""
    dates = {day.isoformat() for day in month_dates(month)}
    result = {}
    for (day, floor, shift), staff in scheduled.items():
        if day not in dates or floor not in BUILDINGS or shift not in {'白', '夜'} or not staff:
            continue
        teams = sorted({row['group'] for row in staff
                        if re.fullmatch(r'[A-Za-z甲乙丙丁一二三四五六七八九十0-9]{1,2}(?:班|组|班组)?', row.get('group') or '')})
        result.setdefault(day, {}).setdefault(floor, {})[shift] = {
            'teams': teams, 'count': len({row['name'] for row in staff if row.get('name')})}
    return result


def merge_scheduled_roster(roster, scheduled, profiles):
    by_name = defaultdict(list)
    def key(name):
        return ''.join(str(name).split())

    for person in profiles:
        if isinstance(person, dict) and person.get('name') and isinstance(person.get('scopes'), list):
            by_name[key(person['name'])].append(person)
    directory_names = set(by_name)
    for row in roster:
        for person in row.get('people', []):
            name = key(person['name'])
            if name not in directory_names:
                profile = {field: person.get(field, '') for field in ('position', 'system_position', 'open_id')}
                profile['scopes'] = [row['building']]
                if profile not in by_name[name]:
                    by_name[name].append(profile)

    def person_profile(name, scope):
        matches = by_name.get(key(name), [])
        local = [person for person in matches if scope in person['scopes']]
        matches = local or matches
        if len(matches) != 1:
            return {}
        return {key: matches[0].get(key, '') for key in ('position', 'system_position', 'open_id')}

    def identity(person):
        name = key(person['name'])
        profiles = by_name.get(name, [])
        if person.get('open_id'):
            return ('id', person['open_id'])
        if len(profiles) == 1:
            open_id = profiles[0].get('open_id')
            return ('id', open_id) if open_id else ('name', name)
        return None

    scheduled_rows = []
    daytime_assignments = defaultdict(set)
    for (day, scope, shift), assignments in scheduled.items():
        people = {}
        for assignment in assignments:
            name = assignment['name']
            people.setdefault(key(name), {**person_profile(name, scope), **assignment})
        if shift == '白':
            for person in people.values():
                person_id = identity(person)
                if person_id is not None:
                    daytime_assignments[day, person_id].add(scope)
        scheduled_rows.append({'scheduleDate': day, 'building': scope, 'shiftText': shift,
                               'dutyStaffActual': [person['name'] for person in people.values()], 'people': list(people.values())})

    result = []
    for row in roster:
        day, scope, shift = row['scheduleDate'], row['building'], row['shiftText']
        if (day, scope, shift) in scheduled:
            continue
        if shift == '长白' and row.get('people'):
            # A confirmed assignment on another floor wins over the personnel directory's home-floor entry.
            people = [person for person in row['people']
                      if not any(floor != scope for floor in daytime_assignments.get((day, identity(person)), ()))]
            if not people:
                continue
            row = {**row, 'people': people, 'dutyStaffActual': [person['name'] for person in people]}
        result.append(row)
    return result + scheduled_rows


def handover_roster(scopes, roster, covered, current, *, include_chat_ids=True):

    def shift_rows(day, shift):
        date = day.isoformat()
        _, finish = windows(date, shift)
        staff = []
        labels = {shift, shift+'班'}
        if shift == '白':
            labels.add('长白')
        for row in roster:
            scope = building(row.get('building') or row.get('buildingText'))
            label = str(row.get('shiftText') or row.get('shift') or '')
            if scope not in scopes or row.get('scheduleDate') != date or label not in labels:
                continue
            people = row.get('people') or [{'name': name} for name in strings(row.get('dutyStaffActual'))]
            if label == '长白':
                people = [{**person, 'duty_kind': '长白'} for person in people]
            if not include_chat_ids:
                people = [{key: person[key] for key in ('name', 'position', 'system_position', 'group', 'duty_kind') if key in person}
                          for person in people]
            staff.append({'scope':scope, 'people':people})
        return {'date':date, 'shift':shift, 'end':finish.isoformat(), 'verified':date in covered, 'staff':staff}

    return {name: shift_rows(day, shift) for name, (day, shift) in zip(('current', 'incoming'), handover_shifts(current))}


def read_seals(service, app_token, table_id):
    if not (re.fullmatch(r'[A-Za-z0-9]+', app_token) and re.fullmatch(r'tbl[A-Za-z0-9]+', table_id)):
        return None
    params, seen, result = {'page_size':500}, set(), []
    for _ in range(40):
        response = service._request_json('records', params=params, app_token=app_token, table_id=table_id)
        data = response.get('data') or {}
        records = data.get('items')
        if response.get('code') != 0 or not isinstance(records, list) or type(data.get('has_more')) is not bool:
            raise ValueError('封网记录读取不完整')
        for record in records:
            fields = record.get('fields') or {}
            title = fields.get('封网名称') or fields.get('封网信息') or fields.get('名称')
            start = fields.get('开始日期') or fields.get('开始时间') or fields.get('开始')
            end = fields.get('结束日期') or fields.get('结束时间') or fields.get('结束')
            area = fields.get('适用楼栋') or fields.get('楼栋') or fields.get('实施区域')
            result.append({'sealingName':service._repair_management_plain_text(title),'startDate':start,'endDate':end,
                           'buildings':extract_building_codes(service._repair_management_plain_text(area))})
        if not data.get('has_more'):
            return result
        token = data.get('page_token')
        if not token or token in seen:
            break
        seen.add(token)
        params = {**params,'page_token':token}
    raise ValueError('封网记录分页未完成')


def read_panorama_seals(service, year):
    from .portal_service import CRITICAL_GUARD_WEATHER_URL

    url = urljoin(CRITICAL_GUARD_WEATHER_URL, f'/api/sealing-info/{year}')
    result = service._critical_guard_weather_http_client.request_json('GET', url, retries=0)
    records = result.get('sealings') if isinstance(result, dict) else None
    if (not isinstance(records, list) or result.get('total') != len(records)
            or any(not isinstance(row, dict) for row in records)):
        raise ValueError('全景平台封网记录未完整返回。')
    return records, result.get('sourceStatus') != 'stale'


def read_changes(service):
    store = service._state_store
    snapshot = store.get_source_table_scope_snapshot('change', 'ALL')
    if not snapshot.get('exists'):
        snapshot = store.get_source_scope_snapshot('ALL', prefer_independent=False)
    if not snapshot.get('exists'):
        return None
    rows = []
    for record in snapshot.get('records') or []:
        if service._record_work_type(record) != 'change':
            continue
        fields = record.get('display_fields') or {}
        status = service._change_progress_value(record)
        if status in {'取消','已取消','退回','已退回','作废'}:
            continue
        start,end,_ = service._change_time_range(record)
        rows.append({'title':service._change_title(record),'buildings':service._change_record_building_codes(record),
                     'specialty':record_profession(record),
                     'source_id':record.get('record_id'),'startDate':start,'endDate':end,
                     'finished':status.upper() in FINISHED_SCHEDULE_STATUSES,
                     'order_number':service._repair_management_plain_text(fields.get('智航工单编号') or fields.get('工单号')),
                     'plannedDelayStartDate':fields.get('计划延迟开始日期'),'plannedDelayEndDate':fields.get('计划延迟结束日期'),
                     'actualStartDate':fields.get('实际开始时间'),'actualEndDate':fields.get('实际结束时间'),
                     'level':service._repair_management_plain_text(fields.get('变更等级') or fields.get('变更级别'))})
    return rows


ZHIHANG_CALENDAR = {
    'change': ('change', '变更', '标题', ('实际开始时间', '计划延时开始时间', '计划开始时间'), '状态'),
    'risk': ('risk_inspection', '风险排查', '检查项目', ('排查时间', '审核时间'), '排查状态'),
    'drill': ('drills', '演练', '演练场景', ('实际演练时间', '计划演练时间'), '执行状态'),
    'event': ('event', '事件', '事件标题', ('发生时间', '创建时间'), '处理状态'),
    'inspection': ('daily', '巡检', '工单名称', (), '工单状态'),
}


def read_zhihang_schedule(service, month, scopes, modules, native_numbers, *, professions=None):
    kinds = {kind for kind, (grant, *_columns) in ZHIHANG_CALENDAR.items() if grant in modules}
    if not kinds:
        return {}
    store = service._state_store
    # Older months can span many runs. Reuse the SQLite connection only for
    # this worker's local reads; no shared cache of personnel or permissions.
    with store.keep_wal_open():
        return _read_zhihang_runs(store, month, scopes, kinds, native_numbers, professions)


def _read_zhihang_runs(store, month, scopes, kinds, native_numbers, professions):
    from .zhihang_data_sources import _BUILDINGS, _date, _plan_range
    from .zhihang_data_sync import NS

    runs = [doc['payload'] for doc in store.list_documents(NS, key_prefix='run:')
            if doc['payload'].get('status') == 'success' and doc['payload'].get('kind') in kinds and doc['payload'].get('id')]
    days = defaultdict(list)
    for run in sorted(runs, key=lambda run: (run.get('reference_at') or run.get('created_at', ''), run.get('finished_at', '')), reverse=True):
        kind = run['kind']
        if kind not in kinds:
            continue
        _, label, title_field, date_fields, status_field = ZHIHANG_CALENDAR[kind]
        rows = store.get_document(NS, 'rows:' + run['id']) or {}
        found_month = False
        for fields in rows.values():
            if not isinstance(fields, dict):
                continue
            if kind == 'inspection':
                stamp = next(iter(_plan_range(fields.get('计划区间'))), None)
            else:
                stamp = next((value for field in date_fields if (value := _date(fields.get(field))) is not None), None)
            if not stamp or stamp.strftime('%Y-%m') != month:
                continue
            found_month = True
            if not professional_record_visible(professions, fields):
                continue
            order_number = fields.get('工单号') if kind == 'change' else None
            if isinstance(order_number, str) and native_numbers is not None and order_number in native_numbers:
                continue
            place = fields.get('楼栋') or fields.get('实施区域') or fields.get('数据中心')
            codes = extract_building_codes(place or (fields.get(title_field) if kind == 'change' else ''))
            if kind == 'event' and not codes:
                for raw in (fields.get('数据中心编码'), fields.get('专业域编码')):
                    if match := re.match(r'^([5-9])(?:\.|$)', str(raw or '')):
                        codes = [building(_BUILDINGS[match[1]])]
                        break
            authorized = sorted(scopes.intersection(codes))
            title = str(fields.get(title_field) or '').strip()
            if title and authorized:
                status = str(fields.get(status_field) or '').strip()
                finished = status.upper() in FINISHED_SCHEDULE_STATUSES
                if finished and kind == 'change':
                    continue
                item = {'kind':label,'title':title[:240],'scopes':authorized,
                        'start':stamp.isoformat(),'source':'智航','finished':finished,
                        'notes':[status[:60]] if status else []}
                if native_numbers is None and isinstance(order_number, str) and order_number:
                    item['_native_number'] = order_number
                days[stamp.date().isoformat()].append(item)
        if found_month or kind == 'change':
            kinds.remove(kind)
        if not kinds:
            break
    return dict(days)


def install_workbench_calendar(app, controller, runtime):
    reads = CalendarReads()
    app.add_event_handler('shutdown', reads.close)

    @app.get('/api/personal-calendar')
    async def calendar(request: Request):
        session = await asyncio.to_thread(controller._current_session, request)
        if not session:
            return controller._auth_required_response()
        auth = runtime.auth_manager
        open_id = str((session.get('user') or {}).get('open_id') or '')
        if not open_id or is_cabinet_guest(session):
            return JSONResponse({'ok': False, 'error': '需要工作台权限。'}, status_code=403)
        month = request.query_params.get('month', '')
        scope = request.query_params.get('scope', 'ALL')
        if not re.fullmatch(r'20\d{2}-(?:0[1-9]|1[0-2])', month) or scope not in BUILDINGS | {'ALL','CAMPUS'}:
            return JSONResponse({'ok': False, 'error': '日历的月份或楼栋不正确。'}, status_code=400)
        granted_scopes, profile, modules = await asyncio.gather(
            asyncio.to_thread(auth.session_scopes, session),
            asyncio.to_thread(auth.account_profile, open_id),
            asyncio.to_thread(allowed_modules, auth, session))
        if request.query_params.get('view') == 'shifts':
            if not profile.get('enabled') or scope != 'ALL' or granted_scopes or session.get('impersonation'):
                return JSONResponse({'ok': False, 'error': '当前账号不可查看基础排班。'}, status_code=403)
            scheduled, fresh = await reads.read(('值班概览', month),
                lambda: read_scheduled_shifts(runtime.service, month), timeout=5, cached_wait=1)
            return JSONResponse({'ok': True, 'data': {
                'month': month, 'days': shift_summary(month, scheduled or {}),
                'status': 'unavailable' if scheduled is None else 'ready' if fresh else 'stale'}},
                headers={'Cache-Control': 'private, no-store'})
        scopes = set(BUILDINGS if 'ALL' in granted_scopes else BUILDINGS.intersection(granted_scopes))
        level = profile.get('level')
        professions = engineer_professions(profile)
        is_h_admin = profile.get('category') == 'duty' and profile.get('home_scope') == 'H' and await asyncio.to_thread(auth.is_admin, session)
        if not is_h_admin and not profile.get('feishu_external') and (level in {'L3','L4'} or profile.get('category') == 'duty'):
            home = profile.get('home_scope')
            scopes &= {home} if home else scopes if len(scopes) == 1 else set()
        if scope in BUILDINGS:
            scopes &= {scope}
        if not scopes:
            return JSONResponse({'ok': False, 'error': '当前楼栋没有日历权限。'}, status_code=403)
        service = runtime.service
        include_shared = level != 'L4' or profile.get('category') == 'duty'
        if level == 'L2' and scopes != {profile.get('home_scope')}:
            include_shared = False
        include_changes = 'change' in modules and include_shared
        sealing_app = os.getenv('CLIPFLOW_CALENDAR_SEALING_APP_TOKEN', '').strip()
        sealing_table = os.getenv('CLIPFLOW_CALENDAR_SEALING_TABLE_ID', '').strip()
        seal_configured = bool(re.fullmatch(r'[A-Za-z0-9]+', sealing_app) and re.fullmatch(r'tbl[A-Za-z0-9]+', sealing_table))
        from upload_event_module.config import config
        current = dt.datetime.now(TZ)
        today = current.date()
        if request.query_params.get('view') == 'roster':
            handover_dates = {day.isoformat() for day, _ in handover_shifts(current)}
            schedule_months = sorted({date[:7] for date in handover_dates})
            schedules = asyncio.gather(*(reads.read(('值班概览', value),
                lambda value=value: read_scheduled_shifts(service, value), timeout=3) for value in schedule_months))
            try:
                roster, covered = await asyncio.to_thread(read_roster, service, month, today, cached_only=True, today_only=True)
            except Exception:
                roster, covered = [], []
            key = ('roster', today, month, config.app_id)
            loader = lambda: read_roster(service, month, today, today_only=True)
            if month == today.strftime('%Y-%m'):
                if today.isoformat() in covered:
                    reads.refresh(key, loader)
                else:
                    stored, _ = await reads.read(key, loader, timeout=8)
                    if stored and today.isoformat() in stored[1]:
                        roster, covered = stored
            # Check assignments across floors before projecting the caller's authorized roster.
            scheduled = {key: staff for value, _ in await schedules for key, staff in (value or {}).items()
                         if key[0] in handover_dates}
            if scheduled:
                try:
                    snapshot = await asyncio.to_thread(service._state_store.get_document, ROSTER_NAMESPACE, today.isoformat()) or {}
                    profiles = snapshot.get('calendar_profiles') or []
                    if (not isinstance(profiles, list) or snapshot.get('date') != today.isoformat()
                            or snapshot.get('complete') is not True or snapshot.get('source') != PERSONNEL_TABLE
                            or snapshot.get('app_id') != config.app_id or not observed_on_day(snapshot.get('observed_at'), today.isoformat())):
                        profiles = []
                except Exception:
                    profiles = []
                roster = merge_scheduled_roster(roster, scheduled, profiles)
                covered = sorted(set(covered) | {day for day, floor, _ in scheduled if floor in scopes})
            return JSONResponse({'ok':True,'data':{'month':month,'days':public_schedule(month, scopes, roster, [], [], today),
                'handover':handover_roster(scopes, roster, covered, current, include_chat_ids=not session.get('impersonation')),
                'unavailable':[] if today.isoformat() in covered else ['排班'],'roster_dates':covered,
                'roster_pending':key in reads.pending and today.isoformat() not in covered}},
                headers={'Cache-Control':'private, no-store'})
        year = month[:4]
        retry_seals = request.query_params.get('retry') == 'seal'
        seal_wait = {'cached_wait': 3 if retry_seals else 1.5, 'force': retry_seals}
        if seal_configured:
            seal_read = reads.read(('seals', sealing_app, sealing_table), lambda: (read_seals(service, sealing_app, sealing_table), True), **seal_wait)
        else:
            seal_read = reads.read(('seals', 'panorama', year), lambda: read_panorama_seals(service, year), **seal_wait)
        if request.query_params.get('view') == 'seals':
            seal_snapshot, fresh = await seal_read
            seals, upstream_fresh = seal_snapshot if seal_snapshot is not None else (None, False)
            status = ('ready' if fresh and upstream_fresh else 'stale') if seals is not None else 'failed'
            start = dt.datetime.combine(today, dt.time.min, tzinfo=TZ)
            end = start + dt.timedelta(days=1)
            windows = [entry for entry in sealing_windows(scopes, seals)
                       if overlap((timestamp(entry['start']), timestamp(entry['end'])), (start, end))]
            return JSONResponse({'ok': True, 'data': {'month': month, 'day': today.isoformat(),
                'seal_status': status, 'seal_windows': windows}},
                headers={'Cache-Control': 'private, no-store'})
        zhihang_key = ('zhihang', config.app_id, month, frozenset(scopes), frozenset(modules),
                       None if professions is None else frozenset(professions))
        staff_data, seal_result, change_result, zhihang_result = await asyncio.gather(
            asyncio.to_thread(read_roster, service, month, today, cached_only=True),
            seal_read,
            reads.read(('changes', config.app_id), lambda: read_changes(service))
            if include_changes else asyncio.sleep(0, result=([], True)),
            reads.read(zhihang_key, lambda: read_zhihang_schedule(
                service, month, scopes, modules, None, professions=professions))
            if include_shared else asyncio.sleep(0, result=({}, True)),
            return_exceptions=True)
        changes = change_result[0] if isinstance(change_result, tuple) else None
        if changes is not None and professions is not None:
            changes = [row for row in changes if professional_record_visible(professions, row)]
        roster, covered = staff_data if isinstance(staff_data, tuple) else ([], [])
        seal_snapshot, seal_fresh = seal_result if isinstance(seal_result, tuple) else (None, False)
        seals, upstream_fresh = seal_snapshot if seal_snapshot is not None else (None, False)
        seal_status = ('ready' if seal_fresh and upstream_fresh else 'stale') if seals is not None else 'failed'
        missing = [label for label, value in [('封网', seals), ('计划变更', changes)] if value is None]
        days = public_schedule(month, scopes, roster, seals, changes, today,
                               include_staff=request.query_params.get('view') != 'agenda')
        zhihang = zhihang_result[0] if isinstance(zhihang_result, tuple) else None
        if zhihang is None:
            missing.append('智航日程')
        elif zhihang:
            native_ids = {item['source_id'] for day in days.values() for item in day['items'] if item.get('source_id')}
            native_numbers = {row['order_number'] for row in (changes or []) if row.get('order_number') and (
                row.get('source_id') in native_ids
                or row.get('finished') and scopes.intersection(building(code) for code in row.get('buildings', ())))}
            for day, items in zhihang.items():
                visible = [{key: value for key, value in item.items() if key != '_native_number'}
                           for item in items if item.get('_native_number') not in native_numbers]
                if visible:
                    days.setdefault(day, {'items':[], 'staff':[]})['items'].extend(visible)
        return JSONResponse({'ok': True, 'data': {'month': month, 'days': days,
                                                'unavailable': missing, 'seal_status':seal_status,
                                                'seal_windows':sealing_windows(scopes, seals), 'roster_dates':covered}},
                            headers={'Cache-Control': 'private, no-store'})

    @app.get('/api/personal-calendar/weather')
    async def weather(request: Request):
        session = await asyncio.to_thread(controller._current_session, request)
        if not session:
            return controller._auth_required_response()
        if not (session.get('user') or {}).get('open_id') or is_cabinet_guest(session):
            return JSONResponse({'ok': False, 'error': '需要工作台权限。'}, status_code=403)
        try:
            snapshot_state = await asyncio.to_thread(runtime.service._state_store.get_critical_guard_weather_state)
            guard_read_failed = not isinstance(snapshot_state, dict)
        except Exception:
            snapshot_state = None
            guard_read_failed = True
        if guard_read_failed:
            snapshot_state = {}
        snapshot = snapshot_state.get('snapshot') or {}
        snapshot = snapshot if isinstance(snapshot, dict) else {}
        current_warnings = snapshot_state.get('current_warnings')
        guard_ready = isinstance(current_warnings, list)

        def read_alerts():
            weather = runtime.service._fetch_critical_guard_weather_snapshot()
            if weather.get('source_state') != 'fresh' or not isinstance(weather.get('display_warnings'), list):
                raise ValueError('天气预警数据待更新。')
            return weather['display_warnings']

        retry = request.query_params.get('retry') == '1'
        latest, latest_fresh = await reads.read(('天气预警',), read_alerts,
                                               timeout=4 if retry else 2, cached_wait=3 if retry else 1.5, force=retry)
        display = latest if latest is not None else snapshot.get('display_warnings') if snapshot.get('source_state') == 'fresh' else None
        warning_ready = isinstance(display, list)
        alerts = [{key: row[key] for key in ('id','title','guard_level','color') if key in row}
                  for row in (display if warning_ready else current_warnings or []) if isinstance(row, dict)]
        warning_ready = warning_ready or bool(alerts)
        guard_level = str(snapshot_state.get('current_guard_level') or '') if guard_ready else ''
        authoritative = snapshot.get('authoritative_for_state') is True
        guard_notes = []
        if guard_read_failed:
            guard_notes.append('暂时无法读取重保管理状态')
        if snapshot_state.get('paused'):
            guard_notes.append('重保自动查询已暂停')
        if guard_ready and (snapshot_state.get('last_error') or (snapshot and not authoritative)):
            guard_notes.append('显示上次识别结果')
        return JSONResponse({'ok': True, 'data': {
            'alerts': alerts, 'warning_ready': warning_ready, 'warning_stale': warning_ready and not latest_fresh,
            'guard_ready': guard_ready, 'guard_level': guard_level,
            'guard_note': '，'.join(guard_notes), 'guard_read_failed': guard_read_failed,
            'guard_actions': strings(snapshot.get('actions')) if authoritative and (current_warnings or guard_level) else []}},
            headers={'Cache-Control': 'private, no-store'})

