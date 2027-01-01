"""Authoritative personnel and dated snapshots of the table's TODAY() shift."""
import copy
import datetime as dt
import json
import re
import threading
import time
from functools import lru_cache
from pathlib import Path

APP_TOKEN = 'F9lDbA5XKaLmyasoARRcZFpKnZd'
TABLE_ID = 'tblOu75UtJTDNHIM'
SCHEDULE_TABLE_ID = 'tblAmSeM7l0TLoo6'
URL = f'https://vnet.feishu.cn/base/{APP_TOKEN}?table={TABLE_ID}'
EXTERNAL_APP_TOKEN = 'HU38bc1vnamMK9sCeOgclUvXnFc'
EXTERNAL_TABLE_ID = 'tblC77nllNrprHBY'
ROSTER_NAMESPACE = 'personnel_daily_roster'
ROSTER_PARSER_VERSION = 8
TZ = dt.timezone(dt.timedelta(hours=8))
ROSTER_FIELDS = ['姓名', '员工姓名', '员工工号', '机楼/专业', '体系岗位', '岗位',
                 '账号性质', '离职/异动情况', '班组', '班次']
SIGNATURE_FIELDS = [*ROSTER_FIELDS, '手写签名', '密钥']
_lock = threading.RLock()


@lru_cache(maxsize=1)
def signature_aliases():
    # Existing orders keep their person references; the cloud needs no extra column.
    value = json.loads(Path(__file__).with_name('personnel_signature_ids.json').read_text(encoding='utf-8'))
    aliases = value['aliases']
    if value['table_id'] != TABLE_ID or len(set(aliases.values())) != len(aliases):
        raise ValueError('签名人员对应关系无效。')
    return aliases


def signature_person_id(record_id):
    return next((old for old, current in signature_aliases().items() if current == record_id), record_id)


def values(value):
    if isinstance(value, dict):
        return values(value.get('value', value.get('text', value.get('name', ''))))
    if isinstance(value, list):
        return [part for item in value for part in values(item)]
    return [str(value).strip()] if value not in (None, '') and str(value).strip() else []


def text(value):
    return '、'.join(values(value))


def shift_kind(fields):
    shifts = list(dict.fromkeys(values(fields.get('班次'))))
    if not shifts:
        return ''
    group = text(fields.get('班组'))
    is_operations_intern = text(fields.get('岗位')) == '运维实习生'
    if group == '长白' and is_operations_intern and set(shifts) == {'白', '长白'}:
        return '长白'
    if len(shifts) == 1:
        if shifts[0] == '长白' and is_operations_intern:
            return '长白'
        if group == '长白' and shifts[0] == '白':
            return '长白'
        if group in {'A班', 'B班', 'C班', 'D班'} and shifts[0] in {'白', '夜'}:
            return shifts[0]
    return '待核对'


def _resolve_options(service, rows, base, table):
    from .portal_service import MaintenancePortalService
    names = {name for row in rows for name in ('班组', '班次', '机楼', '机楼/专业', '体系岗位', '岗位', '账号性质')
             if any(re.fullmatch(r'opt[A-Za-z0-9]+', value) for value in values(row['fields'].get(name)))}
    if not names:
        return
    metadata = {table: service._load_raw_table_fields(app_token=base, table_id=table)}
    for name in sorted(names):
        field = next((f for f in metadata[table] if f.get('field_name') == name), {})
        options, _ = MaintenancePortalService._extract_option_map(field)
        prop = field.get('property') or {}
        target = (prop.get('filter_info') or {}).get('target_table')
        if not options and target and prop.get('target_field'):
            if target not in metadata:
                metadata[target] = service._load_raw_table_fields(app_token=base, table_id=target)
            linked = next((f for f in metadata[target] if f.get('field_id') == prop['target_field']), {})
            options, _ = MaintenancePortalService._extract_option_map(linked)
        for row in rows:
            raw = values(row['fields'].get(name))
            if any(re.fullmatch(r'opt[A-Za-z0-9]+', value) and value not in options for value in raw):
                raise ValueError(f'员工信息池“{name}”的选项定义未完整读取，请稍后重试。')
            if any(value in options for value in raw):
                row['fields'][name] = [options.get(value, value) for value in raw]


def read_records(service, *, base=APP_TOKEN, table=TABLE_ID, fields=ROSTER_FIELDS, schedule_day=None):
    from upload_event_module.config import config
    app_id = config.app_id
    rows, seen, cursor = [], set(), ''
    for _ in range(100):
        params = {'page_size': 500, 'user_id_type': 'open_id', 'field_names': json.dumps(list(fields), ensure_ascii=False),
                  **({'page_token': cursor} if cursor else {})}
        if config.app_id != app_id:
            raise ValueError('Qt飞书应用已变化，请重新读取人员资料。')
        if schedule_day is None:
            reply = service._request_json('records', app_token=base, table_id=table, params=params)
        else:
            params.pop('field_names')
            midnight = dt.datetime.combine(dt.date.fromisoformat(schedule_day), dt.time.min, TZ)
            reply = service._request_payload('POST',
                f'https://open.feishu.cn/open-apis/bitable/v1/apps/{base}/tables/{table}/records/search',
                context='实际排班', headers=service._auth_headers(), params=params,
                json_payload={'field_names': list(fields), 'filter': {'conjunction': 'and', 'conditions': [
                    {'field_name': '排班日期', 'operator': 'is', 'value': ['ExactDate', str(int(midnight.timestamp() * 1000))]}]}})
        data = reply.get('data') or {}
        if reply.get('code') != 0 or not isinstance(data.get('items'), list) or type(data.get('has_more')) is not bool:
            raise ValueError('员工信息池读取未完成（code=' + str(reply.get('code')) + '）。')
        for row in data['items']:
            rid = row.get('record_id')
            if not isinstance(rid, str) or not rid or rid in seen or not isinstance(row.get('fields'), dict):
                raise ValueError('员工信息池记录缺失或分页重复，未采用不完整资料。')
            seen.add(rid)
            rows.append(row)
        if not data['has_more']:
            _resolve_options(service, rows, base, table)
            if config.app_id != app_id:
                raise ValueError('Qt飞书应用已变化，请重新读取人员资料。')
            return rows
        next_cursor = data.get('page_token')
        if not isinstance(next_cursor, str) or not next_cursor or next_cursor == cursor:
            break
        cursor = next_cursor
    raise ValueError('员工信息池分页未读取完成。')


def dated_learning_roster(service, day):
    """Join the actual staff of an explicit schedule date to their personnel identities."""
    from collections import defaultdict
    from .portal_service import MaintenancePortalService
    from upload_event_module.config import config
    app_id = config.app_id
    day = dt.date.fromisoformat(day).isoformat()
    rows = read_records(service, table=SCHEDULE_TABLE_ID, schedule_day=day,
                        fields=['排班日期', '机楼', '班次', '值班人员（实际）'])
    if not rows:
        raise ValueError('所选日期没有实际排班记录。')
    staff = defaultdict(list)
    for row in read_records(service, fields=[f for f in ROSTER_FIELDS if f != '班次']):
        fields = row['fields']
        if MaintenancePortalService._signature_person_inactive(fields.get('离职/异动情况')):
            continue
        name = text(fields.get('姓名')) or text(fields.get('员工姓名'))
        scopes = MaintenancePortalService._building_codes_from_value(fields.get('机楼/专业'))
        employee = fields.get('员工姓名')
        if isinstance(employee, dict) and 'value' in employee:
            employee = employee['value']
        user = MaintenancePortalService._signature_user_info(employee)
        staff[name].append((scopes, {
            'record_id': row['record_id'], 'name': name,
            'open_id': user.get('open_id', ''), 'employee_linked': bool(employee),
            'position': text(fields.get('岗位')), 'system_position': text(fields.get('体系岗位')),
            'group': text(fields.get('班组')), 'account_nature': text(fields.get('账号性质')),
        }))
    assignments, pending = defaultdict(dict), {}
    for row in rows:
        fields = row['fields']
        try:
            actual_day = dt.datetime.fromtimestamp(float(text(fields.get('排班日期'))) / 1000, TZ).date().isoformat()
        except (ValueError, TypeError, OSError, OverflowError):
            raise ValueError('实际排班日期无法核验。') from None
        if actual_day != day:
            raise ValueError('实际排班返回了其他日期。')
        scopes = MaintenancePortalService._building_codes_from_value(fields.get('机楼'))
        kind = text(fields.get('班次'))
        shift = {'白': '白', '夜': '夜', '长白': '白', '白班': '白', '夜班': '夜'}.get(kind)
        if len(scopes) != 1 or not shift:
            raise ValueError('实际排班楼栋或班次无法核验。')
        scope = scopes[0]
        if scope not in tuple('ABCDEH'):
            continue
        for name in set(re.split(r'[、，,；;\s/]+', text(fields.get('值班人员（实际）')))) - {''}:
            matches = staff.get(name, [])
            local = [(homes, person) for homes, person in matches if scope in homes]
            # Substitutes must have a unique active HR record and a personal link.
            # The login directory will independently validate that record before dispatch.
            candidates = local or matches
            if len(candidates) != 1:
                pending[scope, shift, name] = '人员资料未能唯一核实，请核对排班。'
                continue
            homes, person = candidates[0]
            long_day = kind == '长白' or person['group'] == '长白'
            if long_day and person['position'] != '运维实习生':
                if not person['position']:
                    pending[scope, shift, name] = '长白班岗位缺失，请核对是否为运维实习生。'
                continue
            if len(homes) != 1 or homes[0] not in tuple('ABCDEH') or (not local and not person['employee_linked']):
                pending[scope, shift, name] = '人员归属楼栋或个人账号待核对。'
                continue
            # An explicit rotation takes precedence over an additional long-day entry.
            choices = assignments[person['record_id'], shift]
            duty = {**person, 'scope': scope, 'shift': shift, 'duty_kind': '长白' if long_day and shift == '白' else shift}
            if not local:
                duty['home_scope'] = homes[0]
            if scope not in choices or not long_day:
                choices[scope] = duty

    # One assignment per employee, date and shift, independent of row order.
    people = {}
    for (rid, shift), choices in assignments.items():
        rotation = [d for d in choices.values() if d['duty_kind'] != '长白']
        duties = rotation or list(choices.values())
        preferred = [d for d in duties if 'home_scope' not in d] or duties
        if len(preferred) != 1:
            duty = preferred[0]
            pending[min(d['scope'] for d in preferred), shift, duty['name']] = (
                '同班排在多个替班楼栋（' + '、'.join(sorted(d['scope'] for d in preferred)) + '），请核对实际值班楼栋。')
            continue
        duty = preferred[0]
        people[duty['scope'], shift, rid] = duty
    issues = [{'name': name, 'scope': scope, 'shift': shift, 'duty_kind': shift, 'reason': reason}
              for (scope, shift, name), reason in pending.items()]
    if config.app_id != app_id:
        raise ValueError('Qt飞书应用已变化，请重新读取实际排班。')
    return {'date': day, 'source': SCHEDULE_TABLE_ID, 'observed_at': time.time(),
            'people': [people[key] for key in sorted(people)],
            'issues': sorted(issues, key=lambda issue: (issue['scope'], issue['shift'], issue['name']))}


def daily_roster(service, day, *, force=False):
    from upload_event_module.config import config
    from .portal_service import MaintenancePortalService
    day = dt.date.fromisoformat(day).isoformat()
    with _lock:
        cached = service._state_store.get_document(ROSTER_NAMESPACE, day) or {}
        today = dt.datetime.now(TZ).date().isoformat()
        valid = (cached.get('date') == day and cached.get('source') == TABLE_ID and cached.get('app_id') == config.app_id
                 and cached.get('complete') is True and observed_on_day(cached.get('observed_at'), day))
        if day != today:
            if valid:
                return copy.deepcopy(cached)
            raise ValueError('员工信息池的班次仅表示今天；所选日期尚无已保存排班快照，不能套用今天的名单。')
        if valid and cached.get('parser_version') == ROSTER_PARSER_VERSION and not force and 0 <= time.time() - cached.get('observed_at', 0) < 60:
            return copy.deepcopy(cached)
        rows = read_records(service)
        people, issues, profiles = [], [], []
        for row in rows:
            fields = row['fields']
            if MaintenancePortalService._signature_person_inactive(fields.get('离职/异动情况')):
                continue
            name = text(fields.get('姓名')) or text(fields.get('员工姓名'))
            scopes = MaintenancePortalService._building_codes_from_value(fields.get('机楼/专业'))
            user = MaintenancePortalService._signature_user_info(fields.get('员工姓名'))
            oid = user.get('open_id', '')
            profile = {'name': name, 'open_id': oid if re.fullmatch(r'ou_[A-Za-z0-9]+', oid) else '',
                       'position': text(fields.get('岗位')), 'system_position': text(fields.get('体系岗位'))}
            if name:
                profiles.append({**profile, 'scopes': scopes})
            kind = shift_kind(fields)
            if not kind:
                continue
            if kind == '待核对' or not name or len(scopes) != 1:
                reason = '班组或班次待核对' if kind == '待核对' else '姓名缺失' if not name else '归属楼栋待核对'
                issues.append({'record_id': row['record_id'], 'name': name, 'scope': scopes[0] if len(scopes) == 1 else '',
                               'duty_kind': kind, 'group': text(fields.get('班组')), 'reason': reason,
                               'position': text(fields.get('岗位'))})
                continue
            employee = fields.get('员工姓名')
            if isinstance(employee, dict) and 'value' in employee:
                employee = employee['value']
            people.append({**profile, 'record_id': row['record_id'], 'employee_no': text(fields.get('员工工号')),
                'employee_linked': bool(employee),
                'scope': scopes[0], 'shift': '白' if kind == '长白' else kind,
                **({'combined_day_labels': True} if kind == '长白' and len(set(values(fields.get('班次')))) == 2 else {}),
                'group': text(fields.get('班组')), 'duty_kind': kind})
        # Do not label yesterday's lookup result as today's after a midnight page read.
        if dt.datetime.now(TZ).date().isoformat() != day:
            raise ValueError('人员排班读取跨越零点，请重新读取。')
        result = {'date': day, 'source': TABLE_ID, 'app_id': config.app_id, 'complete': True, 'parser_version': ROSTER_PARSER_VERSION,
                  'observed_at': time.time(), 'people': people, 'issues': issues, 'calendar_profiles': profiles}
        service._state_store.put_document(ROSTER_NAMESPACE, day, result)
        return copy.deepcopy(result)


def observed_on_day(observed_at, day):
    try:
        return dt.datetime.fromtimestamp(float(observed_at), TZ).date().isoformat() == day
    except (TypeError, ValueError, OverflowError, OSError):
        return False
