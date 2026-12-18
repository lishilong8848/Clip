"""Local-only shift publication/delivery summary; the caller controls admin access."""
import datetime as dt
import re
from collections import Counter, defaultdict
from contextlib import closing

from . import learning as core
from .learning_reminders import ROSTER_VERSION, resolve_roster, shift_times, suppress_long_day_backfill
from .learning_onboarding import daily_eligibility
from .learning_shift_storage import current_directory
from .learning_schedule import publish_at, windows


LABELS = {'success': '发布及发送成功', 'partial': '部分未完成', 'pending': '待发送',
          'not_due': '未到发布时间', 'disabled': '未启用', 'unverified': '结果待核验', 'exempt': '本班人员均免做'}


def _state(result, state, label=None):
    result.update(state=state, label=label or LABELS[state])
    return result


def _issue(person, status, reason):
    return {'name': person.get('name', ''), 'scope': person.get('scope', ''),
            'status': status, 'reason': reason}


def _people(snapshot, shift):
    people = snapshot.get('people')
    if not isinstance(people, list):
        return [], '本日排班快照未就绪'
    reason = '' if snapshot.get('version') == ROSTER_VERSION else '排班快照版本待核对'
    selected = {}
    for row in people:
        if isinstance(row, dict) and row.get('employee_linked') is False:
            continue
        if isinstance(row, dict) and suppress_long_day_backfill(row, snapshot.get('date')):
            continue
        if not isinstance(row, dict) or row.get('shift') not in ('白', '夜'):
            reason = '排班名单格式待核对'
            continue
        if row['shift'] != shift:
            continue
        name = row.get('name')
        name = name.strip() if isinstance(name, str) else ''
        scope = row.get('scope') if row.get('scope') in core.SCOPES else ''
        if not name or not scope:
            reason = '排班姓名或楼栋待核对'
        person = {'name': name, 'scope': scope, 'shift': shift,
                  'open_id': row.get('open_id') if isinstance(row.get('open_id'), str) else '',
                  **({'record_id': row['record_id']} if row.get('record_id') else {})}
        key = ('record', row['record_id'], scope) if row.get('record_id') else ('name', name, scope)
        if key in selected and selected[key]['open_id'] != person['open_id']:
            person['open_id'] = ''
        selected[key] = person
    return list(selected.values()), reason


def _delivery(notices, open_id, app_id):
    if not notices:
        return 'pending', '通知尚未生成'
    if len(notices) != 1:
        return 'unverified', '存在多条通知，发送结果待核对'
    notice = notices[0]
    deliveries = notice.get('delivery')
    receipts = [item for item in deliveries if isinstance(item, dict)
                and item.get('open_id') == open_id] if isinstance(deliveries, list) else []
    if notice.get('status') == 'sent':
        # A later confirmed success supersedes earlier errors, but never an old-app receipt.
        if any(item.get('ok') is True and item.get('sender_app_id') == app_id
               and isinstance(item.get('message_id'), str)
               and re.fullmatch(r'om_[A-Za-z0-9]+', item['message_id']) for item in receipts):
            return 'sent', ''
        return 'unverified', '缺少当前应用有效回执，发送结果待核验'
    status = notice.get('status')
    if status == 'expired':
        if any(str(item.get('code')) == '230013' or item.get('failure_kind') == 'bot_unavailable' for item in receipts):
            return 'failed', '本班通知未送达，飞书应用对该人员不可用'
        return 'failed', '通知已过期'
    if status == 'skipped_completed':
        return 'not_required', '本人已完成，无需提醒'
    if status == 'cancelled':
        return 'failed', '通知已取消'
    if status in {'skipped_roster', 'skipped_role'}:
        return 'unverified', '通知人员与当前排班或身份不一致'
    if any(item.get('failure_kind') == 'uncertain' for item in receipts):
        return 'unverified', '发送结果未确认，待核验回执'
    if status in {'pending', 'failed'}:
        failures = [item for item in receipts if item.get('ok') is False]
        if failures or notice.get('error') or status == 'failed':
            reasons = {'bot_unavailable': '机器人对该人员不可用',
                       'blocked': '发送受限，待核对配置',
                       'agent_required': '消息发送通道未就绪'}
            reason = next((reasons[item.get('failure_kind')] for item in failures
                           if item.get('failure_kind') in reasons), '发送失败，等待后台重试')
            return 'failed', reason
        return 'pending', '通知待发送'
    return 'unverified', '通知状态待核对'


def confirmed_in_window(notice, open_id, app_id, day, shift):
    receipts = [item for item in notice.get('delivery', []) if isinstance(item, dict)
                and item.get('ok') is True and item.get('open_id') == open_id
                and item.get('sender_app_id') == app_id and item.get('accepted_at')
                and re.fullmatch(r'om_[A-Za-z0-9]+', str(item.get('message_id') or ''))]
    try:
        sent = (dt.datetime.fromtimestamp(float(receipts[0]['accepted_at']), core.TZ) if receipts else
                dt.datetime.fromisoformat(notice.get('sent_at', '')))
        if not sent.tzinfo:
            sent = sent.replace(tzinfo=core.TZ)
        start, end = windows(day, shift)
        return start <= sent < end
    except (ValueError, TypeError, OSError, OverflowError):
        return False


def _shift(shift, publish_time, current, enabled, snapshot, publication, directory, ready, app_id, notices, day, dated=False):
    people, roster_reason = _people(snapshot, shift)
    result = {'shift': shift, 'date': day, 'publish_time': publish_time, 'expected': len(people),
              'sent': 0, 'failed': 0, 'pending': len(people), 'issues': [], 'exempt': 0, 'entry_date_issues': []}
    if not enabled:
        return _state(result, 'disabled')
    if current < publish_at(day, shift, publish_time):
        return _state(result, 'not_due')
    result['issues'].extend(_issue(issue, 'unverified', issue.get('reason') or '排班资料待核对')
                            for issue in snapshot.get('issues', [])
                            if issue.get('duty_kind') not in ('白', '夜') or issue['duty_kind'] == shift)
    if dated and not snapshot.get('dated_source'):
        roster_reason = '指定日期的实际排班尚未核验'
    if roster_reason or not people or not ready:
        reason = roster_reason or ('本班没有排班人员' if not people else '当前应用人员目录未就绪')
        result['issues'].extend(_issue(person, 'unverified', reason) for person in people or ([] if result['issues'] else [{}]))
        return _state(result, 'unverified')

    resolved = []
    for person in people:
        try:
            matches, warnings = resolve_roster([person], directory)
            resolved.append(matches[0] if len(matches) == 1 and not warnings else {})
        except (KeyError, TypeError, ValueError, AttributeError):
            resolved.append({})
    counts = Counter(row.get('open_id') for row in resolved)
    for person, matched in zip(people, resolved):
        open_id = matched.get('open_id')
        if not open_id or counts[open_id] != 1:
            status, reason = 'unverified', '排班人员未唯一匹配当前应用身份'
        else:
            eligibility, _ = daily_eligibility(matched, day, directory)
            if eligibility == 'exempt':
                result['exempt'] += 1
                result['expected'] -= 1
                continue
            if eligibility == 'unknown':
                result['entry_date_issues'].append(_issue(person, 'unknown', '入职日期待核对'))
            jobs = notices.get((shift, open_id), [])
            status, reason = _delivery(jobs, open_id, app_id)
            if dated and status == 'sent' and not confirmed_in_window(jobs[0], open_id, app_id, day, shift):
                status, reason = 'unverified', '题单发送时间未在对应当班时段内核验'
        if status == 'sent':
            result['sent'] += 1
        elif status == 'not_required':
            result['expected'] -= 1
            result['completed_before_send'] = result.get('completed_before_send', 0) + 1
        else:
            if status == 'failed':
                result['failed'] += 1
            result['issues'].append(_issue(person, status, reason))
    result['pending'] = result['expected'] - result['sent'] - result['failed']
    if not result['expected'] and (result['exempt'] or result.get('completed_before_send')) and not result['issues']:
        return _state(result, 'exempt', '本班人员已完成或免做，无需提醒' if result.get('completed_before_send') else None)
    published = bool(publication and publication.get('date') == day
                     and publication.get('_dirty') is False)
    if not published:
        reason = '发布记录尚未生成' if not publication else '发布记录尚未确认同步完成'
        result['issues'].append(_issue({}, 'pending', reason))
    if any(issue['status'] == 'unverified' for issue in result['issues']):
        return _state(result, 'unverified')
    if result['failed'] or 0 < result['sent'] < result['expected']:
        return _state(result, 'partial')
    if not published:
        return _state(result, 'pending', '发布待完成')
    return _state(result, 'success' if result['sent'] == result['expected'] else 'pending')


def report(service, current=None):
    """Read local evidence only; pending includes recipients whose result is unverified."""
    current = current if current is not None else core.now()
    current = current.astimezone(core.TZ) if current.tzinfo else current.replace(tzinfo=core.TZ)
    date = current.date().isoformat()
    settings = service.settings()
    times = shift_times(settings)
    dated = getattr(service, '_dated_roster', False)
    previous = (current.date() - dt.timedelta(days=1)).isoformat()
    duty_dates = {'白': date, '夜': previous if dated and current < windows(previous, '夜')[1] else date}
    sources = {}
    with closing(service._connect()) as conn:
        conn.execute('BEGIN')
        for day in set(duty_dates.values()):
            snapshot = service._get('local', 'shift_roster:' + day, conn) or {}
            if snapshot.get('date') != day:
                snapshot = service._get('local', 'shift_roster', conn) or {}
            if snapshot.get('date') != day:
                snapshot = {}
            publication = service._get('publication', service._publication_key(day), conn)
            notices = defaultdict(list)
            for item in service._documents('notification', start=day, end=day, conn=conn):
                if item.get('kind') == 'shift' and item.get('date') == day:
                    notices[item.get('shift'), item.get('open_id')].append(item)
            sources[day] = snapshot, publication, notices
    enabled = settings.get('enabled') is True
    directory, ready, app_id = ({}, False, '')
    if enabled and any(current >= publish_at(day, shift, times[shift]) for shift, day in duty_dates.items()):
        directory, ready, app_id = current_directory(service)
    shifts = []
    for shift, day in duty_dates.items():
        snapshot, publication, notices = sources[day]
        shifts.append(_shift(shift, times[shift], current, enabled, snapshot, publication,
                             directory, ready and bool(app_id), app_id, notices, day, dated))
    return {'date': date, 'shifts': shifts}
