"""09:00 plan-deadline reminders; no notice submissions or source-table writes."""
import asyncio
import datetime as dt
import hashlib
import hmac
import html
import json
import logging
import math
import re
import secrets
import sqlite3
import threading
import uuid
from collections import Counter, defaultdict
from urllib.parse import urlencode

from .account_policy import categorize_position
from .identity_utils import canonical_target_record_id
from .notice_recipients import notification_directory
from .planned_notices import TYPES
from .portal_service import BUILDING_OPEN_ID_MAP, PERMISSION_DIRECTORY_SPECIALTY_LABELS

ZONE = dt.timezone(dt.timedelta(hours=8))
NS = 'planned_notice_deadlines'
COMPLETION_NS = 'planned_notice_deadline_completions'
COMPLETION_ACTION = 'maintenance_deadline_complete'
RETRY_SECONDS = 300
DELIVERY_WINDOW = 3500
CARD_LIMIT = 24
MAINTENANCE_GROUP_CHAT_ID = 'oc_3bc648b9b761f24a65366a9b04b32eb2'
LOG = logging.getLogger(__name__)


def now():
    return dt.datetime.now(ZONE)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def date_time(value):
    if value is None or value == '' or isinstance(value, bool):
        return None
    try:
        if isinstance(value, (int, float)):
            if not math.isfinite(value):
                return None
            return dt.datetime.fromtimestamp(value / 1000 if value > 10 ** 12 else value, ZONE)
        parsed = dt.datetime.fromisoformat(str(value).strip().replace('/', '-').replace('Z', '+00:00'))
        return parsed.replace(tzinfo=ZONE) if parsed.tzinfo is None else parsed.astimezone(ZONE)
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def plan_times(service, record):
    fields = {**(record.get('display_fields') or {}), **(record.get('raw_fields') or {})}
    source = service._record_source_work_type(record)
    if source == 'change':
        starts = ('变更开始日期（阿里）', '计划开始日期（阿里）', '计划开始', '计划开始时间', '计划延迟开始日期')
        ends = ('变更结束日期（阿里）', '计划结束日期（阿里）', '计划结束', '计划结束时间', '计划延迟结束日期')
    elif source == 'repair':
        starts = ('计划开始时间', '计划开始')
        ends = ('计划结束时间', '计划结束', '期望完成时间')
    else:
        starts = ('计划开始维护时间', '计划开始时间', '计划开始')
        ends = ('计划结束维护时间', '计划结束时间', '计划结束')
    # Never substitute actual completion/fault time for a missing planned deadline.
    return tuple(date_time(next((fields[key] for key in keys if fields.get(key) not in (None, '')), None))
                 for keys in (starts, ends))


def notice_url(base, item, scope):
    return base.rstrip('/') + '/workbench-lite?' + urlencode({'scope': scope,
        'work_type': item['kind'], 'record_id': item['source_record_id']})


def _completed_keys(store, month):
    return {entry['key'] for entry in store.list_documents(COMPLETION_NS, key_prefix=month + ':')}


def _matches_snapshot(item, previous):
    if item and 'plan_key' not in previous:
        item = {key: value for key, value in item.items() if key != 'plan_key'}
    return item == previous


def is_overdue_for_group(item, day):
    end = date_time(item.get('end'))
    return end is not None and end.date() < day


def maintenance_deadline_card(items, current, *, preview=False, token='', links=None, limit=CARD_LIMIT):
    def inline(value):
        clean = html.escape(' '.join(str(value or '').split()))
        return re.sub(r'([\\`*_[\]~])', r'\\\1', clean)

    elements = [{'tag': 'markdown', 'content': f'{current:%Y-%m-%d}（北京时间）'}]
    ordered = sorted(items, key=lambda item: (item['scopes'], item['end'], item['title']))
    group_counts = Counter(tuple(row['scopes']) for row in ordered)
    group = None
    for item in ordered[:limit]:
        scopes = tuple(item['scopes'])
        if scopes != group:
            group = scopes
            buildings = '、'.join('110站' if scope == '110' else scope + '楼' for scope in scopes)
            elements.append({'tag': 'markdown', 'content': f'**{buildings} · {group_counts[scopes]} 项**'})
        end = date_time(item['end'])
        has_time = end.time() != dt.time.min
        late = end.date() < current.date() or (has_time and end <= current)
        label, color = ('已过截止', 'red') if late else ('今日到期', 'orange')
        deadline = end.strftime('%m月%d日 %H:%M' if has_time else '%m月%d日')
        text = {'tag': 'markdown', 'content': f'{inline(item["title"][:100])}　'
                f'<font color="{color}">**{label} · {deadline}**</font>'}
        if not token or preview:
            elements.append(text)
            continue
        done = {'tag': 'button', 'type': 'primary', 'text': {'tag': 'plain_text', 'content': '已完成'},
                'value': {'kind': COMPLETION_ACTION, 'day': current.date().isoformat(), 'id': item['id'], 'token': token}}
        view = {'tag': 'button', 'type': 'default', 'text': {'tag': 'plain_text', 'content': '查看通告'},
                'url': links[item['id']]}
        elements.append({'tag': 'column_set', 'columns': [
            {'tag': 'column', 'width': 'weighted', 'weight': 1, 'vertical_align': 'center', 'elements': [text]},
            {'tag': 'column', 'width': 'auto', 'vertical_align': 'center', 'elements': [done]},
            {'tag': 'column', 'width': 'auto', 'vertical_align': 'center', 'elements': [view]},
        ]})
    if len(ordered) > limit:
        elements.append({'tag': 'markdown', 'content': f'另有 {len(ordered) - limit} 项，请在灯塔通告办理查看。'})
    title = f'维保通告到期未发 · {len(ordered)} 项' if ordered else '本卡维保提醒已处理'
    return {'config': {'update_multi': True}, 'header': {'template': 'orange', 'title': {'tag': 'plain_text',
                'content': title + ('（预览）' if preview else '')}}, 'elements': elements}


def complete_from_card(runtime, payload, app_id):
    header, event = payload.get('header') or {}, payload.get('event') or {}
    context = event.get('context') or {}
    value = (event.get('action') or {}).get('value') or {}
    sender = str((event.get('operator') or {}).get('open_id') or '')
    day, item_id, token = (str(value.get(key) or '') for key in ('day', 'id', 'token'))
    if (header.get('event_type') != 'card.action.trigger' or header.get('app_id') != app_id
            or value.get('kind') != COMPLETION_ACTION or context.get('open_chat_id') != MAINTENANCE_GROUP_CHAT_ID
            or not re.fullmatch(r'om_[A-Za-z0-9]+', str(context.get('open_message_id') or ''))
            or not re.fullmatch(r'ou_[A-Za-z0-9]+', sender) or not re.fullmatch(r'[0-9a-f]{64}', item_id)
            or not re.fullmatch(r'[A-Za-z0-9_-]{43}', token) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', day)):
        raise ValueError('请在原群提醒卡片上办理。')
    current = now()
    month = current.strftime('%Y-%m')
    if day[:7] != month or day > current.date().isoformat():
        raise ValueError('该提醒已过期，请使用本月的提醒卡片。')
    store, auth = runtime.state_store, runtime.auth_manager
    receipt = (store.get_document(NS, day) or {}).get('group_delivery') or {}
    digest = None
    if not hmac.compare_digest(str(receipt.get('token') or ''), token):
        from .learning_group_digest import digest_key
        learning = getattr(runtime, 'learning_service', None)
        digest = learning._get('local', digest_key(day)) if learning is not None else None
        if digest and digest.get('message_id') in ('', None, context['open_message_id']):
            receipt = digest.get('maintenance') or {}
    snapshot = receipt.get('snapshot') or {}
    item = snapshot.get(item_id)
    if (not item or item.get('kind') != 'maintenance' or receipt.get('app_id') != app_id
            or not hmac.compare_digest(str(receipt.get('token') or ''), token)):
        raise ValueError('这条提醒未能核验，请刷新飞书后重试。')
    if auth.current_feishu_open_id(sender, app_id) != sender:
        raise ValueError('当前飞书账号未通过人员权限核验，请在灯塔检查账号。')
    profile = auth.account_profile(sender)
    scopes = set(profile.get('scope_rules') or [])
    if 'maintenance' not in profile.get('modules', []) or ('ALL' not in scopes and not set(item['scopes']) <= scopes):
        raise ValueError('当前账号没有这条维保事项的办理权限。')
    key = item['plan_key']
    if not store.get_document(COMPLETION_NS, key):
        store.put_document(COMPLETION_NS, key, {'completed_at': current.isoformat(),
            'operator': sender, 'reminder_item': item_id})
    completed = _completed_keys(store, month)
    remaining = [row for row in snapshot.values() if row['plan_key'] not in completed]
    sent_at = dt.datetime.fromtimestamp(receipt['attempted_at'], ZONE)
    if digest:
        from .learning_group_digest import render_digest
        card = render_digest(digest, remaining=remaining)
    else:
        card = maintenance_deadline_card(remaining, sent_at, token=token, links=receipt['links'])
    return {'ok': True, 'toast': '已标记完成，本月不再提醒此事项。', 'card': card}


async def completion_callback(runtime, payload, app_id):
    try:
        return await asyncio.wait_for(asyncio.to_thread(complete_from_card, runtime, payload, app_id), timeout=1.4)
    except ValueError as exc:
        return {'ok': False, 'toast': str(exc)}
    except (TimeoutError, OSError, sqlite3.Error):
        return {'ok': False, 'toast': '完成状态暂未确认，请重试原卡片。'}


def plan_deadline_items(service, store, records, current, *, day, overdue_maintenance_only=False):
    """Select open plans by the deadline day and the known status at current time."""
    month = day.strftime('%Y-%m')
    forecast = day > current.date()
    completed = _completed_keys(store, month)
    candidates = []
    for record in records:
        kind = service._record_work_type(record)
        if kind not in TYPES or (overdue_maintenance_only and kind != 'maintenance') or not record.get('record_id'):
            continue
        start, end = plan_times(service, record)
        if not end or start and start > end:
            continue
        if overdue_maintenance_only:
            if end.date() >= current.date():
                continue
        elif end.date() != day:
            continue
        status = str(service._source_record_progress(record) or '')
        if any(word in status for word in ('取消', '撤销', '作废')) or not (
                service._source_progress_allows_start(status) or service._source_progress_is_ongoing(status)):
            continue
        if overdue_maintenance_only and '未开始' not in status:
            continue
        identity = [kind, record.get('source_app_token') or service.app_token,
                    record.get('source_table_id') or service.table_id, record['record_id']]
        plan_key = month + ':' + digest(identity) if kind == 'maintenance' else ''
        if plan_key in completed:
            continue
        candidates.append((record, kind, start, end, status, identity, plan_key))
    summaries = {}
    for kind in TYPES:
        selected = [row for row, work, *_ in candidates if work == kind]
        if selected:
            summaries.update({(kind, key): value for key, value in service._work_status_by_records(selected, scope='ALL').items()})
    result = {}
    for record, kind, start, end, status, identity, plan_key in candidates:
        summary = summaries.get((kind, record['record_id'])) or {}
        ended = date_time(summary.get('ended_at'))
        if ended and ended <= current and service._is_completed_work_status_item(summary):
            # A previous cycle may have used the same plan row.
            if (start and start <= ended) or (forecast and start is None and ended.strftime('%Y-%m') == month):
                continue
        fields = record.get('display_fields') or {}
        if overdue_maintenance_only:
            started = date_time(summary.get('started_at'))
            actual = date_time((record.get('raw_fields') or {}).get('实际开始时间') or fields.get('实际开始时间'))
            evidence = (started, actual, ended)
            if any(value and (start is None or start <= value) and value <= current for value in evidence):
                continue
            if not started and not ended and (service._source_progress_is_ongoing(summary.get('status'))
                    or service._is_completed_work_status_item(summary)):
                continue
        if kind == 'change':
            scopes, specialty, title = service._change_record_building_codes(record), service._change_specialty(record), service._change_title(record)
        elif kind == 'repair':
            scopes, specialty, title = service._repair_record_building_codes(record), service._repair_specialty(record), service._repair_title(record)
        else:
            scopes = service._building_codes_from_value(fields.get('楼栋'))
            specialty = service._clean_source_text(fields.get('专业'))
            title = str(record.get('title') or fields.get('维护总项') or fields.get('名称') or record['record_id'])
        scopes = sorted(set(scopes) & set(BUILDING_OPEN_ID_MAP))
        if not scopes:
            continue
        key = digest([*identity, end.date().isoformat()])
        result[key] = {'id': key, 'source_record_id': record['record_id'], 'kind': kind,
            'title': title[:200], 'scopes': scopes, 'specialty': specialty,
            'start': start.isoformat(timespec='minutes') if start else '',
            'end': end.isoformat(timespec='minutes'), 'status': status[:50],
            **({'plan_key': plan_key} if plan_key else {})}
        if forecast:
            result[key]['target_record_id'] = canonical_target_record_id(summary)
    return result


class PlannedNoticeDeadlines:
    def __init__(self, service, store, auth, send, *, send_group=None, clock=now):
        self.service, self.store, self.auth, self.send = service, store, auth, send
        self.send_group = send_group
        self.clock = clock
        self.lock = threading.Lock()
        self.closed = False

    def due(self, current, *, refresh=False, overdue_maintenance_only=False):
        service = self.service
        if refresh:
            service.refresh_if_interval_elapsed(min_interval_seconds=RETRY_SECONDS)
        snapshot = self.store.get_source_scope_snapshot('ALL')
        statuses = (snapshot.get('meta') or {}).get('source_refresh_status') or service._source_refresh_status
        checked_at = self.clock().timestamp()
        required_kinds = ('maintenance',) if overdue_maintenance_only else ('maintenance', 'change', 'repair')
        if not snapshot.get('exists') or any(
                (statuses.get(kind) or {}).get('status') != 'success'
                or not 0 <= checked_at - float((statuses[kind]).get('refreshed_at') or 0) <= 600
                for kind in required_kinds):
            raise RuntimeError('计划源表快照尚未完整核验')
        records = service._workbench_records(scope='ALL', source_snapshot=snapshot)
        return plan_deadline_items(service, self.store, records, current,
                                   day=current.date(), overdue_maintenance_only=overdue_maintenance_only)

    def audience(self, items):
        recipients = defaultdict(set)
        app_id = self.auth.current_feishu_app_id()
        waiting = False
        for item in items.values():
            duty_scopes = ['H'] if item['kind'] == 'maintenance' else item['scopes']
            for scope in duty_scopes:
                person = BUILDING_OPEN_ID_MAP[scope]
                if self.auth.current_feishu_open_id(person, app_id):
                    recipients[person].add(item['id'])
                else:
                    waiting = True
        try:
            with notification_directory(self.auth) as (directory_app, people):
                if directory_app != app_id:
                    raise RuntimeError('飞书应用已变化')
                personnel = defaultdict(set)
                profiles = {}
                for person in people:
                    category = categorize_position(person.get('position'))
                    if not person.get('selectable') or person.get('inactive') or category not in {'engineer', 'supervisor'}:
                        continue
                    ids = person.get('login_ids', [])
                    for item in items.values():
                        major = set(filter(None, re.split(r'[\s,，、/;；]+', item['specialty'])))
                        homes = set(item['scopes']) & set(person.get('scopes', []))
                        if not homes:
                            continue
                        if category == 'supervisor' and item['kind'] != 'maintenance':
                            continue
                        if category == 'engineer' and (
                                not major or not major <= PERMISSION_DIRECTORY_SPECIALTY_LABELS
                                or not major.intersection(person.get('specialties', []))):
                            continue
                        if len(ids) != 1 or not self.auth.current_feishu_open_id(ids[0], app_id):
                            waiting = True
                            continue
                        if ids[0] not in profiles:
                            profiles[ids[0]] = self.auth.account_profile(ids[0])
                        profile = profiles[ids[0]]
                        allowed = set(profile.get('scope_rules', []))
                        if item['kind'] in profile.get('modules', []) and ('ALL' in allowed or homes & allowed):
                            personnel[ids[0]].add(item['id'])
            for person, keys in personnel.items():
                recipients[person].update(keys)
        except Exception as exc:
            waiting = True
            LOG.warning('计划到期主管及工程师目录等待重试: %s', type(exc).__name__)
        if self.auth.current_feishu_app_id() != app_id:
            raise RuntimeError('飞书应用已变化，未发送计划提醒')
        return app_id, dict(recipients), waiting

    def message(self, items, current, recipient):
        lines = ['【计划通告今日到期提醒】', f'核对时间：{current:%Y-%m-%d %H:%M}（北京时间）',
                 f'以下 {len(items)} 项计划今天到期，尚未完成，请及时办理：']
        duty = next((code for code, identity in BUILDING_OPEN_ID_MAP.items() if identity == recipient), '')
        allowed = {duty} if duty else set(self.auth.account_profile(recipient).get('scope_rules', []))
        for number, item in enumerate(items, 1):
            scope = (item['scopes'][0] if duty == 'H' and item['kind'] == 'maintenance'
                     else next(code for code in item['scopes'] if code in allowed or 'ALL' in allowed))
            url = notice_url(self.service._signature_public_base_url(scope=scope), item, scope)
            buildings = '、'.join('110站' if code == '110' else code + '楼' for code in item['scopes'])
            lines.extend([f"{number}. {item['title']}", f"楼栋：{buildings}；专业：{item['specialty'][:80] or '待核对'}",
                f"计划开始：{item['start'].replace('T', ' ') or '未填写'}；计划结束：{item['end'].replace('T', ' ')}",
                f"当前状态：{item['status']}", f'办理入口：{url}'])
        lines.append('本消息仅作提醒，不自动开始、更新或结束通告。')
        return '\n'.join(lines)

    def deliver_group(self, state, current, *, refresh=False):
        if self.send_group is None or state.get('group_complete'):
            return True
        day = state['date']
        if self.closed or current.date().isoformat() != day:
            return False
        receipt = state.get('group_delivery')
        if receipt and receipt.get('sent'):
            return True
        items = self.due(current, refresh=refresh, overdue_maintenance_only=True)
        if not items:
            return True
        if receipt is None:
            scopes = {item['scopes'][0] for item in items.values()}
            bases = {scope: self.service._signature_public_base_url(scope=scope) for scope in scopes}
            links = {key: notice_url(bases[item['scopes'][0]], item, item['scopes'][0]) for key, item in items.items()}
            token = secrets.token_urlsafe(32)
            card = maintenance_deadline_card(items.values(), current, token=token, links=links)
            identity = str(uuid.uuid5(uuid.NAMESPACE_URL, f'{NS}:group:{day}:{MAINTENANCE_GROUP_CHAT_ID}'))
            receipt = state['group_delivery'] = {'uuid': identity, 'snapshot': items, 'card': card,
                'attempted_at': current.timestamp(), 'token': token, 'links': links, 'app_id': self.auth.current_feishu_app_id()}
        elif (current.timestamp() - receipt['attempted_at'] > DELIVERY_WINDOW
                or receipt.get('app_id', self.auth.current_feishu_app_id()) != self.auth.current_feishu_app_id()
                or any(not _matches_snapshot(items.get(key), row) for key, row in receipt['snapshot'].items())):
            return False
        self.store.put_document(NS, day, state)
        try:
            ok, _ = self.send_group(receipt['card'], MAINTENANCE_GROUP_CHAT_ID, message_uuid=receipt['uuid'])
        except Exception as exc:
            LOG.warning('维保到期群卡片回执未确认: %s', type(exc).__name__)
            return False
        if ok:
            receipt['sent'] = True
            self.store.put_document(NS, day, state)
        return bool(ok)

    def tick(self):
        current = self.clock().astimezone(ZONE)
        if self.closed or current.hour < 9 or not self.lock.acquire(blocking=False):
            return
        day = current.date().isoformat()
        try:
            state = self.store.get_document(NS, day) or {'date': day, 'deliveries': {}}
            if not state.get('maintenance_h_duty_routing'):
                # Re-evaluate today's recipients after an upgrade, using the original receipts for deduplication.
                state.update(maintenance_h_duty_routing=True, complete=False)
            if (state.get('complete') and (self.send_group is None or state.get('group_complete'))
                    or state.get('retry_at', 0) > current.timestamp()):
                return
            state['retry_at'] = current.timestamp() + RETRY_SECONDS
            self.store.put_document(NS, day, state)
            if state.get('complete'):
                state['group_complete'] = self.deliver_group(state, current, refresh=True)
                self.store.put_document(NS, day, state)
                return
            items = self.due(current, refresh=True)
            app_id, audience, waiting = self.audience(items) if items else ('', {}, False)
            deliveries = state['deliveries']
            reserved = defaultdict(set)
            for receipt in deliveries.values():
                if receipt.get('sent') or receipt.get('attempted_at'):
                    reserved[receipt['recipient']].update(receipt['items'])
                else:
                    receipt['state'] = 'cancelled'
            for recipient, keys in audience.items():
                unsent = sorted(keys - reserved[recipient])
                for offset in range(0, len(unsent), 20):
                    selected = unsent[offset:offset + 20]
                    key = digest([day, app_id, recipient, selected])
                    receipt = deliveries.setdefault(key, {'recipient': recipient, 'items': selected,
                        'app_id': app_id, 'uuid': str(uuid.uuid5(uuid.NAMESPACE_URL, NS + key))})
                    if not receipt.get('attempted_at') and not receipt.get('sent'):
                        receipt['snapshot'] = {key: items[key] for key in selected}
                        receipt['message'] = self.message([items[key] for key in selected], current, recipient)
                        receipt['state'] = 'queued'
            self.store.put_document(NS, day, state)
            attempts = 0
            for receipt in deliveries.values():
                if receipt.get('sent') or receipt.get('state') == 'cancelled':
                    continue
                if self.closed or attempts >= 40:
                    break
                if self.clock().astimezone(ZONE).date().isoformat() != day:
                    break
                fresh = self.due(self.clock().astimezone(ZONE))
                current_app, eligible, _ = self.audience(fresh) if fresh else ('', {}, False)
                selected = set(receipt['items'])
                if (current_app != receipt['app_id'] or not selected <= eligible.get(receipt['recipient'], set())
                        or any(not _matches_snapshot(fresh.get(key), receipt['snapshot'][key]) for key in selected)):
                    receipt['state'] = 'waiting_verification' if receipt.get('attempted_at') else 'cancelled'
                    continue
                if receipt.get('attempted_at') and self.clock().timestamp() - receipt['attempted_at'] > DELIVERY_WINDOW:
                    receipt['state'] = 'delivery_uncertain'
                    continue
                prior_unconfirmed = bool(receipt.get('attempted_at'))
                receipt.setdefault('attempted_at', self.clock().timestamp())
                receipt['state'] = 'sending'
                self.store.put_document(NS, day, state)
                attempts += 1
                try:
                    ok, _, details = self.send(receipt['message'], [receipt['recipient']], message_uuid=receipt['uuid'])
                    receipt['sent'] = bool(ok)
                    receipt['state'] = 'sent' if ok else 'retrying'
                    for result in details or []:
                        if result.get('open_id') != receipt['recipient']:
                            continue
                        receipt.update({key: result[key] for key in ('message_id', 'sender_app_id', 'code') if key in result})
                        if not ok and not prior_unconfirmed and (
                                result.get('failure_kind') in {'bot_unavailable', 'not_sent', 'recipient_unavailable', 'blocked'}
                                or type(result.get('code')) is int and result['code'] != 0):
                            receipt.pop('attempted_at', None)
                except Exception as exc:
                    receipt['state'], receipt['error'] = 'delivery_uncertain', type(exc).__name__
                self.store.put_document(NS, day, state)
            sent = defaultdict(set)
            for receipt in deliveries.values():
                if receipt.get('sent'):
                    sent[receipt['recipient']].update(receipt['items'])
            final_items = self.due(self.clock().astimezone(ZONE))
            _, audience, waiting = self.audience(final_items) if final_items else ('', {}, False)
            state.update(complete=not waiting and all(keys <= sent[person] for person, keys in audience.items()),
                         checked_at=current.isoformat(), warning='主管、工程师或值班账号待核验' if waiting else '')
            self.store.put_document(NS, day, state)
            if self.send_group is None:
                return
            state['group_complete'] = self.deliver_group(state, self.clock().astimezone(ZONE))
            self.store.put_document(NS, day, state)
        except Exception as exc:
            LOG.warning('计划通告到期提醒等待重试，不影响通告业务: %s', type(exc).__name__)
        finally:
            self.lock.release()
