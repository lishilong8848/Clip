"""Check synchronized Zhihang change deadlines and send personal reminders."""

import datetime as dt
import hashlib
import logging
import re
import uuid
from collections import defaultdict

from upload_event_module.building_normalizer import extract_building_codes
from upload_event_module.services.service_registry import query_record_by_id

from .account_policy import categorize_position
from .portal_service import BUILDING_OPEN_ID_MAP, NOTICE_TYPE_CHANGE, WORK_TYPE_CHANGE
from .zhihang_data_sources import (
    CHANGE_ACTUAL_END, CHANGE_ACTUAL_START, _change_basic, _change_buildings, _date, _first, _text,
    identity, read_change_deadline_details,
)
from .zhihang_data_sync import BASE, CHANGE_REMINDER_SNAPSHOT, TZ, UPLOAD_BATCH_SIZE


LOG = logging.getLogger(__name__)
RECEIPTS = 'zhihang_change_deadline_reminders'
TERMINAL = ('关闭', '终止', '取消', '撤销', '作废', '实施成功', '实施失败', '已完成')


def effective_deadline(fields):
    delayed_end = _date(fields.get('计划延时结束时间')) or _date(fields.get('延迟结束时间'))
    return (delayed_end, True) if delayed_end else (_date(fields.get('计划结束时间')), False)


def save_verified_snapshot(sync, rows, record_ids, index, reference):
    if not index or set(index) != set(rows) or not record_ids:
        return
    with sync.lock:
        previous = sync.read(CHANGE_REMINDER_SNAPSHOT)
        previous_reference = _date(previous.get('reference'))
        if previous_reference and previous_reference > reference:
            return
        orders = {}
        for key, row in rows.items():
            end, _ = effective_deadline(row)
            record_id = record_ids[key]
            order = previous.get('orders', {}).get(key, {})
            observed = _date(order.get('delay_observed_at'))
            if (observed and observed > reference and order.get('record_id') == record_id
                    and order.get('order_id') == index[key]['order_id']):
                # A sync started before the live check can still publish the older plan.
                orders[key] = order
            elif end and end > reference:
                orders[key] = {**index[key], 'record_id': record_id, 'end': end.isoformat()}
        sync.save(CHANGE_REMINDER_SNAPSHOT, {'reference': reference.isoformat(), 'orders': orders})


def stage_for(end, current):
    seconds = (end - current).total_seconds()
    if 0 < seconds <= 600:
        return 10
    if 600 < seconds <= 1800:
        return 30
    return 0


def has_execution(fields, names=('实际开始时间', '实际结束时间')):
    return any(_text(fields.get(name)).casefold() not in {'', '-', '--', '—', '未填写', 'null', 'undefined'}
               for name in names)


def waiting_for_execution(fields):
    return not has_execution(fields) and not any(word in _first(fields, '状态') for word in TERMINAL)


def name_key(value):
    return ''.join(_text(value).split()).casefold()


def change_deadline_card(fields, submitter, buildings, end, stage, *, delayed=False, notice_open=False):
    start = _date(fields.get('计划开始时间'))
    escalating = stage == 10 or notice_open
    label = f'截止前{stage}分钟' + ('升级' if escalating else '提醒')
    deadline_label = '计划延时结束' if delayed else '计划结束'
    building_label = '、'.join('110站' if code == '110' else code + '楼' for code in buildings)
    order = f'工单：{_first(fields, "工单号")} · {_first(fields, "标题")[:200]}'
    order = re.sub(r'([\\`*_\[\]<>~])', r'\\\1', ' '.join(order.split()))
    schedule = '\n'.join([
        f'楼栋：{building_label or "待核对"}　提交人：{submitter or "待核对"}',
        f'计划开始：{start:%Y-%m-%d %H:%M}' if start else '计划开始：未填写',
    ])
    if notice_open:
        action = '关联变更通告仍在进行中。请立即核对现场，按实际情况发送结束通告。'
    else:
        action = ('实际开始和实际结束均未填写。请立即核对现场状态，按实际情况办理。' if escalating
                  else '实际开始和实际结束均未填写。请核对现场状态，按实际情况办理。')
    return {
        'schema': '2.0',
        'header': {'template': 'red' if escalating else 'orange',
                   'title': {'tag': 'plain_text', 'content': f'智航变更{"延时" if delayed else ""}{label}'}},
        'body': {'elements': [
            {'tag': 'markdown', 'text_size': 'heading', 'content': f'**{order}**'},
            {'tag': 'div', 'text': {'tag': 'plain_text', 'content': schedule}},
            {'tag': 'markdown', 'content': f'{deadline_label}：{end:%Y-%m-%d} **{end:%H:%M}** （北京时间）'},
            {'tag': 'hr'},
            {'tag': 'div', 'text': {'tag': 'plain_text', 'content': action}},
        ]},
    }


class ZhihangChangeDeadlines:
    def __init__(self, sync, portal_service, send_card, *, clock=None, read_details=None):
        self.sync = sync
        self.store = sync.store
        self.portal_service = portal_service
        self.send_card = send_card
        self.clock = clock or (lambda: dt.datetime.now(TZ))
        self.read_details = read_details or read_change_deadline_details

    def tick(self):
        cfg = self.sync.settings('change')
        if self.sync.closing.is_set() or not (cfg['enabled'] and cfg['confirmed']):
            return
        current = self.clock()
        due = []
        for key, order in self.sync.read(CHANGE_REMINDER_SNAPSHOT).get('orders', {}).items():
            end = _date(order.get('end'))
            if not end or not (stage := stage_for(end, current)):
                continue
            receipt_key, state = self.receipt(key, end, stage)
            if not state.get('complete'):
                due.append((key, order, end, stage, receipt_key, state))
        if not due:
            return

        table_id = self.sync.tasks['change'][2][0]
        client = self.sync.cloud(table_id)
        directory = None
        target_states = {}
        for offset in range(0, len(due), UPLOAD_BATCH_SIZE):
            batch = due[offset:offset + UPLOAD_BATCH_SIZE]
            record_ids = [item[1]['record_id'] for item in batch]
            remote = self.sync.read_upload_rows(client, record_ids)
            linked = self.store.zhihang_change_notice_targets(BASE, table_id, record_ids)
            eligible = [item for item in batch if (
                identity('change_basic', remote[item[1]['record_id']]) == item[0]
                and (item[1]['record_id'] in linked or waiting_for_execution(remote[item[1]['record_id']])))]
            if not eligible:
                continue
            details = self.read_details([item[1]['order_id'] for item in eligible])
            for key, order, scheduled_end, scheduled_stage, receipt_key, state in eligible:
                detail = details.get(order['order_id'])
                if not detail:
                    continue
                source_fields = _change_basic(detail, list_buildings=order.get('buildings', ''))
                fields = remote[order['record_id']]
                if not source_fields['工单号']:
                    source_fields['工单号'] = _first(fields, '工单号')  # Older detail responses omit the code.
                if identity('change_basic', source_fields) != key:
                    continue
                end, delayed = effective_deadline(source_fields)
                mirror_end, mirror_delayed = effective_deadline(fields)
                # 智航可能已经延时，而飞书仍保留上次同步的计划时间。
                if not end or (not delayed and (mirror_delayed or mirror_end != end or scheduled_end != end)):
                    continue
                if delayed and end != scheduled_end and not self.remember_delay(key, order, end):
                    continue
                stage = stage_for(end, self.clock())
                if not stage:
                    continue
                if (end, stage) != (scheduled_end, scheduled_stage):
                    receipt_key, state = self.receipt(key, end, stage)
                if state.get('complete'):
                    continue
                notice_status = self.linked_notice_status(linked.get(order['record_id'], ()), target_states)
                if notice_status in {'finished', 'unknown'}:
                    continue
                if notice_status == 'unlinked' and (not waiting_for_execution(source_fields) or has_execution(
                        detail, (*CHANGE_ACTUAL_START.split(), *CHANGE_ACTUAL_END.split()))):
                    continue
                submitter = source_fields['提交人'] or _first(fields, '提交人', '申请人') or order.get('submitter', '')
                buildings = (extract_building_codes(_change_buildings(detail))
                             or extract_building_codes(_change_buildings(fields))
                             or extract_building_codes(order.get('buildings'))
                             or extract_building_codes(_first(fields, '标题')))
                if directory is None:
                    directory = self.recipient_indexes()
                self.deliver(fields, submitter, buildings, directory, end, stage, receipt_key, state,
                             delayed=delayed, notice_open=notice_status == 'active')

    def receipt(self, key, end, stage):
        receipt_key = hashlib.sha256(f'{key}:{end.isoformat()}:{stage}'.encode()).hexdigest()
        return receipt_key, self.store.get_document(RECEIPTS, receipt_key) or {}

    def remember_delay(self, key, expected_order, end):
        with self.sync.lock:
            snapshot = self.sync.read(CHANGE_REMINDER_SNAPSHOT)
            orders = snapshot.get('orders', {})
            if orders.get(key) != expected_order:
                return False
            orders[key] = {**expected_order, 'end': end.isoformat(), 'delay_observed_at': self.clock().isoformat()}
            self.sync.save(CHANGE_REMINDER_SNAPSHOT, snapshot)
            return True

    def linked_notice_status(self, targets, cache):
        if not targets:
            return 'unlinked'
        for target in sorted(targets):
            if target not in cache:
                cache[target] = 'unknown'
                try:
                    ok, record = query_record_by_id(target, NOTICE_TYPE_CHANGE)
                    if ok and record.get('record_id') == target and isinstance(record.get('fields'), dict):
                        lifecycle = self.portal_service._target_record_lifecycle(
                            work_type=WORK_TYPE_CHANGE, notice_type=NOTICE_TYPE_CHANGE,
                            target_record={'record_id': target, 'display_fields': record['fields']})
                        if lifecycle['finished']:
                            cache[target] = 'finished'
                        elif lifecycle['active']:
                            cache[target] = 'active'
                except Exception as exc:
                    LOG.warning('智航变更关联通告状态暂不可核对: %s', type(exc).__name__)
            if cache[target] == 'active':
                return 'active'
        return 'unknown' if any(cache[target] == 'unknown' for target in targets) else 'finished'

    def recipient_indexes(self):
        submitters, supervisors = defaultdict(set), defaultdict(set)
        try:
            people = self.portal_service.get_permission_directory_people().get('items', [])
        except Exception as exc:
            LOG.warning('智航变更提醒人员目录暂不可用: %s', type(exc).__name__)
            people = []
        for person in people:
            open_id = str(person.get('open_id') or '').strip()
            if not person.get('selectable') or not open_id.startswith('ou_'):
                continue
            if name := name_key(person.get('name')):
                submitters[name].add(open_id)
            if categorize_position(person.get('position')) == 'supervisor':
                for scope in person.get('scopes') or ():
                    supervisors[scope].add(open_id)
        return submitters, supervisors

    def deliver(self, fields, submitter, buildings, directory, end, stage, key, state, *, delayed=False, notice_open=False):
        submitters, supervisors = directory
        targets = {BUILDING_OPEN_ID_MAP[scope] for scope in (*buildings, 'H') if BUILDING_OPEN_ID_MAP.get(scope)}
        for scope in buildings:
            targets.update(supervisors.get(scope, ()))
        matched = submitters.get(name_key(submitter), set())
        if len(matched) == 1:
            targets.update(matched)
        sent = state.setdefault('sent', {})
        if ('card' not in state or state.get('delayed', False) != delayed
                or state.get('notice_open', False) != notice_open):
            state['card'] = change_deadline_card(fields, submitter, buildings, end, stage,
                                                 delayed=delayed, notice_open=notice_open)
            state.update(delayed=delayed, notice_open=notice_open)
        self.store.put_document(RECEIPTS, key, state)
        for recipient in sorted(targets - sent.keys()):
            if self.sync.closing.is_set() or stage_for(end, self.clock()) != stage or not self.sync.settings('change')['enabled']:
                return
            message_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, f'{RECEIPTS}:{key}:{recipient}'))
            try:
                ok, _, details = self.send_card(state['card'], [recipient], message_uuid=message_uuid)
            except Exception as exc:
                LOG.warning('智航变更截止提醒回执未确认: %s', type(exc).__name__)
                continue
            if ok:
                receipt = next((entry for entry in details or [] if entry.get('open_id') == recipient), {})
                sent[recipient] = str(receipt.get('message_id') or '')
                self.store.put_document(RECEIPTS, key, state)
        state['complete'] = bool(buildings and all(supervisors.get(scope) for scope in buildings)
                                 and len(matched) == 1 and targets <= sent.keys())
        self.store.put_document(RECEIPTS, key, state)
