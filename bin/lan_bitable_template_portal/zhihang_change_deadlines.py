"""Check synchronized Zhihang change deadlines and send personal reminders."""

import datetime as dt
import hashlib
import logging
import re
import uuid
from collections import defaultdict

from upload_event_module.building_normalizer import extract_building_codes

from .account_policy import categorize_position
from .portal_service import BUILDING_OPEN_ID_MAP
from .zhihang_data_sources import (
    CHANGE_ACTUAL_END, CHANGE_ACTUAL_START, _change_basic, _change_buildings, _date, _first, _text,
    identity, read_change_deadline_details,
)
from .zhihang_data_sync import CHANGE_REMINDER_SNAPSHOT, TZ, UPLOAD_BATCH_SIZE


LOG = logging.getLogger(__name__)
RECEIPTS = 'zhihang_change_deadline_reminders'
TERMINAL = ('关闭', '终止', '取消', '撤销', '作废', '实施成功', '实施失败', '已完成')


def save_verified_snapshot(sync, rows, record_ids, index, reference):
    if not index or set(index) != set(rows) or not record_ids:
        return
    previous = _date(sync.read(CHANGE_REMINDER_SNAPSHOT).get('reference'))
    if previous and previous > reference:
        return
    orders = {}
    for key, row in rows.items():
        end = _date(row.get('计划结束时间'))
        if end and end > reference:
            orders[key] = {**index[key], 'record_id': record_ids[key], 'end': end.isoformat()}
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


def name_key(value):
    return ''.join(_text(value).split()).casefold()


def change_deadline_card(fields, submitter, buildings, end, stage):
    start = _date(fields.get('计划开始时间'))
    escalating = stage == 10
    label = '截止前10分钟升级' if escalating else '截止前30分钟提醒'
    building_label = '、'.join('110站' if code == '110' else code + '楼' for code in buildings)
    order = f'工单：{_first(fields, "工单号")} · {_first(fields, "标题")[:200]}'
    order = re.sub(r'([\\`*_\[\]<>~])', r'\\\1', ' '.join(order.split()))
    schedule = '\n'.join([
        f'楼栋：{building_label or "待核对"}　提交人：{submitter or "待核对"}',
        f'计划开始：{start:%Y-%m-%d %H:%M}' if start else '计划开始：未填写',
    ])
    action = ('实际开始和实际结束均未填写。请立即核对现场状态，按实际情况办理。' if escalating
              else '实际开始和实际结束均未填写。请核对现场状态，按实际情况办理。')
    return {
        'schema': '2.0',
        'header': {'template': 'red' if escalating else 'orange',
                   'title': {'tag': 'plain_text', 'content': f'智航变更{label}'}},
        'body': {'elements': [
            {'tag': 'markdown', 'text_size': 'heading', 'content': f'**{order}**'},
            {'tag': 'div', 'text': {'tag': 'plain_text', 'content': schedule}},
            {'tag': 'markdown', 'content': f'计划结束：{end:%Y-%m-%d} **{end:%H:%M}** （北京时间）'},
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
            receipt_key = hashlib.sha256(f'{key}:{end.isoformat()}:{stage}'.encode()).hexdigest()
            state = self.store.get_document(RECEIPTS, receipt_key) or {}
            if not state.get('complete'):
                due.append((key, order, end, stage, receipt_key, state))
        if not due:
            return

        client = self.sync.cloud(self.sync.tasks['change'][2][0])
        directory = None
        for offset in range(0, len(due), UPLOAD_BATCH_SIZE):
            batch = due[offset:offset + UPLOAD_BATCH_SIZE]
            remote = self.sync.read_upload_rows(client, [item[1]['record_id'] for item in batch])
            eligible = [item for item in batch if self.matches_open_order(remote[item[1]['record_id']], item[0], item[2])]
            if not eligible:
                continue
            details = self.read_details([item[1]['order_id'] for item in eligible])
            for key, order, end, stage, receipt_key, state in eligible:
                detail = details.get(order['order_id'])
                if (not detail or stage_for(end, self.clock()) != stage
                        or has_execution(detail, (*CHANGE_ACTUAL_START.split(), *CHANGE_ACTUAL_END.split()))):
                    continue
                source_fields = _change_basic(detail, list_buildings=order.get('buildings', ''))
                fields = remote[order['record_id']]
                if not source_fields['工单号']:
                    source_fields['工单号'] = _first(fields, '工单号')  # Older detail responses omit the code.
                if not self.matches_open_order(source_fields, key, end):
                    continue
                submitter = source_fields['提交人'] or _first(fields, '提交人', '申请人') or order.get('submitter', '')
                buildings = (extract_building_codes(_change_buildings(detail))
                             or extract_building_codes(_change_buildings(fields))
                             or extract_building_codes(order.get('buildings'))
                             or extract_building_codes(_first(fields, '标题')))
                if directory is None:
                    directory = self.recipient_indexes()
                self.deliver(fields, submitter, buildings, directory, end, stage, receipt_key, state)

    @staticmethod
    def matches_open_order(fields, key, end):
        return (identity('change_basic', fields) == key and _date(fields.get('计划结束时间')) == end
                and not has_execution(fields) and not any(word in _first(fields, '状态') for word in TERMINAL))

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

    def deliver(self, fields, submitter, buildings, directory, end, stage, key, state):
        submitters, supervisors = directory
        targets = {BUILDING_OPEN_ID_MAP[scope] for scope in (*buildings, 'H') if BUILDING_OPEN_ID_MAP.get(scope)}
        for scope in buildings:
            targets.update(supervisors.get(scope, ()))
        matched = submitters.get(name_key(submitter), set())
        if len(matched) == 1:
            targets.update(matched)
        sent = state.setdefault('sent', {})
        if 'card' not in state:
            state['card'] = change_deadline_card(fields, submitter, buildings, end, stage)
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
