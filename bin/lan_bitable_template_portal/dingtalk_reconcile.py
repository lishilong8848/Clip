"""Project uniquely matched, trusted group messages through existing notice workflows."""
import hashlib
import json
import logging
import io
from pathlib import Path
import re
import tempfile
import time
import unicodedata

from upload_event_module.config import ALI_CONFIRMATION_FIELDS, get_field_config
from upload_event_module.services.ali_confirmation import requires_ali_confirmation
from upload_event_module.services.service_registry import (
    query_record_by_id, update_bitable_record_fields, upload_media_to_feishu,
)
from .dingtalk_connector import timestamp, formatted
from .dingtalk_inbox import NS, RECALLS, digest, allowed, is_publisher, version, source_allowed, ignored
from .notice_history import NAMESPACE, ledger_timestamp
from .portal_service import external_real_write_guard
from .workbench_lite import NOTICE_TYPE_BY_WORK_TYPE

WORK = {v: k for k, v in NOTICE_TYPE_BY_WORK_TYPE.items()} | {'事件通告':'event','下电通告':'power','上下电通告':'power','检修通告':'repair'}
ACTIONS = {'开始': 'start', '新增':'start', '新建': 'start', '首报': 'start', '更新': 'update', '结束': 'end'}
HEADER = re.compile(r'^【([^】]+)】\s*状态\s*[：:]\s*(开始|新增|新建|首报|更新|结束)(?=\s|【|$)')
NAME = re.compile(r'【(?:名称|标题)】\s*[：:]?\s*([^\n【]+)')
RECEIPTS = 'dingtalk_message_receipts'
LOG = logging.getLogger(__name__)


def normalized(text):
    return re.sub(r'\s+', '', unicodedata.normalize('NFKC', str(text or '')))


def body_text(text):
    # DingTalk can replace trailing mention names with opaque IDs in quotedMessage.
    return re.sub(r'(?:\s*@[\w.\-]{1,96})+\s*$', '', str(text or '')).strip()


def notice(text):
    body = body_text(text)
    header = HEADER.match(body)
    title = NAME.search(body)
    if (not header or header[1] not in WORK or not title or len(body) < 35 or len(body) > 15000
            or len(NAME.findall(body)) != 1 or len(re.findall(r'】\s*状态\s*[：:]',body)) != 1):
        return None
    return WORK[header[1]], ACTIONS[header[2]], normalized(body)


PERMISSION_REPLY = re.compile(r'(?:@(\S+)\s+)?(?:可以操作|同意操作|允许操作|可以执行|同意执行)[。.!！]?')


def approval(reply, original, rule):
    """Check the quoted message and account IDs before resolving live group membership."""
    quote = reply.get('quotedMessage') or {}
    sender = reply.get('senderId')
    if (not rule.get('approval') or not isinstance(sender, str) or not sender or sender != sender.strip()
            or not original or ignored(original) or not is_publisher(rule, original.get('senderId'))
            or sender == original['senderId']
            or (rule.get('allApprovers') is not True and sender not in rule.get('approvers', ()))
            or reply.get('messageType') not in ('reply','text') or reply.get('_edits') or original.get('_edits')
            or original.get('messageType') not in ('text','richText')
            or not original.get('messageId') or not original.get('conversationId')
            or not timestamp(original.get('createTime'))
            or not (quote.get('conversationId') == original.get('conversationId') == reply.get('conversationId'))
            or quote.get('messageId') != original.get('messageId')
            or quote.get('createTime') != original.get('createTime')
            or quote.get('sender') != original.get('sender')
            or (quote.get('senderId') and quote['senderId'] != original['senderId'])
            or normalized(body_text(quote.get('text'))) != normalized(body_text(original.get('text')))
            or not 0 <= timestamp(reply['createTime']) - timestamp(original['createTime']) < 86400):
        return False
    text = PERMISSION_REPLY.fullmatch(str(reply.get('text') or '').strip())
    return bool(text and (not text[1] or text[1] == original.get('sender')))


def evidence(original, reply):
    # A labelled audit receipt, never presented as a screenshot from a real client.
    from PIL import Image, ImageDraw, ImageFont
    font = next((p for p in ('C:/Windows/Fonts/msyh.ttc', 'C:/Windows/Fonts/simhei.ttf',
                             '/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc') if Path(p).exists()), None)
    if not font:
        raise ValueError('缺少中文字体')
    normal = ImageFont.truetype(font, 28)
    lines = ['钉钉引用回复核验凭证', '由灯塔根据原始消息生成 · 非客户端截图', '']
    for label, msg in (('原通告', original), ('审批回复', reply)):
        lines += [label + '    ' + msg['createTime'], str(msg.get('sender', '')), msg['messageId']]
        for line in msg['text'].splitlines():
            lines.extend(line[i:i+34] for i in range(0, len(line), 34))
        lines.append('')
    if len(lines) > 120:
        raise ValueError('消息过长，请人工核对')
    image = Image.new('RGB', (1080, 66 + 43 * len(lines)), 'white')
    draw = ImageDraw.Draw(image)
    for i, line in enumerate(lines):
        if normal.getlength(line) > 1000:
            raise ValueError('原文过宽，请人工核对')
        draw.text((40, 22 + 43*i), line, font=normal, fill='#1754a0' if i in (0, 1, 3) else '#182c40')
    result = io.BytesIO()
    image.save(result, 'PNG')
    return result.getvalue()


def field_name(work, action):
    f = get_field_config(NOTICE_TYPE_BY_WORK_TYPE.get(work, '事件通告'))
    return {'start': f.get('actual_start') or f.get('response_time' if work == 'event' else 'start_time'),
            'end': f.get('actual_end') or f.get('end_time'),
            'update': f.get('progress_update' if work == 'event' else 'update_time')}.get(action)


def candidates(store, since):
    from .event_notice_delivery import NS as EVENTS, OPS
    from .qt_event_delivery import OPERATIONS as QT_OPS, EVENTS as QT_EVENTS
    found = {}
    def add(text, target, created, op, baseline=None, sent=None):
        key = notice(text)
        if not key or not re.fullmatch(r'rec[a-zA-Z0-9]+', target or '') or not created:
            return
        field = field_name(*key[:2])
        row = {'record': target, 'work': key[0], 'action': key[1], 'op': op, 'created': created,
               'field': field, 'baseline': (baseline or {}).get(field), 'sent': sent,
               'title': NAME.search(text)[1].strip().rstrip('；;')}
        found.setdefault(key, {})[op] = row

    for op in store.list_notice_remote_operations(status='completed', limit=1000, newest_first=True, updated_since=since):
        if max(op['created_at'],op.get('updated_at',0)) < since:
            continue
        result, request = op['result'], op['request']
        if result.get('dingtalk_delivery_state') == 'superseded' or result.get('robot_delivery_state') == 'superseded':
            continue
        payload = result.get('robot_payload') or {}
        text = payload.get('text') or request.get('text') or (request.get('patch') or {}).get('text')
        key = notice(text)
        if not key or request.get('work_type') not in (None, '', key[0]):
            continue
        action = request.get('action') or op['operation_type']
        if action not in (key[1], 'upload', 'qt_upload', 'qt_update', 'qt_end'):
            continue
        add(text, op['target_record_id'] or result.get('record_id'), op['created_at'], op['operation_id'],
            result.get('written_fields') or result.get('create_fields'), result.get('dingtalk_first_sent_at'))
    events = {x['payload'].get('event_id'): x['payload'].get('target_record_id')
              for x in store.list_documents(EVENTS) if x['payload'].get('state') != 'deleted'}
    for item in store.list_documents(OPS) if events else ():
        op = item['payload']
        intent = op.get('intent') or {}
        if op.get('state') == 'sent' and op.get('created_at', 0) >= since:
            receipts = [r['sent_at'] for k,r in op.get('receipts',{}).items()
                        if k.startswith('dingtalk:') and r.get('state')=='sent' and r.get('sent_at')]
            add(intent.get('text'), events.get(intent.get('event_id')), op['created_at'], op['operation_id'],
                sent=min(receipts,default=None))
    for item in store.list_documents(QT_OPS):
        op = item['payload']
        if op.get('updated_at',0) < since or op.get('archive_state') != 'synced':
            continue
        event = store.get_document(QT_EVENTS,op.get('event_id')) or {}
        text = (op.get('robot_payload') or {}).get('text') or ((op.get('command') or {}).get('data_dict') or {}).get('text')
        if not event.get('deleted') and event.get('state') != 'deleted':
            add(text,event.get('target_record_id'),op['updated_at'],op['operation_id'])
    return found


def unique(index, msg):
    items = index.get(notice(msg.get('text')), {})
    sent = timestamp(msg['createTime'])
    # Delayed dispatch is eligible only with a recorded DingTalk receipt at that second.
    hits = [r for r in items.values() if abs(r['created'] - sent) < 86400 or sent and int(r.get('sent') or 0)==sent]
    return hits[0] if len(hits) == 1 else None


def end_conflict(store, work, target, sent):
    """Do not replay a closed, reverted or still-pending end from a second channel."""
    if work == 'event':
        from .event_notice_delivery import pending_end_rollback
        if pending_end_rollback(store,target):
            return 'review'
    for undo in store.list_notice_undo_actions(status='undone', include_expired=True,
                                                created_after=sent-7*86400, limit=1000):
        if (target in (undo.get('target_record_id'),undo.get('restored_target_record_id'))
                and undo.get('action_type') in ('end','qt_end','delete')
                and (undo.get('applied_at') or undo.get('updated_at') or 0) >= sent):
            return 'review'
    for op in store.list_notice_remote_operations_for_target(target):
        if op.get('operation_type') not in ('end','qt_end'):
            continue
        if op.get('status') in ('intent','executing','verified','remote_written'):
            return 'pending'
        result = op.get('result') or {}
        if (op.get('status') == 'superseded' or 'superseded' in
                (result.get('dingtalk_delivery_state'),result.get('robot_delivery_state'))):
            if (op.get('updated_at') or op.get('created_at',0)) >= sent:
                return 'review'
    return ''


def read_photo(content, mime):
    from openclaw_service.assistant.lighthouse_document_tools import run_local
    with tempfile.TemporaryDirectory() as tmp:
        file = Path(tmp) / ('photo.' + mime.split('/')[-1])
        file.write_bytes(content)
        data = run_local('ocr', {'path': str(file), 'page': 1, 'sha256': hashlib.sha256(content).hexdigest()})
        return normalized(data.get('text'))


class Reconcile:
    def __init__(self, inbox, cfg, cid):
        self.inbox, self.cfg, self.cid = inbox, cfg, cid
        self.runtime, self.store = inbox.runtime, inbox.store
        self.profile, self.owner = cfg['profile'], cfg['owner']
        self.session = {'user': {'open_id': self.owner}}
        self.rule = cfg['accounts'][self.profile][cid]
        self.room = digest(self.profile, cid)
        self.timeline = inbox.controller._ding_timeline_manager()
        self._human_members = None

    def guard(self, work=None):
        guard = external_real_write_guard()
        if (self.inbox.stop.is_set() or self.inbox.config() != self.cfg or not allowed(self.runtime, self.owner)
                or guard.get('mock_external') or not guard.get('real_write_allowed')):
            raise ValueError('写入权限或配置已变化')
        if work and work not in self.runtime.auth_manager.account_profile(self.owner).get('modules',[]):
            raise ValueError('该通告办理权限已变化')
        if not work:
            self.timeline._write_access(self.session)

    def correct_update(self, hit, sent, *, historical=False):
        # Progress history is a list of timestamps, not one datetime to overwrite.
        from upload_event_module.services.handlers.base import notice_field_text
        from .dingtalk_match import progress_times, replace_progress
        target, work, field = hit['record'], hit['work'], hit['field']
        kind = NOTICE_TYPE_BY_WORK_TYPE.get(work, '事件通告')
        lock, owner, error = self.runtime._acquire_event_operation_lock(
            {'work_type':work,'notice_type':kind,'target_record_id':target},
            action_type='ding_update_time',target_record_id=target)
        if error:
            raise ValueError('目标正在办理')
        try:
            def read():
                ok, record = query_record_by_id(target,kind)
                if not ok or not isinstance(record,dict) or record.get('record_id') != target:
                    raise ValueError('未读取到正确的目标记录')
                return notice_field_text(record['fields'].get(field))
            original = read()
            times = [ledger_timestamp(self.runtime.service,line) for line in progress_times(original)]
            if sent*1000 in times:
                return True
            expected = notice_field_text(hit['baseline'])
            if expected and expected != original:
                return False
            candidates = [i for i,stamp in enumerate(times) if stamp and any(
                abs(stamp/1000 - value) < 61 for value in (hit['created'], hit.get('sent')) if value)]
            if len(candidates) != 1:
                return False
            if historical:
                slot = digest(work,target,'update',candidates[0])
                if self.store.get_document('ding_manual_binding','slot:'+slot):
                    return False
                # Without a local operation only refine the seconds of a unique matching minute.
                if hit['op'].startswith('backfill:') and times[candidates[0]]//60000 != sent//60:
                    return False
            updated = replace_progress(original,candidates[0],sent)
            self.guard()
            ok,_ = update_bitable_record_fields(target,kind,{field:updated})
            if not ok or read()!=updated:
                raise ValueError('更新记录尚未回读')
            self.runtime.clear_payload_cache()
            return True
        finally:
            self.runtime._release_event_operation_lock(lock,owner)

    def correct(self, hit, msg, *, historical=False):
        work, target, name = hit['work'], hit['record'], hit['field']
        key = 'time:' + digest(work, target, hit['op'])
        sent = timestamp(msg['createTime'])
        if not sent:
            return 'review'
        if not name:
            if work=='event' or hit['action']!='update' or field_name(work,'update'):
                return 'review'
            from .dingtalk_import import parse, read, in_notice_window
            item = parse(self.runtime.service,msg)
            if not item or item['work']!=work or item['action']!='update':
                return 'review'
            self.guard(work)
            values = read(self,item,target)
            closed = self.runtime.service._target_status_is_finished(values.get(item['mapping']['status']))
            if not in_notice_window(self.runtime.service,item,values,closed=closed):
                return 'review'
            if closed:
                conflict = end_conflict(self.store,work,target,sent)
                if conflict:
                    return conflict
                hit['closed']=True
            return 'bound'
        if work == 'maintenance' and hit['action'] == 'start':
            prior_start = (self.store.get_document(RECEIPTS,'record:'+work+':'+target) or {}).get('start')
            if prior_start and prior_start != sent:
                return 'review'
        if hit['action']=='end':
            conflict=end_conflict(self.store,work,target,sent)
            if conflict:
                return conflict
            prior_end=(self.store.get_document(RECEIPTS,'record:'+work+':'+target) or {}).get('end')
            if prior_end and prior_end!=sent:
                return 'review'
        old = self.store.get_document(RECEIPTS, key)
        if old and old.get('verified'):
            return 'synced' if old['sent'] == sent else 'review'
        self.guard()
        op_id = 'ding_' + digest(work, target, hit['op'], sent)
        prior = self.store.get_document(NAMESPACE, 'operation:' + op_id)
        if prior:
            result = self.timeline.retry(self.session, op_id)
            if result['status'] != 'completed':
                raise ValueError('关联记录待核验')
        elif hit['action']=='update' and name:
            if not self.correct_update(hit,sent,historical=historical):
                return 'review'
        elif name:
            if work == 'maintenance' and hit['action'] in ('start','end'):
                from .dingtalk_import import link_maintenance_plan
                if not link_maintenance_plan(self, target, msg, hit['action']):
                    return 'review'
            info = self.timeline.detail(self.session, work_type=work, record_id=target)
            field = next((f for f in info['groups'][0]['fields'] if f['name'] == name), None)
            if not field or field.get('relation_blocked') or info.get('warnings'):
                return 'review'
            current = field['value']
            desired = sent * 1000
            if current != desired or any(x['value'] != desired for x in field.get('linked_times', [])):
                if not info['editable'] or not field['editable']:
                    return 'review'
                pointer = self.store.get_document(NAMESPACE, 'record:' + work + ':' + target) or {}
                previous = self.store.get_document(NAMESPACE, 'operation:' + pointer.get('operation_id', '')) or {}
                if (not previous.get('operation_id', '').startswith('ding_')
                        and any(name in s.get('fields', {}) for s in previous.get('steps', []) if s['key']=='target')):
                    return 'review'
                baseline = ledger_timestamp(self.runtime.service, hit['baseline'])
                known = {baseline, int((hit.get('sent') or 0)*1000)}
                if current and current != desired and current not in known and (baseline or abs(current - hit['created']*1000) > 120000):
                    return 'review'
                self.guard()
                result = self.timeline.save(self.session, {'record_id': target, 'work_type': work,
                    'scope': 'ALL', 'operation_id': op_id, 'expected_revision': info['revision'],
                    'reason': '钉钉群原消息核验 ' + msg['messageId'],
                    'changes': {'target': {field['id']: desired}}}, sync_actual=True)
                if result['status'] != 'completed':
                    raise ValueError('等待台账回读')
        summary_key = 'record:' + work + ':' + target
        summary = self.store.get_document(RECEIPTS, summary_key) or {}
        action = hit['action']
        summary[action] = (max if action == 'update' else min)(sent, summary.get(action, sent))
        self.store.put_documents(RECEIPTS, {key: {'work': work, 'target': target, 'action': action,
            'sent': sent, 'source': self.room, 'message': msg['messageId'], 'verified': True}, summary_key: summary})
        return 'synced'

    def approve(self, hit, parent, reply):
        work, target = hit['work'], hit['record']
        if (not approval(reply, parent, self.rule) or not self.accepts(parent, work)
                or not self.accepts(reply, work)):
            return 'review'
        kind = NOTICE_TYPE_BY_WORK_TYPE[work]
        if hit['action'] not in ('start', 'update') or not requires_ali_confirmation(kind, {'text': parent['text']}):
            return 'review'
        self.guard(work)
        # Resolve actual human members only for a matching permit, once per group and poll.
        if self._human_members is None:
            members = self.inbox.connector.members(self.profile, self.cid)
            bots = {m['id'] for m in members if m.get('bot')}
            self._human_members = {m['id'] for m in members if not m.get('bot')} - bots
        if reply['senderId'] not in self._human_members:
            return 'review'
        _, fields = self.runtime._query_active_change_confirmation_record(target, work_type=work)
        if not requires_ali_confirmation(kind, fields):
            return 'review'
        if self.runtime._change_confirmation_checked(fields.get(ALI_CONFIRMATION_FIELDS['h_confirmation'])):
            return 'confirmed'
        if normalized(fields.get(get_field_config(kind)['title'])) != normalized(hit['title']):
            return 'review'
        file_key = 'proof:' + digest(work, target, self.room, reply['messageId'])
        saved = self.store.get_document(NS, file_key) or {}
        if not saved:
            if fields.get(ALI_CONFIRMATION_FIELDS['ali_confirmation_snapshot']):
                return 'review'
            content = evidence(parent, reply)
            local = self.runtime.local_notice_images().save(identity=work + ':' + target, kind='ali',
                content=content, file_name='钉钉原文核验凭证.png', mime_type='image/png',
                owner_open_id=self.owner, work_type=work, target_record_id=target)
            saved = {'local': local['local_image_id'], 'source': self.room, 'message': parent['messageId'],
                     'reply': reply['messageId'], 'approver': reply['senderId']}
            self.store.put_document(NS, file_key, saved)
        self.guard(work)
        task = self.runtime.upload_change_confirmation_screenshot(target, upload_id='', local_image_id=saved['local'],
            work_type=work, actor_open_id=self.owner, actor_name='钉钉引用回复核验', allowed_scopes=None, privileged=True,
            ding_proof_id=file_key)
        if not task.get('screenshot_fingerprint') or task.get('screenshot_count') != 1:
            return 'review'
        self.guard(work)
        self.runtime.confirm_change_confirmation(target, actor_open_id=self.owner, actor_name='钉钉引用回复核验',
            expected_fingerprint=task['screenshot_fingerprint'], expected_work_type=work)
        return 'confirmed'

    def photo(self, msg, hits):
        # A photograph alone never grants permission or changes a notice's lifecycle.
        refs = self.inbox.connector.images(msg)
        quote = msg.get('quotedMessage') or {}
        if quote and quote.get('conversationId') != self.cid:
            return 'review'
        if len(refs) < 1:
            return 'review'
        matches = [h for m,h in hits if m['senderId'] == msg['senderId']
                   and timestamp(m['createTime']) <= timestamp(msg['createTime'])
                   and (not quote or quote.get('messageId') == m['messageId'])]
        if not matches:
            return 'review'
        content, mime = self.inbox.connector.photo(self.profile, msg)
        key = 'photo:' + hashlib.sha256(content).hexdigest()
        prior = self.store.get_document(NS, key) or {}
        if not quote:
            text = read_photo(content, mime)
            if re.search('交接班|交班人员|接班人员|值班手机|可以操作|阿里确认', text):
                return 'review'
            matches = [h for h in matches if len(normalized(h['title'])) >= 8 and normalized(h['title']) in text]
        if len({(h['work'], h['record']) for h in matches}) != 1:
            return 'review'
        hit = matches[0]
        work, target = hit['work'], hit['record']
        kind = NOTICE_TYPE_BY_WORK_TYPE[work]
        conf = get_field_config(kind)
        field = conf.get('site_images') or conf.get('operation_photos')
        if not field or prior and prior['target'] != target:
            return 'review'
        self.guard(work)
        lock, token, error = self.runtime._acquire_event_operation_lock(
            {'work_type': work, 'notice_type': kind, 'target_record_id': target},
            action_type='site_photo_ding', target_record_id=target)
        if error:
            raise ValueError('通告正在办理')
        try:
            def existing():
                ok, record = query_record_by_id(target, kind)
                if not ok or not isinstance(record, dict) or record.get('record_id') != target:
                    raise ValueError('记录已变化')
                values = record['fields']
                if normalized(values.get(conf['title'])) != normalized(hit['title']):
                    raise ValueError('标题已变化')
                return [item['file_token'] for item in values.get(field) or []]
            current = existing()
            if not prior:
                self.guard(work)
                ok, file = upload_media_to_feishu(content, file_name='钉钉现场照片.' + mime.split('/')[-1])
                if not ok or not file:
                    raise ValueError('未确认上传')
                prior = {'target': target, 'token': file, 'mid': msg['messageId']}
                self.store.put_document(NS, key, prior)
            file = prior['token']
            if file not in current:
                if prior.get('done'):
                    return 'review'
                current = existing()
                if file not in current:
                    self.guard(work)
                    ok, _ = update_bitable_record_fields(target, kind, {field: [{'file_token': v} for v in current + [file]]})
                    if not ok or not set(current + [file]) <= set(existing()):
                        raise ValueError('等待照片回读')
            self.store.put_document(NS, key, {**prior, 'done': True})
            self.runtime.clear_payload_cache()
            return 'photo'
        finally:
            self.runtime._release_event_operation_lock(lock, token)

    def accepts(self, msg, work):
        from .dingtalk_ea118 import reserved
        return (not reserved(msg) and msg.get('conversationId') == self.cid
                and source_allowed(self.cfg,self.cid,work,timestamp(msg.get('createTime')))
                and not self.store.get_document(RECALLS,digest(self.room,msg['messageId'])))

    def _time_proof(self, msg):
        return digest(self.rule, self.owner, self.cfg.get('enabled_at', {}).get(self.room),
                      msg.get('senderId'), msg.get('createTime'), version(msg))

    def queue_times(self, rows):
        from .dingtalk_duplicates import STARTS
        enabled = self.cfg.get('enabled_at', {}).get(self.room, 0)
        jobs = [(m['messageId'], self._time_proof(m)) for m in rows
                if self.rule.get('time') and m.get('conversationId') == self.cid
                and is_publisher(self.rule, m.get('senderId')) and m.get('messageType') in ('text','richText')
                and timestamp(m['createTime']) >= enabled and (parsed := notice(m.get('text')))
                and self.accepts(m,parsed[0]) and not self.store.get_document(STARTS,digest(self.room,m['messageId']))]
        if jobs:
            self.inbox.archive.queue_times(self.room, jobs)

    def _correct_history(self, msg, index, cache):
        from .dingtalk_duplicates import STARTS
        from .dingtalk_import import BIND, historical_target
        from .dingtalk_events import LINKS
        mid = msg['messageId']
        key = digest(self.room, mid)
        parsed = notice(msg.get('text'))
        if self.store.get_document(STARTS,key):
            return 'review'
        if (not parsed or msg.get('_edits')
                or not is_publisher(self.rule, msg.get('senderId'))):
            return 'review'
        work, action = parsed[:2]
        if not self.accepts(msg,work):
            return 'review'
        manual = self.store.get_document('ding_manual_binding', key)
        if manual:
            same = manual.get('version') == digest(version(msg),timestamp(msg['createTime']),msg['senderId'])
            return 'synced' if same and manual.get('done') else 'review'
        bound = self.store.get_document(BIND,key)
        exact = unique(index,msg)
        if index.get(parsed) and not exact and not bound:
            return 'review'
        if bound and exact and bound['record'] != exact['record']:
            return 'review'
        self.guard()
        self.timeline._user(self.session,work)
        hit = bound or exact or historical_target(self,msg,parsed,cache)
        if not hit or hit.get('work') != work or hit.get('action') != action or hit.get('field') != field_name(work,action):
            return 'review'
        if work == 'event':
            link = self.store.get_document(LINKS,key)
            if link and (link.get('sender') != msg['senderId'] or link.get('op') != hit['op']):
                return 'review'
        if action != 'update':
            slot = digest(work,hit['record'],action,-1)
            taken = self.store.get_document('ding_manual_binding','slot:'+slot)
            known = self.store.get_document(RECEIPTS,'record:'+work+':'+hit['record']) or {}
            if (taken and taken.get('key') != key) or known.get(action) not in (None,timestamp(msg['createTime'])):
                return 'review'
        result = self.correct(hit,msg,historical=True)
        if result in ('synced','bound') and not bound:
            self.store.put_document(BIND,key,{**hit,'done':True})
        return result

    def _closed_proof(self, msg, parsed, index, cache):
        """Read-only confirmation. A missing active card is never a completion receipt."""
        from .dingtalk_import import BIND, parse, resolve, read, in_notice_window, existing_event
        from .dingtalk_duplicates import STARTS
        from .dingtalk_match import progress_times
        from upload_event_module.services.handlers.base import notice_field_text

        work, action = parsed[:2]
        key = digest(self.room,msg['messageId'])
        manual = self.store.get_document('ding_manual_binding',key)
        bound = self.store.get_document(BIND,key)
        if manual or self.store.get_document(STARTS,key) or (bound and (bound.get('personal_job') or bound.get('expected_patch') or bound.get('import_applied'))):
            return 'review'
        service=self.runtime.service
        sent=timestamp(msg['createTime'])
        title=NAME.search(msg['text'])[1].strip().rstrip('；;')
        if work=='event':
            from .dingtalk_events import DingEvents, LINKS, local_level
            events=DingEvents(self)
            meta=events.parse(msg)
            if not self.rule.get('time') or local_level(meta.get('level')) or self.store.get_document(LINKS,key):
                return 'review'
            match=existing_event(self,meta,cache)
            if not match:
                return 'review'
            target,fields=match
            if any(row.get('state')!='ended' or row.get('target_record_id')!=target
                   for row in events.matches(meta)):
                return 'review'
            start=ledger_timestamp(service,fields.get(field_name(work,'start')))
            end=ledger_timestamp(service,fields.get(field_name(work,'end')))
            if not start or not end or not start<=sent*1000<=end:
                return 'review'
        else:
            item = parse(service,msg)
            if not item:
                return 'review'
            target = resolve(self,item,cache=cache,closed_only=True)
            if not target:
                return 'review'
            fields=read(self,item,target)
            if (not service._target_status_is_finished(fields.get(item['mapping']['status']))
                    or not in_notice_window(service,item,fields,closed=True)):
                return 'review'
        if not target or (bound and (bound.get('record'),bound.get('work'),bound.get('action'))!=(target,work,action)):
            return 'review'
        if any(hit['record']!=target for hit in index.get(parsed,{}).values()):
            return 'review'
        conflict=end_conflict(self.store,work,target,sent)
        if conflict:
            return conflict
        name=field_name(work,action)
        if action=='update':
            if name and sent*1000 not in [ledger_timestamp(service,t) for t in progress_times(notice_field_text(fields.get(name)))]:
                return 'review'
        else:
            if not name or ledger_timestamp(service,fields.get(name))!=sent*1000:
                return 'review'
            slot = digest(work,target,action,-1)
            known = self.store.get_document(RECEIPTS,'record:'+work+':'+target) or {}
            if self.store.get_document('ding_manual_binding','slot:'+slot) or known.get(action) not in (None,sent):
                return 'review'
            if self.rule.get('time'):
                info=self.timeline.detail(self.session,work_type=work,record_id=target)
                field=next((f for f in info['groups'][0]['fields'] if f['name']==name),None)
                if (not field or field.get('relation_blocked') or info.get('warnings') or field['value']!=sent*1000
                        or any(x['value']!=sent*1000 for x in field.get('linked_times',[]))):
                    return 'review'
        if not self.accepts(msg,work) or self.inbox.config()!=self.cfg:
            return 'review'
        if not bound:
            hit = {'work':work,'record':target,'action':action,'field':name,'created':sent,'title':title,
                   'op':'backfill:'+digest(work,target,action,sent),'done':True,'closed':True}
            self.store.put_documents(BIND,{key:hit},only_missing=True)
            if self.store.get_document(BIND,key)!=hit:
                return 'review'
        return 'closed'

    def recheck_closed(self, now, until, received):
        # Only revisit unresolved text originals. No calls to ingest, projection,
        # time correction or delivery are allowed in this path.
        archive = self.inbox.archive
        since = self.cfg.get('enabled_at',{}).get(self.room,0)
        rows = archive.unresolved_notices(self.room,since,until,now)
        if not rows:
            return
        fresh = {m['messageId']:m for m in received}
        cache, index = {}, None
        older = [row['stamp'] for row in rows if row['stamp']<now-3600]
        if older:
            # One complete hour per pass; never fetch once per message.
            end=max(older)+1
            try:
                batch=self.inbox.connector.messages(self.profile,self.cid,end-3600,end)
            except Exception as exc:
                LOG.warning('历史通告重新核验暂未完成 %s', type(exc).__name__)
                return
            fresh.update({m['messageId']:m for m in batch if end-3600<=timestamp(m['createTime'])<end})
        for row in rows:
            if self.inbox.stop.is_set() or self.cfg!=self.inbox.config():
                return
            if older and row['stamp']<end-3600:
                continue
            result='review'
            try:
                msg=fresh.get(row['mid'])
                original=json.loads(row['raw'])
                parsed=notice((msg or {}).get('text'))
                if (parsed and not msg.get('_edits')
                        and msg.get('messageType') in ('text','richText')
                        and is_publisher(self.rule,msg.get('senderId')) and self.accepts(msg,parsed[0])
                        and digest(version(msg))==row['version']
                        and self._time_proof(original)==self._time_proof(msg)):
                    self.guard(parsed[0])
                    if index is None:
                        index=candidates(self.store,min(r['stamp'] for r in rows)-86400)
                    result=self._closed_proof(msg,parsed,index,cache)
            except Exception as exc:
                LOG.warning('已结束通告核验待重试 %s',type(exc).__name__)
                result='pending'
            archive.finish_closed_check(self.room,row,result,now)

    def backfill_times(self, fresh, now):
        # This path must not invoke process(), import a notice, close it or dispatch messages.
        archive = self.inbox.archive
        jobs = archive.due_times(self.room,now)
        if not jobs:
            return {}
        index = candidates(self.store,min(row['stamp'] for row in jobs)-86400)
        cache, totals = {}, {}
        for row in jobs:
            if self.inbox.stop.is_set() or self.inbox.config() != self.cfg:
                break
            mid, sent = row['mid'], row['stamp']
            msg = archive.get(self.room,mid)
            result = 'review'
            try:
                if self.rule.get('time') and self._time_proof(msg) == row['fingerprint']:
                    if mid not in fresh:
                        # A delayed retry must not use a recalled or subsequently edited message.
                        batch = self.inbox.connector.messages(self.profile,self.cid,sent-2,sent+2)
                        fresh.update({m['messageId']:m for m in batch})
                    source = fresh.get(mid)
                    if source and source.get('conversationId') == self.cid and self._time_proof(source) == row['fingerprint']:
                        result = self._correct_history(msg,index,cache)
            except Exception as exc:
                LOG.warning('补拉通告校时待重试 %s',type(exc).__name__)
                result = 'pending'
            archive.finish_time(self.room,mid,digest(version(msg)),result,now)
            totals[result] = totals.get(result,0)+1
        return totals

    def process(self, rows):
        from .dingtalk_import import BIND, ingest, observe
        from .dingtalk_duplicates import STARTS, check
        self._human_members = None
        self.target_cache = {}
        index = None
        from .dingtalk_events import DingEvents, LINKS
        from .event_notice_delivery import OPS
        events = DingEvents(self)
        hits, totals = [], {'synced': 0, 'confirmed': 0, 'photo': 0, 'review': 0, 'pending': 0, 'event':0, 'edited':0, 'bound':0}
        totals.update(edit_wait=0,duplicate_wait=0,duplicate=0,duplicate_check=0,ignored=0)
        outcomes = {}
        conflicts = set()
        history_cache = {}
        def recent():
            nonlocal index
            if index is None:
                index = candidates(self.store, time.time() - 2*86400)
            return index
        def match(m):
            if ignored(m):
                return None
            key = m['messageId']
            if (parsed := notice(m.get('text'))) and parsed[1]=='start' and self.store.get_document(STARTS,digest(self.room,key)):
                return None
            bound = self.store.get_document(BIND,digest(self.room,key))
            fresh = unique(recent(),m)
            if bound and fresh and bound['record'] != fresh['record']:
                conflicts.add(key)
                return None
            hit = bound or fresh
            if hit:
                parsed = notice(m.get('text'))
                if (not parsed or hit.get('work') != parsed[0] or hit.get('action') != parsed[1]
                        or not self.accepts(m,parsed[0])):
                    conflicts.add(key)
                    return None
            return hit

        context = []
        if self.rule['photos'] and any(self.inbox.connector.images(m) and is_publisher(self.rule, m.get('senderId')) for m in rows):
            now = int(time.time())
            earlier = self.inbox.archive.rows(self.room, now-86400, getattr(self,'window_start',now-3600))
            context = earlier + rows
        for m in context:
            if (is_publisher(self.rule, m.get('senderId')) and not m.get('_edits')
                    and m.get('messageType') in ('text','richText') and notice(m.get('text'))):
                hit = match(m)
                if hit:
                    hits.append((m, hit))
        by_id = {m['messageId']: h for m,h in hits}
        for msg in sorted(rows,key=lambda m:m['createTime']):
            mid = msg['messageId']
            self.sync_stage = ''
            parsed = notice(msg.get('text'))
            if msg.get('conversationId') != self.cid or parsed and not self.accepts(msg,parsed[0]):
                continue
            quoted_reply=msg.get('messageType')=='reply' or (msg.get('messageType')=='text' and bool(msg.get('quotedMessage')))
            if not parsed and not (self.rule['approval'] and quoted_reply
                                  or self.rule['photos'] and self.inbox.connector.images(msg)):
                continue
            revision = digest(version(msg))
            if ignored(msg):
                totals['ignored']+=1
                continue
            receipt = 'action:' + digest(self.room, mid, self.rule)
            previous = self.store.get_document(NS, receipt)
            trusted = is_publisher(self.rule, msg.get('senderId')) and msg.get('messageType') in ('text','richText')
            inbound = self.rule.get('events') and trusted and parsed and parsed[0]=='event'
            normal = self.rule.get('notices') and trusted and parsed and parsed[0]!='event'
            if parsed and trusted:
                manual = self.store.get_document('ding_manual_binding',digest(self.room,mid))
                if manual:
                    same = manual['version']==digest(version(msg),timestamp(msg['createTime']),msg['senderId'])
                    result = 'synced' if same and manual.get('done') else 'review'
                    totals[result]+=1
                    outcomes[mid]=revision,result
                    continue
            if mid in conflicts:
                totals['review'] += 1
                outcomes[mid] = revision, 'review'
                continue
            if previous and previous.get('version') == revision and previous.get('result') not in ('pending','review','duplicate_wait'):
                totals[previous['result']] += 1
                outcomes[mid] = revision, previous['result']
                continue
            state = ''
            try:
                expected = ''
                if trusted and parsed and (normal or inbound or self.rule['time']):
                    self.sync_stage='duplicate'
                    state, expected = check(self,events,msg,parsed)
                    if state:
                        totals[state] += 1
                        outcomes[mid] = revision,state
                        self.store.put_document(NS,receipt,{'version':revision,'result':state,'stage':'duplicate'})
                        continue
                    self.sync_stage=''
                    if expected:
                        # Retain all revisions in the archive. Only this validated correction
                        # may use the regular stage pipeline as a new update/end.
                        msg = {**msg,'_edits':[]}
                if msg['_edits'] and not inbound:
                    totals['review'] += 1
                    outcomes[mid] = revision,'review'
                    continue
                if trusted and parsed and not msg['_edits'] and (normal or inbound or self.rule['time']):
                    if not context or expected:
                        hit = match(msg)
                        if expected and hit:
                            if inbound:
                                op = self.store.get_document(OPS,hit['op']) or {}
                                if op.get('intent',{}).get('event_id')!=expected:
                                    conflicts.add(mid)
                            elif hit['record']!=expected:
                                conflicts.add(mid)
                        if mid in conflicts:
                            totals['review'] += 1
                            outcomes[mid] = revision, 'review'
                            continue
                        if hit:
                            by_id[mid] = hit
                    if not expected:
                        observe(self,msg,parsed)
                if inbound and (msg['_edits'] or mid not in by_id and self.store.get_document(LINKS,events.key(msg))):
                    state = events.ingest(msg, parsed[1])
                elif inbound and mid not in by_id:
                    if recent().get(parsed):
                        state='review'
                    elif expected:
                        state=events.ingest(msg,parsed[1],expected_event=expected)
                    else:
                        state=events.ingest(msg,parsed[1])
                elif normal and (mid not in by_id or by_id[mid].get('op','').startswith('import:')):
                    state = 'review' if recent().get(parsed) else ingest(self,msg,expected_target=expected)
                    if state == 'bound':
                        hits.append((msg,self.store.get_document(BIND,digest(self.room,mid))))
                elif trusted and (self.rule['time'] or inbound or normal) and mid in by_id:
                    hit = by_id[mid]
                    state = self.correct(hit, msg)
                    if state in ('synced','bound'):
                        if inbound:
                            events.capture_existing(msg, hit)
                        self.store.put_document(BIND,digest(self.room,mid),{**hit,'done':True})
                elif (self.rule['approval'] and quoted_reply
                      and PERMISSION_REPLY.fullmatch(str(msg.get('text') or '').strip())):
                    self.sync_stage='quote'
                    parent = self.inbox.archive.get(self.room, (msg.get('quotedMessage') or {}).get('messageId'))
                    hit = match(parent) if parent else None
                    state = self.approve(hit, parent, msg) if hit else 'review'
                elif self.rule['photos'] and self.inbox.connector.images(msg) and is_publisher(self.rule, msg.get('senderId')):
                    self.sync_stage='photo'
                    state = self.photo(msg, hits)
                elif expected:
                    state = 'review'
                elif self.rule['time'] and trusted and parsed and parsed[0]!='event':
                    state = self._correct_history(msg,recent(),history_cache)
                elif self.rule['time'] and trusted and parsed:
                    state = 'review'
                if state:
                    totals[state] += 1
                    outcomes[mid] = revision, state
                    if state == 'edit_wait':
                        totals['pending'] += 1
                    if state not in ('review','pending','edit_wait'):
                        self.store.put_document(NS, receipt, {'result': state, 'version':revision})
            except Exception as exc:
                LOG.warning('钉钉通告同步待重试 stage=%s type=%s ref=%s', self.sync_stage or 'sync',
                            type(exc).__name__, digest(self.room,mid)[:10])
                totals['pending'] += 1
                outcomes[mid] = revision, 'pending'
            if outcomes.get(mid, ('',''))[1] in ('pending','review'):
                self.store.put_document(NS,receipt,{'version':revision,'result':outcomes[mid][1],'stage':self.sync_stage})
        self.inbox.archive.results(self.room, outcomes)
        return totals
