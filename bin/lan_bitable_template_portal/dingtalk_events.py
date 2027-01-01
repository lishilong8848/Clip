"""Ingest DingTalk events without a loop back to a DingTalk robot."""
import json
import re
import time
from upload_event_module.services import robot_webhook as bot
from .dingtalk_connector import event_group_text, timestamp
from .dingtalk_inbox import NS as SETTINGS, RECALLS, allowed, digest, is_publisher, source_allowed
from .event_notice_delivery import (
    NS, OPS, SCOPES, EventNoticeDelivery, alarm_feishu_destination,
)
from .event_notice_web import parse_event_metadata
from .event_priority import STATE_LOCK
from .feishu_delivery import PublicFeishuSender

LINKS = 'ding_event_sources'


def _same_summary(first, later):
    # Some authors append the disposition (and mentions) directly to the summary.
    # Keep all device and fault details in the identity check.
    def identity(value):
        value = value.rstrip('，,。；;！! \r\n')
        text = re.sub(r'(?:此事件|该事件|事件|后续)?转检修(?:处理)?[，,。；;！!\s]*(?:[@＠][\w.\-]+\s*)*$', '', value)
        return text.rstrip('，,。；;！! \r\n')
    if first == later:
        return True
    canonical = identity(first)
    return bool(canonical and '转检修' in first+later and canonical == identity(later))


def local_level(level):
    from upload_event_module.config import LEVEL_I2, EVENT_LEVEL_UPGRADE_I3_TO_I2
    return str(level or '').strip().upper() in (LEVEL_I2, EVENT_LEVEL_UPGRADE_I3_TO_I2)


def can_forward(runtime, source, target):
    if not can_classify(runtime, source, require_forward=True):
        return False
    return target.get('channel') == 'feishu' and target.get('name') == alarm_feishu_destination(source['level'])['name']


def can_classify(runtime, source, *, require_forward=False):
    if not source or local_level(source.get('level')):
        return False
    cfg = runtime.state_store.get_document(SETTINGS, 'settings') or {}
    owner, profile = cfg.get('owner'), cfg.get('profile')
    rule = cfg.get('accounts', {}).get(profile, {}).get(source['cid'], {})
    return (allowed(runtime, owner) and owner == source['owner'] and rule.get('events')
            and 'event' in runtime.auth_manager.account_profile(owner).get('modules', [])
            and digest(profile, source['cid']) == source['room']
            and (not require_forward or rule.get('forward'))
            and source_allowed(cfg, source['cid'], 'event', source.get('sent',0))
            and not runtime.state_store.get_document(RECALLS, source['key'])
            and is_publisher(rule, source['publisher']))


def schedule_specialty(row, op, *, linked_source=None):
    if row.get('manual_specialty') or row.get('ding_local_only') or not (op.get('ding_source') or linked_source):
        return
    if row['metadata'].get('specialty') not in (None, '', '/'):
        return
    row['ding_specialty_ai'] = dict(state='pending', op=op['operation_id'], version=digest(row['text']),
                                    attempt=0, next_at=0)
    if linked_source:
        row['ding_specialty_ai']['linked_source'] = linked_source


def run_specialty(manager, event_id):
    """Model I/O never holds the event/sync lane or sends a message."""
    from .event_notice_delivery import external_real_write_guard
    from upload_event_module.config import SPECIALTY_OPTIONS
    infer = getattr(manager.runtime, 'classify_event_specialty', None)
    if not callable(infer):
        return

    def eligible(row, job):
        if (not job or job['state'] != 'pending' or job['next_at'] > time.time()
                or row.get('state') not in ('active', 'ended') or row.get('manual_specialty')
                or row.get('metadata_issues') or row.get('delete_requested') or manager._delete_status(row)
                or (row.get('end_rollback') or {}).get('state') == 'pending' or row.get('ding_local_only')
                or row['metadata'].get('specialty') not in (None, '', '/')
                or row.get('operations', [])[-1:] != [job['op']] or digest(row.get('text')) != job['version']):
            return False
        op = manager.store.get_document(OPS, job['op']) or {}
        linked = job.get('linked_source')
        if linked:
            binding = manager.store.get_document(LINKS, linked['key']) or {}
            if (op.get('state')!='sent' or binding.get('event_id')!=event_id or binding.get('op')!=job['op']
                    or binding.get('version')!=job['version'] or row.get('target_record_id')!=linked['record']):
                return False
        elif op.get('receipts', {}).get('dingtalk:source', {}).get('state') != 'sent':
            return False
        return (op.get('state') != 'superseded' and op.get('intent', {}).get('event_id') == event_id
                and can_classify(manager.runtime, linked or op.get('ding_source'))
                and external_real_write_guard().get('real_write_allowed'))

    with manager.lock('specialty:'+event_id, 60):
        snapshot = manager.get(event_id) or {}
        job = snapshot.get('ding_specialty_ai')
        if not eligible(snapshot, job):
            return
        sections = re.findall(r'【(?:概述|告警描述|进度|进展|处理结果|结论)】[：:\s]*([^【]*)', snapshot['text'])
        clean = [re.sub(r'[@＠]\S+|https?://\S+|(?<!\d)1\d{10}(?!\d)', '', s).strip() for s in sections]
        material = '\n'.join([clean[0][:800], '\n'.join(clean[1:])[-1500:]]).strip() if clean else ''
        attempt = job['attempt'] + 1
        try:
            specialty = infer(material) if material else ''
            retry = False
        except Exception:
            specialty, retry = '', attempt < 3
        with manager.lock('event:'+event_id):
            row = manager.get(event_id) or {}
            if (row.get('ding_specialty_ai') != job or not eligible(row, job)
                    or (snapshot.get('target_record_id') and row.get('target_record_id') != snapshot['target_record_id'])):
                return
            if specialty in SPECIALTY_OPTIONS and specialty not in ('', '/'):
                manager._apply_metadata(row, row['access_scopes'], {'specialty': specialty}, row['metadata'])
                row['ding_specialty_ai'] = {**job, 'state': 'filled', 'value': specialty}
            else:
                row['ding_specialty_ai'] = {**job, 'state': 'pending' if retry else 'review',
                    'attempt': attempt, 'next_at': time.time()+30*attempt}
            manager.store.put_document(NS, event_id, row)
        manager._repair_qt_projection(row)
        manager.runtime.clear_payload_cache()


def register_receipt(manager, row, op, source, documents):
    stamp, action = source['sent'], op['intent']['action']
    before = manager.system_fields(row)
    op.update(ding_source=source, created_at=stamp)
    op['receipts']['dingtalk:source'] = {'state': 'sent', 'sent_at': stamp}
    if not op['targets']:
        op['state'] = 'sent'
    row['ding_origin'] = True
    row.setdefault('first_delivery_at', stamp)
    row.update(lifecycle_sequence=op['sequence'], state='ended' if action == 'end' else 'active')
    if action == 'start':
        row.update(first_sent_at=stamp, dingtalk_start_at=stamp, start_requested_at=stamp)
    elif action == 'end':
        row['ended_at'] = stamp
    else:
        row.setdefault('update_times', {})[op['operation_id']] = stamp
    changed = [k for k,v in manager.system_fields(row).items() if before.get(k) != v]
    row.update(metadata_revision=row['metadata_revision']+1, sync_state='pending', sync_next_at=0,
               auto_dirty=sorted(set(row.get('auto_dirty', [])) | set(changed)))
    if local_level(source['level']):
        row.update(ding_local_only=True, sync_state='local_only', sync_error='')
    schedule_specialty(row, op)
    documents[(LINKS, source['key'])] = {'event_id': row['event_id'], 'op': op['operation_id'],
        'sender': source['publisher'], 'sent': stamp, 'version': digest(op['intent']['text'])}
    documents.update(manager._priority_documents(row, stamp))


def update_feishu(receipt, old, new, *, sent=None):
    """Only edit the same app's verified text message. Never resend after an uncertain edit."""
    mid = receipt.get('message_id', '')
    app = receipt.get('sender_app_id')
    if not re.fullmatch(r'om_[A-Za-z0-9_-]+', mid or '') or not app or app != bot.current_app_credentials()[0]:
        raise ValueError('飞书原消息缺少可验证的应用回执')
    auth, error = bot._get_tenant_access_token()
    if error or not auth:
        raise RuntimeError('飞书暂未就绪')
    url = 'https://open.feishu.cn/open-apis/im/v1/messages/' + mid
    headers = {'Authorization': 'Bearer ' + auth}

    def read():
        result = bot._request_json('GET', url, headers=headers, retries=0)
        items = (result.get('data') or {}).get('items', [])
        if result.get('code') != 0 or len(items) != 1:
            raise RuntimeError('未读到飞书原消息')
        item = items[0]
        if (item.get('message_id') != mid or not receipt.get('chat_id') or item.get('chat_id') != receipt['chat_id']
                or item.get('msg_type') != 'text' or item.get('deleted')):
            raise ValueError('原消息或群已变化')
        return json.loads(item['body']['content'])['text']

    current = read()
    new = event_group_text(new, sent)
    if current == new:
        return
    # Messages sent before the time footer was introduced still contain the raw notice.
    if current not in (old, event_group_text(old, sent)) or app != bot.current_app_credentials()[0]:
        raise ValueError('原消息曾被其他人修改')
    result = bot._request_json('PUT', url, headers=headers, retries=0,
            json_payload={'msg_type': 'text', 'content': json.dumps({'text': new}, ensure_ascii=False)})
    if result.get('code') != 0 or read() != new:
        raise RuntimeError('原消息修改未获飞书确认')


class DingEvents:
    def __init__(self, worker):
        self.worker = worker
        self.manager = EventNoticeDelivery(worker.runtime)
        self.store = worker.store

    def key(self, msg):
        return digest(self.worker.room, msg['messageId'])

    def parse(self, msg):
        return parse_event_metadata(self.worker.runtime.service, msg['text'], SCOPES)

    def matches(self, fields):
        matches = []
        for item in self.store.list_documents(NS):
            row = item['payload']
            metadata = row.get('metadata', {})
            # The group text may omit seconds. A nearby record blocks duplicate
            # creation, but must not authorize an update on its own.
            if (fields.get('building') and fields.get('occurrence_time')
                    and metadata.get('building') == fields['building']
                    and str(metadata.get('occurrence_time'))[:16] == str(fields['occurrence_time'])[:16]):
                matches.append(row)
        return matches

    def capture_existing(self, msg, hit):
        op = self.store.get_document(OPS, hit['op'])
        if not op or op['intent']['action'] != hit['action']:
            return
        identity, key = op['intent']['event_id'], self.key(msg)
        with self.manager.lock('event:'+identity):
            row = self.manager.get(identity)
            if (not row or row.get('target_record_id') != hit['record'] or self.store.get_document(LINKS,key)
                    or row.get('delete_requested') or self.manager._delete_status(row) or row['state']=='deleted'):
                return
            link = {'event_id':identity, 'op':hit['op'], 'sender':msg['senderId'],
                    'sent':timestamp(msg['createTime']), 'version':digest(op['intent']['text'])}
            documents = {(LINKS,key):link}
            # Enrich only the current, exact original. Never replace a web delivery/receipt.
            if (row.get('operations',[])[-1:]==[hit['op']] and op.get('state')=='sent'
                    and row['text']==op['intent']['text']==msg['text'] and not row.get('metadata_issues')
                    and not row.get('ding_local_only') and not op.get('ding_source')
                    and (row.get('end_rollback') or {}).get('state')!='pending'):
                meta = self.parse(msg)
                source = dict(key=key,room=self.worker.room,cid=self.worker.cid,owner=self.worker.owner,
                              publisher=link['sender'],sent=link['sent'],level=meta.get('level'),record=hit['record'])
                if meta.get('level')=='I3' and can_classify(self.worker.runtime,source):
                    patch = {}
                    if meta.get('transfer_to_overhaul') and not row.get('manual_repair_decision'):
                        patch['transfer_to_overhaul']=True
                        row['ding_repair_match']=True
                        row.pop('repair_review',None)
                    if meta.get('specialty') and not row.get('manual_specialty') and row['metadata'].get('specialty') in (None,'','/'):
                        patch['specialty']=meta['specialty']
                    if patch:
                        self.manager._apply_metadata(row,row['access_scopes'],patch,row['metadata'])
                    schedule_specialty(row,op,linked_source=source)
                    documents[(NS,identity)] = row
            self.store.put_documents_atomic(documents)

    def ingest(self, msg, action, *, expected_event=''):
        w = self.worker
        key = self.key(msg)
        previous = self.store.get_document(LINKS, key)
        if previous:
            if expected_event and previous['event_id'] != expected_event:
                return 'review'
            if digest(msg['text']) != previous['version'] or previous.get('retry_edit'):
                return self.edit(msg, previous)
            return 'event'
        if msg.get('_edits'):
            return 'review'
        meta = self.parse(msg)
        if (not all(meta.get(k) for k in ('building', 'occurrence_time', 'summary', 'level'))
                or not re.search(r'【(?:概述|告警描述)】\s*[^【\s]', msg['text'])
                or len(re.findall('【事件通告】', msg['text']))!=1):
            return 'review'
        stamp = timestamp(msg['createTime'])
        if w.runtime.service._repair_management_datetime_ms(meta['occurrence_time']) > stamp * 1000:
            return 'review'
        matches = self.matches(meta)
        if action == 'start':
            if matches:
                return 'review'
            event = 'web_' + digest(w.cid, msg['messageId'])[:32]
        else:
            if len(matches) != 1 or matches[0]['state'] != 'active':
                return 'review'
            row = matches[0]
            if row.get('delete_requested') or (row.get('end_rollback') or {}).get('state') == 'pending':
                return 'review'
            escalation = row['metadata'].get('level') == 'I3' and local_level(meta['level'])
            if (row['metadata'].get('occurrence_time') != meta['occurrence_time']
                    or (not escalation and row['metadata'].get('level') != meta['level']) or stamp < row.get('first_sent_at', 0)
                    or not _same_summary(row['metadata'].get('summary') or '', meta['summary'])):
                return 'review'
            if row['operations']:
                last = self.store.get_document(OPS, row['operations'][-1])
                if last and last.get('state') == 'superseded':
                    return 'review'
                # A failed Feishu relay does not invalidate a verified DingTalk original.
                if not last or (last.get('state') != 'sent' and not (
                        last.get('state') in ('failed','uncertain') and last.get('ding_source')
                        and last.get('receipts',{}).get('dingtalk:source',{}).get('state')=='sent')):
                    return 'pending'
                if last['intent'].get('action') == 'end':
                    return 'review'
                if last.get('created_at', 0) > stamp:
                    return 'review'
                if last['intent'].get('action') == action and last['intent'].get('text') == msg['text']:
                    return 'review'
            event = row['event_id']
        if expected_event and event != expected_event:
            return 'review'
        route = None
        if w.rule.get('forward') and not local_level(meta['level']):
            if meta['level'] != 'I3':
                return 'review'
            route = alarm_feishu_destination(meta['level'])
        src = {'key': key, 'room': w.room, 'cid': w.cid, 'sent': stamp, 'publisher': msg['senderId'],
               'owner': w.owner, 'level': meta['level'], 'feishu': route}
        def prepare(row, _):
            patch = {k:v for k,v in meta.items() if not row['metadata'].get(k)}
            if row.get('manual_specialty'):
                patch.pop('specialty', None)
            elif meta.get('specialty') and (row.get('ding_specialty_ai') or row['metadata'].get('specialty')=='/'):
                patch['specialty'] = meta['specialty']
                row.pop('ding_specialty_ai', None)
            if local_level(meta['level']):
                patch['level'] = meta['level']
            if row.get('manual_repair_decision'):
                patch.pop('transfer_to_overhaul', None)
            if action=='end' or meta.get('transfer_to_overhaul'):
                row['repair_review'] = ('检修' in msg['text'] and not meta.get('transfer_to_overhaul')
                    and not row['metadata'].get('transfer_to_overhaul') and not row.get('manual_repair_decision'))
            self.manager._apply_metadata(row, [meta['building']], patch, row['metadata'])
            if row.get('metadata_issues'):
                raise ValueError('事件资料未确认')
            return {}
        w.guard('event')
        self.manager.accept(event, digest(w.cid, msg['messageId'])[:32], w.owner, [meta['building']],
                            action, msg['text'], prepare_metadata=prepare, from_ding=src)
        self.manager._repair_qt_projection(self.manager.get(event))
        w.runtime.clear_payload_cache()
        return 'event'

    def edit(self, msg, link):
        from .dingtalk_reconcile import notice, normalized
        w = self.worker
        identity = link['event_id']
        if msg['senderId'] != link['sender'] or timestamp(msg['createTime']) != link['sent']:
            return 'review'
        with self.manager.lock('lane:'+identity), self.manager.lock('event:'+identity):
            row = self.manager.get(identity)
            op = self.store.get_document(OPS, link['op'])
            if (not row or not op or op['intent']['event_id'] != identity or row.get('state') == 'deleted'
                    or row.get('delete_requested') or self.manager._delete_status(row)
                    or op.get('state') == 'superseded' or (row.get('end_rollback') or {}).get('state') == 'pending'):
                return 'review'
            old, new = op['intent']['text'], msg['text']
            parsed = notice(new)
            if (not parsed or parsed[:2] != ('event', op['intent']['action'])
                    or digest(old) != link['version'] or len(new.encode()) > 15000):
                return 'review'
            before, after = self.parse({'text': old}), self.parse(msg)
            if any(not after.get(k) or before.get(k) != after.get(k) for k in ('building','occurrence_time')):
                return 'review'
            if not after.get('level') or (before.get('level') != after['level'] and not local_level(after['level'])):
                return 'review'
            if op['state'] == 'pending' and any(
                    k.startswith('feishu:') and receipt.get('state') in ('posting','uncertain')
                    for k, receipt in op.get('receipts', {}).items()):
                return 'pending'
            current = row.get('lifecycle_sequence') == op['sequence']
            if current:
                if normalized(row['text']) != normalized(old):
                    return 'review'
                patch = {k:v for k,v in after.items() if v != before.get(k)}
                if row.get('manual_specialty'):
                    patch.pop('specialty', None)
                elif 'specialty' in patch and row.get('ding_specialty_ai'):
                    before['specialty'] = row['metadata'].get('specialty','')
                    row.pop('ding_specialty_ai', None)
                if row.get('manual_repair_decision'):
                    patch.pop('transfer_to_overhaul', None)
                if after.get('transfer_to_overhaul'):
                    row.pop('repair_review',None)
                    if not row.get('manual_repair_decision'):
                        patch['transfer_to_overhaul']=True
                elif before.get('transfer_to_overhaul') or op['intent']['action'] == 'end':
                    row['repair_review'] = not row.get('manual_repair_decision') and (
                        bool(before.get('transfer_to_overhaul')) or '检修' in new) and not after.get('transfer_to_overhaul')
                self.manager._apply_metadata(row, row['access_scopes'], patch, before)
                if row.get('metadata_issues'):
                    return 'review'
                row.update(text=new, qt_projection=None, ding_origin=True, ding_edited=True,
                           ding_text_revision=row.get('ding_text_revision', 0)+1)
                if local_level(after['level']):
                    row.update(ding_local_only=True, sync_state='local_only', sync_error='')
                    if op.get('ding_source'):
                        op['ding_source']['level'] = after['level']
            w.guard('event')
            retry = {}
            for key, receipt in op.get('receipts', {}).items():
                if local_level(after['level']) or not key.startswith('feishu:') or receipt.get('state') != 'sent':
                    continue
                if not receipt.get('message_id') and receipt.get('message_uuid') and receipt.get('chat_id'):
                    saved = self.store.get_document('feishu_public_delivery', PublicFeishuSender.route_key(
                        receipt['chat_id'], 'chat_id', receipt['message_uuid'])) or {}
                    proof = saved.get('receipt') or {}
                    if saved.get('status') == 'sent' and proof.get('chat_id') == receipt['chat_id']:
                        receipt.update(message_id=proof.get('message_id'), sender_app_id=proof.get('sender_app_id'))
                baseline = (link.get('retry_edit') or {}).get(key, old)
                try:
                    update_feishu(receipt, baseline, new, sent=link['sent'])
                except Exception:
                    retry[key]=baseline
            op['intent']['text'] = new
            if current:
                linked = (row.get('ding_specialty_ai') or {}).get('linked_source')
                schedule_specialty(row,op,linked_source=linked)
            op['ding_edited_at'] = time.time()
            documents = {(NS, identity):row, (OPS,link['op']):op, (LINKS,self.key(msg)):{**link,'version':digest(new),'retry_edit':retry}}
            if current:
                documents.update(self.manager._priority_documents(row, current_text=new))
            with STATE_LOCK:
                self.store.put_documents_atomic(documents)
        if current:
            self.manager._repair_qt_projection(row)
        w.runtime.clear_payload_cache()
        return 'edit_wait' if retry else 'edited'
