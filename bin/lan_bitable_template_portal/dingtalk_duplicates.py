"""Keep a second start separate from the original and its delivery receipts."""
import time
import uuid

from .dingtalk_connector import formatted, timestamp
from .dingtalk_events import LINKS, OPS, bot
from .dingtalk_import import BIND, parse
from .dingtalk_inbox import RECALLS, digest, is_publisher
from .dingtalk_match import canonical, title_key
from .dingtalk_reconcile import NAME, notice

STARTS = 'ding_notice_starts'
GRACE = 60


def identity(worker, events, msg, work):
    if work == 'event':
        meta = events.parse(msg)
        if not all(meta.get(k) for k in ('building','occurrence_time','level','summary')):
            return None
        title = NAME.search(msg['text'])[1].strip().rstrip('；;')
        codes = [meta['building']]
        period = [meta['occurrence_time'],meta['level'],canonical(meta['summary'])]
        kind = '事件通告'
    else:
        item = parse(worker.runtime.service,msg)
        if not item:
            return None
        title, codes, period, kind = item['title'], sorted(item['codes']), item['window'], item['kind']
    return digest(worker.room,work,kind,codes,title_key(title),period), title, codes


def _alert(worker, key, item, title, codes, work):
    from .portal_service import BUILDING_OPEN_ID_MAP, LI_SHILONG_OPEN_ID
    buildings = '、'.join('110站' if c=='110' else c+'楼' for c in codes)
    receivers = dict.fromkeys([BUILDING_OPEN_ID_MAP.get(c) for c in ['H',*codes]]+[LI_SHILONG_OPEN_ID])
    content = (f"{buildings}  ·  {title[:120]}\n首条　{formatted(item['first'])}\n"
               f"重复　{formatted(item['sent'])}\n已保留首条。请核对群内第二条消息，如为进度或完工，请将原文改为更新或结束。")
    card = {'config':{'wide_screen_mode':True},
            'header':{'template':'orange','title':{'tag':'plain_text','content':'钉钉通告重复开始或新增'}},
            'elements':[{'tag':'div','text':{'tag':'plain_text','content':content}}]}
    attempts = item.setdefault('attempts',{})
    now = int(time.time())
    for oid in receivers:
        if not oid or not oid.startswith('ou_'):
            continue
        recipient = digest(oid)
        previous = attempts.get(recipient)
        if previous and (not previous.get('retry') or previous['retry'] > now):
            continue
        worker.guard(work)
        if any(worker.store.get_document(RECALLS,k) for k in (key,item['origin'])):
            return 'review'
        # Reserve before dispatch. A missing receipt is not proof of non-delivery.
        attempts[recipient] = {'unknown':True}
        worker.store.put_document(STARTS,key,item)
        uid = str(uuid.uuid5(uuid.NAMESPACE_URL,digest('ding-repeat',key,recipient)))
        try:
            ok, _, results = bot.send_interactive_to_open_ids(card,[oid],message_uuid=uid)
        except Exception:
            continue
        if ok:
            attempts[recipient] = {'sent':True}
        elif results and results[0].get('failure_kind') in ('blocked','not_sent','bot_unavailable'):
            attempts[recipient] = {'retry':now+60}
        worker.store.put_document(STARTS,key,item)
    if any(a.get('retry') for a in attempts.values()):
        return 'duplicate_wait'
    if None in receivers or not attempts or any(a.get('unknown') for a in attempts.values()):
        return 'duplicate_check'
    return 'duplicate'


def _previous_start(worker, events, msg, signature, sent):
    """Recover a verified first message from before upgrade. Never replay the archive."""
    if not hasattr(worker,'_prior_starts'):
        worker._prior_starts = {}
        for old in worker.inbox.archive.rows(worker.room,sent-86400,int(time.time())+1):
            if (old.get('_outcome') not in ('bound','synced','event') or old.get('_edits')
                    or old.get('messageType') not in ('text','richText')
                    or not is_publisher(worker.rule,old.get('senderId'))):
                continue
            parsed = notice(old.get('text'))
            if not parsed or parsed[1]!='start' or not worker.accepts(old,parsed[0]):
                continue
            saved=identity(worker,events,old,parsed[0])
            if saved:
                worker._prior_starts.setdefault(saved[0],[]).append(dict(
                    key=events.key(old),mid=old['messageId'],sent=timestamp(old['createTime']),sender=old['senderId']))
    starts = [s for s in worker._prior_starts.get(signature,[]) if s['sent']<=sent and s['key']!=events.key(msg)]
    return starts


def check(worker, events, msg, parsed):
    """Return (stop reason, pinned target). Only a verified second message may change stage."""
    work, action = parsed[:2]
    store = worker.store
    key = events.key(msg)
    item = store.get_document(STARTS,key)
    edits=msg.get('_edits') or []
    if not item and action!='start' and not edits:
        return '', ''
    sent = timestamp(msg['createTime'])
    fields = identity(worker,events,msg,work)
    if not fields or not sent:
        return ('review' if item else ''), ''
    signature, title, codes = fields
    from_archive = False
    if not item and action!='start':
        # The read-only history page can have observed the extra start between two polls.
        old = edits[0] if isinstance(edits[0],dict) else {}
        before = notice(old.get('text'))
        if not before or before[:2]!=(work,'start') or store.get_document(LINKS,key):
            return '', ''
        original = identity(worker,events,{**msg,'text':old['text']},work)
        if (old.get('author')!=digest(worker.room,msg['messageId'],msg['senderId'],msg['createTime'])
                or old.get('type') not in ('text','richText') or not original or original[0]!=signature):
            return 'review',''
        from_archive = True
    anchor = 'first:'+signature
    first = store.get_document(STARTS,anchor)
    sender = msg['senderId']
    if not first:
        starts = _previous_start(worker,events,msg,signature,sent)
        if item or len(starts)>1 or from_archive and not starts:
            return 'review',''
        if edits and not starts:
            return '', ''
        store.put_documents(STARTS,{anchor:starts[0] if starts else dict(
            key=key,mid=msg['messageId'],sent=sent,sender=sender)},only_missing=True)
        first = store.get_document(STARTS,anchor)
    origin = first['key']
    if origin==key:
        return ('review' if item or from_archive or sender!=first['sender'] or sent!=first['sent'] else ''), ''
    if not worker.rule.get('events' if work=='event' else 'notices'):
        return 'review',''
    if (first['sent']>sent or not is_publisher(worker.rule,first['sender'])
            or store.get_document(RECALLS,origin) or store.get_document('ding_manual_binding',origin)):
        return 'review',''
    original=worker.inbox.archive.get(worker.room,first['mid'])
    if original:
        kind=notice(original.get('text'))
        if (not kind or kind[:2]!=(work,'start') or original.get('senderId')!=first['sender']
                or timestamp(original['createTime'])!=first['sent'] or not worker.accepts(original,work)
                or (identity(worker,events,original,work) or ('',))[0]!=signature):
            return 'review',''
    if item and (item['signature']!=signature or item['origin']!=origin or item['sent']!=sent
                 or item['sender']!=sender or item.get('action',action)!=action):
        return 'review',''
    event = work=='event'
    namespace = LINKS if event else BIND
    source = store.get_document(namespace,origin) or {}
    current = store.get_document(namespace,key)
    target = ''
    if event and source:
        op = store.get_document(OPS,source['op']) or {}
        if (source['sender']!=first['sender'] or source['sent']!=first['sent']
                or op.get('intent',{}).get('action')!='start' or op.get('state')=='superseded'):
            return 'review',''
        target = source['event_id']
    elif not event and source.get('done') and source['work']==work and source['action']=='start':
        target = source['record']
    if item and item.get('target') and item['target']!=target:
        return 'review',''
    if not item:
        if current or store.get_document(BIND,key):
            return 'review',''
        item = dict(signature=signature,origin=origin,first=first['sent'],sent=sent,sender=sender,
                    rule=digest(worker.owner,worker.rule),
                    target=target,seen=int(time.time()))
        store.put_document(STARTS,key,item)
        if not from_archive:
            return 'duplicate_wait',''
    if action=='start':
        if current or store.get_document(BIND,key):
            return 'review',''
        if target and not item.get('target'):
            item['target']=target
            store.put_document(STARTS,key,item)
        if time.time() < max(item['seen'], sent)+GRACE:
            return 'duplicate_wait',''
        return _alert(worker,key,item,title,codes,work),''
    if not target or sent<=first['sent'] or not msg.get('_edits'):
        return 'review',''
    if current and (current.get('event_id') if event else current.get('record'))!=target:
        return 'review',''
    if not event and item.get('version') and item['version']!=digest(msg['text']) and current and (
            current.get('done') or current.get('expected_patch') or current.get('import_applied')):
        return 'review',''
    # Pin the stage even across an interrupted write. Never replay it as another action.
    if not item.get('action') or item.get('version')!=digest(msg['text']):
        item.update(target=target,action=action,version=digest(msg['text']))
        store.put_document(STARTS,key,item)
    return '', target
