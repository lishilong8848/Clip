"""Immediate private reminders and one previous-day Feishu group digest."""
import datetime as dt
import logging
import re
import time
import unicodedata
import uuid
from collections import defaultdict

from upload_event_module.services.robot_webhook import send_interactive_to_open_ids
from .account_policy import categorize_position
from .dingtalk_connector import ZONE, formatted, timestamp
from .dingtalk_inbox import allowed, digest, has_publishers, is_publisher, source_allowed, source_since, RECALLS
from .dingtalk_match import canonical
from .dingtalk_ea118 import reserved
from .event_notice_delivery import SCOPES
from .event_notice_web import parse_event_metadata
from .portal_service import BUILDING_OPEN_ID_MAP, LI_SHILONG_OPEN_ID, external_real_write_guard

NS = 'ding_event_deadlines_v1'
DAILY_NS = 'ding_event_deadline_daily_v1'
DAILY_CHAT = 'oc_3bc648b9b761f24a65366a9b04b32eb2'
LOG = logging.getLogger(__name__)
HEADER = re.compile(r'^【事件通告】\s*状态\s*[:：]\s*(新增|开始|新建|首报|更新|结束)(?=[；;。\s【]|$)')
CLOCK = re.compile(r'(20\d{2})[-年/.](\d{1,2})[-月/.](\d{1,2})(?:日|T|\s+)(\d{1,2})[:时点](\d{1,2})(?:[:分](\d{1,2}))?[秒分]?[;。]?$')


def body_time(text):
    sections = re.findall(r'【(?:事件发生时间|发生时间|时间)】[：:\s]*([^【\n]+)', text)
    if len(sections) != 1:
        return None
    value = unicodedata.normalize('NFKC', sections[0]).strip()
    value = re.sub(r'\s*([-年月日时点分秒/:.])\s*',r'\1',value)
    match = CLOCK.fullmatch(value)
    if not match:
        return None
    try:
        return int(dt.datetime(*(int(x or 0) for x in match.groups()),tzinfo=ZONE).timestamp())
    except ValueError:
        return None


def parse(service, text):
    text = (text or '').strip()
    h = HEADER.match(text)
    titles = re.findall(r'【(?:名称|标题)】[:：\s]*([^\n【]+)',text)
    if not h or len(titles)!=1 or text.count('【事件通告】')!=1:
        return None
    title = titles[0].strip().rstrip('；;')
    try:
        meta = parse_event_metadata(service,text,SCOPES)
    except Exception:
        return None
    scopes = sorted(set(service._building_codes_from_value(title)).intersection(SCOPES))
    if not scopes and meta.get('building'):
        scopes=[meta['building']]
    if not scopes and '园区' in title:
        # Only an explicit building list can route a campus notice. Equipment
        # codes in an alarm description are not a recipient list.
        labels=re.findall(r'(?<![A-Za-z0-9])(?:[ABCDEH][、,，及和\s]*)+[楼栋]',meta.get('summary',''))
        scopes=sorted(set(s for label in labels for s in service._building_codes_from_value(label)) & set(SCOPES))
    if (not scopes or (meta.get('building') and meta['building'] not in scopes)
            or meta.get('level') not in ('I2','I3') or not title):
        return None
    phase = {'更新':'update','结束':'end'}.get(h[1],'start')
    description = ' '.join((meta.get('summary') or title).split()).strip('；;')
    return dict(title=title,level=meta['level'],scopes=scopes,phase=phase,description=description[:60],
                summary=digest(canonical(meta.get('summary'))),body=body_time(text))


def minutes(stage, level):
    return (2,5,10)[stage] if stage<3 else (15 if level=='I2' else 30)


def stage_label(stage):
    return f'第 {stage} 次更新' if stage else '新增通告'


def duration(seconds):
    return f'{seconds//60}分{seconds%60:02d}秒' if seconds>=60 else f'{seconds}秒'


def _name(e):
    text=e.get('description') or e['title']
    scopes='、'.join('110站' if s=='110' else s+'楼' for s in e['scopes'])
    return f"{scopes} {e['level']} · {text[:42]}{'…' if len(text)>42 else ''}"


def _clock(stamp, sent):
    value=formatted(stamp)
    return value[11:] if value[:10]==formatted(sent)[:10] else value[5:]


def _card(label, color, blocks):
    return {'schema':'2.0','header':{'template':color,
            'title':{'tag':'plain_text','content':label}},
            'body':{'elements':[{'tag':'div','text':{'tag':'plain_text','content':text}} for text in blocks]}}


def card(job):
    e = job['event']
    fixed = job['fixed']
    delta = e['sent']-e['base']
    status = '更正后达标' if fixed else '超时 '+duration(delta-e['limit']*60)
    anchor = '上次实发' if e['stage']>=4 else '正文'
    at = _clock(e['base'],e['sent'])
    if fixed:
        at = _clock(e['late_base'],e['sent'])+' → '+at
    blocks=[_name(e),f"{anchor} {at}　实发 {formatted(e['sent'])[5:]}\n限时 {e['limit']}分钟　用时 {duration(delta)}"]
    return _card(stage_label(e['stage'])+' · '+status,'green' if fixed else 'red',blocks)


def _classify(state, mid, msg, meta, eligible):
    """Freeze sequence and original send time. An edit never counts as another update."""
    sent=timestamp(msg['createTime'])
    active=state['active']
    entry=state['entries'].get(mid)
    if entry:
        if (entry['sent']!=sent or entry['sender']!=msg['senderId'] or
                any(entry[key]!=meta[key] for key in ('phase','scopes','level'))):
            return
        if entry['body']==meta['body'] or not meta['body']:
            return
        if entry['stage']>=4:
            entry.update(body=meta['body'],modified=True)
            return
        if meta['body']>sent:
            return
        entry.update(body=meta['body'],base=meta['body'],modified=True)
        if mid in active:
            active[mid]['times']=sorted(set(active[mid]['times']+[meta['body']]))
    else:
        if not sent or not meta['body']:
            return
        # Correlate by source group, building, alarm description and body timestamp.
        # Concurrent same-title incidents are deliberately not joined by title alone.
        building=[k for k,c in active.items() if c['scopes']==meta['scopes'] and c['sent']<=sent]
        same=[k for k in building if active[k]['summary']==meta['summary']]
        clock=[k for k in building if meta['body'] in active[k]['times']]
        exact=[k for k in same if k in clock]
        if meta['phase']=='start':
            if exact:
                return
            active[mid]=dict(scopes=meta['scopes'],level=meta['level'],summary=meta['summary'],
                             times=[meta['body']],sent=sent,stage=0,last=sent)
            stage=0
            base=meta['body']
        else:
            # A unique occurrence may change wording or be escalated to I2.
            # Conflicting evidence must not advance either sequence.
            if not exact and same and clock:
                return
            possible=exact or same or [k for k in clock if active[k]['level']==meta['level']]
            if len(possible)!=1:
                return
            parent=possible[0]
            chain=active[parent]
            if sent<chain['last']:
                return
            if meta['phase']=='end':
                state.setdefault('closed',{})[mid]=dict(parent=parent,chain=active.pop(parent),sent=sent)
                return
            stage=chain['stage']+1
            base=chain['last'] if stage>=4 else meta['body']
            chain.update(stage=stage,last=sent)
        entry=dict(meta,sent=sent,sender=msg['senderId'],stage=stage,base=base,
                   incident=mid if stage==0 else parent,
                   limit=minutes(stage,meta['level']),late=False,modified=False,serial=0,eligible=eligible)
        state['entries'][mid]=entry
    if entry['base']>sent:
        return
    overdue=sent-entry['base']>entry['limit']*60
    if not entry['eligible'] or entry['late']==overdue:
        return
    entry.update(late=overdue,serial=entry['serial']+1)
    if overdue:
        entry['late_base']=entry['base']
    state['jobs'].append(dict(mid=mid,event=entry.copy(),fixed=not overdue,sent_to=[]))


def recipients(service):
    index=defaultdict(set)
    try:
        people=service.get_permission_directory_people().get('items',[])
    except Exception:
        LOG.warning('事件时限提醒暂未取得主管目录，将重试。')
        people=[]
    for person in people:
        oid=str(person.get('open_id') or '').strip()
        if (not person.get('selectable') or person.get('inactive') or not oid.startswith('ou_')
                or categorize_position(person.get('position'))!='supervisor'):
            continue
        for scope in person.get('scopes') or []:
            index[scope].add(oid)
    return index


def _yesterday(now):
    today=dt.datetime.fromtimestamp(now,ZONE).replace(hour=0,minute=0,second=0,microsecond=0)
    return int((today-dt.timedelta(days=1)).timestamp()),int(today.timestamp())


def summarize(entries, now):
    start,end=_yesterday(now)
    overdue={}
    for e in entries:
        if e['eligible'] and e['late'] and start<=e['sent']<end:
            key=(tuple(e['scopes']),e['level'],e['summary'],e['stage'],e['sent'])
            overdue[key]=e
    if not overdue:
        return None
    def excess(e):
        return e['sent']-e['base']-e['limit']*60
    grouped=defaultdict(list)
    for e in sorted(overdue.values(),key=excess,reverse=True):
        grouped[e['incident']].append(e)
    blocks=[]
    for rows in list(grouped.values())[:6]:
        # A repeated update of the same event should not produce another long title.
        details=[f"{formatted(e['sent'])[11:]} {stage_label(e['stage'])} 超{duration(excess(e))}"
                 for e in sorted(rows[:2],key=lambda x:x['sent'])]
        if len(rows)>2:
            details.append(f'另有 {len(rows)-2} 条')
        blocks.append(_name(rows[0])+'\n'+'　'.join(details))
    if len(grouped)>6:
        blocks.append(f'另有 {len(grouped)-6} 起事件，以上按超时时长排序')
    return {'summary': f"{formatted(start)[5:10]} · {len(grouped)} 起事件，{len(overdue)} 条通告超时",
            'details': blocks}


def _ready(inbox,cfg):
    guard=external_real_write_guard()
    return (not inbox.stop.is_set() and not guard.get('mock_external') and guard.get('real_write_allowed')
            and inbox.config()==cfg and allowed(inbox.runtime,cfg['owner'])
            and 'event' in inbox.runtime.auth_manager.account_profile(cfg['owner']).get('modules',[]))


def report_allowed(inbox, report, chat_id):
    if not inbox or chat_id != DAILY_CHAT:
        return False
    cfg = inbox.config()
    return digest(cfg) == report['scope'] and _ready(inbox, cfg)


def daily_report(inbox, now, chat_id):
    """Collect the optional morning section. Only GroupDigest can post to the group."""
    if not inbox or chat_id != DAILY_CHAT:
        return
    cfg = inbox.config()
    start,end = _yesterday(now)
    profile = cfg['profile']
    rooms = {cid:rule for cid,rule in cfg['accounts'].get(profile,{}).items()
             if rule.get('deadlines',rule.get('events')) and has_publishers(rule)
             and source_allowed(cfg,cid,'event') and source_since(cfg,'event') < end
             and cfg.get('enabled_at',{}).get(digest(profile,cid),0)<end}
    if not rooms or not _ready(inbox,cfg):
        return
    # During upgrades an older standalone sender may already have claimed this date.
    legacy = inbox.store.get_document(DAILY_NS, digest(chat_id, formatted(start)[:10])) or {}
    if legacy.get('status') in {'sent', 'posting', 'uncertain'}:
        return
    entries = []
    for cid,rule in rooms.items():
        if not _ready(inbox,cfg):
            return
        room = digest(profile,cid)
        enabled = max(cfg.get('enabled_at',{}).get(room,start),source_since(cfg,'event'))
        # Read the preceding day for updates that continue past midnight.
        observed = time.time_ns()
        history = inbox.connector.messages(profile,cid,start-86400,end)
        withdrawn = {r['payload']['mid'] for r in inbox.store.list_documents(RECALLS)
                     if r['payload'].get('room') == room}
        history = [m for m in history if m['messageId'] not in withdrawn]
        inbox.archive.merge(room,history,observed)
        state = {'entries':{},'active':{},'jobs':[]}
        for msg in sorted(history,key=lambda m:m['createTime']):
            sent = timestamp(msg['createTime'])
            if (sent>=end or reserved(msg) or not is_publisher(rule, msg.get('senderId'))
                    or msg.get('messageType') not in ('text','richText')):
                continue
            meta = parse(inbox.runtime.service,msg.get('text'))
            if meta:
                _classify(state,msg['messageId'],msg,meta,start<=sent and enabled<=sent)
        entries.extend(state['entries'].values())
    if _ready(inbox,cfg) and (report := summarize(entries,now)):
        return dict(report, scope=digest(cfg))


def deliver(inbox,cfg,room,state,rule):
    if not state['jobs']:
        return
    service=inbox.runtime.service
    leaders=recipients(service)
    for job in list(state['jobs']):
        e=job['event']
        if (not is_publisher(rule, e['sender']) or e['sent'] < source_since(cfg,'event')
                or inbox.store.get_document(RECALLS,digest(room,job['mid']))):
            state['jobs'].remove(job)
            continue
        targets={LI_SHILONG_OPEN_ID}
        for scope in e['scopes']:
            targets.update(leaders[scope])
            if BUILDING_OPEN_ID_MAP.get(scope):
                targets.add(BUILDING_OPEN_ID_MAP[scope])
        for person in sorted(targets):
            if person in job['sent_to']:
                continue
            if any(j['mid']==job['mid'] and j['event']['serial']<e['serial']
                   and person not in j['sent_to'] for j in state['jobs']):
                continue
            if (inbox.stop.is_set() or inbox.config()!=cfg or not allowed(inbox.runtime,cfg['owner'])
                    or 'event' not in inbox.runtime.auth_manager.account_profile(cfg['owner']).get('modules',[])):
                return
            key=str(uuid.uuid5(uuid.NAMESPACE_URL,digest(NS,room,job['mid'],e['serial'],person)))
            try:
                ok,_,proofs=send_interactive_to_open_ids(card(job),[person],message_uuid=key)
            except Exception as exc:
                LOG.warning('事件时限卡片回执未确认 %s',type(exc).__name__)
                continue
            if ok:
                source=digest(room,job['mid'])
                saved=(inbox.store.get_document('ding_deadline_receipts',source) or {}).get('items',[])
                for proof in proofs:
                    if (proof.get('ok') and proof.get('open_id')==person and proof.get('message_id')
                            and not any(old['message_id']==proof['message_id'] for old in saved)):
                        saved.append({k:proof.get(k) for k in ('message_id','chat_id','sender_app_id')})
                if saved:
                    inbox.store.put_document('ding_deadline_receipts',source,{'items':saved})
                job['sent_to'].append(person)
                inbox.store.put_document(NS,room,state)
        if all(leaders[s] and BUILDING_OPEN_ID_MAP.get(s) for s in e['scopes']) and targets<=set(job['sent_to']):
            state['jobs'].remove(job)
    inbox.store.put_document(NS,room,state)


def _apply_recalls(state, withdrawn, now):
    """Reopen a recalled end and rewind only the verified tail of an incident."""
    entries=state['entries']
    active=state['active']
    closed=state.setdefault('closed',{})
    for mid, end in list(closed.items()):
        if now-end['sent']>=86400:
            del closed[mid]
        elif mid in withdrawn:
            active.setdefault(end['parent'],end['chain'])
            del closed[mid]
    if not withdrawn:
        return
    state['jobs']=[j for j in state['jobs'] if j['mid'] not in withdrawn]
    removed=[entries.pop(mid) for mid in withdrawn.intersection(entries)]
    if not removed:
        return
    # An end and its preceding update can both be recalled between polls.
    chains={end['parent']:end['chain'] for end in closed.values()}
    chains.update(active)
    for entry in sorted(removed,key=lambda e:e['stage'],reverse=True):
        parent=entry['incident']
        chain=chains.get(parent)
        if not chain or chain['stage']!=entry['stage'] or chain['last']!=entry['sent']:
            continue
        previous=[e for e in entries.values() if e['incident']==parent and e['stage']<entry['stage']]
        if previous:
            last=max(previous,key=lambda e:e['stage'])
            chain.update(stage=last['stage'],last=last['sent'])
        else:
            active.pop(parent,None)
            for mid in [k for k,v in closed.items() if v['parent']==parent]:
                del closed[mid]


def check(inbox,cfg,cid,rows,now):
    profile=cfg['profile']
    rule=cfg['accounts'][profile][cid]
    if not source_allowed(cfg,cid,'event') or not rule.get('deadlines',rule.get('events')) or not has_publishers(rule):
        return {}
    if ('event' not in inbox.runtime.auth_manager.account_profile(cfg['owner']).get('modules',[])
            or inbox.config()!=cfg or not allowed(inbox.runtime,cfg['owner'])):
        return {}
    guard=external_real_write_guard()
    if guard.get('mock_external') or not guard.get('real_write_allowed'):
        return {}
    room=digest(profile,cid)
    state=inbox.store.get_document(NS,room) or {'active':{},'entries':{},'jobs':[],'seen':{}}
    cutoff=max(inbox.cutoff(cfg,profile,cid),source_since(cfg,'event'))
    withdrawn={r['payload']['mid'] for r in inbox.store.list_documents(RECALLS)
               if r['payload'].get('room')==room}
    _apply_recalls(state,withdrawn,now)
    history={m['messageId']:m for m in rows if m['messageId'] not in withdrawn}
    # Keep monitoring previously notified messages across restart and outside the rolling hour.
    pending=[(mid,e) for mid,e in state['entries'].items() if e['late'] and e['stage']<4
             and is_publisher(rule, e['sender']) and mid not in history]
    history.update(inbox.archive.by_ids(room,[mid for mid,_ in pending],edited_only=True))
    due=[(mid,e) for mid,e in pending if now-e.get('checked',0)>=300 and e['sent']<now-3600]
    if due:
        _,e=min(due,key=lambda p:p[1].get('checked',0))
        at=e['sent']
        for _,other in pending:
            if at<=other['sent']<at+3600:
                other['checked']=now
        try:
            observed=time.time_ns()
            old=inbox.connector.messages(profile,cid,at-1,min(now,at+3600))
            inbox.archive.merge(room,old,observed)
            for m in old:
                if m['messageId'] in state['entries'] and m['messageId'] not in withdrawn:
                    history[m['messageId']]=m
        except Exception as exc:
            LOG.warning('历史超时消息复核延后 %s',type(exc).__name__)
    for msg in sorted(history.values(),key=lambda m:m['createTime']):
        mid=msg['messageId']
        if reserved(msg) or msg.get('messageType') not in ('text','richText') or not is_publisher(rule, msg.get('senderId')):
            continue
        if mid not in state['entries'] and mid in state['seen']:
            continue
        text=msg.get('text') or ''
        if not HEADER.match(text.strip()):
            continue
        meta=parse(inbox.runtime.service,text)
        if not meta:
            continue
        if mid not in state['entries']:
            state['seen'][mid]=timestamp(msg['createTime'])
        _classify(state,mid,msg,meta,timestamp(msg['createTime'])>=cutoff)
    keep={j['mid'] for j in state['jobs']}
    state['seen']={k:v for k,v in state['seen'].items() if now-v<86400}
    state['entries']={k:e for k,e in state['entries'].items()
                      if e['late'] or now-e['sent']<86400 or k in keep}
    state['active']={k:v for k,v in state['active'].items() if now-v['last']<86400}
    inbox.store.put_document(NS,room,state)
    deliver(inbox,cfg,room,state,rule)
    return {'overdue':sum(e['late'] for e in state['entries'].values()),'deadline_pending':len(state['jobs'])}
