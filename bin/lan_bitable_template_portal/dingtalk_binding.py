"""Bind an archived message to an existing notice. Never enqueue notice delivery."""
import re
import time
from .dingtalk_connector import timestamp, formatted
from .dingtalk_inbox import digest, version, DingTalkError, source_allowed, RECALLS, ignored
from .dingtalk_match import progress_times, replace_progress
from .dingtalk_reconcile import (notice, NAME, field_name, Reconcile, end_conflict, RECEIPTS,
                                NOTICE_TYPE_BY_WORK_TYPE, query_record_by_id, update_bitable_record_fields)
from .dingtalk_import import BIND
from .notice_history import NAMESPACE, ledger_timestamp
from .portal_service import external_real_write_guard
from upload_event_module.services.handlers.base import notice_field_text

MANUAL = 'ding_manual_binding'


def review(inbox, session, body):
    owner=session['user']['open_id']
    profile,cid=body.get('profile'),body.get('cid')
    items=body.get('items')
    if (not isinstance(profile,str) or not isinstance(cid,str) or not cid or
            not isinstance(items,list) or not 1<=len(items)<=100 or body.get('decision') not in ('ignore','restore')):
        raise DingTalkError('请在同一群选择 1 至 100 条待处理通告。')
    cfg=inbox.check(owner,profile)
    inbox.connector.group(profile,cid)
    room=digest(profile,cid)
    timeline=inbox.controller._ding_timeline_manager()
    timeline._write_access(session)
    selected={}
    checked_types=set()
    originals=inbox.archive.by_ids(room,[i['mid'] for i in items if isinstance(i,dict) and isinstance(i.get('mid'),str)])
    for item in items:
        if not isinstance(item,dict):
            raise DingTalkError('请重新选择通告。')
        mid,proof=item.get('mid'),item.get('proof')
        if not isinstance(mid,str) or not mid or mid in selected or not isinstance(proof,str):
            raise DingTalkError('待核对消息无效或重复。')
        msg=originals.get(mid)
        parsed=notice(msg.get('text')) if msg else None
        key=digest(room,mid)
        if (not parsed or msg.get('conversationId')!=cid or msg.get('messageType') not in ('text','richText')
                or not source_allowed(cfg,cid,parsed[0]) or
                any(inbox.store.get_document(ns,key) for ns in (RECALLS,BIND,MANUAL,'ding_event_sources','ding_notice_starts'))):
            raise DingTalkError('消息已绑定、撤回或不属于本群，请刷新。',409)
        if parsed[0] not in checked_types:
            timeline._user(session,parsed[0])
            checked_types.add(parsed[0])
        selected[mid]=proof
    if cfg!=inbox.check(owner,profile):
        raise DingTalkError('监听设置已变化，请刷新。',409)
    return inbox.archive.set_review(room,owner,selected.items(),body['decision']=='restore')


def source(inbox, owner, profile, cid, mid):
    from .dingtalk_ea118 import reserved
    cfg = inbox.check(owner,profile)
    inbox.connector.group(profile,cid)
    room = digest(profile,cid)
    if inbox.store.get_document(RECALLS,digest(room,mid)):
        raise DingTalkError('该消息已被撤回，不能再用于时间绑定。',409)
    msg = inbox.archive.get(room,mid)
    if msg and reserved(msg):
        raise DingTalkError('机器人告警仅作私聊提示，不作为正式通告时间依据。',409)
    if msg and ignored(msg):
        raise DingTalkError('请先恢复这条已忽略的通告，再进行绑定。',409)
    if not msg or msg.get('messageType') not in ('text','richText') or msg.get('conversationId') != cid:
        raise DingTalkError('请先读取原群当天的通告。')
    parsed = notice(msg.get('text'))
    if not parsed or not timestamp(msg.get('createTime')):
        raise DingTalkError('无法确认通告类型或钉钉发送时间。')
    if not source_allowed(cfg,cid,parsed[0]):
        raise DingTalkError('此分类已指定其他钉钉群，请从指定来源群选择原通告。',409)
    return cfg,room,msg,parsed[:2]


def update_text(work, target, name):
    kind = NOTICE_TYPE_BY_WORK_TYPE.get(work,'事件通告')
    ok, row = query_record_by_id(target,kind)
    if not ok or not isinstance(row,dict) or row.get('record_id') != target:
        raise DingTalkError('原进展记录未读回，请刷新。',409)
    return notice_field_text(row['fields'].get(name))


def bind(inbox, session, action, body):
    owner = session['user']['open_id']
    profile,cid,mid = (body.get(k) for k in ('profile','cid','mid'))
    if not all(isinstance(x,str) and 0<len(x)<=512 for x in (profile,cid,mid)):
        raise DingTalkError('请选择钉钉账号、群和消息。')
    cfg,room,msg,(work,phase) = source(inbox,owner,profile,cid,mid)
    timeline = inbox.controller._ding_timeline_manager()
    timeline._user(session,work)
    timeline._write_access(session)
    name = field_name(work,phase)
    if not name:
        raise DingTalkError('该类型没有独立的进展时间字段，不能覆盖开始或结束时间。')
    if action=='binding-targets':
        return timeline.list(session,work_type=work,q=str(body.get('q') or '')[:150].strip(),
                             page=min(10000,max(1,int(body.get('page') or 1))),page_size=20)
    target = body.get('target')
    if not isinstance(target,str) or not re.fullmatch(r'rec[A-Za-z0-9]+',target):
        raise DingTalkError('请选择已有通告。')
    sent = timestamp(msg['createTime'])
    key = digest(room,mid)
    line = body.get('line',-1) if phase=='update' else -1
    if type(line) is not int:
        raise DingTalkError('进展序号无效。')
    identifier = digest(work,target,phase,line)
    operation = 'ding_manual_'+digest(key,identifier)
    existing = inbox.store.get_document(BIND,key) or {}
    if existing and (existing.get('record')!=target or existing.get('action')!=phase):
        raise DingTalkError('消息已绑定另一条记录或环节，请先核对。',409)
    previous = inbox.store.get_document(MANUAL,key) or {}
    fingerprint = digest(version(msg),sent,msg['senderId'])
    if previous:
        if previous.get('op')!=operation or previous.get('version')!=fingerprint:
            raise DingTalkError('该消息已办理或原文发生变化，请核对原绑定。',409)
        if previous.get('done'):
            return {'done':True,'message':'这条通告已经核对过，无需重复回填。'}
    taken = inbox.store.get_document(MANUAL,'slot:'+identifier) or {}
    if taken and taken.get('key')!=key:
        raise DingTalkError('该时间已绑定其他钉钉消息，请先核对。',409)
    if phase=='end' and end_conflict(inbox.store,work,target,sent):
        raise DingTalkError('原通告正在办理或已经回退，暂不能回填。',409)
    detail = timeline.detail(session,work_type=work,record_id=target)
    record = detail['record']
    service = inbox.runtime.service
    title = NAME.search(msg['text'])[1]
    codes = service._building_codes_from_value(title)
    dest = service._building_codes_from_value(record.get('building'))
    if codes and dest and set(codes)!=set(dest):
        raise DingTalkError('原消息与所选记录的楼栋不一致。',409)
    field = next((x for x in detail['groups'][0]['fields'] if x['name']==name),None)
    if not field or not detail['editable'] or not field['editable'] or field.get('relation_blocked') or detail['warnings']:
        raise DingTalkError('；'.join(detail['warnings']) or (field or {}).get('reason') or '时间或关联记录尚不能安全修改。',409)
    links = field.get('linked_times',[])
    text = update_text(work,target,name) if phase=='update' else ''
    choices = progress_times(text)
    if phase=='update' and not choices:
        raise DingTalkError('该通告没有可核验的进展时间。')
    current = field.get('value')
    if phase=='update':
        current = ledger_timestamp(service,choices[line]) if 0<=line<len(choices) else None
    proof = digest(owner,operation,fingerprint,detail['revision'],text,cfg['revision'])
    if action=='binding-preview':
        return {'field':name,'old':current,'sent':msg['createTime'],'target':record,'links':links,
                'choices':choices,'proof':proof,'retry':bool(previous)}
    guard=external_real_write_guard()
    if guard.get('mock_external') or not guard.get('real_write_allowed'):
        raise DingTalkError('当前服务为只读验证模式。',403)
    if phase=='update' and not 0<=line<len(choices):
        raise DingTalkError('请选择要更正的进展序号。')
    if proof!=body.get('proof') or body.get('confirm') is not True:
        raise DingTalkError('请重新预览并确认最新的绑定信息。',409)
    # Never trust browser timestamps or an edited / recalled message from the archive.
    fresh = inbox.connector.messages(profile,cid,sent-2,sent+2)
    actual = next((x for x in fresh if x['messageId']==mid),None)
    if not actual or digest(version(actual),timestamp(actual['createTime']),actual['senderId'])!=fingerprint:
        raise DingTalkError('群消息已变化或无法回读，请刷新原消息。',409)
    if inbox.check(owner,profile)!=cfg:
        raise DingTalkError('账号或监听配置已改变，请刷新。',409)
    timeline._write_access(session)
    pending = previous or {'op':operation,'version':fingerprint,'owner':owner,'record':target,
                           'sent':sent,'line':line,'created':time.time(),'before':current,'text_hash':digest(text)}
    if phase=='update':
        newer=replace_progress(text,line,sent)
        if previous and digest(text) not in (pending['text_hash'],pending.get('after_hash')):
            raise DingTalkError('进展文本已变化，不能覆盖。',409)
        pending['after_hash']=digest(newer)
    inbox.store.put_documents(MANUAL,{key:pending,'slot:'+identifier:{'key':key}})
    if phase=='update':
        kind=NOTICE_TYPE_BY_WORK_TYPE.get(work,'事件通告')
        lock,token,error=inbox.runtime._acquire_event_operation_lock(
            {'work_type':work,'notice_type':kind,'target_record_id':target},
            action_type='ding_update_time',target_record_id=target)
        if error:
            raise DingTalkError('原通告正在办理，请稍后重新预览。',409)
        try:
            if update_text(work,target,name)!=text:
                raise DingTalkError('进展内容已更新，请重新核对。',409)
            if newer!=text:
                update_bitable_record_fields(target,kind,{name:newer})
                if update_text(work,target,name)!=newer:
                    raise DingTalkError('写入结果待回读，请重试原绑定。',503)
        finally:
            inbox.runtime._release_event_operation_lock(lock,token)
        inbox.runtime.clear_payload_cache()
    else:
        prior = inbox.store.get_document(NAMESPACE,'operation:'+operation)
        if prior:
            result = timeline.retry(session,operation)
        else:
            result = timeline.save(session,{'work_type':work,'record_id':target,'scope':'ALL',
                'operation_id':operation,'expected_revision':detail['revision'],
                'reason':'钉钉人工绑定 '+key[:16],'changes':{'target':{field['id']:sent*1000}}},sync_actual=True)
        if result['status']!='completed':
            raise DingTalkError('部分关联时间待核验，请继续原绑定。',409)
    hit = {'record':target,'work':work,'action':phase,'op':operation,'created':sent,'field':name,
           'title':record['title'],'done':True,'manual':True,'baseline':sent*1000}
    inbox.store.put_document(BIND,key,hit)
    summary_key='record:'+work+':'+target
    summary=inbox.store.get_document(RECEIPTS,summary_key) or {}
    summary[phase]=max(summary.get(phase,0),sent) if phase=='update' else sent
    inbox.store.put_document(RECEIPTS,summary_key,summary)
    inbox.archive.results(room,{mid:(digest(version(msg)),'synced')})
    inbox.store.put_document(MANUAL,key,{**pending,'done':True})
    return {'done':True,'message':'已绑定并回填钉钉发送时间，未重新发送通告。'}
