"""Handle explicit DWS group recalls. A missing history row is never a recall."""
import json
import logging
import re
import subprocess
import threading
import time

from .dingtalk_connector import command, timestamp
from .dingtalk_inbox import allowed, digest, has_publishers, is_publisher, source_allowed, RECALLS as NS
from .dingtalk_reconcile import Reconcile, notice
from .dingtalk_events import LINKS
from .dingtalk_import import BIND
from .event_notice_delivery import EventNoticeDelivery, OPS
from .portal_service import external_real_write_guard

LOG = logging.getLogger(__name__)
EVENT = 'user_im_message_recall_group'


class Review(Exception):
    pass


def enabled(rule):
    return rule.get('recalls', rule.get('events') or rule.get('notices')) and has_publishers(rule)


def receive(inbox, cfg, cid, event):
    profile = cfg['profile']
    mid = event.get('message_id')
    if (not enabled(cfg['accounts'].get(profile,{}).get(cid,{}))
            or event.get('type') not in (EVENT, 'recall') or event.get('conversation_id') != cid
            or not isinstance(mid,str) or not mid or len(mid)>512 or not event.get('event_id')
            or not event.get('recaller_open_dingtalk_id') or not event.get('recall_time')
            or inbox.stop.is_set() or cfg != inbox.config()):
        return
    room = digest(profile,cid)
    key = digest(room,mid)
    with inbox.lock:
        if inbox.store.get_document(NS,key):
            return
        job = dict(room=room,mid=mid,owner=cfg['owner'],by=event['recaller_open_dingtalk_id'],
                   revision=cfg['revision'],status='pending',at=time.time(),done=[])
        inbox.store.put_document(NS,key,job)
        inbox.wake.set()


def listen(inbox, cfg, cid, stream):
    # Per-profile, per-group subscription. Do not use the default profile or log CLI output.
    try:
        cmd=command()+['event','consume',EVENT,'--group',cid,'--profile',cfg['profile'],
                       '--duration','10m','--flatten','--format','ndjson']
        with subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0)) as proc:
            stream['proc']=proc
            if stream.get('closed') or inbox.stop.is_set():
                proc.terminate()
                return
            def diagnostics():
                for line in proc.stderr:
                    if b'[event] ready' in line:
                        stream['ready']=True
            threading.Thread(target=diagnostics,daemon=True).start()
            for raw in proc.stdout:
                if inbox.stop.is_set() or stream.get('closed'):
                    break
                try:
                    item=json.loads(raw)
                    if isinstance(item,dict):
                        receive(inbox,cfg,cid,item)
                except (ValueError,TypeError):
                    continue
    except Exception as exc:
        LOG.warning('钉钉撤回监听等待重连 %s',type(exc).__name__)
    finally:
        was_ready=stream.get('ready')
        stream['ready']=False
        stream['finished']=True
        if not stream.get('closed') and not inbox.stop.is_set() and was_ready:
            inbox.wake.set()


def subscriptions(inbox,cfg):
    guard=external_real_write_guard()
    profile=cfg.get('profile')
    wanted={}
    if (profile and not inbox.stop.is_set() and guard.get('real_write_allowed') and not guard.get('mock_external')
            and allowed(inbox.runtime,cfg.get('owner'))):
        wanted={cid:rule for cid,rule in cfg['accounts'].get(profile,{}).items() if enabled(rule)}
    with inbox.lock:
        for cid,stream in list(inbox.recall_streams.items()):
            if cid in wanted and stream['cfg']==cfg and not stream.get('finished'):
                continue
            stream['closed']=True
            proc=stream.get('proc')
            if proc and proc.poll() is None:
                try:
                    proc.terminate()
                except OSError:
                    LOG.warning('撤回订阅正在退出')
            inbox.recall_streams.pop(cid)
        for cid in wanted.keys()-inbox.recall_streams.keys():
            stream=inbox.recall_streams[cid]={'cfg':cfg}
            threading.Thread(target=listen,args=(inbox,cfg,cid,stream),daemon=True,name='ding-recall').start()


def withdraw(proof):
    from upload_event_module.services import robot_webhook as bot
    mid=proof.get('message_id','')
    app=proof.get('sender_app_id')
    if (not re.fullmatch(r'om_[a-zA-Z0-9_-]+',mid or '') or not app or not proof.get('chat_id')
            or app!=bot.current_app_credentials()[0]):
        raise Review('飞书原回执不完整或应用已变更')
    token,error=bot._get_tenant_access_token()
    if error or not token:
        raise RuntimeError('飞书未就绪')
    url='https://open.feishu.cn/open-apis/im/v1/messages/'+mid
    headers={'Authorization':'Bearer '+token}
    def deleted():
        reply=bot._request_json('GET',url,headers=headers,retries=0)
        items=(reply.get('data') or {}).get('items',[])
        if reply.get('code')!=0 or len(items)!=1:
            raise RuntimeError('飞书原消息待回读')
        item=items[0]
        if (item.get('message_id')!=mid or item.get('chat_id')!=proof['chat_id']
                or (item.get('sender') or {}).get('sender_type') not in (None,'app')):
            raise Review('飞书原会话不一致')
        return item.get('deleted') is True
    if deleted():
        return
    if app!=bot.current_app_credentials()[0]:
        raise Review('飞书应用已切换')
    result=bot._request_json('DELETE',url,headers=headers,retries=0)
    if result.get('code')!=0 and not deleted():
        raise Review('飞书未允许撤回，请核对消息时限和权限')


def receipt_list(store,job_id,operation):
    receipts=[]
    doc=store.get_document('notice_personal_delivery',job_id) if job_id else None
    if doc:
        receipts.extend(r for r in doc.get('results',{}).values() if r.get('ok'))
    task=store.get_notice_remote_operation(operation) or {}
    message_uuid=(task.get('result') or {}).get('robot_message_uuid')
    if message_uuid:
        for row in store.list_documents('feishu_public_delivery'):
            r=row['payload']
            if r.get('message_uuid')==message_uuid and r.get('status')=='sent':
                receipts.append(r.get('receipt') or {})
    return receipts


def latest(row,store):
    return next((key for key in reversed(row.get('operations',[]))
                 if (store.get_document(OPS,key) or {}).get('state')!='superseded'),None)


def event_plan(worker,msg,link,job):
    manager=EventNoticeDelivery(worker.runtime)
    event=link['event_id']
    row=manager.get(event)
    op=worker.store.get_document(OPS,link['op']) or {}
    intent=op.get('intent',{})
    if (not row or intent.get('event_id')!=event or link['sender']!=msg['senderId']
            or link['sent']!=timestamp(msg['createTime']) or notice(intent.get('text'))!=notice(msg['text'])
            or latest(row,worker.store)!=link['op'] or row.get('state')=='deleted' or op.get('state')=='superseded'):
        raise Review('原通告已变化或存在后续操作')
    if op.get('state')=='pending' and any(r.get('state')=='posting' for r in op['receipts'].values()):
        raise RuntimeError('原发送尚未完成')
    action=intent['action']
    if action=='start' and row['operations'][0]!=link['op']:
        raise Review('首条通告已有后续记录')
    job['proofs']=[r for k,r in op['receipts'].items() if k.startswith('feishu:') and r.get('state')=='sent']
    job['event']=event
    job['operation']=link['op']
    job['target']=row.get('target_record_id')
    job['action']=action
    job['scopes']=row['access_scopes']


def undo_event(worker,job):
    from .module_access import session_engineer_professions
    manager=EventNoticeDelivery(worker.runtime)
    event,opid=job['event'],job['operation']
    row=manager.get(event)
    op=worker.store.get_document(OPS,opid) or {}
    if (op.get('state')=='superseded' or row and row.get('state')=='deleted'):
        return
    def authorized(current):
        return (latest(current,worker.store)==opid and current.get('target_record_id')==job['target']
                and current.get('access_scopes')==job['scopes'])
    if not row or not authorized(row):
        raise Review('已有新操作，未自动覆盖')
    professions=session_engineer_professions(worker.runtime.auth_manager,worker.session)
    if job['action']=='start':
        manager.delete(event,worker.owner,authorized=authorized,professions=professions)
    elif row.get('ding_local_only') and not job.get('target'):
        # Local I2 has no Bitable end receipt to roll back. Restore its exact preceding version.
        from .event_notice_delivery import NS as EVENTS
        from .event_priority import STATE_LOCK
        with manager.lock('lane:'+event), manager.lock('sync:'+event), manager.lock('event:'+event):
            row=manager.get(event)
            op=worker.store.get_document(OPS,opid)
            if (not row or not authorized(row) or not row.get('ding_local_only')
                    or row['operations'][-1:]!=[opid] or len(row['operations'])<2):
                raise Review('本地事件已有变化')
            prior=worker.store.get_document(OPS,row['operations'][-2]) or {}
            if (prior.get('state')!='sent' or prior.get('intent',{}).get('event_id')!=event
                    or prior['intent']['action'] not in ('start','update')):
                raise Review('缺少上一条本地通告')
            row['operations'].pop()
            row.get('update_times',{}).pop(opid,None)
            row.pop('ended_at',None)
            row.update(state='active',text=prior['intent']['text'],qt_projection=None,
                       sequence=prior['sequence'],lifecycle_sequence=prior['sequence'],
                       ding_reopened=True,updated_at=time.time(),metadata_revision=row['metadata_revision']+1)
            if not row.get('manual_repair_decision'):
                row['metadata'].pop('transfer_to_overhaul',None)
                row.pop('repair_review',None)
            op['state']='superseded'
            with STATE_LOCK:
                worker.store.put_documents_atomic({(EVENTS,event):row,(OPS,opid):op,**manager._priority_documents(row)})
        manager._repair_qt_projection(row)
        worker.runtime.clear_payload_cache()
    elif job['action']=='end':
        token=manager.public(row).get('rollback_token')
        if not token:
            raise RuntimeError('结束回执尚未就绪')
        manager.rollback_end(event,token,worker.owner,row['access_scopes'],authorized=authorized,professions=professions)
    else:
        undo_event_update(worker,manager,event,opid,authorized,job)


def undo_event_update(worker,manager,event,opid,authorized,job):
    from .event_notice_delivery import NS as EVENTS
    from .event_priority import STATE_LOCK
    from upload_event_module.config import EVENT_NOTICE_FIELDS
    from upload_event_module.services.service_registry import query_record_by_id, update_bitable_record_fields
    from upload_event_module.services.handlers.base import notice_field_text
    with manager.lock('lane:'+event), manager.lock('sync:'+event), manager.lock('event:'+event):
        row=manager.get(event)
        op=worker.store.get_document(OPS,opid)
        if not authorized(row) or op['intent']['action']!='update' or row['state']!='active':
            raise Review('事件已有变化')
        prior=next((p for k in reversed(row['operations'][:row['operations'].index(opid)]) if (p:=worker.store.get_document(OPS,k))
                    and p.get('state')=='sent' and p['intent']['action'] in ('start','update')),None)
        if not prior or not row.get('update_times',{}).get(opid):
            raise Review('缺少上一条已确认通告')
        field=EVENT_NOTICE_FIELDS['progress_update']
        before=manager.system_fields(row).get(field,'')
        row['update_times'].pop(opid)
        after=manager.system_fields(row).get(field,'')
        target=row.get('target_record_id')
        if target:
            with manager.lock(target,target_lock=True):
                def read():
                    ok,record=query_record_by_id(target,'事件通告')
                    if not ok or not record or record.get('record_id')!=target:
                        raise RuntimeError('原事件待回读')
                    return notice_field_text(record['fields'].get(field))
                current=read()
                if current not in (before,after):
                    raise Review('进展时间已另行更改')
                if current!=after:
                    worker.guard('event')
                    update_bitable_record_fields(target,'事件通告',{field:after or None})
                    if read()!=after:
                        raise RuntimeError('进展修改待回读')
                row.setdefault('synced_fields',{})[field]=after or None
        row.update(text=prior['intent']['text'],qt_projection=None,sequence=prior['sequence'],lifecycle_sequence=prior['sequence'],
                   updated_at=time.time(),metadata_revision=row['metadata_revision']+1)
        row['operations']=row['operations'][:row['operations'].index(opid)]
        row['auto_dirty']=[name for name in row.get('auto_dirty',[]) if name!=field]
        op['state']='superseded'
        with STATE_LOCK:
            worker.store.put_documents_atomic({(EVENTS,event):row,(OPS,opid):op,**manager._priority_documents(row,time.time())})
    manager._repair_qt_projection(row)
    worker.runtime.clear_payload_cache()


def notice_plan(worker,msg,hit,job):
    from .dingtalk_reconcile import normalized, body_text
    if not hit or hit.get('manual') or not hit.get('done') or not hit.get('record'):
        raise Review('缺少原通告的自动绑定')
    work,action,_=notice(msg.get('text'))
    if (hit.get('work'),hit.get('action'))!=(work,action):
        raise Review('通告分类或阶段不一致')
    store=worker.store
    target=hit['record']
    operation=store.get_notice_remote_operation(hit['op']) or {}
    checkpoint_id=hit.get('undo_id') or (operation.get('result') or {}).get('undo_checkpoint_id')
    if checkpoint_id:
        checkpoint=store.get_notice_undo_action(checkpoint_id)
    else:
        if hit.get('op','').startswith(('backfill:','import:')):
            raise Review('只有时间关联，缺少原发送凭证')
        candidates=[u for u in store.list_notice_undo_actions(action_type=action,limit=1000)
                    if u.get('work_type')==work and u.get('target_record_id')==target and
                    (u.get('context') or {}).get('_remote_operation_id')==hit['op'] and
                    normalized(body_text((u.get('context') or {}).get('text')))==normalized(body_text(msg['text']))]
        checkpoint=candidates[0] if len(candidates)==1 else None
    if (not checkpoint or checkpoint.get('status')!='available' or checkpoint.get('work_type')!=work
            or checkpoint.get('target_record_id')!=target or checkpoint.get('action_type')!=action
            or not checkpoint.get('undo_id')):
        raise Review('未找到唯一有效的原回退点')
    job.update(target=target,action=action,checkpoint=checkpoint['undo_id'],operation=hit['op'],
               original_job=checkpoint.get('job_id'),time_field=hit.get('field'),sent=timestamp(msg['createTime']),
               proofs=receipt_list(store,checkpoint.get('job_id'),hit.get('op')))


def undo_notice(worker,job):
    undo=worker.store.get_notice_undo_action(job['checkpoint'])
    if not undo or undo.get('target_record_id')!=job['target'] or undo.get('work_type')!=job['work']:
        raise Review('原回退点不匹配')
    if undo.get('status')=='undone':
        return
    if undo.get('status')!='available' or undo.get('expires_at',0)<=time.time():
        raise Review('原回退点已失效')
    if any(u.get('target_record_id')==job['target'] and u.get('work_type')==job['work']
           and u.get('undo_id')!=undo['undo_id'] and u.get('created_at',0)>=undo['created_at']
           for u in worker.store.list_notice_undo_actions(created_after=undo['created_at'],limit=1000)):
        raise Review('原通告存在后续办理记录')
    if worker.runtime.service.paired_notice_undo(undo)[1]:
        raise Review('配对通告需要核实另一条消息后回退')
    field=job.get('time_field')
    written=undo.get('target_written_fields') or {}
    if field and field in written and job['action']=='end':
        from .dingtalk_reconcile import RECEIPTS
        proof=worker.store.get_document(RECEIPTS,'time:'+digest(job['work'],job['target'],job['operation'])) or {}
        if (proof.get('verified') and proof.get('message')==job['mid'] and proof.get('source')==job['room']
                and proof.get('sent')==job['sent']):
            worker.store.mark_notice_undo_action(job['checkpoint'],'available',
                payload_patch={'target_written_fields':{**written,field:job['sent']*1000}})
    result=worker.runtime.execute_notice_undo(undo['undo_id'],requested_by=worker.owner)
    if not result.get('ok'):
        raise RuntimeError('通告回退待确认')


def handle(worker,key,job):
    store=worker.store
    msg=worker.inbox.archive.get(worker.room,job['mid'])
    if not msg:
        # A stream notification can precede the commit of an in-flight history read.
        # Never infer an undo target from the sender or a nearby timestamp.
        if job.get('attempts',0)<4:
            return 'pending'
        if store.get_document(LINKS,key) or store.get_document(BIND,key):
            raise Review('原消息尚未归档，暂不回退关联记录')
        return 'ignored'
    parsed=notice(msg.get('text'))
    if not parsed:
        return 'ignored'
    work=parsed[0]
    if (worker.owner!=job['owner'] or worker.cfg['revision']!=job['revision']
            or msg.get('conversationId')!=worker.cid or not source_allowed(worker.cfg,worker.cid,work,timestamp(msg['createTime']))
            or not is_publisher(worker.rule, msg.get('senderId'))
            or not worker.rule.get('events' if work=='event' else 'notices')):
        return 'review'
    if key!=digest(worker.room,job['mid']) or msg.get('messageId')!=job['mid']:
        raise Review('原消息标识不一致')
    from .dingtalk_duplicates import STARTS
    if (store.get_document(STARTS,key) and not store.get_document(BIND,key)
            and not store.get_document(LINKS,key)):
        # The duplicate never created a notice. Its withdrawal cannot undo the original.
        return 'ignored'
    worker.guard(work)
    if 'action' not in job:
        job['work']=work
        if work=='event':
            link=store.get_document(LINKS,key)
            if not link:
                raise Review('事件原消息尚未绑定')
            event_plan(worker,msg,link,job)
        else:
            notice_plan(worker,msg,store.get_document(BIND,key),job)
        # Only individual messages correlated to this exact source, never a shared digest.
        job['proofs'].extend((store.get_document('ding_deadline_receipts',key) or {}).get('items',[]))
        store.put_document(NS,key,job)
    if job.get('work')!=work or job.get('action')!=parsed[1]:
        raise Review('原通告阶段发生变化')
    if not job.get('rolled_back'):
        worker.guard(work)
        if work=='event':
            undo_event(worker,job)
        else:
            undo_notice(worker,job)
        job['rolled_back']=True
        store.put_document(NS,key,job)
    if job.get('target') and not job.get('released'):
        from .dingtalk_reconcile import RECEIPTS
        summary_key='record:'+work+':'+job['target']
        summary=store.get_document(RECEIPTS,summary_key) or {}
        action=job['action']
        if summary.get(action)==timestamp(msg['createTime']):
            summary.pop(action)
            if action=='update':
                times=[v['payload']['sent'] for v in store.list_documents(RECEIPTS,key_prefix='time:')
                       if v['payload'].get('action')=='update' and v['payload'].get('verified')
                       and v['payload'].get('target')==job['target'] and v['payload'].get('work')==work
                       and not store.get_document(NS,digest(v['payload']['source'],v['payload']['message']))]
                if times:
                    summary[action]=max(times)
            store.put_document(RECEIPTS,summary_key,summary)
        job['released']=True
        store.put_document(NS,key,job)
    if job.get('original_job'):
        store.put_document('ding_recalled_notice_jobs',job['original_job'],{'key':key})
        for receipt in receipt_list(store,job['original_job'],job['operation']):
            if receipt not in job['proofs']:
                job['proofs'].append(receipt)
    pending=False
    for proof in job['proofs']:
        if proof.get('message_id') in job['done']:
            continue
        try:
            worker.guard(work)
            withdraw(proof)
        except Exception:
            pending=True
            continue
        job['done'].append(proof['message_id'])
        store.put_document(NS,key,job)
    return 'pending' if pending else 'completed'


def drain(inbox,cfg,now):
    profile=cfg['profile']
    rooms={digest(profile,c):c for c,r in cfg['accounts'][profile].items() if enabled(r)}
    for row in inbox.store.list_documents(NS):
        job=row['payload']
        cid=rooms.get(job['room'])
        if not cid or job['status']!='pending' or now<job.get('due',0):
            continue
        if inbox.stop.is_set() or cfg!=inbox.config():
            return
        key=digest(job['room'],job['mid'])
        try:
            status=handle(Reconcile(inbox,cfg,cid),key,job)
        except Review as exc:
            status='review'
            job['reason']=str(exc)
        except Exception as exc:
            LOG.warning('钉钉撤回联动待核对 %s',type(exc).__name__)
            status='pending'
        if status=='pending':
            job['attempts']=job.get('attempts',0)+1
            job['due']=now+60
            if job['attempts']>=5:
                status='review'
        job['status']=status
        inbox.store.put_document(NS,key,job)
