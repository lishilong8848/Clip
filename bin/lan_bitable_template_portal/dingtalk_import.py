"""Import verified DingTalk originals without echoing them to a DingTalk robot."""
import re
import time
from upload_event_module.config import get_field_config, config
from upload_event_module.services.handlers import get_notice_handler, NoticePayload
from upload_event_module.services.service_registry import (
    create_bitable_record_fields, update_bitable_record_fields, query_record_by_id,
)
from upload_event_module.services.ali_confirmation import requires_ali_confirmation
from .identity_utils import canonical_target_record_id, maintenance_plan_period
from .dingtalk_connector import timestamp, formatted
from .dingtalk_inbox import digest, NS, RECALLS, allowed, is_publisher, source_allowed
from .dingtalk_reconcile import notice, normalized, body_text, field_name, NAME, HEADER, end_conflict
from .workbench_lite import NOTICE_TYPE_BY_WORK_TYPE
from .notice_history import ledger_timestamp
from .dingtalk_match import title_key, same_period

BIND = 'ding_notice_binding'


def observe(worker, msg, key):
    """Index trusted text even if the corresponding Lighthouse job has not started."""
    store = worker.store
    identity = 'observed:' + digest(worker.room,key)
    prior = store.get_document(BIND, identity) or {}
    if prior and prior['message'] != msg['messageId'] and prior['sent'] >= timestamp(msg['createTime']) - 86400:
        if not prior.get('ambiguous'):
            store.put_document(BIND, identity, {**prior,'ambiguous':True})
        return
    if prior.get('message') == msg['messageId']:
        return
    store.put_document(BIND, identity, {'message':msg['messageId'],'sender':msg['senderId'],
                                      'sent':timestamp(msg['createTime']), 'rule':digest(worker.rule)})


def earlier(runtime, text, action, target=''):
    """Return a receipt only while the original group and its publisher are still trusted."""
    key = notice(text)
    if not key or key[1] != action:
        return None
    from .dingtalk_inbox import Archive, ignored
    store = getattr(runtime,'state_store',None)
    if store is None:
        return None
    cfg = store.get_document(NS,'settings') or {}
    if not isinstance(cfg,dict) or not cfg.get('profile') or not allowed(runtime, cfg.get('owner')):
        return None
    profile = cfg['profile']
    matches = []
    for cid, rule in cfg['accounts'].get(profile,{}).items():
        if not (rule.get('time') or rule.get('events') and key[0]=='event' or rule.get('notices') and key[0]!='event'):
            continue
        room = digest(profile,cid)
        proof = store.get_document(BIND, 'observed:' + digest(room,key))
        if (not proof or proof.get('ambiguous') or proof.get('rule') != digest(rule)
                or not source_allowed(cfg,cid,key[0],proof['sent'])
                or store.get_document(RECALLS,digest(room,proof['message']))
                or proof.get('sent',0) < cfg.get('enabled_at',{}).get(room,0)
                or not is_publisher(rule, proof['sender']) or not 0 <= time.time()-proof['sent'] <= 86400):
            continue
        row = Archive(store.db_path).get(room,proof['message'])
        if not row or ignored(row) or row['_edits'] or notice(row.get('text'))!=key:
            continue
        binding = store.get_document(BIND,digest(room,proof['message'])) or {}
        if target and binding and binding['record'] != target:
            continue
        if action=='end' and (target or binding.get('record')):
            if end_conflict(store,key[0],target or binding['record'],proof['sent']):
                continue
        if key[0]=='event':
            link = store.get_document('ding_event_sources',digest(room,proof['message'])) or {}
            if link:
                binding = {'event':link['event_id']}
        matches.append({**proof,**binding,'at':formatted(proof['sent'])})
    return matches[0] if len(matches)==1 else None


def parse(service, msg):
    text = body_text(msg['text'])
    parsed = notice(text)
    if not parsed or parsed[0]=='event':
        return None
    work, action, _ = parsed
    kind = HEADER.match(text)[1] if work == 'power' else NOTICE_TYPE_BY_WORK_TYPE[work]
    mapping = get_field_config(kind)
    title = NAME.search(text)[1].strip().rstrip('；;')
    codes = service._building_codes_from_value(title)
    location = re.search(r'【(?:位置|地点|楼栋|机楼)】[：:\s]*([^【\n]+)',text)
    places = service._building_codes_from_value(location[1]) if location else []
    if codes and places and codes != places:
        return None
    codes = codes or places
    if not codes or not text.startswith('【'+kind+'】') or len(NAME.findall(text))!=1 or len(text)>15000:
        return None
    section = re.search(r'【(?:时间|发现故障时间|故障时间|发生故障时间)】\s*([^【\n]+)',text)
    if not section or not re.search(r'20\d\d[-年/.]',section[1]):
        return None
    payload = NoticePayload(text=text,buildings=codes,response_time=msg['createTime'])
    handler = get_notice_handler(kind)
    create = handler.build_create_fields(payload)
    fields = create if action=='start' else handler.build_update_fields(payload)
    fields = dict(fields)
    times = [mapping.get('plan_start'),mapping.get('plan_end')]
    if work=='repair':
        times=[mapping.get('fault_time')]
    if work=='change':
        times=[mapping.get('start_time')]
    window = [create.get(k) for k in times]
    if not all(window) or window[-1]<window[0] or not create.get(mapping['title']):
        return None
    stamp = timestamp(msg['createTime'])
    if work!='repair' and abs(stamp-window[0]/1000)>86400 and action=='start':
        return None
    name = field_name(work,action)
    if name and action!='update':
        fields[name]=stamp*1000
    if action!='start':
        fields.pop(mapping.get('actual_start') or mapping.get('start_time'),None)
    return {'work':work,'kind':kind,'title':title,'codes':codes,'action':action,'stamp':stamp,
            'mapping':mapping,'fields':fields,'window':window,'times':times,'text':text}


def _target_rows(worker, kind, work, names, cache):
    key = kind, tuple(names)
    if cache is not None and key in cache:
        return cache[key]
    service = worker.runtime.service
    table,app=config.get_table_id(kind),config.app_token
    if not table or not app:
        raise ValueError('未配置目标表')
    _,meta=service._load_table_fields(app_token=app,table_id=table,require_complete=True)
    if not all(k in meta for k in names):
        raise ValueError('目标表缺少唯一匹配字段')
    rows=service._search_table_records(app_token=app,table_id=table,meta_by_name=meta,work_type=work,
        notice_type=kind,field_names=list(dict.fromkeys(names)),limit=None,require_complete=True)
    if cache is not None:
        cache[key] = rows
    return rows


def resolve(worker, item, *, cache=None, closed_only=False):
    """Require a complete target read and an independent live check for unsaved local jobs."""
    service=worker.runtime.service
    kind,work,f=item['kind'],item['work'],item['mapping']
    names=[f['title'],f['building'],f['status'],*item['times']]
    if work == 'maintenance':
        names.append(f['actual_start'])
    rows = _target_rows(worker,kind,work,names,cache)
    def same(title):
        return bool(title and title_key(title)==title_key(item['title']))
    options=set()
    finished=set()
    for row in rows:
        values=row['raw_fields']
        if not same(service._repair_management_plain_text(values.get(f['title']))):
            continue
        buildings=service._building_codes_from_value(values.get(f['building']))
        if not buildings:
            return None
        if buildings!=item['codes']:
            continue
        actual=[ledger_timestamp(service,values.get(k)) for k in item['times']]
        exact=same_period(item,actual)
        done=service._target_status_is_finished(values.get(f['status']))
        if exact:
            options.add(row['record_id'])
            if done:
                finished.add(row['record_id'])
        elif work == 'maintenance' and any(
                stamp and formatted(stamp/1000)[:10] == formatted(item['window'][0]/1000)[:10]
                for stamp in (actual[0], ledger_timestamp(service, values.get(f['actual_start'])))):
            # A changed window on the same day is not proof of another occurrence.
            return None
        elif not done or not all(actual):
            # A separate day's ongoing task must not hide a uniquely closed occurrence.
            # This exception is strictly for read-only checks, never admission to a write.
            if (closed_only and all(actual)
                    and (actual[-1] < item['window'][0] or actual[0] > item['window'][-1])
                    and formatted(actual[0]/1000)[:10] != formatted(item['window'][0]/1000)[:10]):
                continue
            return None
    if closed_only:
        return next(iter(finished)) if len(options)==1 and options==finished else None
    active=worker.inbox.controller._get_ongoing('ALL',require_available=True,include_images=False)
    for row in active:
        if service._item_work_type(row)!=work or not same(row.get('title')):
            continue
        buildings=service._building_codes_from_request_payload(row)
        if buildings and buildings!=item['codes']:
            continue
        if not buildings or canonical_target_record_id(row) not in options:
            return None
    if len(options)>1:
        return None
    return next(iter(options),'')


def read(worker, item, target):
    ok, record=query_record_by_id(target,item['kind'])
    if not ok or not isinstance(record,dict) or record.get('record_id')!=target:
        raise ValueError('目标记录未确认')
    fields=record['fields']
    service=worker.runtime.service
    f=item['mapping']
    if (service._building_codes_from_value(fields.get(f['building']))!=item['codes']
            or title_key(service._repair_management_plain_text(fields.get(f['title'])))!=title_key(item['title'])):
        raise ValueError('目标记录标识已变化')
    return fields


def in_notice_window(service, item, fields, *, closed=False):
    """Verify the planned occurrence and bound the group timestamp by the actual lifecycle."""
    mapping = item['mapping']
    if not same_period(item,[ledger_timestamp(service,fields.get(k)) for k in item['times']]):
        return False
    start = ledger_timestamp(service,fields.get(mapping.get('actual_start') or mapping.get('start_time')))
    end = ledger_timestamp(service,fields.get(mapping.get('actual_end') or mapping.get('end_time')))
    stamp = item['stamp'] * 1000
    return bool(start and start <= stamp and (stamp <= end if end else not closed))


def link_maintenance_plan(worker, target, msg, action, *, values=None):
    """Attach only an unambiguous plan. The timeline still owns all time corrections."""
    service = worker.runtime.service
    if not (worker.rule.get('time') and getattr(service, 'app_token', '') and
            getattr(service, 'table_id', '') and msg.get('text')):
        return True
    identity = worker.store.resolve_notice_identity(work_type='maintenance', target_record_id=target) or {}
    if identity.get('source_record_id'):
        return True  # existing bindings get independently checked by the timeline
    if (msg.get('_edits') or not is_publisher(worker.rule, msg.get('senderId'))
            or msg.get('messageType') not in ('text','richText') or not worker.accepts(msg,'maintenance')):
        return False
    item = parse(service, msg)
    if not item or item['work'] != 'maintenance' or item['action'] != action:
        return False
    if values is None:
        values = read(worker, item, target)
    window = [ledger_timestamp(service, values.get(k)) for k in item['times']]
    if not same_period(item, window):
        return False
    key = service._maintenance_binding_key(values)
    text = service._repair_management_plain_text
    specialty = text(values.get('专业')).strip()
    if not key or not specialty or key[2] not in {'monthly','quarterly','semiannual','annual'}:
        return True  # no reliable plan identity, retain the ordinary notice-only path
    worker.guard('maintenance')
    worker.timeline._authorize_group(worker.session, 'maintenance', {}, values)
    date = formatted(window[0]/1000)
    month = f'{int(date[5:7])}月'
    matches = []
    for row in service._read_maintenance_plan_month(month):
        plan = row.get('raw_fields') or {}
        if (service._building_codes_from_value(plan.get('楼栋')) == list(key[1])
                and service._maintenance_binding_key(plan, source=True) == key
                and maintenance_plan_period(row)[1] in ('', date[:7])
                and text(plan.get('专业类别')).strip() == specialty):
            matches.append((row['record_id'], plan))
    if not matches:
        return True
    if len(matches) != 1:
        return False
    source, plan = matches[0]
    if not service.maintenance_execution_matches(plan, values):
        return False
    sent = item['stamp'] * 1000
    started = ledger_timestamp(service, values.get('实际开始时间'))
    ended = ledger_timestamp(service, values.get('实际结束时间'))
    if action == 'end':
        if (not service._target_status_is_finished(values.get('维保状态')) or sent <= started
                or not ledger_timestamp(service, plan.get('实际开始时间'))):
            return False
    elif formatted(item['stamp'])[:10] != date[:10] or (ended and sent >= ended):
        return False
    previous = ended if action == 'end' else started
    if previous and abs(previous - sent) > 12*3600000:
        return False
    worker.timeline._authorize_group(worker.session, 'maintenance', {}, plan)
    payload = dict(work_type='maintenance', notice_type=item['kind'], source_work_type='maintenance',
                   source_app_token=service.app_token, source_table_id=service.table_id, source_record_id=source,
                   target_app_token=config.app_token, target_table_id=config.get_table_id(item['kind']),
                   target_record_id=target, record_id=target, title=item['title'], building_codes=item['codes'],
                   maintenance_cycle=text(plan.get('维护周期')), plan_month=month,
                   start_time=date, end_time=formatted(window[1]/1000), status=text(values.get('维保状态')),
                   ding_plan_window=[ledger_timestamp(service, plan.get(k))
                                     for k in ('计划开始维护时间','计划结束维护时间')])
    payload['_source_period'] = service.notice_source_period_snapshot(payload, source_fields=plan)
    worker.guard()
    return worker.store.link_ding_maintenance_plan(payload)


def existing_event(worker, meta, cache):
    from .dingtalk_match import event_identity
    service = worker.runtime.service
    kind = '事件通告'
    f = get_field_config(kind)
    if not all(meta.get(k) for k in ('occurrence_time','building','level','summary')):
        return None
    names = [f[k] for k in ('occurrence_time','building','level','alarm_desc')]
    matches = {r['record_id'] for r in _target_rows(worker,kind,'event',names,cache)
               if event_identity(service,meta,r['raw_fields'],f)}
    if len(matches) != 1:
        return None
    target = matches.pop()
    ok, record = query_record_by_id(target,kind)
    if not ok or not record or record.get('record_id') != target:
        raise ValueError('事件记录未读回')
    values = record['fields']
    return (target, values) if event_identity(service,meta,values,f) else None


def historical_target(worker, msg, parsed, cache):
    """Read existing records only. Never use ingest/projection for a missed notice."""
    from .event_notice_delivery import SCOPES
    from .event_notice_web import parse_event_metadata
    work, action = parsed[:2]
    service = worker.runtime.service
    name = field_name(work, action)
    sent = timestamp(msg['createTime'])
    if not name and not (work!='event' and action=='update'):
        return None
    if work == 'event':
        meta = parse_event_metadata(service,msg['text'],SCOPES)
        match = existing_event(worker,meta,cache)
        if not match:
            return None
        target, values = match
    else:
        item = parse(service,msg)
        if not item:
            return None
        target = resolve(worker,item,cache=cache)
        if not target:
            return None
        values = read(worker,item,target)
        if not same_period(item,[ledger_timestamp(service,values.get(k)) for k in item['times']]):
            return None
        if action == 'end' and not values.get(name) and not service._target_status_is_finished(
                values.get(item['mapping']['status'])):
            return None
    current = values.get(name)
    if action != 'update':
        prior = ledger_timestamp(service,current)
        if current and (not prior or abs(prior - sent*1000) > 12*3600000):
            return None
    return dict(work=work,record=target,action=action,field=name,created=sent,
                op='backfill:'+digest(work,target,action,sent),baseline=current,
                title=NAME.search(msg['text'])[1].strip().rstrip('；;'))


def _in_flight(worker, item):
    """Wait only for a competing submission of this notice, not every new group message."""
    wanted = notice(item['text'])
    service = worker.runtime.service
    if hasattr(service, '_jobs_lock'):
        with service._jobs_lock:
            for job in service._jobs.values():
                if job.get('phase') in ('success','failed','cancelled'):
                    continue
                prepared = job.get('prepared') or {}
                request = job.get('request') or {}
                if notice(prepared.get('text') or request.get('text')) == wanted:
                    return True
    for op in worker.store.list_notice_remote_operations(limit=100, newest_first=True):
        if op.get('status') not in ('intent','executing','verified','remote_written'):
            continue
        req = op.get('request') or {}
        result = op.get('result') or {}
        if notice((result.get('robot_payload') or {}).get('text') or req.get('text')
                  or (req.get('patch') or {}).get('text')) == wanted:
            return True
    return False


def personal_source_allowed(runtime, job):
    """A queued notification must still belong to the same account, room and trusted sender."""
    source = job.get('ding_source') or {}
    if not source:
        return False
    cfg = runtime.state_store.get_document(NS, 'settings') or {}
    profile, cid = cfg.get('profile'), source['cid']
    rule = cfg.get('accounts', {}).get(profile, {}).get(cid, {})
    request = job['request']
    return (cfg.get('owner') == request.get('_auth_open_id') and digest(profile,cid) == source['room']
            and allowed(runtime, request['_auth_open_id'])
            and source['sent'] >= cfg.get('enabled_at', {}).get(source['room'],0)
            and rule.get('notices') and is_publisher(rule,source['sender'])
            and source_allowed(cfg,cid,request['work_type'],source['sent'])
            and not runtime.state_store.get_document(RECALLS,source['key']))


def _queue_personal(worker, item, hit, msg):
    """A verified archive needs only the same durable personal outbox as a web notice."""
    from upload_event_module.services.notice_cycle_warnings import maintenance_reminder_text

    runtime, store = worker.runtime, worker.store
    service = runtime.service
    job_id, target = hit['op'], hit['record']
    worker.guard(item['work'])
    if not worker.accepts(msg, item['work']) or not is_publisher(worker.rule, msg.get('senderId')):
        raise ValueError('通告来源已变化')
    if not service.get_job(job_id):
        _, recipients, error = service._recipients_for_building_codes(item['codes'])
        if error or not recipients:
            raise ValueError('未核实楼栋接收人')
        identity = store.resolve_notice_identity(work_type=item['work'], target_record_id=target) or {}
        request = {'work_type':item['work'], 'notice_type':item['kind'], 'action':item['action'],
                   'target_record_id':target, 'record_id':target, 'operation_id':job_id,
                   'source_record_id':identity.get('source_record_id',''), '_auth_open_id':worker.owner,
                   'scope':item['codes'][0] if len(item['codes'])==1 else 'ALL'}
        snapshot = {'job_id':job_id, 'text':item['text'], 'recipients':recipients, 'request':request,
                    'delivery_text':maintenance_reminder_text(item['kind'],identity.get('maintenance_cycle'),item['text']),
                    'next_check_at':0}
        snapshot['signature'] = service._action_message_signature(snapshot)
        now = time.time()
        job = {'job_id':job_id, 'phase':'success', 'archive_state':'synced', 'execution_origin':'dingtalk',
               'created_at':formatted(now), 'updated_at':formatted(now), 'accepted_at':now,
               'request':request, 'message_signature':snapshot['signature'], 'message_delivery_state':'pending',
               '_notice_personal_staging_pending':snapshot,
               'ding_source':{'key':digest(worker.room,msg['messageId']), 'cid':worker.cid,
                              'room':worker.room,'sender':msg['senderId'],'sent':item['stamp']}}
        with service._jobs_lock:
            if not service.get_job(job_id):
                service._persist_action_job_locked(job)
                service._jobs[job_id] = job
    job = service.get_job(job_id) or {}
    if (job.get('execution_origin')!='dingtalk' or (job.get('request') or {}).get('target_record_id')!=target
            or (job.get('ding_source') or {}).get('key')!=digest(worker.room,msg['messageId'])):
        raise ValueError('个人通知任务与原通告不一致')
    hit['personal_job'] = job_id
    runtime.dispatch_notice_personal_messages()


def projection(worker, item, target, values):
    runtime=worker.runtime
    service=runtime.service
    work,kind=item['work'],item['kind']
    identity=worker.store.resolve_notice_identity(work_type=work,target_record_id=target) or {}
    row=service._normalize_record({'record_id':target,'fields':values},work_type=work,notice_type=kind)
    payload=service._target_snapshot_active_payload(work_type=work,notice_type=kind,target_record=row,identity=identity)
    payload.update(target_record_id=target,record_id=target,work_type=work,notice_type=kind,ui_only=True,
                   text=item['text'],origin='portal',ding_origin=True,_has_unuploaded_changes=False)
    active=payload.get('active_item_id') or target
    payload['active_item_id']=active
    if item['action']=='end':
        worker.store.delete_qt_active_item_and_enqueue(active_item_id=active,record_id=target,
            payload={'kind':'active_delete','payload':{'active_item_id':active,'record_id':target,'notice_type':kind}})
        service._mark_local_notice_finished_from_target(payload,ended_at=formatted(item['stamp']))
    else:
        worker.store.upsert_qt_active_item(payload,section='other',origin='portal')
        worker.store.enqueue_outbox_event('qt_action',{'kind':'active_upsert','payload':{'item':{
             'active_item_id':active,'record_id':target,'notice_type':kind,'section':'other','origin':'portal','payload':payload}},
             'idempotency_key':'ding-import:'+digest(work,target,item['text'])})
    if item['action'] in ('start','end') and identity.get('source_record_id'):
        runtime._queue_source_end_sync({**payload,'operation_id':digest(work,target,item['text'])},target,kind,
                                       start_only=item['action']=='start')
    service.clear_target_record_cache()
    runtime.clear_payload_cache()


def ingest(worker, msg, *, expected_target=''):
    worker.sync_stage = 'parse'
    item=parse(worker.runtime.service,msg)
    if not item:
        return 'review'
    work,kind,action,f=item['work'],item['kind'],item['action'],item['mapping']
    if work not in worker.runtime.auth_manager.account_profile(worker.owner).get('modules',[]):
        return 'review'
    mid=digest(worker.room,msg['messageId'])
    signature=digest(kind,item['codes'],normalized(item['title']),item['window'])
    worker.sync_stage = 'access'
    worker.guard(work)
    seen=worker.store.get_document(BIND,mid)
    if seen and (seen.get('action')!=action or seen.get('work')!=work
                 or expected_target and seen.get('record')!=expected_target):
        worker.sync_stage='identity'
        return 'review'
    if seen and seen.get('done'):
        return 'bound'
    worker.sync_stage = 'lookup'
    target=resolve(worker,item,cache=getattr(worker,'target_cache',None))
    if target is None or seen and target and target!=seen['record'] or expected_target and target!=expected_target:
        worker.sync_stage='identity'
        return 'review'
    previous=worker.store.get_document(BIND,'occurrence:'+signature) or {}
    if expected_target and previous.get('mid') and previous['mid']!=mid:
        prior=worker.store.get_document(BIND,previous['mid']) or {}
        if prior.get('created',0)>=item['stamp'] or prior.get('action')=='end':
            worker.sync_stage='time_conflict'
            return 'review'
    if expected_target and any(
            op.get('operation_type') in ('update','qt_update','end','qt_end') and
            op.get('status') not in ('failed','cancelled') and op.get('created_at',0)>item['stamp']
            for op in worker.store.list_notice_remote_operations_for_target(expected_target)):
        worker.sync_stage='time_conflict'
        return 'review'
    if previous and previous['record']!=target:
        if not target and previous.get('mid')==mid and previous.get('created'):
            # A new row can be visible by ID before it reaches Bitable search.
            target=previous['record']
        else:
            return 'review'
    created=bool(previous.get('created') and previous.get('mid') == mid)
    if not target:
        if action!='start' or seen:
            worker.sync_stage='no_target'
            return 'review'
        if _in_flight(worker,item):
            worker.sync_stage = 'busy'
            return 'pending'
        worker.sync_stage = 'create'
        worker.guard(work)
        ok,target=create_bitable_record_fields(kind,item['fields'],client_token='dws-'+signature,
                                              audit_action='钉钉原通告登记')
        if not ok or not isinstance(target,str) or not target.startswith('rec'):
            raise ValueError('等待新增核验')
        created=True
        worker.store.put_document(BIND,'occurrence:'+signature,{'record':target,'created':True,'mid':mid})
        if hasattr(worker,'target_cache'):
            worker.target_cache.clear()
    worker.sync_stage = 'busy'
    lock,owner,error=worker.runtime._acquire_event_operation_lock(
        {'work_type':work,'notice_type':kind,'target_record_id':target},action_type='ding_bind',target_record_id=target)
    if error:
        raise ValueError('通告正在办理')
    try:
        worker.sync_stage = 'verify'
        fields=read(worker,item,target)
        end=f.get('actual_end') or f.get('end_time')
        start=f.get('actual_start') or f.get('start_time')
        actual=ledger_timestamp(worker.runtime.service,fields.get(start))
        if action!='start' and (not actual or actual>item['stamp']*1000):
            return 'review'
        done=worker.runtime.service._target_status_is_finished(fields.get(f['status']))
        if action=='end':
            conflict=end_conflict(worker.store,work,target,item['stamp'])
            if conflict:
                return conflict
            if not done and not seen and any(
                    op.get('operation_type') in ('end','qt_end') and op.get('status')=='completed'
                    for op in worker.store.list_notice_remote_operations_for_target(target)):
                return 'review'
        if done and action!='end':
            # Late starts/updates must never resurrect an item in either active list.
            conflict=end_conflict(worker.store,work,target,item['stamp'])
            if conflict:
                return conflict
            if action=='update' and not in_notice_window(worker.runtime.service,item,fields,closed=True):
                worker.sync_stage='time_conflict'
                return 'review'
        hit={'work':work,'record':target,'title':item['title'],'action':action,'op':'import:'+digest(signature,action,mid if action=='update' else ''),
             'field':field_name(work,action),'created':item['stamp'],'baseline':None}
        if seen and seen.get('import_applied'):
            hit['import_applied']=True
        # A completed Lighthouse notice has already run its close workflow. Only
        # a previously interrupted import of this same message needs projection.
        resume_end = (action=='end' and seen and (seen.get('import_applied') or (
            seen.get('expected_patch') and all(fields.get(k)==v for k,v in seen['expected_patch'].items()))))
        if done and action=='update' and not hit['field']:
            worker.store.put_document(BIND,mid,{**hit,'done':True,'closed':True})
            return 'bound'
        if (action=='start' and not created or done and not resume_end):
            if not same_period(item,[ledger_timestamp(worker.runtime.service,fields.get(k)) for k in item['times']]):
                return 'review'
            if done:
                hit['closed']=True
            prior_time=ledger_timestamp(worker.runtime.service,fields.get(hit['field']))
            if action!='update' and not prior_time and (not done or fields.get(hit['field']) not in (None,'',[])):
                return 'review'
            if action!='update' and prior_time and abs(prior_time-item['stamp']*1000)>12*3600000:
                return 'review'
            # Timeline owns this same record lock during its revision check and linked writes.
            worker.runtime._release_event_operation_lock(lock,owner)
            lock=None
            worker.sync_stage='timeline'
            hit['baseline']=fields.get(hit['field']) if action=='update' else prior_time
            corrected=worker.correct(hit,msg,historical=action=='update')
            if corrected!='synced':
                return corrected
            worker.store.put_document(BIND,mid,{**hit,'done':True})
            return 'bound'
        if not same_period(item,[ledger_timestamp(worker.runtime.service,fields.get(k)) for k in item['times']]):
            return 'review'
        def checkpoint(written):
            undo=(seen or {}).get('undo_id')
            if not undo and hasattr(worker.runtime,'_create_backend_undo_checkpoint'):
                binding=worker.store.resolve_notice_identity(work_type=work,target_record_id=target) or {}
                context={**binding,'work_type':work,'notice_type':kind,'target_record_id':target,
                         'record_id':target,'action':action,'title':item['title'],'text':item['text'],
                         'building_codes':item['codes'],'building':'、'.join(item['codes']),
                         'active_item_id':binding.get('active_item_id') or target,'_auth_open_id':worker.owner}
                undo=worker.runtime._create_backend_undo_checkpoint(action,context,remote_missing=action=='start',
                    remote_fields={} if action=='start' else fields,job_id=hit['op'])
            if undo:
                hit['undo_id']=undo
                worker.store.mark_notice_undo_action(undo,'available',payload_patch={'target_written_fields':written})
                worker.store.put_document(BIND,mid,hit)
        if seen and seen.get('undo_id'):
            hit['undo_id']=seen['undo_id']
        if action=='start' and created:
            hit['import_applied']=True
            checkpoint(item['fields'])
        worker.store.put_documents(BIND,{mid:hit,'occurrence:'+signature:{'record':target,'created':created,'mid':mid}})
        if action!='start' and not done:
            if fields.get(end) or fields.get('是否涉及重要操作'):
                worker.sync_stage='operation'
                return 'review'
            if action=='end':
                if requires_ali_confirmation(kind,fields) and (not fields.get('阿里确认截图') or fields.get('H楼确认') is not True):
                    worker.sync_stage='approval'
                    return 'review'
                if f.get('site_images') and not fields.get(f['site_images']):
                    worker.sync_stage='photos'
                    return 'review'
            permitted={f.get(k) for k in ('status','progress','actual_end','end_time','update_time','today_in_progress')}
            patch={k:v for k,v in item['fields'].items() if k in permitted and v is not None and fields.get(k)!=v}
            if action=='update' and f.get('update_time'):
                from upload_event_module.services.handlers.base import notice_field_text
                name=f['update_time']
                lines=notice_field_text(fields.get(name)).splitlines()
                joined='\n'.join(dict.fromkeys([*lines,formatted(item['stamp'])]))
                if joined!='\n'.join(lines):
                    patch[name]=joined
                else:
                    patch.pop(name,None)
            if patch:
                worker.sync_stage = 'update'
                worker.guard(work)
                hit['expected_patch']=patch
                checkpoint(patch)
                worker.store.put_document(BIND,mid,hit)
                ok,_=update_bitable_record_fields(target,kind,patch)
                if not ok:
                    raise ValueError('未确认更新')
                fields=read(worker,item,target)
                if any(fields.get(k)!=v for k,v in patch.items()):
                    raise ValueError('未确认回读')
                hit.pop('expected_patch', None)
                hit['import_applied']=True
                worker.store.put_document(BIND,mid,hit)
                if hasattr(worker,'target_cache'):
                    worker.target_cache.clear()
        if seen and seen.get('expected_patch') and all(
                fields.get(k)==v for k,v in seen['expected_patch'].items()):
            hit['import_applied']=True
        if created and actual!=item['stamp']*1000:
            raise ValueError('未确认原发送时间')
        worker.sync_stage = 'plan'
        if (work == 'maintenance' and action in ('start','end')
                and not link_maintenance_plan(worker, target, msg, action, values=fields)):
            return 'review'
        if created or action!='start' or seen and not seen.get('done'):
            worker.sync_stage = 'projection'
            projection(worker,item,target,fields)
        if hit.get('import_applied') and worker.rule.get('notices'):
            worker.sync_stage = 'personal'
            _queue_personal(worker,item,hit,msg)
        worker.store.put_document(BIND,mid,{**hit,'done':True})
        return 'bound'
    finally:
        if lock is not None:
            worker.runtime._release_event_operation_lock(lock,owner)
