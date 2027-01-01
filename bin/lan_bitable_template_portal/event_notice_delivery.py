"""Event text delivery and optional Bitable metadata are separate durable jobs."""
import copy
import hashlib
import json
import logging
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext

from .portal_service import PortalError,external_real_write_guard
from .dingtalk_notices import DingTalkNotices,DingTalkError
from upload_event_module.config import EVENT_NOTICE_FIELDS,EVENT_LEVEL_OPTIONS,EVENT_SOURCE_OPTIONS,SPECIALTY_OPTIONS,config

NS='web_event_notices'
OPS='web_event_deliveries'
PREFS='web_event_defaults'
CHANNEL='web_event_messages'
FIELD_NAMES={'summary':'告警描述','building':'楼栋','specialty':'专业','level':'事件等级','event_source':'事件发现来源','occurrence_time':'事件发生时间'}
EDITABLE=set(FIELD_NAMES)|{'transfer_to_overhaul','recover_time'}
SCOPES=('110','A','B','C','D','E','H')


def missing(metadata):
    return [label for key,label in FIELD_NAMES.items() if not metadata.get(key)]

def pending_end_rollback(store,target):
    if not target:return False
    return any((store.get_document(NS,key) or {}).get('end_rollback',{}).get('state')=='pending'
               for key in [*store.web_event_owners(target),'remote_'+target])


def scan_event_id(code,text):
    content=json.dumps([code,text],ensure_ascii=False,separators=(',',':')).encode()
    return 'web_'+hashlib.sha256(b'alarm-scan-event\0'+content).hexdigest()[:32]


def feishu_destination(text,info=None):
    from upload_event_module.services.handlers.event_notice import EventNoticeHandler
    from upload_event_module.core.parser import extract_event_info
    # Reuse Qt's routing only. Never map pasted text to editable Bitable fields.
    handler=EventNoticeHandler()
    if info is None:info=extract_event_info(text) or {}
    heading=handler._extract_section(text,'标题') or handler._extract_section(text,'名称') or str(info.get('title') or '') or (text.splitlines() or [''])[0]
    explicit=handler._extract_section(text,'事件等级') or handler._extract_section(text,'等级')
    level=handler._normalize_event_level(explicit or str(info.get('level') or ''),heading)
    if handler._route_event_group_level(level)!='I3':return None
    return {'id':'i3','name':str(config.group_name_event_i3 or '')}


def alarm_feishu_destination(level, *, required=True):
    group = 'i3' if level == 'I3' else 'i2'
    name = str(getattr(config,'group_name_event_'+group) or '').strip()
    if required and not name:
        raise ValueError(f'请先配置飞书{group.upper()}事件群。')
    return {'id':group,'name':name}


class EventNoticeDelivery:
    def __init__(self,runtime):
        self.runtime=runtime;self.store=runtime.state_store
        self.ding=DingTalkNotices(self.store)

    @contextmanager
    def lock(self,key,ttl=120,*,target_lock=False):
        owner=uuid.uuid4().hex;name=('event:target:' if target_lock else 'web-event:')+key
        deadline=time.monotonic()+3
        while True:
            ok,_=self.store.acquire_notice_operation_lock(name,owner=owner,action='event_web',ttl_seconds=ttl)
            if ok:break
            if time.monotonic()>=deadline:raise PortalError('该事件正在保存，请稍后重试原操作。')
            time.sleep(.02)
        try:yield
        finally:self.store.release_notice_operation_lock(name,owner)

    def get(self,event_id):return self.store.get_document(NS,event_id)

    def canonical_id(self,event_id):
        target=event_id.removeprefix('remote_')
        owners=self.store.web_event_owners(target)
        if len(owners)>1:raise PortalError('多条事件绑定了同一目标，请先核对。')
        return owners[0] if owners else event_id

    def _delete_status(self,row):
        target=row.get('target_record_id')
        return self.store.web_event_dependencies((),[target])[2].get(target) if target else None

    def _closed_for_delivery(self, row, operation=None, *, dependencies=None):
        if row.get('delete_requested') or (row.get('end_rollback') or {}).get('state')=='pending':
            return True
        if operation and operation.get('state')=='superseded':
            return True
        target=row.get('target_record_id')
        if target and dependencies is None:
            dependencies=self.store.web_event_dependencies((),[target])
        if target and dependencies[2].get(target):
            return True
        if (operation and operation['intent']['action']=='end'
                and row.get('state')=='ended'
                and operation['sequence']==row.get('lifecycle_sequence')):
            return False
        lifecycle=dependencies[1].get(target) if target else None
        return row.get('state') in ('ended','deleted') or (lifecycle or {}).get('state')=='ended'

    def preference(self,open_id):return self.store.get_document(PREFS,open_id) or {'robot_ids':[],'revision':0}

    def save_preference(self,open_id,ids,expected_revision):
        if not isinstance(ids,list) or len(ids)>20 or any(not isinstance(x,str) for x in ids):raise PortalError('默认机器人选择无效。')
        enabled={r['id'] for r in self.ding.config()['robots'] if r['enabled']}
        if not set(ids)<=enabled:raise PortalError('所选机器人已删除或停用，请刷新。')
        with self.lock('defaults:'+open_id):
            previous=self.preference(open_id)
            if previous['revision']!=expected_revision:raise PortalError('默认设置已在其他页面修改，请刷新后核对。')
            result={'robot_ids':list(dict.fromkeys(ids)),'revision':previous['revision']+1}
            self.store.put_document(PREFS,open_id,result)
            return result

    @staticmethod
    def new(event_id,actor,scopes):
        return {'event_id':event_id,'created_by':actor,'access_scopes':list(scopes),'created_at':time.time(),
                'state':'draft','metadata':{},'metadata_revision':0,'sync_revision':0,'sync_state':'waiting',
                'operations':[],'sequence':0,'lifecycle_sequence':0,'target_record_id':'','text':''}

    def register_scan(self, building, text):
        """Accept a verified initial scan without creating a second delivery job."""
        from .event_notice_web import parse_event_metadata
        from .event_priority import STATE_LOCK

        code = building.strip().upper().removesuffix('楼').removesuffix('站')
        header = re.search(r'(?m)^[ \t]*【事件通告】([^【]*)', text)
        status = re.search(r'(?m)^[ \t]*状态[ \t]*[:：][ \t]*([^\r\n]*)', header[1].strip()) if header else None
        if code not in SCOPES or not header or status and status[1].strip() not in {'新增', '开始', '首报'}:
            raise ValueError('扫码只登记楼栋明确的新增事件通告。')
        event_id = scan_event_id(code,text)
        with self.lock('event:' + event_id):
            row = self.get(event_id)
            if row is None:
                row = self.new(event_id, '', [code])
                metadata = parse_event_metadata(self.runtime.service, text, [code], max_bytes=48000)
                metadata['building'] = code
                metadata.setdefault('summary', text.strip()[:5000])
                self._apply_metadata(row, [code], metadata, {})
                row.update(text=text, state='active', scan_registered_at=row['created_at'], scan_original_text=text)
                with STATE_LOCK:
                    self.store.put_documents_atomic({(NS, event_id):row, **self._priority_documents(row)})
        if row['state'] == 'deleted' or self._delete_status(row) == 'completed':
            return 'deleted'
        return row['sync_state']

    def _apply_metadata(self,row,scopes,patch,base):
        if not isinstance(patch,dict) or not isinstance(base,dict):raise PortalError('事件资料格式无效。')
        if set(patch)-EDITABLE:raise PortalError('包含不可编辑的事件资料字段。')
        normalized={};invalid={}
        for key,value in patch.items():
            if key=='transfer_to_overhaul':
                if type(value) is not bool:invalid[key]='请选择是或否';continue
            else:
                value=str(value or '').strip()
                if len(value)>5000:invalid[key]='内容过长';continue
                if key=='level' and value and value not in EVENT_LEVEL_OPTIONS:invalid[key]='等级无效';continue
                if key=='specialty' and value and value not in SPECIALTY_OPTIONS:invalid[key]='专业无效';continue
                if key=='event_source' and value and value not in EVENT_SOURCE_OPTIONS:invalid[key]='来源无效';continue
                if key=='building' and value and value not in scopes:invalid[key]='无权填写该楼栋';continue
                if key in ('occurrence_time','recover_time') and value:
                    value=self.runtime.service._format_input_datetime(value)
                    if not value or not self.runtime.service._repair_management_datetime_ms(value):invalid[key]='时间无效';continue
            normalized[key]=value
        metadata=dict(row['metadata']);conflicts={};changed=False;dirty=set(row.get('dirty_keys') or [])
        for key,value in normalized.items():
            current=metadata.get(key,'' if key!='transfer_to_overhaul' else False)
            if current!=base.get(key,'' if key!='transfer_to_overhaul' else False) and current!=value:
                conflicts[key]='该字段已被其他页面修改，请核对';continue
            if current!=value:metadata[key]=value;changed=True;dirty.add(key)
        if changed:
            row.update(metadata=metadata,dirty_keys=sorted(dirty),metadata_revision=row['metadata_revision']+1,sync_state='pending',sync_next_at=0)
            if row.get('ding_local_only'):
                row['sync_state']='local_only'
            if metadata.get('building') in scopes:row['access_scopes']=[metadata['building']]
        row.update(updated_at=time.time(),metadata_issues={**invalid,**conflicts})

    def save_metadata(self,event_id,actor,scopes,patch,base):
        with self.lock('event:'+event_id):
            row=self.get(event_id) or self.new(event_id,actor,scopes)
            if set(row['access_scopes'])-set(scopes) or row.get('created_by') not in ('',actor) and not row.get('operations') and not row.get('target_record_id'):
                raise PortalError('无权修改该事件资料。')
            if row.get('state')=='deleted' or row.get('delete_requested') or self._delete_status(row):
                raise PortalError('该事件已删除或正在删除，未覆盖资料。')
            if (row.get('end_rollback') or {}).get('state')=='pending':
                raise PortalError('事件回退结果待核验，请先完成原回退。')
            self._apply_metadata(row,scopes,patch,base)
            if 'transfer_to_overhaul' in patch and 'transfer_to_overhaul' not in row.get('metadata_issues',{}):
                row['manual_repair_decision']=True
                row.pop('repair_review',None)
            if 'specialty' in patch and 'specialty' not in row.get('metadata_issues',{}):
                row['manual_specialty']=True
                row.pop('ding_specialty_ai',None)
            self.store.put_document(NS,event_id,row)
            return self.public(row)

    def accept(self,event_id,operation_id,actor,scopes,action,text,*,mention_buildings=None,prepare_metadata=None,listing_check=None,automatic=None,from_ding=None):
        if action not in ('start','update','end'):raise PortalError('请选择新增、更新或结束。')
        if not isinstance(text,str) or not text.strip() or len(text.encode('utf-8'))>15000:raise PortalError('请粘贴事件通告原文，单条不超过15000字节。')
        if not re.fullmatch(r'[a-f0-9]{32}',operation_id):raise PortalError('发送操作标识无效。')
        intent={'event_id':event_id,'actor':actor,'action':action,'text':text}
        if not automatic and not from_ding:
            from .dingtalk_import import earlier
            match=earlier(self.runtime,text,action)
            if match and match.get('event'):
                existing=self.get(match['event'])
                if existing and not set(existing['access_scopes'])-set(scopes):
                    return self.public(existing)
                raise PortalError('钉钉原通告已经登记，请核对原事件。')
        def accepted(row,dependencies=None):
            data=self.public(row,dependencies=dependencies)
            if listing_check is not None:
                data['list_visible']=listing_check({**row,'state':data['state']})
            return data
        from .alarm_automation import needs_match
        from .dingtalk_events import local_level
        local_only=bool(from_ding and local_level(from_ding.get('level')))
        check_auto=action=='start' and not automatic and not local_only and needs_match(self.store,text)
        admission=self.lock('auto-settings') if check_auto else nullcontext()
        with admission, self.lock('event:'+event_id):
            previous=self.store.get_document(OPS,operation_id)
            if previous:
                if previous['intent']!=intent:raise PortalError('原任务内容不一致，请勿复用操作编号。')
                return accepted(self.get(event_id))
            row=self.get(event_id) or self.new(event_id,actor,scopes)
            if set(row['access_scopes'])-set(scopes) or row.get('created_by') not in ('',actor) and not row.get('operations') and not row.get('target_record_id'):
                raise PortalError('无权发送该事件。')
            if row['state']=='deleted':raise PortalError('事件已删除。')
            latest_id=row['operations'][-1] if row['operations'] else ''
            deps=self.store.web_event_dependencies([latest_id],[row['target_record_id']]) if row.get('target_record_id') else None
            if self._closed_for_delivery(row,dependencies=deps):
                raise PortalError('目标事件已结束，请刷新并核对事件记录。')
            if action=='start' and (row['operations'] or row.get('scan_registered_at')):raise PortalError('本事件已有新增记录，请在原事件中发送更新。')
            if action!='start' and not (row['operations'] or row.get('target_record_id') or row.get('scan_registered_at')):raise PortalError('请先发送本事件的新增通告。')
            if latest_id:
                latest=(deps[0].get(latest_id) if deps is not None else self.store.get_document(OPS,latest_id)) or {}
                if (latest.get('intent',{}).get('action')=='end'
                        and latest.get('state')=='pending'):
                    raise PortalError('结束通告正在发送，请查看或重试原任务。')
            from upload_event_module.core.parser import extract_event_info
            info=extract_event_info(text) or {}
            warnings = prepare_metadata(row,info) if prepare_metadata else {}
            if action == 'start' and not row['metadata'].get('building') and mention_buildings and set(mention_buildings) <= set(scopes):
                row['access_scopes'] = list(mention_buildings)
            targets=[]
            if automatic:
                if action!='start' or scopes != [automatic['source']['scope']]:
                    raise PortalError('自动首报楼栋或动作无效。')
                self._apply_metadata(row,scopes,automatic['metadata'],{})
                if missing(row['metadata']) or row.get('metadata_issues'):
                    raise PortalError('自动首报资料未核实。')
                row.update(auto_alarm=automatic['source'],auto_count=1,auto_delivery='待投递',state='active')
            selected=[] if from_ding else automatic['routes'] if automatic else self.preference(actor)['robot_ids']
            if not selected and not from_ding:raise PortalError('请至少选择一个默认钉钉机器人后发送。')
            selection={'buildings':list(scopes),'mention_buildings':mention_buildings or [],'dingtalk_robot_ids':selected}
            try:
                frozen={r['id']:r for r in self.ding.snapshot('事件通告',selection)}
            except DingTalkError:
                frozen={}
                robots={r['id']:r for r in self.ding.config()['robots']}
            for identity in selected:
                if identity in frozen:
                    target=frozen[identity]
                else:
                    try:target=self.ding.snapshot('事件通告',{**selection,'dingtalk_robot_ids':[identity]})[0]
                    except DingTalkError as exc:
                        target={'id':identity,'name':robots.get(identity,{}).get('name','已失效机器人'),'invalid':str(exc)}
                targets.append({'channel':'dingtalk',**target})
            feishu=automatic.get('feishu') if automatic else feishu_destination(text,info)
            if from_ding:
                feishu=None if local_only else from_ding.get('feishu')
            if feishu is not None:targets.append({'channel':'feishu',**feishu})
            if not targets and not from_ding:raise PortalError('非I3事件不发飞书群，请先在右上角设置默认钉钉机器人。')
            row['sequence']+=1
            op={'operation_id':operation_id,'intent':intent,'access_scopes':list(scopes),'sequence':row['sequence'],'targets':targets,'dingtalk_selection':list(selected),'receipts':{},'state':'pending','created_at':time.time()}
            row['operations'].append(operation_id);row.update(text=text,updated_at=time.time(),sync_next_at=0)
            if not automatic and not from_ding and match:
                op['verified_group_time']=match['sent']
            if action=='start':row['start_requested_at']=op['created_at']
            documents={(NS,event_id):row,(OPS,operation_id):op}
            if from_ding:
                from .dingtalk_events import register_receipt
                register_receipt(self, row, op, from_ding, documents)
            if automatic:
                from .alarm_automation import AUTO, legacy_links
                pointer={'event_id':event_id}
                documents[(AUTO,'id:'+automatic['source']['key'])]=pointer
                documents[(AUTO,'open:'+automatic['fingerprint'])]=pointer
                documents.update(legacy_links(self.store,automatic['source'],event_id))
                documents.update(self._priority_documents(row))
            elif check_auto:
                from .alarm_automation import manual_start
                manual_start(self.runtime,text,row['access_scopes'],documents,event_id)
            if from_ding and not targets:
                self.store.put_documents_atomic(documents)
            else:
                queued=self.store.enqueue_outbox_event(CHANNEL,{'operation_id':operation_id,'event_id':event_id,'idempotency_key':operation_id},
                    documents=documents,require_new_key=True)
                if not queued:raise PortalError('发送操作编号已用于其他任务，请核对原任务。')
        deps=None if row.get('target_record_id') else ({operation_id:op},{},{})
        return {**accepted(row,deps), **warnings}

    def public(self,row,*,dependencies=None):
        if not row:return {}
        value={key:copy.deepcopy(row.get(key)) for key in ('event_id','created_by','state','created_at','updated_at','text','metadata','metadata_revision','sync_revision','sync_state','sync_error','target_record_id','access_scopes','metadata_issues')}
        if row.get('target_record_id'):
            dependencies = dependencies if dependencies is not None else self.store.web_event_dependencies(
                row['operations'][-1:] if row.get('operations') else (),[row['target_record_id']])
            lifecycle=dependencies[1].get(row['target_record_id']) or {}
            if lifecycle.get('qt_event_id') and lifecycle.get('state')=='ended':
                value['state']='ended'
            if dependencies[2].get(row['target_record_id'])=='completed':
                value['state']='deleted'
        value['missing']=missing(row.get('metadata') or {})
        if row.get('ding_origin'):
            value['ding_origin']=True
            value['ding_local_only']=bool(row.get('ding_local_only'))
            value['ding_edited']=bool(row.get('ding_edited'))
            value['repair_review']=bool(row.get('repair_review'))
        value['specialty_ai']=(row.get('ding_specialty_ai') or {}).get('state','')
        if row.get('auto_alarm'):
            value.update(auto_alarm=True,auto_delivery=row['auto_delivery'],auto_count=row['auto_count'],
                         alarm_trigger=row['auto_alarm'].get('trigger','auto'))
        op=(dependencies[0].get(row['operations'][-1]) if dependencies is not None else self.store.get_document(OPS,row['operations'][-1])) if row.get('operations') else None
        value['delivery']={'operation_id':op['operation_id'],'state':op['state'],'action':op['intent']['action'],
            'targets':[{'channel':target['channel'],'name':target.get('name') or f"飞书{target['id'].upper()}事件群",**(op['receipts'].get(target['channel']+':'+target['id']) or {'state':'pending'})} for target in op['targets']]} if op else None
        rollback=row.get('end_rollback') or {}
        if rollback.get('state')=='pending':
            value['rollback_token']=rollback['token']
            value['rollback_pending']=True
        elif value['state']=='ended' and row.get('event_id') and row.get('target_record_id') and (not op or op.get('state') not in ('pending','posting')):
            value['rollback_token']=self._end_rollback_token(row,lifecycle,op)
        return value

    @staticmethod
    def _end_rollback_token(row,lifecycle,op):
        return hashlib.sha256(json.dumps([row['event_id'],row.get('target_record_id'),
            row.get('ended_at'),(op or {}).get('operation_id'),
            lifecycle.get('updated_at') if lifecycle.get('qt_event_id') else None],
            ensure_ascii=False).encode()).hexdigest()

    def rollback_end(self,event_id,token,actor,scopes,*,authorized,professions=None):
        """Reopen the original verified record without replaying any group message."""
        from .event_priority import STATE_LOCK
        from .module_access import profession_visible
        from .notice_history import ledger_timestamp
        from .qt_event_delivery import QtEventDelivery, EVENTS
        from upload_event_module.services.service_registry import query_record_by_id,update_bitable_record_fields
        if not external_real_write_guard().get('real_write_allowed'):
            raise PortalError('当前运行环境禁止修改正式记录。')
        end_field=EVENT_NOTICE_FIELDS['end_time']
        with self.lock('lane:'+event_id,300),self.lock('sync:'+event_id,300),self.lock('event:'+event_id,300):
            row=self.get(event_id)
            if not row or not authorized(row) or not set(row['access_scopes'])<=set(scopes):
                raise PortalError('无权回退该事件。')
            previous=row.get('end_rollback') or {}
            if previous.get('token')==token and previous.get('state')=='completed':
                return self.public(row)
            target=row.get('target_record_id')
            if not target or not re.fullmatch(r'rec[A-Za-z0-9_-]+',target) or row.get('delete_requested'):
                raise PortalError('原事件多维记录未核实，暂不能回退。')
            if any(owner!=event_id for owner in self.store.web_event_owners(target)):
                raise PortalError('原多维记录已关联其他事件，请刷新核对。')
            qt=QtEventDelivery(self.runtime)
            qt_id=qt.bound_event(target) or target
            with qt.lock(qt_id),self.lock(target,target_lock=True):
                qt_event=self.store.get_document(EVENTS,qt_id) or {}
                latest_qt=qt.operation(qt_event['latest']) if qt_event.get('latest') else {}
                archive_qt=qt.operation(qt_event['last_archive_operation']) if qt_event.get('last_archive_operation') else {}
                if (latest_qt or {}).get('delivery_state')=='pending' or archive_qt and archive_qt.get('archive_state')!='synced':
                    raise PortalError('Qt原事件仍在发送或归档，请等待同步完成后回退。')
                public=self.public(row)
                if public.get('state')!='ended' or not token or public.get('rollback_token')!=token:
                    raise PortalError('原事件状态已变化，请刷新后核对。')
                operations=[self.store.get_document(OPS,key) or {} for key in row['operations']]
                if any(op.get('state') in ('pending','posting') for op in operations):
                    raise PortalError('群消息仍在处理，请等待原任务结束。')
                if operations and operations[-1].get('intent',{}).get('action')=='end' and any(
                        receipt.get('state') in ('posting','uncertain') for receipt in operations[-1].get('receipts',{}).values()):
                    raise PortalError('结束通告仍有群消息回执待核对，请先核对原发送。')
                ok,remote=query_record_by_id(target,'事件通告')
                if not ok or not isinstance(remote,dict):
                    raise PortalError('原多维记录暂未读回，请稍后重试。')
                fields=remote.get('fields') or {}
                service=self.runtime.service
                codes=service._target_record_building_codes(fields,EVENT_NOTICE_FIELDS)
                if not codes or set(codes)!=set(row['access_scopes']) or not set(codes)<=set(scopes) or not profession_visible(professions,fields.get(EVENT_NOTICE_FIELDS['specialty'])):
                    raise PortalError('原记录楼栋或专业已变化，请刷新核对。')
                end=fields.get(end_field)
                if previous.get('state')=='pending':
                    if previous.get('token')!=token or previous.get('target')!=target or (end and end!=previous['end_value']):
                        raise PortalError('原回退记录已变化，请人工核对。')
                else:
                    if not end:
                        raise PortalError('原记录结束时间已变化，请刷新核对。')
                    timestamp=ledger_timestamp(type(service),end)
                    if not timestamp or not 0<=time.time()-timestamp/1000<=3*86400:
                        raise PortalError('仅支持近三天已结束的事件回退。')
                    # Keep the original remote value as a durable retry checkpoint.
                    previous={'token':token,'target':target,'end_value':end,'actor':actor,'state':'pending'}
                    row['end_rollback']=previous
                    self.store.put_document(NS,event_id,row)
                if end:
                    ok,_=update_bitable_record_fields(target,'事件通告',{end_field:None})
                    if not ok:raise PortalError('结束时间清除待核验，请重试原回退。')
                    ok,remote=query_record_by_id(target,'事件通告')
                    if not ok or not isinstance(remote,dict) or (remote.get('fields') or {}).get(end_field):
                        raise PortalError('结束时间清除待回读核验，请重试原回退。')
                self.store.patch_event_month_end_rollback(target,end_field)
                prior=next((op for op in reversed(operations) if op.get('intent',{}).get('action') in ('start','update')
                            and any(receipt.get('state')=='sent' for receipt in op.get('receipts',{}).values())),{})
                qt_prior=(qt.operation(latest_qt['previous_archive_operation']) or {}) if latest_qt and latest_qt.get('action')=='end' and latest_qt.get('previous_archive_operation') else {}
                qt_text=((qt_prior.get('command') or {}).get('data_dict') or {}).get('text') if qt_prior.get('event_id')==qt_id and qt_prior.get('action') in ('start','update') else ''
                text=qt_text or prior.get('intent',{}).get('text') or row.get('scan_original_text') or row['text']
                text=re.sub(r'(【事件通告】\s*状态\s*[:：]\s*)结束',r'\g<1>更新',text,count=1)
                row.update(state='active',text=text,updated_at=time.time(),qt_projection=None,
                           metadata_revision=row['metadata_revision']+1)
                row.pop('ended_at',None)
                row['auto_dirty']=[name for name in row.get('auto_dirty',[]) if name!=end_field]
                row['synced_fields']={**(row.get('synced_fields') or {}),end_field:None}
                row['end_rollback']={**previous,'state':'completed','sequence':row.get('lifecycle_sequence',0)}
                if row.get('sync_state')=='synced':row['sync_revision']=row['metadata_revision']
                documents={(NS,event_id):row}
                latest=operations[-1] if operations else None
                if latest and latest.get('intent',{}).get('action')=='end':
                    documents[(OPS,latest['operation_id'])]={**latest,'state':'superseded'}
                with STATE_LOCK:
                    documents.update(self._priority_documents(row,time.time()))
                    self.store.put_documents_atomic(documents)
        self._repair_qt_projection(row)
        self.runtime.service.clear_target_record_cache()
        self.runtime.clear_payload_cache()
        return self.public(row)

    @staticmethod
    def _automatic_status(row,op):
        if not row.get('auto_alarm') or op['sequence']!=1:
            return False
        from .alarm_automation import STATUS_FIELD, delivery_label
        label=delivery_label(op)
        if label==row.get('auto_delivery'):
            return False
        row.update(auto_delivery=label,metadata_revision=row['metadata_revision']+1,
                   sync_state='pending',sync_next_at=0,updated_at=time.time(),
                   auto_dirty=list(dict.fromkeys([*row.get('auto_dirty',[]),STATUS_FIELD])))
        return True

    def _receipt(self,op,target,receipt,*,task_id=None):
        identity=op['operation_id'];event_id=op['intent']['event_id'];key=target['channel']+':'+target['id']
        with self.lock('event:'+event_id):
            current=self.store.get_document(OPS,identity)
            current['receipts'][key]=receipt
            delivered=(task_id is not None and receipt.get('state')=='sent' and all(
                current['receipts'].get(t['channel']+':'+t['id'],{}).get('state')=='sent' for t in current['targets']))
            if delivered:
                current['state']='sent'
            documents={(OPS,identity):current}
            row=self.get(event_id)
            if self._automatic_status(row,current):
                documents[(NS,event_id)]=row
            apply_receipt=receipt.get('state')=='sent' and not self._closed_for_delivery(row,op)
            if apply_receipt:
                before=self.system_fields(row)
                stamp=op.get('verified_group_time') or receipt.get('sent_at') or time.time()
                if op.get('verified_group_time') and op['intent']['action']=='start':
                    row['dingtalk_start_at']=stamp
                row['first_delivery_at']=min(row.get('first_delivery_at') or stamp,stamp)
                if op['intent']['action']=='start':row['first_sent_at']=min(row.get('first_sent_at') or stamp,stamp)
                if op['intent']['action']=='update':
                    times=dict(row.get('update_times') or {});times[identity]=min(times.get(identity) or stamp,stamp);row['update_times']=times
                if target['channel']=='dingtalk' and op['intent']['action']=='start':row['dingtalk_start_at']=min(row.get('dingtalk_start_at') or stamp,stamp)
                if op['sequence']>=row.get('lifecycle_sequence',0):
                    same=op['sequence']==row.get('lifecycle_sequence',0)
                    row['lifecycle_sequence']=op['sequence'];row['state']='ended' if op['intent']['action']=='end' else 'active'
                    if op['intent']['action']=='end':row['ended_at']=min(row.get('ended_at') or stamp,stamp) if same else stamp
                changed=[name for name,value in self.system_fields(row).items() if before.get(name)!=value]
                if changed:
                    row.update(auto_dirty=list(dict.fromkeys([*(row.get('auto_dirty') or []),*changed])),metadata_revision=row['metadata_revision']+1,sync_state='pending',sync_next_at=0)
                row['updated_at']=time.time()
                documents[(NS,event_id)]=row
            from .event_priority import STATE_LOCK
            with STATE_LOCK:
                if apply_receipt:documents.update(self._priority_documents(row,op['created_at']))
                self.store.put_documents_atomic(documents)
            if delivered:
                # Finish under the event lock so a subsequent retry can requeue safely.
                self.store.mark_outbox_event(task_id,'done',count_attempt=False)
            return delivered

    def _priority(self,row):
        from .event_priority import STATE_LOCK
        with STATE_LOCK:self.store.put_documents_atomic(self._priority_documents(row))

    def _priority_documents(self,row,operation_created_at=None,*,current_text=None):
        from . import event_priority
        metadata=row.get('metadata') or {};webkey='web-message:'+row['event_id'];key=row.get('target_record_id') or webkey
        text = row.get('scan_original_text') or row.get('text') or ''
        sequence = row.get('lifecycle_sequence', 0)
        operations = row.get('operations') or []
        rolled_back=(row.get('end_rollback') or {}).get('state')=='completed' and row.get('state')=='active' and (row.get('end_rollback') or {}).get('sequence')==sequence
        if rolled_back:
            text=row.get('text') or text
        elif 0 < sequence <= len(operations):
            operation = self.store.get_document(OPS, operations[sequence - 1]) or {}
            intent = operation.get('intent') or {}
            if operation.get('sequence') == sequence and intent.get('event_id') == row['event_id']:
                text = intent.get('text') or text
        if current_text is not None:
            text=current_text
        title=event_priority.summary({'text':text})['title']
        summary={'building_codes':row['access_scopes'],'building':metadata.get('building') or '相关楼栋',
            'title':title if title!='事件通告' else metadata.get('summary') or '事件通告',
            'occurrence_time':metadata.get('occurrence_time') or '待补充','source':metadata.get('event_source') or '待补充',
            'level':metadata.get('level') or '待补充','progress':text[:1000]}
        document={'state':'ended' if row['state'] in ('ended','deleted') else 'active','target_record_id':row.get('target_record_id',''),
            'web_event_id':row['event_id'],'summary':summary,'updated_at':time.time()}
        if row.get('first_uploaded_at'):
            document['first_uploaded_at']=row['first_uploaded_at']
        if row.get('first_sent_at') or row.get('first_delivery_at'):
            document['first_delivered_at']=row.get('first_sent_at') or row['first_delivery_at']
        if row.get('scan_registered_at'):
            document['scan_registered_at']=row['scan_registered_at']
        if key!=webkey:
            previous=self.store.get_document(event_priority.NAMESPACE,key) or {}
            if previous and previous.get('web_event_id')!=row['event_id'] and (operation_created_at is None or previous.get('updated_at',0)>operation_created_at):
                document=previous
        documents={(event_priority.NAMESPACE,key):document}
        if key!=webkey:documents[(event_priority.NAMESPACE,webkey)]={**document,'state':'redirect'}
        return documents

    def _send_target(self,op,target,save):
        if (self.get(op['intent']['event_id']) or {}).get('state')=='deleted':return
        key=target['channel']+':'+target['id'];previous=op['receipts'].get(key) or {}
        if previous.get('state') in ('sent','failed','uncertain'):return
        if target.get('invalid'):
            save(target,{'state':'failed','reason':target['invalid']});return
        if target['channel']=='dingtalk':
            digest=hashlib.sha256(('web-event:'+op['operation_id']+':'+target['id']).encode()).hexdigest()
            result=self.ding.deliver(digest,target,op['intent']['text'],operation_id='web-event:'+op['operation_id'])
            save(target,{'state':result['state'],'reason':result.get('reason',''),'sent_at':result.get('first_sent_at'), 'delivery_id':digest})
            return
        from upload_event_module.services import robot_webhook as bot
        if op.get('ding_source'):
            from .dingtalk_events import can_forward
            if not can_forward(self.runtime,op['ding_source'],target):
                save(target,{'state':'failed','reason':'来源账号、监听配置或事件群已变更，未发送。'})
                return
        if not target.get('name'):
            save(target,{'state':'failed','reason':f"尚未配置飞书{target['id'].upper()}事件群。"});return
        chat_id=previous.get('chat_id')
        if previous.get('state')=='posting' and chat_id:
            from .feishu_delivery import PublicFeishuSender
            identity=str(uuid.uuid5(uuid.NAMESPACE_URL,'web-event:'+op['operation_id']+':feishu:'+chat_id+':'+str(target.get('attempt',0))))
            saved=self.store.get_document('feishu_public_delivery',PublicFeishuSender.route_key(chat_id,'chat_id',identity)) or {}
            if saved.get('status')=='sent':
                proof=saved.get('receipt') or {}
                save(target,{'state':'sent','chat_id':chat_id,'sent_at':proof.get('accepted_at') or time.time(),
                             'message_uuid':identity,'message_id':proof.get('message_id'),'sender_app_id':proof.get('sender_app_id')});return
            if saved.get('status')!='not_sent':
                save(target,{'state':'uncertain','reason':'上次群消息结果未确认，请先核对群消息。'});return
        if not chat_id:
            chat_id,error=bot._find_chat_id_by_name(target['name'])
            if error:save(target,{'state':'pending','reason':'飞书事件群暂未就绪，后台将重试。'});return
        save(target,{'state':'posting','chat_id':chat_id})
        identity=str(uuid.uuid5(uuid.NAMESPACE_URL,'web-event:'+op['operation_id']+':feishu:'+chat_id+':'+str(target.get('attempt',0))))
        from .dingtalk_connector import event_group_text
        sent = (op.get('ding_source') or {}).get('sent') or op.get('verified_group_time')
        content = event_group_text(op['intent']['text'], sent)
        ok,_,results=bot._deliver_many('text',{'text':content},[chat_id],'chat_id',identity)
        attempt=results[0] if results else {};state='sent' if ok else 'failed' if attempt.get('failure_kind') in ('not_sent','blocked','bot_unavailable') else 'uncertain'
        save(target,{'state':state,'chat_id':chat_id,'sent_at':time.time() if ok else None,
            'message_id':attempt.get('message_id'),'sender_app_id':attempt.get('sender_app_id'),
            'reason':'' if ok else '飞书群消息未送达，请检查应用和群权限后重试原消息。','message_uuid':identity})

    def claim_messages(self,limit=5):
        for task in self.store.list_outbox_events(CHANNEL,status='deferred',limit=100):
            if time.time()-task['updated_at']>5:self.store.mark_outbox_event(task['id'],'pending',count_attempt=False)
        return self.store.lease_outbox_events(CHANNEL,limit=limit,lease_seconds=300)

    def process_messages(self):
        for task in self.claim_messages():self.process_message_task(task)

    def process_message_task(self,task):
        try:
            with self.lock('lane:'+task['payload']['event_id'],300):
                op=self.store.get_document(OPS,task['payload']['operation_id'])
                row=self.get(op['intent']['event_id']) or {}
                if op.get('ding_source'):
                    from .dingtalk_events import local_level
                    if row.get('ding_local_only') or local_level(op['ding_source'].get('level')):
                        if op['state']=='pending':
                            op.update(state='sent',targets=[])
                            self.store.put_document(OPS,op['operation_id'],op)
                        self.store.mark_outbox_event(task['id'],'done',count_attempt=False)
                        return
                if row.get('state')=='deleted':
                    self.store.mark_outbox_event(task['id'],'done',count_attempt=False);return
                if op['sequence']<row.get('lifecycle_sequence',0) or self._closed_for_delivery(row,op):
                    with self.lock('event:'+op['intent']['event_id']):
                        current=self.store.get_document(OPS,op['operation_id']);current['state']='superseded';self.store.put_document(OPS,op['operation_id'],current)
                    self.store.mark_outbox_event(task['id'],'done',count_attempt=False);return
                if op['sequence'] > 1:
                    previous_id = row['operations'][op['sequence'] - 2]
                    previous = self.store.get_document(OPS, previous_id) or {}
                    if previous.get('state') == 'pending':
                        # Workers can acquire the event lock in a different order from submissions.
                        self.store.mark_outbox_event(task['id'], 'pending', count_attempt=False)
                        return
                if not external_real_write_guard().get('real_write_allowed'):
                    self.store.mark_outbox_event(task['id'],'deferred',error='当前运行环境禁止真实消息发送',count_attempt=False);return
                alarm = row.get('auto_alarm') or {}
                if alarm and alarm.get('trigger')!='manual' and op['sequence']==1 and not op.get('manual_retry'):
                    from .alarm_automation import config as alarm_config, pending_block_reason
                    with self.lock('auto-settings'):
                        reason=pending_block_reason(self.store,row)
                        feishu_enabled=alarm_config(self.store)['auto_feishu']
                    for target in op['targets']:
                        key=target['channel']+':'+target['id']
                        status=op['receipts'].get(key,{}).get('state')
                        blocked=reason or ('已关闭自动发送飞书群，请核对原单。'
                                           if target['channel']=='feishu' and not feishu_enabled else '')
                        if blocked and status not in ('sent','failed','uncertain'):
                            self._receipt(op,target,{'state':'uncertain' if status=='posting' else 'failed','reason':blocked})
                    op=self.store.get_document(OPS,op['operation_id'])
                actual=[target for target in op['targets'] if target['channel']=='dingtalk']
                selected=op.get('dingtalk_selection')
                if selected is not None and not self.ding.selection_matches({'request':{'dingtalk_robot_ids':selected},'result':{'dingtalk_targets':actual}}):
                    for target in actual:
                        self._receipt(op,target,{'state':'failed','reason':'钉钉目标与本次默认选择不一致，已停止发送，请核对设置。'})
                    targets=[target for target in op['targets'] if target['channel']!='dingtalk']
                else:
                    targets=op['targets']
                # Sibling receipts share a document; serialize their commits, not the sends.
                receipt_lock=threading.Lock()
                settled=False
                def save_receipt(target,receipt):
                    nonlocal settled
                    with receipt_lock:
                        if self._receipt(op,target,receipt,task_id=task['id']):
                            settled=True
                with ThreadPoolExecutor(max_workers=max(1,min(21,len(op['targets']))),thread_name_prefix='event-groups') as pool:
                    futures=[pool.submit(self._send_target,op,target,save_receipt) for target in targets]
                    for future in futures:
                        try:future.result()
                        except Exception:pass
                if settled:return
                with self.lock('event:'+op['intent']['event_id']):
                    current=self.store.get_document(OPS,op['operation_id'])
                    states=[current['receipts'].get(t['channel']+':'+t['id'],{}).get('state','pending') for t in op['targets']]
                    current['state']='pending' if any(s in ('pending','posting') for s in states) else 'failed' if any(s!='sent' for s in states) else 'sent'
                    self.store.put_document(OPS,op['operation_id'],current)
                    # A retry must not requeue the task before this worker finishes it.
                    self.store.mark_outbox_event(task['id'],'deferred' if current['state']=='pending' else 'done',count_attempt=False)
        except Exception:self.store.mark_outbox_event(task['id'],'deferred',error='原消息保留，后台将继续处理',count_attempt=False)

    def retry(self,event_id,operation_id,confirm_uncertain=False):
        with self.lock('event:'+event_id):
            row=self.get(event_id);op=self.store.get_document(OPS,operation_id)
            if not row or not op or op['intent']['event_id']!=event_id:raise PortalError('原发送任务不存在。')
            if row['state']=='deleted':raise PortalError('事件已删除，未重发。')
            if op['sequence']<row.get('sequence',0):raise PortalError('已有后续事件消息，不重发旧通告。')
            if self._closed_for_delivery(row,op):
                raise PortalError('目标事件已结束，旧消息不能再发送。')
            actual=[target for target in op['targets'] if target['channel']=='dingtalk']
            if op.get('dingtalk_selection') is not None and not self.ding.selection_matches({'request':{'dingtalk_robot_ids':op['dingtalk_selection']},'result':{'dingtalk_targets':actual}}):
                raise PortalError('原任务的钉钉目标与默认选择不一致，请核对设置。')
            if op['state']=='pending':return self.public(row)
            uncertain=any(r.get('state') in ('posting','uncertain') for r in op['receipts'].values())
            if uncertain and not confirm_uncertain:raise PortalError('部分群消息结果未确认，请先核对群中是否已收到，再确认重发。')
            documents={}
            for target in op['targets']:
                key=target['channel']+':'+target['id'];receipt=op['receipts'].get(key) or {}
                if receipt.get('state')=='sent':continue
                if target['channel']=='dingtalk':
                    try:current=self.ding.snapshot('事件通告',{'buildings':op.get('access_scopes') or row['access_scopes'],'dingtalk_robot_ids':[target['id']]})[0]
                    except DingTalkError as exc:target['invalid']=str(exc);continue
                    # Keep the mention audience accepted with the original task.
                    current['mention_cipher']=target.get('mention_cipher','')
                    current['mention_warning']=target.get('mention_warning','')
                    target.update(current);target.pop('invalid',None)
                    delivery_id=receipt.get('delivery_id') or hashlib.sha256(('web-event:'+operation_id+':'+target['id']).encode()).hexdigest()
                    delivery=self.store.get_document('dingtalk_notices','delivery:'+delivery_id)
                    if delivery and delivery['state']!='sent':
                        delivery.update(state='pending',target=current,next_at=0,reason='用户核对后重试原消息')
                        documents[('dingtalk_notices','delivery:'+delivery_id)]=delivery
                else:
                    if receipt.get('state') in ('posting','uncertain'):target['attempt']=target.get('attempt',0)+1
                    if not target.get('name'):
                        target['name']=alarm_feishu_destination('I3' if target['id']=='i3' else 'I2',required=False)['name']
                op['receipts'][key]={'state':'pending',**({'chat_id':receipt['chat_id']} if receipt.get('chat_id') else {})}
            op['state']='pending';documents[(OPS,operation_id)]=op
            if row.get('auto_alarm') and op['sequence']==1:
                op['manual_retry']=True
                self._automatic_status(row,op)
                documents[(NS,event_id)]=row
            self.store.enqueue_outbox_event(CHANNEL,{'operation_id':operation_id,'event_id':event_id,'idempotency_key':operation_id},documents=documents,requeue=True)
        return self.public(row)

    def delete(self,event_id,actor,*,authorized=None,professions=None):
        with self.lock('sync:'+event_id,300),self.lock('event:'+event_id,300):
            row=self.get(event_id)
            if not row:raise PortalError('事件不存在。')
            if authorized is not None and not authorized(row):raise PortalError('无权删除该事件。')
            if row['state']=='deleted':return {'deleted':True,'event_id':event_id}
            if (row.get('end_rollback') or {}).get('state')=='pending':
                raise PortalError('事件回退结果待核验，请先完成原回退。')
            identities=row.get('operations') or []
            operations,_,deletions=self.store.web_event_dependencies(identities,[row.get('target_record_id')])
            for identity in identities:
                operation=operations.get(identity)
                if operation is None:raise PortalError('发送任务回执缺失，请先核对。')
                if operation['state']=='pending':
                    states=[(operation['receipts'].get(t['channel']+':'+t['id']) or {}).get('state')
                            for t in operation['targets']]
                    if not states or not all(s in ('sent','failed','uncertain') for s in states):
                        raise PortalError('群消息仍在处理，请等待发送结果后删除。')
                    # A crash can leave the aggregate pending after every individual receipt committed.
                    operation['state']='sent' if all(s=='sent' for s in states) else 'failed'
                    self.store.put_document(OPS,identity,operation)
            if row.get('target_record_id') and deletions.get(row['target_record_id'])!='completed':
                target=row['target_record_id']
                if not isinstance(target,str) or not re.fullmatch(r'rec[A-Za-z0-9_-]+',target):
                    raise PortalError('目标多维记录标识无效，请核对绑定。')
                binding=self.store.resolve_notice_identity(work_type='event',target_record_id=target) or {}
                active=binding.get('active_item_id') or target
                row['delete_requested']=True
                self.store.put_document(NS,event_id,row)
                data={**self._qt_payload(row,active,row['text']), 'operation_id':'web-event-delete:'+event_id+':'+target,
                    '_web_event_delete':{'target':target,'scopes':row['access_scopes'],'professions':professions},
                    'scope':row['access_scopes'][0] if len(row['access_scopes'])==1 else 'ALL',
                    '_auth_open_id':actor}
                result=self.runtime.execute_local_delete_active_item({'data_dict':data})
                if not (result.get('ok') and result.get('remote_deleted') and result.get('record_id')==target):
                    if result.get('remote_deleted'):
                        raise PortalError('多维删除已有回执，本地结果仍待核对，请重试原删除操作。')
                    if not result.get('remote_deleted') and not result.get('ok'):
                        row.pop('delete_requested',None)
                        self.store.put_document(NS,event_id,row)
                    if result.get('conflict') or '楼栋' in str(result.get('message') or ''):
                        raise PortalError('目标绑定、楼栋或专业已变化，请刷新事件后核对。')
                    raise PortalError('后台尚未确认目标事件删除成功，请核对后重试原删除操作。')
            elif not row.get('target_record_id') and row.get('create_intent'):raise PortalError('多维新增结果仍待核验，暂不删除，避免遗留无法关联的记录。')
            row['state']='deleted';row['updated_at']=time.time()
            if row.get('ding_qt_id') and not row.get('target_record_id'):
                self._remove_ding_qt_item(row['ding_qt_id'])
            from .event_priority import STATE_LOCK
            with STATE_LOCK:self.store.put_documents_atomic({(NS,event_id):row,**self._priority_documents(row)})
        return {'deleted':True,'event_id':event_id}

    @staticmethod
    def _qt_payload(row,active,text):
        from upload_event_module.services.handlers.event_notice import EventNoticeHandler
        metadata=row.get('metadata') or {}
        target=row['target_record_id']
        building=metadata.get('building') or ''
        handler=EventNoticeHandler()
        title=handler._extract_section(text,'标题') or handler._extract_section(text,'名称') or metadata.get('summary')
        return {'active_item_id':active,'record_id':target,'target_record_id':target,
                'web_event_id':row['event_id'],'work_type':'event','lan_work_type':'event','notice_type':'事件通告',
                'text':text,'content':metadata.get('summary') or text,'title':title or text.split('\n')[0],
                'building':building,'building_codes':[building] if building in SCOPES else [],
                'level':metadata.get('level',''),'specialty':metadata.get('specialty',''),
                'source':metadata.get('event_source',''),'event_source':metadata.get('event_source',''),
                'time_str':metadata.get('occurrence_time',''),'origin':'portal','lan_created_from_portal':True}

    @staticmethod
    def _projection_version(row):
        version=[row.get('target_record_id'),row.get('lifecycle_sequence'),row.get('metadata_revision'),row.get('state')]
        if row.get('ding_origin'):
            version.append(row.get('ding_text_revision',0))
        if row.get('auto_alarm'):
            version.append(row['auto_count'])
        return version

    def _remove_ding_qt_item(self, active):
        self.store.delete_qt_active_item_and_enqueue(active_item_id=active, payload={
            'kind':'active_delete','payload':{'active_item_id':active,'notice_type':'事件通告','ui_only':True}})

    def project_qt(self,candidate):
        target=candidate.get('target_record_id')
        if candidate.get('auto_alarm') and not candidate.get('sync_revision'):
            # A create receipt alone has not verified this record's source alarm ID.
            return
        scan_ready=candidate.get('scan_registered_at') and candidate.get('sync_revision',0)>0
        auto_ready=candidate.get('auto_alarm') and candidate.get('sync_revision',0)>0
        rollback=candidate.get('end_rollback') or {}
        rollback_ready=rollback.get('state')=='completed' and candidate.get('state')=='active' and rollback.get('sequence')==candidate.get('lifecycle_sequence')
        if ((not target and not candidate.get('ding_origin')) or not (candidate.get('lifecycle_sequence') or scan_ready or auto_ready or rollback_ready) or candidate['state'] not in ('active','ended')
                or candidate.get('qt_projection')==self._projection_version(candidate)):
            return
        with self.lock('event:'+candidate['event_id']), (self.lock(target,target_lock=True) if target else nullcontext()):
            row=self.get(candidate['event_id'])
            version=self._projection_version(row)
            if row.get('target_record_id')!=target or row.get('qt_projection')==version or row['state'] not in ('active','ended') or row.get('delete_requested'):
                return
            seq=row['lifecycle_sequence']
            op_id=row['operations'][seq-1] if seq else ''
            receipts,cycles,deletes=self.store.web_event_dependencies([op_id],[target])
            rollback=row.get('end_rollback') or {}
            rolled_back=rollback.get('state')=='completed' and row.get('state')=='active' and rollback.get('sequence')==seq
            if rolled_back:
                action,text,created='update',row['text'],row['updated_at']
            elif seq:
                op=receipts.get(op_id) or {}
                if op.get('sequence')!=seq or op.get('intent',{}).get('event_id')!=row['event_id']:
                    return
                if not any(r.get('state')=='sent' for r in op['receipts'].values()):
                    return
                action,text,created=op['intent']['action'],op['intent']['text'],op['created_at']
            else:
                if not (row.get('scan_registered_at') or row.get('auto_alarm')) or row.get('sync_revision',0)<=0:return
                action,text,created='start',row.get('scan_original_text') or row.get('auto_alarm',{}).get('text') or row['text'],row['created_at']
            lifecycle=cycles.get(target) or {}
            if target in deletes or (lifecycle.get('qt_event_id') and lifecycle.get('updated_at',0)>created):
                row['qt_projection']=version
                self.store.put_document(NS,row['event_id'],row)
                return
            binding=(self.store.resolve_notice_identity(work_type='event',target_record_id=target) or {}) if target else {}
            active=binding.get('active_item_id') or row.get('ding_qt_id') or target
            if not active:
                active='local_'+row['event_id']
            if row.get('ding_origin'):
                if row.get('ding_qt_id') and row['ding_qt_id']!=active:
                    self._remove_ding_qt_item(row['ding_qt_id'])
                row['ding_qt_id']=active
            data=self._qt_payload(row,active,text)
            if row.get('auto_alarm'):
                data.update(auto_alarm=True,auto_delivery=row['auto_delivery'],auto_count=row['auto_count'],
                            alarm_trigger=row['auto_alarm'].get('trigger','auto'))
            status={'start':'新增','update':'更新','end':'结束'}[action]
            data.update(status=status,action=action,ui_only=True,
                        _is_placeholder_record=not target,_upload_in_progress=False,_has_unuploaded_changes=False)
            if row.get('ding_origin'):
                data.update(ding_origin=True, ding_local_only=bool(row.get('ding_local_only')),
                            ding_edited=bool(row.get('ding_edited')))
                if not target:
                    data.update(record_id=active, _has_unuploaded_changes=bool(row.get('ding_local_only')))
            if row['state']=='ended':
                self.store.upsert_notice_identity(data,origin='portal')
                self.store.delete_qt_active_item(active_item_id=active,record_id=target)
                kind,payload='active_delete',data
            else:
                self.store.upsert_qt_active_item(data,section='event',origin='portal',
                    **({'allow_revive':True} if row.pop('ding_reopened', False) and not target else {}))
                kind,payload='active_upsert',{'item':{'section':'event','origin':'portal','payload':data,
                    'notice_type':'事件通告','active_item_id':active,'record_id':target}}
            row['qt_projection']=version
            suffix = ':'+str(row['auto_count']) if row.get('auto_alarm') else ''
            if row.get('ding_origin'):
                suffix+=':ding:'+str(row.get('ding_text_revision',0))
            self.store.enqueue_outbox_event('qt_action',{'kind':kind,'payload':payload,
                'idempotency_key':f"web-event:{row['event_id']}:{target}:{seq}:{row['metadata_revision']}:{kind}{suffix}"},
                documents={(NS,row['event_id']):row})

    def _repair_qt_projection(self,row):
        try:self.project_qt(row)
        except Exception:
            # No marker until the notification commits. Repair on the next local pass without re-upload.
            logging.getLogger(__name__).warning('网页事件共享列表待重试',exc_info=False)

    def metadata_fields(self,row):
        meta=row['metadata'];result={}
        mapping={'summary':'alarm_desc','building':'building','specialty':'specialty','level':'level','event_source':'source','occurrence_time':'occurrence_time','recover_time':'recover_time','transfer_to_overhaul':'transfer_to_overhaul'}
        for key,value in meta.items():
            if key not in mapping:continue
            if row.get('target_record_id') and key not in (row.get('dirty_keys') or []):continue
            if key in ('occurrence_time','recover_time'):value=self.runtime.service._repair_management_datetime_ms(value) if value else None
            if key=='building' and value:value=self.runtime.service._building_label_from_code(value)
            result[EVENT_NOTICE_FIELDS[mapping[key]]]=value if value!='' else None
        result.update({key:value for key,value in self.system_fields(row).items() if not row.get('target_record_id') or key in row.get('auto_dirty',[])})
        return result

    def system_fields(self,row):
        result={}
        if row.get('auto_alarm'):
            from .alarm_automation import STATUS_FIELD, SOURCE_FIELD
            source=row['auto_alarm']
            result[SOURCE_FIELD]=f"{source['scope']}/{source['table']}/{source['id']}"
            result[STATUS_FIELD]=row['auto_delivery']
        response_time=row.get('scan_registered_at') or (row.get('first_sent_at') and (row.get('dingtalk_start_at') or row.get('start_requested_at') or row['first_sent_at']))
        if response_time:result[EVENT_NOTICE_FIELDS['response_time']]=int(response_time*1000)
        if row.get('ended_at'):result[EVENT_NOTICE_FIELDS['end_time']]=int(row['ended_at']*1000)
        if row.get('update_times'):
            from datetime import datetime,timezone,timedelta
            lines=(row.get('progress_time_base') or '').splitlines()+[datetime.fromtimestamp(stamp,timezone(timedelta(hours=8))).strftime('%Y-%m-%d %H:%M:%S') for stamp in sorted(row['update_times'].values())]
            result[EVENT_NOTICE_FIELDS['progress_update']]='\n'.join(dict.fromkeys(value for value in lines if value))
        return result

    def _enqueue_verified_repair(self, row, remote):
        """Use the same durable, record-ID keyed handoff as a Qt end notice."""
        ding_active = (row.get('ding_origin') or row.get('ding_repair_match')) and row.get('state') == 'active'
        if ((row.get('state') != 'ended' and not ding_active) or row.get('sync_state') != 'synced'
                or row.get('delete_requested') or row.get('repair_review') or not row.get('target_record_id')
                or row.get('repair_enqueued_target') == row['target_record_id']
                or not row.get('metadata', {}).get('transfer_to_overhaul')):
            return
        try:
            service = self.runtime.service
            if ((not ding_active and not remote.get(EVENT_NOTICE_FIELDS['end_time']))
                    or not service._repair_transfer_eligible(remote)):
                return
            from .notice_history import ZONE, ledger_timestamp
            from datetime import datetime
            occurred = ledger_timestamp(type(service),remote[EVENT_NOTICE_FIELDS['occurrence_time']])
            scopes = service._repair_building_codes_from_value(remote.get(EVENT_NOTICE_FIELDS['building']))
            self.runtime.enqueue_event_repair_project(
                event_record_id=row['target_record_id'],
                notice_data={'transfer_to_overhaul': True},
                remote_fields={'是否转检修': True},
                scope=scopes[0] if len(scopes)==1 else 'ALL',
                source_month=datetime.fromtimestamp(occurred / 1000,ZONE).strftime('%Y-%m'),
            )
            with self.lock('event:'+row['event_id']):
                latest = self.get(row['event_id'])
                if latest and latest.get('target_record_id') == row['target_record_id']:
                    latest['repair_enqueued_target'] = row['target_record_id']
                    self.store.put_document(NS,row['event_id'],latest)
        except Exception as exc:
            # The event is already verified. Failure of the fast path must not
            # retry the message or modify the event. The regular scan recovers it.
            logging.getLogger(__name__).warning('网页转检修等待后台补查 %s', type(exc).__name__)

    def _ding_upload_blocked(self,row):
        if row.get('ding_local_only'):
            return True
        # Also cover a DingTalk job left pending by the previous version.
        if (row.get('ding_origin') and row.get('sync_state') in ('pending','retry')
                and row.get('operations')):
            from .dingtalk_events import local_level
            op=self.store.get_document(OPS,row['operations'][-1]) or {}
            return local_level((op.get('ding_source') or {}).get('level'))
        return False

    def process_metadata(self):
        writable=external_real_write_guard().get('real_write_allowed')
        from upload_event_module.services.service_registry import create_bitable_record_fields,update_bitable_record_fields,query_record_by_id
        attempted=0
        items=sorted(self.store.list_documents(NS),key=lambda item:item['payload'].get('last_sync_attempt',0))
        if writable and callable(getattr(self.runtime,'classify_event_specialty',None)):
            pending = [item['payload']['event_id'] for item in items
                       if (job:=item['payload'].get('ding_specialty_ai')) and job.get('state')=='pending'
                       and job.get('next_at',0)<=time.time()]
            if pending:
                _start_specialty_worker(self,pending)
        for item in items:
            row=item['payload']
            self._repair_qt_projection(row)
            if self._ding_upload_blocked(row):continue
            if not writable or row.get('delete_requested') or (row.get('end_rollback') or {}).get('state')=='pending':continue
            if row.get('state')=='deleted' or row.get('sync_state') not in ('pending','retry') or row.get('sync_next_at',0)>time.time():continue
            if not (row.get('operations') or row.get('target_record_id') or row.get('scan_registered_at')):continue
            if not row.get('target_record_id') and not (row.get('first_delivery_at') or row.get('scan_registered_at') or row.get('auto_alarm')):continue
            if attempted>=8:continue
            attempted+=1
            try:
                with self.lock('sync:'+row['event_id'],300):
                    with self.lock('event:'+row['event_id']):
                        row=self.get(row['event_id'])
                        if (self._ding_upload_blocked(row) or row.get('state')=='deleted' or row.get('delete_requested') or self._delete_status(row)
                                or (row.get('end_rollback') or {}).get('state')=='pending'
                                or row.get('sync_state') not in ('pending','retry')):continue
                        snapshot=row
                        if snapshot.get('auto_alarm'):
                            from .alarm_auto_rules import digest
                            if snapshot['auto_alarm']['table_key']!=digest(*self.runtime.service._event_source_config()[:2]):
                                raise PortalError('自动首报的事件表已变更，待管理员核对。')
                        target=row.get('target_record_id')
                        fields=self.metadata_fields(snapshot)
                        intent=row.get('create_intent')
                        attempt={**row,'last_sync_attempt':time.time()}
                        if fields and not target and not intent:
                            intent={'fields':dict(fields),'client_token':str(uuid.uuid4()),'created_at':time.time()}
                            attempt['create_intent']=intent
                        self.store.put_document(NS,row['event_id'],attempt)
                    if not fields and not target:continue
                    if not target and snapshot.get('auto_alarm') and snapshot.get('create_intent'):
                        from .alarm_automation import SOURCE_FIELD,find_source_record
                        target=find_source_record(self.runtime.service,intent['fields'][SOURCE_FIELD])
                        if not target and time.time()-intent['created_at']>23*3600:
                            raise PortalError('自动首报创建结果待人工确认，请核对来源告警ID。')
                    if not snapshot.get('target_record_id'):
                        if not target:
                            ok,target=create_bitable_record_fields('事件通告',intent['fields'],client_token=intent['client_token'],audit_action='事件资料自动新增')
                        else:
                            ok=True
                        if not ok or not isinstance(target,str) or not re.fullmatch(r'rec[A-Za-z0-9_-]+',target):
                            raise PortalError('多维表新增尚未完成，消息发送不受影响。')
                        with self.lock('event:'+row['event_id']):
                            current=self.get(row['event_id']);current['target_record_id']=target
                            from .event_priority import STATE_LOCK
                            with STATE_LOCK:self.store.put_documents_atomic({(NS,row['event_id']):current,**(self._priority_documents(current) if current.get('lifecycle_sequence') or current.get('scan_registered_at') or current.get('auto_alarm') else {})})
                        self._repair_qt_projection(current)
                    ok,remote=query_record_by_id(target,'事件通告')
                    if not ok or not isinstance(remote,dict):raise PortalError('多维表记录暂未读回，资料保留等待同步。')
                    def same(actual,expected):
                        if expected is None:return actual in (None,'',[],{})
                        if isinstance(expected,str):
                            from upload_event_module.services.handlers.base import notice_field_text
                            return notice_field_text(actual)==expected
                        return actual==expected
                    if snapshot.get('auto_alarm'):
                        from .alarm_automation import SOURCE_FIELD
                        expected_source = self.system_fields(snapshot)[SOURCE_FIELD]
                        if not same((remote.get('fields') or {}).get(SOURCE_FIELD),expected_source):
                            raise PortalError('告警编号与原记录不符，已暂停同步，请人工核对。')
                    baseline=snapshot.get('synced_fields') or (snapshot.get('create_intent') or {}).get('fields') or {}
                    progress_key=EVENT_NOTICE_FIELDS['progress_update']
                    if progress_key in fields:
                        from upload_event_module.services.handlers.base import notice_field_text
                        fields[progress_key]='\n'.join(dict.fromkeys(notice_field_text((remote.get('fields') or {}).get(progress_key)).splitlines()+fields[progress_key].splitlines()))
                    # Only explicitly edited manual fields are patched. Preserve later
                    # corrections to automatic timestamps made by another workflow.
                    preserved={key:(remote.get('fields') or {}).get(key) for key in self.system_fields(snapshot)
                        if key!=progress_key and key in fields and key in baseline and not same((remote.get('fields') or {}).get(key),baseline[key])
                        and not same((remote.get('fields') or {}).get(key),fields[key])}
                    # An AI suggestion only fills a blank. A human edit in Bitable always wins.
                    specialty_key=EVENT_NOTICE_FIELDS['specialty']
                    ai=snapshot.get('ding_specialty_ai') or {}
                    remote_specialty=''
                    if ai.get('state')=='filled' and specialty_key in fields:
                        from upload_event_module.services.handlers.base import notice_field_text
                        actual=(remote.get('fields') or {}).get(specialty_key)
                        remote_specialty=notice_field_text(actual).strip()
                        if remote_specialty and remote_specialty not in ('/',fields[specialty_key]):
                            preserved[specialty_key]=actual
                    fields={key:value for key,value in fields.items() if key not in preserved}
                    changed={key:value for key,value in fields.items() if not same((remote.get('fields') or {}).get(key),value)}
                    if changed:
                        ok,_=update_bitable_record_fields(target,'事件通告',changed)
                        if not ok:raise PortalError('资料同步尚未完成，后台将重试。')
                        ok,remote=query_record_by_id(target,'事件通告')
                    if snapshot.get('auto_alarm'):
                        fields[SOURCE_FIELD]=expected_source
                    if not ok or any(not same((remote.get('fields') or {}).get(k),v) for k,v in fields.items()):raise PortalError('资料写入待回读核验。')
                    with self.lock('event:'+row['event_id']):
                        current=self.get(row['event_id'])
                        current.setdefault('first_uploaded_at',time.time())
                        if specialty_key in preserved and current.get('ding_specialty_ai')==ai:
                            current['metadata']['specialty']=remote_specialty
                            current['manual_specialty']=True
                            current.pop('ding_specialty_ai',None)
                            current.pop('qt_projection',None)
                        dirty=[key for key in current.get('dirty_keys',[]) if key not in snapshot.get('dirty_keys',[]) or current['metadata'].get(key)!=snapshot['metadata'].get(key)]
                        automatic=[key for key in current.get('auto_dirty',[]) if key not in snapshot.get('auto_dirty',[]) or self.system_fields(current).get(key)!=self.system_fields(snapshot).get(key)]
                        current.update(sync_revision=snapshot['metadata_revision'],dirty_keys=dirty,auto_dirty=automatic,synced_fields={**(current.get('synced_fields') or {}),**fields,**preserved},sync_error='',sync_state='synced' if current['metadata_revision']==snapshot['metadata_revision'] else 'pending')
                        from .event_priority import STATE_LOCK
                        with STATE_LOCK:self.store.put_documents_atomic({(NS,row['event_id']):current,
                            **(self._priority_documents(current) if current.get('lifecycle_sequence') or current.get('scan_registered_at') or current.get('auto_alarm') else {})})
                    self._repair_qt_projection(current)
                    self._enqueue_verified_repair(current, remote.get('fields') or {})
                    self.runtime.service.clear_target_record_cache();self.runtime.clear_payload_cache()
            except Exception as exc:
                with self.lock('event:'+row['event_id']):
                    current=self.get(row['event_id'])
                    newer=current['metadata_revision']!=row['metadata_revision']
                    current.update(sync_state='pending' if newer else 'retry',sync_next_at=0 if newer else time.time()+60,sync_error='' if newer else str(exc) if isinstance(exc,PortalError) else '资料同步暂未完成，后台将重试；群消息不受影响。')
                    self.store.put_document(NS,row['event_id'],current)


_worker_lock=threading.Lock()
_workers={}
_message_executor=ThreadPoolExecutor(max_workers=4,thread_name_prefix='web-event-operation')
_message_jobs=[]

def _start_specialty_worker(service, pending):
    from .dingtalk_events import run_specialty
    def classify():
        for event_id in pending:
            try:
                run_specialty(service,event_id)
            except Exception as exc:
                logging.getLogger(__name__).warning('钉钉事件专业待重试 %s',type(exc).__name__)
    with _worker_lock:
        previous=_workers.get('specialty')
        if previous is not None and previous.is_alive():return
        thread=threading.Thread(target=classify,name='ding-event-specialty',daemon=True)
        _workers['specialty']=thread
        thread.start()

def _start_metadata_worker(service):
    previous=_workers.get('metadata')
    if previous is not None and previous.is_alive():return
    thread=threading.Thread(target=service.process_metadata,name='web-event-metadata',daemon=True)
    _workers['metadata']=thread
    thread.start()

def register_scan(runtime,building,text):
    service=EventNoticeDelivery(runtime)
    state=service.register_scan(building,text)
    if state=='pending':
        try:
            with _worker_lock:_start_metadata_worker(service)
        except RuntimeError:
            logging.getLogger(__name__).warning('扫码事件已登记，等待定时归档任务处理')
    return state

def dispatch(runtime):
    service=EventNoticeDelivery(runtime)
    with _worker_lock:
        _message_jobs[:]=[job for job in _message_jobs if not job.done()]
        if len(_message_jobs)<4:
            for task in service.claim_messages(4-len(_message_jobs)):_message_jobs.append(_message_executor.submit(service.process_message_task,task))
        _start_metadata_worker(service)
