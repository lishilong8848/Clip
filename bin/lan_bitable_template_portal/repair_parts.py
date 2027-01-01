"""Same-origin repair workflow for personal Lighthouse users. Panorama owns stock and approvals."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import re
import secrets
import time

import httpx
from fastapi import Request
from starlette.responses import JSONResponse

from .bridge_requests import read_limited, same_origin
from .module_access import (allowed_modules, professional_record_visible, profession_visible,
                            session_engineer_professions)
from .panorama_peer import ORIGIN, automatic, panorama_tls_context, signing_key, transient_read_error
from .panorama_todos import SCOPES, TABLE_ID, viewer
from .portal_auth import request_profile_read
from .portal_service import PortalError, external_real_write_guard

ENDPOINT = ORIGIN+'/api/lighthouse/repair-parts'
ACTIONS = {'list','options','create','act','candidates','todos'}
WRITES = {'create','act'}
RECORD = re.compile(r'rec[A-Za-z0-9_-]{1,125}')
# Leave space for the signed envelope inside Panorama's 56 MiB route limit.
MAX_BODY = 56*1024*1024-4096
USAGE = 'repair_part_consumption'


def signed_parts(key, person, scopes, command):
    request = dict(tableId=TABLE_ID,recordId=person,scopes=list(scopes),timestamp=int(time.time()),
                   nonce=secrets.token_hex(16),command=command)
    raw = json.dumps(request, ensure_ascii=False, allow_nan=False, separators=(',',':')).encode()
    subkey = hmac.digest(key, b'lighthouse-panorama/repair-parts/1','sha256')
    fingerprint = b'parts-v1\n'+hashlib.sha256(raw).hexdigest().encode()
    return raw, {'Content-Type':'application/json', 'X-Lighthouse-Signature':hmac.digest(subkey,fingerprint,'sha256').hex()}


def revision_for(key,owner,professions,command,value):
    # A matching upstream list must not retain a wider old Lighthouse scope in a browser.
    context = [owner,professions,command['scope'],command.get('repairId'),command.get('followupId'),value]
    tag=hmac.digest(key,b'parts-view\n'+json.dumps(context).encode(),'sha256').hex()[:24]
    return value+'.'+tag


def validate(command):
    if not isinstance(command,dict) or command.get('action') not in ACTIONS or command.get('scope') not in SCOPES:
        raise ValueError('请选择有效的操作和维修楼栋。')
    action=command['action']
    if 'ifRevision' in command and (action!='list' or not isinstance(command['ifRevision'],str)
                                    or len(command['ifRevision'])>160):
        raise ValueError('备件清单版本无效。')
    if action=='todos':
        requested = command.get('scopes',[command['scope']])
        if (not isinstance(requested,list) or not 0<len(requested)<=len(SCOPES)
                or not set(requested)<=SCOPES or len(set(requested))!=len(requested)
                or command['scope'] not in requested or set(command)-{'action','scope','scopes'}):
            raise ValueError('待办楼栋无效。')
    elif 'scopes' in command:
        raise ValueError('请选择单一维修楼栋。')
    for name in ('repairId','followupId'):
        if name in command or action in WRITES | {'candidates'}:
            if not isinstance(command.get(name),str) or not RECORD.fullmatch(command[name]):
                raise ValueError('请先保存维修跟进，再办理备件。')
    if command.get('followupId') and not command.get('repairId'):
        raise ValueError('请选择关联的维修单。')
    if action in WRITES and not re.fullmatch(r'[a-f0-9]{32}',str(command.get('mutationId',''))):
        raise ValueError('请使用原操作编号核对本次申请。')
    if action in ('act','candidates') and not (command.get('partId') and command.get('lineId')):
        raise ValueError('请选择具体的备件需求及来源。')
    if action=='act' and type(command.get('version')) is not int:
        raise ValueError('需求版本已变化，请刷新。')
    if 'sourceScope' in command and command['sourceScope'] not in SCOPES:
        raise ValueError('请核对借出楼栋。')


def actor(controller,runtime,request,command):
    auth=runtime.auth_manager
    with request_profile_read(auth):
        session=controller._current_session(request)
        if not session or 'repair_management' not in allowed_modules(auth,session):
            raise PermissionError
        multi=command['action']=='todos'
        owner=viewer(controller,auth,request,'ALL' if multi else command['scope'])
        requested=tuple(sorted(command.get('scopes',[command['scope']])))
        if not owner or not set(requested)<=set(owner[2]):
            raise PermissionError
        professions=session_engineer_professions(auth,session)
        if not profession_visible(professions,command.get('specialty')):
            raise PermissionError
        return (owner[0],owner[1],requested),professions


def check_link(service,command,professions):
    """Recheck actual business records before writing, never trust IDs or a scope sent by a browser."""
    from .portal_service import REPAIR_SOURCE_APP_TOKEN, REPAIR_FOLLOWUP_TABLE_ID, WORK_TYPE_REPAIR, NOTICE_TYPE_REPAIR
    repair_id=command['repairId']
    scope=command['scope']
    summary=service._ensure_repair_management_record_in_scope(repair_id,scope)
    if not professional_record_visible(professions,summary):
        raise PermissionError
    _, metas=service._load_table_fields(app_token=REPAIR_SOURCE_APP_TOKEN,table_id=REPAIR_FOLLOWUP_TABLE_ID)
    records=service._load_table_records_by_ids(app_token=REPAIR_SOURCE_APP_TOKEN,table_id=REPAIR_FOLLOWUP_TABLE_ID,
        meta_by_name=metas,work_type=WORK_TYPE_REPAIR,notice_type=NOTICE_TYPE_REPAIR,record_ids=[command['followupId']])
    if (len(records)!=1 or records[0].get('record_id')!=command['followupId']
            or set(service._repair_followup_parent_ids(records[0]))!={repair_id}
            or not service._repair_followup_record_in_scope(records[0],scope)
            or not professional_record_visible(professions,records[0])):
        raise PermissionError


def filter_result(data,cmd,professions):
    if not isinstance(data,dict):
        raise ValueError('备件回执格式错误。')
    def belongs(item):
        return (isinstance(item,dict) and item.get('scope')==cmd['scope']
                and all(item.get(key)==cmd[key] for key in ('repairId','followupId') if key in cmd)
                and ('partId' not in cmd or item.get('id')==cmd['partId'])
                and profession_visible(professions,item.get('specialty')))
    if cmd['action']=='todos':
        scopes=cmd.get('scopes',[cmd['scope']])
        allowed=('id','scope','repairId','followupId','specialty','version','name','count')
        data={'revision':data['revision'],'items':[
            {k:item[k] for k in allowed} for item in data['items']
            if item.get('scope') in scopes and profession_visible(professions,item.get('specialty'))
            and type(item.get('count')) is int and item['count']>0]}
    elif cmd['action']=='list':
        data['items']=[p for p in data['items'] if belongs(p)]
    elif cmd['action']=='options':
        data['items']=[p for p in data['items'] if profession_visible(professions,p.get('specialty'))]
    elif cmd['action'] in WRITES and not belongs(data.get('item')):
        raise PermissionError
    return data


def project_outbound(store, data):
    """One local follow-up projection per allocated line, never a second inventory write."""
    rows = data['items'] if 'items' in data else [data['item']]
    receipts, links = {}, {}
    for part in rows:
        for line in part.get('lines',[]):
            documents = line.get('documents') or {}
            # Store only references returned by the authorized parts service. An
            # empty/partial response is never evidence that a purchase was cancelled.
            if (line.get('id') and part.get('repairId') and part.get('followupId')
                    and (documents.get('purchase') or documents.get('inbound'))):
                refs = {k:v for k,v in documents.items() if k in ('purchase','inbound')
                        and isinstance(v,str) and RECORD.fullmatch(v)}
                if refs:
                    links[part['repairId']+':'+line['id']] = {
                        **{k:part.get(k) for k in ('repairId','followupId','scope','specialty')},
                        'lineId':line['id'],'documents':refs}
            outbound = documents.get('outbound')
            if not (type(line.get('used')) is int and line['used']>0 and line['used']==line.get('quantity')
                    and isinstance(outbound,str) and RECORD.fullmatch(outbound)):
                continue
            reference = {k:part[k] for k in ('repairId','followupId','scope','specialty','name','specification','unit')}
            receipt = dict(reference, lineId=line['id'], used=line['used'], outbound=outbound)
            key = part['repairId']+':'+line['id']
            receipts[key]=receipt
    if receipts:
        store.put_documents(USAGE,receipts,only_missing=True)
    if links:
        store.put_documents('repair_part_links',links)


def followup_usage(store, repair_id, records, scope, professions):
    if not records or not hasattr(store,'list_documents'):
        return
    by_id = {record['record_id']:record for record in records}
    for doc in store.list_documents(USAGE,key_prefix=repair_id+':'):
        receipt = doc['payload']
        record = by_id.get(receipt.get('followupId'))
        if (record is not None and receipt.get('repairId')==repair_id
                and scope in ('ALL',receipt.get('scope'))
                and profession_visible(professions,receipt.get('specialty'))):
            record.setdefault('actual_spare_usage',[]).append(receipt)


def install_repair_parts(app,controller,runtime,peer):
    def reply(status,value):
        return JSONResponse({'ok':True,'data':value} if status==200 else {'ok':False,'error':value},
                            status_code=status,headers={'Cache-Control':'private, no-store'})

    @app.post('/api/repair-management/parts',include_in_schema=False)
    async def parts(request: Request):
        try:
            if not same_origin(request):
                return reply(403,'请从灯塔维修页面办理。')
            if not await asyncio.to_thread(controller._current_session,request):
                return controller._auth_required_response()
            body=await read_limited(request,MAX_BODY)
            command=await asyncio.to_thread(json.loads,body) if len(body)>65536 else json.loads(body)
            del body
            validate(command)
            owner,professions=await asyncio.to_thread(actor,controller,runtime,request,command)
        except PermissionError:
            return reply(403,'请使用有该楼栋维修权限的个人账号办理。')
        except (ValueError,TypeError,RecursionError):
            return reply(400,'请核对需求编号、附件大小及维修跟进记录。')
        write=command['action'] in WRITES
        started=time.monotonic()
        stage='link'
        try:
            if write and not external_real_write_guard().get('real_write_allowed'):
                return reply(403,'当前环境未开启正式业务写入。')
            if write or command['action']=='candidates':
                await asyncio.to_thread(check_link,runtime.service,command,professions)
            manual=signing_key()
            if not manual and not automatic(controller):
                return reply(503,'全景通信尚未启用，请联系管理员核对。')
            stage='peer'
            key=manual or await peer.get()
            args=controller,runtime,request,command
            async with httpx.AsyncClient(verify=await panorama_tls_context(),trust_env=False, follow_redirects=False,timeout=35 if write else 8) as client:
                for attempt in range(1 if write else 2):
                    if attempt and (manual!=signing_key() or (not manual and not automatic(controller))):
                        raise PermissionError
                    if await asyncio.to_thread(actor,*args)!=(owner,professions):
                        raise PermissionError
                    outbound=command.copy()
                    token=outbound.pop('ifRevision','')
                    if token and '.' in token:
                        previous=token.rsplit('.',1)[0]
                        if token==revision_for(key,owner,professions,command,previous):
                            outbound['ifRevision']=previous
                    stage='request'
                    if write:
                        raw,headers=await asyncio.to_thread(signed_parts,key,owner[1],owner[2],outbound)
                        response=await client.post(ENDPOINT,content=raw,headers=headers)
                        break
                    # Reserve time for the final permission check and projection
                    # before the browser's 15s read deadline.
                    remaining=12-(time.monotonic()-started)
                    if remaining<=0:
                        raise TimeoutError
                    raw,headers=signed_parts(key,owner[1],owner[2],outbound)
                    try:
                        response=await asyncio.wait_for(client.post(ENDPOINT,content=raw,headers=headers),
                                                        timeout=remaining)
                        if response.status_code>=500:
                            response.raise_for_status()
                    except httpx.HTTPError as exc:
                        if attempt or not transient_read_error(exc):
                            raise
                        await asyncio.sleep(.15)
                        continue
                    if response.status_code!=403 or manual or attempt:
                        break
                    new_key=await peer.get(old=key)
                    if new_key==key:
                        break
                    key=new_key
            if (await asyncio.to_thread(actor,*args)!=(owner,professions) or manual!=signing_key()
                    or (not manual and not automatic(controller))):
                raise PermissionError
            if response.status_code in (401,403):
                raise PermissionError
            stage='response'
            if response.status_code>=500:
                response.raise_for_status()
            payload=response.json()
            if not isinstance(payload,dict):
                raise ValueError
            if response.status_code in (400,409,413,422):
                detail=payload.get('message') or payload.get('error')
                return reply(response.status_code,detail[:240] if isinstance(detail,str) else '备件数据已变化，请刷新核对。')
            response.raise_for_status()
            if payload.get('ok') is not True:
                raise ValueError
            result=filter_result(payload['data'],command,professions)
            if command['action']=='list':
                result['revision']=revision_for(key,owner,professions,command,result['revision'])
                if result.get('unchanged') and (not outbound.get('ifRevision') or result['revision']!=token):
                    raise ValueError('备件版本未核实。')
            if write or command['action']=='list':
                try:
                    await asyncio.to_thread(project_outbound,runtime.state_store,result)
                except Exception as exc:
                    # The business result is final. The next read reconciles the projection.
                    logging.getLogger(__name__).warning('维修用量等待重新核对 %s',type(exc).__name__)
                    result['usagePending']=True
                    if command['action']=='list':
                        # A conditional poll would return no lines to reconcile.
                        result['revision']=''
            return reply(200,result)
        except PermissionError:
            return reply(403,'人员、楼栋或办理权限未通过核验。请核对原申请或转交有权人员。')
        except (TimeoutError,httpx.HTTPError,TypeError,ValueError,KeyError,PortalError,OverflowError,RecursionError) as exc:
            logging.getLogger(__name__).warning(
                '全景备件请求失败 action=%s stage=%s error=%s status=%s ms=%d',
                command['action'],stage,type(exc).__name__,getattr(getattr(exc,'response',None),'status_code',None),
                (time.monotonic()-started)*1000)
            return reply(503,'办理结果待核对，请保留原申请编号，刷新查看进度。' if write else '全景数据暂不可用，请稍后重试。')
