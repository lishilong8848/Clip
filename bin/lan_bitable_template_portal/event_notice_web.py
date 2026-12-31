"""Web event cards reuse the existing durable notice job pipeline."""
import asyncio
import re
from urllib.parse import urlsplit
from fastapi import Request
from fastapi.responses import JSONResponse
from starlette.background import BackgroundTask
from .portal_service import PortalError
from .module_access import require_module
from upload_event_module.config import EVENT_LEVEL_OPTIONS, EVENT_SOURCE_OPTIONS, SPECIALTY_OPTIONS

EVENT_ID=re.compile(r'(?:web_[a-f0-9]{32}|remote_rec[A-Za-z0-9_-]+)')


def repair_decision(text):
    """A literal keyword anywhere in an event notice is sufficient, even before close."""
    compact = re.sub(r'[\s\u200b-\u200d\ufeff]', '', text or '')
    if not compact.startswith('【事件通告】'):
        return None
    if '转检修' in compact:
        return True
    # Retain the previously supported affirmative variant without matching standalone 检修.
    if re.search(r'(?:】|[，,；;。！!、])(?:后续|该事件|本事件|事件|已|确定|决定|需要|需|将)*转入检修(?:处理|跟进|办理|工单|继续跟进|进行处理)?(?:[；;，,。！!【]|$)', compact):
        return True
    return None


def parse_event_metadata(service, text, scopes, info=None, *, max_bytes=15000):
    """Extract only identifiable event details; never invent missing values."""
    from upload_event_module.core.parser import extract_event_info
    from upload_event_module.services.handlers.event_notice import EventNoticeHandler
    from upload_event_module.time_parser import parse_single_datetime
    if not isinstance(text, str) or len(text.encode('utf-8')) > max_bytes:
        raise PortalError('事件原文过长或格式无效。')
    handler=EventNoticeHandler()
    if info is None:info=extract_event_info(text) or {}
    section=lambda *labels: next((value for label in labels if (value:=handler._extract_section(text,label))), '')
    result={}
    summary=section('概述','告警描述','标题','名称')
    if summary:result['summary']=summary[:5000]
    location=section('楼栋','机楼','位置','地点') or section('标题','名称')
    codes=service._building_codes_from_value(location)
    if len(codes)==1 and codes[0] in scopes:result['building']=codes[0]
    level=handler._normalize_event_level(section('事件等级','等级') or info.get('level') or '',section('标题','名称'))
    if level in EVENT_LEVEL_OPTIONS:result['level']=level
    source=handler._detect_event_source(text)
    if source in EVENT_SOURCE_OPTIONS:result['event_source']=source
    specialty=section('专业','专业类别','所属专业')
    choices=[value for value in SPECIALTY_OPTIONS if value!='/' and value in specialty]
    if len(choices)==1:result['specialty']=choices[0]
    if repair_decision(text):
        result['transfer_to_overhaul'] = True
    # A year and time are required; an incomplete date must not be guessed.
    for key,labels in (('occurrence_time',('事件发生时间','发生时间','时间')),('recover_time',('事件恢复时间','恢复时间'))):
        value=section(*labels)
        if re.search(r'\b\d{4}[-/.年]',value) and re.search(r'\d{1,2}[:：时点]\d{1,2}',value):
            parsed=parse_single_datetime(value)
            if parsed:result[key]=parsed.strftime('%Y-%m-%d %H:%M')
    return result


def event_mention_buildings(service, text, scopes, row, patch, manual_fields):
    """Find event buildings without turning missing metadata into a send requirement."""
    from upload_event_module.services.handlers.event_notice import EventNoticeHandler
    metadata=(row or {}).get('metadata') or {}
    patch=patch if isinstance(patch,dict) else {}
    manual_fields=manual_fields if isinstance(manual_fields,list) else []
    if 'building' in manual_fields:
        codes=service._building_codes_from_value(patch.get('building',metadata.get('building','')))
    else:
        handler=EventNoticeHandler()
        found=[set(service._building_codes_from_value(handler._extract_section(text,label)))
               for label in ('楼栋','机楼','位置','地点','标题','名称')]
        found=[item for item in found if item]
        # Conflicting explicit text is ambiguous; never guess who should be mentioned.
        if found and any(item!=found[0] for item in found[1:]):return []
        codes=list(found[0]) if found else service._building_codes_from_value(metadata.get('building',''))
    codes=[code for code in ('110','A','B','C','D','E','H') if code in codes]
    return list(dict.fromkeys(codes)) if codes and set(codes).issubset(scopes) else []


def prepare_event(service,payload,job_id):
    action=str(payload.get('action') or '')
    status={'start':'新增','update':'更新','end':'结束'}.get(action)
    if not status:raise PortalError('请选择开始、更新或结束。')
    values={key:str(payload.get(key) or '').strip() for key in ('title','content','impact','progress','event_source','level','specialty')}
    values['content']=values['content'] or values['title']
    when=service._format_input_datetime(payload.get('time_str') or payload.get('start_time'))
    if not all(values[key] for key in ('title','content','impact','progress','event_source','level','specialty')) or not when:
        raise PortalError('事件必填字段不完整，请填写标题、发生时间、来源、等级、专业、概述、影响和进展。')
    if values['level'] not in EVENT_LEVEL_OPTIONS or values['event_source'] not in EVENT_SOURCE_OPTIONS:
        raise PortalError('事件等级或来源字段无效，请重新选择。')
    scope=service._normalize_scope(payload.get('scope'))
    building,codes=service._resolve_notice_submit_building(scope=scope,request_payload=payload,
        building=payload.get('building'),title=values['title'],location='',content=values['content'],
        work_type_label='事件通告',allow_scope_fallback=True)
    target=service._target_record_id_from_request_payload(payload) if action!='start' else ''
    if action!='start' and not target:raise PortalError('事件目标记录缺失，请刷新后核对。')
    code,recipients,error=service._recipients_for_building_codes(codes,fallback_building=building)
    if error:raise PortalError(error)
    prepared={**values,'job_id':job_id,'operation_id':payload.get('operation_id') or job_id,
        'work_type':'event','notice_type':'事件通告','action':action,'status':status,'manual':True,
        'scope':scope,'scope_label':service._scope_label(scope),'building':building,'building_code':code,
        'building_codes':codes,'buildings':[service._building_label_from_code(c) for c in codes],
        'target_building':service._building_label_from_codes(codes),'record_id':payload.get('record_id') or payload.get('manual_id'),
        'source_record_id':'','target_record_id':target,'active_item_id':payload.get('active_item_id') or '',
        'time_str':when,'start_time':when,'end_time':'','response_time':service._action_response_time(payload),
        'recipients':recipients,'skip_personal_message':False,'extra_images':[],
        'recover_selected':False,'transfer_to_overhaul':payload.get('transfer_to_overhaul')}
    return prepared


def install_event_notice_web(app,controller,runtime):
    from .event_notice_delivery import EventNoticeDelivery,NS,SCOPES
    from . import event_notice_delivery
    manager=EventNoticeDelivery(runtime)

    def qt_listing(scope,granted,known,target_id):
        service=runtime.service
        rows={}
        store=runtime.state_store
        stored=store.find_qt_active_items(record_id=target_id) if target_id else store.list_qt_active_items(events_only=True)
        for projection in store.project_visible_qt_active_items(stored):
            item=projection['payload']
            if service._item_work_type(item)!='event':continue
            target=str(item.get('target_record_id') or item.get('record_id') or '')
            if not target.startswith('rec') or target in known:continue
            codes=service._clean_building_codes(item.get('building_codes') or item.get('buildings') or item.get('building'))
            if not codes or not set(codes)<=granted or not service._scope_matches_buildings(scope,codes):continue
            rows[target]={**item,'record_id':target,'building_codes':codes,'building':service._building_label_from_codes(codes)}
        return rows

    def legacy_listing(scope,refresh,granted,known,target_id):
        service=runtime.service
        rows=qt_listing(scope,granted,known,target_id)
        from upload_event_module.config import get_field_config
        from upload_event_module.services.handlers.event_notice import EventNoticeHandler
        field_config=get_field_config('事件通告')
        records=[]
        for record in service._target_records_for_notice_type('事件通告','event',force_refresh=refresh):
            target=record['record_id']
            if target in known or target_id and target!=target_id:continue
            fields=record.get('display_fields') or {}
            codes=service._target_record_building_codes(fields,field_config)
            if not codes or not service._scope_matches_buildings(scope,codes) or not set(codes)<=granted:continue
            records.append((target,record,fields,codes))
        texts=runtime.state_store.latest_event_notice_texts([target for target,_,_,_ in records])
        handler=EventNoticeHandler()
        for target,record,fields,codes in records:
            current=rows.get(target,{})
            original=texts.get(target)
            if original and not current.get('text'):
                parsed={key:handler._extract_section(original,label) for key,label in (('title','标题'),('content','概述'),('impact','影响'),('progress','进展'))}
                current={**parsed,**current,'text':original}
            form=service._target_record_form_fields(work_type='event',notice_type='事件通告',target_record=record)
            # Qt projection retains the full original text, including progress.
            merged={**form,**current,'record_id':target,'target_record_id':target,'work_type':'event',
                'notice_type':'事件通告','building_codes':codes,'building':service._building_label_from_codes(codes),
                'transfer_to_overhaul':service._event_checkbox_checked(fields.get(field_config.get('transfer_to_overhaul'))),
                'recover_time':service._target_form_datetime_value(fields.get(field_config.get('recover_time'))),
                'progress_time_base':service._clean_source_text(fields.get(field_config.get('progress_update'))),
                'ended':service._event_status(fields)=='已结束'}
            merged['time_str']=merged.get('time_str') or form.get('start_time','')
            merged['content']=merged.get('content') or merged.get('alarm_desc') or merged.get('title','')
            rows[target]=merged
        return rows

    def scope_context(session,scope):
        auth=runtime.auth_manager
        allowed_options=getattr(auth,'filter_scope_options',None)
        granted=({option['value'] for option in allowed_options([{'value':code} for code in SCOPES],session)}
                 if callable(allowed_options) else {code for code in SCOPES if auth.scope_allowed(session,code)})
        if scope not in ('ALL','CAMPUS'):
            scope=controller._authorized_scope_or_error(session,scope)
        allowed=[c for c in SCOPES if c in granted and (scope in ('ALL','CAMPUS') or scope==c)]
        if not allowed:raise PortalError('当前楼栋范围不可用。')
        return allowed, granted

    def options(session,scope,context=None):
        allowed,_ = context or scope_context(session,scope)
        from .account_policy import require_notice_delete
        try:require_notice_delete(runtime.auth_manager,session,'event');can_delete=True
        except PortalError:can_delete=False
        return {'user_id':str((session.get('user') or {}).get('open_id') or ''),'scopes':allowed,'levels':list(EVENT_LEVEL_OPTIONS),'specialties':list(SPECIALTY_OPTIONS),
                'sources':list(EVENT_SOURCE_OPTIONS),'can_delete':can_delete,
                'defaults':manager.preference(str((session.get('user') or {}).get('open_id') or '')),
                'robots':[{key:r[key] for key in ('id','name','remark','scopes','types')} for r in manager.ding.config()['robots'] if r['enabled'] and (not r['types'] or '事件通告' in r['types']) and (not r['scopes'] or set(allowed)&set(r['scopes']))]}

    def access_check(session,granted):
        from .module_access import professional_record_visible, session_engineer_professions
        actor=str((session.get('user') or {}).get('open_id') or '')
        professions=session_engineer_professions(runtime.auth_manager,session)
        def authorized(row):
            if row.get('created_by') and not row.get('operations') and not row.get('target_record_id') and row['created_by']!=actor:
                return False
            scopes=row.get('access_scopes') or []
            return bool(scopes) and set(scopes)<=granted and professional_record_visible(professions,row)
        return authorized

    def list_visible(row,authorized,scopes):
        return bool(row and row.get('state')!='deleted' and (row.get('operations') or row.get('target_record_id') or row.get('scan_registered_at'))
                    and authorized(row) and set(row['access_scopes']).intersection(scopes))

    def existing_rows(event_id):
        if event_id:
            identity=manager.canonical_id(event_id) if event_id.startswith('remote_') else event_id
            row=manager.get(identity)
            return [row] if row else []
        return [item['payload'] for item in runtime.state_store.list_documents(NS)]

    def import_legacy(rows,scope,granted,event_id,remote,refresh):
        if event_id and not event_id.startswith('remote_'):
            return 0
        target_id=event_id.removeprefix('remote_')
        known={row['target_record_id'] for row in rows if row.get('target_record_id')}
        if target_id and target_id in known:
            return 0
        records=(legacy_listing(scope,refresh,granted,known,target_id) if remote
                 else qt_listing(scope,granted,known,target_id))
        imported=[]
        for target,item in records.items():
            row=manager.new('remote_'+target,'',item['building_codes'])
            row.update(state='ended' if item.get('ended') else 'active',target_record_id=target,progress_time_base=item.get('progress_time_base') or '',
                text=item.get('text') or runtime.service.build_event_notice_text(status='结束' if item.get('ended') else '更新',title=item.get('title',''),source=item.get('event_source') or item.get('source',''),time_str=item.get('time_str',''),summary=item.get('content',''),impact=item.get('impact',''),progress=item.get('progress','')),
                metadata={'summary':item.get('content') or item.get('title',''),'building':item['building_codes'][0] if len(item['building_codes'])==1 else item['building'],'specialty':item.get('specialty') or '',
                    'level':item.get('level') or '','event_source':item.get('event_source') or item.get('source') or '',
                    'occurrence_time':item.get('time_str') or item.get('start_time') or '',
                    'transfer_to_overhaul':bool(item.get('transfer_to_overhaul')),'recover_time':item.get('recover_time') or ''},sync_state='synced')
            row['synced_fields']=manager.metadata_fields({**row,'target_record_id':''})
            imported.append(row)
        runtime.state_store.insert_web_event_history(imported)
        return len(imported)

    def listing(session,scope,refresh=False,local=False,event_id='',sync=False):
        context=scope_context(session,scope)
        rows=existing_rows(event_id)
        imported=0
        warning=''
        try:
            imported=import_legacy(rows,scope,context[1],event_id,not local,refresh)
        except Exception:warning='远端历史事件暂未完整返回，已保留本地记录；发送新消息不受影响。'
        if sync:
            return {'imported':imported,'warning':warning}
        if imported:
            rows=existing_rows(event_id)
        result=options(session,scope,context)
        authorized=access_check(session,context[1])
        # A remote import can race the first record binding. The durable web identity owns that target.
        web_targets={row['target_record_id'] for row in rows if row.get('target_record_id') and row['event_id'].startswith('web_')}
        visible=[row for row in rows if not (row['event_id'].startswith('remote_') and row.get('target_record_id') in web_targets)
                 and list_visible(row,authorized,result['scopes'])]
        deps=runtime.state_store.web_event_dependencies([r['operations'][-1] for r in visible if r.get('operations')],
                                                        [r.get('target_record_id') for r in visible])
        result['items']=[manager.public(row,dependencies=deps) for row in sorted(visible,key=lambda r:r.get('updated_at') or r.get('created_at') or 0,reverse=True)
                         if deps[2].get(row.get('target_record_id'))!='completed']
        result['warning']=warning
        return result

    async def endpoint(request:Request):
        session=await asyncio.to_thread(controller._current_session,request)
        if not session:return controller._auth_required_response()
        try:require_module(runtime.auth_manager,session,'event')
        except PortalError:
            return JSONResponse({'ok':False,'error':'当前账号没有事件通告权限。'},status_code=403)
        try:
            reader=options if request.url.path.endswith('/options') else listing
            args=[session,request.query_params.get('scope','ALL')]
            if reader==listing:
                params=request.query_params
                event_id=params.get('event_id','')
                if event_id and not EVENT_ID.fullmatch(event_id):raise PortalError('事件标识无效。')
                args.extend([params.get('refresh')=='1',params.get('local')=='1',event_id,params.get('sync')=='1'])
            def respond():
                return JSONResponse({'ok':True,'data':reader(*args)},headers={'Cache-Control':'no-store'})
            return await asyncio.to_thread(respond)
        except Exception as exc:
            return JSONResponse({'ok':False,'error':str(exc) if isinstance(exc,PortalError) else '事件资料暂未完整返回，请重试。'},status_code=503)
    app.add_api_route('/api/workbench-events',endpoint,methods=['GET'])
    app.add_api_route('/api/workbench-events/options',endpoint,methods=['GET'])

    async def mutation(request:Request):
        session=await asyncio.to_thread(controller._current_session,request)
        if not session:return controller._auth_required_response()
        try:
            require_module(runtime.auth_manager,session,'event')
            if session.get('is_guest') or session.get('temporary'):raise PortalError('请使用正式账号操作。')
            if session.get('impersonation') or session.get('source')=='admin_impersonation':raise PortalError('请使用本人账号发送或补充网页事件资料。')
            origin=urlsplit(request.headers.get('origin') or request.headers.get('referer') or '')
            base=urlsplit(controller._request_base_url(request))
            if not origin.netloc or (origin.scheme,origin.netloc)!=(base.scheme,base.netloc) or request.headers.get('sec-fetch-site')=='cross-site':raise PortalError('请求来源无效。')
            body=await controller._read_json_request(request,max_bytes=128*1024)
            if not isinstance(body,dict):raise PortalError('请求格式无效。')
            actor=str((session.get('user') or {}).get('open_id') or '')
            if not actor:raise PortalError('登录身份无效。')
            scopes,granted=await asyncio.to_thread(scope_context,session,body.get('scope') or 'ALL')
            action=request.path_params['action']
            if action=='parse':
                data=await asyncio.to_thread(parse_event_metadata,runtime.service,body.get('text'),scopes)
            elif action=='defaults':
                context=await asyncio.to_thread(options,session,body.get('scope') or 'ALL',(scopes,granted))
                ids=body.get('robot_ids',[])
                if not isinstance(ids,list) or not set(ids)<={r['id'] for r in context['robots']}:raise PortalError('默认机器人不在当前可选范围内。')
                data=await asyncio.to_thread(manager.save_preference,actor,ids,body.get('revision'))
            else:
                authorized=await asyncio.to_thread(access_check,session,granted)
                identity=str(body.get('event_id') or '')
                if not EVENT_ID.fullmatch(identity):raise PortalError('事件标识无效。')
                if identity.startswith('remote_'):
                    identity=await asyncio.to_thread(manager.canonical_id,identity)
                row=await asyncio.to_thread(manager.get,identity)
                if row and (not authorized(row) or not set(scopes).intersection(row.get('access_scopes') or [])):
                    raise PortalError('无权处理该事件。')
                if not row and not identity.startswith('web_'):raise PortalError('请刷新事件后再操作。')
                if action=='send':
                    try:
                        mention_buildings=await asyncio.to_thread(event_mention_buildings,runtime.service,body.get('text') or '',scopes,row,body.get('metadata_patch'),body.get('manual_fields'))
                    except Exception:
                        mention_buildings=[]
                    def prepare(row,info):
                        warnings={}
                        manual_issues={}
                        if body.get('metadata_patch'):
                            try:
                                manager._apply_metadata(row,scopes,body['metadata_patch'],body.get('metadata_base') or {})
                                manual_issues=row.get('metadata_issues') or {}
                            except PortalError as exc:warnings['metadata_save_warning']=str(exc)
                        try:
                            parsed=parse_event_metadata(runtime.service,body.get('text'),scopes,info)
                            current=row['metadata']
                            manual=body.get('manual_fields')
                            protected={k for k in manual if isinstance(k,str)} if isinstance(manual,list) else set()
                            if 'transfer_to_overhaul' in protected:
                                row['manual_repair_decision']=True
                                row.pop('repair_review',None)
                            if 'specialty' in protected:
                                row['manual_specialty']=True
                                row.pop('ding_specialty_ai',None)
                            auto=body.get('auto_fields') if isinstance(body.get('auto_fields'),dict) else {}
                            keys=set(parsed) | (set(auto) if body.get('action')=='start' else set())
                            fill={k:parsed.get(k,'') for k in keys if k not in protected and
                                  (k not in current or k in auto and current[k]==auto[k])}
                            if parsed.get('transfer_to_overhaul') and not row.get('manual_repair_decision'):
                                fill['transfer_to_overhaul']=True
                            if fill:
                                manager._apply_metadata(row,scopes,fill,current)
                                row['metadata_issues'].update(manual_issues)
                        except Exception:
                            warnings['metadata_parse_warning']='自动识别暂未完成，可继续手动补充资料。'
                        return warnings
                    data=await asyncio.to_thread(manager.accept,identity,str(body.get('operation_id') or ''),actor,scopes,
                        body.get('action'),body.get('text'),mention_buildings=mention_buildings,prepare_metadata=prepare,
                        listing_check=lambda row:list_visible(row,authorized,scopes))
                elif action=='metadata':
                    data=await asyncio.to_thread(manager.save_metadata,identity,actor,scopes,body.get('patch') or {},body.get('base') or {})
                elif action=='retry':
                    data=await asyncio.to_thread(manager.retry,identity,str(body.get('operation_id') or ''),body.get('confirm_uncertain') is True)
                elif action=='rollback-end':
                    from .module_access import session_engineer_professions
                    professions=await asyncio.to_thread(session_engineer_professions,runtime.auth_manager,session)
                    data=await asyncio.to_thread(manager.rollback_end,identity,str(body.get('rollback_token') or ''),actor,scopes,
                        authorized=authorized,professions=professions)
                    data['list_visible']=list_visible(data,authorized,scopes) if data.get('access_scopes') else False
                elif action=='delete':
                    from .account_policy import require_notice_delete
                    from .module_access import session_engineer_professions
                    require_notice_delete(runtime.auth_manager,session,'event')
                    professions=await asyncio.to_thread(session_engineer_professions,runtime.auth_manager,session)
                    data=await asyncio.to_thread(manager.delete,identity,actor,
                        authorized=lambda r:authorized(r) and set(scopes).intersection(r.get('access_scopes') or []),
                        professions=professions)
                else:raise PortalError('操作不存在。')
            wake=BackgroundTask(event_notice_delivery.dispatch,runtime) if action in ('send','retry','metadata') else None
            return JSONResponse({'ok':True,'data':data},headers={'Cache-Control':'no-store'},background=wake)
        except PortalError as exc:return JSONResponse({'ok':False,'error':str(exc)},status_code=409)
        except Exception:return JSONResponse({'ok':False,'error':'结果尚未完整返回，原消息与填写保留，请重试原操作。'},status_code=503)
    app.add_api_route('/api/workbench-events/{action}',mutation,methods=['POST'])
