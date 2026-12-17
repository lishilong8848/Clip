import { nextTick } from 'vue';
import { eventI2OrHigher, eventStatusTone, isHighLevelEvent } from '../../eventManagementUtils';
import { beijingDate } from '../modules';
import { noticeListSpecialty, noticeListStatus, noticePlanWindow } from '../noticeListMeta';
import { plannedNoticeTodo, todoOptions, todoSources, sortTodos, todoTimestamp, type TodoContext, type TodoRead, type TodoRow } from '../businessTodos';
import { NOTICE_IDS } from '../modules';
import { ApiError, checkReadSignal, type Dict } from '../client';
import type { Role, Section } from './recipes';
import { inDeskScope } from './deskPolicy';

export type SourceId = TodoRow['kind'] | 'events' | 'event_notices' | 'drills' | 'engineer_mop' | 'cabinet' | 'tool_management' | 'tool_external' | 'accounts' | 'ali_confirmation' | 'inspection' | 'notice_plans' | 'pre_shift' | 'panorama';
export type WorkItem = Omit<TodoRow, 'kind'> & { kind: SourceId; readOnly?:boolean; urgentEvent?:string; planOutcome?:'已完成'|'未完成'|'待核对'; planEvidenceOnly?:boolean; drillShiftExpiry?:number; sourceStatus?:string };
export type SourceResult = { rows: WorkItem[]; more?: boolean; delayed?: boolean; restricted?: boolean; note?: string; snapshot?: Dict };
type Publish = (partial:SourceResult)=>void;
export type Source = {
  id: SourceId;
  label: string;
  section: Exclude<Section, 'urgent'>;
  url: string;
  readOnly?: boolean;
  load: (signal: AbortSignal, pages: number, publish?:Publish) => Promise<SourceResult>;
};
export const scopedUrl = (path: string, args: Record<string,string>) => path+'?'+new URLSearchParams(args);
const labels = {
  events: '处理中事件', notices:'通告待办', repair_management:'待跟进维修',
  critical_guard:'待填写重保', risk_inspection:'专项排查待办',
  water:'水耗待补', learning:'个人学练', signatures:'个人签名',
  event_notices:'事件', drills:'待完成演练', cabinet:'待确认机柜批次',notice_plans:'计划通告',
  tool_management:'工具自检', tool_external:'工具送检', accounts:'待审权限申请', ali_confirmation:'阿里截图确认', inspection:'日常巡检',pre_shift:'班前检查',
};
const sections: Record<keyof typeof labels,Source['section']> = {
  events:'operations', notices:'business', repair_management:'business',
  critical_guard:'operations', risk_inspection:'business', water:'operations', learning:'people', signatures:'people',
  event_notices:'business', drills:'operations', cabinet:'operations', tool_management:'operations', tool_external:'operations', accounts:'people', ali_confirmation:'business', inspection:'operations',notice_plans:'business',pre_shift:'operations',
};
const accessDenied = (error:unknown) => [401,403].includes((error as {status?:number})?.status||0);
type HomeContext = TodoContext & {role:Role; pending?:SourceId[]; accessLevel?:string; inspectionOnDuty?:boolean};
const array = (value: unknown): Dict[] => {
  if (!Array.isArray(value)) throw new Error('待办数据未完整返回。');
  return value;
};

// Only the first page is shared. A new source load always has a fresh abort signal.
function deskBuildingRead(get:TodoRead, scopes:string[]):TodoRead {
  if(scopes.length<2)return get;
  const pending=new WeakMap<AbortSignal,{key:string;first:string;response:Promise<Dict>}>();
  return async(path,signal)=>{
    const [url,params]=path.split('?');
    const query=new URLSearchParams(params);
    const scope=query.get('scope')||'';
    if(!scopes.includes(scope)||(query.get('page')||'1')!=='1')return get(path,signal);
    query.delete('scope');
    const key=url+'?'+query;
    let batch=pending.get(signal);
    if(!batch){
      batch={key,first:scope,response:get(path+'&desk_scopes='+encodeURIComponent(scopes.join(',')),signal)};
      pending.set(signal,batch);
    }
    if(batch.key!==key)return get(path,signal);
    const result=await batch.response;
    checkReadSignal(signal);
    // Older servers ignore desk_scopes and return only the explicitly requested building.
    if(!result.partitions)return batch.first===scope?result:get(path,signal);
    const part=result.partitions[scope];
    if(part?.status===403)throw new ApiError('当前账号无权读取该楼栋。',{status:403});
    if(part?.status!==200||part.scope!==scope||!part.data)return get(path,signal);
    return part.data;
  };
}

function deskNoticeRead(get:TodoRead, scopes:string[], section:'records'|'ongoing'):TodoRead {
  // Share only within one source load. Refreshes and login changes get new requests.
  const batches=new Map<string,Promise<Dict|null>>();
  return async (path,signal)=>{
    const query=new URLSearchParams(path.split('?')[1]);
    const month=query.get('month')||'', scope=query.get('scope')||'';
    if(!scopes.includes(scope))return get(path,signal);
    let batch=batches.get(month);
    if(!batch){
      batch=get(scopedUrl('/api/workbench/desk',{scopes:scopes.join(','),month,sections:section}),signal)
        .catch(error=>{
          if([404,405].includes((error as {status?:number})?.status||0))return null;
          throw error;
        });
      batches.set(month,batch);
    }
    const data=await batch;
    checkReadSignal(signal);
    if(data===null)return get(path,signal);
    const part=data.partitions?.[scope];
    if(part?.status===403)throw new ApiError('当前账号无权读取该楼栋。',{status:403});
    if(part?.status!==200||part.scope!==scope||!Array.isArray(part[section])
      ||part.total!==part[section].length||typeof part.source_snapshot_ready!=='boolean')
      throw new Error('通告分区读取不完整。');
    return part;
  };
}

function planRecord(record:Dict,scope:string,month:string,readOnly:boolean):WorkItem[] {
  const progress=noticeListStatus(record,'planned').label;
  const summary=record.work_summary?.status||'';
  const statuses=[progress,summary,record.source_status,record.status];
  if(record.deleted||record.deleted_at||record.cancelled||record.cancelled_at||statuses.some(value=>/取消|撤销|撤回|作废|删除|cancelled|canceled|deleted/i.test(value)))return [];
  const done=/^(已完成|已结束|正常结束|延期结束|延迟结束|维修完成|已闭环)$/;
  const endedAt=todoTimestamp(record.work_summary?.ended_at);
  const completed=done.test(progress)||done.test(summary)||(endedAt!==undefined&&endedAt<=Date.now());
  const task=plannedNoticeTodo(record,scope,month);
  if(task&&!completed)return [{...task,readOnly,planOutcome:task.ongoing||/^(未开始|未完成|待实施|待开始|待执行|待完成|待发起)$/.test(progress)?'未完成':'待核对'}];
  if(!record.record_id||(!completed&&!record.work_summary?.ended_at))return [];
  const window=noticePlanWindow(record),dueAt=todoTimestamp(window.end);
  if(dueAt===undefined)return [];
  return [{key:'notice:'+record.work_type+':plan:'+record.record_id,kind:'notices',module:'notices',
    title:record.title||record.name||record.notice_title||'未命名通告',scope:record.building_code||record.scope||scope,
    referencedScopes:Array.isArray(record.building_codes)?record.building_codes:undefined,specialty:noticeListSpecialty(record),
    ownerLevel:record.owner_level,actorIds:[record.created_by_open_id,record.creator_open_id,record.assignee_open_id,
      record.owner_open_id,...(Array.isArray(record.assignee_open_ids)?record.assignee_open_ids:[])].filter(Boolean),
    time:window.start,dueAt,noticeWindow:window,readOnly:true,status:progress,planEvidenceOnly:true,
    planOutcome:completed&&!record.linked_ongoing?.active_item_id&&!record.linked_ongoing?.target_record_id?'已完成':'待核对',
    url:scopedUrl('/workbench-lite',{scope,month,work_type:record.work_type,record_id:record.record_id})}];
}

export function workbenchPlanSource(ctx:HomeContext, months:string[], get:TodoRead):Source[] {
  if(!ctx.scope||!NOTICE_IDS.some(kind=>ctx.user.modules?.includes(kind)))return [];
  const scopes=ctx.selectedScopes?.length
    ?[...ctx.selectedScopes,...(ctx.scope==='CAMPUS'?['CAMPUS']:[])]:[ctx.scope];
  const readOnly=ctx.role==='manager'&&!ctx.accessLevel;
  return [{id:'notice_plans',label:labels.notice_plans,section:'business',
    url:scopedUrl('/workbench-lite',{scope:scopes[0]!,work_type:'all'}),readOnly,
    load(signal,_pages,publish) {
      const read=ctx.scope==='CAMPUS'&&scopes.length>1?deskNoticeRead(get,scopes,'records'):get;
      return readParts(scopes.flatMap(scope=>months.map(month=>async()=>{
        const data=await read(scopedUrl('/api/workbench',{scope,month,work_type:'all',sections:'records',records_page_size:'0'}),signal);
        if(data.scope!==scope)throw new Error('计划通告范围未核验');
        const records=array(data.records);
        const paging=data.records_pagination;
        return {delayed:data.source_snapshot_ready!==true||paging?.total_pages>1||
          (paging?.total!=null&&paging.total!==records.length),rows:records.flatMap(row=>{
          if(!ctx.user.modules?.includes(row.work_type))return [];
          return planRecord(row,scope,month,readOnly);
        })};
      })),signal,publish);
    },
  }];
}

export function workbenchSources(ctx: HomeContext, get: TodoRead): Source[] {
  if (!ctx.scope) return [];
  const scoped = ['ALL','CAMPUS'].includes(ctx.scope) || /^[A-EH]$/.test(ctx.scope);
  const month = Number(beijingDate().slice(5,7))+'月';
  const requestScopes=ctx.selectedScopes?.length?ctx.selectedScopes:[ctx.scope];
  const link = (path: string, query: Record<string,string> = {}) => scopedUrl(path, {scope:requestScopes[0],...query});
  const enabled = (id:SourceId,grant:string=id) => (!ctx.pending||ctx.pending.includes(id))
    && (ctx.user.modules||[]).includes(grant);
  const urls = {
    notices: link('/workbench-lite',{work_type:'all',month}), repair_management:link('/repair-management',{workspace_tab:'followups'}),
    critical_guard:link('/critical-guard'), risk_inspection:link('/risk-inspections'),
    water:link('/water-management',{water_view:'records'}), learning:'/learning?view=practice', signatures:'/signature-management?self=1',
  };
  const sources: Source[] = todoOptions(ctx.user).flatMap(({value:id}) => {
    // The business role list is separate from a person's own signature requirement.
    if (id!=='signatures' && ctx.pending && !ctx.pending.includes(id)) return [];
    if ((id==='learning'||id==='signatures') && ctx.user.category==='duty') return [];
    if (!scoped && ['critical_guard','water'].includes(id)) return [];
    if (id==='signatures' && ctx.user.impersonation) return [];
    const readOnly=(ctx.role==='manager'&&id==='notices'&&!ctx.accessLevel)||!!ctx.user.impersonation&&id==='learning';
    const selectedScopes=id==='notices'&&ctx.scope==='CAMPUS'&&ctx.selectedScopes
      ? [...ctx.selectedScopes,ctx.scope]
      : id==='risk_inspection'&&ctx.scope==='CAMPUS'
        ? ctx.scopes.map(option=>option.value).filter(scope=>/^[A-EH]$/.test(scope))
        : ctx.selectedScopes;
    const todoContext={...ctx,selectedScopes,home:true};
    const multi=['ALL','CAMPUS'].includes(ctx.scope)&&(id==='critical_guard'||id==='water');
    const scopeList=multi?ctx.scopes.map(o=>o.value).filter(code=>/^[A-EH]$/.test(code)
      &&(id==='water'||code!=='H')&&(!selectedScopes||selectedScopes.includes(code))):[];
    const available = todoSources(id,todoContext,deskBuildingRead(get,scopeList));
    if (!available.length) return [];
    const firstPart=id==='notices'&&selectedScopes?.includes(ctx.user.home_scope)
      ?available.findIndex(part=>part.id.startsWith(ctx.user.home_scope+':')):-1;
    return [{
      id,label:readOnly?'通告信息':labels[id],section:sections[id],url:urls[id],readOnly,
      async load(signal, pages, publish) {
        // Keep the first building independent so a slow sibling cannot hold up the first visible tasks.
        const firstScope=firstPart>=0?ctx.user.home_scope:undefined;
        const scopes=[...new Set(selectedScopes||[])].filter(scope=>scope!==firstScope
          &&ctx.scopes.some(option=>option.value===scope));
        const parts=id==='notices'&&ctx.scope==='CAMPUS'&&scopes.length>1&&!ctx.noticeTypes
          ?todoSources(id,todoContext,deskNoticeRead(get,scopes,'ongoing')):available;
        const matches = (row: TodoRow) => id!=='signatures' || ['ALL','CAMPUS'].includes(ctx.scope)
          || inDeskScope(row,ctx.scope);
        return readParts(parts.map(source=>async()=>{
          const rows: TodoRow[] = [];
          let result;
          let partial=false;
          // A partial read can offer real actions, but must not become a total.
          for (let page=1; page<=pages; page++) {
            checkReadSignal(signal);
            try { result = await source.load(page,signal); }
            catch(error) {
              if (!result||signal.aborted||accessDenied(error)) throw error;
              partial=true;
              break;
            }
            partial ||= result.partial===true;
            rows.push(...result.rows);
            if (!result.more) break;
          }
          return {rows:sortTodos(rows.filter(matches)),more:result?.more,note:result?.note,delayed:partial};
        }),signal,publish,firstPart);
      },
    }];
  });
  if (enabled('events','event')) {
    const url=link('/',{mode:'events',detail:'1'});
    sources.unshift({
      id:'events',label:labels.events,section:sections.events,url,
      async load(signal,_pages,publish) {
        return readParts(requestScopes.map(scope=>async()=>{
          const data = await get(link('/api/events/monthly',{scope,month:beijingDate().slice(0,7)}),signal);
          if (data.scope!==scope || !Array.isArray(data.records)) throw new Error('事件范围或明细未确认');
          const rows: WorkItem[] = data.records.flatMap((record: Dict) => {
          if (eventStatusTone(record.status)!=='processing') return [];
          const id=record.source_record_id||record.record_id||record.id;
          const title=typeof record.title==='string' ? record.title.trim() : '';
          if (!id || !title) throw new Error('事件明细未确认');
          return [{
            key:'event:'+id,kind:'events',module:'event',title,
            scope:typeof record.building==='string'&&record.building?record.building:scope,status:'处理中',
            time:String(record.occurrence_time||''),dueAt:todoTimestamp(record.deadline),specialty:noticeListSpecialty(record),
            urgentEvent:eventI2OrHigher(record)||isHighLevelEvent(record)?String(record.level||'高等级').trim()||'高等级':undefined,
            url:link('/',{scope,mode:'events',detail:'1',event_id:String(id)}),
          }];
        });
          return {rows,delayed:data.snapshot_exists!==true||!!data.config_missing||!!Object.keys(data.last_failed||{}).length};
        }),signal,publish);
      },
    });
  }

  function add(id:keyof typeof labels, url:string, scopes:string[], read:(scope:string,signal:AbortSignal,pages:number)=>Promise<SourceResult>) {
    if (scopes.length) sources.push({id,label:labels[id],section:sections[id],url,
      load:(signal,pages,publish)=>readParts(scopes.map(scope=>()=>read(scope,signal,pages)),signal,publish)});
  }
  const buildings = ctx.scopes.map(option=>option.value).filter(scope=>/^[A-EH]$/.test(scope)
    && (['ALL','CAMPUS'].includes(ctx.scope)||scope===ctx.scope));
  const operated = buildings.filter(scope=>scope!=='H');
  const row = (kind:SourceId,id:string,scope:string,title:string,status:string,url:string,details:Partial<WorkItem>={}): WorkItem =>
    ({key:kind+':'+scope+':'+id,kind,module:kind,title,scope,status,time:'',url,...details});
  if (ctx.role==='duty'&&enabled('event_notices','event')) {
    add('event_notices',link('/workbench-lite',{work_type:'event'}),requestScopes,async(scope,signal)=>{
      const data=await get(link('/api/workbench-events',{scope,work_type:'event'}),signal);
      return {rows:array(data.items).flatMap(item=>{
        if (!item.event_id||item.state!=='active') return [];
        const title=String(item.metadata?.summary||item.text||'事件通告').split('\n').slice(0,2).join(' ').slice(0,160);
        const created=todoTimestamp(item.created_at);
        return [row('event_notices',item.event_id,scope,title,'进行中',link('/workbench-lite',{scope,work_type:'event',event_id:item.event_id}),
          {ongoing:true,detail:'事件通告',time:created===undefined?'':new Date(created).toISOString(),readOnly:!!ctx.user.impersonation})];
      }),delayed:Boolean(data.warning)};
    });
  }
  if (ctx.user.category==='duty' && ctx.user.home_scope==='H' && (ctx.scope==='H'||['ALL','CAMPUS'].includes(ctx.scope)) && ['change','repair','polling','adjust'].some(module=>enabled('ali_confirmation',module))) {
    const url=link('/workbench-lite',{work_type:'change'});
    add('ali_confirmation',url,['H'],async(scope,signal)=>{
      const data=await get('/api/change-confirmations',signal);
      if(data.can_confirm!==true) return {rows:[],delayed:true};
      return {rows:array(data.items).flatMap(item=>item.state==='awaiting_confirmation' && item.target_record_id
        ?[row('ali_confirmation',item.target_record_id,scope,item.title||'阿里截图待确认','待确认',
          scopedUrl('/workbench-lite',{scope:'ALL',work_type:item.work_type||'change',change_confirmation:item.target_record_id}),
          {time:String(item.started_at||item.start_time||'')})]:[]),delayed:!!data.warning};
    });
  }
  const inspectionScope=['ALL','CAMPUS'].includes(ctx.scope)?ctx.user.home_scope:ctx.scope;
  if(['operator','shift_leader','duty'].includes(ctx.user.category)&&['D','E'].includes(inspectionScope)
    && (!ctx.selectedScopes?.length||ctx.selectedScopes.includes(inspectionScope))
    && ctx.scopes.some(option=>option.value===inspectionScope||option.value==='ALL')
    &&ctx.user.modules?.includes('daily_inspection')){
    const url=link('/daily-inspection',{scope:inspectionScope});
    add('inspection',url,[inspectionScope],async(scope,signal)=>{
      const data=await get(scopedUrl('/api/daily-inspection/status',{view_scope:scope,task:'1'}),signal);
      if(data.duty_warning)return {rows:[],delayed:true};
      if(data.viewer_on_duty===false&&!data.duty)return {rows:[]};
      if(ctx.user.category!=='duty'&&(!(data.viewer_on_duty??ctx.inspectionOnDuty)||data.can_edit===false&&!ctx.user.impersonation))return {rows:[]};
      if((data.view_scope||data.duty?.scope)!==scope||data.duty?.scope!==scope||!Number.isSafeInteger(data.next_round)||!Number.isSafeInteger(data.round_limit))
        return {rows:[],delayed:true};
      const sameShift=data.active?.duty?.date===data.duty.date&&data.active?.duty?.shift===data.duty.shift;
      const active=sameShift&&data.active?.pending===false&&data.active?.source_locked!==false;
      const round=active?data.active.round:data.next_round;
      if(!Number.isSafeInteger(round)||round<1) return {rows:[],delayed:true};
      if(round>data.round_limit) return {rows:[]};
      return {rows:[row('inspection',data.duty.date+':'+data.duty.shift+':'+round,scope,
        scope+'楼'+data.duty.shift+'班第 '+round+' 轮巡检',active?'进行中':'待开始',url,
        {detail:'巡检',time:String(data.duty.date||''),scheduledAt:!active?data.opens_at:undefined,readOnly:!!ctx.user.impersonation})]};
    });
  }
  const drillScopes=operated.filter(scope=>(!ctx.selectedScopes?.length||ctx.selectedScopes.includes(scope))
    &&(ctx.user.category!=='duty'||scope===ctx.user.home_scope));
  const readDrill=deskBuildingRead(get,drillScopes);
  const readCabinet=deskBuildingRead(get,operated);
  if (enabled('drills')) add('drills',link('/drill-management',{scope:drillScopes[0]}),drillScopes,async(scope,signal)=>{
    const data=await readDrill(link('/api/drills/workbench',{scope}),signal);
    const expires=todoTimestamp(data.valid_until);
    if(data.scope!==scope||!data.date||!['白','夜'].includes(data.shift)||!expires||!/^\d{4}-\d{2}$/.test(data.month))
      throw new Error('演练待办班次未核验。');
    if(data.month!==beijingDate().slice(0,7)||expires<=Date.now())return {rows:[]};
    return {delayed:data.partial===true,rows:array(data.items).flatMap(item=>{
      if (!item.id||!item.title||!Array.isArray(item.groups)||!item.groups.length) return [];
      return [row('drills',[data.date,data.shift,item.id,...item.groups].join(':'),scope,item.title,'待完成',
        link('/drill-management',{scope,month:data.month}),
        {detail:`智航演练 · ${data.shift}班 · ${item.groups.join('、')}`,time:item.start||'',specialty:item.specialty,
          scheduledAt:item.start,dueAt:todoTimestamp(item.deadline),drillShiftExpiry:expires})];
    })};
  });
  if (enabled('cabinet')) add('cabinet',link('/cabinet-power/batches',{status:'todo'}),operated,async(scope,signal,pages)=>{
    const rows:WorkItem[]=[];
    let more=false;
    for (let page=1;page<=pages;page++) {
      const data=await readCabinet(link('/api/cabinet-power/batches',{scope,status:'todo',page:String(page),page_size:'30'}),signal);
      for (const item of array(data.items)) {
        if (!item.batch_id||!item.is_todo||item.source_notice_deleted) continue;
        rows.push(row('cabinet',item.batch_id,scope,item.name||item.title||item.notice_title||'机柜上下电批次','待确认',
          link('/cabinet-power/batches',{scope,batch_id:item.batch_id,status:'todo'})));
      }
      more=page*30<Number(data.total);
      if (!more) break;
    }
    return {rows,more};
  });
  if ((ctx.role==='administrator'||['L0','L1'].includes(ctx.accessLevel||''))&&enabled('accounts')&&ctx.user.can_manage_accounts===true) {
    const url='/admin/settings?tab=permissions';
    sources.push({id:'accounts',label:labels.accounts,section:sections.accounts,url,async load(signal) {
      const data=await get('/api/auth/permission-requests/admin?status=pending&limit=200',signal);
      return {rows:array(data.items).flatMap(item=>item.request_id&&item.status==='pending'
        && (!ctx.accessLevel||['ALL','CAMPUS'].includes(ctx.scope)||item.requested_scopes?.includes(ctx.scope))
        ? [row('accounts',item.request_id,ctx.scope,String(item.name||item.applicant_name||'楼栋权限申请'),'待审核',
          scopedUrl('/admin/settings',{tab:'permissions',request_id:item.request_id}),{
          time:item.created_at,referencedScopes:Array.isArray(item.requested_scopes)?item.requested_scopes.filter((scope:unknown)=>typeof scope==='string'):undefined,
        })] : []),
        more:!!data.has_more};
    }});
  }
  if (buildings.length&&ctx.user.tool_management_enabled===true&&ctx.user.modules?.includes('tool_management')) {
    for(const [id,kind] of [['tool_management','self'],['tool_external','external']] as const) {
      const external=kind==='external';
      const toolsUrl=(params:Record<string,string>)=>link('/risk-inspections',{view:'tool-self-check',...params});
      sources.push({id,label:labels[id],section:sections[id],url:toolsUrl({tool_view:external?'external':''}),async load(signal,pages) {
        const rows:WorkItem[]=[];
        let inventoryDelayed=false;
        let cursor:Record<string,string>|null=null;
        for (let page=1;page<=pages;page++) {
          const data=await get(scopedUrl('/api/tool-self-check/workspace/history',{kind,...(external&&page===1?{include_due:'1'}:{}),...cursor}),signal);
          if(external&&page===1) {
            inventoryDelayed=Boolean(data.inventory_error);
            for(const asset of array(data.due_inspections)){
              if(!asset.id||!buildings.includes(asset.scope))continue;
              const due=todoTimestamp(asset.due);
              if(due===undefined)continue;
              const status=asset.retest?'待复检':asset.due<beijingDate()?'送检已逾期':'送检即将到期';
              rows.push(row(id,asset.id,asset.scope,asset.name||'待送检工具',status,
                toolsUrl({scope:asset.scope,tool_view:'external',tool_asset:asset.id}),{
                  dueAt:due+86399999,specialty:asset.profession,detail:[asset.model,asset.location].filter(Boolean).join(' · '),
                }));
            }
          }
          for (const session of array(data.sessions)) {
            if (!session.id||session.kind!==kind) continue;
            for (const item of array(session.history_items)) {
              if (!item.id||!buildings.includes(item.scope)||item.order_status==='cancelled') continue;
              const state=item.order_status==='review_pending'?'待审核':item.order_status==='pending'?(external?'待填写报告':'待填写')
                : item.archive_status==='retrying'?'归档待重试':item.archive_status==='verifying'?'归档待核验':'';
              if (!state) continue;
              rows.push(row(id,session.id+':'+item.id,item.scope,item.asset_name||labels[id],state,
                toolsUrl({scope:item.scope,tool_session:session.id,tool_asset:item.id}),{
                  specialty:item.profession,detail:[item.model,item.location].filter(Boolean).join(' · '),
                }));
            }
          }
          cursor=data.history_cursor?.before&&data.history_cursor?.id?{before:data.history_cursor.before,id:data.history_cursor.id}:null;
          if (!cursor) break;
        }
        return {rows,more:!!cursor,delayed:inventoryDelayed};
      }});
    }
  }
  return sources;
}

async function readParts(reads:(()=>Promise<SourceResult>)[], signal:AbortSignal, publish?:Publish, firstPart=-1):Promise<SourceResult> {
  const finished = new Map<number, SourceResult>(), errors:unknown[]=[];
  const combine=(pending=false):SourceResult=>{
    const results = [...finished].sort(([a],[b])=>a-b).map(([,result])=>result);
    return {
    rows:[...new Map(results.flatMap(result=>result.rows).map(row=>[row.key,row])).values()],
    more:results.some(result=>result.more),
    delayed:pending||errors.some(error=>!accessDenied(error))||results.some(result=>result.delayed),
    restricted:errors.some(accessDenied)||results.some(result=>result.restricted),
    note:results.length===1?results[0]?.note:undefined,
    };
  };
  const parts=[...reads.entries()];
  if(firstPart>0)parts.unshift(...parts.splice(firstPart,1));
  const queue = parts.values();
  async function worker(){
    for(const [index,read] of queue){
      checkReadSignal(signal);
      try {finished.set(index,await read());} catch(error){errors.push(error);}
      checkReadSignal(signal);
      if(publish&&finished.size+errors.length<reads.length)publish(combine(true));
    }
  }
  // Mount the visible calendar and shift readers before a second building takes a slot.
  await Promise.all(reads.length>1?[worker(),nextTick(worker)]:[worker()]);
  // A transport failure in a sibling partition must not restore cached denied rows.
  if(!finished.size)throw errors.find(accessDenied)??errors[0];
  return combine();
}
