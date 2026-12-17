import { invalidateReadCache, readIdentityVersion } from './readCache';
import { moduleReceipt } from './workbenchModuleReceipts';
import { reviewReceipt } from './reviewReceipts';
import type { SourceId } from '../workspace-v2/workbench/sources';

type Row = Record<string, any>;
export const BUSINESS_COMMITTED = 'clipflow-business-committed';
export const NOTICE_ACCEPTED = 'clipflow-notice-accepted';
export interface BusinessChange {
  sources: SourceId[];
  scopes: string[];
  identity: number;
  questionId?: string;
}
type Receipt = Omit<BusinessChange,'identity'> & {key?: string};

// Only identifiers, never a form or response payload. All three collections belong to this login.
const seen = new Set<string>();
const noticeJobs = new Map<string, {scope:string; work_type:string; building_codes:string[]; accepted:number; checked:number}>();
const editorPollers = new Map<string,number>();
const repairSync = new Map<string, {key?:string; revision:number}>();
let syncRevision=0;
export function repairSyncRevision(){return syncRevision;}
let owner = readIdentityVersion();
function currentLogin(identity:number) {
  const current = readIdentityVersion();
  if (owner !== current) {
    seen.clear(); noticeJobs.clear(); editorPollers.clear(); repairSync.clear(); owner = current;
  }
  return identity === current;
}
function remember<T>(map:Map<string,T>, id:string, value:T) {
  map.set(id,value);
  if(map.size>512)map.delete(map.keys().next().value!);
}
function publish(receipt:Receipt, identity:number) {
  if(!currentLogin(identity))return;
  const {key,sources,scopes,questionId} = receipt;
  if(key){
    if(seen.has(key))return;
    seen.add(key);
    if(seen.size>1024)seen.delete(seen.values().next().value!);
  }
  invalidateReadCache();
  window.dispatchEvent(new CustomEvent<BusinessChange>(BUSINESS_COMMITTED,{
    detail:{identity,sources,scopes:[...new Set(scopes.filter(Boolean))],...(questionId?{questionId}:{})},
  }));
}
export function affectsScope(scopes:string[], selected:string, authorized:readonly string[] = []) {
  if(!scopes.length || scopes.includes('ALL'))return true;
  const overlap=(a:string,b:string)=>a===b || (a==='CAMPUS' && /^[A-E]$/.test(b)) || (b==='CAMPUS' && /^[A-E]$/.test(a));
  if(selected==='ALL')return !authorized.length || scopes.some(scope=>authorized.some(b=>overlap(scope,b)));
  return scopes.some(scope=>overlap(scope,selected));
}
const noticeTypes = new Set(['maintenance','change','repair','polling','power','adjust','event']);
function noticeSources(type:string):SourceId[] {
  if(type==='event')return ['event_notices','events'];
  if(type==='repair')return ['notices','repair_management','ali_confirmation'];
  if(type==='maintenance')return ['notices','notice_plans','engineer_mop'];
  if(['change','polling','adjust'].includes(type))return ['notices','notice_plans','ali_confirmation'];
  return ['notices','notice_plans'];
}
// The editor can also resume a pending task kept in its existing, user-scoped draft.
export function noticeReceipt(job:Row, request:Row, identity:number) {
  if(!currentLogin(identity) || !job.job_id || job.phase!=='success' ||
      (job.archive_state && !['success','synced','done'].includes(job.archive_state)))return;
  const kind=String(request.work_type||''), scope=String(request.scope||'');
  if(!noticeTypes.has(kind))return;
  const buildings=Array.isArray(request.building_codes)?request.building_codes.filter((s:unknown)=>typeof s==='string'&&/^(?:[A-EH]|110)$/.test(s)):[];
  publish({sources:noticeSources(kind),scopes:buildings.length?buildings:[scope],key:'notice-job:'+job.job_id},identity);
  noticeJobs.delete(job.job_id);
}
function observeJob(job:Row, identity:number, submission?:Row) {
  const id=job?.job_id;
  if(typeof id!=='string' || !id || seen.has('notice-job:'+id))return;
  const context=submission || noticeJobs.get(id) || job.request;
  if(!context || (!submission && !noticeJobs.has(id) && !noticeTypes.has(context.work_type)))return;
  if(job.phase==='success'){
    // Merely opening a list of previously completed jobs is a read.
    if(submission || noticeJobs.has(id))noticeReceipt(job,{...context,...job.request},identity);
  }else if(['failed','cancelled'].includes(job.phase))noticeJobs.delete(id);
  else if(submission || job.phase){
    const previous=noticeJobs.get(id), now=Date.now();
    remember(noticeJobs,id,{scope:context.scope||'',work_type:context.work_type||'',
      building_codes:Array.isArray(context.building_codes)?context.building_codes:[],accepted:previous?.accepted??now,checked:now});
    if(!previous)window.dispatchEvent(new Event(NOTICE_ACCEPTED));
  }
}
export function holdNoticePolling(id:string) {
  const identity=readIdentityVersion();
  currentLogin(identity);
  editorPollers.set(id,(editorPollers.get(id)||0)+1);
  window.dispatchEvent(new CustomEvent(NOTICE_ACCEPTED,{detail:{editorJob:id}}));
  return ()=>{
    if(!currentLogin(identity))return;
    const count=editorPollers.get(id)||0;
    if(count>1)editorPollers.set(id,count-1);else editorPollers.delete(id);
    if(noticeJobs.has(id))window.dispatchEvent(new Event(NOTICE_ACCEPTED));
  };
}
export function nextNoticeCheck(scope:string, authorized:string[], resume=false) {
  const identity=readIdentityVersion(),now=Date.now();
  currentLogin(identity);
  const pending=[...noticeJobs].filter(([id,job])=>!editorPollers.has(id) &&
    affectsScope(job.building_codes.length?job.building_codes:[job.scope].filter(Boolean),scope,authorized))
    .map(([id,job])=>{
      const age=now-job.accepted;
      const interval=age<10000?1000:age<60000?5000:15000;
      const delay=Math.max(0,job.checked+interval-now);
      return {id,job,delay:resume?Math.min(delay,1000):delay};
    }).sort((a,b)=>a.delay-b.delay);
  if(!pending.length)return;
  const delay=pending[0].delay;
  return {delay,take:()=>{
    if(!currentLogin(identity))return [];
    const ids:string[]=[];
    for(const entry of pending){
      if(entry.delay>delay+100 || ids.length>=50)break;
      if(noticeJobs.get(entry.id)!==entry.job || editorPollers.has(entry.id))continue;
      entry.job.checked=Date.now();
      ids.push(entry.id);
    }
    return ids;
  }};
}
function repairReceipt(path:string, method:string, data:Row, body:Row, query:URLSearchParams, started:number):Receipt|undefined {
  const scope=String(data.scope||body.scope||query.get('scope')||'');
  if(path==='/api/repair-management/sync-status' && method==='GET'){
    const id=data.summary_record_id, pending=repairSync.get(id);
    if(!pending || pending.revision>started || id!==query.get('summary_record_id') ||
        data.status!=='completed' || data.pending_count!==0 || data.failed_count!==0)return;
    repairSync.delete(id);
    return {sources:['repair_management'],scopes:[scope],key:pending.key};
  }
  const operation=/^\/api\/repair-management\/operations\/([^/]+)$/.exec(path);
  const record=/^\/api\/repair-management\/(records|followups)(?:\/([^/]+))?$/.exec(path);
  let result=data;
  if(operation){
    if(!['GET','POST'].includes(method) || encodeURIComponent(data.operation_id)!==operation[1] ||
        !['completed','sync_pending'].includes(data.status) || !data.result)return;
    result=data.result;
  }else if(!record || !(record[2]?['PUT','DELETE'].includes(method):method==='POST'))return;
  const id=result.record_id;
  if(typeof id!=='string' || !id || result.superseded || result.skipped || result.remote_written===false ||
      (data.status && !['completed','sync_pending'].includes(data.status)) || (operation && data.record_id && data.record_id!==id) ||
      (record?.[2] && record[2]!==encodeURIComponent(id)))return;
  if(method==='DELETE' ? result.deleted!==true :
      !(result.remote_written===true || data.remote_written===true || (result.fields && result.record_version)))return;
  const op=String(data.operation_id||result.operation_id||body.operation_id||'');
  const key=op?'repair-op:'+op:result.record_version?'repair-row:'+id+':'+result.record_version:undefined;
  if(data.status==='sync_pending' || result.summary_sync_pending || result.followup_sync_pending ||
      result.event_transfer_sync_pending || result.relation_sync?.sync_pending){
    remember(repairSync,result.summary_record_id||id,{key,revision:++syncRevision});
    return;
  }
  return {sources:['repair_management'],scopes:[scope],key};
}

/** Called only after transport, HTTP and JSON success. A successful read or POST alone proves no change. */
export function observeBusinessReceipt(path:string, options:RequestInit, data:Row, identity:number, status:number, started:number) {
  if(!data || typeof data!=='object' || !currentLogin(identity) || !path.startsWith('/api/'))return;
  const url=new URL(path,location.origin), name=url.pathname, method=(options.method||'GET').toUpperCase();
  // All other ordinary reads are deliberately inert, including personal drafts and job history.
  const submission=method==='POST' && (name==='/api/workbench-actions' || /^\/api\/notice-undo\/[^/]+\/apply$/.test(name));
  if(status===202 && !submission)return;
  let body:Row={};
  if(typeof options.body==='string' && options.body.startsWith('{')){
    try{body=JSON.parse(options.body);}catch{return;}
  }
  if(method==='PUT' && /^\/api\/learning\/issues\/[^/]+\/question$/.test(name)){
    const question=data.question;
    if(data.resolved===true && typeof question?.id==='string' && question.id){
      publish({sources:['learning'],scopes:[],questionId:question.id,
        key:question.version!=null?'question:'+question.id+':'+question.version:undefined},identity);
    }
    return;
  }
  if(submission){
    observeJob(status===202?{...data,phase:'queued'}:data,identity,body);return;
  }
  if(name==='/api/jobs/batch' && method==='GET'){
    if(Array.isArray(data.items))for(const item of data.items)observeJob(item,identity);
    for(const ids of [data.denied,data.missing])if(Array.isArray(ids))for(const id of ids)noticeJobs.delete(id);
    return;
  }
  if(/^\/api\/jobs\/[^/]+$/.test(name) && method==='GET'){
    if(name.endsWith('/'+encodeURIComponent(data.job_id)))observeJob(data,identity);
    return;
  }
  if(name==='/api/ongoing-items/delete' && method==='POST' && data.deleted===true){
    publish({sources:noticeSources(body.work_type),scopes:[data.scope||body.scope],key:body.operation_id&&'notice-delete:'+body.operation_id},identity);
    return;
  }
  if(name==='/api/notice-history/save' && method==='POST' && data.status==='completed' &&
      data.operation_id && Array.isArray(data.steps) && data.steps.length){
    publish({sources:noticeSources(body.work_type),scopes:[body.scope],key:'notice-history:'+data.operation_id},identity);
    return;
  }
  const change=repairReceipt(name,method,data,body,url.searchParams,started) || reviewReceipt(name,method,data,body) ||
    moduleReceipt(name,method,data,body,url.searchParams);
  if(change)publish(change,identity);
}
