import { nextTick, onActivated, onBeforeUnmount, onDeactivated, ref, shallowRef, watch, type Ref } from 'vue';
import { ApiError, invalidateReadCache, JSON_REQUEST_TIMEOUT_MS, requestJson, waitWithSignal, type Dict } from '../client';
import { checkReadSignal, requestSourceJson } from '../client';
import { layoutKey } from '../dashboard/layout';
import { cachedRead, invalidateReadKey, readCacheGeneration, readIdentityVersion, saveRead } from '../../api/readCache';
import { affectsScope, BUSINESS_COMMITTED, NOTICE_ACCEPTED, nextNoticeCheck, type BusinessChange } from '../../api/businessChanges';
import { beijingDate } from '../eventPeriod';
import type { Source, SourceId, SourceResult } from './sources';

type State = { status:'loading'|'ok'|'stale'|'down'|'deny'; result?:SourceResult; pages?:number };
const reusableSources=new Set<SourceId>(['notices','notice_plans','events','repair_management','water']);
const statusOf = (error: unknown) => (error as {status?:number})?.status;
// Only the first network request of a cold, visible task source gets priority.
const firstTaskReads = new WeakSet<AbortSignal>();
const sourceReads = new WeakSet<AbortSignal>();
let lastDenied = -Infinity;
let runningSources = 0;
const queuedSources: (()=>void)[] = [];
const TASK_SOURCE_LIMIT = 6;

function readTaskSource(path:string,signal:AbortSignal):Promise<Dict> {
  const identity = readIdentityVersion();
  return new Promise((resolve,reject)=>{
    const detach=()=>{
      clearTimeout(timer);
      signal.removeEventListener('abort',cancel);
    };
    const remove=(error:unknown)=>{
      const index=queuedSources.indexOf(start);
      if(index>=0)queuedSources.splice(index,1);
      detach();
      reject(error);
    };
    const cancel=()=>remove(signal.reason);
    const release=()=>{
      runningSources--;
      queuedSources.shift()?.();
    };
    const start=()=>{
      detach();
      if(signal.aborted||identity!==readIdentityVersion()){
        reject(new DOMException('读取已取消','AbortError'));
        queuedSources.shift()?.();
        return;
      }
      runningSources++;
      requestSourceJson(path,{signal,cache:'no-store',timeoutMs:18000}).then(data=>{
        release();
        if(signal.aborted||identity!==readIdentityVersion())reject(new DOMException('读取已取消','AbortError'));
        else resolve(data);
      },error=>{
        release();
        reject(error);
      });
    };
    if(signal.aborted){reject(signal.reason);return;}
    const timer=setTimeout(()=>remove(new ApiError('待办读取排队超时，请重试。')),JSON_REQUEST_TIMEOUT_MS);
    signal.addEventListener('abort',cancel,{once:true});
    // Bulk tasks have a bounded lane; calendar, roster and interactive reads keep the workspace queue.
    if(runningSources<TASK_SOURCE_LIMIT)start();
    else queuedSources.push(start);
  });
}

function revokeDeskReads() {
  invalidateReadCache();
  const now=performance.now();
  if(now-lastDenied>=5000){
    lastDenied=now;
    window.dispatchEvent(new Event('workspace-permissions-stale'));
  }
}

export async function readWorkbenchRequest(path: string, signal: AbortSignal, foreground = false) {
  const firstTask=firstTaskReads.delete(signal);
  const read=async(priority:boolean)=>{
    const bulk=sourceReads.has(signal)&&!priority;
    const data=await (bulk?readTaskSource(path,signal):
      requestJson(path,{signal,cache:'no-store',timeoutMs:18000,queueTimeoutMs:JSON_REQUEST_TIMEOUT_MS,background:!priority}))
      .catch(error=>{
        if(bulk&&!signal.aborted&&statusOf(error)===403)revokeDeskReads();
        throw error;
      });
    checkReadSignal(signal);
    if((path.startsWith('/api/workbench/desk?')||path.includes('&desk_scopes='))
      && Object.values<Dict>(data.partitions||{}).some(part=>part?.status===403))revokeDeskReads();
    return data;
  };
  try {
    return await read(foreground||firstTask);
  } catch (error) {
    if (signal.aborted||![0,408,429,502,503,504].includes(statusOf(error)??-1)) throw error;
    await waitWithSignal(700,signal);
    return read(foreground);
  }
}

// The personal task list and period overview both need this identity before they
// can read their own data. Share only the pending read in this desk instance.
export function useLearningBootstrap(context: Ref<string>) {
  type Flight = {controller:AbortController; result:Promise<Dict>; users:number};
  let active:Flight|undefined;
  function reset() { active?.controller.abort(); active=undefined; }
  watch(context,reset,{flush:'sync'});
  onBeforeUnmount(reset);
  return (signal:AbortSignal):Promise<Dict>=>{
    checkReadSignal(signal);
    if(!active){
      const controller=new AbortController();
      const result=readWorkbenchRequest('/api/learning/bootstrap',controller.signal).finally(()=>{
        if(active?.controller===controller) active=undefined;
      });
      active={controller,result,users:0};
    }
    const flight=active;
    flight.users++;
    return new Promise((resolve,reject)=>{
      const cancel=()=>{
        if(--flight.users===0 && flight===active) reset();
        reject(new DOMException('读取已取消','AbortError'));
      };
      signal.addEventListener('abort',cancel,{once:true});
      flight.result.then(resolve,reject).finally(()=>signal.removeEventListener('abort',cancel));
    });
  };
}

export function useWorkbenchReads(context: Ref<string>, sources: Ref<Source[]>, scope:Ref<string>, authorized:()=>string[]) {
  const states = shallowRef<Partial<Record<SourceId,State>>>({});
  const active = new Map<SourceId,AbortController>();
  const wanted = new Set<SourceId>();
  const checkedAt = new Map<SourceId,number>();
  const dirty = new Set<SourceId>();
  let refreshTimer: number | undefined;
  // Build one snapshot per burst of campus responses. Flush the last response
  // immediately and never defer invalidation, permission loss or a user refresh.
  const completed = new Map<SourceId,State>();
  let publishTimer: number | undefined;
  function flushCompleted(){
    window.clearTimeout(publishTimer);
    publishTimer=undefined;
    if (!completed.size) return;
    states.value={...states.value,...Object.fromEntries(completed)};
    completed.clear();
  }
  let visible=true;
  let receiptTimer:number|undefined;
  let receiptRead:AbortController|undefined;
  let receiptIds:string[]=[];
  function scheduleReceipts(resume=false){
    window.clearTimeout(receiptTimer);receiptTimer=undefined;
    if(!visible||document.hidden||receiptRead)return;
    const plan=nextNoticeCheck(scope.value,authorized(),resume);
    if(!plan)return;
    receiptTimer=window.setTimeout(async()=>{
      receiptTimer=undefined;
      if(!visible||document.hidden)return;
      const ids=plan.take();
      if(!ids.length){scheduleReceipts();return;}
      const controller=receiptRead=new AbortController();
      receiptIds=ids;
      try{await requestSourceJson('/api/jobs/batch?ids='+encodeURIComponent(ids.join(',')),{signal:controller.signal,cache:'no-store'});}
      catch{/* The original accepted task remains available for another status check. */}
      finally{if(receiptRead===controller){receiptRead=undefined;receiptIds=[];scheduleReceipts();}}
    },plan.delay);
  }
  function wakeReceipts(event:Event){
    if(document.hidden || receiptIds.includes((event as CustomEvent).detail?.editorJob))stopReceiptRead();
    if(!document.hidden)scheduleReceipts(true);
  }
  function stopReceiptRead(){
    window.clearTimeout(receiptTimer);receiptTimer=undefined;
    receiptRead?.abort();receiptRead=undefined;receiptIds=[];
  }
  function reset() {
    stopReceiptRead();
    window.clearTimeout(refreshTimer); refreshTimer=undefined;
    for (const controller of active.values()) controller.abort();
    active.clear();
    window.clearTimeout(publishTimer);publishTimer=undefined;
    completed.clear();
    wanted.clear();
    checkedAt.clear();
    dirty.clear();
    states.value = {};
  }
  function update(id: SourceId,state: State) {
    completed.delete(id);
    states.value = {...states.value,[id]:state};
  }
  async function load(id: SourceId, retry=false, more=false, firstScreen=false) {
    const source=sources.value.find(item=>item.id===id);
    if (!source) return;
    wanted.add(id);
    if (!visible || (!retry&&states.value[id]) || active.has(id)) return;
    dirty.delete(id);
    const controller=new AbortController(), key=context.value, identity=readIdentityVersion(), old=states.value[id];
    sourceReads.add(controller.signal);
    // Only reuse previously successful list rows, in the same live login, permission scope and business day.
    const cacheKey=reusableSources.has(id)?JSON.stringify(['desk-rows',key,beijingDate(Date.now()),id,source.url]):'';
    const stamp=readCacheGeneration(cacheKey);
    const cached=cacheKey&&!old&&!retry&&!more?cachedRead(cacheKey)?.data:undefined;
    let previous:SourceResult|undefined=id==='drills'||id==='panorama'?undefined:old?.result??cached?.result;
    if(firstScreen && !previous)firstTaskReads.add(controller.signal);
    const previousPages=old?.pages??cached?.pages;
    const pages=(previousPages??1)+(more?1:0);
    active.set(id,controller);
    update(id,{status:'loading',result:previous,pages:previousPages});
    const current=()=>!controller.signal.aborted&&active.get(id)===controller&&key===context.value&&identity===readIdentityVersion();
    const batch=!old&&!retry&&!more&&!previous&&['ALL','CAMPUS'].includes(scope.value);
    const progressive=firstScreen||id==='notices'||id==='notice_plans';
    try {
      const result=await source.load(controller.signal,pages,partial=>{
        const shown=states.value[id]?.result;
        // Paint the first usable partition, then apply the complete source in one update.
        // A newly denied partition still drops the previous result immediately.
        if (current()&&((progressive&&partial.rows.length&&!shown?.rows.length)||(partial.restricted&&!shown?.restricted))) {
          if(partial.restricted){previous=undefined;invalidateReadKey(cacheKey);}
          update(id,{status:'loading',result:partial,pages:previousPages});
        }
      });
      if (current()) {
        if(result.restricted)invalidateReadKey(cacheKey);
        const keepPrevious = result.delayed && !result.restricted && !result.rows.length && !!previous?.rows.length;
        const next:State={status:result.delayed?'stale':'ok',result:keepPrevious?previous:result,pages:keepPrevious?previousPages:pages};
        if(batch&&!result.restricted&&!result.delayed&&id!=='pre_shift'&&active.size>1){
          completed.set(id,next);
          publishTimer??=window.setTimeout(flushCompleted,210);
        }else update(id,next);
        if(cacheKey&&!result.restricted&&!result.delayed)saveRead(cacheKey,{result,pages},stamp);
      }
    } catch (error) {
      if (!current()) return;
      if ([401,403].includes(statusOf(error)||0)) { invalidateReadKey(cacheKey);update(id,{status:'deny'}); }
      else update(id,previous?{status:'stale',result:previous,pages:previousPages}:{status:'down'});
    } finally {
      if (active.get(id)===controller) {
        active.delete(id);
        if(!active.size)flushCompleted();
        checkedAt.set(id,Date.now());
        if (dirty.has(id)&&visible&&!document.hidden) void load(id,true);
      }
    }
  }
  function refresh(ids?:SourceId[]) {
    for (const id of ids||wanted) if (wanted.has(id)) {
      completed.delete(id);
      dirty.add(id);
      active.get(id)?.abort();
      active.delete(id);
      if (visible&&!document.hidden) void load(id,true);
    }
  }
  const refreshAll=()=>refresh();
  function committed(event:Event) {
    const change=(event as CustomEvent<BusinessChange>).detail;
    if(!change || change.identity!==readIdentityVersion() || !affectsScope(change.scopes,scope.value,authorized()))return;
    for(const id of change.sources){
      if(!wanted.has(id))continue;
      completed.delete(id);
      dirty.add(id);
      // A pre-commit result must not paint, even if its transport ignores abort.
      active.get(id)?.abort();
      active.delete(id);
    }
    if(!visible || document.hidden || !dirty.size || refreshTimer!==undefined)return;
    refreshTimer=window.setTimeout(()=>{
      refreshTimer=undefined;
      if(visible&&!document.hidden)refresh([...dirty]);
    },50);
  }
  function refreshExpired() {
    if (!visible||document.hidden) return;
    for (const id of wanted) {
      const status=states.value[id]?.status;
      const age=Date.now()-(checkedAt.get(id)||0);
      if(!status) void load(id);
      else if (dirty.has(id)||(status!=='deny'&&age>=(status==='ok'&&id!=='inspection'?120000:30000))) void load(id,true);
    }
  }
  watch(context,()=>{reset();scheduleReceipts(true);},{flush:'sync'});
  onActivated(()=>{visible=true;refreshInspection();refreshExpired();scheduleReceipts(true);});
  onDeactivated(()=>{
    visible=false;
    flushCompleted();
    stopReceiptRead();
    for(const [id,controller] of active){dirty.add(id);controller.abort();}
    active.clear();
  });
  window.addEventListener('clipflow-business-changed',refreshAll);
  window.addEventListener(BUSINESS_COMMITTED,committed);
  window.addEventListener(NOTICE_ACCEPTED,wakeReceipts);
  document.addEventListener('visibilitychange',wakeReceipts);
  scheduleReceipts(true);
  function refreshInspection(){
    if(wanted.has('inspection')&&states.value.inspection?.status==='ok'&&!active.has('inspection'))dirty.add('inspection');
  }
  function resumeDesk() {
    if (!visible||document.hidden)return;
    refreshInspection();
    if (wanted.has('panorama')&&!active.has('panorama')) dirty.add('panorama');
    refreshExpired();
  }
  document.addEventListener('visibilitychange',resumeDesk);
  onBeforeUnmount(()=>{
    reset();
    window.removeEventListener('clipflow-business-changed',refreshAll);
    window.removeEventListener(BUSINESS_COMMITTED,committed);
    window.removeEventListener(NOTICE_ACCEPTED,wakeReceipts);
    document.removeEventListener('visibilitychange',wakeReceipts);
    document.removeEventListener('visibilitychange',resumeDesk);
  });
  return {states,load,refresh,refreshExpired};
}

export function useReadOnlyLayout(user: () => Dict, context: Ref<string>) {
  const query=window.matchMedia('(max-width:760px)');
  const device=ref(query.matches?'mobile':'desktop');
  const layout=shallowRef<unknown>(null), state=ref<'loading'|'ok'|'stale'|'deny'>('loading');
  let active: AbortController|undefined;
  async function load() {
    active?.abort();
    const actor=user(), owner=String(actor.open_id||''), key=context.value, size=device.value;
    layout.value=null;
    if (!owner || ['guest','temporary'].includes(actor.role) || actor.impersonation) {
      state.value='ok';
      return;
    }
    const controller=active=new AbortController();
    const current=()=>!controller.signal.aborted&&key===context.value&&size===device.value;
    let fallback: unknown=null;
    try {
      const cache=localStorage.getItem('clipflow:account-layout:v1:'+owner+':'+size+':workspace');
      if (cache) fallback=JSON.parse(cache)?.value;
      else if (size==='desktop') fallback=JSON.parse(localStorage.getItem(layoutKey(actor))||'null');
    } catch { /* Layout preferences are optional. */ }
    state.value='loading';
    try {
      // Give the visible tasks, calendar and shifts their first network slots.
      await nextTick();
      if (!current()) return;
      const result=await requestJson('/api/workspace-layouts/'+size+'/workspace',{cache:'no-store',signal:controller.signal,timeoutMs:10000,background:true});
      if (!current()) return;
      if (!Number.isSafeInteger(result.revision) || result.revision<0 || (result.revision===0?result.value!==null:!Array.isArray(result.value?.widgets))) {
        throw new Error('账号布局响应不完整');
      }
      layout.value=result.revision===0?fallback:result.value;
      state.value='ok';
    } catch (error) {
      if (!current()) return;
      const denied=[401,403].includes(statusOf(error)||0);
      if (!denied) layout.value=fallback;
      state.value=denied?'deny':'stale';
    }
  }
  const resize=()=>{device.value=query.matches?'mobile':'desktop';};
  query.addEventListener('change',resize);
  watch([context,device],()=>void load(),{immediate:true,flush:'sync'});
  onBeforeUnmount(()=>{active?.abort();query.removeEventListener('change',resize);});
  return {layout,state,load};
}
