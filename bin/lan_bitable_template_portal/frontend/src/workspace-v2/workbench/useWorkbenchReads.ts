import { nextTick, onActivated, onBeforeUnmount, onDeactivated, ref, shallowRef, watch, type Ref } from 'vue';
import { JSON_REQUEST_TIMEOUT_MS, requestJson, waitWithSignal, type Dict } from '../client';
import { layoutKey } from '../dashboard/layout';
import { cachedRead, invalidateReadKey, readCacheGeneration, saveRead } from '../../api/readCache';
import { beijingDate } from '../eventPeriod';
import type { Source, SourceId, SourceResult } from './sources';

type State = { status:'loading'|'ok'|'stale'|'down'|'deny'; result?:SourceResult; pages?:number };
const reusableSources=new Set<SourceId>(['notices','notice_plans','events','repair_management','water']);
const statusOf = (error: unknown) => (error as {status?:number})?.status;
// Only the first network request of a cold, visible task source gets priority.
const firstTaskReads = new WeakSet<AbortSignal>();

export async function readWorkbenchRequest(path: string, signal: AbortSignal, foreground = false) {
  const firstTask=firstTaskReads.delete(signal);
  const read=(priority:boolean)=>requestJson(path,{signal,cache:'no-store',timeoutMs:18000,queueTimeoutMs:JSON_REQUEST_TIMEOUT_MS,background:!priority});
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
    signal.throwIfAborted();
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

export function useWorkbenchReads(context: Ref<string>, sources: Ref<Source[]>) {
  const states = shallowRef<Partial<Record<SourceId,State>>>({});
  const active = new Map<SourceId,AbortController>();
  const wanted = new Set<SourceId>();
  const checkedAt = new Map<SourceId,number>();
  const dirty = new Set<SourceId>();
  let visible=true;
  function reset() {
    for (const controller of active.values()) controller.abort();
    active.clear();
    wanted.clear();
    checkedAt.clear();
    dirty.clear();
    states.value = {};
  }
  function update(id: SourceId,state: State) { states.value = {...states.value,[id]:state}; }
  async function load(id: SourceId, retry=false, more=false, firstScreen=false) {
    const source=sources.value.find(item=>item.id===id);
    if (!source) return;
    wanted.add(id);
    if (!visible || (!retry&&states.value[id]) || active.has(id)) return;
    dirty.delete(id);
    const controller=new AbortController(), key=context.value, old=states.value[id];
    // Only reuse previously successful list rows, in the same live login, permission scope and business day.
    const cacheKey=reusableSources.has(id)?JSON.stringify(['desk-rows',key,beijingDate(Date.now()),id,source.url]):'';
    const stamp=readCacheGeneration(cacheKey);
    const cached=cacheKey&&!old&&!retry&&!more?cachedRead(cacheKey)?.data:undefined;
    let previous:SourceResult|undefined=old?.result??cached?.result;
    if(firstScreen && !previous)firstTaskReads.add(controller.signal);
    const previousPages=old?.pages??cached?.pages;
    const pages=(previousPages??1)+(more?1:0);
    active.set(id,controller);
    update(id,{status:'loading',result:previous,pages:previousPages});
    const current=()=>!controller.signal.aborted&&active.get(id)===controller&&key===context.value;
    try {
      const result=await source.load(controller.signal,pages,partial=>{
        if (current()&&((partial.rows.length&&!previous?.rows.length)||partial.restricted)) {
          if(partial.restricted){previous=undefined;invalidateReadKey(cacheKey);}
          update(id,{status:'loading',result:partial,pages:previousPages});
        }
      });
      if (current()) {
        if(result.restricted)invalidateReadKey(cacheKey);
        const keepPrevious = result.delayed && !result.restricted && !result.rows.length && !!previous?.rows.length;
        update(id,{status:result.delayed?'stale':'ok',result:keepPrevious?previous:result,pages:keepPrevious?previousPages:pages});
        if(cacheKey&&!result.restricted&&!result.delayed)saveRead(cacheKey,{result,pages},stamp);
      }
    } catch (error) {
      if (!current()) return;
      if ([401,403].includes(statusOf(error)||0)) { invalidateReadKey(cacheKey);update(id,{status:'deny'}); }
      else update(id,previous?{status:'stale',result:previous,pages:previousPages}:{status:'down'});
    } finally {
      if (active.get(id)===controller) {
        active.delete(id);
        checkedAt.set(id,Date.now());
        if (dirty.has(id)&&visible&&!document.hidden) void load(id,true);
      }
    }
  }
  function refresh(ids?:SourceId[]) {
    for (const id of ids||wanted) if (wanted.has(id)) {
      dirty.add(id);
      if (visible&&!document.hidden) void load(id,true);
    }
  }
  const refreshAll=()=>refresh();
  function refreshExpired() {
    if (!visible||document.hidden) return;
    for (const id of wanted) {
      const status=states.value[id]?.status;
      const age=Date.now()-(checkedAt.get(id)||0);
      if(!status) void load(id);
      else if (dirty.has(id)||(status!=='deny'&&age>=(status==='ok'?120000:30000))) void load(id,true);
    }
  }
  watch(context,reset,{flush:'sync'});
  onActivated(()=>{visible=true;refreshExpired();});
  onDeactivated(()=>{
    visible=false;
    for(const [id,controller] of active){dirty.add(id);controller.abort();}
    active.clear();
  });
  window.addEventListener('clipflow-business-changed',refreshAll);
  document.addEventListener('visibilitychange',refreshExpired);
  onBeforeUnmount(()=>{
    reset();
    window.removeEventListener('clipflow-business-changed',refreshAll);
    document.removeEventListener('visibilitychange',refreshExpired);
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
