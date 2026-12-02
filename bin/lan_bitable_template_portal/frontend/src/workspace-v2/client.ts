import { requestJson as originalRequest, invalidateReadCache, ApiError, JSON_REQUEST_TIMEOUT_MS, type ApiRequestOptions, type ApiClientHooks, type Dict } from '../api/client';
import { trackButtonRequest } from './actionMotion';
import { cachedRead,saveRead,readCacheGeneration,readCacheKey,hasCachedRead,invalidateReadKey,readIdentityVersion } from '../api/readCache';
export * from '../api/client';
type Read = { start: () => void; background: boolean };
type WorkspaceRequestOptions = ApiRequestOptions & { background?: boolean; queueTimeoutMs?: number };
const queue: Read[] = [];
let running = 0;
let lastDenied=0;
function checkedRequest(path:string,options:ApiRequestOptions,hooks:ApiClientHooks,revalidate?:()=>Promise<Dict>){
  return originalRequest(path,options,hooks,revalidate).catch(error=>{
    if(error.status===403){invalidateReadCache();if(Date.now()-lastDenied>5000){lastDenied=Date.now();window.dispatchEvent(new Event('workspace-permissions-stale'));}}
    throw error;
  });
}
function pump() {
  while (running < 3 && queue.length) {
    const waiting = queue.findIndex(item => !item.background);
    if (waiting === -1 && running >= 2) return;
    const [item] = queue.splice(Math.max(0, waiting), 1);
    running++; item.start();
  }
}
function queued(path:string,options:ApiRequestOptions,hooks:ApiClientHooks,background:boolean,queueTimeoutMs?:number):Promise<Dict>{
  return new Promise<Dict>((resolve,reject)=>{
    const cancelled=()=>new DOMException('请求已取消。','AbortError');
    if(options.signal?.aborted){reject(cancelled());return;}
    const timeoutMs=Math.max(1000,options.timeoutMs??JSON_REQUEST_TIMEOUT_MS);
    const owner=readIdentityVersion();
    const deadline=performance.now()+timeoutMs;
    const expire=()=>remove(new ApiError('请求超时，请稍后重试。'));
    const cancel=()=>remove(cancelled());
    const timer=window.setTimeout(expire,queueTimeoutMs??timeoutMs);
    function cleanup(){
      window.clearTimeout(timer);
      options.signal?.removeEventListener('abort',cancel);
    }
    function remove(error:Error){
      const index=queue.indexOf(item);
      if(index>=0){queue.splice(index,1);cleanup();reject(error);}
    }
    const item:Read={background,start:()=>{
      cleanup();
      if(owner!==readIdentityVersion()){ running--; reject(cancelled()); return; }
      const requestTimeout=queueTimeoutMs===undefined?deadline-performance.now():timeoutMs;
      checkedRequest(path,{...options,timeoutMs:requestTimeout},hooks).then(
        data=>owner===readIdentityVersion()?resolve(data):reject(cancelled()),reject
      ).finally(() => { running--; pump(); });
    }};
    options.signal?.addEventListener('abort',cancel,{once:true});queue.push(item);
    pump();
  });
}
type Flight={promise:Promise<Dict>;controller:AbortController;users:number};
const flights=new Map<string,Flight>();
function consume(flight:Flight,signal?:AbortSignal|null):Promise<Dict>{
  flight.users++;
  return new Promise((resolve,reject)=>{
    let done=false;
    function finish(error:unknown,data?:Dict){if(done)return;done=true;signal?.removeEventListener('abort',cancel);flight.users--;if(!flight.users)flight.controller.abort();if(error)reject(error);else resolve(structuredClone(data!));}
    const cancel=()=>finish(new DOMException('请求已取消。','AbortError'));
    if(signal?.aborted){cancel();return;}
    signal?.addEventListener('abort',cancel,{once:true});flight.promise.then(value=>finish(null,value),error=>finish(error));
  });
}
export function requestJson(path: string, {background = false, queueTimeoutMs, ...options}: WorkspaceRequestOptions = {}, hooks: ApiClientHooks = {}): Promise<Dict> {
  if (options.method && !['GET', 'HEAD'].includes(options.method.toUpperCase()) || path.startsWith('/api/assistant/') || path.startsWith('/api/auth/')) return trackButtonRequest(checkedRequest(path, options, hooks),options.method||'GET');
  if(options.signal?.aborted)return Promise.reject(new DOMException('请求已取消。','AbortError'));
  const url=new URL(path,location.origin);url.searchParams.sort();
  const key='workspace-read:'+readCacheGeneration()+':'+url.pathname+url.search;
  const send=(request:ApiRequestOptions)=>queued(path,request,hooks,background,queueTimeoutMs);
  const listKey=readCacheKey(path,location.origin);
  const quick=readCacheKey(path,location.origin,'quick');
  if(quick&&(options.fresh||options.cache==='reload'))invalidateReadKey(quick);
  const stamp=readCacheGeneration(quick || listKey);
  if(url.origin!==location.origin||(!quick&&!listKey)||options.method&&options.method.toUpperCase()!=='GET'||options.fresh||['refresh','force','prefetch','token'].some(key=>url.searchParams.has(key))||['reload','no-store'].includes(options.cache||'')||options.credentials==='omit'||options.headers)return trackButtonRequest(send(options),options.method||'GET');
  // Return the snapshot immediately. Only its network refresh occupies a background slot.
  if(listKey && hasCachedRead(listKey)) {
    const revalidate = () => queued(path,{...options,signal:undefined,cache:'no-store'},{},true,queueTimeoutMs);
    return trackButtonRequest(checkedRequest(path,options,hooks,revalidate),'GET');
  }
  if(Object.keys(hooks).length) return trackButtonRequest(send(options),'GET');
  const hit=quick ? cachedRead(quick) : null;
  if(hit&&Date.now()-hit.at<30000)return trackButtonRequest(Promise.resolve(hit.data),'GET');
  const flightKey=JSON.stringify([key,stamp,options.timeoutMs,queueTimeoutMs,options.credentials,background]);
  let flight=flights.get(flightKey);
  if(!flight||flight.controller.signal.aborted){
    const controller=new AbortController();
    flight={controller,users:0,promise:send({...options,signal:controller.signal}).then(value=>{
      if(quick&&!controller.signal.aborted)saveRead(quick,value,stamp);
      return value;
    }).finally(()=>{if(flights.get(flightKey)?.controller===controller)flights.delete(flightKey);})};
    flights.set(flightKey,flight);
  }
  return trackButtonRequest(consume(flight,options.signal),'GET');
}
