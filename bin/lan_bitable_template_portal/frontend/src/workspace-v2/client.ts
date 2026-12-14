import { requestJson as checkedRequest, copyResponse, ApiError, JSON_REQUEST_TIMEOUT_MS, type ApiRequestOptions, type ApiClientHooks, type Dict } from '../api/client';
import { trackButtonRequest } from './actionMotion';
import { cachedRead,saveRead,readCacheGeneration,readCacheKey,hasCachedRead,invalidateReadKey,readIdentityVersion } from '../api/readCache';
export * from '../api/client';
// Workbench partitions have their own six-slot queue. Importing api/client
// directly from that module gets rewritten to this wrapper by Vite.
export { checkedRequest as requestSourceJson };
type Read = { start: () => void; background: boolean; interactive: boolean };
type WorkspaceRequestOptions = ApiRequestOptions & { background?: boolean; queueTimeoutMs?: number; initialRead?: Promise<Dict|null> };
const queue: Read[] = [];
let running = 0;
let readOwner = readIdentityVersion();
let sessionReads = new AbortController();
window.addEventListener('clipflow-read-cache-reset', () => {
  const owner = readIdentityVersion();
  if (readOwner === owner) return;
  readOwner = owner;
  const previous = sessionReads;
  sessionReads = new AbortController();
  previous.abort();
});

function opensRecord(path: string): boolean {
  const url = new URL(path, location.origin);
  if (url.origin !== location.origin) return false;
  if (url.pathname === '/api/personal-calendar' && url.searchParams.get('view') === 'seals') return true;
  if (url.pathname === '/api/workbench' && url.searchParams.get('view') === 'notice-list') return true;
  if (url.pathname === '/api/workbench-events' && url.searchParams.get('local') === '1') return true;
  return RECORD_READS.some(pattern => pattern.test(url.pathname));
}

const RECORD_READS = [
  /^\/api\/(?:notice-timeline\/detail|workbench\/lite-detail)$/,
  /^\/api\/(?:repair-management|capacity\/water|document-library(?:\/tables\/[^/]+)?)\/records\/[^/]+$/,
  /^\/api\/drills\/[^/]+\/(?:execution|preview)$/,
  /^\/api\/risk-inspections\/[a-f0-9]{32}$/i,
  /^\/api\/(?:critical-guard\/tasks|cabinet-power\/batches|tool-self-check\/orders)\/[^/]+$/,
];

function pump() {
  while (running < 3 && queue.length) {
    const interactive = queue.findIndex(item => item.interactive);
    const waiting = interactive < 0 ? queue.findIndex(item => !item.background) : interactive;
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
    const session = sessionReads.signal;
    const controller = new AbortController();
    const deadline=performance.now()+timeoutMs;
    const expire=()=>remove(new ApiError('请求超时，请稍后重试。'));
    const cancel=()=>{controller.abort();remove(cancelled());};
    const timer=window.setTimeout(expire,queueTimeoutMs??timeoutMs);
    function cleanup(){
      window.clearTimeout(timer);
      options.signal?.removeEventListener('abort',cancel);
      session.removeEventListener('abort',cancel);
    }
    function remove(error:Error){
      const index=queue.indexOf(item);
      if(index>=0){queue.splice(index,1);cleanup();reject(error);}
    }
    const item:Read={background,interactive:!background && opensRecord(path),start:()=>{
      window.clearTimeout(timer);
      const requestTimeout=queueTimeoutMs===undefined?deadline-performance.now():timeoutMs;
      checkedRequest(path,{...options,signal:controller.signal,timeoutMs:requestTimeout},hooks).then(
        data=>controller.signal.aborted?reject(cancelled()):resolve(data),
        error=>reject(controller.signal.aborted?cancelled():error)
      ).finally(() => { cleanup(); running--; pump(); });
    }};
    options.signal?.addEventListener('abort',cancel,{once:true});
    session.addEventListener('abort',cancel,{once:true});
    queue.push(item);
    pump();
  });
}
type Flight={promise:Promise<Dict>;controller:AbortController;users:number};
const flights=new Map<string,Flight>();
function consume(flight:Flight,signal?:AbortSignal|null):Promise<Dict>{
  flight.users++;
  return new Promise((resolve,reject)=>{
    let done=false;
    function finish(error:unknown,data?:Dict){
      if(done)return;
      done=true;
      signal?.removeEventListener('abort',cancel);
      flight.users--;
      if(!flight.users)flight.controller.abort();
      if(error)reject(error);
      else {
        try { resolve(flight.users ? copyResponse(data!) : data!); }
        catch (cause) { reject(cause); }
      }
    }
    const cancel=()=>finish(new DOMException('请求已取消。','AbortError'));
    if(signal?.aborted){cancel();return;}
    signal?.addEventListener('abort',cancel,{once:true});flight.promise.then(value=>finish(null,value),error=>finish(error));
  });
}
export function requestJson(path: string, {background = false, queueTimeoutMs, initialRead, ...options}: WorkspaceRequestOptions = {}, hooks: ApiClientHooks = {}): Promise<Dict> {
  if (options.method && !['GET', 'HEAD'].includes(options.method.toUpperCase()) || path.startsWith('/api/assistant/') || path.startsWith('/api/auth/')) return trackButtonRequest(checkedRequest(path, options, hooks),options.method||'GET');
  if(options.signal?.aborted)return Promise.reject(new DOMException('请求已取消。','AbortError'));
  // A short receipt wait holds its own connection, outside the list/detail queue.
  if (/^\/api\/jobs\/[^/?]+\?wait=notice-receipt$/.test(path)) return trackButtonRequest(checkedRequest(path, options, hooks),'GET');
  const send=(request:ApiRequestOptions)=>queued(path,request,hooks,background,queueTimeoutMs);
  const direct=()=>trackButtonRequest(send(options),options.method||'GET');
  const refresh=options.fresh||options.cache==='reload';
  const bypass=(options.method && options.method.toUpperCase()!=='GET')||options.cache==='no-store'||options.credentials==='omit'||options.headers;
  if(bypass&&!refresh)return direct();
  const url=new URL(path,location.origin);
  const listKey=readCacheKey(url,location.origin);
  const quick=listKey ? '' : readCacheKey(url,location.origin,'quick');
  if(quick&&refresh)invalidateReadKey(quick);
  const key=quick||listKey;
  if(!key)return direct();
  const stamp=readCacheGeneration(key);
  if(refresh) {
    if(!quick || bypass) return direct();
    return direct().then(data=>{
      if(!options.signal?.aborted)saveRead(quick,data,stamp);
      return data;
    });
  }
  // Return the snapshot immediately. Only its network refresh occupies a background slot.
  if(listKey && hasCachedRead(listKey)) {
    const revalidate = () => queued(path,{...options,signal:undefined,cache:'no-store'},{},true,queueTimeoutMs);
    return trackButtonRequest(checkedRequest(path,options,hooks,revalidate),'GET');
  }
  if(Object.keys(hooks).length) return direct();
  const hit=quick ? cachedRead(quick, 30_000) : null;
  if(hit)return trackButtonRequest(Promise.resolve(hit.data),'GET');
  const flightKey=JSON.stringify([key,stamp,options.timeoutMs,queueTimeoutMs,options.credentials,background]);
  let flight=flights.get(flightKey);
  if(!flight||flight.controller.signal.aborted){
    const controller=new AbortController();
    const read=()=>send({...options,signal:controller.signal});
    const load=initialRead ? initialRead.then(value=>value&&!controller.signal.aborted?value:read()) : read();
    flight={controller,users:0,promise:load.then(value=>{
      if(quick&&!controller.signal.aborted)saveRead(quick,value,stamp);
      return value;
    }).finally(()=>{if(flights.get(flightKey)?.controller===controller)flights.delete(flightKey);})};
    flights.set(flightKey,flight);
  }
  return trackButtonRequest(consume(flight,options.signal),'GET');
}
