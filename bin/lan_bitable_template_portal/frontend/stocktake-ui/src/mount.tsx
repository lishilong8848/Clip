import {useCallback,useEffect,useMemo,useRef,useState} from 'react';
import {createRoot} from 'react-dom/client';
import {WAREHOUSE_BUILDINGS,type WarehouseBuilding} from '@shared/inventory-management.interface';
import {PrincipalContext,type StocktakePrincipal} from './access/AccessProvider';
import {PortalHost} from './components/PortalHost';
import {Button} from './components/ui/button';
import {Input} from './components/ui/input';
import {stocktakeHttp} from './runtime';
import {canUseStocktakeAction} from './pages/InventoryManagement/stocktake-action-access';
import InventoryStocktakePage from './pages/InventoryManagement/InventoryStocktakePage';
import {StocktakeDraftJournal,stocktakeDraftJournalIdentity} from './pages/InventoryManagement/stocktake-draft-journal';
import {resolveStocktakeMonth,type StocktakeFilter} from './pages/InventoryManagement/inventory-stocktake.logic';
import css from 'stocktake:css';

export interface StocktakeHostOptions {
  impersonationId?: string;
  readUrl:()=>string;
  navigate:(url:string,replace?:boolean)=>void;
  onBack:()=>void;
}
interface Session {principal:StocktakePrincipal; allowedBuildings:WarehouseBuilding[]; mode:string; readOnlyReason?:string; historyMissing?:boolean; historyRestoring?:boolean; canImportHistory?:boolean}
function sessionData(value:Session,impersonating:boolean):Session {
  const principal=value?.principal;
  if (!principal?.accountId || !principal.role || !principal.effectiveAuthorization ||
      !Array.isArray(value.allowedBuildings) || value.allowedBuildings.some(b=>!WAREHOUSE_BUILDINGS.includes(b)))
    throw new Error('灯塔未返回有效的盘点账号或楼栋范围');
  const allowedBuildings=[...new Set(value.allowedBuildings)];
  if (!canUseStocktakeAction(principal,'read')) throw new Error('当前账号没有库存盘点查看权限');
  if (!allowedBuildings.length) throw new Error('当前账号没有可盘点的楼栋');
  const {mode,readOnlyReason}=value;
  const stocktakeReadOnly=impersonating || (mode!=='active' && mode!=='fixture') || readOnlyReason==='unverified-ledger';
  return {principal:{...principal,stocktakeReadOnly,stocktakeImpersonating:impersonating},allowedBuildings,mode,readOnlyReason,
    historyMissing:value.historyMissing===true,historyRestoring:value.historyRestoring===true,
    canImportHistory:mode==='readonly' && value.canImportHistory===true};
}
function HistoryStandby({canImport,reload}:{canImport:boolean;reload:(clear?:boolean)=>Promise<void>}) {
  const [file,setFile]=useState<File|null>(null);
  const [error,setError]=useState('');
  const [uploading,setUploading]=useState(false);
  const upload=useRef<AbortController|null>(null);
  useEffect(()=>()=>upload.current?.abort(),[]);

  async function confirmUpload() {
    if(!canImport || !file || upload.current)return;
    const controller=new AbortController();
    upload.current=controller;
    setUploading(true);
    setError('');
    try {
      await stocktakeHttp.post('/api/inventory-management/stocktake/history-snapshot',file,{
        headers:{'Content-Type':'application/octet-stream'},signal:controller.signal,timeout:90_000,
      });
      if(!controller.signal.aborted)await reload(true);
    } catch(cause) {
      if(controller.signal.aborted)return;
      const response=(cause as {response?:{data?:{message?:unknown};status?:number}})?.response;
      const message=response?.data?.message;
      setError(typeof message==='string' && message ? message : '未能确认上传结果，请刷新状态后重试');
      if(response?.status===403)await reload();
    } finally {
      upload.current=null;
      if(!controller.signal.aborted)setUploading(false);
    }
  }

  return <section className="space-y-3 rounded-lg border bg-white p-4">
    <h2 className="font-semibold">盘点历史快照尚未安装</h2>
    {canImport ? <>
      <label className="block space-y-1 text-sm">
        <span>选择未经压缩的原始 JSON 快照（原名 inventory-stocktake-ledger.json）</span>
        <Input type="file" accept=".json,application/json" disabled={uploading} onChange={event=>{
          setFile(event.currentTarget.files?.[0]??null);
          setError('');
        }}/>
      </label>
      <p className="text-sm text-muted-foreground">仅接受与全景停写时核验结果一致的快照。</p>
    </> : <p className="text-sm text-muted-foreground">管理员安装后，请刷新查看盘点记录。</p>}
    {error && <p role="alert" className="text-sm text-destructive">{error}</p>}
    <div className="flex flex-wrap gap-2">
      {canImport && <Button type="button" size="sm" disabled={!file || uploading} onClick={confirmUpload}>
        {uploading?'正在上传…':'上传历史快照'}
      </Button>}
      <Button type="button" size="sm" variant="outline" disabled={uploading} onClick={()=>void reload()}>刷新状态</Button>
    </div>
  </section>;
}
function Workspace({options,session}:{options:StocktakeHostOptions;session:Session}) {
  const [href,setHref]=useState(options.readUrl);
  useEffect(()=>{
    const sync=()=>setHref(options.readUrl());
    window.addEventListener('popstate',sync);
    return ()=>window.removeEventListener('popstate',sync);
  },[options]);
  const url=useMemo(()=>new URL(href,window.location.origin),[href]);
  const requestedScope=url.searchParams.get('scope');
  const scope=requestedScope==='review'?'review':'sample';
  const requestedMonth=url.searchParams.get('month');
  const month=resolveStocktakeMonth(requestedMonth);
  const requestedBuilding=url.searchParams.get('building') as WarehouseBuilding|null;
  const building=requestedBuilding&&session.allowedBuildings.includes(requestedBuilding)?requestedBuilding:session.allowedBuildings[0];
  const filter=url.searchParams.get('filter') as StocktakeFilter|null;
  const [drafts]=useState(()=>new StocktakeDraftJournal(session.principal,session.principal.stocktakeReadOnly?null:undefined));
  useEffect(()=>{
    function warn(event:BeforeUnloadEvent) {
      if (document.documentElement.dataset.clipflowApprovedUnload === '1') return;
      if([...drafts.values()].some(d=>d.dirty)){event.preventDefault();event.returnValue=''}
    }
    window.addEventListener('beforeunload',warn);
    return ()=>window.removeEventListener('beforeunload',warn);
  },[drafts]);
  function navigate(changes:Record<string,string>,replace=false) {
    const next=new URL(options.readUrl(),window.location.origin);
    next.searchParams.set('scope',scope==='sample'?'focus':'review');
    next.searchParams.set('month',month);
    next.searchParams.set('building',building);
    next.searchParams.delete('filter');
    for(const [field,value] of Object.entries(changes))next.searchParams.set(field,value);
    options.navigate('/stocktake?'+next.searchParams.toString(),replace);
    setHref(options.readUrl());
  }
  const linkError=requestedBuilding!==null&&!session.allowedBuildings.includes(requestedBuilding)
    ? '当前账号无权查看链接指定的盘点楼栋'
    : requestedMonth!==null&&requestedMonth!==month ? '链接指定的盘点月份无效'
    : requestedScope!==null&&!['sample','focus','review'].includes(requestedScope) ? '链接指定的盘点类型无效' : '';
  if(linkError)return <section className="rounded-lg border bg-white p-4">
    <p role="alert">{linkError}</p>
    <button type="button" className="mt-2 text-blue-700" onClick={()=>navigate({},true)}>
      打开{month} · {building}{scope==='review'?'库存核盘':'重点抽盘'}
    </button>
  </section>;
  return <PrincipalContext.Provider value={session.principal}>
    <InventoryStocktakePage month={month} scope={scope} initialBuilding={building} initialFilter={filter}
      allowedBuildings={session.allowedBuildings} drafts={drafts} onBack={options.onBack} readOnlyReason={session.readOnlyReason}
      onBuildingChange={building=>navigate({building})}
      onMonthChange={month=>navigate({month})} onScopeChange={type=>navigate({scope:type==='sample'?'focus':'review'})}/>
  </PrincipalContext.Provider>;
}
function App({options}:{options:StocktakeHostOptions}){
  const impersonating=!!options.impersonationId;
  const [session,setSession]=useState<Session|null>(null);
  const [error,setError]=useState('');
  const request=useRef<AbortController|null>(null);
  const reload=useCallback(async(clear=false)=>{
    request.current?.abort();const controller=new AbortController();request.current=controller;
    if(clear)setSession(null);
    try{
      // The host may start the local engine before it can report the negotiated mode.
      const {data}=await stocktakeHttp.get('/api/inventory-management/stocktake/session',{signal:controller.signal,timeout:90_000,headers:{'Cache-Control':'no-cache'}});
      if(controller.signal.aborted)return;
      const next=sessionData(data,impersonating);
      setSession(next);setError('');
    }catch(cause){
      if(controller.signal.aborted)return;
      setSession(null);
      const status=(cause as {response?:{status?:number}})?.response?.status;
      setError(status===401?'请先登录灯塔':status===403?'当前账号没有库存盘点权限':status===409?'页面登录身份已变化，请刷新后重试':cause instanceof Error&& !status&& !('isAxiosError' in cause)?cause.message:'盘点身份读取失败，请重试');
    }
  },[impersonating]);
  useEffect(()=>{
    void reload(true);
    const verify=()=>{if(document.visibilityState!=='hidden')void reload()};
    const denied=(event:Event)=>{
      request.current?.abort();
      setSession(null);
      setError((event as CustomEvent<number>).detail===401?'请先登录灯塔':'当前账号无权读取该盘点范围');
    };
    window.addEventListener('focus',verify);window.addEventListener('pageshow',verify);
    document.addEventListener('visibilitychange',verify);window.addEventListener('lighthouse-stocktake-access',denied);
    return ()=>{request.current?.abort();window.removeEventListener('focus',verify);window.removeEventListener('pageshow',verify);
      document.removeEventListener('visibilitychange',verify);window.removeEventListener('lighthouse-stocktake-access',denied)};
  },[reload]);
  useEffect(()=>{
    if(!session?.historyRestoring)return;
    const timer=window.setTimeout(()=>void reload(),1200);
    return ()=>window.clearTimeout(timer);
  },[session,reload]);
  if(!session)return <div className="rounded-lg border bg-white p-4" role={error?'alert':'status'}>
    {error||'正在核对盘点权限…'} {error&&<button type="button" className="ml-2 text-blue-700" onClick={()=>void reload(true)}>重新读取</button>}
  </div>;
  const identity=stocktakeDraftJournalIdentity(session.principal)+JSON.stringify([session.allowedBuildings,session.principal.stocktakeReadOnly]);
  if(session.historyRestoring)return <div className="rounded-lg border bg-white p-4" role="status">正在接入全景盘点历史…</div>;
  if(session.historyMissing)return <HistoryStandby key={identity+session.canImportHistory} canImport={session.canImportHistory===true} reload={reload}/>;
  return <Workspace key={identity} options={options} session={session}/>;
}
export function mountStocktake(host:HTMLElement,options:StocktakeHostOptions):()=>void {
  const style=document.createElement('style');style.textContent=css;
  const panel=document.createElement('div');panel.className='lh-stocktake';
  const portal=document.createElement('div');portal.className='lh-stocktake';
  host.append(style,panel);document.body.append(portal);
  const identity=stocktakeHttp.interceptors.request.use(config=>{
    config.headers.set('X-Clipflow-Impersonation',options.impersonationId || '');
    return config;
  });
  const root=createRoot(panel);
  root.render(<PortalHost.Provider value={portal}><App options={options}/></PortalHost.Provider>);
  return ()=>{root.unmount();stocktakeHttp.interceptors.request.eject(identity);portal.remove();style.remove();panel.remove()};
}

