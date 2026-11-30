import assert from 'node:assert/strict';
import {readFile,readdir} from 'node:fs/promises';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {gzipSync} from 'node:zlib';
import {chromium} from 'playwright';
import {preview} from 'vite';

const root=fileURLToPath(new URL('..',import.meta.url));
const assets=path.join(root,'dist/assets/workspace-v2');
const manifest=JSON.parse(await readFile(path.join(assets,'entry.json'),'utf8'));
const shellCss=(await Promise.all(manifest.css.map(async name=>gzipSync(await readFile(path.join(assets,name))).length))).reduce((a,b)=>a+b,0);
assert(shellCss>0);
const source=await readFile(path.join(root,'src/workspace-v2/modules.ts'),'utf8');
const sites=[['home','/'],...[...source.matchAll(/id: '([\w]+)', label: '[^']+', group: '[^']+', path: '([^']+)'/g)].map(m=>[m[1],m[2]]),
 ...['maintenance','change','repair','polling','adjust','power'].map(id=>[id,'/workbench-lite?work_type='+id]),['sops','/?view=sops']];
const privileges=sites.map(([id])=>id);
const settings={logged_in:true,user:{open_id:'ou_fixture',name:'隔离验收',role:'admin',level:'L0',category:'manager',modules:privileges,home_scope:'D',tool_management_enabled:true},
 scope_options:['H','A','B','C','D','E'].map(value=>({value,label:value+'楼'})),default_scope:'D'};
const server=await preview({root,logLevel:'error',preview:{host:'127.0.0.1',port:0}});
const origin='http://127.0.0.1:'+server.httpServer.address().port;
const browser=await chromium.launch({headless:true});

function entry(route='/'){
 const target=new URL(route,origin);
 const result=new URL('/assets/workspace-v2/index.html',origin);
 result.search=target.search;
 result.searchParams.set('__page',target.pathname);
 result.searchParams.set('scope','D');
 return result.href;
}
async function fixture(page){
 await page.route('**/*',async route=>{
  const url=new URL(route.request().url());
  if(url.origin!==origin)return route.abort();
  if(!url.pathname.startsWith('/api/'))return route.continue();
  const data=url.pathname==='/api/auth/status'?settings:url.pathname==='/api/health'?{service:'clipflow_backend',instance_id:'startup-fixture'}:
   url.pathname==='/api/personal-calendar'?{month:url.searchParams.get('month'),days:{},unavailable:[],roster_dates:[]}:
   url.pathname==='/api/eop-scenarios'?{items:[],updated_at:1,sync_status:'idle'}:{};
  return route.fulfill({json:{ok:true,data}});
 });
 const documents=[];
 page.on('request',request=>{if(request.isNavigationRequest()&&request.frame()===page.mainFrame())documents.push(request.url());});
 return documents;
}
const mounted=page=>page.waitForFunction(()=>{
 const main=document.querySelector('main.v2-main');
 return main&&!main.querySelector('.v2-loading,.async-page-state')&&main.children.length;
},undefined,{timeout:15000});
try {
 const recovery=await browser.newPage();
 const visits=await fixture(recovery);
 const digestPath='/assets/workspace-v2/'+manifest.css[0];
 let rejects=1, assetsManifestReads=0;
 recovery.on('request',request=>{if(new URL(request.url()).pathname.endsWith('/entry.json'))assetsManifestReads++;});
 await recovery.route('**'+digestPath,route=>rejects-- >0?route.fulfill({status:503}):route.continue());
 await recovery.goto(entry());
 await mounted(recovery);
 assert.equal(visits.length,2);
 assert(new URL(visits[1]).searchParams.has('__reload'));
 assert.equal(new URL(recovery.url()).searchParams.get('__page'),'/');
 assert.equal(assetsManifestReads,0,'首开直接使用入口内的清单');
 await recovery.close();

 const failed=await browser.newPage();
 const stopped=await fixture(failed);
 await failed.route('**'+digestPath,route=>route.fulfill({status:503}));
 await failed.goto(entry());
 await failed.getByRole('button',{name:'重新加载新版'}).waitFor();
 assert.equal(stopped.length,2,'持续失败只自动重开一次');
 await failed.close();

 const pageFailure=await browser.newPage();
 const moduleVisits=await fixture(pageFailure);
 const routeAsset=(await readdir(assets)).filter(name=>/^part-v2-.*\.js$/.test(name));
 let eop;
 for(const name of routeAsset){
  if((await readFile(path.join(assets,name),'utf8')).includes('__name:"EopScenarioPage"')){eop=name;break;}
 }
 assert(eop);
 rejects=1;
 await pageFailure.route('**/'+eop,route=>rejects-- >0?route.fulfill({status:502}):route.continue());
 await pageFailure.goto(entry('/eop-scenarios'));
 await pageFailure.getByRole('heading',{name:'EOP 场景维护',exact:true}).waitFor();
 assert.equal(moduleVisits.length,2);
 await pageFailure.close();

 const inUse=await browser.newPage();
 const inUseVisits=await fixture(inUse);
 await inUse.route('**/'+eop,async route=>{
  await inUse.evaluate(()=>window.dispatchEvent(new Event('pointerdown')));
  return route.fulfill({status:502});
 });
 await inUse.goto(entry('/eop-scenarios'),{waitUntil:'domcontentloaded'});
 await inUse.getByText('页面加载失败',{exact:true}).waitFor();
 assert.equal(inUseVisits.length,1,'互动后保留当前页和手动重试');
 await inUse.close();

 const auth=await browser.newPage();
 const authVisits=await fixture(auth);
 let authReads=0;
 await auth.route('**/api/auth/status?*',route=>++authReads===1?route.fulfill({status:503,json:{ok:false}}):route.fallback());
 await auth.goto(entry('/eop-scenarios'));
 await auth.getByRole('heading',{name:'EOP 场景维护',exact:true}).waitFor();
 assert.equal(authReads,2);
 assert.equal(authVisits.length,1,'认证暂时失败只重读登录状态');
 await auth.close();

 const switching=await browser.newPage();
 await fixture(switching);
 const calendarRequest=/\/api\/personal-calendar(?:\/weather)?(?:\?|$)/;
 let release;
 const gate=new Promise(resolve=>release=resolve);
 await switching.route(calendarRequest,async route=>{await gate;await route.fallback().catch(()=>{});});
 try {
  await Promise.all([switching.waitForRequest(calendarRequest),switching.goto(entry())]);
  const cancelled=switching.waitForEvent('requestfailed',{predicate:req=>calendarRequest.test(req.url()),timeout:6000});
  const visible=switching.getByRole('heading',{name:'EOP 场景维护',exact:true});
  await switching.evaluate(url=>{
   history.pushState({},'',url);
   window.dispatchEvent(new PopStateEvent('popstate'));
  },entry('/eop-scenarios'));
  await Promise.all([cancelled,visible.waitFor({timeout:6000})]);
 } finally {release();await switching.close();}

 const page=await browser.newPage({viewport:{width:1440,height:900}});
 await fixture(page);
 const missing=[];
 page.on('response',response=>{if(new URL(response.url()).pathname.startsWith('/assets/')&&!response.ok())missing.push(response.url());});
 const timings=[];
 for(const [id,route] of sites){
  const start=performance.now();
  await page.goto(entry(route),{waitUntil:'domcontentloaded'});
  await page.waitForLoadState('networkidle',{timeout:15000});
  await mounted(page);
  assert.equal(await page.getByText('没有找到此页面',{exact:true}).count(),0,id);
  assert.equal(await page.getByText('没有该功能权限',{exact:true}).count(),0,id);
  timings.push(performance.now()-start);
 }
 assert.deepEqual(missing,[]);
 timings.sort((a,b)=>a-b);
 console.log(JSON.stringify({entrances:sites.length,shellCssGzip:shellCss,medianMs:Math.round(timings[Math.floor(timings.length/2)]),
  startupRecovery:['CSS 503 恢复','持续失败仅重试一次','EOP 分包 502 恢复','交互后保留当前页',
    '认证 503 仅重读','离开工作台取消排班日程请求']}));
} finally {await browser.close();await server.close();}
