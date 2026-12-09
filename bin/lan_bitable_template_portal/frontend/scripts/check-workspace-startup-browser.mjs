import assert from 'node:assert/strict';
import {readFile,readdir} from 'node:fs/promises';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {gzipSync} from 'node:zlib';
import {chromium} from 'playwright';
import {preview} from 'vite';
import {accountFixture} from './responsive-audit-account-fixtures.mjs';
import {collabFixture} from './responsive-audit-collab-fixtures.mjs';
import {coreFixture} from './responsive-audit-core-fixtures.mjs';
import {toolFixture} from './responsive-audit-tool-fixture.mjs';
import {workspaceExtensionFixture} from './workspace-extension-fixtures.mjs';

const root=fileURLToPath(new URL('..',import.meta.url));
const measureOnly=process.argv.includes('--measure-only');
const recoveryOnly=process.argv.includes('--recovery-only');
const mobileOnly=process.argv.includes('--mobile-only');
const mobileRecovery=mobileOnly||process.argv.includes('--mobile-recovery');
const selectedPage=process.argv.find(arg=>arg.startsWith('--page='))?.slice('--page='.length);
const dist=process.env.CLIPFLOW_STARTUP_TEST_DIST||path.join(root,'dist');
const assets=path.join(dist,'assets/workspace-v2');
const manifest=JSON.parse(await readFile(path.join(assets,'entry.json'),'utf8'));
const shellCss=(await Promise.all(manifest.css.map(async name=>gzipSync(await readFile(path.join(assets,name))).length))).reduce((a,b)=>a+b,0);
assert(shellCss>0);
const source=await readFile(path.join(root,'src/workspace-v2/modules.ts'),'utf8');
const sites=[['home','/'],...[...source.matchAll(/id: '([\w]+)', label: '[^']+', group: '[^']+', path: '([^']+)'/g)].map(m=>[m[1],m[2]]),
 ...['maintenance','change','repair','polling','adjust','power'].map(id=>[id,'/workbench-lite?work_type='+id]),['sops','/?view=sops'],
 ['notice-all','/workbench-lite?work_type=all'],['repair-details','/repair-status'],['cabinet-batches','/cabinet-power/batches'],
 ['drill-print','/drill-management/print'],['daily-print','/daily-tasks/morning-meeting/print'],['permission','/?view=permission'],['my','/?view=my']];
const privileges=sites.map(([id])=>id);
const settings={logged_in:true,user:{open_id:'ou_fixture',name:'隔离验收',role:'admin',level:'L0',category:'manager',modules:privileges,home_scope:'D',tool_management_enabled:true},
 scope_options:['H','A','B','C','D','E'].map(value=>({value,label:value+'楼'})),default_scope:'D'};
const server=await preview({root,configFile:false,logLevel:'error',build:{outDir:dist},preview:{host:'127.0.0.1',port:0}});
const origin='http://127.0.0.1:'+server.httpServer.address().port;
const browser=await chromium.launch({headless:true});
const routeAssets=new Map();
for(const name of (await readdir(assets)).filter(name=>/^part-v2-.*\.js$/.test(name))){
 const code=await readFile(path.join(assets,name),'utf8');
 for(const component of ['EopScenarioPage','LearningPage','LighthouseAssistant','RiskInspectionPage'])if(code.includes(`__name:"${component}"`))routeAssets.set(component,name);
}
const eop=routeAssets.get('EopScenarioPage'),learning=routeAssets.get('LearningPage');
assert(eop&&learning,'built EOP and learning resources are available');

function entry(route='/'){
 const target=new URL(route,origin);
 const result=new URL('/assets/workspace-v2/index.html',origin);
 result.search=target.search;
 result.hash=target.hash;
 result.searchParams.set('__page',target.pathname);
 result.searchParams.set('scope','D');
 return result.href;
}
function assertSameEntry(actual,expected){
 const urls=[actual,expected].map(value=>{
  const url=new URL(value);url.searchParams.sort();return url.href;
 });
 assert.equal(urls[0],urls[1],'retry preserves all query parameters and the fragment');
}
async function fixture(page,{dailyCard=false,allTabs=false}={}){
 await (allTabs?page.context():page).route('**/*',async route=>{
  const url=new URL(route.request().url());
  if(url.origin!==origin)return route.abort();
  if(!url.pathname.startsWith('/api/'))return route.continue();
  if(url.pathname==='/api/usage/events')return route.fulfill({json:{ok:true,data:{accepted:route.request().postDataJSON().events.length}}});
  if(url.pathname==='/api/workbench/item-note/previews')return route.fulfill({json:{ok:true,data:{notes:[]}}});
  if(dailyCard&&url.pathname==='/api/learning/papers/claim')return route.fulfill({json:{ok:true,data:{id:'isolated-paper'}}});
  assert.equal(route.request().method(),'GET','loading a page never replays a business submission');
  if(url.pathname==='/api/health')return route.fulfill({json:{ok:true,service:'clipflow_backend',instance_id:'startup-fixture'}});
  const data=url.pathname==='/api/auth/status'?settings:
   url.pathname==='/api/dingtalk-sync'?{can_automate:false,preview:null,source:'',target:''}:
   url.pathname==='/api/notice-timeline'?{items:[],total:0,page:1,page_size:20,scope_options:settings.scope_options,profession_options:[],types:[],warnings:[]}:
   url.pathname==='/api/personal-calendar'?{month:url.searchParams.get('month'),days:{},unavailable:[],roster_dates:[]}:
   url.pathname==='/api/daily-inspection'?{duty:null,active:null,history:[],completed_rounds:0,round_limit:2}:
   url.pathname==='/api/eop-scenarios'?{items:[],updated_at:1,sync_status:'idle'}:
   dailyCard&&url.pathname==='/api/learning/bootstrap'?{can_answer:true,self_scope:'D',self_person:{id:'fixture-person',name:'隔离验收',scopes:['D']},today:'2026-11-30'}:
   dailyCard&&url.pathname==='/api/learning/papers/isolated-paper'?{id:'isolated-paper',date:'2026-11-30',scope:'D',person_id:'fixture-person',mode:'daily',status:'pending',stats:{total:1,answered:0},
    questions:[{id:'isolated-question',type:'single',bank:'written',stem:'隔离答题题目',options:[{id:'A',text:'隔离选项'}]}]}:undefined;
  if(data!==undefined)return route.fulfill({json:{ok:true,data}});
  if(url.pathname.startsWith('/api/workspace-layouts/'))return route.fulfill({json:{ok:true,data:{revision:0,value:null}}});
  for(const fixture of [toolFixture,workspaceExtensionFixture,accountFixture,coreFixture,collabFixture]){
   const result=await fixture({url,method:'GET',body:{}});
   if(result)return route.fulfill({status:result.status||200,...(result.json?{json:result.json}:{contentType:result.contentType,body:result.body})});
  }
  return route.fulfill({status:503,json:{ok:false,error:'隔离预览未提供此数据'}});
 });
 const documents=[];
 page.on('request',request=>{if(request.isNavigationRequest()&&request.frame()===page.mainFrame())documents.push(request.url());});
 return documents;
}
const mounted=page=>page.waitForFunction(()=>{
 const main=document.querySelector('main.v2-main');
 return main&&!main.querySelector('.portal-loading-lines,.async-page-state')&&
   Array.from(main.children).some(element=>!element.matches('.v2-breadcrumb,.v2-alert,.v2-workbench-return,.v2-duty-tabs'));
},undefined,{timeout:15000});
try {
 const digestPath='/assets/workspace-v2/'+manifest.css[0];
 if(!measureOnly&&!mobileOnly){
 const mobile=await browser.newPage({viewport:{width:390,height:844},isMobile:true,hasTouch:true});
 const cardVisits=await fixture(mobile,{dailyCard:true});
 const card=entry('/learning?view=practice&date=2026-11-30&shift=夜#practice');
 let chunkReads=0, errorsShown=0;
 const claims=[];
 mobile.on('request',request=>{if(new URL(request.url()).pathname==='/api/learning/papers/claim')claims.push(request.postDataJSON());});
 await mobile.exposeFunction('recordLoadFailure',()=>{errorsShown++;});
 await mobile.addInitScript(()=>document.addEventListener('DOMContentLoaded',()=>{
  new MutationObserver(()=>{if(document.querySelector('.async-page-state.failed'))void window.recordLoadFailure();})
    .observe(document.body,{subtree:true,childList:true});
 }));
 await mobile.route('**/'+learning,route=>++chunkReads<=2?route.fulfill({status:chunkReads===1?502:503}):route.continue());
 const paperLoaded=mobile.waitForResponse(response=>new URL(response.url()).pathname==='/api/learning/papers/isolated-paper',{timeout:12000});
 await mobile.goto(card);
 await Promise.all([paperLoaded,mobile.locator('.learning-page .stem').filter({hasText:'隔离答题题目'}).waitFor({timeout:12000})]);
 assert.equal(chunkReads,3);
 assert.equal(cardVisits.length,3);
 assert.equal(errorsShown,0,'transient failures stay in the loading state');
 assertSameEntry(mobile.url(),card);
 assert.deepEqual(claims,[{scope:'D',person_id:'fixture-person',date:'2026-11-30',shift:'夜'}]);
 await mobile.close();

 const recovery=await browser.newPage();
 const visits=await fixture(recovery);
 let rejects=1, assetsManifestReads=0;
 recovery.on('request',request=>{if(new URL(request.url()).pathname.endsWith('/entry.json'))assetsManifestReads++;});
 await recovery.route('**'+digestPath,route=>rejects-- >0?route.fulfill({status:503}):route.continue());
 await recovery.goto(entry());
 await mounted(recovery);
 assert.equal(visits.length,2);
 assert(new URL(visits[1]).searchParams.has('__reload'));
 assert.equal(new URL(recovery.url()).searchParams.get('__page'),'/');
 assert.equal(assetsManifestReads,1,'首开使用内嵌清单，重开重新读取发布清单');
 await recovery.close();

 const failed=await browser.newPage();
 const stopped=await fixture(failed);
 await failed.route('**'+digestPath,route=>route.fulfill({status:503}));
 await failed.goto(entry());
 await failed.getByRole('button',{name:'刷新页面',exact:true}).waitFor();
 assert.equal(stopped.length,3,'持续失败最多自动重开两次');
 await failed.close();

 const pageFailure=await browser.newPage();
 const moduleVisits=await fixture(pageFailure);
 rejects=1;
 await pageFailure.route('**/'+eop,route=>rejects-- >0?route.fulfill({status:502}):route.continue());
 await pageFailure.goto(entry('/eop-scenarios'));
 await pageFailure.getByRole('heading',{name:'EOP 场景维护',exact:true}).waitFor();
 assert.equal(moduleVisits.length,2);
 await pageFailure.close();

 const withinApp=await browser.newPage();
 const routeVisits=await fixture(withinApp);
 rejects=1;
 await withinApp.route('**/'+eop,route=>rejects-- >0?route.fulfill({status:503}):route.continue());
 await withinApp.goto(entry());
 await mounted(withinApp);
 await withinApp.evaluate(()=>{
  const link=document.createElement('a');
  link.href='/eop-scenarios?scope=D';
  link.textContent='隔离 EOP 导航';
  document.querySelector('main').prepend(link);
 });
 await withinApp.getByRole('link',{name:'隔离 EOP 导航'}).click();
 await withinApp.getByRole('heading',{name:'EOP 场景维护',exact:true}).waitFor();
 assert.equal(routeVisits.length,2,'正常导航后的分包错误也能恢复');
 await withinApp.close();

 const inUse=await browser.newPage();
 const inUseVisits=await fixture(inUse);
 let broken=true;
 await inUse.route('**/'+eop,async route=>{
  if(!broken)return route.continue();
  await inUse.locator('main .portal-loading-lines').waitFor();
  await inUse.evaluate(()=>window.dispatchEvent(new Event('pointerdown')));
  return route.fulfill({status:502});
 });
 await inUse.goto(entry('/eop-scenarios'),{waitUntil:'domcontentloaded'});
 await inUse.getByText('页面加载失败',{exact:true}).waitFor();
 assert.equal(inUseVisits.length,1,'互动后保留当前页和手动重试');
 broken=false;
 await inUse.getByRole('button',{name:'重新加载',exact:true}).click();
 await inUse.getByRole('heading',{name:'EOP 场景维护',exact:true}).waitFor();
 assert.equal(inUseVisits.length,2);
 assert(new URL(inUseVisits[1]).searchParams.has('__reload'),'重试打开带新资源清单的文档');
 assert.equal(new URL(inUseVisits[1]).searchParams.get('__page'),'/eop-scenarios');
 await inUse.close();

 const stalled=await browser.newPage();
 const stalledVisits=await fixture(stalled);
 await stalled.addInitScript(()=>{
  const original=window.setTimeout;
  window.setTimeout=(callback,ms,...args)=>original(callback,ms===6000?700:ms,...args);
 });
 let releaseChunk;
 const chunkGate=new Promise(resolve=>releaseChunk=resolve);
 let firstChunk=true;
 await stalled.route('**/'+eop,async route=>{
  if(firstChunk){firstChunk=false;await chunkGate;}
  await route.continue().catch(()=>{});
 });
 try {
  await stalled.goto(entry('/eop-scenarios'),{waitUntil:'domcontentloaded'});
  await stalled.getByRole('heading',{name:'EOP 场景维护',exact:true}).waitFor({timeout:12000});
  assert.equal(stalledVisits.length,2,'没有回包的分包也能自动恢复');
 } finally {releaseChunk();await stalled.close();}

 const stalledReload=await browser.newPage();
 await fixture(stalledReload);
 await stalledReload.addInitScript(()=>{
  const original=window.setTimeout;
  window.setTimeout=(callback,ms,...args)=>original(callback,ms===1800?700:ms,...args);
 });
 let interrupted=false, validChunk=false;
 await stalledReload.route('**/'+eop,route=>validChunk?route.continue():route.fulfill({status:502}));
 await stalledReload.route('**/index.html?*',async route=>{
  const retry=new URL(route.request().url()).searchParams.has('__reload');
  if(retry&&!interrupted){
   interrupted=true;
   return route.fulfill({status:204});
  }
  return route.continue();
 });
 await stalledReload.goto(entry('/eop-scenarios'),{waitUntil:'domcontentloaded'});
 const retry=stalledReload.getByRole('button',{name:'重新加载',exact:true});
 await retry.waitFor({timeout:8000});
 assert(interrupted,'自动重载未能替换文档时恢复手动入口');
 validChunk=true;
 await retry.click();
 await stalledReload.getByRole('heading',{name:'EOP 场景维护',exact:true}).waitFor();
 await stalledReload.close();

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

 const legacyHtml=await readFile(path.join(dist,'index.html'),'utf8');
 const legacyEntry=legacyHtml.match(/<script type="module"[^>]*src="(\/assets\/index-[^"]+\.js)"/)?.[1];
 assert(legacyEntry);
 let legacyLearning,legacyRisk;
 for(const name of (await readdir(path.join(dist,'assets'))).filter(name=>/^c-.*\.js$/.test(name))){
  const code=await readFile(path.join(dist,'assets',name),'utf8');
  if(code.includes('__name:"LearningPage"'))legacyLearning=name;
  if(code.includes('__name:"RiskInspectionPage"'))legacyRisk=name;
 }
 assert(legacyLearning);
 const legacy=await browser.newPage({viewport:{width:390,height:844},isMobile:true,hasTouch:true});
 const legacyVisits=await fixture(legacy);
 let legacyEntryHits=0,legacyPageHits=0;
 await legacy.route('**'+legacyEntry,route=>++legacyEntryHits===1?route.fulfill({status:503}):route.fallback());
 await legacy.route('**/'+legacyLearning,route=>++legacyPageHits===1?route.fulfill({status:502}):route.fallback());
 await legacy.goto(origin+'/learning?frontend=legacy&view=practice&scope=D#daily',{waitUntil:'commit'});
 await legacy.locator('.learning-page').waitFor({timeout:20000});
 assert.equal(legacyVisits.length,3,'legacy shell and route failures share a bounded recovery budget');
 assertSameEntry(legacy.url(),origin+'/learning?frontend=legacy&view=practice&scope=D#daily');
 await legacy.close();

 for(const [chunk,target] of [
  [legacyRisk,origin+'/risk-inspections?frontend=legacy&scope=D#detail'],
  [routeAssets.get('RiskInspectionPage'),entry('/risk-inspections?scope=D#detail')],
 ]){
  assert(chunk,'risk inspection is a separately loadable function');
  const nested=await browser.newPage();
  const nestedErrors=[];
  nested.on('pageerror',error=>nestedErrors.push(error.message));
  const nestedVisits=await fixture(nested,{allTabs:true});
  let fail=true;
  await nested.context().route('**/'+chunk,route=>fail?route.fulfill({status:503}):route.fallback());
  await nested.goto(target);
  const open=nested.getByRole('link',{name:'在新标签页打开',exact:true});
  await open.waitFor({timeout:7000});
  await nested.evaluate(()=>{
   const input=document.createElement('input');input.id='isolated-draft';document.body.append(input);
  });
  await nested.locator('#isolated-draft').fill('保留原标签页填写');
  fail=false;
  const popup=nested.context().waitForEvent('page');
  await open.click();
  const recovered=await popup;
  await recovered.locator('.risk-page').waitFor({timeout:7000});
  assertSameEntry(recovered.url(),target);
  assert.equal(await nested.locator('#isolated-draft').inputValue(),'保留原标签页填写');
  assert.equal(nestedVisits.length,1,'a nested chunk failure and recovery never reload the original page');
  assert.deepEqual(nestedErrors,[],'the local component boundary contains the failed import');
  await nested.context().close();
 }

 const assistant=await browser.newPage({viewport:{width:390,height:844},isMobile:true,hasTouch:true});
 const assistantVisits=await fixture(assistant);
 const assistantAsset=routeAssets.get('LighthouseAssistant');
 assert(assistantAsset);
 rejects=1;
 await assistant.route('**/'+assistantAsset,route=>rejects-- >0?route.fulfill({status:503}):route.fallback());
 await assistant.goto(entry('/?view=assistant'),{waitUntil:'commit'});
 await assistant.locator('.ld-page-host .assistant-shell').waitFor({timeout:20000});
 assert.equal(assistantVisits.length,2);
 await assistant.close();

 const partialInspection=await browser.newPage({viewport:{width:390,height:844},isMobile:true,hasTouch:true});
 const inspectionVisits=await fixture(partialInspection);
 await partialInspection.route(/\/api\/daily-inspection(?:\?|$)/,route=>route.fulfill({json:{ok:true,data:{}}}));
 await partialInspection.goto(entry('/daily-inspection'));
 await partialInspection.getByText('巡检状态数据不完整，请刷新重试。',{exact:true}).waitFor();
 await partialInspection.getByRole('button',{name:'刷新状态',exact:true}).waitFor();
 assert.equal(inspectionVisits.length,1,'an incomplete business response leaves a usable form without reloading the document');
 await partialInspection.close();

 const partialZhihang=await browser.newPage({viewport:{width:390,height:844},isMobile:true,hasTouch:true});
 const zhihangVisits=await fixture(partialZhihang);
 await partialZhihang.route(/\/api\/zhihang-data(?:\?|$)/,route=>route.fulfill({json:{ok:true,data:{}}}));
 await partialZhihang.goto(entry('/zhihang-data'));
 await partialZhihang.getByText('智航概览数据不完整，请刷新重试。',{exact:true}).waitFor();
 assert.equal(zhihangVisits.length,1);
 await partialZhihang.close();
 }

 const timings=[],matrix={};
 if(!mobileOnly&&!recoveryOnly){
 const page=await browser.newPage({viewport:{width:1440,height:900}});
 await fixture(page);
 const missing=[];
 page.on('response',response=>{if(new URL(response.url()).pathname.startsWith('/assets/')&&!response.ok())missing.push(response.url());});
 const assetsRequested=new Set();
 const compressed=new Map();
 let firstBusinessMs=null, businessStart=0, readPaths=new Set(), unavailable=new Set();
 page.on('response',response=>{
  const path=new URL(response.url()).pathname;
  if(response.request().method()!=='GET'||!path.startsWith('/api/')||
    /^\/api\/(?:auth\/status|health|workspace-layouts(?:\/|$))/.test(path))return;
  if(response.ok()){
    readPaths.add(path);
    firstBusinessMs??=Math.round(performance.now()-businessStart);
  }else unavailable.add(path);
 });
 page.on('request',request=>{
  const url=new URL(request.url());
  if(url.pathname.startsWith('/assets/workspace-v2/')&&/\.(js|css)$/.test(url.pathname))assetsRequested.add(url.pathname);
 });
 for(const [id,route] of sites){
  assetsRequested.clear();
  const start=performance.now();
  businessStart=start;firstBusinessMs=null;readPaths=new Set();unavailable=new Set();
  await page.goto(entry(route),{waitUntil:'domcontentloaded'});
  await page.waitForLoadState('networkidle',{timeout:15000});
  await mounted(page);
  assert.equal(await page.getByText('没有找到此页面',{exact:true}).count(),0,id);
  assert.equal(await page.getByText('没有该功能权限',{exact:true}).count(),0,id);
  timings.push(performance.now()-start);
  let gzipBytes=0;
  for(const pathname of assetsRequested){
   if(!compressed.has(pathname))compressed.set(pathname,gzipSync(await readFile(path.join(dist,pathname.slice(1)))).length);
   gzipBytes+=compressed.get(pathname);
  }
  matrix[id]={requests:assetsRequested.size,gzipBytes,firstBusinessMs,businessReads:readPaths.size,unavailable:[...unavailable]};
 }
 assert.deepEqual(missing,[]);
 await page.close();
 }
 let recovered=0;
 if(mobileRecovery){
  const phone=await browser.newPage({viewport:{width:390,height:844},isMobile:true,hasTouch:true});
  const visits=await fixture(phone);
  const errors=[];
  phone.on('pageerror',error=>errors.push(error.message));
  phone.on('console',message=>{if(message.type()==='error'&&/^(TypeError|ReferenceError):/.test(message.text()))errors.push(message.text());});
  let inject=false;
  await phone.route('**'+digestPath,route=>{
   if(!inject)return route.fallback();
   inject=false;
   return route.fulfill({status:503});
  });
  for(const [id,route] of sites.filter(([id])=>!selectedPage||id===selectedPage)){
   visits.length=0;errors.length=0;inject=true;
   try {
    const retry=phone.waitForRequest(request=>request.isNavigationRequest()&&request.frame()===phone.mainFrame()&&
      /^1-/.test(new URL(request.url()).searchParams.get('__reload')||''));
    await Promise.all([retry,phone.goto(entry(route),{waitUntil:'commit'})]);
    await mounted(phone);
    if(id==='handover')await phone.locator('.handover-review').waitFor();
   } catch(error) {
    throw new Error(`${id} failed after ${visits.length} document visits (${phone.url()}): ${errors.join('; ')} ${(await phone.locator('body').innerText()).slice(-500)}`,{cause:error});
   }
   assert.equal(visits.length,2,id+' automatically recovers exactly once');
   assert.equal(await phone.getByText('没有找到此页面',{exact:true}).count(),0,id);
   assert.equal(await phone.getByText('没有该功能权限',{exact:true}).count(),0,id);
   assert.deepEqual(errors,[],id+' renders without a runtime error');
   recovered++;
  }
  await phone.close();
 }
 timings.sort((a,b)=>a-b);
 console.log(JSON.stringify({entrances:sites.length,mobileRecovered:recovered,shellCssGzip:shellCss,medianMs:Math.round(timings[Math.floor(timings.length/2)]),assets:matrix,
  startupRecovery:['答题链接连续 502/503 自动恢复且只领一次题','CSS 503 恢复','持续失败重试两次后停止',
    'EOP 分包 502 与加载超时恢复','重载未替换文档时可再次尝试','站内跳转 503 恢复','页面已交互时保留现场','认证 503 仅重读','离开工作台取消排班日程请求','双壳子组件失败时在新页恢复并保留旧页输入']}));
} finally {await browser.close();await server.close();}
