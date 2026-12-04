import assert from 'node:assert/strict';
import { readFile, readdir } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { build } from 'esbuild';
import { chromium } from 'playwright';
import { preview } from 'vite';

const root = fileURLToPath(new URL('..', import.meta.url));
const dist = resolve(process.env.CLIPFLOW_STARTUP_TEST_DIST || join(root, 'dist'));
const baseline = process.argv.includes('--baseline');
const entry = '/assets/workspace-v2/index.html';
const manifest = JSON.parse(await readFile(join(dist, 'assets/workspace-v2/entry.json'), 'utf8'));
const html = await readFile(join(dist, entry.slice(1)), 'utf8');
const baselineSource = process.env.CLIPFLOW_BASELINE_CLIENT_DIR;
const client = await build({entryPoints:[join(root,'src/workspace-v2/client.ts')],bundle:true,format:'esm',write:false,
  plugins:baselineSource ? [{name:'baseline-client',setup(build){
    build.onLoad({filter:/[\\/](?:workspace-v2|api)[\\/]client\.ts$/}, async ({path})=>({
      contents:await readFile(join(baselineSource,path.split(/[\\/]/).at(-2)+'.ts'),'utf8'),loader:'ts',
    }));
  }}] : [],
});
const server = await preview({root,configFile:false,logLevel:'error',build:{outDir:dist},preview:{host:'127.0.0.1',port:0}});
const origin = 'http://127.0.0.1:'+server.httpServer.address().port;
const browser = await chromium.launch();
const result = {};

async function isolatedPage(mobile = false) {
  const page = await browser.newPage(mobile ? { viewport:{width:390,height:844},isMobile:true,hasTouch:true } : {});
  await page.route('**/*', route => {
    const url = new URL(route.request().url());
    if (url.origin !== origin) return route.abort();
    if (url.pathname === '/api/auth/status') return route.fulfill({json:{ok:true,data:{logged_in:true,user:{
      open_id:'ou_isolated',name:'隔离验收',role:'admin',level:'L0',category:'manager',home_scope:'D',
      modules:['notice_timeline','eop_scenarios'],scopes:['D'],
    },scope_options:[{value:'D',label:'D楼'}],allowed_scopes:['D'],default_scope:'D'}}});
    if (url.pathname === '/api/health') return route.fulfill({json:{ok:true,service:'clipflow_backend'}});
    if (url.pathname.startsWith('/api/')) {
      assert(url.pathname === '/api/usage/events' || route.request().method() === 'GET', 'never write business records');
      return route.fulfill({json:{ok:true,data:{items:[],value:null,revision:0}}});
    }
    return route.continue();
  });
  return page;
}

try {
  const stale = await isolatedPage(true);
  let documents = 0, manifestReads = 0;
  await stale.route('**/index.html?*', route => {
    documents++;
    return route.fulfill({contentType:'text/html',body:html.replaceAll(manifest.entry,'app-v2-stale-test.js')});
  });
  await stale.route('**/app-v2-stale-test.js', route => route.fulfill({status:404}));
  await stale.route('**/entry.json', route => { manifestReads++; return route.continue(); });
  const target = origin+entry+'?__page=%2Feop-scenarios&scope=D#workflow';
  const start = performance.now();
  await stale.goto(target,{waitUntil:'commit'});
  if (baseline) {
    await stale.getByRole('button',{name:'重新加载',exact:true}).waitFor({timeout:7000});
    assert.equal(manifestReads,0);
    assert.equal(documents,3);
  } else {
    await stale.getByRole('heading',{name:'EOP 场景维护',exact:true}).waitFor({timeout:7000});
    assert.equal(manifestReads,1);
    assert.equal(documents,2);
    assert.equal(stale.url(),target);
  }
  result.staleBootstrap={documents,manifestReads,elapsedMs:Math.round(performance.now()-start),recovered:!baseline};
  await stale.close();

  if (!baseline) {
    const blocked = await isolatedPage(true);
    let entryHealthy = false, interrupted = false;
    await blocked.route('**/index.html?*', route => {
      if (new URL(route.request().url()).searchParams.has('__reload') && !interrupted) {
        interrupted = true;
        return route.fulfill({status:204});
      }
      return route.continue();
    });
    await blocked.route('**/'+manifest.entry,route=>entryHealthy ? route.continue() : route.fulfill({status:502}));
    const started=performance.now();
    await blocked.goto(target,{waitUntil:'commit'});
    const retry=blocked.getByRole('button',{name:'重新加载',exact:true});
    await retry.waitFor({timeout:4500});
    assert(interrupted);
    result.interruptedReload={manualRetryMs:Math.round(performance.now()-started)};
    entryHealthy=true;
    await retry.click();
    await blocked.getByRole('heading',{name:'EOP 场景维护',exact:true}).waitFor();
    assert.equal(blocked.url(),target);
    await blocked.close();
  }

  const timeline = await isolatedPage();
  const detailPath = '/api/notice-timeline/detail';
  const row = {record_id:'recIsolated',work_type:'event',title:'隔离事件原记录',building:'D楼',profession:'电气',status:'已结束',photo_count:0};
  await timeline.route('**/api/notice-timeline?*',route=>route.fulfill({json:{ok:true,data:{
    items:[row],total:1,page:1,page_size:20,scope_options:[],profession_options:[],types:[],warnings:[],
  }}}));
  await timeline.route('**'+detailPath+'?*',async route=>{
    await delay(65);
    await route.fulfill({json:{ok:true,data:{record:row,revision:'1',editable:false,warnings:[],deliveries:[],groups:[
      {key:'target',label:'隔离详情已读齐',fields:[{id:'field1',name:'实际开始时间',type:5,display:'2026-12-02 09:00',editable:false,affects:[],attachments:[]}]},
    ]}}});
  });
  await timeline.route('**/api/test-read-pressure/*',async route=>{
    const i = Number(new URL(route.request().url()).pathname.split('/').pop());
    await delay(i < 3 ? 550 : 1600);
    await route.fulfill({json:{ok:true,data:{}}}).catch(()=>{});
  });
  // Use the same compiled client instance as the page to fill its queue.
  const names = await readdir(join(dist,'assets/workspace-v2'));
  let clientPath, exportName;
  for (const name of names.filter(name=>name.endsWith('.js'))) {
    const code = await readFile(join(dist,'assets/workspace-v2',name),'utf8');
    const found = code.match(/function ([$\w]+)\([^)]*,\s*\{background:[^}]+queueTimeoutMs:[^}]+\}/);
    if (found) {
      const exports = code.match(/export\{([^}]+)\}/g)?.at(-1) || '';
      exportName = exports.slice(7,-1).split(',').map(token=>token.split(' as ')).find(([local])=>local===found[1])?.at(-1);
      if (exportName) {clientPath='/assets/workspace-v2/'+name;break;}
    }
  }
  assert(clientPath && exportName,'locate the shared V2 request function in the isolated build');
  await timeline.goto(origin+entry+'?__page=%2Fnotice-timeline&scope=D');
  const card = timeline.getByRole('button',{name:/隔离事件原记录/});
  await card.waitFor({timeout:6000}).catch(async error=>{throw new Error((await timeline.locator('main').innerText()).slice(0,900),{cause:error});});
  await timeline.evaluate(async ({clientPath, exportName})=>{
    const request = (await import(clientPath))[exportName];
    for(let i=0;i<6;i++) void request('/api/test-read-pressure/'+i).catch(()=>{});
  },{clientPath,exportName});
  const detailStart = performance.now();
  await card.click();
  await timeline.getByRole('heading',{name:'隔离详情已读齐'}).waitFor({timeout:8000});
  result.detail={elapsedMs:Math.round(performance.now()-detailStart)};
  assert(baseline ? result.detail.elapsedMs>=2000 : result.detail.elapsedMs<2000,JSON.stringify(result.detail));
  await timeline.close();

  const switching = await isolatedPage();
  await switching.route('**/shared-test-client.js',route=>route.fulfill({contentType:'text/javascript',body:client.outputFiles[0].text}));
  await switching.route('**/shared-test.html',route=>route.fulfill({contentType:'text/html',body:'<!doctype html><title>Isolated client</title>'}));
  await switching.route('**/api/test-previous/*',async route=>{
    await delay(2200);
    await route.fulfill({status:401,json:{ok:false,error:'旧会话已过期'}}).catch(()=>{});
  });
  await switching.route('**/api/auth/login?*',route=>route.fulfill({status:204}));
  await switching.route('**/api/test-current',route=>route.fulfill({json:{ok:true,data:{name:'新账号内容'}}}));
  await switching.goto(origin+'/shared-test.html');
  result.identity = await switching.evaluate(async () => {
    const {requestJson,setReadCacheIdentity,AUTH_EXPIRED_EVENT} = await import('/shared-test-client.js');
    let expired=0;
    addEventListener(AUTH_EXPIRED_EVENT,()=>expired++);
    setReadCacheIdentity('isolated-a');
    const previous = [0,1,2,3].map(i=>requestJson('/api/test-previous/'+i).catch(error=>error.name));
    setReadCacheIdentity('isolated-b');
    const started=performance.now();
    const data=await requestJson('/api/test-current').catch(error=>({name:error.name}));
    return {elapsedMs:Math.round(performance.now()-started),name:data.name,expired,previous:await Promise.all(previous)};
  });
  if (baseline) assert(result.identity.elapsedMs>=2000 && result.identity.expired>0,JSON.stringify(result.identity));
  else {
    assert.equal(result.identity.name,'新账号内容');
    assert.equal(result.identity.expired,0);
    assert.deepEqual(result.identity.previous,Array(4).fill('AbortError'));
    assert(result.identity.elapsedMs<1000,JSON.stringify(result.identity));
  }
  console.log(JSON.stringify(result,null,2));
} finally {
  await browser.close();
  await server.close();
}
