import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import { createServer } from 'vite';
import vue from '@vitejs/plugin-vue';
import { chromium } from 'playwright';

const root = fileURLToPath(new URL('..', import.meta.url));
const output = path.resolve(root, '../../../output/notice-seal-local/preview');
await mkdir(output, { recursive: true });
const scopes = ['A', 'B'].map(value => ({ value, label: value + '楼' }));
const fixture = `<form id="lite-notice-form" data-action="start">
  <input type="hidden" name="scope" value="A"><input type="hidden" name="work_type" value="change">
  <input type="hidden" name="notice_type" value="变更通告"><input type="hidden" name="source_record_id" value="recSeal">
  <input type="checkbox" name="building_codes" value="A" checked><input type="checkbox" name="building_codes" value="B">
  <label>名称<input name="title" value="EA118_C01机房A楼照明检查"></label><label>内容<textarea name="content">照明检查</textarea></label>
  <button name="submit_action" value="start"></button></form>`;
const html = `<!doctype html><html lang="zh" class="workspace-v2" data-v2-theme="light" style="background:#f4f6fa"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>通告封网本地验收</title><div id="app" class="v2-workspace" style="padding:10px"></div><script type="module">
import { createApp, ref, h } from 'vue';
import { NMessageProvider,NDialogProvider } from 'naive-ui';
import Desk from '/src/workspace-v2/NoticeWorkspace.vue';
import { pageContext } from '/src/workspace-v2/pageLayout.ts';
import '/src/global.css';import '/src/workspace-v2/workspace.css';import '/src/workspace-v2/softInterface.css';import '/src/workspace-v2/businessLayout.css';
const scope=ref('A');window.switchFixtureScope=value=>scope.value=value;
const inline=location.search.includes('inline');
createApp({setup(){return ()=>h(NMessageProvider,null,()=>h(NDialogProvider,null,()=>h(Desk,{
  scope:scope.value, scopes:${JSON.stringify(scopes)},user:{open_id:'fixture',modules:['change']},active:true,recordOnly:inline,
  url:'/workbench-lite?work_type=change&scope='+scope.value+(inline?'&record_id=recSeal':'')
})))}}).provide(pageContext,{scope,scopes:ref(['A','B']),module:ref('notices'),user:ref({open_id:'fixture',modules:['change']})}).mount('#app');</script></html>`;
const writes = [];
const server = await createServer({root,configFile:false,server:{host:'127.0.0.1',port:0},plugins:[vue(),{
  name:'isolated-seal-fixture',configureServer(server){
    server.middlewares.use(async (req,res,next)=>{
      const url=new URL(req.url,'http://localhost');
      if(url.pathname==='/notice-fixture'){
        res.setHeader('Content-Type','text/html; charset=utf-8');
        res.end(await server.transformIndexHtml(url.pathname,html));return;
      }
      if(!url.pathname.startsWith('/api/'))return next();
      res.setHeader('Content-Type','application/json');
      let data={};
      if(req.method!=='GET' && url.pathname!=='/api/usage/events'){writes.push(url.pathname);res.statusCode=405;}
      if(url.pathname==='/api/personal-calendar'){
        const day=new Date(Date.now()+28800000).toISOString().slice(0,10);
        data={day,seal_status:'ready',seal_windows:[{title:'变更封网',start:day+'T00:00:00+08:00',
          end:new Date(Date.parse(day+'T00:00:00+08:00')+86400000).toISOString(),scopes:['A']}]};
      }
      if(url.pathname==='/api/workbench/lite-detail')data={fragments:{detail:fixture}};
      if(url.pathname.startsWith('/api/workspace-layouts/'))data={value:null,revision:0};
      if(url.pathname==='/api/workbench')data={source_snapshot_ready:true,records:[],ongoing:[]};
      res.end(JSON.stringify({ok:true,data}));
    });
  }
}]});
await server.listen();
const url='http://127.0.0.1:'+server.httpServer.address().port+'/notice-fixture';
const browser=await chromium.launch();
try{
  const page=await browser.newPage({viewport:{width:1440,height:900},timezoneId:'America/Los_Angeles'});
  const errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  const start=Date.parse('2026-12-31T23:59:55+08:00');
  await page.clock.install({time:start});
  await page.clock.pauseAt(start+1000);
  let release, stale=false;
  const pending=new Promise(resolve=>{release=resolve;});
  let reads=0;
  await page.route('**/api/personal-calendar?*',async route=>{
    const request=new URL(route.request().url());
    if(++reads===1)await pending;
    const month=request.searchParams.get('month');
    const row=(title,a,b,scopes)=>({title,start:new Date(start+a).toISOString(),end:new Date(start+b).toISOString(),scopes});
    const windows=[row('A楼单独时段',0,20000,['A']),row('跨年时段',3000,7000,['B']),row('过期时段',-3000,1000,[]),row('未来时段',15000,18000,['B'])];
    await route.fulfill({json:{ok:true,data:{day:month==='2026-12'?'2026-12-31':'2027-01-01',seal_status:stale?'stale':'ready',seal_windows:windows}}});
  });
  const first=page.waitForRequest(r=>r.url().includes('/api/personal-calendar?'));
  await page.goto(url);await first;
  const second=page.waitForResponse(r=>r.url().includes('/api/personal-calendar?')&&new URL(r.url()).searchParams.get('scope')==='B');
  await page.evaluate(()=>window.switchFixtureScope('B'));await second;release();
  await page.clock.runFor(120);
  const banner=page.getByLabel('封网提示');
  assert.equal(await banner.count(),0);
  await page.clock.runFor(2000);
  await banner.getByText(/跨年时段/).waitFor();
  assert.match(await banner.innerText(),/B楼/);
  assert.doesNotMatch(await banner.innerText(),/A楼单独|过期|未来/);
  const january=page.waitForResponse(r=>r.url().includes('/api/personal-calendar?')&&r.url().includes('2027-01'));
  await page.clock.runFor(2000);await january;
  await banner.getByText(/跨年时段/).waitFor();
  await page.clock.runFor(2100);
  await banner.waitFor({state:'hidden'});
  stale=true;
  await page.evaluate(()=>window.switchFixtureScope('A'));
  await page.getByText(/封网信息暂未核实/).waitFor();
  assert.equal(await banner.locator('li').count(),0);
  stale=false;
  await banner.getByRole('button',{name:'重新核对'}).click();
  await banner.getByText(/A楼单独时段/).waitFor();
  await page.unroute('**/api/personal-calendar?*');
  const live=await browser.newPage({viewport:{width:1440,height:900}});
  live.on('pageerror',e=>errors.push(e.message));
  for(const view of ['home','inline']){
    await live.goto(url+(view==='inline'?'?inline':''));
    const active=live.getByLabel('封网提示');
    await active.getByText(/变更封网/).waitFor();
    if(view==='inline')assert(await active.evaluate(el=>el.nextElementSibling.matches('.desk-editor.is-inline-record')));
    for(const width of [390,820,1440]){
      await live.setViewportSize({width,height:900});
      assert(await active.evaluate(el=>el.scrollWidth<=el.clientWidth+1 && document.documentElement.scrollWidth<=innerWidth+1));
      await live.screenshot({path:path.join(output,view+'-'+width+'.png')});
    }
    if(process.argv.includes('--save-preview'))await writeFile(path.join(output,view+'.html'),await live.evaluate(()=>{
      const copy=document.documentElement.cloneNode(true);copy.querySelectorAll('script').forEach(script=>script.remove());
      return '<!doctype html>'+copy.outerHTML;
    }));
  }
  assert.deepEqual(writes,[]);assert.deepEqual(errors,[]);
  console.log('PASS late responses, exact boundaries, Beijing year rollover, stale/retry, home and embedded layouts');
}finally{await browser.close();await server.close();}

