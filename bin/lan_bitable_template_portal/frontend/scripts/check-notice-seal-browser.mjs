import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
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
  <input type="hidden" name="scope" value="A"><input type="hidden" name="work_type" value="power">
  <input type="hidden" name="notice_type" value="上电通告"><input type="hidden" name="source_record_id" value="recSeal">
  <input type="checkbox" name="building_codes" value="A" checked><input type="checkbox" name="building_codes" value="B">
  <label>名称<input name="title" value="EA118_C01机房A楼隔离上电"></label><label>内容<textarea name="content">隔离原文填写</textarea></label>
  <button name="submit_action" value="start"></button></form>`;
const html = `<!doctype html><html lang="zh" class="workspace-v2" data-v2-theme="light" style="background:#f4f6fa"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>通告封网本地验收</title><div id="app" class="v2-workspace" style="padding:10px"></div><script type="module">
import { createApp, ref, h } from 'vue';
import { NMessageProvider,NDialogProvider } from 'naive-ui';
import UiTransition from '/src/components/UiTransition.vue';
import Desk from '/src/workspace-v2/NoticeWorkspace.vue';
import { pageContext } from '/src/workspace-v2/pageLayout.ts';
import '/src/global.css';import '/src/workspace-v2/workspace.css';import '/src/workspace-v2/softInterface.css';import '/src/workspace-v2/businessLayout.css';
const scope=ref('A');window.switchFixtureScope=value=>scope.value=value;
const inline=location.search.includes('inline');
createApp({setup(){return ()=>h(NMessageProvider,null,()=>h(NDialogProvider,null,()=>h(Desk,{
  scope:scope.value, scopes:${JSON.stringify(scopes)},user:{open_id:'fixture',modules:['power']},active:true,recordOnly:inline,
  url:'/workbench-lite?work_type=power&scope='+scope.value+(inline?'&record_id=recSeal':'')
})))}}).provide(pageContext,{scope,scopes:ref(['A','B']),module:ref('notices'),user:ref({open_id:'fixture',modules:['power']})}).component('UiTransition', UiTransition).mount('#app');</script></html>`;
const writes = [], reads=[];
let sealStatus='ready', windows=[], activeEvent=false;
const server = await createServer({root,configFile:false,server:{host:'127.0.0.1',port:0},
  optimizeDeps:{noDiscovery:true,include:['vue','naive-ui','lucide-vue-next']},plugins:[vue(),{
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
      if(url.pathname==='/api/workbench-actions'&&req.method==='POST'){
        const chunks=[];for await(const chunk of req)chunks.push(chunk);
        const submission=JSON.parse(Buffer.concat(chunks).toString());
        if(activeEvent&&submission.active_event_confirmation!=='event-choice-fixture'){
          res.statusCode=409;
          res.end(JSON.stringify({ok:false,error:'有事件正在处理中',error_code:'confirmation_required',
            details:{kind:'active_events',confirmation:'event-choice-fixture',events:['E楼 · 隔离事件｜发送时间：2026-12-04 16:12:30']}}));
          return;
        }
        writes.push(submission);
        data={job_id:'isolated-'+writes.length,initial_phase:'queued'};
      }
      if(url.pathname==='/api/personal-calendar'){
        reads.push(url.searchParams.get('scope'));
        data={day:'2026-12-04',seal_status:sealStatus,seal_windows:windows};
      }
      if(url.pathname==='/api/workbench/dingtalk-options')data={robots:[{id:'test-robot',name:'隔离钉钉群',types:[],scopes:[]}]};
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
  const page=await browser.newPage({viewport:{width:1440,height:900},timezoneId:'America/Los_Angeles',reducedMotion:'reduce'});
  const errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  await page.clock.setFixedTime(Date.parse('2026-12-04T17:05:00+08:00'));
  await page.goto(url);
  await page.locator('.notice-desk-head').waitFor();
  assert.equal(reads.length,0,'opening the list does not check seals');
  const fake=(title,start,end,scopes)=>({title,start:start+'+08:00',end:end+'+08:00',scopes});
  windows=[
    fake('双12大促活动封网','2026-12-04T08:00:00','2026-12-05T23:59:00',[]),
    fake('强管控','2026-12-04T16:00:00','2026-12-04T23:59:00',['A']),
    fake('B楼封网','2026-12-04T08:00:00','2026-12-04T23:59:00',['B']),
    fake('已结束','2026-12-04T08:00:00','2026-12-04T12:00:00',['A']),
  ];
  const seal=page.getByRole('dialog',{name:'封网发送确认',exact:true});
  const confirm=page.getByRole('button',{name:'确认发送开始',exact:true});
  async function prepare(){
    await page.goto(url);
    await page.evaluate(()=>sessionStorage.clear());
    await page.goto(url+'?inline');
    await page.getByRole('checkbox',{name:'隔离钉钉群'}).check();
    const read=page.waitForResponse(res=>new URL(res.url()).pathname==='/api/personal-calendar');
    await page.getByRole('button',{name:'预览并确认开始',exact:true}).click();
    await Promise.all([confirm.waitFor(),read]);
  }
  await prepare();
  assert.deepEqual(reads,['A'],'preview starts one read without requiring confirmation yet');
  assert.equal(await seal.count(),0);
  assert.equal(await page.getByLabel('封网提示').count(),0);
  await confirm.click();
  await seal.waitFor();
  assert.deepEqual(reads,['A'],'first confirmation reuses the recent preview read');
  assert.equal(await seal.locator('li').count(),2);
  assert.match(await seal.innerText(),/12月4日 08:00 至 12月5日 23:59/);
  assert.match(await seal.innerText(),/全园区/);
  assert.doesNotMatch(await seal.innerText(),/B楼封网|已结束/);
  assert.equal(writes.length,0);
  for(const width of [390,820,1440]){
    await page.setViewportSize({width,height:900});
    assert(await seal.evaluate(el=>el.scrollWidth<=el.clientWidth+1 && el.getBoundingClientRect().right<=innerWidth+1));
    await seal.evaluate(el=>Promise.all(el.parentElement.getAnimations({subtree:true}).map(animation=>animation.finished.catch(()=>{}))));
    await page.screenshot({path:path.join(output,'seal-confirm-'+width+'.png')});
  }
  await seal.getByRole('button',{name:'取消发送',exact:true}).click();
  await seal.waitFor({state:'hidden'});
  assert.equal(writes.length,0);
  assert.match(await page.getByLabel('待发送通告全文').innerText(),/隔离上电/);
  const checkedSend=page.waitForResponse(res=>res.url().endsWith('/api/workbench-actions'));
  await confirm.click();await seal.getByRole('button',{name:'确认发送',exact:true}).click();await checkedSend;
  assert.equal(writes.length,1);
  assert.deepEqual(reads,['A','A']);
  windows=[];
  await prepare();
  const noSealSend=page.waitForResponse(res=>res.url().endsWith('/api/workbench-actions'));
  await confirm.click();await noSealSend;
  assert.equal(await seal.count(),0);
  assert.equal(writes.length,2);
  sealStatus='stale';
  await prepare();await confirm.click();
  await seal.getByText(/封网信息暂未核实/).waitFor();
  await page.keyboard.press('Escape');await seal.waitFor({state:'hidden'});
  assert.equal(writes.length,2);
  sealStatus='ready';activeEvent=true;
  await prepare();await confirm.click();
  const event=page.getByRole('dialog',{name:'有已上传的事件正在处理中',exact:true});
  await event.getByText('E楼 · 隔离事件｜发送时间：2026-12-04 16:12:30',{exact:true}).waitFor();
  await event.getByText(/可能是演练，具体请到钉钉群查看/).waitFor();
  await page.setViewportSize({width:390,height:900});
  await event.evaluate(el=>Promise.all(el.parentElement.getAnimations({subtree:true}).map(animation=>animation.finished.catch(()=>{}))));
  assert(await event.evaluate(el=>el.scrollWidth<=el.clientWidth+1 && el.getBoundingClientRect().right<=innerWidth+1));
  await page.screenshot({path:path.join(output,'active-event-confirm-390.png')});
  await event.getByRole('button',{name:'暂等',exact:true}).click();
  await event.waitFor({state:'hidden'});
  assert.equal(writes.length,2);
  assert.match(await page.getByLabel('待发送通告全文').innerText(),/隔离上电/);
  await confirm.click();await event.waitFor();
  const confirmedEvent=page.waitForResponse(res=>res.url().endsWith('/api/workbench-actions')&&res.status()===200);
  await event.getByRole('button',{name:'继续发送',exact:true}).click();await confirmedEvent;
  assert.equal(writes.length,3);
  assert.deepEqual(errors,[]);
  console.log('PASS: seal and active event dialogs, draft retention, direct send with no seal, mobile/desktop bounds.');
} finally {await browser.close();await server.close();}
