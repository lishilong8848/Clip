// Usage: node scripts/check-loading-states.mjs <responsive-audit-server port> <output>
import {chromium} from 'playwright';
import assert from 'node:assert/strict';
import {mkdir,writeFile} from 'node:fs/promises';
import path from 'node:path';

const [port,out]=process.argv.slice(2);
assert.match(port,/^\d+$/);
const origin='http://127.0.0.1:'+port;
assert.equal((await(await fetch(origin+'/api/health',{redirect:'error'})).json()).instance_id,'responsive-isolated-preview');
const entry=origin+'/assets/workspace-v2/index.html?__page=%2F&view=functions&scope=A';
const manifest=await (await fetch(origin+'/assets/workspace-v2/entry.json')).json();
const browser=await chromium.launch();
const report=[];
const gate=()=>{let release;const wait=new Promise(resolve=>release=resolve);return {wait,release}};
await mkdir(out,{recursive:true});
try{
 for(const [width,height] of [[1440,900],[390,844],[320,640],[820,1050]]){
  const context=await browser.newContext({viewport:{width,height},hasTouch:width<1000,isMobile:width<600,reducedMotion:'reduce'});
  const page=await context.newPage();
  page.setDefaultTimeout(9000);
  let startup=gate(),auth,stop,broken=false,frameReads=0;
  const errors=[];
  page.on('pageerror',err=>errors.push(err.message.slice(0,100)));
  await page.route('**/*',async r=>{
    const u=new URL(r.request().url());
    if(u.origin!==origin)return r.abort();
    if(u.pathname.endsWith('/'+manifest.entry)){
      if(startup)await startup.wait;
      if(broken)return r.fulfill({status:503,body:'',contentType:'text/javascript'});
    }
    if(u.pathname==='/api/auth/status'&&auth)await auth.wait;
    if(u.searchParams.get('__reload')?.endsWith('-restart') && stop)await stop.wait;
    if(u.pathname==='/workbench-lite'){
      if(!u.searchParams.has('_assistant_frame'))return r.fulfill({response:await context.request.get(origin+'/index.html',{maxRedirects:0})});
      frameReads++;
      return r.fulfill({contentType:'text/html',body:frameReads===1?'<p>离线测试</p>':'<section class="workspace">已恢复通告</section>'});
    }
    return r.continue();
  });
  const shot=async (name,selector)=>{
    const target=page.locator(selector).first();
    await target.waitFor();
    const geom=await target.evaluate(el=>{
      const b=el.getBoundingClientRect();
      return {x:Math.round(b.left),y:Math.round(b.top),width:Math.round(b.width),height:Math.round(b.height),
        overflow:Math.max(0,document.documentElement.scrollWidth-innerWidth,el.scrollWidth-el.clientWidth)};
    });
    assert(geom.x>=-1&&geom.y>=-1&&geom.x+geom.width<=width+1&&geom.overflow<=1,JSON.stringify({name,geom}));
    report.push({width,name,...geom});
    await page.screenshot({path:path.join(out,name+'-'+width+'.png'),animations:'disabled'});
    return geom;
  };
  await page.goto(entry,{waitUntil:'commit'});
  await shot('start','.portal-entry-preview');
  startup.release();startup=null;
  await page.locator('.directory-link').first().waitFor();
  await context.setOffline(true);
  await shot('offline','#clipflow-connection-warning');
  await context.setOffline(false);
  await page.locator('#clipflow-connection-warning').waitFor({state:'detached'});
  await page.evaluate(()=>{const g=window.ClipFlowConnectionGuard;g.reachable('one');g.reachable('two');g.reachable('three')});
  assert.equal(await page.locator('#clipflow-connection-guard').count(),1);
  await shot('update','[data-view="main"]');
  await page.locator('[data-reload]').click();
  await shot('confirm','[data-view="confirm"]');
  await page.keyboard.press('Escape');
  await page.locator('[data-reload]').click();
  stop=gate();startup=gate();auth=gate();
  const prev=await page.evaluate(()=>{
    document.querySelector('[data-confirm]').click();
    const el=document.querySelector('#clipflow-connection-progress'),b=el.getBoundingClientRect();
    return {x:Math.round(b.left),y:Math.round(b.top),width:Math.round(b.width),height:Math.round(b.height),
      overflow:Math.max(0,document.documentElement.scrollWidth-innerWidth,el.scrollWidth-el.clientWidth)};
  });
  const nav=page.waitForEvent('framenavigated',{predicate:f=>f===page.mainFrame()});stop.release();await nav;
  const next=await shot('entry-refresh','#app .portal-refresh-progress');
  assert.deepEqual(next,prev);
  startup.release();
  await page.locator('#app[data-v-app]').waitFor({state:'attached'});
  assert.deepEqual(await shot('auth-refresh','#app .portal-refresh-progress'),prev);
  auth.release();auth=null;stop=null;startup=null;
  await page.locator('.directory-link').first().waitFor();
  assert.equal(page.url(),entry);
  broken=true;
  await page.goto(entry+'&__reload=2-999',{waitUntil:'commit'});
  await shot('failure','.portal-entry-error');
  broken=false;
  await page.locator('#entry-retry').click();
  await page.locator('.directory-link').first().waitFor();
  assert.equal(page.url(),entry);
  await page.goto(origin+'/workbench-lite?scope=A&work_type=maintenance&frontend=legacy',{waitUntil:'commit'});
  await shot('frame','.async-page-state.failed');
  const outer=await page.evaluate(()=>performance.timeOrigin);
  await page.getByRole('button',{name:'重新加载',exact:true}).click();
  await page.frameLocator('iframe').getByText('已恢复通告').waitFor();
  assert.equal(outer,await page.evaluate(()=>performance.timeOrigin));
  assert.equal(frameReads,2);
  assert.deepEqual(errors,[]);
  console.log('PASS',width,'restart, entry and auth geometry',prev,'isolated frame recovery');
  await context.close();
 }
}finally{
 await browser.close();
 await writeFile(path.join(out,'states.json'),JSON.stringify(report,null,2));
}
