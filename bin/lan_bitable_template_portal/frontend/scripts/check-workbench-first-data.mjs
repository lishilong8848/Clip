// Run against the same isolated Workspace V2 build and fixed-latency fixture before/after a change.
import assert from 'node:assert/strict';
import path from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { chromium } from 'playwright';
import { preview } from 'vite';

const dir=process.env.CLIPFLOW_WORKSPACE_BUILD_DIR;
assert(dir,'Set CLIPFLOW_WORKSPACE_BUILD_DIR to the isolated build directory');
const serve=outDir=>preview({configFile:false,base:'/assets/workspace-v2/',build:{outDir:path.resolve(outDir)},
  logLevel:'error',preview:{host:'127.0.0.1',port:0,proxy:{}}});
const host=await serve(dir);
const beforeDir=process.env.WORKBENCH_BASELINE_DIR;
const baseline=beforeDir ? await serve(beforeDir) : null;
const browser=await chromium.launch({headless:true});
const before=[], after=[], errors=[];
const verified=process.argv.includes('--verify');
const slowPrimary=process.argv.includes('--slow-primary');
const assetDelayMs=process.argv.includes('--delayed-assets')?80:0;
try {
  const sequence=Array.from({length:5},(_,i)=>!baseline?[host]:i%2?[host,baseline]:[baseline,host]).flat();
  for(const server of sequence){
    const origin='http://127.0.0.1:'+server.httpServer.address().port;
    const entry=origin+'/assets/workspace-v2/index.html?__page=/&scope=A';
    const runs=server===host?after:before;
    const page=await browser.newPage({timezoneId:'Asia/Shanghai',viewport:{width:1440,height:1000},serviceWorkers:'block'});
    page.on('pageerror',e=>errors.push(e.message));
    page.setDefaultTimeout(15000);
    let owner='fixture-one',level='L4',version=1,hold,holdFor,readStarted,finished=false;
    let waterUnavailable=false, repairDenied=false, partialAgenda=false;
    const waterFailures=new Map();
    const calls=[];
    await page.addInitScript(()=>{
      const RealDate=Date, fixed=RealDate.parse('2026-11-18T03:00:00Z');
      window.Date=class extends RealDate {
        constructor(...args){super(...(args.length?args:[fixed]));}
        static now(){return fixed;}
      };
      performance.setResourceTimingBufferSize(2000);
      const marks=window.firstData={};
      const sample=()=>{
        const now=performance.now();
        if(!marks.shell && document.querySelector('.work-metrics')){
          marks.shell=now;
          marks.initialCounts=[...document.querySelectorAll('.work-metric strong')].map(el=>el.textContent.trim());
        }
        if(!marks.task && [...document.querySelectorAll('.desk-record .record-title')].some(row=>
          ['待办-fixture-one-A','备用处理中事件'].some(title=>row.textContent.includes(title)))) marks.task=now;
        if(!marks.agenda && document.querySelector('.itinerary')?.innerText.includes('日程-fixture-one-A')) marks.agenda=now;
        if(!marks.roster && document.querySelector('.roster-module')?.innerText.includes('当班-fixture-one-A')) marks.roster=now;
        if(!marks.task||!marks.agenda||!marks.roster) requestAnimationFrame(sample);
      };
      requestAnimationFrame(sample);
    });
    await page.route('**/*',async route=>{
      const url=new URL(route.request().url()), ep=url.pathname, q=url.searchParams, scope=q.get('scope')||'A';
      if(url.origin!==origin)return route.abort();
      if(!ep.startsWith('/api/')){
        if(assetDelayMs && /\.(js|css)$/.test(ep))await delay(assetDelayMs);
        return route.continue();
      }
      const ok=data=>route.fulfill({json:{ok:true,data}});
      if(ep==='/api/auth/status')return ok({logged_in:true,user:{open_id:owner,name:owner,level,
        role:level==='L1'?'admin':'building',category:level==='L1'?'manager':'operator',home_scope:'A',enabled:true,
        modules:['maintenance','event','repair_management','learning','water']},
        scope_options:['A','B'].map(value=>({value,label:value+'楼'})),default_scope:'A'});
      if(ep==='/api/health')return route.fulfill({json:{ok:true,service:'clipflow_backend',instance_id:'fixture'}});
      if(ep==='/api/usage/events')return ok({accepted:true});
      if(ep==='/api/workbench/item-note/previews'&&route.request().method()==='POST')return ok({notes:[]});
      assert.equal(route.request().method(),'GET');
      const tag=owner+'-'+scope, snapshot=version, rejectWater=waterUnavailable;
      calls.push([ep,q.toString(),tag,snapshot]);
      await delay(180);
      if(slowPrimary&&ep==='/api/workbench'&&q.get('sections')==='ongoing'&&owner==='fixture-one')await delay(1500);
      if((ep==='/api/personal-calendar'||ep==='/api/workbench'&&q.get('sections')==='ongoing')&&hold&&tag===holdFor){
        readStarted();
        await hold;
      }
      if(ep==='/api/workbench'){
        const ongoing=[{work_type:'maintenance',active_item_id:tag,title:'待办-'+tag,building_codes:[scope],start_time:'2026-11-18 08:00',status:'开始'}];
        if(owner==='fixture-two'&&scope==='A'){
          const records=[{work_type:'maintenance',record_id:'far',title:'今日开始但尚未临期',building_codes:[scope],
            source_progress:'未开始',planned_start_time:'2026-11-18 08:00',planned_end_time:'2026-11-27 17:00'}];
          return ok({scope,source_snapshot_ready:true,records,ongoing:Array.from({length:10},(_,i)=>({...ongoing[0],
            title:i===3?'足够长的事项名称'.repeat(12):ongoing[0].title+i,active_item_id:tag+i,
            start_time:i===2?'2026-11-19 09:00':ongoing[0].start_time,
            deadline:['2026-11-17 18:00','2026-11-18 18:00','2026-11-19 18:00'][i]||''}))
            .slice(finished?1:0)});
        }
        return ok({scope,source_snapshot_ready:true,ongoing,records:[]});
      }
      if(ep==='/api/personal-calendar'){
        const common={month:q.get('month'),days:{},unavailable:[]};
        if(q.get('view')==='roster')return ok({...common,handover:{
          current:{verified:true,shift:'白',date:'2026-11-18',end:'2026-11-18T20:00:00+08:00',staff:[{scope,people:[{name:'当班-'+tag+'-'+snapshot}]}]},
          incoming:{verified:true,shift:'夜',date:'2026-11-18',staff:[]}}});
        if(partialAgenda)return ok({...common,unavailable:['专项排查'],seal_status:'ready'});
        return ok({...common,days:{'2026-11-18':{items:[{kind:'风险排查',title:'日程-'+tag+'-'+snapshot,start:'2026-11-18 06:00'}],staff:[]}}});
      }
      if(ep==='/api/learning/bootstrap')return ok({self_scope:'A',self_person:{id:owner},can_answer:true});
      if(ep==='/api/events/monthly')return ok({scope,month:q.get('month'),snapshot_exists:true,
        records:slowPrimary&&owner==='fixture-one'?[{id:'alternate',title:'备用处理中事件',status:'处理中',occurrence_time:'2026-11-18 09:00',level:'I2'}]:[]});
      if(ep==='/api/repair-management/status'){
        if(repairDenied)return route.fulfill({status:403,json:{ok:false,error:'隔离维修权限已收回'}});
        const records=(owner==='fixture-two'&&scope==='A'||owner==='fixture-three'&&scope==='B')?[{record_id:'old-repair',building:scope,
          title:'历史未闭环维修',workflow:'维修中',repair_start_time:'2026-10-08 08:00'}]:[];
        return ok({scope,total:records.length,records});
      }
      if(ep==='/api/capacity/water/records'){
        if(rejectWater){
          const partition=url.search;
          waterFailures.set(partition,(waterFailures.get(partition)||0)+1);
          return route.fulfill({status:503,json:{ok:false,error:'隔离水耗暂不可读'}});
        }
        return ok({records:[],total:0,snapshot:{exists:true}});
      }
      if(ep.startsWith('/api/workspace-layouts/'))return ok({revision:0,value:null});
      if(ep==='/api/learning/workbench-summary')return ok({summary:{已完成:1,逾期:0,待答:0,答题中:0,待核对:0,未到时:0},scopes:['A','B']});
      if(ep==='/api/personal-calendar/weather')return ok({warning_ready:true,alerts:[],guard_actions:[]});
      return ok({items:[],total:0,turns:[],scopes:{},tasks:[],scope});
    });
    await page.goto(entry);
    await page.waitForFunction(()=>window.firstData.task&&window.firstData.agenda&&window.firstData.roster).catch(async error=>{
      console.error(await page.evaluate(()=>({marks:window.firstData,text:document.body.innerText.slice(0,2000)})),calls,errors);
      throw error;
    });
    if(verified)assert.equal(await page.locator('[data-metric=today]').getAttribute('aria-pressed'),'true');
    await page.waitForFunction(()=>document.querySelector('.queue-panel')?.getAttribute('aria-busy')==='false');
    await page.waitForLoadState('networkidle');
    const result=await page.evaluate(()=>{
      const auth=performance.getEntriesByType('resource').find(r=>new URL(r.name).pathname==='/api/auth/status');
      const {initialCounts,...marks}=window.firstData;
      const timings=Object.fromEntries(Object.entries(marks).map(([key,val])=>[key,Math.round(val-auth.responseEnd)]));
      const scripts=performance.getEntriesByType('resource').filter(r=>new URL(r.name).pathname.endsWith('.js'));
      const entries=performance.getEntriesByType('resource');
      const ongoing=entries.find(r=>new URL(r.name).pathname==='/api/workbench'&&new URL(r.name).searchParams.get('sections')==='ongoing');
      const calendars=entries.filter(r=>new URL(r.name).pathname==='/api/personal-calendar');
      const concurrent=calendars.length===2&&calendars.every(r=>r.startTime<ongoing.responseEnd);
      const reads=entries.filter(r=>new URL(r.name).pathname.startsWith('/api/')&&!r.name.includes('/usage/events'));
      // Use the compiled Vite build: a source-only queue test cannot see import rewrites.
      const firstRelease=Math.min(ongoing.responseEnd,...calendars.map(r=>r.responseEnd));
      const independentSource=reads.some(r=>['/api/repair-management/status','/api/capacity/water/records']
        .includes(new URL(r.name).pathname)&&r.startTime<firstRelease);
      return {...timings,independentSource,navigationMs:marks,allReadsMs:Math.round(Math.max(...reads.map(r=>r.responseEnd))),
        lateReads:reads.filter(r=>r.responseEnd>1000).map(r=>[new URL(r.name).pathname,Math.round(r.responseEnd)]),
        initialCounts,concurrent,jsBytes:scripts.reduce((n,r)=>n+r.decodedBodySize,0),firstRequests:entries.filter(r=>r.startTime>auth.responseEnd && r.name.includes('/api/'))
        .sort((a,b)=>a.startTime-b.startTime).slice(0,10).map(r=>{
          const url=new URL(r.name);return [url.pathname,url.searchParams.get('sections')||url.searchParams.get('view')||'',Math.round(r.startTime-auth.responseEnd)];})};
    });
    result.bootstrap=calls.filter(([ep])=>ep==='/api/learning/bootstrap').length;
    runs.push(result);
    if(verified && server===host){
      assert.equal(result.initialCounts.length,5);
      assert(result.initialCounts.every(text=>/^\d+$/.test(text)),'first render has numeric loaded counts');
      assert.equal(result.bootstrap,1,'pending personal bootstrap is shared');
      assert(result.concurrent,'agenda and roster start before the first ongoing task returns');
      assert(result.independentSource,'workbench sources must not wait behind the three shared reads');
    }
    if(verified && server===host && runs.length===5){
      level='L1';owner='fixture-two';version++;
      await page.evaluate(()=>window.dispatchEvent(new Event('auth-account-changed')));
      await page.getByText('日程-fixture-two-A-2',{exact:true}).first().waitFor();
      await page.waitForFunction(()=>document.querySelector('[data-metric=repairs] strong')?.textContent==='1'
        && document.querySelector('[data-metric=today] strong')?.textContent==='11');
      const period=page.getByRole('region',{name:'工作状态'});
      // Ten ongoing notices and one open repair. The unstarted plan belongs to the calendar only.
      const totals={today:11,late:1,soon:1,running:11,repairs:1};
      for(const [key,count] of Object.entries(totals)){
        const metric=page.locator('[data-metric="'+key+'"]');
        assert.equal(Number(await metric.locator('strong').innerText()),count,key+' · '+await period.innerText());
        await metric.click();
        assert.equal(await metric.getAttribute('aria-pressed'),'true');
        assert.equal(await period.locator('.record-more').count(),0);
        assert.equal(await period.locator('.desk-record').count(),count,key+' detail');
        if(key==='today'){
          assert.equal(await period.getByText('今日开始但尚未临期',{exact:true}).count(),0);
          await page.locator('.itinerary').getByText('今日开始但尚未临期',{exact:true}).waitFor();
          await period.getByText('历史未闭环维修',{exact:true}).waitFor();
          await period.getByText('待办-fixture-two-A2',{exact:true}).waitFor();
          const longName=period.locator('.record-title > span').filter({hasText:'足够长的事项名称'});
          assert(await longName.evaluate(el=>el.scrollWidth>el.clientWidth&&getComputedStyle(el).textOverflow==='ellipsis'));
          assert.match(await longName.locator('xpath=ancestor::button').getAttribute('title'),/足够长的事项名称/);
        }
        if(key==='soon'){
          assert(await metric.isVisible());
          assert.equal(await period.locator('.desk-record').filter({hasText:'待办-fixture-two-A2'}).count(),0,'tomorrow is not due today');
        }
      }
      const category=period.locator('.overview-categories button').filter({hasText:'维修'});
      await category.click();
      await page.locator('[data-metric=today]').click();
      assert.equal(await page.locator('[data-metric=today] strong').innerText(),'11');
      assert.equal(await period.locator('.desk-record').count(),1);
      assert.equal(await category.getAttribute('aria-pressed'),'true','metric retains category');
      assert.equal(await period.getByRole('button',{name:'今日',exact:true}).getAttribute('aria-pressed'),'true');
      await category.click();
      finished=true;
      const refreshedCalendar=view=>page.waitForResponse(response=>{
        const url=new URL(response.url());
        return url.pathname==='/api/personal-calendar'&&url.searchParams.get('scope')==='A'
          && url.searchParams.get('view')===view;
      }).then(response=>response.finished());
      const confirmedA=Promise.all([refreshedCalendar('agenda'),refreshedCalendar('roster')]);
      await page.evaluate(()=>window.dispatchEvent(new Event('clipflow-business-changed')));
      await page.waitForFunction(()=>document.querySelector('[data-metric=today] strong')?.textContent==='10');
      assert.equal(await period.getByRole('group',{name:'工作状态筛选'}).count(),0);
      assert.equal(await page.locator('[data-metric=late] strong').innerText(),'0');
      // The business change invalidated all snapshots. Wait for A's confirmed refresh
      // before testing reuse; an aborted or still-pending A read is not reusable.
      await confirmedA;
      const select=page.getByRole('combobox',{name:'工作台楼栋'});
      await select.selectOption('B');
      await page.getByText('当班-fixture-two-B-2',{exact:true}).first().waitFor();
      await page.waitForFunction(()=>document.querySelector('[data-metric=today] strong')?.textContent==='1');
      let release;
      holdFor='fixture-two-A';
      const started=new Promise(resolve=>readStarted=resolve);
      hold=new Promise(resolve=>release=resolve);
      await select.selectOption('A');
      await Promise.race([started,delay(4000).then(()=>{throw new Error('A 楼读取未启动');})]);
      assert.equal(await page.locator('[data-metric=today] strong').innerText(),'10','restore verified A rows before response');
      await page.getByText('日程-fixture-two-A-2',{exact:true}).first().waitFor();
      await page.getByText('当班-fixture-two-A-2',{exact:true}).first().waitFor();
      await select.selectOption('B');release();hold=undefined;
      await page.getByText('日程-fixture-two-B-2',{exact:true}).first().waitFor();
      await page.getByText('当班-fixture-two-B-2',{exact:true}).first().waitFor();
      assert(!/fixture-one|日程-fixture-two-A|当班-fixture-two-A|待办-fixture-two-A/.test(await page.locator('.wb-home').textContent()));
      assert.equal(await page.locator('[data-metric=today] strong').innerText(),'1','late A responses cannot change B counts');
      version++;
      await page.evaluate(()=>window.dispatchEvent(new Event('clipflow-business-changed')));
      await page.getByText('日程-fixture-two-B-3',{exact:true}).first().waitFor();
      await page.getByText('当班-fixture-two-B-3',{exact:true}).first().waitFor();
      // Change identity while the old account has a calendar request outstanding.
      holdFor='fixture-two-B';
      const previousActorRead=new Promise(resolve=>readStarted=resolve);
      hold=new Promise(resolve=>release=resolve);
      await page.evaluate(()=>window.dispatchEvent(new Event('clipflow-business-changed')));
      await Promise.race([previousActorRead,delay(4000).then(()=>{throw new Error('旧账号刷新未启动');})]);
      owner='fixture-three';
      await page.evaluate(()=>window.dispatchEvent(new Event('auth-account-changed')));
      await page.getByText('日程-fixture-three-B-3',{exact:true}).first().waitFor();
      release();hold=undefined;
      await page.waitForLoadState('networkidle');
      assert(!(await page.locator('.wb-home').textContent()).includes('fixture-two'));
      waterUnavailable=true;
      partialAgenda=true;
      await page.evaluate(()=>window.dispatchEvent(new Event('clipflow-business-changed')));
      const failedWater=page.locator('button[aria-label="重试水耗待补"]');
      await failedWater.waitFor({state:'attached'});
      assert(waterFailures.size>0&&[...waterFailures.values()].every(count=>count===2),
        'each requested water partition retries once: '+JSON.stringify([...waterFailures]));
      assert.match(await page.locator('[data-metric=today]').getAttribute('title'),/部分数据待更新/);
      await page.getByText(/专项排查待更新.*显示上次核验结果/).first().waitFor({state:'attached'});
      await page.getByText('日程-fixture-three-B-3',{exact:true}).first().waitFor();
      await page.getByText('当班-fixture-three-B-3',{exact:true}).first().waitFor();
      waterUnavailable=false;
      partialAgenda=false;
      const retry=period.getByRole('button',{name:'重新读取水耗待补'});
      await retry.waitFor();
      if(slowPrimary){
        const drawer=page.locator('.work-queue-drawer');
        if(await drawer.getAttribute('open')===null)await drawer.locator(':scope > summary').click();
        await page.locator('.queue-health summary').click();
        await failedWater.click();
      }else await retry.click();
      await retry.waitFor({state:'detached'});
      await failedWater.waitFor({state:'detached'});
      await page.waitForFunction(()=>document.querySelector('[data-metric=repairs] strong')?.textContent==='1');
      repairDenied=true;
      await page.evaluate(()=>window.dispatchEvent(new Event('clipflow-business-changed')));
      await page.waitForFunction(()=>document.querySelector('[data-metric=repairs] strong')?.textContent==='0');
      assert(!(await page.locator('.wb-home').textContent()).includes('历史未闭环维修'));
    }
    await page.close();
  }
  assert.deepEqual(errors,[]);
  function report(runs){
    const median=k=>runs.map(r=>r[k]).sort((a,b)=>a-b)[2];
    return {runs,median:Object.fromEntries(['shell','task','agenda','roster','bootstrap','jsBytes'].map(k=>[k,median(k)]))};
  }
  console.log(JSON.stringify({delayMs:180,assetDelayMs,...(baseline?{before:report(before)}:{}),after:report(after)},null,2));
} finally {await browser.close();await host.close();await baseline?.close();}
