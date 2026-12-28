// Run with the port of scripts/responsive-audit-server.mjs. No live data.
import assert from 'node:assert/strict';
import { chromium } from 'playwright';

const port=process.argv[2];
assert.match(port,/^\d{1,5}$/);
const origin='http://127.0.0.1:'+port;
assert.equal((await (await fetch(origin+'/api/health',{redirect:'error'})).json()).instance_id,'responsive-isolated-preview');
const browser=await chromium.launch();
try {
  for(const legacy of [false,true]) {
    const page=await browser.newPage({viewport:{width:393,height:852},reducedMotion:'reduce',hasTouch:true});
    page.setDefaultTimeout(8000);
    await page.clock.install({time:new Date('2026-12-31T23:59:05+08:00')});
    const journal=[], errors=[];
    page.on('pageerror',error=>errors.push(error.message));
    let failure=0;
    await page.route('**/*',route=>{
      const req=route.request(), url=new URL(req.url());
      if(url.origin!==origin)return route.abort();
      const ok=data=>route.fulfill({json:{ok:true,data}});
      if(url.pathname==='/api/auth/status')return ok({logged_in:true,user:{
        open_id:'ou_schedule_fixture',name:'外部演示账号',role:'building',enabled:true,level:'L4',
        feishu_external:true,login_method:'feishu',modules:[],scope_rules:[]},scope_options:[]});
      if(url.pathname==='/api/personal-calendar'){
        assert.equal(req.method(),'GET');
        assert.equal(url.searchParams.get('view'),'shifts');
        const month=url.searchParams.get('month');
        journal.push(month);
        if(failure)return route.fulfill({status:failure,json:{ok:false,error:'隔离排班读取异常'}});
        const day=month==='2026-12'?'31':'01';
        return ok({month,status:'ready',days:{[month+'-'+day]:{D:{白:{teams:['甲班'],count:4},夜:{teams:['乙班'],count:3}}}}});
      }
      if(url.pathname.startsWith('/api/')) {
        if(url.pathname==='/api/health')return route.continue();
        if(req.method()!=='GET')assert.equal(url.pathname,'/api/usage/events');
        return ok({items:[]});
      }
      return route.continue();
    });
    await page.goto(origin+(legacy?'/?frontend=legacy':'/assets/workspace-v2/index.html?__page=/'));
    const calendar=page.getByRole('region',{name:'排班日历'});
    await calendar.getByText('甲班 · 4人',{exact:true}).waitFor();
    assert.deepEqual(journal,['2026-12']);
    for(const width of [360,393,820,1440]){
      await page.setViewportSize({width,height:900});
      assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1));
    }
    await page.clock.fastForward(60000);
    await calendar.getByRole('button',{name:'2027-01-01',pressed:true}).waitFor();
    await calendar.getByText('乙班 · 3人',{exact:true}).waitFor();
    assert.deepEqual(journal,['2026-12','2027-01']);
    const refresh=calendar.getByRole('button',{name:'刷新排班'});
    failure=503;
    await refresh.click();
    await calendar.getByText(/当前显示上次读取/).waitFor();
    assert.equal(await calendar.getByText('甲班 · 4人',{exact:true}).count(),1);
    failure=403;
    await refresh.click();
    await calendar.getByRole('alert').waitFor();
    assert.equal(await calendar.getByRole('table').count(),0);
    assert.deepEqual(errors,[]);
    await page.close();
    console.log('PASS',legacy?'legacy':'v2','external shifts, year rollover, four widths, offline state and revocation');
  }
} finally {await browser.close();}
