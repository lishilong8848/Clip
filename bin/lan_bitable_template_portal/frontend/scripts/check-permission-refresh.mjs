// node scripts/check-permission-refresh.mjs <responsive-audit-server port>
import assert from 'node:assert/strict';
import {chromium} from 'playwright';
import {auditUrl} from './responsive-audit-pages.mjs';

const port=process.argv[2];
assert.match(port,/^\d{1,5}$/);
const origin='http://127.0.0.1:'+port;
assert.equal((await (await fetch(origin+'/api/health',{redirect:'error'})).json()).instance_id,'responsive-isolated-preview');
const browser=await chromium.launch();
try {
  for (const [login, width] of [['feishu',1440],['password',393]]) {
    const ctx=await browser.newContext({viewport:{width,height:890},hasTouch:width<600,reducedMotion:'reduce'});
    let user={open_id:'ou_permission_'+login,name:'隔离账号',login_method:login,role:'building',
      level:'L3',category:'supervisor',home_scope:'A',modules:['tool_management'],tool_management_enabled:true};
    let revision=0, reads=0, requests=[], errors=[],revokeOnRead=false;
    await ctx.route('**/*',async r=>{
      const u=new URL(r.request().url());
      if(u.origin!==origin)return r.abort();
      // The fixture's /workbench-lite normally serves the inner table, not the outer legacy shell.
      if(u.pathname==='/workbench-lite' && u.searchParams.get('frontend')==='legacy' && r.request().resourceType()==='document'){
        return r.fulfill({response:await ctx.request.get(origin+'/index.html',{maxRedirects:0})});
      }
      if(u.pathname==='/api/auth/status'){
        reads++;
        return r.fulfill({json:{ok:true,data:{logged_in:true,user,scope_options:[{label:'A楼',value:'A'}],default_scope:'A'}}});
      }
      if(u.pathname.startsWith('/api/'))requests.push({path:u.pathname,scope:u.searchParams.get('scope'),
        pageScope:new URL(r.request().headers().referer||origin).searchParams.get('scope')});
      if(revokeOnRead && u.pathname==='/api/learning/bootstrap'){
        revokeOnRead=false;
        user={...user,modules:[]};
        return r.fulfill({status:403,json:{ok:false,error_code:'module_access_denied',error:'模块访问已被撤销'}});
      }
      return r.continue();
    });
    const peer=await ctx.newPage();
    await peer.goto(origin+'/api/health');
    const page=await ctx.newPage();
    page.setDefaultTimeout(11000);
    page.on('pageerror',e=>errors.push(e.message.slice(0,140)));
    const go=(logical,version='v2')=>page.goto(auditUrl(origin,version,logical),{waitUntil:'domcontentloaded'});
    const denied=()=>page.getByText('没有该功能权限',{exact:true}).first().waitFor();
    const entry=id=>page.locator('.directory-link[data-nav-entry="'+id+'"]');
    const access=async(id,available)=>{
      await page.locator('.directory-link[data-nav-entry="'+id+'"]'+(available?':enabled':':disabled')).waitFor();
    };
    async function refresh(modules,extra={}){
      user={...user,modules,...extra};
      const before=reads;
      const checked=page.waitForResponse(r=>new URL(r.url()).pathname==='/api/auth/status');
      await peer.evaluate(n=>localStorage.setItem('lighthouse:account-grants-changed',n),String(++revision));
      await checked;
      assert.ok(reads>before);
    }
    await go('/?view=functions');
    await access('tool_management',true);
    await access('inventory_stocktake',false);
    await access('settings:permissions',false);
    await refresh(['inventory_stocktake_confirm','notice_time_edit']);
    await access('tool_management',false);
    await access('inventory_stocktake',false);
    await access('notice_timeline',false);
    await refresh(['inventory_stocktake_read','notice_timeline','notice_time_edit']);
    await access('inventory_stocktake',true);
    await access('notice_timeline',true);
    if(width>1000){
      await page.locator('.topnav-tab[data-group="resources"]').click();
      await page.locator('.topnav-links [data-nav-entry="tool_management"]:disabled').waitFor();
      await page.locator('.topnav-links [data-nav-entry="inventory_stocktake"]:enabled').click();
    }else await entry('inventory_stocktake').tap();
    await page.locator('.stocktake-page').waitFor();
    await refresh([]);
    await denied();
    assert.equal(await page.locator('.stocktake-page').count(),0);
    await refresh(['inventory_stocktake_manage']);
    await page.locator('.stocktake-page').waitFor();
    user={...user,modules:['learning']};
    revokeOnRead=true;
    await go('/learning?scope=A');
    await denied();
    assert.equal(revokeOnRead,false,'real 403 should refresh page permissions');
    user={...user,modules:['change']};
    await go('/workbench-lite?work_type=maintenance&scope=A');
    await denied();
    await go('/workbench-lite?scope=A');
    await page.locator('.desk-lane:visible .desk-records li').first().waitFor();
    requests=[];
    await go('/workbench-lite?scope=B&work_type=change');
    await denied();
    assert.deepEqual(requests.filter(r=>r.path==='/api/workbench' && (r.pageScope==='B'||r.scope==='B')),[]);
    user={...user,modules:['event','repair_management','change','maintenance','water']};
    await go('/?scope=A');
    const work=page.locator('.period-surface .period-entry');
    await work.first().waitFor();
    await work.first().click();
    await page.locator('.task-dialog').waitFor();
    await refresh([]);
    await page.locator('.task-dialog').waitFor({state:'detached'});
    await page.locator('.period-surface').waitFor();
    assert.equal(await work.count(),0);
    user={...user,modules:['knowledge','tool_management','accounts'],can_manage_accounts:false,
      tool_management_enabled:false};
    await go('/?view=functions');
    await access('knowledge',true);
    await access('settings:permissions',false);
    await access('tool_management',false);
    await refresh(['documents']);
    await access('documents',true);
    assert.equal(await entry('knowledge').count(),0);
    user={...user,modules:['backend_status','accounts'],role:'admin',level:'L1',can_manage_accounts:true};
    await go('/?view=functions');
    await access('settings:permissions',true);
    await access('settings:status',true);
    await access('settings:mop',false);
    await refresh(['accounts','backend_status','knowledge','tool_management'],{
      impersonation:{id:'fixture-only',active:true,operator_name:'模拟管理员',target_name:'隔离账号',expires_at:Math.floor(Date.now()/1000)+1200},tool_management_enabled:true
    });
    await access('settings:permissions',false);
    await access('settings:status',false);
    await access('knowledge',false);
    await access('tool_management',true);
    await go('/knowledge-base');
    await denied();
    user={...user,role:'building',level:'L4',impersonation:null,modules:['event']};
    await go('/?entry=pre_shift&scope=A','legacy');
    await denied();
    await go('/workbench-lite?scope=A&work_type=event','legacy');
    await page.locator('.workbench-frame-page.event-mode').waitFor();
    await refresh(['maintenance']);
    await denied();
    await refresh(['event']);
    await page.locator('.workbench-frame-page.event-mode').waitFor();
    assert.deepEqual(errors,[]);
    console.log('PASS',login,width,'grant changes',revision,'session reads',reads);
    await ctx.close();
  }
}finally{await browser.close()}
