import assert from 'node:assert/strict';
import { mkdir, mkdtemp, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';
import { createServer } from 'vite';

const root=fileURLToPath(new URL('..',import.meta.url));
const output=process.env.WORKBENCH_LEGACY_OUTPUT||await mkdtemp(path.join(tmpdir(),'workbench-legacy-maintenance-'));
await mkdir(output,{recursive:true});
const server=await createServer({root,configFile:path.join(root,'vite.config.ts'),cacheDir:path.join(output,'vite-cache'),
  logLevel:'error',server:{host:'127.0.0.1',port:0}});
await server.listen();
const origin='http://127.0.0.1:'+server.httpServer.address().port;
const browser=await chromium.launch();
try{
  const page=await browser.newPage({serviceWorkers:'block',viewport:{width:1440,height:1000}});
  page.setDefaultTimeout(8000);
  const errors=[],requests=[],checks=[];
  page.on('pageerror',e=>errors.push(e.message));
  const floors=['A','B','C','D','E','H','110'];
  let grants=['maintenance','engineer_mop'],revision=1,held;
  await page.route('**/*',async route=>{
    const req=route.request(),url=new URL(req.url());
    if(url.origin!==origin)return route.abort();
    if(!url.pathname.startsWith('/api/'))return route.continue();
    requests.push([req.method(),url.pathname,url.searchParams.get('scope')]);
    const ok=data=>route.fulfill({json:{ok:true,data}});
    if(req.method()!=='GET'&&url.pathname!=='/api/usage/events')throw Error('Unexpected write '+url.pathname);
    if(url.pathname==='/api/health')return route.fulfill({json:{ok:true,service:'clipflow_backend'}});
    if(url.pathname==='/api/auth/status')return ok({logged_in:true,user:{open_id:'legacy-home-'+grants.join('-'),name:'隔离用户',
      role:'building',category:'engineer',home_scope:'D',level:'L2',modules:grants},
      scope_options:floors.map(value=>({value,label:value==='110'?'110站':value+'楼'}))});
    if(url.pathname==='/api/scope-overview'){
      if(held)await held;
      const scopes={};
      for(const code of [...floors,'ALL']){
        const count=grants.includes('maintenance')?(code==='ALL'?floors.length:1):0;
        scopes[code]={maintenance_pending:count,maintenance_ongoing:count,ongoing_title_count:count+1,
          ongoing_titles:[{kind:'maintenance_mop',work_type:'engineer_mop',title:'旧维保单验收项'},
            ...(count?[{work_type:'maintenance',title:code+' 维保通告 '+revision}]:[])]};
      }
      return ok({scopes,source_snapshot_ready:true});
    }
    if(url.pathname==='/api/engineer/mop/bootstrap')return ok({notices:[],stats:{},scope:url.searchParams.get('scope')});
    return ok({items:[],links:[],records:[],available:false});
  });
  const home=page.locator('.home-dashboard'),card=page.locator('.module-maintenance');
  const go=suffix=>page.goto(origin+suffix+(suffix.includes('?')?'&':'?')+'frontend=legacy');
  const mopReads=()=>requests.filter(([,url])=>url.startsWith('/api/engineer/mop/'));
  async function verifyHome(version){
    await card.getByText('维保通告',{exact:true}).waitFor();
    await page.getByText('楼栋 7 · 进行中 7 · 待发起 7 · 事件 0',{exact:true}).waitFor();
    await page.locator('.broadcast-item').filter({hasText:'D 维保通告 '+version}).first().waitFor({state:'attached'});
    assert.equal(await page.getByText(/维护单管理|选择楼栋进入 MOP 填写|MOP 执行|旧维保单验收项/).count(),0);
    assert.deepEqual(await card.locator('.module-metrics b').allTextContents(),['7','7']);
  }
  await go('/');await verifyHome(1);checks.push('首页卡片、播报及合计只含授权通告');
  let release;
  held=new Promise(r=>{release=r;});
  revision++;
  await go('/?entry=maintenance_mop');await verifyHome(1);
  held=undefined;release();await verifyHome(2);
  checks.push('旧首页链接恢复首页，缓存及最新概览均隐藏维保单');
  await card.getByRole('button',{name:'进入维护管理',exact:true}).click();
  await page.getByRole('heading',{name:'选择楼栋进入维护管理',exact:true}).waitFor();
  for(const code of floors)await page.getByRole('button',{name:'进入维护管理：'+(code==='110'?'110站':code+'楼'),exact:true}).waitFor();
  const scopes=page.locator('.scope-card');
  await scopes.filter({hasText:'D楼'}).getByRole('button').click();
  await page.waitForURL(u=>u.pathname==='/workbench-lite'&&u.searchParams.get('work_type')==='maintenance'&&u.searchParams.get('scope')==='D');
  checks.push('各楼维保通告入口及 D 楼实际跳转');
  grants=['engineer_mop'];await go('/?entry=maintenance_mop');
  await page.getByRole('heading',{name:'业务模块',exact:true}).waitFor();
  assert.equal(await card.count(),0);assert.equal(mopReads().length,0);
  for(const scope of ['D','E','H']){
    const response=page.waitForResponse(r=>r.url().includes('/api/engineer/mop/bootstrap')&&new URL(r.url()).searchParams.get('scope')===scope);
    await go('/engineer/mop?scope='+scope);await response;
    await page.getByRole('navigation',{name:'维保单办理分区'}).waitFor();
  }
  checks.push('单独维保单授权不产生首页卡，独立模块 D/E/H 入口可用');
  grants=['maintenance'];const before=mopReads().length;
  await go('/engineer/mop?scope=D');await page.getByRole('heading',{name:'没有该功能权限'}).waitFor();
  assert.equal(mopReads().length,before);assert.deepEqual(errors,[]);
  checks.push('仅维保通告权限不能打开独立维保单');
  await writeFile(path.join(output,'legacy-maintenance-notices.json'),JSON.stringify({checks,floors,errors},null,2));
  console.log('PASS',checks.join('；'));
}catch(e){throw e;}finally{await browser.close();await server.close();}

