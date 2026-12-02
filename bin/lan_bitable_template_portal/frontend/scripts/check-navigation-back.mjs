import { chromium } from 'playwright';
import { spawn } from 'node:child_process';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';
import { createServer } from 'node:net';
import { once } from 'node:events';

const root=path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../../../..');
const reservation=createServer();
await new Promise(resolve=>reservation.listen(0,'127.0.0.1',resolve));
const port=reservation.address().port;
await new Promise(resolve=>reservation.close(resolve));
const base=`http://127.0.0.1:${port}`;
const workspaceEntry='/assets/workspace-v2/index.html';
function legacyUrl(target){
  const url=new URL(target,base);
  url.searchParams.set('frontend','legacy');
  return url.href;
}
const output=path.join(root,'output/playwright/navigation');
await fs.mkdir(output,{recursive:true});
const localPython=path.join(root,'bin/.venv',process.platform==='win32'?'Scripts/python.exe':'bin/python');
const python=process.env.PYTHON || await fs.access(localPython).then(()=>localPython,()=> 'python');
const server=spawn(python,[path.join(root,'bin/tools/cabinet_ui_fixture.py'),String(port)],{cwd:root,windowsHide:true,stdio:['ignore','pipe','pipe']});
let log=''; server.stdout.on('data',x=>log+=x); server.stderr.on('data',x=>log+=x);
let browser,page;
try {
  for(let i=0;i<60;i++){try{if((await fetch(base+'/api/health')).ok)break}catch{}if(i===59)throw Error(log);await new Promise(r=>setTimeout(r,250))}
  browser=await chromium.launch({headless:true});
  page=await browser.newPage({viewport:{width:1440,height:900}});
  page.setDefaultTimeout(8000);
  await page.route('**/*',route=>new URL(route.request().url()).origin===base?route.fallback():route.abort());
  await page.route(base+'/workbench-lite?**',async route=>{
    if(new URL(route.request().url()).searchParams.has('_assistant_frame'))return route.fallback();
    return route.fulfill({contentType:'text/html',body:await fs.readFile(path.join(root,'bin/lan_bitable_template_portal/frontend/dist/index.html'),'utf8')});
  });
  const errors=[];
  page.on('pageerror',error=>{errors.push(error.message);console.error('[NavigationPageError]',page.url(),error.stack);});
  page.on('console',message=>{if(['warning','error'].includes(message.type())&&message.text().includes('Teleport'))errors.push(message.text());});
  const goLegacy=target=>page.goto(legacyUrl(target));
  const waitLegacy=async target=>{
    const expected=new URL(legacyUrl(target));expected.searchParams.sort();
    await page.waitForURL(url=>{url.searchParams.sort();return url.href===expected.href;});
  };
  const waitWorkspace=(target,scope)=>page.waitForURL(url=>
    url.pathname===workspaceEntry&&url.searchParams.get('__page')===target&&
    (scope===undefined||url.searchParams.get('scope')===scope));
  const pushLegacy=target=>page.evaluate(url=>{history.pushState({},'',url);window.dispatchEvent(new Event('popstate'));},legacyUrl(target));

  // The unqualified entry now uses the V2 shell. Check its actual cabinet controls
  // before testing the classic header and back buttons through the legacy entry.
  await page.goto(base+'/cabinet-power');
  await waitWorkspace('/cabinet-power');
  const cabinet=page.locator('.cab-desk');
  await cabinet.getByRole('heading',{name:/^(?:园区|[A-E]楼)机柜工作台$/}).waitFor();
  const defaultCabinetTitle=await cabinet.getByRole('heading',{level:1}).innerText();
  await page.goto(base+'/cabinet-power?scope=E');
  await waitWorkspace('/cabinet-power','E');
  await cabinet.getByRole('heading',{name:'E楼机柜工作台',exact:true}).waitFor();
  await Promise.all([
    page.waitForResponse(response=>{
      const url=new URL(response.url());
      return response.ok()&&url.pathname==='/api/cabinet-power/batches'&&url.searchParams.get('scope')==='E'
        &&url.searchParams.get('page_size')==='20'&&url.searchParams.get('status')==='todo';
    }),
    cabinet.getByRole('button',{name:'查看待办',exact:true}).click(),
  ]);
  await waitWorkspace('/cabinet-power/batches','E');
  await page.getByRole('heading',{name:'用电待办',exact:true}).waitFor();
  await page.locator('.cabinet-batch-page').getByRole('button',{name:'返回',exact:true}).click();
  await waitWorkspace('/cabinet-power','E');
  await cabinet.getByRole('heading',{name:'E楼机柜工作台',exact:true}).waitFor();
  const overview=cabinet.getByRole('navigation',{name:'机柜楼栋切换'}).getByRole('button',{name:/楼栋总览|五楼总览/});
  await overview.click();
  await page.waitForURL(url=>url.pathname===workspaceEntry&&url.searchParams.get('__page')==='/cabinet-power'
    &&url.searchParams.get('view')==='overview'&&!url.searchParams.has('scope'));
  await cabinet.getByRole('heading',{name:'园区机柜工作台',exact:true}).waitFor();
  console.log(JSON.stringify({workspace:'cabinet',defaultCabinetTitle,batchReturnScope:'E',overview:true}));
  async function surface(){
    if(new URL(page.url()).pathname!=='/workbench-lite')return page;
    const element=page.locator('iframe[title="通告管理"]');
    await element.waitFor();
    return (await element.elementHandle()).contentFrame();
  }
  async function assertBack(label){
    const view=await surface();
    const back=view.locator('#page-back-slot .vnet-back-button');
    await back.waitFor({state:'visible'});
    assert.equal(await view.locator('.vnet-back-button:visible').count(),1,label);
    const rect=await back.boundingBox();
    const header=await view.locator('#page-navigation').boundingBox();
    const borderLeft=await view.locator('#page-navigation').evaluate(node=>node.clientLeft);
    assert.equal(Math.round(rect.x-header.x-borderLeft),24,label);
    assert(Math.abs(rect.y-header.y-header.height+14)<=2,`${label}: header boundary`);
    assert.equal(Math.round(rect.height),page.viewportSize().width<=920?44:40,label);
    assert(Number.parseFloat(await back.evaluate(node=>getComputedStyle(node).borderRadius))>=20,`${label}: rounded back button`);
    for(const child of await view.locator('#page-navigation > :not(#page-back-slot):not(.page-header-fade)').all()){
      const bounds=await child.boundingBox();
      if(bounds)assert(bounds.y+bounds.height<=rect.y||bounds.x>=rect.x+rect.width,`${label}: header content overlap`);
    }
    if(await view.evaluate(()=>window.scrollY===0)){
      const next=await view.locator('#page-navigation').evaluate(node=>node.nextElementSibling?.getBoundingClientRect().top);
      if(next!==undefined)assert(next>=rect.y+rect.height,`${label}: page content overlap`);
    }
    await view.evaluate(()=>window.scrollTo(0,document.body.scrollHeight));
    const [scrolled,scrolledHeader]=await back.evaluate(node=>[
      node.getBoundingClientRect().toJSON(),document.querySelector('#page-navigation').getBoundingClientRect().toJSON(),
    ]);
    assert(Math.abs(scrolled.y-scrolledHeader.y-scrolledHeader.height+14)<=2,`${label}: scroll boundary`);
    assert.equal(Math.round(scrolled.x-scrolledHeader.x-borderLeft),24,`${label}: scroll`);
    await view.evaluate(()=>window.scrollTo(0,0));
    return back;
  }
  async function assertOriginalHeader(label){
    const view=await surface();
    const [current,original]=await view.evaluate(()=>{
      const header=document.querySelector('#page-navigation');
      const slot=document.querySelector('#page-back-slot');
      const fade=header.querySelector('.page-header-fade');
      const sheet=[...document.styleSheets].find(item=>item.href?.endsWith('/assets/page-navigation.css'));
      const measure=()=>[header,...header.querySelectorAll('.brand, .brand-logo, .brand h1, .brand p, .topbar-actions, .top-actions, .user-chip, .scope-switch')].map(node=>{
        const rect=node.getBoundingClientRect(),style=getComputedStyle(node);
        return {x:rect.x,y:rect.y,width:rect.width,height:rect.height,display:style.display,
          fontSize:style.fontSize,padding:style.padding,gap:style.gap,background:style.background};
      });
      const current=measure();
      sheet.disabled=true;slot.style.display='none';if(fade)fade.style.display='none';
      const original=measure();
      sheet.disabled=false;slot.style.removeProperty('display');if(fade)fade.style.removeProperty('display');
      return [current,original];
    });
    assert.deepEqual(current,original,`${label}: original header layout`);
    const fade=view.locator('#page-navigation > .page-header-fade');
    assert.equal(await fade.count(),1,`${label}: gradient edge`);
    assert(await fade.evaluate(node=>{
      const style=getComputedStyle(node);
      return style.position==='absolute'&&style.height==='56px'&&style.pointerEvents==='none'&&style.backgroundImage.includes('linear-gradient');
    }),`${label}: non-interactive gradient`);
  }
  const targets=[
    ['/cabinet-power?scope=D','/cabinet-power'], ['/daily-tasks?scope=D','/'], ['/water-management?scope=D','/?entry=water'],
    ['/critical-guard?scope=D','/critical-guard'], ['/drill-management?scope=D','/drill-management'], ['/repair-management?scope=D','/'],
    ['/repair-status?scope=D','/repair-management?scope=D'], ['/engineer/mop?scope=D','/'], ['/?scope=D&mode=events','/'],
    ['/admin/history-memory','/'], ['/signature-management','/'],
    ['/cabinet-power/batches?scope=E&status=todo','/cabinet-power?scope=E'],
    ['/cabinet-power/batches?scope=E&mode=new&origin=cabinet','/cabinet-power?scope=E'],
  ];
  for(const [target,expected] of targets){
    await goLegacy('/cabinet-power');
    await page.getByRole('heading',{name:'机柜上下电',exact:true}).waitFor();
    await pushLegacy(target);
    const back=await assertBack(target);
    await assertOriginalHeader(target);
    await page.screenshot({path:path.join(output,`page-${targets.findIndex(item=>item[0]===target)}.png`)});
    await back.click();
    await waitLegacy(expected);
  }
  await goLegacy('/workbench-lite?scope=D&work_type=maintenance');
  await waitLegacy('/workbench-lite?scope=D&work_type=maintenance');
  await assertBack('workbench');
  await assertOriginalHeader('workbench');
  await page.screenshot({path:path.join(output,'workbench.png')});
  await (await surface()).locator('#lite-back-link').click();
  await waitLegacy('/?entry=maintenance');
  await goLegacy('/');
  await page.getByRole('button',{name:'进入维护管理',exact:true}).click();
  await page.getByRole('heading',{name:'选择楼栋进入维护管理',exact:true}).waitFor();
  await page.getByRole('button',{name:'进入维护管理：D楼',exact:true}).click();
  await (await surface()).locator('#lite-back-link').click();
  await waitLegacy('/?entry=maintenance');
  await page.getByRole('heading',{name:'选择楼栋进入维护管理',exact:true}).waitFor();
  await page.locator('.vnet-back-button').click();
  await waitLegacy('/');
  await page.getByRole('button',{name:'进入容量管理',exact:true}).click();
  await page.getByRole('heading',{name:'选择容量管理模板',exact:true}).waitFor();
  await page.getByRole('button',{name:'选择水耗管理',exact:true}).click();
  await page.getByRole('heading',{name:'选择楼栋进入水耗管理',exact:true}).waitFor();
  await page.locator('.vnet-back-button').click();
  await waitLegacy('/?entry=capacity');
  await page.getByRole('button',{name:'选择机柜管理',exact:true}).click();
  await page.getByRole('heading',{name:'机柜上下电',exact:true}).waitFor();
  await page.locator('.vnet-back-button').click();
  await waitLegacy('/?entry=capacity');
  await goLegacy('/workbench-lite?scope=D&work_type=maintenance');
  await goLegacy('/workbench-lite?scope=D&work_type=change');
  await (await surface()).locator('#lite-back-link').click();
  await waitLegacy('/?entry=change');
  const entryPages={
    maintenance:'选择楼栋进入维护管理', maintenance_mop:'选择楼栋进入 MOP 填写',
    change:'选择楼栋进入变更管理', repair:'选择楼栋进入检修通告管理',
    repair_management:'选择楼栋进入检修单管理', capacity:'选择容量管理模板', water:'选择楼栋进入水耗管理',
    tools:'选择其它功能入口', special:'专项任务', risk:'选择风险管理业务', risk_inspection:'选择楼栋进入专项排查', daily:'选择楼栋查看每日任务',
    power:'选择楼栋进入上/下电通告', polling:'选择楼栋进入设备轮巡',
    adjust:'选择楼栋进入设备调整', handover:'选择楼栋打开交接班审核页',
  };
  for(const [entry,title] of Object.entries(entryPages)){
    await goLegacy('/?entry='+entry);
    await page.getByRole('heading',{name:title,exact:true}).waitFor();
    await assertBack(entry);
  }
  await goLegacy('/?entry=risk_inspection');
  await page.getByRole('heading',{name:'选择楼栋进入专项排查',exact:true}).waitFor();
  await (await assertBack('risk inspection returns to special tasks')).click();
  await waitLegacy('/?entry=special');
  await page.getByRole('heading',{name:'专项任务',exact:true}).waitFor();
  await (await assertBack('special tasks return home')).click();
  await waitLegacy('/');
  await page.locator('.module-special').waitFor();
  await goLegacy('/repair-management?scope=D');
  for(let i=0;i<3;i++){
    await assertBack('repair management cached');
    await page.getByRole('button',{name:'检修状态',exact:true}).click();
    await waitLegacy('/repair-status?scope=D');
    await (await assertBack('repair status cached')).click();
    await waitLegacy('/repair-management?scope=D');
  }
  for(const width of [1920,1280,1024,390]){
    await page.setViewportSize({width,height:900});
    await goLegacy('/cabinet-power/batches?scope=E&status=todo');
    await assertBack(`viewport ${width}`);
    assert(await page.locator('#page-navigation').evaluate(node=>node.scrollWidth<=node.clientWidth+1));
    await page.screenshot({path:path.join(output,`viewport-${width}.png`)});
  }
  await page.setViewportSize({width:1440,height:900});
  await page.route('**/api/cabinet-power/batches?*',route=>route.fulfill({json:{ok:true,data:{
    items:Array.from({length:20},(_,index)=>({batch_id:`scroll-${index}`,title:`滚动检查批次${index+1}`,
      scopes:['E'],source:'manual',status:'pending',is_todo:true,stats:{total:1,confirmable:1}})),
    total:20,page:1,page_size:20,
  }}}));
  for(const width of [1440,1024,390]){
    await page.setViewportSize({width,height:700});
    await goLegacy('/cabinet-power/batches?scope=E&status=todo');
    await page.getByText('滚动检查批次20',{exact:true}).waitFor();
    await page.evaluate(()=>window.scrollTo(0,400));
    await page.waitForFunction(()=>window.scrollY>200);
    await assertBack(`long-page ${width}`);
  }
  await page.unroute('**/api/cabinet-power/batches?*');
  await page.route('**/api/auth/status*',route=>route.fulfill({json:{ok:true,data:{logged_in:true,
    user:{name:'南通基地设施运行管理超长测试账户名称',open_id:'fixture-user',role:'admin',is_admin:true,modules:['event']},
    scope_options:['A','B','C','D','E'].map(value=>({value,label:value+'楼'})),
  }}}));
  for(const width of [1440,1024,921,390]){
    await page.setViewportSize({width,height:800});
    await goLegacy('/?scope=D&mode=events');
    await page.locator('#page-navigation .scope-switch').waitFor();
    assert.equal(await page.locator('#page-navigation .user-chip').innerText(),'南通基地设施运行管理超长测试账户名称');
    await assertBack(`full toolbar ${width}`);
    assert(await page.locator('#page-navigation').evaluate(node=>node.scrollWidth<=node.clientWidth+1));
    const logo=page.locator('#page-navigation .brand-logo');
    if(await logo.isVisible()){
      const bounds=await logo.boundingBox(),actions=await page.locator('#page-navigation .topbar-actions').boundingBox();
      assert(bounds.y+bounds.height<=actions.y||bounds.x+bounds.width<=actions.x,`header overlap ${width}`);
    }
    await assertOriginalHeader(`full toolbar ${width}`);
    await page.screenshot({path:path.join(output,`toolbar-${width}.png`)});
  }
  await page.unroute('**/api/auth/status*');
  await page.setViewportSize({width:1440,height:900});
  for(const route of ['/signature?record_id=fixture','/drill-management/print?scope=D','/daily-tasks/morning-meeting/print?scope=D']){
    await goLegacy('/repair-management?scope=D');
    await assertBack('before standalone page');
    await pushLegacy(route);
    await page.locator('#page-navigation').waitFor({state:'hidden'});
    await pushLegacy('/repair-management?scope=D');
    await assertBack('after standalone page');
  }
  await page.route('**/api/engineer/mop/bootstrap?*',route=>route.fulfill({json:{ok:true,data:{
    notices:[{notice_key:'nav-notice',title:'导航测试维保',scope:'E',building:'E楼',source_record_id:'fixture-notice'}],
    mop_candidates:[{record_id:'fixture-mop',title:'导航测试MOP',attachments:[{file_token:'fixture-file',name:'test.xlsx'}]}],
  }}}));
  await page.route('**/api/engineer/mop/bind',route=>route.fulfill({json:{ok:true,data:{binding:{mop_record_id:'fixture-mop',mop_attachment_token:'fixture-file'}}}}));
  await page.route('**/api/engineer/mop/preview?*',route=>route.fulfill({json:{ok:true,data:{
    local_file:{path:'fixture.xlsx'},sheets:[{name:'导航测试表',is_cover:true,row_count:0,column_count:0,rows:[]}],
  }}}));
  await goLegacy('/engineer/mop?scope=E');
  await page.getByRole('button',{name:'打开填写',exact:true}).click();
  await page.locator('.preview-head').waitFor();
  await (await assertBack('MOP preview')).click();
  await page.locator('.preview-head').waitFor({state:'hidden'});
  assert.equal(new URL(page.url()).pathname,'/engineer/mop','preview back must not leave the MOP page');
  await assertBack('MOP binding');
  await goLegacy('/');
  await page.getByRole('button',{name:'申请楼栋权限',exact:true}).click();
  await (await assertBack('permission request')).click();
  await page.getByRole('button',{name:'进入维护管理',exact:true}).waitFor();
  assert.equal(await page.locator('.vnet-back-button:visible').count(),0);
  await page.route('**/api/polling-work-orders/session?*',route=>route.fulfill({json:{ok:true,data:{
    version:1,current_run_index:1,work_type:'maintenance',role_label:'操作人',assigned_person:{name:'测试'},
    title:'工单返回测试',sop_name:'测试步骤',work_orders:[{run_index:1,label:'第一轮'}],steps:[],can_release_selection:false,
  }}}));
  await page.goto(base+'/polling-work-order/steps?token=fixture&run_index=1');
  await page.getByRole('heading',{name:'工单返回测试',exact:true}).waitFor();
  await (await assertBack('work order')).click();
  await page.waitForURL(base+'/polling-work-order?token=fixture');
  await goLegacy('/');
  await page.getByRole('button',{name:'进入维护管理',exact:true}).waitFor();
  assert.equal(await page.locator('.vnet-back-button:visible').count(),0,'home has no back button');
  assert.deepEqual(errors,[]);
  for(const file of ['bin/lan_bitable_template_portal/server.py','bin/clipflow_backend/main.py']){
    const source=await fs.readFile(path.join(root,file),'utf8');
    assert(!source.includes('history.back()'),file);
  }
  console.log(JSON.stringify({ok:true,pages:targets.length+1,errorPages:2,restoredEntryPages:Object.keys(entryPages).length}));
} catch(error) {
  if(page&&!page.isClosed())await page.screenshot({path:path.join(output,'failure.png')});
  if(page&&!page.isClosed())console.error('[NavigationState]',page.url(),(await page.locator('body').innerText({timeout:2000}).catch(()=> '')).slice(0,800));
  console.error(log.slice(-1600));throw error;
} finally {
  await browser?.close();
  if(server.exitCode===null){const exited=once(server,'exit');server.kill();await exited;}
}
