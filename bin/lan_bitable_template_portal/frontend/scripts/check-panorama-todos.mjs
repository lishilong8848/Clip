// Run against responsive-audit-server.mjs with RESPONSIVE_TODO_FIXTURE only.
import assert from 'node:assert/strict';
import { chromium } from 'playwright';
import { mkdir,writeFile } from 'node:fs/promises';
import { join } from 'node:path';

const [port,out] = process.argv.slice(2);
assert(/^\d+$/.test(port) && out);
const origin='http://127.0.0.1:'+port;
const health=await (await fetch(origin+'/api/health',{redirect:'error'})).json();
assert.equal(health.instance_id,'responsive-isolated-preview');
await mkdir(out,{recursive:true});
const browser=await chromium.launch();
const checks=[];
const expanded=process.argv[4]==='expanded';
const total=expanded?12:4, each=expanded?6:2;
const cases=[
  ['desktop',1440,'manager','L1','ALL',total],
  ['phone',390,'engineer','L2','A',each],
  ['tablet',820,'supervisor','L3','A',each],
  ['staff',1280,'operator','L4','A',each],
  ['admin',1366,'administrator','L0','ALL',total],
  ['duty',1280,'duty','L4','A',0],
  ['off',1280,'manager','L1','ALL',1],
  ['impersonation',1280,'manager','L1','ALL',0],
];
try {
  for (const [name,width,category,level,scope,count] of cases) {
    const page=await browser.newPage({viewport:{width,height:width===820?1180:893},hasTouch:width<=820});
    const errors=[],requests=[];
    let mode='ready';
    const expires_at=Date.now()+300000;
    page.setDefaultTimeout(9000);
    page.on('pageerror',err=>errors.push(err.message));
    await page.addInitScript(()=>{
      window.open=(url,...options)=>{window.lastOpen=[url,...options];return null;};
    });
    await page.route('**/*',async route=>{
      const url=new URL(route.request().url());
      if(url.origin!==origin)return route.abort();
      if(url.pathname==='/api/auth/status'){
        const response=await route.fetch();
        const json=await response.json();
        assert.equal(json.data.user.open_id,'ou_Todo');
        Object.assign(json.data.user,{category,level,panorama_todos_enabled:name!=='off',impersonation:name==='impersonation'?{id:'fixture',active:true,expires_at,operator_name:'验收人员',target_name:'工作台验收'}:null});
        return route.fulfill({response,json});
      }
      if(url.pathname==='/api/personal-todos/panorama'){
        requests.push(url.searchParams.get('scope'));
        if(mode==='failed')return route.fulfill({status:503,json:{ok:false,error:'全景待办暂未核实'}});
        if(mode==='partial'||mode==='tomorrow'){
          const response=await route.fetch();
          const json=await response.json();
          if(mode==='partial'){
            json.data.items=json.data.items.filter(item=>item.kind!=='monthly_report');
            json.data.partial=true;
          }else{
            const next=new Date(Date.now()+32*3600000).toISOString().slice(0,10);
            json.data.items.find(item=>item.kind==='monthly_report').dueAt=next+'T23:59:59+08:00';
          }
          return route.fulfill({response,json});
        }
        if(mode==='done')return route.fulfill({json:{ok:true,data:{items:[],partial:false}}});
      }
      return route.continue();
    });
    const rows=page.locator('.desk-record-row');
    async function verify(n){
      await page.waitForFunction(n=>document.querySelectorAll('.desk-record-row').length===n
        && document.querySelector('.work-metric[data-metric=today] strong')?.textContent.trim()===String(n),n);
      assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1));
    }
    try{
      await page.goto(origin+'/assets/workspace-v2/index.html?__page=%2F&scope='+scope);
      await page.locator('.work-queue-drawer').waitFor({state:'attached'});
      await verify(count);
      if (count>1){
        assert((await rows.allInnerTexts()).join('').includes('提交初版'));
        assert((await rows.allInnerTexts()).join('').includes('个人签名'));
        assert(requests.includes(scope));
      }else assert.deepEqual(requests,[]);
      if(['desktop','phone','tablet'].includes(name))await page.screenshot({path:join(out,name+'.png')});
      if(['desktop','phone'].includes(name)){
        const select=page.getByLabel('工作台楼栋',{exact:true});
        if(scope==='ALL')await select.selectOption('A');
        await verify(each);
        if(expanded){
          const text=(await rows.allInnerTexts()).join('');
          for (const label of ['请假审批','加班','待确认','待审批','待签收'])assert(text.includes(label),label);
          await rows.filter({hasText:'请假审批'}).click();
          assert.deepEqual(await page.evaluate(()=>window.lastOpen),['https://applink.feishu.cn/client/bot/open?appId=cli_fixture012345','_blank','noopener,noreferrer']);
          await rows.filter({hasText:'CG-002'}).click();
          assert.equal(await page.evaluate(()=>window.lastOpen[0]),'https://www.sm.sjhl.online:3001/purchase-inventory-management');
        }
        await select.selectOption('B');
        await rows.filter({hasText:'核对冷源'}).waitFor();
        await verify(each);
        assert((await rows.allInnerTexts()).join('').includes('补卡申请'));
        if(expanded){
          const text=(await rows.allInnerTexts()).join('');
          for(const label of ['出库审批','待下单','待入库','加班'])assert(text.includes(label),label);
          assert(!text.includes('请假审批'));
        }
        await rows.filter({hasText:'核对冷源'}).click();
        assert.deepEqual(await page.evaluate(()=>window.lastOpen),['https://www.sm.sjhl.online:3001/meeting-management','_blank','noopener,noreferrer']);
        if (scope==='ALL'){
          await select.selectOption('ALL');
          await verify(total);
          const refresh=()=>page.evaluate(()=>document.dispatchEvent(new Event('visibilitychange')));
          mode='tomorrow';
          await refresh();
          await verify(total-1);
          assert(!(await rows.allInnerTexts()).join('').includes('提交初版'));
          await page.locator('.period-switch button').filter({hasText:'本月'}).click();
          const tomorrow=new Date(Date.now()+32*3600000).toISOString().slice(0,7);
          if(tomorrow===new Date(Date.now()+8*3600000).toISOString().slice(0,7)){
            await rows.filter({hasText:'提交初版'}).waitFor();
          }
          await page.locator('.period-switch button').filter({hasText:'今日'}).click();
          await verify(total-1);
          mode='partial';
          await refresh();
          await page.getByLabel('重新读取全景待办',{exact:true}).first().waitFor();
          await verify(total-1);
          assert((await rows.allInnerTexts()).join('').includes('核对冷源'));
          mode='failed';
          await refresh();
          await verify(1);
          assert((await rows.innerText()).includes('个人签名'));
          await page.getByLabel('重新读取全景待办',{exact:true}).first().waitFor();
          mode='ready';
          await page.getByLabel('重新读取全景待办',{exact:true}).first().click();
          await verify(total);
          mode='done';
          await Promise.all([page.waitForResponse(r=>r.url().includes('/api/personal-todos/panorama')),refresh()]);
          await verify(1);
          assert((await rows.innerText()).includes('个人签名'));
        }
      }
      assert.deepEqual(errors,[]);
      const result={name,width,scope,count,requests,errors};
      checks.push(result);
      console.log(result);
    }catch(error){
      console.log(name,requests,errors,(await page.locator('body').innerText()).slice(0,430));
      await page.screenshot({path:join(out,name+'-failed.png')});
      throw error;
    }finally{await page.close()}
  }
  await writeFile(join(out,'verified.json'),JSON.stringify(checks,null,2));
}finally{await browser.close()}
