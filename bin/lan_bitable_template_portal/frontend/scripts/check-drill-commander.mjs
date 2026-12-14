import assert from 'node:assert/strict';
import {resolve} from 'node:path';
import {preview} from 'vite';
import {chromium} from 'playwright';
import {auditUrl} from './responsive-audit-pages.mjs';

const dist=resolve(process.argv[2]||'dist');
const before=process.argv.includes('--before');
const server=await preview({configFile:false,build:{outDir:dist},preview:{host:'127.0.0.1',port:0},logLevel:'error'});
const origin='http://127.0.0.1:'+server.httpServer.address().port;
const browser=await chromium.launch();
const scopes=[{value:'B',label:'B楼'}];
const people=Array.from({length:602},(_,i)=>({record_id:'p'+i,employee_no:String(10000+i),
  source:'staff',name:i===601||i===120?'同名测试员':'测试人员'+i,building:i===601?'H楼':'B楼',has_signature:i!==599}));
people.push({record_id:'external:temp',source:'external',name:'跨楼临时人员',building:'C楼',has_signature:true});
const steps=[{row:10,location:'ECC',content:'测试步骤',duration_minutes:3,signature_slots:3}];
const drill={drill_id:'fixture',status:'published',year:2026,month:12,name:'B楼演练',assigned_scopes:['B'],configuration:{steps,mapping:{scenario:'A4'}}};
try{
  for(const version of ['legacy','v2']){
    const page=await browser.newPage({viewport:{width:1440,height:920}});
    page.setDefaultTimeout(5500);
    const errors=[];
    page.on('pageerror',error=>errors.push(error.message));
    let refreshes=0,saves=0;
    let execution={drill_id:'fixture',scope:'B',status:'draft',version:1,drill_date:'2026-12-06',first_start_time:'14:43',simulation_scenario:'模拟',
      commander:people[599],participants:[people[599],people[1],people.at(-1)],step_signers:{10:['p599','','external:temp']},steps};
    await page.route('**/*',async route=>{
      const req=route.request(),url=new URL(req.url()),path=url.pathname;
      if(url.origin!==origin)return route.abort();
      if(!path.startsWith('/api/'))return route.continue();
      const ok=data=>route.fulfill({json:{ok:true,data}});
      if(path==='/api/auth/status')return ok({logged_in:true,user:{open_id:'tester',role:'member',name:'测试值班员',modules:['drills'],home_scope:'B'},scope_options:scopes,default_scope:'B',allowed_scopes:['B']});
      if(path==='/api/health')return route.fulfill({json:{ok:true,service:'clipflow_backend',instance_id:'drill-commander-test'}});
      if(path==='/api/drills/bootstrap'){
        if(url.searchParams.get('refresh_people')==='1'){
          assert.equal(url.searchParams.get('scope'),'B');
          refreshes++;
        }
        return ok({scopes,people,drills:[drill],includes_execution:true});
      }
      if(path==='/api/signatures/management/refresh'){
        refreshes++;
        return ok({people:people.slice(0,50),total:people.length,page_size:50});
      }
      if(path==='/api/drills')return ok({items:[drill]});
      if(path.endsWith('/execution')){
        if(req.method()==='PUT'){
          saves++;
          const update=req.postDataJSON();
          assert.equal(update.expected_version,execution.version);
          execution={...execution,...update,version:execution.version+1};
        }
        return ok({drill,execution});
      }
      if(path.endsWith('/preview'))return ok({model:{rows:[['测试']]}});
      if(req.method()!=='GET'&&path!=='/api/usage/events')errors.push(req.method()+' '+path);
      return ok({});
    });
    await page.goto(auditUrl(origin,version,'/drill-management?scope=B&month=2026-12'));
    const commander=page.locator('#drill-commander');
    await commander.waitFor({state:'attached'});
    const rows=page.locator('.people-options label');
    assert.equal(await rows.count(),603);
    await page.locator('.scenario-field textarea').fill('刷新保留草稿');
    await page.getByRole('button',{name:/^刷新签名(目录)?$/}).click();
    await page.getByText(/签名状态已刷新/).first().waitFor();
    assert.equal(refreshes,1);
    assert.equal(await rows.count(),before?50:603);
    if(before){console.log(version,'reproduced 603 -> 50');await page.close();continue;}
    await page.locator('.people-filter-actions input, input[aria-label=搜索参演人员]').fill('跨楼临时人员');
    assert.equal(await rows.count(),1);
    const pick=async(query,expected)=>{
      const v2=version==='v2';
      const root=page.locator('.v2-single-select:has(#drill-commander)');
      await (v2?root.locator('.n-select'):commander).click();
      const search=v2?root.locator('input').first():page.locator('.vnet-select-search input');
      await search.fill(query);
      const option=page.locator(v2?'.n-base-select-option':'.vnet-select-option').filter({hasText:expected});
      await option.click();
    };
    const save=async()=>{
      const prev=saves;
      await page.getByRole('button',{name:'保存草稿',exact:true}).click();
      await page.getByText('演练草稿已保存',{exact:true}).waitFor();
      assert.equal(saves,prev+1);
    };
    await pick('10599','10599');
    await save();
    assert.deepEqual(execution.step_signers['10'],['p599','','external:temp']);
    assert.equal(execution.simulation_scenario,'刷新保留草稿');
    await pick('同名测试员','10601');
    await save();
    assert.equal(execution.commander.record_id,'p601');
    assert.deepEqual(execution.participants.map(p=>p.record_id),['p601','p1','external:temp']);
    assert.deepEqual(execution.step_signers['10'],['','','external:temp']);
    await page.reload();
    await commander.waitFor({state:'attached'});
    await page.locator('.selected-people, .drd-chosen').getByText(/同名测试员/).first().waitFor();
    assert.match(version==='v2'?await commander.inputValue():await commander.innerText(),/10601/);
    await pick('跨楼临时人员','跨楼临时人员');
    await save();
    assert.equal(execution.commander.record_id,'external:temp');
    assert.deepEqual(execution.participants.map(p=>p.record_id),['external:temp','p1']);
    assert.deepEqual(errors,[]);
    console.log(version,'PASS B楼 603 people, same name, external, refresh, 3 saves, reload, signer slots');
    await page.close();
  }
}finally{await browser.close();await new Promise(resolve=>server.httpServer.close(resolve));}
