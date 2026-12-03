import assert from 'node:assert/strict';
import {spawnSync} from 'node:child_process';
import {mkdtemp,rm} from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {chromium} from 'playwright';
import {preview} from 'vite';

// Run against an isolated V2 build. Both UIs receive the actual Python match and form fragment.
const root=fileURLToPath(new URL('..',import.meta.url)),repo=path.resolve(root,'../../..');
if(!process.env.CLIPFLOW_WORKSPACE_BUILD_DIR)throw Error('Specify the isolated V2 build in CLIPFLOW_WORKSPACE_BUILD_DIR.');
const scratch=await mkdtemp(path.join(os.tmpdir(),'notice-plan-binding-'));
const result=spawnSync(process.env.PYTHON||'python',['-B','-c',`
import sys,json
from datetime import date,timedelta
sys.path.insert(0,'bin')
from test_planned_notices import PlannedNativeTests,binding_match
from test_lighthouse_notice_command_regression import VALID_STARTS
from lan_bitable_template_portal.workbench_lite import render_workbench_lite,extract_workbench_lite_fragments
t=PlannedNativeTests();t.setUp()
cases={}
try:
    for case in ('optional','exact-title','cycle-only','required','empty'):
        title='EA118机房C楼HVDC均充维护通告'
        if case!='cycle-only':
            title+='（计划内）' if case=='required' else '（非计划性）'
        cycle='每月' if case in ('required','exact-title') else '非计划性'
        draft={**VALID_STARTS['maintenance'],'scope':'C','building_codes':['C'],'building':'C楼',
               'title':title,'location':'C楼机房','maintenance_cycle':cycle,'specialty':'电气'}
        t.records=[] if case=='empty' else [{'record_id':'recCurrent','work_type':'maintenance',
            'display_fields':{'楼栋':'C楼','维护总项':'HVDC均充维护通告（非计划性）' if case=='exact-title' else 'HVDC均充维护',
                              '维护周期':'每月','维护实施状态':'未开始','计划维护月份':t.month}}]
        match=binding_match(t.service,{**draft,'work_type':'maintenance'})
        html=render_workbench_lite(payload={'records':[],'ongoing':[]},session={'role':'building','allowed_modules':['maintenance']},
            scope='C',month=t.month,work_type='maintenance',manual=True,parsed_draft=draft)
        cases[case]={'html':html,'detail':extract_workbench_lite_fragments(html)['detail'],'match':match,'title':title,
                     'work':'maintenance','label':'维保通告','month':t.month}
        if case=='optional':
            planned=render_workbench_lite(payload={'records':t.records,'ongoing':[]},record_id='recCurrent',
                session={'role':'building','allowed_modules':['maintenance']},scope='C',month=t.month,work_type='maintenance')
            cases[case]['plannedDetail']=extract_workbench_lite_fragments(planned)['detail']
    today=date.today()
    previous=today.replace(day=1)-timedelta(days=1)
    title='EA118机房C楼柴发空载测试'
    draft={**VALID_STARTS['change'],'scope':'C','building_codes':['C'],'building':'C楼',
           'title':title,'location':'C楼柴发机房','specialty':'电气'}
    t.records=[{'record_id':record_id,'work_type':'change','display_fields':{
       '变更简述':'EA118机房C楼12台柴油发电机组月度空载测试变更','变更楼栋':'C楼','专业':'电气',
       '变更进度':'未开始','计划开始日期（阿里）':f'{day} 09:00'}}
       for record_id,day in (('recCurrent',today),('recPrevious',previous))]
    params={**draft,'work_type':'change'}
    match=binding_match(t.service,params)
    manual=binding_match(t.service,params,manual_search='柴发空载测试')
    month=f'{previous.month}月'
    html=render_workbench_lite(payload={'records':[],'ongoing':[]},session={'role':'building','allowed_modules':['change']},
        scope='C',month=month,work_type='change',manual=True,parsed_draft=draft)
    cases['diesel']={'html':html,'detail':extract_workbench_lite_fragments(html)['detail'],'match':match,
       'manual':manual,'title':title,'work':'change','label':'变更通告','month':month}
    print(json.dumps(cases,ensure_ascii=False))
finally:t.doCleanups()
`],{cwd:repo,encoding:'utf8',maxBuffer:24*1024*1024,env:{...process.env,CLIPFLOW_DATA_DIR:scratch,PYTHONIOENCODING:'utf-8'}});
await rm(scratch,{recursive:true,force:true});
assert.equal(result.status,0,result.stderr);
const cases=JSON.parse(result.stdout);
for(const scenario of ['optional','exact-title','cycle-only']){
  assert(!cases[scenario].match.required && cases[scenario].match.recommended,scenario+': '+JSON.stringify(cases[scenario].match));
}
assert(cases.required.match.required && cases.required.match.recommended);
assert(!cases.empty.match.required && !cases.empty.match.recommended);

const server=await preview({root,configFile:path.join(root,'vite.workspace-v2.config.ts'),logLevel:'error',preview:{host:'127.0.0.1',port:0}});
const origin='http://127.0.0.1:'+server.httpServer.address().port;
const browser=await chromium.launch({headless:true});
const today=new Date(Date.now()+8*3600000).toISOString().slice(0,10);
try {
  for(const legacy of [false,true]) for(const [scenario,fixture] of Object.entries(cases)){
    const required=fixture.match.required;
    const context=await browser.newContext({viewport:{width:1440,height:960},reducedMotion:'reduce'});
    try{
      const page=await context.newPage(),errors=[],writes=[],manualLookups=[];
      let showSeal=scenario==='optional',plannedReads=0;
      page.setDefaultTimeout(8000);
      page.on('pageerror',e=>errors.push(e.message));
      await context.route('**/*',route=>{
        const request=route.request(),url=new URL(request.url());
        if(url.origin!==origin)return route.abort();
        const ok=data=>route.fulfill({json:{ok:true,data}});
        if(url.pathname==='/workbench-lite/parse')return ok({fragments:{detail:fixture.detail}});
        if(url.pathname==='/workbench-lite')return route.fulfill({contentType:'text/html',body:fixture.html});
        if(!url.pathname.startsWith('/api/'))return request.method()==='GET'&&url.pathname.startsWith('/assets/')?route.continue():route.abort();
        if(url.pathname==='/api/usage/events')return ok({});
        if(request.method()!=='GET'){writes.push(url.pathname);return ok({});}
        if(url.pathname==='/api/auth/status')return ok({logged_in:true,user:{open_id:'ou_fixture',name:'隔离用户',role:'admin',modules:[fixture.work]},scope_options:[{value:'C',label:'C楼'}]});
        if(url.pathname==='/api/workbench')return ok({source_snapshot_ready:true,records:[],ongoing:[],records_pagination:{total:0},ongoing_pagination:{total:0}});
        if(url.pathname==='/api/workbench/lite-detail'){
          if(url.searchParams.get('record_id')==='recCurrent'&&fixture.plannedDetail){
            assert.equal(url.searchParams.get('month'),Number(today.slice(5,7))+'月');
            plannedReads++;
            return ok({fragments:{detail:fixture.plannedDetail}});
          }
          return ok({fragments:{detail:fixture.detail}});
        }
        if(url.pathname==='/api/personal-calendar')return ok({day:today,seal_status:'ready',seal_windows:showSeal?[
          {title:'隔离封网窗口',start:today+'T00:00:00+08:00',end:today+'T23:59:00+08:00',scopes:['C']},
          {title:'无关楼栋封网',start:today+'T00:00:00+08:00',end:today+'T23:59:00+08:00',scopes:['A']},
        ]:[]});
        if(url.pathname==='/api/workbench/source-options'){
          if(url.searchParams.get('manual_plan_options')==='1'){
            manualLookups.push(url.searchParams);
            return ok(fixture.manual||{items:fixture.match.items});
          }
          if(url.searchParams.get('binding_match')==='1'){
            assert.equal(url.searchParams.get('title'),legacy?fixture.title:fixture.title.replace('EA118机房','EA118_C01机房'));
            return ok(fixture.match);
          }
          return ok({items:fixture.match.items});
        }
        return ok({items:[],draft:null,robots:[]});
      });
      const query='scope=C&work_type='+fixture.work+'&month='+encodeURIComponent(fixture.month);
      if(legacy){
        const entry=origin+'/workbench-lite?_assistant_frame=1&'+query+'&manual=1';
        await page.goto(entry);
        if(showSeal){
          const warning=page.locator('#lite-start-seal[open]');
          await warning.getByText(/隔离封网窗口/).waitFor();
          assert.equal(await warning.getByText(/无关楼栋封网/).count(),0);
          assert.equal(await page.locator('#lite-notice-form [name=title]').isVisible(),false);
          await warning.locator('[data-seal-cancel]').click();
          assert.equal(await page.locator('#lite-notice-detail-overlay.open').count(),0);
          await page.goto(entry);
          await warning.locator('[data-seal-continue]').click();
          assert.deepEqual(writes,[]);
        }
        await page.locator('#lite-notice-form[data-start-stage=choice]').waitFor();
        assert.equal(await page.locator('#lite-notice-form [name=title]').isVisible(),false);
      }
      else {
        await page.goto(origin+'/assets/workspace-v2/index.html?__page=/workbench-lite&'+query);
        const openChoice=async()=>{
          await page.getByRole('button',{name:'新建通告'}).click();
          await page.getByText('手动填写'+fixture.label,{exact:true}).click();
          await page.getByText('选择通告办理方式',{exact:true}).waitFor();
          assert.equal(await page.locator('.editor-sheet:visible').count(),0);
        };
        if(showSeal){
          await openChoice();
          await page.getByRole('button',{name:'作为独立通告'}).click();
          await page.getByText('隔离封网窗口',{exact:true}).waitFor();
          assert.equal(await page.getByText('无关楼栋封网',{exact:true}).count(),0);
          assert.equal(await page.locator('.editor-sheet:visible').count(),0);
          await page.getByRole('button',{name:'不发送',exact:true}).click();
          await page.getByText('今日封网提醒',{exact:true}).waitFor({state:'hidden'});
          assert.equal(await page.locator('.editor-sheet:visible').count(),0);
          assert.deepEqual(writes,[]);
          await page.getByRole('button',{name:'新建通告'}).click();
          await page.getByText('粘贴原文解析',{exact:true}).click();
          await page.getByRole('textbox',{name:'通告原文',exact:true}).fill(fixture.title);
          await page.getByRole('button',{name:'解析并填写'}).click();
          await page.getByRole('button',{name:'选择计划通告',exact:true}).click();
          await page.locator('.candidate-row').first().click();
          await page.getByText('隔离封网窗口',{exact:true}).waitFor();
          await page.getByRole('button',{name:'确认发送',exact:true}).click();
          await page.locator('.editor-sheet').waitFor();
          await page.getByText('已关联计划',{exact:true}).waitFor();
          assert.deepEqual(writes,[],'prefill acknowledgement must not send an actual notice');
          await page.reload();
          await openChoice();
          await page.getByRole('button',{name:'选择计划通告',exact:true}).click();
          await page.locator('.candidate-row').first().click();
          await page.getByText('隔离封网窗口',{exact:true}).waitFor();
          await page.getByRole('button',{name:'确认发送',exact:true}).click();
          await page.locator('.editor-sheet').waitFor();
          assert.equal(plannedReads,1,'manual planned start opens the selected source record');
          assert.deepEqual(writes,[]);
          showSeal=false;
          await page.reload();
        }
        await openChoice();
        await page.getByRole('button',{name:'作为独立通告'}).click();
      }
      const panel=page.locator(legacy?'[data-manual-source-binding]':'[data-notice-section=binding]');
      try{await panel.getByText(!legacy&&!required?'已选择独立通告':fixture.match.reason,{exact:false}).first().waitFor();}
      catch(error){throw Error(JSON.stringify({legacy,scenario,errors,url:page.url(),panel:(await panel.allTextContents()).map(s=>s.slice(0,400)),
        title:await page.locator('#lite-notice-form [name=title]').evaluateAll(nodes=>nodes.map(n=>n.value)),
        visible:await page.locator('body').innerText().then(s=>s.slice(0,650))}),{cause:error});}
      if(!legacy&&!await panel.getByRole('radio',{name:'独立通告',exact:true}).count()){
        await panel.getByRole('button',{name:'选择办理方式'}).click();
      }
      const independent=legacy?panel.locator('[data-manual-binding-mode=unbound]'):panel.getByRole('radio',{name:'独立通告',exact:true});
      assert.equal(await independent.isDisabled(),required);
      const decision=legacy?panel.locator('[name=manual_binding_choice]'):panel.locator('.n-tag');
      const decisionText=async()=>legacy?decision.inputValue():await decision.count()?decision.innerText():'';
      assert(!['bind','已关联计划'].includes(await decisionText()),'suggestions must not set the source');
      if(!required){
        if(legacy)await independent.click();
        else await panel.getByText('独立通告',{exact:true}).click();
        assert.equal(await decisionText(),legacy?'unbound':'已选择独立通告');
        if(legacy)assert.equal(await panel.locator('[name=source_record_id]').inputValue(),'');
      }
      if(scenario==='diesel'){
        if(legacy){
          await panel.locator('.manual-source-binding-actions [data-manual-binding-mode=bind]').click();
          await page.locator('#lite-manual-source-search').fill('柴发空载测试');
          await page.waitForFunction(()=>document.querySelector('#lite-manual-source-list .target-candidate-row'));
          await page.locator('#lite-manual-source-list .target-candidate-row').click();
          await page.locator('#lite-manual-source-confirm').click();
          assert.equal(await panel.locator('[name=source_record_id]').inputValue(),'recCurrent');
          assert.equal(await panel.locator('[data-plan-match]').isVisible(),false,'confirmed selection supersedes last suggestion');
        }else{
          await panel.getByText('关联计划',{exact:true}).click();
          await panel.getByRole('button',{name:'源表计划事项'}).click();
          await page.getByRole('searchbox',{name:'搜索计划通告'}).fill('柴发空载测试');
          await page.locator('.candidate-row').getByText('EA118机房C楼12台柴油发电机组月度空载测试变更',{exact:true}).click();
          await panel.getByRole('button',{name:'确认关联'}).click();
          await panel.getByText('已关联计划',{exact:true}).waitFor();
        }
        assert(manualLookups.some(params=>params.get('work_type')==='change'
          &&params.get('building_codes')==='C'&&[fixture.title,fixture.title.replace('EA118机房','EA118_C01机房')].includes(params.get('title'))&&!params.has('month')));
      }else if(scenario!=='empty'){
        if(!legacy&&!required)await panel.getByText('关联计划',{exact:true}).click();
        await panel.getByRole('button',{name:/^确认绑定/}).first().click();
        if(legacy)assert.equal(await panel.locator('[name=source_record_id]').inputValue(),'recCurrent');
        else await panel.getByText('已关联计划',{exact:true}).waitFor();
      }
      assert.deepEqual(writes,[],'choosing or confirming a source does not send a notice');
      assert.deepEqual(errors,[]);
      console.log('PASS',legacy?'legacy':'V2',scenario);
    }finally{await context.close();}
  }
}finally{await browser.close();await server.close();}
