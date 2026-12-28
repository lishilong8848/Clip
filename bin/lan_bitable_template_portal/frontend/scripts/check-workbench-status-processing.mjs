import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { chromium, devices } from 'playwright';

const root=fileURLToPath(new URL('..',import.meta.url));
const dist=path.resolve(process.argv[2]||path.join(root,'dist'));
const output=path.resolve(process.env.CLIPFLOW_NOTICE_TEST_OUTPUT||path.resolve(root,'../../../output/workbench-processing-review/screens'));
const pickerOnly=process.argv.includes('--candidate-picker');
const agendaOnly=process.argv.includes('--agenda-completion');
const ledgerPickerOnly=process.argv.includes('--ledger-picker');
const directRepair=ledgerPickerOnly&&process.argv.includes('--repair-page');
const desktop=agendaOnly||process.argv.includes('--desktop');
const supervisor=ledgerPickerOnly&&process.argv.includes('--supervisor');
const homeScope=supervisor?'D':'A';
await mkdir(output,{recursive:true});
const fixtureScopes=supervisor?['D']:['A','B'];
const scopeOptions=fixtureScopes.map(value=>({value,label:value+'楼'}));
const types={'.html':'text/html; charset=utf-8','.js':'text/javascript; charset=utf-8','.css':'text/css; charset=utf-8','.svg':'image/svg+xml','.png':'image/png'};
const user={open_id:'work-status-processing-fixture',role:supervisor?'building':'admin',level:supervisor?'L3':'L1',
  name:'工作台验收',category:supervisor?'supervisor':'manager',enabled:true,home_scope:homeScope,modules:['maintenance','repair_management']};
const notices=fixtureScopes.flatMap(scope=>[1,2].map(n=>({scope,id:scope+'-notice-'+n,title:'隔离维保通告'+n,ended:false})));
const repairs=fixtureScopes.flatMap(scope=>[1,2].map(n=>({scope,id:scope+'-repair-'+n,title:'隔离维修跟进'+n,
  endTime:n===1?'2026-11-18 10:23':'',followup:null})));
const ledgerDevices=[...new Set([...fixtureScopes,'C'])].flatMap(scope=>(ledgerPickerOnly?[101,102]:[101]).map(number=>({
  record_id:'ledger-'+scope+(ledgerPickerOnly?'-'+number:''),'设备编号':scope+'-'+number,'设备名称':'隔离配电柜','机楼':scope+'楼',
})));
const ledgerReads=[];
const drafts=new Map(), jobs=new Map(), pendingRepairs=new Map(), creates=[], retries=[], saves=[], repairsRecovered=[], failures=[];
const field=(field_name,field_type=1)=>({field_name,field_type,editable:true});
const endedRepair=row=>Boolean(row.endTime&&Number(row.followup?.raw_fields['维修进度'])===1);
const repairRow=row=>({
  title:row.title,record_id:row.id,building:row.scope+'楼',building_codes:[row.scope],specialty:'电气',
  workflow:endedRepair(row)?'维修完成':'维修中',state:endedRepair(row)?'completed':'in_progress',
  repair_start_time:'2026-11-18 08:00',repair_end_time:row.endTime,followup_count:Number(!!row.followup),
  is_completed:endedRepair(row),record_version:'repair-v1',summary_only:false,raw_fields:{},display_fields:{
    '维修名称':row.title,'维修结束时间（2026）-L':row.endTime,
  },
});
const noticeRow=row=>({
  record_id:'plan-'+row.id,source_record_id:'plan-'+row.id,work_type:'maintenance',title:row.title,
  building:row.scope+'楼',building_codes:[row.scope],source_progress:row.ended?'已结束':'进行中',
  planned_start_time:'2026-11-18 08:00',planned_end_time:'2026-11-18 18:00',
});
const start='2026-11-18T08:00',end='2026-11-18T18:00';
function form(row){
  const data={scope:row.scope,work_type:'maintenance',notice_type:'维保通告',active_item_id:row.id,target_record_id:'target-'+row.id,
    source_record_id:'plan-'+row.id,site_photo_count:0};
  const values={title:['名称',row.title],content:['内容','隔离内容'],reason:['原因','定期检查'],impact:['影响','无业务影响'],
    progress:['进度','现场正在维护'],start_time:['开始时间',start],end_time:['结束时间',end]};
  return `<form id="lite-notice-form" data-action="update"${pickerOnly?' data-detail-mode="ongoing"':''}>`+
    Object.entries(data).map(([key,value])=>'<input type="hidden" name="'+key+'" value="'+value+'">').join('')+
    '<input type="checkbox" name="building_codes" checked value="'+row.scope+'">'+
    Object.entries(values).map(([key,[label,value]])=>'<label><span>'+label+'</span><input name="'+key+'" value="'+value+'"'+
      (key.endsWith('_time')?' type="datetime-local"':'')+' required></label>').join('')+
    '<button name="submit_action" value="update"></button><button name="submit_action" value="end"></button></form>';
}
function saveFollowup(row,body){
  assert(!row.followup,'a repair recovery must only write one followup');
  row.followup={record_id:'followup-'+row.id,summary_record_id:row.id,title:body.fields['维修进展描述'],
    raw_fields:body.fields,display_fields:body.fields,
    ledger_device_ids:body.ledger_device_ids,ledger_devices:body.ledger_device_ids.map(id=>ledgerDevices.find(device=>device.record_id===id)),
    created_time:'2026-11-18 11:00',record_version:'followup-v1'};
  return {record_id:row.followup.record_id,fields:body.fields,record_version:'followup-v1'};
}

const server=createServer(async(req,res)=>{
  const url=new URL(req.url,'http://localhost'), q=url.searchParams, ep=url.pathname;
  const scope=q.get('scope'), scoped=row=>row.scope===scope;
  function send(body,type,status=200){res.writeHead(status,{'content-type':type,'cache-control':'no-store'});res.end(body);}
  const json=(data,status=200)=>send(JSON.stringify(data),'application/json; charset=utf-8',status);
  const ok=data=>json({ok:true,data}), reject=(error,status=400)=>json({ok:false,error},status);
  try{
    if(!ep.startsWith('/api/')){
      const asset=path.resolve(dist,'.'+ep);
      if(!asset.startsWith(dist+path.sep))return send('Unknown file','text/plain',404);
      const file=await readFile(asset).catch(()=>null);
      return file?send(file,types[path.extname(asset)]||'application/octet-stream'):send('Unknown file','text/plain',404);
    }
    if(ep==='/api/workbench/item-note/previews'&&req.method==='POST')return ok({notes:[]});
    if(req.method!=='GET'){
      const chunks=[];for await(const part of req)chunks.push(part);
      const body=JSON.parse(Buffer.concat(chunks).toString()||'{}');
      if(ep==='/api/usage/events')return ok({accepted:true});
      if(ep==='/api/repair-management/parts'&&req.method==='POST'&&body.action==='list'){
        assert(body.repairId,'the parts check must be tied to a repair');
        return ok({items:[]});
      }
      if(ep==='/api/workbench/notice-convergence-preview')return ok({state:'matched'});
      if(pickerOnly&&ep==='/api/notice-target-candidates'){
        assert.equal(body.view,'picker');assert.equal(body.scope,'A');assert.equal(body.lookup_context,'target_table');
        const candidates=Array.from({length:509},(_,index)=>({target_record_id:'fixture-target-'+index,
          title:index===508?'A楼最后一条隔离通告 · 核对冷冻泵阀组、供回水压力和电气控制柜状态':`A楼隔离通告 ${index+1}`,
          building:'A楼',status:'开始',start_time:'2026-11-18T09:30'}));
        return ok({candidates,total:candidates.length});
      }
      if(ep==='/api/workbench/draft'&&req.method==='PUT'){
        const key=[body.scope,body.target_record_id,body.action].join('|');
        assert(notices.some(row=>row.scope===body.scope&&'target-'+row.id===body.target_record_id&&!row.ended));
        const draft={...body,version:(drafts.get(key)?.version||0)+1};
        drafts.set(key,draft);
        return ok({draft});
      }
      if(ep==='/api/workbench-actions'){
        const row=notices.find(item=>item.scope===body.scope&&'target-'+item.id===body.target_record_id);
        assert(row&&!row.ended&&body.operation_id);
        assert.equal(body.action,'end');
        assert.equal(body.source_record_id,'plan-'+row.id);
        assert.equal(body.patch.progress,'隔离验收完成 '+row.id);
        const id='job-'+row.id;
        assert(!jobs.has(id),'recovery must not create another notice job');
        creates.push(row.id);
        jobs.set(id,{row,phase:row.id==='A-notice-1'?'failed':'success'});
        return ok({job_id:id,phase:'queued'});
      }
      if(/^\/api\/jobs\/[^/]+\/retry$/.test(ep)){
        const id=ep.split('/')[3], job=jobs.get(id);
        assert(job?.phase==='failed');
        retries.push(id);
        job.phase='success';
        return ok({job_id:id,phase:'queued'});
      }
      if(ep==='/api/repair-management/followups'){
        const row=repairs.find(item=>item.scope===body.scope&&item.id===body.summary_record_id);
        assert(row&&!row.followup&&body.operation_id);
        assert.deepEqual(body.ledger_device_ids,ledgerPickerOnly?['ledger-'+row.scope+'-101','ledger-'+row.scope+'-102']:['ledger-'+row.scope]);
        if(!ledgerPickerOnly)assert.equal(Number(body.fields['维修进度']),1);
        assert.equal(body.fields['维修进展描述'],'隔离跟进完成 '+row.id);
        saves.push({id:row.id,operation:body.operation_id});
        if(!ledgerPickerOnly&&row.id==='A-repair-1'&&saves.length===1){
          pendingRepairs.set(body.operation_id,{row,body});
          return reject('隔离保存响应中断，请核验原任务',503);
        }
        return ok(saveFollowup(row,body));
      }
      if(ep.startsWith('/api/repair-management/operations/')){
        const id=ep.split('/').pop(), pending=pendingRepairs.get(id);
        assert(pending,'repair recovery must reuse the original operation');
        pendingRepairs.delete(id);
        repairsRecovered.push(id);
        return ok({operation_id:id,scope:pending.row.scope,status:'completed',result:saveFollowup(pending.row,pending.body)});
      }
      throw Error('Unexpected write '+req.method+' '+ep);
    }
    if(ep==='/api/auth/status')return ok({logged_in:true,user,scope_options:scopeOptions});
    if(ep==='/api/health')return json({ok:true,service:'clipflow_backend',instance_id:'work-status-fixture'});
    if(ep.startsWith('/api/workspace-layouts/'))return ok({value:null,revision:0});
    if(ep==='/api/personal-calendar'){
      if(q.get('view')==='seals')return ok({day:'2026-11-18',seal_status:'ready',seal_windows:[]});
      const days=agendaOnly&&q.get('view')!=='roster'?{'2026-11-18':{staff:[],items:[
        {kind:'巡检',title:'隔离巡检已完成',start:'2026-11-18T02:30:00+08:00',source:'智航',notes:['正常完成'],finished:true},
        {kind:'巡检',title:'隔离巡检待完成',start:'2026-11-18T23:30:00+08:00',source:'智航',notes:['未完成'],finished:false},
        ...Array.from({length:6},(_,index)=>({
          kind:'巡检',title:'隔离待完成事项 '+index,start:'2026-11-18T23:50:00+08:00',source:'智航',finished:false,
        })),
      ]}}:{};
      return ok({month:q.get('month'),days,unavailable:[],seal_status:'ready',seal_windows:[]});
    }
    if(ep==='/api/workbench'){
      const rows=notices.filter(scoped);
      const ongoing=rows.filter(row=>!row.ended).map(row=>({...noticeRow(row),active_item_id:row.id,status:'开始',start_time:start}));
      return ok({scope,records:rows.map(noticeRow),ongoing,source_snapshot_ready:true,ongoing_pagination:{total_pages:1},records_pagination:{total_pages:1}});
    }
    if(ep==='/api/workbench/lite-detail'){
      const row=notices.find(item=>scoped(item)&&item.id===q.get('active_item_id'));
      assert(row&&!row.ended,'notice opens the correct floor and record');
      return ok({fragments:{detail:form(row)}});
    }
    if(ep==='/api/workbench/draft')return ok({draft:drafts.get([scope,q.get('target_record_id'),q.get('action')].join('|'))||null});
    if(ep==='/api/workbench/dingtalk-options')return ok({
      robots:[{id:'fixture-ding',name:'隔离钉钉群',enabled:true,scopes:[],types:[]}],selected_robot_ids:['fixture-ding'],
    });
    if(ep.startsWith('/api/jobs/')){
      const id=ep.split('/').pop(), job=jobs.get(id);
      assert(job);
      if(job.phase==='success')job.row.ended=true;
      return ok({job_id:id,phase:job.phase,error_retryable:true,can_retry:true,error:job.phase==='failed'?'隔离发送故障':''});
    }
    if(ep==='/api/repair-management/status'||ep==='/api/repair-management/records'){
      const rows=repairs.filter(scoped).filter(row=>!q.has('focus_record_id')||row.id===q.get('focus_record_id')).map(repairRow);
      return ok({fields:[field('维修名称'),field('维修结束时间（2026）-L',5)],records:rows,total:rows.length,stats:{total:rows.length}});
    }
    if(ep.startsWith('/api/repair-management/records/')){
      const row=repairs.find(item=>scoped(item)&&item.id===ep.split('/').pop());
      assert(row,'repair opens the correct floor and record');
      return ok({record:repairRow(row),fields:[field('维修名称'),field('维修结束时间（2026）-L',5)]});
    }
    if(ep==='/api/repair-management/followups'){
      const row=repairs.find(item=>scoped(item)&&item.id===q.get('summary_record_id'));
      assert(row);
      if(row.followup)ledgerReads.push({scope,id:row.id,devices:row.followup.ledger_device_ids});
      return ok({fields:[field('维修进展描述'),field('维修进度',2)],records:row.followup?[row.followup]:[],total:Number(!!row.followup)});
    }
    if(ep==='/api/repair-management/ledger-candidates'){
      if(!fixtureScopes.includes(scope))return reject('无权查看该楼栋',403);
      const query=q.get('q')||'';
      const records=ledgerDevices.filter(device=>device['机楼']===scope+'楼'&&device['设备编号'].includes(query));
      return ok({records,total:records.length,page:1,options:{},cache:{ready:true}});
    }
    if(ep==='/api/repair-management/sync-status')return ok({status:'completed'});
    if(ep.startsWith('/api/repair-management/operations/')){
      assert(pendingRepairs.has(ep.split('/').pop()));
      return ok({status:'processing',retryable:false});
    }
    if(ep==='/api/repair-management/stream')return send(': isolated\n\n','text/event-stream');
    return ok({items:[],records:[],settings:{},available:false});
  }catch(error){failures.push(error.stack);reject(error.message,500);}
});
await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
const origin='http://127.0.0.1:'+server.address().port;
const browser=await chromium.launch();
try{
  const phone=devices['iPhone 13'];
  const context=await browser.newContext(desktop
    ?{viewport:{width:1440,height:980},timezoneId:'Asia/Shanghai',reducedMotion:'reduce'}
    :{...phone,userAgent:phone.userAgent+' Lark/7.60',reducedMotion:'reduce'});
  await context.route('**/*',route=>route.request().url().startsWith(origin+'/')?route.continue():route.abort());
  const page=await context.newPage();
  page.setDefaultTimeout(9000);
  const errors=[];page.on('pageerror',error=>errors.push(error.message));
  let navigations=0;
  page.on('framenavigated',frame=>{if(frame===page.mainFrame())navigations++;});
  // Keep the fixture date while allowing Vue to order listeners and bubbling touch clicks.
  await page.clock.install({time:new Date('2026-11-18T03:00:00Z')});
  await page.goto(origin+'/assets/workspace-v2/index.html?scope='+homeScope+(directRepair?'&__page=/repair-management':''));
  const status=page.getByRole('region',{name:'工作状态',exact:true});
  const queue=page.getByRole('region',{name:'待办办理',exact:true});
  const filter=(name,count)=>status.getByRole('button',{name:name+' '+count,exact:true});
  const entry=title=>status.locator('.desk-record').filter({hasText:title});
  const panel=title=>page.getByRole('region',{name:'办理 '+title,exact:true});
  const tile=(kind,count)=>queue.locator('[data-group="'+kind+'"][data-count="'+count+'"]');
  if(!directRepair){
    await status.locator('.desk-record-head').waitFor();
    await page.locator('.work-queue-drawer > summary').click();
  }
  async function tap(button){
    await button.scrollIntoViewIfNeeded();
    assert(await button.evaluate(el=>{
      const rect=el.getBoundingClientRect(), target=document.elementFromPoint(rect.x+rect.width/2,rect.y+rect.height/2);
      return rect.left>=-1&&rect.right<=innerWidth+1&&rect.top>=-1&&rect.bottom<=innerHeight+1&&el.contains(target);
    }),await button.textContent()+' is usable inside the mobile viewport');
    if(desktop)await button.click();
    else await button.tap();
  }
  async function close(title){
    await tap(panel(title).getByRole('button',{name:'关闭待办办理',exact:true}));
    await panel(title).waitFor({state:'hidden'});
  }
  async function counts(noticeCount,repairCount){
    await filter('今日待办',noticeCount+repairCount).waitFor();
    await filter('进行中',noticeCount+repairCount).waitFor();
    if(noticeCount)await tile('notices:维保',noticeCount).waitFor();
    else await queue.locator('[data-group="notices:维保"]').waitFor({state:'hidden'});
    await tile('repair_management',repairCount).waitFor();
  }
  if(ledgerPickerOnly){
    const row=repairs[0];
    const editor=directRepair?page.locator('.v2-repair-detail'):panel(row.title);
    async function openFollowup(){
      if(directRepair){
        await tap(page.locator('.repair-desk-record').getByText(row.title,{exact:true}));
        await tap(editor.getByText(/^跟进记录 \d+$/));
      }else{
        await tap(entry(row.title).getByText(row.title,{exact:true}));
      }
    }
    if(!directRepair)await counts(2,2);
    await openFollowup();
    const description=editor.getByRole('textbox',{name:'维修进展描述',exact:true});
    const memo='隔离跟进完成 '+row.id;
    await description.fill(memo);
    const trigger=editor.getByRole('button',{name:'选择台账设备',exact:true});
    await tap(trigger);
    const picker=page.getByRole('dialog',{name:'选择台账设备',exact:true});
    const search=picker.getByRole('searchbox');
    async function searchFor(code){
      await tap(search);
      await page.keyboard.press('ControlOrMeta+A');
      const results=page.waitForResponse(response=>{
        const url=new URL(response.url());
        return response.ok()&&url.pathname==='/api/repair-management/ledger-candidates'
          &&url.searchParams.get('q')===code&&url.searchParams.get('scope')===row.scope;
      });
      await page.keyboard.type(code);
      assert.equal(await search.inputValue(),code,'keyboard input stays in the equipment picker');
      const data=(await (await results).json()).data;
      assert.deepEqual(data.records.map(device=>device['设备编号']),[code]);
    }
    const codes=[row.scope+'-101',row.scope+'-102'];
    await searchFor(codes[0]);
    await page.keyboard.press('Escape');
    await picker.waitFor({state:'hidden'});
    assert(await editor.isVisible(),'Escape closes the picker and keeps the workbench editor');
    if(desktop)assert(await trigger.evaluate(el=>document.activeElement===el),'closing the picker restores focus to its trigger');
    await tap(trigger);
    for(const code of codes){
      await searchFor(code);
      const device=picker.getByRole('checkbox',{name:'选择'+code,exact:true});
      await tap(device);
      assert(await device.isChecked(),'a regular pointer click selects the equipment');
    }
    await page.screenshot({path:path.join(output,'equipment-picker.png')});
    await tap(picker.getByRole('button',{name:'确认',exact:true}));
    await picker.waitFor({state:'hidden'});
    const tags=editor.locator('.v2-repair-device-tags');
    for(const code of codes)await tags.getByText(code,{exact:false}).waitFor();
    assert.equal(await description.inputValue(),memo);
    assert.equal(saves.length,0,'equipment selection does not submit a repair');
    await tap(editor.getByRole('button',{name:'保存本次跟进',exact:true}));
    await editor.getByText('维修跟进记录已新增。',{exact:false}).waitFor();
    assert.equal(saves.length,1,'a single click creates one followup');
    const savedReads=ledgerReads.length;
    await page.reload();
    await openFollowup();
    await tap(editor.getByRole('button',{name:'历史跟进 · 1 条',exact:true}));
    await tap(page.locator('.v2-repair-history').getByRole('button',{name:new RegExp(memo)}));
    await editor.getByRole('heading',{name:'历史跟进详情',exact:true}).waitFor();
    for(const code of codes)await tags.getByText(code,{exact:false}).waitFor();
    assert.equal(await tags.locator('.n-tag').count(),2);
    assert(ledgerReads.length>savedReads,'reopening requests the saved record from the server after reload');
    assert.deepEqual(ledgerReads.at(-1),{scope:row.scope,id:row.id,devices:codes.map(code=>'ledger-'+code)});
    assert.equal(saves.length,1,'reopening never creates another followup');
    await page.screenshot({path:path.join(output,'followup-reopened.png')});
    assert.deepEqual(errors,[]);
    assert.deepEqual(failures,[]);
    console.log('PASS: '+(directRepair?'repair page':'workbench')+' '+row.scope+' scope, keyboard search, two devices, one save, server readback after reload.');
  }else if(pickerOnly){
    const picker=page.locator('.v2-candidate-dialog:visible');
    const results=[];
    for(const width of [390,320]){
      await page.setViewportSize({width,height:width===320?650:844});
      await tap(entry(notices[0].title));
      const editor=panel(notices[0].title);
      const progress=editor.getByRole('textbox',{name:'进度',exact:true});
      await progress.fill('工作台保留的填写内容');
      const trigger=editor.getByRole('button',{name:'重新查找目标通告',exact:true});
      const started=performance.now();
      await tap(trigger);
      const search=picker.getByRole('searchbox',{name:'搜索目标通告',exact:true});
      await picker.getByText('共 509 条',{exact:true}).waitFor();
      assert(await picker.locator('.candidate-row').first().isEnabled());
      const readyMs=performance.now()-started;
      await search.fill('最后一条');
      const option=picker.getByRole('button',{name:/最后一条隔离通告/});
      await tap(option);await picker.waitFor({state:'hidden'});
      await editor.getByRole('button',{name:'核对并保存关联',exact:true}).waitFor();
      const selectedMs=performance.now()-started;
      assert.equal(await progress.inputValue(),'工作台保留的填写内容');
      assert.equal(context.pages().length,1);
      assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1));
      assert.equal(creates.length,0);
      results.push({width,total:509,readyMs:Number(readyMs.toFixed(1)),selectedMs:Number(selectedMs.toFixed(1)),newJobs:creates.length});
      await page.screenshot({path:path.join(output,'workbench-selection-'+width+'.png')});
      await tap(editor.getByRole('button',{name:'重新选择目标通告',exact:true}));
      await picker.getByText('共 509 条',{exact:true}).waitFor();
      await page.screenshot({path:path.join(output,'workbench-picker-'+width+'.png')});
      await page.keyboard.press('Escape');await picker.waitFor({state:'hidden'});
      await tap(editor.getByRole('button',{name:'关闭待办办理',exact:true}));
      const preserve=page.getByRole('button',{name:'保留副本并离开',exact:true});
      if(await preserve.isVisible())await preserve.click();
      await panel(notices[0].title).waitFor({state:'hidden'});
    }
    await writeFile(path.join(output,'workbench-picker.json'),JSON.stringify({results,errors,failures},null,2));
    assert(results.every(row=>row.readyMs<2000&&row.selectedMs<2000),'all workbench candidates selectable within 2 seconds');
    assert.deepEqual(failures,[]);assert.deepEqual(errors,[]);
    console.log('PASS: 509 selectable candidates within the workbench on 390/320px, no new notice tasks',JSON.stringify(results));
  }else{
  async function finishNotice(row,failFirst){
    const started=performance.now();
    await tap(entry(row.title));
    const editor=panel(row.title);
    const endAction=editor.getByRole('radio',{name:'结束',exact:true});
    const endButton=editor.locator('.n-radio-button').filter({has:page.getByRole('radio',{name:'结束',exact:true})});
    await endButton.waitFor({state:'visible'});
    console.log('工作台点击至通告表单可见',Math.round(performance.now()-started),'ms');
    await tap(endButton);
    assert(await endAction.isChecked());
    await tap(editor.getByRole('checkbox',{name:'隔离钉钉群',exact:true}));
    await editor.getByRole('textbox',{name:'进度',exact:true}).fill('隔离验收完成 '+row.id);
    const preview=editor.getByRole('button',{name:'预览并确认结束',exact:true});
    const [radioBox,previewBox]=await Promise.all([endButton.boundingBox(),preview.boundingBox()]);
    assert(radioBox&&previewBox&&(radioBox.y+radioBox.height<=previewBox.y+1||radioBox.x+radioBox.width<=previewBox.x+1),
      'notice footer controls do not overlap when wrapping');
    if(page.viewportSize().width===320){
      await preview.scrollIntoViewIfNeeded();
      await page.screenshot({path:path.join(output,'notice-footer-320.png')});
    }
    await tap(preview);
    const send=editor.getByRole('button',{name:'确认发送结束',exact:true});
    if(failFirst){
      await send.scrollIntoViewIfNeeded();
      await page.screenshot({path:path.join(output,'notice-confirm-390.png')});
    }
    await tap(send);
    if(failFirst){
      const retry=editor.getByRole('button',{name:'重试原任务',exact:true});
      await retry.waitFor();
      assert(!row.ended);
      await counts(2,2);
      await tap(retry);
    }
    await editor.getByRole('status',{name:'通告办理完成',exact:true}).waitFor();
    const confirmed=performance.now();
    assert.equal(await page.locator('.n-message-container').getByText('草稿已保存',{exact:true}).count(),0);
    await close(row.title);
    await entry(row.title).waitFor({state:'hidden'});
    return confirmed;
  }
  async function finishRepair(row,failFirst){
    const started=performance.now();
    await tap(entry(row.title));
    const editor=panel(row.title);
    const description=editor.getByRole('textbox',{name:'维修进展描述',exact:true});
    await description.waitFor({state:'visible'});
    console.log('工作台点击至维修表单可见',Math.round(performance.now()-started),'ms');
    await description.fill('隔离跟进完成 '+row.id);
    const progress=editor.locator('.v2-repair-progress-input input');
    await progress.fill('100');
    await progress.press('Tab');
    await tap(editor.getByRole('button',{name:'选择台账设备',exact:true}));
    const picker=page.getByRole('dialog',{name:'选择台账设备',exact:true});
    await picker.getByRole('checkbox',{name:'选择'+row.scope+'-101',exact:true}).check();
    await tap(picker.getByRole('button',{name:'确认',exact:true}));
    const save=editor.getByRole('button',{name:'保存本次跟进',exact:true});
    if(failFirst){
      await save.scrollIntoViewIfNeeded();
      await page.screenshot({path:path.join(output,'repair-save-390.png')});
    }
    await tap(save);
    if(failFirst){
      await editor.getByText('隔离保存响应中断，请核验原任务',{exact:false}).waitFor();
      assert.equal(await description.inputValue(),'隔离跟进完成 '+row.id);
      assert(!row.followup);
      await counts(0,2);
      assert(await save.isDisabled(),'an uncertain write must not create another followup');
      await tap(editor.getByRole('button',{name:'核验原任务',exact:true}));
    }
    await editor.getByText(failFirst?'跟进已保存，维修项目汇总按原流程同步。':'维修跟进记录已新增。',{exact:false}).waitFor();
    await close(row.title);
  }

  await counts(2,2);
  await tap(filter('进行中',4));
  if(agendaOnly){
    const day=page.getByRole('button',{name:/^2026-11-18，已载入/});
    const itinerary=page.getByRole('region',{name:'所选日期日程'});
    const hover=page.getByRole('region',{name:'2026-11-18 日程预览'});
    const [finished,remaining]=notices;
    await itinerary.getByText(finished.title,{exact:true}).waitFor();
    await itinerary.getByRole('button',{name:/查看全部/}).click();
    const fullAgenda=page.getByRole('dialog',{name:'当天全部日程'});
    await fullAgenda.getByText('隔离巡检待完成',{exact:true}).waitFor();
    assert.match(await fullAgenda.locator('.timeline li').last().innerText(), /隔离巡检已完成/);
    await fullAgenda.press('Escape');
    await fullAgenda.waitFor({state:'hidden'});
    await day.hover();
    await hover.getByText(finished.title,{exact:true}).waitFor();
    await hover.getByText(remaining.title,{exact:true}).waitFor();
    const before=Number((await day.getAttribute('aria-label')).match(/(\d+) 项日程/)[1]);
    assert(before>=2);
    await page.mouse.move(4,4);
    const pageLoaded=navigations;
    const confirmed=await finishNotice(finished,true);
    await itinerary.getByText(finished.title,{exact:true}).waitFor({state:'hidden'});
    await page.getByRole('button',{name:`2026-11-18，已载入 ${before-1} 项日程`,exact:true}).waitFor();
    const elapsed=Math.round(performance.now()-confirmed);
    assert(elapsed<1500,'agenda and count should update after receipt, took '+elapsed+' ms');
    await day.hover();
    await hover.getByText(remaining.title,{exact:true}).waitFor();
    assert.equal(await hover.getByText(finished.title,{exact:true}).count(),0);
    assert.equal(navigations,pageLoaded);
    assert.deepEqual(creates,[finished.id]);assert.deepEqual(retries,['job-'+finished.id]);
    assert.deepEqual(failures,[]);assert.deepEqual(errors,[]);
    await writeFile(path.join(output,'agenda-completion.json'),JSON.stringify({before,after:before-1,elapsed,manualRefreshes:0},null,2));
    console.log('PASS: after one successful end, date agenda, hover and count update without reload',JSON.stringify({before,after:before-1,elapsed}));
  }else{
  await finishNotice(notices[0],true);
  await counts(1,2);
  await finishNotice(notices[1],false);
  await counts(0,2);
  await finishRepair(repairs[0],true);
  await counts(0,1);
  await entry(repairs[0].title).waitFor({state:'hidden'});
  await finishRepair(repairs[1],false);
  await counts(0,1);
  await entry(repairs[1].title).waitFor();
  assert(!endedRepair(repairs[1]),'saving progress does not end a repair without an end time');

  const scopePicker=page.getByLabel('工作台楼栋',{exact:true});
  await scopePicker.selectOption('B');
  await counts(2,2);
  await page.setViewportSize({width:320,height:650});
  await tap(filter('进行中',4));
  await finishNotice(notices[2],false);
  await counts(1,2);
  await scopePicker.selectOption('A');
  await counts(0,1);
  await tap(filter('进行中',1));
  await entry(repairs[1].title).waitFor();
  assert.equal(await entry(repairs[0].title).count(),0);
  await tap(tile('repair_management',1));
  const queueRows=page.getByRole('dialog',{name:'模块待办条目'});
  await queueRows.getByRole('button',{name:'办理 '+repairs[1].title,exact:true}).waitFor();
  assert.equal(await queueRows.getByRole('button',{name:'办理 '+repairs[0].title,exact:true}).count(),0);
  await tap(queueRows.getByRole('button',{name:'关闭待办条目',exact:true}));
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
  assert.deepEqual(creates,['A-notice-1','A-notice-2','B-notice-1']);
  assert.deepEqual(retries,['job-A-notice-1']);
  assert.deepEqual(repairsRecovered,[saves[0].operation]);
  assert.deepEqual(saves.map(item=>item.id),['A-repair-1','A-repair-2']);
  assert.deepEqual(failures,[]);
  assert.deepEqual(errors,[]);
  console.log('PASS: work status notice and repair submissions, original-task retry, both counts, same-title floors, and unobscured touch controls.');
  }
  }
}catch(error){
  const pages=browser.contexts().flatMap(context=>context.pages());
  if(pages.length)await pages[0].screenshot({path:path.join(output,'failure.png')}).catch(()=>{});
  if(failures.length)console.error(failures);
  throw error;
}finally{
  await browser.close();
  await new Promise(resolve=>server.close(resolve));
}
