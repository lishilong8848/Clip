import assert from 'node:assert/strict';
import {readFile,mkdir,writeFile} from 'node:fs/promises';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {build} from 'esbuild';
import {runInNewContext} from 'node:vm';
import {chromium} from 'playwright';
import {preview} from 'vite';
import {adaptNoticeSopControls} from './workspace-notice-adapter.mjs';

const root=path.resolve(path.dirname(fileURLToPath(import.meta.url)),'..');
const bundled=await build({entryPoints:[path.join(root,'src/workspace-v2/noticeExperience.ts')],bundle:true,write:false,format:'cjs'});
const module={exports:{}};runInNewContext(bundled.outputFiles[0].text,{module,exports:module.exports,Set,Date});
const {noticeInScope,noticeBuildings,recommendationFields}=module.exports;
assert(noticeInScope({building_codes:['A','B']},'A'));assert(!noticeInScope({building_codes:['B']},'A'));
assert(noticeInScope({building:'ABCDE楼'},'CAMPUS'));assert(!noticeInScope({building:'H楼'},'CAMPUS'));
assert.equal(noticeBuildings({building:'南通110站'})[0],'110');
const mockForm={values:{work_type:'maintenance',content:'手填',reason:'',progress:'',execution_party:''},fields:['content','reason','progress','execution_party'].map(key=>({key,readonly:false,options:key==='execution_party'?[{value:'自维'}]:[],type:key==='execution_party'?'select-one':'textarea'}))};
const candidate={suggested_values:{content:'不要覆盖',reason:'可采用',progress:'不要复用',execution_party:'未知执行方'}};
assert.equal(recommendationFields(mockForm,candidate).map(f=>f.key).join(','),'reason');
assert.equal(recommendationFields(mockForm,candidate,new Set(['reason'])).length,0);
const original=await readFile(path.join(root,'src/components/LighthouseNoticeSop.vue'),'utf8'),adapted=adaptNoticeSopControls(original);
assert(!/<select\b|<VnetSelect\b/.test(adapted));assert.equal((adapted.match(/<NoticeSopSelect\b/g)||[]).length,9);
assert.throws(()=>adaptNoticeSopControls('changed'),/contract changed/);
assert(adapted.includes('function onPollingFrom')&&adapted.includes('setCustomValidity'),'business selection and validation remain shared');

const output=path.resolve(process.env.CLIPFLOW_NOTICE_TEST_OUTPUT||path.join(root,'../../../output/playwright/workspace-notices'));await mkdir(output,{recursive:true});
const server=await preview({root,...(process.env.CLIPFLOW_WORKSPACE_BUILD_DIR?{configFile:path.join(root,'vite.workspace-v2.config.ts')}:{}),logLevel:'error',preview:{host:'127.0.0.1',port:0}}),origin='http://127.0.0.1:'+server.httpServer.address().port;
const browser=await chromium.launch({headless:true});let page;const errors=[],writes=[],uploads=[];
let jobPhase='queued',prefillDelay=0,useSop=false,photoRequired=true,waitingScenario=false,jobId='job-experience';
const bindingOnly=process.argv.includes('--binding-only');
const pickerAudit=process.argv.includes('--picker-audit');
const targetTitle='EA118机房E楼旁滤装置月度维护（冷冻站设备阀门与控制箱、过滤器运行及旁通回路检查）';
const otherTargets=Array.from({length:508},(_,index)=>({target_record_id:'fixture-target-'+index,title:`E楼隔离设备通告 ${String(index+1).padStart(3,'0')}`,building:'E楼',status:'开始',start_time:'2026-11-18T09:30'}));
const pickerEvidence=[];let failTargetLookup=false;
const draftOnly=process.argv.includes('--draft-only');
const recoveryOnly=process.argv.includes('--recovery-only');
const previewOnly=process.argv.includes('--preview-only');
let draftReads=0, jobReceipts={};
let recoveryRequest=null, recoveryRetries=0;
let previewState='', trackHeldPreview, releasePreview, heldPreview=false;
const previewBodies=[], sendBodies=[];
let bindingStatus='';
const maintenanceTitle='EA118_C01机房E楼BA系统资料维护';
const waitMessage='当前 A楼事件：隔离测试事件\n发生时间：2026-10-16 09:00；事件来源：动环；级别：I3；当前进度：处理中。\n当前通告已排队，将在所有已上传事件结束或删除后自动发送。\n提醒：A楼发生事件，钉钉群中不要发送其它非事件通告，保证钉钉群事件通告可读性。';
const escape=v=>String(v).replaceAll('&','&amp;').replaceAll('"','&quot;').replaceAll('<','&lt;');
const form=(ongoing=false)=>`<form id="lite-notice-form" data-action="${ongoing?'update':'start'}">
${Object.entries({scope:previewOnly?'A':'E',work_type:previewOnly?'change':'maintenance',notice_type:previewOnly?'变更通告':'维保通告',source_record_id:'plan-E',target_record_id:ongoing?'target-E':'',active_item_id:ongoing?'active-E':'',site_photo_count:0}).map(([k,v])=>`<input type="hidden" name="${k}" value="${v}">`).join('')}
<input type="checkbox" name="building_codes" checked value="${previewOnly?'A':'E'}">
${Object.entries({title:maintenanceTitle,content:ongoing?'原有内容':'',reason:'本楼现场原因',impact:'',progress:'现场检查已完成',start_time:'2026-10-14T09:00',end_time:'2026-10-14T18:30'}).map(([k,v])=>`<label><span>${({title:'名称',content:'内容',reason:'原因',impact:'影响',progress:'进度',start_time:'开始时间',end_time:'结束时间'})[k]}</span>${k.endsWith('time')?`<input type="datetime-local" name="${k}" value="${v}" required>`:k==='title'?`<input name="${k}" value="${escape(v)}" required>`:`<textarea name="${k}" required>${v}</textarea>`}</label>`).join('')}
${photoRequired?'<div data-site-photo-panel data-existing-images="[]"></div>':''}${useSop?'<div data-polling-work-order-select></div>':''}
${(ongoing?['update','end']:['start']).map(v=>`<button name="submit_action" value="${v}"></button>`).join('')}</form>`;
const ok=(route,data)=>route.fulfill({json:{ok:true,data}});
try{
 const context=await browser.newContext({viewport:{width:1440,height:1000},reducedMotion:'reduce'});
 await context.route('**/*',async route=>{
  const req=route.request(),u=new URL(req.url());if(u.origin!==origin)return route.abort();if(!u.pathname.startsWith('/api/'))return route.continue();
  if(u.pathname==='/api/usage/events')return ok(route,{});
  if(req.method()!=='GET')writes.push(u.pathname);
  if(u.pathname==='/api/auth/status')return ok(route,{logged_in:true,user:{open_id:'experience-fixture',name:'隔离测试',role:'admin',level:'L1',modules:['maintenance','change']},scope_options:[{value:'E',label:'E楼'},{value:'A',label:'A楼'}]});
  if(u.pathname==='/api/health')return route.fulfill({json:{ok:true,service:'clipflow_backend',instance_id:'experience-fixture'}});
  if(u.pathname==='/api/personal-calendar'&&u.searchParams.get('view')==='seals'){
   const day=previewOnly?'2026-10-14':new Date(Date.now()+8*3600000).toISOString().slice(0,10);
   return ok(route,{seal_status:'ready',day,seal_windows:[]});
  }
  if(u.pathname==='/api/workbench')return ok(route,{records:[{record_id:'plan-E',work_type:'maintenance',title:u.searchParams.get('month')+'计划',source_progress:bindingOnly?'进行中':'未开始',building:'E楼'}],ongoing:[{active_item_id:'active-E',work_type:'maintenance',title:'E楼进行中',status:'开始',building:'E楼'}],records_pagination:{total:1},ongoing_pagination:{total:1}});
  if(u.pathname==='/api/workbench/lite-detail')return ok(route,{fragments:{detail:form(u.searchParams.has('active_item_id'))}});
  if(req.method()==='POST'&&u.pathname==='/api/workbench/notice-convergence-preview'){
   if(!previewOnly)return ok(route,{state:'not_found'});
   previewBodies.push(req.postDataJSON());
   const state=previewState;
   if(heldPreview)await new Promise(resolve=>{releasePreview=resolve;trackHeldPreview?.();});
   return ok(route,{state,reason:'隔离核对未匹配。'}).catch(()=>{});
  }
  if(u.pathname==='/api/workbench/draft'){draftReads++;return ok(route,{draft:draftOnly?{version:7,fields:{}}:null});}
  if(u.pathname==='/api/workbench/dingtalk-options')return ok(route,{robots:[{id:'fixture-ding',name:'隔离钉钉群',enabled:true,scopes:[],types:[]}],selected_robot_ids:['fixture-ding']});
  if(bindingOnly&&u.pathname==='/api/notice-target-candidates'){
    assert.equal(req.postDataJSON().lookup_context,'planned_target_table');
    assert.equal(req.postDataJSON().view,'picker');
    if(failTargetLookup){failTargetLookup=false;return route.fulfill({status:503,json:{ok:false,error:'候选读取故障 · 隔离测试'}});}
    const candidates=[...(pickerAudit?otherTargets:[]),{target_record_id:'target-E',active_item_id:'active-E',title:targetTitle,building:'E楼',status:bindingStatus==='active'?'开始':'结束',start_time:'2026-11-18T09:30'}];
    return ok(route,{candidates,total:candidates.length});
  }
  if(bindingOnly&&u.pathname==='/api/notice-identity/bind'){
    const request=req.postDataJSON();
    assert.equal(request.binding_context,'planned');
    assert.equal(request.source_record_id,'plan-E');
    assert.equal(request.target_record_id,'target-E');
    if(bindingStatus==='active')return ok(route,{source_record_id:'plan-E',target_record_id:'target-E',active_item_id:'active-E',target_finished:false});
    return ok(route,{binding_pending:true,message:'正在核对飞书源表的实际结束时间和状态。'});
  }
  if(bindingOnly&&u.pathname==='/api/notice-identity/bind-wait'){
    return ok(route,bindingStatus==='done'?{state:'done',target_finished:true,source_record_id:'plan-E',target_record_id:'target-E'}:{state:''});
  }
  if(u.pathname==='/api/workbench/planned-notice-prefill'){
   if(prefillDelay)await new Promise(r=>setTimeout(r,prefillDelay));
   return ok(route,{selected:{source_record_id:'plan-E'},draft:{title:maintenanceTitle},recommendations:[{work_type:'maintenance',source_building:'A',source_title:'EA118机房A楼BA系统资料维护',source_updated_at:'2026-10-13 10:00',suggested_values:{content:'E楼BA资料核验',impact:'对IT业务无影响',reason:'A楼原因不可覆盖',progress:'旧进度不可采用',start_time:'旧日期'},needs_site_confirmation:[]}]});
  }
  if(u.pathname==='/api/polling-sops')return ok(route,{items:[{sop_id:'sop-E',name:'E楼标准工单',version:2,steps:[],mode:'normal'}]});
  if(u.pathname==='/api/signatures/people')return ok(route,{people:[{record_id:'operator-E',name:'操作员'},{record_id:'reviewer-E',name:'审核员'}]});
  if(u.pathname==='/api/notice-attachments'){
   const name=u.searchParams.get('file_name');uploads.push(name);
   if(name==='失败.png'&&uploads.filter(v=>v===name).length===1)return route.fulfill({status:400,json:{ok:false,error:'模拟第二张失败'}});
   return ok(route,{upload_id:'upload-'+name,file_name:name});
  }
  if(u.pathname==='/api/workbench-actions'){
   const payload=req.postDataJSON();
   if(previewOnly){
    sendBodies.push(payload);
    if(previewState==='unmatched')return route.fulfill({status:409,json:{ok:false,error_code:'confirmation_required',details:{kind:'plan_convergence_unmatched',confirmation:'a'.repeat(48),reason:'隔离核对未匹配。'}}});
    return ok(route,{job_id:jobId,initial_phase:'queued'});
   }
   if(recoveryOnly){
    if(!recoveryRequest){
     recoveryRequest=payload;
     return route.fulfill({status:504,json:{ok:false,error:'隔离测试：受理后回执丢失'}});
    }
    assert.deepEqual(payload,recoveryRequest,'retry must reuse exact submission, including the original recipients');
    return ok(route,{job_id:jobId,initial_phase:'queued',draft_version:1});
   }
   if(draftOnly){
    assert.equal(payload.target_record_id,'target-E');
    assert.equal(payload.action,'update');
    assert.equal(payload.submit_draft.expected_version,7);
    assert.equal(payload.submit_draft.fields.progress,'单次提交验证');
    assert.equal(payload.patch.progress,'单次提交验证');
    return ok(route,{job_id:jobId,initial_phase:'queued',draft_version:8});
   }
   assert.equal(payload.source_record_id,'plan-E');assert.equal(payload.patch.reason,'本楼现场原因');assert.equal(payload.patch.content,'E楼BA资料核验');if(!waitingScenario)assert.equal(payload.patch.site_photos.length,2);
   return ok(route,waitingScenario?{job_id:jobId,initial_phase:'event_waiting',event_wait:{message:waitMessage}}:{job_id:jobId,phase:'queued'});
  }
  if(u.pathname==='/api/jobs/'+jobId)return ok(route,{job_id:jobId,phase:jobPhase,event_wait:{message:waitMessage},...jobReceipts});
  if(recoveryOnly&&u.pathname==='/api/jobs/'+jobId+'/retry'){
   recoveryRetries++;jobPhase='success';
   return ok(route,{job_id:jobId,phase:'success'});
  }
  if(u.pathname==='/api/change-confirmations')return ok(route,{can_confirm:true,items:[{target_record_id:'change-A',building_codes:['A'],building:'A楼',title:'A楼不可混入',state:'missing_screenshot'},{target_record_id:'change-E',building_codes:['E'],building:'E楼',title:'E楼待确认',state:'missing_screenshot'}]});
  if(req.method()!=='GET')throw new Error('Unexpected isolated write: '+u.pathname);
  return ok(route,{items:[],records:[],settings:{},available:false});
 });
 page=await context.newPage();page.on('pageerror',e=>errors.push(e.message));if(!recoveryOnly)await page.addInitScript(()=>sessionStorage.clear());
 const goto=async(kind='maintenance')=>{await page.goto(origin+'/assets/workspace-v2/index.html?__page=/workbench-lite&scope=E&month=10月&work_type='+kind);await page.locator('[data-list=planned] .desk-record').first().waitFor();};
 const scrollSection=label=>page.locator({'通告内容':'.v2-notice-pane-form','推荐填写':'[data-notice-section=memory]','照片':'[data-notice-section=photos]'}[label]).scrollIntoViewIfNeeded();
 const pickRobot=()=>page.getByRole('checkbox',{name:'隔离钉钉群',exact:true}).check();
 const open=async()=>{await page.locator('[data-list=planned]').getByRole('button',{name:'开始',exact:true}).click();await page.getByRole('textbox',{name:'名称',exact:true}).waitFor();assert.equal(await page.locator('.v2-notice-pane-tabs').count(),0);assert(await page.getByRole('textbox',{name:'原因',exact:true}).isVisible());assert(await page.locator('[data-notice-section=memory]').isVisible());if(photoRequired)assert(await page.locator('[data-notice-section=photos]').isVisible());assert(await page.getByRole('button',{name:'查找目标通告',exact:true}).isVisible());await scrollSection('推荐填写');};
 if(previewOnly){
  photoRequired=false;previewState='unmatched';
  await page.setViewportSize({width:390,height:844});
  await page.clock.install({time:new Date('2026-10-14T09:59:00+08:00')});
  await page.goto(origin+'/assets/workspace-v2/index.html?__page=/workbench-lite&scope=A&month=10月&work_type=change&record_id=plan-E');
  await page.getByRole('textbox',{name:'内容',exact:true}).fill('待核对的隔离正文');
  await page.getByRole('textbox',{name:'影响',exact:true}).fill('无现场影响');
  await pickRobot();
  const preview=page.getByRole('button',{name:'预览并确认开始',exact:true});
  const send=page.getByRole('button',{name:'确认发送开始',exact:true});
  await preview.click();
  await page.getByText(/发送时仍需确认/).waitFor();
  assert.equal(sendBodies.length,0,'preview does not submit');
  await send.click();
  await page.getByRole('button',{name:'返回核对',exact:true}).click();
  assert.equal(await page.getByRole('textbox',{name:'内容',exact:true}).inputValue(),'待核对的隔离正文');
  previewState='matched';heldPreview=true;
  const inFlight=new Promise(resolve=>trackHeldPreview=resolve);
  await page.getByRole('textbox',{name:'内容',exact:true}).fill('更新后的隔离正文');
  await preview.click();
  await page.getByText(/正在核对智航计划/).waitFor();
  await inFlight;
  assert(await send.isDisabled());
  await page.clock.fastForward(10500);
  await page.getByText(/暂未完成智航核对/).waitFor();
  assert(await send.isEnabled(),'preview timeout falls back to confirmation-time checking');
  await page.getByRole('button',{name:'返回修改',exact:true}).click();
  releasePreview?.();heldPreview=false;releasePreview=null;
  await page.getByRole('textbox',{name:'内容',exact:true}).fill('最终隔离正文');
  await preview.click();
  await page.getByText('智航计划已匹配。',{exact:true}).waitFor();
  assert.deepEqual(previewBodies.map(body=>body.patch.content),['待核对的隔离正文','更新后的隔离正文','最终隔离正文']);
  assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1));
  await page.clock.setFixedTime(new Date('2026-10-14T10:01:00+08:00'));
  await send.click();
  await page.getByRole('status',{name:'通告已受理，后台处理中',exact:true}).waitFor();
  const posted=sendBodies.at(-1);
  assert.equal(posted.operation_id,previewBodies.at(-1).operation_id);
  assert.equal(posted.patch.content,'最终隔离正文');
  assert.equal(posted.actual_action_time,'2026-10-14 10:01','preview must not become the recorded send time');
  assert.equal(posted.patch.response_time,posted.actual_action_time);
  assert.equal(sendBodies.length,2);
  assert.deepEqual(errors,[]);
  await page.screenshot({path:path.join(output,'plan-preview-mobile.png'),fullPage:true});
  console.log('PASS: mobile start preview, explicit unmatched confirmation, timeout fallback, edit/recheck, final click timestamp.');
 }else if(recoveryOnly){
  photoRequired=false;
  await page.goto(origin+'/assets/workspace-v2/index.html?__page=/workbench-lite&scope=E&month=10月&work_type=maintenance&active_item_id=active-E&notice_action=update');
  await page.getByRole('textbox',{name:'影响',exact:true}).fill('隔离恢复验证');
  await pickRobot();
  await page.getByRole('button',{name:'预览并确认更新',exact:true}).click();
  await page.getByRole('button',{name:'确认发送更新',exact:true}).click();
  await page.getByRole('status',{name:'提交结果待核验',exact:true}).waitFor();
  await page.reload();
  const recover=page.getByRole('button',{name:'核验并重试原提交',exact:true});
  await recover.waitFor();
  assert(await recover.isEnabled(),'reopened ambiguous submission uses its saved recipients');
  jobPhase='failed';jobReceipts={error_retryable:true,can_retry:true,error:'隔离测试：多维同步暂时失败'};
  await recover.click();
  const retry=page.getByRole('button',{name:'重试原任务',exact:true});
  await retry.waitFor();
  await page.reload();
  await retry.waitFor();
  assert(await retry.isEnabled(),'reopened failed task can retry its existing job');
  await retry.click();
  await page.getByRole('status',{name:'通告办理完成',exact:true}).waitFor();
  assert.equal(writes.filter(url=>url==='/api/workbench-actions').length,2);
  assert.equal(recoveryRetries,1);
  assert.deepEqual(errors,[]);
  console.log('PASS: after each reload, resume the exact original submission and retry the same failed job.');
 }else if(draftOnly){
  photoRequired=false;jobPhase='uploading';
  jobReceipts={message_first:true,feishu_group_state:'sent',dingtalk_state:'sent',message_delivery_state:'sent'};
  await goto();
  await page.locator('[data-list=ongoing]').getByRole('button',{name:'更新',exact:true}).click();
  await page.getByRole('textbox',{name:'进度',exact:true}).fill('单次提交验证');
  await page.getByRole('textbox',{name:'影响',exact:true}).fill('对IT业务无影响');
  await pickRobot();
  await page.getByRole('button',{name:'预览并确认更新',exact:true}).click();
  const readsBeforeSend=draftReads;
  await page.getByRole('button',{name:'确认发送更新',exact:true}).click();
  await page.getByRole('status',{name:'群消息已送达，多维后台同步中',exact:true}).waitFor();
  assert.equal(draftReads,readsBeforeSend,'submission does not read draft a second time');
  assert.deepEqual(writes,['/api/workbench-actions'],'submission has only one business POST');
  jobPhase='success';
  await page.getByRole('button',{name:'查询进度',exact:true}).click();
  await page.getByRole('status',{name:'通告办理完成',exact:true}).waitFor();
  assert.deepEqual(errors,[]);
  console.log('PASS: checked draft version and submitted in one POST; group delivery and archive states are distinct.');
 }else if(bindingOnly){
  await page.clock.install();
  for(const [width,status] of (pickerAudit?[[1440,'active'],[390,'pending'],[320,'active']]:[[1440,'active'],[390,'pending']])){
   await page.setViewportSize({width,height:width===320?640:900});
   bindingStatus=status;
   await goto();
   await page.locator('[data-list=planned]').getByRole('button',{name:'核验',exact:true}).click();
   const editor=page.locator('.v2-notice-editor');
   await editor.getByText('计划已在进行中，请核对并关联已发通告。').waitFor();
   assert.equal(await editor.getByRole('button',{name:'预览并确认开始',exact:true}).count(),0);
   await editor.getByRole('textbox',{name:'进度',exact:true}).fill('核验期间保留这段草稿');
   const open=editor.getByRole('button',{name:'查找原通告',exact:true});
   const picker=page.locator('.v2-candidate-dialog:visible');
   const search=picker.getByRole('searchbox',{name:'搜索目标通告',exact:true});
   const option=picker.locator('.candidate-row').filter({hasText:targetTitle});
   if(pickerAudit&&width===390){
    for(const retry of [false,true]){
     failTargetLookup=true;await open.click();await picker.getByText('候选读取故障 · 隔离测试',{exact:false}).waitFor();
     if(retry){await picker.getByRole('button',{name:'重试',exact:true}).click();await picker.getByText('共 509 条',{exact:true}).waitFor();}
     await page.keyboard.press('Escape');await picker.waitFor({state:'hidden'});
     assert.equal(await editor.getByRole('textbox',{name:'进度',exact:true}).inputValue(),'核验期间保留这段草稿');
    }
   }
   const beforeBind=writes.filter(url=>url==='/api/notice-identity/bind').length;
   const started=performance.now();
   await open.click();await search.waitFor();
   await picker.getByText(pickerAudit?'共 509 条':'共 1 条',{exact:true}).waitFor();
   const first=picker.locator('.candidate-row').first();await first.waitFor();assert(await first.isEnabled());
   const readyMs=performance.now()-started;
   if(pickerAudit){await search.fill('ｅａ118 E楼 旁滤');await picker.getByText('共 1 条',{exact:true}).waitFor();}
   await option.click();await picker.waitFor({state:'hidden'});
   await editor.getByRole('button',{name:'核对并保存关联',exact:true}).waitFor();
   const selectedMs=performance.now()-started;
   assert.equal(writes.filter(url=>url==='/api/notice-identity/bind').length,beforeBind);
   const reopen=editor.getByRole('button',{name:'重新选择目标通告',exact:true});
   await reopen.click();await search.waitFor();await picker.getByText(pickerAudit?'共 509 条':'共 1 条',{exact:true}).waitFor();
   const fullListGeometry=await picker.evaluate(el=>{
    const list=el.querySelector('.candidate-list'),footer=el.querySelector('.n-card__footer,.n-card-footer'),next=el.querySelector('.n-pagination-item--button:last-child');
    const rect=node=>{const r=node?.getBoundingClientRect();return r?{top:r.top,bottom:r.bottom,left:r.left,right:r.right}:null;};
    const r=next?.getBoundingClientRect();
    return {card:rect(el),footer:rect(footer),list:rect(list),viewportHeight:innerHeight,scrollOverflow:list.scrollHeight-list.clientHeight,
      nextClickable:!!r&&next.contains(document.elementFromPoint(r.x+r.width/2,r.y+r.height/2))};
   });
   if(pickerAudit){
    assert(fullListGeometry.scrollOverflow>0&&fullListGeometry.nextClickable,'paginated list scrolls independently and next page remains reachable at '+width);
    await page.screenshot({path:path.join(output,'target-list-'+width+'.png'),animations:'disabled'});
   }
   let enumerated=0;
   if(pickerAudit&&width===1440){
    const observed=[];
    const rows=picker.locator('.candidate-row');
    const next=picker.locator('.n-pagination-item--button').last();
    for(let index=0;index<43;index++){
     const titles=await rows.locator('strong').allTextContents();
     assert.equal(titles.length,index===42?5:12);
     assert.equal(await rows.evaluateAll(elements=>elements.every(button=>!button.disabled)),true);
     observed.push(...titles);
     if(index!==42){await next.click();await rows.first().locator('strong').getByText(otherTargets[(index+1)*12].title,{exact:true}).waitFor();}
    }
    assert.deepEqual(observed,[...otherTargets.map(row=>row.title),targetTitle]);enumerated=observed.length;
   }else if(pickerAudit){await search.fill('ｅａ118 E楼 旁滤');await picker.getByText('共 1 条',{exact:true}).waitFor();}
   await option.waitFor();
   assert(await option.evaluate(el=>el.scrollWidth<=el.clientWidth+1&&el.scrollHeight<=el.clientHeight+1),'full target title at '+width);
   await option.getByText('E楼',{exact:true}).waitFor();await option.getByText(status==='active'?'开始':'结束',{exact:true}).waitFor();
   await option.getByText('2026-11-18 09:30',{exact:true}).waitFor();
   const modalName=await page.getByRole('dialog',{name:'选择目标通告',exact:true}).count();
   const geometry=await picker.evaluate(el=>{
    const rect=el.getBoundingClientRect(),list=el.querySelector('.candidate-list'),content=list.parentElement;
    return {x:rect.x,right:rect.right,y:rect.y,bottom:rect.bottom,width:innerWidth,height:innerHeight,pageWidth:document.documentElement.scrollWidth,scrollOverflow:list.scrollHeight-list.clientHeight,contentClass:content.className,contentDisplay:getComputedStyle(content).display,mainScroll:getComputedStyle(list).overflowY};
   });
   assert(geometry.x>=-1&&geometry.right<=width+1&&geometry.pageWidth<=width+1,'candidate card fits horizontally');
   pickerEvidence.push({width,total:pickerAudit?509:1,enumerated,readyMs:Number(readyMs.toFixed(1)),selectedMs:Number(selectedMs.toFixed(1)),modalName,geometry,fullListGeometry});
   await picker.screenshot({path:path.join(output,'target-full-title-'+width+'.png'),animations:'disabled'});
   await option.click();await picker.waitFor({state:'hidden'});
   await editor.getByRole('button',{name:'核对并保存关联',exact:true}).click();
   assert.equal(writes.filter(url=>url==='/api/notice-identity/bind').length,beforeBind);
   await page.getByRole('button',{name:'确认关联并重新读取',exact:true}).click();
   if(status==='active'){
    await editor.getByRole('button',{name:'预览并确认更新',exact:true}).waitFor();
    assert.equal(await editor.getByRole('radio',{name:'结束',exact:true}).count(),1);
   }else{
    await editor.getByText('正在核对飞书源表的实际结束时间和状态。').waitFor();
    bindingStatus='done';
    await page.clock.fastForward(16000);
    await editor.getByText('已绑定原通告，原通告已结束。').waitFor();
    assert.equal(await editor.getByRole('radiogroup',{name:'本次操作'}).count(),0);
   }
   assert.equal(await editor.getByRole('textbox',{name:'进度',exact:true}).inputValue(),'核验期间保留这段草稿');
   assert.equal(await editor.getByText('计划已在进行中，请核对并关联已发通告。').count(),0);
   assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1));
   await page.screenshot({path:path.join(output,'planned-binding-'+status+'.png'),fullPage:true});
  }
  assert.equal(writes.filter(url=>url==='/api/notice-identity/bind').length,pickerAudit?3:2);
  assert(!writes.includes('/api/workbench-actions'));
  await writeFile(path.join(output,'target-picker.json'),JSON.stringify({pickerEvidence,writes,errors},null,2));
  if(pickerAudit)assert(pickerEvidence.every(row=>row.readyMs<2000&&row.selectedMs<2000),'each viewport opens all candidates and selects one in under 2 seconds');
  if(process.argv.includes('--require-named-picker'))assert(pickerEvidence.every(row=>row.modalName===1),'expose exactly one named 选择目标通告 dialog in the accessibility tree');
  assert.deepEqual(errors,[]);
  console.log('PASS: verify started plan, bind exact target, preserve local draft, refresh delayed closure, no extra notice send.');
 }else{
 await goto();
 const period=new Date(Date.now()+8*3600000).toISOString().slice(0,7);
 assert.equal(await page.locator('.v2-notice-heading h1').isVisible(),false,'navigation already names this module');
 assert.equal(await page.getByLabel('计划月份',{exact:true}).count(),0);
 assert((await page.locator('[data-list=planned]').innerText()).includes(period+'计划'),'a stale link must open the current Beijing year and month');
 assert((await page.locator('[data-list=planned]').innerText()).includes(period.slice(0,4)+'年'+Number(period.slice(-2))+'月'));
 await goto();await open();await page.getByRole('button',{name:'采用这组空白项',exact:true}).waitFor();
 await page.screenshot({path:path.join(output,'cross-building-recommendations.png'),fullPage:true});
 assert.equal(await page.locator('.v2-notice-field-grid [data-notice-field]').first().getAttribute('data-notice-field'),'content','missing fields appear before prefilled title');
 await page.getByRole('button',{name:'采用这组空白项',exact:true}).click();
 assert.equal(await page.getByRole('textbox',{name:'内容',exact:true}).inputValue(),'E楼BA资料核验');
 assert.equal(await page.locator('.v2-notice-field-grid [data-notice-field]').first().getAttribute('data-notice-field'),'content','filling a missing field does not move it away from the cursor');
 assert.equal(await page.getByRole('button',{name:'展开其它字段',exact:true}).count(),0);assert.equal(await page.getByRole('textbox',{name:'原因',exact:true}).inputValue(),'本楼现场原因');
 assert.equal(await page.getByRole('textbox',{name:'进度',exact:true}).inputValue(),'现场检查已完成');
 await pickRobot();await scrollSection('照片');await page.getByLabel('添加现场照片',{exact:true}).setInputFiles([{name:'成功.png',mimeType:'image/png',buffer:Buffer.from('fixture1')},{name:'失败.png',mimeType:'image/png',buffer:Buffer.from('fixture2')}]);
 await page.getByRole('button',{name:'重试此张',exact:true}).waitFor();await page.getByRole('button',{name:'预览并确认开始',exact:true}).click();await page.getByRole('alert').filter({hasText:'还有图片未上传成功'}).waitFor();
 await page.getByRole('button',{name:'重试此张',exact:true}).click();await page.locator('.v2-photo-queue').waitFor({state:'detached'});
 assert.deepEqual(uploads,['成功.png','失败.png','失败.png']);assert.equal(await page.locator('[data-notice-upload-kind=site] figure').count(),2);
 await page.screenshot({path:path.join(output,'missing-recommendation-desktop.png'),fullPage:true});
 await page.getByRole('button',{name:'预览并确认开始',exact:true}).click();await page.getByLabel('发送前确认',{exact:true}).waitFor();assert(!writes.includes('/api/workbench-actions'));
 await page.getByRole('button',{name:'确认发送开始',exact:true}).click();await page.getByRole('status',{name:'通告已受理，后台处理中',exact:true}).waitFor();
 assert.equal(await page.getByRole('textbox',{name:'内容',exact:true}).count(),0,'accepted jobs show results, not a locked form');
 jobPhase='success';await page.getByRole('button',{name:'查询进度',exact:true}).click();await page.getByRole('status',{name:'通告办理完成',exact:true}).waitFor();
 await page.getByRole('button',{name:'返回列表',exact:true}).click();
 await goto('change');await page.getByRole('button',{name:'更多办理',exact:true}).click();await page.getByText('阿里截图确认',{exact:true}).click();await page.getByRole('heading',{name:'E楼待确认',exact:true}).waitFor();assert.equal(await page.getByText('A楼不可混入',{exact:true}).count(),0);
 await page.getByRole('button',{name:'关闭',exact:true}).click();
 await page.evaluate(()=>sessionStorage.clear());prefillDelay=900;await goto();await open();await scrollSection('通告内容');await page.getByRole('textbox',{name:'内容',exact:true}).fill('用户先填的内容');
 await scrollSection('推荐填写');await page.getByRole('button',{name:'采用这组空白项',exact:true}).click();assert.equal(await page.getByRole('textbox',{name:'内容',exact:true}).inputValue(),'用户先填的内容');
 await page.getByRole('textbox',{name:'内容',exact:true}).fill('');assert.equal(await page.locator('.v2-notice-memory').getByRole('button',{name:'采用',exact:true}).count(),0,'clearing a touched field does not restore suggestions');
 await page.getByRole('textbox',{name:'名称',exact:true}).fill('另一条通告');await scrollSection('推荐填写');await page.getByText('名称或楼栋已修改，原计划的推荐已停用。',{exact:true}).waitFor();
 await page.locator('.v2-notice-editor-footer').getByRole('button',{name:'关闭',exact:true}).click();await page.getByRole('button',{name:'保留副本并离开',exact:true}).click();
 await page.evaluate(()=>sessionStorage.clear());useSop=true;prefillDelay=0;await goto();await open();await page.locator('[data-notice-section=sop] .lhs-sop .n-select').waitFor();
 await page.locator('.v2-notice-editor-footer').getByRole('button',{name:'关闭',exact:true}).click();await page.locator('.v2-notice-editor').waitFor({state:'detached'});assert.equal(await page.getByRole('button',{name:'保留副本并离开',exact:true}).count(),0,'displaying SOP defaults is not an unsaved user edit');
 await open();await pickRobot();await page.getByRole('button',{name:'采用这组空白项',exact:true}).click();
 await page.getByRole('button',{name:'预览并确认开始',exact:true}).click();await page.getByRole('alert').filter({hasText:'请完成本次工单'}).waitFor();
 await page.getByRole('button',{name:'选择工单及人员',exact:true}).click();
 await page.locator('.lhs-sop .n-select').click();await page.locator('.n-base-select-option').getByText('E楼标准工单',{exact:true}).click();
 await page.waitForFunction(()=>[...document.querySelectorAll('.n-base-select-menu')].every(el=>!el.getClientRects().length));
 await page.locator('.lhs-people .n-select').first().click();await page.locator('.n-base-select-menu:visible').getByText('操作员',{exact:true}).click();
 await page.waitForFunction(()=>[...document.querySelectorAll('.n-base-select-menu')].every(el=>!el.getClientRects().length));
 await page.locator('.lhs-people .n-select').last().click();await page.locator('.n-base-select-menu:visible').getByText('审核员',{exact:true}).click();
 await page.waitForFunction(()=>[...document.querySelectorAll('.n-base-select-menu')].every(el=>!el.getClientRects().length));
 await page.getByRole('button',{name:'预览并确认开始',exact:true}).click();await page.getByLabel('发送前确认',{exact:true}).waitFor();
 await page.getByRole('button',{name:'返回修改',exact:true}).click();await scrollSection('通告内容');await page.setViewportSize({width:390,height:844});await page.screenshot({path:path.join(output,'missing-recommendation-mobile.png'),fullPage:true});
 assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth+1),false);
 await page.setViewportSize({width:1440,height:1000});useSop=false;await goto();await page.locator('[data-list=ongoing]').getByRole('button',{name:'结束',exact:true}).click();await page.getByRole('textbox',{name:'影响',exact:true}).fill('对IT业务无影响');
 await page.getByRole('button',{name:'预览并确认结束',exact:true}).click();await page.getByRole('button',{name:'补充现场照片',exact:true}).click();
 const section=await page.locator('[data-notice-section=photos]').boundingBox();assert(section.y>0&&section.y<900,'missing-photo link locates the photo section');
 assert.equal(await page.getByLabel('发送前确认',{exact:true}).count(),0,'missing photo cannot submit');
 for(const width of [1440,390]){
  await page.evaluate(()=>sessionStorage.clear());await page.setViewportSize({width,height:width===390?844:1000});
  await page.emulateMedia({reducedMotion:'no-preference'});waitingScenario=true;photoRequired=false;jobPhase='event_waiting';jobId='job-wait-'+width;
  const before=writes.filter(v=>v==='/api/workbench-actions').length;
  await goto();await open();await pickRobot();await page.getByRole('button',{name:'采用这组空白项',exact:true}).click();
  await page.getByRole('button',{name:'预览并确认开始',exact:true}).click();await page.getByRole('button',{name:'确认发送开始',exact:true}).click();
  await page.getByRole('status',{name:'已排队，等待事件结束',exact:true}).waitFor();
  const popup=page.locator('.n-dialog').filter({hasText:'事件优先：通告已排队'});await popup.waitFor();assert((await popup.innerText()).includes('隔离测试事件'));
  await page.waitForTimeout(450);
  await page.screenshot({path:path.join(output,'event-wait-'+width+'.png'),fullPage:true});
  await page.getByRole('button',{name:'知道了，保留排队',exact:true}).click();
  assert.equal(await page.locator('.v2-notice-task-result .n-spin').count(),0,'waiting is not an upload spinner');
  await page.waitForTimeout(1400);assert.equal(await page.locator('[data-v2-action=success],[data-v2-action=pending]').count(),0,'waiting never claims success or stays busy');
  await page.getByRole('button',{name:'查询进度',exact:true}).click();assert.equal(await popup.count(),0,'one popup per task');
  await page.getByRole('button',{name:/返回列表/}).click();await page.locator('[data-list=planned]').getByRole('button',{name:'开始',exact:true}).click();
  await page.getByRole('status',{name:'已排队，等待事件结束',exact:true}).waitFor();
  assert.equal(writes.filter(v=>v==='/api/workbench-actions').length,before+1,'reopening a held task does not submit again');
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth+1),false);
  jobPhase='success';await page.getByRole('button',{name:'查询进度',exact:true}).click();await page.getByRole('status',{name:'通告办理完成',exact:true}).waitFor();
 }
 assert.deepEqual(errors,[]);console.log('PASS: notice editing, attachments, SOP, event waiting/resume on desktop and mobile, no duplicate submit or false success. All writes mocked.');
 }
}catch(e){if(page){await page.screenshot({path:path.join(output,'experience-error.png'),fullPage:true});console.error(errors,await page.locator('.n-modal').allTextContents());}throw e;}finally{await browser.close();await server.close();}
