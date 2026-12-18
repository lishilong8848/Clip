import assert from 'node:assert/strict';
import {build} from 'esbuild';
import {fileURLToPath} from 'node:url';
globalThis.window=Object.assign(new EventTarget(),{location:new URL('http://fixture.local/assets/workspace-v2/index.html')});
window.history={pushState(_a,_b,url){window.location=new URL(url);},replaceState(_a,_b,url){window.location=new URL(url);}};
const result=await build({entryPoints:[fileURLToPath(new URL('../src/workspace-v2/navigation.ts',import.meta.url))],bundle:true,write:false,format:'esm'});
const {navigate,registerNavigationGuard,navigateBack,moduleBackTarget,runNavigationAction}=await import('data:text/javascript;base64,'+Buffer.from(result.outputFiles[0].text).toString('base64'));
let actionRuns=0,continueAction;
const actionGuard=registerNavigationGuard((_target,proceed)=>{continueAction=proceed;return false;});
runNavigationAction('/?login=password',()=>actionRuns++);assert.equal(actionRuns,0,'account switch must preserve unsaved work');
actionGuard();continueAction();assert.equal(actionRuns,1);
let calls=[],resume;
const first=registerNavigationGuard(()=>{calls.push('draft');return false;});
const second=registerNavigationGuard(()=>{calls.push('idle');return true;});
navigate('/learning');assert.deepEqual(calls,['idle','draft']);assert(!window.location.search.includes('learning'));
second();const third=registerNavigationGuard((_target,proceed)=>{calls.push('confirm');resume=proceed;return false;});
calls=[];navigate('/learning');assert.deepEqual(calls,['confirm']);resume();assert.deepEqual(calls,['confirm','draft']);assert(!window.location.search.includes('learning'));
first();resume();assert(window.location.search.includes('learning'),'resume must still honor remaining guards');third();
const blocked=registerNavigationGuard(()=>false);navigate('/cabinet-power');assert(window.location.search.includes('learning'));blocked();navigate('/cabinet-power');assert(window.location.search.includes('cabinet-power'));
const logical=value=>new URL(value,'http://fixture.local');
assert.equal(moduleBackTarget('/',logical('/knowledge-base')),null);
assert.equal(moduleBackTarget('/knowledge-base',logical('/document-library')),null);
assert.equal(moduleBackTarget('/document-library',logical('/knowledge-base')),null);
assert.equal(moduleBackTarget('/',logical('/learning?view=overview&scope=A&person_id=p1')),'/learning?scope=A');
assert.equal(moduleBackTarget('/learning?view=overview&scope=A',logical('/learning?view=overview&scope=A&person_id=p1')),'/learning?view=overview&scope=A');
assert.equal(moduleBackTarget('/cabinet-power',logical('/cabinet-power?scope=A')),null);
assert.equal(moduleBackTarget('/cabinet-power',logical('/cabinet-power/batches?scope=A&batch_id=b1')),'/cabinet-power?scope=A');
assert.equal(moduleBackTarget('/',logical('/critical-guard?scope=A&mode=admin')),'/critical-guard?scope=A');
assert.equal(moduleBackTarget('/drill-management',logical('/drill-management?scope=E&mode=admin')),'/drill-management?scope=E');
assert.equal(moduleBackTarget('/',logical('/?account=password')),'/?view=my');
assert.equal(moduleBackTarget('/engineer/mop',logical('/repair-status?scope=B')),'/repair-management?scope=B');
assert.equal(moduleBackTarget('/',logical('/polling-work-order/steps?token=fixture')),'/polling-work-order?token=fixture');
navigate('/drill-management?scope=A&mode=admin');navigateBack('/');assert(window.location.search.includes('drill-management'));assert(window.location.search.includes('scope=A'));assert(!window.location.search.includes('admin'));
const registry=await build({entryPoints:[fileURLToPath(new URL('../src/workspace-v2/modules.ts',import.meta.url))],bundle:true,write:false,format:'esm'});
const {modules,navigationModules,userNavigationModules,moduleForRoute,modulePermission,moduleUrl,settingsPermissions}=await import('data:text/javascript;base64,'+Buffer.from(registry.outputFiles[0].text).toString('base64'));
const permissions=await build({entryPoints:[fileURLToPath(new URL('../src/api/modulePermissions.ts',import.meta.url))],bundle:true,write:false,format:'esm'});
const {allowedSettingsFor,missingReadGrants,setModulePermissions,canUseModule}=await import('data:text/javascript;base64,'+Buffer.from(permissions.outputFiles[0].text).toString('base64'));
const entriesFor=(grants,extra={})=>userNavigationModules({role:'building',modules:grants,...extra}).map(m=>m.id);
for(const item of modules){
  const grant=item.permission||item.id;
  const entries=userNavigationModules({role:'admin',modules:[grant],tool_management_enabled:true});
  if(item.id==='assistant'){assert.equal(entries.length,0);continue}
  assert.equal(entries.length,1,'one entry per grant: '+grant);
  assert.equal(moduleForRoute(logical(entries[0].path)),item.id,'round-trip: '+grant);
}
for(const [tab,id] of Object.entries(settingsPermissions)){
  const expected=id==='alarm_scan_status'?['alarm-scan','alarm-auto']:[tab];
  assert.deepEqual(allowedSettingsFor({role:'admin',modules:[id]}),expected);
  assert.deepEqual(allowedSettingsFor({role:'building',modules:[id],can_manage_accounts:false}),[]);
  assert.deepEqual(allowedSettingsFor({role:'admin',modules:[id],impersonation:{}}),[]);
}
for(const suffix of ['','_read','_manage']){
  const grants=['inventory_stocktake'+suffix];
  setModulePermissions(grants);
  assert.ok(canUseModule('inventory_stocktake'));
  assert.deepEqual(entriesFor(grants),['inventory_stocktake']);
  assert.deepEqual(missingReadGrants([...grants,'inventory_stocktake_confirm']),[]);
}
for(const action of ['confirm','update','export','delete','create']){
  const grants=['inventory_stocktake_'+action];
  setModulePermissions(grants);
  assert.equal(canUseModule('inventory_stocktake'),false);
  assert.deepEqual(entriesFor(grants),[]);
  assert.equal(missingReadGrants(grants).length,1);
}
assert.equal(missingReadGrants(['notice_time_edit']).length,1);
assert.deepEqual(missingReadGrants(['notice_time_edit','notice_timeline']),[]);
assert.deepEqual(entriesFor(['tool_management']),[]);
assert.deepEqual(entriesFor(['tool_management'],{tool_management_enabled:true}),['tool_management']);
assert.deepEqual(entriesFor(['inventory_stocktake_read','knowledge','accounts','handover'],{impersonation:{}}),['inventory_stocktake']);
assert.deepEqual(entriesFor(['notice_timeline','notice_time_edit'],{level:'L3',impersonation:{}}),['notice_timeline']);
assert.deepEqual(entriesFor(['notice_time_edit'],{level:'L3',impersonation:{}}),[]);
for(const item of modules.filter(item=>!['accounts','notice_history','assistant'].includes(item.id))){
  const entries=entriesFor([item.permission||item.id],{level:'L3',tool_management_enabled:true});
  assert.deepEqual(entries,[item.id==='maintenance'||['change','repair','polling','adjust','power'].includes(item.id)?'notices':item.id],`supervisor granted entry: ${item.id}`);
}
assert.equal(moduleForRoute(logical('/workbench-lite')),'all');
assert.equal(moduleForRoute(logical('/document-library')),'documents');
assert.equal(modulePermission('documents'),'documents');
assert.deepEqual(navigationModules(['knowledge']).map(item=>item.id),['knowledge']);
assert.deepEqual(navigationModules(['documents','signatures']).map(item=>item.id),['documents','signatures']);
assert.deepEqual(navigationModules([]).map(item=>item.id),[],'signed-in users need a grant for each module');
assert.equal(navigationModules(['learning']).some(item=>['knowledge','documents'].includes(item.id)),false);
assert.equal(moduleUrl(modules.find(item=>item.id==='documents'),'H'),'/document-library');
const specialIds=['risk_inspection','tool_management','eop_scenarios','dingtalk_sync','work_handover'];
assert.deepEqual(modules.filter(item=>item.group==='专项功能').map(item=>item.id),specialIds);
assert.equal(modules.find(item=>item.id==='learning').group,'学习与资料');
for(const [id,route,scoped,group] of [['risk_inspection','/risk-inspections',true,'专项功能'],['plan_convergence','/plan-convergence',true,'待下架功能'],['work_handover','/work-handover',false,'专项功能'],['learning','/learning',false,'学习与资料']]){
  const entries=navigationModules([id]);
  assert.deepEqual(entries.map(item=>item.id),[id],id+': a module grant does not expose unrelated entries');
  const entry=entries.find(item=>item.id===id);
  assert.equal(entry.group,group);
  assert.equal(modulePermission(id),id,id+': moving navigation never changes the required permission');
  assert.equal(moduleForRoute(logical(route)),id);
  assert.equal(moduleUrl(entry,'B'),route+(scoped?'?scope=B':''));
  assert.equal(moduleBackTarget('/?entry=special',logical(route)),null,id+': legacy parent must not escape the V2 module');
}
for(const allowed of [[],['learning'],['critical_guard'],['daily'],['knowledge']]){
  assert.deepEqual(navigationModules(allowed).filter(item=>item.group==='专项功能'),[],JSON.stringify(allowed)+': no special grant means no special navigation');
}
const legacy=await build({entryPoints:[fileURLToPath(new URL('../src/scopeHomeUtils.ts',import.meta.url))],bundle:true,write:false,format:'esm'});
const {SCOPE_HOME_MODULE_CARDS:cards,SCOPE_HOME_SPECIAL_ENTRIES:special,SCOPE_HOME_TOOL_ENTRIES:tools,SCOPE_HOME_ENTRY_CONFIGS:configs}=await import('data:text/javascript;base64,'+Buffer.from(legacy.outputFiles[0].text).toString('base64'));
assert.equal(cards[0].key,'pre_shift','legacy checklist remains the first card before permission filtering');
assert.equal(cards.filter(item=>item.key==='pre_shift').length,1);
assert.equal(cards.find(item=>item.key==='special').title,'专项功能');
assert.deepEqual(special.map(item=>item.key),['risk_inspection','work_handover','learning','plan_convergence']);
assert.deepEqual(tools.map(item=>item.key),['knowledge','documents','daily','power','polling','adjust','handover']);
assert.equal(configs.special.title,'专项任务');
assert.equal(configs.risk_inspection.kicker,'专项功能');
console.log('PASS: navigation guards, special-group membership and single-grant isolation, legacy card/tool registry, unchanged routes/permissions, module-only returns and scope/token preservation.');
