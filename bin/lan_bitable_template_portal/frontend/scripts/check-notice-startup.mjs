import assert from 'node:assert/strict';
import { build } from 'esbuild';

const { outputFiles }=await build({
  entryPoints:['src/workspace-v2/noticeListStartup.ts'],bundle:true,format:'esm',write:false,
});
const {startInitialNoticeRead}=await import('data:text/javascript;base64,'+Buffer.from(outputFiles[0].text).toString('base64'));
globalThis.document={hidden:false};
globalThis.window={setTimeout};
const sent=[];
globalThis.fetch=async(path,options)=>{
  sent.push({path,options});
  return Response.json({ok:true,data:{records:[{id:'plan'}],ongoing:[{id:'active'}],source_snapshot_ready:true}});
};
const user={open_id:'fixture',role:'operator',category:'engineer',modules:['maintenance']};
const status={logged_in:true,user,scope_options:[{value:'A'},{value:'ALL'}]};
const auth=(data=status)=>Promise.resolve(Response.json({ok:true,data}));
const signal=()=>new AbortController().signal;
const url=query=>new URL('https://fixture.invalid/assets/workspace-v2/index.html?__page=%2Fworkbench-lite&'+query);
for(const scope of ['A','ALL']){
  const take=startInitialNoticeRead(url('scope='+scope+'&work_type=maintenance&records_page=2'),auth(),signal());
  const result=await take();
  const path=new URL(result.path,'https://fixture.invalid');
  assert.equal(result.account,user.open_id);
  assert.equal(path.pathname,'/api/workbench');
  assert.equal(path.searchParams.get('scope'),scope);
  assert.equal(path.searchParams.get('records_page'),'2');
  assert.equal(path.searchParams.get('records_page_size'),'20');
  assert.equal(path.searchParams.get('ongoing_page_size'),'20');
  assert.equal(path.searchParams.get('profession_view'),'own');
  assert.equal(path.searchParams.get('sections'),'records,ongoing');
  assert.equal(take(),undefined,'startup result can be consumed only once');
}
assert.equal(sent.length,2);
for(const [query,identity] of [
  ['scope=E',status],['scope=ALL&work_type=event',status],['scope=A&work_type=repair',status],
  ['scope=ALL&buildings=A,B',status],['scope=A&record_id=existing',status],
  ['scope=A',{...status,logged_in:false}],['scope=A',{...status,user:{...user,modules:[]}}],
  ['scope=A',{...status,user:{...user,impersonation:{id:'fixture-delegation'}}}],
  ['scope=A',{...status,user:{...user,role:'guest'}}],
]){
  const take=startInitialNoticeRead(url(query),auth(identity),signal());
  assert.equal((await take?.())??null,null);
}
assert.equal(sent.length,2,'no speculative reads for denied scopes, other routes or delegated sessions');
const defaultCampus=startInitialNoticeRead(url('work_type=all'),auth(status),signal());
assert.equal(new URL((await defaultCampus()).path,'https://fixture.invalid').searchParams.get('scope'),'ALL');
globalThis.localStorage={getItem:()=>JSON.stringify({notices:'A'})};
const remembered=startInitialNoticeRead(url('work_type=maintenance'),auth(status),signal());
assert.equal(new URL((await remembered()).path,'https://fixture.invalid').searchParams.get('scope'),'A');
delete globalThis.localStorage;
globalThis.fetch=async(path)=>{
  const query=new URL(path,'https://fixture.invalid').searchParams;
  assert.equal(query.get('buildings'),'A,B');assert.equal(query.get('records_page'),'1');assert.equal(query.get('records_page_size'),'41');
  return Response.json({ok:true,data:{partitions:{A:{records:[],ongoing:[]},B:{records:[],ongoing:[]}}}});
};
const batch=startInitialNoticeRead(url('scope=A&buildings=A,B&records_page=2'),auth({...status,scope_options:[...status.scope_options,{value:'B'}]}),signal());
assert.deepEqual(Object.keys((await batch()).data.partitions),['A','B']);
globalThis.fetch=async()=>Response.json({ok:true,data:{records:[],source_snapshot_ready:false}});
const incomplete=startInitialNoticeRead(url('scope=A'),auth(),signal());
assert.equal(await incomplete(),null,'incomplete snapshots fall back to the normal read');
console.log('PASS: authenticated single-building and campus startup, exact filters and scope, one-shot consumption and safe fallback');
