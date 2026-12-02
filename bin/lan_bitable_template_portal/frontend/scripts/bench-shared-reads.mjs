import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { build } from 'esbuild';

const root=fileURLToPath(new URL('..',import.meta.url));
const baseline=process.env.CLIPFLOW_READ_BENCH_SOURCE;
const bundle=await build({stdin:{
  contents:`export * as legacy from './src/api/client'; export * as workspace from './src/workspace-v2/client';`,
  resolveDir:root,
},bundle:true,format:'esm',write:false,plugins:[{name:'isolated-reads',setup(api){
  api.onResolve({filter:/\/actionMotion$/},()=>({path:'motion',namespace:'benchmark'}));
  api.onLoad({filter:/.*/,namespace:'benchmark'},()=>({contents:'export const trackButtonRequest = promise => promise;'}));
  if (baseline) api.onLoad({filter:/[\\/](api[\\/](client|readCache)|workspace-v2[\\/]client)\.ts$/},async ({path})=>({
    contents:await readFile(join(baseline,path.split(/[\\/]/).slice(-2).join('-')),'utf8'),loader:'ts',
  }));
}}]});
globalThis.window=Object.assign(new EventTarget(),{
  location:new URL('http://fixture.local/'),setTimeout,clearTimeout,
});
globalThis.location=window.location;
globalThis.document={};

const rows=Array.from({length:800},(_,i)=>({
  id:'rec'+i,building:['H','A','B','C','D','E'][i%6],description:`隔离通告 ${i} · `+'检查计划、变更时间、维修进展。'.repeat(11),
  status:i%2?'进行中':'待办理',detail:{start:'2026-12-02 10:00:00',end:null,attachments:[{name:'附件.pdf',id:'file'+i}]},
}));
const payload=JSON.stringify({ok:true,data:{records:rows,total:rows.length}});
const tiny='{"ok":true,"data":{"total":0,"records":[]}}';
let fetches=0,now=Date.now();
Date.now=()=>now;
globalThis.fetch=async url=>{
  assert(String(url).startsWith('/api/'));
  fetches++;
  return new Response(url.startsWith('/api/fixture-detail/')?tiny:payload,{headers:{'content-type':'application/json'}});
};
const {legacy,workspace}=await import('data:text/javascript;base64,'+Buffer.from(bundle.outputFiles[0].text).toString('base64'));
legacy.setReadCacheIdentity('bench-account');
const local='/api/repair-management/records?scope=A';
const quick='/api/workbench?scope=A&work_type=maintenance';
const people='/api/repair-management/people?scope=A';
const check=result=>{assert.equal(result.records.length,800);assert.equal(result.records.at(-1).id,'rec799');};
const startCounters={parse:JSON.parse,stringify:JSON.stringify,clone:structuredClone};
const scenarios={
  legacyCold:async i=>check(await legacy.requestJson(local+'&page='+i)),
  workspaceCold:async i=>check(await workspace.requestJson(local+'&page='+i)),
  legacyShared:async i=>(await Promise.all(Array.from({length:6},()=>legacy.requestJson(local+'&page='+i)))).forEach(check),
  workspaceShared:async i=>(await Promise.all(Array.from({length:6},()=>workspace.requestJson(local+'&page='+i)))).forEach(check),
  legacyWarm:async()=>check(await legacy.requestJson(local)),
  workspaceWarm:async()=>check(await workspace.requestJson(local)),
  workspaceQuickExpired:async()=>{now+=31000;check(await workspace.requestJson(quick));},
  peopleExpired:async()=>{now+=31000;check(await legacy.requestPeople(people));},
  uncachedDetail:async i=>assert.equal((await workspace.requestJson('/api/fixture-detail/'+i,{cache:'no-store'})).total,0),
};
const results={fixture:{rows:rows.length,bytes:Buffer.byteLength(payload),sha256:createHash('sha256').update(payload).digest('hex')},scenarios:{}};
for(const [name,run] of Object.entries(scenarios)){
  const samples=[];
  for(let sample=-1;sample<7;sample++){
    legacy.invalidateReadCache();
    if (name.endsWith('Warm')) check(await legacy.requestJson(local));
    if (name==='workspaceQuickExpired') check(await workspace.requestJson(quick));
    if (name==='peopleExpired') check(await legacy.requestPeople(people));
    const calls={parse:0,stringify:0,clone:0,fetch:0};
    JSON.parse=(value,...args)=>{if(typeof value==='string'&&value.length>100_000)calls.parse++;return startCounters.parse(value,...args);};
    JSON.stringify=(value,...args)=>{if(value?.records?.length===800)calls.stringify++;return startCounters.stringify(value,...args);};
    globalThis.structuredClone=(value,...args)=>{if(value?.records?.length===800)calls.clone++;return startCounters.clone(value,...args);};
    const fetchStart=fetches;
    const iterations=name==='uncachedDetail'?1000:30;
    try {
      const start=performance.now();
      for(let i=0;i<iterations;i++)await run(i+1);
      calls.fetch=fetches-fetchStart;
      if(sample>=0)samples.push({ms:+(performance.now()-start).toFixed(2),calls});
    } finally {
      JSON.parse=startCounters.parse; JSON.stringify=startCounters.stringify; globalThis.structuredClone=startCounters.clone;
    }
  }
  const times=samples.map(sample=>sample.ms).sort((a,b)=>a-b);
  results.scenarios[name]={medianMs:times[3],minMs:times[0],maxMs:times.at(-1),calls:samples[0].calls};
}
console.log(JSON.stringify(results,null,2));
