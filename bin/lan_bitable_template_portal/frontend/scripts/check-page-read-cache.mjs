import assert from 'node:assert/strict';
import {build} from 'esbuild';
import {fileURLToPath} from 'node:url';

const target = new EventTarget();
globalThis.window = Object.assign(target, {
  location: { origin: 'http://fixture', pathname: '/', search: '', assign() {} },
  setTimeout, clearTimeout,
});
globalThis.location=window.location;
const compiled=await build({
  stdin:{resolveDir:fileURLToPath(new URL('../src/',import.meta.url)),contents:`
    export * as cache from './api/readCache';
    export * as client from './api/client';
    export * as workspace from './workspace-v2/client';`},
  bundle:true, format:'esm', write:false,
  plugins:[{name:'headless-motion',setup(api){
    api.onResolve({filter:/\/actionMotion$/},()=>({path:'motion',namespace:'fixture'}));
    api.onLoad({filter:/.*/,namespace:'fixture'},()=>({contents:'export const trackButtonRequest = x => x'}));
  }}],
});
const {cache,client,workspace}=await import('data:text/javascript;base64,'+Buffer.from(compiled.outputFiles[0].contents).toString('base64'));
const response = data => new Response(JSON.stringify({ ok: true, data }), { headers: { 'Content-Type': 'application/json' } });
let calls = 0;
globalThis.fetch = async () => { calls++; return response({ value: calls, rows: [{ title: 'Original' }] }); };
client.setReadCacheIdentity('owner-A');
const first = await client.requestJson('/api/scope-overview?scope=A');
first.rows[0].title = 'Edited';
assert.equal((await client.requestJson('/api/scope-overview?scope=A')).rows[0].title, 'Original');
assert.equal(calls, 1, 'return visits reuse independent snapshots');
client.setReadCacheIdentity('owner-B');
await client.requestJson('/api/scope-overview?scope=A');
assert.equal(calls, 2, 'account changes cannot reuse the previous account snapshot');
await client.requestJson('/api/workbench-actions', { method: 'POST', body: '{}' });
await client.requestJson('/api/scope-overview?scope=A');
assert.equal(calls, 4, 'writes invalidate list reads');
assert.equal(cache.readCacheKey('/api/workbench-actions/jobs/id', window.location.origin), '');
assert.equal(cache.readCacheKey('/api/signatures', window.location.origin), '');
assert.equal(cache.readCacheKey('http://another/api/scope-overview', window.location.origin), '');
assert.equal(cache.readCacheKey('/api/scope-overview?force=1', window.location.origin), '');

let release;
client.invalidateReadCache();
globalThis.fetch = async () => { calls++; return await new Promise(resolve => { release = resolve; }); };
const pending1 = client.requestJson('/api/cabinet-power/buildings');
const pending2 = client.requestJson('/api/cabinet-power/buildings');
assert.equal(calls, 5, 'identical cold reads share one request');
release(response({ version: 1, rows:[{title:'原记录'}] }));
const [aResult,bResult]=await Promise.all([pending1,pending2]);
aResult.rows[0].title='页面本地改动';
assert.equal(bResult.rows[0].title,'原记录','sharing one GET does not share mutable copies');
bResult.rows[0].title='另一页面的改动';
assert.equal((await client.requestJson('/api/cabinet-power/buildings')).rows[0].title,'原记录','handing over the response leaves the serialized cache independent');

client.invalidateReadCache();
const beforeRefresh = client.requestJson('/api/cabinet-power/buildings');
const releaseOld = release;
globalThis.fetch = async () => response({ version: 3 });
assert.equal((await client.requestJson('/api/cabinet-power/buildings', { fresh: true })).version, 3);
releaseOld(response({ version: 2 }));
await beforeRefresh;
assert.equal((await client.requestJson('/api/cabinet-power/buildings')).version, 3, 'an old in-flight read cannot undo explicit refresh');

client.invalidateReadCache();
globalThis.fetch = async () => { calls++; return await new Promise(resolve => { release = resolve; }); };
const oldIdentity = assert.rejects(client.requestJson('/api/cabinet-power/buildings'), /请求已取消/);
const releaseIdentity = release;
client.setReadCacheIdentity('owner-C');
globalThis.fetch = async () => response({ version: 4 });
await client.requestJson('/api/cabinet-power/buildings');
releaseIdentity(response({ version: 0 }));
await oldIdentity;
assert.equal((await client.requestJson('/api/cabinet-power/buildings')).version, 4);

const oldNow = Date.now;
let now = oldNow();
Date.now = () => now;
const key = cache.readCacheKey('/api/scope-overview?scope=E', window.location.origin);
cache.saveRead(key, { value: 7 }, cache.readCacheGeneration());
now += 4000;
globalThis.fetch = async () => { calls++; return await new Promise(resolve => { release = resolve; }); };
let changed = 0;
window.addEventListener(client.READ_CACHE_UPDATED, () => { changed++; });
const staleList=()=>client.requestJson('/api/scope-overview?scope=E');
assert.deepEqual((await Promise.all([staleList(),staleList()])).map(x=>x.value),[7,7]);
release(response({ value: 8 }));
await new Promise(resolve => setTimeout(resolve, 0));
assert.equal(cache.cachedRead(key).data.value, 8);
assert.equal(changed, 1, 'background refresh announces completion without blocking the visible page');
now+=4000;
await staleList();
release(response({value:8}));
await new Promise(resolve=>setTimeout(resolve,0));
assert.equal(changed,1,'unchanged snapshots do not trigger another page update');
now+=4000;
await staleList();
release(response({ready:false}));
await new Promise(resolve=>setTimeout(resolve,0));
assert.equal(changed,1,'unusable snapshots do not loop back into a new refresh');
const aborted = new AbortController(); aborted.abort();
await assert.rejects(client.requestJson('/api/scope-overview?scope=E', { signal: aborted.signal }), /取消/);
now += 61_000;
assert.equal(cache.cachedRead(key), null, 'expired snapshots do not stand in for a current read');
cache.saveRead(key, {value:9}, cache.readCacheGeneration());
now += 29999;
assert.equal(cache.cachedRead(key,30_000).data.value,9,'the quick cache is readable inside its freshness window');
now++;
assert.equal(cache.cachedRead(key,30_000),null,'an expired quick snapshot is skipped at the boundary');
assert.equal(cache.cachedRead(key).data.value,9,'the short freshness check does not remove a still valid shared snapshot');
cache.invalidateReadKey(key);
cache.saveRead(key, { source_snapshot_ready: false }, cache.readCacheGeneration());
assert.equal(cache.cachedRead(key), null, 'not-ready data must not be cached as an empty source');
Date.now = oldNow;
console.log('[PageReadCache] OK');

client.setReadCacheIdentity('read-queue-account');
const list='/api/events/overview?scope=D';
let fetches=0,releaseNetwork;
let gate = new Promise(r=>{releaseNetwork=r;});
globalThis.fetch = async () => { fetches++; await gate; return response({value:'D'}); };
const controllers = Array.from({length:3},()=>new AbortController());
const lists=controllers.map(c=>workspace.requestJson(list,{signal:c.signal}));
controllers[0].abort();
await assert.rejects(lists[0]);
assert.equal(fetches,1,'three consumers share one list request even with distinct signals');
releaseNetwork();
await Promise.all(lists.slice(1));
gate=new Promise(r=>{releaseNetwork=r;});
const slowReads=['a','b','c'].map(name=>workspace.requestJson('/api/test-fixture/'+name));
try {
  const fast=workspace.requestJson(list);
  assert.deepEqual(await Promise.race([fast,new Promise(r=>setTimeout(()=>r('queued'),150))]),{value:'D'},
    'a warm list remains available while all three network slots are busy');
  assert.equal(fetches,4);
} finally { releaseNetwork(); await Promise.all(slowReads); }
client.setReadCacheIdentity('next-account');
await workspace.requestJson(list);
await workspace.requestJson('/api/events/overview?scope=E');
assert.equal(fetches,6,'cold account and building must each fetch independently');
console.log('Workspace queue: concurrent reads share a flight; cached rows bypass network contention.');
await workspace.requestJson('/api/events/overview?scope=E',{fresh:true});
const afterRefresh=fetches;
await workspace.requestJson(list);
assert.equal(fetches,afterRefresh,'refreshing one building preserves the other list');
await workspace.requestJson('/api/workspace-layouts/desktop/workspace',{method:'PUT',body:'{}'});
await workspace.requestJson(list);
assert.equal(fetches,afterRefresh+1,'saving display preferences preserves business lists');
const beforeNotes = fetches;
await workspace.requestJson('/api/workbench/item-note/previews',{method:'POST',body:'[]'});
await workspace.requestJson(list);
assert.equal(fetches,beforeNotes+1,'reading workbench notes must not discard other pages');
await workspace.requestJson('/api/workbench/item-note',{method:'PUT',body:'{}'});
await workspace.requestJson(list);
assert.equal(fetches,beforeNotes+3,'saving notes still invalidates old data');
const nativeClone=globalThis.structuredClone;
try {
  globalThis.structuredClone=undefined;
  const endpoint='/api/repair-management/status?scope=B';
  const shared=await Promise.race([
    Promise.all([workspace.requestJson(endpoint),workspace.requestJson(endpoint)]),
    new Promise((_,reject)=>setTimeout(()=>reject(new Error('WebView shared read stalled')),500))
  ]);
  shared[0].value='edited';
  assert.equal(shared[1].value,'D');
} finally { globalThis.structuredClone=nativeClone; }
gate = new Promise(r=>{releaseNetwork=r;});
const occupied=Array.from({length:3},(_,i)=>workspace.requestJson('/api/test-fixture/pending'+i));
const oldRead=workspace.requestJson('/api/drills?scope=E');
const finished=Promise.allSettled([...occupied,oldRead]);
const beforeSwitch=fetches;
client.setReadCacheIdentity('last-account');releaseNetwork();
const outcomes=await finished;
assert.ok(outcomes.every(x=>x.status==='rejected'));
assert.equal(fetches,beforeSwitch,'a queued request from the old identity never goes over the wire');

const people='/api/work-handovers/people';
let directoryRequests=0;
globalThis.fetch=async()=>response({items:[++directoryRequests]});
await client.requestPeople(people);
assert.deepEqual((await client.requestPeople(people+'?refresh=1',{fresh:true})).items,[2]);
assert.deepEqual((await client.requestPeople(people)).items,[2]);
assert.equal(directoryRequests,2,'a forced directory refresh seeds the next visit');

await workspace.requestJson(list);
const updatedAt=Date.now();
Date.now=()=>updatedAt+5000;
let networkCalls=0,openGate;
const blocked=new Promise(resolve=>{openGate=resolve;});
globalThis.fetch=async()=>{networkCalls++;await blocked;return response({items:['current']});};
const occupiedSlots=['one','two','three'].map(s=>workspace.requestJson('/api/test-fixture/'+s));
try {
  const cached=await Promise.race([workspace.requestJson(list),new Promise(resolve=>setTimeout(()=>resolve(null),200))]);
  assert.ok(cached,'a five-second-old snapshot stays visible while network slots are occupied');
  assert.equal(networkCalls,3,'revalidation respects the shared network limit');
} finally {
  openGate();await Promise.all(occupiedSlots);
  await new Promise(resolve=>setTimeout(resolve,0));
  Date.now=oldNow;
}
assert.equal(networkCalls,4,'the cached list still revalidates once');
assert.deepEqual((await workspace.requestJson(list)).items,['current']);

let attempts=0;
const quickPath='/api/workbench?scope=D';
globalThis.fetch=async()=>response(++attempts===1?{ready:false}:{ready:true,count:2});
assert.equal((await workspace.requestJson(quickPath)).ready,false);
assert.equal((await workspace.requestJson(quickPath)).ready,true);
assert.equal((await workspace.requestJson(quickPath)).count,2);
assert.equal(attempts,2,'retry an incomplete workspace snapshot; reuse the ready result');
client.setReadCacheIdentity('');
await workspace.requestJson(quickPath);
await workspace.requestJson(quickPath);
assert.equal(attempts,4,'wait for a verified identity before caching workspace data');

client.setReadCacheIdentity('clone-guard');
const directoryPath='/api/work-handovers/people?scope=E';
globalThis.fetch=async()=>response({items:[{name:'原始姓名'}]});
const [directoryA,directoryB]=await Promise.all([client.requestPeople(directoryPath),client.requestPeople(directoryPath)]);
directoryA.items[0].name='本地修改';
assert.equal(directoryB.items[0].name,'原始姓名');
assert.equal((await client.requestPeople(directoryPath)).items[0].name,'原始姓名');

const independentList='/api/events/overview?scope=E&fixture=ownership';
globalThis.fetch=async()=>response({items:[{title:'原始记录'}]});
const [listA,listB]=await Promise.all([workspace.requestJson(independentList),workspace.requestJson(independentList)]);
listA.items[0].title='本地修改';
assert.equal(listB.items[0].title,'原始记录');
listB.items[0].title='最后读取者修改';
assert.equal((await workspace.requestJson(independentList)).items[0].title,'原始记录');

let explicitReads=0;
globalThis.fetch=async()=>response({revision:++explicitReads});
assert.equal((await workspace.requestJson(quickPath)).revision,1);
assert.equal((await workspace.requestJson(quickPath,{fresh:true,headers:{'X-Fixture':'read'}})).revision,2);
assert.equal((await workspace.requestJson(quickPath)).revision,3,'explicit refresh with headers invalidates the quick snapshot');

const permissionPath='/api/events/overview?scope=E&fixture=permission';
await workspace.requestJson(permissionPath);
const staleAt=Date.now();
let permissionsStale=0;
window.addEventListener('workspace-permissions-stale',()=>permissionsStale++);
Date.now=()=>staleAt+5000;
globalThis.fetch=async()=>new Response('{"ok":false,"error":"已取消访问权限"}',{status:403});
try {
  const denied=workspace.requestJson(permissionPath);
  assert.equal((await denied).revision,4,'the old snapshot remains visible while revalidating');
  await new Promise(resolve=>setTimeout(resolve,0));
  await assert.rejects(workspace.requestJson(permissionPath),error=>error.status===403);
  assert.equal(permissionsStale,1,'permission denial removes the cached snapshot and only signals once');
} finally {
  Date.now=oldNow;
}

const writePath='/api/workbench-actions';
let writes=0,offlineEvents=0;
window.addEventListener('clipflow-api-offline',()=>offlineEvents++);
globalThis.fetch=async(path,options)=>{
  assert.equal(path,writePath);
  assert.equal(options.method,'POST');
  writes++;
  return new Response('{"ok":false,"error":"隔离网关暂不可用"}',{status:503});
};
await assert.rejects(workspace.requestJson(writePath,{method:'POST',body:'{}'}),/隔离网关暂不可用/);
assert.equal(writes,1,'a failing business submission is not replayed');
assert.equal(offlineEvents,0,'an HTTP response is not a network disconnect');

// A response may finish after the user has left a temporary login.
let expired = 0, progress = 0, sent = 0, xhr;
window.addEventListener(client.AUTH_EXPIRED_EVENT,()=>expired++);
globalThis.XMLHttpRequest = class {
  upload = {};
  open() {}
  setRequestHeader() {}
  send() { sent++; xhr=this; }
};
client.setReadCacheIdentity('previous');
globalThis.fetch=async()=>response({file:'old'});
const lateDownload=client.requestFile('/api/assistant-result/export');
const lateUpload=client.uploadJson('/api/fixture-upload',new FormData(),{onProgress:()=>progress++});
const reply = Promise.allSettled([lateDownload,lateUpload]);
client.setReadCacheIdentity('current');
xhr.upload.onprogress({lengthComputable:true,loaded:1,total:1});
xhr.status=401;
xhr.response={auth_required:true};
xhr.onload();
const settled=await reply;
assert.equal(expired,0,'an expired response for a previous login must not expire the new session');
assert.equal(progress,0);
assert.equal(sent,1);
assert.ok(settled.every(item=>item.status==='rejected' && item.reason.name==='AbortError'));
globalThis.fetch=async()=>new Response('example',{headers:{'Content-Type':'image/png'}});
const oldFile=client.requestFile('/api/fixture/file');
client.setImpersonationContext('temporary-viewer');
await assert.rejects(oldFile,error=>error.name==='AbortError');
client.setImpersonationContext('');
const failedUpload=client.uploadJson('/api/fixture-upload',new FormData());
xhr.status=403; xhr.response={error:'权限已变化'}; xhr.onload();
await assert.rejects(failedUpload,error=>error.status===403);
assert.equal(permissionsStale,2,'active upload permission denial refreshes the menu');
assert.equal(sent,2);
let refreshed=0;
globalThis.fetch=async()=>response({revision:++refreshed});
await workspace.requestJson(quickPath,{fresh:true});
assert.equal((await workspace.requestJson(quickPath)).revision,1,'a manual refresh should seed the next normal read');
assert.equal(refreshed,1);
console.log('PASS read cache, ownership changes, attachment delivery, refresh reuse');
