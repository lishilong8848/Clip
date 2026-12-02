'use strict';
// node benchmark-readonly.cjs FROZEN_JSON ENGINE_CJS VERIFIED_RUNTIME
// All engine requests use a temporary copy. Output contains only counts, timings and hashes.
const assert = require('node:assert/strict');
const {spawn} = require('node:child_process');
const {createHash,randomBytes} = require('node:crypto');
const {once} = require('node:events');
const fs = require('node:fs');
const {tmpdir} = require('node:os');
const {join,resolve} = require('node:path');
const {createInterface} = require('node:readline');
const digest = value => createHash('sha256').update(value).digest('hex');

// Loaded only in the isolated benchmark child. Count completed full-ledger reads and parses.
if (require.main !== module) {
  const counts = {reads:0,parses:0};
  const read = fs.readFileSync, parse = JSON.parse;
  const chars = Number(process.env.BENCH_LEDGER_CHARS), bytes = Number(process.env.BENCH_LEDGER_BYTES);
  fs.readFileSync = function(...args) {
    const data = read.apply(this,args);
    if ((typeof args[0] === 'number' || args[0] === process.env.STOCKTAKE_ENGINE_STORE) &&
        data.length === (typeof data === 'string' ? chars : bytes)) counts.reads++;
    return data;
  };
  JSON.parse = function(text,...args) {
    if (text?.length === chars) counts.parses++;
    return parse(text,...args);
  };
  process.on('message', () => process.send(counts));
} else {
  main().catch(error => {console.error(error.message);process.exitCode=1;});
}

async function main() {
  const [input,enginePath,runtimePath] = process.argv.slice(2);
  const bytes = fs.readFileSync(input), text = bytes.toString('utf8'), source = JSON.parse(text);
  const sha256 = digest(bytes), root = fs.mkdtempSync(join(tmpdir(),'stocktake-read-bench-'));
  const ledger = join(root,'ledger.json');
  let child, exit;
  try {
    fs.writeFileSync(ledger,bytes,{flag:'wx',mode:0o600});
    const key = randomBytes(32).toString('hex'), runtime=resolve(runtimePath);
    const env=Object.fromEntries(Object.entries(process.env).filter(([k])=>
      ['SYSTEMROOT','WINDIR','SYSTEMDRIVE','PATH','TEMP','TMP','TMPDIR'].includes(k.toUpperCase())));
    const started=performance.now();
    child=spawn(process.execPath,['-r',__filename,resolve(enginePath)],{cwd:root,windowsHide:true,
      stdio:['pipe','pipe','inherit','ipc'],env:{...env,STOCKTAKE_ENGINE_RUNTIME:runtime,
        STOCKTAKE_ENGINE_STORE:ledger,STOCKTAKE_ENGINE_KEY:key,STOCKTAKE_ENGINE_MODE:'readonly',
        STOCKTAKE_ENGINE_SUPERVISED:'1',BENCH_LEDGER_CHARS:String(text.length),BENCH_LEDGER_BYTES:String(bytes.length)}});
    exit=once(child,'exit');
    const stdout=createInterface({input:child.stdout});
    const ready=await Promise.race([once(stdout,'line').then(([line])=>JSON.parse(line)),
      exit.then(()=>{throw Error('Readonly engine exited before readiness')})]);
    const startupMs=Math.round(performance.now()-started);
    assert(ready.ready && ready.effectiveMode==='readonly');
    const buildings=[...new Set(source.sheets.map(s=>s.building))];
    function principal(actions=['read','export'],scope=buildings,specialties=null) {
      return {role:'building_admin',accountId:'isolated-reader',purchaseBuilding:scope[0],buildings:scope,
        lighthouseWholeBuildingHistory:specialties===null,effectiveAuthorization:{mode:'independent',
          baseline:{nativeRole:null,pages:[],rules:[{id:'fixture',module:'stocktake',actions,buildings:scope,specialties,effect:'allow'}]},
          overrides:{rules:[],allowPages:[],denyPages:[]}}};
    }
    const reader=principal(), summaries=new Map(), resultHash=createHash('sha256');
    async function get(action,params,p=reader,status=200) {
      const url='http://127.0.0.1:'+ready.port+'/api/inventory-management/stocktake/'+action+'?'+new URLSearchParams(params);
      const res=await fetch(url,{signal:AbortSignal.timeout(30000),headers:{Authorization:'Bearer '+key,
        'X-Stocktake-Principal':Buffer.from(JSON.stringify({principal:p})).toString('base64url')}});
      assert.equal(res.status,status,action+' status');
      return res.text();
    }
    let sheets=0, lines=0;
    for (const sheet of source.sheets) {
      const {month,building}=sheet;
      if (!summaries.has(month)) summaries.set(month,JSON.parse(await get('overview',{month})));
      const overview=summaries.get(month).buildings.find(b=>b.building===building);
      for (const scope of ['sample','review']) {
        if (scope==='review' && !sheet.review) continue;
        const expected=scope==='sample'?sheet:{...sheet,...sheet.review};
        const body=await get('sheet',{month,building,scope}), view=JSON.parse(body);
        assert(digest(JSON.stringify(view.lines))===digest(JSON.stringify(expected.lines)),'historical line mismatch');
        for (const field of ['status','shortfall','version','completedAt']) assert.equal(view[field],expected[field],field);
        const stats=scope==='sample'?overview:overview.review;
        assert.equal(stats.total,expected.lines.length);
        assert.equal(stats.confirmed,expected.lines.filter(l=>l.status==='confirmed').length);
        assert.equal(stats.status,expected.status);
        resultHash.update(body); sheets++; lines+=view.lines.length;
      }
    }
    for(const value of summaries.values()) resultHash.update(JSON.stringify(value));
    const {month,building}=source.sheets.at(-1), query={month,building,scope:'review'};
    await get('export',query,principal(['read']),403);
    await get('sheet',query,principal(['read'],buildings.filter(b=>b!==building)),403);
    const restricted=JSON.parse(await get('sheet',query,principal(['read'],[building],['电气'])));
    assert(restricted.lines.every(l=>l.inventory.specialty==='电气'));
    async function counters() {
      const reply=once(child,'message');
      child.send('counts');return (await reply)[0];
    }
    const timings={};
    for (const action of ['overview','sheet','export','sync-status']) {
      const params=action==='overview'?{month}:query;
      await get(action,params);
      const before=await counters(), times=[];
      for(let i=0;i<9;i++) {
        const start=performance.now();
        const response=await get(action,params);
        times.push(performance.now()-start);
        resultHash.update(response);
      }
      const after=await counters();
      times.sort((a,b)=>a-b);
      timings[action]={n:times.length,medianMs:+times[4].toFixed(1),maxMs:+times.at(-1).toFixed(1),
        reads:after.reads-before.reads,parses:after.parses-before.parses};
    }
    assert.equal(digest(fs.readFileSync(ledger)),sha256);
    assert.deepEqual(fs.readdirSync(root),['ledger.json']);
    console.log(JSON.stringify({releaseId:ready.stocktakeRelease,ledgerBytes:bytes.length,sha256,startupMs,
      sheets,lines,responseSha256:resultHash.digest('hex'),timings},null,2));
  } finally {
    if(child && child.exitCode===null && child.signalCode===null) {
      if(child.connected) child.disconnect();
      child.stdin.end();
      await exit;
    }
    fs.rmSync(root,{recursive:true,force:true});
  }
}
