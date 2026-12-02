'use strict';

// The child preload is test-only. It replaces the external adapters before importing the engine.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { tmpdir } = require('node:os');
const { join, resolve, dirname } = require('node:path');
const { createHash, randomBytes } = require('node:crypto');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const { createInterface } = require('node:readline');
const { source, people, person } = require('./fixture.cjs');
const runtime = resolve(process.env.STOCKTAKE_ENGINE_RUNTIME || join(__dirname, 'runtime'));
const moduleFile = (folder, name) => join(runtime, 'dist/server/modules', folder, name + '.js');
function fakeTransports() {
  const hostId = process.env.LIGHTHOUSE_QT_FEISHU_APP_ID;
  const hostSecret = process.env.LIGHTHOUSE_QT_FEISHU_APP_SECRET;
  const socket = require('node:net').Socket.prototype;
  socket.connect = () => {
    fs.writeFileSync('unexpected-outbound-attempt', 'blocked');
    throw new Error('fixture transport forbids outbound connections');
  };
  function substitute(path, name, adapter) {
    const id = require.resolve(path);
    require.cache[id] = { id, filename:id, loaded:true, exports:{[name]:class { constructor() {
      assert.equal(process.env.FEISHU_APP_ID,hostId,'adapter must use the host application');
      assert.ok(process.env.FEISHU_APP_SECRET === hostSecret,'adapter must use the host credential');
      return adapter;
    } }} };
  }
  substitute(moduleFile('inventory-management', 'inventory-stocktake.source'), 'InventoryStocktakeSource', source);
  substitute(moduleFile('purchase-inventory', 'purchase-application.service'), 'PurchaseApplicationService', people);
  if (process.env.HOLD_FIXTURE_JOBS === '1') {
    // Pause only dispatch; HTTP admission and persistence still use the real store.
    require(moduleFile('inventory-management','inventory-stocktake-generation.service')).InventoryStocktakeGenerationService.prototype.runPending = async () => {};
    require(moduleFile('inventory-management','inventory-stocktake-bulk.service')).InventoryStocktakeBulkService.prototype.drain = async () => {};
  }
}

async function verify(root) {
  const month = new Date(Date.now() + 8 * 3600000).toISOString().slice(0,7);
  const ledger = join(root, 'original', 'inventory-stocktake-ledger.json');
  const getLedger = path => JSON.parse(fs.readFileSync(path, 'utf8'));
  const principal = building => ({role:'inventory_admin', accountId:'fixture-owner-' + building,
    authorizationVersion:7, purchaseBuilding:building, buildings:[building]});
  const env = Object.fromEntries(Object.entries(process.env).filter(([k]) =>
    ['PATH','SYSTEMROOT','WINDIR','SYSTEMDRIVE','TEMP','TMP','TMPDIR'].includes(k.toUpperCase())));
  let child, port, secret, closed;
  async function start(path, {hold=false, allWorkers=false, appId='cli_fixture'} = {}) {
    secret = randomBytes(32).toString('hex');
    child = spawn(process.execPath, ['--require',__filename,join(__dirname,'engine.cjs')], {
      windowsHide:true, cwd:root, stdio:['pipe','pipe','pipe'],
      env:{...env, LOCALAPPDATA:join(root,'private-user'), XDG_STATE_HOME:join(root,'private-user'),
        STOCKTAKE_ENGINE_MODE:'active', STOCKTAKE_ENGINE_FEISHU_READ:'true', STOCKTAKE_ENGINE_STORE:path,
        STOCKTAKE_ENGINE_RUNTIME:runtime, STOCKTAKE_ENGINE_SUPERVISED:'1', STOCKTAKE_ENGINE_KEY:secret,
        HOLD_FIXTURE_JOBS:hold?'1':'0', LIGHTHOUSE_QT_FEISHU_APP_ID:appId, LIGHTHOUSE_QT_FEISHU_APP_SECRET:'synthetic-only',
        FEISHU_APP_ID:'cli_other_fixture', FEISHU_APP_SECRET:'ignored-fixture-secret',
        FEISHU_WAREHOUSE_APP_TOKEN:'fake', FEISHU_WAREHOUSE_INVENTORY_TABLE_ID:'tblFakeInventory',
        FEISHU_WAREHOUSE_INBOUND_TABLE_ID:'tblFakeIn', FEISHU_WAREHOUSE_OUTBOUND_TABLE_ID:'tblFakeOut',
        FEISHU_ACTIVE_EMPLOYEE_APP_TOKEN:'fake', FEISHU_ACTIVE_EMPLOYEE_TABLE_ID:'tblFakeStaff',
        STOCKTAKE_ENGINE_AUTO_GENERATE:String(allWorkers), STOCKTAKE_ENGINE_REMINDERS:String(allWorkers),
        STOCKTAKE_ENGINE_RESULT_SYNC:String(allWorkers), FEISHU_STOCKTAKE_RESULTS_BASE:'fake',
        FEISHU_STOCKTAKE_RESULTS_TABLE:'tblFakeResult', STOCKTAKE_ENGINE_PUBLIC_URL:'https://fixture.invalid',
        STOCKTAKE_ENGINE_NOTICE_PRINCIPALS:join(root,'absent-roster.json')},
    });
    closed = once(child,'close');
    let diagnostic='';
    child.stderr.on('data',b=>{diagnostic+=b;});
    const reader=createInterface({input:child.stdout});
    let timeout;
    try {
      return await Promise.race([
        new Promise(done=>reader.on('line',line=>{
          let row;try { row=JSON.parse(line); } catch {return;}
          if(row.ready){port=row.port;done(row);}
        })),
        closed.then(()=>{throw new Error('Fixture exited before readiness: '+diagnostic);}),
        new Promise((_,reject)=>{timeout=setTimeout(()=>reject(new Error('Readiness timeout')),15000);}),
      ]);
    } finally { clearTimeout(timeout); reader.close(); }
  }
  async function stop() {
    if (!child) return;
    child.stdin.end(); await closed; child=null;
  }
  async function request(path, building, status=200, body) {
    const response = await fetch('http://127.0.0.1:'+port+'/api/inventory-management/stocktake/'+path,{
      method:body?'POST':'GET', headers:{Authorization:'Bearer '+secret,'Content-Type':'application/json',
        'X-Stocktake-Principal':Buffer.from(JSON.stringify({principal:principal(building)})).toString('base64url')},
      body:body?JSON.stringify(body):undefined,signal:AbortSignal.timeout(5000),
    });
    assert.equal(response.status,status,path);
    return response.json();
  }
  const params = (building,scope) => new URLSearchParams({month,building,scope});
  async function wait(read,ok) {
    const stopAt=Date.now()+8000;
    while (Date.now()<stopAt) { if(ok(await read())) return;await new Promise(r=>setTimeout(r,40)); }
    throw new Error('fixture job did not settle');
  }
  async function historyOnly(path, opts) {
    const before=fs.readFileSync(path);
    const ready=await start(path,{allWorkers:true,...opts});
    assert.equal(ready.mode,'active');
    assert.equal(ready.requestedMode,'active');
    assert.equal(ready.effectiveMode,'readonly');
    assert.equal(ready.readOnlyReason,'unverified-ledger');
    const response = await fetch('http://127.0.0.1:'+port+'/health', {
      headers:{Authorization:'Bearer '+secret}, signal:AbortSignal.timeout(5000),
    });
    assert.equal(response.status,200);
    const health = await response.json();
    assert.equal(health.mode,ready.effectiveMode);
    assert.equal(health.effectiveMode,ready.effectiveMode);
    assert.equal(health.requestedMode,ready.requestedMode);
    assert.equal(health.readOnlyReason,ready.readOnlyReason);
    assert.equal((await request('sheet?'+params('A楼','review'),'A楼')).lines.length,2);
    await request('generate','A楼',403,{month,clientMutationId:'fixture-blocked-command'});
    await stop();
    assert.deepEqual(fs.readFileSync(path),before);
  }
  try {
    await assert.rejects(start(ledger,{appId:''}), /灯塔主程序提供当前飞书应用/);
    assert(!fs.existsSync(ledger));
    child=null;  // The rejected startup already exited before announcing a port.
    assert.equal((await start(ledger)).effectiveMode,'active');
    await request('generate','A楼',202,{month,clientMutationId:'fixture-create-a'});
    await wait(()=>request('overview?month='+month,'A楼'),r=>r.generation?.status==='success');
    const sheet=await request('sheet?'+params('A楼','review'),'A楼');
    await stop();
    const beforeAcceptance=fs.readFileSync(ledger);
    await start(ledger,{hold:true});
    const gen=await request('generate','B楼',202,{month,clientMutationId:'fixture-generate-b'});
    const input={month,building:'A楼',scope:'review',expectedVersion:sheet.version,clientMutationId:'fixture-bulk-a',confirmer:person,
      lines:sheet.lines.map(l=>({recordId:l.inventory.recordId,expectedVersion:l.version,actualQuantity:null,confirmer:null,note:''}))};
    await request('bulk-confirm','A楼',202,input);
    await stop();
    const checkpointed=fs.readFileSync(ledger), state=getLedger(ledger);
    assert.equal(state.bulkJobs[0].status,'queued');
    assert.equal(state.generationJobs.find(j=>j.id===gen.id).status,'queued');
    const binding=state.lighthouseAdmissions['bulk:'+input.clientMutationId];
    assert.equal(binding.accountId,principal('A楼').accountId);assert.equal(binding.authorizationVersion,7);
    assert.deepEqual(binding.buildings,['A楼']);assert.equal(binding.expectedVersion,sheet.version);
    assert.match(binding.grantSha256,/^[a-f0-9]{64}$/);
    assert.equal(state.lighthouseAdmissions['generation:'+gen.id].accountId,principal('B楼').accountId);
    const imported=join(root,'imported','fixture.json');
    fs.mkdirSync(dirname(imported));
    fs.writeFileSync(imported,checkpointed);
    await historyOnly(imported); // Even authentic-looking owner records aren't an installation checkpoint.
    delete state.lighthouseAdmissions;
    fs.writeFileSync(imported,JSON.stringify(state));
    await historyOnly(imported);
    await historyOnly(ledger,{appId:'cli_other_fixture'});
    // Simulate the two durable write boundaries without killing a process.
    const checkpointRoot=join(root,'private-user','ClipFlow','stocktake-local-authority');
    const checkpoint=join(checkpointRoot,fs.readdirSync(checkpointRoot)[0]);
    const lastHead=getLedger(checkpoint);
    const priorHash=createHash('sha256').update(beforeAcceptance).digest('hex');
    for (const [committed,pending] of [[lastHead.committed,priorHash],[priorHash,lastHead.committed]]) {
      fs.writeFileSync(checkpoint,JSON.stringify({...lastHead,committed,pending}));
      assert.equal((await start(ledger,{hold:true})).effectiveMode,'active');
      await stop();
      assert.deepEqual(getLedger(checkpoint),lastHead);
      assert.deepEqual(fs.readFileSync(ledger),checkpointed);
    }
    const changed=getLedger(ledger);
    changed.bulkJobs[0].principal.accountId='fixture-different-owner';
    fs.writeFileSync(ledger,JSON.stringify(changed));
    await historyOnly(ledger);
    fs.writeFileSync(ledger,checkpointed);
    assert.equal((await start(ledger)).effectiveMode,'active');
    await wait(()=>request('overview?month='+month,'B楼'),r=>r.generation?.id===gen.id&&r.generation.status==='success');
    await wait(()=>request('bulk-status?'+params('A楼','review')+'&id='+input.clientMutationId,'A楼'),r=>r.status==='success'&&r.confirmedCount===2);
    await stop();
    const done=getLedger(ledger);
    assert.equal(done.bulkJobs[0].attempts,1);
    assert.equal(done.generationJobs.find(j=>j.id===gen.id).attempts,1);
    fs.writeFileSync(ledger,checkpointed); // Same path, but an older pre-completion snapshot.
    await historyOnly(ledger);
    assert(!fs.existsSync(join(root,'unexpected-outbound-attempt')));
    console.log(JSON.stringify({month,localQueued:2,recoveredOnce:2,writeBoundaries:2,readonlyMounts:5,ledgerAlterationsOnReadonly:0,externalCalls:0}));
  } finally { await stop(); }
}
if (require.main !== module) fakeTransports();
else {
  const root=fs.mkdtempSync(join(tmpdir(),'stocktake-takeover-'));
  verify(root).catch(e=>{console.error(e);process.exitCode=1;}).finally(()=>{
    assert.equal(dirname(root),tmpdir());fs.rmSync(root,{recursive:true,force:true});
  });
}
