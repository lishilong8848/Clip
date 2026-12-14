'use strict';
// Run after mobile_scope.py. Only operate on its synthetic local copy and in-memory tables.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const runtime = require('../../../../inventory_stocktake_engine/development/test-runtime.cjs');
const load = name => require(path.join(runtime,'dist/server/modules/inventory-management',name));
const {InventoryStocktakeStore} = load('inventory-stocktake.store');
const {InventoryStocktakeResultsSync} = load('inventory-stocktake-results.sync');
const {InventoryStocktakeResultsGateway} = load('inventory-stocktake-results.gateway');

async function exercise(dir) {
  const source = path.resolve(process.argv[2]);
  const report = JSON.parse(fs.readFileSync(path.join(source,'stocktake.json'),'utf8'));
  const expected = new Set([...report.sample.confirmed,...report.review.confirmed]);
  const ledger = path.join(dir,'mobile.json');
  fs.copyFileSync(path.join(source,'fixture-ledger.json'),ledger);
  const store = new InventoryStocktakeStore(ledger);
  const lines = state => state.sheets.flatMap(s=>[...s.lines,...s.review.lines]);
  const generated = lines(store.read());
  assert(generated.every(line=>line.inventory.recordId.startsWith('recFixtureStock')));
  assert.deepEqual(new Set(generated.filter(l=>l.status==='confirmed').map(l=>l.inventory.recordId)), expected);
  // Isolate the confirmation queue from unrelated monthly generation writes.
  store.update(state=>{
    for (const l of lines(state)) {
      if (l.status!=='confirmed') l.sync.status='success';
      else assert.equal(l.sync.status,'pending');
    }
    return true;
  });
  const index=new Map(), rows=new Map(), writes=[], reads=[];
  const gateway=new InventoryStocktakeResultsGateway({}, {});
  gateway.ensureSchema=async()=>{};
  gateway.index=async()=>new Map(index);
  gateway.request=async (method,action,data)=>{
    assert.equal(method,'post');
    if (action==='records/batch_create') {
      for(const {fields} of data.records){
        const id=fields.库存条目ID;
        assert(expected.has(id) && !index.has(id));
        index.set(id,'remote-'+id);
        rows.set(index.get(id),{record_id:index.get(id),fields});
      }
      throw new Error('lost create receipt after commit');
    }
    if (action==='records/batch_get') {
      reads.push(...data.record_ids);
      return {records:data.record_ids.map(id=>structuredClone(rows.get(id)))};
    }
    assert.equal(action,'records/batch_update');
    for(const row of data.records){
      assert(!writes.includes(row.record_id) && index.get(row.fields.库存条目ID)===row.record_id);
      rows.set(row.record_id,structuredClone(row));
      writes.push(row.record_id);
    }
    throw new Error('lost update receipt after commit');
  };
  for(let round=0;round<4;round++){
    const fresh=new InventoryStocktakeStore(ledger);
    fresh.update(state=>{
      for(const line of lines(state)) if(line.sync.status==='error') line.sync.retryAt=null;
      return true;
    });
    await new InventoryStocktakeResultsSync(fresh,gateway).drain();
    if(round===0) assert.equal(writes.length,0);
    if(round===1) assert.equal(writes.length,expected.size);
  }
  assert.deepEqual(new Set(index.keys()),expected);
  assert.equal(writes.length,expected.size);
  assert.equal(new Set(reads).size,expected.size);
  for (const l of lines(new InventoryStocktakeStore(ledger).read())) {
    if(!expected.has(l.inventory.recordId)) continue;
    assert.equal(l.sync.status,'success');
    const fields=rows.get(index.get(l.inventory.recordId)).fields;
    assert.equal(fields.盘点状态,'已确认');
    assert.equal(fields.实盘数量,l.actualQuantity);
  }
  const stats={created:index.size,updated:writes.length,verified:new Set(reads).size,duplicateWrites:0,otherRows:0};
  fs.writeFileSync(path.join(source,'receipts.json'),JSON.stringify(stats,null,2));
  console.log('PASS simulated Bitable lost create/update receipts',stats);
}
const dir=fs.mkdtempSync(path.join(os.tmpdir(),'mobile-stocktake-'));
exercise(dir).finally(()=>fs.rmSync(dir,{recursive:true,force:true}));
