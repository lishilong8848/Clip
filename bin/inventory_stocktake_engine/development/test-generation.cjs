'use strict';

const assert = require('node:assert/strict');
const { mkdtempSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const test = require('node:test');
const runtime = require('./test-runtime.cjs');
const load = name => require(join(runtime, 'dist/server/modules/inventory-management', name));
const { InventoryStocktakeGenerationService } = load('inventory-stocktake-generation.service');
const { InventoryStocktakeSource } = load('inventory-stocktake.source');
const { InventoryStocktakeService } = load('inventory-stocktake.service');
const { InventoryStocktakeStore } = load('inventory-stocktake.store');
const { selectStocktakeItems, stocktakeMonth, nextStocktakeGenerationAt, stocktakeFingerprint } = load('inventory-stocktake.rules');

test('automatic task starts at 09:00 Beijing on the 15th, including restart catchup', async t => {
  const folder=mkdtempSync(join(tmpdir(),'monthly-auto-'));
  t.after(()=>rmSync(folder,{recursive:true,force:true}));
  const ledger=new InventoryStocktakeStore(join(folder,'ledger.json'));
  const month=stocktakeMonth();
  const now=Date.now;
  t.after(()=>{Date.now=now});
  const tick=async stamp=>{
    Date.now=()=>Date.parse(month+stamp+'+08:00');
    const worker=new InventoryStocktakeGenerationService(ledger,{}, {});
    await worker.onModuleInit();
    await worker.onModuleDestroy();
    return ledger.read().generationJobs;
  };
  assert.equal((await tick('-15T08:59:59')).length,0);
  assert.equal((await tick('-15T09:00:00')).length,1);
  assert.equal((await tick('-26T12:00:00')).length,1);
});

test('January checks December movements and excludes the three prior sampling months', () => {
  assert.equal(stocktakeMonth(new Date('2026-12-31T16:00Z')), '2027-01');
  assert.equal(nextStocktakeGenerationAt(new Date('2026-12-31T15:59Z')).toISOString(), '2027-01-15T01:00:00.000Z');
  const items = ['M','N','O','P'].map(sku => ({ building: 'A楼', sku, recordId: 'rec'+sku, quantity: 1 }));
  const movement = (item, id, time) => ({ ...item, recordId: id, ledgerRecordId: item.recordId,
    occurredAt: time, type: 'outbound', status: '已出库' });
  const result = selectStocktakeItems({ month: '2027-01', building: 'A楼', items, seed: 'isolated',
    movements: [movement(items[0],'recDec','2026-12-31T15:59:59Z'), movement(items[1],'recJan','2026-12-31T16:00:00Z')],
    history: [{ building:'A楼', month:'2026-10', recordIds:['recN','recO'] },
      { building:'A楼', month:'2026-09', recordIds:['recP'] }] });
  assert.deepEqual(result.selected.map(row => [row.item.recordId, row.reasons, row.movementIds]),
    [['recM',['movement'],['recDec']],['recP',['random'],[]]]);
  assert.deepEqual(result.excludedRecordIds, ['recN','recO']);
});

test('a missing quantity blocks only its building and retry preserves the other generated sheets', async t => {
  const folder = mkdtempSync(join(tmpdir(), 'stocktake-generation-'));
  t.after(() => rmSync(folder, {recursive:true, force:true}));
  for (const table of ['INVENTORY','OUTBOUND','INBOUND']) process.env['FEISHU_WAREHOUSE_'+table+'_TABLE_ID'] = 'fixture'+table;
  const ledger = new InventoryStocktakeStore(join(folder, 'ledger.json'));
  const month = stocktakeMonth();
  const principal = {role:'admin'};
  const raw = (id, building, quantity) => ({ record_id:id, fields:{楼栋:building, 物品类别号:id,
    名称:'隔离物品', ...(quantity === undefined ? {} : {剩余库存:quantity})} });
  let hasQuantity = false, reads = 0;
  const source = new InventoryStocktakeSource({}, {});
  source.config = async () => ({ appToken:'fixture', url:'' });
  source.readFreshTables = async queries => {
    reads++;
    return queries.map(q => q.tableName === '库存台账' ? [raw('recA1','A楼',1), raw('recA2','A楼',0),
      raw('recB1','B楼',hasQuantity ? 3 : undefined)] : []);
  };
  const sheets = new InventoryStocktakeService(ledger, source, {});
  const jobs = new InventoryStocktakeGenerationService(ledger, source, sheets);
  jobs.request({month,clientMutationId:'fixture-generation1'}, principal, 'fixture');
  await jobs.runPending();
  assert.equal(reads,1);
  assert.equal(jobs.status(month,principal).buildings.find(b=>b.building==='A楼').status,'done');
  assert.match(jobs.status(month,principal).buildings.find(b=>b.building==='B楼').error,/recB1.*数量/);
  const first = ledger.read().sheets.find(s=>s.building==='A楼');
  assert.deepEqual([...first.lines,...first.review.lines].map(l=>l.inventory.recordId).sort(),['recA1','recA2']);
  assert.ok(!ledger.read().sheets.some(s=>s.building==='B楼'));
  hasQuantity = true;
  jobs.request({month,clientMutationId:'fixture-generation2'},principal,'fixture');
  await jobs.runPending();
  assert.equal(reads,2);
  assert.equal(jobs.status(month,principal).status,'success');
  assert.deepEqual(ledger.read().sheets.find(s=>s.building==='A楼'),first);
  const fixed=ledger.read().sheets.find(s=>s.building==='B楼');
  assert.deepEqual([...fixed.lines,...fixed.review.lines].map(l=>l.inventory.quantity),[3]);
});

test('single and bulk rereads detect a changed unit before confirming an old quantity', async () => {
  process.env.FEISHU_WAREHOUSE_INVENTORY_TABLE_ID = 'fixtureStock';
  const fields = { 楼栋:'A楼', 名称:'隔离物品', 物品类别号:'A1001', 剩余库存:3, 计数单位:'件' };
  const record = { record_id:'recFixtureUnit', fields };
  const source = new InventoryStocktakeSource({}, {getRecord:async()=>record,getRecords:async()=>[record]});
  source.config = async () => ({appToken:'fixture',url:''});
  const previous = {recordId:record.record_id, building:fields.楼栋, sku:fields.物品类别号, quantity:3, unit:'箱', location:''};
  for (const current of [await source.current(previous), ...(await source.currentMany([previous]))]) {
    assert.equal(current.unit, '件');
    assert.notEqual(stocktakeFingerprint(current), stocktakeFingerprint(previous));
  }
});

test('refresh discards counts in the former unit and bulk confirmation cannot fill the changed line', async t => {
  const folder = mkdtempSync(join(tmpdir(), 'stocktake-unit-'));
  t.after(() => rmSync(folder, {recursive:true, force:true}));
  const {source: fixture, person} = require('../fixture.cjs');
  const source = Object.create(fixture);
  const sheets = new InventoryStocktakeService(new InventoryStocktakeStore(join(folder, 'ledger.json')), source,
    { resolveApplicantForBuilding: async () => person });
  const month = stocktakeMonth(), building = 'A楼', actor = 'fixture', principal = {role:'admin'};
  const original = await fixture.snapshot(building);
  const all = original.items.filter(item => item.building === building);
  const current = new Map(all.map(item=>[item.recordId, {...item,unit:'箱'}]));
  const sheet = sheets.generateMissing(month, building, {items:[...current.values()],movements:[]});
  source.current = async item => current.get(item.recordId);
  source.currentMany = async list => list.map(item=>current.get(item.recordId));
  for (const scope of ['sample','review']) {
    const line = (scope === 'sample' ? sheet : sheet.review).lines[0];
    const recordId = line.inventory.recordId;
    const form = {month,building,scope,recordId,actualQuantity:1,confirmer:person,note:'原草稿说明',expectedVersion:line.version};
    const save = (action,id,form) => sheets.writeLine({...form,clientMutationId:scope+'-test-'+id},principal,actor,action);
    const saved = await save('draft','save',form);
    current.set(recordId,{...current.get(recordId),unit:'件'});
    await assert.rejects(save('confirm','stale',{...form,expectedVersion:saved.line.version}), /库存已变化/);
    const refreshed = (await save('refresh','refresh',{...form,expectedVersion:saved.line.version})).line;
    assert.equal(refreshed.inventory.unit,'件');
    assert.equal(refreshed.quantityReviewRequired,true);
    assert.equal(refreshed.actualQuantity,null);
    assert.equal(refreshed.note,form.note);
    if (scope === 'review') {
      const view=sheets.get(month,building,principal,'review');
      const bulk=await sheets.confirmReview({month,building,scope,expectedVersion:view.version,clientMutationId:'bulk-unit-check',
        confirmer:person,lines:view.lines.map(l=>({recordId:l.inventory.recordId,expectedVersion:l.version,actualQuantity:null,note:l.note}))},
      principal,actor);
      assert.equal(bulk.lines.find(l=>l.inventory.recordId===recordId).status,'draft');
      assert.ok(bulk.latestBulk.failures.some(f=>f.recordId===recordId&&f.reason.includes('计数单位')));
      assert.equal(bulk.latestBulk.count,view.lines.length-1);
    }
    const confirmed = (await save('confirm','new-unit',{...form,expectedVersion:refreshed.version,actualQuantity:0})).line;
    assert.equal(confirmed.status,'confirmed');
    assert.equal(confirmed.actualQuantity,0);
    assert.equal(confirmed.quantityReviewRequired,undefined);
  }
});
