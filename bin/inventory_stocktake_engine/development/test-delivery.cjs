'use strict';

// Exercise the same packaged workers as the portal, with only the external transports replaced.
const assert = require('node:assert/strict');
const { mkdtempSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { source, people, person } = require('../fixture.cjs');
const { pauseInheritedResult } = require('../closed_history.cjs');
const runtime = require('./test-runtime.cjs');
const load = name => require(join(runtime, 'dist/server/modules/inventory-management', name));
const { InventoryStocktakeService } = load('inventory-stocktake.service');
const { InventoryStocktakeStore } = load('inventory-stocktake.store');
const { InventoryStocktakeResultsSync } = load('inventory-stocktake-results.sync');
const { InventoryStocktakeResultsGateway } = load('inventory-stocktake-results.gateway');
const { InventoryWorkflowGateway } = load('inventory-workflow.gateway');
const { InventoryStocktakeReminderService } = load('inventory-stocktake-reminder.service');
const { queueStocktakeResult, STOCKTAKE_RESULT_FIELDS } = load('inventory-stocktake-results.model');
const { stocktakeMonth } = load('inventory-stocktake.rules');

async function testMonthField() {
  let fieldReads = 0, creates = 0, probes = 0;
  const fields = Object.entries(STOCKTAKE_RESULT_FIELDS).map(([field_name, type]) => ({
    field_name, type, field_id: 'fixture-' + field_name,
  }));
  const http = { axiosRef: {
    get: async url => {
      if (url.endsWith('/fields')) {
        fieldReads++;
        return { data: { code: 0, data: { items: fields, has_more: false } } };
      }
      assert(url.endsWith('/records'));
      probes++;
      return { data: { code: 0 } };
    },
    post: async (url, body) => {
      assert(url.endsWith('/fields'));
      creates++;
      fields.push({ ...body, field_id: 'fixture-month' });
      return { data: { code: 0 } };
    },
  } };
  const inventory = new InventoryWorkflowGateway(http);
  inventory.getTenantAccessToken = async () => 'fixture-token';
  const results = new InventoryStocktakeResultsGateway(http, inventory);
  await results.ensureSchema(['2026-12', '2026-12']);
  const before = fieldReads;
  await results.ensureSchema(['2026-12']);
  assert.equal(fieldReads, before);
  assert.equal(creates, 1);
  assert.equal(probes, 0, 'result sync writes by record ID and must not probe month-column filters');
  const {base, table} = results.target;
  await inventory.ensureTextField(base, table, '2026年12月', '库存盘点记录');
  assert.equal(creates, 1);
  assert.equal(probes, 1, 'callers that filter a newly created field still verify readiness');
}

async function testDelivery(folder) {
  const ledger = join(folder, 'fixture.json');
  const store = new InventoryStocktakeStore(ledger);
  const sheets = new InventoryStocktakeService(store, source, {});
  const building = 'A楼';
  const month = new Date(Date.now() + 8 * 3600000).toISOString().slice(0, 7);
  sheets.generateMissing(month, building, await source.snapshot(building));
  const deliveries = [];
  const reminder = () => new InventoryStocktakeReminderService(new InventoryStocktakeStore(ledger),
    { resolveApprovers: async () => [{ openId: 'ou_testmanager' }, { openId: 'ou_revoked' }] },
    { feishuPrincipal: id => id === 'ou_testmanager' ? { role: 'inventory_admin', purchaseBuilding: building } : null },
    { sendInteractiveCard: async (recipient, card, uuid) => {
      deliveries.push({ recipient, card, uuid });
      return 'om_fixture';
    } },
    { enabled: () => true, appId: () => 'cli_fixture', publicBaseUrl: () => 'https://inventory.example.test',
      now: () => Date.parse(month + '-15T09:00:00+08:00') });
  await reminder().runPending(month);
  await reminder().runPending(month);
  assert.equal(deliveries.length, 1);
  assert.equal(deliveries[0].recipient, 'ou_testmanager');
  assert.match(JSON.stringify(deliveries[0].card), /\/stocktake\?scope=focus/);
  assert.equal(store.read().reminderBatches[0].deliveries[0].messageId, 'om_fixture');

  const table = new Map();
  const writes = [];
  let creations = 0;
  const remote = {
    ensureSchema: async () => {},
    index: async () => new Map(table),
    create: async ids => {
      creations++;
      for (const id of ids) table.set(id, 'fixture-' + id);
      throw new Error('simulated timeout after remote commit');
    },
    update: async records => writes.push(...records),
  };
  const sync = () => new InventoryStocktakeResultsSync(new InventoryStocktakeStore(ledger), remote);
  await sync().drain();
  assert.equal(store.read().resultCreation.uncertain, true);
  store.update(state => {
    const [sheet] = state.sheets;
    for (const line of [...sheet.lines, ...sheet.review.lines]) queueStocktakeResult(line);
    return true;
  });
  await sync().drain();
  const [sheet] = store.read().sheets;
  assert.ok(sheet.lines.length && sheet.review.lines.length);
  assert.equal(sync().summary(month, building, 'sample').success, sheet.lines.length);
  assert.equal(sync().summary(month, building, 'review').success, sheet.review.lines.length);
  assert.equal(store.read().resultCreation, null);
  assert.equal(creations, 1);
  const count = sheet.lines.length + sheet.review.lines.length;
  assert.equal(new Set(writes.map(row => row.record_id)).size, count);
  assert.deepEqual(new Set(writes.map(row => row.fields['盘点类型'])), new Set(['重点抽盘', '库存核盘']));
  await sync().drain(); // restart after acknowledgement
  assert.equal(writes.length, count);
}

async function testLegacyTimeoutRecovery(folder) {
  const ledger = join(folder, 'legacy-timeout.json');
  const store = new InventoryStocktakeStore(ledger);
  const building = 'A楼';
  const month = stocktakeMonth();
  const previousMonth = stocktakeMonth(new Date(Date.parse(`${month}-01T00:00:00+08:00`) - 1));
  const sheets = new InventoryStocktakeService(store, source, {});
  sheets.generateMissing(month, building, await source.snapshot(building));
  const legacyError = 'timeout of 1500ms exceeded';
  const pendingIds = new Set();
  store.update(state => {
    const [sheet] = state.sheets;
    const cloneLine = (template, key, error = legacyError) => {
      const line = structuredClone(template);
      line.inventory.recordId = key;
      queueStocktakeResult(line);
      Object.assign(line.sync, { status: 'error', attempts: 3, error });
      state.resultRecords[key] = 'fixture-' + key;
      if (error === legacyError || error === 'timeout of 6ms exceeded') pendingIds.add(key);
      return line;
    };
    state.resultRecords = {};
    sheet.lines = Array.from({ length: 55 }, (_, i) => cloneLine(sheet.lines[0], `sample-${i}`));
    sheet.review.lines = Array.from({ length: 488 }, (_, i) =>
      cloneLine(sheet.review.lines[0], `review-${i}`, i < 388 ? legacyError : 'timeout of 6ms exceeded'));
    sheet.lines.push(cloneLine(sheet.lines[0], 'unrelated-failure', '目标表没有权限'));
    sheet.review.lines.push(cloneLine(sheet.review.lines[0], 'longer-timeout', 'timeout of 1501ms exceeded'));
    const historical = structuredClone(sheet);
    historical.month = previousMonth;
    historical.lines = historical.lines.slice(0, 1);
    historical.review.lines = [];
    state.sheets.push(historical);
    return true;
  });
  const before = store.read().sheets;
  const dataWithoutSync = sheet => [...sheet.lines, ...sheet.review.lines].map(({ sync, ...line }) => line);
  const records = new Set();
  const gateway = {
    ensureSchema: async months => assert(months.every(value => value === month)),
    index: async () => assert.fail('all records already have known Feishu IDs'),
    create: async () => assert.fail('recovery must not recreate existing records'),
    update: async batch => {
      for (const record of batch) {
        assert(pendingIds.has(record.record_id.slice('fixture-'.length)));
        assert(!records.has(record.record_id));
        records.add(record.record_id);
      }
    },
  };
  const restart = () => new InventoryStocktakeResultsSync(new InventoryStocktakeStore(ledger), gateway);
  assert.equal(restart().summary(month, building, 'sample').error, 56);
  assert.equal(restart().summary(month, building, 'review').error, 489);
  await restart().drain();
  await restart().drain();
  await restart().drain();
  assert.equal(records.size, 543);
  assert.equal(restart().summary(month, building, 'sample').success, 55);
  assert.equal(restart().summary(month, building, 'sample').message, '目标表没有权限');
  assert.equal(restart().summary(month, building, 'review').success, 488);
  assert.equal(restart().summary(month, building, 'review').message, 'timeout of 1501ms exceeded');
  assert.deepEqual(store.read().sheets[1], before[1]);
  assert.deepEqual(dataWithoutSync(store.read().sheets[0]), dataWithoutSync(before[0]));

  // A fresh timeout from the transport still reaches the normal terminal state.
  let newAttempts = 0;
  gateway.ensureSchema = async () => { newAttempts++; throw new Error('timeout of 6ms exceeded'); };
  store.update(state => { queueStocktakeResult(state.sheets[0].lines.at(-1)); return true; });
  for (let i = 0; i < 3; i++) {
    await restart().drain();
    store.update(state => { state.sheets[0].lines.at(-1).sync.retryAt = null; return true; });
  }
  await restart().drain();
  assert.equal(newAttempts, 3);
}

async function testHistoryAndImmediateDelivery(folder) {
  const store = new InventoryStocktakeStore(join(folder, 'history-vs-current.json'));
  const sheets = new InventoryStocktakeService(store, source, people);
  const building = 'A楼', month = stocktakeMonth();
  const principal = {role:'inventory_admin', purchaseBuilding:building, accountId:'fixture-operator'};
  sheets.generateMissing(month, building, await source.snapshot(building));
  const liveIds = new Map();
  store.update(state => {
    const [sheet] = state.sheets;
    state.resultRecords = {};
    for (const [scope, section] of [['sample', sheet], ['review', sheet.review]]) {
      const [template] = section.lines;
      const imported = pauseInheritedResult(template);
      imported.version++;
      imported.sync.version = imported.version - 1;
      const active = structuredClone(template);
      active.inventory.recordId += '-active';
      queueStocktakeResult(active);
      Object.assign(active.sync, {status:'error', attempts:3, error:'隔离：权限待恢复'});
      section.lines = [imported, active];
      const remoteId = `current-${scope}`;
      liveIds.set(active.inventory.recordId, remoteId);
      state.resultRecords[active.inventory.recordId] = remoteId;
    }
    return true;
  });
  const writes = [];
  const gateway = {
    ensureSchema: async () => {},
    index: async () => assert.fail('current rows already have known destination IDs'),
    update: async records => writes.push(...records),
  };
  const sync = new InventoryStocktakeResultsSync(store, gateway);
  const before = store.read().sheets[0];
  await sync.drain();
  assert.equal(writes.length, 0, 'held history and exhausted live errors are not re-queued');
  for (const scope of ['sample', 'review']) {
    const status = sync.summary(month, building, scope, principal);
    assert.equal(status.historical, 1);
    assert.equal(status.error, 1);
    assert.equal(status.message, '隔离：权限待恢复');
    assert.deepEqual(status.lineStates.map(row => row[2]), ['historical', 'error']);
  }
  const called = [];
  sheets.onResultsQueued = () => { called.push(performance.now()); setImmediate(() => sync.kick()); };
  for (const scope of ['sample', 'review'])
    sheets.retrySync({month, building, scope, clientMutationId:`fixture-retry-${scope}`}, principal, 'fixture', sync);
  const started = performance.now();
  while (writes.length < 2 && performance.now() - started < 2000)
    await new Promise(resolve => setTimeout(resolve, 10));
  await sync.onModuleDestroy();
  assert.equal(called.length, 2);
  assert.deepEqual(new Set(writes.map(row => row.record_id)), new Set(liveIds.values()));
  const after = store.read().sheets[0];
  assert.deepEqual(after.lines[0], before.lines[0]);
  assert.deepEqual(after.review.lines[0], before.review.lines[0]);
  for (const scope of ['sample', 'review'])
    assert.deepEqual(sync.summary(month, building, scope, principal).lineStates.map(row => row[2]), ['historical', 'success']);
  console.log(`PASS both scopes: history excluded from retries; committed result wake and simulated delivery in ${Math.round(performance.now() - started)} ms`);

  const sample = after.lines[0];
  store.update(state => { state.resultRecords[sample.inventory.recordId] = 'current-new-confirm'; return true; });
  const confirming = new InventoryStocktakeResultsSync(store, gateway);
  sheets.onResultsQueued = () => setImmediate(() => confirming.kick());
  const begin = performance.now();
  const confirmed = await sheets.writeLine({month, building, scope:'sample', recordId:sample.inventory.recordId,
    expectedVersion:sample.version, clientMutationId:'fixture-new-confirm', actualQuantity:sample.inventory.quantity,
    note:'', confirmer:person}, principal, 'fixture', 'confirm');
  assert.equal(confirmed.line.status, 'confirmed');
  while (writes.length < 3 && performance.now() - begin < 2000)
    await new Promise(resolve => setTimeout(resolve, 10));
  await confirming.onModuleDestroy();
  assert.equal(writes.at(-1).record_id, 'current-new-confirm');
  assert.equal(writes.at(-1).fields['盘点状态'], '已确认');
  assert.deepEqual(confirming.summary(month, building, 'sample', principal).lineStates[0],
    [sample.inventory.recordId, sample.version + 1, 'success']);
  console.log(`PASS new confirmation uses its own current receipt and immediate wake in ${Math.round(performance.now() - begin)} ms`);
}

async function testPendingQuantities(folder) {
  const store = new InventoryStocktakeStore(join(folder, 'pending-quantities.json'));
  const building = 'A楼', month = stocktakeMonth();
  const principal = { role:'admin', accountId:'fixture-quantity' };
  const snapshot = await source.snapshot(building);
  const live = new Map(snapshot.items.map(item => [item.recordId, {...item, quantity:item.quantity + 7}]));
  let reads = 0;
  let timedOut = false;
  const sheets = new InventoryStocktakeService(store, {
    current: async item => live.get(item.recordId),
    currentMany: async items => {
      reads++;
      if (timedOut) throw Object.assign(new Error('fixture timeout'), { code: 'ETIMEDOUT' });
      return items.map(item => live.get(item.recordId));
    },
  }, people);
  sheets.generateMissing(month,building,snapshot);
  const read = scope => sheets.get(month,building,principal,scope);
  const pending = (scope, refresh) => sheets.pendingQuantities(month,building,principal,scope,refresh);
  const original = read('sample').lines[0];
  const [first, duplicate] = await Promise.all([pending('sample'),pending('sample')]);
  assert.deepEqual(first,duplicate);
  assert.equal(reads,1,'concurrent pages share the same scoped inventory read');
  const sampleQty = first.rows[0].quantity;
  assert.equal(sampleQty,original.inventory.quantity + 7);
  assert.deepEqual(read('sample').lines[0],original,'a live read leaves the saved quantity and draft untouched');
  timedOut = true;
  await assert.rejects(pending('sample', true), error => error.getStatus() === 503);
  timedOut = false;
  await Promise.all([pending('sample', true), pending('sample', true)]);
  assert.equal(reads, 3, 'manual retry replaces a failed cache entry and shares the new in-flight read');
  const request = { month,building,scope:'sample',recordId:original.inventory.recordId,
    expectedVersion:original.version,actualQuantity:sampleQty,confirmer:person,note:'' };
  await assert.rejects(sheets.writeLine({...request,clientMutationId:'fixture-book-stale',actualQuantity:original.inventory.quantity},principal,'fixture','confirm'),
    error=>error.getStatus()===409);
  const saved = await sheets.writeLine({...request,clientMutationId:'fixture-book-latest',expectedBookQuantity:sampleQty},principal,'fixture','confirm');
  assert.equal(saved.line.inventory.quantity,sampleQty);
  live.get(original.inventory.recordId).quantity++;
  assert.equal(read('sample').lines[0].inventory.quantity,sampleQty);
  assert.deepEqual((await pending('sample')).rows,[],'confirmed lines leave the live refresh set');

  const review = read('review');
  const preview = await pending('review');
  assert.equal(preview.unavailable,0);
  const quantities = new Map(preview.rows.map(row=>[row.recordId,row.quantity]));
  const result = await sheets.confirmReview({ month,building,scope:'review',expectedVersion:review.version,
    confirmer:person,clientMutationId:'fixture-book-review',lines:review.lines.map(line=>({
      recordId:line.inventory.recordId,expectedVersion:line.version,expectedBookQuantity:quantities.get(line.inventory.recordId),
      confirmer:null,note:'',actualQuantity:null,
    })) },principal,'fixture');
  for(const line of result.lines) {
    assert.equal(line.status,'confirmed');
    assert.equal(line.actualQuantity,quantities.get(line.inventory.recordId));
    assert.equal(line.inventory.quantity,line.actualQuantity);
  }
  const undone = await sheets.undoReview({ month,building,scope:'review',expectedVersion:result.version,
    batchId:result.latestBulk.id,clientMutationId:'fixture-book-undo'},principal,'fixture');
  const reopened = undone.lines[0];
  live.set(reopened.inventory.recordId,{...live.get(reopened.inventory.recordId),quantity:reopened.inventory.quantity+1});
  const fresh = await sheets.writeLine({ month,building,scope:'review',recordId:reopened.inventory.recordId,
    expectedVersion:reopened.version,clientMutationId:'fixture-book-reload',actualQuantity:null,confirmer:null,note:'' },principal,'fixture','refresh');
  assert.equal((await pending('review')).rows.find(item=>item.recordId===reopened.inventory.recordId).quantity,
    fresh.line.inventory.quantity,'explicit refresh cannot be overlaid with a cache entry for the old quantity');
  console.log('PASS scoped pending inventory, shared reads, stale confirmation, and frozen confirmed quantities');
}

async function testPendingInventoryTransport() {
  const readable = {record_id:'fixture-readable', fields:{'剩余库存':3}};
  const gateway = new InventoryWorkflowGateway({axiosRef:{post:async () => ({data:{code:0,data:{
    records:[readable], forbidden_record_ids:['fixture-restricted'], absent_record_ids:['fixture-missing'],
  }}})}});
  gateway.getTenantAccessToken = async () => 'fixture-token';
  const ids = [readable.record_id,'fixture-restricted','fixture-missing'];
  await assert.rejects(gateway.getRecords('fixture-base','fixture-table',ids,'库存台账',{allowMissing:true}), /无权读取/);
  const absent = [], forbidden = [];
  assert.deepEqual(await gateway.getRecords('fixture-base','fixture-table',ids,'库存台账',{
    allowMissing:true,allowForbidden:true,
    onUnavailable: (a,f) => { absent.push(...a); forbidden.push(...f); },
  }),[readable]);
  assert.deepEqual(absent,['fixture-missing']);
  assert.deepEqual(forbidden,['fixture-restricted']);

  const abort = new AbortController();
  let attempts = 0;
  const slow = new InventoryWorkflowGateway({axiosRef:{post:async (_url, _data, options) => {
    assert.equal(options.signal,abort.signal);
    attempts++;
    abort.abort();
    throw new Error('mock transport interrupted');
  }}});
  slow.getTenantAccessToken = async () => 'fixture-token';
  await assert.rejects(slow.getRecords('fixture-base','fixture-table',Array.from({length:101},(_,i)=>'fixture-'+i),
    '库存台账',{signal:abort.signal}), error=>error.name==='AbortError');
  assert.equal(attempts,1,'cancelled preview must not retry or start the next batch');
  console.log('PASS inventory preview skips explicitly unavailable records and cancels the remaining transport work');
}

async function testLiveInventoryReconciliation(folder) {
  const store = new InventoryStocktakeStore(join(folder, 'reconcile-inventory.json'));
  const building = 'A楼', month = stocktakeMonth();
  const principal = { role:'admin', accountId:'fixture-quantity' };
  const snapshot = await source.snapshot(building);
  const { InventoryStocktakeSource } = load('inventory-stocktake.source');
  const records = new Map(snapshot.items.map(item => [item.recordId, {
    record_id: item.recordId, fields: {
      '物品类别号':item.sku, '原物品类别号':item.sku, '名称':item.name, '楼栋':building,
      '计数单位':item.unit, '存放位置（程序）':item.location, '剩余库存':item.quantity, '所属设备':'电气',
    },
  }]));
  const denied = new Set();
  const live = new InventoryStocktakeSource({}, {getRecords:async (_base,_table,ids,_label,options) => {
    options.onUnavailable(ids.filter(id => !records.has(id)),ids.filter(id => denied.has(id)));
    return ids.filter(id => records.has(id) && !denied.has(id)).map(id => records.get(id));
  }});
  live.config=async()=>({appToken:'fixture'});
  live.readFreshTables=async queries=>{
    assert.equal(queries.length,1);
    assert.equal(queries[0].allowStale,false);
    return [[...records.values()].filter(row=>!denied.has(row.record_id))];
  };
  process.env.FEISHU_WAREHOUSE_INVENTORY_TABLE_ID='fixture';
  const sheets = new InventoryStocktakeService(store,live,people);
  const original = await live.inspectPending(snapshot.items);
  snapshot.items = [...original.items.values()];
  const sheet = sheets.generateMissing(month,building,snapshot);
  const removed = sheet.lines[0].inventory.recordId;
  const [renamed,restricted] = sheet.review.lines.map(line => line.inventory.recordId);
  sheets.autoReconcile=true;
  for(const [id,scope] of [[removed,'sample'],[renamed,'review']]){
    Object.assign(records.get(id).fields,{'计数单位':'盒','名称':'新版物资','剩余库存':0,'存放位置（程序）':'新库位'});
    const result=await sheets.pendingQuantities(month,building,principal,scope,true);
    assert.equal(result.unavailable,0);
    const current=sheets.get(month,building,principal,scope);
    const line=current.lines.find(row=>row.inventory.recordId===id);
    assert.equal(result.sheetVersion,current.version);
    assert.equal(line.inventory.unit,'盒');
    assert.equal(line.inventory.quantity,0);
    assert.equal(line.inventory.name,'新版物资');
    assert.equal(line.inventory.location,'新库位');
    assert.equal(line.quantityReviewRequired,undefined);
    assert.equal(line.sync.status,'pending');
    await sheets.pendingQuantities(month,building,principal,scope,true);
    assert.equal(sheets.get(month,building,principal,scope).version,current.version);
  }
  sheets.autoReconcile=false;
  records.delete(removed);
  records.get(renamed).fields['物品类别号']='NEW-01';
  denied.add(restricted);
  const preview=await sheets.pendingQuantities(month,building,principal,'review',true);
  assert.deepEqual(preview.reasons,{'类别号变更':1,'无读取权限':1});
  await sheets.reconcileCurrentMonth();
  await sheets.reconcileCurrentMonth();
  const saved=store.read().sheets[0];
  assert.equal(saved.inventoryCount,2);
  assert.deepEqual(saved.removedInventory.map(row=>row.recordId),[removed]);
  assert.equal(saved.lines.length,0);
  assert.equal(saved.review.lines.length,2);
  assert.equal(saved.review.lines[0].inventory.sku,'NEW-01');
  assert.equal(saved.review.lines[1].inventory.sku,sheet.review.lines[1].inventory.sku);
  assert.equal(sheets.overview(month,principal).buildings.find(row=>row.building===building).total,0);
  denied.clear();
  records.get(restricted).fields['剩余库存']=null;
  assert.deepEqual((await sheets.pendingQuantities(month,building,principal,'review',true)).reasons,{'库存数量无效':1});
  records.get(restricted).fields['剩余库存']=0;
  store.update(state => {state.sheets[0].review.lines[1].note='已填写';return true;});
  records.delete(restricted);
  await sheets.reconcileCurrentMonth();
  assert.equal(store.read().sheets[0].review.lines[1].note,'已填写');
  const originalRestricted=sheet.review.lines[1].inventory;
  records.delete(renamed);
  records.set(restricted, {record_id:restricted,fields:{
    '楼栋':building,'计数单位':originalRestricted.unit,'存放位置（程序）':originalRestricted.location,
    '名称':originalRestricted.name,'剩余库存':0,'所属设备':'电气','物品类别号':'OTHER'}});
  const after=await sheets.pendingQuantities(month,building,principal,'review',true);
  assert.equal(after.issues[renamed],'源记录已删除');
  assert.equal(after.issues[restricted],'类别号变更');
  await sheets.reconcileCurrentMonth();
  assert.equal(store.read().sheets[0].review.lines.length,1);
  sheets.autoReconcile=true;
  const remaining=store.read().sheets[0].review.lines[0];
  const last=records.get(remaining.inventory.recordId);
  store.update(state=>{const row=state.sheets[0].review.lines[0];row.note='保留草稿';row.actualQuantity=8;return true});
  last.fields['计数单位']='箱';
  last.fields['剩余库存']=9;
  const prior=remaining.inventory.unit;
  const updated=await sheets.pendingQuantities(month,building,principal,'review',true);
  assert.equal(updated.unavailable,0);
  const copy=store.read().sheets[0].review.lines[0];
  assert.equal(copy.note,'保留草稿');
  assert.deepEqual(copy.previousCount,{quantity:8,unit:prior});
  assert.equal(copy.inventory.unit,'箱');
  assert.equal(copy.actualQuantity,null);
  assert.equal(copy.quantityReviewRequired,true);
  const add='new-record';
  records.set(add,{record_id:add,fields:{...last.fields,'物品类别号':'NEW-02'}});
  records.set('other',{record_id:'other',fields:{...last.fields,'楼栋':'B楼'}});
  await sheets.reconcileCurrentMonth();
  await sheets.reconcileCurrentMonth();
  const review=store.read().sheets[0].review;
  assert.deepEqual(review.lines.map(l=>l.inventory.recordId),[restricted,add]);
  assert.equal(review.lines[1].inventory.quantity,9);
  assert.equal(review.lines[1].sync.status,'pending');
  console.log('PASS both live scopes refresh names, units, zero balances, locations, drafts and new records by ID');
  console.log('PASS missing records, verified renumbering, permission, invalid quantity and saved draft protection');
}

const folder = mkdtempSync(join(tmpdir(), 'lighthouse-delivery-'));
testMonthField().then(() => testDelivery(folder))
  .then(() => testLegacyTimeoutRecovery(folder))
  .then(() => testHistoryAndImmediateDelivery(folder))
  .then(() => testPendingQuantities(folder))
  .then(testPendingInventoryTransport)
  .then(() => testLiveInventoryReconciliation(folder))
  .then(() => console.log('PASS result schema, 55+488 old timeouts, bounded retry, both scopes, uncertain creation, restart and reminder deduplication'))
  .catch(error => { console.error(error); process.exitCode = 1; })
  .finally(() => rmSync(folder, { recursive: true, force: true }));
