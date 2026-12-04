'use strict';

// Exercise the same packaged workers as the portal, with only the external transports replaced.
const assert = require('node:assert/strict');
const { mkdtempSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { source } = require('../fixture.cjs');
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
      now: () => Date.parse(month + '-02T08:00:00+08:00') });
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

const folder = mkdtempSync(join(tmpdir(), 'lighthouse-delivery-'));
testMonthField().then(() => testDelivery(folder))
  .then(() => testLegacyTimeoutRecovery(folder))
  .then(() => console.log('PASS result schema, 55+488 old timeouts, bounded retry, both scopes, uncertain creation, restart and reminder deduplication'))
  .catch(error => { console.error(error); process.exitCode = 1; })
  .finally(() => rmSync(folder, { recursive: true, force: true }));
