'use strict';

// Called with a synthetic Python roster and its temporary directory. Both transports are in memory.
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join, resolve } = require('node:path');
const { source } = require('./fixture.cjs');
const [, , runtime, folder] = process.argv;
assert.equal(resolve(folder), process.cwd());
const load = name => require(join(runtime, 'dist/server/modules/inventory-management', name));
const { InventoryStocktakeStore } = load('inventory-stocktake.store');
const { InventoryStocktakeService } = load('inventory-stocktake.service');
const { InventoryStocktakeReminderService } = load('inventory-stocktake-reminder.service');
const { buildStocktakeReminderCard } = load('inventory-stocktake-reminder.model');

async function verify() {
  const roster = JSON.parse(readFileSync(0, 'utf8'));
  const month = new Date(Date.now() + 8 * 3600000).toISOString().slice(0, 7);
  const ledger = join(folder, 'reminder-fixture.json');
  const store = new InventoryStocktakeStore(ledger);
  new InventoryStocktakeService(store, source, {}).generateMissing(month, 'A楼', await source.snapshot('A楼'));
  store.update(state => {
    const sheet = state.sheets[0];
    assert.equal(sheet.lines.length, 1);
    assert.equal(sheet.review.lines.length, 2);
    sheet.lines[0].inventory.specialty = '暖通';
    sheet.review.lines[0].inventory.specialty = '电气';
    sheet.review.lines[1].inventory.specialty = '暖通';
    return true;
  });
  const base = new URL('https://lighthouse.invalid');
  const sheet = store.read().sheets[0];
  const { createBusinessPermissionEvaluator } = require(join(runtime, 'dist/shared/business-permissions.js'));
  const decide = createBusinessPermissionEvaluator(roster.principals.ou_a);
  for (const [action, specialty, building, allowed] of [
    ['read', '电气', 'A楼', true], ['read', '暖通', 'A楼', false], ['read', '电气', 'B楼', false],
    ['confirm', '电气', 'A楼', false], ['update', '电气', 'A楼', false], ['export', '电气', 'A楼', false],
  ]) assert.equal(decide({module:'stocktake', action, specialty, building}).allowed, allowed);
  const card = buildStocktakeReminderCard(sheet, 'initial', roster.principals.ou_a, base);
  assert.match(JSON.stringify(card), /重点抽盘 0 项 \/ 库存核盘 1 项/);
  assert.match(JSON.stringify(card), /scope=review/);
  assert.match(JSON.stringify(buildStocktakeReminderCard(sheet, 'initial', roster.principals.ou_admin, base)),
    /重点抽盘 1 项 \/ 库存核盘 2 项/);
  const reminder = buildStocktakeReminderCard(sheet, month + '-08', roster.principals.ou_a, base);
  assert.match(JSON.stringify(reminder), /未确认：重点抽盘 0 项 \/ 库存核盘 1 项/);
  const hiddenSheet = structuredClone(sheet);
  hiddenSheet.review.lines[0].inventory.specialty = '暖通';
  assert.equal(buildStocktakeReminderCard(hiddenSheet, 'initial', roster.principals.ou_a, base), null);

  let now = Date.parse(month + '-15T09:00:00+08:00');
  const calls = [], delivered = new Map();
  const worker = () => new InventoryStocktakeReminderService(new InventoryStocktakeStore(ledger),
    { resolveApprovers: async building => roster.warehouseResponsibleByBuilding[building].map(openId => ({ openId })) },
    { feishuPrincipal: id => roster.principals[id] },
    { sendInteractiveCard: async (id, payload, uuid) => {
      calls.push({ id, uuid, payload });
      const receipt = delivered.get(uuid) || 'om_fixture_' + id;
      delivered.set(uuid, receipt);
      if (id === 'ou_a' && calls.filter(call => call.id === id).length === 1) throw new Error('fixture lost acknowledgement');
      return receipt;
    } },
    { enabled: () => true, now: () => now, appId: () => roster.appId, publicBaseUrl: () => base.href,
      escalationRecipients:async()=>[{openId:'ou_a'},{openId:'ou_admin'},{openId:'ou_manager'}] });
  roster.principals.ou_manager=structuredClone(roster.principals.ou_admin);
  now -= 1;
  await worker().runPending(month);
  assert.equal(calls.length,0);
  now += 1;
  await worker().runPending(month);
  const batch = () => store.read().reminderBatches.find(row => row.period === 'initial' && row.building === 'A楼');
  const failed = batch().deliveries.find(row => row.openId === 'ou_a');
  assert.equal(failed.messageId, null);
  assert.ok(failed.retryAt > now);
  await worker().runPending(month);
  assert.equal(calls.length, 2);
  now = failed.retryAt;
  await worker().runPending(month);
  await worker().runPending(month);
  const attempts = calls.filter(call => call.id === 'ou_a');
  assert.equal(attempts.length, 2);
  assert.deepEqual(attempts[0], attempts[1]);
  assert.equal(calls.filter(call => call.id === 'ou_admin').length, 1);
  assert.equal(delivered.size, 2);
  assert.equal(batch().deliveries.find(row => row.openId === 'ou_a').messageId, 'om_fixture_ou_a');
  const scheduledCount=calls.length;
  now=Date.parse(month+'-25T08:59:59+08:00');
  await worker().runPending(month);
  assert.equal(calls.length,scheduledCount);
  now+=1000;
  await worker().runPending(month);
  await worker().runPending(month);
  assert.equal(calls.length,scheduledCount+3);
  assert.match(JSON.stringify(calls.at(-1).payload),/升级提醒/);
  const manual=await worker().manual(month,['A楼','B楼'],'manual-test');
  assert.deepEqual(manual.results.map(r=>r.status),['sent','missing']);
  assert.equal(manual.results[0].sent,2);
  await worker().manual(month,['A楼','B楼'],'manual-test');
  assert.equal(calls.length,scheduledCount+5);
  const done=structuredClone(sheet);
  done.status=done.review.status='completed';
  assert.equal(buildStocktakeReminderCard(done,'escalation',roster.principals.ou_admin,base),null);
  console.log(JSON.stringify({ month, electric: [0, 1], full: [1, 2], attempts: calls.length,
    distinctFixtureDeliveries: delivered.size, externalCalls: 0 }));
}
verify().catch(error => { console.error(error); process.exitCode = 1; });
