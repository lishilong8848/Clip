'use strict';

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const { randomBytes } = require('node:crypto');
const { mkdtempSync, readFileSync, rmSync } = require('node:fs');
const { dirname, join } = require('node:path');
const { createInterface } = require('node:readline');
const { deflateSync, crc32 } = require('node:zlib');
const { tmpdir } = require('node:os');
const { person } = require('./fixture.cjs');
const { hasExplicitStaffSource } = require('./engine.cjs');

function png() {
  const chunk = (name, bytes) => {
    const result = Buffer.alloc(12 + bytes.length);
    result.writeUInt32BE(bytes.length);
    result.write(name, 4, 'ascii');
    bytes.copy(result, 8);
    result.writeUInt32BE(crc32(result.subarray(4, 8 + bytes.length)), 8 + bytes.length);
    return result;
  };
  const side = 16;
  const header = Buffer.alloc(13);
  header.writeUInt32BE(side);
  header.writeUInt32BE(side, 4);
  header[8] = 8;
  header[9] = 2;
  return Buffer.concat([Buffer.from('89504e470d0a1a0a', 'hex'), chunk('IHDR', header),
    chunk('IDAT', deflateSync(Buffer.alloc(side * (1 + side * 3)))), chunk('IEND', Buffer.alloc(0))]);
}

const folder = mkdtempSync(join(tmpdir(), 'lighthouse-stocktake-engine-'));
const runtime = require('./development/test-runtime.cjs');
const ledger = join(folder, 'inventory-stocktake-ledger.json');
const key = randomBytes(32).toString('hex');
const prefix = '/api/inventory-management/stocktake/';
const admin = { accountId: 'test-admin', displayName: '测试管理员', role: 'admin', purchaseBuilding: null };
const aOnly = { accountId: 'test-a', displayName: 'A楼测试', role: 'inventory_admin', purchaseBuilding: 'A楼', buildings: ['A楼'] };
const month = new Date(Date.now() + 8 * 3600000).toISOString().slice(0, 7);
let child, origin;
const checks = [];

function spawnEngine(mode) {
  const osEnv = Object.fromEntries(Object.entries(process.env).filter(([name]) =>
    ['SYSTEMROOT','WINDIR','SYSTEMDRIVE','PATH','TEMP','TMP','TMPDIR','HOME','LOCALAPPDATA','USERPROFILE',
      'PROGRAMFILES','PROGRAMFILES(X86)','CHROME_PATH','EDGE_PATH','SCREENSHOT_BROWSER_PATH','DUTY_SCREENSHOT_BROWSER_PATH'].includes(name.toUpperCase())));
  const env = { ...osEnv, STOCKTAKE_ENGINE_RUNTIME: runtime, STOCKTAKE_ENGINE_MODE: mode, STOCKTAKE_ENGINE_STORE: ledger,
    STOCKTAKE_ENGINE_KEY: key, STOCKTAKE_ENGINE_PORT: '0',
    STOCKTAKE_ENGINE_SUPERVISED: '1', STOCKTAKE_ENGINE_FIXTURE_DELAY_MS: '250',
    STOCKTAKE_ENGINE_FEISHU_READ: 'false', STOCKTAKE_ENGINE_AUTO_GENERATE: 'false',
    STOCKTAKE_ENGINE_RESULT_SYNC: 'false', STOCKTAKE_ENGINE_REMINDERS: 'false' };
  return spawn(process.execPath, [join(__dirname, 'engine.cjs')], { cwd: folder, env, windowsHide: true, stdio: ['pipe', 'pipe', 'pipe'] });
}

async function start(mode) {
  child = spawnEngine(mode);
  child.stderr.setEncoding('utf8');
  let errors = '';
  child.stderr.on('data', data => { errors += data; });
  const lines = createInterface({ input: child.stdout });
  const ready = await new Promise((done, reject) => {
    const deadline = setTimeout(() => reject(new Error('No startup readiness: ' + errors)), 15000);
    child.once('exit', code => {
      clearTimeout(deadline);
      reject(new Error('Engine exited before readiness: ' + code + ' ' + errors));
    });
    lines.on('line', line => {
      try {
        const result = JSON.parse(line);
        if (result.ready) {
          clearTimeout(deadline);
          done(result);
        }
      } catch { /* Nest diagnostics are not protocol messages. */ }
    });
  });
  assert.equal(ready.mode, mode);
  assert.equal(ready.stocktakeRelease, JSON.parse(readFileSync(join(runtime, 'runtime-proof.json'), 'utf8')).releaseId);
  origin = 'http://127.0.0.1:' + ready.port;
}

async function stop() {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, 'close');
  let proof = '';
  child.stdout.on('data', block => { proof += block; });
  child.stdin.end();
  const [code] = await exited;
  assert.equal(code, 0, 'supervised worker stopped normally');
  assert.match(proof, /"stopped":true/, 'supervised shutdown acknowledgement missing');
}

async function request(action, status, { p = admin, method = 'GET', body, auth = true, originHeader } = {}) {
  const headers = {};
  if (auth) headers.Authorization = 'Bearer ' + key;
  if (p) headers['X-Stocktake-Principal'] = Buffer.from(JSON.stringify({ principal: p })).toString('base64url');
  if (originHeader) headers.Origin = originHeader;
  if (body && !(body instanceof FormData)) {
    headers['Content-Type'] = 'application/json';
    body = JSON.stringify(body);
  }
  const result = await fetch(origin + prefix + action, { method, headers, body, signal: AbortSignal.timeout(8000) });
  const type = result.headers.get('content-type') || '';
  const data = type.startsWith('image/') ? Buffer.from(await result.arrayBuffer())
    : type.includes('json') ? await result.json() : await result.text();
  assert.equal(result.status, status, action + ' ' + (Buffer.isBuffer(data) ? `${data.length} image bytes` : JSON.stringify(data)));
  return data;
}

async function waitFor(read, condition) {
  const timer = Date.now() + 6000;
  for (;;) {
    const state = await read();
    if (condition(state)) return state;
    assert.ok(Date.now() < timer, 'job did not complete: ' + JSON.stringify(state));
    await new Promise(resolve => setTimeout(resolve, 50));
  }
}

async function main() {
  const { parseFeishuBitableLink } = require(join(runtime, 'dist/server/common/config/external-services.config.js'));
  assert.equal(hasExplicitStaffSource({}, parseFeishuBitableLink), false);
  assert.equal(hasExplicitStaffSource({FEISHU_ACTIVE_EMPLOYEE_APP_TOKEN:'bascnFixture'}, parseFeishuBitableLink), false);
  for (const prefix of ['FEISHU_ACTIVE_EMPLOYEE_', 'FEISHU_PERSONNEL_MOVEMENT_', 'FEISHU_ORG_', 'FEISHU_ORGANIZATION_']) {
    assert.equal(hasExplicitStaffSource({[prefix+'TABLE_ID']:'tblFixture', [prefix+'APP_TOKEN']:'bascnFixture'}, parseFeishuBitableLink), true);
  }
  assert.equal(hasExplicitStaffSource({FEISHU_ACTIVE_EMPLOYEE_SOURCE_URL:'https://fixture.invalid/base/bascnFixture?table=tblFixture'}, parseFeishuBitableLink), true);
  assert.equal(hasExplicitStaffSource({
    FEISHU_PERSONNEL_MOVEMENT_SOURCE_URL:'https://fixture.invalid/wiki/wikiFixture',
    FEISHU_ORGANIZATION_TABLE_ID:'tblFixture',
  }, parseFeishuBitableLink), true);
  checks.push('live personnel requires an explicit base/table binding or equivalent aliases');
  await start('fixture');
  const conflict = spawnEngine('fixture');
  let conflictDetails = '';
  conflict.stderr.on('data', bytes => { conflictDetails += bytes; });
  const competing = once(conflict, 'close');
  const competingTimeout = setTimeout(() => conflict.kill(), 5000);
  const [competingCode] = await competing;
  clearTimeout(competingTimeout);
  assert.equal(competingCode, 1);
  assert.match(conflictDetails, /holds the stocktake writer lock/);
  await request('overview?month=' + month, 403, { auth: false });
  await request('overview?month=' + month, 403, { p: null });
  await request('overview?month=' + month, 403, { originHeader: 'http://127.0.0.1' });
  const unauthorized = { ...aOnly, permissionContext: { module: 'stocktake', action: 'delete' } };
  await request('sheet?month=' + month + '&building=B%E6%A5%BC&scope=review', 403, { p: unauthorized });
  checks.push('loopback key, request origin, trusted identity, and building authorization');

  const generate = { month, clientMutationId: 'fixture-accept-202612' };
  const accepted = await request('generate', 202, { method: 'POST', body: generate });
  await waitFor(() => request('overview?month=' + month, 200), value => value.generation?.status === 'running');
  await stop();
  assert.equal(JSON.parse(readFileSync(ledger)).generationJobs.find(job => job.id === accepted.id).status, 'success');
  await start('fixture');
  const overview = await waitFor(() => request('overview?month=' + month, 200), value => value.generation?.status === 'success');
  assert.equal(overview.generation.id, accepted.id);
  const dedup = await request('generate', 202, { method: 'POST', body: generate });
  assert.equal(dedup.id, accepted.id);
  const scoped = await request('overview?month=' + month, 200, { p: aOnly });
  assert.deepEqual(scoped.buildings.map(value => value.building), ['A楼']);
  await request('people?query=STK1', 200, { p: aOnly });
  checks.push('month generation, polling, replay, employee lookup, and scoped overview');

  const params = p => new URLSearchParams({ month, building: 'A楼', ...p }).toString();
  const sample = await request('sheet?' + params({ scope: 'sample' }), 200, { p: aOnly });
  const review = await request('sheet?' + params({ scope: 'review' }), 200);
  assert.equal(sample.lines.length, 1);
  assert.equal(review.lines.length, 2);
  assert.ok(review.lines.every(line => line.inventory.recordId !== sample.lines[0].inventory.recordId));

  const sampleLine = sample.lines[0];
  const photoQueries = [];
  const photo = ({ scope, recordId, clientMutationId, source }) => {
    const form = new FormData();
    for (const [name, value] of Object.entries({ month, building: 'A楼', recordId, scope, clientMutationId, source }))
      if (value !== undefined) form.set(name, value);
    form.set('file', new Blob([png()], { type: 'image/png' }), 'synthetic.png');
    return form;
  };
  for (const [scope, line, source] of [['sample', sampleLine, 'camera'], ['review', review.lines[0], 'album']]) {
    const recordId = line.inventory.recordId;
    const input = { scope, recordId, clientMutationId: 'fixture-photo-' + scope, source };
    const upload = (body, status = 201) => request('photo', status, { p: aOnly, method: 'POST', body: photo(body) });
    const image = await upload(scope === 'sample' ? { ...input, scope: undefined } : input);
    assert.equal((await upload(input)).id, image.id);
    const target = { scope, recordId, id: image.id };
    photoQueries.push(params({ ...target, variant: 'thumbnail' }));
    for (const variant of ['thumbnail', 'original'])
      assert.equal((await request('photo?' + params({ ...target, variant }), 200, { p: aOnly })).subarray(0, 2).toString('hex'), 'ffd8');
    await request('photo?' + params({ ...target, scope: scope === 'sample' ? 'review' : 'sample' }), 404);
    await request('photo?' + params(target), 403, {
      p: { ...aOnly, purchaseBuilding: 'B楼', buildings: ['B楼'] },
    });
    const saved = await request('sheet?' + params({ scope }), 200, { p: aOnly });
    const savedLine = saved.lines.find(entry => entry.inventory.recordId === recordId);
    assert.deepEqual(savedLine.photos, [image]);
    assert.equal(savedLine.version, line.version);
  }
  const invalidPhoto = photo({ scope: 'invalid', recordId: sampleLine.inventory.recordId,
    clientMutationId: 'fixture-invalid-photo', source: 'album' });
  assert.equal((await request('photo', 400, {p:aOnly, method:'POST', body:invalidPhoto})).message,'盘点类型无效');
  checks.push('camera and album uploads, legacy scope, replay, paired images, and scope isolation');

  const row = {
    scope: 'sample', month, building: 'A楼', recordId: sampleLine.inventory.recordId,
    expectedVersion: sampleLine.version, clientMutationId: 'fixture-confirm-sample', actualQuantity: 0,
    confirmer: person, note: '合成盘点差异',
  };
  const confirmed = await request('confirm', 201, { p: aOnly, method: 'POST', body: row });
  assert.equal(confirmed.line.actualQuantity, 0);
  assert.deepEqual(await request('confirm', 201, { p: aOnly, method: 'POST', body: row }), confirmed);
  const complete = { month, building: 'A楼', scope: 'sample', expectedVersion: 0, clientMutationId: 'fixture-complete-sample' };
  complete.expectedVersion = (await request('sheet?' + params({ scope: 'sample' }), 200)).version;
  assert.equal((await request('complete', 201, { p: aOnly, method: 'POST', body: complete })).status, 'completed');
  const bulkInput = { scope: 'review', month, building: 'A楼', expectedVersion: review.version,
    clientMutationId: 'fixture-bulk-review', confirmer: person,
    lines: review.lines.map(item => ({
      recordId: item.inventory.recordId, expectedVersion: item.version, actualQuantity: null, confirmer: null, note: '',
    })) };
  const batch = await request('bulk-confirm', 202, { p: aOnly, method: 'POST', body: bulkInput });
  const bulkQuery = 'bulk-status?' + params({ id: batch.id });
  const batchDone = await waitFor(() => request(bulkQuery, 200, { p: aOnly }), value => value.status === 'success');
  assert.equal(batchDone.confirmedCount, 2);
  await request(bulkQuery, 404); // an administrator cannot claim a different accepted request
  const bulkSaved = await request('sheet?' + params({ scope: 'review' }), 200, { p: aOnly });
  const undo = { scope: 'review', month, building: 'A楼', expectedVersion: bulkSaved.version,
    batchId: bulkSaved.latestBulk.id, clientMutationId: 'fixture-bulk-undo' };
  const undone = await request('bulk-undo', 201, { p: aOnly, method: 'POST', body: undo });
  assert.equal(undone.latestBulk.status, 'undone');
  assert.ok(undone.lines.every(line => line.status === 'draft' && line.actualQuantity === null));
  checks.push('zero quantity, completion, bulk confirmation, original owner, and latest batch undo');

  const subset = { ...bulkInput, clientMutationId: 'fixture-filtered', expectedVersion: undone.version,
    lines: [{ ...bulkInput.lines[0], expectedVersion: undone.lines[0].version }] };
  const sendBatch = (body, status = 202) => request('bulk-confirm', status, {p:aOnly,method:'POST',body});
  await sendBatch({...subset,lines:[]},400);
  await sendBatch({...subset,lines:[...subset.lines,...subset.lines]},400);
  await sendBatch({...subset,lines:[...subset.lines,{...subset.lines[0],recordId:'recNotOnSheet'}]},409);
  await sendBatch({...subset,lines:[{...subset.lines[0],expectedVersion:0}]},409);
  const filtered = await sendBatch(subset);
  const finished = await waitFor(() => request('bulk-status?' + params({id:filtered.id}),200,{p:aOnly}), job=>job.status==='success');
  assert.equal(finished.confirmedCount,1);
  assert.equal((await sendBatch(subset)).id,filtered.id);
  await sendBatch({...subset,lines:[bulkInput.lines[1]]},409);
  const getReview = () => request('sheet?' + params({scope:'review'}),200,{p:aOnly});
  const after = await getReview();
  assert.equal(after.version,undone.version+1);
  assert.equal(after.lines[0].status,'confirmed');
  assert.deepEqual(after.lines[1],undone.lines[1]);
  await sendBatch({...subset,clientMutationId:'fixture-already-confirmed',expectedVersion:after.version,
    lines:[{...subset.lines[0],expectedVersion:after.lines[0].version}]},409);
  const rolledBack = await request('bulk-undo',201,{p:aOnly,method:'POST',body:{
    ...undo,clientMutationId:'fixture-subset-undo',batchId:after.latestBulk.id,expectedVersion:after.version}});
  assert.equal(rolledBack.lines[0].status,'draft');
  assert.deepEqual(rolledBack.lines[1],undone.lines[1]);
  checks.push('filtered subset, invalid members, replay and exact batch rollback');

  const beforeRestart = readFileSync(ledger);
  const { buildStocktakeReminderCard } = require(join(
    runtime,
    'dist/server/modules/inventory-management/inventory-stocktake-reminder.model.js'));
  const sheet = JSON.parse(beforeRestart).sheets.find(value => value.building === 'A楼');
  const recipient = new URL('https://fixture.invalid');
  const parseCardLink = card => {
    const match = JSON.stringify(card).match(/https:\/\/fixture\.invalid\/stocktake\?[^"]+/);
    assert.ok(match, 'reminder uses the Lighthouse-native page');
    return new URL(match[0]);
  };
  const reviewLink = parseCardLink(buildStocktakeReminderCard(sheet, 'initial', admin, recipient));
  assert.deepEqual(Object.fromEntries(reviewLink.searchParams), {
    scope: 'review', month, building: 'A楼', filter: 'pending',
  });
  const focusLink = parseCardLink(buildStocktakeReminderCard(
    {...sheet, status:'open', lines: sheet.lines.map(line => ({...line, status:'draft'}))},
    'initial', admin, recipient));
  assert.equal(focusLink.searchParams.get('scope'), 'focus');
  checks.push('unsigned fixture cards retain native review and focus deep links without sending');
  await stop();
  await start('readonly');
  assert.equal((await request('sheet?' + params({ scope: 'sample' }), 200, { p: aOnly })).status, 'completed');
  assert.equal((await request('export?' + params({ scope: 'review' }), 200)).lines.length, 2);
  for (const query of photoQueries)
    assert.equal((await request('photo?' + query, 200)).subarray(0, 2).toString('hex'), 'ffd8');
  await request('generate', 403, { method: 'POST', body: generate });
  assert.deepEqual(readFileSync(ledger), beforeRestart);
  checks.push('persisted history and photo after restart, full export, readonly rejects writes');
  await stop();
  if (process.argv.includes('--graceful-only')) return;
  await start('fixture');
  const crashed = once(child, 'close');
  child.kill('SIGKILL');
  await crashed;
  await start('fixture');
  assert.equal((await request('sheet?' + params({ scope: 'sample' }), 200)).status, 'completed');
  checks.push('exclusive writer, supervised task drain, and crash releases writer fencing');
}

main().catch(error => { console.error(error); process.exitCode = 1; }).finally(async () => {
  await stop();
  assert.equal(dirname(folder), tmpdir());
  rmSync(folder, { recursive: true, force: true });
  if (!process.exitCode) console.log(JSON.stringify({ passed: true, checks, externalWrites: 0 }));
});
