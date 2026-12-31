'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const test = require('node:test');
const runtime = require('./test-runtime.cjs');
const load = name => require(join(runtime, 'dist/server/modules/inventory-management', name));
const { InventoryStocktakeStore, ReadonlyInventoryStocktakeStore, STOCKTAKE_LEDGER_MAX_BYTES } = load('inventory-stocktake.store');
const { openLedgerAuthority } = require('../ledger_authority.cjs');
const { InventoryStocktakePhotoService } = load('inventory-stocktake-photo.service');
const photoId = '00000000-0000-4000-8000-000000000001';
const month = '2026-10';
function fixture(t) {
  const dir = fs.mkdtempSync(join(tmpdir(), 'stocktake-readonly-'));
  t.after(() => fs.rmSync(dir, {recursive:true, force:true}));
  const path = join(dir, 'ledger.json');
  const state = {version:1, historyStartedAt:null, receipts:[], sheets:[{month, building:'A楼', status:'open', version:1,
    lines:[{inventory:{recordId:'item-1', building:'A楼', specialty:'电气'}, status:'draft', version:1,
      photos:[{id:photoId, uploadedBy:'fixture', source:'album', uploadedAt:'2026-10-01T00:00:00Z'}]}]}]};
  function replace() {
    fs.writeFileSync(path+'.new', JSON.stringify(state));
    fs.renameSync(path+'.new', path);
  }
  replace();
  return {dir, path, state, replace, store:new ReadonlyInventoryStocktakeStore(path)};
}

test('readonly GET pins one snapshot across awaits; other requests see current bytes', async t => {
  const {store, path, state, replace} = fixture(t);
  const original = store.read();
  assert.equal(original.generationJobs.length, 0); // legacy normalization precedes freezing
  assert.throws(() => { original.sheets[0].lines[0].inventory.recordId = 'changed'; }, TypeError);
  assert.equal(store.read(), original);
  assert.throws(() => store.mutate('id','fp',()=>true), e=>e.getStatus()===403);
  assert.equal(fs.existsSync(path+'.lock'), false);
  let resume;
  const pause = new Promise(resolve => { resume = resolve; });
  const first = store.withSnapshot(async () => {
    const pinned = store.read();
    await pause;
    assert.equal(store.read(), pinned);
    assert.equal(pinned.sheets[0].version, 1);
  });
  state.sheets[0].version = 2;
  replace();
  try {
    assert.equal(store.withSnapshot(() => store.read()).sheets[0].version, 2);
  } finally { resume(); }
  await first;
  const writer = new InventoryStocktakeStore(path);
  writer.update(s => ++s.sheets[0].version);
  assert.equal(store.read().sheets[0].version, 3);
  const local = writer.read();
  local.sheets.length = 0;
  assert.equal(writer.read().sheets.length, 1);
});

test('missing, malformed, oversized and same-size invalid ledgers fail closed and recover', t => {
  const {store, path, replace} = fixture(t);
  const bytes = fs.readFileSync(path);
  const timestamp = new Date('2026-10-01T00:00:00Z');
  fs.utimesSync(path,timestamp,timestamp);
  const first = store.read();
  const unavailable = () => assert.throws(() => store.read(), e => e.getStatus() === 503);
  fs.writeFileSync(path, bytes.toString().replace('"version":1','"version":9'));
  fs.utimesSync(path,timestamp,timestamp);
  unavailable(); unavailable();
  fs.writeFileSync(path, '{');
  unavailable();
  fs.truncateSync(path, STOCKTAKE_LEDGER_MAX_BYTES+1);
  unavailable();
  fs.unlinkSync(path);
  unavailable();
  replace();
  assert.deepEqual(store.read(), first);
  assert.notEqual(store.read(), first);
});

test('large stocktake ledger survives a write, restart, and receipt replay above 32 MiB', t => {
  const {dir}=fixture(t);
  const file=join(dir,'large.json');
  const options={store:file,mode:'fixture'};
  const open=()=>{
    const authority=openLedgerAuthority(options,STOCKTAKE_LEDGER_MAX_BYTES);
    assert.ok(authority);
    const writer=new InventoryStocktakeStore(file);
    authority.guard(writer);
    return writer;
  };
  const writer=open();
  writer.mutate('fixture-previous-month','first',()=>({history:'x'.repeat(32*1024*1024)}));
  assert.ok(fs.statSync(file).size>32*1024*1024);
  const reopened=open();
  reopened.mutate('fixture-current-month','second',()=>({count:290}));
  assert.deepEqual(reopened.mutate('fixture-current-month','second',()=>assert.fail('duplicate')), {count:290});
  assert.equal(new ReadonlyInventoryStocktakeStore(file).read().receipts.length,2);
  assert.equal(open().replay('fixture-previous-month','first').history.length,32*1024*1024);
});

test('readonly photo owner and file variant follow the verified ledger and current principal', async t => {
  const {store, dir, path, state, replace} = fixture(t);
  const photos = new InventoryStocktakePhotoService(store, {}, {});
  const folder = join(dir, 'inventory-stocktake-photos');
  fs.mkdirSync(folder);
  fs.writeFileSync(join(folder,photoId+'.jpg'),'original');
  fs.writeFileSync(join(folder,photoId+'-thumb.jpg'),'thumbnail');
  const target = {month, building:'A楼', recordId:'item-1'};
  const read = (principal, variant='original') => store.withSnapshot(() => photos.read(target, photoId, variant, principal));
  const admin = {role:'admin'};
  assert.equal((await read(admin)).toString(), 'original');
  assert.equal((await read(admin,'thumbnail')).toString(), 'thumbnail');
  await assert.rejects(read({role:'building_admin',purchaseBuilding:'B楼',buildings:['B楼']}), e=>e.getStatus()===403);
  state.sheets[0].lines[0].inventory.recordId='item-2';
  replace();
  await assert.rejects(read(admin), e=>e.getStatus()===404);
  fs.writeFileSync(path,'{}');
  await assert.rejects(read(admin), e=>e.getStatus()===503);
  target.recordId='item-2';
  replace();
  assert.equal((await read(admin)).toString(),'original');
});
