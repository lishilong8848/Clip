import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { createServer } from 'vite';
import vue from '@vitejs/plugin-vue';
import { chromium } from 'playwright';
import { fixture } from './host-ui.mjs';

const require = createRequire(import.meta.url);
Object.assign(process.env,{FEISHU_APP_ID:'cli_fixture',FEISHU_APP_SECRET:'fixture-only'});
const runtime = require('../../../../inventory_stocktake_engine/development/test-runtime.cjs');
const { source, people, person } = require('../../../../inventory_stocktake_engine/fixture.cjs');
const { applyClosedHistory, pauseInheritedResult } = require('../../../../inventory_stocktake_engine/closed_history.cjs');
const { openLedgerAuthority } = require('../../../../inventory_stocktake_engine/ledger_authority.cjs');
const load = name => require(join(runtime, 'dist/server/modules/inventory-management', name));
const { InventoryStocktakeService } = load('inventory-stocktake.service');
const { InventoryStocktakeStore } = load('inventory-stocktake.store');
const { InventoryStocktakeResultsSync } = load('inventory-stocktake-results.sync');
const { InventoryStocktakeResultsGateway } = load('inventory-stocktake-results.gateway');
const { STOCKTAKE_RESULT_FIELDS } = load('inventory-stocktake-results.model');
const { stocktakeMonth } = load('inventory-stocktake.rules');

const month = stocktakeMonth(), building = 'A楼';
const principal = { role:'inventory_admin', purchaseBuilding:building, accountId:'fixture-writer', buildings:[building] };
const directory = await mkdtemp(join(tmpdir(), 'stocktake-timing-'));
const store = new InventoryStocktakeStore(join(directory, 'ledger.json'));
openLedgerAuthority({store:store.path,mode:'fixture'}).guard(store);
const records = new Map(), writes = [], reads = [];
let lostReceipt = false;
let simulateLossFor = '';
const feishuRoundTripMs = 80, portalResponseMs = 35;
const ok = data => ({data:{code:0,data}});

const schema = {getFieldSchemas:async () => Object.entries(STOCKTAKE_RESULT_FIELDS)
  .map(([fieldName,type]) => ({fieldName,type,writable:true})), ensureTextField:async () => {}};
const http = {axiosRef:{
  post:async url => {
    assert(url.endsWith('/tenant_access_token/internal'));
    return {data:{code:0,tenant_access_token:'fixture',expire:3600}};
  },
  request:async ({url,data}) => {
    await delay(feishuRoundTripMs);
    if (url.endsWith('/records/batch_update')) {
      for (const row of data.records) {
        writes.push(row);
        records.set(row.record_id, {...records.get(row.record_id),...row.fields});
      }
      return ok({records:data.records});
    }
    assert(url.endsWith('/records/batch_get'));
    if (simulateLossFor && data.record_ids.includes(simulateLossFor) && !lostReceipt) {
      lostReceipt = true;
      throw new Error('fixture: committed remotely, readback dropped');
    }
    const rows = data.record_ids.map(record_id => ({record_id,fields:records.get(record_id)}));
    reads.push({at:Date.now(), confirmed:rows.filter(row => row.fields?.['盘点状态'] === '已确认').map(row => row.record_id)});
    return ok({records:rows});
  },
}};

const sheets = new InventoryStocktakeService(store, source, people);
const sync = new InventoryStocktakeResultsSync(store, new InventoryStocktakeResultsGateway(http, schema));
sheets.generateMissing(month, building, await source.snapshot(building));
store.update(state => {
  state.resultRecords = {};
  for (const line of [...state.sheets[0].lines,...state.sheets[0].review.lines]) {
    const id = 'fixture-' + line.inventory.recordId;
    state.resultRecords[line.inventory.recordId] = id;
    records.set(id, {'库存条目ID':line.inventory.recordId});
  }
  return true;
});
await sync.drain();
if (process.env.STOCKTAKE_TIMING_LOAD_FILE) {
  const snapshot = JSON.parse(await readFile(process.env.STOCKTAKE_TIMING_LOAD_FILE,'utf8'));
  const {sheets: history} = applyClosedHistory(snapshot.sheets);
  store.update(state => {
    // Preserve the data volume while processing only the three synthetic test rows.
    state.sheets.push(...history.filter(sheet => sheet.month!==month || sheet.building!==building).map(sheet => ({
      ...sheet, lines:sheet.lines.map(pauseInheritedResult), review:{...sheet.review,lines:sheet.review.lines.map(pauseInheritedResult)},
    })));
    return true;
  });
}
sheets.onResultsQueued = () => setImmediate(() => sync.kick());

const mockSession = fixture().handle;
const server = await createServer({configFile:false,appType:'custom',logLevel:'error',server:{host:'127.0.0.1',port:0},plugins:[
  {name:'real-stocktake-confirm-fixture',configureServer(vite){vite.middlewares.use((req,res,next)=>{
    const url = new URL(req.url,'http://localhost');
    if(url.pathname==='/stocktake'){
      res.setHeader('Content-Type','text/html;charset=utf-8');
      res.end('<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><div id="app"></div><script type="module" src="/stocktake-ui/test/entry.mjs"></script>');
      return;
    }
    if(!url.pathname.startsWith('/api/')) return next();
    if(!url.pathname.startsWith('/api/inventory-management/stocktake/')){res.statusCode=404;return res.end();}
    const action=url.pathname.split('/').pop(), scope=url.searchParams.get('scope') || 'sample';
    if(action==='session') return void mockSession(req,res);
    Promise.resolve().then(async () => {
      let value;
      if (req.method==='GET') {
        const sheet = () => sheets.get(month,building,principal,scope);
        if(action==='overview') value = sheets.overview(month,principal);
        else if(action==='sheet') value = sheet();
        else if(action==='people') value = await sheets.searchPeople(url.searchParams.get('query') || '',20,principal);
        else if(action==='sync-status') value = {...sync.summarize(sheet().lines),workerEnabled:true};
        else assert.fail('unexpected read ' + action);
      } else {
        const input=JSON.parse(Buffer.concat(await Array.fromAsync(req)).toString());
        if (action==='confirm') value = await sheets.writeLine(input,principal,'fixture','confirm');
        else if(action==='retry-sync') value = {...sheets.retrySync(input,principal,'fixture',sync),workerEnabled:true};
        else assert.fail('unexpected write ' + action);
      }
      // Model a short public entry round trip in addition to the Feishu round trips.
      await delay(portalResponseMs);
      res.setHeader('Content-Type','application/json');res.end(JSON.stringify(value));
    }).catch(error => {res.statusCode=error.getStatus?.() || 500;res.setHeader('Content-Type','application/json');res.end(JSON.stringify({message:error.message}));});
  });}}, vue(),
]});
await server.listen();
const browser = await chromium.launch({channel:'chrome',headless:true});
const base = 'http://127.0.0.1:' + server.httpServer.address().port;
const samples = [];

async function confirm(scope, line, lose=false) {
  const remoteId = 'fixture-' + line.inventory.recordId;
  const context = await browser.newContext();
  try {
    const page = await context.newPage();
    const query = new URLSearchParams({scope,month,building,filter:'all'});
    await page.goto(base+'/stocktake?'+query);
    const row = page.locator('.stocktake-row').filter({hasText:line.inventory.name});
    await row.getByRole('textbox',{name:line.inventory.name+'实际数量'}).fill(String(line.inventory.quantity));
    await row.getByRole('combobox').fill(person.employeeNo);
    await page.getByRole('option',{name:new RegExp(person.name)}).click();
    const button = row.getByRole('button',{name:'确认',exact:true});
    await button.evaluate(el => el.addEventListener('click', () => {
      window.confirmTiming = {click:Date.now(), shown:0};
      const actions=el.closest('.stocktake-row-actions');
      const observer = new MutationObserver(() => {
        if (actions.textContent.trim() === '已确认') {
          window.confirmTiming.shown=Date.now();observer.disconnect();
        }
      });
      observer.observe(actions,{childList:true,characterData:true,subtree:true});
    },{once:true}));
    const before = writes.filter(row => row.record_id===remoteId).length;
    if(lose) simulateLossFor=remoteId;
    await button.click();
    if (lose) {
      await page.getByText(/飞书同步失败 1 项/).waitFor();
      await page.getByRole('button',{name:'重试同步'}).click();
    }
    await page.waitForFunction(()=>window.confirmTiming?.shown>0,{},{timeout:5000});
    const timing = await page.evaluate(()=>window.confirmTiming);
    const verified = reads.find(read=>read.at>=timing.click && read.confirmed.includes(remoteId));
    assert(verified, 'confirmed result must be read back');
    assert(timing.shown>=verified.at, 'green confirmation must follow remote verification');
    assert.equal(writes.filter(row=>row.record_id===remoteId).length,before+1);
    samples.push({scope,lostReceipt:lose,readbackMs:verified.at-timing.click,uiMs:timing.shown-timing.click,writes:1});
  } finally {await context.close();}
}

try {
  await confirm('sample',sheets.get(month,building,principal,'sample').lines[0]);
  const review=sheets.get(month,building,principal,'review').lines;
  assert(review.length>=2);
  await confirm('review',review[0]);
  await confirm('review',review[1],true);
  assert(lostReceipt);
  console.log(JSON.stringify({feishuRoundTripMs,portalResponseMs,
    loadRows:store.read().sheets.reduce((total,sheet)=>total+sheet.lines.length+sheet.review.lines.length,0),samples}));
} finally {
  await browser.close();await server.close();await sync.onModuleDestroy();await rm(directory,{recursive:true,force:true});
}
