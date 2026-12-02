import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { chromium } from 'playwright';
import { preview } from 'vite';

const build = process.env.CLIPFLOW_WORKSPACE_BUILD_DIR;
assert(build, 'Use an isolated workspace build directory.');
const output = path.resolve('../../../output/handover-native-20261202/verification');
await mkdir(output, {recursive: true});
const scopes = ['A', 'B', 'C', 'D', 'E', 'H', '110'].map(value => ({
  value, label: value === '110' ? '110站' : value + '楼',
}));
const full = ['maintenance', 'event', 'repair_management', 'drills', 'daily', 'daily_inspection', 'handover',
  'handover_settings', 'work_handover', 'accounts', 'sops', 'engineer_mop', 'eop_scenarios', 'knowledge',
  'notice_timeline', 'plan_convergence'];
const accounts = {
  admin: {role:'admin', level:'L0', category:'manager', modules:full, scopes},
  reviewer: {role:'building', level:'L3', category:'supervisor', modules:['handover'], scopes:[scopes[0]]},
  configurator: {role:'admin', level:'L0', category:'manager', modules:['handover_settings'], scopes},
};
const original = 'http://192.0.2.12:18765/handover/review/';
const fixtureReads = [];
let failH = true;
let delayA = false;
const app = await preview({configFile:false, base:'/assets/workspace-v2/', logLevel:'error',
  build:{outDir:path.resolve(build)}, preview:{host:'127.0.0.1', port:0, proxy:{}},
  plugins:[{name:'handover-isolation', configurePreviewServer(server) {
    server.middlewares.use('/api', (req, res) => {
      const identity = req.headers.cookie?.match(/(?:^|; *)profile=(\w+)/)?.[1] || 'admin';
      const account = accounts[identity];
      const url = new URL(req.url, 'http://fixture.invalid');
      const send = (data, status = 200) => {
        res.writeHead(status, {'Content-Type':'application/json; charset=utf-8', 'Cache-Control':'private, no-store'});
        res.end(JSON.stringify(status === 200 ? {ok:true, data} : {ok:false, error:'fixture permission denied'}));
      };
      if (url.pathname === '/health') {
        res.writeHead(200, {'Content-Type':'application/json'}).end(JSON.stringify({ok:true, service:'clipflow_backend'}));
        return;
      }
      if (url.pathname === '/auth/status') {
        return send({logged_in:true, user:{...account, open_id:'fixture-' + identity, name:'隔离审核',
          home_scope:'A', enabled:true}, scope_options:account.scopes, default_scope:'A'});
      }
      if (url.pathname === '/handover-links') {
        const configView = url.searchParams.get('view') === 'config';
        fixtureReads.push({identity, endpoint:configView ? 'config' : 'links', method:req.method});
        if (!account.modules.includes(configView ? 'handover_settings' : 'handover')) return send({}, 403);
        return send({scope_options:scopes, links:Object.fromEntries(scopes.map(({value}) => [
          value, value === 'E' ? '' : original + value.toLowerCase(),
        ]))});
      }
      const scope = url.pathname.match(/^\/handover\/review\/([A-EH]|110)$/)?.[1];
      if (!scope) return send({items:[], records:[]});
      fixtureReads.push({identity, endpoint:scope, method:req.method});
      if (!account.modules.includes('handover') || !account.scopes.some(item => item.value === scope)) return send({}, 403);
      const batch = {date:'2026-12-02', shift:'night'};
      if (scope === 'B') return send({scope, status:'pending', batch});
      if (scope === 'H' && failH) {
        failH = false;
        return send({scope, status:'unavailable'});
      }
      const row = {A:'A楼隔离记录 <img src=invalid onerror=alert(1)>', H:'H楼温度 23.5', 110:'110站阿开电流 0'}[scope];
      const data = {scope, status:'ready', batch, title:scopes.find(item => item.value === scope).label+'交接班记录',
        tables:[{title:scope === '110' ? '110 kV 运行数据' : '值班记录', columns:['项目','读数'],
          rows:[[row || '隔离记录','0']]}]};
      if (scope === 'A' && delayA) {
        delayA = false;
        return setTimeout(() => send({...data, title:'A楼迟到结果'}), 800);
      }
      return send(data);
    });
  }}]});
const local = 'http://127.0.0.1:' + app.httpServer.address().port;
const secure = 'https://portal-review.test';
const entry = secure + '/assets/workspace-v2/index.html';
const browser = await chromium.launch();
const errors = [], upstreamAttempts = [];
try {
  const context = await browser.newContext({viewport:{width:1440, height:900}, serviceWorkers:'block'});
  await context.route('**/*', async route => {
    const target = new URL(route.request().url());
    if (target.origin !== secure) {
      if (target.origin === new URL(original).origin) upstreamAttempts.push(target.pathname);
      return route.abort();
    }
    const response = await route.fetch({url:local + target.pathname + target.search});
    await route.fulfill({response}).catch(() => {}); // A switched-away request may already be aborted.
  });
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  page.on('pageerror', error => errors.push(error.message));
  await page.goto(entry+'?view=functions');
  const nav = page.getByRole('navigation', {name:'功能导航'});
  const operations = nav.locator('#nav-panel-operations');
  await nav.getByRole('button', {name:'运行值守', exact:true}).click();
  const started = performance.now();
  await operations.getByRole('button', {name:'交接班链接', exact:true}).click();
  await page.getByText('A楼隔离记录 <img src=invalid onerror=alert(1)>', {exact:true}).waitFor();
  const firstReadyMs = Math.round(performance.now() - started);
  assert.equal(await page.locator('.review-document img, iframe').count(), 0);
  assert.equal(await page.getByRole('link', {name:'打开原页'}).getAttribute('href'), original+'a');
  assert.equal(await page.getByRole('button', {name:'确认审核'}).count(), 0);
  assert.equal(new URL(page.url()).searchParams.get('view'), 'handover');
  delayA = true;
  const rereading = page.waitForRequest(r => new URL(r.url()).pathname === '/api/handover/review/A');
  await page.getByRole('button', {name:'重新读取审核表'}).click();
  await rereading;
  await page.getByRole('button', {name:'B楼', exact:true}).click();
  await page.getByText(/上游审核表尚未生成/).waitFor();
  await page.waitForTimeout(850);
  assert.equal(await page.getByText(/隔离记录|A楼迟到结果/).count(), 0);
  assert.equal(new URL(page.url()).searchParams.get('scope'), 'B');

  await page.getByRole('button', {name:'H楼', exact:true}).click();
  await page.getByText(/暂时无法读取H楼审核正文/).waitFor();
  await page.getByRole('button', {name:'重新读取审核表'}).click();
  await page.getByText('H楼温度 23.5', {exact:true}).waitFor();
  await page.getByRole('button', {name:'110站', exact:true}).click();
  await page.getByText('110站阿开电流 0', {exact:true}).waitFor();
  assert.equal(await page.locator('iframe').count(), 0);
  await page.screenshot({path:path.join(output,'https-native-station.png')});
  await page.getByRole('button', {name:'E楼', exact:true}).click();
  await page.getByText('E楼暂未配置审核链接', {exact:true}).waitFor();

  const configUrl = entry+'?__page=/admin/settings&tab=handover';
  await context.addCookies([{url:secure, name:'profile', value:'reviewer'}]);
  await page.goto(entry+'?view=handover&scope=A');
  await page.getByText(/A楼隔离记录/).waitFor();
  assert.equal(await page.getByRole('button', {name:'B楼', exact:true}).count(), 0);
  await page.goto(configUrl);
  await page.getByText('没有该功能权限', {exact:true}).waitFor();
  await page.goto(entry+'?view=handover&scope=B');
  await page.getByText('没有该功能权限', {exact:true}).waitFor();
  await context.addCookies([{url:secure, name:'profile', value:'configurator'}]);
  await page.goto(configUrl);
  await page.getByText('配置密码', {exact:true}).waitFor();
  await page.goto(entry+'?view=handover&scope=A');
  await page.getByText('没有该功能权限', {exact:true}).waitFor();

  assert.equal(fixtureReads.filter(read => read.method !== 'GET').length, 0);
  assert(!fixtureReads.some(read => read.identity === 'reviewer' && read.endpoint === 'B'));
  assert(!fixtureReads.some(read => read.identity === 'configurator' && read.endpoint === 'A'));
  assert.deepEqual(upstreamAttempts, []);
  assert.deepEqual(errors, []);
  await writeFile(path.join(output,'handover-verification.json'), JSON.stringify({
    firstReadyMs, fixtureReads, upstreamAttempts, errors,
    checks:['HTTPS native document', 'A–E format', 'H format and retry', '110 format', 'pending',
      'unconfigured', 'late response discarded', 'configuration-only and reviewer-only', 'no browser upstream access'],
  }, null, 2));
  console.log('PASS: HTTPS native review, 3 protocols, scope and recovery; first document', firstReadyMs+' ms');
} finally {
  await browser.close();
  await new Promise(resolve => app.httpServer.close(resolve));
}
