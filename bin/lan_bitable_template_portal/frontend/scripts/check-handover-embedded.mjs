import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { chromium } from 'playwright';
import { preview } from 'vite';

const build = process.env.CLIPFLOW_WORKSPACE_BUILD_DIR;
assert(build, 'Use an isolated workspace build directory.');
const output = path.resolve(process.env.CLIPFLOW_HANDOVER_TEST_OUTPUT || '../../../output/handover-native-20261202/verification');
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
const frameMessages = {
  a: 'A楼隔离记录 <img src=invalid onerror=alert(1)>',
  b: '本班审核表尚未生成',
  h: 'H楼温度 23.5',
  '110': '110站阿开电流 0',
};
const fixtureReads = [];
const signoffs = ['签字信息已回读', ...Array.from({length:7}, (_, index) =>
  ['签字核对第 '+(index+1)+' 条', ...Array.from({length:12}, (_, line) => '交接说明 '+(line+1))].join('\n'),
)];
let failH = true;
let delayA = false;
const app = await preview({configFile:false, base:'/assets/workspace-v2/', logLevel:'error',
  build:{outDir:path.resolve(build)}, preview:{host:'127.0.0.1', port:0, proxy:{}},
  plugins:[{name:'handover-isolation', configurePreviewServer(server) {
    server.middlewares.use('/handover/review', (req, res) => {
      const identity = req.headers.cookie?.match(/(?:^|; *)profile=(\w+)/)?.[1] || 'admin';
      const account = accounts[identity];
      const scope = new URL(req.url, 'http://fixture.invalid').pathname.split('/').at(-1).toUpperCase();
      fixtureReads.push({identity, endpoint:scope, method:req.method});
      if (!account.modules.includes('handover') || !account.scopes.some(item => item.value === scope)) {
        res.writeHead(403).end('forbidden'); return;
      }
      const htmlEscape = text => text.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
      const sendPage = (message, additional = false) => {
        const rows = additional ? [...Array.from({length:10}, (_, index) => '压力记录 '+(index+1)), ...signoffs] : [];
        res.writeHead(200, {'Content-Type':'text/html; charset=utf-8', 'Cache-Control':'private, no-store'});
        res.end('<!doctype html><meta name="viewport" content="width=device-width"><style>body{margin:0;font:16px sans-serif} p{padding:16px;white-space:pre-wrap}</style><main><p>'+ htmlEscape(message) +'</p>'+ rows.map(row => '<p>'+htmlEscape(row)+'</p>').join('') + '</main><script>const report=()=>parent.postMessage({type:"lighthouse-handover-height",height:document.querySelector("main").getBoundingClientRect().bottom+12},"*");new ResizeObserver(report).observe(document.querySelector("main"));report();</script>');
      };
      if (scope === 'H' && failH) { failH = false; return sendPage('审核页暂时无法读取'); }
      if (scope === 'A' && delayA) { delayA = false; return setTimeout(() => sendPage('A楼迟到结果'), 800); }
      return sendPage(frameMessages[scope.toLowerCase()] || '隔离记录', scope === 'A');
    });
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
      return send({items:[], records:[]});
    });
  }}]});
const local = 'http://127.0.0.1:' + app.httpServer.address().port;
const secure = 'https://portal-review.test';
const entry = secure + '/assets/workspace-v2/index.html';
const browser = await chromium.launch();
const errors = [], upstreamAttempts = [];
try {
  const context = await browser.newContext({viewport:{width:1440, height:900}});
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
  const reviewFrame = page.frameLocator('iframe.review-frame');
  async function checkScroll(name) {
    const toolbar = page.locator('.review-tools');
    const last = reviewFrame.getByText('签字核对第 7 条', {exact:false});
    await last.scrollIntoViewIfNeeded();
    assert(await last.isVisible());
    assert((await toolbar.boundingBox()).y < 0, 'toolbar leaves the viewport with the document');
    await page.screenshot({path:path.join(output,'review-scroll-'+name+'.png')});
    await toolbar.scrollIntoViewIfNeeded();
  }
  const nav = page.getByRole('navigation', {name:'功能导航'});
  const operations = nav.locator('#nav-panel-operations');
  await nav.getByRole('button', {name:'运行值守', exact:true}).click();
  const started = performance.now();
  await operations.getByRole('button', {name:'交接班链接', exact:true}).click();
  await reviewFrame.getByText(frameMessages.a, {exact:true}).waitFor();
  const firstReadyMs = Math.round(performance.now() - started);
  assert.equal(await page.locator('iframe.review-frame').count(), 1);
  assert.equal(await reviewFrame.locator('img').count(), 0);
  assert.equal(await page.getByRole('link', {name:'打开原审核页'}).getAttribute('href'), original+'a');
  assert.equal(await page.getByRole('button', {name:'确认审核'}).count(), 0);
  assert.equal(new URL(page.url()).searchParams.get('view'), 'handover');
  const layouts = {};
  const cdp = await context.newCDPSession(page);
  for (const width of [1440, 820, 390, 320]) {
    await page.setViewportSize({width, height:900});
    await cdp.send('Emulation.setTouchEmulationEnabled', {enabled:width<=390});
    const layout = await page.locator('.handover-review').evaluate(panel => {
      const toolbar = panel.querySelector('.review-tools').getBoundingClientRect();
      const frame = panel.querySelector('.review-frame').getBoundingClientRect();
      const buildings = [...panel.querySelectorAll('.review-buildings button, select.review-building-select')]
        .map(control => control.getBoundingClientRect()).filter(rect => rect.height);
      const actions = [...panel.querySelectorAll('.review-actions .n-button')].map(button => button.getBoundingClientRect());
      return {
        contentOffset: Math.round(frame.top - panel.getBoundingClientRect().top),
        overflow: Math.max(0, Math.round(Math.max(frame.right, ...buildings.map(button => button.right),
          ...actions.map(button => button.right)) - innerWidth)),
        toolbarHeight: Math.round(toolbar.height),
        minimumBuildingHeight: Math.min(...buildings.map(button => button.height)),
      };
    });
    layouts[width] = layout;
    await page.screenshot({path:path.join(output, 'review-toolbar-'+width+'.png')});
    if (width === 390) {
      const building = page.getByRole('combobox', {name:'审核楼栋'});
      await building.selectOption('B');
      await reviewFrame.getByText(frameMessages.b, {exact:true}).waitFor();
      await building.selectOption('A');
      await reviewFrame.getByText(frameMessages.a, {exact:true}).waitFor();
    }
  }
  await writeFile(path.join(output,'review-toolbar-dimensions.json'), JSON.stringify(layouts, null, 2));
  assert(layouts[1440].toolbarHeight <= 40 && layouts[1440].contentOffset <= 48,
    'desktop audit content should begin just below one compact toolbar row');
  for (const layout of Object.values(layouts)) assert.equal(layout.overflow, 0);
  for (const width of [390, 320]) {
    assert(layouts[width].minimumBuildingHeight >= 44);
    assert(layouts[width].toolbarHeight <= 100);
  }
  await page.setViewportSize({width:1440, height:900});
  await cdp.send('Emulation.setTouchEmulationEnabled', {enabled:false});
  await reviewFrame.getByText('压力记录 10', {exact:true}).waitFor();
  await reviewFrame.getByText('签字信息已回读', {exact:true}).waitFor();
  await checkScroll('desktop');
  await page.setViewportSize({width:390, height:780});
  await checkScroll('mobile');
  await page.setViewportSize({width:1440, height:900});
  await cdp.detach();
  delayA = true;
  const rereading = page.waitForRequest(r => new URL(r.url()).pathname === '/handover/review/a');
  await page.getByRole('button', {name:'重新读取审核表'}).click();
  await rereading;
  await page.getByRole('button', {name:'B楼', exact:true}).click();
  await reviewFrame.getByText(frameMessages.b).waitFor();
  await page.waitForTimeout(850);
  assert.equal(await reviewFrame.getByText(/隔离记录|A楼迟到结果/).count(), 0);
  assert.equal(new URL(page.url()).searchParams.get('scope'), 'B');

  await page.getByRole('button', {name:'H楼', exact:true}).click();
  await reviewFrame.getByText(/审核页暂时无法读取/).waitFor();
  await page.getByRole('button', {name:'重新读取审核表'}).click();
  await reviewFrame.getByText(frameMessages.h, {exact:true}).waitFor();
  await page.getByRole('button', {name:'110站', exact:true}).click();
  await reviewFrame.getByText(frameMessages['110'], {exact:true}).waitFor();
  await page.screenshot({path:path.join(output,'https-native-station.png')});
  await page.getByRole('button', {name:'E楼', exact:true}).click();
  await page.getByText('E楼暂未配置审核链接', {exact:true}).waitFor();

  const configUrl = entry+'?__page=/admin/settings&tab=handover';
  await context.addCookies([{url:secure, name:'profile', value:'reviewer'}]);
  await page.goto(entry+'?view=handover&scope=A');
  await reviewFrame.getByText(/A楼隔离记录/).waitFor();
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
    checks:['HTTPS native document', 'desktop page scroll', 'phone document scroll',
      'A–E format', 'H format and retry', '110 format', 'pending',
      'unconfigured', 'late response discarded', 'configuration-only and reviewer-only', 'no browser upstream access'],
  }, null, 2));
  console.log('PASS: HTTPS native review, 3 protocols, scope and recovery; first document', firstReadyMs+' ms');
} finally {
  await browser.close();
  await new Promise(resolve => app.httpServer.close(resolve));
}
