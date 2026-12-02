import assert from 'node:assert/strict';
import { chromium } from 'playwright';
import { preview } from 'vite';

assert(process.env.CLIPFLOW_WORKSPACE_BUILD_DIR, 'Use an isolated workspace build directory.');
const noticeKeys = ['notices', 'notice_timeline'];
const otherOperations = ['daily_inspection', 'drills', 'cold_source', 'water', 'handover', 'work_handover', 'settings:handover'];
const safetyKeys = ['event', 'dingtalk_sync', 'repair_management', 'risk_inspection', 'critical_guard'];
const accounts = {
  full: { grants: ['maintenance', 'change', 'notice_timeline', ...otherOperations.filter(key => key !== 'settings:handover'), 'handover_settings', ...safetyKeys], entries: noticeKeys },
  maintenance: { grants: ['maintenance'], entries: ['notices'], workType: 'maintenance' },
  timeline: { grants: ['notice_timeline'], entries: ['notice_timeline'] },
  event: { grants: ['event'], entries: ['notices'], workType: 'event' },
  restricted: { grants: ['water', 'risk_inspection'], entries: [] },
};

const requests = [];
const server = await preview({
  configFile: 'vite.workspace-v2.config.ts', logLevel: 'error',
  preview: { host: '127.0.0.1', port: 0, proxy: {} },
  plugins: [{ name: 'isolated-notice-navigation', configurePreviewServer(vite) {
    vite.middlewares.use((_req, res, next) => {
      res.setHeader('Content-Security-Policy', "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:");
      next();
    });
    vite.middlewares.use('/api', (req, res) => {
      const id = req.headers.cookie?.match(/(?:^|; *)nav_fixture=(\w+)/)?.[1] || 'full';
      const pathname = req.url.split('?')[0];
      if (pathname !== '/usage/events') requests.push({ id, pathname, method: req.method });
      const read = req.method === 'GET' || pathname === '/usage/events';
      const full = id === 'full';
      const scopes = [{ value: 'D', label: 'D楼' }];
      const data = pathname === '/auth/status' ? { logged_in: true, scope_options: scopes, default_scope: 'D',
        user: { open_id: 'ou_nav_' + id, name: '导航验收', role: full ? 'admin' : 'building',
          level: full ? 'L0' : 'L4', category: full ? 'manager' : 'operator', modules: accounts[id].grants,
          home_scope: 'D', scope_rules: ['D'] } }
        : { scope: 'D', scope_options: scopes, items: [], records: [], ongoing: [], source_snapshot_ready: true,
          records_pagination: { total: 0 }, ongoing_pagination: { total: 0 }, total: 0, warnings: [] };
      res.writeHead(read ? 200 : 405, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify(pathname === '/health' ? { ok: true, service: 'clipflow_backend', instance_id: 'notice-nav-fixture' }
        : { ok: read, data }));
    });
  } }],
});
const origin = `http://127.0.0.1:${server.httpServer.address().port}`;
const entry = origin + '/assets/workspace-v2/index.html';
const directoryUrl = entry + '?view=functions';

if (process.argv.includes('--preview')) {
  console.log(directoryUrl);
} else {
  const browser = await chromium.launch();
  const navEntry = (host, id) => host.locator(`[data-nav-entry="${id}"]`);
  const ids = host => host.locator('[data-nav-entry]').evaluateAll(nodes => nodes.map(node => node.dataset.navEntry));
  const compare = (actual, expected, message) => assert.deepEqual([...actual].sort(), [...expected].sort(), message);
  async function checkDirectory(directory, expected) {
    await directory.getByRole('heading', { name: '全部功能' }).waitFor();
    const actual = await ids(directory);
    assert.equal(new Set(actual).size, actual.length, 'the directory lists each granted feature once');
    compare(actual.filter(key => noticeKeys.includes(key)), expected, 'directory grant filtering');
    const operations = directory.locator('.directory-section:has(> header > h2:text-is("运行值守"))');
    compare((await ids(operations)).filter(key => noticeKeys.includes(key)), expected, 'directory notice category');
  }
  async function checkDestination(page, key, workType) {
    await page.waitForURL(url => key === 'notices'
      ? url.searchParams.get('__page') === '/workbench-lite' && url.searchParams.get('work_type') === workType
      : url.searchParams.get('__page') === '/notice-timeline');
    const location = page.getByRole('navigation', { name: '当前位置' });
    await location.getByText('运行值守', { exact: true }).waitFor();
    await location.getByText(key === 'notices' ? '通告办理' : '通告时间台账', { exact: true }).waitFor();
  }
  try {
    for (const [id, account] of Object.entries(accounts)) {
      const context = await browser.newContext({ viewport: { width: 1440, height: 900 }, serviceWorkers: 'block' });
      await context.addCookies([{ url: origin, name: 'nav_fixture', value: id }]);
      await context.route('**/*', route => new URL(route.request().url()).origin === origin ? route.continue() : route.abort());
      const page = await context.newPage();
      page.setDefaultTimeout(9000);
      const errors = [];
      page.on('pageerror', error => errors.push(error.message));
      try {
        const [auth] = await Promise.all([
          page.waitForResponse(response => new URL(response.url()).pathname === '/api/auth/status'),
          page.goto(directoryUrl),
        ]);
        assert.deepEqual((await auth.json()).data.user.modules, account.grants, id + ' uses its own grants');
        const nav = page.getByRole('navigation', { name: '功能导航' });
        const directory = page.locator('main .v2-functions');
        await checkDirectory(directory, account.entries);
        for (const key of noticeKeys) assert.equal(await navEntry(nav, key).count(), Number(account.entries.includes(key)));
        const operations = nav.locator('[data-group="operations"]');
        if (id === 'full') {
          compare(await ids(nav.locator('#nav-panel-operations')), [...otherOperations, ...noticeKeys], 'operations retained its original features');
          compare(await ids(nav.locator('#nav-panel-safety')), safetyKeys, 'safety retained its original features');
          await operations.click();
          const panel = nav.getByRole('region', { name: '运行值守' });
          await panel.getByText('通告中心', { exact: true }).waitFor();
          const box = await panel.boundingBox();
          assert(box && box.x >= 0 && box.x + box.width <= 1440, 'desktop operations menu fits the viewport');
          await navEntry(panel, 'notices').click();
          await checkDestination(page, 'notices', 'all');
        } else if (account.entries.length) {
          assert.equal(await operations.getAttribute('data-nav-entry'), account.entries[0], 'one permitted entry stays directly reachable');
          await operations.click();
          await checkDestination(page, account.entries[0], account.workType);
        }

        await nav.getByRole('button', { name: '全部应用', exact: true }).click();
        const apps = page.getByRole('dialog', { name: '全部应用' });
        await checkDirectory(apps, account.entries);
        if (id === 'full') {
          await apps.getByLabel('搜索已授权功能').fill('通告中心');
          compare(await ids(apps), noticeKeys, 'notice branch remains searchable in All Apps');
          await navEntry(apps, 'notice_timeline').click();
          await checkDestination(page, 'notice_timeline');
        }

        await page.setViewportSize({ width: 390, height: 844 });
        await page.getByRole('navigation', { name: '手机导航' }).getByRole('button', { name: '功能', exact: true }).click();
        await checkDirectory(directory, account.entries);
        await directory.getByRole('button', { name: '运行值守', exact: true }).click();
        compare((await ids(directory)).filter(key => noticeKeys.includes(key)), account.entries, 'mobile operations filter');
        if (account.entries.length) {
          const key = account.entries.at(-1);
          await navEntry(directory, key).click();
          await checkDestination(page, key, account.workType);
        }
        if (id === 'restricted') {
          for (const target of [{ __page: '/workbench-lite', work_type: 'maintenance' }, { __page: '/notice-timeline' }]) {
            await page.goto(entry + '?' + new URLSearchParams(target));
            await page.getByText('没有该功能权限', { exact: true }).waitFor();
          }
          assert(!requests.some(row => row.id === id && ['/workbench', '/workbench-events', '/notice-timeline'].includes(row.pathname)), 'denied links do not start notice reads');
        }
        assert.deepEqual(errors, [], id + ' has no page exceptions');
      } finally { await context.close(); }
    }
    assert(requests.every(row => row.method === 'GET'), 'no business writes');
    console.log('PASS: desktop navigation, All Apps, mobile directory and breadcrumbs for five permission profiles.');
  } finally { await browser.close(); await server.close(); }
}
