import assert from 'node:assert/strict';
import { chromium } from 'playwright';
import { preview } from 'vite';

assert(process.env.CLIPFLOW_WORKSPACE_BUILD_DIR, 'Use an isolated workspace build directory.');
const noticeKeys = ['notices', 'notice_timeline'];
const branches = {
  operations: [
    ['当班任务', ['daily_inspection']],
    ['运行台账', ['cold_source', 'water', 'drills']],
    ['交接管理', ['handover', 'work_handover', 'settings:handover']],
    ['通告中心', ['notices', 'notice_timeline']],
  ],
  safety: [
    ['事件处置', ['event', 'repair_management']],
    ['风险与重保', ['risk_inspection', 'critical_guard']],
  ],
  resources: [['', ['cabinet', 'tool_management']], ['库存管理', ['inventory_stocktake']]],
  administration: [
    ['人员与权限', ['settings:permissions', 'signatures']],
    ['业务配置', ['settings:mop']],
    ['消息推送', ['settings:feishu', 'settings:dingtalk', 'dingtalk_messages', 'settings:alarm-scan', 'settings:alarm-auto', 'dingtalk_sync']],
    ['数据与系统', ['usage_statistics', 'zhihang_data', 'notice_history', 'settings:development']],
    ['待下架功能', ['plan_convergence', 'daily']],
  ],
};
const otherKeys = ['settings:status', 'settings:pressure'];
const accounts = {
  full: { grants: ['maintenance', 'change', 'notice_timeline', 'dingtalk_sync', 'daily_inspection', 'cold_source', 'water', 'drills',
    'handover', 'work_handover', 'handover_settings', 'event', 'repair_management', 'risk_inspection', 'critical_guard',
    'accounts', 'signatures', 'mop_settings', 'feishu_settings', 'dingtalk_settings', 'alarm_scan_status', 'zhihang_data', 'notice_history',
    'release_journal', 'plan_convergence', 'daily', 'backend_status', 'backend_diagnostics',
    'learning', 'knowledge', 'documents', 'inventory_stocktake'], entries: noticeKeys, workType: 'all' },
  maintenance: { grants: ['maintenance'], entries: ['notices'], workType: 'maintenance' },
  timeline: { grants: ['notice_timeline'], entries: ['notice_timeline'] },
  supervisorFeishu: { grants: ['maintenance','notice_timeline','notice_time_edit'], entries: noticeKeys, workType:'maintenance', login:'feishu' },
  supervisorPassword: { grants: ['maintenance','notice_timeline','notice_time_edit'], entries: noticeKeys, workType:'maintenance', login:'password' },
  supervisorActing: { grants: ['maintenance','notice_timeline','notice_time_edit'], entries: noticeKeys, workType:'maintenance', login:'impersonation' },
  event: { grants: ['event'], entries: ['notices'], workType: 'event' },
  restricted: { grants: ['water', 'risk_inspection'], entries: [] },
  knowledgeOnly: { grants: ['knowledge'], entries: [] },
  documentsOnly: { grants: ['documents'], entries: [] },
  inventoryOnly: { grants: ['inventory_stocktake_read'], entries: [] },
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
      const account = accounts[id];
      const scopes = [{ value: 'D', label: 'D楼' }];
      const data = pathname === '/auth/status' ? { logged_in: true, scope_options: scopes, default_scope: 'D',
        user: { open_id: 'ou_nav_' + id, name: '导航验收', role: full ? 'admin' : 'building',
          level: full ? 'L0' : account.login ? 'L3' : 'L4', category: full ? 'manager' : account.login ? 'supervisor' : 'operator', modules: account.grants,
          login_method:account.login, ...(account.login==='impersonation'?{impersonation:{id:'nav-fixture',active:true,operator_name:'测试管理员',target_name:'导航验收',expires_at:Math.floor(Date.now()/1000)+1200}}:{}),
          home_scope: 'D', scope_rules: ['D'] } }
        : pathname === '/notice-timeline' ? {items:[],total:0,page:1,page_size:20,warnings:[],scope_options:scopes,
          types:[{value:'all',label:'全部类型'}],profession_options:[]}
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
  const enabledIds = host => host.locator('[data-nav-entry]:not(:disabled)').evaluateAll(nodes => nodes.map(node => node.dataset.navEntry));
  const compare = (actual, expected, message) => assert.deepEqual([...actual].sort(), [...expected].sort(), message);
  const libraryLabel='共享知识库与南通文件';
  async function checkDirectory(directory, expected) {
    await directory.getByRole('heading', { name: '全部功能' }).waitFor();
    const actual = await ids(directory);
    assert.equal(new Set(actual).size, actual.length, 'the directory lists each feature once');
    compare(actual.filter(key => noticeKeys.includes(key)), noticeKeys, 'both notice entries remain displayed');
    compare((await enabledIds(directory)).filter(key => noticeKeys.includes(key)), expected, 'only granted notices are enabled');
    const operations = directory.locator('.directory-section:has(> header > h2:text-is("运行值守"))');
    compare((await ids(operations)).filter(key => noticeKeys.includes(key)), noticeKeys, 'directory notice category');
  }
  async function checkDestination(page, key, workType) {
    await page.waitForURL(url => key === 'notices'
      ? url.searchParams.get('__page') === '/workbench-lite' && url.searchParams.get('work_type') === workType
      : url.searchParams.get('__page') === '/notice-timeline');
    const location = page.getByRole('navigation', { name: '当前位置' });
    await location.getByText('运行值守', { exact: true }).waitFor();
    await location.getByText(key === 'notices' ? '通告办理' : '通告时间台账', { exact: true }).waitFor();
    if (key==='notice_timeline') await page.getByText('暂无符合条件的记录', { exact: true }).waitFor();
  }
  try {
    for (const [id, account] of Object.entries(accounts)) {
      const context = await browser.newContext({ viewport: { width: 1440, height: 900 }, hasTouch:true, serviceWorkers: 'block' });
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
        assert.equal(await nav.locator('#nav-panel-operations [data-nav-entry="notices"]').getAttribute('disabled')===null,
          account.entries.includes('notices'));
        for (const key of otherKeys) assert.equal(await navEntry(nav, key).count(), 0);
        const operations = nav.locator('[data-group="operations"]');
        assert.equal(await navEntry(nav, 'notice_timeline').isEnabled(), account.entries.includes('notice_timeline'), id+' timeline navigation');
        if (id === 'full') {
          for (const [name, expected] of Object.entries(branches)) {
            const panel=nav.locator('#nav-panel-'+name);
            const actual=await panel.locator('.topnav-branch').evaluateAll(nodes=>nodes.map(branch=>[
              branch.querySelector('.topnav-subtitle')?.textContent || '',
              [...branch.querySelectorAll('[data-nav-entry]')].map(node=>node.dataset.navEntry),
            ]));
            assert.deepEqual(actual,expected,name+' has the requested headings and entry order');
          }
          await operations.click();
          const panel = nav.getByRole('region', { name: '运行值守' });
          await panel.getByText('通告中心', { exact: true }).waitFor();
          const box = await panel.boundingBox();
          assert(box && box.x >= 0 && box.x + box.width <= 1440, 'desktop operations menu fits the viewport');
          await navEntry(panel, 'notices').click();
          await checkDestination(page, 'notices', 'all');
        } else if (account.entries.includes('notices')) {
          await operations.click();
          await navEntry(nav.locator('#nav-panel-operations'), 'notices').click();
          await checkDestination(page, 'notices', account.workType);
        }

        await nav.getByRole('button', { name: '全部应用', exact: true }).click();
        const apps = page.getByRole('dialog', { name: '全部应用' });
        await checkDirectory(apps, account.entries);
        if (id === 'full') {
          const other=apps.locator('.directory-section:has(> header > h2:text-is("其他应用"))');
          compare(await ids(other),otherKeys,'omitted entries stay independently reachable through All Apps');
          await apps.getByLabel('搜索功能').fill('通告中心');
          compare(await ids(apps), noticeKeys, 'notice branch remains searchable in All Apps');
          await apps.getByLabel('搜索功能').fill('通告时间台账');
        }
        if (account.entries.includes('notice_timeline')) {
          await navEntry(apps, 'notice_timeline').click();
          await checkDestination(page, 'notice_timeline');
        }

        const libraryGrants=account.grants.filter(key=>['knowledge','documents'].includes(key));
        if (libraryGrants.length || id==='inventoryOnly') {
          await page.goto(directoryUrl);
          await checkDirectory(directory,account.entries);
          if (libraryGrants.length) {
            const library=nav.locator('[data-group="learning"]');
            await library.click();
            const menu=nav.locator('#nav-panel-learning');
            assert.equal(await menu.getByText(libraryLabel,{exact:true}).count(),1);
            assert.equal(await navEntry(menu,'documents').count(),Number(libraryGrants[0]==='documents'));
            await menu.getByRole('button',{name:libraryLabel,exact:true}).click();
            const first=libraryGrants[0]==='knowledge'?'/knowledge-base':'/document-library';
            await page.waitForURL(url=>url.searchParams.get('__page')===first);
            const tabs=page.getByRole('navigation',{name:'知识库与文件',exact:true});
            if (libraryGrants.length===2) {
              await tabs.getByRole('button',{name:'南通文件',exact:true}).click();
              await page.waitForURL(url=>url.searchParams.get('__page')==='/document-library');
              assert.equal(await tabs.getByRole('button',{name:'南通文件',exact:true}).getAttribute('aria-current'),'page');
              assert.equal(await library.getAttribute('data-current'),'true');
              await page.goBack();
              await page.waitForURL(url=>url.searchParams.get('__page')==='/knowledge-base');
            } else {
              assert.equal(await tabs.count(),0);
              await page.goto(entry+'?__page='+encodeURIComponent(first==='/knowledge-base'?'/document-library':'/knowledge-base'));
              await page.getByText('没有该功能权限',{exact:true}).waitFor();
            }
          }
          if (id==='inventoryOnly') {
            assert.equal(await nav.locator('[data-group="inventory"]').count(),0);
            assert.equal(await nav.locator('#nav-panel-operations [data-nav-entry="notices"]').getAttribute('disabled'),'');
            await nav.getByRole('button',{name:'资产管理',exact:true}).click();
            const stocktake=nav.getByRole('region',{name:'资产管理',exact:true});
            await stocktake.getByText('库存管理',{exact:true}).waitFor();
            await stocktake.getByRole('button',{name:'盘点与核盘',exact:true}).click();
            await page.waitForURL(url=>url.searchParams.get('__page')==='/stocktake');
          }
        }

        await page.setViewportSize({ width: 390, height: 844 });
        await page.getByRole('navigation', { name: '手机导航' }).getByRole('button', { name: '功能', exact: true }).click();
        await checkDirectory(directory, account.entries);
        if (libraryGrants.length) {
          const search=directory.getByLabel('搜索功能');
          await search.fill('南通文件');
          const combined=directory.getByRole('button',{name:libraryLabel,exact:true});
          assert.equal(await combined.count(),1);
          await combined.click();
          await page.waitForURL(url=>url.searchParams.get('__page')===(libraryGrants.includes('knowledge')?'/knowledge-base':'/document-library'));
          if(libraryGrants.length===2) {
            const switches=page.getByRole('navigation',{name:'知识库与文件',exact:true});
            const knowledge=switches.getByRole('button',{name:'共享知识库',exact:true});
            const documents=switches.getByRole('button',{name:'南通文件',exact:true});
            const [first,second]=await Promise.all([knowledge.boundingBox(),documents.boundingBox()]);
            assert(first?.height>=44&&second?.height>=44&&first.y===second.y&&first.x+first.width<=second.x
              &&second.x+second.width<=390,'the touch targets share a line and remain inside the viewport');
            await documents.tap();
            await page.waitForURL(url=>url.searchParams.get('__page')==='/document-library');
          }
          await page.getByRole('navigation', { name: '手机导航' }).getByRole('button', { name: '功能', exact: true }).click();
          await checkDirectory(directory,account.entries);
        }
        if (account.entries.length) {
          const key = account.entries.at(-1);
          await directory.getByRole('button', { name: '运行值守', exact: true }).click();
          compare((await enabledIds(directory)).filter(id=>noticeKeys.includes(id)),account.entries,'mobile notice category');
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
        if(account.login){
          const functions=page.getByRole('navigation',{name:'手机导航'}).getByRole('button',{name:'功能',exact:true});
          const old=account.grants;
          account.grants=old.filter(key=>key!=='notice_timeline'&&key!=='notice_time_edit');
          await functions.click();
          await navEntry(directory,'notice_timeline').waitFor({state:'visible'});
          await page.waitForFunction(()=>document.querySelector('main [data-nav-entry="notice_timeline"]')?.disabled===true);
          account.grants=old;
          await functions.click();
          await page.waitForFunction(()=>document.querySelector('main [data-nav-entry="notice_timeline"]')?.disabled===false);
          await navEntry(directory,'notice_timeline').click();
          await checkDestination(page,'notice_timeline');
        }
        assert.deepEqual(errors, [], id + ' has no page exceptions');
      } finally { await context.close(); }
    }
    assert(requests.every(row => row.method === 'GET'), 'no business writes');
    console.log('PASS: navigation and breadcrumbs, merged library, nested inventory, supervisor login and live grants.');
  } finally { await browser.close(); await server.close(); }
}
