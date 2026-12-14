// Real AdminAccounts SFC, legacy + V2 dev transforms, synthetic local API only.
import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';
import vue from '@vitejs/plugin-vue';
import { createServer } from 'vite';

const root = fileURLToPath(new URL('..', import.meta.url));
const output = path.resolve(root, '../../../output/playwright/account-bulk-modules');
await mkdir(output, { recursive: true });
const main = await readFile(path.join(root, 'src/workspace-v2/main.ts'), 'utf8');
const v2Styles = [...main.matchAll(/import '([^']+\.css)';/g)]
  .map(([, name]) => `import '${path.posix.normalize('/src/workspace-v2/' + name)}';`).join('\n');
const modules = [
  { value: 'event', label: '事件管理', group: '业务管理' },
  { value: 'water', label: '水耗管理', group: '业务管理' },
  { value: 'engineer_mop', label: '维护单管理', group: '业务管理' },
  { value: 'repair_management', label: '检修管理（维修单）', group: '业务管理' },
  { value: 'cabinet', label: '机柜管理', group: '业务管理' },
  { value: 'daily', label: '每日任务', group: '业务管理' },
  { value: 'daily_inspection', label: '日常巡检', group: '业务管理' },
  { value: 'tool_management', label: '工具管理', group: '业务管理' },
  { value: 'critical_guard', label: '重保管理', group: '业务管理' },
  { value: 'risk_inspection', label: '风险排查', group: '业务管理' },
  { value: 'drills', label: '演练管理', group: '业务管理' },
  { value: 'learning', label: '画像学练', group: '业务管理' },
  { value: 'plan_convergence', label: '计划收敛审查', group: '业务管理' },
  { value: 'maintenance', label: '维保通告', group: '通告办理' },
  { value: 'change', label: '变更通告', group: '通告办理' },
  { value: 'repair', label: '检修通告', group: '通告办理' },
  { value: 'polling', label: '设备轮巡', group: '通告办理' },
  { value: 'adjust', label: '设备调整', group: '通告办理' },
  { value: 'power', label: '上下电通告', group: '通告办理' },
  { value: 'knowledge', label: '共享知识库', group: '协作与资料' },
  { value: 'links', label: '多维表导航', group: '协作与资料' },
  { value: 'signatures', label: '签名管理', group: '协作与资料' },
  { value: 'life_guide', label: '参考人生指南', group: '协作与资料' },
  { value: 'handover', label: '交接班审核', group: '协作与资料' },
  { value: 'work_handover', label: '人员工作交接', group: '协作与资料' },
  { value: 'assistant', label: '灯塔助手与飞书智能体', group: '协作与资料' },
  { value: 'accounts', label: '账号与设置', group: '系统管理' },
];
const scopeOptions = ['A', 'B'].map(value => ({ value, label: value + '楼' }));
function fixture(count = 34) {
  const people = Array.from({ length: count }, (_, index) => ({
    id: 'rec' + index, record_id: 'rec' + index, open_id: 'ou_bulk_' + index,
    name: '隔离人员' + index, employee_no: 'TEST-' + index, kind: 'external', account_nature: '外部账号',
    position: '值班员', category: 'operator', own_scopes: [index % 2 ? 'B' : 'A'],
    scopes: [index % 2 ? 'B' : 'A'], role: 'building', enabled: true, authorized: true,
    locked: false, blocked_reason: '', can_set_password: false, password_set: true,
    revision: 'v' + index, level: 'L4', can_edit: true, can_edit_access: true,
    modules: index % 2 ? ['maintenance', 'knowledge'] : ['event', 'links'], can_delete: false,
  }));
  return { people, policy: { level: 'L0', modules: modules.map(module => module.value), scope_rules: ['A', 'B'], can_manage_accounts: true },
    posts: [], fail: '', failStatus: 409, readFail: false, changedCount: null, delay: false, reads: 0, peopleReads: 0 };
}
const evidence = [];
const pageErrors = [];
const directoryOnly = process.argv.includes('--directory-only');
let state;
function harness(v2) {
  return {
    name: 'isolated-account-bulk-fixture',
    resolveId(id) { if (id === 'virtual:account-bulk-fixture') return '\0account-bulk-fixture'; },
    load(id) {
      if (id !== '\0account-bulk-fixture') return;
      return `
import { createApp, h, ref } from 'vue';
import { NConfigProvider, NDialogProvider, NMessageProvider, darkTheme } from 'naive-ui';
import Accounts from '/src/components/AdminAccounts.vue';
import { requestPeople, setReadCacheIdentity } from '/src/api/client';
import LoadingIndicator from '/src/components/LoadingIndicator.vue';
import UiTransition from '/src/components/UiTransition.vue';
import '/src/global.css';
${v2 ? v2Styles : ''}
const dark = new URLSearchParams(location.search).has('dark');
${v2 ? "import {applyNightMode} from '/src/workspace-v2/theme'; document.documentElement.classList.add('workspace-v2'); applyNightMode(dark);" : ''}
const show = ref(true);
const cacheTest = new URLSearchParams(location.search).has('test_cache');
if(cacheTest) setReadCacheIdentity('isolated-admin');
window.accountFixtureView = (visible, identity) => { if(identity) setReadCacheIdentity(identity); show.value = visible; };
window.fixturePickPeople = scope => requestPeople('/api/repair-management/people?scope=' + scope);
const app = createApp({ render: () => h(NConfigProvider, {theme: dark ? darkTheme : null}, {default: () => h(NDialogProvider, null, {default: () => h(NMessageProvider, null, {default: () => show.value ? h(Accounts, {pendingCount: 0, permissions: []}) : null})})}) });
app.component('LoadingIndicator', LoadingIndicator).component('UiTransition', UiTransition).mount('#app');
`;
    },
    configureServer(server) {
      server.middlewares.use(async (req, res, next) => {
        const url = new URL(req.url, 'http://fixture');
        if (url.pathname === '/__account-bulk-fixture') {
          const html = await server.transformIndexHtml(req.url, '<!doctype html><html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>隔离账号模块测试</title></head><body><main class="v2-main" style="max-width:1360px;margin:auto;padding:16px;min-width:0"><div id="app"></div></main><script type="module" src="/@id/virtual:account-bulk-fixture"></script></body></html>');
          res.setHeader('Content-Type', 'text/html; charset=utf-8'); res.end(html); return;
        }
        if (!url.pathname.startsWith('/api/')) return next();
        const send = (data, status = 200) => { res.statusCode = status; res.setHeader('Content-Type', 'application/json'); res.end(JSON.stringify(status === 200 ? { ok: true, data } : { ok: false, error: data })); };
        if (url.pathname === '/api/auth/accounts' && req.method === 'GET') {
          state.reads++;
          if (state.readDelay) await new Promise(resolve => setTimeout(resolve, state.readDelay));
          if (state.readFail) return send('隔离目录读取失败', 503);
          return send({ items: state.people, policy: state.policy, scope_options: scopeOptions,
            category_options: [{ value: 'operator', label: '值班员' }, { value: 'shift_leader', label: '值班长' }, { value: 'supervisor', label: '主管' }], module_options: state.options || modules,
            level_options: ['L1', 'L2', 'L3', 'L4'].map(value => ({ value, label: value })), loaded_at: 1700000000 });
        }
        if (url.pathname === '/api/repair-management/people') {
          state.peopleReads++;
          return send({people:[{name:url.searchParams.get('scope')+'楼测试人员'}]});
        }
        if (url.pathname === '/api/auth/accounts/permissions' && req.method === 'POST') {
          const chunks = []; for await (const chunk of req) chunks.push(chunk);
          const payload = JSON.parse(Buffer.concat(chunks).toString());
          state.posts.push(payload);
          if (state.delay) await new Promise(resolve => setTimeout(resolve, 150));
          if (state.fail) return send(state.fail, state.failStatus);
          // Verify every member before applying any member, like the real backend.
          if (payload.changes.some(change => state.people.find(item => item.id === change.id)?.revision !== change.revision)) return send('该账号权限已变化，请刷新后重新确认。', 409);
          if (state.changedCount !== null) return send({ changed: state.changedCount });
          for (const change of payload.changes) {
            const item = state.people.find(item => item.id === change.id);
            item.modules = change.add_modules ? [...new Set([...item.modules, ...change.add_modules])] : [...change.modules];
            item.revision += '-saved';
          }
          return send({ changed: payload.changes.length });
        }
        return send({ items: [] });
      });
    },
  };
}
const browser = await chromium.launch({ headless: true });
let server;
async function select(page, name) { await page.getByRole('checkbox', { name: '选择' + name, exact: true }).check(); }
async function openBulk(page) { await page.getByRole('button', { name: '批量设置模块', exact: true }).click(); }
const modal = page => page.getByRole('dialog', { name: '批量设置模块', exact: true });
async function preview(page) { await modal(page).getByRole('button', { name: '预览变更' }).click(); }
async function refresh(page) {
  const reads = state.reads;
  await page.getByRole('button', { name: '同步人员', exact: true }).click();
  await page.waitForFunction(() => !document.querySelector('.account-header button:disabled'));
  assert.ok(state.reads > reads);
}
function assertPayload(payload, before, operation, chosen) {
  assert.deepEqual(Object.keys(payload), ['changes']);
  for (const change of payload.changes) {
    assert.deepEqual(Object.keys(change).sort(), ['enabled', 'id', 'modules', 'revision']);
    const item = before.find(item => item.id === change.id);
    assert.equal(change.enabled, item.enabled); assert.equal(change.revision, item.revision);
    const expected = operation === 'add' ? [...new Set([...item.modules, ...chosen])] : item.modules.filter(module => !chosen.includes(module));
    assert.deepEqual(change.modules, expected);
  }
}
async function visualCheck(page, label) {
  const geometry = await page.evaluate(() => {
    const dialog = document.querySelector('.account-bulk-editor');
    const footer = dialog.querySelector('.editor-footer').getBoundingClientRect();
    const header = dialog.querySelector('header').getBoundingClientRect();
    const body = dialog.querySelector('.account-bulk-body').getBoundingClientRect();
    const bounds = dialog.getBoundingClientRect();
    const out = [...dialog.querySelectorAll('button, .module-options label, li')].filter(el => {
      const box = el.getBoundingClientRect(); return box.left < bounds.left - 1 || box.right > bounds.right + 1 || el.scrollWidth > el.clientWidth + 2;
    }).map(el => el.textContent);
    const labels = [...dialog.querySelectorAll('.module-options label')].map(el => el.getBoundingClientRect());
    const overlaps = labels.some((a, i) => labels.some((b, j) => i < j && Math.min(a.right, b.right) - Math.max(a.left, b.left) > 1 && Math.min(a.bottom, b.bottom) - Math.max(a.top, b.top) > 1));
    return { width: innerWidth, height: innerHeight, scrollWidth: document.documentElement.scrollWidth, out,
      overlaps, contained: bounds.top >= 0 && bounds.bottom <= innerHeight + 1,
      separated: header.bottom <= body.top + 1 && body.bottom <= footer.top + 1,
      color: getComputedStyle(dialog).color, background: getComputedStyle(dialog).backgroundColor };
  });
  assert.equal(geometry.scrollWidth <= geometry.width, true, label + ': no page overflow');
  assert.deepEqual(geometry.out, [], label + ': no clipped text/controls');
  assert.equal(geometry.overlaps, false, label + ': no overlapping module options');
  assert.equal(geometry.contained && geometry.separated, true, label + ': header/body/footer stay separate');
  await page.screenshot({ path: path.join(output, label + '.png') });
  evidence.push({ label, url: page.url(), capturedAt: new Date().toISOString(), ...geometry });
}
try {
  for (const v2 of directoryOnly ? [true] : [false, true]) {
    state = fixture();
    server = await createServer({ root, configFile: v2 ? path.join(root, 'vite.workspace-v2.config.ts') : false,
      plugins: [...(v2 ? [] : [vue()]), harness(v2)], optimizeDeps: { noDiscovery: true, include: ['vue', 'naive-ui', 'lucide-vue-next'] },
      logLevel: 'error', server: { host: '127.0.0.1', port: 0 } });
    await server.listen();
    const origin = `http://127.0.0.1:${server.httpServer.address().port}`;
    const context = await browser.newContext({ viewport: { width: 1440, height: 1000 }, reducedMotion: 'reduce' });
    await context.route('**/*', route => new URL(route.request().url()).origin === origin ? route.continue() : route.abort());
    const page = await context.newPage();
    page.on('pageerror', error => pageErrors.push(error.message));
    Object.assign(state.people[0], { position: '设施主管', position_category: 'supervisor', level: 'L3' });
    Object.assign(state.people[1], { category: 'supervisor', level: 'L3' });
    Object.assign(state.people[2], { level: 'L3' });
    Object.assign(state.people[3], { can_edit_access: false });
    await page.goto(origin + '/__account-bulk-fixture');
    await page.getByRole('button', { name: '按功能授权', exact: true }).click();
    const picker = page.getByRole('dialog', { name: '按功能授权', exact: true });
    const pickerPeople = picker.getByRole('group', { name: '可授权人员', exact: true });
    const pickerRows = pickerPeople.getByRole('checkbox');
    const position = picker.getByRole('combobox', { name: '按职位筛选授权人员' });
    const scope = picker.getByRole('combobox', { name: '按楼栋筛选授权人员' });
    const query = picker.getByRole('searchbox', { name: '筛选授权人员' });
    const first = pickerPeople.getByRole('checkbox', { name: /隔离人员0\s/ });
    await pickerPeople.waitFor();
    assert.equal(state.reads, 1, 'initial authorization uses the first accounts response');
    assert.equal(await pickerRows.count(), 33, 'show manageable accounts before selecting modules');
    assert.equal(await pickerPeople.getByRole('checkbox', { name: /隔离人员3\s/ }).count(), 0);
    assert(await first.isDisabled(), 'selection requires a module to add');
    await position.selectOption('category:supervisor');
    assert.equal(await pickerRows.count(), 2, 'match directory supervisors and explicit profile categories');
    await query.fill('  隔离人员0  ');
    assert.equal(await pickerRows.count(), 1);
    await scope.selectOption('B');
    assert.equal(await pickerRows.count(), 0, 'combine name, building and position');
    await picker.getByRole('button', { name: '清除筛选', exact: true }).click();
    assert.equal(await pickerRows.count(), 33);
    await query.fill('test-0');
    assert.equal(await pickerRows.count(), 1);
    await picker.getByRole('checkbox', { name: '事件管理', exact: true }).check();
    assert(await first.isDisabled(), 'existing module leaves the matching person visible');
    await picker.getByRole('checkbox', { name: '水耗管理', exact: true }).check();
    await first.check();
    assert.equal(state.reads, 1, 'filters do not reread the directory');
    assert.equal(state.posts.length, 0);
    await page.keyboard.press('Escape');
    await picker.waitFor({ state: 'hidden' });

    // Real per-person workflow. One functional group must never grant its parent business group.
    state = fixture();
    const stocktake=['','_manage','_read','_export','_create','_update','_confirm','_delete'].map((suffix,i)=>({
      value:'inventory_stocktake'+suffix,label:'库存盘点 · '+['查看及导出','全部办理','仅查看','导出','生成清单','填写及照片','确认及完成','撤销批量确认'][i],group:'业务管理'}));
    state.options=[...modules,...stocktake,{value:'notice_timeline',label:'通告时间台账',group:'业务管理'},
      {value:'notice_time_edit',label:'通告时间更正',group:'业务管理'},{value:'locked',label:'受限功能',group:'通告办理',admin_only:true}];
    state.policy.modules=state.options.map(o=>o.value).filter(key=>key!=='inventory_stocktake_delete');
    state.people[0].modules.push('inventory_stocktake_read');
    await page.goto(origin+'/__account-bulk-fixture?groups');
    const manage = v2 ? page.locator('.account-directory article').first().getByRole('button',{name:'查看账号'})
      : page.getByRole('button',{name:'管理隔离人员0',exact:true});
    await manage.click();
    const editor=page.getByRole('dialog');
    const box = name=>editor.getByRole('checkbox',{name,exact:true});
    const inventory=box('选择库存盘点全部模块');
    assert(await inventory.evaluate(el=>el.indeterminate));
    await inventory.check();
    assert(await box('库存盘点 · 撤销批量确认').isDisabled());
    assert(!(await box('库存盘点 · 撤销批量确认').isChecked()));
    assert(!(await box('水耗管理').isChecked()));
    await box('选择通告办理全部模块').check();
    assert(await box('受限功能').isDisabled());
    assert(!(await box('受限功能').isChecked()));
    await box('选择通告办理全部模块').uncheck();
    await box('选择通告时间台账全部模块').check();
    const search=editor.getByRole('searchbox',{name:'搜索授权功能'});
    await search.fill('填写及照片');
    await editor.getByRole('button',{name:'清空匹配项'}).click();
    await search.fill('');
    assert(await inventory.evaluate(el=>el.indeterminate));
    assert(await box('库存盘点 · 确认及完成').isChecked());
    await inventory.check();
    assert.equal(state.posts.length,0);
    await editor.getByRole('button',{name:v2?'保存授权':'保存权限',exact:true}).click();
    await editor.waitFor({state:'hidden'});
    assert.equal(state.posts.length,1);
    assert.deepEqual(new Set(state.posts[0].changes[0].modules),new Set(['event','links','notice_timeline','notice_time_edit',...stocktake.slice(0,7).map(o=>o.value)]));
    await manage.click();
    assert(await inventory.isChecked());
    await page.keyboard.press('Escape');
    await editor.waitFor({state:'hidden'});
    state = fixture();
    if (v2) {
      await page.goto(origin + '/__account-bulk-fixture?test_cache');
      const initialRows = page.locator('.account-directory article');
      await initialRows.first().waitFor();
      assert.equal(state.reads,1);
      const picks = await page.evaluate(()=>Promise.all([window.fixturePickPeople('A'),window.fixturePickPeople('A')]));
      assert.equal(picks[0].people[0].name,'A楼测试人员');
      assert.equal(state.peopleReads,1,'simultaneous pickers share one request');
      await page.evaluate(()=>window.fixturePickPeople('A'));
      assert.equal(state.peopleReads,1,'reopening the picker uses the verified result');
      assert.equal((await page.evaluate(()=>window.fixturePickPeople('B'))).people[0].name,'B楼测试人员');
      assert.equal(state.peopleReads,2);
      await page.evaluate(()=>window.accountFixtureView(false));
      await initialRows.first().waitFor({state:'detached'});
      await page.evaluate(()=>window.accountFixtureView(true));
      await initialRows.first().waitFor();
      assert.equal(state.reads,1,'opening the same page again reuses the authorized list');
      await page.evaluate(()=>window.accountFixtureView(false,'isolated-other-admin'));
      await initialRows.first().waitFor({state:'detached'});
      state.people[0].name='隔离新身份';
      await page.evaluate(()=>window.accountFixtureView(true));
      await page.getByText('隔离新身份',{exact:true}).waitFor();
      assert.equal(state.reads,2,'a changed identity never reuses the initial directory');
      await page.evaluate(()=>window.fixturePickPeople('A'));
      assert.equal(state.peopleReads,3,'a changed identity also discards picker results');
      state=fixture();
      state.readDelay=250;
      await page.evaluate(()=>window.accountFixtureView(false,'isolated-timing-admin'));
      await initialRows.first().waitFor({state:'detached'});
      const openDirectory=async()=>{
        const started=performance.now();
        await page.evaluate(()=>window.accountFixtureView(true));
        await initialRows.first().waitFor();
        return Math.round(performance.now()-started);
      };
      const firstMs=await openDirectory();
      const building=page.getByRole('combobox',{name:'楼栋',exact:true});
      await building.selectOption('B');
      assert.equal(await initialRows.getByText('隔离人员0',{exact:true}).count(),0);
      assert.equal(await initialRows.getByText('隔离人员1',{exact:true}).count(),1);
      await building.selectOption('A');
      assert.equal(await initialRows.getByText('隔离人员1',{exact:true}).count(),0);
      assert.equal(state.reads,1,'switching buildings filters the authorized list without rereading it');
      await page.evaluate(()=>window.accountFixtureView(false));
      await initialRows.first().waitFor({state:'detached'});
      const reopenMs=await openDirectory();
      assert.equal(state.reads,1);
      state.people[0].name='隔离刷新后的新人员';
      await page.getByRole('button',{name:'刷新账号',exact:true}).click();
      await initialRows.getByText('隔离刷新后的新人员',{exact:true}).waitFor();
      assert.equal(state.reads,2,'manual sync gets updated names even with a fresh cache');
      console.log('Account directory timing (250 ms fixture response delay): '+JSON.stringify({firstMs,reopenMs}));
      if (directoryOnly) {
        await context.close();
        break;
      }
      state=fixture();
      Object.assign(state.people[31], { position:'体系值班长', category:'shift_leader', level:'L3' });
      state.people[7].authorized=false;
      await page.goto(origin + '/__account-bulk-fixture');
      const rows = page.locator('.account-directory article');
      await rows.first().waitFor();
      assert.equal(await rows.count(), 30);
      await page.getByRole('checkbox', { name:'选择 隔离人员0', exact:true }).check();
      await page.getByRole('button', { name:'下一页', exact:true }).click();
      assert.equal(await rows.count(), 4);
      await page.getByRole('checkbox', { name:'选择 隔离人员31', exact:true }).check();
      await page.getByRole('button', { name:/批量调整.*2 人/ }).click();
      const bulk = page.getByRole('dialog', { name:/批量功能授权/ });
      await bulk.getByRole('checkbox', { name:'水耗管理', exact:true }).check();
      await bulk.getByRole('button', { name:'预览调整', exact:true }).click();
      assert.equal(await bulk.locator('li').count(), 2);
      assert.equal(state.posts.length, 0);
      const before = structuredClone(state.people);
      await bulk.getByRole('button', { name:'确认保存', exact:true }).click();
      await bulk.waitFor({ state:'hidden' });
      assert.equal(state.posts.length, 1);
      assert.deepEqual(state.posts[0].changes.map(item => item.id), ['rec0', 'rec31']);
      assertPayload(state.posts[0], before, 'add', ['water']);
      await page.getByRole('button', { name:'上一页', exact:true }).click();
      assert.equal(await page.getByRole('checkbox', { name:'选择 隔离人员0', exact:true }).isChecked(), true);
      evidence.push({ label:'v2-cross-page', payload:state.posts[0] });
      await page.setViewportSize({width:390,height:844});
      await page.getByRole('button', {name:'按功能授权',exact:true}).click();
      const grant = page.getByRole('dialog', {name:'按功能授权',exact:true});
      assert.notEqual(await grant.evaluate(el=>getComputedStyle(el).backgroundColor),'rgba(0, 0, 0, 0)');
      const functions=grant.getByRole('group', {name:'授权功能',exact:true});
      const people=grant.getByRole('group', {name:'可授权人员',exact:true});
      const noticeGroup=functions.getByRole('checkbox',{name:'选择通告办理全部模块',exact:true});
      await noticeGroup.check();
      assert(await functions.getByRole('checkbox',{name:'变更通告',exact:true}).isChecked());
      await functions.getByRole('checkbox',{name:'变更通告',exact:true}).uncheck();
      assert.equal(await noticeGroup.evaluate(input=>input.indeterminate),true);
      await grant.getByRole('button',{name:'全选功能',exact:true}).click();
      assert(await functions.getByRole('checkbox',{name:'日常巡检',exact:true}).isChecked());
      await grant.getByRole('button',{name:'清空功能',exact:true}).click();
      await functions.getByRole('checkbox',{name:'工具管理',exact:true}).check();
      await functions.getByRole('checkbox',{name:'账号与设置',exact:true}).check();
      await grant.getByRole('combobox', {name:'按楼栋筛选授权人员'}).selectOption('B');
      assert.equal(await people.getByRole('checkbox').count(),16);
      assert.equal(await people.getByRole('checkbox',{name:/隔离人员7\s/}).count(),0);
      await grant.getByRole('combobox', {name:'按职位筛选授权人员'}).selectOption('position:体系值班长');
      assert.equal(await people.getByRole('checkbox').count(),1);
      for(const width of [390,820,1440]){
        await page.setViewportSize({width,height:width===390?844:960});
        assert(await grant.evaluate(el=>el.scrollWidth<=el.clientWidth+1&&el.getBoundingClientRect().right<=innerWidth+1));
        await page.screenshot({path:path.join(output,`permission-first-picker-${width}.png`),animations:'disabled'});
      }
      await page.setViewportSize({width:390,height:844});
      await grant.getByRole('button', {name:'全选筛选结果',exact:true}).click();
      assert(await people.getByRole('checkbox', {name:/隔离人员31/}).isChecked());
      await grant.getByRole('button', {name:'取消本次全选',exact:true}).click();
      assert.equal(await people.getByRole('checkbox', {name:/隔离人员31/}).isChecked(),false);
      await grant.getByRole('button', {name:'全选筛选结果',exact:true}).click();
      await grant.getByRole('combobox', {name:'按楼栋筛选授权人员'}).selectOption('A');
      await grant.getByRole('combobox', {name:'按职位筛选授权人员'}).selectOption('category:operator');
      await grant.getByRole('searchbox', {name:'筛选授权人员'}).fill('TEST-22');
      await people.getByRole('checkbox', {name:/隔离人员22/}).check();
      await grant.getByText('（含筛选外 1 人）',{exact:true}).waitFor();
      await grant.getByRole('button', {name:'预览调整'}).click();
      assert.equal(await grant.locator('li').count(), 2);
      assert.match(await grant.locator('li').filter({hasText:'隔离人员31'}).innerText(),/新增 工具管理、账号与设置/);
      assert.doesNotMatch(await grant.locator('li').filter({hasText:'隔离人员22'}).innerText(),/账号与设置/);
      await grant.getByRole('button', {name:'返回修改'}).click();
      assert(await grant.getByRole('checkbox', {name:/隔离人员22/}).isChecked());
      await grant.getByRole('button', {name:'预览调整'}).click();
      assert.equal(state.posts.length, 1);
      assert(!await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth+1));
      await page.screenshot({path:path.join(output,'permission-first-390.png'),animations:'disabled'});
      await grant.getByRole('button', {name:'确认保存'}).click();
      await grant.waitFor({state:'hidden'});
      assert.deepEqual(state.posts[1].changes.map(({id,add_modules})=>({id,add_modules})),
        [{id:'rec22',add_modules:['tool_management']},{id:'rec31',add_modules:['tool_management','accounts']}]);
      assert.deepEqual(state.people[31].modules, ['maintenance','knowledge','water','tool_management','accounts']);
      console.log('PASS: V2 account-first and permission-first authorization, pagination, mobile, prior modules preserved.');
      await context.close(); await server.close(); server = null;
      continue;
    }
    const goto = async (query = '') => { await page.goto(origin + '/__account-bulk-fixture' + query); await page.getByRole('checkbox', { name: '选择隔离人员0', exact: true }).waitFor(); };
    await goto();
    // Explicit backend flags and fail-closed selection for self/locked/blocked/disabled.
    Object.assign(state.people[1], { is_self: true });
    Object.assign(state.people[2], { locked: true });
    Object.assign(state.people[3], { blocked_reason: '隔离待核对' });
    Object.assign(state.people[4], { can_edit_access: false });
    Object.assign(state.people[5], { enabled: false, modules: [] });
    await refresh(page);
    for (let index = 1; index <= 5; index++) assert.equal(await page.getByRole('checkbox', { name: '选择隔离人员' + index, exact: true }).isDisabled(), true);
    await page.getByRole('button', {name:'全选筛选结果',exact:true}).click();
    assert.match(await page.locator('.account-bulk-bar').innerText(), /已选 29 \/ 300 人/);
    await page.getByRole('button', {name:'清空选择',exact:true}).click();
    await page.getByRole('checkbox', { name: '选择本页可管理人员' }).check();
    assert.match(await page.locator('.account-bulk-bar').innerText(), /已选 25 \/ 300 人/);
    await page.getByRole('button', { name: '下一页', exact: true }).click();
    await select(page, '隔离人员30');
    assert.match(await page.locator('.account-bulk-bar').innerText(), /已选 26/);
    await page.getByRole('button', { name: '上一页', exact: true }).click();
    assert.equal(await page.getByRole('checkbox', { name: '选择隔离人员0', exact: true }).isChecked(), true);
    await page.getByRole('button', { name: '清空选择' }).click();
    await select(page, '隔离人员0');
    await page.getByRole('button', { name: '下一页', exact: true }).click();
    await select(page, '隔离人员31');
    await page.getByRole('searchbox', { name: '搜索账号' }).fill('没有此人');
    assert.match(await page.locator('.account-bulk-bar').innerText(), /已选 2/);
    await openBulk(page);
    assert.equal(await modal(page).getByRole('radio', { name: '添加模块', exact: true }).isChecked(), true);
    for (const group of ['业务管理', '通告办理', '协作与资料', '系统管理']) assert.equal(await modal(page).getByRole('group', { name: new RegExp(group) }).count(), 1);
    assert.equal(await modal(page).getByRole('checkbox', { name: '账号与设置', exact: true }).isDisabled(), true);
    const businessGroup = modal(page).getByRole('checkbox', { name: '选择业务管理全部模块', exact: true });
    const systemGroup = modal(page).getByRole('checkbox', { name: '选择系统管理全部模块', exact: true });
    await businessGroup.check();
    for (const option of modules.filter(option => option.group === '业务管理')) assert.equal(await modal(page).getByRole('checkbox', { name: option.label, exact: !option.includes }).isChecked(), true);
    await modal(page).getByRole('checkbox', { name: '水耗管理', exact: true }).uncheck();
    assert.equal(await businessGroup.evaluate(input => input.indeterminate), true, 'group tracks partial module selection');
    await modal(page).getByRole('checkbox', { name: '共享知识库', exact: true }).check();
    await businessGroup.check(); await businessGroup.uncheck();
    assert.equal(await businessGroup.evaluate(input => input.indeterminate), false);
    assert.equal(await modal(page).getByRole('checkbox', { name: '共享知识库', exact: true }).isChecked(), true, 'clearing one group keeps other groups');
    await modal(page).getByRole('checkbox', { name: '共享知识库', exact: true }).uncheck();
    assert.equal(await systemGroup.isDisabled(), true, 'L4 cannot select accounts through its group');
    await modal(page).getByRole('radio', { name: '移除模块', exact: true }).check(); await systemGroup.check();
    assert.equal(await modal(page).getByRole('checkbox', { name: '账号与设置', exact: true }).isChecked(), true);
    await modal(page).getByRole('radio', { name: '添加模块', exact: true }).check();
    assert.equal(await modal(page).getByRole('checkbox', { name: '账号与设置', exact: true }).isChecked(), false, 'switching to add prunes forbidden accounts');
    assert.equal(await systemGroup.isDisabled(), true);
    await modal(page).getByRole('checkbox', { name: '水耗管理' }).check();
    await modal(page).getByRole('checkbox', { name: '变更通告', exact: true }).check();
    await preview(page);
    const beforeAdd = structuredClone(state.people);
    assert.deepEqual(await modal(page).locator('li>span:first-child').allTextContents().then(names => names.map(name => name.split('TEST-')[0])), ['隔离人员0', '隔离人员31']);
    assert.equal(state.posts.length, 0, 'preview sends no request');
    for (const size of [{ width: 1440, height: 1000 }, { width: 402, height: 874 }, { width: 440, height: 956 }]) {
      await page.setViewportSize(size); await visualCheck(page, `${v2 ? 'v2' : 'legacy'}-${size.width}x${size.height}`);
    }
    // Focus is trapped and Escape closes without discarding people selection.
    await modal(page).getByRole('button', { name: '关闭批量模块设置' }).focus();
    await page.keyboard.press('Shift+Tab');
    assert.match(await page.evaluate(() => document.activeElement.textContent), /确认提交/);
    state.delay = true;
    await modal(page).getByRole('button', { name: '确认提交 2 人' }).click();
    assert.equal(await modal(page).getByRole('button', { name: '正在提交' }).isDisabled(), true);
    await modal(page).waitFor({ state: 'hidden' }); state.delay = false;
    assert.equal(state.posts.length, 1); assertPayload(state.posts[0], beforeAdd, 'add', ['water', 'change']);
    assert.match(await page.locator('.success').innerText(), /已为 2 人添加/);
    assert.match(await page.locator('.account-bulk-bar').innerText(), /已选 2/);
    await openBulk(page);
    await modal(page).getByRole('radio', { name: '移除模块' }).check();
    await modal(page).getByRole('checkbox', { name: '变更通告', exact: true }).check();
    await preview(page);
    const beforeRemove = structuredClone(state.people);
    await modal(page).getByRole('button', { name: '确认提交 2 人' }).click();
    await modal(page).waitFor({ state: 'hidden' });
    assert.equal(state.posts.length, 2); assertPayload(state.posts[1], beforeRemove, 'remove', ['change']);
    evidence.push({ label: v2 ? 'v2-payloads' : 'legacy-payloads', add: state.posts[0], remove: state.posts[1] });
    // A stale second member must keep both selections and all module choices.
    await openBulk(page); await modal(page).getByRole('checkbox', { name: '变更通告', exact: true }).check(); await preview(page);
    state.people[31].revision += '-concurrent';
    const staleBefore = structuredClone(state.people);
    await modal(page).getByRole('button', { name: '确认提交 2 人' }).click();
    await modal(page).getByRole('button', { name: '刷新账号' }).waitFor();
    assert.deepEqual(state.people, staleBefore, 'a failed batch changes nobody');
    assert.equal(await modal(page).getByRole('checkbox', { name: '变更通告', exact: true }).isChecked(), true);
    assert.match(await modal(page).getByRole('alert').innerText(), /版本冲突.*刷新/);
    assert.equal(await page.locator('.success').count(), 0);
    state.readFail = true;
    await modal(page).getByRole('button', { name: '刷新账号' }).click();
    await page.waitForFunction(() => document.querySelector('.accounts>.error')?.textContent.includes('隔离目录读取失败'));
    assert.equal(await modal(page).getByRole('button', { name: '预览变更' }).isDisabled(), true);
    assert.equal(await modal(page).locator('li').count(), 2);
    state.readFail = false;
    await modal(page).getByRole('button', { name: '刷新账号' }).click();
    await modal(page).getByRole('button', { name: '预览变更' }).waitFor({ state: 'visible' });
    await page.waitForFunction(() => !document.querySelector('.account-bulk-editor button.primary:disabled'));
    await preview(page);
    await modal(page).getByRole('button', { name: '确认提交 2 人' }).click(); await modal(page).waitFor({ state: 'hidden' });
    assert.equal(state.posts.at(-1).changes.find(item => item.id === 'rec31').revision, staleBefore[31].revision);
    // Authority revoked after preview: a rejection keeps everyone and reports no success.
    await openBulk(page); await modal(page).getByRole('checkbox', { name: '事件管理', exact: true }).check(); await preview(page);
    state.fail = '当前账号无权管理此人员，未修改任何数据。'; state.failStatus = 403;
    const deniedBefore = structuredClone(state.people);
    await modal(page).getByRole('button', { name: '确认提交 2 人' }).click();
    await modal(page).getByRole('alert').waitFor();
    assert.deepEqual(state.people, deniedBefore);
    assert.equal(await modal(page).locator('li').count(), 2);
    assert.equal(await modal(page).getByRole('checkbox', { name: '事件管理', exact: true }).isChecked(), true);
    assert.equal(await page.locator('.success').count(), 0);
    await modal(page).getByRole('button', { name: '取消', exact: true }).click(); state.fail = ''; state.failStatus = 409;
    // A response that confirms fewer people must never show success.
    state.changedCount = 1;
    await openBulk(page); await modal(page).getByRole('checkbox', { name: '共享知识库' }).check(); await preview(page);
    await modal(page).getByRole('button', { name: '确认提交 2 人' }).click();
    await modal(page).getByRole('alert').waitFor();
    assert.equal(await page.locator('.success').count(), 0);
    assert.match(await modal(page).getByRole('alert').innerText(), /未确认.*成功/);
    await modal(page).getByRole('button', { name: '取消', exact: true }).click(); state.changedCount = null;
    // Refresh retains valid IDs and explicitly names removed people.
    await page.getByRole('searchbox', { name: '搜索账号' }).fill('');
    state.people[31].can_edit_access = false; await refresh(page);
    assert.match(await page.locator('.account-bulk-bar').innerText(), /已选 1/);
    assert.match(await page.locator('.accounts>.warning').innerText(), /已移除.*隔离人员31/);
    await openBulk(page);
    await modal(page).getByRole('checkbox', { name: '水耗管理' }).check(); await preview(page);
    assert.match(await modal(page).getByRole('alert').innerText(), /无需提交/);
    await page.keyboard.press('Escape'); await modal(page).waitFor({ state: 'hidden' });
    // Never strip modules outside the actor's grant; identify the blocked person.
    state.policy.modules = ['maintenance', 'water', 'accounts']; await refresh(page);
    await openBulk(page);
    assert.equal(await modal(page).getByRole('checkbox', { name: '共享知识库' }).count(), 0);
    await modal(page).getByRole('checkbox', { name: '维保通告', exact: true }).check();
    const postCount = state.posts.length; await preview(page);
    assert.match(await modal(page).getByRole('alert').innerText(), /隔离人员0.*超出.*上级/);
    assert.equal(state.posts.length, postCount);
    await page.keyboard.press('Escape');
    state.people[0].open_id = 'ou_changed_identity'; await refresh(page);
    assert.match(await page.locator('.accounts>.warning').innerText(), /身份变化.*隔离人员0/);
    assert.match(await page.locator('.account-bulk-bar').innerText(), /已选 0/);
    // L2 keeps base editing only, even though backend can_edit remains true.
    state.policy.level = 'L2'; state.people.forEach(item => { item.can_edit_access = false; }); await refresh(page);
    assert.equal(await page.getByRole('button', { name: '批量设置模块', exact: true }).count(), 0);
    assert.equal(await page.getByRole('checkbox', { name: '选择隔离人员0', exact: true }).isDisabled(), true);
    // Capacity and single-person management-module grant for a legal L3 target.
    state = fixture(302); await goto();
    for (let index = 0; index < 10; index++) {
      await page.getByRole('checkbox', { name: '选择本页可管理人员' }).check();
      if (index < 9) await page.getByRole('button', { name: '下一页', exact: true }).click();
    }
    assert.match(await page.locator('.account-bulk-bar').innerText(), /已选 300/);
    await page.getByRole('button', { name: '下一页', exact: true }).click();
    assert.equal(await page.getByRole('checkbox', { name: '选择隔离人员300', exact: true }).isDisabled(), true);
    await page.getByRole('checkbox', { name: '选择本页可管理人员' }).check();
    assert.match(await page.locator('.accounts>.warning').innerText(), /最多.*300/);
    await page.getByRole('button', { name: '清空选择' }).click();
    state.people[300].level = 'L3'; await refresh(page);
    await select(page, '隔离人员300'); await openBulk(page);
    await modal(page).getByRole('checkbox', { name: '选择系统管理全部模块', exact: true }).check(); await preview(page);
    await modal(page).getByRole('button', { name: '确认提交 1 人' }).click(); await modal(page).waitFor({ state: 'hidden' });
    assert.deepEqual(state.posts[0].changes[0].modules, ['event', 'links', 'accounts']);
    console.log('PASS: legacy single/multi-person, group all/partial selection, cross-page retention, add/remove, preview, revision retry, partial-response protection, refresh pruning, actor limits, L4/L2, 300-person limit, responsive modal');
    await context.close(); await server.close(); server = null;
  }
  assert.deepEqual(pageErrors, [], 'no browser runtime errors');
  if (!directoryOnly) await writeFile(path.join(output, 'evidence.json'), JSON.stringify(evidence, null, 2));
  console.log('PASS: isolated account bulk module checks; evidence: ' + output);
} finally { await browser.close(); if (server) await server.close(); }
