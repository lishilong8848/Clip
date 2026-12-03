import assert from 'node:assert/strict';
import { join } from 'node:path';
import { readFile } from 'node:fs/promises';
import { chromium } from 'playwright';

const dist = process.argv[2];
assert.ok(dist, 'Pass the isolated V2 build directory');
const screenshot = process.argv[3];
const hostname = 'http://usage-statistics.fixture';
const prefix = '/assets/workspace-v2/';
const entry = new URL(prefix + 'index.html?__page=/&view=usage_statistics', hostname).href;
const row = {
  client: 'web_v2', module: 'notices', module_label: '通告办理', page: 'start',
  page_label: '开始办理', count: 3, action_label: '', detail_label: '', total_ms: 0, max_ms: null, kind: 'visit',
};
const rows = [
  row, {...row, client:'web_legacy', count: 5},
  {...row, kind:'click', action_label:'按钮', detail_label:'刷新', count: 9},
  {...row, kind:'click', action_label:'按钮', detail_label:'前往 水耗管理', count: 7},
  {...row, kind:'click', action_label:'按钮', count: 2},
  {...row, kind:'request', page:'process', page_label:'通告办理接口', count:2, total_ms:3600, max_ms:2200},
  {...row, client:'web_legacy', kind:'request', page:'process', page_label:'通告办理接口',
    count:1, total_ms:3000, max_ms:3000},
  {...row, kind:'request', page:'list', page_label:'通告清单', count:20, total_ms:1600, max_ms:300},
];

const browser = await chromium.launch();
try {
  for (const role of ['admin','user']) {
    const page = await browser.newPage({viewport:{width:1440,height:1000}});
    const errors = [];
    const days = [];
    let reportError = false;
    page.on('pageerror', error => errors.push(error.message));
    await page.route('**/*', async route => {
      const {pathname, origin, searchParams} = new URL(route.request().url());
      if (origin !== hostname) return route.abort();
      if (pathname.startsWith(prefix)) return route.fulfill({path:join(dist,pathname.slice(prefix.length))});
      if (pathname === '/api/auth/status') return route.fulfill({json:{ok:true,data:{
        logged_in:true, user:{role, open_id:'fixture', name:'测试账号', modules:['maintenance']},
        scope_options:role === 'admin' ? [] : [{value:'D', label:'D楼'}],
      }}});
      if (pathname === '/api/usage/summary') {
        assert.equal(route.request().method(),'GET');
        days.push(searchParams.get('days'));
        if (reportError) return route.fulfill({status:503,json:{ok:false,error:'隔离测试读取失败'}});
        return route.fulfill({json:{ok:true,data:{start:'2026-11-27',end:'2026-12-03',
          rows:days.at(-1) === '1' ? [] : rows}}});
      }
      if (pathname === '/api/usage/events') return route.fulfill({json:{
        ok:true,data:{accepted:route.request().postDataJSON().events.length},
      }});
      if (pathname.startsWith('/api/')) return route.fulfill({json:{ok:true,data:{}}});
      return route.fulfill({status:404,body:''});
    });
    await page.goto(entry);
    if (role === 'user') {
      await page.getByText('没有该功能权限',{exact:true}).waitFor();
      assert.deepEqual(days,[]);
      assert.equal(await page.getByRole('heading',{name:'使用统计',exact:true}).count(),0);
    } else {
      const choose = async (name, option) => {
        await page.getByRole('combobox',{name,exact:true}).click();
        await page.getByText(option,{exact:true}).filter({visible:true}).click();
      };
      await page.getByRole('heading',{name:'使用统计',exact:true}).waitFor();
      const visits = page.getByRole('table',{name:'页面访问排行'});
      await visits.getByRole('cell',{name:'8',exact:true}).waitFor();
      await page.getByRole('button',{name:/控件点击/}).click();
      await page.getByRole('cell',{name:'刷新',exact:true}).waitFor();
      await page.getByRole('cell',{name:'前往 水耗管理',exact:true}).waitFor();
      await page.getByRole('cell',{name:'未细分',exact:true}).waitFor();
      await page.getByRole('button',{name:/接口耗时/}).click();
      const durations = page.getByRole('table',{name:'接口耗时排行'});
      await durations.getByRole('cell',{name:'2.20 s',exact:true}).waitFor();
      assert.match(await durations.locator('tbody tr').first().innerText(), /通告办理接口/);
      if (screenshot) await page.screenshot({path:screenshot,fullPage:true});
      await choose('排序','采样次数');
      assert.match(await durations.locator('tbody tr').first().innerText(), /通告清单/);
      await choose('客户端','经典网页');
      await durations.getByRole('cell',{name:'3.00 s',exact:true}).first().waitFor();
      await choose('统计周期','今日');
      await page.getByText('所选范围暂无统计记录。').waitFor();
      reportError = true;
      await page.getByRole('button',{name:'刷新',exact:true}).click();
      await page.getByRole('alert').filter({hasText:'隔离测试读取失败'}).waitFor();
      reportError = false;
      await choose('统计周期','近 30 天');
      await durations.getByRole('cell',{name:'3.00 s',exact:true}).first().waitFor();
      assert.deepEqual(days,['7','1','1','30']);
      await page.getByRole('button',{name:'全部应用',exact:true}).click();
      const directory = page.getByRole('dialog',{name:'全部应用'});
      await directory.getByRole('heading',{name:'平台运维',exact:true}).waitFor();
      await directory.getByRole('button',{name:'使用统计',exact:true}).click();
      await page.getByRole('heading',{name:'使用统计',exact:true}).waitFor();
    }
    assert.deepEqual(errors,[]);
    await page.close();
  }
  console.log('PASS isolated V2 build: admin navigation, denied direct visit, weighted ranking, filters, empty state and retry');
} finally {
  await browser.close();
}
