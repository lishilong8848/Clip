import assert from 'node:assert/strict';
import http from 'node:http';
import { readFile } from 'node:fs/promises';
import { chromium } from 'playwright';
import ts from 'typescript';

const script = await readFile(new URL('../public/assets/connection-guard.js', import.meta.url), 'utf8');
const resources = ts.transpileModule(await readFile(new URL('../src/pageResources.ts', import.meta.url), 'utf8'), {
  compilerOptions: { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.ESNext }
}).outputText;
let probes = 0, instance = 'first';
const server = http.createServer((req, res) => {
  if (req.url.startsWith('/api/health')) {
    probes++;
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end('{"ok":true,"service":"clipflow_backend"}');
  }
  if (req.url === '/api/records') {
    res.writeHead(200, { 'Content-Type': 'application/json', 'X-ClipFlow-Instance': instance });
    return res.end('{"ok":true,"data":[]}');
  }
  if (req.url === '/page-resources.js') {
    res.writeHead(200, { 'Content-Type': 'text/javascript' });
    return res.end(resources);
  }
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  res.end('<input id="draft" value="Retained filling"><button id="action">Local action</button><script>' + script + '</script>'
    + `<script type="module">
      import { warnBeforeUnload } from '/page-resources.js';
      const input = document.querySelector('#draft');
      window.addEventListener('beforeunload', event => {
        if (input.value === input.defaultValue) return;
        const key = window === window.parent ? 'approved-at-unload' : 'approved-child-unload';
        sessionStorage.setItem(key, window.parent.document.documentElement.dataset.clipflowApprovedUnload || '');
        warnBeforeUnload(event);
      });
      document.body.dataset.draftGuardReady = '1';
    </script>`);
});
await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
const base = 'http://127.0.0.1:' + server.address().port;
const browser = await chromium.launch();

async function businessRequest(page) {
  await page.evaluate(async () => {
    const response = await fetch('/api/records');
    const payload = await response.json();
    if (!payload.ok) throw new Error('Unexpected fixture error');
    window.dispatchEvent(new CustomEvent('clipflow-api-reachable', {
      detail: { instance: response.headers.get('X-ClipFlow-Instance') }
    }));
  });
}
try {
  const context = await browser.newContext({ viewport: { width: 390, height: 844 } });
  const tabs = await Promise.all(Array.from({ length: 5 }, () => context.newPage()));
  const [page] = tabs;
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  page.on('dialog', dialog => { errors.push(dialog.type() + ': ' + dialog.message()); void dialog.dismiss(); });
  await Promise.all(tabs.map(async tab => {
    await tab.clock.install();
    await tab.goto(base);
    await tab.waitForFunction(() => !!window.ClipFlowConnectionGuard);
    await tab.evaluate(() => {
      window.dispatchEvent(new Event('pageshow'));
      document.dispatchEvent(new Event('visibilitychange'));
      window.dispatchEvent(new Event('clipflow-api-offline'));
    });
    await tab.clock.runFor(120000);
  }));
  assert.equal(probes, 0, 'opening, switching and leaving tabs idle must not probe');

  const warning = page.locator('#clipflow-connection-warning');
  await page.locator('#draft').fill('User edits remain intact');
  await businessRequest(page);
  await context.setOffline(true);
  await page.getByText(/当前设备已断网/).waitFor();
  assert(await page.locator('#action').isVisible());
  assert.equal(await page.locator('#draft').inputValue(), 'User edits remain intact');
  assert.equal(await warning.evaluate(el => el.getBoundingClientRect().right <= innerWidth), true);
  await context.setOffline(false);
  await warning.waitFor({ state: 'hidden' });
  assert.equal(probes, 0, 'browser network events must not probe');

  await page.evaluate(() => {
    const frame = document.createElement('iframe');
    frame.src = '/child?_assistant_frame=1';
    document.body.append(frame);
  });
  await page.frameLocator('iframe').locator('input').waitFor();
  await page.frameLocator('iframe').locator('[data-draft-guard-ready]').waitFor({ state: 'attached' });
  assert(await page.locator('iframe').evaluate(el => el.contentWindow.ClipFlowConnectionGuard === window.ClipFlowConnectionGuard));
  await page.frameLocator('iframe').locator('input').fill('Embedded draft remains intact');
  assert.equal(probes, 0, 'embedded notices must not probe');

  instance = 'restarted';
  await businessRequest(page);
  await page.getByRole('heading', { name: '灯塔已重启' }).waitFor();
  assert.equal(await page.locator('#draft').inputValue(), 'User edits remain intact');
  const refresh = page.getByRole('button', { name: '刷新页面', exact: true });
  const confirmation = page.getByRole('alertdialog', { name: '刷新页面？' });
  assert.equal(await page.getByRole('alertdialog').getByRole('button').count(), 1, 'the restart prompt has one visible action');
  assert.equal(await page.getByRole('link', { name: '在新标签页打开' }).count(), 0);
  await refresh.click();
  await confirmation.getByText('尚未保存的内容可能丢失。', { exact: true }).waitFor();
  assert(await confirmation.getByRole('button', { name: '取消' }).evaluate(button => button === document.activeElement));
  const newTab = context.waitForEvent('page');
  await confirmation.getByRole('link', { name: '在新标签页打开' }).click();
  const recovered = await newTab;
  await recovered.locator('#action').waitFor();
  assert.equal(await page.locator('#draft').inputValue(), 'User edits remain intact');
  assert(new URL(recovered.url()).searchParams.has('__reload'));
  await page.keyboard.press('Escape');
  await refresh.waitFor();
  assert.equal(await page.locator('#draft').inputValue(), 'User edits remain intact');
  assert.equal(await page.frameLocator('iframe').locator('input').inputValue(), 'Embedded draft remains intact');
  await refresh.click();
  await confirmation.getByRole('button', { name: '取消' }).click();
  await refresh.waitFor();
  assert.equal(await page.locator('#draft').inputValue(), 'User edits remain intact');
  await page.locator('[data-draft-guard-ready]').waitFor({ state: 'attached' });
  await refresh.click();
  await Promise.all([page.waitForNavigation(), confirmation.getByRole('button', { name: '确认刷新' }).click()]);
  await page.locator('#action').waitFor();
  assert(new URL(page.url()).searchParams.has('__reload'));
  assert.equal(await page.evaluate(() => sessionStorage.getItem('approved-at-unload')), '1');
  assert.equal(await page.evaluate(() => sessionStorage.getItem('approved-child-unload')), '1');
  assert.equal(probes, 0);
  assert.deepEqual(errors, []);
  console.log('[ConnectionGuardBrowser] OK: five tabs, zero health requests, offline/online feedback, embedded notices, confirmed restart from ordinary responses.');
} finally {
  await browser.close();
  await new Promise(resolve => server.close(resolve));
}
