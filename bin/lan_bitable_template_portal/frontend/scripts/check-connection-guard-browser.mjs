import assert from 'node:assert/strict';
import http from 'node:http';
import { readFile } from 'node:fs/promises';
import { chromium } from 'playwright';

const script = await readFile(new URL('../public/assets/connection-guard.js', import.meta.url), 'utf8');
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
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  res.end('<input id="draft" value="Retained filling"><button id="action">Local action</button><script>' + script + '</script>');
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
  assert(await page.locator('iframe').evaluate(el => el.contentWindow.ClipFlowConnectionGuard === window.ClipFlowConnectionGuard));
  assert.equal(probes, 0, 'embedded notices must not probe');

  instance = 'restarted';
  await businessRequest(page);
  await page.getByRole('heading', { name: '灯塔已重启' }).waitFor();
  assert.equal(await page.locator('#draft').inputValue(), 'User edits remain intact');
  const newTab = context.waitForEvent('page');
  await page.getByRole('link', { name: '在新标签页打开' }).click();
  const recovered = await newTab;
  await recovered.locator('#action').waitFor();
  assert.equal(await page.locator('#draft').inputValue(), 'User edits remain intact');
  page.once('dialog',dialog=>{assert.match(dialog.message(),/丢失尚未保存/);void dialog.dismiss();});
  await page.getByRole('button', { name: '刷新当前页面' }).click();
  assert.equal(await page.locator('#draft').inputValue(), 'User edits remain intact');
  page.once('dialog',dialog=>void dialog.accept());
  await page.getByRole('button', { name: '刷新当前页面' }).click();
  await page.locator('#action').waitFor();
  assert.equal(probes, 0);
  assert.deepEqual(errors, []);
  console.log('[ConnectionGuardBrowser] OK: five tabs, zero health requests, offline/online feedback, embedded notices, confirmed restart from ordinary responses.');
} finally {
  await browser.close();
  await new Promise(resolve => server.close(resolve));
}
