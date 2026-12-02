import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';

const out = path.resolve(process.env.LEARNING_ANSWER_HEIF_AUDIT_DIR ||
  fileURLToPath(new URL('../../../../output/learning-answer-heif-20261202/', import.meta.url)));
const [heic, converted, heicReceipt, corrupt, corruptReceipt] = await Promise.all([
  readFile(path.join(out, 'fixtures', 'photo.heic')),
  readFile(path.join(out, 'fixtures', 'converted.jpg')),
  readFile(path.join(out, 'fixtures', 'receipt.json'), 'utf8').then(JSON.parse),
  readFile(path.join(out, 'fixtures', 'corrupt.heic')),
  readFile(path.join(out, 'fixtures', 'corrupt.json'), 'utf8').then(JSON.parse),
]);
const heicName = '相册原图.HEIC';
const corruptName = '损坏.heic';
assert.equal(converted.length, heicReceipt.size);
const png = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAFAAAAA0CAIAAACSFii2AAAA2UlEQVR42u3avRWCMBDAccLDwiEYgJZxrNiBRieAhh1SMQ4tA9hb2dhZC0IOH5iv/5W8ND/uLjl4UY/nK4kp0iSyAAwYMGDAgAEDBnxUZMYVt/5uXNNccjIMGDBgNzYtSRS13rR+7Kq4MlzUeus7oqQB/7OH5T1pq5IpaUraxzmZDAMGDJjBw50orx/TztDqkDM80X59Eg54ySYxp8FohWabPfzbh8T5xC7tMtjiz51IM6x8vMWzsjMZT2MvM7ykkswevpb03CactBQX0wADBgwYMGDAgAHvE28Ajiybu7x/1AAAAABJRU5ErkJggg==', 'base64');
const day = '2026-12-02', owner = 'ou_fixture', batchId = 'b'.repeat(32);
const person = { id: 'person-fixture', name: '画像学练测试员', employee_no: 'fixture', scopes: ['A'], active: true };
const v2Entry = '/assets/workspace-v2/index.html';
const learningEntry = v2Entry + '?__page=/learning';
const mime = { '.html': 'text/html; charset=UTF-8', '.js': 'text/javascript', '.css': 'text/css', '.json': 'application/json', '.svg': 'image/svg+xml' };
const previewOnly = process.argv.includes('--preview');
const previewFixture = previewOnly ? fixture() : null;
const server = createServer(async (req, res) => {
  const pathname = new URL(req.url, 'http://fixture').pathname;
  if (previewFixture && pathname.startsWith('/api/')) {
    if (req.method !== 'GET') return res.writeHead(405).end();
    return previewFixture.api({
      request: () => ({ url: () => origin + req.url, method: () => req.method }),
      fulfill: ({ status, contentType, body, json }) => res.writeHead(status || 200, {
        'Content-Type': contentType || 'application/json',
      }).end(body || JSON.stringify(json)),
    });
  }
  let file;
  if (pathname.startsWith('/assets/workspace-v2/')) file = 'workspace-v2/' + pathname.slice('/assets/workspace-v2/'.length);
  else if (pathname.startsWith('/assets/')) file = 'legacy' + pathname;
  else file = 'legacy/index.html';
  try {
    const bytes = await readFile(path.join(out, file));
    res.writeHead(200, { 'Content-Type': mime[path.extname(file)] || 'application/octet-stream' }).end(bytes);
  } catch { res.writeHead(404).end(); }
});
await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
const origin = 'http://127.0.0.1:' + server.address().port;

function fixture() {
  const added = new Map(), uploads = [], writes = [], unexpected = [];
  let sequence = 0, failedUpload = false, failedAnswer = false, failedSharingRead = false, rejectNextRead = false;
  const attachment = (name, binding, bytes = png, mimeType = 'image/png') => {
    const id = 'f_' + (++sequence).toString(16).padStart(32, '0');
    const image = { id, name, size: bytes.length, kind: 'submission_image', url: '/api/learning/attachments/' + id };
    added.set(id, { image, binding, bytes, mimeType });
    return image;
  };
  const ordinary = {
    id: 'isolated-paper', mode: 'practice', date: day, scope: 'A', person_id: person.id,
    person, version: 0, status: 'pending', shortage: {},
    questions: ['回路画图甲', '回路画图乙', '原有选择题'].map((stem, index) => ({
      id: 'oq' + index, question_id: 'oq' + index, version: 'v1', type: index < 2 ? 'interview' : 'single', bank: 'written',
      stem, attachments: [], options: index < 2 ? [] : [{ id: 'A', text: '保留选择题' }, { id: 'B', text: '另一个选项' }],
    })),
  };
  const sharingQuestions = ['分享会作答甲', '分享会作答乙', '分享会旧文字答案'].map((stem, index) => ({
    id: 'sq' + index, stem, type: 'interview', options: [], explanation: '隔离解析',
  }));
  const existingImage = previewOnly ? attachment(heicReceipt.name, 'sq0', converted, 'image/jpeg') : attachment('已有作答图.png', 'sq0');
  const sharingPaper = { id: 'isolated-sharing-paper', open_id: owner, question_ids: sharingQuestions.map(q => q.id),
    draft_answers: { sq0: { text: '', answer_image_ids: [existingImage.id], answer_images: [existingImage] }, sq2: '旧题纯文字' },
    progress_version: 0, submitted_at: '' };
  const sharingOperations = new Set();
  const sharing = { id: batchId, title: '隔离分享会作答', status: 'published', version: 1, total: 1,
    question_count: sharingQuestions.length, participants: [{ open_id: owner, name: person.name }], completed: 0 };

  function publicPaper() {
    return { ...ordinary, stats: { total: ordinary.questions.length, answered: ordinary.questions.filter(q => q.attempt).length } };
  }
  function images(ids, binding) {
    return (ids || []).map(id => {
      const found = added.get(id);
      assert.equal(found?.binding, binding, 'images stay bound to the selected question and paper');
      return found.image;
    });
  }
  async function api(route) {
    const req = route.request(), url = new URL(req.url()), p = url.pathname, method = req.method();
    const ok = data => route.fulfill({ json: { ok: true, data } });
    const fail = error => route.fulfill({ status: 503, json: { ok: false, error } });
    if (url.origin !== origin) return route.abort();
    if (p === '/assets/connection-guard.js') return route.fulfill({ contentType: 'text/javascript', body: '' });
    if (!p.startsWith('/api/')) return route.continue();
    if (p === '/api/health') return route.fulfill({ json: { ok: true, service: 'clipflow_backend', instance_id: 'answer-images-fixture' } });
    if (p === '/api/auth/status') return ok({ logged_in: true, user: { open_id: owner, name: person.name, role: 'member', level: 'L4', modules: ['learning'] }, scope_options: [{ value: 'A', label: 'A楼' }] });
    if (p === '/api/learning/bootstrap') return ok({ is_admin: false, can_answer: true, self_person: person, self_scope: 'A', scope: 'A',
      scopes: [{ value: 'A', label: 'A楼' }], settings: { enabled: true }, today: day, sync: { status: 'ready' } });
    if (p === '/api/usage/events') return ok({});
    if (p.startsWith('/api/workspace-layouts/') && method === 'GET') return ok({ revision: 0, value: null });
    if (p === '/api/learning/papers') return ok({ items: [publicPaper()], total: 1, page_size: 20, today: day, published: true });
    if (p === '/api/learning/papers/claim') return ok(publicPaper());
    if (p === '/api/learning/papers/' + ordinary.id) return ok(publicPaper());
    if (p === '/api/learning/papers/' + ordinary.id + '/start') return ok({ started_at: day + 'T09:00:00' });
    if (p.startsWith('/api/learning/attachments/') && added.has(p.split('/').at(-1))) {
      const { bytes, mimeType } = added.get(p.split('/').at(-1));
      return route.fulfill({ contentType: mimeType, body: bytes });
    }
    if (p === '/api/learning/answer-images' && method === 'POST') {
      const form = await new Response(req.postDataBuffer(), { headers: { 'content-type': req.headers()['content-type'] } }).formData();
      const name = form.get('files').name, qid = form.get('question_id'), paper = form.get('paper_id');
      assert.equal(form.getAll('files').length, 1);
      const original = Buffer.from(await form.get('files').arrayBuffer());
      assert.deepEqual(original, name === heicName ? heic : name === corruptName ? corrupt : png);
      if (paper) {
        assert.equal(paper, ordinary.id);
        assert.equal(form.get('batch_id'), null);
        assert.equal(form.get('person_id'), person.id);
        assert.equal(form.get('question_version'), 'v1');
      } else {
        assert.equal(form.get('batch_id'), batchId);
        assert.equal(form.get('person_id'), null);
      }
      uploads.push({ name, qid });
      if (name === corruptName) return route.fulfill({ status: 400, json: corruptReceipt });
      if (name === heicName) return ok({ attachments: [attachment(heicReceipt.name, qid, converted, 'image/jpeg')] });
      if (paper && name === '粘贴.png' && !failedUpload) {
        failedUpload = true;
        return fail('模拟图片上传中断');
      }
      return ok({ attachments: [attachment(name, qid)] });
    }
    if (p === '/api/learning/papers/' + ordinary.id + '/answer') {
      const body = req.postDataJSON();
      writes.push(body);
      assert.equal(body.person_id, person.id);
      assert.equal(body.answer_text, '');
      assert(body.self_rating);
      const question = ordinary.questions.find(q => q.id === body.question_id);
      assert.equal(question?.id, 'oq0');
      const answer_images = images(body.answer_image_ids, question.id);
      assert.deepEqual(answer_images.map(image => image.name), ['相册.png', heicReceipt.name, '粘贴.png']);
      if (!failedAnswer) { failedAnswer = true; return fail('模拟答题提交中断'); }
      question.attempt = { operation_id: body.operation_id, answer_text: '', answer_images, self_rating: body.self_rating, submitted_at: day + 'T09:01:00' };
      ordinary.version++;
      return ok(publicPaper());
    }
    if (p === '/api/learning/sharing') return ok({ items: [sharing], total: 1, page: 1 });
    if (p === '/api/learning/sharing/' + batchId) {
      if (rejectNextRead) { rejectNextRead = false; return fail('模拟保存后回读中断'); }
      return ok({ ...sharing, paper: sharingPaper, questions: sharingQuestions.map(q => ({
        ...q, ...(sharingPaper.submitted_at ? { selected: sharingPaper.draft_answers[q.id] } : {}),
      })) });
    }
    if (p === '/api/learning/sharing/' + batchId + '/answers') {
      const body = req.postDataJSON();
      writes.push(body);
      assert.deepEqual(Object.keys(body.answers), ['sq0', 'sq1', 'sq2']);
      assert.equal(body.answers.sq2, '旧题纯文字');
      assert.equal(body.answers.sq1.text, '', 'sharing allows image-only answers');
      if (!sharingOperations.has(body.operation_id)) {
        assert.equal(body.version, sharingPaper.progress_version);
        for (const [qid, answer] of Object.entries(body.answers)) {
          sharingPaper.draft_answers[qid] = typeof answer === 'string' ? answer : {
            ...answer, answer_images: images(answer.answer_image_ids, qid),
          };
        }
        sharingOperations.add(body.operation_id);
        sharingPaper.progress_version++;
        if (body.submit) sharingPaper.submitted_at = day + 'T09:10:00';
      }
      if (!failedSharingRead) { failedSharingRead = true; rejectNextRead = true; }
      return ok({ id: batchId, progress_version: sharingPaper.progress_version, submitted: !!sharingPaper.submitted_at });
    }
    if (method !== 'GET') { unexpected.push(method + ' ' + p); return fail('未预期的写操作'); }
    return ok({ items: [], records: [], options: [], links: {} });
  }
  return { api, uploads, writes, unexpected };
}

const pictureButton = (scope, name) => scope.getByRole('button', { name: '预览作答图片：' + name, exact: true });
const chooser = scope => scope.locator('input[type=file][aria-label="选择作答图片"]');
async function inputImage(scope, name, mimeType = 'image/png', buffer = png) {
  await chooser(scope).setInputFiles({ name, mimeType, buffer });
}
async function canvasPicture(page, mimeType) {
  const data = await page.evaluate(type => {
    const canvas = document.createElement('canvas');
    canvas.width = canvas.height = 24;
    const ctx = canvas.getContext('2d');
    ctx.fillStyle = '#12678c';
    ctx.fillRect(0, 0, 24, 24);
    return canvas.toDataURL(type);
  }, mimeType);
  assert(data.startsWith('data:' + mimeType + ';'));
  return Buffer.from(data.split(',')[1], 'base64');
}
async function transfer(target, name, kind) {
  await target.evaluate((element, { name, kind, bytes }) => {
    const data = new DataTransfer();
    data.items.add(new File([Uint8Array.from(bytes)], name, { type: 'image/png' }));
    if (kind === 'paste') {
      element.focus();
      element.dispatchEvent(new ClipboardEvent('paste', { clipboardData: data, bubbles: true, cancelable: true }));
    } else element.dispatchEvent(new DragEvent('drop', { dataTransfer: data, bubbles: true, cancelable: true }));
  }, { name, kind, bytes: [...png] });
}

async function ordinaryScenario(page, state, entry, embedded) {
  await page.goto(origin + entry);
  if (embedded) {
    await page.locator('.work-queue-drawer > summary').click();
    await page.locator('.wb-task-tile[data-source=learning]').click();
    await page.getByRole('button', { name: '办理 自主练习', exact: true }).click();
  }
  const scope = page.locator((embedded ? '.task-dialog[data-case=module] ' : '') + '.learning-page');
  const question = scope.locator('.question-body, .lp-question');
  const answer = question.locator('.learning-answer-images').first();
  const stem = question.locator('.stem, .lp-stem');
  await stem.filter({ hasText: '回路画图甲' }).waitFor();
  const accepted = (await chooser(answer).getAttribute('accept')).split(',');
  assert(['image/png', 'image/jpeg', 'image/webp', '.heic', '.heif'].every(type => accepted.includes(type)));
  assert.equal(state.uploads.length, 0);
  for (const [name, mimeType] of [['照片.jpg', 'image/jpeg'], ['照片.webp', 'image/webp']]) {
    await chooser(answer).setInputFiles({ name, mimeType, buffer: await canvasPicture(page, mimeType) });
    const image = pictureButton(answer, name).locator('img');
    await image.evaluate(element => element.decode());
    await answer.getByRole('button', { name: '移除作答图片：' + name }).click();
  }
  if (entry.startsWith(learningEntry)) {
    await page.context().grantPermissions(['clipboard-read', 'clipboard-write']);
    const buffer = [...await canvasPicture(page, 'image/png')];
    await page.evaluate(bytes => navigator.clipboard.write([
      new ClipboardItem({ 'image/png': new Blob([Uint8Array.from(bytes)], { type: 'image/png' }) }),
    ]), buffer);
    await answer.locator('textarea').focus();
    await page.keyboard.press('Control+V');
    await answer.locator('.answer-image-list img').waitFor();
    await answer.getByRole('button', { name: /移除作答图片/ }).click();
  }
  const [picker] = await Promise.all([
    page.waitForEvent('filechooser'),
    answer.getByRole('button', { name: '添加作答图片' }).click(),
  ]);
  assert(picker.isMultiple());
  await picker.setFiles({ name: '相册.png', mimeType: 'image/png', buffer: png });
  await inputImage(answer, heicName, 'image/heic', heic);
  const notPreviewable = answer.getByText('当前浏览器无法预览，上传后显示', { exact: true });
  await notPreviewable.waitFor();
  assert.equal(await pictureButton(answer, heicName).count(), 0);
  await inputImage(answer, corruptName, 'application/octet-stream', corrupt);
  await transfer(answer.locator('textarea'), '粘贴.png', 'paste');
  await transfer(answer, '拖放.png', 'drop');
  await pictureButton(answer, '拖放.png').click();
  const preview = answer.getByRole('dialog', { name: '作答图片预览' });
  await preview.waitFor();
  await preview.locator('img').evaluate(element => element.decode());
  await preview.getByRole('button', { name: '关闭作答图片预览' }).click();
  await answer.getByRole('button', { name: '移除作答图片：拖放.png' }).click();
  const next = page.getByRole('button', { name: '下一题', exact: true });
  const previous = page.getByRole('button', { name: '上一题', exact: true });
  await next.click();
  await stem.filter({ hasText: '回路画图乙' }).waitFor();
  assert.equal(await answer.locator('img').count(), 0);
  await inputImage(answer, '乙题.png');
  await next.click();
  await stem.filter({ hasText: '原有选择题' }).waitFor();
  assert.equal(await chooser(question).count(), 0);
  await previous.click();
  await pictureButton(answer, '乙题.png').waitFor();
  await previous.click();
  await pictureButton(answer, '相册.png').waitFor();
  await pictureButton(answer, '粘贴.png').waitFor();
  assert.equal(await pictureButton(answer, '乙题.png').count(), 0);
  if (entry.startsWith(learningEntry)) {
    for (const [width, height] of [[390, 844], [820, 1024], [1440, 1000]]) {
      await page.setViewportSize({ width, height });
      await answer.locator('.answer-image-list').evaluate(element => element.scrollIntoView({ block: 'center', behavior: 'instant' }));
      const dimensions = await page.evaluate(() => ({
        viewport: document.documentElement.clientWidth,
        page: document.documentElement.scrollWidth,
      }));
      assert(dimensions.page <= dimensions.viewport + 1, 'page stays within the viewport at ' + width);
      await page.screenshot({ path: path.join(out, 'picture-answer-' + width + '.png') });
    }
  }
  const rating = question.locator('#learning-select-2');
  if (await rating.count()) await rating.click();
  await page.getByText('部分掌握', { exact: true }).last().click();
  const submit = page.getByRole('button', { name: /提交并继续|确认作答|完成作答/ }).first();
  await submit.click();
  await scope.getByText(corruptReceipt.error, { exact: true }).waitFor();
  await answer.getByText('转换失败，请移除或换图', { exact: true }).waitFor();
  const stagedHeic = pictureButton(answer, heicReceipt.name);
  assert.deepEqual(await stagedHeic.locator('img').evaluate(async element => {
    await element.decode();
    return [element.naturalWidth, element.naturalHeight];
  }), [64, 96]);
  if (entry.startsWith(learningEntry)) {
    await answer.locator('.answer-image-list').scrollIntoViewIfNeeded();
    await page.screenshot({ path: path.join(out, 'converted-and-rejected.png') });
  }
  await pictureButton(answer, '相册.png').waitFor();
  await pictureButton(answer, '粘贴.png').waitFor();
  await answer.getByRole('button', { name: '移除作答图片：' + corruptName }).click();
  await submit.click();
  await scope.getByText('模拟图片上传中断', { exact: true }).waitFor();
  await pictureButton(answer, '粘贴.png').waitFor();
  await submit.click();
  await scope.getByText('模拟答题提交中断', { exact: true }).waitFor();
  await pictureButton(answer, '相册.png').waitFor();
  await submit.click();
  await stem.filter({ hasText: '回路画图乙' }).waitFor();
  await previous.click();
  const confirmedImages = answer.locator('img[src^="/api/learning/attachments/"]');
  await confirmedImages.first().waitFor();
  assert.equal(await confirmedImages.count(), 3);
  await confirmedImages.evaluateAll(images => Promise.all(images.map(image => image.decode())));
  assert.equal(await answer.getByRole('button', { name: '添加作答图片' }).count(), 0);
  assert.deepEqual(state.uploads.map(row => row.name), ['相册.png', heicName, corruptName, '粘贴.png', '粘贴.png']);
  assert.equal(state.writes.length, 2);
  assert.equal(state.writes[0].operation_id, state.writes[1].operation_id);
}

async function sharingScenario(page, state, entry) {
  await page.goto(origin + entry);
  const q = page.locator('.sharing-question');
  const first = q.filter({ hasText: '分享会作答甲' }), second = q.filter({ hasText: '分享会作答乙' });
  await pictureButton(first, '已有作答图.png').waitFor();
  assert.equal(await second.locator('img').count(), 0);
  await inputImage(first, heicName, 'image/heic', heic);
  await transfer(second.locator('textarea'), '乙题新增.png', 'paste');
  const save = page.getByRole('button', { name: '保存本页进度', exact: true });
  await save.click();
  await page.getByRole('alert').filter({ hasText: '模拟保存后回读中断' }).waitFor();
  await pictureButton(first, '已有作答图.png').waitFor();
  await pictureButton(first, heicReceipt.name).waitFor();
  await pictureButton(second, '乙题新增.png').waitFor();
  await save.click();
  await page.getByText('答题进度已保存，尚未提交整卷。', { exact: true }).waitFor();
  assert.equal(await first.locator('img[src^="/api/learning/attachments/"]').count(), 2);
  assert.equal(await second.locator('img[src^="/api/learning/attachments/"]').count(), 1);
  await page.reload();
  await pictureButton(first, '已有作答图.png').waitFor();
  await pictureButton(first, heicReceipt.name).waitFor();
  await pictureButton(second, '乙题新增.png').waitFor();
  await page.getByRole('button', { name: '提交全部答题' }).click();
  await page.getByText('已提交本批全部题目，可查看答案与解析。', { exact: true }).waitFor();
  assert.equal(await first.locator('img[src^="/api/learning/attachments/"]').count(), 2);
  assert.equal(await second.locator('img[src^="/api/learning/attachments/"]').count(), 1);
  await q.locator('img[src^="/api/learning/attachments/"]').evaluateAll(images => Promise.all(images.map(image => image.decode())));
  assert.equal(await pictureButton(first, '乙题新增.png').count(), 0);
  assert.equal(await page.getByRole('button', { name: '添加作答图片' }).count(), 0);
  assert.deepEqual(state.uploads.map(row => row.qid), ['sq0', 'sq1']);
  assert.equal(state.writes[0].operation_id, state.writes[1].operation_id);
}

if (previewOnly) {
  console.log(origin + learningEntry + '&tab=sharing&batch_id=' + batchId);
} else {
const browser = await chromium.launch({ headless: true });
const report = [];
const cases = [
  ['ordinary-v1', '/learning?frontend=legacy&paper_id=isolated-paper', ordinaryScenario],
  ['ordinary-v2', learningEntry + '&paper_id=isolated-paper', ordinaryScenario],
  ['ordinary-workbench', v2Entry + '?view=home&scope=A', ordinaryScenario, true],
  ['sharing-v1', '/learning?frontend=legacy&tab=sharing&batch_id=' + batchId, sharingScenario],
  ['sharing-v2', learningEntry + '&tab=sharing&batch_id=' + batchId, sharingScenario],
];
try {
  for (const [name, entry, scenario, embedded] of cases) {
    if (process.argv[2] && !name.includes(process.argv[2])) continue;
    const state = fixture(), errors = [];
    const context = await browser.newContext({ viewport: { width: 1440, height: 1000 }, serviceWorkers: 'block' });
    await context.route('**/*', route => state.api(route).catch(error => {
      errors.push(error.message);
      return route.abort();
    }));
    const page = await context.newPage();
    page.setDefaultTimeout(10_000);
    page.on('pageerror', error => errors.push(error.message));
    try {
      await scenario(page, state, entry, embedded);
      assert.deepEqual(errors, []);
      assert.deepEqual(state.unexpected, []);
      report.push({ name, status: 'passed', uploads: state.uploads.length, writes: state.writes.length });
      console.log('PASS', name);
    } catch (error) {
      await page.screenshot({ path: path.join(out, name + '-failure.png') }).catch(() => {});
      const body = await page.locator('body').innerText({ timeout: 1000 }).catch(() => '');
      report.push({ name, status: 'failed', error: error.stack, errors, body: body.slice(-2500) });
      console.error('FAIL', name, error.message);
    } finally { await context.close(); }
  }
  await writeFile(path.join(out, 'answer-images-browser' + (process.argv[2] ? '-' + process.argv[2] : '') + '.json'), JSON.stringify(report, null, 2));
  assert(report.length && report.every(row => row.status === 'passed'), 'all selected isolated cases passed');
} finally {
  await browser.close();
  await new Promise(resolve => server.close(resolve));
}
}
