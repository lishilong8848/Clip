import assert from 'node:assert/strict';
import { moduleReceipt } from '../src/api/workbenchModuleReceipts.ts';

// 回执只认服务端确认完成的写；每个正例后跟同路由的草稿/未完成反例。

const q = (search = '') => new URLSearchParams(search);
const OP = '0f3c1a9e-6c55-4c1e-9f2a-8a1d2b3c4d5e';

// 机柜：新增 POST / 编辑 PATCH / 改功率 PATCH，完成态由 GET writes/{operation_id} 轮询确认
{
  const done = { operation_id: OP, scope: 'A', old_scope: 'B', status: 'completed', completed_at: 1 };
  const expected = { sources: ['cabinet'], scopes: ['A', 'B'], key: `cabinet-write:${OP}` };
  assert.deepEqual(moduleReceipt('/api/cabinet-power/operations', 'POST', done, {}, q('defer=1')), expected);
  assert.deepEqual(moduleReceipt(`/api/cabinet-power/operations/${OP}`, 'PATCH', done, {}, q('defer=1')), expected);
  assert.deepEqual(moduleReceipt(`/api/cabinet-power/writes/${OP}`, 'GET', done, {}, q()), expected);
  assert.deepEqual(moduleReceipt('/api/cabinet-power/rack-power', 'PATCH', done, {}, q('defer=1')), expected);
  for (const status of ['queued', 'writing', 'pending', 'intent', 'readback', 'local_pending', 'conflict'])
    for (const [path, method] of [['/api/cabinet-power/operations', 'POST'], [`/api/cabinet-power/writes/${OP}`, 'GET'], ['/api/cabinet-power/rack-power', 'PATCH']])
      assert.equal(moduleReceipt(path, method, { ...done, status }, {}, q()), undefined, `${method} ${path} ${status}`);
  // 跨楼未收尾时 write_status 已降级为 pending，不会出现 completed
  assert.equal(moduleReceipt(`/api/cabinet-power/writes/${OP}`, 'GET', { ...done, completed_at: undefined }, {}, q()), undefined);
  // 只轮询写入绑定的 operation_id，楼栋取自回执本身
  assert.equal(moduleReceipt('/api/cabinet-power/writes/other-id', 'GET', done, {}, q()), undefined);
  assert.equal(moduleReceipt(`/api/cabinet-power/writes/${OP}`, 'GET', {...done, operation_id:'another-write'}, {}, q()), undefined);
  assert.deepEqual(moduleReceipt(`/api/cabinet-power/writes/${OP}`, 'GET', {...done,scope:'110'}, {}, q()).scopes,['110','B']);
  // GET 白名单只到 writes/{operation_id}
  assert.equal(moduleReceipt('/api/cabinet-power/writes', 'GET', { items: [done] }, {}, q()), undefined);
  assert.equal(moduleReceipt(`/api/cabinet-power/writes/${OP}`, 'PUT', done, {}, q()), undefined);
  assert.equal(moduleReceipt('/api/cabinet-power/operations/r1/evidence/i1', 'GET', done, {}, q()), undefined);
  assert.equal(moduleReceipt('/api/cabinet-power/batches/b1/confirm', 'POST', { batch_id: 'b1', status: 'running' }, { all: true }, q()), undefined);
}

// 水耗：records 新增/修改（回执无 scope，取请求范围；必须有 operation_id）
{
  const done = { saved: true, created: false, record_id: 'rec1', remote_written: true, warnings: [] };
  const expected = { sources: ['water'], scopes: ['C'], key: `water-op:${OP}` };
  assert.deepEqual(moduleReceipt('/api/capacity/water/records/rec1', 'PATCH', done, { scope: 'C', operation_id: OP }, q()), expected);
  assert.deepEqual(moduleReceipt('/api/capacity/water/records', 'POST', { ...done, created: true }, { operation_id: OP, scope: 'c' }, q()), expected);
  assert.deepEqual(moduleReceipt('/api/capacity/water/records', 'POST', { ...done, created: true }, { operation_id: OP }, q('scope=110')), { ...expected, scopes: ['110'] });
  // 无 operation_id 不生成回执，避免同一 record_id 的第二次编辑被去重吞掉
  assert.equal(moduleReceipt('/api/capacity/water/records/rec1', 'PATCH', done, { scope: 'C' }, q()), undefined);
  assert.equal(moduleReceipt('/api/capacity/water/records/rec1', 'PATCH', done, { scope: 'C', operation_id: '' }, q()), undefined);
  // 同一记录两次不同操作都各自生效
  const first = moduleReceipt('/api/capacity/water/records/rec1', 'PATCH', done, { scope: 'C', operation_id: OP }, q());
  const second = moduleReceipt('/api/capacity/water/records/rec1', 'PATCH', done, { scope: 'C', operation_id: `${OP}-two` }, q());
  assert.notEqual(first.key, second.key);
  assert.equal(moduleReceipt('/api/capacity/water/records/rec1', 'PATCH', { ...done, remote_written: false }, { scope: 'C', operation_id: OP }, q()), undefined);
  assert.equal(moduleReceipt('/api/capacity/water/records/rec1', 'PATCH', { saved: true, record_id: 'rec1' }, { scope: 'C', operation_id: OP }, q()), undefined);
  assert.equal(moduleReceipt('/api/capacity/water/records/rec2', 'PATCH', done, { scope: 'C', operation_id: OP }, q()), undefined);
  assert.equal(moduleReceipt('/api/capacity/water/records', 'POST', { ...done, created: true, operation_id: OP }, {}, q()), undefined);
  assert.equal(moduleReceipt('/api/capacity/water/uploads', 'POST', { upload_id: 'u1' }, {}, q()), undefined);
  assert.equal(moduleReceipt('/api/capacity/water/refresh', 'POST', { started: true }, {}, q()), undefined);
}

// 重保：只有“保存并生成检查图片”后的 submitted 才算完成
{
  const done = { response_id: 'resp1', task_id: 't1', scope: 'D', status: 'submitted', version: 4 };
  assert.deepEqual(moduleReceipt('/api/critical-guard/responses/resp1', 'PUT', done, { scope: 'D', operation_id: OP, generate_image: true }, q()),
    { sources: ['critical_guard'], scopes: ['D'], key: `guard-response:${OP}` });
  assert.equal(moduleReceipt('/api/critical-guard/responses/resp1', 'PUT', { ...done, status: 'draft' }, { scope: 'D', operation_id: OP }, q()), undefined);
  assert.equal(moduleReceipt('/api/critical-guard/responses/resp2', 'PUT', done, { scope: 'D' }, q()), undefined);
  assert.equal(moduleReceipt('/api/critical-guard/tasks', 'POST', { task_id: 't1' }, { operation_id: OP }, q()), undefined);
  assert.equal(moduleReceipt('/api/critical-guard/source-files', 'POST', { file_id: 'f1' }, {}, q()), undefined);
}

// 班前检查：提交完成（含重复提交 already_completed），楼栋取自 task_id
{
  assert.deepEqual(moduleReceipt('/api/pre-shift-checks/submit', 'POST', { completed: true, already_completed: true }, { task_id: '2026-12-02:B:白' }, q()),
    { sources: ['pre_shift'], scopes: ['B'], key: 'pre-shift:2026-12-02:B:白' });
  assert.equal(moduleReceipt('/api/pre-shift-checks/submit', 'POST', { completed: false }, { task_id: '2026-12-02:B:白' }, q()), undefined);
  assert.equal(moduleReceipt('/api/pre-shift-checks/submit', 'POST', { completed: true }, {}, q()), undefined);
  assert.equal(moduleReceipt('/api/pre-shift-checks/tasks/2026-12-02:B:白', 'PUT', { task_id: 'x' }, {}, q()), undefined);
  assert.equal(moduleReceipt('/api/pre-shift-checks/definition', 'PUT', { version: 2 }, { scope: 'B' }, q()), undefined);
}

// 专项排查：submit/approve 后回读该事项的新状态
{
  const reply = status => ({
    id: 'r1', people: [
      { id: 'p1', scope: 'A', version: 5, items: [{ id: 'i1', status: 'approved' }] },
      { id: 'p2', scope: 'C', version: 2, items: [{ id: 'i2', status }] },
    ],
  });
  const expected = { sources: ['risk_inspection'], scopes: ['C'], key: 'risk-item:r1:p2:i2:2' };
  assert.deepEqual(moduleReceipt('/api/risk-inspections/r1/people/p2/actions', 'POST', reply('submitted'), { action: 'submit', item_id: 'i2' }, q()), expected);
  assert.deepEqual(moduleReceipt('/api/risk-inspections/r1/people/p2/actions', 'POST', reply('approved'), { action: 'approve', item_id: 'i2' }, q()), expected);
  assert.equal(moduleReceipt('/api/risk-inspections/r1/people/p2/actions', 'POST', reply('pending'), { action: 'submit', item_id: 'i2' }, q()), undefined);
  assert.equal(moduleReceipt('/api/risk-inspections/r1/people/p2/actions', 'POST', reply('pending'), { action: 'save', item_id: 'i2', values: {} }, q()), undefined);
  assert.deepEqual(moduleReceipt('/api/risk-inspections/r1/people/p2/actions', 'POST', reply('returned'), { action: 'return', item_id: 'i2' }, q()), expected);
  assert.equal(moduleReceipt('/api/risk-inspections/r1/people/p2/actions', 'POST', reply('approved'), { action: 'return', item_id: 'i2' }, q()), undefined);
  assert.deepEqual(moduleReceipt('/api/risk-inspections/r1/people/p2/actions', 'POST', reply('revoked'), { action: 'revoke_item', item_id: 'i2' }, q()), expected);
  assert.equal(moduleReceipt('/api/risk-inspections/r1/people/p2/actions', 'POST', reply('revoked'), { action: 'revoke_item', item_id: 'i1' }, q()), undefined);
  for (const path of ['/api/risk-inspections/r1/claim', '/api/risk-inspections/r1/reviewer'])
    assert.equal(moduleReceipt(path, 'POST', reply('pending'), { scope: 'C' }, q()), undefined);
}

// 日常巡检：finish 不产生可验证的归档完成回执
{
  // finish 成功后返回 archive_revision 视图，success 时 active 为 null；active.pending 只是归档开始标记
  assert.equal(moduleReceipt('/api/daily-inspection/finish', 'POST',
    { view_scope: 'A', active: null, archive_revision: 'abc123', completed_rounds: 1 }, { id: 'round1', review_version: 3 }, q('view_scope=A')), undefined);
  assert.equal(moduleReceipt('/api/daily-inspection/finish', 'POST',
    { active: { id: 'round1', pending: true, duty: { scope: 'A' } } }, { id: 'round1' }, q('view_scope=A')), undefined);
  assert.equal(moduleReceipt('/api/daily-inspection/finish', 'POST',
    { active: { id: 'round1', pending: false, duty: { scope: 'A' } } }, { id: 'round1' }, q('view_scope=A')), undefined);
  assert.equal(moduleReceipt('/api/daily-inspection/draft', 'POST', { active: { id: 'round1', pending: true } }, { id: 'round1' }, q()), undefined);
}

// 学练：题单整份完成
{
  const done = { id: 'paper1', scope: 'E', status: 'completed', completed_at: '2026-12-02T08:00:00+08:00', version: 9 };
  assert.deepEqual(moduleReceipt('/api/learning/papers/paper1/answer', 'POST', done, { operation_id: OP }, q()),
    { sources: ['learning'], scopes: ['E'], key: `learning-answer:${OP}` });
  assert.equal(moduleReceipt('/api/learning/papers/paper1/answer', 'POST', { ...done, status: 'pending', completed_at: '' }, { operation_id: OP }, q()), undefined);
  assert.equal(moduleReceipt('/api/learning/papers/paper1/answer', 'POST', { ...done, completed_at: '' }, { operation_id: OP }, q()), undefined);
  for (const path of ['/api/learning/papers/paper1/start', '/api/learning/papers/paper1/reveal', '/api/learning/papers/paper1/notes'])
    assert.equal(moduleReceipt(path, 'POST', done, {}, q()), undefined);
}

// 演练：生成/同步是后台任务，只有轮询 execution 到 synced 且已归档飞书才算交付
{
  const synced = { drill_id: 'd1', scope: 'A', status: 'synced', version: 7, remote_record_id: 'recD1', generated_version: 5 };
  const expected = { sources: ['drills'], scopes: ['A'], key: 'drill-synced:d1:A:7' };
  assert.deepEqual(moduleReceipt('/api/drills/d1/execution', 'GET', { execution: synced }, {}, q('scope=A')), expected);
  for (const status of ['draft', 'ready', 'queued', 'generating', 'syncing', 'sync_pending', 'error'])
    assert.equal(moduleReceipt('/api/drills/d1/execution', 'GET', { execution: { ...synced, status } }, {}, q('scope=A')), undefined, status);
  assert.equal(moduleReceipt('/api/drills/d1/execution', 'GET', { execution: { ...synced, remote_record_id: '' } }, {}, q('scope=A')), undefined);
  assert.deepEqual(moduleReceipt('/api/drills/d1/execution', 'GET', { execution: synced }, {}, q()), expected);
  assert.equal(moduleReceipt('/api/drills/d1/execution', 'GET', { execution: synced }, {}, q('scope=B')), undefined);
  assert.equal(moduleReceipt('/api/drills/d1/generate', 'POST', { queued: true, execution: { ...synced, status: 'queued' } }, {}, q('scope=A')), undefined);
  assert.equal(moduleReceipt('/api/drills/d1/retry-sync', 'POST', { queued: true, execution: synced }, {}, q('scope=A')), undefined);
  assert.equal(moduleReceipt('/api/drills/d1/execution', 'PUT', { execution: synced }, {}, q('scope=A')), undefined);
  assert.equal(moduleReceipt('/api/drills/d2/execution', 'GET', { execution: synced }, {}, q('scope=A')), undefined);
}

// 范围：后端支持的 A-E,H,110,ALL,CAMPUS，多个范围分别保留
{
  const guard = { response_id: 'resp1', status: 'submitted', scope: '110', version: 1 };
  assert.deepEqual(moduleReceipt('/api/critical-guard/responses/resp1', 'PUT', guard, { scope: 'H', operation_id: OP }, q()).scopes, ['110', 'H']);
  assert.deepEqual(moduleReceipt('/api/critical-guard/responses/resp1', 'PUT', guard, { scope: 'CAMPUS' }, q()).scopes, ['110', 'CAMPUS']);
  assert.deepEqual(moduleReceipt('/api/critical-guard/responses/resp1', 'PUT', guard, { scope: 'ALL' }, q()).scopes, ['110', 'ALL']);
  // 非后端范围被丢弃
  assert.deepEqual(moduleReceipt('/api/critical-guard/responses/resp1', 'PUT', { ...guard, scope: 'Z' }, { scope: 'F' }, q()).scopes, []);
}

// 其它模块、读请求、非 API 路径一律不认
{
  const echo = { operation_id: OP, status: 'completed', completed_at: 1, saved: true, remote_written: true, completed: true };
  assert.equal(moduleReceipt('/api/notices', 'POST', { record_id: 'n1', remote_written: true }, {}, q()), undefined);
  assert.equal(moduleReceipt('/api/repair-management/records', 'POST', { record_id: 'x', remote_written: true }, {}, q()), undefined);
  assert.equal(moduleReceipt('/api/unknown/module/thing', 'POST', echo, {}, q()), undefined);
  assert.equal(moduleReceipt('/api/cabinet-power/overview', 'GET', echo, {}, q()), undefined);
  assert.equal(moduleReceipt('/api/daily-inspection', 'GET', echo, {}, q()), undefined);
  assert.equal(moduleReceipt('not-a-path', 'POST', echo, {}, q()), undefined);
  assert.equal(moduleReceipt('/api/critical-guard/responses/resp1', 'PUT', null, {}, q()), undefined);
}

console.log('[ModuleReceiptsCheck] OK');
