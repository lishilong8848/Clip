import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import ts from 'typescript';

const file = new URL('../src/workspace-v2/workbench/useWorkbenchReads.ts', import.meta.url);
const source = fs.readFileSync(file, 'utf8');
const ast = ts.createSourceFile(file.pathname, source, ts.ScriptTarget.Latest, true);
const fn = ast.statements.find(node => ts.isFunctionDeclaration(node) && node.name?.text === 'readTaskSource');
const limit = ast.statements.find(node => ts.isVariableStatement(node)
  && node.declarationList.declarations[0].name.getText(ast) === 'TASK_SOURCE_LIMIT');
const fixture = {
  identity: 1,
  releases: new Map(),
  started: [],
  setTimeout, clearTimeout, DOMException, JSON_REQUEST_TIMEOUT_MS: 10_000,
};
fixture.readIdentityVersion = () => fixture.identity;
fixture.requestSourceJson = (path, { signal }) => new Promise((resolve, reject) => {
  fixture.started.push(path);
  signal.addEventListener('abort', () => reject(signal.reason), { once: true });
  fixture.releases.set(path, (data, error) => error ? reject(error) : resolve(data));
});
const read = vm.runInNewContext(ts.transpile(
  'let runningSources = 0; const queuedSources = [];\n' + limit.getText(ast) + '\n' + fn.getText(ast) + '\nreadTaskSource;',
  { target: ts.ScriptTarget.ES2022 }), fixture);
const issued = ['A','B','C','D','E','H'];
const pending = issued.map(path => read(path, new AbortController().signal));
const waiting = new AbortController();
const cancelled = assert.rejects(read('cancelled-scope', waiting.signal), { name: 'AbortError' });
assert.deepEqual(fixture.started, issued);
waiting.abort();
await cancelled;
const stale = assert.rejects(read('old-login', new AbortController().signal), { name: 'AbortError' });
const inFlight = pending.map(promise => assert.rejects(promise, { name:'AbortError' }));
fixture.identity++;
const fresh = read('new-login', new AbortController().signal);
for (const path of fixture.started.slice()) fixture.releases.get(path)({ path });
await stale;
assert.deepEqual(fixture.started, [...issued,'new-login']);
fixture.releases.get('new-login')({ path: 'new-login' });
await Promise.all(inFlight);
assert.equal((await fresh).path, 'new-login');

const failure = assert.rejects(read('failed-source', new AbortController().signal), { message: 'fixture 503' });
fixture.releases.get('failed-source')(undefined, new Error('fixture 503'));
await failure;
const active = new AbortController();
const interrupted = assert.rejects(read('interrupted-source', active.signal), { name: 'AbortError' });
active.abort();
await interrupted;
const retried = read('retried-source', new AbortController().signal);
fixture.releases.get('retried-source')({ path: 'retried-source' });
assert.equal((await retried).path, 'retried-source');
console.log('PASS: six slots, queued and active cancellation, stale login and recovered slot.');
