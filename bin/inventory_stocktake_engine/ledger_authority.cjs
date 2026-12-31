'use strict';

const fs = require('node:fs');
const { createHash, randomUUID } = require('node:crypto');
const { homedir, hostname } = require('node:os');
const { dirname, join, resolve, relative, isAbsolute, sep } = require('node:path');
const { pauseInheritedResult } = require('./closed_history.cjs');

const hash = bytes => createHash('sha256').update(bytes).digest('hex');
const canonical = path => process.platform === 'win32' ? path.toLowerCase() : path;
const validHash = value => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);
const fail = () => { throw new Error('Stocktake ledger differs from the local acceptance checkpoint'); };
const FROZEN_HISTORY_SHA256 = 'c39c505cfa681c8cf712468913038a10ece1268671c46d72b846ff91f11401d6';
function inside(parent, child) {
  const rel = relative(parent, child);
  return !isAbsolute(rel) && rel !== '..' && !rel.startsWith('..' + sep);
}

function boundJobs(state, kind, jobs) {
  return jobs.every(job => {
    if (!['queued','running'].includes(job.status) && !(kind === 'generation' && job.retryAt)) return true;
    const owner = state.lighthouseAdmissions?.[kind + ':' + job.id];
    const buildings = kind === 'bulk' ? [job.building] : job.buildings.map(b => b.building);
    if (!owner || !validHash(owner.grantSha256) || owner.kind !== kind || owner.month !== job.month ||
        JSON.stringify(owner.buildings) !== JSON.stringify(buildings)) return false;
    if (kind === 'bulk') return owner.source === 'account' && !!owner.accountId &&
      owner.accountId === job.principal?.accountId && owner.mutationId === job.id &&
      owner.authorizationVersion === (job.principal.authorizationVersion ?? null) &&
      owner.expectedVersion === (job.request?.expectedVersion ?? null);
    return owner.source === 'scheduler' || (owner.source === 'account' && !!owner.accountId);
  });
}

function writeAtomic(file, content) {
  const tmp = file + '.' + randomUUID() + '.tmp';
  const fd = fs.openSync(tmp, 'wx', 0o600);
  try {
    try { fs.writeFileSync(fd, content); fs.fsyncSync(fd); }
    finally { fs.closeSync(fd); }
    fs.renameSync(tmp, file);
  } finally { fs.rmSync(tmp, { force: true }); }
}

function writeHead(file, head) {
  writeAtomic(file, JSON.stringify(head));
}

function prepareFrozenHistory(state) {
  // Retain historical results and delivered receipts. Jobs with no Lighthouse
  // admission must never resume sending notices or writing Feishu.
  for (const job of state.generationJobs) {
    if (!['queued', 'running'].includes(job.status) && !job.retryAt) continue;
    Object.assign(job, { status:'error', retryAt:null, owner:null });
  }
  for (const job of state.bulkJobs || []) {
    if (!['queued', 'running'].includes(job.status)) continue;
    Object.assign(job, { status:'error', owner:null, error:'原平台未完成，由灯塔重新发起' });
  }
  for (const sheet of state.sheets) {
    sheet.lines = sheet.lines.map(pauseInheritedResult);
    if (sheet.review) sheet.review.lines = sheet.review.lines.map(pauseInheritedResult);
  }
  for (const batch of state.reminderBatches || []) {
    for (const receipt of batch.deliveries) {
      if (!receipt.messageId) Object.assign(receipt, { owner:null, needsReview:true });
    }
  }
  delete state.resultCreation;
  delete state.resultSyncOwner;
  return state;
}

// The checkpoint is local installation state, not a claim imported with a ledger.
// Call only after the exclusive writer fence is acquired. Readonly mounts never call this.
function openLedgerAuthority(options, maxLedgerBytes = 32 * 1024 * 1024) {
  const ledger = options.store;
  const stateRoot = options.mode === 'fixture' ? dirname(ledger)
    : process.platform === 'win32' ? process.env.LOCALAPPDATA
    : process.env.XDG_STATE_HOME || join(homedir(), '.local', 'state');
  if (!stateRoot) return null;
  const root = resolve(stateRoot, 'ClipFlow', 'stocktake-local-authority');
  if (options.mode === 'active' && (inside(dirname(ledger), root) || inside(root, ledger))) return null;
  const locator = hash(canonical(ledger));
  const file = join(root, locator + '.json');
  const identity = hash(JSON.stringify([canonical(fs.realpathSync.native(__dirname)), canonical(ledger),
    hostname(), options.mode, options.mode === 'active' ? process.env.FEISHU_APP_ID : 'fixture']));
  const exists = fs.existsSync(ledger);
  if (exists && fs.statSync(ledger).size > maxLedgerBytes) return null;
  const bytes = exists ? fs.readFileSync(ledger) : null;
  const current = bytes ? hash(bytes) : null;
  const handoff = options.mode === 'active' && options.supervised && current === FROZEN_HISTORY_SHA256;
  let head;
  function reconcile(current) {
    if (current !== head.committed && !(head.pending !== null && current === head.pending)) return false;
    if (head.pending !== null) {
      const settled = {...head, committed:current, pending:null};
      writeHead(file, settled);
      head = settled;
    }
    return true;
  }
  if (!fs.existsSync(file)) {
    if (exists && !handoff) return null;
    fs.mkdirSync(root, {recursive:true, mode:0o700});
    head = { version:1, identity, committed:current, pending:null };
    if (canonical(fs.realpathSync.native(root)) !== canonical(root)) return null;
    writeHead(file, head);
  } else {
    try {
      const info = fs.lstatSync(file);
      if (!info.isFile() || info.nlink !== 1 || info.size > 1024 ||
          canonical(fs.realpathSync.native(file)) !== canonical(file)) return null;
      head = JSON.parse(fs.readFileSync(file, 'utf8'));
      if (head?.version !== 1 || head.identity !== identity ||
          ![head.committed, head.pending].every(x => x === null || validHash(x))) return null;
    } catch { return null; }
    if (!reconcile(current)) return null;
    if (bytes && !handoff) {
      const state = JSON.parse(bytes.toString('utf8'));
      if (!boundJobs(state,'generation',state.generationJobs || []) || !boundJobs(state,'bulk',state.bulkJobs || [])) return null;
    }
  }
  if (handoff) {
    const archive = join(dirname(ledger), 'inventory-stocktake-frozen-reference.json');
    if (!fs.existsSync(archive)) writeAtomic(archive, bytes);
    if (hash(fs.readFileSync(archive)) !== current) return null;
    const state = prepareFrozenHistory(JSON.parse(bytes.toString('utf8')));
    const converted = hash(JSON.stringify(state));
    writeHead(file, {...head, pending:converted});
    const mode = fs.statSync(ledger).mode;
    if ((mode & 0o200) === 0) fs.chmodSync(ledger, mode | 0o200);
    writeHead(ledger, state);
    head = {...head, committed:converted, pending:null};
    writeHead(file, head);
  }

  let accepting;
  function bind(service, kind, scopeOf, identityKey) {
    const request = service.request.bind(service);
    service.request = (input, principal, actor) => {
      const system = kind === 'generation' && options.auto && actor === 'stocktake-scheduler' &&
        !principal.accountId && principal.role === 'admin';
      if (!system && !principal.accountId) throw new Error('Stocktake acceptance needs a trusted account');
      const prior = accepting;
      accepting = { kind, source:system ? 'scheduler' : 'account', accountId:system ? null : principal.accountId,
        authorizationVersion:principal.authorizationVersion ?? null, grantSha256:hash(identityKey(principal)),
        buildings:scopeOf(principal), month:input?.month, mutationId:input?.clientMutationId,
        expectedVersion:input?.expectedVersion ?? null };
      try { return request(input, principal, actor); }
      finally { accepting = prior; }
    };
  }
  function guard(store) {
    const update = store.update.bind(store);
    const authorize = (action, state) => {
      const generations = state.generationJobs.length, bulks = state.bulkJobs?.length || 0;
      const value = action(state);
      if (value === undefined || typeof value?.then === 'function') throw new Error('Invalid stocktake transaction');
      for (const [kind, jobs] of [['generation', state.generationJobs.slice(generations)],
        ['bulk', (state.bulkJobs || []).slice(bulks)]]) {
        for (const job of jobs) {
          const buildings = kind === 'bulk' ? [job.building] : job.buildings.map(entry => entry.building);
          if (accepting?.kind !== kind || accepting.month !== job.month ||
              !buildings.every(b => accepting.buildings.includes(b)) ||
              (kind === 'bulk' && (job.id !== accepting.mutationId || job.principal?.accountId !== accepting.accountId))) fail();
          (state.lighthouseAdmissions ??= {})[kind + ':' + job.id] = {...accepting, buildings};
        }
      }
      return value;
    };
    const stage = bytes => {
      const staged = {...head, pending:hash(bytes)};
      writeHead(file, staged);
      head = staged;
    };
    const committed = () => {
      const next = {...head, committed:head.pending, pending:null};
      writeHead(file, next);
      head = next;
    };
    if (typeof store.updateWithCheckpoint === 'function') {
      store.update = action => store.updateWithCheckpoint(state => authorize(action, state), {
        verify: original => { if (!reconcile(original === null ? null : hash(original))) fail(); },
        stage,
        committed,
      });
      return;
    }
    store.update = action => {
      const result = update(state => {
        if (!reconcile(fs.existsSync(ledger) ? hash(JSON.stringify(state)) : null)) fail();
        const value = authorize(action, state);
        stage(JSON.stringify(state));
        return value;
      });
      // A lost acknowledgement or interrupted rename is resolved from actual bytes on restart.
      committed();
      return result;
    };
  }
  return { bind, guard };
}
module.exports = { openLedgerAuthority };
