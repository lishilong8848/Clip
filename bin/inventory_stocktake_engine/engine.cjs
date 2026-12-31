'use strict';

const { createHash, timingSafeEqual } = require('node:crypto');
const { existsSync, lstatSync, mkdirSync, readFileSync, realpathSync } = require('node:fs');
const { createRequire } = require('node:module');
const { basename, dirname, isAbsolute, join, resolve } = require('node:path');
const { createServer } = require('node:http');
const { createServer: createFence } = require('node:net');
const { openLedgerAuthority } = require('./ledger_authority.cjs');
const { applyClosedHistory, closedHistoryMonth } = require('./closed_history.cjs');

const runtime = resolve(process.env.STOCKTAKE_ENGINE_RUNTIME || join(__dirname, 'runtime'));
const imported = createRequire(join(runtime, 'runtime-entry.cjs'));
const moduleOf = (name) => imported('./dist/server/modules/inventory-management/' + name + '.js');
const requireShared = (name) => imported('./dist/shared/' + name + '.js');

function required(ok, message) {
  if (!ok) throw new Error(message);
}

function sameSecret(value, expected) {
  const actual = Buffer.from(String(value || ''), 'utf8');
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

function hasExplicitStaffSource(env, parseSource) {
  const prefixes = ['FEISHU_ACTIVE_EMPLOYEE_', 'FEISHU_PERSONNEL_MOVEMENT_', 'FEISHU_ORG_', 'FEISHU_ORGANIZATION_'];
  const configured = suffix => prefixes.map(prefix => String(env[prefix + suffix] || '').trim()).find(Boolean);
  const source = parseSource(configured('SOURCE_URL') || '');
  const table = configured('TABLE_ID') || source.tableId || '';
  return /^tbl[A-Za-z0-9_-]+$/.test(table) &&
    Boolean(configured('APP_TOKEN') || configured('WIKI_TOKEN') || source.appToken || source.wikiToken);
}

function settings() {
  const env = process.env;
  const mode = env.STOCKTAKE_ENGINE_MODE || 'readonly';
  const store = env.STOCKTAKE_ENGINE_STORE;
  const key = env.STOCKTAKE_ENGINE_KEY;
  const port = Number(env.STOCKTAKE_ENGINE_PORT || 0);
  required(['fixture', 'readonly', 'active'].includes(mode), 'Unknown stocktake engine mode');
  required(typeof store === 'string' && isAbsolute(store), 'The engine needs an absolute stocktake ledger path');
  required(typeof key === 'string' && /^[a-f0-9]{64}$/i.test(key), 'The engine needs a process-local 32-byte key');
  required(Number.isInteger(port) && port >= 0 && port <= 65535 && port !== 3001, 'Invalid dedicated stocktake port');
  const enabled = (name) => env[name] === 'true';
  const options = { mode, store, port, secret: Buffer.from('Bearer ' + key),
    stopping: false, supervised: env.STOCKTAKE_ENGINE_SUPERVISED === '1',
    readLive: enabled('STOCKTAKE_ENGINE_FEISHU_READ'),
    auto: enabled('STOCKTAKE_ENGINE_AUTO_GENERATE'),
    sync: enabled('STOCKTAKE_ENGINE_RESULT_SYNC'),
    reminders: enabled('STOCKTAKE_ENGINE_REMINDERS') };
  required(!options.readLive || mode !== 'fixture', 'Fixture mode cannot use Feishu');
  required(!(options.auto || options.sync || options.reminders) || (mode === 'active' && options.readLive),
           'Automation requires active mode and explicit Feishu authorization');
  required(mode !== 'active' || options.readLive, 'Active mode requires explicit Feishu reads');
  if (options.readLive) {
    required(options.supervised && env.LIGHTHOUSE_QT_FEISHU_APP_ID?.trim() && env.LIGHTHOUSE_QT_FEISHU_APP_SECRET?.trim(),
      '盘点需要灯塔主程序提供当前飞书应用，请检查灯塔 Qt 飞书鉴权');
    // The shared inventory adapters read these generic names. Only the host supplies their values.
    env.FEISHU_APP_ID = env.LIGHTHOUSE_QT_FEISHU_APP_ID;
    env.FEISHU_APP_SECRET = env.LIGHTHOUSE_QT_FEISHU_APP_SECRET;
    delete env.LIGHTHOUSE_QT_FEISHU_APP_ID;
    delete env.LIGHTHOUSE_QT_FEISHU_APP_SECRET;
    required(env.FEISHU_WAREHOUSE_INVENTORY_TABLE_ID && env.FEISHU_WAREHOUSE_INBOUND_TABLE_ID &&
      env.FEISHU_WAREHOUSE_OUTBOUND_TABLE_ID &&
      (env.FEISHU_WAREHOUSE_APP_TOKEN || env.FEISHU_WAREHOUSE_SOURCE_URL),
      '盘点库存、入库或出库的多维表绑定不完整');
  }
  if (options.sync)
    required(env.FEISHU_STOCKTAKE_RESULTS_BASE && env.FEISHU_STOCKTAKE_RESULTS_TABLE,
             'Explicit results base and table required before enabling sync');
  if (options.reminders)
    required(env.STOCKTAKE_ENGINE_NOTICE_PRINCIPALS, 'A trusted reminder recipient authorization map is required');
  return options;
}

async function acquireWriter(options) {
  if (options.mode === 'readonly') return null;
  mkdirSync(dirname(options.store), { recursive: true, mode: 0o700 });
  const info = lstatSync(options.store, { throwIfNoEntry: false });
  required(!info || info.isFile(), 'The writer requires a regular ledger path');
  options.store = join(realpathSync.native(dirname(options.store)), basename(options.store));
  const canonical = process.platform === 'win32' ? options.store.toLowerCase() : options.store;
  const key = createHash('sha256').update(canonical).digest('hex');
  const fence = createFence(socket => socket.destroy());
  // The OS releases this exclusive lock on normal exit or a crash. The ledger is local to this host.
  const address = process.platform === 'win32' ? { path: '\\\\.\\pipe\\lighthouse-stocktake-' + key }
    : process.platform === 'linux' ? { path: '\0lighthouse-stocktake-' + key }
    : { host: '127.0.0.1', port: 20000 + Number.parseInt(key.slice(0, 4), 16) % 8000 };
  try {
    await new Promise((ok, fail) => {
      fence.once('error', fail);
      fence.listen({ ...address, exclusive: true }, ok);
    });
  } catch (error) {
    if (error.code === 'EADDRINUSE') throw new Error('Another engine already holds the stocktake writer lock');
    throw error;
  }
  fence.unref();
  return fence;
}

function instantiate(options, authority) {
  imported('reflect-metadata');
  const { HttpService } = imported('@nestjs/axios');
  const { InventoryWorkflowGateway } = moduleOf('inventory-workflow.gateway');
  const { InventoryStocktakeStore, ReadonlyInventoryStocktakeStore } = moduleOf('inventory-stocktake.store');
  const { InventoryInboundPhotoService } = moduleOf('inventory-inbound-photo.service');
  const { InventoryStocktakePhotoService } = moduleOf('inventory-stocktake-photo.service');
  const { InventoryStocktakeService } = moduleOf('inventory-stocktake.service');
  const { InventoryStocktakeSource } = moduleOf('inventory-stocktake.source');
  const { InventoryStocktakeGenerationService } = moduleOf('inventory-stocktake-generation.service');
  const { InventoryStocktakeBulkService } = moduleOf('inventory-stocktake-bulk.service');
  const { InventoryStocktakeResultsGateway } = moduleOf('inventory-stocktake-results.gateway');
  const { InventoryStocktakeResultsSync } = moduleOf('inventory-stocktake-results.sync');
  const { InventoryStocktakeReminderService } = moduleOf('inventory-stocktake-reminder.service');
  const { ServiceUnavailableException } = imported('@nestjs/common');
  const unavailable = () => { throw new ServiceUnavailableException('此盘点实例的飞书资料读取尚未启用'); };

  const http = new HttpService();
  const gateway = new InventoryWorkflowGateway(http);
  // The previous verified ZIP can still be mounted while the portable host is updating.
  const Store = options.mode === 'readonly' && ReadonlyInventoryStocktakeStore
    ? ReadonlyInventoryStocktakeStore : InventoryStocktakeStore;
  const store = new Store(options.store);
  if (options.mode === 'readonly') required(existsSync(options.store), 'Readonly ledger snapshot is absent');
  // The canonical reader checks ledger format before any worker starts.
  const initialLedger = store.read();
  authority?.guard(store);
  if (options.mode !== 'fixture') {
    if (authority) {
      const reconciled = applyClosedHistory(initialLedger.sheets, { freezeUnverified:true });
      if (reconciled.sheets !== initialLedger.sheets) {
        store.update(state => {
          state.sheets = applyClosedHistory(state.sheets, { freezeUnverified:true }).sheets;
          return true;
        });
      }
      if (reconciled.mismatched.length) {
        console.error('盘点历史结转未覆盖本地账本：' + reconciled.mismatched.join('、'));
      }
    } else {
      const read = store.read.bind(store);
      const views = new WeakMap();
      store.read = () => {
        const ledger = read();
        if (!views.has(ledger)) {
          const { sheets } = applyClosedHistory(ledger.sheets);
          views.set(ledger, sheets === ledger.sheets ? ledger : { ...ledger, sheets });
        }
        return views.get(ledger);
      };
    }
  }

  let source, people;
  if (options.mode === 'fixture') {
    ({ source, people } = require('./fixture.cjs'));
  } else if (options.readLive) {
    const { parseFeishuBitableLink } = imported('./dist/server/common/config/external-services.config.js');
    required(hasExplicitStaffSource(process.env, parseFeishuBitableLink),
             'Explicit Lighthouse active personnel source is required for live stocktake');
    const { PurchaseApplicationService } = imported('./dist/server/modules/purchase-inventory/purchase-application.service.js');
    source = new InventoryStocktakeSource(http, gateway);
    people = new PurchaseApplicationService(http);
  } else {
    source = { snapshot: unavailable, current: unavailable, currentMany: unavailable };
    people = { searchApplicants: unavailable, resolveApplicantForBuilding: unavailable };
  }

  const sheets = new InventoryStocktakeService(store, source, people);
  sheets.autoReconcile = options.mode === 'active';
  const bulk = new InventoryStocktakeBulkService(store, sheets);
  const sync = new InventoryStocktakeResultsSync(store, new InventoryStocktakeResultsGateway(http, gateway));
  if (options.sync) sheets.onResultsQueued = () => setImmediate(() => {
    if (!options.stopping) sync.kick();
  });
  const renderer = new InventoryInboundPhotoService(http, gateway);
  const photos = new InventoryStocktakePhotoService(store, source, renderer);
  let reminders;
  if (options.reminders) {
    const { InventoryOutboundApprovalGateway } = imported('./dist/server/modules/inventory-outbound-approval/inventory-outbound-approval.gateway.js');
    const readRoster = () => {
      const roster = JSON.parse(readFileSync(process.env.STOCKTAKE_ENGINE_NOTICE_PRINCIPALS, 'utf8'));
      const now = Date.now();
      required(roster?.schemaVersion === 1 && roster.appId === process.env.FEISHU_APP_ID &&
               Number.isSafeInteger(roster.generatedAt) && Number.isSafeInteger(roster.expiresAt) &&
               roster.generatedAt <= now && now < roster.expiresAt &&
               roster.expiresAt - roster.generatedAt <= 70000 &&
               roster.principals && roster.warehouseResponsibleByBuilding,
               'Lighthouse recipient registry unavailable or expired');
      return roster;
    };
    const sender = new InventoryOutboundApprovalGateway(http);
    const access = { feishuPrincipal: (openId, appId) => {
      const { principals } = readRoster();
      const principal = Object.hasOwn(principals, openId) ? principals[openId] : null;
      return appId === process.env.FEISHU_APP_ID && validPrincipal(principal) ? principal : null;
    } };
    const recipients = async (building, escalation) => {
      const roster = readRoster();
      const warehouseResponsibleByBuilding = escalation ? roster.escalationByBuilding : roster.warehouseResponsibleByBuilding;
      required(warehouseResponsibleByBuilding, 'Stocktake escalation roster is not ready');
      const ids = Object.hasOwn(warehouseResponsibleByBuilding, building) ? warehouseResponsibleByBuilding[building] : [];
      required(Array.isArray(ids) && ids.every(value => typeof value === 'string' && /^ou_[A-Za-z0-9_-]+$/.test(value)),
               'Invalid trusted Lighthouse warehouse recipients');
      return ids.map(openId => ({ openId }));
    };
    const directory = { resolveApprovers: building => recipients(building,false) };
    reminders = new InventoryStocktakeReminderService(store,
      directory, access, sender, {
        now: Date.now, enabled: () => options.reminders && !options.stopping,
        escalationRecipients: building => recipients(building,true),
        appId: () => process.env.FEISHU_APP_ID, publicBaseUrl: () => process.env.STOCKTAKE_ENGINE_PUBLIC_URL,
      });
  }
  const generation = new InventoryStocktakeGenerationService(store, source, sheets, reminders);
  if (authority) {
    const { stocktakeBuildings } = moduleOf('inventory-stocktake.rules');
    const { businessAuthorizationIdentityKey } = requireShared('business-permissions');
    authority.bind(generation, 'generation', stocktakeBuildings, businessAuthorizationIdentityKey);
    authority.bind(bulk, 'bulk', stocktakeBuildings, businessAuthorizationIdentityKey);
  }
  return { store, sheets, photos, bulk, sync, generation, renderer, reminders };
}

const roles = new Set(['admin', 'inventory_admin', 'building_admin', 'professional_admin', 'professional_engineer', 'site_member']);

function validPrincipal(principal) {
  return Boolean(principal && typeof principal === 'object' && roles.has(principal.role) &&
    typeof principal.accountId === 'string' && principal.accountId.length > 0 && principal.accountId.length <= 128 &&
    (principal.purchaseBuilding === null || typeof principal.purchaseBuilding === 'string') &&
    !(principal.buildings !== undefined && (!Array.isArray(principal.buildings) || principal.buildings.some(b => typeof b !== 'string'))) &&
    principal.requiresPasswordChange !== true &&
    !principal.impersonation);
}

function identity(request) {
  const header = request.get('x-stocktake-principal');
  const { ForbiddenException } = imported('@nestjs/common');
  try {
    if (!header || header.length > 20000 || !/^[A-Za-z0-9_-]+$/.test(header)) throw new Error('principal missing');
    const { principal, actor } = JSON.parse(Buffer.from(header, 'base64url').toString('utf8'));
    if (!validPrincipal(principal)) throw new Error('principal invalid');
    const { permissionContext, permissionRequirements, ...trusted } = principal;
    const trustedActor = typeof actor === 'string' && actor.length > 0 && actor.length <= 256
      ? actor : createHash('sha256').update(principal.accountId).digest('hex');
    return { principal: trusted, actor: trustedActor };
  } catch {
    throw new ForbiddenException('需要灯塔盘点权限');
  }
}

function routes(app, options, services, inflight) {
  const express = imported('express');
  const multer = imported('multer');
  const { ForbiddenException, ServiceUnavailableException } = imported('@nestjs/common');
  const { businessBuildingsForAction, hasBusinessPermissionSomewhere } = requireShared('business-permissions');
  const { sheets, photos, bulk, sync, generation } = services;
  const prefix = '/api/inventory-management/stocktake';
  const form = multer({ storage: multer.memoryStorage(), limits: { files: 1, fields: 6, parts: 8, fieldSize: 512, fileSize: 10 * 1024 * 1024 } });
  const parseJson = express.json({ limit: '4mb', strict: true });
  const scoped = (principal, action) => ({ ...principal, permissionContext: { module: 'stocktake', action } });
  const route = (method, path, actions, handler, status, multipart = false) => {
    const safe = method === 'get';
    const handle = async (req, res) => {
      if (options.stopping) throw new ServiceUnavailableException('盘点服务正在保存当前任务');
      if (!safe && options.mode === 'readonly') throw new ForbiddenException('盘点历史以只读方式挂载');
      const { principal, actor } = identity(req);
      const input = safe ? req.query : req.body;
      const module = 'stocktake';
      const building = typeof input?.building === 'string' ? input.building : null;
      const available = (action) => building
        ? businessBuildingsForAction(principal, { module, action }).includes(building)
        : hasBusinessPermissionSomewhere(principal, { module, action });
      const permitted = actions.find(available);
      if (!permitted) throw new ForbiddenException('无该楼栋或操作的盘点权限');
      const invoke = () => handler(input, scoped(principal, permitted), actor, req);
      const result = await (safe && options.mode === 'readonly' && services.store.withSnapshot
        ? services.store.withSnapshot(invoke) : invoke());
      if (Buffer.isBuffer(result)) {
        res.set('X-Content-Type-Options', 'nosniff').type('image/jpeg').status(200).send(result);
      } else if (result == null) {
        res.status(status).end();
      } else {
        res.status(status).json(result);
      }
    };
    const run = (req, res, next) => {
      const work = handle(req, res).catch(next).finally(() => inflight.delete(work));
      inflight.add(work);
    };
    if (safe) app.get(prefix + '/' + path, run);
    else app.post(prefix + '/' + path, multipart ? form.single('file') : parseJson, run);
  };
  const get = (path, actions, handler) => route('get', path, actions, handler, 200);
  const post = (path, action, handler, status = 201, multipart = false) => route('post', path, [action], handler, status, multipart);
  const read = ['read'];
  // Only the authenticated host opts business reads into cross-specialty browsing.
  // Keep the principal used by writes, exports and accepted tasks unchanged.
  function browseReader(p) {
    if (!p.lighthouseStocktakeBrowse || !p.specialties) return p;
    const rule = {id:'stocktake-browse', module:'stocktake', actions:read, effect:'allow', buildings:p.buildings, specialties:null};
    return {...p, effectiveAuthorization:{mode:'independent', baseline:{nativeRole:null, pages:[], rules:[rule]},
      overrides:{rules:[], allowPages:[], denyPages:[]}}};
  }
  function snapshotReader() {
    const state = services.store.read();
    const { InventoryStocktakeService } = moduleOf('inventory-stocktake.service');
    return new InventoryStocktakeService({read:() => state}, null, null);
  }
  function professionCounts(sheet) {
    const counts = new Map();
    for (const line of sheet?.lines || []) {
      const specialty = line.inventory.specialty || '';
      const entry = counts.get(specialty) || {specialty,total:0,confirmed:0};
      entry.total++;
      if (line.status === 'confirmed') entry.confirmed++;
      counts.set(specialty, entry);
    }
    return [...counts.values()];
  }
  get('overview', read, ({ month }, p) => {
    const reader = p.lighthouseStocktakeBrowse ? snapshotReader() : sheets;
    const overview = reader.overview(month, p);
    if (p.lighthouseStocktakeBrowse) {
      const viewer = browseReader(p);
      for (const row of overview.buildings) {
        row.professionCounts = professionCounts(reader.get(month, row.building, viewer, 'sample'));
        if (row.review) row.review.professionCounts = professionCounts(reader.get(month, row.building, viewer, 'review'));
      }
    }
    return {...overview, generation:generation.status(month, p)};
  });
  get('sheet', read, ({ month, building, scope }, p) => {
    const viewer = browseReader(p);
    if (viewer === p) return sheets.get(month, building, p, scope);
    const reader = snapshotReader();
    const sheet = reader.get(month, building, p, scope);
    if (!sheet) return null;
    const ids = new Set(sheet.lines.map(line => line.inventory.recordId));
    const all = reader.get(month, building, viewer, scope);
    return {...sheet, browseLines:all.lines.filter(line => !ids.has(line.inventory.recordId)), browseStatus:all.status};
  });
  get('pending-quantities', read, ({ month, building, scope, refresh }, p) =>
    options.mode === 'readonly' ? { rows: [], unavailable: 0 } : sheets.pendingQuantities(month, building, browseReader(p), scope, refresh === '1'));
  get('export', ['export'], ({ month, building, scope }, p) => sheets.get(month, building, p, scope));
  get('people', ['read', 'update', 'confirm'], ({ query = '', limit = '30' }, p) => sheets.searchPeople(query, Number(limit), p));
  get('photo', read, (query, p) => photos.read(query, query.id, query.variant || 'original', browseReader(p)));
  get('bulk-status', ['confirm', 'read'], ({ month, building, id }, p) => bulk.status(month, building, id, p));
  get('sync-status', read, ({ month, building, scope = 'sample' }, p) => {
    const sheet = sheets.get(month, building, p, scope);
    // During a staged update an older cached engine may still supply the original API.
    const summary = typeof sync.summarize === 'function' && month >= '2026-10'
      ? sync.summarize(sheet?.lines || []) : sync.summary(month, building, scope, p);
    return { ...summary, workerEnabled: options.sync };
  });
  post('notify', 'create', (input, p, actor) => {
    const { stocktakeMonth } = moduleOf('inventory-stocktake.rules');
    const {month, buildings, clientMutationId} = input;
    const allowed = businessBuildingsForAction(p, {module:'stocktake',action:'create'});
    if (month !== stocktakeMonth() || !Array.isArray(buildings) || !buildings.length ||
        buildings.length > allowed.length || new Set(buildings).size !== buildings.length ||
        buildings.some(b => !allowed.includes(b)) || typeof clientMutationId !== 'string' ||
        !/^[a-zA-Z0-9_-]{8,128}$/.test(clientMutationId)) throw new ForbiddenException('请核对本月盘点楼栋和操作权限');
    if (!services.reminders || options.mode !== 'active') throw new ServiceUnavailableException('盘点提醒未启用');
    return services.reminders.manual(month,buildings,JSON.stringify([actor,month,clientMutationId]));
  });
  post('generate', 'create', (input, p, actor) => {
    const receipt = generation.request(input, p, actor);
    if (!options.auto) setImmediate(() => {
      if (!options.stopping) void generation.runPending().catch(() => console.error('Stocktake recovery is waiting'));
    });
    return receipt;
  }, 202);
  post('start', 'update', (input, p, actor) => sheets.start(input, p, actor));
  for (const [path, action, kind] of [['draft','update','draft'], ['confirm','confirm','confirm'], ['refresh-line','update','refresh']])
    post(path, action, (input, p, actor) => sheets.writeLine(input, p, actor, kind));
  post('complete', 'confirm', (input, p, actor) => sheets.complete(input, p, actor));
  post('bulk-confirm', 'confirm', (input, p, actor) => {
    if (input.balance !== undefined || input.scope !== 'review') {
      if (p.lighthouseStocktakeBalance !== true || input.balance !== true)
        throw new ForbiddenException('仅授权管理员可一键盘平');
    }
    return bulk.request(input, p, actor);
  }, 202);
  post('bulk-undo', 'delete', (input, p, actor) => {
    if (input.scope === 'sample' && p.lighthouseStocktakeBalance !== true)
      throw new ForbiddenException('仅授权管理员可撤销抽盘盘平');
    return sheets.undoReview(input, p, actor);
  });
  post('retry-sync', 'update', (input, p, actor) => {
    if (options.mode === 'active' && closedHistoryMonth(input?.month))
      throw new ForbiddenException('该月盘点结果已按飞书历史核对，不能重放旧同步任务');
    if (!options.sync) throw new ServiceUnavailableException('此实例的飞书结果同步尚未启用');
    return sheets.retrySync(input, p, actor, sync);
  }, 202);
  post('photo', 'update', (input, p, actor, req) => photos.upload(input, req.file, p, actor), 201, true);
}

async function main() {
  const options = settings();
  const requestedMode = options.mode;
  let fence = await acquireWriter(options);
  const authority = fence ? openLedgerAuthority(options, moduleOf('inventory-stocktake.store').STOCKTAKE_LEDGER_MAX_BYTES) : null;
  if (fence && !authority) {
    Object.assign(options, {mode:'readonly', readLive:false, auto:false, sync:false, reminders:false});
    await new Promise(resolve => fence.close(resolve));
    fence = null;
  }
  const mount = { requestedMode, effectiveMode:options.mode,
    ...(requestedMode !== options.mode ? { readOnlyReason:'unverified-ledger' } : {}) };
  const express = imported('express');
  const { HttpException } = imported('@nestjs/common');
  const services = instantiate(options, authority);
  const proof = JSON.parse(readFileSync(join(runtime, 'runtime-proof.json'), 'utf8'));
  const app = express();
  const inflight = new Set();
  app.disable('x-powered-by');
  app.use((req, res, next) => {
    res.set('Cache-Control', 'private, no-store');
    if (req.socket.remoteAddress !== '127.0.0.1' || req.get('origin') ||
        !sameSecret(req.get('Authorization'), options.secret)) {
      res.status(403).json({ message: '需要灯塔内部调用授权' });
      return;
    }
    if (options.stopping) {
      res.status(503).json({ message: '盘点服务正在保存当前任务' });
      return;
    }
    next();
  });
  app.get('/health', (_req, res) => res.json({ ready: true, mode: options.mode, ...mount, stocktakeRelease: proof.releaseId }));
  routes(app, options, services, inflight);
  app.use((_req, res) => res.status(404).json({ message: '盘点接口不存在' }));
  app.use((error, _req, res, _next) => {
    if (error instanceof HttpException) {
      const result = error.getResponse();
      res.status(error.getStatus()).json(typeof result === 'string' ? { message: result } : result);
    } else if (error.status === 413 || error.code === 'LIMIT_FILE_SIZE') {
      res.status(413).json({ message: '盘点请求或图片超出大小限制' });
    } else if (error.status === 400 || error.name === 'MulterError') {
      res.status(400).json({ message: '盘点请求格式不正确' });
    } else {
      console.error('Stocktake request failed:', error?.constructor?.name || 'unknown');
      res.status(503).json({ message: '盘点服务暂无法处理，请保留原请求' });
    }
  });

  const server = createServer({ maxHeaderSize: 32 * 1024 }, app);
  await new Promise((ok, fail) => {
    server.once('error', fail);
    server.listen(options.port, '127.0.0.1', ok);
  });
  const { generation, bulk, sync, renderer, reminders, sheets } = services;
  let recover, inventoryTimer;
  async function stop() {
    if (options.stopping) return;
    options.stopping = true;
    clearInterval(recover);
    clearInterval(inventoryTimer);
    const listenerClosed = new Promise(resolve => server.close(resolve));
    await Promise.allSettled([bulk.onModuleDestroy(), generation.onModuleDestroy(), sync.onModuleDestroy()]);
    await Promise.allSettled([...inflight, listenerClosed]);
    await Promise.allSettled([generation.running, bulk.running, reminders?.running]);
    await renderer.onModuleDestroy();
    if (options.supervised) process.stdin.pause();
    process.stdout.write(JSON.stringify({ stopped: true }) + '\n');
    // An unreferenced fence remains live until this process exits.
    fence?.unref();
  }
  process.once('SIGTERM', () => void stop());
  process.once('SIGINT', () => void stop());
  try {
    if (options.mode !== 'readonly') {
      await bulk.onModuleInit();
      if (options.auto) await generation.onModuleInit();
      else {
        const run = () => void generation.runPending().catch(() => console.error('Stocktake recovery is waiting'));
        run();
        recover = setInterval(run, 30000);
        recover.unref();
      }
      if (options.sync) await sync.onModuleInit();
      if (sheets.autoReconcile) {
        const checkInventory = () => {
          if (options.stopping) return;
          const job = sheets.reconcileCurrentMonth()
            .catch(() => console.warn('库存核对未完成，下次重新读取'))
            .finally(() => {
              inflight.delete(job);
              if (!options.stopping) inventoryTimer = setTimeout(checkInventory, 60_000);
            });
          inflight.add(job);
        };
        inventoryTimer = setTimeout(checkInventory, 5_000);
      }
    }
  } catch (error) {
    await stop();
    throw error;
  }
  // mode acknowledges the host launch request. effectiveMode is the negotiated capability.
  process.stdout.write(JSON.stringify({ ready: true, port: server.address().port, mode: requestedMode, ...mount, stocktakeRelease: proof.releaseId }) + '\n');
  if (options.supervised) {
    process.stdin.once('end', () => void stop());
    process.stdin.once('error', () => void stop());
    process.stdin.resume();
  }
}

if (require.main === module) {
  main().catch(error => {
    console.error('Stocktake engine startup failed:', error instanceof Error ? error.message : 'unknown');
    process.exitCode = 1;
  });
}
module.exports = { acquireWriter, hasExplicitStaffSource };
