import {
  ConflictException,
  ForbiddenException,
  Inject,
  Injectable,
  Optional,
  ServiceUnavailableException,
} from '@nestjs/common';
import { AsyncLocalStorage } from 'node:async_hooks';
import { createHash, randomUUID } from 'node:crypto';
import {
  closeSync,
  existsSync,
  fstatSync,
  fsyncSync,
  mkdirSync,
  openSync,
  readFileSync,
  renameSync,
  statSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import type {
  StocktakeGeneration,
  StocktakeSheet,
  StocktakeDraft,
  StocktakeBulkSummary,
  StocktakeBulkRequest,
  StocktakeBulkTask,
} from '../../../shared/inventory-stocktake.interface';
import type { AccessPrincipal } from '../../../shared/access-control.interface';
import { STOCKTAKE_PHOTO_LIMIT, type StocktakePhoto } from '../../../shared/inventory-stocktake.interface';
import {
  createProcessLockOwner,
  normalizeProcessLockOwner,
  processLockOwnerMayBeAlive,
  type ProcessLockOwner,
} from '../../common/process-lock-owner';
import { validStocktakeReminders, type StocktakeReminderBatch } from './inventory-stocktake-reminder.model';

export interface StocktakeGenerationJob extends StocktakeGeneration {
  owner: ProcessLockOwner | null;
}
export interface StocktakeBulkJob extends StocktakeBulkTask {
  fingerprint: string;
  request: StocktakeBulkRequest | null;
  principal: AccessPrincipal;
  actor: string;
  owner: ProcessLockOwner | null;
}

interface StocktakeReceipt {
  key: string;
  fingerprint: string;
  result: unknown;
}
export interface StocktakeLedger {
  bulkJobs?: StocktakeBulkJob[];
  bulkBatches?: Array<
    StocktakeBulkSummary & {
      month: string;
      building: string;
      actor: string;
      undoneBy: string | null;
      before: Array<
        StocktakeDraft & { recordId: string; confirmedVersion: number }
      >;
    }
  >;
  resultRecords?: Record<string, string>;
  resultCreation?: {
    token: string;
    ids: string[];
    startedAt: string;
    uncertain: boolean;
  } | null;
  resultSyncOwner?: ProcessLockOwner | null;
  version: 1;
  historyStartedAt: string | null;
  sheets: StocktakeSheet[];
  receipts: StocktakeReceipt[];
  generationJobs: StocktakeGenerationJob[];
  reminderBatches?: StocktakeReminderBatch[];
}
// Both the active store and the startup checkpoint must accept the same ledger.
// A large monthly batch retains the original replay receipt and the undo snapshot.
export const STOCKTAKE_LEDGER_MAX_BYTES = 128 * 1024 * 1024;
const MAX_BYTES = STOCKTAKE_LEDGER_MAX_BYTES;
interface StocktakeCheckpoint {
  verify: (original: Buffer | null) => void;
  stage: (serialized: Buffer) => void;
  committed: () => void;
}
const unreadable = () => new ServiceUnavailableException('盘点记录读取失败，已停止写入，请联系管理员核查台账');
function validPhotos(photos: StocktakePhoto[] | undefined, allIds: Set<string>): boolean {
  if (photos === undefined) return true;
  if (!Array.isArray(photos) || photos.length > STOCKTAKE_PHOTO_LIMIT) return false;
  for (const photo of photos) {
    if (!photo || typeof photo.id !== 'string' || !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(photo.id) ||
        allIds.has(photo.id) || !['camera', 'album', 'paste', 'drop'].includes(photo.source) ||
        typeof photo.uploadedBy !== 'string' || !photo.uploadedBy || !Number.isFinite(Date.parse(photo.uploadedAt))) return false;
    allIds.add(photo.id);
  }
  return true;
}
function validSync(line: {
  version: number;
  sync?: import('../../../shared/inventory-stocktake.interface').StocktakeSyncState;
}) {
  const sync = line.sync;
  return (
    !sync ||
    ((sync.clientMutationId === undefined ||
      (typeof sync.clientMutationId === 'string' &&
        sync.clientMutationId.length > 0 &&
        sync.clientMutationId.length <= 256)) &&
      Number.isSafeInteger(sync.version) &&
      sync.version > 0 &&
      sync.version <= line.version &&
      ['pending', 'syncing', 'success', 'error'].includes(sync.status) &&
      Number.isSafeInteger(sync.attempts) &&
      sync.attempts >= 0 &&
      sync.attempts <= 3 &&
      (sync.verifyBeforeWrite === undefined || sync.verifyBeforeWrite === true) &&
      typeof sync.error === 'string' &&
      (sync.retryAt === null || Number.isFinite(Date.parse(sync.retryAt))) &&
      (sync.syncedAt === null || Number.isFinite(Date.parse(sync.syncedAt))))
  );
}

@Injectable()
export class InventoryStocktakeStore {
  readonly path: string;
  constructor(
    @Optional() @Inject('INVENTORY_STOCKTAKE_STORE_PATH') path?: string,
  ) {
    this.path = resolve(
      path ||
        join(process.cwd(), '.runtime', 'inventory-stocktake-ledger.json'),
    );
  }

  read(): StocktakeLedger {
    return this.readSnapshot().state;
  }

  private readSnapshot(): { state: StocktakeLedger; original: Buffer | null } {
    if (!existsSync(this.path)) {
      return { original: null, state: {
        version: 1,
        historyStartedAt: null,
        sheets: [],
        receipts: [],
        generationJobs: [],
      } };
    }
    let original: Buffer | null = null;
    const state = this.readValidated(() => {
      if (statSync(this.path).size > MAX_BYTES) throw new Error('size');
      original = readFileSync(this.path);
      return original.toString('utf8');
    });
    return { state, original };
  }

  protected readValidated(readText: () => string): StocktakeLedger {
    try {
      const value = JSON.parse(readText()) as StocktakeLedger;
      if (
        value.version !== 1 ||
        !Array.isArray(value.sheets) ||
        !Array.isArray(value.receipts) ||
        !(
          value.historyStartedAt === null ||
          typeof value.historyStartedAt === 'string'
        )
      )
        throw new Error('schema');
      if (value.generationJobs === undefined) value.generationJobs = [];
      if (value.reminderBatches !== undefined && !validStocktakeReminders(value.reminderBatches))
        throw new Error('reminder-batches');
      if (
        value.bulkJobs !== undefined &&
        (!Array.isArray(value.bulkJobs) ||
          new Set(value.bulkJobs.map((j) => j?.id)).size !==
            value.bulkJobs.length ||
          value.bulkJobs.some(
            (j) =>
              !j ||
              !/^[a-zA-Z0-9_-]{8,128}$/.test(j.id) ||
              !/^20\d{2}-(0[1-9]|1[0-2])$/.test(j.month) ||
              !['A楼', 'B楼', 'C楼', 'D楼', 'E楼', 'H楼', '110站'].includes(
                j.building,
              ) ||
              !['queued', 'running', 'success', 'error'].includes(j.status) ||
              !Number.isSafeInteger(j.attempts) ||
              j.attempts < 0 ||
              !Number.isSafeInteger(j.count) ||
              j.count < 1 ||
              typeof j.actor !== 'string' ||
              !j.actor ||
              typeof j.error !== 'string' ||
              !/^[a-f0-9]{64}$/.test(j.fingerprint) ||
              !j.principal ||
              !Number.isFinite(Date.parse(j.createdAt)) ||
              !Number.isFinite(Date.parse(j.updatedAt)) ||
              (j.status === 'running' && !normalizeProcessLockOwner(j.owner)) ||
              (j.status !== 'running' && j.owner !== null) ||
              (j.status === 'success'
                ? j.request !== null
                : !j.request ||
                  j.request.clientMutationId !== j.id ||
                  j.request.month !== j.month ||
                  j.request.building !== j.building ||
                  j.request.scope !== (j.scope || 'review') ||
                  (j.request.scope !== 'review' && !(j.request.scope === 'sample' && j.request.balance === true)) ||
                  !Array.isArray(j.request.lines) ||
                  j.request.lines.length !== j.count),
          ))
      )
        throw new Error('bulk-jobs');
      if (
        value.resultSyncOwner != null &&
        !normalizeProcessLockOwner(value.resultSyncOwner)
      )
        throw new Error('sync-owner');
      if (
        value.resultRecords !== undefined &&
        (!value.resultRecords ||
          typeof value.resultRecords !== 'object' ||
          Array.isArray(value.resultRecords) ||
          Object.entries(value.resultRecords).some(
            ([id, record]) => !id || typeof record !== 'string' || !record,
          ))
      )
        throw new Error('result-records');
      if (value.resultCreation != null) {
        const c = value.resultCreation;
        if (
          typeof c.token !== 'string' ||
          !/^[a-zA-Z0-9_-]{8,128}$/.test(c.token) ||
          !Array.isArray(c.ids) ||
          !c.ids.length ||
          c.ids.length > 100 ||
          new Set(c.ids).size !== c.ids.length ||
          c.ids.some((id) => typeof id !== 'string' || !id) ||
          !Number.isFinite(Date.parse(c.startedAt)) ||
          typeof c.uncertain !== 'boolean'
        )
          throw new Error('result-creation');
      }
      if (
        value.bulkBatches !== undefined &&
        (!Array.isArray(value.bulkBatches) ||
          new Set(value.bulkBatches.map((b) => b.id)).size !==
            value.bulkBatches.length ||
          value.bulkBatches.some(
            (b) =>
              !b.id ||
              !b.month ||
              !b.building ||
              !b.confirmer?.openId ||
              !['confirmed', 'undone'].includes(b.status) ||
              !Number.isFinite(Date.parse(b.confirmedAt)) ||
              (b.undoneAt !== null &&
                !Number.isFinite(Date.parse(b.undoneAt))) ||
              !Array.isArray(b.before) ||
              b.count !== b.before.length ||
              new Set(b.before.map((l) => l.recordId)).size !==
                b.before.length ||
              b.before.some(
                (l) =>
                  !l.recordId ||
                  !Number.isSafeInteger(l.confirmedVersion) ||
                  l.confirmedVersion < 2 ||
                  (l.actualQuantity !== null &&
                    (!Number.isFinite(l.actualQuantity) ||
                      l.actualQuantity < 0)) ||
                  typeof l.note !== 'string',
              ),
          ))
      )
        throw new Error('bulk-batches');
      if (
        !Array.isArray(value.generationJobs) ||
        value.generationJobs.some(
          (job) =>
            !job ||
            !job.id ||
            !/^20\d{2}-(0[1-9]|1[0-2])$/.test(job.month) ||
            !['queued', 'running', 'success', 'error'].includes(job.status) ||
            !Number.isSafeInteger(job.attempts) ||
            job.attempts < 0 ||
            !Number.isFinite(Date.parse(job.createdAt)) ||
            !Number.isFinite(Date.parse(job.updatedAt)) ||
            (job.retryAt !== null &&
              !Number.isFinite(Date.parse(job.retryAt))) ||
            !Array.isArray(job.buildings) ||
            job.buildings.some(
              (entry) =>
                !['A楼', 'B楼', 'C楼', 'D楼', 'E楼', 'H楼', '110站'].includes(
                  entry.building,
                ) ||
                !['pending', 'done', 'error'].includes(entry.status) ||
                typeof entry.error !== 'string',
            ) ||
            (job.status === 'running' && !normalizeProcessLockOwner(job.owner)),
        )
      )
        throw new Error('generation');
      const keys = new Set<string>();
      const photoIds = new Set<string>();
      for (const sheet of value.sheets) {
        const key = `${sheet.month}:${sheet.building}`;
        if (
          !sheet.month ||
          !sheet.building ||
          keys.has(key) ||
          !Array.isArray(sheet.lines) ||
          !Number.isSafeInteger(sheet.version) ||
          !['open', 'completed'].includes(sheet.status)
        )
          throw new Error('sheet');
        keys.add(key);
        if (
          new Set(sheet.lines.map((l) => l.inventory?.recordId)).size !==
            sheet.lines.length ||
          sheet.lines.some(
            (l) =>
              !l.inventory?.recordId ||
              !validPhotos(l.photos, photoIds) ||
              !Number.isSafeInteger(l.version) ||
              !validSync(l) ||
              !['draft', 'confirmed'].includes(l.status),
          )
        )
          throw new Error('line');
        if (sheet.review) {
          const review = sheet.review;
          const selected = new Set(
            sheet.lines.map((l) => l.inventory.recordId),
          );
          if (
            !Array.isArray(review.lines) ||
            !Number.isSafeInteger(review.version) ||
            !['open', 'completed'].includes(review.status) ||
            new Set(review.lines.map((l) => l.inventory?.recordId)).size !==
              review.lines.length ||
            review.lines.some(
              (l) =>
                !l.inventory?.recordId ||
                selected.has(l.inventory.recordId) ||
                !validPhotos(l.photos, photoIds) ||
                !Number.isSafeInteger(l.version) ||
                !validSync(l) ||
                !['draft', 'confirmed'].includes(l.status),
            )
          )
            throw new Error('review');
        }
      }
      if (
        value.receipts.some(
          (r) =>
            !r ||
            typeof r.key !== 'string' ||
            typeof r.fingerprint !== 'string' ||
            !Object.prototype.hasOwnProperty.call(r, 'result'),
        )
      )
        throw new Error('receipt');
      return value;
    } catch {
      throw unreadable();
    }
  }

  replay<T>(key: string, fingerprint: string, state = this.read()): T | undefined {
    return this.receipt<T>(state, key, fingerprint);
  }

  mutate<T>(
    key: string,
    fingerprint: string,
    action: (state: StocktakeLedger) => T,
  ): T {
    return this.update((state) => {
      const existing = this.receipt<T>(state, key, fingerprint);
      if (existing !== undefined) return existing;
      const result = action(state);
      state.receipts.push({ key, fingerprint, result });
      return result;
    });
  }

  update<T>(action: (state: StocktakeLedger) => T): T {
    return this.writeTransaction(action);
  }

  updateWithCheckpoint<T>(action: (state: StocktakeLedger) => T, checkpoint: StocktakeCheckpoint): T {
    return this.writeTransaction(action, checkpoint);
  }

  private writeTransaction<T>(action: (state: StocktakeLedger) => T, checkpoint?: StocktakeCheckpoint): T {
    mkdirSync(dirname(this.path), { recursive: true });
    const lock = `${this.path}.lock`;
    const token = randomUUID();
    this.acquire(lock, token);
    try {
      const snapshot = checkpoint ? this.readSnapshot() : { state: this.read(), original: null };
      checkpoint?.verify(snapshot.original);
      const { state } = snapshot;
      const result = action(state);
      if (
        result === undefined ||
        (result && typeof (result as { then?: unknown }).then === 'function')
      )
        throw new Error('盘点事务必须同步返回结果');
      const bytes = Buffer.from(JSON.stringify(state), 'utf8');
      if (bytes.length > MAX_BYTES)
        throw new ServiceUnavailableException(
          '盘点记录容量已达上限，请联系管理员归档',
        );
      const temp = `${this.path}.${token}.tmp`;
      checkpoint?.stage(bytes);
      try {
        const fd = openSync(temp, 'wx', 0o600);
        try {
          writeFileSync(fd, bytes);
          fsyncSync(fd);
        } finally {
          closeSync(fd);
        }
        renameSync(temp, this.path);
      } catch (error) {
        if (existsSync(temp)) unlinkSync(temp);
        throw new ServiceUnavailableException(
          '盘点记录保存失败，请保留草稿后重试',
        );
      }
      checkpoint?.committed();
      return result;
    } finally {
      // Only this owner may release the lock; never remove another process's lock.
      const owner = normalizeProcessLockOwner(
        JSON.parse(readFileSync(lock, 'utf8')),
      );
      if (owner?.token !== token)
        throw new ServiceUnavailableException(
          '盘点记录锁状态异常，请重新核对保存结果',
        );
      unlinkSync(lock);
    }
  }

  private receipt<T>(
    state: StocktakeLedger,
    key: string,
    fingerprint: string,
  ): T | undefined {
    const receipt = state.receipts.find((r) => r.key === key);
    if (!receipt) return undefined;
    if (receipt.fingerprint !== fingerprint)
      throw new ConflictException('重复变更号对应的内容不同，请重新提交');
    return receipt.result as T;
  }

  private acquire(lock: string, token: string): void {
    for (let attempt = 0; attempt < 2; attempt++) {
      let fd: number;
      try {
        fd = openSync(lock, 'wx', 0o600);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'EEXIST')
          throw new ServiceUnavailableException('无法建立盘点记录锁');
        const recovery = `${lock}.recovery`;
        let recoveryFd: number | undefined;
        try {
          recoveryFd = openSync(recovery, 'wx', 0o600);
          const bytes = readFileSync(lock, 'utf8');
          const owner = normalizeProcessLockOwner(JSON.parse(bytes));
          if (
            !owner ||
            processLockOwnerMayBeAlive(owner, statSync(lock).mtimeMs) ||
            readFileSync(lock, 'utf8') !== bytes
          )
            throw new Error('busy');
          // Synchronous recovery is only permitted for a provably dead process.
          unlinkSync(lock);
          continue;
        } catch {
          throw new ConflictException('盘点记录正在处理，请稍后用原请求重试');
        } finally {
          if (recoveryFd !== undefined) {
            closeSync(recoveryFd);
            unlinkSync(recovery);
          }
        }
      }
      try {
        writeFileSync(
          fd,
          JSON.stringify(createProcessLockOwner(token)),
          'utf8',
        );
        fsyncSync(fd);
      } finally {
        closeSync(fd);
      }
      return;
    }
    throw new ConflictException('盘点记录正在处理，请稍后重试');
  }
}

// Only the negotiated readonly engine constructs this store. No principal-specific views are cached.
export class ReadonlyInventoryStocktakeStore extends InventoryStocktakeStore {
  private readonly request = new AsyncLocalStorage<{ ledger?: StocktakeLedger }>();
  private cached?: { digest: string; ledger: StocktakeLedger };

  withSnapshot<T>(handler: () => T): T {
    return this.request.run({}, handler);
  }

  override read(): StocktakeLedger {
    const request = this.request.getStore();
    if (request?.ledger) return request.ledger;
    try {
      const fd = openSync(this.path, 'r');
      let bytes: Buffer;
      try {
        const before = fstatSync(fd, { bigint: true });
        if (!before.isFile() || before.size > MAX_BYTES) throw unreadable();
        bytes = readFileSync(fd);
        const after = fstatSync(fd, { bigint: true });
        if (BigInt(bytes.length) !== before.size || before.size !== after.size ||
            before.ctimeNs !== after.ctimeNs || before.mtimeNs !== after.mtimeNs) throw unreadable();
      } finally {
        closeSync(fd);
      }
      // A same-size replacement or in-place edit can preserve its timestamps.
      const digest = createHash('sha256').update(bytes).digest('hex');
      if (this.cached?.digest !== digest) {
        const ledger = this.readValidated(() => bytes.toString('utf8'));
        const pending: object[] = [ledger];
        while (pending.length) {
          const node = pending.pop()!;
          Object.freeze(node);
          for (const child of Object.values(node))
            if (child !== null && typeof child === 'object') pending.push(child);
        }
        this.cached = { digest, ledger };
      }
      if (request) request.ledger = this.cached.ledger;
      return this.cached.ledger;
    } catch {
      this.cached = undefined;
      throw unreadable();
    }
  }

  override update<T>(_action: (state: StocktakeLedger) => T): T {
    throw new ForbiddenException('盘点历史以只读方式挂载');
  }

  override updateWithCheckpoint<T>(_action: (state: StocktakeLedger) => T, _checkpoint: StocktakeCheckpoint): T {
    throw new ForbiddenException('盘点历史以只读方式挂载');
  }
}
