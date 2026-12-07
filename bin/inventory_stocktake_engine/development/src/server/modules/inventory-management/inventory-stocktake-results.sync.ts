import { cancelHotfixInitialization, runHotfixInitialization } from '../../common/hotfix-runtime-activation';
import { isProfessionalBusinessPrincipal } from '../../../shared/business-permissions';
import type { AccessPrincipal } from '../../../shared/access-control.interface';
import { canManageProfessionalRecord } from '../../../shared/professional-access';
import {
  Injectable,
  Logger,
  type OnModuleInit,
  type OnModuleDestroy,
} from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import type {
  StocktakeLine,
  StocktakeScope,
  StocktakeSyncSummary,
} from '../../../shared/inventory-stocktake.interface';
import { isHistoricalStocktakeReceipt, stocktakeLineSyncStatus } from '../../../shared/inventory-stocktake.interface';
import {
  createProcessLockOwner,
  processLockOwnerMayBeAlive,
} from '../../common/process-lock-owner';
import {
  InventoryStocktakeStore,
  type StocktakeLedger,
} from './inventory-stocktake.store';
import { InventoryStocktakeResultsGateway } from './inventory-stocktake-results.gateway';
import { stocktakeMonth } from './inventory-stocktake.rules';
import {
  STOCKTAKE_RESULTS_START,
  queueStocktakeResult,
  stocktakeResultFields,
} from './inventory-stocktake-results.model';

function entries(state: StocktakeLedger) {
  return state.sheets
    .filter((s) => s.month >= STOCKTAKE_RESULTS_START)
    .sort((a, b) => a.month.localeCompare(b.month))
    .flatMap((s) =>
      (['sample', 'review'] as const).flatMap((scope) =>
        (scope === 'sample' ? s.lines : s.review?.lines || []).map((line) => ({
          month: s.month,
          building: s.building,
          scope,
          line,
        })),
      ),
    );
}
type Entry = ReturnType<typeof entries>[number];
function canSend({ line }: Entry, now: number) {
  const sync = line.sync;
  return !isHistoricalStocktakeReceipt(sync) && (sync?.version !== line.version ||
    (sync.status !== 'success' && sync.attempts < 3 && (!sync.retryAt || Date.parse(sync.retryAt) <= now)));
}

function selectResults(state: StocktakeLedger) {
  const used = new Set<string>();
  const now = Date.now();
  const batch = entries(state).filter(entry => {
    const { line } = entry;
    if (used.has(line.inventory.recordId) || line.sync?.version !== line.version || !canSend(entry, now)) return false;
    used.add(line.inventory.recordId);
    return true;
  }).slice(0, 100);
  for (const { line } of batch) {
    line.sync!.status = 'syncing';
    line.sync!.attempts++;
  }
  return batch;
}
// The retired filter probe used the smaller of 1500 ms and its remaining budget.
function isLegacyFieldProbeTimeout(message: string) {
  const match = /^timeout of ([1-9]\d{0,3})ms exceeded$/.exec(message.trim());
  return match !== null && Number(match[1]) <= 1500;
}

function needsRecoveredFieldProbe({ month, line }: Entry, currentMonth: string) {
  return month === currentMonth && line.sync?.version === line.version &&
    line.sync.status === 'error' && isLegacyFieldProbeTimeout(line.sync.error);
}

function matches(entry: Entry, selected: Entry) {
  return (
    entry.month === selected.month &&
    entry.building === selected.building &&
    entry.scope === selected.scope &&
    entry.line.inventory.recordId === selected.line.inventory.recordId
  );
}
@Injectable()
export class InventoryStocktakeResultsSync
  implements OnModuleInit, OnModuleDestroy
{
  private readonly logger = new Logger(InventoryStocktakeResultsSync.name);
  private timer: ReturnType<typeof setInterval> | null = null;
  private running: Promise<void> | null = null;
  private wakePending = false;
  private stopped = false;
  constructor(
    private readonly store: InventoryStocktakeStore,
    private readonly gateway: InventoryStocktakeResultsGateway,
  ) {}
  async onModuleInit(): Promise<void> {
    return runHotfixInitialization(this, async () => {
      this.timer = setInterval(() => this.kick(), 10000);
      this.timer.unref();
      this.kick();
    });
  }
  async onModuleDestroy(): Promise<void> {
    await cancelHotfixInitialization(this);
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    await this.running;
  }
  kick() {
    if (this.stopped) return;
    if (this.running) {
      this.wakePending = true;
      return;
    }
    this.running = this.drain()
      .catch(() =>
        this.logger.warn('盘点同步任务未执行，请检查本地台账或目标表权限'),
      )
      .finally(() => {
        this.running = null;
        if (this.wakePending) {
          this.wakePending = false;
          this.kick();
        }
      });
  }
  summary(
    month: string,
    building: string,
    scope: StocktakeScope,
    principal?: AccessPrincipal,
  ): StocktakeSyncSummary {
    const sheet = month >= STOCKTAKE_RESULTS_START &&
      this.store.read().sheets.find(s => s.month === month && s.building === building);
    const lines = !sheet ? [] : scope === 'sample' ? sheet.lines : sheet.review?.lines || [];
    return this.summarize(lines.filter(line => !isProfessionalBusinessPrincipal(principal) ||
      canManageProfessionalRecord(principal, line.inventory.specialty, line.inventory.building)));
  }

  summarize(lines: StocktakeLine[]): StocktakeSyncSummary {
    const result = {
      pending: 0,
      syncing: 0,
      success: 0,
      error: 0,
      historical: 0,
      lineStates: [] as NonNullable<StocktakeSyncSummary['lineStates']>,
      message: '',
    };
    for (const line of lines) {
      const status = stocktakeLineSyncStatus(line);
      result[status]++;
      result.lineStates.push([line.inventory.recordId, line.version, status]);
      if (status === 'error' && !result.message)
        result.message = line.sync?.error || '飞书同步失败';
    }
    return result;
  }
  retry(month: string, building: string, scope: StocktakeScope) {
    this.store.update((state) => {
      for (const { line } of entries(state).filter(
        (e) =>
          e.month === month && e.building === building && e.scope === scope,
      ))
        if (stocktakeLineSyncStatus(line) === 'error') queueStocktakeResult(line);
      return true;
    });
    this.kick();
    return this.summary(month, building, scope);
  }
  async drain() {
    const currentMonth = stocktakeMonth();
    const now = Date.now();
    if (
      !entries(this.store.read()).some(entry => canSend(entry, now) || needsRecoveredFieldProbe(entry, currentMonth))
    )
      return;
    const owner = createProcessLockOwner(randomUUID());
    const initial = this.store.update((state) => {
      if (
        state.resultSyncOwner &&
        processLockOwnerMayBeAlive(
          state.resultSyncOwner,
          Date.parse(state.resultSyncOwner.acquiredAt || '') || Date.now(),
        )
      )
        return null;
      state.resultSyncOwner = owner;
      for (const entry of entries(state)) {
        const { line } = entry;
        if (isHistoricalStocktakeReceipt(line.sync)) continue;
        if (!line.sync || line.sync.version !== line.version || needsRecoveredFieldProbe(entry, currentMonth))
          queueStocktakeResult(line);
        else if (line.sync.status === 'syncing') line.sync.status = 'pending';
      }
      const batch = selectResults(state);
      if (!batch.length) state.resultSyncOwner = null;
      return batch;
    });
    if (!initial?.length) return;
    let ownerHeld = true;
    try {
      for (let round = 0; round < 5 && !this.stopped; round++) {
        const selected = round === 0 ? initial : this.store.update(selectResults);
        if (!selected.length) break;
        try {
          await this.gateway.ensureSchema(selected.map((e) => e.month));
          let state = this.store.read();
          const missing = selected
            .map((e) => e.line.inventory.recordId)
            .filter((id) => !state.resultRecords?.[id]);
          if (missing.length || state.resultCreation) {
            let index = await this.gateway.index();
            this.store.update((s) => {
              s.resultRecords = Object.fromEntries(index);
              return true;
            });
            state = this.store.read();
            let creation = state.resultCreation;
            if (creation && creation.ids.every((id) => index.has(id))) {
              this.store.update((s) => {
                s.resultCreation = null;
                return true;
              });
              creation = null;
            }
            if (!creation) {
              const ids = missing.filter((id) => !index.has(id));
              if (ids.length)
                creation = this.store.update((s) => {
                  s.resultCreation = {
                    token: randomUUID(),
                    ids,
                    startedAt: new Date().toISOString(),
                    uncertain: false,
                  };
                  return s.resultCreation;
                });
            }
            if (creation) {
              if (creation.ids.some((id) => index.has(id)))
                throw new Error('创建结果不完整，请核查飞书记录后重试');
              // An old uncertain intent is never blindly recreated after idempotency protection may expire.
              if (
                creation.uncertain &&
                Date.now() - Date.parse(creation.startedAt) > 23 * 3600000
              )
                throw new Error('创建结果待人工核对，未重复新增记录');
              this.store.update((s) => {
                s.resultCreation!.uncertain = true;
                return true;
              });
              await this.gateway.create(creation.ids, creation.token);
              index = await this.gateway.index();
              if (!creation.ids.every((id) => index.has(id)))
                throw new Error('创建结果待核对');
              this.store.update((s) => {
                s.resultRecords = Object.fromEntries(index);
                s.resultCreation = null;
                return true;
              });
            }
          }
          if (missing.length || state.resultCreation) state = this.store.read();
          const latest = new Map<string, string>();
          for (const e of entries(state))
            latest.set(e.line.inventory.recordId, e.month);
          const verifyFirst = new Set<string>();
          await this.gateway.update(
            selected.map((e) => {
              const id = state.resultRecords?.[e.line.inventory.recordId];
              if (!id) throw new Error('飞书记录映射缺失');
              if (e.line.sync!.attempts > 1 || e.line.sync!.verifyBeforeWrite) verifyFirst.add(id);
              return {
                record_id: id,
                fields: stocktakeResultFields(
                  e.month,
                  e.scope,
                  e.line,
                  latest.get(e.line.inventory.recordId) === e.month,
                ),
              };
            }), verifyFirst,
          );
          ownerHeld = this.finish(selected, '', owner.token);
          if (!ownerHeld) break;
        } catch (error) {
          const message =
            error instanceof Error ? error.message : '飞书同步失败';
          // Keep a new timeout subject to the normal retry limit across restarts.
          ownerHeld = this.finish(selected, isLegacyFieldProbeTimeout(message) ? `飞书请求超时（${message.trim()}）` : message, owner.token);
          break;
        }
      }
    } finally {
      if (ownerHeld) this.store.update((s) => {
        if (s.resultSyncOwner?.token === owner.token) s.resultSyncOwner = null;
        return true;
      });
    }
  }
  private finish(selected: Entry[], error: string, ownerToken: string) {
    return this.store.update((state) => {
      const current = entries(state);
      for (const previous of selected) {
        const line = current.find((e) => matches(e, previous))?.line;
        if (
          !line ||
          line.version !== previous.line.version ||
          line.sync?.version !== previous.line.version
        )
          continue;
        const sync = line.sync;
        sync.status = error ? 'error' : 'success';
        sync.error = error.slice(0, 200);
        sync.syncedAt = error ? null : new Date().toISOString();
        if (!error) delete sync.verifyBeforeWrite;
        sync.retryAt =
          error && sync.attempts < 3
            ? new Date(Date.now() + sync.attempts * 30000).toISOString()
            : null;
      }
      const more = !error && current.some(entry => canSend(entry, Date.now()));
      if (!more && state.resultSyncOwner?.token === ownerToken) state.resultSyncOwner = null;
      return more;
    });
  }
}
