import { isProfessionalBusinessPrincipal } from '../../../shared/business-permissions';
import { assertProfessionalRecordScope, filterProfessionalRecords } from '../../common/access/professional-record-scope';
import {
  BadRequestException,
  ForbiddenException,
  ConflictException,
  Injectable,
  NotFoundException,
  HttpException,
  ServiceUnavailableException,
} from '@nestjs/common';
import { createHash, randomUUID } from 'node:crypto';
import type { AccessPrincipal } from '../../../shared/access-control.interface';
import type { InventoryManagementItem, WarehouseBuilding } from '../../../shared/inventory-management.interface';
import type {
  StocktakeCompleteRequest,
  StocktakeLine,
  StocktakeLineRequest,
  StocktakeOverview,
  StocktakeSheet,
  StocktakeWriteRequest,
  StocktakeScope,
  StocktakeBulkRequest,
  StocktakeBulkFailure,
  StocktakeBulkSummary,
  StocktakeProgress,
  StocktakePendingQuantities,
  StocktakeUndoRequest,
} from '../../../shared/inventory-stocktake.interface';
import { stocktakeLineSyncStatus } from '../../../shared/inventory-stocktake.interface';
import { PurchaseApplicationService } from '../purchase-inventory/purchase-application.service';
import {
  assertStocktakeScope,
  selectStocktakeItems,
  stocktakeBuildings,
  stocktakeFingerprint,
  stocktakeMonth,
  validateStocktakeDraft,
  validateStocktakeMonth,
} from './inventory-stocktake.rules';
import { InventoryStocktakeSource } from './inventory-stocktake.source';
import { queueStocktakeResult } from './inventory-stocktake-results.model';
import type { InventoryStocktakeResultsSync } from './inventory-stocktake-results.sync';
import {
  InventoryStocktakeStore,
  type StocktakeLedger,
} from './inventory-stocktake.store';

export interface StocktakeLineResult {
  line: StocktakeLine;
  sheetVersion: number;
}

type InventoryCheck = Awaited<ReturnType<InventoryStocktakeSource['inspectPending']>>;

function sameLedgerItem(a: InventoryManagementItem, b: InventoryManagementItem) {
  // Compare values used by the stocktake, not expiring attachment URLs.
  return a.sku === b.sku && a.name === b.name && a.specification === b.specification &&
    a.brand === b.brand && a.primaryCategory === b.primaryCategory && a.secondaryCategory === b.secondaryCategory &&
    a.specialty === b.specialty && a.location === b.location && a.storageType === b.storageType &&
    a.unit === b.unit && a.quantity === b.quantity && a.managementNote === b.managementNote;
}

function untouched(line: StocktakeLine) {
  return line.status === 'draft' && (line.version === 1 || line.version === line.autoInventoryVersion) && !line.photos?.length &&
    line.actualQuantity === null && !line.confirmer && !line.note && !line.lastUndoneAt &&
    !line.quantityReviewRequired && line.sync?.status !== 'syncing';
}

@Injectable()
export class InventoryStocktakeService {
  onResultsQueued?: () => void;
  autoReconcile = false;
  private readonly pendingInventoryReads = new Map<string, {
    expiresAt: number;
    data: Promise<InventoryCheck>;
  }>();

  constructor(
    private readonly store: InventoryStocktakeStore,
    private readonly source: InventoryStocktakeSource,
    private readonly people: PurchaseApplicationService,
  ) {}

  private mutateResults<T>(key: string, fingerprint: string, action: (state: StocktakeLedger) => T): T {
    const result = this.store.mutate(key, fingerprint, action);
    this.onResultsQueued?.();
    return result;
  }
  async pendingQuantities(month: string, building: WarehouseBuilding, principal: AccessPrincipal,
    scope: StocktakeScope = 'sample', refresh = false): Promise<StocktakePendingQuantities> {
    const sheet = this.get(month, building, principal, scope);
    const pending = sheet?.status === 'open' && month === stocktakeMonth()
      ? sheet.lines.filter(line => line.status === 'draft') : [];
    if (!pending.length) return { rows: [], unavailable: 0, sheetVersion: sheet?.version };

    const inventoryRevisions = pending.map(line => [line.inventory.recordId, line.stockFingerprint, line.version]).sort();
    const key = JSON.stringify([month, building, scope, inventoryRevisions]);
    const now = Date.now();
    for (const [readKey, read] of this.pendingInventoryReads) {
      if (read.expiresAt <= now) this.pendingInventoryReads.delete(readKey);
    }
    let read = this.pendingInventoryReads.get(key);
    // Explicit refresh bypasses a completed cache entry while still sharing in-flight reads.
    if (!read || (refresh && read.expiresAt !== Infinity)) {
      const data = this.lineDependency('库存', async () => {
        const inventory = pending.map(line => line.inventory);
        const signal = AbortSignal.timeout(24_000);
        if (this.source.inspectPending) return this.source.inspectPending(inventory, signal);
        const items = await this.source.currentMany(inventory, undefined, {
          allowMissing: true, allowForbidden: true, skipInvalid: true, signal,
        });
        return {
          items: new Map(items.map(item => [item.recordId, item])),
          missing: new Set<string>(), forbidden: new Set<string>(),
          invalid: new Set<string>(), renumbered: new Set<string>(),
        };
      });
      const attempt = { expiresAt: Infinity, data };
      this.pendingInventoryReads.set(key, attempt);
      const expire = () => { attempt.expiresAt = Date.now() + 5_000; };
      void data.then(expire, expire);
      read = attempt;
    }
    const check = await read.data;
    if (this.autoReconcile) await this.reconcileInventory(month, pending, check);
    const latest = this.get(month, building, principal, scope);
    const reasons: Record<string, number> = {};
    const issues: Record<string, string> = Object.create(null);
    const current = latest?.status === 'open' ? latest.lines.filter(line => line.status === 'draft') : [];
    const rows = current.flatMap(line => {
      const old = line.inventory;
      const id = old.recordId;
      const item = check.items.get(id);
      let reason = '';
      if (check.missing.has(id)) reason = '源记录已删除';
      else if (check.forbidden.has(id)) reason = '无读取权限';
      else if (check.invalid.has(id) || !item || !Number.isFinite(item.quantity) || item.quantity < 0) reason = '库存数量无效';
      else if (item.building !== old.building || item.location !== old.location) reason = '楼栋或库位变更';
      else if (item.unit !== old.unit) reason = '单位变更';
      else if (item.specialty !== old.specialty) reason = '专业变更';
      else if (item.sku !== old.sku) reason = '类别号变更';
      else if (stocktakeFingerprint(old) !== line.stockFingerprint) reason = '盘点记录待核对';
      if (reason || !item) {
        issues[id] = reason;
        reasons[reason] = (reasons[reason] || 0) + 1;
        return [];
      }
      return [{ recordId: id, stockFingerprint: line.stockFingerprint, quantity: item.quantity }];
    });
    return { rows, unavailable: current.length - rows.length, reasons, issues, sheetVersion: latest?.version };
  }

  async reconcileCurrentMonth() {
    const month = stocktakeMonth();
    const sheets = this.store.read().sheets.filter(sheet => sheet.month === month);
    const pending = sheets
      .flatMap(sheet => [sheet, sheet.review])
      .flatMap(section => section?.status === 'open' ? section.lines.filter(line => line.status === 'draft') : []);
    if (!pending.length && !sheets.some(sheet => sheet.review?.status === 'open')) return;
    const check = await this.source.inspectPending(pending.map(line => line.inventory), AbortSignal.timeout(180_000), true);
    const known = new Set(sheets.flatMap(s => [...s.lines, ...(s.review?.lines || [])].map(l => l.inventory.recordId)));
    const additions = [...check.items.values()].filter(item => item.sku && !known.has(item.recordId) &&
      item.building !== '未配置' && Number.isFinite(item.quantity) && item.quantity >= 0);
    if (additions.length) this.appendInventory(month, additions);
    await this.reconcileInventory(month, pending, check);
  }

  // Preserve the original monthly draw. New stock belongs to the open review for its own building.
  private appendInventory(month: string, items: InventoryManagementItem[]) {
    const changed = this.store.update(state => {
      if (month !== stocktakeMonth()) return false;
      const sheets = state.sheets.filter(sheet => sheet.month === month);
      const known = new Set(sheets.flatMap(s => [...s.lines, ...(s.review?.lines || [])].map(l => l.inventory.recordId)));
      let changed = false;
      const now = new Date().toISOString();
      for (const sheet of sheets) {
        const review = sheet.review;
        if (review?.status !== 'open' || state.bulkJobs?.some(job => job.month === month &&
          job.building === sheet.building && ['queued', 'running'].includes(job.status))) continue;
        const before = review.lines.length;
        for (const inventory of items) {
          if (inventory.building !== sheet.building || known.has(inventory.recordId)) continue;
          const line: StocktakeLine = {
            inventory, reasons: [], movementIds: [], stockFingerprint: stocktakeFingerprint(inventory),
            version: 1, status: 'draft', updatedAt: now, confirmedAt: null, operatorFingerprint: null,
            actualQuantity: null, confirmer: null, note: '',
          };
          queueStocktakeResult(line);
          review.lines.push(line);
          known.add(inventory.recordId);
        }
        if (review.lines.length === before) continue;
        review.version++;
        sheet.inventoryCount += review.lines.length - before;
        changed = true;
      }
      return changed;
    });
    if (changed) this.onResultsQueued?.();
  }

  private async reconcileInventory(month: string, pending: StocktakeLine[], check: InventoryCheck) {
    if (month !== stocktakeMonth()) return;
    const candidates = pending.filter(line => {
      const id = line.inventory.recordId;
      if (check.forbidden.has(id) || check.invalid.has(id)) return false;
      if (check.missing.has(id)) return untouched(line);
      const item = check.items.get(id);
      return item && item.recordId === id && item.sku && item.building === line.inventory.building &&
        Number.isFinite(item.quantity) && item.quantity >= 0 && !sameLedgerItem(line.inventory, item);
    });
    if (!candidates.length) return;
    // Require a readable source and an independent second check before removing a draft.
    const missing = candidates.filter(line => check.missing.has(line.inventory.recordId));
    const verified = missing.length && check.items.size
      ? (await this.source.inspectPending(missing.map(line => line.inventory), AbortSignal.timeout(24_000))).missing
      : new Set<string>();
    const originals = new Map(candidates.map(line => [line.inventory.recordId, line]));
    if (!verified.size && candidates.length === missing.length) return;
    const changed = this.store.update(state => {
      let changed = false;
      const now = new Date().toISOString();
      if (month !== stocktakeMonth()) return false;
      for (const sheet of state.sheets) {
        if (sheet.month !== month || state.bulkJobs?.some(job => job.month === month &&
            job.building === sheet.building && ['queued', 'running'].includes(job.status))) continue;
        for (const section of [sheet, sheet.review]) {
          if (!section || section.status !== 'open') continue;
          let updated = false;
          section.lines = section.lines.filter(line => {
            const id = line.inventory.recordId;
            const before = originals.get(id);
            if (!before || line.status !== 'draft' || line.sync?.status === 'syncing' || line.version !== before.version ||
                line.stockFingerprint !== before.stockFingerprint || line.inventory.building !== sheet.building ||
                stocktakeFingerprint(line.inventory) !== line.stockFingerprint) return true;
            if (verified.has(id)) {
              if (!untouched(line) || state.resultCreation?.ids.includes(id) ||
                  section.latestBulk?.failures?.some(failure => failure.recordId === id)) return true;
              (sheet.removedInventory ??= []).push({ recordId: id, at: now });
              sheet.inventoryCount = Math.max(0, sheet.inventoryCount - 1);
              updated = true;
              return false;
            }
            const item = check.items.get(id);
            if (item && item.building === sheet.building && !check.missing.has(id)) {
              const blank = untouched(line);
              if (line.inventory.unit !== item.unit && line.actualQuantity !== null) {
                line.previousCount = { quantity: line.actualQuantity, unit: line.inventory.unit };
                line.actualQuantity = null;
                line.quantityReviewRequired = true;
              }
              line.inventory = item;
              line.stockFingerprint = stocktakeFingerprint(line.inventory);
              line.updatedAt = now;
              line.version++;
              if (blank) line.autoInventoryVersion = line.version;
              queueStocktakeResult(line);
              updated = true;
            }
            return true;
          });
          if (!updated) continue;
          section.version++;
          if (!section.lines.length) {
            section.status = 'completed';
            section.completedAt = now;
          }
          changed = true;
        }
      }
      return changed;
    });
    if (changed) this.onResultsQueued?.();
  }

  private bookQuantity(line: StocktakeLine, expected?: number): number {
    if (expected === undefined) return line.inventory.quantity;
    if (!Number.isFinite(expected) || expected < 0) throw new BadRequestException('台账数量无效，请刷新后重试');
    return expected;
  }

  private bookFingerprint(line: StocktakeLine, quantity: number): string {
    return quantity === line.inventory.quantity ? line.stockFingerprint : stocktakeFingerprint({ ...line.inventory, quantity });
  }

  searchPeople(query: string, limit: number, principal: AccessPrincipal) {
    if (!stocktakeBuildings(principal).length) throw new ForbiddenException('无库存盘点权限');
    // Personnel identity is independent of the stock item's authorized scope.
    return this.people.searchApplicants({ query, limit }, false);
  }

  overview(month: string, principal: AccessPrincipal): StocktakeOverview {
    validateStocktakeMonth(month);
    const state = this.store.read();
    return {
      month,
      historyStartedAt: state.historyStartedAt,
      buildings: stocktakeBuildings(principal).map((building) => {
        const sheet = state.sheets.find(
          (s) => s.month === month && s.building === building,
        );
        return {
          building,
          ...this.progress(this.scopedView(sheet, principal)),
          review: this.progress(this.scopedView(sheet?.review, principal)),
        };
      }),
    };
  }
  get(
    month: string,
    building: WarehouseBuilding,
    principal: AccessPrincipal,
    scope: StocktakeScope = 'sample',
  ): StocktakeSheet | null {
    validateStocktakeMonth(month);
    assertStocktakeScope(principal, building);
    this.validateScope(scope);
    const state = this.store.read();
    const sheet = state.sheets.find(
      (s) => s.month === month && s.building === building,
    );
    if (!sheet || (scope === 'review' && !sheet.review)) return null;
    const { review, ...sample } = sheet;
    const result = { ...sample, ...(scope === 'review' ? review : {}), scope };
    const job = state.bulkJobs
            ?.slice()
            .reverse()
            .find(
              (j) =>
                (j.scope || 'review') === scope &&
                j.month === month &&
                j.building === building &&
                j.status !== 'success' && (!isProfessionalBusinessPrincipal(principal) || (j.principal.accountId === principal.accountId && JSON.stringify(j.principal.specialties) === JSON.stringify(principal.specialties))),
            );
    if (job && job.request?.expectedVersion === result.version) {
      const { id, status, count, attempts, createdAt, updatedAt, error } = job;
      result.bulkTask = {
        id,
        scope,
        month,
        building,
        status,
        count,
        attempts,
        createdAt,
        updatedAt,
        error,
        confirmer: job.request.confirmer,
      };
      const overrides = new Map(job.request.lines.map((l) => [l.recordId, l]));
      result.lines = result.lines.map((line) => {
        const draft = overrides.get(line.inventory.recordId);
        return line.status === 'draft' &&
          draft?.expectedVersion === line.version
          ? {
              ...line,
              actualQuantity: draft.actualQuantity ?? line.actualQuantity,
              confirmer: draft.confirmer || line.confirmer,
              note: draft.note,
            }
          : line;
      });
    }
    return this.scopedView(result, principal)!;
  }
  async start(
    request: StocktakeWriteRequest,
    principal: AccessPrincipal,
    actor: string,
  ): Promise<StocktakeSheet> {
    this.validateWrite(request, principal);
    const fp = this.fingerprint('start', request, actor);
    const replay = this.store.replay<StocktakeSheet>(
      request.clientMutationId,
      fp,
    );
    if (replay) return this.scopedView(replay, principal)!;
    const existing = this.get(
      request.month,
      request.building,
      principal,
      request.scope,
    );
    if (existing) return existing;
    const snapshot = await this.source.snapshot(request.building, request.month);
    this.createSheet(request, snapshot, request.clientMutationId, fp);
    return this.get(request.month, request.building, principal, request.scope)!;
  }

  generateMissing(
    month: string,
    building: WarehouseBuilding,
    snapshot: Awaited<ReturnType<InventoryStocktakeSource['snapshot']>>,
  ): StocktakeSheet {
    const request = {
      month,
      building,
      clientMutationId: `generated-v2-${month}-${building}`,
    };
    validateStocktakeMonth(month);
    if (month !== stocktakeMonth())
      throw new BadRequestException('仅可生成本月盘点');
    return this.createSheet(
      request,
      snapshot,
      request.clientMutationId,
      this.fingerprint('generate', { month, building }, 'system'),
    );
  }

  private createSheet(
    request: StocktakeWriteRequest,
    snapshot: Awaited<ReturnType<InventoryStocktakeSource['snapshot']>>,
    key: string,
    fp: string,
  ): StocktakeSheet {
    const quantityError = snapshot.quantityErrors?.get(request.building);
    if (quantityError) throw new BadRequestException(quantityError);
    const items = snapshot.items.filter((i) => i.building === request.building);
    if (new Set(items.map((i) => i.recordId)).size !== items.length)
      throw new BadRequestException('库存清单存在重复条目，请核对台账');
    return this.mutateResults(key, fp, (state) => {
      const current = state.sheets.find(
        (s) => s.month === request.month && s.building === request.building,
      );
      if (current?.review) return current;
      const now = new Date().toISOString(),
        seed = randomUUID();
      const review = (sample: StocktakeSheet) => {
        const selected = new Set(sample.lines.map((l) => l.inventory.recordId));
        return {
          status: 'open' as const,
          version: 1,
          createdAt: now,
          completedAt: null,
          lines: snapshot.items
            .filter(
              (i) =>
                i.building === request.building && !selected.has(i.recordId),
            )
            .map((inventory) => ({
              inventory,
              reasons: [],
              movementIds: [],
              stockFingerprint: stocktakeFingerprint(inventory),
              version: 1,
              status: 'draft' as const,
              updatedAt: now,
              confirmedAt: null,
              operatorFingerprint: null,
              actualQuantity: null,
              confirmer: null,
              note: '',
            })),
        };
      };
      if (current) {
        current.review = review(current);
        current.review.lines.forEach((line) => queueStocktakeResult(line, key));
        return current;
      }
      const selection = selectStocktakeItems({
        ...request,
        ...snapshot,
        seed,
        history: state.sheets.map((s) => ({
          month: s.month,
          building: s.building,
          recordIds: s.lines.map((l) => l.inventory.recordId),
        })),
      });
      state.historyStartedAt ||= now;
      const sheet: StocktakeSheet = {
        month: request.month,
        building: request.building,
        status: 'open',
        version: 1,
        createdAt: now,
        completedAt: null,
        historyStartedAt: state.historyStartedAt,
        seed,
        algorithm: 'sha256-rank-v1',
        inventoryCount: snapshot.items.filter(
          (i) => i.building === request.building,
        ).length,
        randomTarget: selection.randomTarget,
        shortfall: selection.shortfall,
        excludedRecordIds: selection.excludedRecordIds,
        lines: selection.selected.map((s) => ({
          inventory: s.item,
          reasons: s.reasons,
          movementIds: s.movementIds,
          stockFingerprint: stocktakeFingerprint(s.item),
          version: 1,
          status: 'draft',
          updatedAt: now,
          confirmedAt: null,
          operatorFingerprint: null,
          actualQuantity: null,
          confirmer: null,
          note: '',
        })),
      };
      sheet.review = review(sheet);
      [...sheet.lines, ...sheet.review.lines].forEach((line) =>
        queueStocktakeResult(line, key),
      );
      state.sheets.push(sheet);
      return sheet;
    });
  }
  async confirmReview(
    request: StocktakeBulkRequest,
    principal: AccessPrincipal,
    actor: string,
  ): Promise<StocktakeSheet> {
    this.validateWrite(request, principal);
    if (request.scope !== 'review' && !(request.scope === 'sample' && request.balance === true))
      throw new BadRequestException('仅库存核盘支持一键确认');
    if (!request.confirmer?.recordId || !request.confirmer.openId)
      throw new BadRequestException('请从在职员工中选择批量确认人');
    const fp = this.fingerprint('bulk-confirm', request, actor);
    const replay = this.store.replay<StocktakeSheet>(
      request.clientMutationId,
      fp,
    );
    if (replay) return this.scopedView(replay, principal)!;
    const pending = this.assertReviewRequest(request, principal);
    const overrides = new Map(request.lines.map((l) => [l.recordId, l]));
    const people = new Map<
      string,
      Awaited<
        ReturnType<PurchaseApplicationService['resolveApplicantForBuilding']>
      >
    >();
    const values = [];
    const bulkPerson = await this.reviewDependency('人员', () => this.people.resolveApplicantForBuilding(
      request.confirmer,
      true,
    ));
    if (!bulkPerson)
      throw new BadRequestException('批量确认人已失效，请重新选择在职员工');
    people.set(`${bulkPerson.recordId}:${bulkPerson.openId}`, bulkPerson);
    const failures: StocktakeBulkFailure[] = [];
    const draftOk: typeof values = [];
    for (const line of pending) {
      const override = overrides.get(line.inventory.recordId)!;
      const person = override.confirmer || line.confirmer || request.confirmer;
      const recordId = line.inventory.recordId;
      const name = line.inventory.name;
      if (line.quantityReviewRequired && override.actualQuantity == null && line.actualQuantity == null) {
        failures.push({ recordId, name, reason: '计数单位已变化，请按新单位重新填写实际数量' });
        continue;
      }
      if (!person?.recordId || !person.openId) {
        failures.push({ recordId, name, reason: '请从在职员工中选择确认人' });
        continue;
      }
      const key = `${person.recordId}:${person.openId}`;
      if (!people.has(key))
        people.set(
          key,
          await this.reviewDependency('人员', () => this.people.resolveApplicantForBuilding(person, true)),
        );
      const canonical = people.get(key);
      if (!canonical) {
        failures.push({ recordId, name, reason: '确认人已失效，请重新选择在职员工' });
        continue;
      }
      const bookQuantity = this.bookQuantity(line, override.expectedBookQuantity);
      const value = {
        actualQuantity:
          override.actualQuantity ??
          line.actualQuantity ??
          bookQuantity,
        confirmer: canonical,
        note: override.note,
      };
      try {
        validateStocktakeDraft({
          ...value,
          bookQuantity,
        });
      } catch (error) {
        failures.push({ recordId, name, reason: (error as Error).message });
        continue;
      }
      draftOk.push({ line, value, bookQuantity });
    }
    // Per-line isolation: one stale/conflicting line no longer aborts the whole
    // batch. Stock version is re-checked only for lines that passed person/draft
    // validation; every per-line check is preserved (never weakened).
    if (draftOk.length) {
      const stocks = await this.reviewDependency('库存', () => this.source.currentMany(
        draftOk.map((entry) => entry.line.inventory),
        isProfessionalBusinessPrincipal(principal) ? principal : undefined,
        { allowMissing: true },
      ));
      const current = new Map(stocks.map((i) => [i.recordId, i]));
      for (const entry of draftOk) {
        const stock = current.get(entry.line.inventory.recordId);
        if (!stock || stock.specialty !== entry.line.inventory.specialty ||
            stocktakeFingerprint(stock) !== this.bookFingerprint(entry.line, entry.bookQuantity)) {
          failures.push({
            recordId: entry.line.inventory.recordId,
            name: entry.line.inventory.name,
            reason: stock
              ? '库存已变化，请更新台账数量并重新核查'
              : '原库存台账已找不到，请核对该条记录',
          });
          continue;
        }
        values.push(entry);
      }
    }
    if (!values.length) {
      const reasons = failures.slice(0, 3)
        .map(({ name, reason }) => `${name}（${reason}）`)
        .join('；');
      throw new ConflictException(
        `本次 ${failures.length} 项均未确认：${reasons}${failures.length > 3 ? '；请刷新清单逐项核查' : ''}`,
      );
    }
    return this.mutateResults(request.clientMutationId, fp, (state) => {
      const sheet = this.findSheet(state, request);
      if (
        sheet.version !== request.expectedVersion ||
        sheet.status === 'completed'
      )
        throw new ConflictException('核盘记录已更新，请刷新后重试');
      const now = new Date().toISOString();
      const batch = {
        id: randomUUID(),
        month: request.month,
        building: request.building,
        count: values.length,
        confirmer: bulkPerson,
        confirmedAt: now,
        status: 'confirmed' as const,
        undoneAt: null,
        actor,
        undoneBy: null,
        ...(failures.length ? { failures } : {}),
        before: values.map(({ line }) => {
          const override = overrides.get(line.inventory.recordId)!;
          return {
            recordId: line.inventory.recordId,
            confirmedVersion: line.version + 1,
            actualQuantity: override.actualQuantity ?? line.actualQuantity,
            confirmer: override.confirmer || line.confirmer,
            note: override.note,
          };
        }),
      };
      const byId = new Map(sheet.lines.map(line => [line.inventory.recordId, line]));
      for (const { line: previous, value, bookQuantity } of values) {
        const line = byId.get(previous.inventory.recordId);
        if (
          !line ||
          line.status !== 'draft' ||
          line.version !== previous.version
        )
          throw new ConflictException('核盘清单已变化，请刷新后重试');
        assertProfessionalRecordScope(principal, line.inventory.specialty, line.inventory.building);
        Object.assign(line, value, {
          note: value.note.trim(),
          status: 'confirmed',
          confirmedAt: now,
          updatedAt: now,
          operatorFingerprint: actor,
          version: line.version + 1,
        });
        line.inventory = { ...line.inventory, quantity: bookQuantity };
        line.stockFingerprint = stocktakeFingerprint(line.inventory);
        delete line.quantityReviewRequired;
        queueStocktakeResult(line, request.clientMutationId);
      }
      (state.bulkBatches ||= []).push(batch);
      sheet.latestBulk = this.bulkSummary(batch);
      sheet.version++;
      const base = state.sheets.find(
        (s) => s.month === request.month && s.building === request.building,
      )!;
      const { review, ...sample } = base;
      return this.scopedView({ ...sample, ...(request.scope === 'review' ? review : {}), scope:request.scope }, principal, batch)!;
    });
  }
  reviewFingerprint(request: StocktakeBulkRequest, actor: string) {
    return this.fingerprint('bulk-confirm', request, actor);
  }
  private async reviewDependency<T>(stage: '人员' | '库存', operation: () => Promise<T>): Promise<T> {
    try { return await operation(); }
    catch (error) {
      if (error instanceof HttpException) throw error;
      const code = (error as { code?: unknown } | null)?.code;
      const reason = code === 'ECONNABORTED' || code === 'ETIMEDOUT' ? '超时' : '暂不可用';
      throw new ServiceUnavailableException(`${stage}核查${reason}，未确认任何条目，请保留草稿并重试`);
    }
  }
  assertReviewRequest(
    request: StocktakeBulkRequest,
    principal: AccessPrincipal,
    state = this.store.read(),
  ) {
    this.validateWrite(request, principal);
    if (request.scope !== 'review' && !(request.scope === 'sample' && request.balance === true))
      throw new BadRequestException('仅库存核盘支持一键确认');
    if (!request.confirmer?.recordId || !request.confirmer.openId)
      throw new BadRequestException('请从在职员工中选择批量确认人');
    const sheet = this.findSheet(state, request);
    if (
      sheet.status === 'completed' ||
      sheet.version !== request.expectedVersion
    )
      throw new ConflictException('核盘记录已更新，请刷新后重试');
    if (
      !Array.isArray(request.lines) ||
      !request.lines.length ||
      request.lines.length > sheet.lines.length ||
      request.lines.some((l) => !l || typeof l.recordId !== 'string' || !l.recordId.trim()) ||
      new Set(request.lines.map((l) => l.recordId)).size !== request.lines.length
    )
      throw new BadRequestException('核盘清单已变化，请刷新后重试');
    // The request enumerates the selected records across all filtered pages.
    // Never substitute all drafts or silently drop an invalid member.
    const owned = new Map(this.ownedLines(sheet.lines, principal).map(line => [line.inventory.recordId, line]));
    const pending: StocktakeLine[] = [];
    for (const value of request.lines) {
      const line = owned.get(value.recordId);
      if (!line || line.status !== 'draft' || value.expectedVersion !== line.version)
        throw new ConflictException('核盘清单已变化，请刷新后重试');
      if (request.balance && (line.actualQuantity !== null || line.confirmer || line.note || line.quantityReviewRequired ||
          value.actualQuantity !== null || value.confirmer || value.note !== '' ||
          !Number.isFinite(value.expectedBookQuantity))) {
        throw new ConflictException('已填写、待核对或缺少账面数量的条目不能一键盘平，请刷新清单');
      }
      assertProfessionalRecordScope(principal, line.inventory.specialty, line.inventory.building);
      pending.push(line);
      try {
        const bookQuantity = this.bookQuantity(line, value.expectedBookQuantity);
        validateStocktakeDraft({
          actualQuantity:
            value.actualQuantity ??
            line.actualQuantity ??
            bookQuantity,
          confirmer: value.confirmer || line.confirmer || request.confirmer,
          note: value.note,
          bookQuantity,
        });
      } catch (error) {
        throw new BadRequestException(
          `${line.inventory.name}：${(error as Error).message}`,
        );
      }
    }
    return pending;
  }

  undoReview(
    request: StocktakeUndoRequest,
    principal: AccessPrincipal,
    actor: string,
  ): StocktakeSheet | Promise<StocktakeSheet> {
    this.validateWrite(request, principal);
    this.assertNoPendingBulk(request);
    if (!['sample','review'].includes(request.scope) || typeof request.batchId !== 'string')
      throw new BadRequestException('撤销批次无效');
    const fp = this.fingerprint('bulk-undo', request, actor);
    const apply = () => this.mutateResults(request.clientMutationId, fp, (state) => {
      const sheet = this.findSheet(state, request);
      const batch = state.bulkBatches?.find(
        (b) =>
          b.id === request.batchId &&
          b.month === request.month &&
          b.building === request.building,
      );
      if (
        !batch ||
        sheet.latestBulk?.id !== batch.id ||
        batch.status !== 'confirmed' ||
        sheet.version !== request.expectedVersion
      )
        throw new ConflictException('仅可撤销最近一次批量确认，请刷新后重试');
      const now = new Date().toISOString();
      for (const before of batch.before) {
        const line = sheet.lines.find(
          (l) => l.inventory.recordId === before.recordId,
        );
        if (
          !line ||
          line.status !== 'confirmed' ||
          line.version !== before.confirmedVersion
        )
          throw new ConflictException('批次条目已变化，未执行撤销');
        assertProfessionalRecordScope(principal, line.inventory.specialty, line.inventory.building);
        Object.assign(line, {
          actualQuantity: before.actualQuantity,
          confirmer: before.confirmer,
          note: before.note,
          status: 'draft',
          confirmedAt: null,
          operatorFingerprint: null,
          updatedAt: now,
          lastUndoneAt: now,
          version: line.version + 1,
        });
        queueStocktakeResult(line, request.clientMutationId);
      }
      batch.status = 'undone';
      batch.undoneAt = now;
      batch.undoneBy = actor;
      sheet.latestBulk = this.bulkSummary(batch);
      sheet.status = 'open';
      sheet.completedAt = null;
      sheet.version++;
      const base = state.sheets.find(
        (s) => s.month === request.month && s.building === request.building,
      )!;
      const { review, ...sample } = base;
      return this.scopedView({ ...sample, ...(request.scope === 'review' ? review : {}), scope:request.scope }, principal)!;
    });
    if (!isProfessionalBusinessPrincipal(principal)) return apply();
    const state = this.store.read(), sheet = this.findSheet(state, request);
    const batch = state.bulkBatches?.find(item => item.id === request.batchId && item.month === request.month && item.building === request.building);
    const inventory = (batch?.before || []).map(before => sheet.lines.find(line => line.inventory.recordId === before.recordId)?.inventory);
    if (!inventory.length || inventory.some(item => !item)) throw new ConflictException('批次条目已变化，未执行撤销');
    for (const item of inventory) assertProfessionalRecordScope(principal, item?.specialty, item?.building);
    return this.source.currentMany(inventory as NonNullable<typeof inventory[number]>[], principal).then(apply);
  }

  private bulkSummary(
    batch: NonNullable<StocktakeLedger['bulkBatches']>[number],
  ) {
    const { id, count, confirmer, confirmedAt, status, undoneAt, failures } = batch;
    return { id, count, confirmer, confirmedAt, status, undoneAt, ...(failures?.length ? { failures } : {}) };
  }
  retrySync(
    request: StocktakeWriteRequest,
    principal: AccessPrincipal,
    actor: string,
    sync?: InventoryStocktakeResultsSync,
  ) {
    this.validateWrite(request, principal, true);
    if (!sync) throw new BadRequestException('盘点同步服务不可用');
    const fp = this.fingerprint('retry-sync', request, actor);
    this.mutateResults(request.clientMutationId, fp, (state) => {
      const sheet = this.findSheet(state, request);
      for (const line of this.ownedLines(sheet.lines, principal))
        if (stocktakeLineSyncStatus(line) === 'error')
          queueStocktakeResult(line, request.clientMutationId);
      return { accepted: true };
    });
    if (!this.onResultsQueued) sync.kick();
    return sync.summary(
      request.month,
      request.building,
      request.scope || 'sample',
      principal,
    );
  }

  async writeLine(
    request: StocktakeLineRequest,
    principal: AccessPrincipal,
    actor: string,
    mode: 'draft' | 'confirm' | 'refresh',
  ): Promise<StocktakeLineResult> {
    this.validateWrite(request, principal);
    if (!request.recordId || !Number.isSafeInteger(request.expectedVersion))
      throw new BadRequestException('盘点条目或版本无效');
    const fp = this.fingerprint(mode, request, actor);
    const state = this.store.read();
    const replay = this.store.replay<StocktakeLineResult>(
      request.clientMutationId,
      fp,
      state,
    );
    if (replay) return replay;
    this.assertNoPendingBulk(request, state);
    const initial = this.findLine(state, request);
    assertProfessionalRecordScope(principal, initial.line.inventory.specialty, initial.line.inventory.building);
    if (mode !== 'refresh') {
      if (
        request.actualQuantity !== null &&
        (typeof request.actualQuantity !== 'number' ||
          !Number.isFinite(request.actualQuantity) ||
          request.actualQuantity < 0 ||
          request.actualQuantity > 1e12 ||
          Math.abs(
            request.actualQuantity * 1000 -
              Math.round(request.actualQuantity * 1000),
          ) > 0.00001)
      )
        throw new BadRequestException('实际数量须为非负数，最多三位小数');
      if (typeof request.note !== 'string' || request.note.length > 1000)
        throw new BadRequestException('差异说明最多1000字');
    }
    const bookQuantity = this.bookQuantity(initial.line, mode === 'confirm' ? request.expectedBookQuantity : undefined);
    if (mode === 'confirm')
      validateStocktakeDraft({
        ...request,
        bookQuantity,
      });
    const professional = isProfessionalBusinessPrincipal(principal);
    const confirmer = request.confirmer;
    const [canonicalPerson, current] = await Promise.all([
      mode !== 'refresh' && confirmer
        ? this.lineDependency('人员', () => this.people.resolveApplicantForBuilding(confirmer, mode === 'confirm'))
        : confirmer,
      mode === 'confirm' || mode === 'refresh' || professional
        ? this.lineDependency('库存', () => this.source.current(initial.line.inventory, ...(professional ? [principal] : [])))
        : initial.line.inventory,
    ]);
    if (mode !== 'refresh' && confirmer && !canonicalPerson)
      throw new BadRequestException('确认人已失效，请重新选择在职员工');
    assertProfessionalRecordScope(principal, current.specialty, current.building);
    if (
      mode === 'confirm' &&
      (current.specialty !== initial.line.inventory.specialty ||
        stocktakeFingerprint(current) !== this.bookFingerprint(initial.line, bookQuantity))
    )
      throw new ConflictException('库存已变化，请更新台账数量并重新核查');
    return this.mutateResults(request.clientMutationId, fp, (state) => {
      this.assertNoPendingBulk(request, state);
      const { sheet, line } = this.findLine(state, request);
      const now = new Date().toISOString();
      if (mode === 'refresh') {
        if (line.inventory.unit !== current.unit && line.actualQuantity !== null) {
          line.previousCount = { quantity: line.actualQuantity, unit: line.inventory.unit };
          line.actualQuantity = null;
          line.quantityReviewRequired = true;
        }
        line.inventory = current;
        line.stockFingerprint = stocktakeFingerprint(current);
      } else {
        line.actualQuantity = request.actualQuantity;
        if (request.actualQuantity !== null) {
          delete line.quantityReviewRequired;
          delete line.previousCount;
        }
        line.confirmer = canonicalPerson;
        line.note = request.note.trim();
      }
      line.version++;
      line.updatedAt = now;
      sheet.version++;
      if (mode === 'confirm') {
        line.inventory = { ...line.inventory, quantity: bookQuantity };
        line.stockFingerprint = stocktakeFingerprint(line.inventory);
        line.status = 'confirmed';
        line.confirmedAt = now;
        line.operatorFingerprint = actor;
      }
      queueStocktakeResult(line, request.clientMutationId);
      return { line, sheetVersion: sheet.version };
    });
  }
  private async lineDependency<T>(stage: '人员' | '库存', read: () => Promise<T>): Promise<T> {
    let timer: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        read(),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new ServiceUnavailableException(
            `${stage}核查超时，请保留草稿并重试`,
          )), 25_000);
        }),
      ]);
    } catch (error) {
      if (error instanceof HttpException) throw error;
      const code = (error as { code?: unknown } | null)?.code;
      const reason = code === 'ECONNABORTED' || code === 'ETIMEDOUT' ? '超时' : '暂不可用';
      throw new ServiceUnavailableException(`${stage}核查${reason}，请保留草稿并重试`);
    } finally {
      clearTimeout(timer);
    }
  }
  async complete(
    request: StocktakeCompleteRequest,
    principal: AccessPrincipal,
    actor: string,
  ) {
    this.validateWrite(request, principal);
    this.assertNoPendingBulk(request);
    if (isProfessionalBusinessPrincipal(principal)) {
      const owned = this.ownedLines(this.findSheet(this.store.read(), request).lines, principal);
      await this.source.currentMany(owned.map(line => line.inventory), principal);
    }
    const fp = this.fingerprint('complete', request, actor);
    return this.store.mutate(request.clientMutationId, fp, (state) => {
      const sheet = this.findSheet(state, request);
      if (sheet.version !== request.expectedVersion)
        throw new ConflictException('盘点记录已更新，请重新加载');
      const owned = this.ownedLines(sheet.lines, principal);
      if (!owned.length || owned.some(l => l.status !== 'confirmed'))
        throw new BadRequestException('仍有未确认条目');
      if (sheet.status === 'completed')
        return {
          status: sheet.status,
          version: sheet.version,
          completedAt: sheet.completedAt,
        };
      if (isProfessionalBusinessPrincipal(principal) && sheet.lines.some(l => l.status !== 'confirmed')) return { status: 'completed' as const, version: sheet.version, completedAt: new Date().toISOString() };
      sheet.status = 'completed';
      sheet.completedAt = new Date().toISOString();
      sheet.version++;
      return {
        status: sheet.status,
        version: sheet.version,
        completedAt: sheet.completedAt,
      };
    });
  }
  private ownedLines(lines: StocktakeLine[], principal: AccessPrincipal) {
    return filterProfessionalRecords(principal, lines, line => line.inventory.specialty);
  }
  private scopedView<T extends { lines: StocktakeLine[]; status: 'open' | 'completed'; shortfall?: number; latestBulk?: StocktakeBulkSummary }>(
    sheet: T | undefined,
    principal: AccessPrincipal & { lighthouseWholeBuildingHistory?: boolean },
    committedBatch?: NonNullable<StocktakeLedger['bulkBatches']>[number],
  ): T | undefined {
    if (!sheet || !isProfessionalBusinessPrincipal(principal)) return sheet;
    const lines = this.ownedLines(sheet.lines, principal);
    const wholeHistory = principal.lighthouseWholeBuildingHistory === true && lines.length === sheet.lines.length;
    const result = {
      ...sheet,
      lines,
      shortfall: wholeHistory ? sheet.shortfall : 0,
      status: wholeHistory ? sheet.status : (lines.length > 0 && lines.every(line => line.status === 'confirmed') ? 'completed' as const : 'open' as const),
    };
    if (!sheet.latestBulk) return result;
    const batch = committedBatch?.id === sheet.latestBulk.id
      ? committedBatch
      : this.store.read().bulkBatches?.find(entry => entry.id === sheet.latestBulk?.id);
    const visibleIds = new Set(lines.map(line => line.inventory.recordId));
    if (!batch || batch.before.some(before => !visibleIds.has(before.recordId))) {
      delete result.latestBulk;
    } else {
      const failures = sheet.latestBulk.failures?.filter(failure => visibleIds.has(failure.recordId));
      result.latestBulk = {
        ...sheet.latestBulk,
        recordIds: batch.before.map(before => before.recordId),
        failures: failures?.length ? failures : undefined,
      };
    }
    return result;
  }
  private findSheet(state: StocktakeLedger, request: StocktakeWriteRequest) {
    const sheet = state.sheets.find(
      (s) => s.month === request.month && s.building === request.building,
    );
    if (!sheet) throw new NotFoundException('本月盘点清单尚未生成');
    if (request.scope === 'review') {
      if (!sheet.review)
        throw new NotFoundException('本月库存核盘清单尚未生成');
      return sheet.review;
    }
    return sheet;
  }
  private findLine(state: StocktakeLedger, request: StocktakeLineRequest) {
    const sheet = this.findSheet(state, request);
    if (sheet.status === 'completed')
      throw new ConflictException('本楼盘点已完成');
    const line = sheet.lines.find(
      (l) => l.inventory.recordId === request.recordId,
    );
    if (!line) throw new NotFoundException('盘点条目不存在');
    if (line.version !== request.expectedVersion || line.status === 'confirmed')
      throw new ConflictException('该条目已更新，请重新加载后核对');
    return { sheet, line };
  }
  private validateWrite(
    request: StocktakeWriteRequest,
    principal: AccessPrincipal,
    allowHistoricalSync = false,
  ) {
    if (!request || typeof request !== 'object')
      throw new BadRequestException('盘点请求无效');
    assertStocktakeScope(principal, request.building);
    this.validateScope(request.scope);
    validateStocktakeMonth(request.month);
    if (!allowHistoricalSync && request.month !== stocktakeMonth())
      throw new BadRequestException('仅可操作本月盘点');
    if (
      typeof request.clientMutationId !== 'string' ||
      !/^[a-zA-Z0-9_-]{8,128}$/.test(request.clientMutationId)
    )
      throw new BadRequestException('缺少有效变更号');
  }
  private validateScope(scope: unknown) {
    if (scope !== undefined && scope !== 'sample' && scope !== 'review')
      throw new BadRequestException('盘点类型无效');
  }
  private progress(sheet?: {
    lines: StocktakeLine[];
    status: 'open' | 'completed';
    shortfall?: number;
  }): StocktakeProgress {
    const confirmed =
      sheet?.lines.filter((l) => l.status === 'confirmed') || [];
    const surplus = confirmed.filter(
      (l) =>
        l.actualQuantity !== null &&
        l.actualQuantity - l.inventory.quantity > 0.000001,
    ).length;
    const shortage = confirmed.filter(
      (l) =>
        l.actualQuantity !== null &&
        l.inventory.quantity - l.actualQuantity > 0.000001,
    ).length;
    return {
      total: sheet?.lines.length || 0,
      confirmed: confirmed.length,
      differences: surplus + shortage,
      surplus,
      shortage,
      matched: confirmed.length - surplus - shortage,
      status: sheet?.status || 'not_started',
      shortfall: sheet?.shortfall || 0,
    };
  }
  private assertNoPendingBulk(request: StocktakeWriteRequest, state?: StocktakeLedger) {
    if (
      (state ?? this.store.read())
        .bulkJobs?.some(
          (job) =>
            (job.scope || 'review') === (request.scope || 'sample') &&
            job.month === request.month &&
            job.building === request.building &&
            ['queued', 'running'].includes(job.status),
        )
    )
      throw new ConflictException('本楼批量确认处理中，请先查询处理结果');
  }
  private fingerprint(action: string, request: unknown, actor: string) {
    if (!actor) throw new BadRequestException('登录身份已失效');
    return createHash('sha256')
      .update(JSON.stringify([action, actor, request]))
      .digest('hex');
  }
}
