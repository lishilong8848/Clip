import { stocktakeMutationId } from '../../runtime';
import {
  useCallback,
  useDeferredValue,
  useEffect,
  useMemo,
  useRef,
  useState,
} from 'react';
import {
  ArrowLeft,
  ChevronLeft,
  ChevronRight,
  ClipboardCheck,
  BellRing,
  Download,
  Loader2,
  RefreshCw,
  ListRestart,
  Search,
} from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Card, CardHeader } from '@/components/ui/card';
import { Badge } from '@/components/ui/badge';
import {
  Dialog,
  DialogContent,
  DialogTitle,
  DialogDescription,
  DialogFooter,
} from '@/components/ui/dialog';
import { StocktakeHeader } from '../../Header';
import {
  WAREHOUSE_BUILDINGS,
  type WarehouseBuilding,
} from '@shared/inventory-management.interface';
import type { PurchaseApplicationApplicant } from '@shared/purchase-application.interface';
import type {
  StocktakeLine,
  StocktakeOverview,
  StocktakeSheet,
  StocktakePhoto,
  StocktakeGeneration,
  StocktakeScope,
  StocktakeSyncSummary,
  StocktakePendingQuantities,
} from '@shared/inventory-stocktake.interface';
import {
  searchStocktakePeople,
  completeStocktake,
  getStocktakeOverview,
  getStocktakeExport,
  getStocktakeSheet,
  getStocktakePendingQuantities,
  generateStocktake,
  notifyStocktake,
  isStocktakeTimeout,
  type StocktakeNotifyRequest,
  type StocktakeNotifyResult,
  getStocktakeSync,
  retryStocktakeSync,
  type StocktakePhotoTarget,
} from './inventory-stocktake.api';
import {
  filterStocktakeLines,
  hasStocktakeDifference,
  matchesStocktakeProfession,
  stocktakeError,
  stocktakeCurrentMonth,
  stocktakeGenerationErrors,
  groupStocktakeLines,
  stocktakeGroupPage,
  reconcileStocktakeSheet,
  retainStocktakePhotos,
  stocktakeSheetIdentity,
  type StocktakeFilter,
} from './inventory-stocktake.logic';
import {
  InventoryStocktakeRow,
  type StocktakeLocalDraft,
} from './InventoryStocktakeRow';

import { StocktakeMonthPicker } from './StocktakeMonthPicker';
import { StocktakeBulkDialog } from './StocktakeBulkDialog';
import { StocktakeDraftJournal } from './stocktake-draft-journal';
import { StocktakeUndoDialog } from './StocktakeUndoDialog';
import { useAccess } from '@/access/AccessProvider';
import { PROFESSIONAL_SPECIALTIES } from '@shared/professional-access';
import { canUseStocktakeAction, canUseStocktakeLines, canUndoStocktakeBatch } from './stocktake-action-access';

const PAGE_SIZE = 50;
const notifyStatusLabels: Record<StocktakeNotifyResult['results'][number]['status'], string> = {
  sent: '已发送通知',
  completed: '已完成，未发送',
  missing: '未生成，未发送',
  pending: '发送结果待确认，请勿重复发送',
  review: '回执待核对，请勿重复发送',
  unavailable: '未能发送，请核对责任人和通知配置',
};
const notifyDelivery = (row: StocktakeNotifyResult['results'][number]) =>
  `${notifyStatusLabels[row.status]}${row.sent > 0 ? ` · 已通知库房责任人 ${row.sent} 人` : ''}`;
const currentMonth = stocktakeCurrentMonth;
export default function InventoryStocktakePage({
  onBack,
  allowedBuildings = WAREHOUSE_BUILDINGS,
  month,
  onMonthChange,
  scope,
  onScopeChange,
  initialBuilding,
  onBuildingChange,
  initialFilter,
  drafts,
  readOnlyReason,
}: {
  onBack: () => void;
  allowedBuildings: readonly WarehouseBuilding[];
  month: string;
  onMonthChange: (month: string) => void;
  scope: StocktakeScope;
  onScopeChange: (scope: StocktakeScope) => void;
  initialBuilding: WarehouseBuilding | null;
  onBuildingChange: (building: WarehouseBuilding) => void;
  initialFilter: StocktakeFilter | null;
  drafts: Map<string, StocktakeLocalDraft>;
  readOnlyReason?: string;
}) {
  const principal = useAccess();
  const ownProfessions = principal.specialties || [];
  const [profession, setProfession] = useState(() => ownProfessions.length ? 'own' : 'all');
  const matchesProfession = useCallback((value?: string) =>
    matchesStocktakeProfession(value, profession, principal.specialties || []), [profession, principal.specialties]);
  const snapshotOnly = principal.stocktakeReadOnly === true;
  const canCreate = canUseStocktakeAction(principal, 'create');
  const building = initialBuilding && allowedBuildings.includes(initialBuilding) ? initialBuilding : allowedBuildings[0];
  const [overview, setOverview] = useState<StocktakeOverview | null>(null);
  const [sheet, setSheet] = useState<StocktakeSheet | null>(null);
  const includesActionScope = !!sheet && (sheet.lines.length > 0
    ? sheet.lines.every(line => matchesProfession(line.inventory.specialty))
    : !ownProfessions.length && profession === 'all');
  const canConfirm = canUseStocktakeLines(principal, 'confirm', sheet?.lines || []);
  const canUpdate = canUseStocktakeLines(principal, 'update', sheet?.lines || []);
  const canDelete = canUndoStocktakeBatch(principal, sheet);
  const [phase, setPhase] = useState<
    'loading' | 'ready' | 'submitting' | 'error'
  >('loading');
  const [error, setError] = useState('');
  const [exporting, setExporting] = useState(false);
  const [exportFeedback, setExportFeedback] = useState<{ error: boolean; text: string } | null>(null);
  const exportLock = useRef(false);
  const exportMounted = useRef(true);
  useEffect(() => {
    exportMounted.current = true;
    return () => { exportMounted.current = false; };
  }, []);
  const [generation, setGeneration] = useState<StocktakeGeneration | null>(
    null,
  );
  const [generationRequest, setGenerationRequest] = useState<
    'idle' | 'submitting' | 'error'
  >('idle');
  const [generationError, setGenerationError] = useState('');
  const [generationPaused, setGenerationPaused] = useState(false);
  const [generationPollEpoch, setGenerationPollEpoch] = useState(0);
  const [filter, setFilter] = useState<StocktakeFilter>(
    initialFilter &&
      [
        'all',
        'pending',
        'confirmed',
        'difference',
        'surplus',
        'shortage',
        'matched',
      ].includes(initialFilter)
      ? initialFilter
      : 'all',
  );
  const [search, setSearch] = useState('');
  const [page, setPage] = useState(1);
  const [busy, setBusy] = useState<Set<string>>(new Set());
  const requestSequence = useRef(0),
    actionLock = useRef(false);
  const sheets = useRef(new Map<string, StocktakeSheet | null>());
  const overviews = useRef(new Map<string, StocktakeOverview>());
  const people = useRef(
    new Map<string, Promise<PurchaseApplicationApplicant[]>>(),
  );
  const requestIds = useRef(new Map<string, string>());
  const [bulkSelection, setBulkSelection] = useState<StocktakeLine[] | null>(null);
  const [balance, setBalance] = useState(false);
  const canBalance = principal.lighthouseStocktakeBalance === true && canConfirm && canUpdate;
  const [undoOpen, setUndoOpen] = useState(false);
  const [scopedSync, setScopedSync] = useState<{ key: string; version: number; status: StocktakeSyncSummary } | null>(
    null,
  );
  const [syncError, setSyncError] = useState('');
  const [syncRetrying, setSyncRetrying] = useState(false);
  const [syncEpoch, setSyncEpoch] = useState(0);
  const [inventoryEpoch, setInventoryEpoch] = useState(0);
  const manualInventoryKey = useRef('');
  const [inventory, setInventory] = useState<{ key: string; value: StocktakePendingQuantities | null; unavailable: boolean }>();
  const fastSyncUntil = useRef(0);
  const syncRetryLock = useRef(false);
  const syncRetryId = useRef<{ key: string; id: string } | null>(null);
  const syncSelection = useRef('');
  const cacheKey = `${scope}:${month}:${building}`;
  const [notifyOpen, setNotifyOpen] = useState(false);
  const [notifyMonth, setNotifyMonth] = useState(month);
  const [notifySelected, setNotifySelected] = useState<WarehouseBuilding[]>([]);
  const [notifyPhase, setNotifyPhase] = useState<'ready' | 'submitting' | 'error' | 'done'>('ready');
  const [notifyError, setNotifyError] = useState('');
  const [notifyResults, setNotifyResults] = useState<StocktakeNotifyResult['results'] | null>(null);
  const notifyLock = useRef(false);
  const notifyMounted = useRef(true);
  const notifyRequest = useRef<StocktakeNotifyRequest | null>(null);
  const notifySelectionKey = (valueMonth: string, valueBuildings: readonly WarehouseBuilding[]) =>
    JSON.stringify([valueMonth, [...valueBuildings].sort()]);
  const [notifyLoadMonth, setNotifyLoadMonth] = useState('');
  useEffect(() => {
    notifyMounted.current = true;
    return () => { notifyMounted.current = false; };
  }, []);
  const notifySnapshot = notifyOpen && overview?.month === notifyMonth && notifyLoadMonth === notifyMonth;
  const notifyRows = useMemo(() => allowedBuildings.map((b) => {
    const summary = notifySnapshot ? overview?.buildings.find((row) => row.building === b) : undefined;
    const progress = summary?.review;
    const status = !notifySnapshot ? undefined : !summary || summary.status === 'not_started' || !progress || progress.status === 'not_started'
      ? 'missing' as const : progress.status === 'completed' && summary.status === 'completed' ? 'completed' as const : 'open' as const;
    return {
      building: b,
      status,
      disabled: status !== 'open',
      progress: summary && progress && status === 'open' ? `抽盘 ${summary.confirmed}/${summary.total} · 核盘 ${progress.confirmed}/${progress.total}` : undefined,
    };
  }), [allowedBuildings, notifySnapshot, overview, notifyMonth]);
  const notifySelectable = notifyRows.filter((row) => !row.disabled);
  useEffect(() => {
    if (notifyOpen && notifyPhase === 'done') return;
    if (!notifyOpen || notifyLock.current) return;
    let cancelled = false;
    setNotifyMonth(month);
    setNotifyLoadMonth('');
    setNotifyPhase('ready');
    setNotifyError('');
    setNotifyResults(null);
    setNotifySelected([]);
    void getStocktakeOverview(month).then((summary) => {
      if (cancelled) return;
      overviews.current.set(month, summary);
      setOverview(summary);
      setNotifyLoadMonth(month);
    }).catch((caught) => {
      if (cancelled) return;
      setNotifyError(`盘点范围读取失败，请重试：${stocktakeError(caught)}`);
    });
    return () => {
      cancelled = true;
    };
  }, [notifyOpen, month]);
  const syncStatus = scopedSync?.key === cacheKey && scopedSync.version === sheet?.version ? scopedSync.status : null;
  const lineStates = useMemo(() => new Map(syncStatus?.lineStates?.map(row => [row[0], row])), [syncStatus]);
  const syncTotal = syncStatus ? syncStatus.pending + syncStatus.syncing + syncStatus.success + syncStatus.error : 0;
  const sheetIdentity = stocktakeSheetIdentity(sheet);
  const inventoryKey = JSON.stringify([principal.accountId, sheetIdentity, cacheKey]);
  const canReadPendingInventory = !snapshotOnly && !!sheet && (sheet.browseStatus || sheet.status) === 'open' &&
    sheet.month === month && sheet.building === building && sheet.scope === scope &&
    month === currentMonth() && (sheet.lines.some(line => line.status === 'draft') || !!sheet.browseLines?.some(line => line.status === 'draft'));
  const liveInventory = canReadPendingInventory && inventory?.key === inventoryKey ? inventory : undefined;
  const displayedSheet = useMemo(() => {
    if (!sheet || !liveInventory?.value?.rows.length) return sheet;
    const byId = new Map(liveInventory.value.rows.map(row => [row.recordId, row]));
    const withLiveQuantity = (line: StocktakeLine) => {
      const live = byId.get(line.inventory.recordId);
      return line.status === 'draft' && live && live.stockFingerprint === line.stockFingerprint &&
        Number.isFinite(live.quantity) && live.quantity >= 0 && live.quantity !== line.inventory.quantity
        ? { ...line, inventory: { ...line.inventory, quantity: live.quantity } } : line;
    };
    return { ...sheet, lines: sheet.lines.map(withLiveQuantity), browseLines: sheet.browseLines?.map(withLiveQuantity) };
  }, [sheet, liveInventory?.value]);
  syncSelection.current = cacheKey;
  useEffect(() => setExportFeedback(null), [cacheKey]);
  useEffect(() => {
    if (!canReadPendingInventory) return;
    const request = new AbortController();
    let reading = false;
    async function refreshInventory() {
      if (reading || request.signal.aborted || document.visibilityState === 'hidden') return;
      reading = true;
      const force = manualInventoryKey.current === inventoryKey;
      manualInventoryKey.current = '';
      try {
        const result = await getStocktakePendingQuantities(month, building, scope, request.signal, force);
        if (!request.signal.aborted && result.sheetVersion && result.sheetVersion !== sheet?.version) {
          await refresh(true);
          return;
        }
        if (!request.signal.aborted) setInventory({ key: inventoryKey, value: result, unavailable: false });
      } catch {
        if (!request.signal.aborted) setInventory(previous => ({
          key: inventoryKey, value: previous?.key === inventoryKey ? previous.value : null, unavailable: true,
        }));
      } finally {
        reading = false;
      }
    }
    void refreshInventory();
    const timer = setInterval(() => void refreshInventory(), 30_000);
    document.addEventListener('visibilitychange', refreshInventory);
    return () => {
      request.abort();
      clearInterval(timer);
      document.removeEventListener('visibilitychange', refreshInventory);
    };
  }, [canReadPendingInventory, inventoryKey, inventoryEpoch, month, building, scope, sheet?.version]);
  useEffect(() => {
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const started = Date.now();
    setSyncError('');
    if (
      snapshotOnly || !sheet ||
      sheet.month !== month ||
      sheet.building !== building ||
      sheet.scope !== scope ||
      month < '2026-10'
    )
      return;
    const sheetVersion = sheet.version;
    async function poll() {
      try {
        const value = await getStocktakeSync(month, building, scope);
        if (cancelled) return;
        setScopedSync({ key: cacheKey, version: sheetVersion, status: value });
        setSyncError('');
        const elapsed = Date.now() - started;
        const active = value.pending + value.syncing > 0;
        if (value.workerEnabled !== false && (active || (elapsed < 120000 && value.error > 0))) {
          const delay = active && Date.now() < fastSyncUntil.current ? 250 :
            active && elapsed < 12000 ? 1200 : elapsed < 120000 ? 5000 : 30000;
          timer = setTimeout(() => void poll(), delay);
        }
      } catch (caught) {
        if (cancelled) return;
        setSyncError(stocktakeError(caught));
        if (Date.now() - started < 120000) timer = setTimeout(() => void poll(), 5000);
      }
    }
    void poll();
    return () => {
      cancelled = true;
      if (timer) clearTimeout(timer);
    };
  }, [month, building, scope, sheet?.month, sheet?.building, sheet?.scope, sheet?.version, syncEpoch, snapshotOnly]);
  async function retrySync() {
    if (snapshotOnly || !canUpdate || !sheet || !syncStatus?.error || syncStatus.workerEnabled === false || syncRetryLock.current) return;
    syncRetryLock.current = true;
    const selectedKey = cacheKey;
    if (syncRetryId.current?.key !== selectedKey)
      syncRetryId.current = { key: selectedKey, id: stocktakeMutationId() };
    setSyncRetrying(true);
    setSyncError('');
    try {
      const result = await retryStocktakeSync({
        month,
        building,
        scope,
        clientMutationId: syncRetryId.current.id,
      });
      syncRetryId.current = null;
      if (syncSelection.current === selectedKey) {
        fastSyncUntil.current = Date.now() + 3000;
        setScopedSync({ key: selectedKey, version: sheet.version, status: result });
        setSyncEpoch((v) => v + 1);
      }
    } catch (caught) {
      if (syncSelection.current === selectedKey)
        setSyncError(stocktakeError(caught));
    } finally {
      setSyncRetrying(false);
      syncRetryLock.current = false;
    }
  }
  const scopeLabel = scope === 'review' ? '库存核盘' : '重点抽盘';
  const editable = month === currentMonth();
  const refresh = useCallback(
    async (force = false) => {
      const sequence = ++requestSequence.current;
      if (force) {
        setGenerationPollEpoch((value) => value + 1);
        setSyncEpoch((value) => value + 1);
        setInventoryEpoch((value) => value + 1);
      }
      setError('');
      const key = `${scope}:${month}:${building}`;
      if (!force && sheets.current.get(key)) {
        setSheet(sheets.current.get(key)!);
        setOverview(overviews.current.get(month) || null);
        setGeneration(overviews.current.get(month)?.generation || null);
        setPhase('ready');
        return;
      }
      if (!sheets.current.get(key)) {
        setSheet(null);
        setPhase('loading');
      }
      try {
        const [loaded, summary] = await Promise.all([
          getStocktakeSheet(month, building, scope),
          getStocktakeOverview(month),
        ]);
        if (sequence !== requestSequence.current) return;
        const cached = sheets.current.get(key);
        const canonical = reconcileStocktakeSheet(loaded, cached);
        sheets.current.set(key, canonical);
        overviews.current.set(month, summary);
        setSheet(canonical);
        setOverview(summary);
        setGeneration(summary.generation || null);
        setGenerationPaused(false);
        setPhase('ready');
      } catch (caught) {
        if (sequence === requestSequence.current) {
          setError(stocktakeError(caught));
          setPhase('error');
        }
      }
    },
    [month, building, scope],
  );
  useEffect(() => {
    void refresh();
    return () => {
      requestSequence.current++;
    };
  }, [refresh]);
  useEffect(() => {
    setPage(1);
    setSearch('');
    setFilter(
      initialFilter &&
        [
          'all',
          'pending',
          'confirmed',
          'difference',
          'surplus',
          'shortage',
          'matched',
        ].includes(initialFilter)
        ? initialFilter
        : 'all',
    );
    setBulkSelection(null);
    setUndoOpen(false);
  }, [scope, month, building, initialFilter]);
  useEffect(() => {
    setGenerationError('');
    setGenerationRequest('idle');
    setGenerationPaused(false);
  }, [month]);
  useEffect(() => {
    if (
      !generation ||
      generation.month !== month ||
      generationPaused ||
      !(
        generation.status === 'queued' ||
        generation.status === 'running' ||
        (generation.status === 'error' && generation.retryAt)
      )
    )
      return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout>;
    const sequence = requestSequence.current;
    const deadline = Date.now() + 120_000;
    const poll = async () => {
      try {
        const summary = await getStocktakeOverview(month);
        if (cancelled || sequence !== requestSequence.current) return;
        overviews.current.set(month, summary);
        setOverview(summary);
        setGenerationError('');
        if (
          !sheets.current.get(cacheKey) &&
          summary.buildings.some(
            (b) =>
              b.building === building &&
              (scope === 'review' ? b.review?.status : b.status) !==
                'not_started',
          )
        ) {
          const loaded = await getStocktakeSheet(month, building, scope);
          if (cancelled || sequence !== requestSequence.current) return;
          const canonical = reconcileStocktakeSheet(loaded, sheets.current.get(cacheKey));
          sheets.current.set(cacheKey, canonical);
          setSheet(canonical);
          setPhase('ready');
        }
        setGeneration(summary.generation || null);
        const job = summary.generation;
        if (
          !job ||
          !(
            job.status === 'queued' ||
            job.status === 'running' ||
            (job.status === 'error' && job.retryAt)
          )
        )
          return;
        if (Date.now() >= deadline) {
          setGenerationPaused(true);
          return;
        }
        timer = setTimeout(() => void poll(), 2000);
      } catch (caught) {
        if (!cancelled && sequence === requestSequence.current) {
          setGenerationError(`生成状态读取失败：${stocktakeError(caught)}`);
          setGenerationPaused(true);
        }
      }
    };
    timer = setTimeout(() => void poll(), 500);
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [
    generation?.id,
    generation?.status,
    generation?.retryAt,
    month,
    building,
    cacheKey,
    scope,
    generationPaused,
    generationPollEpoch,
  ]);
  const searchPeople = useCallback((query: string) => {
    const key = query.toLocaleLowerCase();
    let cached = people.current.get(key);
    if (!cached) {
      cached = searchStocktakePeople(query);
      people.current.set(key, cached);
      // Share in-flight lookups only: an empty result must not remain cached after personnel changes.
      const request = cached;
      void request.finally(() => {
        if (people.current.get(key) === request) people.current.delete(key);
      }).catch(() => undefined);
      if (people.current.size > 100)
        people.current.delete(people.current.keys().next().value!);
    }
    return cached;
  }, []);
  const onSaved = useCallback((line: StocktakeLine, sheetVersion: number) => {
    const current = sheets.current.get(cacheKey);
    if (!current || stocktakeSheetIdentity(current) !== sheetIdentity) return;
    setError((previous) => (previous === '仍有未确认条目' ? '' : previous));
    const next = {
      ...current,
      version: Math.max(current.version, sheetVersion),
      lines: current.lines.map(previous => {
        if (previous.inventory.recordId !== line.inventory.recordId ||
            previous.inventory.building !== line.inventory.building ||
            previous.inventory.specialty !== line.inventory.specialty) return previous;
        if (previous.version > line.version) return retainStocktakePhotos(previous, line);
        return retainStocktakePhotos(line, previous);
      }),
    };
    sheets.current.set(cacheKey, next);
    if (syncSelection.current === cacheKey) {
      if (line.status === 'confirmed') fastSyncUntil.current = Date.now() + 3000;
      if (line.status === 'draft' && current.lines.some(previous =>
        previous.inventory.recordId === line.inventory.recordId && previous.stockFingerprint !== line.stockFingerprint))
        setInventoryEpoch(value => value + 1);
      setSheet(next);
    }
  }, [cacheKey, sheetIdentity]);
  const onPhotoSaved = useCallback((target: StocktakePhotoTarget, photo: StocktakePhoto) => {
    const key = `${target.scope}:${target.month}:${target.building}`;
    const previous = sheets.current.get(key);
    if (key !== cacheKey || !previous || stocktakeSheetIdentity(previous) !== sheetIdentity) return;
    const next = { ...previous, lines: previous.lines.map(line =>
      line.inventory.recordId === target.recordId && !line.photos?.some(saved => saved.id === photo.id)
        ? { ...line, photos: [...(line.photos || []), photo] } : line,
    ) };
    sheets.current.set(key, next);
    if (syncSelection.current === key) setSheet(next);
  }, [cacheKey, sheetIdentity]);
  const onBusy = useCallback(
    (id: string, value: boolean) =>
      setBusy((previous) => {
        const next = new Set(previous);
        if (value) next.add(id);
        else next.delete(id);
        return next;
      }),
    [],
  );
  const requestedFilter = useMemo(() => ({ filter, search }), [filter, search]);
  const appliedFilter = useDeferredValue(requestedFilter);
  const filtering = appliedFilter !== requestedFilter;
  const professionLines = useMemo(() => [...(displayedSheet?.lines || []), ...(displayedSheet?.browseLines || [])]
    .filter(line => matchesProfession(line.inventory.specialty)), [displayedSheet, matchesProfession]);
  const professionConfirmed = useMemo(() => professionLines.filter(line => line.status === 'confirmed').length, [professionLines]);
  const differences = useMemo(() => professionLines.filter(hasStocktakeDifference).length, [professionLines]);
  const visible = useMemo(
    () =>
      filterStocktakeLines(
        professionLines,
        appliedFilter.filter,
        appliedFilter.search,
      ),
    [professionLines, appliedFilter],
  );
  // Intersect the full filtered result with writable rows before grouping or paging.
  // browseLines are read-only, even when the user chooses "全部专业".
  const bulkLines = useMemo(() => {
    if (!displayedSheet) return [];
    const hits = new Set(visible);
    return displayedSheet.lines.filter(line => line.status === 'draft' && hits.has(line));
  }, [scope, displayedSheet, visible]);
  const balanceLines = () => bulkLines.filter(line => {
    const key = `${cacheKey}:${line.inventory.recordId}`;
    return line.actualQuantity === null && !line.confirmer && !line.note && !line.quantityReviewRequired &&
      !drafts.has(key) && !(drafts instanceof StocktakeDraftJournal && drafts.issue(key)) &&
      !liveInventory?.value?.issues?.[line.inventory.recordId];
  });
  const recoveringBulk = (
    sheet?.bulkTask?.status === 'queued' || sheet?.bulkTask?.status === 'running' ||
    (drafts instanceof StocktakeDraftJournal && !!drafts.readTask(`bulk:${cacheKey}`))
  );
  const includesLastBatch = useMemo(() => {
    const ids = sheet?.latestBulk?.recordIds;
    if (includesActionScope || !ids?.length) return includesActionScope;
    const shown = new Set(professionLines.map(line => line.inventory.recordId));
    return ids.every(id => shown.has(id));
  }, [includesActionScope, sheet?.latestBulk, professionLines]);
  const totalPages = Math.max(1, Math.ceil(visible.length / PAGE_SIZE)),
    activePage = Math.min(page, totalPages);
  const groups = useMemo(() => groupStocktakeLines(visible), [visible]);
  const pageGroups = useMemo(
    () => stocktakeGroupPage(groups, activePage, PAGE_SIZE),
    [groups, activePage],
  );
  const confirmed =
    sheet?.lines.filter((l) => l.status === 'confirmed').length || 0;
  const getMutationId = (key: string) => {
    let value = requestIds.current.get(key);
    if (!value) {
      value = stocktakeMutationId();
      requestIds.current.set(key, value);
    }
    return value;
  };
  async function start() {
    if (!canCreate || actionLock.current || !editable) return;
    actionLock.current = true;
    setGenerationRequest('submitting');
    setGenerationError('');
    try {
      const value = await generateStocktake({
        month,
        clientMutationId: getMutationId(`generate:${month}`),
      });
      requestIds.current.delete(`generate:${month}`);
      setGenerationRequest('idle');
      if (syncSelection.current !== cacheKey) return;
      setGeneration(value);
      setGenerationPaused(false);
      if (value.status === 'success' || (value.status === 'error' && !value.retryAt)) await refresh(true);
    } catch (caught) {
      if (syncSelection.current !== cacheKey) { setGenerationRequest('idle'); return; }
      setGenerationError(
        `生成请求未确认，请刷新状态或重试：${stocktakeError(caught)}`,
      );
      setGenerationRequest('error');
    } finally {
      actionLock.current = false;
    }
  }
  function toggleNotifyBuilding(target: WarehouseBuilding, checked: boolean) {
    if (notifyLock.current || notifyMonth !== month || !editable || !canCreate || notifyPhase === 'done') return;
    const next = checked
      ? [...new Set([...notifySelected, target])].filter(b => notifySelectable.some(row => row.building === b))
      : notifySelected.filter(b => b !== target);
    const buildings = allowedBuildings.filter(b => next.includes(b));
    setNotifySelected(buildings);
    if (notifyRequest.current && notifySelectionKey(notifyMonth, notifyRequest.current.buildings) !== notifySelectionKey(month, buildings)) {
      setNotifyPhase('ready');
      setNotifyError('');
      setNotifyResults(null);
    }
  }
  async function submitNotifications() {
    if (!editable || !canCreate || month !== currentMonth() || notifyLock.current ||
        notifyPhase === 'submitting' || notifyPhase === 'done' || !notifySnapshot || !overview ||
        overview.month !== month) return;
    const buildings = allowedBuildings.filter(b => notifySelected.includes(b) && notifySelectable.some(row => row.building === b));
    if (!buildings.length) return;
    const key = notifySelectionKey(month, buildings);
    const previous = notifyRequest.current;
    const request = previous && notifySelectionKey(previous.month, previous.buildings) === key
      ? previous : { month, buildings, clientMutationId: stocktakeMutationId() };
    notifyRequest.current = request;
    notifyLock.current = true;
    setNotifyPhase('submitting');
    setNotifyError('');
    setNotifyResults(null);
    try {
      const response = await notifyStocktake(request);
      const byBuilding = new Map(response.results.map(row => [row.building, row]));
      if (byBuilding.size !== response.results.length || buildings.some(b => !byBuilding.has(b)))
        throw new Error('返回的楼栋与本次选择不一致');
      if (!notifyMounted.current) return;
      notifyRequest.current = null;
      setNotifyResults(response.results);
      setNotifySelected([]);
      setNotifyPhase('done');
    } catch (caught) {
      if (!notifyMounted.current) return;
      const timeout = isStocktakeTimeout(caught);
      setNotifyError(timeout
        ? '请求超时，发送结果未确认。对相同楼栋重试会沿用本次请求编号。'
        : `发送结果未确认或请求失败：${stocktakeError(caught)}`);
      setNotifyPhase('error');
    } finally {
      notifyLock.current = false;
    }
  }
  const notifyAllChecked = !!notifySelectable.length && notifySelectable.every(row => notifySelected.includes(row.building));
  const notifySelectedBuildings = allowedBuildings.filter(b => notifySelected.includes(b));
  const notifySelectionChanged = !!notifyRequest.current &&
    notifySelectionKey(notifyRequest.current.month, notifyRequest.current.buildings) !== notifySelectionKey(month, notifySelectedBuildings);
  const notifyCanSend = editable && canCreate && month === currentMonth() && notifySnapshot && overview?.month === month &&
    notifySelectedBuildings.length > 0;
  async function finish() {
    if (!canConfirm || !sheet || actionLock.current || busy.size) return;
    if (confirmed !== sheet.lines.length) {
      setFilter('pending');
      setSearch('');
      setPage(1);
      setError('仍有未确认条目');
      return;
    }
    actionLock.current = true;
    setPhase('submitting');
    setError('');
    try {
      const result = await completeStocktake({
        scope,
        month,
        building,
        expectedVersion: sheet.version,
        clientMutationId: getMutationId(`finish:${cacheKey}:${sheet.version}`),
      });
      const next = { ...sheet, ...result };
      sheets.current.set(cacheKey, next);
      if (syncSelection.current === cacheKey) { setSheet(next); setPhase('ready'); }
    } catch (caught) {
      if (syncSelection.current === cacheKey) { setError(stocktakeError(caught)); setPhase('error'); }
    } finally {
      actionLock.current = false;
    }
  }
  const navigationDisabled =
    busy.size > 0 ||
    phase === 'submitting' ||
    generationRequest === 'submitting';
  const exportAllowed = canUseStocktakeLines(principal, 'export', sheet?.lines || []);
  const canExport = Boolean(
    sheet && sheet.month === month && sheet.building === building && sheet.scope === scope &&
    sheet.lines.length && allowedBuildings.includes(building) &&
    canUseStocktakeLines(principal, 'read', sheet.lines) &&
    exportAllowed,
  );
  async function exportSheet() {
    if (!canExport || !sheet || exportLock.current || navigationDisabled || phase === 'loading') return;
    exportLock.current = true;
    setExporting(true);
    setExportFeedback(null);
    const selectedKey = cacheKey;
    try {
      const [snapshot, { downloadStocktakeExport }] = await Promise.all([
        getStocktakeExport(month, building, scope), import('./inventory-stocktake.export'),
      ]);
      if (!exportMounted.current || syncSelection.current !== selectedKey) return;
      if (!snapshot || snapshot.month !== month || snapshot.building !== building || snapshot.scope !== scope)
        throw new Error('导出清单与所选月份或楼栋不一致，请刷新后重试');
      const count = downloadStocktakeExport(snapshot);
      setExportFeedback({ error: false, text: `已生成 ${building}${scopeLabel}表格，共 ${count} 条记录` });
    } catch (caught) {
      if (exportMounted.current && syncSelection.current === selectedKey)
        setExportFeedback({ error: true, text: `导出失败：${stocktakeError(caught)}` });
    } finally {
      exportLock.current = false;
      if (exportMounted.current) setExporting(false);
    }
  }
  const generating =
    generation?.month === month &&
    (generation.status === 'queued' || generation.status === 'running');
  const generationFailures =
    generation?.month === month
      ? generation.buildings.filter((b) => b.status === 'error') || []
      : [];
  const updatedAt = useMemo(() => {
    if (!sheet) return null;
    let latest = sheet.createdAt;
    if (sheet.completedAt && sheet.completedAt > latest) latest = sheet.completedAt;
    for (const lines of [sheet.lines, sheet.browseLines ?? []]) {
      for (const line of lines) if (line.updatedAt > latest) latest = line.updatedAt;
    }
    return latest;
  }, [sheet]);
  return (
    <div className="stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900">
      <StocktakeHeader
        title={scopeLabel}
        updatedAt={
          updatedAt
            ? new Date(updatedAt).toLocaleString('zh-CN', {
                timeZone: 'Asia/Shanghai',
                hour12: false,
              })
            : '—'
        }
        actions={
          <Button
            aria-label="返回灯塔工作台"
            variant="outline"
            disabled={navigationDisabled}
            className="h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white"
            onClick={onBack}
          >
            <ArrowLeft className="h-4 w-4" />
            返回工作台
          </Button>
        }
      />
      <main className="inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]">
        {principal.stocktakeImpersonating && (
          <p className="mb-3 text-sm text-slate-600">代登录 · 只读</p>
        )}
        {readOnlyReason === 'unverified-ledger' && (
          <p role="status" className="mb-3 rounded-lg border bg-white p-3">历史盘点只读，尚未核验接管</p>
        )}
        <Card className="stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm">
          <CardHeader className="stocktake-command border-b border-blue-100">
            <nav className="stocktake-scope-nav" aria-label="盘点页面">
              {(['sample', 'review'] as const).map((value) => (
                <Button
                  key={value}
                  variant={scope === value ? 'secondary' : 'ghost'}
                  aria-current={scope === value ? 'page' : undefined}
                  disabled={navigationDisabled}
                  onClick={() => {
                    if (value !== scope) {
                      setSheet(null);
                      setPhase('loading');
                      onScopeChange(value);
                    }
                  }}
                >
                  {value === 'sample' ? '重点抽盘' : '库存核盘'}
                </Button>
              ))}
            </nav>
            <div className="stocktake-title">
              <div className="stocktake-title-left">
                <h2 className="flex items-center gap-2">
                  <ClipboardCheck className="h-5 w-5 text-blue-600" />
                  {scopeLabel}清单
                </h2>
                {!!professionLines.length && professionConfirmed === professionLines.length && (
                  <Badge variant="secondary">已完成</Badge>
                )}
              </div>
              <div className="stocktake-command-actions">
                <label className="inline-flex items-center gap-2 text-sm">
                  专业
                  <select aria-label="盘点专业" value={profession} disabled={navigationDisabled}
                    className="rounded-md border bg-white px-2 py-1.5 text-slate-900"
                    onChange={event => { setProfession(event.target.value); setPage(1); }}>
                    {!!ownProfessions.length && <option value="own">本专业（{ownProfessions.join('、')}）及未填专业</option>}
                    <option value="all">全部专业</option>
                    {PROFESSIONAL_SPECIALTIES.map(name => <option key={name} value={name}>{name}</option>)}
                    <option value="unassigned">未填专业</option>
                  </select>
                </label>
                {exportAllowed && <Button
                  variant="outline"
                  size="sm"
                  disabled={!canExport || exporting || navigationDisabled || phase === 'loading'}
                  onClick={() => void exportSheet()}
                  title="导出当前楼栋有导出权限的全部记录"
                >
                  {exporting ? <Loader2 className="h-4 w-4 animate-spin" /> : <Download className="h-4 w-4" />}
                  {exporting ? '导出中…' : `导出${building}${ownProfessions.length?'本专业':'全部'}记录`}
                </Button>}
                <StocktakeMonthPicker
                  label="盘点月份"
                  month={month}
                  disabled={navigationDisabled}
                  onChange={(value) => {
                    onMonthChange(value);
                    setPage(1);
                    setFilter('all');
                  }}
                />
                <Button
                  variant="outline"
                  size="sm"
                  disabled={navigationDisabled || phase === 'loading'}
                  onClick={() => {
                    setSyncEpoch((v) => v + 1);
                    if (canReadPendingInventory) {
                      manualInventoryKey.current = inventoryKey;
                      setInventoryEpoch((v) => v + 1);
                    }
                    void refresh(true);
                  }}
                  aria-label="刷新盘点状态"
                >
                  <RefreshCw className="h-4 w-4" />
                  刷新
                </Button>
                {editable && canCreate && (
                  <Button
                    size="sm"
                    disabled={
                      navigationDisabled || generating || phase === 'loading'
                    }
                    onClick={() => void start()}
                  >
                    <ListRestart className="h-4 w-4" />
                    {generationRequest === 'submitting'
                      ? '提交中…'
                      : generating
                        ? '生成中'
                        : '生成本月清单'}
                  </Button>
                )}
                {editable && canCreate && (
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={navigationDisabled || phase === 'loading'}
                    onClick={() => {
                      setNotifyMonth(month);
                      setNotifySelected([]);
                      setNotifyPhase('ready');
                      setNotifyError('');
                      setNotifyResults(null);
                      setNotifyOpen(true);
                    }}
                  >
                    <BellRing className="h-4 w-4" />
                    发送盘点通知
                  </Button>
                )}
              </div>
            </div>
            <nav className="stocktake-building-nav" aria-label="盘点楼栋">
              {allowedBuildings.map((b) => {
                const cached = sheets.current.get(`${scope}:${month}:${b}`),
                  summary =
                    overview?.month === month
                      ? overview.buildings.find((s) => s.building === b)
                      : null;
                const progress = scope === 'review' ? summary?.review : summary;
                const lines = cached && [...cached.lines, ...(cached.browseLines || [])]
                  .filter(line => matchesProfession(line.inventory.specialty));
                const counts = progress?.professionCounts?.filter(row => matchesProfession(row.specialty));
                const total = lines?.length ?? counts?.reduce((sum, row) => sum + row.total, 0)
                  ?? (profession === 'all' ? progress?.total : undefined);
                const done = lines?.filter(line => line.status === 'confirmed').length
                  ?? counts?.reduce((sum, row) => sum + row.confirmed, 0) ?? progress?.confirmed ?? 0;
                return (
                  <Button
                    key={b}
                    disabled={navigationDisabled}
                    aria-pressed={b === building}
                    variant="ghost"
                    onClick={() => {
                      onBuildingChange(b);
                      setPage(1);
                      setFilter('all');
                    }}
                  >
                    {b}
                    <span>
                      {progress?.status === 'not_started' && !cached
                        ? '未生成'
                        : total === undefined ? '—' : `${done}/${total}`}
                    </span>
                  </Button>
                );
              })}
            </nav>
          </CardHeader>
          {(generationRequest === 'submitting' ||
            generating ||
            generationFailures.length > 0 ||
            generationError ||
            (generation?.month === month &&
              generation.status === 'success')) && (
            <div
              className={`stocktake-generation ${generationFailures.length || generationError ? 'stocktake-generation-error' : ''}`}
              role={
                generationFailures.length || generationError
                  ? 'alert'
                  : 'status'
              }
            >
              {generationRequest === 'submitting' ? (
                <>
                  <Loader2 className="h-4 w-4 animate-spin" />
                  正在提交生成任务…
                </>
              ) : generationError ? (
                <span>{generationError}</span>
              ) : generating ? (
                <>
                  <Loader2
                    className={`h-4 w-4 ${generationPaused ? '' : 'animate-spin'}`}
                  />
                  <span>
                    {generationPaused
                      ? '后台仍在生成，可离开页面'
                      : `正在生成 · ${generation?.buildings.filter((b) => b.status === 'done').length || 0}/${generation?.buildings.length || 0} 栋`}
                  </span>
                </>
              ) : generationFailures.length ? (
                <span>
                  {stocktakeGenerationErrors(generationFailures)}
                  {generation?.retryAt ? ' · 将自动重试' : ''}
                </span>
              ) : (
                <span>本月清单已生成</span>
              )}
              {generationPaused && (
                <Button
                  size="sm"
                  variant="outline"
                  onClick={() => void refresh(true)}
                >
                  查看进度
                </Button>
              )}
            </div>
          )}
          {exportFeedback && (
            <div className={exportFeedback.error ? 'stocktake-error' : 'stocktake-generation'} role={exportFeedback.error ? 'alert' : 'status'}>
              {exportFeedback.text}
            </div>
          )}
          {error && (
            <div className="stocktake-error" role="alert">
              <span>{error}</span>
              <Button
                size="sm"
                variant="outline"
                disabled={navigationDisabled}
                onClick={() => void refresh(true)}
              >
                重新加载
              </Button>
            </div>
          )}
          {phase === 'loading' && (
            <div className="stocktake-empty" role="status">
              <Loader2 className="animate-spin" />
              加载中
            </div>
          )}
          {phase !== 'loading' && !sheet && phase !== 'error' && (
            <div className="stocktake-empty">
              <ClipboardCheck className="h-7 w-7 text-slate-300" />
              <span>
                {building} ·{' '}
                {generating
                  ? '清单生成中'
                  : editable
                    ? '尚未生成盘点清单'
                    : '本月暂无盘点明细'}
              </span>
            </div>
          )}
          {sheet &&
            sheet.scope === scope &&
            sheet.month === month &&
            sheet.building === building && (
              <section aria-busy={filtering} className="stocktake-list">
                {sheet.bulkTask && (
                  <div
                    className="stocktake-generation"
                    role={
                      sheet.bulkTask.status === 'error' ? 'alert' : 'status'
                    }
                  >
                    {sheet.bulkTask.status === 'error'
                      ? sheet.bulkTask.error
                      : '批量确认处理中，草稿已保留'}
                  </div>
                )}
                {!snapshotOnly && (syncError || syncTotal > 0) && (
                  <div
                    className="stocktake-generation"
                    role={syncError || syncStatus?.error ? 'alert' : 'status'}
                  >
                    <span>
                      {syncStatus?.workerEnabled === false ? '飞书结果同步未启用' : syncError ||
                        (syncStatus?.error
                          ? `飞书同步失败 ${syncStatus.error} 项 · ${syncStatus.message}`
                          : syncStatus &&
                              syncStatus.pending + syncStatus.syncing > 0
                            ? `飞书同步中 · 已同步 ${syncStatus.success}/${syncTotal}`
                            : '飞书已同步')}
                    </span>
                    {canUpdate && syncStatus?.workerEnabled !== false && !!syncStatus?.error && (
                      <Button
                        size="sm"
                        variant="outline"
                        disabled={syncRetrying || !canUpdate}
                        onClick={() => void retrySync()}
                      >
                        {syncRetrying ? '提交中…' : '重试同步'}
                      </Button>
                    )}
                    {syncError && !syncStatus?.error && <Button size="sm" variant="outline"
                      onClick={() => setSyncEpoch(v => v + 1)}>重新查询同步状态</Button>}
                  </div>
                )}
                <div className="stocktake-list-header border-b border-blue-100 bg-slate-50/50">
                  <div className="stocktake-list-title">
                    {building}
                    {scopeLabel}清单
                    <span className="stocktake-progress">
                      已盘 <b>{professionConfirmed}</b> / {professionLines.length}
                    </span>
                    <span className="stocktake-progress">
                      待盘 <b>{professionLines.length - professionConfirmed}</b>
                    </span>
                    <span
                      className={`stocktake-progress ${differences ? 'stocktake-difference' : ''}`}
                    >
                      差异 <b>{differences}</b>
                    </span>
                    {filtering && (
                      <Loader2
                        aria-label="筛选中"
                        className="h-4 w-4 animate-spin text-blue-600"
                      />
                    )}
                  </div>
                  <div className="stocktake-toolbar">
                    <div className="stocktake-filter" aria-label="盘点状态">
                      {(
                        [
                          ['all', '全部'],
                          ['pending', '待盘'],
                          ['confirmed', '已盘'],
                          ['difference', '差异'],
                          ['surplus', '盘盈'],
                          ['shortage', '盘亏'],
                          ['matched', '一致'],
                        ] as const
                      ).map(([key, label]) => (
                        <Button
                          size="sm"
                          variant={filter === key ? 'secondary' : 'ghost'}
                          key={key}
                          aria-pressed={filter === key}
                          onClick={() => {
                            setFilter(key);
                            setPage(1);
                          }}
                        >
                          {label}
                        </Button>
                      ))}
                    </div>
                    {canBalance && editable && !recoveringBulk && sheet.status === 'open' && (
                      <Button size="sm" disabled={navigationDisabled || phase === 'loading' || filtering || !bulkLines.length}
                        onClick={() => { setBalance(true); setBulkSelection(balanceLines()); }}>
                        一键盘平
                      </Button>
                    )}
                    {(scope === 'review' || (canBalance && recoveringBulk)) &&
                      canConfirm && editable &&
                      (recoveringBulk || (sheet.status === 'open' && (includesActionScope || bulkLines.length > 0))) && (
                        <Button
                          size="sm"
                          disabled={navigationDisabled || phase === 'loading' || filtering ||
                            (!recoveringBulk && !bulkLines.length)}
                          onClick={() => { setBalance(false); setBulkSelection(bulkLines); }}
                        >
                          {recoveringBulk ? '查看处理结果'
                            : ownProfessions.length ? '一键确认本专业' : '一键确认'}
                        </Button>
                      )}
                    {(scope === 'review' || canBalance) &&
                      canDelete && includesLastBatch &&
                      editable &&
                      sheet.latestBulk?.status === 'confirmed' && (
                        <Button
                          size="sm"
                          variant="outline"
                          disabled={navigationDisabled}
                          onClick={() => setUndoOpen(true)}
                        >
                          一键撤销
                        </Button>
                      )}
                    <div className="stocktake-search">
                      <Search aria-hidden="true" />
                      <Input
                        aria-label="查找盘点条目"
                        placeholder="名称、类别号、库位等"
                        title="可按名称、类别号、规格、品牌、库位、专业、确认人或工号组合搜索，关键词用空格分隔"
                        value={search}
                        onChange={(e) => {
                          setSearch(e.target.value);
                          setPage(1);
                        }}
                      />
                    </div>
                  </div>
                  {(filter !== 'all' || search.trim()) && (
                    <div className="stocktake-filter-summary">
                      <span role="status">{filtering ? '筛选中…' : `筛选结果 ${visible.length} / ${professionLines.length} 项`}</span>
                      <Button size="sm" variant="ghost" onClick={() => { setSearch(''); setFilter('all'); setPage(1); }}>
                        清除搜索和状态筛选
                      </Button>
                    </div>
                  )}
                </div>
                {sheet.shortfall > 0 && (
                  <p className="stocktake-shortfall" role="status">
                    随机候选不足 {sheet.shortfall} 项，近期已盘条目未重复抽取。
                  </p>
                )}
                {editable && sheet.status !== 'completed' &&
                  canUseStocktakeAction(principal, 'update') &&
                  <p className="stocktake-photo-hint">可将照片拖到对应记录，或选中记录后按 Ctrl+V 粘贴。</p>}
                {liveInventory?.unavailable && <p className="stocktake-shortfall" role="status">台账暂未更新，显示最近可用的数量。</p>}
                {!liveInventory?.unavailable && !!liveInventory?.value?.unavailable &&
                  <p className="stocktake-shortfall" role="status">
                    {liveInventory.value.unavailable} 项待核对
                    {Object.entries(liveInventory.value.reasons || {}).map(([reason, n]) => ` · ${reason} ${n} 项`)}
                  </p>}
                <div
                  className="stocktake-row stocktake-column-head"
                  aria-hidden="true"
                >
                  <span>物品 / 类别号</span>
                  <span className="stocktake-location">库位</span>
                  <span>来源</span>
                  <span className="stocktake-number">台账数量</span>
                  <span>实盘数量</span>
                  <span className="stocktake-number">差异</span>
                  <span>确认人</span>
                  <span className="stocktake-action-head">操作</span>
                </div>
                {pageGroups.map((group) => (
                  <section
                    key={group.name}
                    aria-label={`${group.name}盘点分组`}
                  >
                    <h3 className="stocktake-warehouse-head">
                      <span>{group.name}</span>
                      <small>
                        已盘 {group.confirmed} / {group.total}
                      </small>
                    </h3>
                    {group.lines.map((line) => {
                      const receipt = lineStates.get(line.inventory.recordId);
                      return <InventoryStocktakeRow
                        key={`${scope}:${sheet.month}:${sheet.building}:${line.inventory.recordId}:${line.inventory.unit}:${line.lastUndoneAt || ''}`}
                        line={line}
                        inventoryIssue={line.status === 'draft' ? liveInventory?.value?.issues?.[line.inventory.recordId] : undefined}
                        scope={scope}
                        month={month}
                        syncState={receipt?.[1] === line.version ? receipt[2] : undefined}
                        syncWorkerEnabled={syncStatus?.workerEnabled !== false && !snapshotOnly}
                        readOnly={
                          !editable ||
                          sheet.status === 'completed' ||
                          !!(
                            sheet.bulkTask &&
                            ['queued', 'running'].includes(
                              sheet.bulkTask.status,
                            )
                          ) ||
                          phase === 'submitting'
                        }
                        searchPeople={searchPeople}
                        onSaved={onSaved}
                        onPhotoSaved={onPhotoSaved}
                        onBusy={onBusy}
                        drafts={drafts}
                      />;
                    })}
                  </section>
                ))}
                {!visible.length && (
                  <div className="stocktake-empty">
                    {sheet.lines.length || sheet.browseLines?.length ? '当前筛选下没有匹配条目' : '本楼本月无盘点条目'}
                  </div>
                )}
                <div className="stocktake-footer">
                  <span>
                    第 {activePage} / {totalPages} 页 · 共 {visible.length} 项
                  </span>
                  <div>
                    <Button
                      size="icon-sm"
                      variant="outline"
                      className="border-blue-100"
                      aria-label="上一页"
                      disabled={activePage <= 1 || navigationDisabled}
                      onClick={() => setPage(activePage - 1)}
                    >
                      <ChevronLeft />
                    </Button>
                    <Button
                      size="icon-sm"
                      variant="outline"
                      className="border-blue-100"
                      aria-label="下一页"
                      disabled={activePage >= totalPages || navigationDisabled}
                      onClick={() => setPage(activePage + 1)}
                    >
                      <ChevronRight />
                    </Button>
                    {canConfirm && includesActionScope && <Button
                      disabled={
                        !editable ||
                        navigationDisabled ||
                        sheet.status === 'completed'
                      }
                      onClick={() => void finish()}
                    >
                      {sheet.status === 'completed'
                        ? '已完成'
                        : phase === 'submitting'
                          ? '保存中…'
                          : ownProfessions.length ? '完成本专业盘点' : '完成本楼盘点'}
                    </Button>}
                  </div>
                </div>
              </section>
            )}
        </Card>
      </main>
      {(scope === 'review' || canBalance) &&
        sheet?.scope === scope &&
        sheet.month === month && sheet.building === building && (
          <StocktakeBulkDialog
            key={cacheKey}
            open={bulkSelection !== null}
            onOpenChange={value => { if (!value) setBulkSelection(null); }}
            sheet={displayedSheet || sheet}
            pending={bulkSelection ?? []}
            balance={balance}
            currentMatches={balance ? balanceLines() : bulkLines}
            profession={profession}
            search={appliedFilter.search.trim()}
            drafts={drafts}
            searchPeople={searchPeople}
            onSubmitting={(value) => { if (syncSelection.current === cacheKey) setPhase(value ? 'submitting' : 'ready'); }}
            onAccepted={(bulkTask) => {
              const next = { ...sheet, bulkTask };
              sheets.current.set(cacheKey, next);
              if (syncSelection.current === cacheKey) setSheet(next);
            }}
            onSaved={(saved) => {
              const next = { ...saved, browseLines:saved.browseLines ?? sheet.browseLines, browseStatus:saved.browseStatus ?? sheet.browseStatus };
              sheets.current.set(cacheKey, next);
              if (syncSelection.current === cacheKey) {
                fastSyncUntil.current = Date.now() + 3000;
                setSheet(next); setError('');
              }
            }}
          />
        )}
      {notifyOpen && editable && canCreate && (
        <Dialog open onOpenChange={(value) => { if (!value && !notifyLock.current) setNotifyOpen(false); }}>
          <DialogContent className="max-h-[90dvh] max-w-[min(32rem,calc(100vw-2rem))] overflow-y-auto border-blue-100 bg-white">
            <DialogTitle className="break-words">发送盘点通知</DialogTitle>
            <DialogDescription className="text-sm text-slate-600">
              选择 {notifyMonth} 的已授权楼栋，向所选楼栋的<strong>库房责任人</strong>发送盘点通知。
            </DialogDescription>
            {!notifySnapshot ? (
              <div role="status" className="flex flex-wrap items-center gap-2 rounded-lg bg-slate-50 p-3 text-sm">
                {notifyError ? <><span role="alert" className="break-words">{notifyError}</span><Button size="sm" variant="outline" onClick={() => {
                  if (overview?.month !== notifyMonth) return;
                  setNotifyError('');
                  setNotifyLoadMonth('');
                  const valueMonth = notifyMonth;
                  void getStocktakeOverview(valueMonth).then((summary) => {
                    if (!notifyMounted.current || notifyMonth !== valueMonth) return;
                    overviews.current.set(valueMonth, summary); setOverview(summary); setNotifyLoadMonth(valueMonth);
                  }).catch((caught) => {
                    if (notifyMounted.current && notifyMonth === valueMonth)
                      setNotifyError(`盘点范围读取失败，请重试：${stocktakeError(caught)}`);
                  });
                }}>重试读取</Button></> : <><Loader2 className="h-4 w-4 animate-spin" />正在读取楼栋盘点范围…</>}
              </div>
            ) : (
              <>
                <div className="flex flex-wrap items-center justify-between gap-2 text-sm">
                  <label className="flex items-center gap-2">
                    <input type="checkbox" checked={notifyAllChecked} disabled={!notifySelectable.length || notifyPhase === 'submitting' || notifyPhase === 'done'}
                      onChange={(event) => {
                        if (notifyLock.current || notifyPhase === 'done') return;
                        const next = event.target.checked ? notifySelectable.map(row => row.building) : [];
                        const buildings = allowedBuildings.filter(b => next.includes(b));
                        setNotifySelected(buildings);
                        if (notifySelectionChanged) { setNotifyPhase('ready'); setNotifyError(''); setNotifyResults(null); }
                      }} />
                    全选可通知楼栋
                  </label>
                  <span role="status">已选 {notifySelectedBuildings.length} 栋</span>
                </div>
                <div className="max-h-[min(18rem,40vh)] overflow-y-auto rounded-lg border border-blue-100">
                  {notifyRows.map((row) => {
                    const statusText = row.status === 'open' ? '未完成' :
                      row.status === 'completed' ? '两项均已完成' :
                        row.status === 'missing' ? '尚未生成完整清单' : '正在读取盘点状态';
                    return (
                      <div key={row.building} className="flex min-h-11 items-center gap-3 border-b border-blue-50 px-3 py-2 last:border-0">
                        <input type="checkbox" aria-label={`选择${row.building}`} checked={notifySelected.includes(row.building)}
                          disabled={row.disabled || notifyPhase === 'submitting' || notifyPhase === 'done'}
                          onChange={(event) => toggleNotifyBuilding(row.building, event.target.checked)} />
                        <span className="min-w-0 flex-1 break-words text-sm">
                          <strong className="mr-2">{row.building}</strong>
                          <span className="text-slate-600">{statusText}{row.progress ? ` · ${row.progress}` : ''}</span>
                        </span>
                      </div>
                    );
                  })}
                </div>
                {notifyPhase === 'done' && notifyResults && (
                  <div role="status" className="rounded-lg border border-blue-100 bg-blue-50/50 p-3 text-sm">
                    <p className="mb-2 font-medium">本次实际发送结果（按楼栋）</p>
                    <ul className="space-y-1">
                      {notifyResults.map((row) => <li key={row.building} className="break-words">
                        <strong>{row.building}</strong>：{notifyDelivery(row)}
                      </li>)}
                    </ul>
                  </div>
                )}
                {notifyError && <p role="alert" className="break-words text-sm text-red-600">{notifyError}</p>}
              </>
            )}
            <DialogFooter className="flex flex-wrap gap-2">
              <Button variant="outline" disabled={notifyPhase === 'submitting'} onClick={() => setNotifyOpen(false)}>
                {notifyPhase === 'done' ? '关闭' : '取消'}
              </Button>
              {notifyPhase !== 'done' && (
                <Button disabled={!notifyCanSend || notifyPhase === 'submitting' || navigationDisabled} onClick={() => void submitNotifications()}>
                  {notifyPhase === 'submitting' ? '发送中…' : notifyPhase === 'error' && notifyRequest.current && !notifySelectionChanged ? '使用相同楼栋重试' : '发送通知'}
                </Button>
              )}
            </DialogFooter>
          </DialogContent>
        </Dialog>
      )}
      {(scope === 'review' || canBalance) &&
        sheet?.scope === scope &&
        sheet.month === month && sheet.building === building && (
          <StocktakeUndoDialog
            key={`undo:${cacheKey}`}
            open={undoOpen}
            onOpenChange={setUndoOpen}
            sheet={sheet}
            onSubmitting={(value) => { if (syncSelection.current === cacheKey) setPhase(value ? 'submitting' : 'ready'); }}
            onSaved={(saved) => {
              const next = { ...saved, browseLines:saved.browseLines ?? sheet.browseLines, browseStatus:saved.browseStatus ?? sheet.browseStatus };
              const confirmed = new Set(sheet.lines.filter(line => line.status === 'confirmed').map(line => line.inventory.recordId));
              next.lines
                .filter((l) => l.status === 'draft' && confirmed.has(l.inventory.recordId))
                .forEach((l) =>
                  drafts.delete(
                    `${scope}:${month}:${building}:${l.inventory.recordId}`,
                  ),
                );
              sheets.current.set(cacheKey, next);
              if (syncSelection.current === cacheKey) { setSheet(next); setError(''); }
            }}
          />
        )}
    </div>
  );
}
