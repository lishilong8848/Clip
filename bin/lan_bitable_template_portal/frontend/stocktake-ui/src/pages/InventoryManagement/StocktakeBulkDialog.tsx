import { stocktakeMutationId } from '../../runtime';
import { StocktakeDraftJournal } from './stocktake-draft-journal';
import { useEffect, useRef, useState } from 'react';
import { useAccess } from '@/access/AccessProvider';
import { canUseStocktakeLines } from './stocktake-action-access';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogTitle,
  DialogDescription,
  DialogFooter,
} from '@/components/ui/dialog';
import type {
  StocktakeBulkRequest,
  StocktakeSheet,
  StocktakeLine,
  StocktakeBulkTask,
  StocktakeBulkFailure,
} from '@shared/inventory-stocktake.interface';
import type { PurchaseApplicationApplicant } from '@shared/purchase-application.interface';
import type { StocktakeLocalDraft } from './InventoryStocktakeRow';
import {
  StocktakeEmployeePicker,
  type StocktakePeopleSearch,
} from './StocktakeEmployeePicker';
import {
  bulkConfirmStocktake,
  getStocktakeBulkTask,
  waitStocktakeBulkTask,
} from './inventory-stocktake.api';
import {
  buildStocktakeBulkLines,
  confirmedStocktakeBulkDraftIds,
  stocktakeError,
} from './inventory-stocktake.logic';

export function StocktakeBulkDialog({
  open,
  onOpenChange,
  sheet,
  pending,
  currentMatches,
  balance = false,
  profession,
  search,
  drafts,
  searchPeople,
  onSubmitting,
  onSaved,
  onAccepted,
  onSelectionExpired,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  sheet: StocktakeSheet;
  pending: StocktakeLine[];
  currentMatches: StocktakeLine[];
  balance?: boolean;
  profession: string;
  search: string;
  drafts: Map<string, StocktakeLocalDraft>;
  searchPeople: StocktakePeopleSearch;
  onSubmitting: (value: boolean) => void;
  onSaved: (sheet: StocktakeSheet) => void;
  onSelectionExpired?: () => void;
  onAccepted?: (task: StocktakeBulkTask) => void;
}) {
  const journal = drafts instanceof StocktakeDraftJournal ? drafts : null;
  const scope = sheet.scope || 'review';
  const journalKey = `bulk:${scope}:${sheet.month}:${sheet.building}`;
  type Recovery = { retry: {signature: string; request: StocktakeBulkRequest} | null; accepted: StocktakeBulkTask | null };
  const restored = journal?.readTask<Recovery>(journalKey);
  const savedRequest = restored?.retry?.request;
  const validRestored = !restored || Boolean((savedRequest && savedRequest.month === sheet.month && savedRequest.building === sheet.building && savedRequest.scope === scope && typeof savedRequest.clientMutationId === 'string' && Array.isArray(savedRequest.lines)) || (!savedRequest && restored.accepted?.month === sheet.month && restored.accepted?.building === sheet.building && typeof restored.accepted?.id === 'string'));
  const [person, setPerson] = useState<PurchaseApplicationApplicant | null>(
    validRestored ? savedRequest?.confirmer || null : null,
  );
  const [phase, setPhase] = useState<
    'ready' | 'submitting' | 'accepted' | 'success' | 'error'
  >('ready');
  const [error, setError] = useState('');
  // Per-line failures from a partial bulk confirm; each stays draft and recoverable.
  const [bulkFailures, setBulkFailures] = useState<StocktakeBulkFailure[]>([]);
  const lock = useRef(false);
  const accepted = useRef<StocktakeBulkTask | null>(validRestored ? restored?.accepted || null : null);
  const retry = useRef<{
    signature: string;
    request: StocktakeBulkRequest;
  } | null>(validRestored ? restored?.retry || null : null);
  const [confirmedCount, setConfirmedCount] = useState(0);
  const previous = retry.current?.request;
  const recovering = Boolean(previous || accepted.current);
  const count = previous?.lines.length ?? accepted.current?.count ?? pending.length;
  const principal = useAccess();
  const professions = principal.specialties || [];
  const canConfirm = canUseStocktakeLines(principal, 'confirm', pending);
  const shared = principal.effectiveAuthorization?.baseline.rules.some(r => r.id === 'lighthouse-stocktake-manage');
  const scopeText = profession === 'unassigned' ? '未填专业'
    : profession === 'all' || profession === 'own' ? professions.length ? professions.join('、') + (shared ? '及未填专业' : '') : '全部专业' : profession;
  useEffect(() => {
    if (open) {
      setPhase('ready');
      setError('');
      if (
        sheet.bulkTask &&
        ['queued', 'running'].includes(sheet.bulkTask.status)
      ) {
        accepted.current = sheet.bulkTask;
        setPerson(sheet.bulkTask.confirmer || null);
        void submit();
      } else if (sheet.bulkTask?.confirmer) setPerson(sheet.bulkTask.confirmer);
    }
  }, [open]);
  const keyFor = (recordId: string) =>
    `${scope}:${sheet.month}:${sheet.building}:${recordId}`;
  const finish = (result: StocktakeSheet) => {
    const failures = accepted.current?.status === 'success'
      ? accepted.current.failures ?? []
      : result.latestBulk?.failures ?? [];
    const submittedIds = retry.current?.request.lines.map(line => line.recordId)
      ?? result.latestBulk?.recordIds ?? [];
    setConfirmedCount(accepted.current?.confirmedCount ?? submittedIds.length - failures.length);
    for (const id of confirmedStocktakeBulkDraftIds(result.lines, submittedIds, failures)) {
      drafts.delete(keyFor(id));
    }
    retry.current = null;
    accepted.current = null;
    journal?.deleteTask(journalKey);
    onSaved(result);
    setBulkFailures(failures);
    setPhase('success');
  };
  async function submit() {
    if (lock.current) return;
    if (!validRestored || journal?.recoveryBlocked(journalKey)) { setError(journal?.issue(journalKey) || '原批量请求记录无法核验，请联系管理员；原记录已保留'); setPhase('error'); return; }
    const hadPendingRequest = Boolean(retry.current || accepted.current);
    setError('');
    try {
      const progress = (task: StocktakeBulkTask) => {
        accepted.current = task.status === 'error' ? null : task;
        journal?.saveTask(journalKey, {retry: retry.current, accepted: accepted.current});
        setPhase('accepted');
        onAccepted?.(task);
      };
      const original = retry.current?.request;
      const expected = original?.lines ?? pending.map(line => ({
        recordId: line.inventory.recordId, expectedVersion: line.version,
      }));
      const current = new Map(currentMatches.map(line => [line.inventory.recordId, line.version]));
      const sameSelection = expected.length === current.size && expected.every(
        item => current.get(item.recordId) === item.expectedVersion);
      // With a changed filter an earlier request may be queried, never posted again.
      if (original && !accepted.current && (!sameSelection || original.expectedVersion !== sheet.version)) {
        lock.current = true;
        setPhase('accepted');
        onSubmitting(true);
        const task = await getStocktakeBulkTask({ ...original, id: original.clientMutationId });
        if (task.id !== original.clientMutationId || task.month !== sheet.month ||
          task.building !== sheet.building || (task.scope || 'review') !== scope)
          throw new Error('原批次信息不匹配，已保留请求，请稍后核对。');
        if (task.status === 'error') {
          if (original.expectedVersion !== sheet.version && !task.confirmedCount) {
            // Only a verified failed batch can release an obsolete selection. Keep the line drafts.
            retry.current = null;
            journal?.deleteTask(journalKey);
            onOpenChange(false);
            onSelectionExpired?.();
            return;
          }
          throw new Error('原批次未完成，请恢复原筛选范围后重试。');
        }
        accepted.current = task;
      }
      if (accepted.current) {
        lock.current = true;
        setPhase('accepted');
        onSubmitting(true);
        const result = await waitStocktakeBulkTask(accepted.current, progress);
        finish(result);
        return;
      }
      if (!sameSelection || !pending.length) throw new Error('筛选结果已变化，请关闭后重新核对。');
      if (!retry.current && pending.some(line => drafts.get(keyFor(line.inventory.recordId))?.retry)) throw new Error('请先核对原单条盘点请求，再办理批量确认');
      if (!canConfirm) throw new Error('当前权限不能确认所选盘点条目');
      if (!person) throw new Error('请从在职员工中选择确认人');
      const lines = retry.current?.request.lines || buildStocktakeBulkLines({ ...sheet, lines: pending }, drafts);
      const payload = {
        scope,
        ...(balance ? { balance: true as const } : {}),
        month: sheet.month,
        building: sheet.building,
        expectedVersion: sheet.version,
        confirmer: person,
        lines,
      };
      const signature = JSON.stringify(payload);
      if (!retry.current)
        retry.current = {
          signature,
          request: { ...payload, clientMutationId: stocktakeMutationId() },
        };
      journal?.saveTask(journalKey, {retry: retry.current, accepted: accepted.current});
      journal?.assertSaved(journalKey);
      lock.current = true;
      setPhase('submitting');
      onSubmitting(true);
      const result = await bulkConfirmStocktake(
        retry.current.request,
        progress,
      );
      finish(result);
    } catch (caught) {
      const status = (caught as {response?: {status?: number}})?.response?.status;
      if (retry.current && !hadPendingRequest && !accepted.current &&
          (!lock.current || (status && [400, 403, 404, 409, 422].includes(status)))) {
        retry.current = null;
        journal?.deleteTask(journalKey);
      }
      setError(stocktakeError(caught));
      setPhase('error');
    } finally {
      lock.current = false;
      onSubmitting(false);
    }
  }
  const close = (value: boolean) => {
    if (phase === 'submitting' || phase === 'accepted') return;
    if (value) {
      setPhase('ready');
      setError('');
    }
    onOpenChange(value);
  };
  return (
    <Dialog open={open} onOpenChange={close}>
      <DialogContent
        showCloseButton={false}
        className="border-blue-100 bg-white"
      >
        <DialogTitle>
          {phase === 'success'
            ? bulkFailures.length ? '部分条目已确认' : '批量确认成功'
            : balance ? '一键盘平 · ' + (scope === 'sample' ? '重点抽盘' : '库存核盘') : recovering ? '核对批量确认结果' : '一键确认库存核盘'}
        </DialogTitle>
        <DialogDescription className="sr-only">
          {recovering ? '核对上次批量确认的结果' : '确认当前筛选范围内所有分页的待盘条目'}
        </DialogDescription>
        {phase === 'success' ? (
          bulkFailures.length ? (
            <div className="space-y-2">
              <p role="status" className="text-sm text-amber-700">
                {sheet.building}本次已确认 {confirmedCount} 项，{bulkFailures.length} 项未确认，已保留草稿供重试。
              </p>
              <ul className="max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900">
                {bulkFailures.map((failure) => (
                  <li key={failure.recordId}>
                    {failure.name}：{failure.reason}
                  </li>
                ))}
              </ul>
            </div>
          ) : (
            <p role="status" className="text-sm text-green-700">
              {sheet.building}{scope === 'sample' ? '重点抽盘' : '库存核盘'}已确认 {confirmedCount} 项，飞书同步中
            </p>
          )
        ) : (
          <>
            <div className="flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm">
              <span>
                {sheet.month} · {sheet.building}
              </span>
              <strong>{recovering ? `原批次 ${count} 项` : `${count} 项待确认`}</strong>
            </div>
            {recovering ? (
              <p className="text-sm text-slate-600">正在核对原批次。筛选范围变化后只查询原结果，不提交新记录。</p>
            ) : (
              <div className="space-y-1 text-sm text-slate-600">
                <p className="break-all">{scopeText}{search && ` · 搜索“${search}”`}</p>
                {balance ? <>
                  <p>仅将本清单当前筛选下各页的空白待盘项按台账数量确认。请先核实实物与台账一致。</p>
                  <p>跳过已填写、已有草稿和需核查的条目，不修改库存，也不自动结单。</p>
                  {!count && <p role="status">当前范围内没有可盘平的空白条目。</p>}
                </> : <>
                  <p>仅确认当前筛选命中的可办理待盘项，包含其他分页。已盘和筛选外的记录保持不变。</p>
                  <p>保留手填数量，空白数量按台账补齐。</p>
                </>}
              </div>
            )}
            <label className="space-y-2 text-sm">
              <span>批量确认人</span>
              <StocktakeEmployeePicker
                label="批量确认人"
                value={person}
                onChange={setPerson}
                search={searchPeople}
                disabled={phase === 'submitting' || phase === 'accepted' || Boolean(retry.current)}
              />
            </label>
            {phase === 'accepted' && (
              <p role="status" className="text-sm text-blue-600">
                请求已受理，正在核查人员和库存…
              </p>
            )}
            {error && (
              <p role="alert" className="text-sm text-red-600">
                {error}
              </p>
            )}
          </>
        )}
        <DialogFooter>
          <Button
            variant="outline"
            disabled={phase === 'submitting' || phase === 'accepted'}
            onClick={() => close(false)}
          >
            {phase === 'success' ? '关闭' : '取消'}
          </Button>
          {phase !== 'success' && (
            <Button
              disabled={
                phase === 'submitting' ||
                phase === 'accepted' ||
                (!recovering && !canConfirm) ||
                (!pending.length && !accepted.current && !retry.current)
              }
              onClick={() => void submit()}
            >
              {phase === 'accepted'
                ? '处理中…'
                : phase === 'submitting'
                  ? '正在提交…'
                  : accepted.current
                    ? '查询处理结果'
                    : retry.current ? '核对原批量请求' : `确认这 ${count} 项`}
            </Button>
          )}
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
