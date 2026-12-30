import type { PurchaseApplicationApplicant } from '@shared/purchase-application.interface';
import { stocktakeHttp as axiosForBackend } from '../../runtime';
import type { WarehouseBuilding } from '@shared/inventory-management.interface';
import type {
  StocktakeCompleteRequest,
  StocktakeGeneration,
  StocktakeGenerationRequest,
  StocktakeLine,
  StocktakeLineRequest,
  StocktakePhoto,
  StocktakePhotoSource,
  StocktakeOverview,
  StocktakeSheet,
  StocktakeWriteRequest,
  StocktakeScope,
  StocktakeBulkRequest,
  StocktakeUndoRequest,
  StocktakeSyncSummary,
  StocktakeBulkTask,
  StocktakePendingQuantities,
} from '@shared/inventory-stocktake.interface';
const base = '/api/inventory-management/stocktake';
export interface StocktakePhotoTarget {
  month: string;
  building: string;
  recordId: string;
  scope: StocktakeScope;
}
export interface StocktakeNotifyRequest {
  month: string;
  buildings: WarehouseBuilding[];
  clientMutationId: string;
}
export interface StocktakeNotifyResult {
  results: Array<{
    building: WarehouseBuilding;
    status: 'sent' | 'completed' | 'missing' | 'pending' | 'review' | 'unavailable';
    sent: number;
  }>;
}

export function stocktakePhotoUrl(target: StocktakePhotoTarget, id: string, variant: 'thumbnail' | 'original') {
  const query = new URLSearchParams({ ...target, id, variant, browse: '1' });
  return `${base}/photo?${query}`;
}

export async function uploadStocktakePhoto(
  target: StocktakePhotoTarget,
  file: File,
  source: StocktakePhotoSource,
  clientMutationId: string,
  signal?: AbortSignal,
): Promise<StocktakePhoto> {
  const form = new FormData();
  for (const [name, value] of Object.entries({ ...target, source, clientMutationId })) form.append(name, value);
  form.append('file', file);
  const { data: response } = await axiosForBackend({
    url: `${base}/photo`, method: 'POST', data: form, timeout: 90_000, signal,
  });
  if (typeof response?.id !== 'string' || !response.id || response.source !== source ||
      typeof response.uploadedAt !== 'string' || !Number.isFinite(Date.parse(response.uploadedAt)) ||
      typeof response.uploadedBy !== 'string' || !response.uploadedBy)
    throw new Error('未取得照片保存回执，可使用原请求重试');
  return response;
}
async function read<T>(path: string, params: unknown): Promise<T> {
  const response = await axiosForBackend({
    url: `${base}/${path}`,
    method: 'GET',
    params,
    timeout: 20_000,
  });
  return response.data;
}
async function write<T>(path: string, data: unknown, timeout = 20_000): Promise<T> {
  const response = await axiosForBackend({
    url: `${base}/${path}`,
    method: 'POST',
    data,
    timeout,
  });
  return response.data;
}
export async function searchStocktakePeople(query: string): Promise<PurchaseApplicationApplicant[]> {
  const response = await axiosForBackend({
    url: `${base}/people`, method: 'GET', params: { query, limit: 30 }, timeout: 60_000,
  });
  if (!Array.isArray(response.data)) throw new Error('盘点人员搜索返回格式无效');
  return response.data;
}

export const getStocktakeOverview = (month: string) =>
  read<StocktakeOverview>('overview', { month, browse: '1' });
export async function getStocktakePendingQuantities(month: string, building: WarehouseBuilding, scope: StocktakeScope, signal: AbortSignal, refresh = false) {
  const { data } = await axiosForBackend.get<StocktakePendingQuantities>(`${base}/pending-quantities`, {
    params: { month, building, scope, browse: '1', ...(refresh && { refresh: '1' }) }, signal, timeout: 30_000,
  });
  if (!Array.isArray(data?.rows) || !Number.isSafeInteger(data.unavailable)) throw new Error('台账数据暂未读到');
  return data;
}
export const getStocktakeExport = (month: string, building: WarehouseBuilding, scope: StocktakeScope) =>
  read<StocktakeSheet | null>('export', { month, building, scope });
export async function getStocktakeSheet(
  month: string,
  building: WarehouseBuilding,
  scope: StocktakeScope = 'sample',
): Promise<StocktakeSheet | null> {
  const sheet = await read<StocktakeSheet | null | ''>('sheet', {
    browse: '1',
    month,
    building,
    scope,
  });
  // Nest sends an empty HTTP body for null; Axios exposes that body as ''.
  if (sheet === '' || sheet === null) return null;
  if (!sheet || typeof sheet !== 'object' || !Array.isArray(sheet.lines)) {
    throw new Error('盘点清单返回格式异常，请重试');
  }
  if (sheet.month !== month || sheet.building !== building || (sheet.scope ?? 'sample') !== scope) {
    throw new Error('返回的清单与所选月份、楼栋或盘点类型不一致，请刷新重试');
  }
  return sheet.scope ? sheet : { ...sheet, scope };
}
export const startStocktake = (request: StocktakeWriteRequest) =>
  write<StocktakeSheet>('start', request);
export const generateStocktake = (request: StocktakeGenerationRequest) =>
  write<StocktakeGeneration>('generate', request);
export function isStocktakeTimeout(error: unknown) {
  const failure = error as { code?: string; name?: string; response?: { status?: number } } | null;
  return ['ECONNABORTED', 'ETIMEDOUT', 'ERR_NETWORK'].includes(failure?.code || '') ||
    failure?.name === 'TimeoutError';
}
export async function notifyStocktake(request: StocktakeNotifyRequest): Promise<StocktakeNotifyResult> {
  const response = await write<StocktakeNotifyResult>('notify', request);
  const statuses: Array<StocktakeNotifyResult['results'][number]['status']> = ['sent', 'completed', 'missing', 'pending', 'review', 'unavailable'];
  if (!Array.isArray(response?.results) || response.results.some(row =>
    !row || typeof row.building !== 'string' || !statuses.includes(row.status) ||
    !Number.isSafeInteger(row.sent) || row.sent < 0))
    throw new Error('通知结果返回格式异常，请重试');
  return response;
}
export const getStocktakeBulkTask = (
  task: Pick<StocktakeBulkTask, 'id' | 'month' | 'building'>,
) =>
  read<StocktakeBulkTask>('bulk-status', {
    id: task.id,
    month: task.month,
    building: task.building,
  });
export async function waitStocktakeBulkTask(
  task: StocktakeBulkTask,
  onProgress?: (task: StocktakeBulkTask) => void,
): Promise<StocktakeSheet> {
  const deadline = Date.now() + 120_000;
  for (;;) {
    onProgress?.(task);
    if (task.status === 'error')
      throw new Error(task.error || '批量确认失败，请保留草稿并重试');
    if (task.status === 'success') {
      const sheet = await getStocktakeSheet(
        task.month,
        task.building,
        task.scope || 'review',
      );
      if (!sheet) throw new Error('批量确认结果读取失败，请重新查询');
      return sheet;
    }
    if (!['queued', 'running'].includes(task.status))
      throw new Error('批量确认任务返回格式异常');
    if (Date.now() >= deadline)
      throw new Error('任务仍在后台处理，请保留草稿并查询原任务结果');
    await new Promise((resolve) => setTimeout(resolve, 2000));
    try {
      task = await getStocktakeBulkTask(task);
    } catch {
      throw new Error('任务结果查询失败，原任务继续处理，请保留草稿并重新查询');
    }
  }
}
export async function bulkConfirmStocktake(
  request: StocktakeBulkRequest,
  onProgress?: (task: StocktakeBulkTask) => void,
) {
  let task: StocktakeBulkTask | StocktakeSheet;
  try {
    task = await write<StocktakeBulkTask | StocktakeSheet>(
      'bulk-confirm',
      request,
    );
  } catch (error) {
    // An acceptance response can be lost after the task was durably written.
    try {
      task = await getStocktakeBulkTask({
        ...request,
        id: request.clientMutationId,
      });
    } catch {
      throw error;
    }
  }
  if ('lines' in task && Array.isArray(task.lines))
    return task as StocktakeSheet;
  return waitStocktakeBulkTask(task as StocktakeBulkTask, onProgress);
}
export const undoBulkStocktake = (request: StocktakeUndoRequest) =>
  write<StocktakeSheet>('bulk-undo', request);
export const getStocktakeSync = (
  month: string,
  building: WarehouseBuilding,
  scope: StocktakeScope,
) => read<StocktakeSyncSummary>('sync-status', { month, building, scope });
export const retryStocktakeSync = (request: StocktakeWriteRequest) =>
  write<StocktakeSyncSummary>('retry-sync', request);
export async function writeStocktakeLine(
  mode: 'draft' | 'confirm' | 'refresh-line',
  request: StocktakeLineRequest,
) {
  try {
    return await write<{ line: StocktakeLine; sheetVersion: number }>(mode, request, 35_000);
  } catch (error) {
    const failure = error as { code?: string; name?: string; response?: { status?: number } } | null;
    if (!['ECONNABORTED', 'ETIMEDOUT', 'ERR_NETWORK'].includes(failure?.code || '') &&
        failure?.name !== 'TimeoutError' && ![502, 503, 504].includes(failure?.response?.status || 0)) throw error;
    // A lost HTTP response does not undo the committed write. Check its
    // mutation ID before treating a line as saved, and never resubmit here.
    const sheet = await getStocktakeSheet(request.month, request.building, request.scope).catch(() => null);
    const line = sheet?.lines.find(item => item.inventory.recordId === request.recordId);
    if (sheet && line?.version === request.expectedVersion + 1 &&
        line.sync?.clientMutationId === request.clientMutationId &&
        line.sync.version === line.version) {
      return { line, sheetVersion: sheet.version };
    }
    throw error;
  }
}
export const completeStocktake = (request: StocktakeCompleteRequest) =>
  write<{ status: 'completed'; version: number; completedAt: string }>(
    'complete',
    request,
  );
