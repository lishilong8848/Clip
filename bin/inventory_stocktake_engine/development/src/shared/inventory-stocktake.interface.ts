import type {
  InventoryManagementItem,
  WarehouseBuilding,
} from './inventory-management.interface';
import type { PurchaseApplicationApplicant } from './purchase-application.interface';

export type StocktakeReason = 'random' | 'movement';
export type StocktakeScope = 'sample' | 'review';
export interface StocktakePendingQuantities {
  rows: { recordId: string; stockFingerprint: string; quantity: number }[];
  unavailable: number;
  sheetVersion?: number;
  reasons?: Record<string, number>;
  issues?: Record<string, string>;
}
export const STOCKTAKE_PHOTO_LIMIT = 6;
export const STOCKTAKE_PHOTO_MAX_BYTES = 10 * 1024 * 1024;
export type StocktakePhotoSource = 'camera' | 'album' | 'paste' | 'drop';
export interface StocktakePhoto {
  id: string;
  source: StocktakePhotoSource;
  uploadedAt: string;
  uploadedBy: string;
}
export interface StocktakeSyncState {
  clientMutationId?: string;
  version: number;
  status: 'pending' | 'syncing' | 'success' | 'error';
  attempts: number;
  retryAt: string | null;
  error: string;
  syncedAt: string | null;
  verifyBeforeWrite?: true;
}
export type StocktakeLineSyncStatus = StocktakeSyncState['status'] | 'historical';

export function isHistoricalStocktakeReceipt(sync?: StocktakeSyncState): boolean {
  return sync?.status === 'error' && sync.error === '历史回执待核对，未加入灯塔同步队列';
}

export function stocktakeLineSyncStatus(line: StocktakeLine): StocktakeLineSyncStatus {
  if (isHistoricalStocktakeReceipt(line.sync)) return 'historical';
  return line.sync?.version === line.version ? line.sync.status : 'pending';
}
export interface StocktakeBulkFailure {
  recordId: string;
  name: string;
  reason: string;
}
export interface StocktakeBulkSummary {
  id: string;
  /** Returned only when every batch record is visible to the caller. */
  recordIds?: string[];
  count: number;
  confirmer: PurchaseApplicationApplicant;
  confirmedAt: string;
  status: 'confirmed' | 'undone';
  undoneAt: string | null;
  /** Lines skipped by a partial bulk confirm; each stays draft and recoverable. */
  failures?: StocktakeBulkFailure[];
}
export interface StocktakeSyncSummary {
  pending: number;
  syncing: number;
  success: number;
  error: number;
  historical?: number;
  lineStates?: [recordId: string, version: number, status: StocktakeLineSyncStatus][];
  message: string;
}
export interface StocktakeDraft {
  actualQuantity: number | null;
  confirmer: PurchaseApplicationApplicant | null;
  note: string;
}
export interface StocktakeLine extends StocktakeDraft {
  /** Last automatic ledger revision of an untouched line. */
  autoInventoryVersion?: number;
  previousCount?: { quantity: number; unit: string };
  /** A unit change requires an explicit quantity in the new unit before confirmation. */
  quantityReviewRequired?: true;
  photos?: StocktakePhoto[];
  sync?: StocktakeSyncState;
  lastUndoneAt?: string | null;
  inventory: InventoryManagementItem;
  reasons: StocktakeReason[];
  movementIds: string[];
  stockFingerprint: string;
  version: number;
  status: 'draft' | 'confirmed';
  updatedAt: string;
  confirmedAt: string | null;
  operatorFingerprint: string | null;
}
export interface StocktakeSheet {
  removedInventory?: { recordId: string; at: string }[];
  bulkTask?: StocktakeBulkTask;
  latestBulk?: StocktakeBulkSummary;
  scope?: StocktakeScope;
  review?: StocktakeReview;
  month: string;
  building: WarehouseBuilding;
  status: 'open' | 'completed';
  version: number;
  createdAt: string;
  completedAt: string | null;
  historyStartedAt: string;
  seed: string;
  algorithm: 'sha256-rank-v1';
  inventoryCount: number;
  randomTarget: number;
  shortfall: number;
  excludedRecordIds: string[];
  lines: StocktakeLine[];
}
export interface StocktakeReview {
  latestBulk?: StocktakeBulkSummary;
  status: 'open' | 'completed';
  version: number;
  createdAt: string;
  completedAt: string | null;
  lines: StocktakeLine[];
}
export interface StocktakeProgress {
  total: number;
  confirmed: number;
  differences: number;
  surplus: number;
  shortage: number;
  matched: number;
  status: 'not_started' | 'open' | 'completed';
  shortfall: number;
}
export interface StocktakeOverview {
  month: string;
  historyStartedAt: string | null;
  generation?: StocktakeGeneration | null;
  buildings: Array<{
    building: WarehouseBuilding;
    total: number;
    confirmed: number;
    differences: number;
    status: 'not_started' | 'open' | 'completed';
    shortfall: number;
    surplus?: number;
    shortage?: number;
    matched?: number;
    review?: StocktakeProgress;
  }>;
}
export interface StocktakeGenerationRequest {
  month: string;
  clientMutationId: string;
}
export interface StocktakeGeneration {
  id: string;
  month: string;
  status: 'queued' | 'running' | 'success' | 'error';
  attempts: number;
  createdAt: string;
  updatedAt: string;
  retryAt: string | null;
  buildings: Array<{
    building: WarehouseBuilding;
    status: 'pending' | 'done' | 'error';
    error: string;
  }>;
}
export interface StocktakeWriteRequest {
  scope?: StocktakeScope;
  month: string;
  building: WarehouseBuilding;
  clientMutationId: string;
}
export interface StocktakeBulkRequest extends StocktakeCompleteRequest {
  scope: StocktakeScope;
  balance?: true;
  confirmer: PurchaseApplicationApplicant | null;
  lines: Array<StocktakeDraft & { recordId: string; expectedVersion: number; expectedBookQuantity?: number }>;
}
export interface StocktakeBulkTask {
  scope?: StocktakeScope;
  confirmer?: PurchaseApplicationApplicant | null;
  id: string;
  month: string;
  building: WarehouseBuilding;
  status: 'queued' | 'running' | 'success' | 'error';
  count: number;
  attempts: number;
  createdAt: string;
  updatedAt: string;
  error: string;
  /** Confirmed line count when a partial bulk succeeded (<= count). */
  confirmedCount?: number;
  /** Per-line failures skipped by a partial bulk confirm. */
  failures?: StocktakeBulkFailure[];
}
export interface StocktakeLineRequest
  extends StocktakeWriteRequest, StocktakeDraft {
  recordId: string;
  expectedVersion: number;
  expectedBookQuantity?: number;
}
export interface StocktakeCompleteRequest extends StocktakeWriteRequest {
  expectedVersion: number;
}
export interface StocktakeUndoRequest extends StocktakeCompleteRequest {
  scope: StocktakeScope;
  batchId: string;
}
export interface StocktakeHistory {
  month: string;
  building: WarehouseBuilding;
  recordIds: string[];
}
