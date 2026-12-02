type Entry = { at: number; json: string };
const entries = new Map<string, Entry>();
const LIST_PATHS = new Set([
  '/api/scope-overview', '/api/handover-links', '/api/events/overview', '/api/events/monthly',
  '/api/repair-management/records', '/api/repair-management/bootstrap',
  '/api/capacity/water/bootstrap', '/api/capacity/water/records',
  '/api/drills', '/api/drills/bootstrap', '/api/critical-guard/bootstrap', '/api/critical-guard/tasks',
  '/api/daily-tasks', '/api/daily-tasks/bootstrap', '/api/learning/bootstrap', '/api/learning/papers',
  '/api/cabinet-power/buildings', '/api/cabinet-power/overview', '/api/cabinet-power/racks', '/api/cabinet-power/batches',
  '/api/auth/accounts', '/api/link-directory',
]);
const PEOPLE_PATHS = new Set([
  '/api/repair-management/people', '/api/auth/permission-approvers',
  '/api/risk-inspections/people', '/api/work-handovers/people', '/api/tool-self-check/inventory/people',
  '/api/signatures/people', '/api/signatures/temporary/people', '/api/signatures/management/mop-people',
  '/api/learning/people', '/api/learning/sharing/people', '/api/feishu-workpartner/people',
  '/api/signatures/management/people',
]);
const QUICK_PATHS = new Set([
  '/api/workbench', '/api/repair-management/status', '/api/learning/profile',
  '/api/plan-convergence/maintenance/records', '/api/plan-convergence/change/records',
]);
let identity = '', identityVersion = 0, generation = 0, sequence = 0, bytes = 0;
const refreshed = new Map<string, number>();
export const READ_CACHE_UPDATED = 'clipflow-read-cache-updated';
export function invalidateReadCache(): void { entries.clear(); refreshed.clear(); bytes = 0; generation = ++sequence; }
export function invalidateReadKey(key:string): void {
  if (!key) return;
  // Bound metadata for long-lived workstations with many distinct searches.
  if (refreshed.size >= 256 && !refreshed.has(key)) invalidateReadCache();
  const old=entries.get(key);
  if (old) { bytes-=old.json.length; entries.delete(key); }
  refreshed.set(key,++sequence);
}
export function setReadCacheIdentity(next: string): void {
  if (next !== identity) { identity = next; identityVersion++; invalidateReadCache(); }
}
export function readIdentityVersion(): number { return identityVersion; }
export function readCacheGeneration(key?:string): number { return (key && refreshed.get(key)) || generation; }
const MAX_AGE_MS = 60_000;
export function hasCachedRead(key: string): boolean {
  const hit = entries.get(key);
  return !!hit && Date.now() - hit.at <= MAX_AGE_MS;
}
export function readCacheKey(path: string | URL, origin: string, kind: 'list'|'people'|'quick' = 'list'): string {
  if (!identity) return '';
  const url = typeof path === 'string' ? new URL(path, origin) : path;
  const allowed = kind === 'people'
    ? PEOPLE_PATHS.has(url.pathname) || /^\/api\/tool-self-check\/workspace\/[a-zA-Z0-9_-]+\/people$/.test(url.pathname)
    : (kind === 'quick' ? QUICK_PATHS : LIST_PATHS).has(url.pathname);
  if (url.origin !== origin || !allowed || ['refresh', 'force', 'prefetch', 'token'].some(key => url.searchParams.has(key))) return '';
  url.searchParams.sort();
  return JSON.stringify([identity,kind,url.pathname,url.search]);
}
export function cachedRead(key: string, freshForMs?: number): { data: Record<string, any>; at: number } | null {
  const entry = entries.get(key);
  if (!entry) return null;
  const age = Date.now() - entry.at;
  if (age > MAX_AGE_MS) { entries.delete(key); bytes -= entry.json.length; return null; }
  if (freshForMs !== undefined && age >= freshForMs) return null;
  entries.delete(key); entries.set(key, entry);
  return { data: JSON.parse(entry.json), at: entry.at };
}
export function saveRead(key: string, value: Record<string, any>, stamp: number): boolean {
  if (!key || stamp !== readCacheGeneration(key) || !value || typeof value !== 'object' || Array.isArray(value)
      || value.source_snapshot_ready === false || value.ready === false || value.stale === true || value.error) return false;
  const json = JSON.stringify(value);
  if (json.length > 1_000_000) return false;
  const previous = entries.get(key);
  bytes -= previous?.json.length || 0;
  entries.delete(key); entries.set(key, { at: Date.now(), json }); bytes += json.length;
  while (entries.size > 48 || bytes > 8_000_000) {
    const oldest = entries.keys().next().value!;
    bytes -= entries.get(oldest)!.json.length; entries.delete(oldest);
  }
  return previous?.json !== json;
}
