import { cachedRead, invalidateReadKey, invalidateReadCache as clearCachedReads, READ_CACHE_UPDATED, readCacheGeneration, readCacheKey, readIdentityVersion, saveRead, setReadCacheIdentity as identifyCachedReads } from './readCache';
import { observeBusinessReceipt, repairSyncRevision } from './businessChanges';
export { READ_CACHE_UPDATED };
export function invalidateReadCache(): void { clearCachedReads(); window.dispatchEvent(new Event('clipflow-read-cache-reset')); }
let lastDenied = -Infinity;
export function setReadCacheIdentity(identity: string): void {
  const before = readCacheGeneration(); identifyCachedReads(identity);
  if (before !== readCacheGeneration()) {
    lastDenied = -Infinity;
    window.dispatchEvent(new Event('clipflow-read-cache-reset'));
  }
}

// Several visible panels can report the same revoked grant in one render.
function permissionDenied(path: string, owner: number): void {
  if (owner !== readIdentityVersion() || !path.startsWith('/api/') || path.split('?')[0] === '/api/auth/status') return;
  invalidateReadCache();
  const now = Date.now();
  if (now - lastDenied < 5000) return;
  lastDenied = now;
  window.dispatchEvent(new Event('workspace-permissions-stale'));
}
export type Dict = Record<string, any>;
// API responses are JSON. Older embedded browsers may lack structuredClone.
export function copyResponse<T>(data: T): T {
  if (typeof structuredClone === 'function') return structuredClone(data);
  return data == null ? data : JSON.parse(JSON.stringify(data));
}

export function checkReadSignal(signal?: AbortSignal | null): void {
  if (signal?.aborted) throw signal.reason ?? new DOMException('请求已取消。', 'AbortError');
}
// Per-document context: a tab must never inherit another tab's cookie identity.
let impersonationContext = '';
export function setImpersonationContext(id: string): void { impersonationContext = id || ''; }

// Repair parts uses POST even for reads. Polling must not invalidate unrelated workbench caches.
export const repairPartsImpersonating = () => !!impersonationContext;
export async function requestRepairParts(command: import('../repair-parts/contract').RepairPartsCommand, signal?: AbortSignal) {
  if (impersonationContext) throw new ApiError('代登录不能办理维修备件。', { status: 403 });
  const path = '/api/repair-management/parts';
  const write = command.action === 'create' || command.action === 'act';
  const options = {method:'POST', body:JSON.stringify(command), signal, timeoutMs:write ? 120000 : 15000};
  return write ? requestJson(path, options)
    : requestResponseJson(path, options, {}, buildHeaders(options, true, path));
}

let assistantClient = '';
let assistantClientReady: Promise<string> | undefined;
// The response may outlive an account switch, including entering/leaving delegated access.
function requestOwner() {
  const identity = readIdentityVersion(), acting = impersonationContext;
  return () => identity === readIdentityVersion() && acting === impersonationContext;
}
function accountChanged(): DOMException {
  return new DOMException('登录身份已变化，请求已取消。若已提交，请在原账号核对结果。', 'AbortError');
}

function isAssistantPath(path: string): boolean { return path === '/api/assistant' || path.startsWith('/api/assistant/'); }
export function assistantClientId(): Promise<string> {
  if (assistantClientReady) return assistantClientReady;
  try { assistantClient = window.sessionStorage.getItem('lighthouse_client') || ''; } catch { /* Retain the channel in memory when storage is unavailable. */ }
  const inherited = /^[A-Za-z0-9_-]{16,80}$/.test(assistantClient);
  const renew = () => {
    assistantClient = window.crypto?.randomUUID?.() || Array.from(window.crypto.getRandomValues(new Uint8Array(16)), byte => byte.toString(16).padStart(2, '0')).join('');
    try { window.sessionStorage.setItem('lighthouse_client', assistantClient); } catch { /* The channel still lasts for this document. */ }
  };
  if (!inherited) renew();
  assistantClientReady = new Promise(resolve => {
    let settled = false, timer = 0;
    const settle = () => { settled = true; window.clearTimeout(timer); resolve(assistantClient); };
    try {
      if (typeof BroadcastChannel === 'undefined') { settle(); return; }
      const channel = new BroadcastChannel('lighthouse-execution-clients');
      const nonce = window.crypto.getRandomValues(new Uint32Array(4)).join('-'), started = performance.timeOrigin;
      const claim = () => {
        window.clearTimeout(timer);
        channel.postMessage({ type: 'claim', id: assistantClient, nonce, started });
        timer = window.setTimeout(settle, 180);
      };
      channel.onmessage = ({ data }) => {
        if (!data || data.id !== assistantClient || data.nonce === nonce) return;
        if (data.type === 'claim' && typeof data.nonce === 'string' && typeof data.started === 'number') {
          // Established documents keep their running channel; simultaneous copies prefer the older document.
          if (settled || started < data.started || started === data.started && nonce < data.nonce) channel.postMessage({ type: 'occupied', id: assistantClient, nonce, target: data.nonce });
          else { renew(); claim(); }
        } else if (!settled && data.type === 'occupied' && data.target === nonce) { renew(); claim(); }
      };
      if (inherited) claim(); else settle();
    } catch { settle(); }
  });
  return assistantClientReady;
}

export const NETWORK_ERROR_MESSAGE = '暂时无法连接服务，请检查网络连接后重试。';
function readableError(message: string): string {
  return /^(?:TypeError:\s*)?(?:Failed to fetch|fetch failed|Load failed|Network request failed|NetworkError(?: when attempting to fetch resource)?)[.!]?$/i.test(message.trim())
    ? NETWORK_ERROR_MESSAGE : message;
}

export type ApiClientHooks = {
  initialAuthResponse?: Promise<Response | null>;
  onOnline?: () => void;
  onOffline?: (message: string, error: unknown) => void;
  onAuthExpired?: (message: string, response: Response, payload: Dict) => void;
  onServerError?: (message: string, response: Response, payload: Dict) => void;
  onRevalidated?: (payload: Dict) => void;
};

export type ApiRequestOptions = RequestInit & {
  timeoutMs?: number;
  fresh?: boolean;
};

export const AUTH_EXPIRED_EVENT = "clipflow-auth-expired";
function signalApiReachable(path: string, instance?: string | null) {
  if (path.startsWith('/api/') && !path.startsWith('/api/usage/')) {
    window.dispatchEvent(new CustomEvent('clipflow-api-reachable', { detail: { instance } }));
  }
}
export const JSON_REQUEST_TIMEOUT_MS = 45_000;
const AUTH_REDIRECT_FLAG = "__clipflowAuthRedirecting";
let loginMethod = 'feishu';
try { loginMethod = new URLSearchParams(window.location.search).get('login') === 'password' ? 'password' : window.sessionStorage.getItem('clipflow-login-method') || 'feishu'; } catch { /* Storage can be disabled by browser policy. */ }

export function rememberLoginMethod(method: 'feishu' | 'password'): void {
  loginMethod = method;
  try { window.sessionStorage.setItem('clipflow-login-method', method); } catch { /* The in-memory preference still works. */ }
  // Preference only; this cookie never authenticates a user.
  try { document.cookie = `clipflow-login-method=${method}; Path=/; Max-Age=31536000; SameSite=Lax${window.location.protocol === 'https:' ? '; Secure' : ''}`; } catch { /* Login remains usable without preference cookies. */ }
}

export function preferredLoginUrl(fallback = ''): string {
  if (loginMethod === 'password' || /^\/learning\/?$/.test(window.location.pathname)) {
    const next = window.location.pathname + window.location.search;
    return `/?login=password&next=${encodeURIComponent(next)}`;
  }
  return fallback || currentLoginUrl();
}

export class ApiError extends Error {
  readonly status: number;
  readonly payload: Dict;
  readonly authRequired: boolean;
  readonly offline: boolean;

  constructor(
    message: string,
    options: {
      status?: number;
      payload?: Dict;
      authRequired?: boolean;
      offline?: boolean;
    } = {},
  ) {
    super(readableError(message));
    this.name = "ApiError";
    this.status = options.status ?? 0;
    this.payload = options.payload || {};
    this.authRequired = Boolean(options.authRequired);
    this.offline = Boolean(options.offline);
  }
}

function buildHeaders(options: RequestInit, json = true, path = ''): Headers {
  const headers = new Headers(options.headers || {});
  if (isAssistantPath(path)) headers.set('X-Lighthouse-Client', assistantClient);
  headers.delete('X-Clipflow-Impersonation');
  headers.set('X-Clipflow-Impersonation', impersonationContext);
  const body = options.body;
  if (json && !headers.has("Content-Type") && !(typeof FormData !== "undefined" && body instanceof FormData)) {
    headers.set("Content-Type", "application/json");
  }
  return headers;
}

function requestSignalWithTimeout(
  externalSignal: AbortSignal | null | undefined,
  timeoutMs: number,
): {
  signal: AbortSignal;
  timedOut: () => boolean;
  cleanup: () => void;
} {
  const controller = new AbortController();
  let timeoutTriggered = false;
  const abortFromExternal = () => controller.abort();
  if (externalSignal?.aborted) {
    abortFromExternal();
  } else {
    externalSignal?.addEventListener("abort", abortFromExternal, { once: true });
  }
  const timer = window.setTimeout(() => {
    timeoutTriggered = true;
    controller.abort();
  }, Math.max(1000, timeoutMs));
  return {
    signal: controller.signal,
    timedOut: () => timeoutTriggered,
    cleanup: () => {
      window.clearTimeout(timer);
      externalSignal?.removeEventListener("abort", abortFromExternal);
    },
  };
}

function currentLoginUrl(): string {
  if (typeof window === "undefined") return "/api/auth/login";
  const next = `${window.location.pathname}${window.location.search}`;
  return `/api/auth/login?next=${encodeURIComponent(next || "/")}`;
}

function shouldSuppressAuthRedirect(): boolean {
  if (typeof window === "undefined") return true;
  const path = window.location.pathname.replace(/\/$/, "") || "/";
  const params = new URLSearchParams(window.location.search);
  const isSignatureRoute = path === "/signature" || params.get("__page") === "/signature" || params.get("mode") === "signature";
  return Boolean(isSignatureRoute && (params.get("request_id") || params.get("record_id") || params.get("temporary_id")));
}

function scheduleAuthRedirect(loginUrl: string): void {
  if (typeof window === "undefined" || shouldSuppressAuthRedirect()) return;
  const state = window as unknown as Record<string, unknown>;
  if (state[AUTH_REDIRECT_FLAG]) return;
  state[AUTH_REDIRECT_FLAG] = true;
  window.setTimeout(() => {
    window.location.assign(loginUrl || currentLoginUrl());
  }, 0);
}

function authExpiredDetail(message: string, payload: Dict): Dict {
  return {
    message,
    login_url: preferredLoginUrl(String(payload.login_url || payload.loginUrl || '')),
  };
}

export async function requestJson(
  path: string,
  options: ApiRequestOptions = {},
  hooks: ApiClientHooks = {},
  revalidate?: () => Promise<Dict>,
): Promise<Dict> {
  const current = requestOwner();
  if (isAssistantPath(path)) {
    await assistantClientId();
    if (!current()) throw accountChanged();
  }
  const { fresh, ...request } = options;
  const method = String(request.method || 'GET').toUpperCase();
  if (impersonationContext && !['GET', 'HEAD'].includes(method) && path.startsWith('/api/workspace-layouts/')) {
    throw new ApiError('临时代登录只能查看布局，不能修改或自动迁移该人员的个人布局。', { status: 403 });
  }
  const businessWrite = method !== 'GET' && method !== 'HEAD'
    && !path.startsWith('/api/workspace-layouts/') && path !== '/api/usage/events'
    && !(method === 'POST' && path.split('?')[0] === '/api/workbench/item-note/previews')
    && !['/api/workbench/draft','/api/workbench/notice-convergence-preview','/api/repair-management/prefill'].includes(path.split('?')[0])
    && (!path.startsWith('/api/assistant/') || /\/plans\/[^/]+\/confirm/.test(path));
  if (businessWrite) invalidateReadCache();
  const key = method === 'GET' && request.cache !== 'no-store' && request.credentials !== 'omit' &&
      (!request.headers || !new Headers(request.headers).has('Authorization'))
    ? readCacheKey(path, window.location.origin) : '';
  // Explicit refresh also invalidates older in-flight reads before they return.
  if (key && (fresh || request.cache === 'reload')) invalidateReadKey(key);
  const stamp = readCacheGeneration(key);
  const flightKey = key + ':' + stamp;
  const load = () => requestResponseJson(path, request, hooks, buildHeaders(request, true, path));
  if (!key || fresh || request.cache === 'reload') {
    try {
      const data = await load(); saveRead(key, data, stamp); return data;
    } finally {
      // A concurrent list read may have seen the pre-write state, even when
      // the server committed the change and the client lost the receipt.
      if (businessWrite && current()) invalidateReadCache();
    }
  }
  const hit = cachedRead(key);
  if (hit) {
    if (!request.signal?.aborted && Date.now() - hit.at > 3000) {
      let task = readRevalidations.get(flightKey);
      if (!task) {
        const refresh = revalidate ? revalidate() : requestResponseJson(path, { ...request, signal: undefined }, {}, buildHeaders(request, true, path));
        task = trackRead(flightKey, refresh
          .then(data => {
            if (saveRead(key, data, stamp)) {
              window.dispatchEvent(new CustomEvent(READ_CACHE_UPDATED, { detail: { path } }));
            }
            return data;
          })
          .catch(error => {
            if (error.status === 403 && stamp === readCacheGeneration(key)) invalidateReadCache();
            throw error;
          }));
      }
      const onRevalidated = hooks.onRevalidated;
      // Refresh callbacks can observe the result after a foreground reader has returned.
      if (onRevalidated) task.retain = true;
      void task.promise.then(data => {
        if (stamp !== readCacheGeneration(key) || request.signal?.aborted) return;
        onRevalidated?.call(hooks, copyResponse(data));
      }).catch(() => undefined);
    }
    if (request.signal?.aborted) throw new ApiError('请求已取消。');
    return hit.data;
  }
  // A caller-owned cancellation must not cancel another page's request.
  if (request.signal) { const data = await load(); saveRead(key, data, stamp); return data; }
  const task = readRevalidations.get(flightKey) ??
    trackRead(flightKey, load().then(data => { saveRead(key, data, stamp); return data; }));
  task.readers++;
  const data = await task.promise;
  return finishRead(task, data);
}

type SharedRead = { promise: Promise<Dict>; readers: number; retain: boolean };
const readRevalidations = new Map<string, SharedRead>();
function trackRead(key: string, read: Promise<Dict>): SharedRead {
  const task = { readers: 0, retain: false, promise: read.finally(() => {
    if (readRevalidations.get(key) === task) readRevalidations.delete(key);
  }) };
  readRevalidations.set(key, task);
  return task;
}
function finishRead(task: SharedRead, data: Dict): Dict {
  // The cache is serialized and the flight is closed to new readers before delivery.
  return --task.readers === 0 && !task.retain ? data : copyResponse(data);
}

export async function requestPeople(path: string, options: ApiRequestOptions = {}): Promise<Dict> {
  const {signal, fresh, ...request} = options;
  const url = new URL(path, window.location.origin);
  const force = fresh || request.cache === 'reload' || url.searchParams.get('refresh') === '1';
  // The server receives refresh=1; its response belongs to the same directory and filters.
  if (force && url.searchParams.get('refresh') === '1') url.searchParams.delete('refresh');
  const key = readCacheKey(url, window.location.origin, 'people');
  if (!key || (request.method || 'GET').toUpperCase() !== 'GET' || request.credentials === 'omit' || request.headers) {
    return requestJson(path, { ...request, signal, cache: 'no-store' });
  }
  checkReadSignal(signal);
  if (force) invalidateReadKey(key);
  const hit = cachedRead(key, 30_000);
  if (hit) return hit.data;
  const stamp = readCacheGeneration(key), flightKey = key + ':' + stamp;
  let flight = readRevalidations.get(flightKey);
  if (!flight) {
    flight = trackRead(flightKey, requestJson(path, { ...request, cache: 'no-store' }).then(data => {
      if (!data.warning && !data.warnings?.length && data.ready !== false && !data.directory_syncing
          && !data.empty_reason && !Object.values(data.sources||{}).some(source=>source && (source as Dict).ok===false))
        saveRead(key, data, stamp);
      return data;
    }).catch(error => {
      if (error.status === 403 && stamp === readCacheGeneration(key)) invalidateReadCache();
      throw error;
    }));
  }
  const task = flight;
  task.readers++;
  return new Promise<Dict>((resolve, reject) => {
    const cancel = () => reject(new DOMException('请求已取消。', 'AbortError'));
    signal?.addEventListener('abort', cancel, {once:true});
    void task.promise.then(data => {
      if (signal?.aborted || stamp !== readCacheGeneration(key)) cancel();
      else resolve(finishRead(task, data));
    },reject).finally(() => signal?.removeEventListener('abort',cancel));
  });
}

window.addEventListener(AUTH_EXPIRED_EVENT, () => { setImpersonationContext(''); setReadCacheIdentity(''); readRevalidations.clear(); });
window.addEventListener('clipflow-business-changed', () => { invalidateReadCache(); readRevalidations.clear(); });

async function requestResponseJson(
  path: string,
  options: ApiRequestOptions,
  hooks: ApiClientHooks,
  headers?: HeadersInit,
): Promise<Dict> {
  const { timeoutMs = JSON_REQUEST_TIMEOUT_MS, ...fetchOptions } = options;
  const requestSignal = requestSignalWithTimeout(fetchOptions.signal, timeoutMs);
  const identity = readIdentityVersion();
  const acting = impersonationContext;
  const syncAtStart = repairSyncRevision();
  const current = requestOwner();
  try {
    const preloaded = path.startsWith('/api/auth/status?') ? await hooks.initialAuthResponse : null;
    if (requestSignal.signal.aborted) throw new ApiError('请求已取消。');
    const response = preloaded ?? await fetch(path, {
      ...fetchOptions,
      credentials: fetchOptions.credentials || "same-origin",
      headers,
      signal: requestSignal.signal,
    });
    let payload: Dict = {};
    let invalidPayload = false;
    if (response.status !== 204 && fetchOptions.method?.toUpperCase() !== "HEAD") {
      try {
        const parsed: unknown = await response.json();
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) invalidPayload = true;
        else payload = parsed as Dict;
      } catch (error) {
        if (requestSignal.signal.aborted || (response.status !== 401 && !(error instanceof SyntaxError))) throw error;
        invalidPayload = true;
      }
    }
    if (!current()) throw accountChanged();
    if (requestSignal.signal.aborted) {
      throw new ApiError('请求已取消。');
    }
    const checkingPassword = fetchOptions.method?.toUpperCase() === 'POST' && /\/api\/auth\/password\/(?:login|reset|change)$/.test(path.split('?')[0]);
    if ((response.status === 401 && !checkingPassword) || payload.auth_required) {
      const message = String(payload.error || "登录已过期，请重新扫码登录。");
      const detail = authExpiredDetail(message, payload);
      hooks.onAuthExpired?.(message, response, payload);
      window.dispatchEvent(new CustomEvent(AUTH_EXPIRED_EVENT, { detail }));
      scheduleAuthRedirect(String(detail.login_url || ""));
      throw new ApiError(message, { status: response.status, payload, authRequired: true });
    }
    if (response.status === 403 && acting === impersonationContext && options.credentials !== 'omit') {
      permissionDenied(path, identity);
    }
    if (response.status >= 500) {
      hooks.onServerError?.(readableError(String(payload.error || "当前请求暂未完成，请稍后重试。")), response, payload);
    }
    if (!response.ok || payload.ok === false) {
      throw new ApiError(String(payload.error || `HTTP ${response.status}`), { status: response.status, payload });
    }
    if (invalidPayload) {
      throw new ApiError("服务器响应格式异常，当前输入已保留，请重试。", { status: response.status });
    }
    if (!response.redirected) signalApiReachable(path, response.headers.get('X-ClipFlow-Instance'));
    hooks.onOnline?.();
    const data = Object.prototype.hasOwnProperty.call(payload, "data") ? payload.data : payload;
    if (!response.redirected && options.credentials !== 'omit' && acting === impersonationContext &&
        !(options.headers && new Headers(options.headers).has('Authorization'))) {
      // Refresh is advisory. A malformed optional receipt cannot turn an acknowledged save into a retry.
      try { observeBusinessReceipt(path, options, data, identity, response.status, syncAtStart); }
      catch { console.warn('业务变更回执无法识别'); }
    }
    return data;
  } catch (error: unknown) {
    if (requestSignal.signal.aborted) {
      throw new ApiError(requestSignal.timedOut() ? "请求超时，请稍后重试。" : "请求已取消。");
    }
    if (error instanceof ApiError) throw error;
    if (!current()) throw accountChanged();
    hooks.onOffline?.(NETWORK_ERROR_MESSAGE, error);
    window.dispatchEvent(new Event("clipflow-api-offline"));
    throw new ApiError(NETWORK_ERROR_MESSAGE, { offline: true });
  } finally {
    requestSignal.cleanup();
  }
}

export type RemoteSourceRefreshKind = "maintenance" | "repair" | "change" | "event";

export async function requestFile(path: string, options: ApiRequestOptions = {}): Promise<File> {
  const current = requestOwner();
  if (isAssistantPath(path)) {
    await assistantClientId();
    if (!current()) throw accountChanged();
  }
  const { timeoutMs = 180_000, ...fetchOptions } = options;
  const requestSignal = requestSignalWithTimeout(fetchOptions.signal, timeoutMs);
  try {
    const response = await fetch(path, {
      ...fetchOptions, credentials: fetchOptions.credentials || "same-origin",
      headers: buildHeaders(fetchOptions, true, path), signal: requestSignal.signal,
    });
    if (!current()) throw accountChanged();
    if (!response.ok || response.headers.get("Content-Type")?.includes("json")) {
      const payload = await response.json().catch(() => ({} as Dict));
      if (!current()) throw accountChanged();
      const authRequired = response.status === 401 || Boolean(payload.auth_required);
      if (!authRequired && response.status === 403 && options.credentials !== 'omit') permissionDenied(path, readIdentityVersion());
      const message = String(payload.error || (authRequired ? "登录已过期，请重新登录。" : `下载失败（HTTP ${response.status}）`));
      if (authRequired) {
        const detail = authExpiredDetail(message, payload);
        window.dispatchEvent(new CustomEvent(AUTH_EXPIRED_EVENT, { detail }));
        scheduleAuthRedirect(String(detail.login_url || ""));
      }
      throw new ApiError(message, { status: response.status, payload, authRequired });
    }
    const blob = await response.blob();
    if (!current()) throw accountChanged();
    if (!blob.size) throw new ApiError("下载文件为空，请重试。");
    const encodedName = /filename\*=UTF-8''([^;]+)/i.exec(response.headers.get("Content-Disposition") || "")?.[1];
    const fileName = encodedName ? decodeURIComponent(encodedName) : "下载文件";
    if (!response.redirected) signalApiReachable(path, response.headers.get('X-ClipFlow-Instance'));
    return new File([blob], fileName, { type: blob.type });
  } catch (error) {
    if (requestSignal.signal.aborted) {
      throw new ApiError(requestSignal.timedOut() ? "文件生成或下载超时，请稍后重试。" : "下载已取消。");
    }
    if (!(error instanceof ApiError) && !current()) throw accountChanged();
    if (!(error instanceof ApiError) && error instanceof Error &&
        (error instanceof TypeError || readableError(error.message) === NETWORK_ERROR_MESSAGE)) {
      window.dispatchEvent(new Event("clipflow-api-offline"));
      throw new ApiError(NETWORK_ERROR_MESSAGE, { offline: true });
    }
    throw error;
  } finally {
    requestSignal.cleanup();
  }
}

export async function downloadFile(path: string, options: ApiRequestOptions = {}): Promise<void> {
  const file = await requestFile(path, options);
  const url = URL.createObjectURL(file);
  const link = document.createElement("a");
  link.href = url;
  link.download = file.name;
  document.body.appendChild(link);
  link.click();
  link.remove();
  window.setTimeout(() => URL.revokeObjectURL(url), 60_000);
}

type RemoteSourceRefreshOptions = {
  scope?: string;
  month?: string;
  signal?: AbortSignal | null;
  maxWaitMs?: number;
  onProgress?: (status: Dict) => void;
};

// Only the first two reads of an accepted operation are accelerated. Never replay a write.
export function pendingReadDelay(attempt: number, normal: number): number {
  return attempt === 0 ? Math.min(normal, 150) : attempt === 1 ? Math.min(normal, 380) : normal;
}

export function waitWithSignal(delayMs: number, signal?: AbortSignal | null): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new ApiError("请求已取消。"));
      return;
    }
    const timer = window.setTimeout(() => {
      signal?.removeEventListener("abort", abort);
      resolve();
    }, delayMs);
    const abort = () => {
      window.clearTimeout(timer);
      signal?.removeEventListener("abort", abort);
      reject(new ApiError("请求已取消。"));
    };
    signal?.addEventListener("abort", abort, { once: true });
  });
}

export async function refreshRemoteSourceAndWait(
  kind: RemoteSourceRefreshKind,
  startPath: string,
  options: RemoteSourceRefreshOptions = {},
): Promise<Dict> {
  const startPayload = await requestJson(
    startPath,
    { method: kind === "event" ? "POST" : "GET", cache: "no-store", signal: options.signal || undefined },
  );
  options.onProgress?.(startPayload);
  if (startPayload.mock_external === true) return startPayload;

  const inflightKey = `${kind}_refresh_inflight`;
  if (
    startPayload[inflightKey] === false
    && (
      startPayload[`${kind}_refresh_reused`] === true
      || startPayload[`${kind}_refreshed_at`]
    )
  ) {
    return startPayload;
  }
  if (
    kind === "event"
    && options.month
    && startPayload.event_refresh_month
    && String(startPayload.event_refresh_month) !== String(options.month)
  ) {
    throw new ApiError("其他月份的事件数据正在刷新，请稍后再试。");
  }

  const deadline = Date.now() + Math.max(15_000, options.maxWaitMs ?? 180_000);
  // Check short refreshes early, then back off for slower external sources.
  let attempt = 0;
  let delayMs = 650;
  while (Date.now() < deadline) {
    await waitWithSignal(pendingReadDelay(attempt++, delayMs), options.signal);
    const params = new URLSearchParams({
      kind,
      scope: options.scope || "ALL",
    });
    if (options.month) params.set("month", options.month);
    const status = await requestJson(
      `/api/source-refresh-status?${params.toString()}`,
      {
        signal: options.signal || undefined,
        cache: "no-store",
      },
    );
    options.onProgress?.(status);
    if (status.status === "success") {
      return status.result && typeof status.result === "object"
        ? { ...status.result, ...status }
        : status;
    }
    if (status.status === "failed") {
      throw new ApiError(String(status.error || "远端数据刷新失败。"));
    }
    if (attempt >= 3) delayMs = Math.min(2_500, Math.round(delayMs * 1.25));
  }
  throw new ApiError("后台刷新等待超时，当前仍显示上次成功数据；可稍后再试。");
}

export async function requestBinaryJson(
  path: string,
  body: BodyInit,
  options: RequestInit = {},
  hooks: ApiClientHooks = {},
): Promise<Dict> {
  const current = requestOwner();
  if (isAssistantPath(path)) {
    await assistantClientId();
    if (!current()) throw accountChanged();
  }
  return requestResponseJson(path, {
    ...options, method: options.method || "POST", body, timeoutMs: 120_000,
  }, hooks, buildHeaders({ ...options, body }, false, path));
}

export interface UploadProgressEvent {
  loaded: number;
  total: number;
}

export type UploadJsonOptions = {
  timeoutMs?: number;
  signal?: AbortSignal | null;
  onProgress?: (event: UploadProgressEvent) => void;
  hooks?: ApiClientHooks;
};

// Streaming multipart upload using XHR so a FormData file streams from disk instead of
// buffering the whole body into memory.  Reuses the centralized auth/error/offline handling
// of requestJson.  Never retries (uploads must not be re-sent automatically).
export async function uploadJson(path: string, body: FormData, options: UploadJsonOptions = {}): Promise<Dict> {
  const current = requestOwner();
  if (isAssistantPath(path)) {
    await assistantClientId();
    if (!current()) throw accountChanged();
  }
  const { timeoutMs = 600_000, signal: externalSignal, onProgress, hooks = {} } = options;
  const controller = new AbortController();
  let timedOut = false;
  const abortFromExternal = () => controller.abort();
  if (externalSignal?.aborted) {
    controller.abort();
  } else {
    externalSignal?.addEventListener("abort", abortFromExternal, { once: true });
  }
  const timer = window.setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, Math.max(1000, timeoutMs));
  const cleanup = () => {
    window.clearTimeout(timer);
    externalSignal?.removeEventListener("abort", abortFromExternal);
  };
  try {
    const headers = buildHeaders({ body }, true, path);
    return await new Promise<Dict>((resolve, reject) => {
      const xhr = new XMLHttpRequest();
      xhr.open("POST", path);
      headers.forEach((value, name) => xhr.setRequestHeader(name, value));
      xhr.withCredentials = true;
      xhr.responseType = "json";
      xhr.timeout = timeoutMs;
      controller.signal.addEventListener("abort", () => xhr.abort(), { once: true });
      if (onProgress && xhr.upload) {
        xhr.upload.onprogress = (event) => {
          if (current() && event.lengthComputable) onProgress({ loaded: event.loaded, total: event.total });
        };
      }
      xhr.onload = () => {
        if (!current()) return reject(accountChanged());
        let payload: Dict = {};
        let invalidPayload = false;
        try {
          const parsed = xhr.response;
          if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) invalidPayload = true;
          else payload = parsed as Dict;
        } catch {
          payload = {};
        }
        if (xhr.status === 401 || payload.auth_required) {
          const message = String(payload.error || "登录已过期，请重新扫码登录。");
          const detail = authExpiredDetail(message, payload);
          hooks.onAuthExpired?.(message, null as unknown as Response, payload);
          window.dispatchEvent(new CustomEvent(AUTH_EXPIRED_EVENT, { detail }));
          scheduleAuthRedirect(String(detail.login_url || ""));
          reject(new ApiError(message, { status: xhr.status, payload, authRequired: true }));
          return;
        }
        if (xhr.status === 403) permissionDenied(path, readIdentityVersion());
        if (xhr.status >= 500) {
          hooks.onServerError?.(readableError(String(payload.error || "服务异常，请稍后重试。")), null as unknown as Response, payload);
        }
        const okStatus = xhr.status >= 200 && xhr.status < 300;
        if (!okStatus || payload.ok === false) {
          reject(new ApiError(String(payload.error || `HTTP ${xhr.status}`), { status: xhr.status, payload }));
          return;
        }
        if (invalidPayload) {
          reject(new ApiError("服务器响应格式异常，当前输入已保留，请重试。", { status: xhr.status }));
          return;
        }
        signalApiReachable(path, xhr.getResponseHeader?.('X-ClipFlow-Instance'));
        hooks.onOnline?.();
        resolve(Object.prototype.hasOwnProperty.call(payload, "data") ? payload.data : payload);
      };
      xhr.onerror = () => {
        if (!current()) return reject(accountChanged());
        // Match requestJson semantics: a cancellation (external abort or timeout) is NOT an
        // offline state.  Only a genuine transport failure should raise the global offline banner.
        if (controller.signal.aborted) {
          reject(new ApiError(timedOut ? "上传超时，网络较慢或文件过大，请稍后重试。" : "上传已取消。"));
          return;
        }
        hooks.onOffline?.(NETWORK_ERROR_MESSAGE, new Error("network error"));
        window.dispatchEvent(new Event("clipflow-api-offline"));
        reject(new ApiError(NETWORK_ERROR_MESSAGE, { offline: true }));
      };
      xhr.ontimeout = () => {
        timedOut = true;
        reject(new ApiError("上传超时，网络较慢或文件过大，请稍后重试。"));
      };
      xhr.onabort = () => {
        if (timedOut) reject(new ApiError("上传超时，网络较慢或文件过大，请稍后重试。"));
        else reject(new ApiError("上传已取消。"));
      };
      // If the caller's signal was already aborted before the abort listener could be attached,
      // never open a real network request — reject immediately with "cancelled".
      if (controller.signal.aborted) {
        reject(new ApiError(timedOut ? "上传超时，网络较慢或文件过大，请稍后重试。" : "上传已取消。"));
        return;
      }
      xhr.send(body);
    });
  } catch (error) {
    if (controller.signal.aborted) {
      throw new ApiError(timedOut ? "上传超时，网络较慢或文件过大，请稍后重试。" : "上传已取消。");
    }
    throw error;
  } finally {
    cleanup();
  }
}
