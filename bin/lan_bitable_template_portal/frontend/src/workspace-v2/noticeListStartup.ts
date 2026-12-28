import type { Dict } from './client';
import { portalFetch } from '../api/transport';
import { NOTICE_IDS, noticeListFilters, noticeListInitialQuery, noticeListPath } from './noticeListQuery';
import { defaultNoticeScope, moduleScope, readScopeMemory } from './scopeMemory';

type NoticeStartup = { account: string; path: string; data: Dict };
export type TakeInitialNotice = () => Promise<NoticeStartup | null> | undefined;

export function startInitialNoticeRead(url: URL, auth: Promise<Response | null>, signal: AbortSignal): TakeInitialNotice | undefined {
  const params = url.searchParams;
  if ((params.get('__page') || url.pathname) !== '/workbench-lite' || document.hidden ||
      ['record_id','active_item_id','change_confirmation'].some(key => params.has(key))) return;
  let pending: Promise<NoticeStartup | null> | undefined = auth.then(async response => {
    if (!response?.ok || signal.aborted) return null;
    const envelope = await response.clone().json();
    const status = envelope.ok === true && envelope.data;
    const user = status?.user;
    if (!status?.logged_in || !user?.open_id || user.impersonation || user.role === 'guest' ||
        !Array.isArray(user.modules) || !Array.isArray(status.scope_options)) return null;
    const scopes = status.scope_options;
    const scope = params.get('scope') || moduleScope('notices', scopes, readScopeMemory(user).notices || '',
      defaultNoticeScope(scopes, String(status.default_scope || '')));
    if (!scope || !scopes.some((option: Dict) => option.value === scope)) return null;
    const filters = noticeListFilters(params, user);
    const types = filters.workType === 'all' ? NOTICE_IDS : NOTICE_IDS.filter(type => type === filters.workType);
    if (!types.some(type => user.modules.includes(type))) return null;
    const query=noticeListInitialQuery(scope,params,user,status.scope_options);
    if(!query)return null;
    const buildings=query.get('buildings')?.split(',');
    const path = noticeListPath(query);
    const controller = new AbortController();
    const abort = () => controller.abort();
    signal.addEventListener('abort', abort, { once: true });
    const timer = window.setTimeout(abort, 3500);
    try {
      if (signal.aborted) return null;
      const response = await portalFetch(path, { mode:'same-origin', redirect:'error', cache:'no-store', signal:controller.signal });
      if (!response.ok || response.redirected) return null;
      const payload = await response.json();
      const data = payload.ok === true && payload.data;
      const ready=(part:Dict)=>part?.source_snapshot_ready!==false&&Array.isArray(part?.records)&&Array.isArray(part?.ongoing);
      const complete=buildings?buildings.every(code=>ready(data?.partitions?.[code])):ready(data);
      return complete ? { account: String(user.open_id), path, data } : null;
    } finally {
      clearTimeout(timer);
      signal.removeEventListener('abort', abort);
    }
  }).catch(() => null);
  return () => {
    const result = pending;
    pending = undefined;
    return result;
  };
}
