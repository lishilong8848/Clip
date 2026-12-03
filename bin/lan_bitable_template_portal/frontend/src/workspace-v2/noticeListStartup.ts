import type { Dict } from './client';
import { NOTICE_IDS, noticeListFilters, noticeListPages, noticeListPath, noticeListQuery } from './noticeListQuery';

type NoticeStartup = { account: string; path: string; data: Dict };
export type TakeInitialNotice = () => Promise<NoticeStartup | null> | undefined;

export function startInitialNoticeRead(url: URL, auth: Promise<Response | null>, signal: AbortSignal): TakeInitialNotice | undefined {
  const params = url.searchParams;
  const scope = params.get('scope');
  if ((params.get('__page') || url.pathname) !== '/workbench-lite' || !scope || document.hidden ||
      ['buildings','record_id','active_item_id','change_confirmation'].some(key => params.has(key))) return;
  let pending: Promise<NoticeStartup | null> | undefined = auth.then(async response => {
    if (!response?.ok || signal.aborted) return null;
    const envelope = await response.clone().json();
    const status = envelope.ok === true && envelope.data;
    const user = status?.user;
    if (!status?.logged_in || !user?.open_id || user.impersonation || user.role === 'guest' ||
        !Array.isArray(user.modules) || !Array.isArray(status.scope_options) ||
        !status.scope_options.some((option: Dict) => option.value === scope)) return null;
    const filters = noticeListFilters(params, user);
    const types = filters.workType === 'all' ? NOTICE_IDS : NOTICE_IDS.filter(type => type === filters.workType);
    if (!types.some(type => user.modules.includes(type))) return null;
    const path = noticeListPath(noticeListQuery(scope, filters, noticeListPages(params)));
    const controller = new AbortController();
    const abort = () => controller.abort();
    signal.addEventListener('abort', abort, { once: true });
    const timer = window.setTimeout(abort, 3500);
    try {
      if (signal.aborted) return null;
      const response = await fetch(path, { credentials: 'same-origin', cache: 'no-store', signal: controller.signal });
      if (!response.ok || response.redirected) return null;
      const payload = await response.json();
      const data = payload.ok === true && payload.data;
      return data?.source_snapshot_ready !== false && Array.isArray(data?.records) && Array.isArray(data?.ongoing)
        ? { account: String(user.open_id), path, data } : null;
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
