import { requestJson } from './client';

const timeOptions: Intl.DateTimeFormatOptions = {
  timeZone: 'Asia/Shanghai', month: 'long', day: 'numeric', hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
};
const time = new Intl.DateTimeFormat('zh-CN', timeOptions);
const fullTime = new Intl.DateTimeFormat('zh-CN', { ...timeOptions, year: 'numeric' });
const year = new Intl.DateTimeFormat('zh-CN', { timeZone: 'Asia/Shanghai', year: 'numeric' });

export function formatSealTimeRange(start: number, end: number) {
  const format = year.format(start) === year.format(end) ? time : fullTime;
  return `${format.format(start)} 至 ${format.format(end)}`;
}

export type SealWindow = { title: string; start: number; end: number; buildings: string[] };

export async function readNoticeSeals(scopes: string[], day: string, signal: AbortSignal, retry: boolean) {
  const params = new URLSearchParams({ scope: scopes.length === 1 ? scopes[0] : 'ALL', month: day.slice(0, 7), view: 'seals' });
  if (retry) params.set('retry', 'seal');
  const data = await requestJson('/api/personal-calendar?' + params, { cache: 'no-store', timeoutMs: 6500, signal, background: true });
  const windows: SealWindow[] = [];
  if (data.seal_status !== 'ready' || data.day !== day || !Array.isArray(data.seal_windows)) return { windows, uncertain: true };
  let uncertain = false;
  for (const row of data.seal_windows) {
    const start = Date.parse(row?.start), end = Date.parse(row?.end);
    if (!row?.title || !Array.isArray(row.scopes) || !(start < end)) { uncertain = true; continue; }
    const buildings = row.scopes.filter((code: string) => scopes.includes('ALL') || (scopes.includes('CAMPUS') && [...'ABCDE'].includes(code)) || scopes.includes(code));
    if (!row.scopes.length || buildings.length) windows.push({ title: row.title, start, end, buildings });
  }
  return { windows, uncertain };
}
