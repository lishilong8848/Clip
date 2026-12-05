import { requestJson } from './client';
import { onScopeDispose } from 'vue';
import { usePageConfirmation } from '../usePageConfirmation';
import { beijingDate } from './modules';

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
const previewFreshMs = 2000;

async function readNoticeSeals(scopes: string[], day: string, signal: AbortSignal) {
  const params = new URLSearchParams({ scope: scopes.length === 1 ? scopes[0] : 'ALL', month: day.slice(0, 7), view: 'seals' });
  const data = await requestJson('/api/personal-calendar?' + params, { cache: 'no-store', timeoutMs: 6500, signal });
  const windows: SealWindow[] = [];
  if (data.day !== day || !Array.isArray(data.seal_windows)) return { windows, uncertain: true };
  let uncertain = data.seal_status !== 'ready';
  for (const row of data.seal_windows) {
    const start = Date.parse(row?.start), end = Date.parse(row?.end);
    if (!row?.title || !Array.isArray(row.scopes) || !(start < end)) { uncertain = true; continue; }
    const buildings = row.scopes.filter((code: string) => scopes.includes('ALL') || (scopes.includes('CAMPUS') && [...'ABCDE'].includes(code)) || scopes.includes(code));
    if (!row.scopes.length || buildings.length) windows.push({ title: row.title, start, end, buildings });
  }
  return { windows, uncertain };
}

export function useNoticeSealConfirmation() {
  const {confirmation, requestConfirmation, resolveConfirmation} = usePageConfirmation();
  const controller = new AbortController();
  onScopeDispose(() => controller.abort());
  let previewRead: { key: string; started: number; result: ReturnType<typeof readNoticeSeals> } | undefined;
  const allowedScopes = (scopes: string[]) => [...new Set(scopes.filter(Boolean))].sort();
  const read = (allowed: string[], day: string) => readNoticeSeals(allowed.length ? allowed : ['ALL'], day, controller.signal)
    .catch(() => ({ windows: [] as SealWindow[], uncertain: true }));

  function primeNoticeSeal(scopes: string[]) {
    const day = beijingDate(), allowed = allowedScopes(scopes);
    previewRead = { key: JSON.stringify([day, allowed]), started: performance.now(), result: read(allowed, day) };
  }

  async function confirmNoticeSeal(scopes: string[]) {
    const day = beijingDate(), allowed = allowedScopes(scopes);
    const preview = previewRead;
    previewRead = undefined;
    let snapshot = await (preview?.key === JSON.stringify([day, allowed]) && performance.now() - preview.started < previewFreshMs
      ? preview.result : read(allowed, day));
    if (controller.signal.aborted) return false;
    const today = beijingDate();
    if (today !== day) snapshot = await read(allowed, today);
    if (controller.signal.aborted) return false;
    const now = Date.now();
    const active = snapshot.windows.filter(row => row.start <= now && now < row.end);
    if (!active.length && !snapshot.uncertain) return true;
    return requestConfirmation({
      title: '封网发送确认', tone: 'warning', confirmLabel: '确认发送', cancelLabel: '取消发送',
      message: snapshot.uncertain ? '封网信息暂未核实。请人工核对，确认后再发送。' : '当前处于以下封网时段，请核对后确认是否发送通告。',
      details: active.map(row => `${snapshot.uncertain ? '上次核验' : '封网中'} · ${row.title} · ${row.buildings.length ? row.buildings.map(code => code === '110' ? '110站' : `${code}楼`).join('、') : '全园区'} · ${formatSealTimeRange(row.start, row.end)}`),
    });
  }

  return { confirmation, primeNoticeSeal, confirmNoticeSeal, requestConfirmation, resolveConfirmation };
}
