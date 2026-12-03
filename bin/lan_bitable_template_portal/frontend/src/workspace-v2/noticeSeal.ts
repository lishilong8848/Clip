import { h } from 'vue';
import type { DialogApi } from 'naive-ui';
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

export async function confirmNoticeSeals(dialog: DialogApi, scopes: string[], today: string, signal: AbortSignal, onUncertain: () => void) {
  const starts = Date.parse(`${today}T00:00:00+08:00`);
  const params = new URLSearchParams({ scope: scopes.length === 1 ? scopes[0] : 'ALL', month: today.slice(0, 7), view: 'seals' });
  const relevant: { title: string; start: number; end: number; buildings: string[] }[] = [];
  let uncertain = true;
  try {
    const data = await requestJson('/api/personal-calendar?' + params, { cache: 'no-store', timeoutMs: 2600, signal });
    uncertain = data.seal_status !== 'ready' || data.day !== today || !Array.isArray(data.seal_windows);
    for (const row of Array.isArray(data.seal_windows) ? data.seal_windows : []) {
      if (!row || !Array.isArray(row.scopes)) { uncertain = true; continue; }
      const start = Date.parse(row.start), end = Date.parse(row.end);
      if (!Number.isFinite(start) || !Number.isFinite(end) || end <= start) { uncertain = true; continue; }
      const buildings: string[] = row.scopes;
      if (start >= starts + 86400000 || end <= starts || (scopes.length && buildings.length && !scopes.some(code => buildings.includes(code)))) continue;
      relevant.push({ title: String(row.title || '封网'), start, end, buildings: buildings.filter(code => !scopes.length || scopes.includes(code)) });
    }
  } catch { uncertain = true; }
  if (signal.aborted) return false;
  if (!relevant.length) {
    if (uncertain) onUncertain();
    return true;
  }
  return new Promise<boolean>(resolve => {
    function finish(approved: boolean) {
      signal.removeEventListener('abort', cancel);
      resolve(approved);
    }
    function cancel() { finish(false); warning.destroy(); }
    const warning = dialog.warning({
      title: '今日封网提醒',
      content: () => h('div', { style: { overflowWrap: 'anywhere' } }, [
        h('ul', { style: { paddingInlineStart: '18px', maxHeight: '45dvh', overflowY: 'auto' } }, relevant.map(row =>
          h('li', [h('strong', row.title), h('div', `${formatSealTimeRange(row.start, row.end)}${row.buildings.length ? ' · ' + row.buildings.map(code => code === '110' ? '110站' : code + '楼').join('、') : ''}`)]))),
        uncertain ? h('p', '未取得最新封网信息，请核对后决定是否继续。') : null,
      ]),
      positiveText: '确认发送', negativeText: '不发送', maskClosable: false, closable: false,
      onPositiveClick: () => { finish(true); }, onNegativeClick: () => { finish(false); }, onAfterLeave: () => finish(false),
    });
    signal.addEventListener('abort', cancel, { once: true });
  });
}
