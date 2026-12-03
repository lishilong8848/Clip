<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue';
import { NButton } from 'naive-ui';
import { requestJson } from './client';

type Kind = 'visit' | 'click' | 'request';
type Row = {
  client: string; module: string; module_label: string; page: string; page_label: string;
  kind: Kind; action_label: string; detail_label: string; count: number; total_ms: number; max_ms: number | null;
};
type Summary = {start: string; end: string; rows: Row[]};
const kindLabels = {visit: '页面访问', click: '控件点击', request: '接口耗时'};
const clients = {web_v2: '新版网页', web_legacy: '经典网页', web_standalone: '独立网页', qt: '桌面客户端'};
const days = ref('7');
const client = ref('');
const selectedModule = ref('');
const kind = ref<Kind>('visit');
const timeOrder = ref<'average'|'maximum'|'count'>('average');
const page = ref(1);
const pageSize = 25;
const loading = ref(false);
const error = ref('');
const summary = ref<Summary>();
let request: AbortController | undefined;

async function refresh() {
  request?.abort();
  const current = request = new AbortController();
  loading.value = true;
  error.value = '';
  summary.value = undefined;
  try {
    const data = await requestJson('/api/usage/summary?days=' + days.value,
      {signal: current.signal, cache: 'no-store', timeoutMs: 10000, background: true});
    if (!current.signal.aborted) summary.value = data as Summary;
  } catch (reason) {
    if (!current.signal.aborted) error.value = reason instanceof Error ? reason.message : '读取失败，请刷新重试。';
  } finally {
    if (!current.signal.aborted) loading.value = false;
  }
}
watch(days, refresh, {immediate: true});
onBeforeUnmount(() => request?.abort());

const modules = computed(() => [...new Map(summary.value?.rows.map(row => [row.module, row.module_label]))]
  .sort((a, b) => a[1].localeCompare(b[1], 'zh-CN')));
watch(summary, data => {
  if (data && !modules.value.some(([key]) => key === selectedModule.value)) selectedModule.value = '';
});
const filtered = computed(() => (summary.value?.rows ?? []).filter(row =>
  (!client.value || row.client === client.value) && (!selectedModule.value || row.module === selectedModule.value)));
const totals = computed(() => filtered.value.reduce((counts, row) => {
  counts[row.kind] += row.count;
  return counts;
}, {visit: 0, click: 0, request: 0}));
const average = (row: Row) => row.total_ms / row.count;
const ranked = computed(() => {
  const merged = new Map<string, Row>();
  for (const row of filtered.value) {
    if (row.kind !== kind.value) continue;
    const key = [row.module, row.page, row.action_label, row.detail_label].join('/');
    const bucket = merged.get(key);
    if (!bucket) merged.set(key, {...row});
    else {
      bucket.count += row.count;
      bucket.total_ms += row.total_ms;
      if (row.max_ms !== null) bucket.max_ms = Math.max(bucket.max_ms ?? 0, row.max_ms);
    }
  }
  const score = kind.value !== 'request' || timeOrder.value === 'count' ? (row: Row) => row.count
    : timeOrder.value === 'maximum' ? (row: Row) => row.max_ms ?? 0 : average;
  return [...merged.entries()].sort(([, a], [, b]) => score(b) - score(a) || b.count - a.count);
});
const pageCount = computed(() => Math.max(1, Math.ceil(ranked.value.length / pageSize)));
watch([summary, client, selectedModule, kind, timeOrder], () => { page.value = 1; });
const rows = computed(() => ranked.value.slice((page.value - 1) * pageSize, page.value * pageSize));
const number = new Intl.NumberFormat('zh-CN');
const duration = (ms: number) => ms < 1000 ? number.format(Math.round(ms)) + ' ms' : (ms / 1000).toFixed(2) + ' s';
</script>

<template>
  <section class="usage-dashboard" aria-labelledby="usage-title">
    <header class="usage-header">
      <div>
        <h1 id="usage-title">使用统计</h1>
        <p v-if="summary">{{ summary.start }} 至 {{ summary.end }}（北京时间）</p>
      </div>
      <NButton secondary :loading="loading" @click="refresh">刷新</NButton>
    </header>
    <div class="usage-filters">
      <label>统计周期 <select v-model="days"><option value="1">今日</option><option value="7">近 7 天</option><option value="30">近 30 天</option></select></label>
      <label>客户端 <select v-model="client"><option value="">全部</option><option v-for="(label, key) in clients" :key="key" :value="key">{{ label }}</option></select></label>
      <label>功能 <select v-model="selectedModule"><option value="">全部功能</option><option v-for="[key, label] in modules" :key="key" :value="key">{{ label }}</option></select></label>
    </div>
    <p v-if="error" role="alert" class="usage-error">{{ error }}</p>
    <p v-else-if="loading" role="status">正在读取本机统计…</p>
    <template v-else-if="summary">
      <div class="usage-metrics" role="group" aria-label="统计指标">
        <button v-for="(label, key) in kindLabels" :key="key" type="button" :aria-pressed="kind === key" @click="kind = key">
          <span>{{ label }}</span><strong>{{ number.format(totals[key]) }} <small>{{ key === 'request' ? '次采样' : '次' }}</small></strong>
        </button>
      </div>
      <div class="usage-results">
        <div class="usage-rank-header">
          <h2>{{ kindLabels[kind] }}排行</h2>
          <label v-if="kind === 'request'">排序
            <select v-model="timeOrder">
              <option value="average">平均耗时</option><option value="maximum">最长耗时</option><option value="count">采样次数</option>
            </select>
          </label>
        </div>
        <p class="usage-note" v-if="kind === 'request'">耗时为浏览器观测的接口响应时间，包含网络传输和自动请求。样本数可用于判断排名参考价值。</p>
        <p class="usage-note" v-else-if="kind === 'click'">按点击所在页面、控件类型及识别到的操作或导航目的地汇总。未识别的操作仍计入对应控件类型。</p>
        <p v-if="!rows.length" role="status">所选范围暂无统计记录。</p>
        <div v-else class="usage-table">
          <table :aria-label="kindLabels[kind] + '排行'">
            <thead><tr><th scope="col">功能</th><th scope="col">{{ kind === 'request' ? '接口分类' : '页面' }}</th>
              <th v-if="kind === 'click'" scope="col">控件类型</th><th v-if="kind === 'click'" scope="col">操作或前往页面</th>
              <th scope="col">{{ kind === 'request' ? '样本数' : '次数' }}</th>
              <th v-if="kind === 'request'" scope="col">平均耗时</th><th v-if="kind === 'request'" scope="col">最长耗时</th></tr></thead>
            <tbody><tr v-for="[key, row] in rows" :key="key">
              <td>{{ row.module_label }}</td><td>{{ row.page_label }}</td><td v-if="kind === 'click'">{{ row.action_label }}</td>
              <td v-if="kind === 'click'">{{ row.detail_label || '未细分' }}</td>
              <td>{{ number.format(row.count) }}</td><td v-if="kind === 'request'">{{ duration(average(row)) }}</td>
              <td v-if="kind === 'request'">{{ duration(row.max_ms ?? 0) }}</td>
            </tr></tbody>
          </table>
        </div>
        <nav v-if="pageCount > 1" class="usage-pagination" aria-label="排行分页">
          <NButton size="small" :disabled="page === 1" @click="page--">上一页</NButton>
          <span>{{ page }} / {{ pageCount }} 页 · {{ ranked.length }} 项</span>
          <NButton size="small" :disabled="page === pageCount" @click="page++">下一页</NButton>
        </nav>
      </div>
    </template>
  </section>
</template>

<style scoped>
.usage-dashboard { max-width: 1240px; margin-inline: auto; padding: clamp(14px, 3vw, 32px); }
.usage-header,.usage-rank-header,.usage-pagination { display:flex; align-items:center; justify-content:space-between; gap:12px; }
.usage-header h1 { margin:0; font-size: clamp(22px, 3vw, 29px); }
.usage-header p,.usage-note { color:var(--v2-muted,#58687a); margin:6px 0 0; }
.usage-filters { display:flex; flex-wrap:wrap; gap:12px 20px; margin:22px 0 16px; }
label { display:inline-flex; align-items:center; flex-wrap:wrap; gap:8px; font-size:14px; }
select { min-height:36px; max-width:100%; padding:5px 10px; color:inherit; background:var(--v2-surface,Canvas); border:1px solid var(--v2-line,#bac6d4); border-radius:6px; font:inherit; }
.usage-metrics { display:grid; grid-template-columns: repeat(auto-fit,minmax(min(150px,100%),1fr)); gap:12px; margin-block:18px; }
.usage-metrics button { display:grid; gap:7px; text-align:start; cursor:pointer; color:inherit; font:inherit; border:1px solid var(--v2-line,#bac6d4); background:var(--v2-surface,Canvas); border-radius:9px; padding:14px 16px; }
.usage-metrics button[aria-pressed="true"] { border-color:var(--v2-primary,#08798e); box-shadow:inset 0 3px var(--v2-primary,#08798e); }
.usage-metrics strong { font-size:24px; font-variant-numeric:tabular-nums; }
.usage-metrics small { font-size:13px; font-weight:400; }
.usage-results { padding:16px; border:1px solid var(--v2-line,#bac6d4); border-radius:9px; background:var(--v2-surface,Canvas); }
.usage-rank-header { flex-wrap:wrap; }
h2 { margin:0; font-size:18px; }
.usage-table { overflow:auto; margin-top:14px; }
table { width:100%; border-collapse:collapse; text-align:start; font-size:14px; }
th,td { padding:10px 12px; border-bottom:1px solid var(--v2-line,#bac6d4); text-align:start; }
th { white-space:nowrap; }
td { font-variant-numeric:tabular-nums; }
.usage-pagination { justify-content:flex-end; flex-wrap:wrap; margin-top:14px; }
.usage-error { color:var(--v2-danger,#a02525); }
</style>
