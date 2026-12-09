<template>
  <section class="handover-review" :aria-busy="loading || reading">
    <header v-if="!inDialog || selected" class="review-tools">
      <div v-if="!inDialog || document?.batch" class="review-heading">
        <h1 v-if="!inDialog">交接班审核</h1>
        <span v-if="document?.batch" class="review-status">{{ batchLabel }}</span>
      </div>
      <div v-if="selected" role="group" aria-label="审核楼栋" class="review-buildings">
        <NButton v-for="building in buildings" :key="building.scope" size="small" secondary
          :type="building.scope === selected.scope ? 'primary' : 'default'"
          :aria-pressed="building.scope === selected.scope" @click="select(building.scope)">{{ building.label }}</NButton>
      </div>
      <select v-if="selected" data-native-select :value="selected.scope" class="review-building-select" aria-label="审核楼栋"
        @change="select(($event.target as HTMLSelectElement).value)">
        <option v-for="building in buildings" :key="building.scope" :value="building.scope">{{ building.label }}</option>
      </select>
      <div v-if="selected?.url" class="review-actions">
        <NButton size="small" secondary :disabled="reading" aria-label="重新读取审核表" @click="loadDocument">
          <RefreshCw :size="15" aria-hidden="true" />
        </NButton>
        <NButton size="small" tag="a" secondary :href="selected.url" target="_blank" rel="noopener noreferrer">
          打开原审核页<ArrowUpRight :size="14" aria-hidden="true" />
        </NButton>
      </div>
    </header>
    <NSpin v-if="loading" size="small" description="正在读取审核入口" />
    <NAlert v-else-if="error" type="error" :bordered="false">
      {{ error }} <NButton text @click="load">重新读取</NButton>
    </NAlert>
    <template v-else-if="selected">
      <NAlert v-if="selected.invalid" type="warning" :bordered="false">
        {{ selected.label }}的审核地址无效，请联系管理员核对配置。
      </NAlert>
      <NEmpty v-else-if="!selected.url" :description="selected.label + '暂未配置审核链接'" />
      <NSpin v-else-if="reading && !document" size="small" description="正在读取本班审核表" />
      <NAlert v-else-if="documentError" type="warning" :bordered="false">{{ documentError }}</NAlert>
      <article v-else-if="activeTable" class="review-content" :aria-label="selected.label + '交接班审核表'">
        <header ref="sectionHeader" class="review-content-head">
          <label class="review-section">
            <span>审核分区</span>
            <select v-model.number="section" data-native-select aria-label="审核分区">
              <option v-for="(table, index) in document?.tables" :key="index" :value="index">
                {{ table.title }}（{{ table.rows.length }}）
              </option>
            </select>
          </label>
          <span v-if="document?.review_stage" class="review-status">{{ document.review_stage }}</span>
        </header>
        <div class="review-table-scroll" :class="{'review-single-column': activeTable.columns.length === 1}"
          tabindex="0" role="region" :aria-label="activeTable.title">
          <table role="table">
            <thead><tr><th v-for="(column, index) in activeTable.columns" :key="index" scope="col">{{ column }}</th></tr></thead>
            <tbody>
              <tr v-for="(row, index) in visibleRows" :key="index">
                <td v-for="(column, cell) in activeTable.columns" :key="cell" :data-label="column">{{ row[cell] || '—' }}</td>
              </tr>
            </tbody>
          </table>
        </div>
        <footer v-if="pageCount > 1" class="review-pagination">
          <span>第 {{ page }} / {{ pageCount }} 页 · 共 {{ activeTable.rows.length }} 条</span>
          <NButton size="small" secondary :disabled="page <= 1" @click="changePage(page - 1)">上一页</NButton>
          <NButton size="small" secondary :disabled="page >= pageCount" @click="changePage(page + 1)">下一页</NButton>
        </footer>
      </article>
      <NEmpty v-else :description="emptyMessage" />
    </template>
    <NEmpty v-else description="当前账号暂无可审核楼栋" />
  </section>
</template>

<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, ref, watch } from 'vue';
import { ArrowUpRight, RefreshCw } from 'lucide-vue-next';
import { NAlert, NButton, NEmpty, NSpin } from 'naive-ui';
import { requestJson } from '../client';

type Scope = {value: string; label: string};
type Building = {scope: string; label: string; url: string; invalid: boolean};
type ReviewTable = {title: string; columns: string[]; rows: string[][]};
type ReviewDocument = {
  scope: string; status: string; batch?: {date: string; shift: 'day' | 'night'};
  tables?: ReviewTable[]; review_stage?: string;
};
const props = defineProps<{scopes: Scope[]; scope?: string; inDialog?: boolean}>();
const emit = defineEmits<{ 'switch-scope': [string] }>();
const buildings = ref<Building[]>([]);
const selectedScope = ref('');
const selected = computed(() => buildings.value.find(building => building.scope === selectedScope.value));
const loading = ref(true);
const error = ref('');
const reading = ref(false);
const document = ref<ReviewDocument>();
const documentError = ref('');
const sectionHeader = ref<HTMLElement>();
const section = ref(0);
const page = ref(1);
const pageSize = 8;
const activeTable = computed(() => document.value?.tables?.[section.value]);
const pageCount = computed(() => Math.ceil((activeTable.value?.rows.length || 0) / pageSize));
const visibleRows = computed(() => activeTable.value?.rows.slice((page.value - 1) * pageSize, page.value * pageSize) || []);
const batchLabel = computed(() => {
  const batch = document.value?.batch;
  return batch ? batch.date + ' · ' + (batch.shift === 'night' ? '夜班' : '白班') : '';
});
const emptyMessage = computed(() => document.value?.status === 'pending' ? '本班审核表尚未生成' :
  document.value?.status === 'unconfigured' ? '该楼栋尚未接入审核' : '本班暂无审核内容');
let linksRead: AbortController | undefined;
let documentRead: AbortController | undefined;

function reviewUrl(value: unknown) {
  if (typeof value !== 'string') return '';
  try {
    const url = new URL(value);
    if (['http:', 'https:'].includes(url.protocol) && url.origin !== location.origin &&
        !url.username && !url.password && !url.search && !url.hash) return url.href;
  } catch { /* No usable original page. */ }
  return '';
}

function select(scope: string) {
  if (scope === selectedScope.value) return;
  selectedScope.value = scope;
  emit('switch-scope', scope);
}

function changePage(value: number) {
  if (value < 1 || value > pageCount.value || value === page.value) return;
  page.value = value;
  void nextTick(() => sectionHeader.value?.scrollIntoView({block: 'nearest', inline: 'nearest'}));
}

async function load() {
  linksRead?.abort();
  const controller = new AbortController();
  linksRead = controller;
  loading.value = true;
  buildings.value = [];
  error.value = '';
  try {
    const data = await requestJson('/api/handover-links', {signal: controller.signal, cache: 'no-store'});
    if (controller.signal.aborted) return;
    const allowed = new Set(props.scopes.map(item => item.value));
    const options: Scope[] = Array.isArray(data.scope_options) ? data.scope_options : [];
    buildings.value = options.filter(item => /^(?:[A-EH]|110)$/.test(item.value) && (allowed.has('ALL') || allowed.has(item.value)))
      .map(({value, label}) => {
        const configured = data.links?.[value];
        const url = reviewUrl(configured);
        return {scope: value, label, url, invalid: !!configured && !url};
      });
    selectedScope.value = (buildings.value.find(item => item.scope === props.scope) ||
      buildings.value.find(item => item.url) || buildings.value[0])?.scope || '';
  } catch (e) {
    if (!controller.signal.aborted) error.value = e instanceof Error ? e.message : '读取审核链接失败';
  } finally {
    if (!controller.signal.aborted) loading.value = false;
  }
}

async function loadDocument() {
  documentRead?.abort();
  const building = selected.value;
  documentError.value = '';
  reading.value = Boolean(building?.url);
  if (!building?.url) return;
  const controller = new AbortController();
  documentRead = controller;
  try {
    const data = await requestJson('/api/handover/review/' + building.scope,
      {signal: controller.signal, cache: 'no-store'});
    if (controller.signal.aborted) return;
    if (data.scope !== building.scope || data.status === 'unavailable') throw new Error('审核数据暂未取到，请重试。');
    const title = activeTable.value?.title;
    document.value = data as ReviewDocument;
    const previous = document.value.tables?.findIndex(table => table.title === title) ?? -1;
    section.value = Math.max(0, previous);
    page.value = Math.min(page.value, pageCount.value || 1);
  } catch (e) {
    if (controller.signal.aborted) return;
    document.value = undefined;
    documentError.value = e instanceof Error ? e.message : '读取审核数据失败，请重试。';
  } finally {
    if (!controller.signal.aborted) reading.value = false;
  }
}

watch(() => props.scopes.map(item => item.value).join(','), load, {immediate: true});
watch(() => props.scope, scope => {
  if (scope && buildings.value.some(item => item.scope === scope)) selectedScope.value = scope;
}, {flush: 'sync'});
watch(() => selected.value?.scope, () => {
  document.value = undefined;
  section.value = 0;
  page.value = 1;
  void loadDocument();
}, {flush: 'sync'});
watch(section, () => { page.value = 1; });
onBeforeUnmount(() => { linksRead?.abort(); documentRead?.abort(); });
</script>

<style scoped>
.handover-review{display:grid;gap:8px;min-width:0}
.review-tools{
  display:grid;grid-template-columns:auto minmax(0,1fr) auto;
  grid-template-areas:"heading buildings actions";align-items:center;gap:6px 10px;
  padding:3px 8px;border:1px solid var(--v2-border);border-radius:8px;background:var(--lh-surface,#fff);
}
.review-heading,.review-actions{display:flex;align-items:center;gap:8px}
.review-heading{grid-area:heading;flex-wrap:wrap;row-gap:2px}
.review-heading h1{margin:0;font-size:1.125rem;line-height:1.35;white-space:nowrap}
.review-buildings{grid-area:buildings;display:flex;flex-wrap:wrap;gap:6px;min-width:0}
.review-building-select{display:none}
.review-actions{grid-area:actions;justify-self:end}
.review-buildings .n-button,.review-actions .n-button{min-height:30px}
.review-actions .n-button:first-child{padding-inline:8px}
.review-actions svg{margin-inline-start:4px}
.review-actions .n-button:first-child svg{margin-inline-start:0}
.review-status{color:var(--v2-muted);font-size:.8125rem;white-space:nowrap}
.review-content{min-width:0;border:1px solid var(--v2-border);border-radius:8px;background:var(--lh-surface,#fff)}
.review-content-head,.review-pagination{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:8px 12px}
.review-content-head{border-bottom:1px solid var(--v2-border)}
.review-section{display:flex;align-items:center;gap:8px;min-width:0}
.review-section span{white-space:nowrap}
.review-section select,.review-building-select{min-width:0;max-width:min(58vw,320px);min-height:34px;border:1px solid var(--v2-border);border-radius:6px;padding:4px 8px;font:inherit;color:inherit;background:var(--lh-surface-subtle,#f4f7fa)}
.review-table-scroll{overflow-x:auto}
.review-table-scroll table{width:100%;border-collapse:collapse;text-align:left;table-layout:auto}
.review-table-scroll th,.review-table-scroll td{padding:9px 12px;border-bottom:1px solid var(--v2-border);vertical-align:top;min-width:5rem}
.review-table-scroll th{background:var(--lh-surface-subtle,#f4f7fa);color:var(--v2-ink)}
.review-table-scroll td{white-space:pre-wrap;overflow-wrap:anywhere}
.review-table-scroll tr:last-child td{border-bottom:0}
.review-pagination{justify-content:flex-end;border-top:1px solid var(--v2-border)}
.review-pagination span{margin-inline-end:auto;color:var(--v2-muted)}

@media(max-width:760px){
  .review-tools{grid-template-columns:minmax(0,1fr) auto;grid-template-areas:"heading heading" "buildings actions";padding-block:6px}
  .review-buildings{display:none}
  .review-building-select{display:block;grid-area:buildings;justify-self:start;min-width:88px;min-height:44px}
  .review-table-scroll table,.review-table-scroll tbody,.review-table-scroll tr{display:block}
  .review-table-scroll thead{position:absolute;width:1px;height:1px;overflow:hidden;clip-path:inset(50%)}
  .review-table-scroll tr{padding:4px 0;border-bottom:1px solid var(--v2-border)}
  .review-table-scroll td{display:grid;grid-template-columns:minmax(4rem,30%) minmax(0,1fr);gap:8px;padding:6px 10px;border:0}
  .review-table-scroll td::before{content:attr(data-label);color:var(--v2-muted)}
  .review-single-column td{display:block}
  .review-single-column td::before{content:none}
}
@media(pointer:coarse){
  .review-buildings .n-button,.review-actions .n-button{min-width:44px;min-height:44px}
  .review-buildings .n-button{padding-inline:7px}
}
</style>
