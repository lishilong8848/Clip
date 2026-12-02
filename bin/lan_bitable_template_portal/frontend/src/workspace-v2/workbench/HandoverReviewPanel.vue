<template>
  <section class="handover-review" :aria-busy="loading || reading">
    <h1 v-if="!inDialog">交接班审核</h1>
    <NSpin v-if="loading" size="small" description="正在读取审核入口" />
    <NAlert v-else-if="error" type="error" :bordered="false">
      {{ error }} <NButton text @click="load">重新读取</NButton>
    </NAlert>
    <template v-else-if="selected">
      <header class="review-tools">
        <div role="group" aria-label="审核楼栋" class="review-buildings">
          <NButton v-for="building in buildings" :key="building.scope" secondary
            :type="building.scope === selected.scope ? 'primary' : 'default'"
            :aria-pressed="building.scope === selected.scope" @click="select(building.scope)">{{ building.label }}</NButton>
        </div>
        <div v-if="selected.url && !forbidden" class="review-actions">
          <NButton secondary :disabled="reading" aria-label="重新读取审核表" @click="loadDocument">
            <RefreshCw :size="16" aria-hidden="true" />
          </NButton>
          <NButton tag="a" secondary :href="selected.url" target="_blank" rel="noopener noreferrer">
            打开原页<ArrowUpRight :size="15" aria-hidden="true" />
          </NButton>
        </div>
      </header>
      <p v-if="selected.url && !forbidden" class="review-status">此处只读。修改、审核确认及上传请连接内网后在原页办理。</p>
      <NSpin v-if="reading" size="small" :description="'正在读取' + selected.label + '审核表'" />
      <NAlert v-else-if="reviewError" type="warning" :bordered="false">{{ reviewError }}</NAlert>
      <article v-else-if="review?.status === 'ready'" class="review-document" :aria-label="selected.label + '交接班审核正文'">
        <h2>{{ review.title }}</h2>
        <p class="review-status">{{ batchLabel }}</p>
        <section v-for="(table, index) in review.tables" :key="index">
          <h3>{{ table.title }}</h3>
          <div class="review-table-scroll" role="region" :aria-label="table.title" tabindex="0">
            <table>
              <thead><tr><th v-for="(column, i) in table.columns" :key="i" scope="col">{{ column }}</th></tr></thead>
              <tbody><tr v-for="(row, i) in table.rows" :key="i">
                <td v-for="(cell, j) in row" :key="j">{{ cell }}</td>
              </tr></tbody>
            </table>
          </div>
        </section>
      </article>
      <NEmpty v-else-if="review?.status === 'pending'" :description="[batchLabel, '上游审核表尚未生成或正文正在准备'].filter(Boolean).join(' · ')" />
      <NEmpty v-else-if="review?.status === 'empty'" :description="[batchLabel, '本班次暂无可读正文'].filter(Boolean).join(' · ')" />
      <NAlert v-else-if="selected.invalid" type="warning" :bordered="false">
        {{ selected.label }}的审核地址无效，请联系管理员核对配置。
      </NAlert>
      <NEmpty v-else :description="selected.label + '暂未配置审核链接'" />
    </template>
    <NEmpty v-else description="当前账号暂无可审核楼栋" />
  </section>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue';
import { ArrowUpRight, RefreshCw } from 'lucide-vue-next';
import { NAlert, NButton, NEmpty, NSpin } from 'naive-ui';
import { ApiError, requestJson } from '../client';

type Scope = {value: string; label: string};
type Building = {scope: string; label: string; url: string; invalid: boolean};
type Review = {
  status: 'ready' | 'pending' | 'empty' | 'unconfigured' | 'unavailable';
  batch?: {date: string; shift: 'day' | 'night'};
  title?: string;
  tables?: {title: string; columns: string[]; rows: string[][]}[];
};
const props = defineProps<{scopes: Scope[]; scope?: string; inDialog?: boolean}>();
const emit = defineEmits<{ 'switch-scope': [string] }>();
const buildings = ref<Building[]>([]);
const selectedScope = ref('');
const selected = computed(() => buildings.value.find(building => building.scope === selectedScope.value));
const loading = ref(true);
const error = ref('');
const review = ref<Review | null>(null);
const reading = ref(false);
const reviewError = ref('');
const forbidden = ref(false);
const batchLabel = computed(() => {
  const batch = review.value?.batch;
  return batch?.date ? batch.date + ' ' + (batch.shift === 'day' ? '白班' : '夜班') : '';
});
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
  review.value = null;
  reviewError.value = '';
  forbidden.value = false;
  reading.value = false;
  const building = selected.value;
  if (loading.value || !building?.url) return;
  const controller = new AbortController();
  documentRead = controller;
  reading.value = true;
  try {
    const data = await requestJson('/api/handover/review/' + encodeURIComponent(building.scope),
      {signal: controller.signal, cache: 'no-store', timeoutMs: 8500});
    if (controller.signal.aborted || selectedScope.value !== building.scope) return;
    if (data.scope !== building.scope || data.status === 'unavailable') {
      reviewError.value = '暂时无法读取' + building.label + '审核正文，请稍后重试或在内网打开原页。';
    } else if (data.status === 'unconfigured') {
      reviewError.value = building.label + '的审核入口已变更，请重新读取审核楼栋。';
      forbidden.value = true;
    } else {
      review.value = data as Review;
    }
  } catch (e) {
    if (controller.signal.aborted) return;
    forbidden.value = e instanceof ApiError && (e.status === 401 || e.status === 403);
    reviewError.value = forbidden.value ? '当前账号无法查看该楼栋审核表。' : '读取审核正文失败，请重试。';
  } finally {
    if (!controller.signal.aborted) reading.value = false;
  }
}

watch(() => props.scopes.map(item => item.value).join(','), load, {immediate: true});
watch(() => props.scope, scope => {
  if (scope && buildings.value.some(item => item.scope === scope)) selectedScope.value = scope;
}, {flush: 'sync'});
watch([loading, selectedScope], loadDocument, {flush: 'sync'});
onBeforeUnmount(() => { linksRead?.abort(); documentRead?.abort(); });
</script>

<style scoped>
.handover-review{display:grid;gap:12px;min-width:0}
h1{margin:0;font-size:1.35rem}
.review-tools,.review-buildings,.review-actions{display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.review-tools{justify-content:space-between}
.review-buildings .n-button,.review-actions .n-button{min-height:36px}
.review-actions svg{margin-inline-start:4px}
.review-status{margin:0;color:var(--v2-muted);font-size:.85rem}
.review-document{display:grid;gap:12px;min-width:0}
.review-document h2,.review-document h3{margin:0 0 8px}
.review-table-scroll{overflow:auto;border:1px solid var(--v2-border);border-radius:8px}
.review-table-scroll table{width:100%;border-collapse:collapse;text-align:left}
.review-table-scroll th,.review-table-scroll td{padding:8px 12px;border-bottom:1px solid var(--v2-border);vertical-align:top;min-width:7rem}
.review-table-scroll th{background:var(--soft-face);font-weight:600}
.review-table-scroll td{white-space:pre-wrap;overflow-wrap:anywhere}
.review-table-scroll tr:last-child td{border-bottom:0}
@media(pointer:coarse){.review-buildings .n-button,.review-actions .n-button{min-height:44px}}
</style>
