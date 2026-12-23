<template>
  <section class="handover-review" :aria-busy="loading || reading">
    <header v-if="!inDialog || selected" class="review-tools">
      <div v-if="!inDialog" class="review-heading">
        <h1 v-if="!inDialog">交接班审核</h1>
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
        <NButton size="small" secondary aria-label="重新读取审核表" @click="loadDocument">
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
      <div v-else class="review-frame-wrap">
        <NSpin v-if="reading" size="small" description="正在读取本班审核页" />
        <iframe ref="reviewFrame" :key="frameKey" :src="frameUrl" :title="selected.label + '交接班审核页'"
          class="review-frame" sandbox="allow-scripts" referrerpolicy="no-referrer"
          :style="{height: frameHeight + 'px'}" @load="reading = false" />
      </div>
    </template>
    <NEmpty v-else description="当前账号暂无可审核楼栋" />
  </section>
</template>

<script setup lang="ts">
import { computed, onMounted, onBeforeUnmount, ref, watch } from 'vue';
import { ArrowUpRight, RefreshCw } from 'lucide-vue-next';
import { NAlert, NButton, NEmpty, NSpin } from 'naive-ui';
import { requestJson } from '../client';

type Scope = {value: string; label: string};
type Building = {scope: string; label: string; url: string; invalid: boolean};
const props = defineProps<{scopes: Scope[]; scope?: string; inDialog?: boolean}>();
const emit = defineEmits<{ 'switch-scope': [string] }>();
const buildings = ref<Building[]>([]);
const selectedScope = ref('');
const selected = computed(() => buildings.value.find(building => building.scope === selectedScope.value));
const loading = ref(true);
const error = ref('');
const reading = ref(false);
const frameKey = ref(0);
const frameHeight = ref(420);
const reviewFrame = ref<HTMLIFrameElement>();
const frameUrl = computed(() => '/handover/review/' + (selected.value?.scope || '').toLowerCase());
let linksRead: AbortController | undefined;

function receiveHeight(event: MessageEvent) {
  if (event.source !== reviewFrame.value?.contentWindow || event.origin !== 'null' ||
      event.data?.type !== 'lighthouse-handover-height') return;
  const height = Number(event.data.height);
  if (Number.isFinite(height) && height > 0) frameHeight.value = Math.max(180, Math.ceil(height));
}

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

function loadDocument() {
  frameHeight.value = 420;
  reading.value = Boolean(selected.value?.url);
  frameKey.value++;
}

watch(() => props.scopes.map(item => item.value).join(','), load, {immediate: true});
watch(() => props.scope, scope => {
  if (scope && buildings.value.some(item => item.scope === scope)) selectedScope.value = scope;
}, {flush: 'sync'});
watch(() => selected.value?.scope, loadDocument, {flush: 'sync'});
onMounted(() => window.addEventListener('message', receiveHeight));
onBeforeUnmount(() => {
  linksRead?.abort();
  window.removeEventListener('message', receiveHeight);
});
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
.review-frame-wrap{min-width:0;width:100%;position:relative}
.review-frame{display:block;width:100%;border:0;background:var(--lh-surface,#fff);border-radius:8px}
.review-building-select{min-width:0;max-width:min(58vw,320px);min-height:34px;border:1px solid var(--v2-border);border-radius:6px;padding:4px 8px;font:inherit;color:inherit;background:var(--lh-surface-subtle,#f4f7fa)}

@media(max-width:760px){
  .review-tools{grid-template-columns:minmax(0,1fr) auto;grid-template-areas:"heading heading" "buildings actions";padding-block:6px}
  .review-buildings{display:none}
  .review-building-select{display:block;grid-area:buildings;justify-self:start;min-width:88px;min-height:44px}
}
@media(pointer:coarse){
  .review-buildings .n-button,.review-actions .n-button{min-width:44px;min-height:44px}
  .review-buildings .n-button{padding-inline:7px}
}
</style>
