<template>
  <aside v-if="visible.length || uncertain" class="notice-seal-banner" role="status" aria-label="封网提示">
    <ul v-if="visible.length">
      <li v-for="row in visible" :key="JSON.stringify(row)">
        <strong>封网中 · {{ row.title }}</strong>
        <span>{{ row.buildings.length ? row.buildings.map(code => code === '110' ? '110站' : code + '楼').join('、') : '全园区' }} · {{ formatSealTimeRange(row.start, row.end) }}</span>
      </li>
    </ul>
    <div v-if="uncertain">封网信息暂未核实，请人工核对后办理。 <button type="button" @click="read(true)">重新核对</button></div>
  </aside>
</template>
<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue';
import { formatSealTimeRange, readNoticeSeals, type SealWindow } from './noticeSeal';
import { beijingDate } from './modules';

const props = defineProps<{ scopes: string[] }>();
const scopeKey = computed(() => [...new Set(props.scopes)].sort().join(','));
const visible = ref<SealWindow[]>([]), uncertain = ref(false);
let controller: AbortController | undefined, timer = 0;

async function read(retry = false) {
  controller?.abort();
  clearTimeout(timer);
  visible.value = [];
  uncertain.value = false;
  if (!scopeKey.value) return;
  const current = controller = new AbortController();
  const day = beijingDate();
  const snapshot = await readNoticeSeals(scopeKey.value.split(','), day, current.signal, retry)
    .catch(() => ({ windows: [] as SealWindow[], uncertain: true }));
  if (current.signal.aborted) return;
  const refreshAt = Math.min(Date.now() + 300000, Date.parse(day + 'T00:00:00+08:00') + 86400000);
  function update() {
    const now = Date.now();
    if (now >= refreshAt || beijingDate() !== day) { void read(); return; }
    visible.value = snapshot.windows.filter(row => row.start <= now && now < row.end);
    uncertain.value = snapshot.uncertain;
    let next = refreshAt;
    for (const row of snapshot.windows) {
      if (row.start > now) next = Math.min(next, row.start);
      if (row.end > now) next = Math.min(next, row.end);
    }
    timer = window.setTimeout(update, next - now);
  }
  update();
}
function resume() { if (!document.hidden) void read(); }
watch(scopeKey, () => { void read(); }, { immediate: true });
onMounted(() => document.addEventListener('visibilitychange', resume));
onBeforeUnmount(() => { controller?.abort(); clearTimeout(timer); document.removeEventListener('visibilitychange', resume); });
</script>
<style scoped>
.notice-seal-banner {box-sizing:border-box;min-width:0;max-width:100%;width:fit-content;margin:0 auto;padding:6px 14px;border:1px solid #e6b965;border-radius:8px;background:#fff5dc;color:#67420c;text-align:center;line-height:1.45;font-size:13px;overflow-wrap:anywhere;max-height:26dvh;overflow:auto}
.notice-seal-banner ul {list-style:none;margin:0;padding:0}
.notice-seal-banner li+li {margin-top:4px}
.notice-seal-banner span {display:block}
.notice-seal-banner button {font:inherit;color:inherit;text-decoration:underline;cursor:pointer;background:none;border:0;padding:4px}
</style>
