<template>
  <section class="shift-home" aria-label="排班日历">
    <header>
      <h1><CalendarDays :size="24" aria-hidden="true" />排班日历</h1>
      <button class="apply" type="button" @click="emit('request')">申请权限<ChevronRight :size="16" /></button>
    </header>
    <div class="shift-panels">
      <section class="month">
        <div class="shift-bar">
          <h2>{{ year }}年{{ number }}月</h2>
          <div class="month-actions">
            <button type="button" aria-label="上个月" :disabled="month==='2000-01'" @click="move(-1)"><ChevronLeft :size="18" /></button>
            <button type="button" @click="selected=today">今天</button>
            <button type="button" aria-label="下个月" :disabled="month==='2099-12'" @click="move(1)"><ChevronRight :size="18" /></button>
          </div>
        </div>
        <div class="dates">
          <span v-for="label in '一二三四五六日'" :key="label">{{ label }}</span>
          <i v-for="n in offset" :key="'blank'+n" />
          <button v-for="(date,index) in dates" :key="date" type="button" :aria-label="date"
            :aria-pressed="selected===date" :aria-current="date===today?'date':undefined"
            :class="{scheduled: days[date]}" @click="selected=date">{{ index+1 }}</button>
        </div>
        <p class="legend"><i aria-hidden="true"></i>已排班</p>
      </section>
      <section class="shifts" aria-live="polite" :aria-busy="loading">
        <div class="shift-bar">
          <h2>{{ number }}月{{ Number(selected.slice(-2)) }}日 · 值班安排</h2>
          <button type="button" aria-label="刷新排班" :disabled="loading" @click="revision++"><RefreshCw :size="16" /></button>
        </div>
        <p v-if="loading && !rows" class="note">正在读取排班…</p>
        <p v-else-if="status==='unavailable'" class="note" role="alert">暂时无法读取排班，请稍后刷新。</p>
        <template v-else>
          <p v-if="status==='stale'" class="note">当前显示上次读取的排班，请稍后刷新。</p>
          <p v-if="!rows" class="note">当天暂无排班记录</p>
          <table v-else>
            <thead><tr><th scope="col">楼栋</th><th scope="col">白班</th><th scope="col">夜班</th></tr></thead>
            <tbody><tr v-for="floor in floors" :key="floor">
              <th scope="row">{{ floor === '110' ? '110站' : floor + '楼' }}</th>
              <td v-for="key in shifts" :key="key">{{ shiftText(rows[floor][key]) }}</td>
            </tr></tbody>
          </table>
        </template>
        <p class="note">当前仅展示班组和人数，办理业务请申请相应权限。</p>
      </section>
    </div>
  </section>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue';
import { CalendarDays, ChevronLeft, ChevronRight, RefreshCw } from 'lucide-vue-next';
import { ApiError, requestJson } from '../api/client';

const emit = defineEmits<{request: []}>();
const shifts = ['白', '夜'] as const;
type Shift = { teams: string[]; count: number };
type Day = Record<string, Partial<Record<typeof shifts[number], Shift>>>;
const localTime = () => Date.now() + 8 * 3600000;
const today = ref(new Date(localTime()).toISOString().slice(0, 10));
const selected = ref(today.value);
const month = computed(() => selected.value.slice(0, 7));
const year = computed(() => Number(month.value.slice(0, 4)));
const number = computed(() => Number(month.value.slice(-2)));
const offset = computed(() => (new Date(Date.UTC(year.value, number.value - 1, 1)).getUTCDay() + 6) % 7);
const dates = computed(() => Array.from({ length: new Date(Date.UTC(year.value, number.value, 0)).getUTCDate() },
  (_, index) => month.value + '-' + String(index + 1).padStart(2, '0')));
function move(delta: number) {
  selected.value = new Date(Date.UTC(year.value, number.value - 1 + delta, 1)).toISOString().slice(0, 10);
}

const days = ref<Record<string, Day>>({});
const rows = computed(() => days.value[selected.value]);
const floors = computed(() => ['A','B','C','D','E','H','110'].filter(code => rows.value?.[code]));
const revision = ref(0), loading = ref(false), status = ref('');
let midnightTimer: number | undefined;
function checkDay() {
  window.clearTimeout(midnightTimer);
  if (document.hidden) return;
  const now = localTime();
  const next = new Date(now).toISOString().slice(0, 10);
  if (next !== today.value) {
    if (selected.value === today.value) selected.value = next;
    today.value = next;
    revision.value++;
  }
  midnightTimer = window.setTimeout(checkDay, 86400000 - now % 86400000);
}
onMounted(() => {
  checkDay();
  document.addEventListener('visibilitychange', checkDay);
});
onBeforeUnmount(() => {
  document.removeEventListener('visibilitychange', checkDay);
  window.clearTimeout(midnightTimer);
});
function shiftText(shift?: Shift) {
  if (!shift || !Array.isArray(shift.teams) || !Number.isSafeInteger(shift.count)) return '—';
  return [...shift.teams, shift.count + '人'].join(' · ');
}
watch([month, revision], async ([value], previous, cleanup) => {
  const controller = new AbortController();
  cleanup(() => controller.abort());
  if (value !== previous?.[0]) days.value = {};
  loading.value = true;
  try {
    const data = await requestJson('/api/personal-calendar?view=shifts&month=' + value,
      { signal: controller.signal, cache: 'no-store' });
    if (controller.signal.aborted) return;
    if (data.month !== value || !data.days || typeof data.days !== 'object' || Array.isArray(data.days)
        || !['ready','stale','unavailable'].includes(data.status)) throw new Error('排班数据不完整');
    days.value = data.days;
    status.value = data.status;
  } catch (error) {
    if (!controller.signal.aborted) {
      // Only a transient failure in the same month may keep a verified view.
      const transient = error instanceof ApiError && (error.offline || error.status >= 500);
      if (transient && Object.keys(days.value).length) status.value = 'stale';
      else {
        days.value = {};
        status.value = 'unavailable';
      }
    }
  } finally {
    if (!controller.signal.aborted) loading.value = false;
  }
}, { immediate: true });
</script>

<style scoped>
.shift-home {
  --line:var(--cf-border,#dce4ef); --panel:var(--cf-surface,#fff); --quiet:var(--cf-muted,#52657c);
  --accent:var(--cf-brand-blue,#2057c9);
  color:var(--cf-text,#15223b); width:100%; max-width:1140px; margin:0 auto; padding:clamp(12px,2vw,28px) 0; box-sizing:border-box;
}
.shift-home header,.shift-bar,.shift-home h1,.month-actions,.shift-home button,.legend { display:flex; align-items:center; gap:8px }
.shift-home header,.shift-bar { justify-content:space-between; margin-bottom:16px }
.shift-home h1,.shift-home h2 { margin:0; font-size:clamp(20px,2vw,26px); line-height:1.4; font-weight:650; color:inherit }
.shift-home h1 svg,.shift-home .apply { color:var(--accent) }
.shift-home h2 { font-size:18px }
.shift-panels { display:grid; grid-template-columns:1fr 1fr; gap:16px }
.shift-panels section { min-width:0; background:var(--panel); border:1px solid var(--line); border-radius:16px; padding:clamp(14px,2vw,26px) }
.shift-home button { cursor:pointer; justify-content:center; min-width:38px; min-height:38px; border-radius:9px; padding:0 10px;
  border:1px solid var(--line); background:var(--panel); color:inherit; font:inherit; font-size:14px; box-shadow:none }
.shift-home button:focus-visible { outline:2px solid var(--accent); outline-offset:1px }
.shift-home button:hover { background:var(--cf-surface-soft,#f1f6ff) }
.dates { display:grid; grid-template-columns:repeat(7,minmax(0,1fr)); text-align:center; gap:5px; align-items:center }
.dates span,.legend,.note { color:var(--quiet); font-size:14px }
.dates span { padding-bottom:8px }
.dates button { position:relative; min-width:0; min-height:48px; font-size:16px; border-color:transparent }
.dates button[aria-current] { color:var(--accent); border-color:currentColor }
.legend i,.scheduled::after { content:''; width:5px; height:5px; border-radius:50%; background:var(--accent) }
.scheduled::after { position:absolute; bottom:5px }
.dates button[aria-pressed=true] { background:#225bc9; color:white; font-weight:650 }
.dates button[aria-pressed=true]::after { background:white }
.legend,.note { margin:16px 0 0; line-height:1.6 }
.shift-home table { width:100%; border-collapse:collapse; font-size:15px; color:inherit; line-height:1.45 }
.shift-home th,.shift-home td { text-align:left; padding:11px 8px; border-bottom:1px solid var(--line); overflow-wrap:anywhere }
.shift-home thead th { color:var(--quiet); font-weight:500; background:var(--cf-surface-soft,#f4f7fb) }
.shift-home tbody th { white-space:nowrap; font-weight:600 }
@media(max-width:900px) {
  .shift-panels { grid-template-columns:minmax(0,1fr); gap:12px }
  .dates { gap:2px } .dates button { min-height:44px }
  .shift-home .dates button { min-width:0; padding-inline:0 }
  .shift-bar { flex-wrap:wrap }
  .shift-home .month-actions button,.shift-home header button { min-height:44px }
  .shift-home header,.shift-bar { margin-bottom:10px }
  .month-actions { gap:4px } .shift-home h2 { font-size:16px }
  .shift-home th,.shift-home td { padding:9px 4px; font-size:14px }
}
</style>
