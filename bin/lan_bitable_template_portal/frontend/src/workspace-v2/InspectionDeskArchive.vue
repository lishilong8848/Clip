<script setup lang="ts">
import { useUsageOverlay } from '../usageNavigation';

import { computed, ref } from 'vue';
import InspectionDeskDialog from './InspectionDeskDialog.vue';

type Duty = { scope: string; date: string; shift: string };
type Archive = { id: string; duty: Duty; round: number; actor: string; completed: number; url?: string };
const props = defineProps<{
  records: Archive[];
  time: (timestamp: number) => string;
  compact?: boolean;
  target?: HTMLElement;
}>();
const open = ref(false);
const selectedScope = ref('');
const selectedShift = ref('');
const selectedDate = ref('');
const shiftLabels: Record<string, string> = { 白: '白班', 夜: '夜班', 其他: '班次待核对' };
function shiftKey(shift: string) {
  if (shift === '白' || shift === '白班') return '白';
  if (shift === '夜' || shift === '夜班') return '夜';
  return '其他';
}
const scopes = computed(() => [...new Set(props.records.map(record => record.duty.scope))].sort());
const filtered = computed(() => props.records.filter(({ duty }) =>
  (!selectedScope.value || duty.scope === selectedScope.value) &&
  (!selectedShift.value || shiftKey(duty.shift) === selectedShift.value)
));
const dates = computed(() => [...new Set(filtered.value.map(record => record.duty.date))].sort().reverse());
const activeDate = computed(() => dates.value.includes(selectedDate.value) ? selectedDate.value : (dates.value[0] || ''));
const groups = computed(() => {
  const records = filtered.value.filter(record => record.duty.date === activeDate.value);
  return Object.entries(shiftLabels).map(([key, label]) => ({
    key, label, records: records.filter(record => shiftKey(record.duty.shift) === key)
      .sort((a, b) => a.duty.scope.localeCompare(b.duty.scope) || a.round - b.round || b.completed - a.completed)
  })).filter(group => group.records.length);
});

useUsageOverlay('daily_inspection/main', 'daily_inspection/archive', () => open.value);
</script>
<template>
  <button v-if="compact" type="button" @click="open=true">归档记录（{{ records.length }}）</button>
  <component :is="compact ? InspectionDeskDialog : 'div'"
    v-bind="compact ? { show: open, title: '巡检归档记录', target } : {}" @close="open=false">
    <div class="archive-toolbar">
      <label>排班日期
        <select data-native-select :value="activeDate" :disabled="!dates.length" @change="selectedDate=($event.target as HTMLSelectElement).value">
          <option v-if="!dates.length" value="">无归档日期</option>
          <option v-for="date in dates" :key="date" :value="date">{{ date }}</option>
        </select>
      </label>
      <label>班次<select data-native-select v-model="selectedShift">
        <option value="">全部班次</option><option value="白">白班</option><option value="夜">夜班</option>
      </select></label>
      <label v-if="scopes.length > 1">楼栋<select data-native-select v-model="selectedScope">
        <option value="">全部楼栋</option><option v-for="scope in scopes" :key="scope" :value="scope">{{ scope }}楼</option>
      </select></label>
      <small class="archive-count">共 {{ dates.length }} 天 · {{ filtered.length }} 条</small>
    </div>
    <p v-if="!groups.length" class="archive-empty" role="status">没有符合条件的归档记录。</p>
    <div v-else class="archive-day">
      <section v-for="group in groups" :key="group.key" class="archive-group">
        <header><h3><time :datetime="activeDate">{{ activeDate }}</time><span :data-shift="group.key">{{ group.label }}</span></h3>
          <small>{{ group.records.length }} 条</small></header>
        <ul>
          <li v-for="record in group.records" :key="record.id">
            <strong>{{ record.duty.scope }}楼 · 第 {{ record.round }} 轮</strong>
            <small>{{ [record.actor, record.completed ? time(record.completed) : ''].filter(Boolean).join(' · ') }}</small>
            <a v-if="record.url" :href="record.url" target="_blank" rel="noopener">查看归档</a>
          </li>
        </ul>
      </section>
    </div>
  </component>
</template>

<style scoped>
.archive-toolbar{display:flex;flex-wrap:wrap;align-items:end;gap:8px 14px}
.archive-toolbar label{display:grid;gap:4px;min-width:0;font-size:.82rem}
.archive-toolbar select{min-height:36px;padding:4px 8px;border:1px solid var(--ins-edge);border-radius:7px;color:inherit;background:var(--ins-face);font:inherit}
.archive-count{margin-left:auto;align-self:center}
.archive-day{display:grid;gap:10px;margin-top:10px}
.archive-group{min-width:0;overflow:hidden;border:1px solid var(--ins-edge);border-radius:8px}
.archive-group header,.archive-group li{padding:7px 12px}
.archive-group header{display:flex;align-items:center;justify-content:space-between;gap:8px;background:var(--ins-field)}
.archive-group h3{display:flex;align-items:center;gap:9px;margin:0;font-size:.9rem;font-variant-numeric:tabular-nums}
.archive-group h3 span{padding:2px 7px;border-radius:5px;background:var(--ins-face);font-weight:600}
.archive-group h3 [data-shift="白"]{color:var(--cf-warning,#905711)}
.archive-group h3 [data-shift="夜"]{color:var(--v2-palette-accent,#2563eb)}
.archive-group ul{padding:0;margin:0;list-style:none}
.archive-group li{display:grid;grid-template-columns:minmax(110px,1fr) minmax(0,2fr) auto;align-items:center;gap:4px 12px;border-top:1px solid var(--ins-edge);font-size:.88rem}
.archive-group li small{overflow-wrap:anywhere}
.archive-group li a{color:var(--v2-palette-accent,#2563eb);white-space:nowrap}
.archive-empty{padding:12px 0}
@media(max-width:520px){
 .archive-toolbar{gap:6px 10px}.archive-count{margin-left:0}
 .archive-group li{grid-template-columns:minmax(0,1fr) auto}
 .archive-group li small{grid-column:1;grid-row:2}
 .archive-group li a{grid-column:2;grid-row:1 / span 2}
}
</style>
