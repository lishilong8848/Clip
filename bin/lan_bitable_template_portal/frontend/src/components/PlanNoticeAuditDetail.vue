<script setup lang="ts">
import { computed } from 'vue';
import type { Dict } from '../api/client';

const props = defineProps<{
  record: Dict;
  kind: 'maintenance' | 'change' | 'maintenance-notices';
  timeText: (value: unknown) => string;
}>();
const emit = defineEmits<{ locate: [hit: Dict] }>();
const clean = (value: unknown) => typeof value === 'string' ? value.trim() : '';
const noticeStatusLabels: Record<string, string> = {
  start: '开始', started: '进行中', ongoing: '进行中', running: '进行中',
  update: '更新', end: '结束', ended: '已结束', completed: '已完成',
};
const noticeStatus = computed(() => {
  const value = clean(props.record.status);
  return noticeStatusLabels[value.toLowerCase()] || value;
});
const fields = computed(() => {
  const row = props.record;
  const maintenance = props.kind === 'maintenance-notices';
  const timestamp = (value: unknown) => value ? props.timeText(value) : '';
  return [
    { label: '楼栋', value: row.building },
    { label: '专业', value: row.major },
    { label: '设备', value: row.device },
    { label: '位置', value: row.location },
    { label: props.kind === 'change' ? '变更时间' : '故障时间', value: timestamp(row.fault_time) },
    { label: maintenance ? '维护开始' : '实际开始', value: timestamp(row.start_time) },
    { label: maintenance ? '维护结束' : '实际结束', value: timestamp(row.end_time) },
    { label: '识别到的房间', value: Array.isArray(row.rooms) ? row.rooms.map(clean).filter(Boolean).join('、') : '' },
  ].filter(field => clean(field.value) && field.value !== '—');
});
const contentLabel = computed(() => ({ maintenance: '故障现象', change: '变更内容', 'maintenance-notices': '维保内容' })[props.kind]);
const state = computed(() => props.record.check_status || props.record.auto_check_status);
const hits = computed<Dict[]>(() => state.value === 'needs_review'
  ? (Array.isArray(props.record.review_candidates) ? props.record.review_candidates : [])
  : (!state.value || state.value === 'ready') && Array.isArray(props.record.hits) ? props.record.hits : []);
const result = computed(() => {
  switch (state.value) {
    case 'skipped': return '跳过核对';
    case 'stale': return '通告已变更，待重新核对';
    case 'pending': return '正在自动核对';
    case 'failed': return '核对未完成';
    case 'needs_review': return '待人工核对';
    case 'ready':
      if (!Array.isArray(props.record.hits)) return '核对结果未读全';
      return hits.value.length ? `找到 ${hits.value.length} 条匹配屏蔽` : '未找到匹配屏蔽';
    default: return hits.value.length ? `找到 ${hits.value.length} 条匹配屏蔽` : '尚未核对';
  }
});
const note = computed(() => {
  const row = props.record;
  const value = clean(row.check_error || row.skip_reason);
  if (state.value === 'failed') return '请返回列表重新核对本条通告。';
  return /[\u3400-\u9fff]/.test(value) ? value : '';
});
const checked = computed(() => {
  const value = props.record.checked_at || props.record.auto_checked_at;
  return value ? props.timeText(value) : '';
});
</script>

<template>
  <div class="audit-detail">
    <header class="audit-detail-heading">
      <h3>{{ record.name || '未命名通告' }}</h3>
      <span v-if="noticeStatus" class="audit-detail-badge">{{ noticeStatus }}</span>
    </header>
    <dl v-if="fields.length" class="audit-detail-grid">
      <div v-for="field in fields" :key="field.label">
        <dt>{{ field.label }}</dt><dd>{{ field.value }}</dd>
      </div>
    </dl>
    <section v-if="record.fault" class="audit-detail-section">
      <h4>{{ contentLabel }}</h4><p>{{ record.fault }}</p>
    </section>
    <section class="audit-detail-section">
      <div class="audit-result-heading">
        <h4>屏蔽核对</h4><strong>{{ result }}</strong>
        <small v-if="checked">{{ record.check_source === 'manual' ? '手动核对' : '自动核对' }} · {{ checked }}</small>
      </div>
      <p v-if="note">{{ note }}</p>
      <ul v-if="hits.length" class="audit-hit-list">
        <li v-for="hit in hits" :key="hit.blockId">
          <div>
            <strong>{{ hit.blockName || '屏蔽记录 ' + hit.blockId }}</strong>
            <small v-if="hit.recommended">推荐核对</small>
            <p v-if="hit.reason">{{ hit.reason }}</p>
            <small v-if="hit.startTime || hit.endTime">{{ [hit.startTime, hit.endTime].filter(Boolean).map(timeText).join(' 至 ') }}</small>
          </div>
          <button v-if="hit.blockId" type="button" @click="emit('locate', hit)">查看屏蔽</button>
        </li>
      </ul>
    </section>
    <details v-if="record.record_id" class="audit-detail-reference">
      <summary>记录编号</summary><code>{{ record.record_id }}</code>
    </details>
  </div>
</template>

<style scoped>
.audit-detail { display:grid; gap:14px; min-width:0; padding:6px 0; overflow-wrap:anywhere; }
.audit-detail-heading,.audit-result-heading { display:flex; flex-wrap:wrap; gap:6px 12px; align-items:baseline; }
.audit-detail h3,.audit-detail h4,.audit-detail p { margin:0; }
.audit-detail h3 { flex:1 1 18em; font-size:1.08rem; line-height:1.45; }
.audit-detail h4 { font-size:0.9rem; }
.audit-detail-badge { border-radius:6px; padding:3px 8px; color:var(--cf-primary,#255ec3); background:color-mix(in srgb,var(--cf-primary,#255ec3) 10%,transparent); }
.audit-detail-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:9px 14px; margin:0; }
.audit-detail-grid > div { min-width:0; padding:7px 10px; border-radius:7px; background:color-mix(in srgb,currentColor 5%,transparent); }
.audit-detail dt,.audit-detail small,.audit-detail-reference { opacity:.78; font-size:0.8rem; }
.audit-detail dd { margin:3px 0 0; white-space:pre-wrap; }
.audit-detail-section { display:grid; gap:7px; padding-top:11px; border-top:1px solid color-mix(in srgb,currentColor 15%,transparent); }
.audit-detail-section p { white-space:pre-wrap; }
.audit-hit-list { display:grid; gap:6px; padding:0; margin:0; list-style:none; }
.audit-hit-list li { display:flex; align-items:start; justify-content:space-between; gap:10px; border:1px solid color-mix(in srgb,currentColor 16%,transparent); border-radius:7px; padding:8px; }
.audit-hit-list li > div { display:grid; min-width:0; gap:3px; }
.audit-hit-list button { flex:none; min-height:36px; padding:4px 8px; border:1px solid currentColor; border-radius:6px; background:transparent; color:var(--cf-primary,#255ec3); cursor:pointer; font:inherit; }
.audit-hit-list button:hover { background:color-mix(in srgb,currentColor 8%,transparent); }
.audit-detail-reference summary { cursor:pointer; }
@media (max-width:420px) { .audit-detail-grid { grid-template-columns:minmax(0,1fr); } }
</style>
