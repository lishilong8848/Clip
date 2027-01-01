<script setup lang="ts">
import { computed, ref } from 'vue';
import { ChevronDown, Search } from 'lucide-vue-next';
import AlarmNoticeCopy from './AlarmNoticeCopy.vue';
import { alarmNotice } from '../alarmAuto';
import { navigate } from '../navigation';
import { alarmEventUrl, alarmSyncLabel, isAlarmEventId } from '../alarmEvent';
import { alarmLevels, alarmTime, building, recovered, sampleExpired, type AlarmRecord, type AlarmStatus } from '../alarmAuto';

const props = defineProps<{ status: AlarmStatus; live: boolean; samples: AlarmRecord[]; now: number; manualKey?: string }>();
const emit = defineEmits<{ sample: [row: AlarmRecord]; create: [row: AlarmRecord]; manual: [row: AlarmRecord] }>();
const scope = ref('');
const search = ref('');
const recovery = ref('');
const expanded = ref('');
const filtered = computed(() => {
  const term=search.value.trim().toLowerCase();
  return (props.live ? props.samples : props.status.history).filter(row =>
    (!scope.value || row.scope===scope.value) &&
    (!recovery.value || recovered(row)===(recovery.value==='recovered')) &&
    (!term || [row.point,row.content,row.id,row.state,ruleNames.value.get(row.rule_id || '')]
      .some(value=>value?.toLowerCase().includes(term))));
});
const notices = computed(()=>new Map(filtered.value.map(row=>[row.key,alarmNotice(row)])));
const groups = computed(() => {
  if (!props.live) return [{ title: '处理记录', sampled: 0, historyOnly: false, rows:filtered.value }];
  return props.status.scopes.filter(code => !scope.value || scope.value === code).map(code => ({
    title: building(code), sampled: props.status.samples.find(group => group.scope === code)?.sampled_at,
    historyOnly: props.status.samples.find(group => group.scope === code)?.collection_issue === 'month_pending',
    rows: filtered.value.filter(row => row.scope === code),
  })).filter(group=>group.rows.length || (!search.value && !recovery.value));
});
const ruleNames = computed(() => new Map(props.status.rules.map(item => [item.id, item.name])));
</script>

<template>
  <div class="aa-records">
    <div class="aa-row aa-filters" role="group" aria-label="筛选楼栋">
      <button type="button" :aria-pressed="!scope" @click="scope=''">全部楼栋</button>
      <button v-for="code in status.scopes" :key="code" type="button" :aria-pressed="scope===code" @click="scope=code">{{ building(code) }}</button>
      <div class="aa-query"><div class="aa-search">
        <Search :size="15" aria-hidden="true"/>
        <input v-model="search" type="search" aria-label="搜索告警" placeholder="搜索测点、内容或编号">
      </div>
      <select v-model="recovery" data-native-select aria-label="恢复状态">
        <option value="">全部状态</option><option value="active">未恢复</option><option value="recovered">已恢复</option>
      </select>
      </div>
    </div>
    <div class="aa-row aa-stats">
      <small>共 {{ filtered.length }} 条 · {{ live ? '每楼最近 10 条' : '按告警时间倒序' }} · 每 15 秒刷新</small>
      <small>复制仅获取文本，草稿请核对等级和来源</small>
    </div>
    <p v-if="!filtered.length && (search || recovery)" class="aa-pane">没有符合条件的告警</p>
    <section v-for="group in groups" :key="group.title" class="aa-pane" :aria-label="group.title">
      <header class="aa-row">
        <h3>{{ group.title }}</h3><small>{{ group.rows.length }} 条</small>
        <small v-if="live && group.historyOnly" class="aa-alert" role="status">本月告警表尚未就绪 · 上月记录仅供核对 · {{ alarmTime(group.sampled || 0) }} 查验</small>
        <small v-else-if="live">{{ group.sampled ? '采集于 '+alarmTime(group.sampled) : '暂未收到采样' }}</small>
        <small v-if="live && sampleExpired(group.sampled,now)" class="aa-alert" role="status">采集超时 · 仅供核对</small>
      </header>
      <p v-if="!group.rows.length && (!live || group.sampled)" class="aa-note">{{ group.historyOnly ? '上月没有可显示的告警' : live ? '本轮没有告警' : '暂无处理记录' }}</p>
      <article v-for="row in group.rows" :key="row.key" class="aa-record">
        <div>
          <strong class="aa-level" :data-urgent="live && !recovered(row) && [1,2].includes(row.level ?? 0)">{{ live ? (alarmLevels[row.level ?? 0] || row.level) : building(row.scope) }}</strong>
          <span v-if="recovered(row)" class="aa-resolved">已恢复</span>
          <small>{{ alarmTime(row.time) }}</small>
          <small v-if="row.recover_time && row.recover_time>0">恢复 {{ alarmTime(row.recover_time) }}</small>
        </div>
        <div class="aa-description">
          <b>{{ row.point }}</b>
          <small v-if="row.trigger_value!=null && row.trigger_value!==''">触发值 {{ row.trigger_value }}</small>
          <div class="aa-row">
            <span>{{ row.content }}</span>
          </div>
        </div>
        <div>
          <b>{{ row.state }}</b><span v-if="row.count!=null"> · {{ row.count }} 次</span>
          <p v-if="row.reason">{{ row.reason }}</p>
          <small v-if="row.rule_id">规则 · {{ ruleNames.get(row.rule_id) || row.rule_id }}</small>
          <small v-if="row.delivery || row.sync_state">{{ [row.delivery, alarmSyncLabel(row.sync_state)].filter(Boolean).join(' · ') }}</small>
        </div>
        <div class="aa-row aa-actions">
          <button type="button" class="aa-preview" :aria-expanded="expanded===row.key" @click="expanded=expanded===row.key?'':row.key">
            {{ expanded===row.key?'收起':notices.get(row.key)?.draft?'预览草稿':'查看通报' }}<ChevronDown :size="14"/>
          </button>
          <AlarmNoticeCopy :text="notices.get(row.key)!.text" @blocked="expanded=row.key" />
          <button v-if="isAlarmEventId(row.event_id)" type="button" @click="navigate(alarmEventUrl(row.scope,row.event_id))">打开原单</button>
          <button v-if="live && !group.historyOnly && status.enabled && status.bridge_ready && !status.auto_send && !row.event_id && !recovered(row) && !row.recovery_mismatch && !sampleExpired(group.sampled,now)"
            type="button" class="aa-primary" :aria-expanded="manualKey===row.key" @click="emit('manual',row)">手动发送</button>
          <div class="aa-utilities">
            <button type="button" @click="emit('sample',row)">选作样本</button>
            <button type="button" @click="emit('create',row)">用此告警建规则</button>
          </div>
        </div>
        <div v-if="expanded===row.key" class="aa-notice">
          <div class="aa-row">
            <b>{{ notices.get(row.key)?.draft?'首报草稿 · 默认 I3，来源为 BMS':'事件通告原文' }}</b>
            <small v-if="row.id">告警编号 {{ row.id }}</small>
            <small v-if="row.target_record_id">多维记录 {{ row.target_record_id }}</small>
          </div>
          <pre tabindex="0">{{ notices.get(row.key)?.text }}</pre>
        </div>
        <div v-if="live && manualKey===row.key" class="aa-manual"><slot name="manual" :row="row" /></div>
      </article>
    </section>
  </div>
</template>

<style scoped>
.aa-records {display:grid;gap:9px;min-width:0;font-variant-numeric:tabular-nums}
.aa-stats {justify-content:space-between}
.aa-query {display:grid;grid-template-columns:minmax(0,1fr) 110px;gap:8px;min-width:0;margin-left:auto;flex:0 1 348px}
.aa-search {position:relative;min-width:0}
.aa-search svg {position:absolute;left:10px;top:50%;transform:translateY(-50%);color:var(--aa-muted)}
.aa-records .aa-search input[type=search] {width:100%;padding-left:32px}
.aa-record {display:grid;grid-template-columns:10em minmax(0,1.4fr) minmax(0,1fr) 22em;gap:8px 16px;align-items:center;padding:10px 0;border-top:1px solid var(--aa-edge)}
.aa-record:last-child {padding-bottom:0}
.aa-record small {display:block}
.aa-description>small {display:inline;margin-left:8px}
.aa-description b {font-size:15px}
.aa-description .aa-row,.aa-record p {color:var(--aa-muted);margin-top:3px}
.aa-level,.aa-resolved {display:inline-block;padding:2px 8px;margin:0 5px 4px 0;border-radius:5px;background:var(--aa-tint);color:var(--aa-accent);font-size:13px}
.aa-level[data-urgent=true] {color:var(--cf-danger,#b04632);background:color-mix(in srgb,currentColor 9%,var(--aa-face))}
.aa-resolved {color:var(--aa-muted);background:color-mix(in srgb,currentColor 9%,var(--aa-face))}
.aa-record .aa-actions {justify-content:flex-end;gap:5px;font-size:13px}
.aa-utilities {display:flex;flex-basis:100%;justify-content:inherit;gap:10px}
.aa-record .aa-utilities button {min-height:26px;border:0;background:transparent;color:var(--aa-muted);padding:2px 4px}
.aa-record .aa-utilities button:hover {color:var(--aa-accent)}
.aa-preview[aria-expanded=true] svg {transform:rotate(180deg)}
.aa-notice,.aa-manual {grid-column:1/-1;min-width:0}
.aa-notice {border-left:3px solid var(--aa-accent);background:var(--aa-tint);padding:10px 14px;border-radius:6px}
.aa-record .aa-notice pre {font:inherit;line-height:1.8;white-space:pre-wrap;user-select:text;margin-top:6px;padding:0;background:transparent;border:0}
@container alarm-auto (max-width:970px) {
  .aa-record {grid-template-columns:9em minmax(0,1.2fr) minmax(0,1fr)}
  .aa-record .aa-actions {grid-column:1/-1;justify-content:start}
  .aa-utilities {flex-basis:auto;margin-left:auto}
}
@container alarm-auto (max-width:680px) {
  .aa-record {grid-template-columns:minmax(0,1fr)}
  .aa-record>div:first-child {display:flex;gap:5px;align-items:center;flex-wrap:wrap}
  .aa-record>div:first-child small {margin-left:auto}
  .aa-record .aa-actions {grid-column:auto}
  .aa-utilities {margin-left:0;flex-basis:100%}
  .aa-record .aa-utilities button {min-height:36px}
  .aa-query {flex:1 1 100%;margin-left:0}
  .aa-records .aa-filters {display:grid;grid-template-columns:repeat(4,minmax(0,1fr))}
  .aa-records .aa-filters button {padding-inline:2px}
  .aa-query {grid-column:1/-1}
}
</style>
