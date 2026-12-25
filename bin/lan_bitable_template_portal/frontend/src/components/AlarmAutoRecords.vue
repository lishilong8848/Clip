<script setup lang="ts">
import { computed, ref } from 'vue';
import { navigate } from '../navigation';
import { alarmEventUrl, alarmSyncLabel, isAlarmEventId } from '../alarmEvent';
import { alarmLevels, alarmTime, building, recovered, sampleExpired, type AlarmRecord, type AlarmStatus } from '../alarmAuto';

const props = defineProps<{ status: AlarmStatus; live: boolean; samples: AlarmRecord[]; now: number; manualKey?: string }>();
const emit = defineEmits<{ sample: [row: AlarmRecord]; create: [row: AlarmRecord]; manual: [row: AlarmRecord] }>();
const scope = ref('');
const groups = computed(() => {
  if (!props.live) return [{ title: '处理记录', sampled: 0,
    rows: props.status.history.filter(row => !scope.value || row.scope === scope.value) }];
  return props.status.scopes.filter(code => !scope.value || scope.value === code).map(code => ({
    title: building(code), sampled: props.status.samples.find(group => group.scope === code)?.sampled_at,
    rows: props.samples.filter(row => row.scope === code),
  }));
});
const ruleNames = computed(() => new Map(props.status.rules.map(item => [item.id, item.name])));
</script>

<template>
  <div class="aa-records">
    <div class="aa-row" role="group" aria-label="筛选楼栋">
      <button type="button" :aria-pressed="!scope" @click="scope=''">全部楼栋</button>
      <button v-for="code in status.scopes" :key="code" type="button" :aria-pressed="scope===code" @click="scope=code">{{ building(code) }}</button>
      <small>{{ live ? '每楼最近 10 条' : '按告警时间倒序' }} · 每 15 秒刷新</small>
    </div>
    <section v-for="group in groups" :key="group.title" class="aa-pane" :aria-label="group.title">
      <header class="aa-row">
        <h3>{{ group.title }}</h3><small>{{ group.rows.length }} 条</small>
        <small v-if="live">{{ group.sampled ? '采集于 '+alarmTime(group.sampled) : '暂未收到采样' }}</small>
        <small v-if="live && sampleExpired(group.sampled,now)" class="aa-alert" role="status">采集超时 · 仅供核对</small>
      </header>
      <p v-if="!group.rows.length && (!live || group.sampled)" class="aa-note">{{ live ? '本轮没有告警' : '暂无处理记录' }}</p>
      <article v-for="row in group.rows" :key="row.key" class="aa-record">
        <div>
          <strong>{{ live ? (alarmLevels[row.level ?? 0] || row.level) : building(row.scope) }}</strong>
          <span v-if="recovered(row)"> · 已恢复</span>
          <small>{{ alarmTime(row.time) }}</small>
          <small v-if="row.recover_time && row.recover_time>0">恢复 {{ alarmTime(row.recover_time) }}</small>
        </div>
        <div class="aa-description">
          <b>{{ row.point }}</b>
          <small v-if="row.trigger_value!=null && row.trigger_value!==''">触发值 {{ row.trigger_value }}</small>
          <div class="aa-row">
            <span>{{ row.content }}</span>
            <details v-if="row.text || row.id || row.target_record_id">
              <summary>{{ row.text ? '查看通报' : '查看编号' }}</summary>
              <small v-if="row.id">告警编号 {{ row.id }}</small>
              <small v-if="row.target_record_id">多维记录 {{ row.target_record_id }}</small>
              <pre v-if="row.text">{{ row.text }}</pre>
            </details>
          </div>
        </div>
        <div>
          <b>{{ row.state }}</b><span v-if="row.count!=null"> · {{ row.count }} 次</span>
          <p v-if="row.reason">{{ row.reason }}</p>
          <small v-if="row.rule_id">规则 · {{ ruleNames.get(row.rule_id) || row.rule_id }}</small>
          <small v-if="row.delivery || row.sync_state">{{ [row.delivery, alarmSyncLabel(row.sync_state)].filter(Boolean).join(' · ') }}</small>
        </div>
        <div class="aa-row">
          <button v-if="isAlarmEventId(row.event_id)" type="button" @click="navigate(alarmEventUrl(row.scope,row.event_id))">打开原单</button>
          <button v-if="live && status.enabled && status.bridge_ready && !status.auto_send && !row.event_id && !recovered(row) && !row.recovery_mismatch && !sampleExpired(group.sampled,now)"
            type="button" class="aa-primary" :aria-expanded="manualKey===row.key" @click="emit('manual',row)">手动发送</button>
          <button type="button" @click="emit('sample',row)">选作样本</button>
          <button type="button" class="aa-create" @click="emit('create',row)">用此告警建规则</button>
        </div>
        <div v-if="live && manualKey===row.key" class="aa-manual"><slot name="manual" :row="row" /></div>
      </article>
    </section>
  </div>
</template>

<style scoped>
.aa-records {display:grid;gap:10px;min-width:0}
.aa-record {display:grid;grid-template-columns:9em minmax(0,1.35fr) minmax(0,1fr) 15em;gap:6px 14px;align-items:start;padding:10px 0;border-top:1px solid var(--aa-edge)}
.aa-record button.aa-create {color:var(--aa-accent);background:var(--aa-tint);border-color:transparent}
.aa-record:last-child {padding-bottom:0}
.aa-record small {display:block}
.aa-description>small {display:inline;margin-left:8px}
.aa-record details[open] {flex-basis:100%;min-width:0}
.aa-record>.aa-row {justify-content:flex-end}
.aa-manual {grid-column:1/-1}
.aa-record summary {color:var(--aa-accent);font-size:12px;cursor:pointer}
@container alarm-auto (max-width:850px) {
  .aa-record {grid-template-columns:8em minmax(0,1fr) minmax(0,1fr)}
  .aa-record>.aa-row {grid-column:2/-1;justify-content:start}
}
@container alarm-auto (max-width:540px) {
  .aa-record {grid-template-columns:minmax(0,1fr)}
  .aa-record>div:first-child {display:flex;gap:5px;align-items:center;flex-wrap:wrap}
  .aa-record>div:first-child small {margin-left:auto}
  .aa-record>.aa-row {grid-column:auto}
}
</style>
