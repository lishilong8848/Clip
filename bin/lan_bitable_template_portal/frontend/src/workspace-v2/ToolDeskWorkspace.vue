<script setup lang="ts">
import { computed } from 'vue';
import ToolDeskSelection from './ToolDeskSelection.vue';
import ToolDeskSession from './ToolDeskSession.vue';
import ToolDeskDialog from './ToolDeskDialog.vue';
import ToolDeskSurface from './ToolDeskSurface.vue';
type Row = {asset_name:string;scope:string;model?:string;location?:string;profession?:string;result_label?:string;tool_status_label?:string};
type RecordGroup = {id:string;kind:'self'|'external';owner_name?:string;created_at?:string;history_items:(Row & Record<string,any>)[]};
const props=defineProps<{ r: Record<string,any> }>();
const groups=computed<RecordGroup[]>(()=>props.r.visibleRecordSessions);
const recordCount=computed(()=>groups.value.reduce((total,group)=>total+group.history_items.length,0));
</script>
<template>
  <ToolDeskSurface>
    <div class="td-stack">
      <p v-if="r.error && !['open','save','report','submit'].includes(r.failedAction)" role="alert" class="td-notice td-error">{{ r.error }}</p>
      <p v-for="w in r.sourceWarnings" :key="w" class="td-notice">{{ w }}</p>
      <p v-if="r.busy" role="status" class="td-muted">正在处理，请稍候…</p>
      <fieldset :disabled="!!r.busy" class="td-stack">
        <ToolDeskSession v-if="r.session" :r="r"/>
        <section v-else-if="r.recordsOpen" class="td-panel records-panel" aria-labelledby="tool-records-title">
          <div class="td-heading"><div><h2 id="tool-records-title" tabindex="-1">{{ r.recordAsset ? r.recordAsset.name+'的办理记录' : '自检与送检记录' }}</h2>
            <small v-if="r.recordAsset">{{ r.scopeLabel(r.recordAsset.scope) }} · {{ r.recordAsset.model }}</small></div>
            <button v-if="!r.props.recordsOnly" type="button" @click="r.closeRecords()">返回选取工具</button></div>
          <div class="td-row record-toolbar">
            <div class="td-tabs" role="group" aria-label="办理类型">
              <button v-for="kind in r.recordKindOptions" :key="kind.value" type="button"
                      :aria-pressed="r.recordKind===kind.value" @click="r.recordKind=kind.value">{{ kind.value ? kind.label : '全部' }}</button>
            </div>
            <div class="td-actions record-filters">
              <input v-model="r.recordQuery" type="search" maxlength="200" aria-label="搜索办理记录" placeholder="工具、型号、楼栋或办理人"/>
              <select data-native-select v-model="r.recordProfession" aria-label="筛选记录专业"><option v-for="p in r.recordProfessionOptions" :key="p.value" :value="p.value">{{ p.label }}</option></select>
              <select data-native-select v-model="r.recordState" aria-label="办理状态"><option v-for="state in r.recordStateOptions" :key="state.value" :value="state.value">{{ state.label }}</option></select>
            </div>
          </div>
          <p v-if="r.recordsLoading || !recordCount" class="td-muted" role="status">{{ r.recordsLoading?'正在读取记录…':r.hasRecordFilters?'没有匹配的办理记录':'暂无办理记录' }}</p>
          <div class="td-list td-records">
            <template v-for="batch in groups" :key="batch.id">
              <article v-for="tool in batch.history_items" :key="tool.id" class="td-record">
                <div class="record-asset"><strong>{{ tool.asset_name }}</strong><p class="td-muted">{{ [r.scopeLabel(tool.scope),tool.profession || '专业未填写',tool.location,tool.model].filter(Boolean).join(' · ') }}</p></div>
                <div class="record-meta"><strong>{{ batch.kind==='self'?'维护自检':'工具送检' }}</strong><p class="td-muted">{{ [tool.owner_name || batch.owner_name,batch.created_at?.slice(0,16).replace('T',' ')].filter(Boolean).join(' · ') }}</p></div>
                <div class="record-state"><span class="td-chip" :data-done="tool.archive_status==='archived'">{{ r.recordStatus(tool) }}</span>
                  <p v-if="tool.result_label || tool.tool_status_label" class="td-muted">{{ [...new Set([tool.result_label,tool.tool_status_label].filter(Boolean))].join(' · ') }}</p></div>
                <div class="td-actions record-actions"><button :disabled="r.busy || tool.deletion_pending" @click="r.openSaved(batch.id,tool.id)">{{ r.props.readOnly?'查看记录':'打开办理' }}</button><button v-if="!r.props.readOnly" @click="r.emit('asset-history',tool.id)">工具履历</button>
                  <button v-if="tool.can_release && !tool.deletion_pending" :disabled="!!r.busy" @click="r.manageRecord(batch,tool,'release')">取消办理</button>
                  <button v-if="tool.can_delete && !tool.deletion_pending" :disabled="!!r.busy" class="td-danger" @click="r.manageRecord(batch,tool,'delete')">删除记录</button></div>
                <p v-if="tool.deletion_pending || tool.deletion_error || tool.result_notice" class="td-notice">{{ tool.deletion_error || tool.result_notice || '正在核验删除结果' }}</p>
              </article>
            </template>
          </div>
          <div v-if="recordCount || r.recordCursor" class="td-row">
            <small v-if="recordCount">{{ r.recordCursor?'已加载':'共' }} {{ recordCount }} 条</small>
            <button v-if="r.recordCursor" :disabled="!!r.busy || r.recordsLoading" @click="r.loadRecords(true)">加载更早记录</button>
          </div>
        </section>
        <ToolDeskSelection v-else :r="r"/>
      </fieldset>
      <ToolDeskDialog v-if="r.confirmAction" :title="r.confirmAction.title" @close="r.closeConfirm(false)">
        <div class="td-row"><p>{{ r.confirmAction.text }}</p><div class="td-actions"><button @click="r.closeConfirm(false)">返回</button><button class="td-primary" @click="r.runConfirm()">确认</button></div></div>
      </ToolDeskDialog>
    </div>
  </ToolDeskSurface>
</template>
<style scoped>
.tool-desk .records-panel{gap:.65rem}
.tool-desk .record-filters{display:flex;flex-wrap:wrap;width:min(100%,30rem);min-width:0}
.record-filters input{flex:1 1 10rem;min-width:0}
.td-records{container:records / inline-size}
.td-record{display:grid;grid-template-columns:minmax(0,1.25fr) minmax(0,1fr) minmax(5.5rem,.65fr) minmax(11rem,1.3fr);align-items:center;gap:.45rem .8rem}
.td-record .record-actions{justify-content:flex-end}.td-record .td-notice{grid-column:1/-1}
.record-state [data-done=false]{background:var(--td-sky);color:var(--td-ink)}
@container records (max-width:750px){.td-record{grid-template-columns:minmax(0,1fr) minmax(0,.8fr)}.td-record .record-actions{justify-content:start}}
@container records (max-width:505px){
  .td-record{grid-template-columns:minmax(0,1fr) auto}
  .record-asset{grid-area:1/1}.record-state{grid-area:1/2;max-width:8rem;align-self:start;text-align:right}
  .record-meta,.record-actions{grid-column:1/-1}
}
@media(pointer:coarse){.tool-desk .records-panel button{min-height:44px}}
</style>
