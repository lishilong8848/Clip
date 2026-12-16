<script setup lang="ts">
import { computed, ref, watch, onBeforeUnmount } from 'vue';
import { requestJson } from '../api/client';
import { alarmTime, building, cleanRule, ruleIssue, type AlarmRule, type AlarmTemplate, type ReplayRow } from '../alarmAuto';

const props=defineProps<{ rule:AlarmRule; template?:AlarmTemplate; revision:number }>();
const emit=defineEmits<{failed:[error:unknown]}>();
const query=computed(()=>JSON.stringify({rule:cleanRule(props.rule),template:props.template}));
const rows=ref<ReplayRow[]>();
const busy=ref(false), warning=ref('');
const filter=ref('matched'), page=ref(1);
let request: AbortController | undefined;
function reset() {
  request?.abort();
  request=undefined;
  busy.value=false;
  rows.value=undefined;
  warning.value='';
}
watch([query,()=>props.revision],reset);
onBeforeUnmount(()=>request?.abort());
async function replay() {
  if (busy.value) return;
  reset();
  warning.value=ruleIssue(cleanRule(props.rule),props.template);
  if (warning.value) return;
  const current=request=new AbortController();
  busy.value=true;
  try {
    const data=await requestJson('/api/alarm-auto/replay',{method:'POST',body:query.value,signal:current.signal});
    if (current.signal.aborted) return;
    if (data.revision!==props.revision || !Array.isArray(data.rows)) {
      warning.value='保存的规则有变化，请核对版本后重新回放。';
      return;
    }
    rows.value=data.rows;
    filter.value=data.rows.some((r:ReplayRow)=>r.matched)?'matched':'all';
    page.value=1;
  } catch (e) { if (!current.signal.aborted) emit('failed',e); }
  finally { if (current===request) busy.value=false; }
}
const groups=computed(()=>{
  const all=rows.value || [];
  return [
    {key:'all',label:'全部',items:all},
    {key:'matched',label:'命中',items:all.filter(r=>r.matched)},
    {key:'review',label:'命中待核对',items:all.filter(r=>r.matched && r.reason)},
    {key:'excluded',label:'排除词拦截',items:all.filter(r=>r.reason==='命中排除词')},
    {key:'miss',label:'未命中',items:all.filter(r=>!r.matched)},
  ];
});
const filtered=computed(()=>groups.value.find(g=>g.key===filter.value)!.items);
</script>

<template>
  <section class="aa-pane aa-replay" aria-label="历史告警回放">
    <header class="aa-row">
      <h3>历史告警回放</h3>
      <small>每楼最近 100 条处理记录及实时样本，按告警编号去重</small>
      <span class="aa-spacer"></span>
      <button type="button" :disabled="busy" @click="replay">{{ busy?'正在回放…':'回放历史告警' }}</button>
    </header>
    <small>仅核对条件和已保存的自动规则优先级。不会发群、建单或解锁自动发送。</small>
    <p v-if="warning" class="aa-alert" role="alert">{{ warning }}</p>
    <p v-if="rows?.length===0" role="status">所选楼栋暂无可回放的告警。</p>
    <template v-else-if="rows?.length">
      <div class="aa-row" role="group" aria-label="回放结果筛选">
        <button v-for="g in groups" :key="g.key" type="button" :aria-pressed="filter===g.key" @click="filter=g.key;page=1">{{ g.label }} {{ g.items.length }}</button>
      </div>
      <div v-for="r in filtered.slice((page-1)*10,page*10)" :key="r.key" class="aa-result">
        <small>{{ building(r.scope) }} · {{ alarmTime(r.time) }}</small>
        <div><b>{{ r.point }}</b><p>{{ r.content }}</p></div>
        <span :class="{'aa-alert':r.matched&&r.reason}">{{ r.reason || '符合条件' }}</span>
      </div>
      <small v-if="!filtered.length">此分类暂无记录</small>
      <div class="aa-row" v-if="filtered.length>10">
        <button type="button" :disabled="page===1" @click="page--">上一页</button>
        {{ page }} / {{ Math.ceil(filtered.length/10) }}
        <button type="button" :disabled="page*10>=filtered.length" @click="page++">下一页</button>
      </div>
    </template>
  </section>
</template>

<style scoped>
.aa-replay {display:grid;gap:8px}
.aa-result {display:grid;grid-template-columns:10em minmax(0,1fr) minmax(8em,23%);gap:8px;padding-top:9px;border-top:1px solid var(--aa-edge);font-size:13px}
.aa-result span {color:var(--aa-accent)}
@container alarm-auto (max-width:740px){.aa-result{grid-template-columns:1fr;gap:3px}}
</style>
