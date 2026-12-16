<script setup lang="ts">
import {computed, onBeforeUnmount, ref, watch} from 'vue';
import {requestJson} from '../api/client';
import {alarmTime, building, newTemplate, starterTemplates, type SentFirst, type AlarmTemplate} from '../alarmAuto';

const props=defineProps<{scope:string; full:boolean}>();
const emit=defineEmits<{create:[template:AlarmTemplate];failed:[error:unknown]}>();
const starter=ref<keyof typeof starterTemplates>('通用设备');
const history=ref<SentFirst[]>(), busy=ref(false), query=ref('');
const selected=ref<SentFirst>();
const includeImpact=ref(false),includeProgress=ref(false);
let request:AbortController|undefined;
function reset() {
  request?.abort();
  busy.value=false;
  selected.value=undefined;
  history.value=undefined;
  query.value='';
}
watch(()=>props.scope,reset);
onBeforeUnmount(()=>request?.abort());
watch(selected,()=>{includeImpact.value=false;includeProgress.value=false;});
const results=computed(()=>(history.value||[]).filter(r=>
  [r.title,r.source,r.summary].join(' ').toLowerCase().includes(query.value.trim().toLowerCase())));
async function loadFirsts() {
  reset();
  const current=request=new AbortController();
  busy.value=true;
  try{
    const data=await requestJson('/api/alarm-auto/firsts?scope='+encodeURIComponent(props.scope),{cache:'no-store',signal:current.signal});
    if (!current.signal.aborted) history.value=data.items;
  }catch(e){if(!current.signal.aborted)emit('failed',e);}
  finally{if(current===request)busy.value=false;}
}
function createStarter() {
  const t=newTemplate();
  t.name=(props.scope?building(props.scope)+' · ':'')+starter.value+'首报';
  t.body=t.body.replace('{监控对象} {告警内容}',starterTemplates[starter.value]);
  if(props.scope)t.scopes=[props.scope];
  emit('create',t);
}
function extract() {
  const row=selected.value;
  if(!row)return;
  const t=newTemplate();
  t.name=(building(row.scope)+' · '+row.source+'首报').slice(0,80);
  t.scopes=[row.scope];
  t.body=row.body.split('\n').map(line=>{
    if(line.startsWith('【影响】')&&includeImpact.value)return '【影响】'+row.impact;
    if(line.startsWith('【进展】')&&includeProgress.value)return '【进展】'+row.progress;
    return line;
  }).join('\n');
  emit('create',t);
  reset();
}
</script>

<template>
  <section class="aa-pane aa-sources" aria-label="模板来源">
    <div class="aa-row">
      <b>从范例创建</b>
      <select v-model="starter" class="aa-grow" aria-label="行业范例" data-native-select>
        <option v-for="(_,name) in starterTemplates" :key="name" :value="name">{{ name }}</option>
      </select>
      <button type="button" :disabled="full" @click="createStarter">使用范例</button>
      <button type="button" :disabled="full||busy" @click="history ? reset() : loadFirsts()">{{busy?'读取中…':history?'收起历史首报':'从历史首报提取'}}</button>
    </div>
    <small>概述示例 · {{ starterTemplates[starter] }}</small>
    <template v-if="history">
      <p v-if="!history.length">未找到符合格式的已发首报。仅从灯塔本机投递成功的网页和 Qt 首条中提取。</p>
      <template v-else>
        <small>从本机最近 500 条成功首报中筛选，最多展示 80 条，按投递记录更新时间排序。</small>
        <input v-model="query" type="search" placeholder="搜索标题、来源、概述" aria-label="搜索历史首报" @input="selected=undefined">
        <div class="aa-first-list">
          <button v-for="(row,i) in results" :key="i" type="button" :aria-pressed="selected===row" @click="selected=row">
            <span>{{ row.channel }} · {{ alarmTime(row.time) }} · {{ row.title }}</span><small>{{ row.summary }}</small>
          </button>
          <small v-if="!results.length">没有符合关键词的首报</small>
        </div>
        <template v-if="selected">
          <small>标题、来源、时间和概述将使用动态字段。以下原文默认不带入，请逐项核对后选用。</small>
          <div class="aa-row"><label><input type="checkbox" v-model="includeImpact" :disabled="!selected.impact">沿用影响 · {{ selected.impact }}</label></div>
          <div class="aa-row"><label><input type="checkbox" v-model="includeProgress" :disabled="!selected.progress">沿用进展 · {{ selected.progress }}</label></div>
          <div class="aa-row"><button class="aa-primary" type="button" @click="extract" :disabled="full">生成独立模板</button></div>
        </template>
      </template>
    </template>
  </section>
</template>
<style scoped>
.aa-sources,.aa-first-list {display:grid;gap:7px;min-width:0}
.aa-first-list {max-height:240px;overflow:auto}
.alarm-auto .aa-first-list button {display:grid;justify-content:stretch;text-align:left;padding:8px 10px}
</style>
