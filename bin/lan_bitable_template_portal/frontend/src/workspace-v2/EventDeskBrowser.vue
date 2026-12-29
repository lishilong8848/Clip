<script setup lang="ts">
import { computed, ref, watch } from 'vue';
import { NModal } from 'naive-ui';
import { CalendarDays, Radio, RotateCcw, Search, X } from 'lucide-vue-next';
import type { Dict } from './client';
import {alarmDeliveryLabel} from '../alarmEvent';

const props = defineProps<{
  ongoing:Dict[]; history:Dict[]; acceptedId?:string; loading:boolean; failed:boolean;
  titleOf:(row:Dict)=>string; dateOf:(row:Dict)=>string;
}>();
const search=ref(''),month=ref(''),building=ref(''),specialty=ref(''),level=ref('');
const selected=ref(''),opened=ref(false);
const visited=ref<string[]>([]);
const controllers=new Map<string,{guardNavigation:()=>boolean}>();
const all=computed(()=>[...props.ongoing,...props.history]);
const active=computed(()=>all.value.find(row=>row.event_id===selected.value));
const mountedRows=computed(()=>all.value.filter(row=>visited.value.includes(row.event_id)));
const choices=(key:string)=>[...new Set(props.history.map(row=>String(row.metadata?.[key]||'')).filter(Boolean))].sort();
const months=computed(()=>[...new Set(props.history.map(row=>props.dateOf(row).slice(0,7)).filter(value=>/^\d{4}-\d{2}$/.test(value)))].sort().reverse());
const filteredHistory=computed(()=>{
  const keyword=search.value.trim().toLowerCase();
  return props.history.filter(row=>{
    const meta=row.metadata||{};
    return (!month.value||props.dateOf(row).startsWith(month.value)) &&
      (!building.value||meta.building===building.value) &&
      (!specialty.value||meta.specialty===specialty.value) &&
      (!level.value||meta.level===level.value) &&
      (!keyword||[props.titleOf(row),row.text,meta.summary,meta.building,meta.specialty,meta.level,meta.event_source].some(value=>String(value||'').toLowerCase().includes(keyword)));
  });
});
function register(id:string,controller:unknown){
  if(controller)controllers.set(id,controller as {guardNavigation:()=>boolean});
  else controllers.delete(id);
}
function guardNavigation(){return !opened.value||controllers.get(selected.value)?.guardNavigation()!==false;}
defineExpose({guardNavigation});
function choose(row:Dict){
  if(!guardNavigation())return;
  selected.value=row.event_id;
  if(!visited.value.includes(selected.value))visited.value.push(selected.value);
  opened.value=true;
}
function close(){if(guardNavigation())opened.value=false;}
function reset(){search.value=month.value=building.value=specialty.value=level.value='';}
let lastAccepted='';
watch([()=>props.acceptedId,()=>props.ongoing],([id,items])=>{
  if(id&&id!==lastAccepted){
    const row=items.find(item=>item.event_id===id);
    if(row){lastAccepted=id;choose(row);}
  }
});
watch(all,items=>{
  const loaded=new Set(items.map(row=>row.event_id));
  visited.value=visited.value.filter(id=>loaded.has(id));
  if(selected.value&&!loaded.has(selected.value)){opened.value=false;selected.value='';}
});
function delivery(state?:string){
  return ({failed:'投递异常',uncertain:'待核对',posting:'发送中',pending:'待发送',sent:'已送达',superseded:'已回退'} as Record<string,string>)[state||''] || '';
}
const lists=computed(()=>[
  {id:'history',label:'历史事件',rows:filteredHistory.value,total:props.history.length},
  {id:'ongoing',label:'进行中通告',rows:props.ongoing,total:props.ongoing.length},
]);
</script>
<template>
  <div class="evt-browser">
    <section v-for="list in lists" :key="list.id" class="evt-index" :class="'evt-'+list.id" :aria-label="list.label">
      <header class="evt-index-head">
        <span class="evt-lane-icon"><CalendarDays v-if="list.id==='history'" :size="18" /><Radio v-else :size="18" /></span>
        <div class="evt-lane-title"><h2>{{list.label}}</h2><small v-if="list.id==='history'">本月及上月</small></div>
        <span class="evt-lane-count"><b>{{list.rows.length}}</b> 条<span v-if="list.rows.length!==list.total"> / {{list.total}}</span></span>
      </header>
      <form v-if="list.id==='history'" class="evt-history-filters" aria-label="历史事件筛选" @submit.prevent>
        <div class="evt-history-search"><Search :size="16" aria-hidden="true"/><input v-model="search" type="search" aria-label="搜索历史事件" placeholder="搜索标题、告警内容" />
          <button v-if="search||month||building||specialty||level" type="button" class="evt-filter-reset" title="重置筛选" aria-label="重置筛选" @click="reset"><RotateCcw :size="15" /></button>
        </div>
        <select v-model="month" aria-label="历史事件月份"><option value="">全部月份</option><option v-for="value in months" :key="value">{{value}}</option></select>
        <select v-model="building" aria-label="历史事件楼栋"><option value="">全部楼栋</option><option v-for="value in choices('building')" :key="value" :value="value">{{/^[A-EH]$/.test(value)?value+'楼':value}}</option></select>
        <select v-model="specialty" aria-label="历史事件专业"><option value="">全部专业</option><option v-for="value in choices('specialty')" :key="value">{{value}}</option></select>
        <select v-model="level" aria-label="历史事件等级"><option value="">全部等级</option><option v-for="value in choices('level')" :key="value">{{value}}</option></select>
      </form>
      <slot v-if="list.id==='ongoing'" name="creation" />
      <div class="evt-index-rows" :aria-busy="loading" :aria-label="list.label+'列表'">
        <button v-for="row in list.rows" :key="row.event_id" type="button" :aria-current="selected===row.event_id?'true':undefined" @click="choose(row)">
          <span class="evt-index-title"><strong>{{titleOf(row)}}</strong>
            <b v-if="row.ding_local_only">仅本地</b>
            <b v-else-if="delivery(row.delivery?.state)" :data-state="row.delivery.state">{{delivery(row.delivery.state)}}</b>
          </span>
          <span class="evt-index-meta"><span>{{[row.metadata?.building,row.metadata?.specialty,row.metadata?.level].filter(Boolean).join(' · ') || '资料待补充'}}</span>
            <small>{{dateOf(row)}}<span v-if="row.missing?.length"> · 待补 {{row.missing.length}} 项</span><span v-if="row.state==='ended'"> · 已结束</span></small>
          </span>
          <small v-if="row.auto_alarm">{{alarmDeliveryLabel(row)}}</small>
          <small v-if="row.ding_origin">钉钉群接入{{row.ding_edited?' · 原文已修改':''}}</small>
        </button>
      </div>
      <p v-if="!list.rows.length" class="evt-empty" role="status">{{loading?'正在读取事件…':failed?'事件列表读取失败':list.id==='history'?'暂无符合条件的历史事件':'暂无进行中事件'}}</p>
    </section>
    <NModal :show="opened&&!!active" display-directive="show" :mask-closable="false" :close-on-esc="false">
      <div class="evt-desk evt-dialog evt-detail-dialog" role="dialog" aria-modal="true" aria-label="事件通告办理" data-v2-inline-feedback>
        <header><h2>事件通告办理</h2><button type="button" aria-label="关闭事件通告" @click="close"><X :size="18"/></button></header>
        <div class="evt-dialog-body evt-selected">
          <div v-for="row in mountedRows" :key="row.event_id" v-show="row.event_id===selected">
            <slot name="record" :row="row" :register="(controller:unknown)=>register(row.event_id,controller)" />
          </div>
        </div>
      </div>
    </NModal>
  </div>
</template>
