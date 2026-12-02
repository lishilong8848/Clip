<template>
  <section class="v2-notice-relations" aria-label="关联核验">
    <slot name="context" />
    <div class="v2-notice-tools"><h2>已发通告</h2><NTag :type="targetBound?'success':'default'" size="small" :bordered="false">{{ targetBound?'已绑定目标通告':'尚未绑定目标通告' }}</NTag><NButton :disabled="locked||busy" aria-haspopup="dialog" :aria-expanded="pickerOpen" :aria-label="selectedTarget?'重新选择目标通告':targetBound?'重新查找目标通告':'查找目标通告'" data-v2-navigation @click="openTargetPicker"><Search :size="15" />{{ selectedTarget?'重新选择':targetBound?'更换':'选择通告' }}</NButton></div>
    <div v-if="form.values.work_type==='repair'" class="v2-repair-relation" role="group" aria-label="故障关联">
      <strong>故障关联</strong><NTag :type="eventBound?'success':'default'" size="small" :bordered="false">{{eventBound?'已关联':'待补充'}}</NTag>
      <span class="v2-repair-relation-summary" role="status">{{eventSummary}}</span>
      <NButton :disabled="locked||busy||!hasIdentity" :aria-expanded="mode==='event'" :aria-label="eventBound?'更换故障关联':'补充故障关联'" :title="!hasIdentity?'请先选择计划事项或已发通告':undefined" data-v2-navigation @click="toggle('event')">{{eventBound?'更换':'补充故障关联'}}</NButton>
    </div>
    <NAlert v-if="error&&!pickerOpen" role="alert" type="error" :bordered="false">{{ error }}</NAlert>
    <NAlert v-if="pendingNotice" role="status" type="info" :bordered="false">{{ pendingNotice }}</NAlert>
    <NoticeCandidatePicker v-model:show="pickerOpen" kind="目标通告" :value="selected" :options="targetOptions" :loading="loading" :error="error" @choose="selected=$event" @retry="lookup('target')"/>
    <div v-if="mode==='target'&&selectedTarget" class="v2-chosen-target">
      <span><strong>{{selectedTarget.title}}</strong><small>{{[selectedTarget.building,selectedTarget.status,selectedTarget.time?.replace('T',' ')].filter(Boolean).join(' · ')}}</small></span>
      <NButton :disabled="locked||loading||selectedIsBound" :loading="busy" data-v2-submit @click="confirm">{{selectedIsBound?'已关联':'核对并保存关联'}}</NButton>
    </div>
    <div v-else-if="mode==='event'" class="v2-relation-picker">
      <label :for="'notice-relation-'+mode">{{ mode==='event'?'故障来源':'目标通告' }}</label>
      <NSelect v-model:value="selected" :options="candidateOptions" :disabled="locked||busy" :loading="loading" filterable clearable :remote="mode==='event'" :filter="matchesCandidate" :input-props="{id:'notice-relation-'+mode}" :menu-props="{class:'v2-notice-candidate-menu'}" class="v2-notice-candidates" aria-label="关联候选" :placeholder="mode==='event'?'输入故障、设备或项目名称':'输入目标通告名称'" @search="searchCandidates"><template #empty>{{ loading?'正在查找…':'未找到符合条件的记录' }}</template></NSelect>
      <NButton :disabled="!selected||locked||loading||selectedIsBound" :loading="busy" data-v2-submit @click="confirm">{{ selectedIsBound?'已关联':'核对并保存关联' }}</NButton>
      <NButton quaternary circle :disabled="busy" aria-label="收起关联选择" data-v2-navigation @click="toggle(mode)"><X :size="16" /></NButton>
    </div>
  </section>
</template>
<script setup lang="ts">
import {computed,onBeforeUnmount,ref,shallowRef,watch} from 'vue';
import {NAlert,NButton,NSelect,NTag,useDialog,type SelectOption} from 'naive-ui';
import {Search,X} from 'lucide-vue-next';
import {requestJson,type Dict} from './client';
import type {NoticeForm} from './noticeForm';
import {needsOriginalNotice} from './noticeForm';
import NoticeCandidatePicker from './NoticeCandidatePicker.vue';
const props=defineProps<{form:NoticeForm;locked:boolean;action?:string;verifyPlan?:boolean;finished?:boolean}>(),emit=defineEmits<{bound:[result:Dict];busy:[value:boolean]}>(),dialog=useDialog();
const mode=ref(''),search=ref(''),selected=ref<string|null>(null),items=shallowRef<Dict[]>([]),loading=ref(false),busy=ref(false),error=ref(''),pendingNotice=ref(''),pickerOpen=ref(false);
const targetBound=computed(()=>props.finished||!!props.form.values.target_record_id);
const recovering=computed(()=>needsOriginalNotice(props.form,props.action||''));
const ongoingTarget=computed(()=>!props.verifyPlan&&(recovering.value||props.form.detailMode==='ongoing'));
const projectId=computed(()=>props.form.values.repair_management_record_id||props.form.repairRelation?.projectId||props.form.values.source_record_id||'');
const eventId=computed(()=>props.form.repairRelation?.eventId||'');
const eventBound=computed(()=>!!eventId.value&&!!projectId.value);
const eventSummary=computed(()=>eventBound.value
  ?[props.form.repairRelation?.eventTitle||'已关联事件',props.form.repairRelation?.projectTitle||'当前维修项目'].join(' · ')
  :projectId.value?'已关联维修项目，尚未关联事件':eventId.value?'已关联事件，尚未关联维修项目':'尚未关联事件及维修项目');
const selectedIsBound=computed(()=>!!selected.value&&(mode.value==='target'
  ?selected.value===props.form.values.target_record_id
  :eventBound.value&&items.value.some(i=>candidateId(i)===selected.value&&i.event_record_id===eventId.value)));
const hasIdentity=computed(()=>props.form.values.source_record_id||props.form.values.active_item_id||props.form.values.target_record_id);
const visible=computed(()=>items.value);
const candidateId=(i:Dict)=>String(mode.value==='event'?i.repair_management_record_id:i.target_record_id||i.record_id||'');
const targetOptions=computed(()=>mode.value==='target'?items.value.map(i=>({value:candidateId(i),title:i.title||'未命名通告',building:i.building,status:i.status,time:i.start_time})):[]);
const selectedTarget=computed(()=>targetOptions.value.find(i=>i.value===selected.value));
const candidateOptions=computed(()=>visible.value.map(item=>({value:candidateId(item),label:[item.title||item.project_title||item.event_title||'未命名记录',item.building,item.status||item.event_status,item.start_time||item.occurrence_time].filter(Boolean).join(' · ')})));
function matchesCandidate(pattern:string, option:SelectOption){
  const label=String(option.label??'').normalize('NFKC').toLowerCase().replace(/\s+/gu,'');
  return pattern.normalize('NFKC').toLowerCase().trim().split(/\s+/u).every(word=>label.includes(word));
}
watch(visible,()=>{if(selected.value&&!visible.value.some(item=>candidateId(item)===selected.value))selected.value=null;});
let controller:AbortController|undefined;
let waitController:AbortController|undefined;
let searchTimer=0;
let waitTimer=0;
async function refreshWaiting(){
  clearTimeout(waitTimer);waitController?.abort();
  const {scope,work_type:kind,source_record_id:source}=props.form.values;
  if(targetBound.value||!source||!['maintenance','change'].includes(kind)){pendingNotice.value='';return;}
  const c=new AbortController();waitController=c;
  try{const result=await requestJson('/api/notice-identity/bind-wait?'+new URLSearchParams({scope:scope||'ALL',work_type:kind,source_record_id:source}),{signal:c.signal,cache:'no-store'});
    if(c.signal.aborted)return;
    if(result.state==='done'&&result.target_finished===true&&result.source_record_id===source&&result.target_record_id){
      pendingNotice.value='';mode.value='';pickerOpen.value=false;emit('bound',result);return;
    }
    pendingNotice.value=String(result.message||'');
    if(['pending','bound','attention_required'].includes(result.state))waitTimer=window.setTimeout(refreshWaiting,15000);
  }catch{if(!c.signal.aborted&&pendingNotice.value)waitTimer=window.setTimeout(refreshWaiting,60000);}
}
watch(()=>[props.form.values.scope,props.form.values.work_type,props.form.values.source_record_id,targetBound.value],()=>{pendingNotice.value='';void refreshWaiting();},{immediate:true});
function toggle(next:string){if(busy.value||props.locked)return;clearTimeout(searchTimer);if(mode.value===next){controller?.abort();mode.value='';loading.value=false;error.value='';}else void lookup(next);}
function openTargetPicker(){
  if(busy.value||props.locked)return;
  clearTimeout(searchTimer);
  pickerOpen.value=true;
  if(mode.value!=='target'||!loading.value)void lookup('target');
}
defineExpose({openTarget:openTargetPicker});
function searchCandidates(value:string){search.value=value;clearTimeout(searchTimer);if(mode.value==='event')searchTimer=window.setTimeout(()=>lookup('event'),300);}
async function lookup(next:string){
  if(busy.value||props.locked)return;
  controller?.abort();const c=new AbortController();controller=c;
  const previous=next==='target'&&mode.value===next?selected.value:null;
  if(mode.value!==next)search.value='';
  mode.value=next;selected.value=null;items.value=[];loading.value=true;error.value='';
  const v=props.form.values;
  try{
    const data=next==='event'?await requestJson('/api/workbench/repair-event-candidates?'+new URLSearchParams({scope:v.scope,q:search.value,limit:'100'}),{signal:c.signal,cache:'no-store'}):await requestJson('/api/notice-target-candidates',{method:'POST',signal:c.signal,body:JSON.stringify({view:'picker',scope:v.scope,lookup_context:recovering.value?'scoped_active_target_table':ongoingTarget.value?'target_table':'planned_target_table',work_type:v.work_type,title:v.title,start_time:v.start_time,end_time:v.end_time,action:props.action==='end'?'end':'update',content:v.content,reason:v.reason,impact:v.impact,progress:v.progress})});
    if(c.signal.aborted)return;
    items.value=(next==='event'?data.records||[]:data.candidates||[]).filter((i:Dict)=>candidateId(i));
    if(next==='target'){
      const choice=previous&&items.value.some(i=>candidateId(i)===previous)?previous:v.target_record_id;
      selected.value=choice&&items.value.some(i=>candidateId(i)===choice)?choice:null;
    }
    if(next==='event'&&eventBound.value&&items.value.some(i=>candidateId(i)===projectId.value&&i.event_record_id===eventId.value))selected.value=projectId.value;
    if(data.warnings?.length)error.value=data.warnings.join('；');
    if(data.total>items.value.length)error.value+=' 当前仅显示前'+items.value.length+'条，结果不完整。';
  }catch(e){if(!c.signal.aborted)error.value=(e as Error).message;}
  finally{if(controller===c)loading.value=false;}
}
function confirm(){
  const item=items.value.find(i=>candidateId(i)===selected.value);
  if(!item||busy.value||props.locked)return;
  dialog.warning({
    title:'确认保存关联',
    content:'将关联“'+(item.title||item.project_title||item.event_title)+'”。请核对原通告的楼栋和时间。',
    positiveText:'确认关联并重新读取',negativeText:'返回',
    onPositiveClick:async()=>{
      if(props.locked)return;
      busy.value=true;emit('busy',true);error.value='';pendingNotice.value='';
      clearTimeout(waitTimer);waitController?.abort();
      const v=props.form.values;
      const event=mode.value==='event';
      const body=event?{
        scope:v.scope,source_record_id:v.repair_management_record_id||v.source_record_id||'',
        event_record_id:item.event_record_id,candidate_project_record_id:item.repair_management_record_id,
        active_item_id:v.active_item_id||'',target_record_id:v.target_record_id||'',
      }:{
        scope:v.scope,binding_context:ongoingTarget.value?'ongoing':'planned',
        work_type:v.work_type,notice_type:v.notice_type,active_item_id:v.active_item_id||item.active_item_id||'',
        source_record_id:v.source_record_id||'',target_record_id:candidateId(item),record_id:candidateId(item),
        title:v.title||item.title,reason:v.reason,start_time:v.start_time,end_time:v.end_time,status:item.status||'',
      };
      try{
        const result=await requestJson(event?'/api/workbench/repair-event-bind':'/api/notice-identity/bind',
          {method:'POST',body:JSON.stringify(body)});
        if(result.binding_pending){
          pendingNotice.value=String(result.message||'关联已提交，正在核对源表结束状态。');
          waitTimer=window.setTimeout(refreshWaiting,15000);
          return;
        }
        mode.value='';emit('busy',false);emit('bound',result);
      }catch(e){error.value=(e as Error).message;return false;}
      finally{busy.value=false;emit('busy',false);}
    },
  });
}
onBeforeUnmount(()=>{controller?.abort();waitController?.abort();clearTimeout(searchTimer);clearTimeout(waitTimer);});
</script>
<style>
.v2-notice-relations{display:flex;align-items:center;flex-wrap:wrap;gap:8px 14px;min-width:0}
.v2-notice-relations .v2-notice-tools{width:auto;gap:8px}
.v2-notice-relations .v2-notice-tools h2{margin:0}
.v2-notice-relations>.n-alert{flex-basis:100%}
.v2-chosen-target{display:flex;align-items:center;flex-wrap:wrap;gap:8px;flex-basis:100%;min-width:0}
.v2-chosen-target>span{display:grid;gap:3px;min-width:0;flex:1 1 170px}
.v2-chosen-target strong{font-size:14px;font-weight:600;line-height:1.5;overflow-wrap:anywhere}
.v2-chosen-target small{color:var(--v2-muted)}
.v2-repair-relation{display:flex;align-items:center;flex-wrap:wrap;gap:8px;flex-basis:100%;min-width:0;font-size:13px}
.v2-repair-relation>strong{font-weight:600}.v2-repair-relation-summary{flex:1 1 200px;min-width:0;overflow-wrap:anywhere;color:var(--v2-muted)}
.v2-repair-relation>.n-button{flex:none}
@media(max-width:600px){.v2-repair-relation>.n-button{min-height:44px}}
.v2-relation-picker{display:grid;flex:1 1 100%;grid-template-columns:auto minmax(0,1fr) auto auto;align-items:center;gap:8px;max-width:100%;min-width:0}
.v2-relation-picker>label{font-size:12px;color:var(--v2-muted);white-space:nowrap}
.v2-relation-picker .v2-notice-candidates{min-width:0;margin:0}
.v2-notice-candidate-menu.n-base-select-menu .n-base-select-option .n-base-select-option__content,
.v2-notice-candidates .n-base-selection .n-base-selection-overlay__wrapper{white-space:normal;overflow-wrap:anywhere;text-overflow:clip;line-height:1.5}
.v2-notice-candidate-menu .n-base-select-option{padding-block:6px}
.v2-notice-candidates .n-base-selection-label{display:grid;grid-template-columns:minmax(0,1fr);height:auto;min-height:var(--n-height)}
.v2-notice-candidates .n-base-selection-input,.v2-notice-candidates .n-base-selection-label__render-label{grid-area:1/1}
.v2-notice-candidates .n-base-selection-label__render-label{position:static;min-width:0;padding-block:5px}
@media(max-width:600px){.v2-notice-relations .v2-notice-tools{flex-wrap:wrap}.v2-notice-relations .v2-notice-tools>.n-button{flex:none}.v2-relation-picker{width:100%;grid-template-columns:minmax(0,1fr) auto}.v2-relation-picker>label,.v2-relation-picker .v2-notice-candidates{grid-column:1/-1}.v2-relation-picker>.n-button{min-height:44px}.v2-relation-picker .n-base-selection{--n-height:44px!important}}
</style>
