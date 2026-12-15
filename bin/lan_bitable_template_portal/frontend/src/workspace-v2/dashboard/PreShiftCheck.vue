<template>
  <section v-if="showCheck" class="v2-shift-check" :class="{'has-pending-checks':needsAttention,'ps-desk':compact}" aria-label="班前检查" :data-v2-layout-protected="dirty||busy||uploading||saving||editing||recordId?'true':undefined">
    <Teleport v-if="headerTarget&&!historyOpen" :to="headerTarget"><NButton data-v2-navigation size="small" quaternary circle :loading="loading" aria-label="刷新班前检查" @click="load(true)"><RefreshCw :size="16" /></NButton></Teleport>
    <header v-if="compact" class="ps-heading" data-v2-navigation>
      <div class="ps-context"><strong>{{ overviewOpen && !historyOpen?'楼栋检查进度':historyOpen?'历史记录':(scope==='110'?'110站':scope+'楼')+'班前检查' }}</strong>
        <small v-if="overviewOpen && !historyOpen && state">{{ state.scopes.length }} 个可见楼栋</small><small v-if="needsAttention" class="v2-check-alert" role="status">待检查</small></div>
      <div class="ps-controls">
        <NSelect v-if="state?.can_manage && !fixedScope && (!overviewOpen || historyOpen)" :value="scope" :options="scopeOptions" :disabled="busy||uploading||saving" aria-label="检查楼栋" @update:value="changeScope"/>
        <NButton v-if="!overviewOpen || historyOpen" size="small" secondary :disabled="busy||uploading||saving||editing" :aria-pressed="historyOpen" @click="historyOpen=!historyOpen">{{ historyOpen?'返回检查清单':'历史检查记录' }}</NButton>
        <NButton v-if="!historyOpen && !overviewOpen && !fixedScope && state?.can_manage && state.overview?.rows" size="small" quaternary :disabled="busy||uploading||saving" @click="overviewOpen=true">返回楼栋列表</NButton>
        <NButton v-if="state?.can_manage && !overviewOpen" size="small" quaternary :disabled="busy||uploading||saving" @click="edit">管理清单</NButton>
        <NButton v-if="!historyOpen && !headerTarget" size="small" quaternary circle :loading="loading" aria-label="刷新班前检查" @click="load(true)"><RefreshCw :size="16"/></NButton>
      </div>
    </header>
    <div v-else class="v2-check-toolbar" data-v2-navigation>
      <NSelect v-if="state?.can_manage&&!fixedScope&&(!compact||!overviewOpen||historyOpen)" :value="scope" :options="scopeOptions" :disabled="busy || uploading || saving" aria-label="检查楼栋" @update:value="changeScope" />
      <span v-else-if="!compact||!overviewOpen||historyOpen">{{ scope === '110' ? '110站' : scope + '楼' }}</span>
      <span v-if="needsAttention" class="v2-check-alert" role="status"><i aria-hidden="true" />待检查</span>
      <div class="v2-check-actions"><NButton v-if="!compact||!overviewOpen||historyOpen" size="small" secondary :disabled="busy||uploading||saving||editing" :aria-pressed="historyOpen" @click="historyOpen=!historyOpen"><template #icon><History :size="15" /></template>{{compact?(historyOpen?'返回检查清单':'历史检查记录'):(historyOpen?'返回检查':'历史记录')}}</NButton><NButton v-if="!historyOpen&&(!compact||!overviewOpen)&&!fixedScope&&state?.can_manage&&state.overview?.rows" size="small" secondary :disabled="busy||uploading||saving" @click="overviewOpen=!overviewOpen">{{compact?'返回楼栋列表':overviewOpen?'本楼检查':'完成总览'}}</NButton><NButton v-if="state?.can_manage&&(!compact||!overviewOpen)" size="small" secondary :disabled="busy||uploading||saving" @click="edit"><template #icon><Settings2 :size="15" /></template>管理清单</NButton><NButton v-if="!historyOpen&&!headerTarget" quaternary circle :loading="loading" aria-label="刷新班前检查" @click="load(true)"><RefreshCw :size="16" /></NButton></div>
    </div>
    <NAlert v-if="error&&!task?.can_submit" type="error" :bordered="false" role="alert">{{ error }}</NAlert>
    <NSkeleton v-if="!state && loading" text :repeat="4" />
    <template v-else-if="state">
      <CheckHistory v-if="historyOpen" :key="String(user.open_id)" :scope="scope" @edit="recordId=$event" />
      <CheckOverview v-else-if="overviewOpen&&state.can_manage" :rows="state.overview?.rows||[]" :disabled="busy||uploading||saving" @select="openBuilding" />
      <div v-else class="v2-check-workspace" :class="{ 'has-check-rail': compact && !workbench && !headerToolsId && visibleTasks.length && task?.can_submit && !task.submitted }">
      <div v-if="visibleTasks.length" class="v2-check-shifts" data-v2-navigation><strong v-if="compact" class="ps-shifts-label">检查班次 <small>{{ visibleTasks.length }}</small></strong><button v-for="row in visibleTasks" :key="row.id" type="button" class="v2-check-choice" :class="{'is-selected':task?.id===row.id,'is-done':row.submitted}" :aria-pressed="task?.id===row.id" :disabled="busy||uploading||saving" @click="selectedId=row.id"><span>{{ row.shift }}班<CheckCircle2 v-if="row.submitted" :size="14" /></span><small class="v2-check-window">{{compact?shortDate(row.due*1000):dateLabel(row.due*1000)}} 至 {{compact?shortDate(row.deadline*1000):dateLabel(row.deadline*1000)}}</small><small v-if="row.submitted">{{completionLabel(row)}} · {{row.actor_name}} · {{row.items.length}} 项</small><small v-else>{{row.due>serverNow?(compact?'可提前检查':'未到时间，可提前检查'):row.deadline<=serverNow?(compact?'逾期待补做':'已逾期，可补做'):'待检查'}} · {{row.items.length}} 项</small></button></div>
      <div class="v2-check-task">
      <template v-if="task">
        <header v-if="compact" class="ps-receipt v2-check-status" :class="{'is-complete':task.submitted}">
          <div><strong>{{ task.shift }}班 · <span>{{ task.submitted?'本次已完成':task.due>serverNow?'可提前检查':task.deadline<=serverNow?'逾期待补做':'本次待检查' }}</span></strong>
            <small>{{ shortDate(task.due*1000) }} 至 {{ shortDate(task.deadline*1000) }}</small></div>
          <span v-if="task.submitted">{{ completionLabel(task) }} · {{ task.actor_name }} · {{ dateLabel(task.submitted) }}</span>
          <span v-else-if="task.duty_names?.length" class="v2-check-people" aria-label="当班人员">{{ task.duty_names.join('、') }}</span>
          <NButton v-if="task.submitted && task.can_edit" size="small" secondary @click="recordId=task.id">修改记录</NButton>
        </header>
        <div v-else class="v2-check-status" :class="{'is-complete':task.submitted}">
          <CheckCircle2 v-if="task.submitted" :size="20" /><ClipboardCheck v-else :size="20" />
          <div><strong>{{ task.submitted?'本次已完成':task.due>serverNow?'可提前检查':task.deadline<=serverNow?'逾期待补做':'本次待检查' }}</strong><small v-if="task.submitted">{{ completionLabel(task) }} · {{ task.actor_name }} · {{ dateLabel(task.submitted) }}</small><small v-else-if="task.duty_names?.length" aria-label="当班人员">{{ task.duty_names.join('、') }}</small></div>
          <span v-if="!task.submitted">{{ answered }} / {{ task.items.length }}</span>
          <NButton v-else-if="task.can_edit" secondary size="small" @click="recordId=task.id"><template #icon><Pencil :size="15" /></template>修改记录</NButton>
        </div>
        <div v-if="task.submitted" class="v2-check-sync" role="status">{{ task.sync_status==='synced'?'已同步飞书':'本地已保存，飞书同步中' }}<span v-if="task.sync_error"> · {{ task.sync_error }}</span></div>
        <NAlert v-else-if="!task.can_submit" type="info" :bordered="false">仅本楼值班人员、值班账号或有该楼管理权限的上级可提交。</NAlert>
        <form class="v2-check-form" @submit.prevent="submit">
          <div v-if="compact" class="ps-form-head"><strong>检查项目</strong><span>{{ task.submitted?task.items.length:answered }} / {{ task.items.length }} 项{{ task.submitted?'已提交':'已确认' }}</span></div>
          <PreShiftCheckForm v-if="compact" :task="task" :locked="busy" :uploading="uploading" :answer-for="answer" :expanded="attachmentOpen"
            @status="setAnswer" @note="setNote" @toggle="toggleAttachments" @busy="uploading=$event" @changed="load(true)"/>
          <div v-else class="v2-check-items" role="group" aria-label="本次检查项目" tabindex="0">
            <fieldset v-for="(item,index) in task.items" :key="item.id" class="v2-check-item">
              <legend><span>{{ index+1 }}</span>{{ item.text }}</legend>
              <div class="v2-check-result">
              <NRadioGroup :value="answer(item.id).status" :name="task.id+'-'+item.id" :disabled="busy || !task.can_submit" :aria-label="item.text" @update:value="value=>setAnswer(item.id,String(value))">
                <NRadioButton class="v2-check-normal" value="normal">无异常</NRadioButton><NRadioButton class="v2-check-abnormal" value="abnormal">异常</NRadioButton>
              </NRadioGroup>
              <NButton class="v2-check-attachment-toggle" attr-type="button" quaternary :aria-label="item.text+'附件'" :aria-expanded="!!attachmentOpen[task.id+':'+item.id]" :title="'附件 '+(task.files||[]).filter((f:Dict)=>f.item_id===item.id).length+' 个'" :disabled="busy||uploading||!task.can_submit&&!(task.files||[]).some((f:Dict)=>f.item_id===item.id)" @click="toggleAttachments(item.id,$event)"><Paperclip :size="16" /><span v-if="(task.files||[]).some((f:Dict)=>f.item_id===item.id)">{{(task.files||[]).filter((f:Dict)=>f.item_id===item.id).length}}</span></NButton>
              </div>
              <Transition name="v2-check-note"><div v-if="answer(item.id).status==='abnormal'" class="v2-check-note">
                <label :for="'check-note-'+task.id+'-'+item.id">异常备注 <span v-if="!task.submitted">*</span></label>
                <NInput :value="answer(item.id).note" type="textarea" :autosize="{minRows:compact?1:2,maxRows:4}" :maxlength="500" :disabled="busy || !task.can_submit" :input-props="{id:'check-note-'+task.id+'-'+item.id,'aria-label':item.text+'异常备注'}" placeholder="填写异常情况" @update:value="value=>setNote(item.id,value)" />
              </div></Transition>
              <CheckAttachments v-if="attachmentOpen[task.id+':'+item.id]" :task-id="task.id" :item-id="item.id" kind="item" :files="(task.files||[]).filter((f:Dict)=>f.item_id===item.id)" :locked="busy||uploading||!task.can_submit" @busy="uploading=$event" @changed="load(true)" />
            </fieldset>
          </div>
          <p v-if="error&&task.can_submit" class="v2-check-form-error" role="alert">{{error}}</p>
          <footer v-if="task.can_submit"><span>{{ answered===task.items.length?'检查项已填完，请核对后提交':'逐项选择检查结果' }}</span><NButton type="primary" attr-type="submit" :loading="busy" :disabled="busy||uploading">提交检查</NButton></footer>
        </form>
        <section class="v2-check-handover" :class="{'ps-evidence':compact}"><h3 v-if="!compact">交接班附件 <small>{{task.handover_photo?'本班已上传':'本楼本班共用一份'}}</small></h3><CheckAttachments :task-id="task.id" kind="handover" :files="task.handover_photo?[task.handover_photo]:[]" :revision="task.submitted?task.revision:undefined" :locked="busy||uploading" :allow-upload="task.can_upload_handover===true" @busy="uploading=$event" @changed="load(true)" /></section>
      </template>
      <NEmpty v-else :description="focusedTask?'原检查已不在当前清单，可打开历史检查记录核对。':!state.definition.items.length?'尚未配置班前检查清单':!state.roster_ready?'正在准备当天排班':'当前没有已发布的本楼班前检查'" size="small" />
      <ol v-if="!task && state.definition.items.length" class="v2-check-preview"><li v-for="item in state.definition.items" :key="item.id">{{ item.text }}<small> · {{frequencyLabel(item.frequency)}}</small></li></ol>
      </div>
      </div>
      <NAlert v-if="state.roster_error" type="warning" :bordered="false">{{ state.roster_error }}</NAlert>
    </template>
    <NModal v-model:show="editing" preset="card" title="班前检查清单" class="v2-check-editor" :class="{'ps-definitions':compact}" :mask-closable="false" :closable="!saving&&!locationSaving" :close-on-esc="!saving&&!locationSaving">
      <template v-if="compact" #header-extra><NButton size="small" secondary :disabled="saving || items.length>=50" @click="addItem"><template #icon><Plus :size="16"/></template>添加检查项</NButton></template>
      <p class="v2-check-edit-note">{{ scope }}楼 · 保存后立即更新未提交的班次；已提交和历史清单保持原样。</p>
      <NAlert v-if="editError" type="error" :bordered="false">{{ editError }}</NAlert>
      <section v-for="(item,index) in items" :key="item.id" class="v2-check-definition"><div class="v2-check-edit-row" data-v2-navigation>
        <label :for="'check-edit-'+item.id">{{ index+1 }}</label><NInput v-model:value="item.text" :maxlength="200" :disabled="saving" :input-props="{id:'check-edit-'+item.id,'aria-label':'检查项'+(index+1)}" placeholder="检查内容" />
        <NButton quaternary circle :disabled="saving" :aria-label="'删除检查项'+(index+1)" @click="items.splice(index,1)"><Trash2 :size="17" /></NButton>
      </div><CheckFrequency v-model="item.frequency" :disabled="saving" />
      <div class="v2-check-recipients"><label :id="'check-recipients-'+item.id">固定接收人（留空按排班）</label><NSelect v-model:value="item.fixed_recipients" multiple filterable clearable :options="recipientOptions" :loading="recipientsLoading" :disabled="saving||recipientsLoading||!!recipientError" :aria-labelledby="'check-recipients-'+item.id" placeholder="按当天排班人员发送" /></div></section>
      <NAlert v-if="recipientError" type="warning" :bordered="false">{{recipientError}}<NButton text @click="loadRecipients">重新读取人员</NButton></NAlert>
      <NButton v-if="!compact" data-v2-navigation dashed :disabled="saving || items.length>=50" @click="addItem"><template #icon><Plus :size="16" /></template>添加检查项</NButton>
      <PhotoLocationSettings v-if="editing&&state?.can_configure_location" @busy="locationSaving=$event" />
      <template #footer><div class="v2-check-editor-actions"><small v-if="compact" class="ps-definition-count">{{ items.length }} / 50 项</small><NButton :disabled="saving||locationSaving" @click="editing=false">取消</NButton><NButton type="primary" :loading="saving" :disabled="saving||locationSaving" data-v2-submit @click="saveDefinition">保存清单</NButton></div></template>
    </NModal>
    <CheckRecordEditor v-if="recordId" :key="user.open_id+':'+recordId" :task-id="recordId" :register-guard="registerGuard" @close="recordId=''" @changed="load(true)" />
  </section>
</template>
<script setup lang="ts">
import { warnBeforeUnload } from '../../pageResources';
import { computed,nextTick,onActivated,onBeforeUnmount,onDeactivated,onMounted,ref,watch } from 'vue';
import { NAlert,NButton,NEmpty,NInput,NModal,NRadioButton,NRadioGroup,NSelect,NSkeleton,useDialog,useMessage } from 'naive-ui';
import { CheckCircle2,ClipboardCheck,History,Paperclip,Pencil,Plus,RefreshCw,Settings2,Trash2 } from 'lucide-vue-next';
import { requestJson,type Dict } from '../client';
import { randomHexId } from '../../browserStorage';
import { registerNavigationGuard } from '../navigation';
import { preShiftHomeVisible, preShiftSummary } from '../../preShiftUtils';
import PreShiftCheckForm from './PreShiftCheckForm.vue';
import CheckFrequency from './CheckFrequency.vue';
import CheckAttachments from './CheckAttachments.vue';
import CheckOverview from './CheckOverview.vue';
import CheckHistory from './CheckHistory.vue';
import CheckRecordEditor from './CheckRecordEditor.vue';
import PhotoLocationSettings from './PhotoLocationSettings.vue';
const props=defineProps<{user:Dict;fixedScope?:string;initialTaskId?:string;showHistory?:boolean;headerToolsId?:string;workbench?:boolean;registerGuard?:(guard:(target:string,proceed:()=>void)=>boolean)=>()=>void}>();
const emit=defineEmits<{snapshot:[data:Dict]}>();
const headerTarget=ref<HTMLElement|null>(null);
watch(()=>props.headerToolsId,async id=>{await nextTick();headerTarget.value=id?document.getElementById(id):null;},{immediate:true});
const state=ref<Dict>(),scope=ref(props.fixedScope||props.user.home_scope||'A'),selectedId=ref(props.initialTaskId||''),error=ref(''),loading=ref(false),busy=ref(false);
const focusedTask=computed(()=>props.workbench?props.initialTaskId:'');
const showCheck=computed(()=>!!focusedTask.value||!props.workbench||!state.value||preShiftHomeVisible(props.user,state.value));
const editing=ref(false),saving=ref(false),locationSaving=ref(false),uploading=ref(false),editError=ref(''),items=ref<{id:string;text:string;frequency:Dict;fixed_recipients:string[]}[]>([]),version=ref(0);
const recipientOptions=ref<{value:string;label:string}[]>([]),recipientsLoading=ref(false),recipientError=ref('');let recipientController:AbortController|undefined;
const overviewOpen=ref(false);let firstState=true;
const historyOpen=ref(!!props.showHistory);
const recordId=ref('');
const compact=document.documentElement.classList.contains('workspace-v2');
const attachmentOpen=ref<Record<string,boolean>>({});
const drafts=ref<Record<string,Record<string,{status:string;note:string}>>>({});
const draftVersions:Record<string,number>={};
const message=useMessage(),dialog=useDialog();let timer:ReturnType<typeof setInterval>|undefined,controller:AbortController|undefined,disposed=false;
const serverNow=computed(()=>Date.parse(state.value?.server_time||'')/1000);
const visibleTasks=computed<Dict[]>(()=>[...(state.value?.tasks||[])].filter((t:Dict)=>focusedTask.value
  ?t.id===focusedTask.value:!t.submitted||t.deadline>serverNow.value).sort((a,b)=>a.due-b.due||String(a.id).localeCompare(String(b.id))));
const task=computed<Dict|undefined>(()=>visibleTasks.value.find((t:Dict)=>t.id===selectedId.value)||visibleTasks.value.find((t:Dict)=>!t.submitted)||visibleTasks.value[0]);
const needsAttention=computed(()=>Boolean(state.value&&(overviewOpen.value&&state.value.can_manage
  ?(state.value.overview?.pending??state.value.overview?.rows?.some((row:Dict)=>['待完成','逾期待补做'].includes(row.status)))
  :preShiftSummary(state.value).pending)));
const scopeOptions=computed(()=>state.value?.scopes.map((value:string)=>({value,label:value==='110'?'110站':value+'楼'}))||[]);
const dirty=computed(()=>Object.values(drafts.value).some(draft=>Object.keys(draft).length>0));
function answer(id:string){return task.value?.submitted ? task.value.answers.find((a:Dict)=>a.id===id)||{status:'',note:''} : drafts.value[task.value?.id||'']?.[id]||{status:'',note:''};}
const answered=computed(()=>task.value?.items.filter((i:Dict)=>answer(i.id).status==='normal'||answer(i.id).status==='abnormal'&&answer(i.id).note.trim()).length||0);
function setAnswer(id:string,status:string){if(!task.value)return;error.value='';draftVersions[task.value.id]=task.value.definition_version;const draft=drafts.value[task.value.id]||={};draft[id]={...answer(id),status};}
function setNote(id:string,note:string){if(!task.value)return;error.value='';draftVersions[task.value.id]=task.value.definition_version;const draft=drafts.value[task.value.id]||={};draft[id]={...answer(id),note};}
async function toggleAttachments(id:string,event:MouseEvent){
  if(!task.value)return;const key=task.value.id+':'+id,field=(event.currentTarget as HTMLElement).closest('fieldset');
  attachmentOpen.value[key]=!attachmentOpen.value[key];if(!attachmentOpen.value[key])return;
  await nextTick();const zone=field?.querySelector<HTMLElement>('.v2-check-attachments');
  if(zone?.isConnected){zone.focus({preventScroll:true});(zone.querySelector<HTMLElement>('.v2-check-file-actions')||zone).scrollIntoView({block:'nearest'});}
}
function dateLabel(value:string|number){return new Date(value).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'});}
function shortDate(value:number){return new Date(value).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'});}
function completionLabel(row:Dict){const time=Date.parse(row.submitted)/1000;return time<row.due?'提前完成':time>=row.deadline?'补做完成':'已完成';}
function defaultFrequency(){return {kind:'shift',day_time:'08:50',night_time:'17:50',start_date:new Date().toLocaleDateString('sv-SE',{timeZone:'Asia/Shanghai'})};}
function frequencyLabel(f:Dict=defaultFrequency()){const labels:Dict={daily:'每日',shift:'每日每班组',weekly:'每周'+['一','二','三','四','五','六','日'][f.weekday||0],month_start:'每月月初',month_end:'每月月底',interval:'每隔'+f.every_days+'天',temporary:'临时'+f.limit+(f.limit_type==='days'?'天':'次')};return (labels[f.kind]||'每日每班组')+' '+(f.time||[f.day_time,f.night_time].filter(Boolean).join(' / '));}
async function load(force=false){
  if(disposed||loading.value&&!force)return;controller?.abort();const read=new AbortController();controller=read;loading.value=true;
  try{
    const result=await requestJson('/api/pre-shift-checks?scope='+encodeURIComponent(scope.value),{signal:read.signal,cache:force?'reload':'no-store'});
    if(disposed||read.signal.aborted)return;
    if(!Array.isArray(result.tasks)||!Array.isArray(result.definition?.items)||!Array.isArray(result.scopes)
      ||props.workbench&&result.scope!==scope.value)throw new Error('检查数据不完整，请重试。');
    preShiftSummary(result);
    for(const id of Object.keys(drafts.value)){
      const next=result.tasks.find((t:Dict)=>t.id===id);
      if(next&&(next.submitted||draftVersions[id]!==next.definition_version)){delete drafts.value[id];delete draftVersions[id];}
    }
    if(firstState){overviewOpen.value=!props.fixedScope&&!!result.can_manage&&result.scopes.length>1&&Array.isArray(result.overview?.rows);firstState=false;}
    state.value=result;loadedAt=Date.now();emit('snapshot',result);error.value='';
    if(!visibleTasks.value.some((t:Dict)=>t.id===selectedId.value))selectedId.value=(visibleTasks.value.find((t:Dict)=>!t.submitted)||visibleTasks.value[0])?.id||'';
  }
  catch(e){if(!disposed&&!read.signal.aborted)error.value=e instanceof Error?e.message:'班前检查读取失败，请重试。';}finally{if(controller===read)loading.value=false;}
}
function changeScope(value:string){if(busy.value||uploading.value||saving.value)return;scope.value=value;selectedId.value='';state.value=undefined;void load(true);}
function openBuilding(value:string){overviewOpen.value=false;changeScope(value);}
async function addItem(){
  const id=randomHexId();
  items.value.push({id,text:'',frequency:defaultFrequency(),fixed_recipients:[]});
  if(compact){await nextTick();document.getElementById('check-edit-'+id)?.focus();}
}
function edit(){if(uploading.value)return;items.value=(state.value?.definition.items||[]).map((item:Dict)=>({id:item.id,text:item.text,frequency:{...(item.frequency||defaultFrequency())},fixed_recipients:[...(item.fixed_recipients||[])]}));version.value=state.value?.definition.version||0;editError.value='';editing.value=true;void loadRecipients();}
async function loadRecipients(){
  recipientController?.abort();const read=new AbortController();recipientController=read;recipientsLoading.value=true;recipientError.value='';
  try{const result=await requestJson('/api/pre-shift-checks/recipients?scope='+encodeURIComponent(scope.value),{signal:read.signal,cache:'no-store'});if(disposed||read.signal.aborted)return;if(!Array.isArray(result.items))throw new Error('人员信息未完整返回');recipientOptions.value=result.items.map((p:Dict)=>({value:p.open_id,label:p.name+(p.employee_no?' · '+p.employee_no:'')}));}
  catch(e){if(!disposed&&!read.signal.aborted)recipientError.value=e instanceof Error?e.message:'固定接收人读取失败';}finally{if(recipientController===read)recipientsLoading.value=false;}
}
async function saveDefinition(){
  if(locationSaving.value)return;
  if(items.value.some(item=>!item.text.trim())){editError.value='请填写检查内容，或删除空白项。';return;}
  for(const [index,item] of items.value.entries()){const f=item.frequency,shift=f.kind==='shift'||f.kind==='temporary'&&f.cadence==='shift';let issue='';if(!f.start_date)issue='请选择生效日期';else if(shift&&(!f.day_time||f.day_time<'08:00'||f.day_time>='18:00'))issue='白班时间须在08:00至18:00之间';else if(shift&&(!f.night_time||f.night_time>='08:00'&&f.night_time<'17:50'))issue='夜班时间须在17:50至次日08:00之间';else if(!shift&&!f.time)issue='请选择执行时间';else if(f.kind==='interval'&&!f.every_days||f.kind==='temporary'&&!f.limit)issue='请填写有效的次数或天数';if(issue){editError.value=`第${index+1}项：${issue}。`;return;}}
  saving.value=true;editError.value='';
  try{await requestJson('/api/pre-shift-checks/definition?scope='+encodeURIComponent(scope.value),{method:'PUT',body:JSON.stringify({version:version.value,items:items.value})});editing.value=false;message.success('检查清单已保存');window.dispatchEvent(new Event('clipflow-business-changed'));await load(true);}catch(e){editError.value=e instanceof Error?e.message:'保存失败，请重试。';}finally{saving.value=false;}
}
async function submit(){
  if(!task.value||!task.value.can_submit||busy.value||uploading.value)return;
  if(answered.value!==task.value.items.length){error.value='请逐项选择检查结果，并填写异常项备注。';return;}
  const row=task.value;busy.value=true;error.value='';
  try{const result=await requestJson('/api/pre-shift-checks/submit',{method:'POST',body:JSON.stringify({task_id:row.id,version:row.definition_version,answers:row.items.map((item:Dict)=>({id:item.id,...answer(item.id)}))})});delete drafts.value[row.id];message.success(result.already_completed?'本次清单已由'+result.actor_name+'提交，无需重复提交':'本次清单已提交，飞书后台同步');window.dispatchEvent(new Event('clipflow-business-changed'));await load(true);}catch(e){error.value=e instanceof Error?e.message:'提交暂未确认，请重试；不会重复新增。';}finally{busy.value=false;}
}
function guardNavigation(proceed:()=>void){
  if(busy.value||saving.value||locationSaving.value||uploading.value){message.warning('正在保存，请稍候。');return false;}
  if(!showCheck.value||!dirty.value&&!editing.value)return true;
  dialog.warning({title:'检查尚未提交',content:'离开会放弃当前未保存的填写。',positiveText:'放弃并离开',negativeText:'继续填写',onPositiveClick:()=>{drafts.value={};editing.value=false;proceed();}});
  return false;
}
defineExpose({guardNavigation});
const removeGuard=(props.registerGuard||registerNavigationGuard)((_target,proceed)=>guardNavigation(proceed));
function beforeUnload(event:BeforeUnloadEvent){if(busy.value||saving.value||uploading.value||showCheck.value&&(dirty.value||editing.value)){warnBeforeUnload(event);}}
let activeView=true, loadedAt=0;
function refresh(){if(activeView&&!document.hidden&&!busy.value&&!saving.value&&!editing.value&&!uploading.value&&!recordId.value)void load();}
onActivated(()=>{activeView=true;if(Date.now()-loadedAt>=30000)refresh();});
onDeactivated(()=>{activeView=false;historyOpen.value=false;recordId.value='';});
onMounted(()=>{void load();timer=setInterval(refresh,30000);window.addEventListener('clipflow-business-changed',refresh);window.addEventListener('beforeunload',beforeUnload);document.addEventListener('visibilitychange',refresh);});
watch(()=>props.user.open_id,()=>{recordId.value='';drafts.value={};state.value=undefined;recipientController?.abort();recipientOptions.value=[];items.value=[];editing.value=false;});
onBeforeUnmount(()=>{disposed=true;controller?.abort();recipientController?.abort();if(timer)clearInterval(timer);removeGuard();window.removeEventListener('clipflow-business-changed',refresh);window.removeEventListener('beforeunload',beforeUnload);document.removeEventListener('visibilitychange',refresh);});
</script>
<style>
.v2-check-workspace{display:grid;grid-template-columns:minmax(0,1fr);gap:12px}.v2-check-task{display:flex;flex-direction:column;gap:10px;min-width:0}.v2-check-result{display:flex;align-items:center;gap:6px;justify-content:flex-end}
.v2-check-workspace>.v2-check-task:only-child{grid-column:1/-1}
.workspace-v2 .v2-shift-check{container-type:inline-size;container-name:shift-check;gap:10px}
.workspace-v2 .v2-check-toolbar{gap:8px;flex-wrap:wrap}.workspace-v2 .v2-check-actions{margin-left:auto;flex-wrap:wrap}
.workspace-v2 .v2-check-toolbar>.n-select{max-width:118px}.workspace-v2 .v2-check-status{padding:8px 10px;border-radius:6px}.workspace-v2 .v2-check-status strong{font-size:13px}
.workspace-v2 .v2-check-choice{padding:8px 10px;gap:3px}.workspace-v2 .v2-check-window{font-size:11px}
.workspace-v2 .v2-check-item{padding:10px 0;gap:8px 12px}.workspace-v2 .v2-check-item legend span{width:21px;height:21px;margin-right:6px}
.workspace-v2 .v2-check-note label{margin-bottom:4px}.workspace-v2 .v2-check-handover{padding:10px 0}.workspace-v2 .v2-check-handover h3{display:flex;align-items:center;gap:8px;margin-bottom:6px;font-size:13px}
@container shift-check (min-width:650px){.workspace-v2 .v2-check-workspace{grid-template-columns:178px minmax(0,1fr);align-items:start;gap:16px}.workspace-v2 .v2-check-workspace>.v2-check-shifts{display:grid!important;grid-template-columns:minmax(0,1fr);align-content:start;gap:8px}.workspace-v2 .v2-check-item{grid-template-columns:minmax(0,1fr) auto}.workspace-v2 .v2-check-result{justify-self:end}}
@container shift-check (max-width:649px){.workspace-v2 .v2-check-item{grid-template-columns:minmax(0,1fr)}.workspace-v2 .v2-check-result{justify-self:end}}
.v2-shift-check{position:relative}.v2-shift-check.has-pending-checks::before{content:"";position:absolute;inset:-4px;pointer-events:none;border-radius:8px;box-shadow:0 0 0 1px #cf3548,0 0 10px #cf354826;animation:preShiftPulse 2.4s ease-in-out infinite}.v2-check-alert{display:inline-flex;align-items:center;gap:6px;margin-right:auto;color:#bb2b40;font-size:12px;font-weight:600}.v2-check-alert i{width:7px;height:7px;border-radius:50%;background:currentColor}@keyframes preShiftPulse{0%,100%{opacity:.3}50%{opacity:1}}@media(prefers-reduced-motion:reduce){.v2-shift-check.has-pending-checks::before{animation:none;opacity:.65}}
.workspace-v2 .v2-shift-check.has-pending-checks::before{inset:0;box-shadow:inset 0 0 0 1px #cf3548;background:#cf354812}
.workspace-v2 .v2-widget:has(.v2-shift-check.has-pending-checks)::after{content:"";position:absolute;inset:0;z-index:2;border-radius:inherit;background:#cf354812;box-shadow:inset 0 0 0 1px #cf3548;pointer-events:none;animation:preShiftPulse 2.4s ease-in-out infinite}
.workspace-v2 .v2-widget .v2-shift-check.has-pending-checks::before{display:none}
.workspace-v2 .grid-stack-item[data-widget-kind="pre_shift"] .v2-customize-button{height:28px;min-height:28px;padding-inline:7px;font-size:11px;margin-left:auto}
@media(prefers-reduced-motion:reduce){.workspace-v2 .v2-widget:has(.v2-shift-check.has-pending-checks)::after{animation:none;opacity:.4}}
.v2-check-preview{margin:0;padding-left:24px;line-height:1.8;color:#53636e}
.v2-check-shifts{display:grid!important;grid-template-columns:repeat(auto-fit,minmax(min(100%,220px),1fr))}.v2-check-choice{display:flex;flex-direction:column;gap:5px;align-items:flex-start;text-align:left;padding:9px 10px;border:1px solid var(--v2-border);border-radius:6px;background:transparent;color:inherit;min-width:0;cursor:pointer;transition:border-color .18s,background .18s}.v2-check-choice>span{display:flex;align-items:center;gap:8px;font-size:13px;font-weight:600}.v2-check-choice small{font-size:12px;color:var(--v2-muted);overflow-wrap:anywhere;line-height:1.5}.v2-check-choice.is-selected{border-color:var(--v2-blue);background:color-mix(in srgb,var(--v2-blue) 6%,transparent)}.v2-check-choice.is-done>span{color:#267047}.v2-check-choice:disabled{cursor:not-allowed;opacity:.6}.v2-check-choice:focus-visible{outline:2px solid var(--v2-blue);outline-offset:2px}
.v2-check-definition{border-bottom:1px solid var(--v2-border);padding:4px 0 16px;margin-bottom:12px}.v2-check-handover h3 small{font-size:12px;font-weight:400;color:var(--v2-muted);margin-left:8px}
.v2-check-recipients{display:grid;grid-template-columns:minmax(0,170px) minmax(0,1fr);gap:8px;align-items:center;margin-top:10px}.v2-check-recipients>label{font-size:12px;color:var(--v2-muted)}@media(max-width:480px){.v2-check-recipients{grid-template-columns:minmax(0,1fr);gap:5px}}
.v2-shift-check{display:flex;flex-direction:column;gap:12px;min-height:0;font-size:14px}.v2-check-toolbar,.v2-check-toolbar>div,.v2-check-shifts,.v2-check-status,.v2-check-form>footer,.v2-check-editor-actions{display:flex;align-items:center;gap:8px}.v2-check-toolbar{justify-content:space-between}.v2-check-toolbar>.n-select{max-width:140px}.v2-check-shifts{flex-wrap:wrap}.v2-check-status{padding:10px 12px;background:#eef4ff;color:#2457a7;border-radius:8px}.v2-check-status.is-complete{background:#edf7f0;color:#267047}.v2-check-status>div{flex:1;min-width:0}.v2-check-status strong,.v2-check-status small{display:block}.v2-check-status small{margin-top:3px;color:#586577;font-size:12px;overflow-wrap:anywhere}.v2-check-sync,.v2-check-times{font-size:12px;color:#53636e;line-height:1.6}.v2-check-items{display:flex;flex-direction:column}.v2-check-item{border:0;border-bottom:1px solid #e8ecf0;margin:0;padding:12px 0;min-width:0;display:grid;grid-template-columns:minmax(0,1fr) auto;gap:10px;align-items:center}.v2-check-item legend{float:left;display:block;padding:0;overflow-wrap:anywhere;line-height:1.6}.v2-check-item legend span{display:inline-flex;width:24px;height:24px;align-items:center;justify-content:center;margin-right:8px;border-radius:50%;background:#f0f3f6;color:#637184;font-size:12px}.v2-check-note{grid-column:1/-1}.v2-check-note label{display:block;margin-bottom:5px;font-size:12px;color:#98482c}.v2-check-form>footer{justify-content:space-between;padding:12px 0;background:#fff}.v2-check-form>footer>span{font-size:12px;color:#5a6a7b}.v2-check-editor.n-card{width:min(650px,calc(100vw - 24px));max-height:85dvh}.v2-check-editor .n-card-content{overflow-y:auto}.v2-check-edit-note{font-size:13px;color:#647487;line-height:1.6;margin:0 0 16px}.v2-check-edit-row{display:grid;grid-template-columns:20px minmax(0,1fr) 36px;gap:8px;align-items:center;margin:10px 0}.v2-check-editor-actions{justify-content:flex-end}.v2-check-note-enter-active,.v2-check-note-leave-active{transition:opacity 180ms ease-out,transform 180ms ease-out}.v2-check-note-enter-from,.v2-check-note-leave-to{opacity:0;transform:translateY(-5px)}@media(max-width:760px){.v2-check-item{grid-template-columns:1fr}.v2-check-item .n-radio-button{min-height:40px;display:inline-flex;align-items:center}.v2-check-item .n-radio-group{justify-self:end}.v2-check-toolbar .n-button{min-height:40px}}@media(prefers-reduced-motion:reduce){.v2-check-note-enter-active,.v2-check-note-leave-active{transition:opacity 100ms}}
</style>
<style>
.workspace-v2 .v2-check-choice{min-height:64px;padding:8px 10px;gap:2px}
.workspace-v2 .v2-check-choice>span{font-size:14px}
.workspace-v2 .v2-check-choice small{font-size:11px;line-height:1.45}
.workspace-v2 .v2-check-workspace>.v2-check-shifts{grid-template-columns:repeat(auto-fit,minmax(min(100%,145px),1fr));gap:6px;align-items:stretch}
.workspace-v2 .v2-check-people{font-size:12px;line-height:1.6;color:var(--v2-muted);margin-top:2px}
.workspace-v2 .v2-check-form>footer{position:sticky;bottom:0;z-index:3;padding:8px 0;border-top:1px solid var(--v2-border);background:var(--n-color,var(--v2-bg));gap:8px}
.workspace-v2 .v2-check-form>footer .n-button{min-height:42px;flex:none}
.workspace-v2 .v2-check-form{scroll-margin-bottom:64px}
.workspace-v2 .v2-check-items{max-height:min(420px,43dvh);scroll-padding-bottom:20px}
@media(max-width:760px){
  /* The mobile canvas grows with content; do not create an unused scroll owner
     that prevents the submit bar from avoiding the fixed bottom navigation. */
  .workspace-v2 .v2-widget:has(.v2-shift-check){overflow:visible}
  .workspace-v2 .v2-check-form>footer{bottom:calc(62px + env(safe-area-inset-bottom));box-shadow:0 -4px 10px color-mix(in srgb,var(--v2-ink) 5%,transparent)}
  .workspace-v2 .v2-check-items{padding-bottom:80px;scroll-padding-bottom:80px}
}
@container shift-check (min-width:650px){.workspace-v2 .v2-check-workspace>.v2-check-shifts{grid-template-columns:minmax(0,1fr)}}
.v2-check-items{max-height:min(480px,58dvh);overflow-y:auto;overflow-x:hidden;scrollbar-gutter:stable;padding:4px 8px 12px 4px;scroll-padding-block:12px}
.v2-check-form-error{color:#b42318;font-size:13px;line-height:1.5;margin:8px 0}
.v2-check-items:focus-visible{outline:2px solid var(--v2-blue);outline-offset:2px}
.v2-check-item{flex-shrink:0}
.v2-check-item legend{font-size:16px;font-weight:600;line-height:1.6}
.v2-check-item>.v2-check-attachments{grid-column:1/-1}
.v2-check-result .n-radio-button{min-height:44px;min-width:88px;display:inline-flex;align-items:center;justify-content:center}
.v2-check-result .v2-check-normal{--n-button-color-active:#15803d;--n-button-text-color-active:#fff;--n-button-border-color-active:#15803d}
.v2-check-result .v2-check-abnormal{--n-button-color-active:#b42318;--n-button-text-color-active:#fff;--n-button-border-color-active:#b42318}
.v2-check-result .n-radio-button--checked{--n-opacity-disabled:1}
.v2-check-result .v2-check-attachment-toggle{min-height:44px;min-width:44px;padding-inline:8px}
.v2-check-attachment-toggle .n-button__content{gap:4px}
@media(max-width:760px){.workspace-v2 .v2-check-result{justify-self:stretch;justify-content:stretch}.workspace-v2 .v2-check-result .n-radio-group{display:flex;flex:1}.workspace-v2 .v2-check-result .n-radio-button{flex:1}}
</style>

<style scoped>
.ps-definition-count{align-self:center;margin-right:auto;color:var(--v2-muted)}
.ps-desk{min-width:0;container:shift-check / inline-size}
.workspace-v2 .ps-desk:not(.v2-widget *) {
  box-sizing:border-box;padding:12px;background:var(--soft-face);
  border:1px solid var(--soft-edge);border-radius:var(--workbench-panel-radius,10px);
}
.workspace-v2 .ps-desk.has-pending-checks:not(.v2-widget *)::before {inset:0;background:none;box-shadow:inset 0 0 0 1px color-mix(in srgb,var(--cf-danger) 42%,transparent)}
.workspace-v2 .ps-desk .ps-context .v2-check-alert {background:color-mix(in srgb,var(--cf-danger) 9%,var(--soft-face));color:var(--cf-danger);padding:3px 8px;border-radius:6px}
.workspace-v2 .ps-desk .ps-controls .n-button {min-height:34px}
.workspace-v2 .ps-desk .v2-check-choice {padding:10px 12px;gap:5px;border:1px solid var(--soft-edge);transition:border-color .15s,background-color .15s}
.workspace-v2 .ps-desk .v2-check-choice:enabled:hover {border-color:var(--v2-blue)}
.workspace-v2 .ps-desk .v2-check-choice.is-selected {box-shadow:inset 3px 0 var(--v2-blue);background:color-mix(in srgb,var(--v2-blue) 7%,var(--soft-face));border-color:color-mix(in srgb,var(--v2-blue) 40%,var(--soft-edge))}
.workspace-v2 .ps-desk .v2-check-choice.is-selected > span {color:var(--v2-blue)}
.workspace-v2 .ps-desk .v2-check-form>footer {background:var(--soft-face)}
@media(max-width:600px) {
  .workspace-v2 .ps-desk:not(.v2-widget *) {padding:10px}
  .workspace-v2 .ps-desk .ps-controls .n-button {min-height:42px}
}
.ps-heading,.ps-context,.ps-controls,.ps-receipt,.ps-form-head{display:flex;align-items:center;flex-wrap:wrap;gap:.4rem .7rem}
.ps-heading,.ps-receipt,.ps-form-head{justify-content:space-between}.ps-heading{border-bottom:1px solid var(--v2-palette-border,#cedbd7);padding:.3rem 0 .55rem}.ps-heading strong{font-size:var(--cf-font-section)}.ps-form-head strong{font-size:var(--cf-font-body);font-weight:600}
.ps-context small,.ps-receipt small,.ps-form-head span,.ps-shifts-label small{color:var(--v2-muted,#556d66);font-size:.8rem}.ps-controls .n-select{width:6.8rem;max-width:100%}
.ps-shifts-label{display:flex;align-items:center;justify-content:space-between;gap:.5rem;font-size:.9rem}
.ps-desk .v2-check-choice{border-radius:7px;border:0;border-inline-start:3px solid transparent;background:var(--soft-field,#eef3f3)}
.ps-desk .v2-check-choice.is-selected{background:var(--v2-palette-selection,#e0edf4);border-inline-start-color:var(--v2-blue,#3f7998)}
.ps-receipt{background:var(--soft-field,#edf4f1);border-radius:8px;padding:.5rem .7rem}.ps-receipt>div{display:grid}.ps-form-head{padding:.4rem .7rem;background:var(--soft-face,#fff);border-block-end:1px solid var(--v2-palette-border,#d2dfda)}
.ps-desk .v2-check-form{min-width:0}.ps-desk .ps-evidence{background:var(--soft-field,#eef4f1);padding:.55rem .7rem;border-radius:8px}
@container shift-check (max-width:649px){.ps-shifts-label{grid-column:1 / -1}.ps-heading,.ps-controls{gap:.35rem}.ps-controls .n-select{width:5rem}}
@container shift-check (min-width:980px){.ps-desk .v2-check-task{display:grid;grid-template-columns:minmax(0,1.8fr) minmax(180px,.85fr);align-items:start}.ps-receipt,.ps-desk .v2-check-sync,.ps-desk .v2-check-task>.n-alert{grid-column:1/-1}.ps-evidence{grid-column:2}.ps-desk .v2-check-form{grid-column:1}}
:global(.is-mobile-workspace .v2-shift-check .v2-check-workspace) {grid-template-columns:minmax(0,1fr);gap:10px}
:global(.is-mobile-workspace .v2-shift-check .v2-check-shifts) {grid-template-columns:repeat(2,minmax(0,1fr))}
@media(max-width:340px){
  :global(.is-mobile-workspace .v2-shift-check .v2-check-shifts) {grid-template-columns:minmax(0,1fr)}
}
:global(.is-mobile-workspace .v2-shift-check .ps-shifts-label) {grid-column:1/-1}
:global(.is-mobile-workspace .v2-shift-check .v2-check-task) {display:flex;align-items:stretch}
:global(.is-mobile-workspace .v2-shift-check .v2-check-items) {
  max-height:none;overflow:visible;scrollbar-gutter:auto;padding:0;
}
:global(.is-mobile-workspace .v2-shift-check .v2-check-form>footer) {position:static;box-shadow:none}
:global(.is-mobile-workspace .v2-shift-check .v2-check-form>footer .n-button) {min-height:44px}
.ps-definitions .v2-check-definition{border-inline-start:3px solid var(--v2-blue,#577f95);border-radius:6px;background:var(--soft-face,#fff)}
</style>
