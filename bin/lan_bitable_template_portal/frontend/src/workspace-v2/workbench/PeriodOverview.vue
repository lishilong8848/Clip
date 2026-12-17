<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue';
import { affectsScope, BUSINESS_COMMITTED, type BusinessChange } from '../../api/businessChanges';
import { readIdentityVersion } from '../../api/readCache';
import { isCardTask } from './panoramaTasks';
import TeamLearningDetail from './TeamLearningDetail.vue';
import { BookOpenCheck, ChevronRight, ExternalLink, Pencil, ShieldCheck } from 'lucide-vue-next';
import RecordViewSwitch from '../../components/RecordViewSwitch.vue';
import type { Dict } from '../client';
import { beijingDate } from '../eventPeriod';
import { readWorkbenchRequest } from './useWorkbenchReads';
import WorkbenchQuestionReview from './WorkbenchQuestionReview.vue';
import WorkItemNote from './WorkItemNote.vue';
import { useWorkItemNotePreviews } from './workItemNotes';
import type { Role, ScopeOption } from './recipes';
import type { SourceId, WorkItem } from './sources';
import { visibleInWorkStatus, noticeTileLabel, statusTone, taskDeadline, taskIsRunning, taskPeriodRange, taskStart, taskStatus, taskTileKey, taskTilePriority, taskTileStyle, type TaskPeriod } from './taskTiles';

const props=defineProps<{user:Dict;scope:string;scopeLabel:string;scopes:ScopeOption[];role:Role;clock:number;tasks:WorkItem[];
  planState?:'loading'|'ok'|'stale'|'down'|'deny';sealCount:number;partial:boolean;learningRevision:number;
  issues:ReadonlyArray<{id:SourceId;label:string}>;reading:boolean;
  action:(item:WorkItem)=>string}>();
export type OverviewMetric='today'|'late'|'soon'|'running'|'repairs';
const emit=defineEmits<{task:[item:WorkItem];retry:[id:SourceId];metrics:[counts:Record<OverviewMetric,number>];showSeals:[]}>();
const period=defineModel<TaskPeriod>('period',{required:true});
const view=ref<'cards'|'table'>('table');
const periods=[{id:'day',label:'今日'},{id:'week',label:'本周'},{id:'month',label:'本月'}] as const;
export type OverviewFilter = OverviewMetric|'all';
const filter=defineModel<OverviewFilter>('filter',{required:true});
const category=ref('');
const body=ref<HTMLElement>();
const noteKey=ref('');
const today=computed(()=>beijingDate(props.clock));
const showSummary=computed(()=>!category.value&&(filter.value==='all'||filter.value==='today'));
const canSeeCampus=computed(()=>props.role==='manager'||props.user.category==='manager');
const canSeeBuilding=computed(()=>!['guest','temporary'].includes(props.user.role)&&!!props.scope);
const canSeePersonal=computed(()=>!['guest','temporary'].includes(props.user.role));
const canReadLearning=computed(()=>canSeePersonal.value&&props.user.modules?.includes('learning'));
const canReadPersonalLearning=computed(()=>canReadLearning.value&&props.user.category!=='duty');
const canReadTeam=computed(()=>canReadLearning.value&&!props.user.impersonation&&
  (['L0','L1'].includes(props.user.level)||canSeeCampus.value||props.role==='supervisor')
  &&/^(?:ALL|CAMPUS|[A-EH])$/.test(props.scope));
const learningIdentity=computed(()=>JSON.stringify([props.user.open_id,props.user.impersonation?.id,props.user.modules,props.scopes]));
const range=computed(()=>taskPeriodRange(period.value,props.clock));
const labels:Partial<Record<WorkItem['kind'],string>>={
  notices:'通告',events:'事件',event_notices:'事件',repair_management:'维修跟进',critical_guard:'重保',
  panorama:'全景待办',signatures:'个人签名',ali_confirmation:'阿里截图确认',risk_inspection:'专项排查',water:'水耗',drills:'演练',inspection:'巡检',cabinet:'上下电',learning:'画像学练',accounts:'权限审批',tool_management:'工具自检',tool_external:'工具送检',pre_shift:'班前检查',
};
const label=(item:WorkItem)=>item.kind==='notices'?noticeTileLabel(item):labels[item.kind]||'待办';
const scopeName=(scope:string)=>/^[A-EH]$/.test(scope)?scope+'楼':scope==='110'?'110站':['ALL','CAMPUS'].includes(scope)?'园区':scope;
const dateFormat=new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',month:'numeric',day:'numeric'});
const timeFormat=new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',month:'numeric',day:'numeric',hour:'2-digit',minute:'2-digit',hourCycle:'h23'});
const timeText=(value:number)=>timeFormat.format(value);
const dateOnly=(value?:string|number)=>typeof value==='string'&&/^\d{4}-\d{2}-\d{2}$/.test(value);
const tomorrow=computed(()=>beijingDate(props.clock+86400000));
function urgency(item:WorkItem){
  const due=taskDeadline(item);
  if(due===undefined)return 4;
  return due<=props.clock?0:beijingDate(due)===today.value?1:beijingDate(due)===tomorrow.value?2:3;
}
function needsAttention(item:WorkItem){
  const due=taskDeadline(item);
  return !!item.urgentEvent||(item.kind!=='pre_shift'&&due!==undefined&&due<=props.clock+2*3600000);
}
function sortRows(a:WorkItem,b:WorkItem){
  return Number(needsAttention(b))-Number(needsAttention(a))||urgency(a)-urgency(b)||(taskDeadline(a)??Infinity)-(taskDeadline(b)??Infinity)
    ||Number(!!b.urgentEvent)-Number(!!a.urgentEvent)||a.title.localeCompare(b.title,'zh-CN');
}
function timing(item:WorkItem){
  const due=taskDeadline(item);
  if(due!==undefined){
    const when=item.kind==='tool_external'||dateOnly(item.noticeWindow?.end)?dateFormat.format(due):timeText(due);
    return ['已逾期','今日截止','明日截止','截止'][urgency(item)]+' '+when;
  }
  const raw=item.noticeWindow?.start||item.scheduledAt||item.time, start=taskStart(item);
  return start===undefined?'':dateOnly(raw)?dateFormat.format(start):timeText(start);
}
const highLevel=new Set(['events','event_notices','critical_guard','risk_inspection']);
const personalKinds=new Set(['learning','signatures','inspection','pre_shift','panorama']);
const isPersonal=(row:WorkItem)=>personalKinds.has(row.kind)||[props.user.open_id,props.user.union_id]
  .some(id=>typeof id==='string'&&!!id&&row.actorIds?.includes(id));
const active=computed(()=>[...new Map(props.tasks.filter(item=>visibleInWorkStatus(item,range.value)).map(item=>[item.key,item])).values()].sort(sortRows));
const noteItem=computed(()=>noteKey.value ? active.value.find(item=>item.key===noteKey.value) : undefined);
watch(()=>props.scope,()=>{noteKey.value='';});
watch(noteItem,item=>{if(!item)noteKey.value='';});
const campusFocus=(row:WorkItem)=>highLevel.has(row.kind)&&!isPersonal(row);
const campusRows=computed(()=>active.value.filter(campusFocus));
const buildingRows=computed(()=>active.value.filter(row=>(!canSeePersonal.value||!isPersonal(row))&&(!canSeeCampus.value||!campusFocus(row))));
const personalRows=computed(()=>active.value.filter(isPersonal));
const hasQuestionReviews=computed(()=>reviewQueue.value.total>0);
const hasTeamSummary=computed(()=>Boolean(team.value?.total||team.value?.checking||team.value?.upcoming||teamError.value));
const cards=computed(()=>[
  ...(canSeeCampus.value?[{id:'campus',title:'园区',rows:campusRows.value}]:[]),
  ...(canSeeBuilding.value?[{id:'building',title:'楼栋',rows:buildingRows.value}]:[]),
  ...(canSeePersonal.value?[{id:'personal',title:'个人',rows:personalRows.value}]:[]),
]);
const matchesFilter=(item:WorkItem,value:OverviewFilter)=>{
  switch(value){
    case 'today':return true;
    case 'repairs':return item.kind==='repair_management';
    case 'late':return urgency(item)===0;
    case 'soon':{const due=taskDeadline(item); return due!==undefined&&beijingDate(due)===today.value;}
    case 'running':return taskIsRunning(item);
    default:return true;
  }
};
const categoryCards=computed(()=>cards.value.map(card=>({...card,
  rows:category.value?card.rows.filter(item=>taskTileKey(item)===category.value):card.rows,
})));
const counts=computed<Record<OverviewMetric,number>>(()=>{
  const result={late:0,soon:0,running:0,today:0,repairs:0};
  for(const card of cards.value) for(const item of card.rows){
    for(const key of ['late','soon','running','today','repairs'] as const)
      if(matchesFilter(item,key))result[key]++;
  }
  return result;
});
const sealCard=computed(()=>canSeeCampus.value?'campus':'building');
const visibleCards=computed(()=>categoryCards.value.map(card=>({...card,
  rows:card.rows.filter(item=>matchesFilter(item,filter.value)),
  teamSummary:showSummary.value&&canReadTeam.value&&card.id===sealCard.value&&hasTeamSummary.value,
})).filter(card=>card.rows.length||card.teamSummary||
  (showSummary.value&&card.id==='personal'&&hasQuestionReviews.value)));
const businessPriority:Record<string,number>={
  seal:5,repair_management:6,
  pre_shift:7,inspection:8,cabinet:9,water:11,drills:12,
  question:13,learning:14,'my-learning':14,team:15,planned:90,
};
const periodModules=computed(()=>visibleCards.value.flatMap(card=>{
  const groups=new Map<string,WorkItem[]>();
  for(const item of card.rows){
    const kind=taskTileKey(item);
    if(!groups.has(kind))groups.set(kind,[]);
    groups.get(kind)!.push(item);
  }
  const group=(kind:string,title:string,rows:WorkItem[]=[])=>{
    const notice=kind.startsWith('notices:');
    const [icon,hue]=taskTileStyle(['team','my-learning','question'].includes(kind)?'learning':kind);
    return {key:card.id+'-'+kind,scope:card.id,scopeTitle:card.title,kind,title,rows,notice,icon,hue,
      priority:taskTilePriority[kind]??businessPriority[kind]??(notice?4:20)};
  };
  const modules=[...groups].map(([kind,rows])=>group(kind,label(rows[0]),rows));
  if(card.teamSummary)modules.push(group('team','画像学练情况汇总'));
  if(showSummary.value&&card.id==='personal'){
    if(hasQuestionReviews.value)modules.push(group('question','待处理题目'));
  }
  return modules;
}).sort((a,b)=>a.priority-b.priority));
const workRows=computed(()=>{
  // The complete list is already in priority order. Apply the same membership as the cards.
  const visible=new Set(visibleCards.value.flatMap(card=>card.rows));
  return active.value.filter(item=>visible.has(item));
});
const visibleModules=computed(()=>view.value==='cards'?periodModules.value:periodModules.value.filter(block=>!block.rows.length));
const categories=computed(()=>{
  const entries=new Map<string,{key:string;label:string;count:number;icon:ReturnType<typeof taskTileStyle>[0];hue:number}>();
  for(const item of cards.value.flatMap(card=>card.rows).filter(item=>matchesFilter(item,filter.value))){
    const key=taskTileKey(item),found=entries.get(key);
    if(found){found.count++;continue;}
    const [icon,hue]=taskTileStyle(key);
    entries.set(key,{key,label:item.kind==='tool_external'?'送检':item.kind==='repair_management'?'维修':label(item),count:1,icon,hue});
  }
  return [...entries.values()].sort((a,b)=>(taskTilePriority[a.key]??businessPriority[a.key]??(a.key.startsWith('notices:')?4:20))
    -(taskTilePriority[b.key]??businessPriority[b.key]??(b.key.startsWith('notices:')?4:20)));
});
function tableStatus(item:WorkItem){
  const urgent=urgency(item);
  if(urgent===0)return {text:'逾期',tone:'late'};
  if(urgent===1)return {text:'今日截止',tone:'soon'};
  const status=taskStatus(item)||'待处理';
  return {text:status,tone:statusTone(status)};
}
const tableRows=computed(()=>{
  const counts={late:0,soon:0};
  const first:Partial<Record<keyof typeof counts,number>>={};
  const rows=workRows.value.map((item,index)=>{
    const status=tableStatus(item);
    if(status.tone==='late'||status.tone==='soon'){
      first[status.tone]??=index;
      counts[status.tone]++;
    }
    return {item,status};
  });
  return rows.map((row,index)=>{
    const tone=row.status.tone;
    const heading=(tone==='late'||tone==='soon')&&first[tone]===index?counts[tone]:0;
    return {...row,key:row.item.key,heading};
  });
});
const incomplete=computed(()=>props.partial||['loading','stale','down'].includes(props.planState||''));
const rowScope=(item:WorkItem)=>item.referencedScopes?.length
  ?[...new Set(item.referencedScopes)].sort().map(scopeName).join('、'):scopeName(item.scope);
const rowMeta=(item:WorkItem)=>[rowScope(item),item.urgentEvent,taskStatus(item)].filter(Boolean).join(' · ');
function selectPeriod(id:TaskPeriod){period.value=id;category.value='';filter.value=id==='day'?'today':'all';}
function selectCategory(key:string){category.value=category.value===key?'':key;}
watch([period,filter,category,view,()=>props.scope],()=>{if(body.value)body.value.scrollTop=0;},{flush:'post'});
watch(()=>props.scope,()=>{filter.value=period.value==='day'?'today':'all';category.value='';});
watch(categories,values=>{if(category.value&&!values.some(entry=>entry.key===category.value))category.value='';});
const issuerScopes=computed(()=>new Set(props.scopes.map(item=>item.value)));
type Count = {done:number;total:number;pending:number;late:number;checking:number;upcoming:number};
const team=ref<Count>();
const reviewQueue=ref<Dict>({}), reviewOpen=ref(false), reviewPage=ref(1), reviewRefresh=ref(0);
const reviewDayPart=computed(()=>Math.floor(props.clock/90000));
const canReviewQuestions=computed(()=>canReadPersonalLearning.value&&!props.user.impersonation);
let reviewRead:AbortController|undefined;
function questionResolved(questionId:string){
  reviewRead?.abort();
  const current=reviewQueue.value;
  if(current.items?.some((item:Dict)=>item.question_id===questionId)){
    const items=current.items.filter((item:Dict)=>item.question_id!==questionId);
    reviewQueue.value={...current,items,total:Math.max(0,current.total-1)};
    if(!items.length&&reviewPage.value>1)reviewPage.value--;
  }
  reviewRefresh.value++;
}
function onBusinessCommitted(event:Event){
  const receipt=(event as CustomEvent<BusinessChange>).detail;
  if(!receipt || receipt.identity!==readIdentityVersion() || !receipt.sources.includes('learning'))return;
  if(receipt.questionId){
    if(canReviewQuestions.value)questionResolved(receipt.questionId);
    return;
  }
  // The team summary covers every authorized building, even while viewing one floor.
  const scopes=props.scopes.map(option=>option.value);
  if((canReadTeam.value && affectsScope(receipt.scopes,'ALL',scopes))
    || (canReadPersonalLearning.value && affectsScope(receipt.scopes,props.scope,scopes)))revision.value++;
}
function onEditorSaved(questionId:string){
  if(reviewQueue.value.items?.some((item:Dict)=>item.question_id===questionId))questionResolved(questionId);
}
onMounted(()=>window.addEventListener(BUSINESS_COMMITTED,onBusinessCommitted));
onBeforeUnmount(()=>window.removeEventListener(BUSINESS_COMMITTED,onBusinessCommitted));
watch(learningIdentity,()=>{reviewRead?.abort();reviewQueue.value={};reviewOpen.value=false;reviewPage.value=1;},{flush:'sync'});
watch([canReviewQuestions,reviewPage,reviewRefresh,reviewDayPart,learningIdentity],async([permitted,page],_old,onCleanup)=>{
  if(!permitted){reviewQueue.value={};reviewOpen.value=false;return;}
  const request=new AbortController();reviewRead=request;
  onCleanup(()=>request.abort());
  try {
    const data=await readWorkbenchRequest('/api/learning/issues/workbench-questions?page='+page,request.signal,reviewOpen.value);
    if(request.signal.aborted)return;
    if(!Array.isArray(data.items)||!Number.isInteger(data.total)||data.total<0)return;
    if(page>1&&!data.items.length&&data.total>0){reviewPage.value=page-1;return;}
    reviewQueue.value=data;
  } catch(error) {
    if(!request.signal.aborted&&[401,403].includes((error as {status?:number})?.status||0)){
      reviewQueue.value={};reviewOpen.value=false;
    }
  }
},{immediate:true});
const teamOpen = ref(false);
const dateStart = computed(() => beijingDate(range.value.start));
watch([() => props.scope, canReadTeam, period, today, learningIdentity], () => {
  teamOpen.value = false;
}, {flush: 'sync'});
const teamError=ref(''), revision=ref(0);
function validTeamScopes(value:unknown):value is string[]{
  return Array.isArray(value)&&value.length>0&&value.every(scope=>issuerScopes.value.has(scope));
}
function count(value:unknown){
  if(typeof value!=='number'||!Number.isFinite(value)||value<0)throw new Error('完成数据待核验');
  return value;
}
function applyTeamSummary(summary:Dict){
  const done=count(summary?.['已完成']),late=count(summary?.['逾期']);
  const pending=count(summary?.['待答'])+count(summary?.['答题中'])+late;
  team.value={done,total:done+pending,pending,late,checking:count(summary?.['待核对']),upcoming:count(summary?.['未到时'])};
}
watch([dateStart,today,canReadTeam,revision,learningIdentity,()=>props.learningRevision],async(_current,_previous,onCleanup)=>{
  const request=new AbortController();
  onCleanup(()=>request.abort());
  team.value=undefined;teamError.value='';
  const from=dateStart.value,to=today.value,signal=request.signal;
  const read=(path:string,params:Record<string,string>)=>readWorkbenchRequest(path+'?'+new URLSearchParams(params),signal);
  const requests:Promise<unknown>[]=[];
  if(canReadTeam.value)requests.push(read('/api/learning/workbench-summary',{scope:'ALL',from,to}).then(data=>{
    if(signal.aborted)return;
    if(!validTeamScopes(data.scopes))throw new Error('学练汇总楼栋未核验');
    applyTeamSummary(data.summary);
  }).catch(cause=>{if(!signal.aborted)teamError.value=[401,403].includes(cause?.status)?'当前账号无权查看学练汇总':'学练汇总读取失败';}));
  await Promise.allSettled(requests);
},{immediate:true});
const {previews,updatePreview}=useWorkItemNotePreviews(computed(()=>workRows.value.filter(row=>row.kind!=='panorama')),computed(()=>JSON.stringify([props.scope,learningIdentity.value])));
watch(counts,value=>emit('metrics',value),{immediate:true});
</script>

<template>
  <section v-if="cards.length" class="wb-period" aria-label="工作状态">
    <div class="period-surface">
    <header class="period-tools">
      <h2>工作状态</h2>
      <slot name="metrics" />
      <div class="period-switch" role="group" aria-label="统计周期">
        <button v-for="option in periods" :key="option.id" type="button" :aria-pressed="period===option.id" @click="selectPeriod(option.id)">{{ option.label }}</button>
      </div>
      <RecordViewSwitch v-model="view"/>
    </header>
    <div v-if="sealCount||categories.length" class="overview-categories" role="group" aria-label="事项类别">
      <button v-if="sealCount" type="button" class="seal-key" data-category="seal" data-alert="true"
        aria-controls="workbench-active-seals" @click="emit('showSeals')">
        <ShieldCheck :size="16" aria-hidden="true"/><span>封网中</span><b>{{ sealCount }}</b><ChevronRight :size="13" aria-hidden="true"/>
      </button>
      <button v-for="entry in categories" :key="entry.key" type="button" :aria-pressed="category===entry.key"
        :data-category="entry.key" :style="{'--category-hue':entry.hue}" @click="selectCategory(entry.key)">
        <component :is="entry.icon" :size="17" aria-hidden="true"/><span>{{ entry.label }}</span><b>{{ entry.count }}</b>
      </button>
    </div>
    <div ref="body" class="period-body" role="region" aria-label="事项列表" tabindex="0">
    <div v-if="planState==='down'||planState==='stale'||issues.length" class="period-muted issue-retries" role="status">
      <span v-if="planState==='down'||planState==='stale'">计划通告待更新 <button type="button" @click="$emit('retry','notice_plans')">重试</button></span>
      <span v-for="issue in issues" :key="issue.id">{{ issue.label }}待更新 <button type="button"
        :aria-label="'重新读取'+issue.label" @click="$emit('retry',issue.id)">重试</button></span>
    </div>
    <p v-else-if="incomplete && (!reading || !workRows.length)" class="period-muted" role="status">{{ reading?'正在读取待办…':'部分数据待更新' }}</p>
    <p v-if="!periodModules.length&&!incomplete" class="period-empty" role="status">
      本周期暂无此类事项
    </p>
    <div v-if="view==='table'&&workRows.length" class="desk-record-list" aria-label="工作状态明细">
      <div class="desk-record-head" aria-hidden="true"><span>事项</span><span>备注</span><span class="record-kind">类别</span><span>楼栋</span><span>状态</span><span/></div>
      <template v-for="{key,item,status,heading} in tableRows" :key="key"
        v-memo="[item,heading,status.tone,status.text,today,needsAttention(item),action(item),previews[item.key]]">
      <h3 v-if="heading" class="desk-record-heading" :data-tone="status.tone">{{ status.text }} <span>{{ heading }}</span></h3>
      <div class="desk-record-row" @click="$emit('task',item)">
      <button type="button" class="period-entry desk-record"
        :data-urgent="needsAttention(item)" :data-tone="status.tone"
        :title="[item.title,rowMeta(item),timing(item),item.kind==='panorama'&&isCardTask(item.url)?'打开全景飞书机器人，在原卡片办理':''].filter(Boolean).join('\n')"
        :aria-label="[action(item),item.title,label(item),rowScope(item),status.text].filter(Boolean).join(' ')">
        <span class="record-title"><i aria-hidden="true"/><span>{{ item.title }}</span></span>
      </button>
      <span v-if="item.kind==='panorama'" aria-hidden="true"></span>
      <button v-else type="button" class="note-key" :class="{'has-note':!!previews[item.key]}" :aria-label="(previews[item.key]?'查看备注 ':'添加备注 ')+item.title" :title="previews[item.key]||'添加备注'" @click.stop="noteKey=item.key">
        <span v-if="previews[item.key]" class="note-preview">{{ previews[item.key] }}</span><Pencil v-else :size="14" aria-hidden="true"/>
      </button>
      <span class="record-kind">{{ item.kind==='panorama'&&isCardTask(item.url)?'飞书卡片':label(item) }}</span>
      <span class="record-scope" :title="rowScope(item)">{{ rowScope(item) }}</span>
      <span class="record-status" :data-tone="status.tone">{{ status.text }}</span>
      <ExternalLink v-if="item.kind==='panorama'" class="external-task" :size="15" aria-hidden="true"/>
      <ChevronRight v-else :size="16" aria-hidden="true"/>
      </div>
      </template>
    </div>
    <div v-if="visibleModules.length" class="period-grid" :data-view="view">
      <article v-for="block in visibleModules" :key="block.key" class="period-card workbench-module" :data-card="block.scope"
        :data-module="block.kind" :data-state="block.notice?'ongoing':undefined"
        :style="{'--tile-hue':block.hue}" :aria-label="block.scopeTitle+' · '+block.title">
        <header v-if="block.rows.length" class="card-head">
          <component :is="block.icon" :size="21" aria-hidden="true"/>
          <h3 :title="block.title">{{ block.title }}</h3>
          <small class="scope-tag">{{ block.scopeTitle }}<template v-if="block.notice"> · <span data-wb-state="running">进行中</span></template></small>
          <span class="row-count">{{ block.rows.length }}</span>
        </header>

        <section v-if="block.rows.length" :id="'period-'+block.key" class="period-group">
          <ul class="period-entries">
            <li v-for="item in block.rows" :key="item.key" :class="{'record-with-note':item.kind!=='panorama'}">
              <button type="button" class="period-entry" :data-urgent="needsAttention(item)" :data-tone="urgency(item)===0?'late':urgency(item)<3?'soon':undefined"
                :aria-label="[needsAttention(item)?'紧急':'',action(item),item.title,taskStatus(item)].filter(Boolean).join(' ')"
                :title="[item.title, rowMeta(item), timing(item)].filter(Boolean).join('\n')" @click="$emit('task',item)">
                <span class="period-title">{{ item.title }}</span>
                <small class="period-meta"><span class="entry-scope">{{ rowScope(item) }}</span>
                  <span class="entry-status" :data-wb-state="statusTone(taskStatus(item))">{{ taskStatus(item) }}</span></small>
                <small v-if="timing(item)" class="period-time">{{ timing(item) }}</small>
                <ExternalLink v-if="item.kind==='panorama'" class="external-task" :size="13" aria-hidden="true"/>
                <ChevronRight v-else :size="13" aria-hidden="true"/>
              </button>
              <button v-if="item.kind!=='panorama'" type="button" class="note-key" :class="{'has-note':!!previews[item.key]}" :aria-label="(previews[item.key]?'查看备注 ':'添加备注 ')+item.title" :title="previews[item.key]||'添加备注'" @click="noteKey=item.key">
                <span v-if="previews[item.key]" class="note-preview">{{ previews[item.key] }}</span><Pencil v-else :size="14" aria-hidden="true"/>
              </button>
            </li>
          </ul>
        </section>


        <div v-else-if="block.kind==='team'" class="learning-summary">
          <button type="button" class="learning-open" aria-haspopup="dialog" @click="teamOpen=true"><BookOpenCheck :size="16" aria-hidden="true"/><span>{{ block.title }}</span><small class="scope-tag" aria-hidden="true">{{ block.scopeTitle }}</small><ChevronRight :size="15" aria-hidden="true"/></button>
          <template v-if="team">
            <div class="learning-kpis"><span>已完成 <b>{{ team.done }} / {{ team.total }}</b> 人天</span>
              <span :data-warn="team.pending>0">未完成 <b>{{ team.pending }}</b></span><span v-if="team.late" data-warn="true">其中逾期 <b>{{ team.late }}</b></span></div>
            <meter :value="team.done" :max="team.total||1" aria-label="学练人天完成进度"/>
            <small v-if="team.checking||team.upcoming">{{ [team.checking?'待核对 '+team.checking:'',team.upcoming?'未到时 '+team.upcoming:''].filter(Boolean).join(' · ') }}</small>
            <small v-else-if="!team.total">暂无已到作答时段的人员</small>
          </template>
          <small v-else role="status">{{ teamError || '正在读取学练汇总…' }}
            <button v-if="teamError==='学练汇总读取失败'" type="button" @click="revision++">重试</button>
          </small>
        </div>

        <div v-else-if="block.kind==='question'" class="learning-summary">
          <button type="button" class="learning-open review-open" aria-haspopup="dialog" @click="reviewOpen=true">
            <Pencil :size="15" aria-hidden="true"/><span>待处理题目</span><small>{{ reviewQueue.total }} 题</small><ChevronRight :size="15" aria-hidden="true"/>
          </button>
        </div>
      </article>
    </div>
    </div>
    </div>
    <TeamLearningDetail v-if="teamOpen && canReadTeam" :from="dateStart" :to="today"
      :allowed="issuerScopes" @close="teamOpen=false" @summary="applyTeamSummary" />
  </section>
  <WorkItemNote v-if="noteItem" :key="noteItem.key" :item="noteItem" :scope-label="rowScope(noteItem)" @saved="updatePreview" @close="noteKey=''"/>
  <WorkbenchQuestionReview v-if="reviewOpen" :show="reviewOpen" :queue="reviewQueue" @close="reviewOpen=false"
    @refresh="page=>reviewPage=page" @saved="onEditorSaved" />
</template>

<style scoped>
.wb-period{display:grid;gap:8px;min-width:0}
.period-tools,.period-switch,.card-head,.learning-kpis{display:flex;gap:6px;align-items:center;flex-wrap:wrap}
.period-tools h2{margin-inline-end:auto}
.period-switch button,.period-muted button,.learning-summary small button{
  border:1px solid var(--desk-line);background:var(--desk-paper);color:var(--desk-ink);
  border-radius:8px;min-height:34px;padding:4px 10px;cursor:pointer;font:inherit;font-size:.78rem}
.period-switch button:hover,.period-fold:hover{border-color:var(--desk-green)}
.period-switch button[aria-pressed=true]{
  background:var(--desk-green-wash);border-color:var(--desk-green);color:var(--desk-green);font-weight:700}
.row-count{font-variant-numeric:tabular-nums;white-space:nowrap}
.period-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,248px),1fr));gap:8px;align-items:start}
.period-grid[data-view=table]{grid-template-columns:minmax(0,1fr)}
.period-card{min-width:0;display:grid;gap:6px;padding:9px;border:1px solid color-mix(in srgb,var(--tile-accent) 26%,var(--desk-line));border-radius:10px;
  background:var(--tile-tint);box-shadow:var(--soft-raised);container:period-card / inline-size}
.period-fold{display:flex;align-items:center;gap:5px;min-height:24px;padding:0;border:0;
  background:transparent;color:var(--wb-state-ink,inherit);text-align:start;cursor:pointer;font:inherit;font-weight:400}
.period-fold[aria-expanded=false] svg{transform:rotate(-90deg)}
.period-tools h2{font-size:var(--cf-font-section)}
.card-head{display:grid;grid-template-columns:auto minmax(0,1fr) auto auto;gap:6px;min-height:30px;font-size:var(--cf-font-section);color:var(--tile-accent)}
.card-head h3{margin:0;font-size:inherit;font-weight:400}
.period-muted,.learning-summary small{color:var(--desk-muted);font-size:var(--cf-font-meta)}
.scope-tag{display:inline-flex;align-items:center;padding:2px 5px;border-radius:4px;background:var(--desk-paper);
  color:var(--desk-muted);font-size:var(--cf-font-meta);line-height:1.35;white-space:nowrap}
.row-count{min-width:1em;text-align:end;font-size:20px;font-weight:400}
.learning-summary{min-width:0;display:grid;gap:4px;font-size:var(--cf-font-body)}
.learning-summary meter{width:100%;height:9px;accent-color:var(--desk-green)}
.learning-summary meter::-webkit-meter-optimum-value{background:var(--desk-green)}
.learning-kpis{color:var(--desk-muted);font-size:.76rem}
.learning-kpis b{font-variant-numeric:tabular-nums;color:var(--desk-green);font-weight:400}
.learning-kpis [data-warn=true],.learning-kpis [data-warn=true] b{color:var(--cf-warning,#8a4d11)}
.learning-summary .learning-open{display:grid;grid-template-columns:auto minmax(0,1fr) auto auto;align-items:center;gap:6px;width:100%;min-height:27px;
  border:0;border-radius:6px;background:transparent;color:var(--tile-accent);padding:0;text-align:start;font:inherit;font-weight:400}
.learning-summary .learning-open:hover{background:var(--desk-paper)}
@media(max-width:600px){.learning-summary .learning-open{min-height:44px}}
.personal-duty{display:grid;gap:4px}
.personal-duty-row{display:grid;grid-template-columns:auto minmax(0,1fr) auto auto;align-items:center;gap:6px;text-align:start;
  min-width:0;min-height:27px;padding:0;border:0;border-radius:6px;background:transparent;color:var(--desk-ink);font:inherit;font-size:var(--cf-font-body)}
button.personal-duty-row{cursor:pointer}
.personal-duty-row :is(svg,small){color:var(--desk-green)}
.personal-duty-row button{color:var(--desk-green)}
.period-entries{display:grid;gap:2px;list-style:none;margin:0;padding:0;min-width:0}
.period-group{display:grid;gap:4px;min-width:0}
.period-entry{width:100%;min-width:0;display:grid;gap:3px 7px;align-items:center;text-align:left;
  border:0;border-radius:6px;background:var(--desk-paper);padding:5px 6px;min-height:32px;color:var(--desk-ink);font:inherit;font-size:var(--cf-font-body)}
.period-entry{grid-template-columns:minmax(0,1fr) auto auto;cursor:pointer}
.period-entry:hover,.period-entry:focus-visible{background:var(--desk-green-wash)}
.period-entry:focus-visible{outline-offset:-2px}
.period-title,.card-head h3,.learning-open span,.period-meta,.period-time{
  min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.period-title{font-weight:400}
.period-meta,.period-time{color:var(--desk-muted)}
.period-meta,.period-time{font-size:var(--cf-font-meta);line-height:1.35}
.period-meta{display:flex;align-items:center;gap:4px}
.entry-scope,.entry-status{overflow:hidden;text-overflow:ellipsis}
.entry-scope{max-width:4em}
.entry-status{flex:none;max-width:6.5em}
.period-time{display:none}
.period-entry svg{grid-column:-2;color:var(--tile-accent)}
.period-entry[data-tone=late] .period-time{color:var(--cf-danger,#a43c31)}
.period-entry[data-tone=soon] .period-time{color:var(--cf-warning,#8a4d11)}
.period-card [data-urgent=true]{position:relative;isolation:isolate;box-shadow:inset 0 0 0 1px var(--cf-danger,#a43c31)}
.period-card [data-urgent=true] .period-title{font-weight:700;color:var(--cf-danger,#a43c31)}
/* 只让红色底层呼吸，文字保持清晰，整行仍可点击。 */
.period-card [data-urgent=true]::before{
  content:'';position:absolute;inset:0;z-index:-1;border-radius:inherit;pointer-events:none;
  background:color-mix(in srgb,var(--cf-danger,#a43c31) 22%,transparent);
  animation:period-urgent-breath 2.4s ease-in-out infinite;
}
@keyframes period-urgent-breath{0%,100%{opacity:.28}50%{opacity:1}}
@media(prefers-reduced-motion:reduce){.period-card [data-urgent=true]::before{animation:none;opacity:.55}}
:is(.desk-record-row,.period-entry)>svg.external-task{color:var(--desk-blue)}
.period-empty{padding:10px 12px;border:1px solid var(--desk-line);border-radius:8px;color:var(--desk-muted);font-size:.8rem}
@container period-card (min-width:400px){
  .period-entry{grid-template-columns:minmax(0,1fr) auto auto auto}
  .period-time{display:block;max-width:10em}
}
@container period-card (min-width:560px){
  .period-grid[data-view=table] .period-entry{grid-template-columns:minmax(0,1fr) minmax(0,.38fr) minmax(0,.3fr) auto}
}
@media(pointer:coarse){.period-tools button,.period-entry,.period-fold,.personal-duty-row{min-height:44px}}
.wb-period{gap:12px}
.period-surface{display:flex;flex-direction:column;min-width:0;padding:clamp(9px,1cqw,16px);border:1px solid var(--desk-line);border-radius:10px;background:var(--desk-paper);container:work-state / inline-size}
.period-body{flex:1 1 auto;min-block-size:0;max-block-size:min(62svh,32rem);min-width:0;overflow-y:auto;scrollbar-gutter:stable}
.period-body:focus-visible{outline:2px solid var(--desk-primary);outline-offset:-2px;border-radius:5px}
.period-tools{display:grid;grid-template-columns:auto minmax(0,1fr) auto auto;gap:10px;padding:0 0 12px}
.period-tools h2{margin:0;padding-inline-start:10px;border-inline-start:3px solid var(--desk-primary);font-size:clamp(18px,1.55cqw,24px);line-height:1.25;white-space:nowrap}
.period-switch{gap:0;padding:0;border:1px solid var(--desk-line);border-radius:8px}
.period-switch button{border:0;border-radius:7px;background:transparent;color:var(--desk-ink)}
.period-switch button[aria-pressed=true]{background:var(--desk-blue-wash);color:var(--desk-blue);box-shadow:inset 0 0 0 1px var(--desk-blue)}
.overview-categories{display:flex;align-items:center;flex-wrap:wrap;gap:6px;padding:10px 0;border-top:1px solid var(--desk-line)}
.overview-categories button{display:inline-flex;align-items:center;justify-content:center;gap:6px;min-height:34px;padding:0 9px;border:0;border-radius:6px;background:var(--desk-well);color:var(--desk-muted);font-size:.875rem;white-space:nowrap}
.overview-categories svg{color:hsl(var(--category-hue) 65% 37%)}
:global([data-v2-theme="dark"]) .overview-categories svg{color:hsl(var(--category-hue) 65% 70%)}
.overview-categories button[aria-pressed=true],.overview-categories button:hover{background:var(--desk-blue-wash);color:var(--desk-blue)}
.overview-categories button[aria-pressed=true]{box-shadow:inset 0 0 0 1px currentColor}
.overview-categories b{font-variant-numeric:tabular-nums;color:var(--desk-ink)}
.overview-categories :is([aria-pressed=true],.seal-key) b{color:inherit}
.overview-categories .seal-key{color:var(--cf-warning,#8a4d11);background:var(--desk-amber-wash,#fff4dc);border-color:color-mix(in srgb,currentColor 28%,transparent)}
.overview-categories .seal-key svg{color:inherit}
:global([data-v2-theme="dark"]) .overview-categories .seal-key{color:#ffd58a;background:#392f20}
.issue-retries{display:flex;flex-wrap:wrap;gap:4px 14px}
.issue-retries>span{display:inline-flex;align-items:center;gap:6px}
.desk-record-list{min-width:0}
.period-entries .record-with-note{display:grid;grid-template-columns:minmax(0,1fr) minmax(36px,min(10rem,32%));align-items:stretch}
.note-key{display:flex;align-items:center;min-width:0;min-height:32px;padding:4px 5px;border:0;border-radius:4px;color:var(--desk-muted);background:transparent;cursor:pointer;text-align:left;font:inherit;font-size:.8rem}
.note-key.has-note{color:var(--desk-ink)}
.note-key:not(.has-note){justify-self:start;min-width:32px;justify-content:center}
.note-key:hover,.note-key:focus-visible{color:var(--desk-blue);background:var(--desk-blue-wash)}
.note-preview{display:block;min-width:0;max-inline-size:12em;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
@media(hover:hover){
  :is(.desk-record-row,.record-with-note):not(:hover) .note-key:not(.has-note):not(:focus-visible){opacity:0}
}
@media(pointer:coarse){.note-key,.overview-categories .seal-key{min-height:44px}}
.desk-record-list{--note-width:clamp(60px,18%,10rem);--desk-columns:minmax(0,1fr) [note] var(--note-width) minmax(64px,11%) minmax(48px,8%) minmax(66px,10%) 16px;--desk-column-gap:8px;--desk-row-edge:10px}
.desk-record-list:not(:has(.note-key.has-note)){--note-width:clamp(44px,8%,76px)}
.desk-record-head,.desk-record-row{display:grid;grid-template-columns:var(--desk-columns);column-gap:var(--desk-column-gap);align-items:center;padding-inline:var(--desk-row-edge)}
.desk-record-row{border-bottom:1px solid var(--desk-line);cursor:pointer;font-size:.875rem}
.desk-record-row .desk-record.period-entry{grid-template-columns:minmax(0,1fr);padding:0}
.desk-record-head{position:sticky;inset-block-start:0;z-index:2;min-height:32px;border-radius:5px;background:var(--desk-well);font-size:.8rem;color:var(--desk-muted);font-weight:550}
.desk-record-head>span:first-child{padding-inline-start:16px}
.desk-record-head>span:nth-child(2){padding-inline-start:4px}
.desk-record-head>span:nth-child(5){padding-inline-start:8px}
.period-body{scroll-padding-block:36px 6px}
.desk-record-heading{display:flex;align-items:center;gap:8px;margin:0;padding:5px 10px;color:var(--cf-danger,#a24440);background:color-mix(in srgb,currentColor 7%,var(--desk-paper));font-size:.78rem;font-weight:650}
.desk-record-heading::before{content:"";inline-size:3px;block-size:.8em;border-radius:2px;background:currentColor}
.desk-record-heading[data-tone=soon]{color:var(--cf-warning,#916623)}
.desk-record.period-entry{width:100%;min-height:42px;border:0;border-radius:0;background:transparent;box-shadow:none;color:var(--desk-ink);font:inherit;font-size:.875rem;text-align:left}
.desk-record-row:is(:hover,:focus-within){background:var(--desk-blue-wash)}
.desk-record-row:has(.desk-record[data-tone=soon]):hover{background:color-mix(in srgb,var(--cf-warning,#b96b17) 9%,transparent)}
.desk-record.period-entry[data-urgent=true] .record-title{font-weight:650}
.desk-record-row>svg,.record-kind,.record-scope{color:var(--desk-muted)}
.record-title{display:flex;gap:9px;align-items:center;min-width:0}
.record-title i{width:7px;height:7px;flex:none;border-radius:50%;background:currentColor;visibility:hidden}
.desk-record[data-urgent=true] .record-title i,.desk-record:is([data-tone=late],[data-tone=soon]) .record-title i{visibility:visible;color:var(--cf-danger,#aa2922)}
.desk-record[data-tone=soon] .record-title i{color:var(--cf-warning,#99591d)}
.record-title>span,.record-kind,.record-scope,.record-status{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;min-width:0}
.record-title>span,.period-entry .period-title{max-inline-size:36em}
.record-status{justify-self:start;max-width:100%;padding:3px 8px;border-radius:6px;background:var(--desk-well);font-size:.78rem}
.record-status[data-tone=late]{color:var(--cf-danger,#a92924);background:color-mix(in srgb,currentColor 12%,transparent)}
.record-status[data-tone=soon]{color:var(--cf-warning,#985517);background:color-mix(in srgb,currentColor 12%,transparent)}
.record-status[data-tone=running]{color:var(--desk-blue);background:var(--desk-blue-wash)}
.period-grid[data-view=table]{margin-top:8px}
.period-grid .period-card{border-inline-start:3px solid var(--tile-accent);box-shadow:none}
.period-grid[data-view=table] .period-card[data-module=team]{background:transparent;box-shadow:none;border:1px solid var(--desk-line);border-inline-start:3px solid var(--tile-accent);padding:5px 9px}
.period-grid[data-view=table] .period-card[data-module=team] .learning-open{color:var(--desk-blue)}
.period-grid[data-view=table] .period-card[data-module=team] :is(.learning-kpis,meter){display:none}
@container work-state (min-width:790px) and (max-width:940px){
  .overview-categories button{font-size:.81rem;gap:4px;padding-inline:6px}
}
@container work-state (max-width:789px){
  .overview-categories{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,110px),1fr))}
  .overview-categories:has(>:nth-child(7)){grid-template-columns:repeat(4,minmax(0,1fr))}
  .overview-categories button{min-width:0;padding:4px;white-space:normal;flex-wrap:wrap;row-gap:0}
}
@container work-state (max-width:730px){
  .period-tools{grid-template-columns:minmax(0,1fr) auto auto;gap:6px}
  .period-tools :slotted(.work-metrics){grid-row:2;grid-column:1/-1}
}
@container work-state (max-width:520px){
  .period-tools{padding-bottom:8px}
  .overview-categories{grid-template-columns:repeat(auto-fit,minmax(26%,1fr));padding:8px 0;gap:5px}
  .overview-categories button{min-height:40px;padding:3px 2px;font-size:.78rem;column-gap:4px}
  .overview-categories:has(>:nth-child(7)) svg{display:none}
  .overview-categories:has(>:nth-child(9)){grid-template-columns:repeat(3,minmax(0,1fr))}
  .desk-record-list{--note-width:clamp(48px,18%,78px);--desk-columns:minmax(0,1fr) [note] var(--note-width) 38px minmax(55px,18%) 13px;--desk-column-gap:4px;--desk-row-edge:4px}
  .desk-record-list:not(:has(.note-key.has-note)){--note-width:36px}
  .desk-record-head>span:first-child{padding-inline-start:11px}
  .desk-record-head>span:nth-child(5){padding-inline-start:4px}
  .desk-record-list .record-kind{display:none}
  .desk-record-row{font-size:.82rem}
  .desk-record.period-entry{font-size:.82rem;min-height:50px}
  .record-title{gap:4px}
  .record-title>span{display:-webkit-box;-webkit-box-orient:vertical;-webkit-line-clamp:2;line-height:1.35;white-space:normal;overflow-wrap:anywhere}
  .record-status{padding:3px 4px;font-size:.7rem}
}
@container work-state (max-width:335px){
  .period-tools{grid-template-columns:auto minmax(0,1fr) auto;column-gap:4px}
  .period-tools h2{font-size:16px;padding-inline-start:5px}
  .period-switch{display:grid;grid-template-columns:repeat(3,minmax(0,1fr))}
  .period-switch button{padding-inline:1px;min-width:0;font-size:12px}
  .period-tools :deep(.rvs-btn){width:36px}
  .overview-categories:has(>:nth-child(7)){grid-template-columns:repeat(3,minmax(0,1fr))}
  .desk-record-list{--desk-columns:minmax(0,1fr) [note] var(--note-width) 37px 56px}
  .desk-record-row>svg,.desk-record-head>span:last-child{display:none}
}
</style>
