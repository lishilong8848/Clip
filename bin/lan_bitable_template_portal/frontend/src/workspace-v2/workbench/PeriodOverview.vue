<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue';
import { affectsScope, BUSINESS_COMMITTED, type BusinessChange } from '../../api/businessChanges';
import { readIdentityVersion } from '../../api/readCache';
import TeamLearningDetail from './TeamLearningDetail.vue';
import { BookOpenCheck, ChevronDown, ChevronRight, ListChecks, Pencil } from 'lucide-vue-next';
import RecordViewSwitch from '../../components/RecordViewSwitch.vue';
import type { Dict } from '../client';
import { todoTimestamp } from '../businessTodos';
import { beijingDate } from '../eventPeriod';
import { readWorkbenchRequest } from './useWorkbenchReads';
import WorkbenchQuestionReview from './WorkbenchQuestionReview.vue';
import type { Role, ScopeOption } from './recipes';
import type { WorkItem } from './sources';
import type { CalendarItem, SealStatus } from './WorkbenchDailyLayout.vue';
import { formatSealTimeRange } from '../noticeSeal';
import { mopOverlapsPeriod, noticeTileLabel, statusTone, taskDeadline, taskIsRunning, taskPeriodRange, taskStart, taskStatus, taskTileKey, taskTilePriority, taskTileStyle, type TaskPeriod } from './taskTiles';

const props=defineProps<{user:Dict;scope:string;scopeLabel:string;scopes:ScopeOption[];role:Role;clock:number;tasks:WorkItem[];
  readBootstrap:(signal:AbortSignal)=>Promise<Dict>;
  plans:WorkItem[];plansRestricted?:boolean;planState?:'loading'|'ok'|'stale'|'down'|'deny';sealStatus?:SealStatus;seals:CalendarItem[];partial:boolean;learningRevision:number;
  inspectionState?:'loading'|'ok'|'stale'|'down'|'deny';action:(item:WorkItem)=>string; todayTask:(item:WorkItem)=>boolean}>();
export type OverviewMetric='today'|'late'|'soon'|'running'|'repairs';
const emit=defineEmits<{task:[item:WorkItem];retry:[];retryInspection:[];metrics:[counts:Record<OverviewMetric,number>]}>();
const period=defineModel<TaskPeriod>('period',{required:true});
const view=ref<'cards'|'table'>('table');
const periods=[{id:'day',label:'今日'},{id:'week',label:'本周'},{id:'month',label:'本月'}] as const;
export type OverviewFilter = OverviewMetric|'all';
const filter=defineModel<OverviewFilter>('filter',{required:true});
const category=ref('');
const pageLimit=ref(8);
const today=computed(()=>beijingDate(props.clock));
const showSummary=computed(()=>!category.value&&(filter.value==='all'||filter.value==='today'));
const canSeeCampus=computed(()=>props.role==='manager'||props.user.category==='manager');
const canSeeBuilding=computed(()=>!['guest','temporary'].includes(props.user.role)&&!!props.scope);
const canSeePersonal=computed(()=>!['guest','temporary'].includes(props.user.role));
const canReadLearning=computed(()=>canSeePersonal.value&&props.user.modules?.includes('learning'));
const canReadPersonalLearning=computed(()=>canReadLearning.value&&props.user.category!=='duty');
const hasPersonalDuty=computed(()=>!!inspectionTask.value||['stale','down'].includes(props.inspectionState||''));
const canReadTeam=computed(()=>canReadLearning.value&&!props.user.impersonation&&
  (['L0','L1'].includes(props.user.level)||canSeeCampus.value||props.role==='supervisor')
  &&/^(?:ALL|CAMPUS|[A-EH])$/.test(props.scope));
const learningIdentity=computed(()=>JSON.stringify([props.user.open_id,props.user.impersonation?.id,props.user.modules,props.scopes]));
const range=computed(()=>taskPeriodRange(period.value,props.clock));
const labels:Partial<Record<WorkItem['kind'],string>>={
  notices:'通告',events:'事件',event_notices:'事件',repair_management:'维修跟进',engineer_mop:'维保单',critical_guard:'重保',
  risk_inspection:'专项排查',water:'水耗',drills:'演练',inspection:'巡检',cabinet:'上下电',learning:'画像学练',accounts:'权限审批',tool_management:'工具自检',tool_external:'工具送检',pre_shift:'班前检查',
};
const label=(item:WorkItem)=>item.kind==='notices'?noticeTileLabel(item):labels[item.kind]||'待办';
const scopeName=(scope:string)=>/^[A-EH]$/.test(scope)?scope+'楼':scope==='110'?'110站':['ALL','CAMPUS'].includes(scope)?'园区':scope;
const dateFormat=new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',month:'numeric',day:'numeric'});
const timeFormat=new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',month:'numeric',day:'numeric',hour:'2-digit',minute:'2-digit',hourCycle:'h23'});
const timeText=(value:number)=>timeFormat.format(value);
const dateOnly=(value?:string|number)=>typeof value==='string'&&/^\d{4}-\d{2}-\d{2}$/.test(value);
const planned=(item:WorkItem)=>item.kind==='notices'&&!item.ongoing;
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
function matchesPeriod(item:WorkItem){
  if(item.kind==='engineer_mop')return mopOverlapsPeriod(item,range.value);
  if(taskIsRunning(item))return true;
  const from=taskStart(item), end=taskDeadline(item);
  if(from!==undefined&&from>=range.value.end)return false;
  if(from!==undefined&&end!==undefined&&end<from)return false;
  if(end!==undefined)return end>=range.value.start&&(from!==undefined||end<range.value.end);
  if(item.kind==='repair_management')return true;
  return from===undefined?!planned(item):from>=range.value.start;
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
const personalKinds=new Set(['learning','signatures','inspection','pre_shift']);
const isPersonal=(row:WorkItem)=>personalKinds.has(row.kind)||[props.user.open_id,props.user.union_id]
  .some(id=>typeof id==='string'&&!!id&&row.actorIds?.includes(id));
const inspectionTask=computed(()=>props.tasks.find(row=>row.kind==='inspection'));
const active=computed(()=>props.tasks.filter(matchesPeriod).sort(sortRows));
const campusFocus=(row:WorkItem)=>highLevel.has(row.kind)&&!isPersonal(row);
const campusRows=computed(()=>active.value.filter(campusFocus));
const buildingRows=computed(()=>active.value.filter(row=>(!canSeePersonal.value||!isPersonal(row))&&(!canSeeCampus.value||!campusFocus(row))));
const personalRows=computed(()=>active.value.filter(row=>isPersonal(row)&&row.kind!=='inspection'
  &&!(row.kind==='learning'&&(props.user.category==='duty'||hasPersonalLearning.value))));
const hasPersonalLearning=computed(()=>Boolean(personal.value?.total));
const hasQuestionReviews=computed(()=>reviewQueue.value.total>0);
const hasTeamSummary=computed(()=>Boolean(team.value?.total||team.value?.checking||team.value?.upcoming||teamError.value));
const cards=computed(()=>[
  ...(canSeeCampus.value?[{id:'campus',title:'园区',rows:campusRows.value}]:[]),
  ...(canSeeBuilding.value?[{id:'building',title:'楼栋',rows:buildingRows.value}]:[]),
  ...(canSeePersonal.value?[{id:'personal',title:'个人',rows:personalRows.value}]:[]),
]);
const sealRows=computed(()=>props.seals.filter(item=>{
  const composite=['ALL','CAMPUS'].includes(props.scope);
  return item.kind==='封网'&&Array.isArray(item.scopes)&&(!item.scopes.length||item.scopes.some(code=>
    composite?props.scopes.some(option=>option.value===code):code===props.scope));
}));
const matchesFilter=(item:WorkItem,value:OverviewFilter)=>{
  switch(value){
    case 'today':return period.value!=='day'||props.todayTask(item);
    case 'repairs':return item.kind==='repair_management';
    case 'late':return urgency(item)===0;
    case 'soon':return urgency(item)===1;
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
const visibleSeals=computed(()=>!category.value||category.value==='seal'?sealRows.value:[]);
const sealCard=computed(()=>canSeeCampus.value?'campus':'building');
const visibleCards=computed(()=>categoryCards.value.map(card=>({...card,
  rows:card.rows.filter(item=>matchesFilter(item,filter.value)),
  teamSummary:showSummary.value&&canReadTeam.value&&card.id===sealCard.value&&hasTeamSummary.value,
})).filter(card=>card.rows.length||card.teamSummary||
  (showSummary.value&&card.id==='personal'&&(hasPersonalLearning.value||hasQuestionReviews.value||hasPersonalDuty.value))));
const businessPriority:Record<string,number>={
  seal:5,repair_management:6,
  pre_shift:7,inspection:8,cabinet:9,engineer_mop:10,water:11,drills:12,
  question:13,learning:14,'my-learning':14,team:15,planned:90,
};
const periodModules=computed(()=>visibleCards.value.flatMap(card=>{
  const groups=new Map<string,WorkItem[]>();
  for(const item of card.rows){
    const kind=planned(item)?'planned':taskTileKey(item);
    if(!groups.has(kind))groups.set(kind,[]);
    groups.get(kind)!.push(item);
  }
  const group=(kind:string,title:string,rows:WorkItem[]=[])=>{
    const notice=kind.startsWith('notices:');
    const [icon,hue]=taskTileStyle(['team','my-learning','question'].includes(kind)?'learning':kind);
    return {key:card.id+'-'+kind,scope:card.id,scopeTitle:card.title,kind,title,rows,notice,icon,hue,
      priority:taskTilePriority[kind]??businessPriority[kind]??(notice?4:20)};
  };
  const modules=[...groups].map(([kind,rows])=>group(kind,kind==='planned'?'未开始通告':label(rows[0]),rows));
  if(card.teamSummary)modules.push(group('team','画像学练情况汇总'));
  if(showSummary.value&&card.id==='personal'){
    if(hasQuestionReviews.value)modules.push(group('question','待处理题目'));
    if(learningEntry.value)modules.push(group('my-learning','我的画像学练'));
    if(hasPersonalDuty.value)modules.push(group('inspection','日常巡检'));
  }
  return modules;
}).sort((a,b)=>a.priority-b.priority));
const workRows=computed(()=>visibleCards.value.flatMap(card=>card.rows).sort(sortRows));
const visibleModules=computed(()=>view.value==='cards'?periodModules.value:periodModules.value.filter(block=>!block.rows.length));
const categories=computed(()=>{
  const entries=new Map<string,{key:string;label:string;count:number;icon:ReturnType<typeof taskTileStyle>[0];hue:number}>();
  if(sealRows.value.length){
    const [icon,hue]=taskTileStyle('seal');
    entries.set('seal',{key:'seal',label:'封网',count:sealRows.value.length,icon,hue});
  }
  for(const item of cards.value.flatMap(card=>card.rows).filter(item=>matchesFilter(item,filter.value))){
    const key=taskTileKey(item),found=entries.get(key);
    if(found){found.count++;continue;}
    const [icon,hue]=taskTileStyle(key);
    entries.set(key,{key,label:item.kind==='tool_external'?'送检':item.kind==='repair_management'?'维修':label(item),count:1,icon,hue});
  }
  return [...entries.values()].sort((a,b)=>Number(b.key==='seal')-Number(a.key==='seal')||(taskTilePriority[a.key]??businessPriority[a.key]??(a.key.startsWith('notices:')?4:20))
    -(taskTilePriority[b.key]??businessPriority[b.key]??(b.key.startsWith('notices:')?4:20)));
});
function tableStatus(item:WorkItem){
  const urgent=urgency(item);
  if(urgent===0)return {text:'逾期',tone:'late'};
  if(urgent===1)return {text:'今日截止',tone:'soon'};
  const status=taskStatus(item)||(planned(item)?'未开始':'待处理');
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
  return rows.slice(0,pageLimit.value).map((row,index)=>{
    const tone=row.status.tone;
    const heading=(tone==='late'||tone==='soon')&&first[tone]===index?counts[tone]:0;
    return {...row,heading};
  });
});
const incomplete=computed(()=>props.partial||['loading','stale','down'].includes(props.planState||''));
const rowScope=(item:WorkItem)=>item.referencedScopes?.length
  ?[...new Set(item.referencedScopes)].sort().map(scopeName).join('、'):scopeName(item.scope);
const rowMeta=(item:WorkItem)=>[rowScope(item),item.urgentEvent,taskStatus(item)].filter(Boolean).join(' · ');
const expanded=ref<Partial<Record<string,boolean>>>({});
const plannedOpen=ref(false);
function selectPeriod(id:TaskPeriod){period.value=id;category.value='';filter.value=id==='day'?'today':'all';}
function selectCategory(key:string){category.value=category.value===key?'':key;}
const outcome=ref<'应完成'|'已完成'|'未完成'>('应完成');
const planDetailsOpen=ref(false);
const outcomeLimit=ref(8);
const outcomes=['应完成','已完成','未完成'] as const;
const duePlans=computed(()=>props.plans.filter(item=>item.dueAt!==undefined&&item.dueAt>=range.value.start&&item.dueAt<range.value.end)
  .sort((a,b)=>a.dueAt!-b.dueAt!||a.title.localeCompare(b.title,'zh-CN')));
const outcomeRows=computed(()=>({'应完成':duePlans.value,'已完成':duePlans.value.filter(item=>item.planOutcome==='已完成'),
  '未完成':duePlans.value.filter(item=>item.planOutcome==='未完成')}));
watch([period,outcome,()=>props.scope],()=>{outcomeLimit.value=8;});
watch([period,filter],()=>{expanded.value={};plannedOpen.value=false;});
watch([period,filter,category],()=>{pageLimit.value=8;});
watch(()=>props.scope,()=>{filter.value=period.value==='day'?'today':'all';category.value='';expanded.value={};plannedOpen.value=false;planDetailsOpen.value=false;});
watch(categories,values=>{if(category.value&&!values.some(entry=>entry.key===category.value))category.value='';});
const issuerScopes=computed(()=>new Set(props.scopes.map(item=>item.value)));
type Count = {done:number;total:number;pending:number;late:number;checking:number;upcoming:number};
const team=ref<Count>(), personal=ref<{done:number;total:number;scope:string;canAnswer:boolean}>();
const learningEntry=computed<WorkItem|undefined>(()=>{
  const progress=personal.value;
  if(!progress?.total)return;
  return {key:'learning:personal',kind:'learning',module:'learning',title:'我的画像学练',
    scope:progress.scope,status:`已答 ${progress.done} / ${progress.total} 题`,time:today.value,
    readOnly:!progress.canAnswer,url:'/learning?'+new URLSearchParams({view:'practice',tab:'today',scope:progress.scope})};
});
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
watch([()=>props.scope,period,today,canReadTeam,canReadPersonalLearning,canSeePersonal,revision,learningIdentity,()=>props.learningRevision],async(_current,_previous,onCleanup)=>{
  const request=new AbortController();
  onCleanup(()=>request.abort());
  team.value=undefined;personal.value=undefined;teamError.value='';
  const from=beijingDate(range.value.start),to=today.value,scope=props.scope,signal=request.signal;
  const read=(path:string,params:Record<string,string>)=>readWorkbenchRequest(path+'?'+new URLSearchParams(params),signal);
  const requests:Promise<unknown>[]=[];
  if(canReadTeam.value)requests.push(read('/api/learning/workbench-summary',{scope:'ALL',from,to}).then(data=>{
    if(signal.aborted)return;
    if(!validTeamScopes(data.scopes))throw new Error('学练汇总楼栋未核验');
    applyTeamSummary(data.summary);
  }).catch(cause=>{if(!signal.aborted)teamError.value=[401,403].includes(cause?.status)?'当前账号无权查看学练汇总':'学练汇总读取失败';}));
  if(canReadPersonalLearning.value&&canSeePersonal.value)requests.push(props.readBootstrap(signal).then(async boot=>{
    if(signal.aborted)return;
    if(!boot.self_person?.id||!issuerScopes.value.has(boot.self_scope)||!['ALL','CAMPUS',boot.self_scope].includes(scope))return;
    if(period.value==='day'&&boot.daily_exemption?.status==='exempt')return;
    const data=await read('/api/learning/profile',{scope:boot.self_scope||'',person_id:boot.self_person.id,from,to});
    if(signal.aborted)return;
    const summary=period.value==='day'?data.today_summary:data.summary;
    const done=count(summary?.task_answered),total=count(summary?.assigned);
    personal.value={done,total,scope:boot.self_scope,canAnswer:boot.can_answer===true&&!props.user.impersonation};
  }));
  await Promise.allSettled(requests);
},{immediate:true});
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
    <div v-if="categories.length" class="overview-categories" role="group" aria-label="事项类别">
      <button v-for="entry in categories" :key="entry.key" type="button" :aria-pressed="category===entry.key"
        :data-category="entry.key" :data-alert="entry.key==='seal'" :style="{'--category-hue':entry.hue}" @click="selectCategory(entry.key)">
        <component :is="entry.icon" :size="17" aria-hidden="true"/><span>{{ entry.label }}</span><b>{{ entry.count }}</b>
      </button>
    </div>
    <article v-if="visibleSeals.length" class="seal-alert" data-alert="true" aria-label="当前封网">
      <h3><component :is="taskTileStyle('seal')[0]" :size="18"/>封网 <small v-if="sealStatus==='stale'">上次核验</small></h3>
      <details v-for="item in visibleSeals" :key="[item.title,item.start,item.end,item.scopes].join('|')">
        <summary class="seal-row"><span class="period-title" :title="item.title">{{ item.title }}</span>
          <small class="seal-state">封网中</small>
          <small class="seal-range">{{ formatSealTimeRange(todoTimestamp(item.start)!, todoTimestamp(item.end)!) }}</small>
        </summary>
        <small class="seal-details">{{ [item.source,...(item.scopes||[]).map(scopeName),...(item.notes||[])].filter(Boolean).join(' · ') || '适用范围 '+scopeLabel }}</small>
      </details>
    </article>
    <p v-if="planState==='down'||planState==='stale'" class="period-muted" role="status">计划通告待更新 <button type="button" @click="$emit('retry')">重试</button></p>
    <p v-else-if="incomplete" class="period-muted" role="status">{{ planState==='loading'?'正在读取计划通告…':'部分数据待更新' }}</p>
    <p v-if="!periodModules.length&&!visibleSeals.length&&!incomplete" class="period-empty" role="status">
      本周期暂无此类事项
    </p>
    <div v-if="view==='table'&&workRows.length" class="desk-record-list" aria-label="工作状态明细">
      <div class="desk-record-head" aria-hidden="true"><span>事项</span><span>类别</span><span>楼栋</span><span>状态</span><span/></div>
      <template v-for="{item,status,heading} in tableRows" :key="item.key">
      <h3 v-if="heading" class="desk-record-heading" :data-tone="status.tone">{{ status.text }} <span>{{ heading }}</span></h3>
      <button type="button" class="period-entry desk-record"
        :data-urgent="needsAttention(item)" :data-tone="status.tone"
        :title="[item.title,rowMeta(item),timing(item)].filter(Boolean).join('\n')"
        :aria-label="[action(item),item.title,label(item),rowScope(item),status.text].filter(Boolean).join(' ')"
        @click="$emit('task',item)">
        <span class="record-title"><i aria-hidden="true"/><span>{{ item.title }}</span></span>
        <span class="record-kind">{{ label(item) }}</span>
        <span class="record-scope" :title="rowScope(item)">{{ rowScope(item) }}</span>
        <span class="record-status" :data-tone="status.tone">{{ status.text }}</span>
        <ChevronRight :size="16" aria-hidden="true"/>
      </button>
      </template>
      <button v-if="pageLimit<workRows.length" type="button" class="record-more" @click="pageLimit+=16">
        显示更多 · 还有 {{ workRows.length-pageLimit }} 项 <ChevronDown :size="14" aria-hidden="true"/>
      </button>
    </div>
    <details v-if="planState&&planState!=='deny'&&!category" class="plan-details" :key="scope"
      :open="planDetailsOpen" @toggle="planDetailsOpen=($event.currentTarget as HTMLDetailsElement).open">
      <summary>通告计划完成明细 <small>按计划截止日 · {{ scopeLabel }}</small></summary>
      <template v-if="planDetailsOpen">
      <p>{{ range.caption }} · {{ planState==='ok'&&!plansRestricted?'本范围已读取的通告计划':'来源未读全，仅显示已取得的计划' }}</p>
      <div class="period-switch" role="group" aria-label="计划完成明细">
        <button v-for="key in outcomes" :key="key" :aria-pressed="key===outcome" @click="outcome=key">{{ key }} <b>{{ outcomeRows[key].length }}</b></button>
      </div>
      <ul v-if="outcomeRows[outcome].length">
        <li v-for="item in outcomeRows[outcome].slice(0,outcomeLimit)" :key="item.key"><strong>{{ item.title }}</strong><span>{{ rowScope(item) }} · {{ timeText(item.dueAt!) }} 截止 · {{ item.planOutcome||'待核对' }}</span></li>
      </ul>
      <p v-else>{{ planState==='ok'&&!plansRestricted?'本周期无此类计划':'尚未取得此类计划' }}</p>
      <button v-if="outcomeRows[outcome].length>outcomeLimit" type="button" class="record-more" @click="outcomeLimit+=16">显示更多计划</button>
      </template>
    </details>
    </div>
    <div v-if="visibleModules.length" class="period-grid" :data-view="view">
      <article v-for="block in visibleModules" :key="block.key" class="period-card workbench-module" :data-card="block.scope"
        :data-module="block.kind" :data-state="block.notice?'ongoing':undefined"
        :style="{'--tile-hue':block.hue}" :aria-label="block.scopeTitle+' · '+block.title">
        <header v-if="block.rows.length" class="card-head">
          <component :is="block.icon" :size="21" aria-hidden="true"/>
          <h3 v-if="block.kind!=='planned'" :title="block.title">{{ block.title }}</h3>
          <button v-else type="button" class="period-fold" data-wb-state="planned" :aria-expanded="plannedOpen" :aria-controls="'period-'+block.key" @click="plannedOpen=!plannedOpen">
            {{ block.title }} <ChevronDown :size="14" aria-hidden="true"/>
          </button>
          <small class="scope-tag">{{ block.scopeTitle }}<template v-if="block.notice"> · <span data-wb-state="running">进行中</span></template></small>
          <span class="row-count">{{ block.rows.length }}</span>
        </header>

        <section v-if="block.rows.length" v-show="block.kind!=='planned'||plannedOpen" :id="'period-'+block.key" class="period-group">
          <ul class="period-entries">
            <li v-for="item in (expanded[block.key]?block.rows:block.rows.slice(0,2))" :key="item.key">
              <button type="button" class="period-entry" :data-urgent="needsAttention(item)" :data-tone="urgency(item)===0?'late':urgency(item)<3?'soon':undefined"
                :aria-label="[needsAttention(item)?'紧急':'',action(item),item.title,taskStatus(item)].filter(Boolean).join(' ')"
                :title="[item.title, rowMeta(item), timing(item)].filter(Boolean).join('\n')" @click="$emit('task',item)">
                <span class="period-title">{{ item.title }}</span>
                <small class="period-meta"><span class="entry-scope">{{ rowScope(item) }}</span>
                  <span class="entry-status" :data-wb-state="statusTone(taskStatus(item))">{{ taskStatus(item) }}</span></small>
                <small v-if="timing(item)" class="period-time">{{ timing(item) }}</small><ChevronRight :size="13" aria-hidden="true"/>
              </button>
            </li>
          </ul>
          <button v-if="block.rows.length>2" type="button" class="period-expand" :aria-expanded="!!expanded[block.key]" @click="expanded[block.key]=!expanded[block.key]">
            {{ expanded[block.key]?'收起':`展开其余 ${block.rows.length-2} 项` }}
          </button>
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
        <div v-else-if="block.kind==='my-learning'&&personal&&learningEntry" class="learning-summary">
          <button type="button" class="learning-open" aria-label="打开画像学练" aria-haspopup="dialog" @click="$emit('task',learningEntry)">
            <BookOpenCheck :size="16" aria-hidden="true"/><span>{{ block.title }}</span><small class="scope-tag" aria-hidden="true">{{ block.scopeTitle }}</small><ChevronRight :size="15" aria-hidden="true"/>
          </button>
          <div class="learning-kpis"><span>已答 <b>{{ personal.done }} / {{ personal.total }}</b> 题</span>
            <span :data-wb-state="personal.total>Number(personal.done)?'planned':'done'">{{ personal.total>Number(personal.done)?'待完成':'已完成' }}</span></div>
          <meter :value="Math.min(personal.done||0,personal.total)" :max="personal.total" aria-label="当班题单进度"/>
        </div>

        <div v-else-if="block.kind==='inspection'" class="personal-duty">
          <button v-if="inspectionTask" type="button" class="personal-duty-row" :data-urgent="needsAttention(inspectionTask)" @click="$emit('task',inspectionTask)">
            <ListChecks :size="16" aria-hidden="true"/><span class="period-title" :title="inspectionTask.title">{{ inspectionTask.title }}</span><small class="scope-tag" aria-hidden="true">个人</small><ChevronRight :size="13" aria-hidden="true"/>
          </button>
          <div v-else-if="inspectionState&&inspectionState!=='deny'" class="personal-duty-row" role="status">
            <ListChecks :size="16" aria-hidden="true"/><span>日常巡检</span>
            <small>{{ inspectionState==='loading'?'读取中…':inspectionState==='ok'?'暂无待巡检':'待核对' }}</small>
            <button v-if="inspectionState==='stale'||inspectionState==='down'" type="button" @click="$emit('retryInspection')">重试</button>
          </div>
        </div>

      </article>
    </div>
    <TeamLearningDetail v-if="teamOpen && canReadTeam" :from="dateStart" :to="today"
      :allowed="issuerScopes" @close="teamOpen=false" @summary="applyTeamSummary" />
  </section>
  <WorkbenchQuestionReview v-if="reviewOpen" :show="reviewOpen" :queue="reviewQueue" @close="reviewOpen=false"
    @refresh="page=>reviewPage=page" @saved="onEditorSaved" />
</template>

<style scoped>
.wb-period{display:grid;gap:8px;min-width:0}
.period-tools,.period-switch,.card-head,.learning-kpis{display:flex;gap:6px;align-items:center;flex-wrap:wrap}
.period-tools h2{margin-inline-end:auto}
.period-switch button,.period-expand,.period-muted button,.learning-summary small button{
  border:1px solid var(--desk-line);background:var(--desk-paper);color:var(--desk-ink);
  border-radius:8px;min-height:34px;padding:4px 10px;cursor:pointer;font:inherit;font-size:.78rem}
.period-switch button:hover,.period-expand:hover,.period-fold:hover{border-color:var(--desk-green)}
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
.seal-row{cursor:pointer}
.seal-details{display:block;padding:2px 8px 8px;overflow-wrap:anywhere}
@media(max-width:600px){.learning-summary .learning-open{min-height:44px}}
.personal-duty{display:grid;gap:4px}
.personal-duty-row{display:grid;grid-template-columns:auto minmax(0,1fr) auto auto;align-items:center;gap:6px;text-align:start;
  min-width:0;min-height:27px;padding:0;border:0;border-radius:6px;background:transparent;color:var(--desk-ink);font:inherit;font-size:var(--cf-font-body)}
button.personal-duty-row{cursor:pointer}
.personal-duty-row :is(svg,small){color:var(--desk-green)}
.personal-duty-row button{color:var(--desk-green)}
.period-entries{display:grid;gap:2px;list-style:none;margin:0;padding:0;min-width:0}
.period-group{display:grid;gap:4px;min-width:0}
.period-entry,.seal-row{width:100%;min-width:0;display:grid;gap:3px 7px;align-items:center;text-align:left;
  border:0;border-radius:6px;background:var(--desk-paper);padding:5px 6px;min-height:32px;color:var(--desk-ink);font:inherit;font-size:var(--cf-font-body)}
.period-entry{grid-template-columns:minmax(0,1fr) auto auto;cursor:pointer}
.period-entry:hover,.period-entry:focus-visible{background:var(--desk-green-wash)}
.period-entry:focus-visible{outline-offset:-2px}
.period-title,.card-head h3,.learning-open span,.period-meta,.period-time{
  min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.period-title{font-weight:400}
.period-meta,.period-time{color:var(--desk-muted)}
.period-meta,.period-time,.seal-state{font-size:var(--cf-font-meta);line-height:1.35}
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
.period-expand{justify-self:end;min-height:27px;padding:2px 6px;border:0;color:var(--v2-blue)}
.seal-row{grid-template-columns:minmax(0,1fr) auto}
.seal-row .seal-state{white-space:nowrap}
.seal-range{grid-column:1/-1;font-size:var(--cf-font-meta);font-variant-numeric:tabular-nums;overflow-wrap:anywhere}
.period-empty{padding:10px 12px;border:1px solid var(--desk-line);border-radius:8px;color:var(--desk-muted);font-size:.8rem}
@container period-card (min-width:400px){
  .period-entry{grid-template-columns:minmax(0,1fr) auto auto auto}
  .period-time{display:block;max-width:10em}
}
@container period-card (min-width:560px){
  .period-grid[data-view=table] .period-entry{grid-template-columns:minmax(0,1fr) minmax(0,.38fr) minmax(0,.3fr) auto}
}
@media(pointer:coarse){.period-tools button,.period-entry,.period-expand,.period-fold,.personal-duty-row{min-height:44px}}
.wb-period{gap:12px}
.period-surface{display:flex;flex-direction:column;min-width:0;padding:clamp(9px,1cqw,16px);border:1px solid var(--desk-line);border-radius:10px;background:var(--desk-paper);container:work-state / inline-size}
.period-tools{display:grid;grid-template-columns:auto minmax(0,1fr) auto auto;gap:10px;padding:0 0 12px}
.period-tools h2{margin:0;padding-inline-start:10px;border-inline-start:3px solid var(--desk-primary);font-size:clamp(18px,1.55cqw,24px);line-height:1.25;white-space:nowrap}
.period-switch{gap:0;padding:0;border:1px solid var(--desk-line);border-radius:8px}
.period-switch button{border:0;border-radius:7px;background:transparent;color:var(--desk-ink)}
.period-switch button[aria-pressed=true]{background:var(--desk-blue-wash);color:var(--desk-blue);box-shadow:inset 0 0 0 1px var(--desk-blue)}
.overview-categories{display:flex;align-items:center;flex-wrap:wrap;gap:0;border-top:1px solid var(--desk-line)}
.overview-categories button{display:inline-flex;align-items:center;gap:6px;min-height:44px;padding:0 12px;border:0;border-radius:0;background:transparent;color:var(--desk-ink);font-size:.875rem;white-space:nowrap}
.overview-categories button[data-alert=true],.seal-alert[data-alert=true]{color:var(--cf-warning,#8a4d11);background:var(--desk-amber-wash,#fff4dc);border:1px solid currentColor;border-inline-start-width:4px}
.overview-categories button[data-category=seal] svg{color:inherit}
.overview-categories button[data-category=seal][aria-pressed=true]{box-shadow:inset 0 -3px currentColor}
.seal-alert{padding:8px 12px;border-radius:8px;min-width:0;border:1px solid var(--desk-line)}
.seal-alert h3{display:flex;align-items:center;gap:6px;margin:0 0 4px}
.seal-alert .seal-row{color:inherit;background:transparent}
.plan-details{border-top:1px solid var(--desk-line);padding:9px 4px 2px;min-width:0}
.plan-details summary{cursor:pointer;font-weight:600}
.plan-details small,.plan-details p,.plan-details li span{color:var(--desk-muted);font-size:.8rem}
.plan-details .period-switch{display:inline-flex}
.plan-details ul{padding:0;list-style:none}
.plan-details li{display:flex;align-items:baseline;justify-content:space-between;flex-wrap:wrap;gap:4px 12px;padding:6px;border-bottom:1px solid var(--desk-line);overflow-wrap:anywhere}
:global([data-v2-theme="dark"]) .seal-alert[data-alert=true],:global([data-v2-theme="dark"]) .overview-categories button[data-alert=true]{color:#ffd58a;background:#392f20}
.overview-categories svg{color:hsl(var(--category-hue) 65% 37%)}
:global([data-v2-theme="dark"]) .overview-categories svg{color:hsl(var(--category-hue) 65% 70%)}
.overview-categories button[aria-pressed=true],.overview-categories button:hover{background:var(--desk-blue-wash);color:var(--desk-blue)}
.overview-categories b{font-variant-numeric:tabular-nums}
.overview-categories{gap:6px;padding:9px 0}
.overview-categories button{min-height:32px;padding-inline:8px;border-radius:6px;background:var(--desk-well);color:var(--desk-muted)}
.desk-record-list{min-width:0}
.desk-record-head,.desk-record.period-entry{display:grid;grid-template-columns:minmax(0,1fr) minmax(56px,12%) minmax(42px,8%) minmax(60px,10%) 16px;gap:8px;align-items:center;padding:0 10px}
.desk-record-head{min-height:31px;border-radius:5px;background:var(--desk-well);font-size:.77rem;color:var(--desk-muted)}
.desk-record-heading{display:flex;align-items:center;gap:8px;margin:0;padding:5px 10px;color:var(--cf-danger,#a24440);background:color-mix(in srgb,currentColor 7%,var(--desk-paper));font-size:.78rem;font-weight:650}
.desk-record-heading::before{content:"";inline-size:3px;block-size:.8em;border-radius:2px;background:currentColor}
.desk-record-heading[data-tone=soon]{color:var(--cf-warning,#916623)}
.desk-record.period-entry{width:100%;min-height:42px;border:0;border-bottom:1px solid var(--desk-line);border-radius:0;background:transparent;box-shadow:none;color:var(--desk-ink);font:inherit;font-size:.875rem;text-align:left}
.desk-record.period-entry:hover,.desk-record.period-entry:focus-visible{background:var(--desk-blue-wash)}
.desk-record.period-entry[data-tone=soon]:hover{background:color-mix(in srgb,var(--cf-warning,#b96b17) 9%,transparent)}
.desk-record.period-entry[data-urgent=true] .record-title{font-weight:650}
.desk-record.period-entry svg,.record-kind,.record-scope{color:var(--desk-muted)}
.record-title{display:flex;gap:9px;align-items:center;min-width:0}
.record-title i{width:7px;height:7px;flex:none;border-radius:50%;background:currentColor;visibility:hidden}
.desk-record[data-urgent=true] .record-title i,.desk-record:is([data-tone=late],[data-tone=soon]) .record-title i{visibility:visible;color:var(--cf-danger,#aa2922)}
.desk-record[data-tone=soon] .record-title i{color:var(--cf-warning,#99591d)}
.record-title>span,.record-kind,.record-scope,.record-status{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;min-width:0}
.record-title>span,.period-entry .period-title{max-inline-size:28em}
.record-status{justify-self:start;max-width:100%;padding:3px 8px;border-radius:6px;background:var(--desk-well);font-size:.78rem}
.record-status[data-tone=late]{color:var(--cf-danger,#a92924);background:color-mix(in srgb,currentColor 12%,transparent)}
.record-status[data-tone=soon]{color:var(--cf-warning,#985517);background:color-mix(in srgb,currentColor 12%,transparent)}
.record-status[data-tone=running]{color:var(--desk-blue);background:var(--desk-blue-wash)}
.record-more{display:flex;align-items:center;gap:4px;min-height:36px;border:0;background:transparent;color:var(--desk-blue);font:inherit;font-size:.78rem;cursor:pointer}
.period-grid[data-view=table]{margin-top:8px}
.period-grid .period-card{border-inline-start:3px solid var(--tile-accent);box-shadow:none}
.period-grid[data-view=table] .period-card[data-module=team]{background:transparent;box-shadow:none;border:1px solid var(--desk-line);border-inline-start:3px solid var(--tile-accent);padding:5px 9px}
.period-grid[data-view=table] .period-card[data-module=team] .learning-open{color:var(--desk-blue)}
.period-grid[data-view=table] .period-card[data-module=team] :is(.learning-kpis,meter){display:none}
@container work-state (max-width:690px){
  .period-tools{grid-template-columns:minmax(0,1fr) auto auto;gap:6px}
  .period-tools :slotted(.work-metrics){grid-row:2;grid-column:1/-1}
}
@container work-state (max-width:520px){
  .overview-categories button{min-height:42px;padding:0 8px;font-size:.78rem}
  .desk-record-head,.desk-record.period-entry{grid-template-columns:minmax(0,1fr) 42px minmax(58px,22%) 13px;gap:5px;padding:0 4px}
  .desk-record-head>:nth-child(2),.desk-record .record-kind{display:none}
  .desk-record.period-entry{font-size:.81rem}
  .desk-record.period-entry{min-height:44px}
  .record-title{gap:4px}
  .record-status{padding:3px 4px;font-size:.7rem}
}
</style>
