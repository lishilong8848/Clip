<script setup lang="ts">
import { useUsageOverlay } from '../../usageNavigation';

import { computed, inject, onActivated, onBeforeUnmount, onDeactivated, onMounted, ref, watch } from 'vue';
import { NModal, NPopover } from 'naive-ui';
import { ArrowRight, Bell, CalendarDays, ChevronLeft, ChevronRight, CircleCheck, Clock3, ShieldCheck, X } from 'lucide-vue-next';
import { todoTimestamp } from '../businessTodos';
import { waitWithSignal } from '../client';
import { isHomeMaintenanceOrder } from '../../scopeHomeUtils';
import { formatSealTimeRange } from '../noticeSeal';
import { readWorkbenchRequest } from './useWorkbenchReads';
import { cachedRead, invalidateReadKey, readCacheGeneration, readIdentityVersion, saveRead } from '../../api/readCache';
import { affectsScope, BUSINESS_COMMITTED, type BusinessChange } from '../../api/businessChanges';
import type { WorkItem } from './sources';
import type { ScopeOption } from './recipes';
import RecordViewSwitch from '../../components/RecordViewSwitch.vue';
import WorkbenchAgendaList from './WorkbenchAgendaList.vue';
import WorkbenchRoster, { type Handover } from './WorkbenchRoster.vue';
import { statusTone, taskDeadline, taskStatus } from './taskTiles';
import './workbench.css';

type AgendaEntry = {key:string; item:WorkItem; type:'plan'|'change'|'due'; label:string; time:string; stamp:number};
type ItineraryEntry = InstanceType<typeof WorkbenchAgendaList>['$props']['entries'][number] & {stamp:number|undefined};
type SealWindow={title:string;start?:string;end?:string};
type SealNote=SealWindow&{text:string;conflict:boolean};
export type CalendarItem=SealWindow&{kind:string;scopes?:string[];notes?:string[];seal_notes?:SealNote[];source_id?:string;source?:string;finished?:boolean};
export type SealStatus='ready'|'stale'|'failed';
type CalendarDay={items:CalendarItem[];staff:{scope:string;shift:string;names:string[]}[]};
type CalendarResponse={month:string;days:Record<string,CalendarDay>;unavailable:string[];roster_dates?:string[];
  handover?:Handover;roster_pending?:boolean;seal_status?:SealStatus;seal_windows?:CalendarItem[]};
type RosterSnapshot={key:string;state:'ready'|'failed';handover?:Handover};
type CalendarWeather={warning_ready:boolean;warning_stale?:boolean;guard_ready?:boolean;
  alerts:{id?:string;title:string;guard_level?:string}[];guard_level?:string;guard_actions:string[];guard_note?:string};
const props = defineProps<{toolbar?:HTMLElement; clock:number; tasks:WorkItem[]; unread:WorkItem[]; guest?:boolean;
  impersonating?:boolean;
  calendarScope?:string; calendarScopes:ScopeOption[]; calendarIdentity?:string; queueNote?:string}>();
const emit = defineEmits<{open:[url:string]; unread:[]; task:[item:WorkItem]}>();

const mobileNavigation=inject('workspace-mobile-navigation',ref(false));
const noticeAnchor=ref<HTMLElement>();
const noticeButton = ref<HTMLButtonElement>();
const noticesOpen = ref(false);
function dismiss() {
  if (noticesOpen.value) { noticeButton.value?.focus(); noticesOpen.value=false; }
}
function escapePanel(event:KeyboardEvent) {
  if(noticesOpen.value){event.stopPropagation();dismiss();}
}
function outside(event:PointerEvent) {
  if (noticesOpen.value && event.target instanceof Node && !noticeAnchor.value?.contains(event.target)) noticesOpen.value=false;
}

const zone = 'Asia/Shanghai';
const dayKey = (stamp:number) => new Date(stamp+8*3600000).toISOString().slice(0,10);
const dayTime = new Intl.DateTimeFormat('zh-CN',{timeZone:zone,hour:'2-digit',minute:'2-digit',hourCycle:'h23'}).format;
const sealClock=ref(props.clock);
const today = computed(()=>dayKey(sealClock.value));

const selected = ref(today.value), month = ref(today.value.slice(0,7));
const monthDate = computed(()=>new Date(month.value+'-01T00:00:00Z'));
watch(today,(_next,previous)=>{
  if(selected.value===previous) goToday();
});
function goToday(){ selected.value=today.value; month.value=today.value.slice(0,7); }
function moveMonth(delta:number) {
  const date=monthDate.value;
  month.value=new Date(Date.UTC(date.getUTCFullYear(),date.getUTCMonth()+delta,1)).toISOString().slice(0,7);
  selected.value=month.value===today.value.slice(0,7)?today.value:month.value+'-01';
}
const monthCells = computed(()=>{
  const begin=monthDate.value, shift=(begin.getUTCDay()+6)%7;
  const length=new Date(Date.UTC(begin.getUTCFullYear(),begin.getUTCMonth()+1,0)).getUTCDate();
  return Array.from({length:Math.ceil((shift+length)/7)*7},(_,i)=>{
    const current=new Date(+begin+(i-shift)*86400000);
    const key=current.toISOString().slice(0,10);
    return {key,number:current.getUTCDate(),inMonth:key.startsWith(month.value)};
  });
});
const monthExpanded=ref(false), agendaExpanded=ref(false);
const autoWeeks=ref(1);
const compactRail=ref(false), guardExpanded=ref(false);
const agendaPreviewLimit=ref(2);
const agendaView=ref<'cards'|'table'>('table');
function agendaTone(kind:string) {
  if (['events','event','event_notices','事件','事件通告'].includes(kind)) return 'event';
  if (kind==='封网') return 'seal';
  if (['inspection','daily_inspection','巡检','日常巡检'].includes(kind)) return 'routine';
  return 'default';
}
const finishedAgendaStatus = /^(完成|已完成|正常完成|结束|已结束|正常结束|延期结束|延迟结束|已归档|已关闭|已闭环|已结案|已解决|审核通过|检修完成|维修完成|排查完成|演练完成|巡检完成|COMPLETED|CLOSED|FINISHED|ENDED|RESOLVED)$/i;
const calendarItemFinished=(item:CalendarItem)=>item.finished??
  (item.source==='智航'&&finishedAgendaStatus.test(item.notes?.[0]?.trim()||''));
const visibleDates=computed(()=>{
  if(monthExpanded.value)return monthCells.value;
  const count=autoWeeks.value*7;
  const week=Math.floor(monthCells.value.findIndex(cell=>cell.key===selected.value)/7)*7;
  const first=Math.max(0,Math.min(week,monthCells.value.length-count));
  return monthCells.value.slice(first,first+count);
});
function moveCalendar(delta:number){
  if(monthExpanded.value){moveMonth(delta);return;}
  const target=Date.parse(selected.value+'T00:00:00Z')+delta*7*86400000;
  selectDay(new Date(target).toISOString().slice(0,10));
}
const byDay = computed(()=>{
  const days = new Map<string,AgendaEntry[]>();
  for (const task of props.tasks) {
    if(isHomeMaintenanceOrder(task)||task.planEvidenceOnly||task.planOutcome==='已完成'||finishedAgendaStatus.test(task.status?.trim()||''))continue;
    const event = task.kind==='events'||task.kind==='event_notices';
    const start = task.kind === 'notices' ? task.noticeWindow?.start || (!task.ongoing ? task.time : '') : task.scheduledAt || (event ? task.time : '');
    const startAt = todoTimestamp(start);
    const dueAt = taskDeadline(task);
    const add = (stamp:number, type:AgendaEntry['type'], label:string, raw?:string) => {
      const day=dayKey(stamp);
      const time=raw && /^\d{4}[-/]\d{1,2}[-/]\d{1,2}$/.test(raw.trim())?'全天':dayTime(stamp);
      const entry={key:task.key+':'+type,item:task,type,label,time,stamp};
      const entries=days.get(day);
      if(entries) entries.push(entry);
      else days.set(day,[entry]);
    };
    if (startAt) add(startAt,task.detail==='变更'?'change':'plan',event?'事件':task.detail ? task.detail+'计划' : '计划开始',typeof start==='string'?start:undefined);
    if (dueAt) add(dueAt,'due','截止',task.noticeWindow?.end);
  }
  for (const entries of days.values()) entries.sort((a,b)=>a.stamp-b.stamp);
  return days;
});
const mergedAgenda=computed(()=>{
  const days=new Map<string,(AgendaEntry&{due?:string})[]>();
  for(const [day,entries] of byDay.value){
    const tasks=new Map<string,AgendaEntry&{due?:string}>();
    for(const entry of entries){
      const other=tasks.get(entry.item.key);
      if(!other)tasks.set(entry.item.key,{...entry});
      else if(entry.type==='due')other.due=entry.time;
      else tasks.set(entry.item.key,{...entry,due:other.time});
    }
    days.set(day,[...tasks.values()].sort((a,b)=>a.stamp-b.stamp));
  }
  return days;
});
const calendarDays=ref<Record<string,CalendarDay>>({});
const deskCalendarItems=(entry?:CalendarDay)=>(entry?.items||[]).filter(item=>!isHomeMaintenanceOrder(item));
const calendarSourceKeys=computed(()=>new Map(Object.entries(calendarDays.value).map(([day,record])=>[
  day,new Set(deskCalendarItems(record).filter(item=>item.source_id).map(item=>'change:'+item.source_id)),
])));
function separateTasks(day:string){
  const represented=calendarSourceKeys.value.get(day);
  return (mergedAgenda.value.get(day)||[]).filter(entry=>!entry.item.sourceKey||!represented?.has(entry.item.sourceKey));
}
const calendarNotice=ref(''), calendarBusy=ref(false);
const calendarRevision=ref(0), calendarFailed=ref(false);
let retrySealRevision=-1;
function retrySeals(){
  if(calendarBusy.value)return;
  retrySealRevision=calendarRevision.value+1;
  calendarRevision.value++;
}
let calendarReadAt=0;
let plannerActive=true;
let calendarDirty=false, rosterDirty=false;
let calendarRequest:AbortController|undefined;
let rosterRequest:AbortController|undefined;
const calendarScope=computed(()=>props.calendarScope||'');
const sealStatus=ref<SealStatus>();
const seals=ref<CalendarItem[]>([]);
const sealBoard=ref<HTMLElement>();
const buildingLabels=computed(()=>new Map(props.calendarScopes.map(option=>[option.value,option.label])));
function sealScopeText(scopes?:string[]){
  return scopes?.length?scopes.map(code=>buildingLabels.value.get(code)||code).join('、'):'全园区';
}
function showSeals(){
  sealBoard.value?.scrollIntoView({block:'nearest'});
  sealBoard.value?.focus({preventScroll:true});
}
const hasSealDetails=(item:CalendarItem)=>Boolean(item.source||item.notes?.length);
const sealIntervals=computed(()=>seals.value.flatMap(item=>{
  const scope=calendarScope.value;
  if(item.kind!=='封网'||!scope||!Array.isArray(item.scopes))return [];
  const visibleScope=['ALL','CAMPUS'].includes(scope)?item.scopes.some(code=>buildingLabels.value.has(code)):item.scopes.includes(scope);
  if(item.scopes.length&&!visibleScope)return [];
  const start=todoTimestamp(item.start),end=todoTimestamp(item.end);
  return start!==undefined&&end!==undefined&&start<end?[{item,start,end}]:[];
}));
const activeSeals=computed(()=>sealIntervals.value
  .filter(({start,end})=>start<=sealClock.value&&sealClock.value<end));
const sealKey=({title,start,end}:SealWindow)=>JSON.stringify([title,start,end]);
const activeSealKeys=computed(()=>new Set(activeSeals.value.map(({item})=>sealKey(item))));
const visibleCalendarItems=(day:string)=>deskCalendarItems(calendarDays.value[day])
  .filter(item=>item.kind!=='封网'||activeSealKeys.value.has(sealKey(item)))
  .filter(item=>item.kind!=='变更'||!calendarItemFinished(item));
let sealTimer:ReturnType<typeof setTimeout>|undefined;
function updateSealClock(){
  clearTimeout(sealTimer);
  const now=sealClock.value=Date.now();
  if(!plannerActive||document.hidden)return;
  let boundary=Infinity;
  for(const {start,end} of sealIntervals.value){
    if(end>now)boundary=Math.min(boundary,start>now?start:end);
  }
  if(Number.isFinite(boundary))sealTimer=setTimeout(updateSealClock,Math.min(boundary-now,2147483647));
}
watch(sealIntervals,updateSealClock);
const pendingAgendaTask=ref<WorkItem>();
watch([selected,calendarScope,()=>props.calendarIdentity],()=>{
  pendingAgendaTask.value=undefined;
  agendaExpanded.value=false;
});
const rosterKey=computed(()=>JSON.stringify([today.value,calendarScope.value,props.calendarIdentity]));
const rosterRevision=ref(0);
const roster=ref<RosterSnapshot>();
const visibleRoster=computed(()=>roster.value?.key===rosterKey.value?roster.value:undefined);
const rosterMessage=computed(()=>{
  if(!calendarScope.value)return '暂无排班';
  if(!visibleRoster.value)return '正在读取排班…';
  return visibleRoster.value.state==='failed'?(visibleRoster.value.handover?'排班待核验':'暂未读到排班'):'暂无排班';
});
const dayCount=(day:string)=>separateTasks(day).length+visibleCalendarItems(day).length;
function scheduleTime(value?:string){
  if(value && /^\d{4}[-/]\d{1,2}[-/]\d{1,2}$/.test(value.trim()))return '全天';
  const stamp=todoTimestamp(value);
  return stamp===undefined?'—':dayTime(stamp);
}
async function readCalendar(month:string,scope:string,signal:AbortSignal,rosterOnly=false,retrySeal=false):Promise<CalendarResponse>{
  const query=new URLSearchParams({month,scope,view:rosterOnly?'roster':'agenda'});
  if(retrySeal)query.set('retry','seal');
  const firstRead=rosterOnly ? !visibleRoster.value : !calendarReadAt;
  const data=await readWorkbenchRequest('/api/personal-calendar?'+query,signal,firstRead||retrySeal);
  if(data.month!==month||!data.days||!Array.isArray(data.unavailable))throw new Error('日程未完整返回');
  return data as CalendarResponse;
}
watch([month,calendarScope,()=>props.calendarIdentity,calendarRevision],async([activeMonth,scope,identity,revision],old,onCleanup)=>{
  const changed=!old||activeMonth!==old[0]||scope!==old[1]||identity!==old[2];
  if(changed){calendarDays.value={};calendarReadAt=0;}
  if(!old || scope!==old[1] || identity!==old[2] || activeMonth.slice(0,4)!==old[0]?.slice(0,4)){sealStatus.value=undefined;seals.value=[];}
  calendarNotice.value='';
  calendarFailed.value=false;
  calendarBusy.value=false;
  if(!scope||props.guest)return;
  if(!plannerActive){calendarDirty=true;return;}
  const cacheKey=identity?JSON.stringify(['desk-calendar',identity,scope,today.value,activeMonth]):'';
  const stamp=readCacheGeneration(cacheKey);
  const prior=changed&&cacheKey?cachedRead(cacheKey)?.data:undefined;
  if(prior){calendarDays.value=prior.days;sealStatus.value=prior.seal_status;seals.value=prior.seal_windows||[];}
  calendarDirty=false;
  const controller=calendarRequest=new AbortController();
  calendarBusy.value=true;
  onCleanup(()=>controller.abort());
  try {
    const retrySeal=revision===retrySealRevision;
    retrySealRevision=-1;
    const data=await readCalendar(activeMonth,scope,controller.signal,false,retrySeal);
    if(controller.signal.aborted)return;
    const other=data.unavailable.filter(label=>label!=='封网');
    const hasPrevious=Object.keys(calendarDays.value).length>0;
    const status=data.seal_status ?? (data.unavailable.includes('封网')?'failed':'ready');
    if(!other.length||!hasPrevious)calendarDays.value=data.days;
    else if(status!=='failed'){
      // A partial response may omit whole days. Retain their verified agenda, replacing only seal windows.
      const priorDays=calendarDays.value;
      const days=new Set([...Object.keys(priorDays),...Object.keys(data.days)]);
      calendarDays.value=Object.fromEntries([...days].map(day=>{
        const entry=data.days[day];
        const previous=priorDays[day]||entry;
        return [day,{...previous,items:[...previous.items.filter(item=>item.kind!=='封网'),
          ...(entry?.items||[]).filter(item=>item.kind==='封网')]}];
      }));
    }
    sealStatus.value=status;
    seals.value=data.seal_windows||[];
    calendarFailed.value=other.length>0;
    calendarNotice.value=calendarFailed.value?other.join('、')+(hasPrevious?'待更新 · 显示上次核验结果':'尚未读全'):'';
    if(cacheKey&&!data.unavailable.length&&status!=='failed'&&status!=='stale')
      saveRead(cacheKey,{days:data.days,seal_status:status,seal_windows:data.seal_windows||[]},stamp);
  } catch (error) {
    if(!controller.signal.aborted){
      const denied=[401,403].includes((error as {status?:number})?.status||0);
      if(denied){invalidateReadKey(cacheKey);calendarDays.value={};sealStatus.value=undefined;seals.value=[];}
      else if(sealStatus.value==='ready')sealStatus.value='stale';
      calendarNotice.value=Object.keys(calendarDays.value).length?'日程待更新 · 显示上次核验结果':'日程暂未读全';
      calendarFailed.value=true;
    }
  } finally {
    if(!controller.signal.aborted){calendarBusy.value=false;calendarReadAt=Date.now();refreshDirty();}
  }
},{immediate:true});
let rosterReadAt=0;
const rosterReading=ref(false);
watch([rosterKey,rosterRevision],async([key],_old,onCleanup)=>{
  const scope=calendarScope.value, date=today.value;
  if(!plannerActive||props.guest||!scope)return;
  rosterDirty=false;
  const controller=rosterRequest=new AbortController();
  const cacheKey=props.calendarIdentity?'desk-roster:'+key:'';
  const stamp=readCacheGeneration(cacheKey);
  const prior=cacheKey&&!visibleRoster.value?cachedRead(cacheKey)?.data.handover as Handover|undefined:undefined;
  if(prior?.current?.end&&(todoTimestamp(prior.current.end)??0)>Date.now())
    roster.value={key,state:'ready',handover:prior};
  rosterReading.value=true;
  onCleanup(()=>{controller.abort();rosterReading.value=false;});
  try {
    for(let attempt=0;attempt<2;attempt++){
      const data=await readCalendar(date.slice(0,7),scope,controller.signal,true);
      if(controller.signal.aborted)return;
      const handover=data.handover;
      if(cacheKey&&!data.roster_pending&&!data.unavailable.length&&handover?.current?.verified&&handover.incoming?.verified)
        saveRead(cacheKey,{handover},stamp);
      for(const side of ['current','incoming'] as const){
        const incoming=handover?.[side], previous=visibleRoster.value?.handover?.[side];
        if(handover&&incoming&&!incoming.verified&&previous?.verified&&incoming.date===previous.date&&incoming.shift===previous.shift)
          handover[side]=previous;
      }
      if(handover && (handover.current?.verified||handover.incoming?.verified)) roster.value={key,state:'ready',handover};
      if(!data.roster_pending||attempt===1){
        if(visibleRoster.value?.state!=='ready')roster.value={key,state:'failed',handover};
        break;
      }
      await waitWithSignal(1500,controller.signal);
    }
  } catch(error){
    if(!controller.signal.aborted){
      const denied=[401,403].includes((error as {status?:number})?.status||0);
      if(denied)invalidateReadKey(cacheKey);
      if(denied||visibleRoster.value?.state!=='ready')roster.value={key,state:'failed'};
    }
  } finally {
    if(!controller.signal.aborted){rosterReading.value=false;rosterReadAt=Date.now();refreshDirty();}
  }
},{immediate:true});
watch(()=>props.clock,()=>{
  updateSealClock();
  if(!plannerActive||props.guest||document.hidden)return;
  if(calendarScope.value&&!calendarBusy.value&&
    (calendarFailed.value||sealStatus.value==='stale'||sealStatus.value==='failed')&&Date.now()-calendarReadAt>=30000)
    calendarRevision.value++;
  const shiftEnd=todoTimestamp(visibleRoster.value?.handover?.current?.end);
  if(!rosterReading.value&&(Date.now()-rosterReadAt>(visibleRoster.value?.state==='ready'?120000:45000)
    ||shiftEnd!==undefined&&rosterReadAt<shiftEnd&&props.clock>=shiftEnd))
    rosterRevision.value++;
});
const calendarWeather=ref<CalendarWeather>();
const guardFailed=ref(false);
const calendarWeatherBusy=ref(false);
let calendarWeatherRequest:AbortController|undefined;
let calendarWeatherAt=0;
async function loadCalendarWeather(force=false){
  if(!plannerActive||props.guest||calendarWeatherBusy.value||!force&&Date.now()-calendarWeatherAt<60000)return;
  calendarWeatherBusy.value=true;
  const request=calendarWeatherRequest=new AbortController();
  try{
    const data=await readWorkbenchRequest('/api/personal-calendar/weather'+(force?'?retry=1':''),request.signal,force) as CalendarWeather & {guard_read_failed?:boolean};
    if(!request.signal.aborted){
      const previous=calendarWeather.value;
      calendarWeather.value=data.guard_read_failed&&previous
        ? {...data,guard_level:previous.guard_level,guard_actions:previous.guard_actions}
        : data;
      guardFailed.value=data.guard_read_failed===true;
    }
  } catch(error) {
    if(!request.signal.aborted){
      if([401,403].includes((error as {status?:number})?.status||0))calendarWeather.value=undefined;
      guardFailed.value=true;
    }
  } finally {
    if(calendarWeatherRequest===request){
      calendarWeatherRequest=undefined;
      calendarWeatherBusy.value=false;
      if(!request.signal.aborted)calendarWeatherAt=Date.now();
    }
  }
}
watch(()=>props.calendarIdentity,()=>{
  guardExpanded.value=false;
  calendarWeatherRequest?.abort();
  calendarWeather.value=undefined;
  calendarWeatherAt=0;
  calendarWeatherBusy.value=false;
  guardFailed.value=false;
  void loadCalendarWeather();
});
watch(()=>props.clock,()=>{if(!document.hidden)void loadCalendarWeather();});
function refreshDirty(){
  if(!plannerActive||document.hidden||props.guest||!calendarScope.value)return;
  if(calendarDirty&&!calendarBusy.value)calendarRevision.value++;
  if(rosterDirty&&!rosterReading.value)rosterRevision.value++;
}
function plannerVisibilityChanged(){
  updateSealClock();
  refreshDirty();
}
function businessChanged(){
  calendarDirty=rosterDirty=true;
  refreshDirty();
}
function calendarCommitted(event:Event){
  const change=(event as CustomEvent<BusinessChange>).detail;
  if(change.identity!==readIdentityVersion() || !affectsScope(change.scopes,calendarScope.value) ||
      !change.sources.some(id=>['notices','notice_plans','event_notices','drills'].includes(id)))return;
  calendarRequest?.abort();
  calendarBusy.value=false;
  calendarDirty=true;
  refreshDirty();
}
onMounted(()=>{
  document.addEventListener('pointerdown',outside);
  document.addEventListener('visibilitychange',plannerVisibilityChanged);
  window.addEventListener('clipflow-business-changed',businessChanged);
  window.addEventListener(BUSINESS_COMMITTED,calendarCommitted);
  if(!props.guest)void loadCalendarWeather();
});
function pausePlanner() {
  plannerActive=false;
  clearTimeout(sealTimer);
  calendarDirty ||= calendarBusy.value;
  rosterDirty ||= rosterReading.value;
  calendarRequest?.abort();
  rosterRequest?.abort();
  calendarWeatherRequest?.abort();
  calendarBusy.value=rosterReading.value=calendarWeatherBusy.value=false;
}
onActivated(()=>{
  if(plannerActive)return;
  plannerActive=true;
  updateSealClock();
  const now=Date.now();
  calendarDirty ||= now-calendarReadAt>=60_000;
  rosterDirty ||= !visibleRoster.value||now-rosterReadAt>=120_000;
  refreshDirty();
  void loadCalendarWeather();
});
onDeactivated(()=>{pausePlanner();noticesOpen.value=false;pendingAgendaTask.value=undefined;agendaExpanded.value=false;guardExpanded.value=false;});
onBeforeUnmount(()=>{
  pausePlanner();
  document.removeEventListener('pointerdown',outside);
  document.removeEventListener('visibilitychange',plannerVisibilityChanged);
  window.removeEventListener('clipflow-business-changed',businessChanged);
  window.removeEventListener(BUSINESS_COMMITTED,calendarCommitted);
});


const agendaPanel=ref<HTMLElement>();
const overviewBody=ref<HTMLElement>(),rosterModule=ref<HTMLElement>();
let layoutObserver:ResizeObserver|undefined, layoutFrame=0;
onMounted(()=>{
  const rail=agendaPanel.value,overview=overviewBody.value,roster=rosterModule.value;
  if(!rail||!overview||!roster)return;
  const grid=rail.parentElement!;
  const planner=rail.querySelector<HTMLElement>('.planner-module')!;
  const calendar=planner.querySelector<HTMLElement>('.planner-head')!;
  const guard=rail.querySelector<HTMLElement>('.weather-guard')!;
  const rosterContent=roster.firstElementChild!;
  // Read geometry after layout, and only schedule a write when the rail changes.
  const apply=(weeks:number,compact:boolean,limit:number)=>{
    if(weeks===autoWeeks.value&&compact===compactRail.value&&limit===agendaPreviewLimit.value)return;
    layoutFrame=requestAnimationFrame(()=>{
      autoWeeks.value=weeks;compactRail.value=compact;agendaPreviewLimit.value=limit;
    });
  };
  layoutObserver=new ResizeObserver(()=>{
    cancelAnimationFrame(layoutFrame);
    if(!getComputedStyle(grid).gridTemplateAreas.includes('supplement agenda')){
      apply(1,false,2);return;
    }
    const cells=planner.querySelectorAll<HTMLElement>('.day-cell');
    if(!cells.length)return;
    const first=cells[0]!.getBoundingClientRect(),last=cells[cells.length-1]!.getBoundingClientRect();
    const step=first.height+parseFloat(getComputedStyle(cells[0]!.parentElement!).rowGap);
    if(!step)return;
    const available=document.documentElement.clientHeight - (rail.getBoundingClientRect().top+window.scrollY) - 24;
    // Subtract the rows currently on screen. The one-week baseline is the same
    // before and after switching weeks and never includes a stretched grid track.
    const extra=last.top-first.top;
    const railGap=parseFloat(getComputedStyle(rail).rowGap)||0;
    const rosterStyle=getComputedStyle(roster);
    const natural=rosterContent.getBoundingClientRect().height+parseFloat(rosterStyle.paddingTop)
      +parseFloat(rosterStyle.paddingBottom)+parseFloat(rosterStyle.borderTopWidth)+parseFloat(rosterStyle.borderBottomWidth);
    const plannerHeight=planner.getBoundingClientRect().height,guardHeight=guard.getBoundingClientRect().height;
    // Reserve space for the whole roster using a one-week baseline unaffected by preview expansion.
    const compact=available-natural < calendar.getBoundingClientRect().height-extra+4*step+2*railGap;
    const agendaRows=[...planner.querySelectorAll<HTMLElement>('.timeline[data-compact=true] > li')];
    const additionalAgendaHeight=agendaRows.slice(2).reduce((sum,row)=>sum+row.getBoundingClientRect().height,0);
    const base=plannerHeight-additionalAgendaHeight+guardHeight+2*railGap-extra+natural;
    const budget=available-base;
    const weeks=compact?1:Math.max(1,Math.min(3,1+Math.floor((budget+0.5)/step)));
    const calendarExtra=monthExpanded.value?extra:(weeks-1)*step;
    apply(weeks,compact,compact?1:Math.max(2,Math.min(6,2+Math.floor((budget-calendarExtra+0.5)/36))));
  });
  for(const el of [document.documentElement,grid,overview,planner,guard,rosterContent])layoutObserver.observe(el);
});
onBeforeUnmount(()=>{layoutObserver?.disconnect();cancelAnimationFrame(layoutFrame);});
function showAgenda(){
  agendaPanel.value?.scrollIntoView({block:'start'});
  agendaPanel.value?.focus({preventScroll:true});
}
function selectDay(key:string){
  selected.value=key;
  month.value=key.slice(0,7);
}
function showUnreadQueue(){
  noticesOpen.value=false;
  emit('unread');
}
function openNotification(item:WorkItem){
  dismiss();
  emit('task',item);
}
function itineraryFor(day:string){
  const isToday=day===today.value;
  const records=visibleCalendarItems(day).map<ItineraryEntry>((record,index)=>{
    const task=record.source_id?props.tasks.find(row=>row.sourceKey==='change:'+record.source_id):undefined;
    const related=task && mergedAgenda.value.get(day)?.find(entry=>entry.item.key===task.key);
    const due=related?.type==='due'?related.time:related?.due;
    const stamp=todoTimestamp(record.start), end=todoTimestamp(record.end);
    const range=record.kind==='封网'&&stamp!==undefined&&end!==undefined&&end>stamp?formatSealTimeRange(stamp,end):undefined;
    let label=record.kind==='今日截止'?'截止':record.kind;
    let notes=record.notes||[];
    if(record.seal_notes?.length){
      const sealTexts=new Set(record.seal_notes.map(note=>note.text));
      const activeNotes=record.seal_notes.filter(note=>activeSealKeys.value.has(sealKey(note)));
      notes=[...new Set([...activeNotes.map(note=>note.text),...notes.filter(note=>!sealTexts.has(note))])];
      label=activeNotes.some(note=>note.conflict)?'冲突':notes.length?'提醒':'变更';
    }
    const finished=calendarItemFinished(record);
    return {key:'schedule:'+index,stamp,time:scheduleTime(record.start),range,label,title:record.title,finished,
      tone:agendaTone(record.kind),dueToday:!finished&&isToday&&(due!==undefined||['截止','今日截止'].includes(record.kind)),
      meta:[record.source,...(record.scopes||[]),...notes,due?'截止 '+due:''].filter(Boolean).join(' · '),task};
  });
  const entries=separateTasks(day).map<ItineraryEntry>(entry=>({key:entry.key,stamp:entry.stamp,time:entry.time,label:entry.label,title:entry.item.title,
    tone:agendaTone(entry.item.kind),dueToday:isToday&&(entry.type==='due'||entry.due!==undefined),
    meta:[entry.item.scope,entry.due?'截止 '+entry.due:''].filter(Boolean).join(' · '),task:entry.item,finished:false}));
  return [...records,...entries].sort((a,b)=>Number(a.finished)-Number(b.finished)||(a.stamp??Infinity)-(b.stamp??Infinity));
}
const itinerary=computed(()=>itineraryFor(selected.value));
const compactItinerary=computed(()=>itinerary.value.filter(entry=>entry.tone!=='seal'));
function openAgendaTask(item:WorkItem) {
  pendingAgendaTask.value=item;
  agendaExpanded.value=false;
}
function afterAgendaClose() {
  const item=pendingAgendaTask.value;
  pendingAgendaTask.value=undefined;
  if(item)emit('task',item);
}

useUsageOverlay('portal/home','portal/agenda', () => agendaExpanded.value);
</script>

<template>
  <div class="daily-desk">
    <h1 v-if="!guest" class="wb-sr-only" data-v2-page-title>个人工作台</h1>
    <Teleport v-if="toolbar && !guest" :to="toolbar">
      <slot name="scope" />
      <button v-if="mobileNavigation" type="button" class="tool-key" aria-label="跳到日历" title="日历" @click="showAgenda">
        <CalendarDays :size="16" aria-hidden="true" />
      </button>
      <div ref="noticeAnchor" class="desk-anchor" @keydown.esc="escapePanel">
        <button ref="noticeButton" type="button" class="tool-key"
          :aria-label="'消息通知，'+(!unread.length && queueNote?queueNote:unread.length+' 项未读')" :aria-expanded="noticesOpen" @click="noticesOpen=!noticesOpen">
          <Bell :size="18" aria-hidden="true" /><span v-if="unread.length" class="notice-count" aria-hidden="true">{{ unread.length>99?'99+':unread.length }}</span>
        </button>
        <section v-if="noticesOpen" class="workbench-notifications" aria-label="未读消息">
          <div class="line-head">
            <h3>未读</h3><div class="notification-actions">
              <button v-if="unread.length" class="icon-key" aria-label="打开未读清单" title="打开未读清单" @click="showUnreadQueue"><ArrowRight :size="16" aria-hidden="true" /></button>
              <button class="icon-key" aria-label="关闭消息" @click="dismiss"><X :size="15" aria-hidden="true" /></button>
            </div>
          </div>
          <button v-for="item in unread.slice(0,5)" :key="item.key" class="notice-row" @click="openNotification(item)">
            <strong>{{ item.title }}</strong><span v-if="item.scope||taskStatus(item)">{{ item.scope }}<template v-if="item.scope&&taskStatus(item)"> · </template><span :data-wb-state="statusTone(taskStatus(item))">{{ taskStatus(item) }}</span></span>
          </button>
          <p v-if="!unread.length">{{ queueNote || '暂无未读' }}</p>
        </section>
      </div>
    </Teleport>

    <div :class="{'working-grid':!guest,'overview-first':!guest&&$slots.overview}">
      <div v-if="$slots.overview" ref="overviewBody" class="desk-overview"><slot name="overview" :seal-count="activeSeals.length" :show-seals="showSeals" /></div>
      <aside v-if="!guest" ref="agendaPanel" class="day-planner" :class="{'compact-rail':compactRail}" tabindex="-1" aria-label="我的日程">
        <div class="planner-module rail-module">
        <header class="planner-head">
          <div class="month-tools"><h3>{{ monthExpanded?'月日历':'周日历' }}</h3><button class="month-mode" :aria-expanded="monthExpanded" :aria-label="monthExpanded?'收起月历':'展开月历'" @click="monthExpanded=!monthExpanded">{{ month.slice(0,4) }}年{{ Number(month.slice(5)) }}月 <span>{{ monthExpanded?'▴':'▾' }}</span></button><div>
            <button class="icon-key" :aria-label="monthExpanded?'上个月':'上一周'" @click="moveCalendar(-1)"><ChevronLeft :size="16" /></button><button class="today-key" @click="goToday">今天</button><button class="icon-key" :aria-label="monthExpanded?'下个月':'下一周'" @click="moveCalendar(1)"><ChevronRight :size="16" /></button>
          </div></div>
          <div class="month-grid">
            <span v-for="weekday in ['一','二','三','四','五','六','日']" :key="weekday" class="weekday">{{ weekday }}</span>
            <NPopover v-for="cell in visibleDates" :key="cell.key" :disabled="!dayCount(cell.key)" trigger="hover" placement="top"
              keep-alive-on-hover :duration="240">
              <template #trigger><button class="day-cell" :class="{adjacent:!cell.inMonth,current:cell.key===today}" :aria-pressed="cell.key===selected"
                :aria-current="cell.key===today?'date':undefined" :aria-label="cell.key+'，已载入 '+dayCount(cell.key)+' 项日程'" @click="selectDay(cell.key)">
                {{ cell.number }}<i v-if="dayCount(cell.key)" aria-hidden="true" />
              </button></template>
              <section class="day-preview" :aria-label="cell.key+' 日程预览'"><strong>{{ cell.key }} 日程预览</strong>
                <p v-for="entry in itineraryFor(cell.key)" :key="entry.key" class="wb-agenda-entry" :data-tone="entry.tone"
                  :data-finished="entry.finished||undefined" :data-due-today="entry.dueToday||undefined"><b>{{ entry.title }}</b>
                  <small>{{ entry.range||entry.time }}<template v-if="!entry.dueToday||entry.label!=='截止'"> · {{ entry.label }}</template>
                    <span v-if="entry.dueToday" class="wb-agenda-deadline">今日截止</span>{{ entry.finished?' · 已完成':'' }}</small></p>
              </section>
            </NPopover>
          </div>
        </header>
        <section v-if="activeSeals.length" id="workbench-active-seals" ref="sealBoard" class="active-seal-board wb-agenda-entry"
          data-tone="seal" tabindex="-1" aria-label="当前封网">
          <header>
            <h3><ShieldCheck :size="15" aria-hidden="true"/>当前封网 <span class="active-seal-count">{{ activeSeals.length }}</span></h3>
            <button v-if="sealStatus==='stale'" type="button" class="text-key" :disabled="calendarBusy" @click="retrySeals">
              {{ calendarBusy?'核验中…':'核验最新封网' }}
            </button>
          </header>
          <small v-if="sealStatus==='stale'" class="active-seal-stale" role="status">上次核验结果</small>
          <ul class="active-seal-list" :tabindex="activeSeals.length>2?0:undefined">
            <li v-for="{item,start,end} in activeSeals" :key="[sealKey(item),item.scopes].join('|')">
              <component :is="hasSealDetails(item)?'details':'div'">
                <component :is="hasSealDetails(item)?'summary':'div'" class="seal-row">
                  <strong>{{ item.title }}</strong><ChevronRight v-if="hasSealDetails(item)" :size="14" aria-hidden="true"/>
                  <span class="seal-meta"><span class="seal-scope">{{ sealScopeText(item.scopes) }}</span>
                    <span class="seal-range"><Clock3 :size="12" aria-hidden="true"/>{{ formatSealTimeRange(start,end) }}</span>
                  </span>
                </component>
                <div v-if="hasSealDetails(item)" class="seal-details">
                  <small v-if="item.source">{{ item.source }}</small><p v-for="(note,index) in item.notes" :key="index">{{ note }}</p>
                </div>
              </component>
            </li>
          </ul>
        </section>
        <section class="itinerary" aria-label="所选日期日程">
          <div class="line-head"><h3>{{ Number(selected.slice(5,7)) }}月{{ Number(selected.slice(-2)) }}日 日程</h3>
            <button v-if="compactRail?compactItinerary.length:compactItinerary.length>agendaPreviewLimit" class="text-key" aria-haspopup="dialog" @click="agendaExpanded=true">查看全部 {{ itinerary.length }} 项 <ChevronRight :size="14" aria-hidden="true"/></button>
          </div>
          <WorkbenchAgendaList v-if="compactItinerary.length" :entries="compactItinerary.slice(0,agendaPreviewLimit)" view="table" compact @task="emit('task',$event)" />
          <p v-else-if="!calendarNotice" class="muted">{{ calendarBusy?'读取中…':calendarFailed?'日程读取失败':!calendarScope?'暂无授权日程':itinerary.length?'当日无其他安排':queueNote?'暂无已读取日程':'当日无安排' }}</p>
          <NModal v-model:show="agendaExpanded" preset="card" class="wb-agenda-dialog" style="width:min(92vw,560px)" :title="selected+' 日程'"
            aria-label="当天全部日程" transform-origin="center" @after-leave="afterAgendaClose">
            <RecordViewSwitch v-if="itinerary.length" v-model="agendaView"/>
            <div class="agenda-scroll"><WorkbenchAgendaList :entries="itinerary" :view="agendaView" @task="openAgendaTask" /></div>
          </NModal>
          <div v-if="calendarNotice" class="retry-note" role="status">{{ calendarNotice }} <button class="text-key" @click="calendarRevision++">重试日程</button></div>
        </section>
        </div>
        <section class="weather-guard rail-module" aria-label="天气预警与戒备" data-v2-inline-feedback>
          <div class="line-head"><h3><ShieldCheck :size="16" aria-hidden="true" /> 今日预警与戒备</h3>
            <div class="guard-tools">
              <button v-if="guardFailed||calendarWeather&&(!calendarWeather.warning_ready||calendarWeather.warning_stale)" class="text-key" :disabled="calendarWeatherBusy" @click="loadCalendarWeather(true)">{{ calendarWeatherBusy?'核验中…':'重试' }}</button>
              <button v-if="compactRail&&(calendarWeather?.alerts?.length||calendarWeather?.guard_actions?.length||calendarWeather?.guard_note)"
                type="button" class="text-key" :aria-expanded="guardExpanded" @click="guardExpanded=!guardExpanded">{{ guardExpanded?'收起详情':'查看详情' }}</button>
            </div>
          </div>
          <div class="guard-summary" role="status">
            <CircleCheck v-if="calendarWeather?.warning_ready&&!calendarWeather.warning_stale&&!calendarWeather.alerts?.length&&!calendarWeather.guard_level&&!guardFailed" class="guard-clear" :size="17" aria-hidden="true"/>
            <span v-if="!calendarWeather && calendarWeatherBusy">读取中…</span>
            <span v-else-if="!calendarWeather?.warning_ready && !calendarWeather?.guard_level && !guardFailed">待更新</span>
            <template v-else>
              <span v-if="!calendarWeather?.warning_ready || calendarWeather.warning_stale && !calendarWeather.alerts.length">预警待更新</span>
              <span v-else-if="!calendarWeather.alerts?.length">无天气预警</span>
              <span v-else-if="calendarWeather.warning_stale">上次读取的预警</span>
              <span v-else-if="compactRail&&!guardExpanded">{{ calendarWeather.alerts.length }} 条天气预警</span>
              <b v-if="calendarWeather?.guard_level">戒备等级 {{ calendarWeather.guard_level }}</b>
              <span v-else-if="!guardFailed">{{ (calendarWeather?.guard_ready ?? calendarWeather?.warning_ready)?'当前无戒备':'戒备待更新' }}</span>
              <span v-if="guardFailed">{{ calendarWeather?.guard_level?'戒备显示上次识别':'戒备暂未读到' }}</span>
            </template>
          </div>
          <template v-if="!compactRail||guardExpanded">
            <div v-for="alert in calendarWeather?.alerts" :key="alert.id || alert.title" class="warning"><b>{{ alert.title }}</b><span v-if="alert.guard_level">{{ alert.guard_level }}</span></div>
            <ul v-if="calendarWeather?.guard_actions?.length"><li v-for="action in calendarWeather.guard_actions" :key="action">{{ action }}</li></ul><p v-if="calendarWeather?.guard_note">{{ calendarWeather.guard_note }}</p>
          </template>
        </section>
        <div ref="rosterModule" class="rail-module roster-module">
          <WorkbenchRoster :handover="visibleRoster?.handover" :message="rosterMessage"
            :can-retry="visibleRoster?.state==='failed'&&!rosterReading" :impersonating="impersonating" @retry="rosterRevision++" />
        </div>
      </aside>
      <div class="desk-content"><slot /></div>
      <div v-if="!guest&&$slots.shortcuts" class="desk-shortcuts">
        <slot v-if="!guest" name="shortcuts" />
      </div>
    </div>
  </div>
</template>

<style scoped>
.daily-desk {
  --desk-paper:var(--soft-face,#f4f7f7); --desk-well:var(--soft-field,#edf2f3);
  --desk-ink:var(--v2-ink,#20373b); --desk-muted:var(--v2-muted); --desk-line:var(--soft-edge);
  --desk-green:var(--v2-palette-accent-text); --desk-green-wash:var(--v2-palette-selection);
  --desk-blue:var(--workbench-accent-text); --desk-blue-wash:var(--workbench-selection);
  --desk-primary:var(--workbench-accent); --desk-shadow:var(--soft-key);
  display:grid; gap:14px; width:100%; min-width:0; container:daily-desk / inline-size; color:var(--desk-ink);
  font-family:var(--cf-font-family,system-ui,sans-serif);line-height:1.45;
}
.daily-desk *, .daily-desk *::after { box-sizing:border-box }
.daily-desk :is(h1,h2,h3,p,ul,ol) { margin:0 }
.daily-desk h2 { font-size:18px }
.daily-desk h3 { font-size:14px }
.daily-desk :is(button,select,input) { font:inherit }
.daily-desk :where(button:not(.n-button),select,input) { color:inherit }
.daily-desk button { cursor:pointer }
.daily-desk button:disabled { cursor:wait; opacity:.65 }
.daily-desk :is(button,select,input):focus-visible,.day-planner:focus-visible { outline:2px solid var(--v2-blue,#24799f); outline-offset:2px }
.line-head,.month-tools,.month-tools>div,.notification-actions,.weather-guard h3 { display:flex; align-items:center; gap:8px }
.line-head,.month-tools { justify-content:space-between }
.text-key { border:0; padding:0; background:transparent; color:var(--desk-green); font-weight:650 }
.day-planner select,.today-key { background:var(--desk-paper); border:1px solid var(--desk-line); border-radius:10px }
.tool-key,.text-key,.icon-key { display:inline-flex; align-items:center; justify-content:center; gap:5px }
.desk-anchor { position:relative }
.tool-key,.desk-anchor .tool-key { position:relative;width:36px;height:36px;padding:0;border:1px solid var(--soft-edge);border-radius:8px;background:var(--soft-face);color:var(--v2-ink);cursor:pointer }
.tool-key:hover,.desk-anchor .tool-key[aria-expanded=true] { background:var(--v2-palette-selection);color:var(--v2-palette-accent-text) }
.tool-key:focus-visible,.workbench-notifications button:focus-visible { outline:2px solid var(--v2-blue);outline-offset:2px }
.icon-key { background:transparent; border:1px solid transparent; width:32px; height:32px; border-radius:8px }
.notice-count { position:absolute; right:0; top:0; min-width:16px; padding:1px 3px; border-radius:999px; background:var(--v2-palette-accent); color:var(--v2-palette-on-accent); font-size:10px; line-height:1.35; font-weight:700; text-align:center }
.notification-actions { gap:3px }
.workbench-notifications { position:absolute;z-index:25;top:calc(100% + 6px);right:0;display:grid;gap:4px;box-sizing:border-box;width:min(310px,calc(100vw - 20px));padding:10px;border:1px solid var(--soft-edge);border-radius:12px;background:var(--soft-face);color:var(--v2-ink);box-shadow:0 12px 30px #122e3a2b;overflow:auto;max-height:60vh;font-size:13px }
.workbench-notifications :is(h3,p) { margin:0 }
.workbench-notifications .notice-row { display:grid;gap:2px;background:transparent;border:0;border-radius:8px;padding:9px;text-align:left;font:inherit;color:inherit;cursor:pointer }
.notice-row:hover,.icon-key:hover { background:var(--v2-palette-selection)!important }
.notice-row > span,.workbench-notifications p,.muted,.itinerary h3 small { color:var(--v2-muted); font-size:12px; font-weight:normal }
:global(.mobile-workbench-nav .desk-anchor) { position:static }
:global(.mobile-workbench-nav .workbench-notifications) { right:10px;top:100% }
@media(pointer:coarse){.tool-key,.desk-anchor .tool-key,.workbench-notifications .icon-key{width:44px;height:44px}}
.month-mode { display:inline-flex;align-items:center;gap:4px;border:0;background:transparent;padding:4px 0;color:var(--desk-ink);font-weight:650!important }
.month-mode span { color:var(--desk-blue);font-size:11px }
.working-grid { display:grid;align-items:start;gap:12px;min-width:0;grid-template-columns:minmax(0,1fr);grid-template-areas:"tasks" "agenda" "supplement" "shortcuts" }
.desk-content { grid-area:tasks;min-width:0 }
.desk-shortcuts { grid-area:shortcuts;min-width:0 }
.day-planner { grid-area:agenda;display:grid;align-items:start;gap:9px;min-width:0;scroll-margin-top:72px }
.rail-module { min-width:0;padding:11px 13px;border:1px solid var(--desk-line);border-radius:15px;background:var(--desk-paper);box-shadow:var(--desk-shadow) }
.day-planner .roster-module { padding:0 }
.planner-module { background:linear-gradient(155deg,color-mix(in srgb,var(--desk-blue-wash) 55%,var(--desk-paper)),var(--desk-paper) 58%) }
.weather-guard h3 { font-size:14px;font-weight:680 }
.itinerary { margin-top:8px;padding-top:8px;border-top:1px solid var(--desk-line) }
.guard-summary { display:flex;align-items:center;flex-wrap:wrap;gap:3px 7px;color:var(--desk-muted) }
.guard-summary b { color:var(--desk-green) }
.month-tools select { min-width:0; max-width:102px; padding:3px 5px; font-size:12px }
.month-tools { flex-wrap:wrap; gap:3px 5px; font-size:13px }
.month-tools>div { gap:2px; margin-inline-start:auto }
.month-tools .icon-key { width:26px }
.today-key { min-height:30px; padding:3px 8px; font-size:12px;border-radius:7px }
.month-grid { display:grid; grid-template-columns:repeat(7,minmax(0,1fr)); gap:2px; margin-top:5px }
.weekday { text-align:center; color:var(--desk-muted); font-size:11px; padding:3px }
.day-cell { position:relative; min-width:0; min-height:31px; border:1px solid transparent; border-radius:8px; background:transparent; font-size:13px!important; font-variant-numeric:tabular-nums }
.day-cell.adjacent { color:var(--desk-muted); font-weight:normal }
.day-cell.current { border-color:var(--desk-green) }
.day-cell:hover:not([aria-pressed="true"]) { background:var(--desk-blue-wash); border-color:var(--desk-line) }
.day-cell[aria-pressed="true"] { background:var(--desk-primary);border-color:transparent;color:var(--workbench-on-accent);font-weight:700 }
.day-cell i { display:block; position:absolute; bottom:2px; left:calc(50% - 2px); border-radius:50%; background:currentColor; width:4px; height:4px }
.day-preview { max-width:min(280px,80vw); max-height:230px; overflow:auto; overscroll-behavior:contain; font-size:13px }
.day-preview p { display:grid; margin:6px 0; gap:2px }
.day-preview .wb-agenda-entry>b { color:var(--wb-agenda-ink,inherit);font-weight:var(--wb-agenda-weight,600);overflow-wrap:anywhere }
.day-preview .wb-agenda-entry>small { color:var(--wb-agenda-ink,var(--v2-muted));overflow-wrap:anywhere }
.day-preview .wb-agenda-deadline { margin-inline-start:5px }
.active-seal-board {
  min-width:0;margin-block-start:8px;padding:6px 9px 3px;border:1px solid color-mix(in srgb,var(--wb-agenda-ink) 28%,var(--desk-line));
  border-radius:8px;background:color-mix(in srgb,var(--wb-agenda-ink) 8%,var(--desk-paper));scroll-margin-top:72px;
}
.active-seal-board:focus-visible { outline:2px solid var(--wb-agenda-ink);outline-offset:2px }
.active-seal-board>header { display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:3px 8px }
.active-seal-board h3 { display:flex;align-items:center;gap:6px;color:var(--wb-agenda-ink);font-size:.83rem }
.active-seal-count { font-size:.7rem;font-variant-numeric:tabular-nums }
.active-seal-stale { color:var(--desk-muted);font-size:.72rem }
.active-seal-list { margin:3px 0 0;padding:0;list-style:none;max-block-size:10rem;overflow:auto;overscroll-behavior:contain;scrollbar-width:thin }
.active-seal-list li { padding:4px 1px;border-top:1px solid color-mix(in srgb,var(--wb-agenda-ink) 18%,var(--desk-line)) }
.seal-row { display:grid;grid-template-columns:minmax(0,1fr) auto;align-items:start;gap:2px 6px;list-style:none }
summary.seal-row { cursor:pointer }
.seal-row::-webkit-details-marker { display:none }
.seal-row strong { color:var(--desk-ink);font-size:.82rem;font-weight:600;overflow-wrap:anywhere }
.seal-row>svg { color:var(--wb-agenda-ink) }
details[open]>.seal-row>svg { transform:rotate(90deg) }
.seal-meta { grid-column:1/-1;display:flex;align-items:baseline;flex-wrap:wrap;gap:2px 7px;color:var(--wb-agenda-ink);font-size:.73rem }
.seal-scope { padding:0 4px;border-radius:3px;background:color-mix(in srgb,var(--wb-agenda-ink) 10%,transparent);overflow-wrap:anywhere }
.seal-range { display:flex;align-items:center;gap:4px;min-width:0;font-variant-numeric:tabular-nums;overflow-wrap:anywhere }
.seal-range svg { flex:none }
.seal-details { padding-block-start:4px;color:var(--desk-muted);font-size:.73rem;white-space:pre-line;overflow-wrap:anywhere }
.itinerary .muted { margin-top:9px }
:global(.wb-agenda-dialog) { --desk-blue:var(--v2-palette-accent-text,var(--v2-blue)); --desk-green:var(--desk-blue); --desk-muted:var(--v2-muted); --desk-line:var(--v2-border) }
.agenda-scroll { max-height:min(58dvh,480px);overflow:auto;overscroll-behavior:contain }
.retry-note,.weather-guard { font-size:12px }
.retry-note,.weather-guard>*+* { margin-top:6px }
.weather-guard ul { padding-left:18px }
.warning { display:flex; justify-content:space-between; padding:6px 9px; background:var(--desk-blue-wash); border-radius:8px }
.overview-first.working-grid { grid-template-areas:"supplement" "agenda" "tasks" "shortcuts";gap:16px }
.desk-overview { grid-area:supplement;min-width:0 }
.overview-first .day-planner { gap:10px }
.overview-first .rail-module { padding:clamp(10px,1cqw,16px);border:1px solid var(--desk-line);border-radius:var(--workbench-panel-radius);background:var(--desk-paper);box-shadow:none }
.overview-first .weather-guard { display:flex;align-items:center;flex-wrap:wrap;gap:6px 10px }
.overview-first .weather-guard>* { margin:0 }
.overview-first .weather-guard .guard-summary { margin-inline-start:auto }
.overview-first .weather-guard :is(.warning,ul,p) { flex-basis:100% }
.overview-first .month-tools { display:grid;grid-template-columns:auto minmax(0,1fr) auto;column-gap:6px }
.overview-first .month-mode { justify-self:center }
.overview-first .month-tools>div { margin-inline-start:0 }
.overview-first .month-tools h3,.overview-first .itinerary h3,.overview-first .weather-guard h3 { font-size:16px;font-weight:720 }
.overview-first .month-grid { margin-top:9px;padding-top:6px;border-top:1px solid var(--desk-line) }
.overview-first .itinerary { margin-top:9px;padding-top:10px }
.overview-first .compact-rail :is(.planner-module,.weather-guard) { padding-block:6px }
.overview-first .compact-rail .itinerary { margin-top:5px;padding-top:5px }
.guard-tools { display:flex; flex-wrap:wrap; gap:3px 8px }
.overview-first .itinerary .text-key,.overview-first .roster-module :deep(.roster-all) { color:var(--desk-blue) }
.guard-clear { color:#12806b }
@media (min-width:1367px), (hover:hover), (pointer:fine) {
@container daily-desk (min-width:980px) {
  .working-grid { grid-template-columns:minmax(0,1fr) minmax(310px,25%);grid-template-areas:"tasks agenda" "supplement agenda" "shortcuts shortcuts";grid-template-rows:auto 1fr auto }
  .day-planner { align-self:stretch }
  .day-planner { grid-template-rows:auto auto auto;align-content:start }
  .overview-first.working-grid { grid-template-columns:minmax(0,7fr) minmax(325px,3fr);grid-template-areas:"supplement agenda" "tasks tasks" "shortcuts shortcuts";gap:14px clamp(14px,1.35cqw,24px);grid-template-rows:auto auto auto }
  .overview-first .desk-overview { display:grid;align-self:stretch }
  .desk-overview :deep(.period-body) { contain:size;min-block-size:128px;max-block-size:none;overscroll-behavior-y:contain }
  .overview-first .day-planner { grid-template-rows:auto auto minmax(min-content,1fr) }
  .overview-first .roster-module { align-self:stretch;position:relative }
  .overview-first .roster-module:has(.roster-head .roster-all) { padding-block-end:42px }
  .overview-first .roster-module :deep(.roster-head .roster-all) {
    position:absolute;inset-inline-end:14px;inset-block-end:10px;
    padding:4px 8px;border-radius:6px;background:var(--desk-blue-wash)
  }
  .overview-first .desk-shortcuts { border-top:1px solid var(--desk-line);padding-block:10px 4px }
}
}
@media(max-width:700px) {
  .daily-desk { gap:9px }
  .day-cell,.today-key { min-height:40px }
}
.month-mode,.today-key { white-space:nowrap }
</style>
