<template>
  <NDialogProvider>
  <section class="event-board" aria-label="事件通告">
    <header v-if="!focusEventId" class="event-board-tools"><strong>事件通告</strong><span>手动 I3 通告发飞书 I3 群，告警自动首报不发飞书</span><button type="button" :disabled="!options.user_id" @click="openDefaults">默认钉钉机器人 · {{ defaultNames }}</button><button type="button" :disabled="loading" @click="load(true)">刷新</button></header>
    <div v-if="defaultsOpen" class="event-defaults" role="dialog" aria-label="默认钉钉机器人">
      <strong>我的默认钉钉机器人</strong><p>新增、更新、结束自动使用默认选择，可选多个并行发送；不改变已提交任务的重试对象。</p>
      <div class="default-choices"><label v-for="robot in options.robots||[]" :key="robot.id"><input v-model="selected" type="checkbox" :value="robot.id" />{{ robot.name }}<small v-if="robot.remark"> · {{ robot.remark }}</small></label></div>
      <p v-if="!options.robots?.length">暂无可用机器人，请由管理员在“系统设置 → 钉钉推送”中配置。</p>
      <p v-if="defaultsError" role="alert">{{ defaultsError }}</p><footer><button :disabled="defaultsBusy" @click="defaultsOpen=false">取消</button><button :disabled="defaultsBusy" @click="saveDefaults">保存默认选择</button></footer>
    </div>
    <p v-if="error" role="alert">{{ error }} <button @click="initialize">重试读取</button></p>
    <div v-if="!focusEventId && !options.user_id" class="event-defaults"><h2>新建事件通告</h2><p>{{error?'暂未取得操作权限，请重试读取。':'正在读取权限和默认机器人…'}}</p></div>
    <template v-if="focusEventId">
      <EventNoticeRawCard v-if="focused && options.user_id" ref="focusedCard" focused :key="context+':'+focused.event_id" :row="focused" :scope="scope" :options="options" @changed="changed" />
      <p v-else-if="!error" role="status">{{ loading || !sourceSettled ? '正在读取这条事件通告…' : '当前范围内找不到这条事件通告。' }}</p>
    </template>
    <template v-else-if="options.user_id">
      <h2>新建与进行中事件 <small>{{ ongoing.length }} 条</small></h2><p v-if="warning" class="event-warning">{{ warning }}</p>
      <div class="event-grid"><EventNoticeRawCard :key="context+':new'" creation :options="options" :scope="scope" @changed="changed" @accepted="accepted" /><EventNoticeRawCard v-for="row in ongoing" :key="context+':'+row.event_id" :row="row" :scope="scope" :options="options" @changed="changed" /></div>
      <p v-if="!ongoing.length&&!loading">暂无进行中事件</p>
      <header class="event-board-tools"><h2>历史事件 <small>本月及上月</small></h2></header>
      <details v-for="row in history" :key="row.event_id" class="event-history" @toggle="openHistory(row.event_id,$event)"><summary><strong>{{ historyTitle(row) }}</strong><span v-if="row.auto_alarm">{{ alarmDeliveryLabel(row) }}</span><span>{{ eventNoticeTimeLabel(row) }}</span><b v-if="row.missing?.length" class="missing">待补充资料 · {{ row.missing.length }} 项</b><span v-else>资料已补齐</span></summary><EventNoticeRawCard v-if="openedHistory.has(row.event_id)" :row="row" :scope="scope" :options="options" @changed="changed" /></details>
      <p v-if="!history.length&&!loading">本月及上月暂无已结束事件</p>
    </template>
  </section>
  </NDialogProvider>
</template>
<script setup lang="ts">
import {computed,onBeforeUnmount,onMounted,ref,shallowRef,watch} from 'vue';
import {NDialogProvider} from 'naive-ui';
import {ApiError,requestJson,type Dict} from '../workspace-v2/client';
import {eventNoticeTimeLabel,recentEventNoticeHistory} from '../workspace-v2/eventPeriod';
import EventNoticeRawCard from './EventNoticeRawCard.vue';
import {alarmDeliveryLabel} from '../alarmEvent';
const props=defineProps<{scope:string;active?:boolean;focusEventId?:string}>();
const options=ref<Dict>({}),rows=shallowRef<Dict[]>([]),error=ref(''),warning=ref(''),loading=ref(false);
const openedHistory=ref(new Set<string>()),sourceSettled=ref(false);
const defaultsOpen=ref(false),defaultsBusy=ref(false),defaultsError=ref(''),selected=ref<string[]>([]);
const focusedCard=ref<InstanceType<typeof EventNoticeRawCard>>();
const eventBrowser=ref<{guardNavigation:()=>boolean}>();
defineExpose({guardNavigation:()=>focusedCard.value?.guardNavigation()!==false&&eventBrowser.value?.guardNavigation()!==false});
let generation=0,timer=0,disposed=false;
let listRead:AbortController|undefined,sourceRead:AbortController|undefined;
let lastSourceRead=0,lastLocalRead=0,rapidUntil=0;
const acceptedId=ref('');
const context=computed(()=>props.scope+':'+options.value.user_id);
const ongoing=computed(()=>rows.value.filter(row=>row.state!=='ended'));
const focused=computed(()=>{
  const id=props.focusEventId;
  // 历史 remote_ 编号可能已由服务端合并到同一多维记录的 web_ 原单。
  return id && rows.value.find(row=>row.event_id===id || (id.startsWith('remote_') && 'remote_'+row.target_record_id===id));
});
const history=computed(()=>recentEventNoticeHistory(rows.value));
const defaultNames=computed(()=> (options.value.defaults?.robot_ids||[]).map((id:string)=>options.value.robots?.find((r:Dict)=>r.id===id)?.name||'需核对的机器人').join('、')||'未设置');
const historyTitle=(row:Dict)=>row.metadata?.summary||String(row.text||'事件通告').split('\n').slice(0,2).join(' ').slice(0,160);
function openHistory(id:string,event:Event){if((event.target as HTMLDetailsElement).open)openedHistory.value.add(id);}
function query(){
  const params=new URLSearchParams({work_type:'event',scope:props.scope});
  if(props.focusEventId)params.set('event_id',props.focusEventId);
  return params;
}
function schedule(){
  clearTimeout(timer);
  if(disposed||props.active===false||document.hidden)return;
  const settling=performance.now()<rapidUntil && rows.value.some(row=>row.delivery?.state==='pending'||row.sync_state==='pending');
  timer=window.setTimeout(()=>{
    void load(false,true);
    if(performance.now()-lastSourceRead>=30000)void refreshSource();
  },settling?1000:5000);
}
async function initialize(){
  const seq=++generation;
  clearTimeout(timer);listRead?.abort();listRead=undefined;sourceRead?.abort();sourceRead=undefined;
  defaultsOpen.value=false;acceptedId.value='';options.value={};rows.value=[];warning.value='';error.value='';
  sourceSettled.value=false;openedHistory.value.clear();lastSourceRead=0;lastLocalRead=0;rapidUntil=0;
  if(await load()&&seq===generation&&!disposed)void refreshSource();
}
async function refreshSource(force=false){
  if(sourceRead||disposed||(!force&&!options.value.user_id))return;
  const read=sourceRead=new AbortController();
  lastSourceRead=performance.now();
  const params=query();params.set('sync','1');
  if(force)params.set('refresh','1');
  try{
    const data=await requestJson('/api/workbench-events?'+params,{cache:'no-store',signal:read.signal,background:true});
    if(read.signal.aborted)return;
    warning.value=String(data.warning||'');
    if(data.imported>0){listRead?.abort();listRead=undefined;await load(false,true);}
  }catch(e){
    if(!read.signal.aborted&&force)warning.value='来源同步暂未完成，当前显示已读取的事件。';
  }finally{
    if(sourceRead===read){sourceRead=undefined;sourceSettled.value=true;}
  }
}
async function load(fresh=false,background=false){
  if(fresh)void refreshSource(true);
  if(listRead||disposed)return false;
  const read=new AbortController();listRead=read;
  loading.value=!options.value.user_id;
  try{
    const params=query();params.set('local','1');
    const data=await requestJson('/api/workbench-events?'+params,{cache:'no-store',signal:read.signal,background});
    if(read.signal.aborted)return false;
    if(!Array.isArray(data.items)||!data.user_id)throw new Error('事件列表未完整返回，请重试读取。');
    const {items,warning:notice,...settings}=data;
    rows.value=items;
    if(notice)warning.value=notice;
    if(!defaultsOpen.value)options.value=settings;
    error.value='';lastLocalRead=performance.now();
    return true;
  }catch(e){
    if(!read.signal.aborted){
      if(e instanceof ApiError&&[401,403].includes(e.status||0)){rows.value=[];options.value={};}
      if(!options.value.user_id||fresh)error.value=(e as Error).message;
    }
    return false;
  }finally{
    if(listRead===read){listRead=undefined;loading.value=false;schedule();}
  }
}
function changed(receipt?:Dict){
  // A list read started before this receipt can neither replace it nor delay the post-write read.
  listRead?.abort();listRead=undefined;
  rapidUntil=performance.now()+10000;
  if(receipt?.event_id){
    const other=rows.value.filter(row=>row.event_id!==receipt.event_id);
    if(receipt.deleted||receipt.list_visible===false)rows.value=other;
    else if(receipt.list_visible===true)rows.value=[receipt,...other];
  }
  window.dispatchEvent(new Event('clipflow-business-changed'));
  void load();
}
function accepted(receipt:Dict){
  acceptedId.value=receipt.event_id;changed(receipt);
}
function openDefaults(){selected.value=[...(options.value.defaults?.robot_ids||[])];defaultsError.value='';defaultsOpen.value=true;}
async function saveDefaults(){if(defaultsBusy.value)return;defaultsBusy.value=true;try{options.value.defaults=await requestJson('/api/workbench-events/defaults?work_type=event',{method:'POST',body:JSON.stringify({scope:props.scope,robot_ids:selected.value,revision:options.value.defaults?.revision||0})});defaultsOpen.value=false;}catch(e){defaultsError.value=(e as Error).message;}finally{defaultsBusy.value=false;}}
watch([()=>props.scope,()=>props.focusEventId],()=>{void initialize();},{immediate:true});
watch(()=>props.active,value=>{if(value)visibility();else clearTimeout(timer);});
function visibility(){
  if(document.hidden||props.active===false){clearTimeout(timer);return;}
  if(performance.now()-lastLocalRead>500)void load(false,true);else schedule();
  if(performance.now()-lastSourceRead>=30000)void refreshSource();
}
onMounted(()=>document.addEventListener('visibilitychange',visibility));
onBeforeUnmount(()=>{disposed=true;generation++;listRead?.abort();sourceRead?.abort();listRead=undefined;clearTimeout(timer);document.removeEventListener('visibilitychange',visibility);});
</script>
<style scoped>
.event-board{--cf-surface:var(--v2-bg,#fff);--cf-text:var(--v2-ink,#213547);--cf-border:var(--v2-border,#dbe4ef);--cf-primary:var(--v2-blue,#1762cf);display:grid;gap:12px;min-width:0}.event-board-tools{display:flex;align-items:center;gap:10px;flex-wrap:wrap}.event-board-tools>span{flex:1;font-size:12px;opacity:.75}.event-board button,.event-board input[type=month]{min-height:36px;border:1px solid var(--cf-border);background:var(--cf-surface);color:inherit;border-radius:6px;padding:6px 10px;font:inherit;cursor:pointer}.event-board h2{font-size:17px;margin:8px 0 0}.event-board h2 small{font-weight:400}.event-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,720px),1fr));gap:14px;align-items:start}.event-history{border:1px solid var(--cf-border);border-radius:7px;background:var(--cf-surface)}.event-history summary{cursor:pointer;line-height:1.6;overflow-wrap:anywhere;padding:10px 12px;display:flex;gap:10px;align-items:center;flex-wrap:wrap}.event-history summary strong{flex:1;min-width:180px}.event-history summary span{font-size:12px;opacity:.7}.event-history .missing{font-size:12px;color:#c22b38;font-weight:500}.event-history .raw-event-card{border:0;border-top:1px solid var(--cf-border)}.event-defaults{padding:14px;border:1px solid var(--cf-border);background:var(--cf-surface);border-radius:8px}.event-defaults textarea{display:block;width:100%;box-sizing:border-box;min-height:180px;font:inherit;padding:8px;background:var(--cf-surface);color:inherit;border:1px solid var(--cf-border)}.event-defaults p,.event-warning{font-size:13px;line-height:1.6}.default-choices{display:flex;gap:10px 18px;flex-wrap:wrap}.default-choices label{display:flex;gap:6px;align-items:center;min-height:36px}.default-choices input{width:18px;height:18px}.default-choices small{opacity:.7}.event-defaults footer{display:flex;justify-content:flex-end;gap:10px;margin-top:12px}@media(max-width:600px){.event-board-tools input{font-size:16px}.event-board-tools>span{flex-basis:100%}}
</style>
