<script setup lang="ts">
import { computed, nextTick, onMounted, onBeforeUnmount, ref, watch } from 'vue';
import { ArrowLeft, ChevronDown, ChevronLeft, ChevronRight, CircleCheck, GripVertical, MessagesSquare, Pin, RefreshCw, Search, SlidersHorizontal, X, UserPlus } from 'lucide-vue-next';
import { usePinnedGroupSort } from './usePinnedGroupSort';
import { requestJson } from './client';
import { navigate } from './navigation';
import { NQrCode } from 'naive-ui';
import DingListenerSettings, { type ListenerRule as Rule } from './DingListenerSettings.vue';

type Person = { id:string; name:string; bot?:boolean };
type Group = Person & { count:number };
type Message = { messageId:string; sender:string; createTime:string; text:string; messageType:string; mine:boolean; images:number; outcome?:string; syncStage?:string; personalState?:string; reviewProof?:string; timeField?:string;
  work?:string;action?:string;quotedMessage?:Message; archivedField?:string; otherSource?:boolean;recall?:string;rolledBack?:boolean; intakeHint?:string; edits:{text:string;detected:string}[] };
const base='/api/dingtalk-messages/';
const stateLabels:Record<string,string>={synced:'发送时间已核对',confirmed:'许可已确认',photo:'照片已归档',event:'事件已接入',edited:'原文已更正',bound:'已绑定灯塔通告',review:'需人工核对',pending:'等待同步',edit_wait:'灯塔原文已更正，飞书原消息待核验'};
const stages:Record<string,string>={parse:'通告解析待重试',access:'请核对接入权限',lookup:'正在核对已有通告',busy:'同一通告办理中',create:'多维登记待核验',verify:'目标记录待核验',update:'更新写入待核验',plan:'关联计划待核验',projection:'活动列表同步中',personal:'飞书接收人或通知队列待核验'};
const personal:Record<string,string>={sent:'已登记 · 飞书已送达',pending:'已登记 · 飞书投递中',blocked:'已登记 · 飞书投递已停止',verification_required:'已登记 · 飞书回执待核验',unknown:'已登记 · 无可用投递回执'};
const intake:Record<string,string>={disabled:'未开启自动接入',publisher:'不在发布人范围内',new:'已识别 · 待核对通告'};
Object.assign(stateLabels,{closed:'已核对 · 通告已结束',duplicate_wait:'重复开始／新增 · 待复查',duplicate:'重复开始／新增 · 已提醒',duplicate_check:'重复开始／新增 · 提醒回执待核对'});
stages.history='历史通告 · 待核对原单';
const reviewReasons:Record<string,string>={
  edited:'原文已修改，请核对当前版本',quote:'引用关系或许可人未核实',photo:'照片无法唯一关联',access:'请核对办理权限',
  closed:'原单状态待核对',history:'请核对历史记录',busy:'原单仍在办理',personal:'请核对飞书接收人',
  identity:'存在同名或关联冲突',no_target:'未找到唯一原单',approval:'许可确认未完成',photos:'缺少现场照片',
  operation:'请核对作业状态',plan:'请核对关联计划',timeline:'请核对关联时间',time_conflict:'时间与原单不符',
  duplicate:'重复消息与原单不符',parse:'通告要素不完整',lookup:'原单无法唯一确认',verify:'请核对目标记录',
};
function outcomeLabel(m:Message){
  const stage=m.syncStage||'';
  if(m.outcome==='robot_sent')return canManage.value?'I3 通告 · 已私发李世龙':'I3 通告 · 已私发';
  if(m.outcome==='robot_forwarded')return canManage.value?'I3 通告 · 已发李世龙及值班手机群':'I3 通告 · 已私发并转群';
  if(m.outcome==='robot_duplicate')return '重复告警 · 未重复转发';
  if(m.outcome==='robot_review')return '需核对 · 机器人来源、告警内容或转发回执未确认';
  if(m.outcome==='robot_pending')return '处理中 · 设备告警转发待重试';
  if(m.outcome==='ignored')return '已忽略 · 仅当前版本';
  if(stage==='expired')return '需核对 · 已超过 24 小时，先核对原单和回执';
  if(m.outcome==='review')return '需核对 · '+(reviewReasons[stage]||'未能唯一匹配原单');
  if(m.intakeHint)return (m.intakeHint==='new'?'处理中':'仅浏览')+' · '+intake[m.intakeHint];
  if(m.outcome==='closed')return '已接入 · 通告已结束';
  const detail=personal[m.personalState||''] || stages[stage] || stateLabels[m.outcome||''];
  if(m.outcome==='duplicate_wait'||m.outcome==='pending'||m.personalState==='pending')return '处理中 · '+detail;
  if(needsReview(m))return '需核对 · '+detail;
  return m.outcome==='event'?'已接入 · 事件通告':'已接入 · '+detail;
}
const today=()=>new Date(Date.now()+28800000).toISOString().slice(0,10);
const day=ref(today()), profile=ref(''), profiles=ref<(Person & {org:string;current:boolean})[]>([]), rev=ref(0);
const groups=ref<Group[]>([]), cid=ref(''), filter=ref(''), word=ref(''), messages=ref<Message[]>([]), reviewOnly=ref(false);
const pinned=ref<string[]>([]);
const pinOrder=computed(()=>new Map(pinned.value.map((id,i)=>[id,i])));
const rules=ref<Record<string,Rule>>({}), status=ref<Record<string,any>>({});
const error=ref(''), note=ref(''), loading=ref(false), busy=ref(false);
const setting=ref(''), fromSources=ref(false);
const lightbox=ref(''), viewport=ref<HTMLElement>(), failedImages=ref(new Set<string>());
const memberCache=new Map<string,{at:number;rows:Person[]}>();
const readAt=new Map<string,number>();
const localOnly=ref(false), archivedOnly=ref(false);
const canManage=ref(false);
const ea118Room=ref('');
const canBind=ref(false),rolling=ref(true),sortNotice=ref('');
const loadedImages=ref(new Set<string>());
const groupFilters=new Map<string,string[]>();
let sourceOpener:HTMLElement|null=null;
function openBinding(m:Message){
  if(!m.work||!canBind.value)return;
  const key=String(Date.now());
  try{
    sessionStorage.setItem('ding-review-focus',JSON.stringify({key,profile:profile.value,cid:cid.value,
      work:m.work,mid:m.messageId,day:m.createTime.slice(0,10)}));
  }catch{error.value='请在通告办理中打开“绑定钉钉通告”，选择原群和日期。';return}
  navigate('/workbench-lite?'+new URLSearchParams({work_type:m.work,ding_review:key}));
}
const searchOpen=ref(false),titleQuery=ref(''),sender=ref(''),category=ref(''),action=ref(''),media=ref('');
const since=ref(today()+'T00:00'),until=ref(today()+'T23:59'),range=ref<{from:string;to:string}>();
const limit=ref(100);
const categories:Record<string,string>={event:'事件通告',maintenance:'维保通告',change:'变更通告',repair:'设备检修',polling:'设备轮巡',adjust:'设备调整',power:'上下电通告',drill:'应急演练',other:'其他消息'};
const actions:Record<string,string>={start:'开始 / 首报',update:'更新',end:'结束'};
const sourceTypes=['event','repair','maintenance','change','polling','adjust','power'];
const sources=ref<Record<string,string>>({}), sourceDraft=ref<Record<string,string>>({}), sourceDialog=ref<HTMLDialogElement>();
const activeSource=ref(''), sourceSearch=ref('');
const sourceGroups=computed(()=>{
  const names=new Set<string>(), repeated=new Set<string>();
  for(const g of groups.value){if(names.has(g.name))repeated.add(g.name);names.add(g.name)}
  return groups.value.map(g=>({...g,label:repeated.has(g.name)?g.name+' · '+g.id:g.name}));
});
const matchingSources=computed(()=>{
  const query=sourceSearch.value.trim().toLowerCase();
  return sourceGroups.value.filter(g=>(g.name+' '+g.id).toLowerCase().includes(query));
});
function sourceLabel(work:string){
  const id=sourceDraft.value[work];
  if(!id)return '未指定 · 按群设置处理';
  return sourceGroups.value.find(g=>g.id===id)?.label || '原群不可用';
}
function toggleSource(work:string){
  activeSource.value=activeSource.value===work?'':work;
  sourceSearch.value='';
}
function pickSource(work:string,id:string){
  sourceDraft.value[work]=id;
  activeSource.value='';
  document.getElementById('source-'+work)?.focus();
}
async function loadGroups(refresh=false){
  const data=await api('groups?'+new URLSearchParams({profile:profile.value,refresh:refresh?'1':'0'}));
  if(!Array.isArray(data.groups))throw Error('群列表读取失败，请重新刷新。');
  groups.value=data.groups;
  ea118Room.value=data.ea118Room||'';
  pinned.value=data.pinned??[];
  if(cid.value&&!groups.value.some(g=>g.id===cid.value))select('');
  if(data.localOnly)note.value='群目录暂时不可用，仅显示最近核验过的监听群。';
}
function refreshSourceGroups(){
  void run(()=>loadGroups(true));
}
function showSources(){
  activeSource.value='';
  sourceDraft.value={...sources.value};note.value=error.value='';sourceDialog.value?.showModal();
  if(!groups.value.length)refreshSourceGroups();
}
function sourceHint(work:string){
  const id=sourceDraft.value[work], r=rules.value[id];
  if(!id)return '';
  if(!groups.value.some(g=>g.id===id))return '群已不可用，请重新选择';
  if(!r)return '未监听';
  const enabled=[];
  if(r.time)enabled.push('校时');
  if(work==='event'){
    if(r.events)enabled.push('事件接入');
    if(r.events&&r.forward)enabled.push('飞书转发');
    if(r.deadlines??r.events)enabled.push('超时提醒');
  }else{
    if(r.notices)enabled.push('通告接入和飞书私信');
    if(r.photos)enabled.push('现场照片');
    if(work!=='power'&&r.approval)enabled.push('许可确认');
  }
  return enabled.join(' · ')||'仅保存消息';
}
function saveSources(){
  void run(async()=>{
    const next=Object.fromEntries(Object.entries(sourceDraft.value).filter(([,id])=>!!id));
    accept(await api('configure',{profile:profile.value,sources:next,revision:rev.value}));
    sourceDialog.value?.close();
    note.value='来源已保存。未开启监听的群暂不处理通告。';
    if(cid.value)void read(true);
  });
}
const normalize=(s:string)=>s.normalize('NFKC').toLowerCase().replace(/\s+/g,'');
const match=(text:string,q:string)=>!q||normalize(text).includes(normalize(q));
function classify(m:Message){
  const text=m.text||'';
  if(m.outcome?.startsWith('robot_'))return {kind:'event',phase:'start',title:text.match(/告警项[：:]\s*([^\n]+)/)?.[1]||''};
  const header=text.match(/^\s*【?([^】\n]+)】\s*状态\s*[:：]\s*(开始|新增|新建|首报|更新|结束)/);
  const aliases:Record<string,string>={'设备变更':'change','检修通告':'repair','上电通告':'power','下电通告':'power'};
  const kind=m.work||(header&&(aliases[header[1]]||Object.keys(categories).find(k=>categories[k]===header[1])))||'other';
  const phase=m.action||(header?(header[2]==='结束'?'end':header[2]==='更新'?'update':'start'):'');
  const title=text.match(/【(?:名称|标题|演练名称|演练主题)】[：:\s]*([^【\n]+)/)?.[1]||'';
  return {kind,phase,title};
}
const filtersActive=computed(()=>!!(!rolling.value&&range.value||titleQuery.value||sender.value||category.value||action.value||media.value));
const dateLabel=computed(()=>rolling.value?'近 24 小时（北京时间）':range.value?[range.value.from,range.value.to].map(s=>s.replace('T',' ')).join(' 至 '):day.value);
const group=computed(()=>groups.value.find(g=>g.id===cid.value));
const ordered=computed(()=>{
  const rank=(g:Group)=>pinOrder.value.get(g.id)??(pinned.value.length+Number(!rules.value[g.id]));
  return [...groups.value].sort((a,b)=>rank(a)-rank(b));
});
const visible=computed(()=>ordered.value.filter(g=>match(g.name+' '+g.id,filter.value)));
const sortable=computed(()=>visible.value.length>1&&pinOrder.value.has(visible.value[1].id));
const pinSort=usePinnedGroupSort(pinned,filter,busy,order=>{
  const account=profile.value,previous=pinned.value;
  void run(async()=>{
    pinned.value=order;
    try{
      const data=await api('pin-order?'+new URLSearchParams({profile:account}),{previous,order});
      if(account===profile.value){
        pinned.value=data.pinned;
        sortNotice.value='已保存置顶顺序。'+pinned.value.map((id,i)=>(i+1)+' '+groups.value.find(g=>g.id===id)?.name).join('，');
      }
    }catch(e){
      if(account===profile.value){pinned.value=previous;sortNotice.value='未能保存置顶顺序，已恢复。'}
      throw e;
    }
  });
});
function openDefault(previous=''){
  const target=groups.value.find(g=>g.id===previous)??ordered.value.find(g=>pinOrder.value.has(g.id)||rules.value[g.id]);
  if(target)select(target.id);
}
function togglePin(id:string){
  const account=profile.value;
  void run(async()=>{
    const data=await api('pin?'+new URLSearchParams({profile:account}),{cid:id,pinned:!pinOrder.value.has(id)});
    if(account===profile.value)pinned.value=data.pinned;
  });
}
const needsReview=(m:Message)=>m.recall?m.recall==='review':!m.otherSource && (
  ['review','edit_wait','duplicate_check','duplicate','robot_review'].includes(m.outcome||'') || m.syncStage==='expired' ||
  ['blocked','verification_required'].includes(m.personalState||''));
const reviewCount=computed(()=>matched.value.filter(needsReview).length);
const summary=computed(()=>{
  const counts:Record<string,number>={};
  for(const m of matched.value){
    if(m.recall || m.otherSource || needsReview(m) || !(m.outcome||m.intakeHint==='new'))continue;
    const group=m.outcome==='ignored'?'ignored':m.outcome==='closed'?'closed':
      m.intakeHint==='new'||m.personalState==='pending'||['pending','duplicate_wait','robot_pending'].includes(m.outcome||'')?'processing':'accepted';
    counts[group]=(counts[group]||0)+1;
  }
  return Object.entries({processing:'处理中',accepted:'已接入',closed:'已结束',ignored:'已忽略'})
    .filter(([key])=>counts[key]).map(([key,label])=>label+' '+counts[key]).join(' · ');
});
const matched=computed(()=>messages.value.filter(m=>{
  if(archivedOnly.value&&!m.archivedField)return false;
  if(!match(m.sender||'',sender.value)||!match([m.text,m.sender,m.quotedMessage?.text].join(' '),word.value))return false;
  if(media.value==='photo'&&!m.images||media.value==='reply'&&!m.quotedMessage||media.value==='edited'&&!m.edits.length)return false;
  const {kind,phase,title}=classify(m);
  return (!category.value||kind===category.value)&&(!action.value||action.value===phase)&&match(title,titleQuery.value);
}));
const displayed=computed(()=>reviewOnly.value?matched.value.filter(needsReview):matched.value);
const shown=computed(()=>displayed.value.slice(-limit.value));
const imageCount=computed(()=>{
  let total=0,ok=0,failed=0;
  for(const m of shown.value)for(let i=0;i<m.images;i++){
    const url=image(m,i);total++;
    if(failedImages.value.has(url))failed++;else if(loadedImages.value.has(url))ok++;
  }
  return {total,ok,failed};
});
watch([sender,titleQuery,category,action,media,word,reviewOnly,archivedOnly],()=>limit.value=100);
async function older(){
  const list=viewport.value;if(!list)return;
  const h=list.scrollHeight;
  limit.value+=100;
  await nextTick();list.scrollTop+=list.scrollHeight-h;
}
function resetFilters(){
  word.value=titleQuery.value=sender.value=category.value=action.value=media.value='';
  archivedOnly.value=reviewOnly.value=false;limit.value=100;
  if(range.value&&!rolling.value)go(today());
  since.value=day.value+'T00:00';until.value=day.value+'T23:59';
}
function queryRange(){
  if(!since.value||!until.value||since.value>until.value||since.value.slice(0,10)>today()||until.value.slice(0,10)>today()){
    error.value='请选择有效的起止时间，截止日期不能晚于今天。';return;
  }
  rolling.value=false;range.value={from:since.value,to:until.value};
  limit.value=100;messages.value=[];localOnly.value=false;searchOpen.value=false;void read();
}
function shortcut(days:number){
  since.value=new Date(Date.parse(today())-(days-1)*86400000).toISOString().slice(0,10)+'T00:00';
  until.value=today()+'T23:59';queryRange();
}
const info=computed(()=>status.value[cid.value]||{});
function recentWindow(){
  const end=Date.now()+28800000;
  return {from:new Date(end-86400000).toISOString().slice(0,16),to:new Date(end).toISOString().slice(0,16)};
}
function recent(){
  rolling.value=true;range.value=recentWindow();limit.value=100;
  since.value=range.value.from;until.value=range.value.to;
  searchOpen.value=false;messages.value=[];void read();
}
const image=(m:Message,i:number)=>base+'image?'+new URLSearchParams({profile:profile.value,cid:cid.value,mid:m.messageId,index:String(i)});
const time=(s:number)=>new Date(s*1000).toLocaleTimeString('zh-CN',{hour12:false,timeZone:'Asia/Shanghai'});
const bodyText=(m:Message)=>m.messageType==='image' && m.images?'':m.text||(!m.images?'['+m.messageType+']':'');
const problem=(e:unknown)=>e instanceof Error?e.message:'读取失败，请重试';
const abort=new AbortController();
let historyRead:AbortController|undefined;
let seq=0, timer=0;
function api(action:string, body?:object,signal=abort.signal) {
  return requestJson(base+action,{cache:'no-store',timeoutMs:95000,signal,
    ...(body?{method:'POST',body:JSON.stringify(body)}:{})}) as Promise<any>;
}
async function run(task:()=>Promise<void>){
  if(busy.value)return;
  busy.value=true;error.value='';note.value='';
  try{await task()}catch(e){error.value=problem(e)}finally{busy.value=false}
}
function reset(keepAccounts=false){
  groupFilters.clear();sortNotice.value='';ea118Room.value='';
  historyRead?.abort();
  ++seq; messages.value=[];groups.value=[];rules.value={};status.value={};cid.value='';filter.value='';word.value='';
  if(!keepAccounts){profiles.value=[];canManage.value=false;canBind.value=false}
  profile.value='';pinned.value=[];memberCache.clear();readAt.clear();failedImages.value=new Set();
  lightbox.value='';setting.value='';loading.value=false;sources.value={};sourceDialog.value?.close();
}
function accept(data:any) {
  rev.value=data.revision;profile.value=data.profile;rules.value=data.rules;status.value=data.status;
  sources.value=data.sources||{};
  if(data.groups){groups.value=data.groups;ea118Room.value=data.ea118Room||''}
  if(data.pinned)pinned.value=data.pinned;
}
async function accounts(refresh=false){
  await run(async()=>{
    const old=cid.value;reset();
    const data=await api(refresh?'settings?refresh=1':'settings');
    canManage.value=data.canManage===true;
    canBind.value=canManage.value&&data.canBind===true;
    profiles.value=data.profiles;accept(data);
    if(data.accountError){error.value=data.accountError;return}
    if(profile.value && (!canManage.value || profiles.value.some(p=>p.id===profile.value))){
      await loadGroups(refresh);
      openDefault(old);
    }else profile.value='';
  });
}
function choose(value:string){
  if(!value || value===profile.value)return;
  void run(async()=>{
    reset(true);
    accept(await api('configure',{profile:value,revision:rev.value}));
    openDefault();
  });
}
function select(id:string){
  historyRead?.abort();
  if(cid.value)groupFilters.set(cid.value,[word.value,titleQuery.value,sender.value,category.value,action.value,media.value]);
  searchOpen.value=false;range.value=recentWindow();rolling.value=true;
  since.value=range.value.from;until.value=range.value.to;limit.value=100;
  localOnly.value=false;archivedOnly.value=false;
  ++seq;cid.value=id;word.value='';reviewOnly.value=false;day.value=today();messages.value=[];setting.value='';lightbox.value='';
  [word.value,titleQuery.value,sender.value,category.value,action.value,media.value]=groupFilters.get(id)||['','','','','',''];
  loadedImages.value.clear();failedImages.value.clear();error.value='';note.value='';loading.value=false;
  if(id)void read(false,true);
}
async function read(cached=false,reuseRecent=false){
  if(!cid.value)return;
  if(rolling.value)range.value=recentWindow();
  const background=cached;
  if(!canManage.value)cached=true;
  historyRead?.abort();
  historyRead=new AbortController();
  const {signal}=historyRead;
  const fetchHistory=(args:Record<string,string>)=>api('history?'+new URLSearchParams(args),undefined,signal);
  const request=++seq;
  const roomDay=JSON.stringify([profile.value,cid.value,day.value]);
  const list=viewport.value;
  const stick=!list || list.scrollHeight-list.scrollTop-list.clientHeight<90 || !messages.value.length;
  if(!background){loading.value=true;error.value=''}
  try{
    const load=async(local:boolean)=>{
      const args={profile:profile.value,cid:cid.value,day:day.value,cached:local?'1':'0'};
      if(!range.value)return fetchHistory(args);
      const stamp=(v:number)=>new Date(v).toISOString().slice(0,19).replace('T',' ');
      const start=Date.parse(range.value.from+'Z'),end=Date.parse(range.value.to+'Z')+59000;
      const merged=new Map<string,Message>();
      let partial=false,states={};
      for(let i=start;i<=end&&seq===request;i+=3*86400000){
        const data=await fetchHistory({...args,since:stamp(i),until:stamp(Math.min(i+3*86400000-1000,end))});
        for(const msg of data.messages)merged.set(msg.messageId,msg);
        partial ||= !!data.localOnly;states=data.status;
      }
      return {messages:[...merged.values()],status:states,localOnly:partial};
    };
    if(!cached && !messages.value.length){
      const saved=await load(true);
      if(request!==seq)return;
      if(reuseRecent&&(!range.value||rolling.value)&&!saved.localOnly&&Date.now()-(readAt.get(roomDay)||0)<60000){
        messages.value=saved.messages;status.value=saved.status;localOnly.value=false;
        await nextTick();
        if(request===seq&&viewport.value)viewport.value.scrollTop=viewport.value.scrollHeight;
        return;
      }
      if(saved.messages.length){
        messages.value=saved.messages;localOnly.value=true;
        await nextTick();
        if(list)list.scrollTop=list.scrollHeight;
      }
    }
    const data=await load(cached);
    if(request!==seq)return;
    if(!cached&&(!range.value||rolling.value)&&!data.localOnly)readAt.set(roomDay,Date.now());
    if(!background||data.localOnly)localOnly.value=!!data.localOnly;
    messages.value=data.messages;status.value=data.status;error.value='';
    await nextTick();
    if(stick && viewport.value)viewport.value.scrollTop=viewport.value.scrollHeight;
  }catch(e){if(request===seq){
    error.value=problem(e);
    if([401,403,409].includes(Number((e as {status?:number})?.status))){
      reset();
    }else if(messages.value.length)localOnly.value=true;
  }}
  finally{
    if(historyRead?.signal===signal)historyRead=undefined;
    if(request===seq)loading.value=false
  }
}
function go(date:string){
  if(!date||date>today())return;
  range.value=undefined;since.value=date+'T00:00';until.value=date+'T23:59';limit.value=100;
  localOnly.value=false;archivedOnly.value=false;
  rolling.value=false;day.value=date;messages.value=[];void read();
}
function step(n:number){go(new Date(Date.parse(day.value)+n*86400000).toISOString().slice(0,10))}
function config(id=cid.value,fromList=false){
  if(!id||busy.value)return;
  if(fromList){sourceOpener=document.activeElement as HTMLElement;sourceDialog.value?.close()}
  else sourceDraft.value={...sources.value};
  note.value=error.value='';fromSources.value=fromList;setting.value=id;
}
function cancelConfig(){
  setting.value='';error.value='';
  if(fromSources.value)void nextTick(()=>{sourceDialog.value?.showModal();sourceOpener?.focus()});
}
async function getMembers(id:string,signal:AbortSignal,refresh:boolean){
  const account=profile.value,cached=memberCache.get(id);
  if(!refresh&&cached&&Date.now()-cached.at<60000)return cached.rows;
  const result=await api('members?'+new URLSearchParams({profile:account,cid:id}),undefined,signal);
  if(signal.aborted||account!==profile.value||id!==setting.value)throw Error('已切换群或账号');
  if(!Array.isArray(result.members))throw Error('群成员未完整返回');
  memberCache.set(id,{at:Date.now(),rows:result.members});
  return result.members as Person[];
}
function save(rule:Rule|null,routes:Record<string,string>){
  const id=setting.value;
  void run(async()=>{
    const next={...rules.value};
    if(rule)next[id]=rule;else delete next[id];
    const assigned=Object.fromEntries(Object.entries(routes).filter(([,room])=>!!room));
    accept(await api('configure',{profile:profile.value,rules:next,sources:assigned,revision:rev.value}));
    setting.value='';
    if(fromSources.value)select(id);
    else if(cid.value)void read(true);
    note.value=rule?'已保存本群监听设置。':'已停止本群监听。';
  });
}
onMounted(()=>{
  void accounts();
  let lastCheck=0;
  timer=window.setInterval(()=>{
    if(document.hidden||loading.value||busy.value||setting.value||!rules.value[cid.value])return;
    const pending=messages.value.some(m=>m.personalState==='pending'||m.intakeHint==='new'||(m.outcome==='pending'&&!m.archivedField));
    if(!pending && Date.now()-lastCheck<15000)return;
    if((rolling.value||!range.value&&day.value===today())&&!historyRead){lastCheck=Date.now();void read(true);}
  },5000);
});
type Login={id:string;state:'starting'|'waiting'|'done'|'expired'|'failed';url?:string;message?:string};
const dialog=ref<HTMLDialogElement>(), login=ref<Login>();
let pollTimer=0, attempt=0;
function cancelLogin(){
  ++attempt;clearTimeout(pollTimer);
  const id=login.value?.id;
  login.value=undefined;
  dialog.value?.close();
  if(id)void requestJson(base+'login-cancel',{method:'POST',body:JSON.stringify({id})}).catch(()=>{});
}
async function scan(id=''){
  const n=++attempt;
  if(!id){
    error.value=note.value='';
    login.value={id:'',state:'starting'};
    dialog.value?.showModal();
  }
  try{
    const result:Login=await api(id?'login-status':'login',{id});
    if(n!==attempt)return;
    login.value=result;
    if(result.state==='done'){
      login.value=undefined;
      dialog.value?.close();
      await accounts();
      if(!error.value){
        if(!profile.value && profiles.value.length===1)choose(profiles.value[0].id);
        else note.value='授权成功，可在账号列表中切换。';
      }
    }else if(['waiting','starting'].includes(result.state)){
      pollTimer=window.setTimeout(()=>scan(result.id),2000);
    }
  }catch(e){
    if(n===attempt)login.value={id,state:'failed',message:problem(e)};
  }
}
onBeforeUnmount(()=>{++seq;historyRead?.abort();cancelLogin();abort.abort();clearInterval(timer)});
</script>

<template>
  <div class="ding-chat" :class="{conversation:cid}">
    <aside>
      <header><h2>钉钉群消息</h2>
        <button class="icon" title="刷新群列表" :disabled="busy" @click="accounts(true)"><RefreshCw :size="16"/></button>
        <button v-if="canManage" class="scan" :disabled="busy" @click="scan()"><UserPlus :size="15"/>扫码登录</button>
      </header>
      <select v-if="canManage" aria-label="切换钉钉账号" :value="profile" :disabled="busy" @change="choose(($event.target as HTMLSelectElement).value)">
        <option value="" disabled>选择钉钉账号</option>
        <option v-for="p in profiles" :key="p.id" :value="p.id">{{p.name}} · {{p.org}}</option>
      </select>
      <p v-if="canManage && !profile && !busy && !profiles.length" class="muted">点击「扫码登录」添加钉钉账号，再选择需要监听的群。</p>
      <p v-if="!canManage && !busy" class="muted">仅查看已同步的监听群消息</p>
      <label class="search"><Search :size="16"/><input v-model="filter" placeholder="搜索群名或粘贴群 ID" aria-label="搜索群名或粘贴群 ID" @keydown.enter="visible.length===1&&select(visible[0].id)"></label>
      <button v-if="canManage && profile" class="source-entry" :disabled="busy" @click="showSources"><SlidersHorizontal :size="15"/>通告来源群<span>{{Object.keys(sources).length}} / 7 已指定</span></button>
      <div class="counts"><span v-if="canManage">已加入 {{groups.length}}</span><span>监听中 {{Object.keys(rules).length}}</span><span aria-live="polite">已置顶 {{pinned.length}}</span></div>
      <p v-if="sortable" class="sort-tip">拖动调整置顶顺序，手机长按后拖动</p>
      <nav aria-label="钉钉群列表">
        <div v-for="g in visible" :key="g.id" class="group-row" :class="{active:cid===g.id}"
          :data-pin-id="sortable&&pinOrder.has(g.id)?g.id:undefined"
          @pointerdown="pinSort.start" @touchstart.passive="pinSort.start"
          @contextmenu="sortable&&pinOrder.has(g.id)&&$event.preventDefault()">
          <button v-if="sortable&&pinOrder.has(g.id)" class="pin-grip" :disabled="busy"
            :aria-label="'调整置顶顺序 '+g.name" title="拖动或按上下方向键排序"
            @keydown.up.prevent="pinSort.step($event,-1)" @keydown.down.prevent="pinSort.step($event,1)">
            <GripVertical :size="18"/>
          </button>
          <button class="open-group" :title="g.name" :aria-current="cid===g.id?'true':undefined" :disabled="busy" @click="select(g.id)">
            <span v-if="!sortable||!pinOrder.has(g.id)" class="symbol"><MessagesSquare :size="19"/></span>
            <span class="entry"><b>{{g.name}}</b><small>{{g.count??'—'}} 人{{rules[g.id]?' · 监听中':''}}</small></span>
          </button>
          <button class="pin-group" :disabled="busy" :aria-pressed="pinOrder.has(g.id)"
            :title="pinOrder.has(g.id)?'取消置顶':'置顶群聊'" :aria-label="(pinOrder.has(g.id)?'取消置顶':'置顶')+' '+g.name"
            @click="togglePin(g.id)">
            <Pin :size="15" :fill="pinOrder.has(g.id)?'currentColor':'none'"/>{{pinOrder.has(g.id)?'已置顶':'置顶'}}
          </button>
        </div>
        <p v-if="!visible.length && filter" class="muted">没有匹配的群，请检查群名或群 ID。</p>
      </nav>
    </aside>
    <main>
      <span class="reader-note" role="status" aria-live="polite">{{sortNotice}}</span>
      <template v-if="group">
        <header class="room">
          <button class="icon back" title="返回群列表" @click="select('')"><ArrowLeft :size="19"/></button>
          <div class="groupname"><h3>{{group.name}}</h3>
            <small>{{group.count??'—'}} 人 · {{rules[cid]?'每 15 秒检查新消息':'仅浏览'}}{{info.at?' · 上次同步 '+time(info.at):''}}</small>
          </div>
          <button v-if="canManage" @click="config()" :disabled="busy"><SlidersHorizontal :size="15"/>监听设置</button>
        </header>
        <div class="tools">
          <button class="filter-toggle" :class="{on:filtersActive||searchOpen}" :aria-expanded="searchOpen" @click="searchOpen=!searchOpen"><SlidersHorizontal :size="15"/>筛选</button>
          <button v-if="range" class="one-day" @click="go(today())" title="切换到今天">{{rolling?'近 24 小时':'回到今天'}}</button>
          <template v-else>
          <button class="icon" title="上一天" @click="step(-1)"><ChevronLeft :size="17"/></button>
          <input type="date" aria-label="聊天日期" :value="day" :max="today()" @change="go(($event.target as HTMLInputElement).value)">
          <button class="icon" title="下一天" :disabled="day>=today()" @click="step(1)"><ChevronRight :size="17"/></button>
          </template>
          <label class="search"><Search :size="15"/><input type="search" v-model="word" placeholder="搜索消息或名称" aria-label="搜索消息或名称"></label>
          <button class="icon" title="重新读取当前区间" :disabled="loading" @click="read()"><RefreshCw :size="16" :class="{rotating:loading}"/></button>
        </div>
        <form v-if="searchOpen" class="query-panel" @submit.prevent="queryRange">
          <div class="date-fields">
            <label>起始时间<input type="datetime-local" v-model="since" required :max="today()+'T23:59'" /></label>
            <label>截止时间<input type="datetime-local" v-model="until" required :max="today()+'T23:59'" /></label>
          </div>
          <div class="query-fields">
            <label>通告名称<input type="search" v-model="titleQuery" placeholder="名称或标题"/></label>
            <label>发送人<input type="search" v-model="sender" placeholder="姓名或昵称"/></label>
            <label>通告分类<select data-native-select v-model="category"><option value="">全部分类</option><option v-for="(name,k) in categories" :key="k" :value="k">{{name}}</option></select></label>
            <label>通告环节<select data-native-select v-model="action"><option value="">全部环节</option><option v-for="(name,k) in actions" :key="k" :value="k">{{name}}</option></select></label>
            <label>消息类型<select data-native-select v-model="media"><option value="">全部消息</option><option value="photo">含图片</option><option value="reply">引用回复</option><option value="edited">已修改</option></select></label>
          </div>
          <div class="query-actions">
            <button type="button" @click="recent">近 24 小时</button><button type="button" @click="shortcut(1)">今天</button><button type="button" @click="shortcut(7)">近 7 天</button>
            <button type="button" @click="resetFilters">重置</button><button type="submit">查询</button>
          </div>
        </form>
        <div v-else-if="filtersActive" class="filter-summary">
          <span>{{[dateLabel,titleQuery,sender,categories[category],actions[action],({photo:'含图片',reply:'引用回复',edited:'已修改'} as Record<string,string>)[media]].filter(Boolean).join(' · ')}}</span>
          <button @click="resetFilters">清除筛选</button>
        </div>
        <div v-if="info.error || info.robot_error || info.gapHours || info.timeJobs || info.deadline_error || info.deadline_pending || info.overdue || reviewCount || reviewOnly || summary" class="summary">
          <span v-if="info.robot_error" role="alert">设备告警转发回执待核验</span>
          <span v-if="info.failures>=3" role="alert">已连续 {{info.failures}} 次同步失败</span>
          <span v-if="info.gapHours">待补拉约 {{info.gapHours}} 小时{{info.gap_error?' · 稍后重试':''}}</span>
          <span v-if="info.timeJobs">待核验时间 {{info.timeJobs}} 条</span>
          <span v-if="info.overdue">超时 {{info.overdue}} 条</span>
          <span v-if="info.deadline_error || info.deadline_pending">时限提醒待重试</span>
          <button v-if="reviewCount || reviewOnly" @click="reviewOnly=!reviewOnly">{{reviewOnly?'显示全部消息':'仅看待核对 · '+reviewCount}}</button>
          {{info.error||''}} {{summary}}
        </div>
        <div class="stream" ref="viewport" aria-label="群聊记录">
          <div class="stamp">{{dateLabel}} · {{displayed.length}} 条消息{{localOnly?(loading?' · 正在核对最新消息':' · 仅显示本地记录'):''}}
            <button v-if="archivedOnly || messages.some(m=>m.archivedField)" class="history-filter" @click="archivedOnly=!archivedOnly;reviewOnly=false">{{archivedOnly?'全部消息':'历史通告'}}</button>
            <span v-if="imageCount.total"> · 图片已加载 {{imageCount.ok}}/{{imageCount.total}}</span>
            <button v-if="imageCount.failed" class="history-filter" @click="failedImages.clear()">重试 {{imageCount.failed}} 张失败图片</button>
          </div>
          <button v-if="displayed.length>shown.length" class="older" @click="older">查看更早消息 · 剩余 {{displayed.length-shown.length}} 条</button>
          <p v-if="!displayed.length" class="empty">{{loading?'正在读取钉钉消息…':error?'暂未取得聊天记录':'所选范围内没有匹配的消息'}}</p>
          <article v-for="m in shown" :key="m.messageId" :class="{mine:m.mine}">
            <span class="avatar">{{(m.mine?'我':m.sender||'群').slice(-2)}}</span>
            <div class="message">
              <div class="meta"><strong>{{m.mine?'我':m.sender||'群成员'}}</strong><time :title="m.createTime">{{range?m.createTime:m.createTime.slice(11)}}</time>
                <span v-if="m.edits.length" class="edited">已修改</span>
                <span v-if="m.recall" class="edited">已撤回{{m.recall==='completed'?' · 已同步':m.recall==='ignored'?'':m.rolledBack?' · 已回退，飞书待核对':m.recall==='review'?' · 需人工核对':' · 处理中'}}</span>
                <span v-else-if="m.otherSource">仅浏览 · 本群未被指定为该类通告来源</span>
                <span v-else-if="m.outcome||m.intakeHint" :class="{edited:needsReview(m)}">{{outcomeLabel(m)}}</span>
                <span v-else-if="m.archivedField" :title="m.archivedField+' · 钉钉发送于 '+m.createTime">历史通告</span>
                <button class="history-filter" v-if="canBind && !m.recall && !m.otherSource && m.work && m.outcome==='review' && (m.timeField||m.reviewProof)" @click="openBinding(m)">去通告办理</button>
              </div>
              <div class="bubble">
                <blockquote v-if="m.quotedMessage"><b>{{m.quotedMessage.sender}} · {{m.quotedMessage.createTime}}</b>{{m.quotedMessage.text||'[引用消息]'}}</blockquote>
                <div v-if="bodyText(m)" class="text">{{bodyText(m)}}</div>
                <template v-for="i in m.images" :key="i">
                  <button v-if="!failedImages.has(image(m,i-1))" class="photo" @click="lightbox=image(m,i-1)">
                    <img loading="lazy" :src="image(m,i-1)" alt="查看群聊原图" @load="loadedImages.add(image(m,i-1))" @error="failedImages.add(image(m,i-1))">
                  </button>
                  <button v-else @click="failedImages.delete(image(m,i-1))">图片未加载，重试</button>
                </template>
                <details v-if="m.edits.length"><summary>查看修改前的内容</summary>
                  <div v-for="(e,j) in m.edits" :key="j"><small>{{e.detected}} 发现修改</small><div class="text">{{e.text||'[原附件]'}}</div></div>
                </details>
              </div>
            </div>
          </article>
        </div>
      </template>
      <div v-else class="empty pick"><MessagesSquare :size="43"/><h3>{{busy?'正在读取群列表…':groups.length?'选择一个群查看消息':canManage?'选择钉钉账号':'暂无可查看的监听群'}}</h3><p>可按日期浏览群消息、图片和引用回复。</p></div>
    </main>
    <dialog ref="sourceDialog" class="source-dialog" aria-label="通告来源群" @click.self="sourceDialog?.close()">
      <section class="settings source-panel">
        <header><h3>通告来源群</h3><button class="icon" title="关闭" @click="sourceDialog?.close()"><X :size="19"/></button></header>
        <div class="source-list-status">
          <span>{{busy?'正在读取群列表…':groups.length?'可选 '+groups.length+' 个群':'暂无可选群，请检查钉钉账号或刷新'}}</span>
          <button :disabled="busy" @click="refreshSourceGroups">刷新群列表</button>
        </div>
        <div class="source-row" v-for="work in sourceTypes" :key="work">
          <label :for="'source-'+work">{{work==='repair'?'检修通告':categories[work]}}</label>
          <button class="source-select" :id="'source-'+work" :aria-expanded="activeSource===work" @click="toggleSource(work)">
            <span>{{sourceLabel(work)}}</span><ChevronDown :size="16"/>
          </button>
          <div class="source-picker" v-if="activeSource===work" @keydown.esc.stop.prevent="toggleSource(work)">
            <label class="search"><Search :size="15"/><input v-model="sourceSearch" placeholder="搜索群名或群 ID" aria-label="搜索来源群"></label>
            <div class="source-options">
              <button :aria-pressed="!sourceDraft[work]" @click="pickSource(work,'')">不指定来源群</button>
              <button v-for="g in matchingSources" :key="g.id" :aria-pressed="sourceDraft[work]===g.id" @click="pickSource(work,g.id)">
                <span>{{g.label}}</span><small v-if="rules[g.id]">监听中</small>
              </button>
              <p v-if="!matchingSources.length && !busy">{{sourceSearch?'没有匹配的群':'暂无可选群'}}</p>
            </div>
          </div>
          <div v-if="sourceHint(work)" class="source-hint" :class="{ready:rules[sourceDraft[work]]}">
            {{sourceHint(work)}}
            <button v-if="groups.some(g=>g.id===sourceDraft[work])" :disabled="busy" @click="config(sourceDraft[work],true)">设置本群监听</button>
          </div>
        </div>
        <p>指定来源后，本群只处理分配给它的分类。可将多个分类分给同一群。点击「设置本群监听」可一次保存来源和处理规则。</p>
        <footer><span v-if="error" class="source-error" role="alert">{{error}}</span><button @click="sourceDialog?.close()">取消</button><button class="save" :disabled="busy" @click="saveSources()">保存来源</button></footer>
      </section>
    </dialog>
    <DingListenerSettings v-if="setting" :key="profile+':'+setting" :room="setting" :ea118-room="setting===ea118Room"
      :name="sourceGroups.find(g=>g.id===setting)?.label||setting" :rule="rules[setting]" :routes="sourceDraft"
      :types="sourceTypes" :labels="categories" :groups="sourceGroups" :busy="busy" :error="error"
      :from-sources="fromSources" :get-members="getMembers" :recall-ready="status[setting]?.recallReady" @cancel="cancelConfig" @save="save"/>
    <div v-if="lightbox" class="shade zoom" @click="lightbox=''"><img :src="lightbox" alt="群聊原图"><button class="icon" title="关闭原图" @click="lightbox=''"><X/></button></div>
    <div v-if="error||note" class="feedback" role="status" :class="{error:!!error}"><CircleCheck v-if="!error" :size="16"/>{{error||note}}<button class="icon" @click="error=note=''" title="关闭提示"><X :size="15"/></button></div>
    <dialog ref="dialog" class="auth" aria-labelledby="ding-login" @cancel.prevent="cancelLogin">
      <header><h2 id="ding-login">钉钉扫码登录</h2><button class="icon" title="关闭登录" @click="cancelLogin"><X :size="18"/></button></header>
      <template v-if="login?.state==='waiting' && login.url">
        <p>请用手机钉钉扫一扫，在手机上确认授权。</p>
        <div class="code"><NQrCode :size="208" :value="login.url"/></div>
        <p class="muted">仅授权给当前灯塔服务，请勿转发二维码。</p>
        <a :href="login.url" target="_blank" rel="noopener noreferrer" referrerpolicy="no-referrer">在此设备打开钉钉授权页</a>
      </template>
      <p v-else-if="login?.state==='starting'" role="status">正在获取钉钉授权码…</p>
      <template v-else>
        <p role="alert">{{login?.message||(login?.state==='expired'?'二维码已过期。':'未完成授权，请检查网络后重试。')}}</p>
        <button class="scan" @click="scan()">重新获取二维码</button>
      </template>
    </dialog>
  </div>
</template>
<style scoped>
.ding-chat .stream button.history-filter{display:inline-flex;margin-left:6px;min-height:26px;padding:2px 6px;color:var(--blue)}
.ding-chat .scan{color:#155ac5;background:#edf5ff;border-color:#c8dfff;font-size:13px;padding:5px 8px}
@media(min-width:761px) and (max-width:1180px){
  .ding-chat aside header{gap:3px}
  .ding-chat aside h2{font-size:17px;white-space:nowrap}
  .ding-chat aside button.scan{padding:5px;gap:4px}
}
.ding-chat .auth{margin:auto;position:fixed;inset:0;width:min(368px,94vw);max-height:94dvh;padding:20px;border:0;border-radius:16px;color:var(--ink);background:white;text-align:center}
.auth::backdrop{background:#0b23476b}
.ding-chat .auth header{display:flex;align-items:center;text-align:left;margin-bottom:14px}
.ding-chat .auth .code{display:flex;justify-content:center;margin:18px auto}
.ding-chat .auth a,.ding-chat .auth .scan{display:block;margin:16px auto 0;color:var(--blue)}
.ding-chat{--ink:#182b41;--muted:#60738a;--line:#dbe4ef;--blue:#1763ce;position:relative;display:grid;grid-template-columns:clamp(250px,24%,355px) minmax(0,1fr);width:100%;height:calc(100dvh - 156px);min-height:380px;color:var(--ink);background:#fff;border:1px solid var(--line);border-radius:12px;overflow:hidden;font-size:14px;line-height:1.5}
.ding-chat *{box-sizing:border-box}.ding-chat :is(h2,h3,h4,p,blockquote){margin:0}.ding-chat h2{font-size:19px;flex:1}.ding-chat h3{font-size:17px}.ding-chat h4{font-size:15px;margin:16px 0 6px}.ding-chat :is(button,input,select){font:inherit;color:inherit;min-width:0}
.ding-chat :is(button,input[type=date],select,.search){border:1px solid var(--line);border-radius:7px;background:#fff;display:flex;align-items:center;gap:6px;padding:6px 10px;min-height:34px}
.ding-chat button{cursor:pointer;justify-content:center;flex-shrink:0}.ding-chat button:hover{background:#edf5ff;color:var(--blue)}.ding-chat button:disabled{opacity:.55;cursor:default}
.ding-chat .icon{width:34px;padding:4px;background:transparent;border-color:transparent}.ding-chat .icon:hover{background:#eaf1fc}
.ding-chat small,.muted,.empty,.meta,.counts,.stamp,.settings p{color:var(--muted);font-size:13px}.ding-chat header,.tools,.counts,.meta,.feedback,.settings footer{display:flex;align-items:center;gap:8px}
.ding-chat aside,.ding-chat main{height:100%;min-width:0;min-height:0;display:flex;flex-direction:column;overflow:hidden}
.ding-chat aside{padding:14px 12px 0;border-right:1px solid var(--line);gap:12px}.ding-chat select{width:100%;display:block;text-overflow:ellipsis}.ding-chat .search{background:#f4f7fb;color:var(--muted);min-width:0}
.search input{background:transparent;border:none;padding:0;flex:1;outline:0;width:100%}.search:focus-within{border-color:var(--blue)}.counts{justify-content:space-between;padding:0 4px}
.ding-chat nav,.stream{overflow-y:auto;overscroll-behavior:contain;min-height:0;scrollbar-width:thin}
.group-row{display:flex;align-items:center;gap:2px;padding-right:4px;margin-bottom:3px;border-radius:8px}
.ding-chat nav .active{background:#e8f2ff;color:#124eac}
.ding-chat nav button{background:transparent;border:0}
.ding-chat nav .open-group{flex:1;padding:10px 5px 10px 8px;gap:8px;justify-content:flex-start;text-align:left}
.ding-chat .sort-tip{padding:0 4px;font-size:12px;color:var(--muted);line-height:1.4}
.group-row[data-pin-id]{user-select:none;-webkit-user-select:none;-webkit-touch-callout:none}
.ding-chat nav .pin-grip{width:34px;min-height:44px;padding:0;cursor:grab;color:var(--muted)}
.ding-chat nav.sorting{overflow-anchor:none}
.ding-chat nav.sorting .group-row[data-pin-id]:not(.dragging){transition:transform .14s ease}
.ding-chat nav .group-row.dragging{position:relative;z-index:2;background:#e6f1ff;box-shadow:inset 0 0 0 2px var(--blue),0 5px 12px #15376726}
.ding-chat nav .dragging button{cursor:grabbing}
@media(prefers-reduced-motion:reduce){.ding-chat nav.sorting .group-row[data-pin-id]:not(.dragging){transition:none}}
.entry small{white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.ding-chat nav .pin-group{width:66px;min-height:40px;padding:5px 2px;gap:3px;font-size:12px;color:var(--muted)}
.ding-chat nav .pin-group[aria-pressed=true]{color:var(--blue);font-weight:600}
.ding-chat nav button:hover{background:#daeaff;color:var(--blue)}
.ding-chat nav button:focus-visible{outline:2px solid var(--blue);outline-offset:-2px}
.symbol,.avatar{display:grid;place-items:center;border-radius:10px;background:#e7f2fc;color:#1f67b4;width:36px;height:36px;flex:none}
.active .symbol,.save{background:var(--blue);color:white}.entry{flex:1;display:grid;gap:3px;min-width:0}.entry b,.groupname h3{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.room{padding:13px 20px 9px}.groupname{min-width:0;flex:1}.tools{padding:3px 16px 12px;border-bottom:1px solid var(--line);gap:4px}
.tools .search{margin-left:auto;width:min(235px,38%)}.ding-chat .back{display:none}.summary{padding:6px 19px;font-size:13px;background:#fff7e8;color:#92530a}
.stream{position:relative;flex:1;background:#f3f6fa;padding:14px clamp(14px,3%,42px) 24px}
.stamp{text-align:center;margin:0 auto 20px;font-size:12px}.empty{margin:auto;text-align:center;padding:32px 14px}.pick h3{margin:12px auto 5px;color:var(--ink)}.pick svg{color:#7295c1}
.stream article{display:flex;gap:10px;align-items:flex-start;margin:0 0 23px}.stream .mine{flex-direction:row-reverse}.avatar{background:#dce5f4;border-radius:50%;font-size:13px;font-weight:600;color:#345884}.mine .avatar{background:#2260cb;color:#fff}
.message{max-width:min(77%,730px);min-width:0}.meta{font-size:12px;gap:10px;flex-wrap:wrap;margin-bottom:5px}.meta strong{font-size:13px;font-weight:500;color:#344e6d;overflow-wrap:anywhere}.mine .meta{flex-direction:row-reverse}.edited{color:#955505}
.bubble{border-radius:3px 13px 13px;padding:11px 15px;background:white;box-shadow:0 1px 3px #17395c0d;overflow-wrap:anywhere}.mine .bubble{border-radius:13px 3px 13px 13px;background:#dbeaff}
.text,.bubble blockquote{white-space:pre-wrap;line-height:1.7}.bubble blockquote{padding:8px 12px;margin:1px 0 8px;border-left:3px solid #9ab0cf;background:#3b639710;color:#50647c;font-size:13px}.bubble blockquote b,.cid{display:block;overflow-wrap:anywhere}
.bubble details{border-top:1px solid var(--line);margin-top:9px;padding-top:6px;font-size:13px}.bubble summary{color:var(--blue);cursor:pointer}.bubble .photo{padding:0;border:0;background:none;display:inline-block;max-width:100%;vertical-align:middle;cursor:zoom-in}
.photo img{display:block;width:min(270px,52vw);height:190px;object-fit:contain;border-radius:5px;background:#e8edf4}
.shade{position:absolute;inset:0;background:#19334f40;display:flex;justify-content:flex-end;z-index:4}.settings{background:#fff;padding:20px;width:min(420px,100%);overflow:auto}.settings header{justify-content:space-between;margin-bottom:18px}.settings p{margin:6px 0 10px}.settings label{display:flex;align-items:center;gap:6px;padding:8px 0}.settings input{width:16px;height:16px;accent-color:var(--blue)}.settings select{height:124px}.settings footer{position:sticky;bottom:-20px;justify-content:flex-end;background:white;padding:14px 0;border-top:1px solid var(--line);margin-top:14px}.settings .save{color:white;background:#1763ce}
.zoom{position:fixed;background:#09162be6;z-index:1001;align-items:center;justify-content:center;cursor:zoom-out}.zoom img{max-height:94%;max-width:96%;object-fit:contain}.zoom .icon{position:absolute;right:12px;top:12px;background:white}
.feedback{position:absolute;bottom:12px;left:50%;transform:translateX(-50%);z-index:8;padding:6px 10px 6px 14px;border:1px solid #a5d6cf;border-radius:9px;background:#effefa;color:#176d58;max-width:96%;width:max-content;box-shadow:0 4px 14px #04224813}.feedback.error{color:#a02d32;border-color:#fbcdcd;background:#fff5f5}
.ding-chat .stream .avatar{color:#245da1!important;background:#e0eaf7!important}
.ding-chat .settings footer button.save{background:#175bc2!important;border-color:#175bc2!important;color:#fff!important}
.source-hint.ready{color:#266653}
.settings footer{z-index:3}
.ding-chat button.source-entry{width:100%;color:var(--blue);background:#f0f6ff;border-color:#d2e2fb;padding:7px 10px;font-size:13px;font-weight:600}
.source-entry span{margin-left:auto;font-size:12px;font-weight:400}
.ding-chat .source-dialog{position:fixed;inset:0;margin:auto;border:none;max-width:none;max-height:none;width:min(510px,96vw);padding:0;border-radius:14px;color:var(--ink);background:white;box-shadow:0 14px 60px #031c4033}
.ding-chat .source-dialog::backdrop{background:#11294e55}
.ding-chat .source-panel{width:100%;max-height:94dvh;padding:18px 20px 20px;overscroll-behavior:contain}
.source-error{flex:1;font-size:12px;overflow-wrap:anywhere;color:#a21a2f}
.source-row{display:grid;grid-template-columns:6em minmax(0,1fr);align-items:center;gap:4px 10px;padding:9px 0;border-bottom:1px solid #edf1f7}
.source-row label{font-weight:600}
.source-list-status{display:flex;align-items:center;justify-content:space-between;gap:8px;color:var(--muted);font-size:13px}
.ding-chat .source-select,.ding-chat .source-options button{width:100%;min-width:0;justify-content:space-between;text-align:left;gap:8px}
.source-select span,.source-options span{overflow-wrap:anywhere;min-width:0}
.source-select svg,.source-options small{flex-shrink:0}
.source-picker{grid-column:1/-1;min-width:0;border:1px solid var(--line);border-radius:9px;padding:8px;background:#f6f9fe}
.source-options{max-height:min(240px,34dvh);overflow:auto;overscroll-behavior:contain;margin-top:6px}
.ding-chat .source-options button{border:0;min-height:38px;margin-block:2px;white-space:normal}
.ding-chat .source-options button[aria-pressed=true],.ding-chat .source-select[aria-expanded=true]{color:var(--blue);background:#e7f1ff}
.source-hint{grid-column:2;display:flex;align-items:center;justify-content:space-between;gap:4px;flex-wrap:wrap;color:#95540b;font-size:12px}
.source-hint button{color:var(--blue);padding:2px 6px;min-height:28px;font-size:12px}
.source-panel footer{margin-top:0}
@media(max-width:760px){.source-row{padding:6px 0}.ding-chat .source-panel{padding:14px 14px 20px}}
.ding-chat .summary{display:flex;align-items:center;flex-wrap:wrap;gap:8px;background:#eef6ff;color:#335a86}
.ding-chat .summary button{min-height:28px;padding:3px 9px;background:#fff7ec;color:#905010}
.reader-note{position:absolute;width:1px;height:1px;overflow:hidden;clip-path:inset(50%)}
.ding-chat .stream .mine .avatar{color:#fff!important;background:#2260cb!important}
.ding-chat .stream .meta strong{color:#344e6d!important}
.ding-chat .tools .search input,.ding-chat aside .search input{height:24px!important;min-height:0!important}
@media(min-width:761px){.ding-chat .room button.back{display:none!important}}
.rotating{animation:turn 1.5s linear infinite}@keyframes turn{to{transform:rotate(360deg)}}
@media(max-width:760px){
.ding-chat{height:calc(100dvh - 126px);grid-template-columns:minmax(0,1fr);min-height:330px}.ding-chat aside{border:0}.ding-chat .back{display:flex}
.ding-chat:not(.conversation) main,.ding-chat.conversation aside{display:none}.room{padding:10px 8px;gap:3px}.room h3{font-size:15px}.room small{font-size:11px}.room button{font-size:12px;padding:5px}
.tools{padding:0 7px 9px;flex-wrap:wrap}.tools .search{flex:1;min-width:90px}.ding-chat .tools input[type=date]{width:127px;font-size:13px;padding:4px}.ding-chat .tools button{width:28px}.stream{padding:12px 10px}.stream article{gap:7px}.message{max-width:calc(100% - 45px)}.avatar{height:30px;width:30px}.bubble{padding:9px 11px}.text{font-size:14px}.meta{gap:6px}
}
.ding-chat .tools .filter-toggle,.ding-chat .tools .one-day{width:auto;padding:5px 9px}
.ding-chat .filter-toggle.on,.ding-chat .query-actions button[type=submit]{background:var(--blue);border-color:var(--blue);color:white}
.query-panel{padding:12px 16px;border-bottom:1px solid var(--line);overflow:auto;flex:none;max-height:min(48dvh,350px)}
.date-fields,.query-fields{display:grid;gap:10px;grid-template-columns:repeat(2,minmax(0,1fr));margin-bottom:10px}
.query-fields{grid-template-columns:repeat(auto-fit,minmax(126px,1fr))}
.query-panel label{font-size:13px;color:var(--muted);min-width:0}
.ding-chat .query-panel :is(input,select){width:100%;background:white;min-width:0;height:36px;border:1px solid var(--line);border-radius:7px;padding:4px 8px;margin-top:3px;font-size:14px;color:var(--ink)}
.query-actions,.filter-summary{display:flex;align-items:center;gap:6px;flex-wrap:wrap}
.query-actions button:nth-child(3){margin-left:auto}
.filter-summary{padding:5px 14px;background:#eef6ff;color:#32577e;font-size:13px;justify-content:space-between}
.filter-summary span{min-width:0;flex:1;overflow-wrap:anywhere}
.ding-chat .filter-summary button{border:none;background:transparent;color:var(--blue);padding:3px}
.ding-chat .stream .older{margin:0 auto 12px;color:var(--blue)}
@media(max-width:760px){
 .query-panel{padding:8px;max-height:42dvh}.date-fields{grid-template-columns:1fr;gap:4px}
 .date-fields label{display:grid;align-items:center;grid-template-columns:72px minmax(0,1fr)}
 .query-fields{grid-template-columns:repeat(2,minmax(0,1fr));gap:5px 8px}
 .query-actions{position:sticky;bottom:-8px;background:white;padding:6px 0}
 .ding-chat .tools .search{width:100%;flex:1 1 124px}
 .ding-chat .query-actions button{padding:5px 7px;font-size:13px}
}
</style>
