<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue';
import { Check, ChevronDown, X } from 'lucide-vue-next';

type Member = { id:string; name:string; bot?:boolean };
export type ListenerRule = {
  time:boolean; approval:boolean; photos:boolean; events:boolean; deadlines?:boolean;
  recalls?:boolean; forward:boolean; notices:boolean; publishers:string[]; approvers:string[];
  allPublishers?:boolean; allApprovers?:boolean; assignedOnly?:boolean; ea118Private?:boolean;
};
const props=defineProps<{
  room:string; name:string; rule?:ListenerRule; routes:Record<string,string>; ea118Room?:boolean;
  types:string[]; labels:Record<string,string>; groups:{id:string;label:string}[];
  busy:boolean; error:string; fromSources:boolean; recallReady?:boolean|null;
  getMembers:(cid:string,signal:AbortSignal,refresh:boolean)=>Promise<Member[]>;
}>();
const emit=defineEmits<{cancel:[]; save:[rule:ListenerRule|null,sources:Record<string,string>]}>();
const dialog=ref<HTMLDialogElement>();
const abort=new AbortController();
onMounted(()=>dialog.value?.showModal());
onBeforeUnmount(()=>{abort.abort();dialog.value?.close()});
const monitoring=ref(!!props.rule||props.fromSources);
const privateRobot=ref(props.rule?.ea118Private ?? (!props.rule || !!(props.rule.time||props.rule.events||props.rule.notices)));
const draft=ref<ListenerRule>({
  time:props.fromSources, approval:false, photos:false, events:false, forward:false, notices:false,
  ...props.rule, publishers:[...(props.rule?.publishers||[])],approvers:[...(props.rule?.approvers||[])],
  deadlines:props.rule?.deadlines??!!props.rule?.events,recalls:props.rule?.recalls??true
});
const selected=ref(props.types.filter(k=>props.routes[k]===props.room));
const unassigned=computed(()=>props.types.filter(k=>!props.routes[k]||props.routes[k]===props.room));
const fallback=ref(!selected.value.length&&!!props.rule&&!props.rule.assignedOnly);
const active=computed(()=>fallback.value?unassigned.value:selected.value);
const event=computed(()=>active.value.includes('event'));
const normal=computed(()=>active.value.filter(k=>k!=='event'));
const permit=computed(()=>normal.value.some(k=>k!=='power'));
const label=(k:string)=>k==='repair'?'检修通告':props.labels[k];
const otherRoom=(k:string)=>props.routes[k]&&props.routes[k]!==props.room;
function toggle(k:string){
  fallback.value=false;
  selected.value=selected.value.includes(k)?selected.value.filter(v=>v!==k):[...selected.value,k];
}
const outgoing=computed(()=>{
  const routes={...props.routes};
  for(const k of props.types){
    if(routes[k]===props.room)delete routes[k];
    if(!fallback.value&&selected.value.includes(k))routes[k]=props.room;
  }
  return routes;
});
const moved=computed(()=>selected.value.filter(otherRoom).map(k=>label(k)+'将从「'+
  (props.groups.find(g=>g.id===props.routes[k])?.label||'原群')+'」移入本群'));
const actions=computed(()=>{
  const v=draft.value;
  const events=event.value&&v.events, notices=!!normal.value.length&&v.notices;
  return {events,notices,forward:events&&v.forward,recalls:(events||notices)&&!!v.recalls,
    time:!!active.value.length&&v.time,deadlines:event.value&&!!v.deadlines,
    photos:!!normal.value.length&&v.photos,approval:permit.value&&v.approval};
});
const auto=computed(()=>Object.values(actions.value).some(Boolean));
const invalid=computed(()=>{
  if(!monitoring.value||!auto.value)return '';
  if(!draft.value.allPublishers&&!draft.value.publishers.length)return '请选择发布人，或选择全部群成员。';
  if(actions.value.approval&&!draft.value.allApprovers&&!draft.value.approvers.length)return '请选择阿里确认人，或选择全部群成员。';
  return '';
});
function save(){
  if(props.busy||invalid.value)return;
  if(!monitoring.value){emit('save',null,{...props.routes});return}
  emit('save',{...actions.value,assignedOnly:!fallback.value,allPublishers:auto.value&&!!draft.value.allPublishers,
    ...(props.ea118Room?{ea118Private:privateRobot.value}:{}),
    publishers:draft.value.allPublishers?[]:draft.value.publishers,
    allApprovers:actions.value.approval&&!!draft.value.allApprovers,
    approvers:actions.value.approval&&!draft.value.allApprovers?draft.value.approvers:[]},outgoing.value);
}

type Role='publishers'|'approvers';
const role=ref<Role>(),query=ref(''),members=ref<Member[]>(),loading=ref(false),memberError=ref('');
const limit=ref(50);
const roles=computed<Role[]>(()=>actions.value.approval?['publishers','approvers']:['publishers']);
const allKey={publishers:'allPublishers',approvers:'allApprovers'} as const;
const specified=computed(()=>roles.value.filter(r=>!draft.value[allKey[r]]));
const roleLabel={publishers:'发布人',approvers:'确认人'};
const choices=computed(()=>{
  const needle=query.value.trim().toLowerCase();
  return (members.value||[]).filter(m=>(role.value!=='approvers'||!m.bot)&&(m.name+' '+m.id).toLowerCase().includes(needle));
});
const names=computed(()=>new Map((members.value||[]).map(m=>[m.id,m.name])));
function pick(r:Role){
  role.value=role.value===r?undefined:r;
  query.value='';limit.value=50;
  if(role.value&&!members.value)void load();
}
async function load(refresh=false){
  if(loading.value)return;
  loading.value=true;memberError.value='';
  try{members.value=await props.getMembers(props.room,abort.signal,refresh)}
  catch(e){if(!abort.signal.aborted)memberError.value=e instanceof Error?e.message:'读取群成员失败'}
  finally{loading.value=false}
}
watch(query,()=>limit.value=50);
watch(specified,value=>{if(role.value&&!value.includes(role.value))role.value=undefined});
watch([monitoring,auto,specified],()=>{
  if(monitoring.value&&auto.value&&specified.value.some(r=>draft.value[r].length)&&!members.value)void load();
},{immediate:true});
</script>

<template>
  <Teleport to="body"><dialog ref="dialog" class="listener" aria-labelledby="listener-title" @cancel.prevent="!busy&&emit('cancel')" @click.self="!busy&&emit('cancel')">
    <div class="editor">
      <header><div><h3 id="listener-title">监听设置</h3><strong>{{name}}</strong></div>
        <button :disabled="busy" aria-label="关闭监听设置" @click="emit('cancel')"><X :size="19"/></button>
      </header>
      <div class="scroll">
        <label class="master"><span><b>监听本群</b><small>每 15 秒检查新消息，每分钟复查近 60 分钟</small></span>
          <input type="checkbox" role="switch" aria-label="监听本群" v-model="monitoring"></label>
        <p v-if="!monitoring">关闭后停止本群自动拉取和处理，已保存的历史消息保留。</p>
        <template v-else>
          <section v-if="ea118Room">
            <label class="master"><span><b>EA118 设备告警转发</b><small>按 I3 新增通告格式，发给李世龙和飞书「值班手机群」。</small></span>
              <input type="checkbox" role="switch" aria-label="EA118 设备告警转发" v-model="privateRobot"></label>
            <p>仅转发已核验机器人的设备告警，不建单、不写多维表。天气通知仅供查看。</p>
          </section>
          <section>
            <div class="line"><h4>处理哪些通告</h4>
              <button class="plain" @click="selected=[];fallback=false;privateRobot=false">仅保存消息</button></div>
            <p>可以多选。只选事件通告时，其余消息仅保留在聊天记录里。</p>
            <div class="kinds">
              <button v-for="k in types" :key="k" :aria-pressed="active.includes(k)" @click="toggle(k)">
                <Check v-if="active.includes(k)" :size="14"/>{{label(k)}}
              </button>
            </div>
            <label v-if="fallback||(!selected.length&&unassigned.length)" class="option">
              <input type="checkbox" v-model="fallback">处理未指定来源的分类（{{unassigned.length}} 类）</label>
            <p v-for="hint in moved" :key="hint" class="warn">{{hint}}</p>
            <p v-if="!active.length">{{ea118Room&&privateRobot?'仅转发设备告警，其他消息只保存。':'当前仅保存消息，不会自动建单、回填或发送提醒。'}}</p>
          </section>
          <section v-if="active.length">
            <h4>自动处理</h4>
            <label class="option"><input type="checkbox" v-model="draft.time"><span>回填实际发送时间<small>校正已匹配的通告及关联台账，不新建、不重发。</small></span></label>
            <template v-if="event">
              <label class="option"><input type="checkbox" v-model="draft.events"><span>自动接入事件通告<small>同步首报、更新、结束和原文修改。I2 仅在本地显示，不自动上传或群发。</small></span></label>
              <label v-if="draft.events" class="option nested"><input type="checkbox" v-model="draft.forward">转发 I3 通告到飞书 I3 事件群</label>
              <label class="option"><input type="checkbox" v-model="draft.deadlines"><span>事件超时与更正提醒<small>实时私信本楼主管、值班账号及李世龙。昨日仍超时的通告进入每日汇总。</small></span></label>
            </template>
            <template v-if="normal.length">
              <label class="option"><input type="checkbox" v-model="draft.notices"><span>自动接入{{normal.length===1?label(normal[0]!):'所选非事件通告'}}<small>新通告按楼栋发送飞书个人通知。已有通告只核对关联和时间，不重复发送。</small></span></label>
              <label class="option" v-if="permit"><input type="checkbox" v-model="draft.approval"><span>核验阿里许可回复<small>确认人须引用原通告并明确同意。发布人和确认人可以重叠，但不能确认自己发布的通告。</small></span></label>
              <label class="option"><input type="checkbox" v-model="draft.photos"><span>追加现场照片<small>按原通告引用或图片中的通告全名匹配。</small></span></label>
            </template>
            <label v-if="actions.events||actions.notices" class="option"><input type="checkbox" v-model="draft.recalls"><span>同步钉钉撤回<small>首条删除，更新或结束回退，同步撤回对应飞书消息。存在后续操作时转人工核对。</small>
              <small v-if="draft.recalls&&recallReady===false" class="warn">撤回监听尚未就绪，正在重连。</small></span></label>
            <details v-if="actions.deadlines"><summary>查看事件超时规则</summary><p>首报、前两次更新分别限 2、5、10 分钟。第三次起 I2 限 15 分钟、I3 限 30 分钟。第四次起从上次更新发送时间算起。</p></details>
          </section>
          <template v-if="auto">
          <section v-for="r in roles" :key="r" :aria-label="r==='publishers'?'发布人范围':'阿里确认人范围'">
            <h4>{{r==='publishers'?'发布人范围':'阿里确认人范围'}}</h4>
            <div class="modes" role="group" :aria-label="roleLabel[r]+'范围'">
              <button :aria-pressed="!!draft[allKey[r]]" @click="draft[allKey[r]]=true"><Check v-if="draft[allKey[r]]" :size="14"/>全部群成员</button>
              <button :aria-pressed="!draft[allKey[r]]" @click="draft[allKey[r]]=false"><Check v-if="!draft[allKey[r]]" :size="14"/>指定{{roleLabel[r]}}</button>
            </div>
            <p v-if="r==='publishers'">{{draft.allPublishers?'新成员和群内机器人也可触发自动处理。':'仅处理指定发布人的通告。'}}</p>
            <p v-else-if="draft.allApprovers" class="warn">群内所有真人成员均可确认他人发布的通告，包括新成员和非阿里人员。机器人不能确认。</p>
            <p v-else>仅指定人员可以确认他人发布的通告，机器人不可选。</p>
            <div v-if="!draft[allKey[r]]" class="people">
              <button class="picker" :aria-expanded="role===r" @click="pick(r)">
                <b>{{r==='approvers'?'阿里确认人':'发布人'}} · {{draft[r].length}} 人</b>
                <span>{{role===r?'收起':'选择'+roleLabel[r]}} <ChevronDown :size="14"/></span>
              </button>
              <div class="tags" v-if="draft[r].length">
                <button v-for="id in draft[r]" :key="id" @click="draft[r]=draft[r].filter(v=>v!==id)" :title="'移除 '+(names.get(id)||id)">
                  {{names.get(id)||'账号尾号 '+id.slice(-6)}}<X :size="12"/></button>
              </div>
              <div v-if="role===r">
                <div class="line"><input class="query" v-model="query" type="search" placeholder="搜索群昵称或账号" :aria-label="'搜索'+roleLabel[r]">
                  <button class="plain" :disabled="loading" @click="load(true)">刷新名单</button></div>
                <div class="roster" :aria-busy="loading">
                  <label v-for="m in choices.slice(0,limit)" :key="m.id" class="option">
                    <input type="checkbox" v-model="draft[r]" :value="m.id" :aria-label="m.name+' '+roleLabel[r]">
                    <span>{{m.name}} <small>{{m.bot?'机器人 · ':''}}账号尾号 {{m.id.slice(-6)}}</small></span>
                  </label>
                  <button class="plain" v-if="limit<choices.length" @click="limit+=50">显示更多（共 {{choices.length}} 人）</button>
                  <p v-if="!choices.length&&!loading&&!memberError">没有匹配的成员</p>
                </div>
              </div>
            </div>
          </section>
          <p v-if="loading&&specified.length" role="status">正在读取群成员，可继续配置其他选项…</p>
          <p v-if="memberError&&specified.length" class="warn">{{memberError}} <button class="plain" @click="load(true)">重试</button></p>
          </template>
        </template>
      </div>
      <footer>
        <p v-if="error||invalid" role="alert" class="warn">{{error||invalid}}</p>
        <p v-else-if="monitoring&&auto">保存后对新消息生效，匹配不唯一时留待人工核对。</p>
        <div class="line"><span>{{!monitoring?'停止监听':auto?'自动处理 '+active.length+' 类通告':ea118Room&&privateRobot?'仅转发设备告警':'仅保存群消息'}}</span>
          <button :disabled="busy" @click="emit('cancel')">取消</button>
          <button class="primary" :disabled="busy||!!invalid" @click="save">{{busy?'正在保存…':'保存设置'}}</button>
        </div>
      </footer>
    </div>
  </dialog></Teleport>
</template>
<style scoped>
.listener{--accent:#1b5cd6;--edge:#dce5f1;--muted:#536780;position:fixed;inset:0;margin:auto;width:min(570px,96vw);max-width:96vw;max-height:94dvh;padding:0;border:0;border-radius:16px;box-shadow:0 16px 52px #0f27463d;background:#fff;color:#17283f;font-size:14px;line-height:1.5}
.listener::backdrop{background:#0c233e66}
.editor{display:flex;flex-direction:column;max-height:94dvh}
.editor *{box-sizing:border-box}
.editor :is(h3,h4,p){margin:0}
.editor h3{font-size:18px}
.editor h4{font-size:15px}
.editor header,.editor footer{padding:15px 22px;flex:none}
.editor header,.editor .line,.master,.editor .picker,.picker span{display:flex;align-items:center;justify-content:space-between;gap:8px}
.editor header{border-bottom:1px solid var(--edge)}
.editor header strong{display:block;color:var(--muted);overflow-wrap:anywhere;font-weight:500;margin-top:2px}
.editor .scroll{overflow:auto;overscroll-behavior:contain;min-height:0;padding:16px 22px;scrollbar-width:thin}
.editor section{padding-top:15px}
.editor section+section{margin-top:12px;border-top:1px solid var(--edge)}
.editor .master{background:#f0f6ff;border-radius:10px;padding:13px 14px;cursor:pointer}
.editor small,.editor p{display:block;font-size:12px;color:var(--muted);font-weight:400;line-height:1.6}
.editor p{margin:4px 0 8px}
.editor .warn{color:#953819}
.editor summary{font-size:12px;color:var(--accent);cursor:pointer}
.editor button{display:inline-flex;align-items:center;justify-content:center;gap:4px;color:#324a66;font:inherit;background:white;border:1px solid #d5e0ee;padding:7px 12px;min-height:36px;cursor:pointer;border-radius:8px}
.editor button:hover:not(:disabled){background:#edf5ff}
.editor button:disabled{opacity:.52;cursor:default}
.editor :is(button,input):focus-visible{outline:2px solid #3070da;outline-offset:2px}
.editor header button{padding:6px;border:0}
.editor .plain{font-size:13px;color:var(--accent);min-height:30px;border:none;padding:4px 5px;flex-shrink:0}
.editor button[aria-pressed=true]{background:#edf4ff;color:#164fb9;border-color:#87aef9;font-weight:600}
.kinds,.modes{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:6px}
.editor .kinds button{padding:6px 1px;font-size:13px}
.editor .modes{grid-template-columns:repeat(2,minmax(0,1fr));margin:9px 0}
.editor .option{display:flex;gap:10px;align-items:flex-start;padding:8px 2px;cursor:pointer;overflow-wrap:anywhere}
.editor .option.nested{margin-left:25px;color:#344c6d}
.editor input[type=checkbox]{width:17px;height:17px;flex:none;margin:2px 0 0;accent-color:var(--accent);cursor:pointer}
.master input[role=switch]{appearance:none;position:relative;width:40px;height:23px;border:0;background:#95a5ba;border-radius:18px}
.master input:checked{background:var(--accent)}
.master input:before{content:"";display:block;position:absolute;top:3px;left:3px;width:17px;height:17px;background:white;border-radius:50%}
.master input:checked:before{left:20px}
.editor .people{padding:10px 12px;border:1px solid var(--edge);border-radius:10px;margin:8px 0}
.editor .picker{justify-content:space-between;width:100%;padding:0;border:0;font-size:13px}
.picker span{color:var(--accent)}
.tags{display:flex;flex-wrap:wrap;gap:5px;margin-bottom:5px}
.editor .tags button{background:#edf4ff;color:#234a94;min-height:28px;padding:3px 7px;font-size:12px;overflow-wrap:anywhere}
.editor input.query{padding:7px 9px;flex:1;min-width:0;border:1px solid var(--edge);border-radius:6px;color:inherit;background:white;font:inherit}
.roster{max-height:230px;overflow:auto;overscroll-behavior:contain;scrollbar-width:thin}
.roster .option{border-bottom:1px solid #edf1f8;align-items:center}
.editor footer{border-top:1px solid var(--edge);padding-block:9px 13px}
.editor footer span{color:var(--muted);font-size:12px;margin-right:auto}
.editor footer button{flex-shrink:0}
.editor button.primary,.editor button.primary:hover:not(:disabled){color:white;background:var(--accent);border-color:var(--accent)}
@media(max-width:560px){
  .listener{max-width:100vw;width:100%;margin:auto 0 0;border-radius:16px 16px 0 0}
  .editor :is(header,footer,.scroll){padding-inline:15px}
  .editor footer{padding-bottom:max(12px,env(safe-area-inset-bottom))}
  .editor .kinds{grid-template-columns:repeat(3,minmax(0,1fr))}
  .editor button{min-height:40px}
  .editor .option{padding-block:10px}
  .editor input.query{font-size:16px}
}
</style>
