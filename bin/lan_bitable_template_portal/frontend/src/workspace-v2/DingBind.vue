<script setup lang="ts">
import {ref,computed,watch,nextTick} from 'vue';
import {Link2,X} from 'lucide-vue-next';
import {requestJson} from './client';
type Row=Record<string,any>;
const props=defineProps<{work?:string;focusReview?:string|null}>();
const emit=defineEmits(['changed']);
const modal=ref<HTMLDialogElement>(),busy=ref(false),error=ref(''),info=ref('');
const profile=ref(''),cid=ref(''),date=ref(new Date(Date.now()+28800000).toISOString().slice(0,10));
const groups=ref<Row[]>([]),messages=ref<Row[]>([]),targets=ref<Row[]>([]),selected=ref<Row>(),preview=ref<Row>();
const query=ref(''),page=ref(1),total=ref(0),line=ref(-1),target=ref('');
const base='/api/dingtalk-messages/';
const labels:Row={start:'开始',update:'更新',end:'结束'};
const mode=ref('all'), checked=ref<string[]>([]), focusMid=ref(''), decision=ref('');
const eligible=computed(()=>messages.value.filter(m=>m.work&&!m.otherSource&&!m.recall&&(!props.work||props.work==='all'||m.work===props.work)));
const visible=computed(()=>eligible.value.filter(m=>mode.value==='all' || m.outcome===mode.value)
 .sort((a,b)=>Number(b.messageId===focusMid.value)-Number(a.messageId===focusMid.value)));
const selectable=computed(()=>visible.value.filter(m=>m.reviewProof && m.outcome===(mode.value==='ignored'?'ignored':'review')));
const chosen=computed(()=>selectable.value.filter(m=>checked.value.includes(m.messageId)));
watch([mode,cid,date],()=>{checked.value=[];decision.value=''});
function selectAll(){checked.value=selectable.value.slice(0,100).map(m=>m.messageId)}
async function decide(){
 const items=chosen.value.map(m=>({mid:m.messageId,proof:m.reviewProof}));
 if(!items.length || !decision.value)return;
 const r=await api('binding-review',{profile:profile.value,cid:cid.value,items,decision:decision.value});
 for(const m of chosen.value)m.outcome=r.outcome;
 info.value=(r.outcome==='ignored'?'已忽略 ':'已恢复 ')+r.count+' 条。';
 checked.value=[];decision.value='';
}
const showTime=(v:number)=>v?new Date(v+28800000).toISOString().slice(0,19).replace('T',' '):'未填写';
function api(path:string,data?:Row){
 return requestJson(base+path,{cache:'no-store',timeoutMs:90000,...(data?{method:'POST',body:JSON.stringify(data)}:{})}) as Promise<Row>;
}
async function run(f:()=>Promise<void>){
 if(busy.value)return;
 busy.value=true;error.value=info.value='';
 try{await f()}catch(e){error.value=e instanceof Error?e.message:'核对失败，请重试。'}finally{busy.value=false}
}
function back(){preview.value=undefined;selected.value=undefined;targets.value=[];query.value='';target.value='';line.value=-1;error.value=''}
async function history(){
 back();messages.value=[];checked.value=[];decision.value='';
 if(!cid.value||!date.value)return;
 const r=await api('history?'+new URLSearchParams({profile:profile.value,cid:cid.value,day:date.value}));
 messages.value=r.messages;
 if(r.localOnly)info.value='暂时只能查看本地记录，提交前将重新核对原群消息。';
}
function open(focus?:Row){
 mode.value=focus?'review':'all';focusMid.value=focus?.mid||'';
 if(focus){cid.value=focus.cid;date.value=focus.day}
 modal.value?.showModal();
 void run(async()=>{
   back();groups.value=[];messages.value=[];
   const r=await api('settings');profile.value=r.profile;
   if(focus&&r.profile!==focus.profile)throw Error('钉钉账号已切换，请重新选择原消息。');
   if(!profile.value)throw Error('请先在「钉钉群消息」扫码登录并选择账号。');
   groups.value=(await api('groups?'+new URLSearchParams({profile:profile.value}))).groups;
   const assigned=props.work&&r.sources?.[props.work];
   if(assigned){
     groups.value=groups.value.filter(g=>g.id===assigned);
     if(!groups.value.length){cid.value='';throw Error('指定来源群已不可用，请在「钉钉群消息」重新选择。')}
     cid.value=assigned;
   }
   const active=groups.value.filter(g=>r.rules?.[g.id]);
   if(!groups.value.some(g=>g.id===cid.value))cid.value=active.length===1?active[0].id:'';
   await history();
   if(focus&&!visible.value.some(m=>m.messageId===focus.mid)){
     mode.value='all';info.value='这条消息的处理状态已变化，请重新核对。';
   }
 });
}
watch(()=>props.focusReview,async key=>{
 if(!key)return;
 await nextTick();
 try{
   const raw=sessionStorage.getItem('ding-review-focus');
   const focus=raw&&JSON.parse(raw);
   if(focus?.key===key && (props.work==='all'||focus.work===props.work)){
     sessionStorage.removeItem('ding-review-focus');open(focus);
   }
 }catch{ /* The regular binding entry remains available. */ }
},{immediate:true});
const args=()=>({profile:profile.value,cid:cid.value,mid:selected.value?.messageId,target:target.value,line:line.value});
async function find(n=1){
 preview.value=undefined;targets.value=[];
 const r=await api('binding-targets',{...args(),q:query.value,page:n});
 targets.value=r.items;page.value=n;total.value=r.total;
 info.value=(r.warnings||[]).join(' ');
}
async function check(id:string,i=-1){
 target.value=id;line.value=i;preview.value=undefined;
 preview.value=await api('binding-preview',args());
}
async function apply(){
 const r=await api('binding-apply',{...args(),proof:preview.value?.proof,confirm:true});
 if(r.done){if(selected.value)selected.value.outcome='synced';back();info.value=r.message;emit('changed')}
}
</script>
<template>
  <button type="button" class="bind-entry" @click="open()"><Link2 :size="15"/>绑定钉钉通告</button>
  <Teleport to="body">
    <dialog ref="modal" class="bind-pane" aria-label="钉钉时间核对" @cancel="busy&&$event.preventDefault()">
      <header><strong>钉钉时间核对</strong><button type="button" :disabled="busy" aria-label="关闭核对" @click="modal?.close()"><X :size="17"/></button></header>
      <p v-if="error" role="alert">{{error}}</p><p v-if="info" role="status">{{info}}</p>
      <fieldset :disabled="busy">
        <template v-if="!selected">
          <div class="bar">
            <select aria-label="选择钉钉群" data-native-select v-model="cid" @change="run(history)">
              <option value="">选择钉钉群</option><option v-for="g in groups" :key="g.id" :value="g.id">{{g.name}}</option>
            </select>
            <input type="date" v-model="date" aria-label="钉钉发送日期" @change="run(history)"/>
            <select aria-label="处理状态" v-model="mode" data-native-select><option value="all">全部通告</option><option value="review">待核对</option><option value="ignored">已忽略</option></select>
            <button type="button" @click="run(history)">刷新</button>
          </div>
          <p v-if="!busy">{{cid?('当前类型共 '+visible.length+' 条，选择一条群消息匹配已有通告。'):'选择群和日期，按钉钉原消息发送时间核对。'}}</p>
          <div class="bar" v-if="selectable.length && !decision">
            <button type="button" @click="selectAll">选中可处理项（最多 100 条）</button>
            <button type="button" v-if="checked.length" @click="checked=[]">清空</button>
            <button type="button" :disabled="!chosen.length" @click="decision=mode==='ignored'?'restore':'ignore'">{{mode==='ignored'?'恢复':'忽略'}} {{chosen.length}} 条</button>
          </div>
          <div class="bar" v-if="decision" role="alert">
            <p>{{decision==='ignore'?'暂停处理所选原文，消息修改后会重新核对。':'恢复到待核对列表。'}}不删除群消息，不修改多维记录。</p>
            <button type="button" @click="decision=''">取消</button><button class="confirm" type="button" @click="run(decide)">确认{{decision==='ignore'?'忽略':'恢复'}} {{chosen.length}} 条</button>
          </div>
          <div v-for="m in visible" :key="m.messageId" class="candidate" :class="{focused:m.messageId===focusMid}">
          <input v-if="selectable.includes(m)" type="checkbox" :aria-label="'选择 '+m.createTime+' '+m.sender" :value="m.messageId" v-model="checked" :disabled="!!decision||checked.length>=100&&!checked.includes(m.messageId)">
          <button type="button" class="row" :disabled="!!decision||!m.timeField||m.outcome==='ignored'" @click="run(async()=>{selected=m;await find()})">
            <b>{{m.createTime.slice(11)}} · {{labels[m.action]}} · {{m.sender}}　{{m.outcome==='ignored'?'已忽略':m.outcome==='synced'?'已核对':m.outcome==='review'?'待核对':''}}</b>
            <small v-if="!m.timeField">{{m.syncStage==='parse'?'原文要素不完整，请先核实原消息':'此阶段无独立时间字段，不能覆盖起止时间'}}</small>
            <span>{{m.text.split('【时间】')[0].slice(0,122)}}</span>
          </button>
          </div>
        </template>
        <template v-else>
          <div class="bar"><button type="button" @click="back">返回消息</button><b>{{selected.createTime}} · {{labels[selected.action]}}</b></div>
          <details><summary>{{selected.text.split('【时间】')[0].slice(0,106)}}</summary><pre>{{selected.text}}</pre></details>
          <template v-if="!preview">
            <form class="bar" @submit.prevent="run(()=>find())"><input aria-label="查找对应通告" placeholder="搜索已有通告名称、设备或记录编号" v-model.trim="query"/><button>查找</button></form>
            <button type="button" class="row" v-for="r in targets" :key="r.record_id" @click="run(()=>check(r.record_id))"><b>{{r.title}}</b><span>{{r.building}} · {{r.status}} · {{r.start_time}} · {{r.record_id}}</span></button>
            <div class="bar" v-if="!busy"><small>共 {{total}} 条</small><button type="button" :disabled="page<=1" @click="run(()=>find(page-1))">上一页</button><button type="button" :disabled="page*20>=total" @click="run(()=>find(page+1))">下一页</button></div>
          </template>
          <template v-else-if="!preview.done">
            <b>{{preview.target.title}}</b><p>{{preview.target.building}} · {{preview.target.record_id}}</p>
            <select v-if="preview.choices.length" data-native-select aria-label="选择进展序号" :value="line" @change="run(()=>check(target,Number(($event.target as HTMLSelectElement).value)))">
              <option disabled :value="-1">选择对应的进展时间</option>
              <option v-for="(t,i) in preview.choices" :value="i" :key="i">第 {{Number(i)+1}} 次 · {{t}}</option>
            </select>
            <p>{{preview.field}}　{{showTime(preview.old)}} → <b>{{preview.sent}}</b></p>
            <p v-for="l in preview.links" :key="l.record_id+l.field">{{l.label}} · {{l.field}}　{{showTime(l.value)}} → {{preview.sent}}</p>
            <p>只校正所列时间，保留计划与原文，不发送群消息。</p>
            <div class="bar"><button type="button" @click="preview=undefined">重新选择</button><button class="confirm" type="button" :disabled="!!preview.choices.length && line<0" @click="run(apply)">确认绑定并回填</button></div>
          </template>
          <p v-else>{{preview.message}}</p>
        </template>
      </fieldset>
      <p v-if="busy" role="status">正在核对记录…</p>
    </dialog>
  </Teleport>
</template>
<style scoped>
.bind-entry,.bind-pane :is(button,select,input){border:1px solid #d1ddec;border-radius:7px;background:#fff;color:#254568;min-height:34px;padding:6px 10px;font:inherit;cursor:pointer;max-width:100%}
.bind-entry,.bind-pane header,.bar{display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.bind-entry{font-size:14px;white-space:nowrap}
.bind-pane{width:min(720px,94vw);max-height:88dvh;overflow:auto;overscroll-behavior:contain;padding:0 18px 16px;background:white;border:0;border-radius:14px;color:#172e4d;margin:auto;font:14px/1.6 system-ui;overflow-wrap:anywhere}
.bind-pane::backdrop{background:#0d233f66}
.bind-pane header{position:sticky;top:0;justify-content:space-between;background:white;padding:14px 0;font-size:18px;border-bottom:1px solid #e4ecf5}
.bind-pane fieldset{border:0;margin:0;padding:0;min-width:0}
.bind-pane p,.bar,.bind-pane details{margin:12px 0}
.bind-pane pre{white-space:pre-wrap;font:inherit}
.bind-pane summary{cursor:pointer;background:#edf6ff;padding:10px}
.bar :is(input:not([type=date]),select){flex:1 1 250px;min-width:0}
.bind-pane button.row{display:grid;text-align:left;gap:4px;width:100%;margin:6px 0}
.bind-pane .candidate{display:flex;align-items:center;gap:8px}
.bind-pane .candidate.focused{border-left:3px solid #2467ce;background:#eff6ff;padding-left:8px}
.bind-pane .candidate input[type=checkbox]{width:18px;height:18px;flex:none;min-width:0}
.bind-pane .candidate button{min-width:0;overflow-wrap:anywhere}
.bind-pane .row span{font-size:13px;color:#496482}
.bind-pane button:enabled:hover{background:#ecf6ff;color:#1062b0}
.bind-pane button.confirm{background:#1660c7;color:white}
.bind-pane button:disabled{opacity:.6;cursor:default}
.bind-pane [role=alert]{color:#aa2828}
</style>
