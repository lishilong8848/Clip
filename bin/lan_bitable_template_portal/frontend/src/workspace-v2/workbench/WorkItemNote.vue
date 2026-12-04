<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from 'vue';
import { NButton, NInput, NModal } from 'naive-ui';
import { ApiError, requestJson } from '../client';
import type { WorkItem } from './sources';

const props=defineProps<{item:WorkItem;scopeLabel:string}>();
const emit=defineEmits<{close:[]}>();
type Note={text:string;revision:number;can_edit:boolean;updated_by:string;updated_at:string};
const note=ref<Note>(), draft=ref(''), conflict=ref(false), busy=ref(false), saving=ref(false), warning=ref('');
const controller=new AbortController();
const dateFormat=new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',dateStyle:'short',timeStyle:'short'});
const businessUrl=new URL(props.item.url,location.origin);
const query=new URLSearchParams({kind:props.item.kind,key:props.item.key,
  scope:businessUrl.searchParams.get('scope')||props.item.scope});
const month=businessUrl.searchParams.get('month')||props.item.planMonth;
if(month)query.set('month',month);
const path='/api/workbench/item-note?'+query;

function accept(data:Record<string,any>,keepDraft:boolean){
  if(typeof data.text!=='string'||!Number.isSafeInteger(data.revision)||typeof data.can_edit!=='boolean')throw new Error('备注返回不完整');
  note.value=data as Note;
  if(!keepDraft)draft.value=data.text;
}
async function read(keepDraft=false){
  busy.value=true;warning.value='';
  try {
    const data=await requestJson(path,{cache:'no-store',signal:controller.signal});
    if(!controller.signal.aborted)accept(data,keepDraft);
  } catch(error) {
    if(!controller.signal.aborted)warning.value=(error as Error).message;
  } finally {busy.value=false;}
}
async function save(){
  if(!note.value?.can_edit||busy.value)return;
  busy.value=true;saving.value=true;warning.value='';
  try {
    const data=await requestJson(path,{method:'PUT',signal:controller.signal,body:JSON.stringify({text:draft.value.trim(),revision:note.value.revision})});
    if(controller.signal.aborted)return;
    accept(data,false);emit('close');
  } catch(error){
    if(controller.signal.aborted)return;
    if(error instanceof ApiError&&error.status===409){
      conflict.value=true;
      // Fetch the newest revision before allowing a deliberate overwrite.
      note.value=undefined;
      await read(true);
    } else {
      if(error instanceof ApiError && [401,403,404].includes(error.status))note.value=undefined;
      warning.value=(error as Error).message;
    }
  } finally {busy.value=false;saving.value=false;}
}
onMounted(()=>void read());
onBeforeUnmount(()=>controller.abort());
</script>
<template>
  <NModal :show="true" preset="card" class="work-item-note" title="事项备注" :mask-closable="false"
    :closable="!saving" :close-on-esc="!saving" @update:show="show=>{if(!show)emit('close')}">
    <p class="note-title">{{ item.title }}</p>
    <p class="note-meta">{{ scopeLabel }}<template v-if="note?.updated_at"> · {{ note.updated_by }} · {{ dateFormat.format(new Date(note.updated_at)) }}</template></p>
    <p v-if="warning" role="alert">{{ warning }} <NButton v-if="!note" text @click="read(conflict)">重新读取</NButton></p>
    <p v-if="conflict" role="alert">其他人已修改这条备注。你的输入已保留，请核对最新内容。</p>
    <blockquote v-if="conflict&&note" class="note-original">最新备注：{{ note.text||'（已清空）' }}</blockquote>
    <NInput v-if="note?.can_edit" v-model:value="draft" type="textarea" :maxlength="2000" :disabled="busy" :autosize="{minRows:3,maxRows:8}"
      :input-props="{'aria-label':'共享办理备注'}" placeholder="填写共享办理备注"/>
    <p v-else-if="note" class="note-original">{{ note.text||'暂无备注' }}</p>
    <p v-else-if="busy" role="status">正在读取备注…</p>
    <template #footer><div class="note-actions">
      <NButton :disabled="saving" @click="emit('close')">{{ note?.can_edit?'取消':'关闭' }}</NButton>
      <NButton v-if="note?.can_edit" type="primary" :loading="busy" :disabled="busy||draft===note.text" @click="save">
        {{ conflict ? '保存我的修改' : !draft.trim() && note.text ? '清空备注' : '保存备注' }}
      </NButton>
    </div></template>
  </NModal>
</template>
<style scoped>
.work-item-note{width:min(480px,calc(100vw - 24px));max-height:90dvh;overflow:auto}
.note-title,.note-original{white-space:pre-wrap;overflow-wrap:anywhere;margin:0 0 .5rem}
.note-meta{font-size:.8rem;color:var(--v2-muted);margin:0 0 .75rem}
.note-actions{display:flex;gap:8px;justify-content:flex-end}
</style>
