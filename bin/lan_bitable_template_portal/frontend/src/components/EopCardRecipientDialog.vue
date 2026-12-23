<template>
  <NModal v-model:show="open" preset="card" title="发送飞书卡片" class="eop-card-dialog"
    style="width:min(540px,calc(100vw - 28px));max-height:calc(100dvh - 28px)" content-style="overflow:auto;min-height:0"
    :closable="!busy" :close-on-esc="!busy" :mask-closable="false">
    <div class="eop-card-form">
      <div class="eop-card-actions eop-card-selection">
        <label for="eop-card-people">飞书接收人</label>
        <NButton size="small" tertiary :disabled="busy || !ready || selected.length === options.length"
          @click="selected=options.map(person=>person.value)">全选</NButton>
        <NButton size="small" tertiary :disabled="busy || !selected.length" @click="selected=[]">清空</NButton>
      </div>
      <NSelect v-model:value="selected" :options="options" :loading="loading" :disabled="busy || !ready"
        :input-props="{id:'eop-card-people','aria-label':'飞书接收人'}"
        multiple filterable clearable placeholder="搜索姓名、工号或楼栋" :max-tag-count="4" />
      <small>已选 {{ selected.length }} / {{ options.length }} 人。默认接收人保存到当前账号。</small>
      <NAlert v-if="unavailableCount" type="warning" :bordered="false">有 {{ unavailableCount }} 位默认接收人已不可用，请核对名单。</NAlert>
      <NAlert v-if="error" type="error" :bordered="false">{{ error }}</NAlert>
      <NAlert v-if="feedback" type="success" :bordered="false">{{ feedback }}</NAlert>
    </div>
    <template #footer>
      <div class="eop-card-actions">
        <NButton :disabled="busy" @click="open=false">取消</NButton>
        <NButton v-if="!ready" :loading="loading" @click="emit('reload')">重新读取</NButton>
        <NButton v-else :disabled="!canSubmit" :loading="saving" @click="emit('save')">保存为默认</NButton>
        <NButton type="primary" :disabled="!canSubmit" :loading="sending" @click="emit('send')">确认发送</NButton>
      </div>
    </template>
  </NModal>
</template>

<script setup lang="ts">
import { NAlert, NButton, NModal, NSelect } from 'naive-ui';

const open=defineModel<boolean>('open',{required:true});
const selected=defineModel<string[]>('selected',{required:true});
defineProps<{
  options:{value:string;label:string}[]; unavailableCount:number;
  ready:boolean; busy:boolean; loading:boolean; saving:boolean; sending:boolean;
  canSubmit:boolean; error:string; feedback:string;
}>();
const emit=defineEmits<{ reload:[]; save:[]; send:[] }>();
</script>

<style scoped>
.eop-card-form { display:grid; gap:10px; }
.eop-card-form label { font-weight:650; }
.eop-card-form small { color:var(--v2-muted,#59677b); }
.eop-card-actions { display:flex; flex-wrap:wrap; justify-content:flex-end; gap:8px; }
.eop-card-selection { align-items:center; }
.eop-card-selection label { margin-inline-end:auto; }
</style>
