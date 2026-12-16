<template>
  <button v-if="!blocked && codes.length" type="button" data-v2-navigation class="repair-parts-entry" :disabled="disabled" @click="open">
    <PackageOpen :size="16" aria-hidden="true" />{{ repairId ? followupId && !readOnly ? '办理维修备件' : '查看本单备件' : '维修备件' }}
  </button>
  <small v-else-if="repairId && !blocked">请核对维修楼栋后办理备件</small>
  <Teleport to="body">
    <dialog ref="dialog" class="repair-parts-dialog" aria-label="维修备件" @cancel.prevent="close" @close="dispose">
      <div class="repair-parts-heading"><div><strong>维修备件</strong><p>{{ title || '按维修楼栋查看需求、接单和办理' }}</p></div>
        <button type="button" data-v2-navigation aria-label="关闭维修备件" @click="close"><X :size="20" /></button>
      </div>
      <details v-if="repairId && followupId" class="parts-reference">
        <summary>全景关联编号</summary>
        <div>维修单记录编号 {{ repairId }}</div><div>跟进记录编号 {{ followupId }}</div>
      </details>
      <div ref="host"></div>
    </dialog>
  </Teleport>
</template>
<script setup lang="ts">
import { computed, onBeforeUnmount, onDeactivated, ref, watch } from 'vue';
import { PackageOpen, X } from 'lucide-vue-next';
import { acquireModal } from '../modalState';
import { repairPartsImpersonating } from '../api/client';
import { readIdentityVersion } from '../api/readCache';
import { mountBoard } from '../repair-parts/board';
import { scopeCode } from '../repair-parts/fields';
import { findFollowup, sendParts } from '../repair-parts/lighthouse';
import type { RepairPartsScope, RepairPartsTodo } from '../repair-parts/contract';

const props = defineProps<{ scopes:string[]; initialScope?:string; repairId?:string; followupId?:string;
  specialty?:string; readOnly?:boolean; title?:string; disabled?:boolean }>();
const codes = computed(() => {
  const list = [...new Set(props.scopes.map(scopeCode).filter((s): s is RepairPartsScope => !!s))];
  const initial = scopeCode(props.initialScope);
  if (initial && list.includes(initial)) return [initial,...list.filter(s => s !== initial)];
  return list;
});
const blocked = computed(() => repairPartsImpersonating());
const dialog = ref<HTMLDialogElement>(), host = ref<HTMLElement>();
let board: ReturnType<typeof mountBoard> | undefined;
let modal: ReturnType<typeof acquireModal> | undefined;
let owner: number;
function open() { openBoard(); }
function openAssignment(task:RepairPartsTodo) {
  if (!props.repairId && codes.value.includes(task.scope)) openBoard(task);
}
defineExpose({ openAssignment });
function openBoard(task?:RepairPartsTodo) {
  if (!dialog.value || !host.value || board || repairPartsImpersonating() || !codes.value.length) return;
  owner = readIdentityVersion();
  modal = acquireModal();
  dialog.value.showModal();
  const args = task ? {scopes:[task.scope],repairId:task.repairId,followupId:task.followupId,specialty:task.specialty}
    : {...props, scopes:codes.value, chooseFollowup:!props.repairId, findFollowup};
  board = mountBoard(host.value, args, sendParts);
  window.addEventListener('clipflow-read-cache-reset', checkOwner);
}
function checkOwner() { if (owner !== readIdentityVersion() || repairPartsImpersonating()) dispose(); }
function dispose() {
  window.removeEventListener('clipflow-read-cache-reset', checkOwner);
  const refresh = board && owner===readIdentityVersion();
  board?.destroy();
  board = undefined;
  modal?.release();
  modal = undefined;
  if (dialog.value?.open) dialog.value.close();
  if (refresh) window.dispatchEvent(new Event('repair-parts-closed'));
}
function close() { board?.requestClose(dispose); }
watch(() => [codes.value.join(','),props.repairId,props.followupId,props.readOnly,props.specialty].join('|'), dispose);
onDeactivated(dispose);
onBeforeUnmount(dispose);
</script>
<style scoped>
.repair-parts-entry {display:inline-flex;gap:6px;align-items:center;justify-content:center;font:inherit;font-size:14px;font-weight:600;border:1px solid var(--v2-palette-border,#bad4f3);border-radius:8px;color:var(--v2-palette-accent-text,#175faf);background:var(--v2-palette-selection,#f4f9ff);min-height:36px;padding:6px 12px;cursor:pointer;white-space:nowrap;}
.repair-parts-entry:disabled {opacity:.6;cursor:default}
.repair-parts-dialog {box-sizing:border-box;position:fixed;inset:0;margin:auto;background:var(--rp-paper);color:var(--rp-ink);width:min(920px,96vw);max-width:96vw;max-height:90vh;max-height:90dvh;overflow:auto;overscroll-behavior:contain;padding:0 clamp(10px,3vw,18px) 18px;border:0;border-radius:16px;box-shadow:0 12px 48px #0e284b38;}
.repair-parts-dialog::backdrop {background:#14192270;}
.repair-parts-heading {display:flex;align-items:center;justify-content:space-between;gap:10px;position:sticky;top:0;background:var(--rp-paper);z-index:1;padding:16px 0;border-bottom:1px solid var(--rp-line);margin-bottom:14px;}
.repair-parts-heading strong {font-size:18px;}
.parts-reference {font-size:13px;color:var(--rp-muted);margin-bottom:10px;overflow-wrap:anywhere;}
.parts-reference summary {cursor:pointer;}
.repair-parts-heading p {margin:3px 0 0;color:var(--rp-muted);font-size:13px;overflow-wrap:anywhere;}
.repair-parts-heading button {padding:8px;color:inherit;display:flex;background:var(--rp-subtle);border:0;border-radius:10px;cursor:pointer;}
</style>
