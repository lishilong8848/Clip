<template>
  <section v-if="items.length || receipts.length" class="parts-usage" aria-label="跟进备件用量">
    <div><strong>实际领用</strong><span v-if="pending"> · {{ pending }} 项未结清</span>
      <span v-if="review"> · {{ review }} 项待核对重办</span>
      <small v-if="!items.length"> · 最近已核实的出库回执</small>
    </div>
    <div v-for="part in items" :key="part.id" class="parts-usage-row">
      <span>{{ part.name }} {{ part.specification }}</span>
      <span>已用 {{ part.used }} / {{ part.quantity }} {{ part.unit }}</span>
      <span>{{ part.status }}</span>
    </div>
    <template v-if="!items.length">
      <div v-for="receipt in receipts" :key="receipt.lineId" class="parts-usage-row">
        <span>{{ receipt.name }} {{ receipt.specification }}</span>
        <span>已用 {{ receipt.used }} {{ receipt.unit }}</span>
      </div>
    </template>
  </section>
</template>
<script setup lang="ts">
import { computed, onActivated, onDeactivated, ref, watch } from 'vue';
import { repairPartsImpersonating } from '../api/client';
import { pendingParts } from '../repair-parts/board';
import { scopeCode } from '../repair-parts/fields';
import { sendParts } from '../repair-parts/lighthouse';
import type { RepairPart, RepairPartsScope } from '../repair-parts/contract';
const props = defineProps<{repairId:string; followupId:string; scopes:string[]; record?:Record<string,any>|null; readOnly?:boolean}>();
const items = ref<RepairPart[]>([]);
const receipts = computed(()=>props.record?.record_id === props.followupId ? props.record?.actual_spare_usage || [] : []);
const pending = computed(()=>pendingParts(items.value).length);
const review = computed(()=>pendingParts(items.value,'review').length);
const active = ref(true);
onDeactivated(()=>{active.value=false;});
onActivated(()=>{active.value=true;});
watch(()=>[props.repairId, props.followupId, props.scopes.join(','),props.readOnly,active.value],(_,__,cleanup)=>{
  items.value=[];
  const {repairId,followupId}=props;
  if(!repairId || !followupId || props.readOnly || !active.value || repairPartsImpersonating()) return;
  const scopes = [...new Set(props.scopes.map(scopeCode).filter((s):s is RepairPartsScope=>!!s))];
  let request:AbortController|undefined;
  const load=async()=>{
    if (document.hidden || repairPartsImpersonating()) return;
    request?.abort();
    const current=request=new AbortController();
    try {
      const results=await Promise.all(scopes.map(scope=>sendParts({action:'list',scope,repairId,followupId},current.signal)));
      if (!current.signal.aborted) items.value=results.flatMap(group=>group.items)
        .filter(p=>p.repairId===repairId && p.followupId===followupId && scopes.includes(p.scope));
    } catch {
      if (!current.signal.aborted) items.value=[];
    }
  };
  const clear=()=>{request?.abort();items.value=[];};
  window.addEventListener('clipflow-read-cache-reset',clear);
  window.addEventListener('repair-parts-closed',load);
  document.addEventListener('visibilitychange',load);
  cleanup(()=>{
    clear();
    window.removeEventListener('clipflow-read-cache-reset',clear);
    window.removeEventListener('repair-parts-closed',load);
    document.removeEventListener('visibilitychange',load);
  });
  void load();
},{immediate:true});
</script>
<style scoped>
.parts-usage {display:grid;gap:6px;font-size:13px;min-width:0;padding:10px 12px;border-radius:8px;background:var(--v2-palette-soft,#f4f7fb);overflow-wrap:anywhere}
.parts-usage-row {display:flex;flex-wrap:wrap;gap:4px 14px;align-items:baseline}
.parts-usage-row span:first-child {flex:1 1 150px}
.parts-usage-row span:nth-child(2) {font-variant-numeric:tabular-nums;font-weight:600}
</style>
