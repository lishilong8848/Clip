import { computed, onScopeDispose, ref, watch, type Ref } from 'vue';
import { requestJson } from '../client';
import { readCacheGeneration } from '../../api/readCache';
import type { WorkItem } from './sources';

export function workItemNoteLocator(item: WorkItem) {
  const params = new URL(item.url, location.origin).searchParams;
  return {kind:item.kind, key:item.key, scope:params.get('scope') || item.scope,
    month:params.get('month') || item.planMonth || ''};
}

export function useWorkItemNotePreviews(rows: Ref<WorkItem[]>, identity: Ref<string>) {
  const previews = ref<Record<string,string>>({});
  const locators = computed(() => JSON.stringify(rows.value.map(workItemNoteLocator)));
  type Locator = ReturnType<typeof workItemNoteLocator>;
  // A different month or building can reuse a row key. Share a request only
  // when its full locator stays visible as more workbench groups arrive.
  const visible = new Map<string, string>();
  const checked = new Map<string, number>();
  const loading = new Set<string>();
  const savedDuringLoad = new Set<string>();
  let pending: Locator[] = [];
  let timer: number | undefined;
  let controller = new AbortController();
  let workers = 0;
  let generation = readCacheGeneration();
  function cancelReads() {
    clearTimeout(timer);
    controller.abort();
    controller = new AbortController();
    workers = 0;
    pending = [];
    loading.clear(); savedDuringLoad.clear();
  }
  function reset() {
    cancelReads();
    visible.clear(); checked.clear();
    previews.value = {};
  }
  onScopeDispose(cancelReads);
  watch(identity, reset, {flush:'sync'});
  async function readBatches(signal: AbortSignal) {
    workers++;
    try {
      while (pending.length && !signal.aborted) {
        const batch = pending.splice(0,120);
        for (const item of batch) loading.add(item.key);
        try {
          const data=await requestJson('/api/workbench/item-note/previews',{
            method:'POST',body:JSON.stringify(batch),signal,timeoutMs:5000});
          if (signal.aborted) return;
          if (!Array.isArray(data.notes) || generation !== readCacheGeneration()) continue;
          const next={...previews.value};
          for (const item of batch) {
            if (!savedDuringLoad.has(item.key)) delete next[item.key];
            checked.set(item.key,Date.now());
          }
          for (const note of data.notes) {
            const item=batch[note.index];
            if (item && typeof note.text==='string' && note.text.trim() && !savedDuringLoad.has(item.key)) next[item.key]=note.text.trim();
          }
          previews.value=next;
        } catch (error) {
          if (!signal.aborted && [401,403].includes((error as {status?:number})?.status||0)) reset();
          return;
        } finally {
          if (!signal.aborted) for (const item of batch) {
            loading.delete(item.key);
            savedDuringLoad.delete(item.key);
          }
        }
      }
    } finally {
      if (!signal.aborted) workers--;
    }
  }
  watch([locators,identity], ([encoded]) => {
    clearTimeout(timer);
    const items = new Map<string, Locator>();
    for (const item of JSON.parse(encoded) as Locator[]) items.set(item.key,item);
    const stamp = readCacheGeneration();
    if (stamp !== generation) {
      cancelReads();
      checked.clear();
      generation=stamp;
    }
    for (const [key, previous] of visible) {
      if (previous === JSON.stringify(items.get(key))) continue;
      if (loading.has(key)) cancelReads();
      visible.delete(key);
      checked.delete(key);
      delete previews.value[key];
    }
    const now = Date.now();
    pending = [];
    for (const item of items.values()) {
      visible.set(item.key, JSON.stringify(item));
      if (!loading.has(item.key) && now - (checked.get(item.key) ?? 0) > 5000) pending.push(item);
    }
    if (!pending.length) return;
    timer = window.setTimeout(() => {
      const slots = Math.min(2 - workers, Math.ceil(pending.length / 120));
      for (let i=0; i<slots; i++) void readBatches(controller.signal);
    }, pending.length>120?0:50);
  }, {immediate:true});
  function updatePreview(key:string,text:string) {
    if (!visible.has(key)) return;
    if (loading.has(key)) savedDuringLoad.add(key);
    pending = pending.filter(item => item.key !== key);
    checked.set(key, Date.now());
    const next={...previews.value};
    const preview=text.trim();
    if (preview) next[key]=preview;
    else delete next[key];
    previews.value=next;
  }
  return {previews,updatePreview};
}
