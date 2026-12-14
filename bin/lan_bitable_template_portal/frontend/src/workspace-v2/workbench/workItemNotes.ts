import { computed, ref, watch, type Ref } from 'vue';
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
  const savedDuringLoad = new Set<string>();
  // Partitions finish at different times. Reuse verified rows only during the same short loading burst.
  const checked = new Map<string, number>();
  let generation = readCacheGeneration();
  watch(identity, () => { previews.value = {}; savedDuringLoad.clear(); checked.clear(); }, {flush:'sync'});
  watch([locators,identity], ([encoded], _old, onCleanup) => {
    const visible = JSON.parse(encoded) as ReturnType<typeof workItemNoteLocator>[];
    const stamp = readCacheGeneration();
    if (stamp !== generation) { generation=stamp; checked.clear(); }
    const keys = new Set(visible.map(item => JSON.stringify(item)));
    for (const key of checked.keys()) if (!keys.has(key)) checked.delete(key);
    const items = visible.filter(item => Date.now() - (checked.get(JSON.stringify(item)) ?? 0) > 5000);
    if (!items.length) return;
    const controller = new AbortController();
    savedDuringLoad.clear();
    let cursor=0;
    async function readBatches() {
      while (cursor<items.length && !controller.signal.aborted) {
        const batch = items.slice(cursor,cursor+120);
        cursor+=batch.length;
        try {
          const data=await requestJson('/api/workbench/item-note/previews',{
            method:'POST',body:JSON.stringify(batch),signal:controller.signal,timeoutMs:5000});
          if (controller.signal.aborted) return;
          if (!Array.isArray(data.notes)) return;
          const next={...previews.value};
          for (const item of batch) {
            if (!savedDuringLoad.has(item.key)) delete next[item.key];
            if (stamp===readCacheGeneration()) checked.set(JSON.stringify(item),Date.now());
          }
          for (const note of data.notes) {
            const item=batch[note.index];
            if (item && typeof note.text==='string' && note.text.trim() && !savedDuringLoad.has(item.key)) next[item.key]=note.text.trim();
          }
          previews.value=next;
        } catch (error) {
          if (!controller.signal.aborted && [401,403].includes((error as {status?:number})?.status||0)) {
            controller.abort();
            previews.value={};checked.clear();
          }
          return;
        }
      }
    }
    // Keep the server's 120-row limit. Overlap at most two reads on large desks.
    const timer = window.setTimeout(() => {
      void readBatches();
      if(items.length>120)void readBatches();
    }, items.length>120?0:50);
    onCleanup(() => {clearTimeout(timer);controller.abort();});
  }, {immediate:true});
  function updatePreview(key:string,text:string) {
    savedDuringLoad.add(key);
    const next={...previews.value};
    const preview=text.trim();
    if (preview) next[key]=preview;
    else delete next[key];
    previews.value=next;
  }
  return {previews,updatePreview};
}
