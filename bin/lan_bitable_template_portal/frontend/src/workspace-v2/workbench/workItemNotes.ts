import { computed, ref, watch, type Ref } from 'vue';
import { requestJson } from '../client';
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
  watch(identity, () => { previews.value = {}; savedDuringLoad.clear(); }, {flush:'sync'});
  watch([locators,identity], ([encoded], _old, onCleanup) => {
    const items = JSON.parse(encoded) as ReturnType<typeof workItemNoteLocator>[];
    const controller = new AbortController();
    savedDuringLoad.clear();
    const timer = window.setTimeout(async () => {
      for (let start=0; start<items.length && !controller.signal.aborted; start+=120) {
        const batch = items.slice(start,start+120);
        try {
          const data=await requestJson('/api/workbench/item-note/previews',{
            method:'POST',body:JSON.stringify(batch),signal:controller.signal,timeoutMs:5000});
          if (controller.signal.aborted) return;
          const next={...previews.value};
          for (const item of batch) if (!savedDuringLoad.has(item.key)) delete next[item.key];
          for (const note of Array.isArray(data.notes)?data.notes:[]) {
            const item=batch[note.index];
            if (item && typeof note.text==='string' && note.text.trim() && !savedDuringLoad.has(item.key)) next[item.key]=note.text.trim();
          }
          previews.value=next;
        } catch (error) {
          if (!controller.signal.aborted && [401,403].includes((error as {status?:number})?.status||0)) previews.value={};
          return;
        }
      }
    }, 120);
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
