import { computed, onActivated, onBeforeUnmount, onDeactivated, ref, watch, type Ref } from 'vue';
import { requestRepairParts } from '../../api/client';
import { scopeCode } from '../../repair-parts/fields';
import type { RepairPartsScope, RepairPartsTodo } from '../../repair-parts/contract';
import type { WorkItem } from './sources';

export function useRepairPartTasks(context: Ref<string>, allowed: Ref<string[]>) {
  const items = ref<RepairPartsTodo[]>([]);
  const active = ref(true);
  onActivated(() => { active.value=true; });
  onDeactivated(() => { active.value=false; });
  onBeforeUnmount(() => { active.value=false; });
  const scopes = computed(() => [...new Set(allowed.value.map(scopeCode).filter((v):v is RepairPartsScope => !!v))]);
  watch([context,active,()=>scopes.value.join(',')],(_now,_before,cleanup) => {
    items.value = [];
    const list = scopes.value;
    if (!active.value || !list.length) return;
    let revision = '', running = false, timer = 0;
    const lifetime = new AbortController();
    const poll = async () => {
      if (running || document.hidden || lifetime.signal.aborted) return;
      clearTimeout(timer);
      running = true;
      let delay = 1400;
      try {
        const result = await requestRepairParts({action:'todos',scope:list[0],scopes:list}, lifetime.signal);
        if (lifetime.signal.aborted) return;
        if (!Array.isArray(result.items) || typeof result.revision !== 'string') throw new Error();
        if (revision !== result.revision) {
          items.value = result.items.filter((p:RepairPartsTodo) => p && list.includes(p.scope) &&
            /^[a-f0-9]{32}$/.test(p.id) && p.count>0 && p.repairId && p.followupId);
          revision = result.revision;
        }
      } catch {
        // Never offer stale assignments after a permissions change or a failed read.
        if (lifetime.signal.aborted) return;
        items.value = [];
        revision = '';
        delay = 15000;
      } finally {
        running = false;
        if (!lifetime.signal.aborted && !document.hidden) timer=window.setTimeout(poll,delay);
      }
    };
    document.addEventListener('visibilitychange',poll);
    window.addEventListener('repair-parts-closed',poll);
    cleanup(() => {
      lifetime.abort();
      clearTimeout(timer);
      document.removeEventListener('visibilitychange',poll);
      window.removeEventListener('repair-parts-closed',poll);
    });
    void poll();
  }, {immediate:true});
  const rows = computed<WorkItem[]>(() => items.value.map(row=>({
    kind:'panorama', module:'repair_management', key:'repair-parts:'+row.id, scope:row.scope,
    specialty:row.specialty, title:'维修备件 · '+row.name, detail:row.count+' 项待接单',
    status:'待接单', ongoing:true, time:'', url:'/repair-management',
  })));
  return { rows, find: (key:string) => items.value.find(p=>'repair-parts:'+p.id===key) };
}
