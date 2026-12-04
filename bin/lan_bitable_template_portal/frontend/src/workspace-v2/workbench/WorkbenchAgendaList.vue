<script setup lang="ts">
import { ChevronRight } from 'lucide-vue-next';
import type { WorkItem } from './sources';
import { statusTone, taskStatus } from './taskTiles';

type AgendaTone='event'|'routine'|'default';
defineProps<{ entries: {key:string;time:string;range?:string;label:string;title:string;meta:string;finished?:boolean;tone?:AgendaTone;task?:WorkItem}[];view?:'cards'|'table';compact?:boolean }>();
defineEmits<{ task:[item:WorkItem] }>();
</script>

<template>
  <ol class="timeline" :data-view="view" :data-compact="compact">
    <li v-for="entry in entries" :key="entry.key" :data-window="!!entry.range" :data-finished="entry.finished || undefined" :data-tone="entry.tone || undefined">
      <time v-if="!entry.range">{{ entry.time }}</time>
      <div>
        <small>{{ entry.label }}<template v-if="entry.finished"> · 已完成</template></small>
        <button v-if="entry.task" type="button" class="agenda-task" :title="entry.title" @click="$emit('task',entry.task)"><span>{{ entry.title }}</span><ChevronRight :size="14" aria-hidden="true" /></button>
        <details v-else-if="entry.meta">
          <summary class="agenda-task" :title="entry.title">{{ entry.title }} <ChevronRight :size="14" aria-hidden="true" /></summary>
          <p>{{ entry.meta }}</p>
        </details>
        <b v-else>{{ entry.title }}</b>
        <span v-if="entry.range" class="agenda-range">{{ entry.range }}</span>
        <p v-if="entry.task&&(entry.meta||taskStatus(entry.task))">{{ entry.meta }}<template v-if="entry.meta&&taskStatus(entry.task)"> · </template><span :data-wb-state="statusTone(taskStatus(entry.task))">{{ taskStatus(entry.task) }}</span></p>
      </div>
    </li>
  </ol>
</template>

<style scoped>
.timeline { list-style:none; min-width:0; max-inline-size:100%; padding:0; margin:8px 0 0;
  --agenda-event:var(--desk-event,#b3261e); --agenda-event-wash:var(--desk-event-wash,#fdecea); --agenda-routine:var(--desk-routine,var(--v2-muted,#5b6f73)) }
:global([data-v2-theme="dark"]) .timeline { --agenda-event:#ff938a; --agenda-event-wash:#43211f; --agenda-routine:#a3b3b6 }
.timeline li { display:grid; grid-template-columns:42px minmax(0,1fr); gap:8px; font-size:13px }
.timeline time { padding-top:8px; color:var(--desk-blue); font-size:12px; font-variant-numeric:tabular-nums }
.timeline li>div { position:relative; display:grid; gap:2px; border-left:1px solid var(--desk-line); padding:5px 0 8px 11px; overflow-wrap:anywhere }
.timeline li>div::before { content:""; position:absolute; left:-3px; top:12px; width:5px; height:5px; border-radius:50%; background:var(--desk-blue) }
.timeline small,.timeline p { margin:0; color:var(--desk-muted); font-size:12px }
.agenda-task { display:flex; align-items:center; gap:5px; text-align:left; padding:0; border:0; background:transparent; font:inherit; font-weight:650; color:var(--desk-green); cursor:pointer }
.agenda-task svg { flex:none }
details[open] summary svg{transform:rotate(90deg)}
.timeline[data-view=cards]{display:grid;gap:6px}
.timeline[data-view=cards] li{padding:4px 7px;border:1px solid var(--desk-line);border-radius:8px;background:var(--soft-face)}
.timeline[data-view=cards] li>div{border:0;padding-inline-start:0}
.timeline[data-view=cards] li>div::before{display:none}
.timeline[data-view=table] li{grid-template-columns:36px minmax(0,1fr);gap:6px;border-bottom:1px solid var(--desk-line)}
.timeline[data-view=table] li>div{border:0;padding:5px 0}
.timeline[data-view=table] li>div::before{display:none}
.agenda-task{min-width:0;overflow-wrap:anywhere}
.timeline[data-compact=true]{margin:4px 0 0}
.timeline[data-compact=true] li{min-height:36px;grid-template-columns:48px minmax(0,1fr);align-items:center;gap:8px}
.timeline[data-compact=true] time{display:flex;align-items:center;gap:6px;padding:0}
.timeline[data-compact=true] time::before{content:"";width:6px;height:6px;flex:none;border-radius:50%;background:var(--desk-primary)}
.timeline li[data-finished=true] time::before,.timeline li[data-finished=true]>div::before{background:var(--desk-muted)}
.timeline li[data-finished=true] :is(time,.agenda-task){color:var(--desk-muted)}
.timeline[data-compact=true] li>div{grid-template-columns:minmax(0,1fr) auto;align-items:center;column-gap:7px;padding:0}
.timeline[data-compact=true] li>div>small{grid-column:2;grid-row:1;white-space:nowrap}
.timeline[data-compact=true] .agenda-task{min-height:36px;width:100%;grid-column:1;grid-row:1;justify-content:space-between;color:var(--desk-ink);font-weight:500}
.timeline[data-compact=true] .agenda-task>span{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;min-width:0}
.timeline[data-compact=true] li>div>p{display:none}
.timeline li[data-window=true]{grid-template-columns:minmax(0,1fr)}
.timeline[data-compact=true] li[data-window=true]>div{padding:4px 0 6px}
.agenda-range{grid-column:1/-1;color:var(--desk-blue);font-size:12px;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}
/* Tone comes from the structured kind, carried on the row as data-tone. */
.timeline li[data-tone=event] time,.timeline li[data-tone=event] small{color:var(--agenda-event)}
.timeline li[data-tone=event]>div::before{background:var(--agenda-event)}
.timeline[data-compact=true] li[data-tone=event] time::before{background:var(--agenda-event)}
.timeline li[data-tone=event] :is(.agenda-task,b){color:var(--agenda-event);font-weight:700}
.timeline li[data-tone=event]{--desk-blue:var(--agenda-event)}
.timeline li[data-tone=routine] time,.timeline li[data-tone=routine] :is(.agenda-task,b){color:var(--agenda-routine);font-weight:400}
.timeline li[data-tone=routine]>div::before{background:var(--agenda-routine)}
.timeline[data-compact=true] li[data-tone=routine] time::before{background:var(--agenda-routine)}
.timeline li[data-tone=routine] .agenda-range{color:var(--agenda-routine)}
.timeline li[data-tone=default] .agenda-task:hover,.timeline li[data-tone=default] .agenda-task:focus-visible{color:var(--desk-blue)}
.timeline[data-view=cards] li[data-tone=event]{border-color:var(--agenda-event);background:var(--agenda-event-wash)}
.timeline[data-view=cards] li[data-tone=routine]{background:transparent}
@media(pointer:coarse){.timeline[data-view=table] li>div{overflow-wrap:anywhere}}
</style>
