<script setup lang="ts">
import { ChevronRight } from 'lucide-vue-next';
import type { WorkItem } from './sources';
import { statusTone, taskStatus } from './taskTiles';

type AgendaTone='event'|'seal'|'routine'|'default';
defineProps<{ entries: {key:string;time:string;range?:string;label:string;title:string;meta:string;finished?:boolean;dueToday?:boolean;tone?:AgendaTone;task?:WorkItem}[];view?:'cards'|'table';compact?:boolean }>();
defineEmits<{ task:[item:WorkItem] }>();
</script>

<template>
  <ol class="timeline" :data-view="view" :data-compact="compact">
    <li v-for="entry in entries" :key="entry.key" class="wb-agenda-entry" :data-window="!!entry.range"
      :data-finished="entry.finished||undefined" :data-tone="entry.tone" :data-due-today="entry.dueToday||undefined">
      <time v-if="!entry.range">{{ entry.time }}</time>
      <div>
        <small><template v-if="!entry.dueToday||entry.label!=='截止'">{{ entry.label }}</template>
          <span v-if="entry.dueToday" class="wb-agenda-deadline">今日截止</span><template v-if="entry.finished"> · 已完成</template></small>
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
.timeline { list-style:none; min-width:0; max-inline-size:100%; padding:0; margin:8px 0 0 }
.timeline li { display:grid; grid-template-columns:42px minmax(0,1fr); gap:8px; font-size:13px }
.timeline time { padding-top:8px; color:var(--wb-agenda-ink,var(--desk-blue)); font-size:12px; font-variant-numeric:tabular-nums }
.timeline li>div { position:relative; display:grid; gap:2px; border-left:1px solid var(--desk-line); padding:5px 0 8px 11px; overflow-wrap:anywhere }
.timeline li>div::before { content:""; position:absolute; left:-3px; top:12px; width:5px; height:5px; border-radius:50%; background:var(--wb-agenda-ink,var(--desk-blue)) }
.timeline small,.timeline p { margin:0; color:var(--desk-muted); font-size:12px }
.timeline li>div>small { display:flex;flex-wrap:wrap;align-items:center;gap:3px;color:var(--wb-agenda-ink,var(--desk-muted)) }
.agenda-task { display:flex; align-items:center; gap:5px; text-align:left; padding:0; border:0; background:transparent; font:inherit; font-weight:var(--wb-agenda-weight,650); color:var(--wb-agenda-ink,var(--desk-green)); cursor:pointer }
.timeline li>div>b { color:var(--wb-agenda-ink,inherit);font-weight:var(--wb-agenda-weight,550) }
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
.timeline[data-compact=true] time::before{content:"";width:6px;height:6px;flex:none;border-radius:50%;background:var(--wb-agenda-ink,var(--desk-primary))}
.timeline[data-compact=true] li>div{grid-template-columns:minmax(0,1fr) auto;align-items:center;column-gap:7px;padding:0}
.timeline[data-compact=true] li>div>small{grid-column:2;grid-row:1;white-space:nowrap;justify-content:flex-end;max-width:105px}
.timeline[data-compact=true] .agenda-task{min-height:36px;width:100%;grid-column:1;grid-row:1;justify-content:space-between;color:var(--wb-agenda-ink,var(--desk-ink));font-weight:var(--wb-agenda-weight,500)}
.timeline[data-compact=true] .agenda-task>span{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;min-width:0}
.timeline[data-compact=true] li>div>p{display:none}
.timeline li[data-window=true]{grid-template-columns:minmax(0,1fr)}
.timeline[data-compact=true] li[data-window=true]>div{padding:4px 0 6px}
.agenda-range{grid-column:1/-1;color:var(--wb-agenda-ink,var(--desk-blue));font-size:12px;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}
.timeline li[data-tone=default]:not([data-due-today=true],[data-finished=true]) .agenda-task:is(:hover,:focus-visible){color:var(--desk-blue)}
.timeline[data-view=cards] li:is([data-tone=event],[data-tone=seal],[data-due-today=true]):not([data-finished=true]){
  border-color:color-mix(in srgb,var(--wb-agenda-ink) 35%,var(--desk-line));background:color-mix(in srgb,var(--wb-agenda-ink) 8%,var(--soft-face,#fff))}
.timeline[data-view=cards] li[data-tone=routine]{background:transparent}
@media(pointer:coarse){.timeline[data-view=table] li>div{overflow-wrap:anywhere}}
</style>
