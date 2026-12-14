<template>
  <section class="serenity-desk v2-functions" aria-label="功能目录">
    <header class="serenity-heading"><h1>全部功能</h1>
      <label class="serenity-search"><Search :size="16" aria-hidden="true"/><input v-model="search" type="search" aria-label="搜索功能" placeholder="搜索功能" @input="category=''"></label>
    </header>
    <div class="serenity-segment directory-tabs" role="group" aria-label="功能分类">
      <button type="button" :aria-pressed="category===''" @click="category=''">全部</button>
      <button v-for="group in sections" :key="group.key" type="button" :aria-pressed="category===group.key" @click="category=group.key">{{ group.label }}</button>
    </div>
    <div class="directory-results">
      <section v-for="group in resultGroups" :key="group.key" class="directory-section" :aria-label="group.label">
        <header><span class="category-symbol"><component :is="group.icon" :size="20" aria-hidden="true"/></span>
          <h2>{{ group.label }}</h2></header>
        <div class="directory-tray">
          <button v-for="item in group.entries" :key="item.key" type="button" :data-nav-entry="item.key" :aria-label="item.label"
            class="directory-link" :disabled="item.disabled" :title="item.disabled?'当前会话无访问权限':undefined" @click="emit('select',item.key)">
            <span>{{ item.label }}</span><ChevronRight :size="13" aria-hidden="true"/>
          </button>
        </div>
      </section>
    </div>
    <NEmpty v-if="!visible.length" :description="search?'没有匹配的功能':'暂无功能'"/>
  </section>
</template>
<script setup lang="ts">
import {computed,ref,watch} from 'vue';
import {NEmpty} from 'naive-ui';
import {ChevronRight,Search} from 'lucide-vue-next';
import type {SidebarGroup} from './sidebarSections';
const props=defineProps<{groups:SidebarGroup[]}>();
const emit=defineEmits<{select:[key:string]}>();
const category=ref(''),search=ref('');
const sections=computed(()=>props.groups.filter(group=>group.key!=='home'));
const entries=computed(()=>sections.value.flatMap(group=>{
  const branches=group.direct?[{label:'',entries:[group.direct]}]:group.branches||[];
  return branches.flatMap(branch=>branch.entries.map(entry=>({...entry,group:group.key,
    keywords:[group.label,branch.label,entry.label].join(' ').toLocaleLowerCase()})));
}));
const visible=computed(()=>entries.value.filter(entry=>(!category.value||entry.group===category.value)&&
  entry.keywords.includes(search.value.trim().toLocaleLowerCase())));
const resultGroups=computed(()=>sections.value.map(group=>({...group,entries:visible.value.filter(item=>item.group===group.key)})).filter(group=>group.entries.length));
watch(sections,list=>{if(category.value&&!list.some(group=>group.key===category.value))category.value='';});
</script>
<style scoped>
.serenity-desk.v2-functions{margin-top:0;padding-top:0;border-top:0}
.directory-tabs button:focus-visible{outline:2px solid var(--v2-blue);outline-offset:-2px}
.directory-results{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:13px;align-items:start}
.directory-section{min-width:0;padding:12px 15px 14px;border-radius:16px;background:var(--soft-face);box-shadow:var(--soft-raised)}
.directory-section header{display:flex;align-items:center;gap:7px;margin:0 0 5px;padding:5px 8px;border-radius:6px;background:var(--soft-field);color:var(--v2-muted)}
.category-symbol{display:grid;place-items:center;flex:none;color:var(--v2-palette-accent-text)}
.category-symbol>svg{width:15px;height:15px}
.directory-section h2{margin:0;font:650 14px/1.5 var(--soft-title);color:var(--v2-ink)}
.directory-tray{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,160px),1fr));gap:2px 7px}
.directory-link{min-width:0;min-height:38px;display:grid;grid-template-columns:minmax(0,1fr) auto;gap:5px;align-items:center;text-align:start;padding:5px 8px;border:0;border-radius:6px;font:inherit;font-size:14px;font-weight:500;line-height:1.4;color:var(--v2-ink);background:transparent;overflow-wrap:anywhere;cursor:pointer}
.directory-link:is(:hover,:focus-visible):not(:disabled){color:var(--v2-palette-accent-text);background:var(--v2-palette-selection)}
.directory-link:disabled{color:var(--v2-muted);opacity:.64;cursor:not-allowed}
.directory-link:focus-visible{outline:2px solid var(--v2-blue);outline-offset:-2px}
.directory-link>svg{color:var(--v2-muted)}
.directory-link:is(:hover,:focus-visible)>svg{color:inherit}
@media(pointer:coarse){.directory-link{min-height:44px}}
@media(min-width:721px){
  .directory-results{grid-template-columns:minmax(0,1fr);gap:10px}
  .directory-section{display:grid;grid-template-columns:clamp(132px,12vw,182px) minmax(0,1fr);gap:16px;padding:10px 14px;border-radius:10px}
  .directory-section header{margin:0;align-self:start;padding:8px 12px}
  .directory-tray{grid-template-columns:repeat(auto-fill,minmax(180px,1fr));column-gap:16px}
}
@media(max-width:720px){
  .directory-results{grid-template-columns:minmax(0,1fr)}
  .directory-section{padding:10px}
  .directory-tray{grid-template-columns:repeat(2,minmax(0,1fr))}
  .directory-link{min-height:44px}
  .v2-functions .serenity-heading{display:grid;grid-template-columns:auto minmax(0,1fr)}
  .serenity-search input{width:100%}
  .v2-functions .directory-tabs{display:grid;justify-self:stretch;grid-template-columns:repeat(auto-fit,minmax(21%,1fr))}
  .directory-tabs:has(>:nth-child(7):last-child)>button:first-child{grid-row:1 / 3;align-self:stretch}
  .v2-functions .directory-tabs button{padding-inline:2px;min-height:38px}
}
</style>
