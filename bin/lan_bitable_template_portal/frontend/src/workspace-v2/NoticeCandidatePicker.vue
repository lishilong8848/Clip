<template>
  <NModal :show="show" preset="card" role="dialog" :aria-label="'选择'+kind" :title="'选择'+kind" class="v2-candidate-dialog" @update:show="value=>$emit('update:show',value)">
    <label class="candidate-search">
      <Search :size="17" aria-hidden="true"/>
      <input v-model="query" type="search" :aria-label="'搜索'+kind" placeholder="搜索名称、楼栋">
    </label>
    <NAlert v-if="error" type="warning" :bordered="false" role="alert">
      {{error}} <NButton text @click="remote?$emit('search',query):$emit('retry')">重试</NButton>
    </NAlert>
    <div ref="list" class="candidate-list" :aria-busy="loading">
      <p v-if="loading" role="status"><NSpin :size="16"/> 正在读取{{kind}}</p>
      <template v-else>
        <button v-for="option in pageOptions" :key="option.value" type="button" class="candidate-row"
          :aria-pressed="option.value===value" @click="choose(option.value)">
          <span class="candidate-text">
            <strong>{{option.title||option.label}}</strong>
            <span v-if="option.building||option.status||option.time||option.cycle" class="candidate-meta">
              <span v-if="option.building" class="candidate-floor">{{option.building}}</span>
              <span v-if="option.status">{{option.status}}</span>
              <span v-if="option.cycle">{{option.cycle}}</span>
              <time v-if="option.time">{{option.time.replace('T',' ')}}</time>
            </span>
          </span>
          <Check v-if="option.value===value" :size="17" aria-hidden="true"/><ChevronRight v-else :size="16" aria-hidden="true"/>
        </button>
        <p v-if="!error&&!matched.length" role="status">{{query?'没有匹配的通告':'暂无可选通告'}}</p>
      </template>
    </div>
    <template #footer>
      <span v-if="!loading&&(!error||matched.length)" aria-live="polite">共 {{matched.length}} 条</span>
      <NPagination v-if="!loading&&matched.length>pageSize" v-model:page="page" :page-size="pageSize" :item-count="matched.length" simple aria-label="通告候选分页"/>
    </template>
  </NModal>
</template>
<script setup lang="ts">
import {computed,ref,watch} from 'vue';
import {NAlert,NButton,NModal,NPagination,NSpin} from 'naive-ui';
import {Check,ChevronRight,Search} from 'lucide-vue-next';
type Option={value:string;label?:string;title?:string;building?:string;status?:string;time?:string;cycle?:string};
const props=defineProps<{show:boolean;kind:string;value:string|null;options:Option[];loading:boolean;error?:string;remote?:boolean}>();
const emit=defineEmits<{'update:show':[boolean];choose:[string];search:[string];retry:[]}>();
const query=ref(''),page=ref(1),pageSize=12;
const list=ref<HTMLElement|null>(null);
function normalize(text:string){return text.normalize('NFKC').toLowerCase();}
const searchRows=computed(()=>props.options.map(option=>({option,text:normalize([option.title,option.label,option.building,option.status,option.time,option.cycle].filter(Boolean).join(' ')).replace(/\s+/gu,'')})));
const matched=computed(()=>{
  const words=normalize(query.value).trim().split(/\s+/u);
  if(props.remote||!words[0])return props.options;
  return searchRows.value.filter(row=>words.every(word=>row.text.includes(word))).map(row=>row.option);
});
const pageOptions=computed(()=>matched.value.slice((page.value-1)*pageSize,page.value*pageSize));
watch(()=>props.show,show=>{if(show){page.value=1;query.value='';}});
watch(query,term=>{page.value=1;if(props.show&&props.remote)emit('search',term);});
watch(()=>matched.value.length,length=>{page.value=Math.min(page.value,Math.max(1,Math.ceil(length/pageSize)));});
watch([page,query],()=>{if(list.value)list.value.scrollTop=0;},{flush:'post'});
function choose(value:string){emit('choose',value);emit('update:show',false);}
</script>
<style>
.v2-candidate-dialog.n-card{width:min(580px,calc(100vw - 24px));max-height:calc(100dvh - 32px);overflow:hidden;color:var(--v2-ink)}
.v2-candidate-dialog .n-card-header,.v2-candidate-dialog .n-card__footer{flex:none}
.v2-candidate-dialog .n-card-content{display:flex;flex-direction:column;gap:10px;min-height:0;overflow:hidden}
.v2-candidate-dialog .n-card__footer{display:flex;align-items:center;justify-content:space-between;gap:8px;color:var(--v2-muted);font-size:12px}
.v2-candidate-dialog .candidate-search{display:flex;align-items:center;gap:8px;padding:0 11px;background:var(--v2-bg);border:1px solid var(--v2-border);border-radius:7px;color:var(--v2-muted)}
.v2-candidate-dialog .candidate-search:focus-within{outline:2px solid var(--v2-blue);outline-offset:-1px}
.v2-candidate-dialog .candidate-search input{flex:1;min-width:0;height:38px;font:inherit;color:inherit;background:transparent;border:0;outline:0}
.v2-candidate-dialog .candidate-list{max-height:min(52dvh,460px);min-height:0;overflow:auto;overscroll-behavior:contain}
.v2-candidate-dialog .candidate-list>p{display:flex;align-items:center;justify-content:center;gap:8px;margin:0;padding:24px 8px;color:var(--v2-muted)}
.v2-candidate-dialog .candidate-row{display:flex;align-items:center;width:100%;gap:12px;padding:10px 8px;color:inherit;background:transparent;border:0;border-bottom:1px solid var(--v2-border);font:inherit;text-align:left;cursor:pointer}
.v2-candidate-dialog .candidate-row:hover,.v2-candidate-dialog .candidate-row[aria-pressed=true]{background:color-mix(in srgb,var(--v2-blue) 9%,transparent);color:var(--v2-blue)}
.v2-candidate-dialog .candidate-row:focus-visible{outline:2px solid var(--v2-blue);outline-offset:-2px}
.v2-candidate-dialog .candidate-row>svg{flex:none;color:var(--v2-muted)}
.v2-candidate-dialog .candidate-text{flex:1;min-width:0;display:grid;gap:5px}
.v2-candidate-dialog .candidate-text strong{font-size:14px;font-weight:600;line-height:1.5;white-space:normal;overflow-wrap:anywhere}
.v2-candidate-dialog .candidate-meta{display:flex;align-items:center;flex-wrap:wrap;gap:4px 12px;font-size:12px;line-height:1.5;color:var(--v2-muted)}
.v2-candidate-dialog .candidate-floor{border-radius:4px;padding:1px 6px;background:color-mix(in srgb,var(--v2-blue) 9%,transparent);color:var(--v2-blue)}
@media(max-width:600px){.v2-candidate-dialog.n-card{--n-padding-left:14px;--n-padding-bottom:14px}.v2-candidate-dialog .candidate-search input{font-size:16px;height:44px}}
</style>
