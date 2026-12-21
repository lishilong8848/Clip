<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref } from 'vue';
import { NAlert, NButton, NDrawer, NDrawerContent, NSelect, NSpin, useDialog } from 'naive-ui';
import { ChevronLeft, ChevronRight, Clock3, Image, RefreshCw, Search } from 'lucide-vue-next';
import { ApiError, requestJson, waitWithSignal, type Dict } from './client';
import { registerNavigationGuard } from './navigation';

type Option = { label:string; value:string };
type Receipt = { label:string; at:string };
type TimeValue = { name:string; display:string };
type Row = { record_id:string; work_type:string; title:string; building:string; profession:string; status:string;
  start_time:string; end_time:string; sent_at:string; photo_count:number; receipts?:Receipt[]; time_fields?:TimeValue[] };
type Attachment = { name:string; url:string; preview_url?:string };
type Field = { id:string; name:string; type:number; value:unknown; display:string; editable:boolean; reason:string;
  affects:string[]; attachments:Attachment[]; relation_blocked?:boolean };
type Group = { key:string; label:string; fields:Field[] };
type Operation = { operation_id:string; status:string; message:string; steps:{ label:string; status:string; error?:string }[] };
type Detail = { record:Row; revision:string; groups:Group[]; editable:boolean; warnings:string[];
  deliveries:Receipt[]; pending_operation?:Operation };
type Submission = { scope:string; work_type:string; record_id:string; operation_id:string; expected_revision:string;
  changes:{ target:Record<string,string|null> }; reason:string };
type Attempt = { payload?:Submission; result?:Operation };
type StoredEdit = Attempt & { draft?:Record<string,string>; reason?:string };

const props = defineProps<{ scope?:string; user?:Dict }>();
const api = '/api/notice-timeline';
const dialogs = useDialog();
const filters = reactive({ scope:props.scope || 'ALL', work_type:'all', profession:'', from:'', to:'', q:'', missing:false });
const rows = ref<Row[]>([]), scopes = ref<Option[]>([]), types = ref<Option[]>([]), professions = ref<Option[]>([]);
const page = ref(1), total = ref(0), pageSize = ref(20), warnings = ref<string[]>([]), listError = ref(''), busy = ref(false);
const selected = ref<Row>(), detail = ref<Detail>(), detailBusy = ref(false), detailError = ref(''), saving = ref(false);
const needsRefresh = ref(false), saved = ref('');
const previewHidden = ref(false);
const currentScope = ref('ALL');
const draft = ref<Record<string,string>>({}), reason = ref(''), attempt = ref<Attempt>(), confirming = ref(false), photos = ref(false);
let listRequest:AbortController|undefined, detailRequest:AbortController|undefined;
const pages = computed(()=>Math.max(1, Math.ceil(total.value/pageSize.value)));
const gallery = computed(()=>detail.value?.groups.flatMap(group=>group.fields.flatMap(field=>
  field.attachments.map(file=>({ file, label:group.label+' · '+field.name })))) || []);
const displayGroups = computed(()=>detail.value?.groups.map(group=>({...group,fields:group.fields.filter(field=>field.type!==17)}))
  .filter(group=>group.fields.length) || []);
const fields = computed(()=>detail.value?.groups.find(item=>item.key==='target')?.fields.filter(field=>field.editable) || []);
const receipts = computed(()=>detail.value?.deliveries ?? selected.value?.receipts ??
  (selected.value?.sent_at?[{label:'实际发送',at:selected.value.sent_at}]:[]));
const previewTimes = computed(()=>selected.value?.time_fields?.length?selected.value.time_fields:[
  { name:'业务开始',display:selected.value?.start_time || '' },
  { name:'业务结束',display:selected.value?.end_time || '' },
]);
const mayResume = computed(()=>!props.user?.impersonation &&
  (detail.value?.editable || props.user?.modules?.includes('notice_time_edit')));
const localDate = (field:Field) => {
  if (typeof field.value !== 'number') return '';
  const date=new Date(field.value+8*3600000);
  return Number.isFinite(date.getTime()) ? date.toISOString().slice(0,19).replace(/:00$/, '') : '';
};
const edits = computed(()=>fields.value.filter(field=>field.id in draft.value && draft.value[field.id]!==localDate(field)));
const typeLabel = (kind:string) => types.value.find(option=>option.value===kind)?.label || kind;
const problem = (error:unknown) => error instanceof Error ? error.message : '请求暂未完成，请重试。';
const attachmentUrl = (value?:string) => value?.startsWith(api+'/attachment?') ? value : undefined;
const previewUrl = (value?:string) => attachmentUrl(value)?.replace(/([?&]preview=)1$/, '$1full');
const stateLabel = (state:string) => ({completed:'已核对',pending:'待同步',writing:'待回读',conflict:'需核对',
  abandoned:'已停止剩余同步'}[state] || '待处理');
const storageKey = (row:Row) => 'clipflow:notice-timeline:'+String(props.user?.open_id||'')+':'+row.work_type+':'+row.record_id;

async function readTimeline(path:string, signal:AbortSignal) {
  const read=()=>requestJson(path,{signal,cache:'no-store',timeoutMs:45000});
  try {
    return await read();
  } catch(error) {
    if(signal.aborted || !(error instanceof ApiError) || !(error.offline || [502,503,504].includes(error.status)))throw error;
    await waitWithSignal(250,signal);
    return read();
  }
}

async function load(pageNumber=1) {
  listRequest?.abort();
  const request = listRequest = new AbortController();
  if (filters.from && filters.to && filters.from>filters.to) {
    listError.value='结束日期须晚于或等于开始日期。';
    busy.value=false;
    return;
  }
  const params = new URLSearchParams({
    scope:filters.scope || 'ALL',work_type:filters.work_type || 'all',profession:filters.profession || '',
    from:filters.from,to:filters.to,q:filters.q,missing:filters.missing?'1':'0',page:String(pageNumber),
  });
  busy.value=true;
  listError.value='';
  if (currentScope.value!==params.get('scope')) {
    rows.value=[];
    total.value=0;
    warnings.value=[];
  }
  try {
    const path=api+'?'+params;
    const filtersAtRequest=JSON.stringify(filters);
    let data=await readTimeline(path,request.signal);
    for(const retryDelay of [240,1100,2800,0]){
      if(request.signal.aborted)return;
      rows.value=data.items;
      scopes.value=data.scope_options;
      types.value=data.types;
      professions.value=data.profession_options;
      warnings.value=data.warnings || [];
      total.value=data.total;
      page.value=data.page;
      pageSize.value=data.page_size;
      currentScope.value=params.get('scope') || 'ALL';
      busy.value=false;
      if(page.value>pages.value){void load(pages.value);return;}
      if(!data.refreshing || !retryDelay)break;
      await waitWithSignal(retryDelay,request.signal);
      if(request.signal.aborted || filtersAtRequest!==JSON.stringify(filters))break;
      try{
        data=await requestJson(path,{signal:request.signal,cache:'no-store',timeoutMs:2500,background:true});
      }catch(error){
        if(error instanceof ApiError && [401,403].includes(error.status))throw error;
        break;
      }
    }
  } catch(error) {
    if(!request.signal.aborted)listError.value=problem(error);
  } finally {
    if(listRequest===request)busy.value=false;
  }
}

async function readDetail(preferSnapshot=false) {
  const row=selected.value;
  if(!row)return;
  detailRequest?.abort();
  const request=detailRequest=new AbortController();
  const query=new URLSearchParams({work_type:row.work_type,record_id:row.record_id,scope:currentScope.value});
  detailBusy.value=true;
  detailError.value='';
  try {
    const path=api+'/detail?'+query;
    let data:Detail|null=null;
    if(preferSnapshot){
      try{
        data=await requestJson(path+'&snapshot=1',{signal:request.signal,cache:'no-store',timeoutMs:1500,queueTimeoutMs:1500}) as Detail|null;
      }catch(error){
        if(request.signal.aborted || error instanceof ApiError && [401,403,404].includes(error.status))throw error;
      }
    }
    if(request.signal.aborted || selected.value!==row)return;
    data ??= await readTimeline(path,request.signal) as Detail;
    if(request.signal.aborted || selected.value!==row)return;
    detail.value=data;
    needsRefresh.value=false;
    if (data.pending_operation) {
      attempt.value={...attempt.value,result:data.pending_operation};
      persist();
    }
  } catch(error) {
    if(!request.signal.aborted) {
      const status=(error as {status?:number}).status;
      if(status===401 || status===403 || status===404){
        previewHidden.value=true;
        detail.value=undefined;
        attempt.value=undefined;
        draft.value={};
        reason.value='';
        confirming.value=false;
      }
      detailError.value=problem(error);
    }
  } finally {
    if(detailRequest===request)detailBusy.value=false;
  }
}

function open(row:Row) {
  selected.value=row;
  previewHidden.value=false;
  detail.value=undefined;
  draft.value={};
  reason.value='';
  confirming.value=false;
  photos.value=false;
  needsRefresh.value=false;
  saved.value='';
  attempt.value=undefined;
  if (props.user?.open_id && !props.user.impersonation) {
    try {
      const stored=JSON.parse(sessionStorage.getItem(storageKey(row))||'null') as StoredEdit|null;
      if(stored){
        draft.value=stored.draft || {};
        reason.value=stored.reason || '';
        if(stored.payload || stored.result)attempt.value={payload:stored.payload,result:stored.result};
      }
    } catch { /* Optional recovery store. */ }
  }
  void readDetail(!attempt.value&&!Object.keys(draft.value).length);
}
function close() {
  if (saving.value)return;
  if (hasDraft() && !attempt.value) {
    dialogs.warning({title:'放弃未保存的时间更正？',positiveText:'放弃',negativeText:'继续编辑',onPositiveClick:()=>{
      discardDraft();
      close();
    }});
    return;
  }
  detailRequest?.abort();
  selected.value=undefined;
}
function hasDraft() {
  return detail.value ? edits.value.length>0 : Object.keys(draft.value).length>0;
}
function persist() {
  if (!selected.value || !props.user?.open_id || props.user.impersonation)return;
  try {
    const key=storageKey(selected.value);
    if(attempt.value || hasDraft()) sessionStorage.setItem(key,JSON.stringify({...attempt.value,draft:draft.value,reason:reason.value}));
    else sessionStorage.removeItem(key);
  } catch { /* The server also retains accepted tasks. */ }
}
function discardDraft() {
  draft.value={};
  reason.value='';
  persist();
}
function confirmSave() {
  if (!edits.value.length || attempt.value || !detail.value?.editable || needsRefresh.value)return;
  saved.value='';
  confirming.value=true;
}
async function save() {
  if (saving.value || !selected.value || !detail.value?.editable || attempt.value || !edits.value.length || needsRefresh.value)return;
  const {record_id,work_type}=selected.value;
  attempt.value={payload:{scope:currentScope.value,work_type,record_id,
    operation_id:'timeline-'+Array.from(crypto.getRandomValues(new Uint8Array(16)),byte=>byte.toString(16).padStart(2,'0')).join(''),
    expected_revision:detail.value.revision,
    changes:{target:Object.fromEntries(edits.value.map(field=>[field.id,draft.value[field.id] || null]))},reason:reason.value.trim()}};
  confirming.value=false;
  persist();
  await continueSave();
}
async function continueSave(stop=false) {
  const operation=attempt.value;
  if (!operation || saving.value || !mayResume.value)return;
  const id=operation.result?.operation_id;
  if (!id && !operation.payload)return;
  const url=id?api+'/operations/'+encodeURIComponent(id)+(stop?'/abandon':'/retry'):api+'/save';
  saving.value=true;
  detailError.value='';
  try {
    const result=await requestJson(url,{method:'POST',body:JSON.stringify(id?{}:operation.payload),timeoutMs:120000}) as Operation;
    if (result.status==='completed' || result.status==='abandoned') {
      attempt.value=undefined;
      discardDraft();
      saved.value=result.status==='completed'?'已同步并回读核对。':'已停止剩余同步。';
      void readDetail();
      void load(page.value);
    } else {
      attempt.value={...operation,result};
      persist();
    }
  } catch(error) {
    const status=(error as {status?:number}).status;
    if(!id && status && [400,401,403,404,409,422].includes(status)){
      attempt.value=undefined;
      persist();
      if(status===409)needsRefresh.value=true;
    }
    detailError.value=problem(error);
  } finally {
    saving.value=false;
  }
}
const removeGuard = registerNavigationGuard((_url,proceed)=>{
  if (saving.value)return false;
  if (!hasDraft() || attempt.value)return true;
  dialogs.warning({title:'放弃未保存的时间更正？',positiveText:'放弃并离开',negativeText:'继续编辑',
    onPositiveClick:()=>{discardDraft();proceed();}});
  return false;
});
onMounted(()=>void load());
onBeforeUnmount(()=>{listRequest?.abort();detailRequest?.abort();removeGuard();});
</script>

<template>
  <section class="timeline" aria-label="通告时间台账" data-v2-inline-feedback>
    <header class="timeline-head"><h1><Clock3 :size="22" aria-hidden="true"/>通告时间台账</h1>
      <NButton secondary size="small" :loading="busy" @click="load(page)"><RefreshCw :size="15"/>刷新</NButton>
    </header>
    <form class="timeline-filters" @submit.prevent="load()">
      <label>楼栋<NSelect v-model:value="filters.scope" :options="scopes" size="small" /></label>
      <label>通告类型<NSelect v-model:value="filters.work_type" :options="types" size="small" /></label>
      <label>专业<NSelect v-model:value="filters.profession" :options="[{label:'全部专业',value:''},...professions]" size="small" /></label>
      <label>起始日期<input v-model="filters.from" type="date"/></label>
      <label>截止日期<input v-model="filters.to" type="date"/></label>
      <label class="timeline-search">名称或编号<input v-model.trim="filters.q" type="search" maxlength="200"/></label>
      <label class="timeline-toggle"><input v-model="filters.missing" type="checkbox"/>只看时间缺失</label>
      <NButton type="primary" attr-type="submit" size="small" :loading="busy"><Search :size="15"/>查询</NButton>
    </form>
    <NAlert v-if="listError" type="error" role="alert">{{ listError }}</NAlert>
    <NAlert v-if="warnings.length" type="warning" role="status">{{ warnings.join(' · ') }}</NAlert>
    <div class="timeline-table" :aria-busy="busy">
      <div class="timeline-row timeline-labels" aria-hidden="true"><span>记录</span><span>楼栋 / 专业</span>
        <span>实际发送</span><span>业务开始</span><span>业务结束</span><span>照片</span></div>
      <button v-for="row in rows" :key="row.work_type+':'+row.record_id" type="button" class="timeline-row timeline-item" @click="open(row)">
        <span><b :title="row.title">{{ row.title }}</b><small>{{ typeLabel(row.work_type) }} · {{ row.status }}</small></span>
        <span>{{ [row.building,row.profession].filter(Boolean).join(' / ') || '—' }}</span>
        <span><small>实际发送</small>{{ row.sent_at || '—' }}</span>
        <span><small>业务开始</small>{{ row.start_time || '—' }}</span>
        <span><small>业务结束</small>{{ row.end_time || '—' }}</span>
        <span class="timeline-photos"><Image v-if="row.photo_count" :size="14" aria-hidden="true"/>{{ row.photo_count || '—' }}<ChevronRight :size="14" aria-hidden="true"/></span>
      </button>
      <div v-if="!rows.length" class="timeline-empty" role="status">
        <NSpin v-if="busy" size="small"/> {{ busy?'读取台账中…':listError?'读取失败':'暂无符合条件的记录' }}
      </div>
    </div>
    <footer class="timeline-footer"><span>共 {{ total }} 条</span>
      <NButton size="small" aria-label="上一页" :disabled="busy||page===1" @click="load(page-1)"><ChevronLeft :size="15"/></NButton>
      <span>{{ page }} / {{ pages }}</span>
      <NButton size="small" aria-label="下一页" :disabled="busy||page>=pages" @click="load(page+1)"><ChevronRight :size="15"/></NButton>
    </footer>

    <NDrawer :show="!!selected" :width="720" :mask-closable="false" :close-on-esc="!saving" class="timeline-drawer" @update:show="visible=>{if(!visible)close()}">
      <NDrawerContent :title="selected?.title || '通告详情'" :closable="!saving">
        <NAlert v-if="saved" type="success" role="status">{{ saved }}</NAlert>
        <NAlert v-if="detailError" type="error" role="alert">{{ detailError }}</NAlert>
        <p v-if="detailBusy&&!detail" class="timeline-muted" role="status">正在读取详情…</p>
        <NButton v-if="detailError&&!detail" size="small" @click="readDetail()">重新读取详情</NButton>
        <section v-if="attempt" class="timeline-detail-section" aria-label="同步状态" role="status">
          <h2>{{ saving?'正在同步':stateLabel(attempt.result?.status || 'pending') }}</h2>
          <p>{{ attempt.result?.message || '保存结果待核验，继续原操作即可。' }}</p>
          <ul v-if="attempt.result?.steps?.length"><li v-for="(step,index) in attempt.result.steps" :key="index">{{ step.label }} · {{ stateLabel(step.status) }} {{ step.error }}</li></ul>
          <NButton size="small" :disabled="saving||!mayResume" @click="continueSave()">继续原操作</NButton>
          <NButton v-if="attempt.result" size="small" quaternary :disabled="saving||!mayResume"
            @click="dialogs.warning({title:'停止剩余同步？',positiveText:'停止',negativeText:'继续核对',onPositiveClick:()=>continueSave(true)})">停止剩余同步</NButton>
        </section>
        <section v-if="detail || (!previewHidden && receipts.length)" class="timeline-detail-section"><h2>发送回执</h2>
          <dl v-if="receipts.length" class="timeline-fields"><div v-for="item in receipts" :key="item.label"><dt>{{ item.label }}</dt><dd>{{ item.at }}</dd></div></dl>
          <p v-else class="timeline-muted">暂无可核验的发送回执</p>
        </section>
        <section v-if="selected&&!detail&&!previewHidden" class="timeline-detail-section" aria-label="已同步的时间字段">
          <h2>已同步的时间字段</h2>
          <dl class="timeline-fields"><div v-for="field in previewTimes" :key="field.name"><dt>{{ field.name }}</dt><dd>{{ field.display || '—' }}</dd></div></dl>
        </section>
        <template v-if="detail">
          <div v-if="!detail.revision" class="timeline-detail-section">
            <NButton size="small" :loading="detailBusy" @click="readDetail()">核对最新记录</NButton>
          </div>
          <NAlert v-if="detail.warnings.length" type="warning">{{ detail.warnings.join(' · ') }}</NAlert>
          <section v-for="group in displayGroups" :key="group.key" class="timeline-detail-section">
            <h2>{{ group.label }}</h2>
            <dl class="timeline-fields">
              <div v-for="field in group.fields" :key="field.id">
                <dt><label :for="group.key+field.id">{{ field.name }}</label></dt>
                <dd v-if="field.editable&&group.key==='target'">
                  <input :id="group.key+field.id" type="datetime-local" step="1" :value="draft[field.id]??localDate(field)"
                    :disabled="saving||!!attempt" @input="draft[field.id]=($event.target as HTMLInputElement).value;persist()"/>
                  <small v-if="draft[field.id]??field.display">{{ draft[field.id]?.replace('T',' ') ?? field.display }}（北京时间）</small>
                  <small v-if="field.affects.length">{{ field.affects.join('、') }}</small>
                </dd>
                <dd v-else :title="field.reason || undefined">{{ field.display || '—' }}
                  <small v-if="field.relation_blocked">{{ field.reason }}</small>
                </dd>
              </div>
            </dl>
          </section>
          <section v-if="gallery.length" class="timeline-detail-section">
            <NButton secondary size="small" :aria-expanded="photos" @click="photos=!photos"><Image :size="16"/>{{ photos?'收起':'查看' }}照片与附件 {{ gallery.length }}</NButton>
            <ul v-if="photos" class="timeline-gallery"><li v-for="({file,label},index) in gallery" :key="index">
              <a v-if="previewUrl(file.preview_url)" :href="previewUrl(file.preview_url)" target="_blank" rel="noopener">
                <img :src="attachmentUrl(file.preview_url)" :alt="file.name" loading="lazy"/></a>
              <small>{{ label }}</small><a v-if="attachmentUrl(file.url)" :href="attachmentUrl(file.url)" download>{{ file.name }}</a>
            </li></ul>
          </section>
          <section v-if="confirming" class="timeline-detail-section" aria-label="核对更正">
            <h2>核对更正</h2>
            <ul><li v-for="field in edits" :key="field.id">{{ field.name }} {{ field.display || '空白' }} → {{ draft[field.id]?.replace('T',' ') || '空白' }}
              <small v-if="field.affects.length">联动 {{ field.affects.join('、') }}</small></li></ul>
            <label>更正原因<input :value="reason" maxlength="500" @input="reason=($event.target as HTMLInputElement).value;persist()"/></label>
          </section>
        </template>
        <template #footer>
          <NButton v-if="(detailError||needsRefresh)&&!attempt&&detail?.revision" :disabled="saving||detailBusy" @click="readDetail()">读取最新版本</NButton>
          <NButton v-if="confirming" @click="confirming=false">继续修改</NButton>
          <NButton v-if="confirming" type="primary" :disabled="!edits.length||detailBusy||needsRefresh" :loading="saving" @click="save">确认同步</NButton>
          <NButton v-else-if="detail?.editable&&!attempt" type="primary" :disabled="!edits.length||detailBusy||needsRefresh" @click="confirmSave">核对修改</NButton>
        </template>
      </NDrawerContent>
    </NDrawer>
  </section>
</template>

<style scoped>
.timeline{display:grid;gap:12px;min-width:0;color:var(--v2-ink)}
.timeline-head,.timeline-footer{display:flex;align-items:center;gap:10px;justify-content:flex-end}
.timeline-head h1{display:flex;align-items:center;gap:9px;font-size:21px;margin:0 auto 0 0}
.timeline-head h1 svg{color:var(--v2-blue)}
.timeline-filters{display:flex;flex-wrap:wrap;align-items:end;gap:8px;padding:10px 12px;border:1px solid var(--v2-border);background:var(--v2-surface);border-radius:8px}
.timeline-filters label,.timeline-detail-section label{display:grid;gap:3px;font-size:12px;color:var(--v2-muted);min-width:104px}
.timeline-filters input,.timeline-fields input,.timeline-detail-section label input{width:100%;min-width:0;height:29px;border:1px solid var(--v2-border);border-radius:5px;background:var(--v2-surface);color:var(--v2-ink);padding:0 6px;font:inherit;box-sizing:border-box}
.timeline-filters .timeline-search{flex:1;min-width:135px}
.timeline-filters .timeline-toggle{display:flex;align-items:center;min-height:28px}
.timeline-toggle input{width:auto;height:auto}
.timeline-table{background:var(--v2-surface);border:1px solid var(--v2-border);border-radius:8px;overflow:hidden}
.timeline-row{display:grid;grid-template-columns:minmax(150px,1.5fr) minmax(86px,.8fr) repeat(3,minmax(105px,1fr)) minmax(52px,.4fr);gap:8px;align-items:center;text-align:left;padding:8px 12px;font-size:13px}
.timeline-labels{color:var(--v2-muted);background:var(--v2-bg)}
.timeline-item{width:100%;border:0;border-top:1px solid var(--v2-border);background:transparent;color:inherit;min-height:48px;cursor:pointer}
.timeline-item:hover,.timeline-item:focus-visible{background:var(--v2-palette-selection)}
.timeline-item span{min-width:0;overflow-wrap:anywhere}
.timeline-item b{display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.timeline-item small,.timeline-muted,.timeline-gallery small,.timeline-fields small{color:var(--v2-muted);display:block;font-size:12px}
.timeline-item :nth-child(n+3)>small{display:none}
.timeline-photos{display:flex;align-items:center;gap:5px;justify-content:flex-end}
.timeline-footer>span:first-child{margin-right:auto}
.timeline-empty{padding:24px;text-align:center;color:var(--v2-muted)}
.timeline-detail-section{border-bottom:1px solid var(--v2-border);padding:10px 0;min-width:0}
.timeline-detail-section h2{margin:0 0 7px;font-size:15px}
.timeline-fields{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(184px,100%),1fr));gap:10px;margin:0}
.timeline-fields dt{font-size:12px;color:var(--v2-muted)}
.timeline-fields dd{margin:4px 0 0;overflow-wrap:anywhere}
.timeline-gallery{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(116px,100%),1fr));gap:8px;list-style:none;padding:0}
.timeline-gallery li{min-width:0;overflow-wrap:anywhere}
.timeline-gallery img{width:100%;aspect-ratio:4/3;object-fit:contain;background:var(--v2-bg);border-radius:6px}
.timeline-detail-section ul{padding-left:20px}
.timeline-detail-section .timeline-gallery{padding:0}
:global(.timeline-drawer){max-width:100vw}
@media(max-width:760px){
  .timeline-filters{display:grid;grid-template-columns:repeat(2,minmax(0,1fr))}
  .timeline-filters label{min-width:0}
  .timeline-filters label:nth-child(3),.timeline-filters .timeline-search{grid-column:1/-1}
  .timeline-filters button[type=submit]{justify-self:end}
  .timeline-filters input,.timeline-fields input{height:36px;font-size:16px}
  .timeline-labels{display:none}
  .timeline-item{grid-template-columns:repeat(2,minmax(0,1fr));padding:10px;gap:5px 8px}
  .timeline-item span:first-child{grid-column:1/-1}
  .timeline-item :nth-child(n+3)>small{display:block}
}
</style>
