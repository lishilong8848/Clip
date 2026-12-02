<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue';
import { NButton } from 'naive-ui';
import { ExternalLink, FileSpreadsheet } from 'lucide-vue-next';
import ConfirmDialog from '../components/ConfirmDialog.vue';
import { requestJson } from './client';

type Row = {row:number; key:string; action:string; fields:Record<string,unknown>; preserved?:string[]; reason?:string; done?:boolean; outcome?:string};
type Preview = {id:string; status:string; rows:Row[]; remaining:number; counts:Record<string,number>; total_rows:number; total_pages:number; page:number};
type Automation = {enabled:boolean; interval_minutes:number; state:string; message:string; busy:boolean;
  last_run:number|null; next_run:number|null; authorized?:boolean; last_counts?:Record<string,number>; waiting_review?:boolean|number};
type Command = 'configure'|'authorize'|'run';
const api = '/api/dingtalk-sync';
const xlsx = 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet';
const source = ref(''), target = ref(''), file = ref<File>(), preview = ref<Preview>();
const busy = ref(''), error = ref(''), confirming = ref<''|'manual'|'configure'|'run'>('');
const actions: Record<string,string> = {create:'新增',fill:'补空',skip:'跳过',conflict:'冲突'};
const summary = computed(() => Object.entries(actions).map(([k,v]) => v + ' ' + (preview.value?.counts[k] || 0)).join(' · '));
const states: Record<string,string> = {idle:'空闲', queued:'已排队', authorizing:'主机授权中', running:'正在同步',
  ready:'授权就绪', success:'同步完成', needs_auth:'等待主机授权', error:'执行失败', waiting_review:'等待人工核对'};
const canAutomate = ref(false), automation = ref<Automation>(), autoError = ref('');
const enabled = ref(false), minutes = ref(30);
const changed = computed(()=>automation.value && (enabled.value !== automation.value.enabled || minutes.value !== automation.value.interval_minutes));
const validMinutes = computed(()=>Number.isInteger(minutes.value) && minutes.value >= 15 && minutes.value <= 1440);
const confirmText = computed(() => {
  if (confirming.value === 'run') return '程序主机将下载当前文档，并向指定飞书表正式新增记录或补齐空字段。';
  if (confirming.value === 'configure') return '启用后立即排程，每 ' + minutes.value + ' 分钟自动下载并同步至指定飞书表。';
  return '本次将处理 ' + (preview.value?.remaining || 0) + ' 行。已有记录仅补空字段，冲突行跳过。';
});
const alive = new AbortController();
let poll = 0;
let revision = 0;

function stamp(seconds:number|null) {
  return seconds ? new Intl.DateTimeFormat('zh-CN',{dateStyle:'short',timeStyle:'short',timeZone:'Asia/Shanghai'}).format(seconds*1000) : '—';
}
function acceptStatus(next:Automation, reset:boolean) {
  if (reset || !changed.value) {
    enabled.value = next.enabled;
    minutes.value = next.interval_minutes;
  }
  automation.value = next;
}
async function readStatus() {
  if (alive.signal.aborted || !canAutomate.value) return;
  const read = ++revision;
  const next = await requestJson(api+'/automation', {cache:'no-store',signal:alive.signal}) as Automation;
  if (read===revision) { acceptStatus(next,false); autoError.value=''; }
}
function scheduleStatus() {
  window.clearTimeout(poll);
  if (alive.signal.aborted || !canAutomate.value) return;
  poll = window.setTimeout(async ()=>{
    try { if (!document.hidden && !busy.value) await readStatus(); }
    catch (e) { autoError.value=(e as Error).message; if ((e as {status?:number}).status===403) canAutomate.value=false; }
    scheduleStatus();
  }, automation.value?.busy ? 2000 : 60000);
}
async function autoCommand(command:Command) {
  if (busy.value || !canAutomate.value) return;
  busy.value = command;
  revision++;
  autoError.value = '';
  window.clearTimeout(poll);
  try {
    const configure = command === 'configure';
    const next = await requestJson(api+'/automation'+(configure?'':'/'+command), {
      method:configure?'PUT':'POST', body:JSON.stringify(configure?{enabled:enabled.value,interval_minutes:minutes.value}:{}),
      signal:alive.signal,
    }) as Automation;
    acceptStatus(next,true);
  } catch (e) { autoError.value=(e as Error).message; if ((e as {status?:number}).status===403) canAutomate.value=false; }
  finally { busy.value=''; scheduleStatus(); }
}
function resolveConfirm(ok:boolean) {
  const command=confirming.value;
  confirming.value='';
  if (!ok) return;
  if (command==='manual') void run('confirm');
  else if (command) void autoCommand(command);
}

async function load() {
  const state = await requestJson(api+'?page=1', {cache:'no-store',signal:alive.signal});
  source.value = state.source;
  target.value = state.target;
  preview.value = state.preview;
  canAutomate.value = state.can_automate === true;
  if (canAutomate.value && state.automation) acceptStatus(state.automation,true);
  else automation.value = undefined;
  autoError.value = state.automation_error || '';
}
async function reload() {
  if (busy.value) return;
  busy.value = 'load';
  try { await load(); error.value=''; } catch (e) { error.value = (e as Error).message; }
  finally { busy.value=''; scheduleStatus(); }
}
function visibleAgain() {
  if (!document.hidden && !busy.value && canAutomate.value) {
    void readStatus().catch(e => { autoError.value=(e as Error).message; });
  }
}
onMounted(() => {
  document.addEventListener('visibilitychange',visibleAgain);
  void reload();
});
onBeforeUnmount(()=>{ alive.abort(); window.clearTimeout(poll); document.removeEventListener('visibilitychange',visibleAgain); });
async function turnPage(page:number) {
  if (busy.value || !preview.value) return;
  const params = new URLSearchParams({page:String(page),id:preview.value.id});
  busy.value='page';
  try {
    preview.value=await requestJson(api+'/preview?'+params, {cache:'no-store',signal:alive.signal}) as Preview;
    error.value='';
  } catch(e) { error.value=(e as Error).message; }
  finally { busy.value=''; }
}
function selectFile(event:Event) {
  file.value = (event.target as HTMLInputElement).files?.[0];
  preview.value = undefined;
  error.value = '';
}
async function run(mode:'preview'|'confirm') {
  if (busy.value) return;
  const id = preview.value?.id;
  if (mode === 'preview' && (!file.value || file.value.size > 16 * 1024 * 1024)) {
    error.value = '请选择 16 MiB 以内的 .xlsx 文件。'; return;
  }
  if (mode !== 'confirm') preview.value = undefined;
  busy.value = mode;
  error.value = '';
  try {
    preview.value = await requestJson(api + '/' + mode + '?page=1', {
      method:'POST', timeoutMs:180000, signal:alive.signal,
      headers:{'Content-Type':mode === 'preview' ? xlsx : 'application/json'},
      body:mode === 'preview' ? file.value : JSON.stringify(mode === 'confirm' ? {preview_id:id,confirm:true} : {}),
    }) as Preview;
  } catch (e) {
    error.value = (e as Error).message;
    if (mode === 'confirm') {
      try { await load(); } catch { /* Keep the original receipt for retry. */ }
    }
  } finally { busy.value = ''; }
}
function display(name:string, value:unknown) {
  if (name === '演练日期' && typeof value === 'number') {
    return new Intl.DateTimeFormat('zh-CN',{dateStyle:'medium',timeZone:'Asia/Shanghai'}).format(value);
  }
  return Array.isArray(value) ? value.join('、') : String(value);
}
</script>

<template>
  <section class="drill-sync">
    <header><FileSpreadsheet :size="26" aria-hidden="true"/><h1>钉钉文档同步</h1></header>
    <article>
      <h2>演练问题</h2>
      <p>在钉钉选择「下载 / 导出 → Excel」，取消勾选附件。没有下载权限时，请联系文档所有者授权，或由有权限的人员提供导出的 .xlsx 文件。</p>
      <p>预览按「演练问题」工作表第一行表头和账号楼栋权限，匹配飞书「【细分】阿里抽演场景」中的问题编码。</p>
      <nav aria-label="同步来源与目标">
        <a v-if="source" :href="source" target="_blank" rel="noopener noreferrer">打开钉钉源文档 <ExternalLink :size="14"/></a>
        <a v-if="target" :href="target" target="_blank" rel="noopener noreferrer">查看飞书目标表 <ExternalLink :size="14"/></a>
      </nav>
      <label>已授权导出的 Excel<input type="file" accept=".xlsx" :disabled="!!busy" @change="selectFile"></label>
      <div class="controls">
        <NButton type="primary" :disabled="!file || !!busy" :loading="busy==='preview'" @click="run('preview')">预览差异</NButton>
      </div>
    </article>
    <p v-if="error" class="error" role="alert">{{ error }} <NButton size="small" :disabled="!!busy" @click="reload">重新读取</NButton></p>
    <article v-if="preview">
      <header><h2>{{ preview.status === 'complete' ? '同步结果' : '差异预览' }}</h2><span>{{ preview.total_rows ?? preview.rows.length }} 行</span></header>
      <p>预览计划 · {{ summary }}</p>
      <p v-if="preview.status !== 'preview'">本次写入并回读 {{ preview.rows.filter(r=>r.outcome==='written').length }} 行，已存在并核对一致 {{ preview.rows.filter(r=>r.outcome==='verified').length }} 行。</p>
      <p v-if="!preview.rows.length">当前账号楼栋范围内没有演练问题。</p>
      <div class="rows" v-else>
        <details v-for="r in preview.rows" :key="r.row">
          <summary><span class="row-no">第 {{ r.row }} 行</span> <strong>{{ r.key || '编码不完整' }}</strong>
            <span :class="{error:r.action==='conflict'}">{{ r.done ? '已核对' : actions[r.action] }}</span></summary>
          <p v-if="r.reason">{{ r.reason }}</p>
          <p v-if="r.preserved?.length">保留飞书原值 · {{ r.preserved.join('、') }}</p>
          <dl v-if="r.action==='create' || r.action==='fill'"><template v-for="(value,name) in r.fields" :key="name">
            <dt>{{ name }}</dt><dd>{{ display(String(name),value) }}</dd>
          </template></dl>
        </details>
      </div>
      <nav v-if="preview.total_pages>1" aria-label="预览分页">
        <NButton size="small" :disabled="!!busy || preview.page<=1" @click="turnPage(preview.page-1)">上一页</NButton>
        <span>{{ preview.page }} / {{ preview.total_pages }}</span>
        <NButton size="small" :disabled="!!busy || preview.page>=preview.total_pages" @click="turnPage(preview.page+1)">下一页</NButton>
      </nav>
      <footer v-if="preview.remaining"><NButton type="primary" :disabled="!!busy" :loading="busy==='confirm'" @click="confirming='manual'">确认写入 {{ preview.remaining }} 行</NButton></footer>
    </article>
    <article v-if="canAutomate" aria-label="主机自动同步">
      <header><h2>主机自动同步</h2><span v-if="automation">{{ states[automation.state] || automation.state }}</span></header>
      <p>请由有导出权限的人员在程序主机专用 Edge 窗口登录钉钉。授权操作只验证「演练问题」能否正确导出。</p>
      <p v-if="autoError" class="error" role="alert">{{ autoError }}</p>
      <template v-if="automation">
        <p v-if="automation.message" role="status">{{ automation.message }}</p>
        <p v-if="automation.waiting_review && automation.state!=='waiting_review'">有同步结果等待人工核对。</p>
        <dl><dt>上次执行</dt><dd>{{ stamp(automation.last_run) }}</dd>
          <dt>下次执行</dt><dd>{{ stamp(automation.next_run) }}</dd>
          <template v-if="automation.last_counts && Object.keys(automation.last_counts).length"><dt>上次处理</dt>
            <dd>{{ Object.entries(automation.last_counts).map(([k,n])=>(actions[k] || k)+' '+n).join(' · ') }}</dd></template>
        </dl>
        <p v-if="automation.authorized===false">首次运行前，请先完成主机登录授权。</p>
        <div class="controls"><NButton :disabled="!!busy || automation.busy" @click="autoCommand('authorize')">主机登录授权</NButton>
          <NButton :disabled="!!busy || automation.busy || automation.authorized===false" @click="confirming='run'">立即下载并同步</NButton></div>
        <fieldset><legend>定时同步</legend>
          <label class="toggle"><input type="checkbox" v-model="enabled" :disabled="!!busy">启用定时下载并写入飞书</label>
          <label>执行间隔（分钟）<input type="number" min="15" max="1440" step="1" v-model.number="minutes" :disabled="!!busy"></label>
          <NButton :disabled="!!busy || !changed || !validMinutes || (enabled && (automation.busy || automation.authorized===false))" @click="enabled ? confirming='configure' : autoCommand('configure')">保存定时设置</NButton>
        </fieldset>
      </template>
    </article>
    <ConfirmDialog :open="!!confirming" :title="confirming==='configure'?'启用定时同步？':confirming==='run'?'立即下载并写入飞书？':'写入演练问题到飞书？'" :message="confirmText"
      :confirm-label="confirming==='configure'?'确认启用':'确认写入'" @resolve="resolveConfirm" />
  </section>
</template>

<style scoped>
.drill-sync{width:min(100%,64rem);margin:auto;display:grid;gap:1rem;color:var(--v2-text,inherit)}
header,nav,.controls,summary{display:flex;align-items:center;gap:.75rem;flex-wrap:wrap}
h1,h2{margin:0}h1{font-size:1.5rem}h2{font-size:1.1rem}
article{padding:clamp(1rem,2vw,1.6rem);border:1px solid var(--v2-border,#ccd5db);border-radius:12px;background:var(--v2-panel,transparent)}
p{line-height:1.6;margin:.7rem 0}nav{margin:1rem 0}a{display:inline-flex;align-items:center;gap:.3rem;color:var(--v2-accent,#146785)}
label{display:grid;gap:.45rem;font-weight:600}input{max-width:100%}.controls,footer{margin-top:1rem}
.rows{max-height:55vh;overflow:auto}details{border-top:1px solid var(--v2-border,#ccd5db);padding:.6rem 0}
summary{cursor:pointer;overflow-wrap:anywhere}summary strong{flex:1}.row-no{font-size:.85rem}
dl{display:grid;grid-template-columns:minmax(5rem,10rem) minmax(0,1fr);gap:.4rem;font-size:.9rem}
dd{margin:0;white-space:pre-wrap;overflow-wrap:anywhere}.error{color:var(--v2-danger,#b23c32)}
fieldset{display:flex;align-items:end;flex-wrap:wrap;gap:1rem;margin-top:1rem;padding:1rem;border:1px solid var(--v2-border,#ccd5db);border-radius:8px}
fieldset .toggle{display:flex;align-items:center}fieldset input[type=number]{width:8rem;padding:.35rem}
</style>
