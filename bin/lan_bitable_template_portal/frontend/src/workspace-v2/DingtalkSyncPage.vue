<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref } from 'vue';
import { NButton, NSwitch } from 'naive-ui';
import { ArrowRight, ChevronDown, ExternalLink, FileSpreadsheet, RefreshCw, Search, ShieldCheck, Upload } from 'lucide-vue-next';
import ConfirmDialog from '../components/ConfirmDialog.vue';
import { requestJson } from './client';

type Row = {row:number; key:string; action:string; fields:Record<string,unknown>; preserved?:string[]; reason?:string; outcome?:string};
type Receipt = {id:string; status:string; rows:Row[]; remaining:number; counts:Record<string,number>; outcomes?:Record<string,number>; total_rows:number; visible_rows?:number; total_pages:number; page:number; expires?:number};
type Automation = {enabled:boolean; interval_minutes:number; state:string; message:string; busy:boolean; last_run:number;
  next_run:number; authorized:boolean; owned_by_viewer?:boolean; has_review?:boolean};
type Command = 'configure'|'authorize'|'run';
type Mode = 'manual'|'auto';
type Filter = 'create'|'fill'|'skip'|'conflict'|'written'|'verified';

const api = '/api/dingtalk-sync';
const xlsx = 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet';
const actions:Record<Filter,string> = {create:'新增',fill:'补空',skip:'跳过',conflict:'冲突',written:'已写入并回读',verified:'已核对一致'};
const states:Record<string,string> = {idle:'空闲',queued:'已受理',authorizing:'等待主机扫码',running:'同步中',
  ready:'钉钉已授权',success:'同步完成',needs_auth:'需要钉钉授权',needs_target_auth:'飞书权限待处理',
  error:'执行失败',waiting_review:'有冲突待核对'};
const formatter = new Intl.DateTimeFormat('zh-CN',{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hour12:false,timeZone:'Asia/Shanghai'});
const source = ref(''), target = ref(''), sheet = ref('演练问题');
const loaded = ref(false), mode = ref<Mode>('manual'), busy = ref(''), error = ref(''), fileError = ref(''), autoError = ref(''), note = ref('');
const file = ref<File>(), input = ref<HTMLInputElement>(), dragging = ref(false);
const manual = ref<Receipt>(), autoReceipt = ref<Receipt>(), stage = ref<HTMLElement>();
const filter = ref<Filter|''>(''), query = ref(''), search = ref(''), expanded = ref<number>();
const automation = ref<Automation>(), canAutomate = ref(false), enabled = ref(false), minutes = ref<number|string>(30);
const confirm = ref<Command|'manual'|''>('');
const alive = new AbortController();
let timer = 0, revision = 0, polling = false;

const shown = computed(() => mode.value === 'manual' ? manual.value : autoReceipt.value);
const metrics = computed(() => {
  if (!shown.value) return [];
  const keys:Filter[] = shown.value.status === 'preview' && mode.value === 'manual'
    ? ['create','fill','skip','conflict'] : ['written','verified','skip','conflict'];
  return keys.map(key => ({key,label:actions[key],
    count:((key==='written'||key==='verified') ? shown.value?.outcomes?.[key] : shown.value?.counts[key]) ?? 0}));
});
const changed = computed(() => !!automation.value && (enabled.value !== automation.value.enabled || minutes.value !== automation.value.interval_minutes));
const validMinutes = computed(() => typeof minutes.value==='number' && Number.isInteger(minutes.value) && minutes.value>=15 && minutes.value<=1440);
const ownAuthorization = computed(() => !!(automation.value?.authorized && automation.value?.owned_by_viewer));
const otherOwner = computed(() => !!(automation.value?.enabled && !automation.value.owned_by_viewer));
const receiptTitle = computed(() => mode.value==='auto'?'最近一次同步回执':shown.value?.status==='complete'?'同步结果':shown.value?.status==='partial'?'同步回执待核对':'差异预览');
const confirmText = computed(() => confirm.value==='configure'
  ? '保存后将开始执行，此后每 '+minutes.value+' 分钟下载最新文档并同步到飞书。'
  : confirm.value==='run' ? '程序主机将重新下载钉钉文档，匹配问题编码后新增记录或补齐空字段。'
  : '将处理本批预览中剩余的 '+(manual.value?.remaining||0)+' 行。飞书原有内容会保留，冲突行会跳过。');
const stamp = (seconds?:number) => seconds ? formatter.format(seconds*1000) : '—';
const message = (e:unknown) => e instanceof Error ? e.message : '请求未完成，请重试。';
const denied = (e:unknown) => (e as {status?:number}).status===403;
function acceptStatus(next:Automation, reset=false) {
  if (!next.has_review || (automation.value && automation.value.last_run!==next.last_run)) autoReceipt.value=undefined;
  if (reset || !changed.value) { enabled.value=next.enabled; minutes.value=next.interval_minutes; }
  automation.value=next;
}
function resetFilters() {
  filter.value=''; query.value=''; search.value=''; expanded.value=undefined;
}
function removeAccess(autoOnly:boolean) {
  if (autoOnly) {
    canAutomate.value=false; autoReceipt.value=undefined; mode.value='manual'; resetFilters();
  } else {
    loaded.value=false; manual.value=undefined; autoReceipt.value=undefined; file.value=undefined;
    canAutomate.value=false; window.clearTimeout(timer);
  }
}
async function readStatus() {
  if (!canAutomate.value || alive.signal.aborted || polling || document.hidden || busy.value) return;
  polling=true;
  const key=++revision;
  try {
    const next=await requestJson(api+'/automation',{cache:'no-store',background:true,signal:alive.signal}) as Automation;
    if (key===revision) { acceptStatus(next); autoError.value=''; }
  } catch(e) {
    if (!alive.signal.aborted && key===revision) {
      autoError.value=message(e);
      if (denied(e)) removeAccess(true);
    }
  } finally { polling=false; }
}
function scheduleStatus() {
  window.clearTimeout(timer);
  if (alive.signal.aborted || !canAutomate.value || document.hidden || mode.value!=='auto') return;
  timer=window.setTimeout(async()=>{await readStatus();scheduleStatus();},automation.value?.busy?2000:30000);
}
async function visibilityChanged() {
  if (mode.value==='auto' && !document.hidden) await readStatus();
  scheduleStatus();
}
async function reload() {
  if (busy.value) return;
  busy.value='load'; error.value=''; revision++;
  try {
    const data=await requestJson(api+'?page=1',{cache:'no-store',signal:alive.signal});
    source.value=data.source; target.value=data.target; sheet.value=data.sheet||'演练问题';
    manual.value=data.preview||undefined; loaded.value=true; canAutomate.value=data.can_automate===true;
    autoError.value=data.automation_error||'';
    if (data.automation) acceptStatus(data.automation);
    if (!canAutomate.value) removeAccess(true);
    if (mode.value==='manual') resetFilters();
    else autoReceipt.value=undefined;
  } catch(e) { error.value=message(e); if (denied(e)) removeAccess(false); }
  finally { busy.value=''; scheduleStatus(); }
}
onMounted(()=>{document.addEventListener('visibilitychange',visibilityChanged);void reload();});
onBeforeUnmount(()=>{alive.abort();window.clearTimeout(timer);document.removeEventListener('visibilitychange',visibilityChanged);});

async function selectMode(next:Mode) {
  if (busy.value || mode.value===next) return;
  const manualNeedsReset=manual.value && (manual.value.page!==1 || manual.value.visible_rows!==manual.value.total_rows);
  mode.value=next; error.value=''; note.value=''; resetFilters(); autoReceipt.value=undefined;
  if (next==='auto') await readStatus();
  else if (manualNeedsReset) await readReceipt(1,'','');
  scheduleStatus();
}
function choose(candidate?:File) {
  if (busy.value || !loaded.value || !candidate) return;
  if (!/\.xlsx$/i.test(candidate.name) || !candidate.size || candidate.size>16*1024*1024) {
    fileError.value='请选择有效的 .xlsx 文件，大小不超过 16 MB。'; return;
  }
  file.value=candidate; fileError.value=''; error.value=''; note.value='';
}
function selectFile(e:Event) {
  const el=e.target as HTMLInputElement;
  choose(el.files?.[0]); el.value='';
}
function dropFile(e:DragEvent) {
  dragging.value=false;
  if (busy.value || !e.dataTransfer) return;
  if (e.dataTransfer.files.length!==1) { fileError.value='一次请选择一个 Excel 文件。'; return; }
  choose(e.dataTransfer.files[0]);
}
function clearFile() { file.value=undefined; fileError.value=''; }
function paramsFor(page:number, selected:Filter|'', text:string) {
  const params=new URLSearchParams({page:String(page)});
  if (selected) params.set('filter',selected);
  if (text) params.set('q',text);
  return params;
}
async function readReceipt(page:number, selected=filter.value, text=query.value, latest=false) {
  if (busy.value) return;
  const auto=mode.value==='auto';
  if (!auto && !manual.value) return;
  const params=paramsFor(page,selected,text);
  const previous=shown.value;
  if (!latest && previous) params.set('id',previous.id);
  busy.value='page'; error.value='';
  try {
    const result=await requestJson(api+(auto?'/automation':'')+'/preview?'+params,{cache:'no-store',signal:alive.signal}) as Receipt;
    if (auto) autoReceipt.value=result;
    else manual.value=result;
    filter.value=selected; query.value=text; search.value=text; expanded.value=undefined;
    if (latest || page!==1 || (previous && previous.page!==page)) {
      await nextTick();
      stage.value?.focus({preventScroll:true});
      stage.value?.scrollIntoView({block:'start'});
    }
  } catch(e) { error.value=message(e); if (denied(e)) removeAccess(auto); }
  finally { busy.value=''; }
}
async function previewFile() {
  if (busy.value || !file.value) return;
  busy.value='preview'; fileError.value='';
  try {
    manual.value=await requestJson(api+'/preview?page=1',{
      method:'POST',timeoutMs:180000,signal:alive.signal,headers:{'Content-Type':xlsx},body:file.value,
    }) as Receipt;
    resetFilters(); clearFile();
    await nextTick(); stage.value?.focus({preventScroll:true}); stage.value?.scrollIntoView({block:'nearest'});
  } catch(e) { fileError.value=message(e); if (denied(e)) {error.value=fileError.value;removeAccess(false);} }
  finally {busy.value='';}
}
async function savePreview() {
  if (busy.value || file.value || !manual.value?.remaining) return;
  const id=manual.value.id;
  busy.value='confirm'; error.value=''; note.value='';
  try {
    const result=await requestJson(api+'/confirm?page=1',{method:'POST',timeoutMs:180000,signal:alive.signal,
      body:JSON.stringify({preview_id:id,confirm:true})}) as Receipt;
    manual.value=result; resetFilters();
    note.value=result.counts.conflict?'写入已核对，请查看冲突行。':'同步完成，写入结果已回读。';
  } catch(e) {
    error.value=message(e);
    if (!alive.signal.aborted && !denied(e)) {
      try {
        const result=await requestJson(api+'/preview?'+new URLSearchParams({page:'1',id}),{cache:'no-store',signal:alive.signal}) as Receipt;
        manual.value=result; resetFilters();
        if (result.status==='complete') {note.value='已重新核对到写入回执。';error.value='';}
      } catch(receiptError) { if (denied(receiptError)) removeAccess(false); }
    } else if (denied(e)) removeAccess(false);
  } finally {busy.value='';}
}
async function autoCommand(command:Command) {
  if (busy.value || !canAutomate.value) return;
  const configure=command==='configure';
  busy.value=command;revision++;autoError.value='';window.clearTimeout(timer);
  try {
    const next=await requestJson(api+'/automation'+(configure?'':'/'+command),{method:configure?'PUT':'POST',
      body:JSON.stringify(configure?{enabled:enabled.value,interval_minutes:minutes.value}:{}),signal:alive.signal}) as Automation;
    acceptStatus(next,true);
  } catch(e) {autoError.value=message(e);if (denied(e)) removeAccess(true);}
  finally {busy.value='';scheduleStatus();}
}
function resolveConfirm(ok:boolean) {
  const command=confirm.value;confirm.value='';
  if (ok && command) void (command==='manual' ? savePreview() : autoCommand(command));
}
function display(name:string,value:unknown) {
  if (name==='演练日期' && typeof value==='number') return new Intl.DateTimeFormat('zh-CN',{dateStyle:'medium',timeZone:'Asia/Shanghai'}).format(value);
  return Array.isArray(value) ? value.join('、') : String(value ?? '—');
}
</script>

<template>
  <section class="drill-sync">
    <header class="sync-head">
      <div><h1>钉钉文档同步</h1><p>将钉钉中的演练问题同步到飞书。</p></div>
      <NButton secondary :loading="busy==='load'" :disabled="!!busy" @click="reload"><template #icon><RefreshCw :size="16" aria-hidden="true"/></template>刷新</NButton>
    </header>
    <div class="sync-flow" aria-label="同步来源和目标">
      <div class="flow-node">
        <span class="sync-icon"><FileSpreadsheet :size="19" aria-hidden="true"/></span>
        <div><small>来源 · 钉钉</small><strong>{{ sheet }}</strong></div>
        <a v-if="source" :href="source" target="_blank" rel="noopener noreferrer">打开文档 <ExternalLink :size="13" aria-hidden="true"/></a>
      </div>
      <ArrowRight class="flow-arrow" :size="18" aria-hidden="true"/>
      <div class="flow-node">
        <span class="sync-icon"><ShieldCheck :size="19" aria-hidden="true"/></span>
        <div><small>目标 · 飞书多维表</small><strong>【细分】阿里抽演场景</strong></div>
        <a v-if="target" :href="target" target="_blank" rel="noopener noreferrer">查看多维表 <ExternalLink :size="13" aria-hidden="true"/></a>
      </div>
    </div>

    <div v-if="loaded && canAutomate" class="sync-modes" aria-label="同步方式">
      <button type="button" :aria-pressed="mode==='manual'" :disabled="!!busy" @click="selectMode('manual')">Excel 导入</button>
      <button type="button" :aria-pressed="mode==='auto'" :disabled="!!busy" @click="selectMode('auto')">主机自动同步</button>
    </div>
    <p v-if="error && (!shown || mode==='auto')" class="feedback" data-tone="conflict" role="alert">{{ error }}</p>
    <p v-if="!loaded && busy==='load'" class="sync-panel muted" role="status">正在读取同步设置…</p>

    <article v-if="loaded && mode==='manual'" class="sync-panel">
      <div class="panel-head"><div><h2>导入演练问题</h2><p>从钉钉导出 Excel 整表，取消勾选附件。预览后确认写入。</p></div></div>
      <input ref="input" type="file" class="file-input" tabindex="-1" aria-label="选择 Excel 文件"
        accept=".xlsx,application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" :disabled="!!busy" @change="selectFile">
      <div class="file-zone" :class="{dragging}" @dragover.prevent="dragging=true" @dragleave="dragging=false" @drop.prevent="dropFile">
        <span class="sync-icon"><Upload :size="19" aria-hidden="true"/></span>
        <div class="file-name"><strong>{{ file?.name || '选择或拖入 Excel 文件' }}</strong><small>.xlsx · 最大 16 MB</small></div>
        <div class="buttons">
          <NButton secondary :disabled="!!busy" @click="input?.click()">{{ file ? '更换文件' : '选择文件' }}</NButton>
          <NButton v-if="file" quaternary :disabled="!!busy" @click="clearFile">取消选择</NButton>
          <NButton type="primary" :disabled="!file || !!busy" :loading="busy==='preview'" @click="previewFile">预览差异</NButton>
        </div>
      </div>
      <p v-if="fileError" class="feedback inline" data-tone="conflict" role="alert">{{ fileError }}</p>
      <details class="export-help">
        <summary>导出与匹配规则 <ChevronDown :size="15" aria-hidden="true"/></summary>
        <p>在钉钉选择「下载 / 导出 → Excel（表格整体）」。如无导出权限，请联系文档所有者。灯塔按问题编码匹配账号授权楼栋内的记录，只新增或补空。</p>
      </details>
    </article>

    <div v-if="loaded && mode==='auto'" class="auto-content">
      <p v-if="autoError" class="feedback" data-tone="conflict" role="alert">{{ autoError }}</p>
      <div v-if="automation" class="auto-grid">
        <article class="sync-panel">
          <div class="panel-head">
            <div><h2>运行与授权</h2><p>在灯塔程序主机的专用 Edge 窗口扫码。</p></div>
            <span class="tag" :data-tone="['error','needs_target_auth'].includes(automation.state)?'conflict': automation.authorized?'verified':'fill'">{{ states[automation.state] || '待核对' }}</span>
          </div>
          <p v-if="automation.message" class="muted inline" role="status">{{ automation.message }}</p>
          <dl class="run-times">
            <div><dt>上次同步</dt><dd>{{ stamp(automation.last_run) }}</dd></div>
            <div><dt>下次同步</dt><dd>{{ stamp(automation.next_run) }}</dd></div>
          </dl>
          <p v-if="otherOwner" class="muted">定时任务由另一位管理员授权运行。如需切换，请先关闭定时同步。</p>
          <div class="buttons inline">
            <NButton secondary :loading="busy==='authorize'" :disabled="!!busy || automation.busy || otherOwner" @click="autoCommand('authorize')">{{ ownAuthorization ? '重新验证授权' : '主机扫码授权' }}</NButton>
            <NButton type="primary" :disabled="!!busy || automation.busy || !ownAuthorization" @click="confirm='run'">立即同步</NButton>
          </div>
          <NButton v-if="automation.has_review" class="inline" text :disabled="!!busy" @click="readReceipt(1,'','',true)">查看最近回执</NButton>
        </article>
        <article class="sync-panel">
          <div class="panel-head"><div><h2>定时同步</h2><p>采用主机上已验证的钉钉授权。</p></div></div>
          <div class="schedule-switch"><span>启用定时同步</span>
            <NSwitch v-model:value="enabled" :disabled="!!busy || (!ownAuthorization && !automation.enabled)" aria-label="启用定时同步"/>
          </div>
          <label class="interval-label">执行间隔
            <input v-model.number="minutes" type="number" min="15" max="1440" step="1" inputmode="numeric"
              :disabled="!!busy" aria-describedby="dingtalk-interval-help">分钟
          </label>
          <p id="dingtalk-interval-help" class="muted interval-help" :data-invalid="!validMinutes || undefined">输入 15 至 1440 的整数分钟。</p>
          <NButton class="inline" secondary :loading="busy==='configure'"
            :disabled="!!busy || !changed || !validMinutes || (enabled && (!ownAuthorization || automation.busy))"
            @click="enabled ? confirm='configure' : autoCommand('configure')">保存设置</NButton>
        </article>
      </div>
      <p v-else-if="!autoError" class="sync-panel muted" role="status">正在读取主机状态…</p>
    </div>

    <article v-if="shown" ref="stage" tabindex="-1" class="sync-panel receipt" :aria-busy="busy==='page'||busy==='confirm'">
      <div class="panel-head receipt-head">
        <div><h2>{{ receiptTitle }}</h2><p>本批 {{ shown.total_rows }} 行<span v-if="shown.remaining"> · {{ shown.remaining }} 行待核对</span>
          <span v-if="shown.status==='preview' && mode==='manual' && shown.expires"> · 预览有效至 {{ stamp(shown.expires) }}</span></p></div>
        <NButton v-if="mode==='manual' && shown.remaining" type="primary" :disabled="!!busy || !!file" :loading="busy==='confirm'" @click="confirm='manual'">
          {{ shown.status==='partial' ? '继续核对并写入' : '确认写入' }} {{ shown.remaining }} 行
        </NButton>
      </div>
      <p v-if="mode==='manual' && error" class="feedback inline" data-tone="conflict" role="alert">{{ error }}</p>
      <p v-if="mode==='manual' && note" class="feedback inline" data-tone="verified" role="status">{{ note }}</p>
      <p v-if="mode==='manual' && file" class="muted inline">已选择新文件。请先生成新预览，或取消选择后继续办理本批。</p>
      <p v-else-if="shown.status==='partial'" class="muted inline">{{ mode==='manual'?'已核对的行保留在回执中。重试会先查原记录，再处理余下行。':'可核对已处理行和未确认的记录。' }}</p>
      <div class="metrics" aria-label="按处理结果筛选">
        <button type="button" :aria-pressed="filter===''" :disabled="!!busy" @click="readReceipt(1,'')"><small>全部</small><strong>{{ shown.total_rows }}</strong></button>
        <button v-for="metric in metrics" :key="metric.key" type="button" :aria-pressed="filter===metric.key"
          :disabled="!!busy" :data-tone="metric.key" @click="readReceipt(1,metric.key)"><small>{{ metric.label }}</small><strong>{{ metric.count }}</strong></button>
      </div>
      <form class="receipt-search" @submit.prevent="readReceipt(1, filter, search.trim())">
        <label><Search :size="16" aria-hidden="true"/><input v-model="search" type="search" maxlength="80" aria-label="搜索问题编码、楼栋或行号"
          placeholder="搜索问题编码、楼栋或行号" :disabled="!!busy"></label>
        <NButton attr-type="submit" secondary :disabled="!!busy">搜索</NButton>
        <NButton v-if="query" quaternary :disabled="!!busy" @click="readReceipt(1,filter,'')">清除</NButton>
      </form>
      <div v-if="shown.rows.length" class="receipt-rows">
        <div class="list-head" aria-hidden="true"><span>源表行号</span><span>问题编码</span><span>处理结果</span><span></span></div>
        <details v-for="row in shown.rows" :key="row.row" :open="expanded===row.row">
          <summary @click.prevent="expanded=expanded===row.row ? undefined : row.row">
            <span class="row-number">第 {{ row.row }} 行</span><strong>{{ row.key || '编码待核对' }}</strong>
            <span class="tag" :data-tone="row.outcome || row.action">{{ actions[(row.outcome || row.action) as Filter] || '待核对' }}</span>
            <ChevronDown :size="15" aria-hidden="true" class="row-chevron"/>
          </summary>
          <div v-if="expanded===row.row" class="row-detail">
            <p v-if="row.reason">{{ row.reason }}</p>
            <p v-if="row.preserved?.length" class="muted">已保留飞书原值 · {{ row.preserved.join('、') }}</p>
            <dl v-if="Object.keys(row.fields).length">
              <template v-for="(value,name) in row.fields" :key="name"><dt>{{ name }}</dt><dd>{{ display(String(name),value) }}</dd></template>
            </dl>
            <p v-if="!row.reason && !Object.keys(row.fields).length" class="muted">本行没有待写入字段。</p>
          </div>
        </details>
      </div>
      <p v-else class="empty-rows">{{ shown.total_rows ? '没有符合当前筛选条件的记录。' : '当前授权楼栋没有可同步的演练问题。' }}</p>
      <footer class="receipt-foot">
        <span>筛选结果 {{ shown.visible_rows ?? shown.total_rows }} 行 · 第 {{ shown.page }} / {{ shown.total_pages }} 页</span>
        <div v-if="shown.total_pages>1" class="buttons" aria-label="回执分页">
          <NButton size="small" secondary :disabled="!!busy || shown.page<=1" @click="readReceipt(shown.page-1)">上一页</NButton>
          <NButton size="small" secondary :disabled="!!busy || shown.page>=shown.total_pages" @click="readReceipt(shown.page+1)">下一页</NButton>
        </div>
      </footer>
    </article>
    <ConfirmDialog :open="!!confirm" :title="confirm==='configure'?'启用定时同步':confirm==='run'?'立即同步至飞书':'确认写入飞书'"
      :message="confirmText" :confirm-label="confirm==='configure'?'确认启用':'确认写入'" @resolve="resolveConfirm"/>
  </section>
</template>

<style scoped>
.drill-sync {
  --sync-panel:var(--v2-palette-surface,var(--cf-surface,#fff));--sync-edge:var(--v2-palette-border,var(--v2-border,#dedee3));
  --sync-ink:var(--v2-palette-text,var(--v2-ink,#1d1d1f));--sync-muted:var(--v2-palette-muted,var(--v2-muted,#636366));
  --sync-accent:var(--v2-palette-accent-text,var(--v2-blue,#0071e3));
  --sync-soft:var(--v2-palette-soft,color-mix(in srgb,var(--sync-muted) 6%,var(--sync-panel)));
  --sync-warn:#92520a;--sync-ok:#0a735c;--sync-bad:#b5263a;
  display:grid;gap:16px;width:min(100%,1160px);min-width:0;margin:0 auto;color:var(--sync-ink);
}
:global([data-v2-theme=dark] .drill-sync) {--sync-warn:#efbd70;--sync-ok:#65cda9;--sync-bad:#f38f99}
.sync-head,.panel-head,.receipt-foot {display:flex;align-items:center;justify-content:space-between;gap:12px;min-width:0}
.sync-head {padding-block:4px 2px}
.sync-head h1,.panel-head h2 {margin:0;color:var(--sync-ink);line-height:1.35}
.sync-head h1 {font-size:clamp(1.35rem,2.5vw,1.8rem);font-weight:690}
.panel-head h2 {font-size:1.09rem;font-weight:670}
p {line-height:1.55;margin:0}
.sync-head p,.panel-head p {color:var(--sync-muted);margin-top:4px;font-size:.88rem}
.sync-panel,.sync-flow {background:var(--sync-panel);border:1px solid var(--sync-edge);border-radius:12px;min-width:0}
.sync-panel {padding:clamp(14px,2.1vw,22px)}
.sync-flow {display:grid;grid-template-columns:minmax(0,1fr) auto minmax(0,1fr);align-items:center;gap:16px;padding:13px 17px}
.flow-node {display:grid;grid-template-columns:auto minmax(0,1fr) auto;align-items:center;gap:9px;min-width:0}
.flow-node small,.file-name small {display:block;color:var(--sync-muted);font-size:.8rem;margin-bottom:1px}
.flow-node strong,.file-name strong {display:block;font-weight:650;overflow-wrap:anywhere;line-height:1.4}
.flow-node a {display:inline-flex;align-items:center;gap:4px;font-size:.86rem;white-space:nowrap;color:var(--sync-accent)}
.flow-arrow {color:var(--sync-muted)}
.sync-icon {display:grid;place-items:center;width:37px;height:37px;border-radius:8px;background:color-mix(in srgb,var(--sync-accent) 9%,var(--sync-panel));color:var(--sync-accent);flex:none}
.sync-modes {display:flex;gap:16px;border-bottom:1px solid var(--sync-edge)}
.sync-modes button {color:var(--sync-muted);background:none;border:0;border-bottom:2px solid transparent;padding:10px 4px;font:inherit;cursor:pointer}
.sync-modes button[aria-pressed=true] {color:var(--sync-accent);border-color:var(--sync-accent);font-weight:650}
.file-input {position:absolute;width:1px;height:1px;clip-path:inset(50%);overflow:hidden}
.file-zone {display:flex;align-items:center;gap:12px;margin-top:14px;padding:13px;border:1px dashed var(--sync-edge);border-radius:9px;background:var(--sync-soft)}
.file-zone.dragging {border-color:var(--sync-accent);background:color-mix(in srgb,var(--sync-accent) 9%,var(--sync-panel))}
.file-name {flex:1;min-width:0}
.file-name small {margin-top:3px}
.buttons {display:flex;align-items:center;flex-wrap:wrap;gap:8px}
.export-help {margin-top:9px;font-size:.84rem;color:var(--sync-muted)}
.export-help summary {display:inline-flex;align-items:center;gap:5px;padding:5px 0;cursor:pointer;color:var(--sync-accent);list-style:none}
.export-help p {margin-top:4px}
.inline {margin-top:10px}
.muted {font-size:.88rem;color:var(--sync-muted)}
.auto-content,.auto-grid {display:grid;gap:13px;min-width:0}
.auto-grid {grid-template-columns:minmax(0,1.35fr) minmax(0,1fr)}
.run-times {display:grid;grid-template-columns:1fr 1fr;gap:9px;margin:12px 0;padding:10px 11px;background:var(--sync-soft);border-radius:8px}
.run-times dt {font-size:.8rem;color:var(--sync-muted)}
.run-times dd {margin:3px 0 0;font-weight:600;font-variant-numeric:tabular-nums}
.schedule-switch {display:flex;align-items:center;justify-content:space-between;gap:9px;border-bottom:1px solid var(--sync-edge);padding:12px 0;margin-bottom:10px}
.interval-label {display:flex;align-items:center;gap:9px;flex-wrap:wrap}
.interval-label input,.receipt-search label {border:1px solid var(--sync-edge);border-radius:7px;background:var(--sync-panel);color:var(--sync-ink)}
.interval-label input {width:100px;padding:7px 9px}
.interval-help {font-size:.8rem;margin-top:6px}
.interval-help[data-invalid] {color:var(--sync-bad)}
.receipt {scroll-margin-block:calc(var(--head-height,56px) + 12px) 18px}
.metrics {display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:8px;margin:14px 0}
.metrics button {display:grid;justify-items:start;gap:4px;text-align:start;padding:8px 10px;background:var(--sync-soft);color:var(--sync-ink);border:1px solid transparent;border-radius:8px;font:inherit;cursor:pointer}
.metrics button[aria-pressed=true] {border-color:var(--sync-accent);background:color-mix(in srgb,var(--sync-accent) 8%,var(--sync-panel))}
.metrics strong {color:var(--tone,var(--sync-ink));font-size:1.16rem;font-variant-numeric:tabular-nums;line-height:1.2}
.metrics small {font-size:.8rem;color:var(--sync-muted)}
.receipt-search {display:flex;align-items:center;gap:7px;margin-bottom:11px;min-width:0}
.receipt-search label {display:flex;align-items:center;gap:6px;flex:1;max-width:375px;min-width:0;padding-inline:8px;color:var(--sync-muted)}
.receipt-search label svg {flex:none}
.receipt-search input {width:100%;min-width:0;min-height:34px;border:0;background:transparent;color:var(--sync-ink);font:inherit}
.receipt-search label:focus-within {outline:2px solid var(--sync-accent);outline-offset:1px}
.receipt-search input:focus {outline:none}
.receipt-rows {border:1px solid var(--sync-edge);border-radius:8px;overflow:hidden}
.list-head,.receipt-rows summary {display:grid;grid-template-columns:80px minmax(0,1fr) minmax(94px,auto) 16px;align-items:center;gap:8px;padding:8px 10px}
.list-head {background:var(--sync-soft);color:var(--sync-muted);font-size:.8rem}
.receipt-rows details {border-top:1px solid var(--sync-edge)}
.receipt-rows summary {cursor:pointer;min-height:42px;list-style:none}
.receipt-rows summary:hover {background:var(--sync-soft)}
.receipt-rows summary::-webkit-details-marker,.export-help summary::-webkit-details-marker {display:none}
.receipt-rows summary strong {font-size:.9rem;font-weight:610;overflow-wrap:anywhere}
.row-number {font-size:.8rem;color:var(--sync-muted);font-variant-numeric:tabular-nums}
.row-chevron {color:var(--sync-muted)}
.receipt-rows details[open] .row-chevron {transform:rotate(180deg)}
.row-detail {background:var(--sync-soft);padding:10px 13px;font-size:.88rem;overflow-wrap:anywhere}
.row-detail p + p {margin-top:5px}
.row-detail dl {display:grid;grid-template-columns:minmax(0,10rem) minmax(0,1fr);gap:5px 11px;margin:7px 0 0}
.row-detail dt {color:var(--sync-muted)}
.row-detail dd {margin:0;white-space:pre-wrap}
.tag {justify-self:start;display:inline-flex;border-radius:5px;padding:3px 7px;background:color-mix(in srgb,var(--tone,var(--sync-muted)) 11%,var(--sync-panel));color:var(--tone,var(--sync-muted));font-size:.77rem;font-weight:640;white-space:nowrap}
[data-tone=create] {--tone:var(--sync-accent)}
[data-tone=fill] {--tone:var(--sync-warn)}
[data-tone=written],[data-tone=verified] {--tone:var(--sync-ok)}
[data-tone=conflict] {--tone:var(--sync-bad)}
.feedback {padding:8px 10px;border-radius:7px;background:color-mix(in srgb,var(--tone,var(--sync-muted)) 9%,var(--sync-panel));color:var(--tone,var(--sync-ink));font-size:.88rem;overflow-wrap:anywhere}
.empty-rows {text-align:center;padding:20px 10px;color:var(--sync-muted);background:var(--sync-soft);border-radius:7px}
.receipt-foot {margin-top:11px;font-size:.82rem;color:var(--sync-muted)}
.drill-sync :is(a,button,summary,input):focus-visible {outline:2px solid var(--sync-accent);outline-offset:2px}
.receipt-rows summary:focus-visible {outline-offset:-3px}
.receipt-search input:focus-visible {outline:none}
@media(max-width:900px) {
  .sync-flow {gap:10px;padding-inline:13px}
  .file-zone {flex-wrap:wrap}
  .file-zone .buttons {flex-basis:100%}
}
@media(max-width:630px) {
  .drill-sync {gap:11px}
  .auto-grid {grid-template-columns:1fr}
  .sync-flow {gap:7px;grid-template-columns:1fr;padding:10px 12px}
  .flow-node a {white-space:normal;text-align:right;min-height:38px}
  .flow-arrow {display:none}
  .flow-node:last-child {padding-top:6px;border-top:1px solid var(--sync-edge)}
  .sync-icon {width:32px;height:32px}
  .panel-head {align-items:flex-start}
  .receipt-head,.receipt-search,.receipt-foot {flex-wrap:wrap}
  .metrics {grid-template-columns:repeat(3,minmax(0,1fr));gap:6px}
  .metrics button {padding:8px}
  .receipt-search label {max-width:none}
  .receipt-search input {min-height:40px}
  .receipt-rows summary {grid-template-columns:auto minmax(0,1fr) auto 14px;gap:5px;padding:7px 8px}
  .list-head {display:none}
  .receipt-rows details:nth-child(2) {border-top:0}
  .row-number {font-size:.72rem}
  .tag {padding-inline:5px}
  .row-detail dl {grid-template-columns:minmax(0,1fr);gap:2px}
  .row-detail dd {margin-bottom:6px}
  .drill-sync :deep(.n-button) {min-height:44px}
}
</style>
