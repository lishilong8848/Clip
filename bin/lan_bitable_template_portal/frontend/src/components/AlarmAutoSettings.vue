<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref, shallowRef, watch } from 'vue';
import { RefreshCw, Plus, ToggleLeft, ToggleRight } from 'lucide-vue-next';
import AlarmNoticeCopy from './AlarmNoticeCopy.vue';
import { ApiError, requestJson } from '../api/client';
import { navigate, registerNavigationGuard } from '../navigation';
import { warnBeforeUnload } from '../pageResources';
import { alarmEventUrl, isAlarmEventId } from '../alarmEvent';
import {
  alarmLevels, alarmTime, autoSignature, availableRobots, building, cleanRule, devicePairing, fields, modes,
  newRule, newTemplate, recovered, recoverModes, ruleIssue, sampleExpired, sampleFormat, templateIssue,
  matchModes, sampleRule, copyRule, templateFits,
  type AlarmConfig, type AlarmDevice, type AlarmRecord, type AlarmRule, type AlarmStatus, type AlarmTemplate,
} from '../alarmAuto';
import ConfirmDialog from './ConfirmDialog.vue';
import AlarmAutoRecords from './AlarmAutoRecords.vue';
import AlarmPointSelect from './AlarmPointSelect.vue';
import AlarmReplay from './AlarmReplay.vue';
import AlarmTemplateSources from './AlarmTemplateSources.vue';

const tabs = { live: '实时告警', rules: '规则管理', templates: '模板', history: '处理记录' };
const tab = ref<keyof typeof tabs>('live');
const status = shallowRef<AlarmStatus>();
const now = ref(Date.now()/1000);
const draft = ref<AlarmConfig>();
const saved = ref('');
const snapshot = computed(() => JSON.stringify(draft.value));
const dirty = computed(() => !!draft.value && saved.value !== snapshot.value);
const stale = computed(() => !!draft.value && status.value?.revision !== draft.value.revision);
const loading = ref(false), saving = ref(false), simulating = ref(false);
const pairing = computed(() => status.value?.pairing);
const pairingBusy = ref(false), pairingError = ref(false);
const writing = computed(() => saving.value || pairingBusy.value);
const signed = computed(() => status.value?.bridge_ready === true && !pairingError.value &&
  pairing.value?.mode !== 'invalid' && (pairing.value?.mode !== 'auto' || !!pairing.value.paired));
const revokeBlocked = computed(() => status.value?.enabled !== false || draft.value?.enabled !== false);
const pairDisabled = computed(() => loading.value || writing.value || simulating.value || !!readError.value || pairingError.value);
const readError = ref(''), error = ref(''), success = ref('');
type ManualPreview = { text: string; dingtalk: string[]; feishu: string; confirmation: string };
type AlarmSwitch = 'enabled' | 'auto_send' | 'auto_feishu';
const manual = ref<{ key: string; revision: number; level: string; specialty: string; event_source: string; feishu: boolean }>();
const manualPreview = ref<ManualPreview>();
const manualForm = ref<HTMLFormElement>();
const manualError = ref('');
const ruleId = ref(''), templateId = ref(''), sampleKey = ref('');
const scopeFilter = ref(''), copyTarget = ref(''), hint = ref('');
const visibleRules = computed(() => draft.value?.rules.filter(r => !scopeFilter.value || r.scopes.includes(scopeFilter.value)) || []);
const visibleTemplates = computed(() => draft.value?.templates.filter(t => !scopeFilter.value || templateFits(t,[scopeFilter.value])) || []);
const rule = computed(() => draft.value?.rules.find(item => item.id === ruleId.value));
const template = computed(() => draft.value?.templates.find(item => item.id === templateId.value));
const linkedTemplate = computed(() => draft.value?.templates.find(item => item.id === rule.value?.template_id));
const references = computed(() => draft.value?.rules.filter(item => item.template_id === templateId.value) || []);
const formatRule = computed(() => references.value.find(item=>item.id===ruleId.value) || references.value[0]);
const bodyInput = ref<HTMLTextAreaElement>();
const samples = computed(() => (status.value?.samples || []).flatMap(group =>
  [...group.rows].sort((a,b) => b.time - a.time).slice(0,10).map(row => ({ ...row, scope: group.scope }))));
const sampleOptions = computed(() => {
  const list = samples.value;
  const other = status.value?.history.find(row => row.key === sampleKey.value);
  return other && !list.some(row => row.key === other.key) ? [other, ...list] : list;
});
const selectedSample = computed(() => sampleOptions.value.find(row => row.key === sampleKey.value));
const templateSamples = computed(() => sampleOptions.value.filter(r=>template.value && templateFits(template.value,[r.scope])));
const templateSample = computed(() => templateSamples.value.find(row=>row.key===sampleKey.value));
const pointRecords = computed(() => [...samples.value, ...(status.value?.history || [])]);
const applicableTemplates = computed(() => draft.value?.templates.filter(t=>templateFits(t,rule.value?.scopes||[])) || []);
function filterByScope(scope:string) {
  scopeFilter.value = scope;
  if (!visibleRules.value.some(r=>r.id===ruleId.value)) ruleId.value=visibleRules.value[0]?.id || '';
  if (!visibleTemplates.value.some(t=>t.id===templateId.value)) templateId.value=visibleTemplates.value[0]?.id || '';
  if (scope && selectedSample.value?.scope!==scope) sampleKey.value=samples.value.find(r=>r.scope===scope)?.key || '';
  hint.value='';
  copyTarget.value='';
}
function selectRule(id:string) {
  ruleId.value=id;
  hint.value='';
  copyTarget.value='';
  const item=rule.value;
  if (item) {
    templateId.value=item.template_id;
    if (!item.scopes.includes(selectedSample.value?.scope||'')) sampleKey.value=samples.value.find(r=>item.scopes.includes(r.scope))?.key||'';
  }
}
const excluded = computed({
  get: () => rule.value?.exclude.join('\n') || '',
  set: (value: string) => { if (rule.value) rule.value.exclude = value.split('\n'); },
});
const controller = new AbortController();
const signal = controller.signal;
const approved = new Map<string,string>();
const confirmation = shallowRef<{ title: string; message: string; label: string; details: string[]; accept: () => void }>();
function ask(title: string, message: string, label: string, accept: () => void, details: string[] = []) {
  confirmation.value = { title, message, label, details, accept };
}
function resolve(yes: boolean) {
  const pending = confirmation.value;
  confirmation.value = undefined;
  if (yes) pending?.accept();
}

function adopt(data: AlarmStatus, reset: boolean) {
  if (!Number.isInteger(data?.revision) || typeof data.enabled !== 'boolean' || !data.routes ||
    typeof data.bridge_ready !== 'boolean' || ![data.robots,data.scopes,data.specialties,data.levels,data.sources,
      data.rules,data.templates,data.samples,data.history].every(Array.isArray)) {
    throw new Error('告警配置返回不完整，请重新读取。');
  }
  now.value = Date.now()/1000;
  data.auto_send ??= true;
  data.auto_feishu ??= false;
  data.pairing = devicePairing(data.pairing);
  pairingError.value = false;
  data.rules = data.rules.map(item => ({ ...item, recover_mode: item.recover_mode ?? 'active' }));
  status.value = data;
  readError.value = '';
  if (!reset && (dirty.value || confirmation.value)) return;
  const { revision, enabled, auto_send, auto_feishu, routes, rules, templates } = data;
  saved.value = JSON.stringify({ revision, enabled, auto_send, auto_feishu, routes, rules, templates });
  draft.value = JSON.parse(saved.value);
  approved.clear();
  filterByScope(scopeFilter.value);
  if (!selectedSample.value) sampleKey.value = samples.value.find(s=>!scopeFilter.value||s.scope===scopeFilter.value)?.key || '';
  error.value = '';
}
function failure(cause: unknown) {
  if (cause instanceof ApiError && [401,403].includes(cause.status || 0)) {
    status.value = undefined;
    draft.value = undefined;
    confirmation.value = undefined;
    saved.value = '';
    approved.clear();
  }
  return cause instanceof Error ? cause.message : '请求失败，请重试。';
}
async function load(reset = false) {
  if (loading.value || writing.value || signal.aborted) return;
  const atStart = snapshot.value;
  loading.value = true;
  try {
    const data = await requestJson('/api/alarm-auto/status', { signal, cache: 'no-store', timeoutMs: 10000 });
    if (!signal.aborted) adopt(data as AlarmStatus, reset && snapshot.value === atStart);
  } catch (cause) {
    if (!signal.aborted) readError.value = failure(cause);
  } finally { loading.value = false; }
}
function refresh() {
  if (dirty.value) ask('重新读取配置？', '未保存的修改将被替换。', '放弃修改并刷新', () => void load(true));
  else void load();
}
function poll() {
  now.value = Date.now()/1000;
  if (!document.hidden && status.value && !confirmation.value && (tab.value === 'live' || tab.value === 'history')) void load();
}

function confirmDevice(action: 'approve' | 'revoke', device: AlarmDevice) {
  const revoke = action === 'revoke';
  if (pairDisabled.value || confirmation.value || revokeBlocked.value) return;
  ask(revoke ? '撤销设备配对？' : '确认接入这台设备？',
    revoke ? '这台设备将停止接入，重新接入需再次确认。' : '请对照外网端系统日志，设备识别码一致后再确认。配对不会开启总开关或规则。',
    revoke ? '确认撤销' : '确认接入', async () => {
      const current = status.value;
      if (!current || pairDisabled.value || signal.aborted || current.pairing?.mode !== 'auto') return;
      if (revokeBlocked.value) return;
      if (revoke ? current.pairing.paired !== device
                 : current.pairing.paired || !current.pairing.pending?.includes(device)) return;
      pairingBusy.value = true;
      try {
        const data = await requestJson('/api/alarm-auto/pair', {
          method: 'POST', signal, body: JSON.stringify({ action, fingerprint: device.fingerprint }),
        });
        if (signal.aborted || status.value !== current) return;
        const next = devicePairing(data?.pairing);
        if (next?.mode !== 'auto' || typeof data.bridge_ready !== 'boolean' ||
            (revoke ? !!next.paired : next.paired?.fingerprint !== device.fingerprint)) {
          pairingError.value = true;
          return;
        }
        // 配对独立生效，不重置配置版本、草稿或规则确认记录。
        status.value = { ...current, pairing: next, bridge_ready: data.bridge_ready };
      } catch (cause) {
        if (signal.aborted) return;
        if (cause instanceof ApiError && [401,403].includes(cause.status || 0)) {
          failure(cause);
          readError.value = '设备管理权限已失效，请重新登录后核对。';
        } else pairingError.value = true;
      } finally { pairingBusy.value = false; }
    }, ['设备识别码 '+device.fingerprint, '内网地址 '+device.address]);
}

function addRule(row?:AlarmRecord) {
  if (!draft.value || !status.value) return;
  if (draft.value.rules.length>=200) {error.value='最多配置 200 条规则。';return;}
  if(row)filterByScope(row.scope);
  const preferred = visibleTemplates.value.filter(t=>scopeFilter.value && t.scopes?.length===1);
  const id = preferred.length===1 ? preferred[0].id : templateId.value;
  const item = row?sampleRule(row,id):newRule(id);
  if(scopeFilter.value)item.scopes=[scopeFilter.value];
  draft.value.rules.push(item);
  selectRule(item.id);
  if(row){
    sampleKey.value=row.key;
    hint.value='已按样本生成试运行草稿。请核对测点和告警原文，选择专业、事件等级、来源和首报模板。';
  }
  tab.value='rules';
}
function addTemplate(item = newTemplate()) {
  if (!draft.value || draft.value.templates.length>=200) return;
  if(scopeFilter.value && !item.scopes)item.scopes=[scopeFilter.value];
  draft.value.templates.push(item);
  templateId.value = item.id;
}
function duplicateRule() {
  const config=draft.value, source=rule.value, tpl=linkedTemplate.value, target=copyTarget.value;
  if (!config || !source || !tpl || !target || source.scopes.includes(target) || config.rules.length>=200 || config.templates.length>=200) return;
  const {item,copy}=copyRule(source,tpl,target);
  config.templates.push(copy);
  config.rules.push(item);
  filterByScope(target);
  selectRule(item.id);
  hint.value='已复制为独立试运行规则和模板。请重选'+building(target)+'测点，核对文案中的设备名称和本楼投递群。';
}
function scopeChanged(item:AlarmRule) {
  if(item.point_mode==='list') item.point='';
  if(scopeFilter.value && !item.scopes.includes(scopeFilter.value)) scopeFilter.value='';
  if(linkedTemplate.value && !templateFits(linkedTemplate.value,item.scopes)) item.template_id='';
  if(!item.scopes.includes(selectedSample.value?.scope||'')) sampleKey.value=samples.value.find(r=>item.scopes.includes(r.scope))?.key || '';
  copyTarget.value='';
}
function editTemplate() {
  if (!linkedTemplate.value) return;
  templateId.value=linkedTemplate.value.id;
  tab.value='templates';
}
function templateScopeChanged(item:AlarmTemplate, code:string, checked:boolean) {
  const scopes=new Set(item.scopes||[]);
  if(checked)scopes.add(code);else scopes.delete(code);
  if(scopes.size)item.scopes=[...scopes];else delete item.scopes;
  if(scopeFilter.value && !templateFits(item,[scopeFilter.value]))scopeFilter.value='';
}
function useTemplate(item:AlarmTemplate) {
  if(!rule.value || rule.value.mode==='auto' || !templateFits(item,rule.value.scopes))return;
  rule.value.template_id=item.id;
  tab.value='rules';
  selectRule(rule.value.id);
}
function switchMatch(item:AlarmRule, field:'point'|'content', mode:AlarmRule['point_mode']) {
  const old=item[field==='point'?'point_mode':'content_mode'];
  if(field==='point')item.point_mode=mode;
  else if(mode!=='list')item.content_mode=mode;
  if((mode==='list' && old!=='exact') || old==='list' ||
      (['exact','contains'].includes(mode) && item[field].includes('\n')))item[field]='';
}
function panelFailure(cause:unknown) {error.value=failure(cause);}
function removeSelected(kind: 'rules' | 'templates') {
  const item = kind === 'rules' ? rule.value : template.value;
  if (!item || (kind === 'templates' && references.value.length)) return;
  const list = draft.value![kind];
  ask(kind === 'rules' ? '删除这条规则？' : '删除这个模板？', (item.name || '未命名')+' 将在保存后移除。', '删除', () => {
    list.splice(list.findIndex(entry => entry.id === item.id),1);
    filterByScope(scopeFilter.value);
  });
}
function insertField(name: string) {
  const box = bodyInput.value;
  if (!box || !template.value) return;
  box.setRangeText('{'+name+'}', box.selectionStart, box.selectionEnd, 'end');
  template.value.body = box.value;
  box.focus();
}
function routeNames(scope: string) {
  const robots = availableRobots(status.value!, scope);
  return (draft.value?.routes[scope] || []).map(id => robots.find(robot => robot.id === id)?.name || '不可用机器人').join('、') || '未配置';
}
function missingRobots(scope: string) {
  const robots = availableRobots(status.value!, scope);
  return (draft.value?.routes[scope] || []).filter(id => !robots.some(robot => robot.id === id));
}
function routeChange(scope: string, id: string, checked: boolean) {
  const routes = draft.value!.routes;
  const list = routes[scope] || [];
  routes[scope] = checked ? [...list, id] : list.filter(value => value !== id);
}
const policy = '首报发往楼栋配置的钉钉群，并同步多维表和 Qt。飞书群按发送选项投递。';
function describe(item: AlarmRule) {
  return (item.name || '未命名规则')+' · '+(item.scopes.map(s => building(s)+' → '+routeNames(s)).join('，') || '未选楼栋');
}
function toggleSwitch(key: AlarmSwitch) {
  const current = status.value;
  if (!current || writing.value || loading.value) return;
  if (current[key]) { void saveSwitch(key, false); return; }
  if (key==='enabled' && !signed.value) return;
  const automatic = current.rules.filter(item => item.mode === 'auto');
  const titles = {enabled:'开启告警接收？',auto_send:'开启自动发送？',auto_feishu:'自动发送同时发飞书群？'};
  const messages = {enabled:'开始接收外网端告警，首批只记录基线。',auto_send:'接收开启后，命中自动规则的新告警才会自动发送。现有告警记录为基线。',
    auto_feishu:'开启后，自动首报会同时发到按事件等级配置的飞书事件群。'};
  ask(titles[key], messages[key]+(dirty.value ? '本次使用已保存的规则，当前编辑仍保留。' : ''),
    '确认开启', () => void saveSwitch(key, true), key==='auto_send' ? automatic.map(item => item.name) : []);
}
async function saveSwitch(key: AlarmSwitch, enabled: boolean) {
  const before = status.value;
  if (!before || writing.value || loading.value || before[key] === enabled || signal.aborted) return;
  const edits = dirty.value ? draft.value : undefined;
  error.value = success.value = '';
  saving.value = true;
  try {
    const data = await requestJson('/api/alarm-auto/switch', {
      method: 'POST', signal, timeoutMs: 25000,
      body: JSON.stringify({ revision: before.revision, [key]: enabled, confirm_auto: enabled }),
    }) as AlarmStatus;
    if (signal.aborted) return;
    if (data[key] !== enabled) throw new Error('开关状态未确认，请刷新后核对。');
    adopt(data, true);
    manual.value = undefined;
    if (edits) {
      const sameSettings = edits.revision === before.revision && data.revision === before.revision + 1;
      draft.value = { ...edits, revision: sameSettings ? data.revision : edits.revision,
        enabled: data.enabled, auto_send: data.auto_send, auto_feishu: data.auto_feishu };
      filterByScope(scopeFilter.value);
    }
    await nextTick();
    if (!signal.aborted) success.value = ({enabled:'告警接收',auto_send:'自动发送',auto_feishu:'自动发送飞书群'})[key]+(enabled ? '已开启' : '已关闭');
  } catch (cause) {
    if (!signal.aborted) error.value = failure(cause);
  } finally { saving.value = false; }
}
function setMode(value: AlarmRule['mode']) {
  const item = rule.value!;
  if (item.mode === value) return;
  if (value !== 'auto') { item.mode = value; approved.delete(item.id); return; }
  if (item.recover_mode !== 'active' || !signed.value) return;
  ask('将这条规则设为自动？', '请先模拟命中并核对首报。保存后，告警接收和自动发送均开启时生效。'+policy, '确认设为自动', () => {
    item.mode = value;
    approved.set(item.id,autoSignature(draft.value!,item));
  }, [describe(item)]);
}
function checkSave() {
  const cfg = draft.value, before = status.value;
  if (!cfg || !before || !dirty.value || writing.value || loading.value || stale.value) return;
  error.value = success.value = '';
  for (const item of cfg.templates) {
    const issue = templateIssue(item);
    if (issue) { filterByScope(''); templateId.value = item.id; tab.value = 'templates'; error.value = issue; return; }
  }
  const changes: AlarmRule[] = [];
  for (const item of cfg.rules) {
    let issue = ruleIssue(cleanRule(item), cfg.templates.find(t => t.id === item.template_id));
    if (!issue && item.mode === 'auto') {
      if (item.recover_mode !== 'active') issue = '自动规则只允许未恢复告警，请切回试运行后核对恢复状态。';
      else if (cfg.enabled && cfg.auto_send) {
        const missing = item.scopes.find(s => !cfg.routes[s]?.length || missingRobots(s).length);
        if (missing) issue = building(missing)+'需配置可用的钉钉投递群。';
        else if (!signed.value) issue = '签名未就绪，禁止自动发送。';
      }
      const previous = before.rules.find(r => r.id === item.id);
      if (!previous || autoSignature(before,previous) !== autoSignature(cfg,item) || (cfg.enabled && !before.enabled)) changes.push(item);
    }
    if (issue) { filterByScope(''); selectRule(item.id); tab.value = 'rules'; error.value = issue; return; }
  }
  const unconfirmed = changes.filter(item => approved.get(item.id) !== autoSignature(cfg,item));
  if (unconfirmed.length) {
    ask('确认自动规则和投递群变更？', policy, '确认并保存', () => void save(true), unconfirmed.map(describe));
  } else void save((cfg.enabled && !before.enabled) || !!changes.length);
}
async function save(confirm_auto: boolean) {
  const cfg = draft.value!;
  if (writing.value || stale.value || !dirty.value) return;
  if (!signed.value && cfg.enabled && (!status.value?.enabled || cfg.rules.some(item => item.mode==='auto'))) {
    error.value = '签名未就绪，禁止自动发送。请先关闭总开关或完成设备接入。';
    return;
  }
  saving.value = true;
  try {
    const data = await requestJson('/api/alarm-auto/settings', { method: 'POST', signal,
      body: JSON.stringify({ ...cfg, rules: cfg.rules.map(cleanRule), confirm_auto }) });
    if (!signal.aborted) {
      adopt(data as AlarmStatus, true);
      success.value = '设置已保存';
    }
  } catch (cause) {
    if (!signal.aborted) { approved.clear(); error.value = failure(cause); }
  } finally { saving.value = false; }
}

function useSample(row: AlarmRecord) {
  filterByScope(row.scope);
  if (visibleRules.value.some(item => item.id === row.rule_id)) selectRule(row.rule_id!);
  sampleKey.value = row.key;
  tab.value = 'rules';
}
async function chooseManual(row: AlarmRecord) {
  const current = status.value;
  if (!current?.enabled || current.auto_send || !signed.value) return;
  if (manual.value?.key===row.key) { manual.value = undefined; return; }
  const match = row.reason==='同优先级规则冲突' ? undefined : current.rules.find(item=>item.id===row.rule_id);
  manual.value = {key:row.key, revision:current.revision, level:match?.level || '', specialty:match?.specialty || '',
    event_source:match?.event_source || '', feishu:false};
  manualError.value = '';
  manualPreview.value = undefined;
  await nextTick();
  manualForm.value?.scrollIntoView({block:'nearest'});
}
async function submitManual(row: AlarmRecord, preview: boolean) {
  const form = manual.value;
  if (!form || form.key!==row.key || writing.value || (!preview && !manualPreview.value)) return;
  const { key, revision, feishu, ...details } = form;
  saving.value = true;
  manualError.value = '';
  let eventId = '';
  try {
    const result = await requestJson('/api/alarm-auto/manual', {method:'POST', signal, timeoutMs:25000,
      body:JSON.stringify({key, revision, details, preview, send_feishu:feishu, confirmation:manualPreview.value?.confirmation})
    }) as (ManualPreview & {status:'preview'}) | {status:'existing'|'accepted';event_id:string};
    if (signal.aborted) return;
    if (result.status==='preview') {
      manualPreview.value = result;
      await nextTick();
      manualForm.value?.querySelector('button[type=submit]')?.scrollIntoView({block:'nearest'});
      return;
    }
    if (!isAlarmEventId(result.event_id)) throw new Error('事件编号未确认，请刷新后打开原单。');
    eventId = result.event_id;
    manual.value = undefined;
    success.value = result.status==='accepted' ? '首报已受理，投递结果可在事件通告中查看' : '已找到关联事件';
  } catch (cause) {
    if (!signal.aborted) { manualError.value = failure(cause); manualPreview.value = undefined; }
  } finally { saving.value = false; }
  if (eventId && !signal.aborted) navigate(alarmEventUrl(row.scope,eventId));
}
const previewBody = computed(() => rule.value && linkedTemplate.value && selectedSample.value
  ? JSON.stringify({ rule: cleanRule(rule.value), template: linkedTemplate.value, key: selectedSample.value.key }) : '');
const result = ref<{ matched: boolean; reason: string; text: string }>();
const forecast = computed(() => {
  const row = selectedSample.value;
  if (!row || !result.value) return '';
  if (recovered(row)) return '无（告警已恢复，绝不自动发送）';
  if (!result.value.matched) return '无（未命中）';
  if (!samples.value.some(item => item.key === row.key)) return '无（历史样本仅供核对）';
  const sample = status.value?.samples.find(group => group.scope === row.scope);
  if (sample?.collection_issue) return '无（上月历史记录仅供核对）';
  if (sampleExpired(sample?.sampled_at,now.value)) return '无（采集超时）';
  if (!rule.value?.scopes.includes(row.scope)) return '无（不在规则楼栋范围内）';
  return building(row.scope)+' → '+routeNames(row.scope)+(status.value?.auto_feishu ? ' · 飞书事件群' : '');
});
const previewError = ref('');
watch(previewBody, () => { result.value = undefined; previewError.value = ''; });
watch(snapshot, () => {
  if (draft.value) error.value = '';
  if (dirty.value) success.value = '';
});
async function preview() {
  const body = previewBody.value;
  if (simulating.value || !rule.value) return;
  result.value = undefined;
  previewError.value = ruleIssue(cleanRule(rule.value), linkedTemplate.value);
  if (previewError.value || !body) return;
  simulating.value = true;
  try {
    const data = await requestJson('/api/alarm-auto/preview', { method: 'POST', body, signal });
    if (typeof data?.matched !== 'boolean' || typeof data.text !== 'string') throw new Error('未取得模拟结果，请重试。');
    if (!signal.aborted && body === previewBody.value) result.value = { matched: data.matched, reason: data.reason, text: data.text };
  } catch (cause) {
    if (!signal.aborted) {
      const message = failure(cause);
      if (!status.value) error.value = message;
      else if (body === previewBody.value) previewError.value = message;
    }
  } finally { simulating.value = false; }
}
function canLeave(proceed: () => void) {
  if (writing.value || confirmation.value) return false;
  if (!dirty.value) return true;
  ask('离开告警自动通报？', '规则、模板和投递群的修改尚未保存。', '放弃修改并离开', () => {
    draft.value = undefined;
    proceed();
  });
  return false;
}
defineExpose({ canLeave });
function beforeUnload(event: BeforeUnloadEvent) { if (dirty.value || writing.value) warnBeforeUnload(event); }
const unregister = registerNavigationGuard((_target,proceed) => canLeave(proceed));
let timer: number;
onMounted(() => {
  window.addEventListener('beforeunload',beforeUnload);
  document.addEventListener('visibilitychange',poll);
  timer = window.setInterval(poll,15000);
  void load();
});
onBeforeUnmount(() => {
  controller.abort();
  window.clearInterval(timer);
  unregister();
  window.removeEventListener('beforeunload',beforeUnload);
  document.removeEventListener('visibilitychange',poll);
});
</script>

<template>
  <section class="alarm-auto" aria-label="告警自动通报" data-v2-inline-feedback>
    <header class="aa-row aa-top">
      <template v-if="status && draft">
        <div class="aa-switches">
          <div class="aa-switch-group">
            <button type="button" role="switch" aria-label="自动通报总开关" :aria-checked="status.enabled" :disabled="loading || writing || (!status.enabled && !signed)" @click="toggleSwitch('enabled')">
              <ToggleRight v-if="status.enabled" :size="20" /><ToggleLeft v-else :size="20" />
              总开关 · {{ status.enabled ? '开启' : '关闭' }}
            </button>
            <small>{{ status.enabled ? '正在接收外网端告警' : '已停止接收和识别外网端告警' }}</small>
          </div>
          <div class="aa-switch-group">
            <button type="button" role="switch" aria-label="自动发送" :aria-checked="status.auto_send" :disabled="loading || writing" @click="toggleSwitch('auto_send')">
              <ToggleRight v-if="status.auto_send" :size="20" /><ToggleLeft v-else :size="20" /> 自动发送 · {{ status.auto_send ? '开启' : '关闭' }}
            </button>
            <button type="button" role="switch" aria-label="自动发送飞书群" :aria-checked="status.auto_feishu" :disabled="loading || writing" @click="toggleSwitch('auto_feishu')">
              <ToggleRight v-if="status.auto_feishu" :size="20" /><ToggleLeft v-else :size="20" /> 同时发飞书群 · {{ status.auto_feishu ? '开启' : '关闭' }}
            </button>
            <small>{{ status.auto_send ? '总开关开启后按规则发送' : '在实时告警中逐条选择发送' }}</small>
          </div>
        </div>
        <small v-if="!signed" class="aa-alert">请先核实告警联动设备</small>
        <small v-if="pairing?.mode==='manual'">沿用原配置，无需配对</small>
        <small v-else-if="pairing?.mode==='invalid'" class="aa-alert">接入配置异常，请核对外网端配置</small>
      </template>
      <span class="aa-spacer"></span>
      <small v-if="dirty">有未保存的修改</small><span v-if="success" role="status">{{ success }}</span>
      <button type="button" :disabled="loading || writing" @click="refresh"><RefreshCw :size="15" />{{ loading ? '读取中…' : '刷新' }}</button>
      <button v-if="draft" type="button" class="aa-primary" :disabled="!dirty || stale || loading || writing" @click="checkSave">{{ saving ? '保存中…' : '保存设置' }}</button>
    </header>
    <section v-if="status && pairing?.mode==='auto'" class="aa-devices" aria-label="设备接入" :aria-busy="pairingBusy">
      <template v-if="pairing.paired">
        <div class="aa-device">
          <div><b>{{ status.bridge_ready ? '已配对' : '原配对已失效' }}</b> <code>{{ pairing.paired.fingerprint }}</code> <small>{{ pairing.paired.address }}</small></div>
          <button type="button" :disabled="pairDisabled || revokeBlocked" @click="confirmDevice('revoke',pairing.paired)">撤销配对</button>
        </div>
        <small v-if="revokeBlocked">如需撤销，请先关闭自动通报总开关。</small>
        <small v-else-if="!status.bridge_ready" class="aa-alert">请核对灯塔的运行账号和设备。确认更换后，撤销原配对再重新接入。</small>
      </template>
      <template v-else>
        <div class="aa-row"><b>首次接入</b><small>更新或重启后自动接续，已有配置无需重复确认。</small></div>
        <p>请管理员核对外网端系统日志中的设备识别码，确认设备后再开启总开关。</p>
        <small v-if="revokeBlocked">接入前请关闭自动通报总开关。</small>
        <div v-if="!pairing.pending?.length" class="aa-device">
          <div><b>等待外网端发起配对</b><small>暂未收到申请。请核对外网端系统日志、转发开关和灯塔局域网地址。</small></div>
          <div class="aa-row">
            <button type="button" :disabled="loading || writing" @click="load()">刷新申请</button>
            <button type="button" class="aa-primary" disabled>确认设备</button>
          </div>
        </div>
        <div v-for="device in pairing.pending" :key="device.fingerprint" class="aa-device" role="group" :aria-label="'设备 '+device.fingerprint">
          <div><code>{{ device.fingerprint }}</code> <small>{{ device.address }}</small></div>
          <button type="button" class="aa-primary" :disabled="pairDisabled || revokeBlocked" @click="confirmDevice('approve',device)">确认设备</button>
        </div>
      </template>
      <small v-if="pairingBusy" role="status">正在更新设备状态…</small>
      <div v-if="pairingError || readError || !pairing.paired && dirty" class="aa-row">
        <span v-if="pairingError" class="aa-alert" role="alert">设备状态待核对，请刷新后再操作。</span>
        <button type="button" :disabled="loading || writing" @click="load()">刷新设备状态</button>
      </div>
    </section>
    <p v-if="readError" class="aa-alert" role="alert">{{ readError }}<template v-if="status"> 当前保留上次读取的结果。</template></p>
    <p v-if="error" class="aa-alert" role="alert">{{ error }}</p>
    <p v-if="stale" class="aa-alert" role="alert">其他管理员已更新配置。修改仍保留在本页，请核对后刷新再编辑。</p>
    <fieldset v-if="draft && status" :disabled="writing" class="aa-content">
      <small>{{ policy }}</small>
      <p v-if="!status.enabled && tab==='live'" class="aa-hint">接收已暂停，列表保留停用前的告警样本。</p>
      <nav class="aa-tabs" aria-label="告警自动通报页面">
        <button v-for="(label,key) in tabs" :key="key" type="button" :aria-pressed="tab===key" @click="tab=key">{{ label }}</button>
      </nav>
      <div v-if="tab==='rules' || tab==='templates'" class="aa-row aa-scopes" role="group" aria-label="按楼栋管理">
        <button type="button" :aria-pressed="!scopeFilter" @click="filterByScope('')">全部楼栋</button>
        <button v-for="code in status.scopes" :key="code" type="button" :aria-pressed="scopeFilter===code" @click="filterByScope(code)">{{ building(code) }}</button>
        <small>{{ tab==='rules'?'含跨楼规则':'含通用模板' }} · 保存设置将提交全部修改</small>
      </div>
      <AlarmAutoRecords v-if="tab==='live' || tab==='history'" :status="status" :live="tab==='live'" :samples="samples" :now="now"
        :manual-key="manual?.key" @sample="useSample" @create="addRule" @manual="chooseManual">
        <template #manual="{ row }">
          <form v-if="manual" ref="manualForm" class="aa-pane aa-manual-form" aria-label="手动首报" @submit.prevent="submitManual(row,!manualPreview)" @change="manualPreview=undefined">
            <div class="aa-row"><h3>手动首报</h3><small>{{ building(row.scope) }} · {{ row.id }}</small></div>
            <div class="aa-manual-fields">
              <label>事件等级<select v-model="manual.level" aria-label="事件等级" data-native-select required><option value="" disabled>请选择</option><option v-for="item in status.levels" :key="item">{{ item }}</option></select></label>
              <label>专业<select v-model="manual.specialty" aria-label="专业" data-native-select required><option value="" disabled>请选择</option><option v-for="item in status.specialties" :key="item">{{ item }}</option></select></label>
              <label>来源<select v-model="manual.event_source" aria-label="来源" data-native-select required><option value="" disabled>请选择</option><option v-for="item in status.sources" :key="item">{{ item }}</option></select></label>
            </div>
            <label class="aa-row"><input v-model="manual.feishu" type="checkbox" />本次同时发送飞书群</label>
            <template v-if="manualPreview">
              <small>钉钉 · {{ manualPreview.dingtalk.join('、') }}<template v-if="manualPreview.feishu">　飞书 · {{ manualPreview.feishu }}</template></small>
              <pre>{{ manualPreview.text }}</pre>
              <AlarmNoticeCopy :text="manualPreview.text" />
            </template>
            <p v-if="manualError" class="aa-alert" role="alert">{{ manualError }}</p>
            <div class="aa-row">
              <button type="button" @click="manual=undefined">取消</button>
              <button type="submit" class="aa-primary" :disabled="!status.enabled || status.auto_send || !signed || manual.revision!==status.revision">{{ manualPreview ? '确认发送' : '预览首报' }}</button>
              <small v-if="manual.revision!==status.revision">配置已更新，请重新选择这条告警。</small>
            </div>
          </form>
        </template>
      </AlarmAutoRecords>
      <template v-else-if="tab==='rules'">
        <details class="aa-pane aa-routes">
          <summary>钉钉投递群 <small>已配置 {{ status.scopes.filter(s=>draft?.routes[s]?.length).length }} / {{ status.scopes.length }} 栋 · 可多选</small></summary>
          <div v-for="scope in scopeFilter?[scopeFilter]:status.scopes" :key="scope" class="aa-row" role="group" :aria-label="building(scope)+'投递群'">
            <b>{{ building(scope) }}</b>
            <label v-for="robot in availableRobots(status,scope)" :key="robot.id">
              <input type="checkbox" :checked="draft.routes[scope]?.includes(robot.id)" @change="routeChange(scope,robot.id,($event.target as HTMLInputElement).checked)" />{{ robot.name }}
            </label>
            <small v-if="!availableRobots(status,scope).length">暂无可用机器人，请在钉钉推送中配置。</small>
            <label v-for="(id,i) in missingRobots(scope)" :key="id" class="aa-alert">
              <input type="checkbox" checked @change="routeChange(scope,id,false)" />不可用机器人 {{ i+1 }}，取消勾选以移除
            </label>
          </div>
        </details>
        <div class="aa-split">
          <div class="aa-list aa-pane">
            <header class="aa-row"><h3>规则 · {{ visibleRules.length }}</h3><button type="button" :disabled="draft.rules.length>=200" @click="addRule()"><Plus :size="15" />新增规则</button></header>
            <button v-for="item in visibleRules" :key="item.id" type="button" :aria-pressed="item.id===ruleId" @click="selectRule(item.id)">
              <b>{{ item.name || '未命名规则' }}</b>
              <small>{{ modes[item.mode] }} · 优先级 {{ item.priority }} · {{ item.scopes.map(building).join('、') || '未选楼栋' }}</small>
            </button>
            <small v-if="!visibleRules.length">可从实时告警创建，也可手动新增试运行规则。</small>
          </div>
          <div v-if="rule" :key="rule.id" class="aa-edit">
            <p v-if="hint" class="aa-hint" role="status">{{ hint }}</p>
            <section class="aa-pane">
              <header class="aa-row">
                <h3>规则设置</h3>
                <div class="aa-row" role="group" aria-label="规则模式">
                  <button v-for="(name,key) in modes" :key="key" type="button" :disabled="key==='auto' && (rule.recover_mode!=='active' || !signed)" :aria-pressed="rule.mode===key" @click="setMode(key)">{{ name }}</button>
                </div>
                <button type="button" class="aa-remove" @click="removeSelected('rules')">删除规则</button>
              </header>
              <div class="aa-fields">
                <label>规则名称<input v-model="rule.name" maxlength="80" placeholder="填写规则名称" /></label>
                <label>优先级（数值越小越优先）<input v-model.number="rule.priority" type="number" min="1" max="999" step="1" /></label>
                <div class="aa-row aa-wide" role="group" aria-label="匹配楼栋">
                  <b>楼栋</b>
                  <label v-for="code in status.scopes" :key="code"><input v-model="rule.scopes" type="checkbox" :value="code"
                    :disabled="rule.point_mode==='list' && rule.scopes.length===1 && !rule.scopes.includes(code)" @change="scopeChanged(rule)" />{{ building(code) }}</label>
                </div>
                <div class="aa-wide aa-row" role="group" aria-label="恢复状态">
                  <b>恢复状态</b>
                  <label v-for="(name,key) in recoverModes" :key="key"><input v-model="rule.recover_mode" type="radio" name="alarm-recovery" :value="key" :disabled="rule.mode==='auto' && key!=='active'" />{{ name }}</label>
                  <small>已恢复和全部仅用于试运行、匹配核对。已恢复告警绝不自动发送。</small>
                </div>
                <div class="aa-wide aa-row" role="group" aria-label="匹配告警等级">
                  <b>告警等级</b>
                  <label v-for="(name,n) in alarmLevels" :key="n"><input v-model="rule.alarm_levels" type="checkbox" :value="n" />{{ name }}</label>
                  <small>不选即全部</small>
                </div>
                <div v-for="key in (['point','content'] as const)" :key="key" :class="{'aa-wide':rule.point_mode==='list'}">
                  {{ key==='point'?'测点':'告警内容' }}
                  <div class="aa-match">
                    <select :value="rule[key==='point'?'point_mode':'content_mode']" :aria-label="key==='point'?'测点匹配方式':'告警内容匹配方式'" data-native-select
                      @change="switchMatch(rule,key,($event.target as HTMLSelectElement).value as AlarmRule['point_mode'])">
                      <option v-for="(label,value) in matchModes" :key="value" :value="value">{{ label }}</option>
                      <option v-if="key==='point'" value="list">批量选择测点</option>
                    </select>
                    <small v-if="key==='point' && rule.point_mode==='list'">仅匹配所选楼栋的测点</small>
                    <textarea v-else-if="['any','all'].includes(rule[key==='point'?'point_mode':'content_mode'])" v-model="rule[key]" rows="3"
                      :aria-label="key==='point'?'测点':'告警内容'" placeholder="每行一个关键词" />
                    <input v-else v-model="rule[key]" :maxlength="key==='point'?1024:3000" :aria-label="key==='point'?'测点':'告警内容'" :placeholder="key==='point'?'测点名称或关键词':'告警内容或关键词'" />
                  </div>
                  <AlarmPointSelect v-if="key==='point' && rule.point_mode==='list'" v-model="rule.point" :scope="rule.scopes.length===1?rule.scopes[0]:undefined" :records="pointRecords"/>
                </div>
                <small class="aa-wide">测点和告警内容至少填写一项。两项均填写时须同时命中。</small>
                <label class="aa-wide">排除关键词（每行一个）<textarea v-model="excluded" rows="2" placeholder="测点或告警内容含任一排除词时跳过" /></label>
                <label>专业<select v-model="rule.specialty" aria-label="专业" data-native-select><option disabled value="">请选择专业</option><option v-for="item in status.specialties" :key="item">{{ item }}</option></select></label>
                <label>事件等级<select v-model="rule.level" aria-label="事件等级" data-native-select><option disabled value="">请选择事件等级</option><option v-for="item in status.levels" :key="item">{{ item }}</option></select></label>
                <label>事件来源<select v-model="rule.event_source" aria-label="事件来源" data-native-select><option disabled value="">请选择事件来源</option><option v-for="item in status.sources" :key="item">{{ item }}</option></select></label>
                <label>首报模板<select v-model="rule.template_id" aria-label="首报模板" data-native-select><option value="" disabled>请选择模板</option><option v-for="item in applicableTemplates" :key="item.id" :value="item.id">{{ item.name || '未命名模板' }}</option></select></label>
                <div class="aa-wide aa-row">
                  <small v-if="rule.scopes.length">投递群 · {{ rule.scopes.map(code=>building(code)+' → '+routeNames(code)).join('，') }}</small>
                  <span class="aa-spacer"></span>
                  <button v-if="linkedTemplate" type="button" @click="editTemplate">查看首报模板</button>
                </div>
              </div>
            </section>
            <section class="aa-pane" aria-label="模拟匹配">
              <header class="aa-row"><h3>模拟匹配</h3><small>使用当前编辑内容，不保存、不发送</small></header>
              <div class="aa-row">
                <select v-model="sampleKey" class="aa-grow" aria-label="告警样本" data-native-select>
                  <option disabled value="">{{ sampleOptions.length ? '选择一条告警' : '暂无告警样本' }}</option>
                  <option v-for="row in sampleOptions.filter(r=>!rule?.scopes.length || rule.scopes.includes(r.scope))" :key="row.key" :value="row.key">{{ building(row.scope) }} · {{ recovered(row)?'已恢复':'未恢复' }} · {{ alarmTime(row.time) }} · {{ row.point }} · {{ row.content }}</option>
                </select>
                <button type="button" :disabled="!selectedSample || !rule.scopes.includes(selectedSample.scope) || simulating" @click="preview">{{ simulating ? '模拟中…' : '模拟预览' }}</button>
              </div>
              <p v-if="previewError" role="alert" class="aa-alert">{{ previewError }}</p>
              <div v-if="result" role="status">
                <strong>{{ result.matched ? '命中' : '未命中' }} · {{ result.reason }}</strong>
                <p>预计发送群 · {{ forecast }}</p>
                <small>按当前楼栋和草稿中的钉钉群估算，本次模拟不发送。</small>
                <pre v-if="result.text">{{ result.text }}</pre>
              </div>
            </section>
            <AlarmReplay :rule="rule" :template="linkedTemplate" :revision="draft.revision" @failed="panelFailure"/>
            <div class="aa-row aa-pane">
              <b>复制到其他楼栋</b>
              <select v-model="copyTarget" data-native-select aria-label="目标楼栋" class="aa-grow">
                <option disabled value="">选择目标楼栋</option>
                <option v-for="code in status.scopes.filter(code=>!rule?.scopes.includes(code))" :key="code" :value="code">{{ building(code) }}</option>
              </select>
              <button type="button" :disabled="!copyTarget || !linkedTemplate || draft.rules.length>=200 || draft.templates.length>=200" @click="duplicateRule">复制为试运行规则</button>
              <small>创建独立模板，使用目标楼的投递群，测点需重新选择。</small>
            </div>
          </div>
          <p v-else class="aa-pane">暂无规则，请先新增试运行规则。</p>
        </div>
      </template>
      <template v-else>
      <AlarmTemplateSources :scope="scopeFilter" :full="draft.templates.length>=200" @create="addTemplate" @failed="panelFailure"/>
      <div class="aa-split">
        <div class="aa-list aa-pane">
          <header class="aa-row"><h3>模板 · {{ visibleTemplates.length }}</h3><button type="button" :disabled="draft.templates.length>=200" @click="addTemplate()"><Plus :size="15" />新增模板</button></header>
          <button v-for="item in visibleTemplates" :key="item.id" type="button" :aria-pressed="item.id===templateId" @click="templateId=item.id">
            <b>{{ item.name || '未命名模板' }}</b><small>{{ item.scopes?.map(building).join('、') || '通用模板' }}</small>
          </button>
        </div>
        <section v-if="template" :key="template.id" class="aa-pane">
          <header class="aa-row"><h3>首报模板</h3><button type="button" class="aa-remove" :disabled="!!references.length" @click="removeSelected('templates')">删除模板</button></header>
          <small v-if="references.length">使用中 · {{ references.map(r=>r.name || '未命名规则').join('、') }}。更换引用后可删除。</small>
          <label>模板名称<input v-model="template.name" maxlength="80" /></label>
          <div role="group" aria-label="模板适用楼栋" class="aa-row">
            <b>适用楼栋</b>
            <label v-for="code in status.scopes" :key="code"><input type="checkbox" :checked="template.scopes?.includes(code)"
              @change="templateScopeChanged(template,code,($event.target as HTMLInputElement).checked)" />{{ building(code) }}</label>
            <small>不选则通用。修改模板会影响所有引用规则。</small>
          </div>
          <div class="aa-row aa-tags" role="group" aria-label="插入占位符">
            <button v-for="name in fields" :key="name" type="button" @click="insertField(name)">{{ '{'+name+'}' }}</button>
          </div>
          <label>模板正文<textarea ref="bodyInput" v-model="template.body" rows="10" maxlength="4000" /></label>
          <small>每项一行。标题保留 {楼栋} 和 {事件等级}，时间保留 {时间}，概述保留 {告警内容}。{楼栋} 代表楼栋代码，如 B。</small>
          <p v-if="templateIssue(template)" class="aa-alert">{{ templateIssue(template) }}</p>
          <div class="aa-row">
            <b>样本格式</b>
            <select :value="templateSample?.key || ''" @change="sampleKey=($event.target as HTMLSelectElement).value" class="aa-grow" aria-label="模板告警样本" data-native-select>
              <option value="">使用示例告警</option>
              <option v-for="row in templateSamples" :key="row.key" :value="row.key">{{ building(row.scope) }} · {{ alarmTime(row.time) }} · {{ row.point }} · {{ row.content }}</option>
            </select>
          </div>
          <small>{{ formatRule?.name || '示例规则' }} · 未填写的事件字段使用示例值。仅预览格式，不计作模拟命中。</small>
          <pre aria-label="首报样本格式">{{ sampleFormat(template.body,templateSample,formatRule,scopeFilter || template.scopes?.[0]) }}</pre>
          <div class="aa-row" v-if="rule && rule.mode!=='auto' && template.id!==rule.template_id && templateFits(template,rule.scopes)">
            <button type="button" @click="useTemplate(template)">用于当前规则并返回</button><small>{{ rule.name || '未命名规则' }}</small>
          </div>
          <div v-if="references.length" class="aa-row">
            <button v-for="item in references" :key="item.id" type="button" @click="filterByScope('');selectRule(item.id);tab='rules'">用「{{ item.name || '未命名规则' }}」模拟</button>
          </div>
        </section>
        <p v-else class="aa-pane">暂无模板，请新增首报模板。</p>
      </div>
      </template>
    </fieldset>
    <ConfirmDialog :open="!!confirmation" tone="warning" target="body" :title="confirmation?.title || ''" :message="confirmation?.message || ''"
      :details="confirmation?.details" :confirm-label="confirmation?.label" @resolve="resolve" />
  </section>
</template>

<style>
.alarm-auto {
  --aa-face:var(--soft-face,var(--v2-palette-surface,var(--cf-surface,#fff)));
  --aa-edge:var(--soft-edge,var(--v2-border,var(--cf-border,#d7e1ec)));
  --aa-accent:var(--v2-blue,var(--cf-primary,#165dbe));
  --aa-muted:var(--v2-muted,var(--cf-text-muted,#596d82));
  --aa-tint:color-mix(in srgb,var(--aa-accent) 9%,var(--aa-face));
  color:var(--v2-ink,var(--cf-text,#20354c));font-size:14px;line-height:1.5;
  display:grid;gap:10px;min-width:0;overflow-wrap:anywhere;container:alarm-auto / inline-size;
}
.alarm-auto :is(p,h3,fieldset,pre) {margin:0}
.alarm-auto h3 {font-size:15px}
.alarm-auto small,.alarm-auto .aa-note {font-size:12px;color:var(--aa-muted)}
.alarm-auto .aa-content {padding:0;border:0}
.alarm-auto :is(.aa-content,.aa-pane,.aa-edit,.aa-fields,.aa-list) {display:grid;gap:10px;min-width:0;align-content:start}
.alarm-auto .aa-row {display:flex;flex-wrap:wrap;align-items:center;gap:6px 10px;min-width:0}
.alarm-auto .aa-spacer {flex:1}
.alarm-auto .aa-top {padding-top:4px}
.alarm-auto .aa-switches {display:flex;flex-wrap:wrap;gap:8px;min-width:0}
.alarm-auto .aa-switch-group {display:flex;flex-wrap:wrap;align-items:center;gap:6px 9px;padding:6px 8px;background:var(--aa-face);border:1px solid var(--aa-edge);border-radius:8px;min-width:0}
.alarm-auto .aa-switch-group:has([aria-checked=true]) {border-color:color-mix(in srgb,var(--aa-accent) 32%,var(--aa-edge))}
.alarm-auto .aa-tabs button[aria-pressed=true] {box-shadow:inset 0 -2px var(--aa-accent)}
@container alarm-auto (max-width:740px) {
  .alarm-auto .aa-switches,.alarm-auto .aa-switch-group {width:100%;box-sizing:border-box}
  .alarm-auto .aa-switch-group button[role=switch] {flex:1 1 auto;font-size:13px;padding:5px}
  .alarm-auto .aa-switch-group small {flex-basis:100%}
  .alarm-auto .aa-top .aa-spacer {display:none}
  .alarm-auto .aa-top>button:first-of-type {margin-left:auto}
}
.alarm-auto .aa-manual-form {background:var(--aa-tint);scroll-margin-bottom:64px}
.alarm-auto .aa-manual-form button[type=submit] {scroll-margin-bottom:64px}
.alarm-auto .aa-manual-fields {display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,135px),1fr));gap:8px}
.alarm-auto .aa-manual-fields label {display:grid;gap:4px}
.alarm-auto .aa-devices {display:grid;gap:5px;min-width:0;padding:8px 12px;border:1px solid var(--aa-edge);border-radius:8px;background:var(--aa-face);font-size:13px}
.alarm-auto .aa-device {display:grid;grid-template-columns:minmax(0,1fr) auto;align-items:center;gap:8px}
.alarm-auto .aa-device>div {display:flex;flex-wrap:wrap;align-items:baseline;gap:2px 10px;min-width:0}
.alarm-auto .aa-device code {color:var(--aa-accent);font:600 14px/1.5 ui-monospace,monospace;letter-spacing:.04em}
.alarm-auto .aa-device+.aa-device {border-top:1px solid var(--aa-edge);padding-top:5px}
.alarm-auto .aa-tabs {display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:4px}
.alarm-auto .aa-hint {padding:9px 12px;color:var(--aa-accent);background:var(--aa-tint);border-radius:8px}
.alarm-auto .aa-scopes small {margin-left:auto}
.alarm-auto .aa-edit>.aa-pane {display:grid;gap:10px}
.alarm-auto .aa-edit>.aa-pane.aa-row {display:flex}
.alarm-auto .aa-list>button[aria-pressed=true] {box-shadow:inset 3px 0 var(--aa-accent)}
.alarm-auto :is(button,select,input:not([type=checkbox],[type=radio]),textarea) {
  min-width:0;max-width:100%;box-sizing:border-box;min-height:34px;background:var(--aa-face);color:inherit;
  padding:5px 9px;border:1px solid var(--aa-edge);border-radius:7px;font:inherit;
}
.alarm-auto button {display:inline-flex;align-items:center;justify-content:center;gap:5px;cursor:pointer;white-space:normal;overflow-wrap:anywhere}
.alarm-auto button:hover:not(:disabled),.alarm-auto button:is([aria-pressed=true],[aria-checked=true]) {border-color:var(--aa-accent);color:var(--aa-accent);background:var(--aa-tint)}
.alarm-auto button:is([aria-pressed=true],[aria-checked=true]) {font-weight:650}
.alarm-auto button.aa-primary:not(:hover),.alarm-auto button.aa-primary:hover:not(:disabled) {color:var(--v2-palette-on-accent,#fff);background:var(--v2-palette-accent,var(--aa-accent));border-color:transparent}
.alarm-auto :is(button,input,select,textarea):disabled {opacity:.55;cursor:default}
.alarm-auto :is(button,select,input,summary,textarea):focus-visible {outline:2px solid var(--aa-accent);outline-offset:2px}
.alarm-auto .aa-alert,.alarm-auto .aa-remove {color:var(--cf-danger,#b04632)}
.alarm-auto .aa-remove {margin-left:auto}
.alarm-auto .aa-pane {background:var(--aa-face);border:1px solid var(--aa-edge);padding:12px;border-radius:10px;min-width:0}
.alarm-auto .aa-split {display:grid;grid-template-columns:minmax(218px,26%) minmax(0,1fr);align-items:start;gap:10px}
.alarm-auto .aa-list {max-height:68vh;overflow:auto;gap:6px}
.alarm-auto .aa-list>button {display:grid;justify-content:stretch;gap:2px;text-align:left}
.alarm-auto .aa-list>header {justify-content:space-between}
.alarm-auto .aa-fields {grid-template-columns:repeat(2,minmax(0,1fr))}
.alarm-auto .aa-wide {grid-column:1/-1}
.alarm-auto label,.alarm-auto .aa-match {display:grid;gap:4px;min-width:0;font-size:13px}
.alarm-auto .aa-match {grid-template-columns:auto minmax(0,1fr);align-items:start}
.alarm-auto .aa-match small {align-self:center}
.alarm-auto .aa-points {margin-top:6px}
.alarm-auto .aa-row label {display:flex;align-items:center;min-height:32px;cursor:pointer}
.alarm-auto input:is([type=checkbox],[type=radio]) {width:16px;height:16px;flex-shrink:0;accent-color:var(--aa-accent);margin:0}
.alarm-auto :is(input:not([type=checkbox],[type=radio]),textarea,select) {width:100%;background:var(--soft-field,var(--aa-face))}
.alarm-auto .aa-grow {flex:1 1 190px}
.alarm-auto .aa-tags button {font-size:12px;min-height:30px}
.alarm-auto textarea {resize:vertical;line-height:1.65}
.alarm-auto pre {font:inherit;white-space:pre-wrap;overflow-wrap:anywhere;margin-top:6px;padding:8px;background:var(--aa-tint);border-radius:6px}
.alarm-auto details.aa-routes {display:block}
.alarm-auto .aa-routes summary {cursor:pointer;font-weight:600}
.alarm-auto .aa-routes summary small {margin-left:8px;font-weight:400}
.alarm-auto .aa-routes>.aa-row {border-top:1px solid var(--aa-edge);padding-top:5px;margin-top:5px}
.alarm-auto .aa-routes b {min-width:3em}
@container alarm-auto (max-width:860px) {
  .alarm-auto .aa-split {grid-template-columns:minmax(0,1fr)}
  .alarm-auto .aa-list {max-height:244px}
  .alarm-auto .aa-list {grid-template-columns:repeat(2,minmax(0,1fr))}
  .alarm-auto .aa-list>header,.alarm-auto .aa-list>small {grid-column:1/-1}
}
@container alarm-auto (max-width:540px) {
  .alarm-auto .aa-devices {padding:8px}
  .alarm-auto .aa-device>div {display:grid;grid-template-columns:minmax(0,1fr)}
  .alarm-auto .aa-device code {letter-spacing:0}
  .alarm-auto .aa-device button {min-height:42px;padding-inline:8px}
  .alarm-auto .aa-pane {padding:10px}
  .alarm-auto .aa-row {gap:6px}
  .alarm-auto .aa-fields {grid-template-columns:minmax(0,1fr)}
  .alarm-auto .aa-list {grid-template-columns:minmax(0,1fr)}
  .alarm-auto .aa-scopes {display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:4px}
  .alarm-auto .aa-scopes button {padding-inline:1px}
  .alarm-auto .aa-scopes small {grid-column:1/-1;margin-left:0}
  .alarm-auto .aa-tabs button {padding:6px 1px;font-size:13px}
  .alarm-auto button,.alarm-auto .aa-row label {min-height:38px}
  .alarm-auto .aa-spacer {flex-basis:100%;height:0}
  .alarm-auto :is(select,input:not([type=checkbox],[type=radio]),textarea) {font-size:16px;min-height:40px}
}
</style>
