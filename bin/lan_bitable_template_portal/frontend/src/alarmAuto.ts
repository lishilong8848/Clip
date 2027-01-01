import { randomHexId } from './browserStorage';

export type MatchMode = 'contains' | 'exact' | 'any' | 'all';
export type AlarmRule = {
  id: string; name: string; scopes: string[]; point: string; point_mode: MatchMode | 'list';
  content: string; content_mode: MatchMode; exclude: string[]; alarm_levels: number[];
  specialty: string; level: string; event_source: string; template_id: string; priority: number;
  mode: 'trial' | 'off' | 'auto';
  recover_mode: 'active' | 'recovered' | 'all';
};
export type AlarmTemplate = { id: string; name: string; body: string; scopes?: string[] };
export type SentFirst = {
  scope: string; time: number; channel: string; title: string; source: string; summary: string;
  body: string; impact: string; progress: string;
};
export type ReplayRow = Pick<AlarmRecord,'key'|'scope'|'point'|'content'|'time'> & {matched:boolean;reason:string};
export const matchModes = {contains:'包含', exact:'完全相等', any:'任一关键词', all:'全部关键词'};
export type AlarmRecord = {
  key: string; scope: string; time: number; point: string; content: string; state: string; reason: string;
  id?: string; level?: number; is_recover?: boolean; recovery_mismatch?: boolean; recover_time?: number | null; trigger_value?: string | number;
  rule_id?: string; text?: string; event_id?: string; target_record_id?: string;
  sync_state?: string; delivery?: string; count?: number;
};
export type AlarmConfig = {
  revision: number; enabled: boolean; auto_send: boolean; auto_feishu: boolean; routes: Record<string, string[]>;
  rules: AlarmRule[]; templates: AlarmTemplate[];
};
export type AlarmDevice = { fingerprint: string; address: string };
export type AlarmPairing = {
  mode: 'manual' | 'invalid' | 'auto';
  paired?: AlarmDevice;
  pending?: AlarmDevice[];
};

export function devicePairing(value?: AlarmPairing): AlarmPairing | undefined {
  if (value === undefined) return;
  if (value?.mode === 'manual') return { mode: 'manual' };
  if (value?.mode !== 'auto') return { mode: 'invalid' };
  const valid = (device: AlarmDevice) => typeof device?.fingerprint === 'string' &&
    /^[0-9A-F]{16}$/.test(device.fingerprint) && typeof device.address === 'string' && !!device.address.trim();
  if (value.paired) return valid(value.paired) ? { mode: 'auto', paired: value.paired } : { mode: 'invalid' };
  const pending = Array.isArray(value.pending) ? value.pending.filter(valid) : [];
  return { mode: 'auto', pending };
}

export type AlarmStatus = AlarmConfig & {
  pairing?: AlarmPairing;
  bridge_ready: boolean; scopes: string[]; specialties: string[]; levels: string[]; sources: string[];
  robots: { id: string; name: string; scopes: string[] }[];
  samples: { scope: string; sampled_at: number; collection_issue?: 'month_pending'; rows: Omit<AlarmRecord, 'scope'>[] }[];
  history: AlarmRecord[];
};
export const modes = { trial: '试运行', off: '停用', auto: '自动' };
export const recoverModes = { active: '仅未恢复', recovered: '仅已恢复', all: '全部' };
export const recovered = (row: AlarmRecord) => !!row.is_recover || (row.recover_time ?? 0) > 0;
export const sampleExpired = (stamp: number | undefined, now: number) => !!stamp && now - stamp > 60;
export const alarmLevels = ['无级别', '紧急', '严重', '重要', '次要', '预警'];
export const fields = ['楼栋', '测点', '监控对象', '告警内容', '告警等级', '触发值', '时间', '专业', '事件等级', '来源'];
export const building = (scope: string) => scope === '110' ? '110站' : scope + '楼';
export const templateFits = (t: AlarmTemplate, scopes: string[]) => !t.scopes?.length || scopes.every(s => t.scopes!.includes(s));
export const terms = (text: string) => [...new Set(text.split(/\r?\n/).map(v=>v.trim()).filter(Boolean))];
export const starterTemplates = {
  通用设备: '{监控对象} {告警内容}',
  数据中心: 'BMS报 {监控对象} {告警内容}',
  生产制造: '产线设备 {监控对象} · {告警内容}（{告警等级}）',
  园区楼宇: '楼宇监控 {测点} · {告警内容}',
  仓储冷链: '库区监测 {监控对象} · {告警内容}，当前读数 {触发值}',
};
const clock = new Intl.DateTimeFormat('zh-CN', { timeZone: 'Asia/Shanghai', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });
export const alarmTime = (seconds?: number) => seconds && seconds > 0 ? clock.format(seconds * 1000) : '暂无';

export function newTemplate(): AlarmTemplate {
  return { id: randomHexId(), name: '', body: [
    '【事件通告】状态：新增', '【标题】{楼栋}楼{事件等级}级事件通报', '【来源】{来源}', '【时间】{时间}',
    '【概述】{监控对象} {告警内容}', '【影响】待现场核实', '【进展】已收到告警，待核查。',
  ].join('\n') };
}

export function newRule(templateId: string): AlarmRule {
  return {
    id: randomHexId(), name: '', mode: 'trial', recover_mode: 'active', priority: 100, scopes: [], alarm_levels: [],
    point: '', point_mode: 'contains', content: '', content_mode: 'contains', exclude: [],
    specialty: '', level: '', event_source: '',
    template_id: templateId,
  };
}

export function sampleRule(row: AlarmRecord, templateId: string): AlarmRule {
  const item = newRule(templateId);
  item.name = (building(row.scope)+' · '+(row.point.split('/').filter(Boolean).pop() || row.point)+' · '+row.content).slice(0,80);
  item.scopes = [row.scope];
  item.point_mode = item.content_mode = 'exact';
  item.point = row.point;
  item.content = row.content;
  item.recover_mode = recovered(row) ? 'recovered' : 'active';
  if (row.level != null) item.alarm_levels = [row.level];
  return item;
}

// Copy writing and filters only. A target building must supply its own exact point set.
export function copyRule(rule: AlarmRule, template: AlarmTemplate, scope: string) {
  const rename = (name:string) => (building(scope)+' · '+name.replace(/^(?:[A-EH]楼|110站)\s*[·-]?\s*/, '')).slice(0,80);
  const copy: AlarmTemplate = {...template, id:randomHexId(),name:rename(template.name),scopes:[scope]};
  const item: AlarmRule = {...rule, id:randomHexId(),name:rename(rule.name),scopes:[scope],mode:'trial',
    alarm_levels:[...rule.alarm_levels],exclude:[...rule.exclude],template_id:copy.id,point_mode:'list',point:''};
  return {item,copy};
}

// 编辑时只在本地排版，调用模拟接口会登记命中核对记录。
export function sampleFormat(body: string, row?: AlarmRecord, rule?: Pick<AlarmRule,'scopes'|'specialty'|'level'|'event_source'>, exampleScope?: string) {
  const scope = row?.scope || exampleScope || rule?.scopes[0] || 'B';
  const time = row ? new Date(row.time * 1000 + 8 * 3600000).toISOString().slice(0,16)
    .replace(/^(\d+)-(\d+)-(\d+)T/, '$1年$2月$3日 ') : '2026年01月01日 10:00';
  const point = row?.point ?? '机房/示例测点';
  const values: Record<string,string | number> = {
    楼栋: scope, 测点: point, 监控对象: point.replace(/\/+$/, '').split('/').pop()!.trim(), 告警内容: row?.content ?? '温度超过上限',
    告警等级: alarmLevels[row?.level ?? (row ? 0 : 2)], 触发值: row ? row.trigger_value ?? '' : '32℃',
    时间: time, 专业: rule?.specialty || '暖通', 事件等级: rule?.level || 'I2', 来源: rule?.event_source || '动环',
  };
  return (scope === '110' ? body.replace(/\{楼栋\}楼/g, '110站') : body)
    .replace(/\{([^{}]+)\}/g, (match, name) => fields.includes(name) ? String(values[name] ?? '') || '〔缺少'+name+'〕' : match);
}

// A preview is never submitted to the alarm pipeline. Raw severity is not an event grade.
export function alarmNotice(row: AlarmRecord) {
  if (row.text?.startsWith('【事件通告】')) return { text: row.text, draft: false };
  const clean = (s: string) => s.replace(/[\r\n【】]+/g, ' ').trim();
  const progress = row.recovery_mismatch ? '告警恢复状态待核对。' :
    recovered(row) ? '系统显示告警已恢复，待现场核实。' : '已收到告警，待值班人员核查。';
  const body = ['【事件通告】状态：新增', '【标题】EA118机房{楼栋}楼{事件等级}级事件通报',
    '【来源】{来源}', '【时间】{时间}', '【概述】{监控对象} {告警内容}',
    '【影响】影响范围待现场核实', '【进展】1、'+progress].join('\n');
  const text = sampleFormat(body, { ...row, point:clean(row.point), content:clean(row.content) },
    { scopes:[row.scope], level:'I3', specialty:'/', event_source:'BMS动环系统告警' });
  return { text, draft: true };
}

export function templateIssue(template: AlarmTemplate) {
  if (!template.name.trim()) return '请填写模板名称。';
  if (template.body.length>4000) return '首报模板最多 4000 字，请精简后再保存。';
  const lines = template.body.trim().split(/\r?\n/);
  const labels = ['标题', '来源', '时间', '概述', '影响', '进展'];
  if (lines.length !== 7 || !/^【事件通告】\s*状态[：:]\s*新增\s*$/.test(lines[0]) ||
    labels.some((label, i) => !lines[i+1].startsWith('【'+label+'】') || !lines[i+1].slice(4).trim())) {
    return '请按新增、标题、来源、时间、概述、影响、进展的顺序填写，每项一行。';
  }
  if (!lines[1].includes('{楼栋}') || !lines[1].includes('{事件等级}') || !lines[3].includes('{时间}') || !lines[4].includes('{告警内容}')) {
    return '标题需含 {楼栋} 和 {事件等级}，时间需含 {时间}，概述需含 {告警内容}。';
  }
  if (/[{}]/.test(template.body.replace(/\{([^{}]+)\}/g, (match, name) => fields.includes(name) ? '' : match))) {
    return '请检查占位符和花括号。';
  }
  return '';
}

export function ruleIssue(rule: AlarmRule, template?: AlarmTemplate) {
  if (!rule.name.trim()) return '请填写规则名称。';
  if (!rule.scopes.length) return '请至少选择一栋楼。';
  if (rule.point_mode==='list' && rule.scopes.length!==1) return '批量选择测点时请指定一个楼栋。';
  for (const [mode,value] of [[rule.point_mode,rule.point],[rule.content_mode,rule.content]]) {
    if (mode==='any'||mode==='all'||mode==='list') {
      const values = terms(value);
      if (!values.length) return mode==='list' ? '请至少选择或填写一个完整测点。' : '请填写匹配关键词，每行一个。';
      if (mode==='list' && (values.length>100 || values.some(v=>v.length>1024))) return '最多 100 个完整测点，每个不超过 1024 字。';
      if (mode!=='list' && (values.length>60 || values.some(v=>v.length>160))) return '每项最多 60 个关键词，每个不超过 160 字。';
    }
  }
  if (!rule.point.trim() && !rule.content.trim()) return '测点和告警内容至少填写一项。';
  if (template && !templateFits(template,rule.scopes)) return '所选模板不适用于当前楼栋，请重新选择。';
  if (!Number.isInteger(rule.priority) || rule.priority < 1 || rule.priority > 999) return '优先级须为 1 到 999 的整数。';
  if (rule.exclude.length > 60 || rule.exclude.some(item => item.length > 160)) return '排除词最多 60 个，每个不超过 160 字。';
  if (!rule.specialty || !rule.level || !rule.event_source) return '请选择专业、事件等级和来源。';
  return template ? templateIssue(template) : '请先选择首报模板。';
}

export function cleanRule(rule: AlarmRule): AlarmRule {
  return { ...rule, exclude: rule.exclude.map(value => value.trim()).filter(Boolean),
    point:['any','all','list'].includes(rule.point_mode) ? terms(rule.point).join('\n') : rule.point,
    content:['any','all'].includes(rule.content_mode) ? terms(rule.content).join('\n') : rule.content };
}

export function availableRobots(status: AlarmStatus, scope: string) {
  return status.robots.filter(robot => !robot.scopes?.length || robot.scopes.includes(scope));
}

// 规则、模板和该规则使用的任一投递群改变，都需要按最新内容重新确认。
export function autoSignature(config: AlarmConfig, rule: AlarmRule) {
  return JSON.stringify([rule, config.templates.find(item => item.id === rule.template_id),
    rule.scopes.map(scope => config.routes[scope])]);
}
