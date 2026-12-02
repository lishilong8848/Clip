import type { SourceId } from '../workspace-v2/workbench/sources';

export type ModuleReceipt = { sources: SourceId[]; scopes: string[]; key?: string };

type Row = Record<string, any>;

const SCOPES = new Set(['A', 'B', 'C', 'D', 'E', 'H', '110', 'CAMPUS', 'ALL']);
const DRILL_SCOPES = ['A', 'B', 'C', 'D', 'E'];
const MAX_OPERATION_ID = 128;

function scopes(values: unknown[]): string[] {
  return [...new Set(values.map(value => (typeof value === 'string' ? value.trim().toUpperCase() : ''))
    .filter(value => SCOPES.has(value)))];
}
function operationKey(prefix: string, value: unknown): string | undefined {
  const text = typeof value === 'string' ? value.trim() : '';
  return text && text.length <= MAX_OPERATION_ID && /^[A-Za-z0-9_:-]+$/.test(text) ? `${prefix}:${text}` : undefined;
}
function isObject(value: unknown): value is Row {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function isCabinetPath(path: string, method: string): boolean {
  return (method === 'GET' && /^\/api\/cabinet-power\/writes\/[^/]+$/.test(path))
    || (method === 'POST' && path === '/api/cabinet-power/operations')
    || (method === 'PATCH' && /^\/api\/cabinet-power\/(?:operations\/[^/]+|rack-power)$/.test(path));
}

function cabinetWrite(data: Row): ModuleReceipt | undefined {
  if (data.status !== 'completed' || !data.completed_at) return undefined;
  const key = operationKey('cabinet-write', data.operation_id);
  if (!key) return undefined;
  return { sources: ['cabinet'], scopes: scopes([data.scope, data.old_scope]), key };
}

function waterRecord(path: string, method: string, data: Row, body: Row, query: URLSearchParams): ModuleReceipt | undefined {
  const edit = method === 'PATCH' && /^\/api\/capacity\/water\/records\/([^/]+)$/.exec(path);
  if (!edit && !(method === 'POST' && path === '/api/capacity/water/records')) return undefined;
  if (data.saved !== true || data.remote_written !== true || !data.record_id) return undefined;
  if (edit && decodeURIComponent(edit[1]) !== data.record_id) return undefined;
  const operationId = typeof body.operation_id === 'string' ? body.operation_id.trim() : '';
  if (!operationId) return undefined;
  return { sources: ['water'], scopes: scopes([body.scope, query.get('scope')]), key: `water-op:${operationId}` };
}

function criticalGuard(path: string, method: string, data: Row, body: Row, query: URLSearchParams): ModuleReceipt | undefined {
  const match = /^\/api\/critical-guard\/responses\/([^/]+)$/.exec(path);
  if (!match || method !== 'PUT' || data.status !== 'submitted' || data.response_id !== decodeURIComponent(match[1])) return undefined;
  return {
    sources: ['critical_guard'],
    scopes: scopes([data.scope, body.scope, query.get('scope')]),
    key: operationKey('guard-response', body.operation_id) ?? (data.version != null ? `guard-response:${data.response_id}:${data.version}` : undefined),
  };
}

function preShift(path: string, method: string, data: Row, body: Row): ModuleReceipt | undefined {
  if (path !== '/api/pre-shift-checks/submit' || method !== 'POST' || data.completed !== true) return undefined;
  const taskId = typeof body.task_id === 'string' ? body.task_id.trim() : '';
  if (!taskId) return undefined;
  return { sources: ['pre_shift'], scopes: scopes([taskId.split(':')[1]]), key: `pre-shift:${taskId}` };
}

function riskInspection(path: string, method: string, data: Row, body: Row): ModuleReceipt | undefined {
  const match = /^\/api\/risk-inspections\/([^/]+)\/people\/([^/]+)\/actions$/.exec(path);
  if (!match || method !== 'POST') return undefined;
  if (!isObject(data) || data.id !== decodeURIComponent(match[1])) return undefined;
  const person = (Array.isArray(data.people) ? data.people : []).find((row: Row) => isObject(row) && row.id === decodeURIComponent(match[2]));
  if(body.action==='revoke_person' && person?.revoked===true && Number.isInteger(person.version)){
    return {sources:['risk_inspection'],scopes:scopes(person.scopes||[person.scope]),key:`risk-person:${match[1]}:${match[2]}:${person.version}`};
  }
  const state=({submit:'submitted',approve:'approved',return:'returned',revoke_item:'revoked'} as Row)[body.action];
  if(typeof state!=='string')return undefined;
  const item = (Array.isArray(person?.items) ? person.items : []).find((row: Row) => isObject(row) && row.id === body.item_id);
  if (!item || item.status !== state) return undefined;
  return {
    sources: ['risk_inspection'],
    scopes: scopes([item.scope, person.scope]),
    key: typeof person.version === 'number' ? `risk-item:${match[1]}:${match[2]}:${body.item_id}:${person.version}` : undefined,
  };
}

function learningAnswer(path: string, method: string, data: Row, body: Row): ModuleReceipt | undefined {
  const match = /^\/api\/learning\/papers\/([^/]+)\/answer$/.exec(path);
  if (!match || method !== 'POST' || !isObject(data) || data.id !== decodeURIComponent(match[1])) return undefined;
  if (data.status !== 'completed' || !data.completed_at) return undefined;
  return {
    sources: ['learning'],
    scopes: scopes([data.scope]),
    key: operationKey('learning-answer', body.operation_id) ?? `learning-paper:${data.id}:${data.completed_at}`,
  };
}

function drillSynced(path: string, method: string, data: Row, query: URLSearchParams): ModuleReceipt | undefined {
  const match = /^\/api\/drills\/([^/]+)\/execution$/.exec(path);
  if (!match || method !== 'GET') return undefined;
  const execution = isObject(data.execution) ? data.execution : {};
  const drillId = decodeURIComponent(match[1]);
  const scope = DRILL_SCOPES.includes(execution.scope) ? execution.scope : '';
  const queried = (query.get('scope') || '').toUpperCase();
  if (execution.status !== 'synced' || execution.drill_id !== drillId || !execution.remote_record_id) return undefined;
  if (!scope || queried && queried !== scope) return undefined;
  return { sources: ['drills'], scopes: [scope], key: `drill-synced:${drillId}:${scope}:${execution.version}` };
}

export function moduleReceipt(
  path: string,
  method: string,
  data: Record<string, any>,
  body: Record<string, any>,
  query: URLSearchParams,
): ModuleReceipt | undefined {
  if (!path.startsWith('/api/') || !isObject(data)) return undefined;
  const verb = (method || '').toUpperCase();
  if (isCabinetPath(path, verb)) {
    if(verb==='GET' && path!=='/api/cabinet-power/writes/'+encodeURIComponent(data.operation_id))return undefined;
    const receipt = cabinetWrite(data);
    return receipt && { sources: receipt.sources, scopes: scopes(receipt.scopes), key: receipt.key };
  }
  const receipt = waterRecord(path, verb, data, body, query)
    ?? criticalGuard(path, verb, data, body, query)
    ?? preShift(path, verb, data, body)
    ?? riskInspection(path, verb, data, body)
    ?? learningAnswer(path, verb, data, body)
    ?? drillSynced(path, verb, data, query);
  return receipt && { sources: receipt.sources, scopes: scopes(receipt.scopes), ...(receipt.key ? { key: receipt.key } : {}) };
}
