import { onBeforeUnmount, onDeactivated, reactive } from 'vue';
import { requestJson, requestRepairParts } from '../api/client';
import { readIdentityVersion } from '../api/readCache';
import { repairRecordBuildingLabel, repairRecordSpecialtyLabel } from '../repairManagementUtils';
import { lineDisposition, pendingParts, reviewMessage } from './board';
import { sources } from './create';
import { button, el, hint, input, message, row, scopeCode, type Send } from './fields';
import type { RepairPartsScope } from './contract';

export const sendParts = requestRepairParts as Send;

// Use the same scoped lists as the repair page. Only an explicit choice fills both IDs.
export function findFollowup(scope:RepairPartsScope, choose:(project:string, followup:string)=>void) {
  const query = input('', 'search', false);
  query.placeholder = '按维修名称或设备查找';
  query.setAttribute('aria-label', '查找已保存的维修跟进');
  const list = el('div','rp-options'), info = hint('');
  info.role = 'status';
  const host = el('div','rp-lookup',row(query,button('查维修单',()=>void load())),info,list);
  let request:AbortController | undefined;
  function reset() {
    request?.abort();
    info.textContent = '';
    list.replaceChildren();
    choose('','');
  }
  async function load(offset=0, project?:{id:string;title:string}) {
    reset();
    const active = request = new AbortController();
    const params = new URLSearchParams({scope,offset:String(offset),limit:'20'});
    if (project) params.set('summary_record_id',project.id);
    else {
      params.set('q',query.value.trim());
      params.set('summary_only','1');
    }
    info.textContent = project ? '正在读取跟进…' : '正在查找维修单…';
    try {
      const path = project ? 'followups' : 'records';
      const data = await requestJson('/api/repair-management/'+path+'?'+params, {signal:active.signal});
      if (active.signal.aborted || !host.isConnected) return;
      const records = Array.isArray(data.records) ? data.records : [];
      info.textContent = project ? project.title + (records.length ? ' · 选择跟进' : ' · 尚无已保存的跟进')
        : records.length ? '选择维修单，再选择跟进' : '未找到维修单';
      for (const record of records) {
        const id = String(record.record_id || '');
        if (!id) continue;
        if (!project) {
          const title = String(record.title || record.name || id);
          list.append(button([title,repairSpecialty(record),record.repair_no || id].filter(Boolean).join(' · '),
            ()=>void load(0,{id,title})));
        } else {
          const label = [record.created_time,record.display_fields?.['维修简述'],id].filter(Boolean).join(' · ');
          list.append(button(label,()=>{
            list.replaceChildren();
            info.textContent = project.title + ' · ' + label;
            choose(project.id,id);
          }));
        }
      }
      if (offset) list.append(button('上一页',()=>void load(Math.max(0,offset-20),project)));
      if (data.has_more && records.length) list.append(button('下一页',()=>void load(offset+records.length,project)));
    } catch (error) {
      if (!active.signal.aborted) info.textContent = message(error);
    }
  }
  query.oninput = reset;
  query.onkeydown = e=>{ if (e.key==='Enter') { e.preventDefault(); void load(); } };
  return host;
}

export function repairScopes(scope: string, record: Record<string, any> | null, options: {value:string}[]) {
  const codes = Array.isArray(record?.building_codes) && record.building_codes.length
    ? record.building_codes : repairRecordBuildingLabel(record || {}).split(/[、,，]/);
  const owned = options.map(o => scopeCode(o.value)).filter((c): c is RepairPartsScope => !!c);
  const selected = scopeCode(scope);
  const known = (codes as string[]).map(s => scopeCode(String(s))).filter((code): code is RepairPartsScope => !!code);
  if (selected) return !known.length || known.includes(selected) ? [selected] : [];
  return [...new Set(known.filter(code => owned.includes(code)))];
}
export function repairSpecialty(record: Record<string, any> | null) {
  const label = String(record?.specialty || repairRecordSpecialtyLabel(record || {})).trim();
  return label === '专业未填' || /[、,，]/.test(label) ? '' : label;
}

// Saving the original follow-up stays independent. Check the entire repair, including older follow-ups.
async function closureWarning(scopes: RepairPartsScope[], repairId: string) {
  let warning = '';
  try {
    if (!scopes.length) throw new Error();
    const groups = await Promise.all(scopes.map(scope => sendParts({action:'list', scope, repairId})));
    const items = groups.flatMap(g => g.items);
    const pending = pendingParts(items);
    if (pending.length) warning = '本维修单还有 ' + pending.length + ' 项备件未结清（' +
      pending.slice(0, 3).map(p => p.name + ' · ' + p.lines.filter(l => lineDisposition(l) === 'pending')
        .map(l => sources[l.source] + ' ' + l.status).join('、')).join('，') + '）。';
    for (const part of pendingParts(items,'review')) {
      for (const line of part.lines.filter(l => lineDisposition(l) === 'review')) {
        warning += part.name + ' · ' + sources[line.source] + reviewMessage(line,part.unit);
      }
    }
  } catch {
    warning = '暂时无法核对本维修单的备件结清情况。';
  }
  return warning;
}

export function useRepairClosure() {
  let resolve: ((confirmed:boolean) => void) | undefined;
  let generation = 0;
  const state = reactive({
    message:'',
    async confirmRepairClosure(scopes: RepairPartsScope[], repairId: string) {
      const owner = readIdentityVersion(), check = ++generation;
      const warning = await closureWarning(scopes, repairId);
      if (check !== generation || owner !== readIdentityVersion()) return false;
      if (!warning) return true;
      state.message = warning + '请在结案前核对。仍要保存吗？';
      const confirmed = await new Promise<boolean>(done => { resolve = done; });
      return confirmed && check === generation && owner === readIdentityVersion();
    },
    answer(confirmed:boolean) {
      state.message = '';
      resolve?.(confirmed);
      resolve = undefined;
    },
  });
  function cancel() { generation++; state.answer(false); }
  onBeforeUnmount(cancel);
  onDeactivated(cancel);
  return state;
}
