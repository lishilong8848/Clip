// 独立新版工作台的角色展示规则。实际权限仍由原业务接口执行。
import { panoramaEnabled } from './panoramaTasks';
import { isHomeMaintenanceOrder } from '../../scopeHomeUtils';
import type { Dict } from '../client';
import type { SourceId, WorkItem } from './sources';

export type DeskRole = 'L0'|'L1'|'L2'|'L3'|'L4'|'duty';
export function deskRole(user:Dict):DeskRole|undefined {
  if (['guest','temporary'].includes(user.role)) return;
  if (user.category==='duty') return user.home_scope==='H'&&(user.role==='admin'||user.is_admin===true)?'L1':'duty';
  if (['L0','L1','L2','L3','L4'].includes(user.level)) return user.level as DeskRole;
}

const common:SourceId[]=['notices','events','repair_management','critical_guard','risk_inspection','drills','accounts','cabinet','water','tool_management','tool_external'];
export const deskSources:Record<DeskRole,SourceId[]> = {
  L0:[...common,'ali_confirmation'], L1:[...common,'ali_confirmation'],
  L2:['notices','repair_management','events','water','drills'],
  L3:['events','critical_guard','risk_inspection','notices','repair_management','water','drills'],
  L4:['notices','events','repair_management','water','inspection','learning','drills'],
  duty:['ali_confirmation','inspection','notices','event_notices','events','repair_management','critical_guard','drills','water','learning'],
};
const owned = (user:Dict,item:WorkItem) =>
  [user.open_id,user.union_id].some(id=>typeof id==='string'&&id&&item.actorIds?.includes(id));
export function inDeskScope(item:WorkItem,scope:string) {
  return (item.referencedScopes?.length?item.referencedScopes:item.scope.split(/[,，、/\s]+/))
    .some(value=>value.trim().replace(/^南通/,'').replace(/(?:kV)?[楼栋站]$/i,'').toUpperCase()===scope);
}
export function deskTaskVisible(role:DeskRole|undefined,user:Dict,item:WorkItem,ownScope:string) {
  if (isHomeMaintenanceOrder(item)) return false;
  if ((role==='L3'||role==='L4'||role==='duty')&&(!ownScope||!inDeskScope(item,ownScope))) return false;
  if (item.kind==='panorama') return panoramaEnabled(user);
  // This endpoint returns the logged-in person's signature only. It has no assignee field.
  if (item.kind==='signatures') return user.category!=='duty'&&!user.impersonation
    && user.modules?.includes('signatures')===true && item.key==='signature:self';
  const engineer = role!=='L0'&&role!=='L1'&&role!=='duty'&&(user.category==='engineer'||!user.category&&role==='L2');
  if (engineer && !deskProfessionVisible(user, item.specialty)) return false;
  if (item.kind==='drills') return true; // The drill endpoint already verifies roster membership and scope.
  if (item.kind==='tool_management'||item.kind==='tool_external') return true;
  if (['notices','events','repair_management'].includes(item.kind)) {
    if (role==='L0'||role==='L1'||['operator','shift_leader','duty','supervisor','manager','administrator'].includes(user.category)) return true;
    if (engineer) return true;
    if (item.kind==='repair_management') return true;
  }
  if (item.kind==='water'||item.kind==='inspection'||item.kind==='pre_shift') return true;
  if (role==='L4') return !!ownScope&&inDeskScope(item,ownScope)&&owned(user,item);
  if (role==='L3') return !!ownScope&&inDeskScope(item,ownScope)
    && (['events','critical_guard','risk_inspection'].includes(item.kind)||item.ownerLevel==='L4');
  if (role==='L2'&&!inDeskScope(item,ownScope)) return item.ownerLevel==='L4';
  return true;
}

function deskProfessionVisible(user:Dict, specialty?:string) {
  const shared = new Set(['','-','—','无','未填写','未分类','未设置','不限','通用','全部','全部专业']);
  const aliases:Record<string,string> = {'强电':'电气','供配电':'电气','空调':'暖通','暖通空调':'暖通'};
  const codes = (value:string) => value.split(/[,，、;；/／|＋+&\n]+/).map(value=>value.trim())
    .filter(value=>!shared.has(value)).map(value=>value.replace(/专业$/,'').trim()).map(value=>aliases[value]||value);
  const record = codes(specialty||'');
  const own = Array.isArray(user.specialties) ? user.specialties.flatMap(value=>codes(String(value||''))) : [];
  return !record.length || record.some(value=>own.includes(value));
}

export function deskActionOrder(role:DeskRole|undefined,item:WorkItem) {
  if(role==='L2') {
    const sequence=['轮巡','维保','变更','检修','维修单','设备调整'];
    const index=sequence.indexOf(item.kind==='repair_management'?'维修单':item.detail||'');
    return index<0?sequence.length:index;
  }
  if(role==='duty') {
    if(item.kind==='ali_confirmation') return 0;
    if(item.kind==='inspection'||item.kind==='notices'&&['上下电','检修','轮巡'].includes(item.detail||'')) return 1;
    if(item.kind==='event_notices'||item.kind==='events') return 2;
    return 3;
  }
  return 0;
}
