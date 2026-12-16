import { Activity, ArrowLeftRight, BookOpen, ClipboardList, Droplets, FileCheck2, KeyRound, Layers3, ListChecks, Package, PenLine, Route, ScanLine, ShieldCheck, Siren, SlidersHorizontal, Wrench, Zap } from 'lucide-vue-next';
import type { WorkItem } from './sources';
import { todoTimestamp } from '../businessTodos';
import { beijingDate, eventPeriodRange } from '../eventPeriod';

export type TaskPeriod = 'day'|'week'|'month';
export function taskPeriodRange(period:TaskPeriod,clock:number) {
  if(period!=='day')return eventPeriodRange(period,'',clock);
  const today=beijingDate(clock);
  return eventPeriodRange('custom','',clock,[today,today]);
}

export const taskTilePriority:Record<string,number>={events:0,critical_guard:1,'notices:变更':2,risk_inspection:3};

const styles:Record<string,[typeof ClipboardList,number]>={
  events:[Siren,352],critical_guard:[ShieldCheck,32],'notices:变更':[ArrowLeftRight,218],risk_inspection:[ScanLine,278],
  'notices:维保':[Wrench,165],'notices:检修':[FileCheck2,186],'notices:轮巡':[Route,240],
  'notices:设备调整':[SlidersHorizontal,295],'notices:上下电':[Zap,46],
  repair_management:[Wrench,172],cabinet:[Layers3,252],drills:[Activity,205],
  water:[Droplets,202],accounts:[KeyRound,38],tool_management:[Package,26],tool_external:[FileCheck2,42],learning:[BookOpen,270],
  inspection:[ListChecks,157],signatures:[PenLine,219],ali_confirmation:[FileCheck2,219],
  pre_shift:[ClipboardList,157],seal:[ShieldCheck,32],
};

export const taskTileStyle=(key:string)=>styles[key]||[ClipboardList,205] as const;
export const noticeTileLabel=(item:WorkItem)=>item.detail==='维保'?'维保通告':item.detail||'通告';
export const taskStatus=(item:WorkItem)=>item.kind==='notices'&&item.ongoing?'进行中':item.status;
export const taskStart=(item:WorkItem)=>todoTimestamp(item.noticeWindow?.start||item.scheduledAt||item.time);
export const taskDeadline=(item:WorkItem)=>item.dueAt??todoTimestamp(item.noticeWindow?.end);
export function taskIsRunning(item:WorkItem):boolean {
  return item.kind==='notices'?item.ongoing===true:
    item.kind==='events'||item.ongoing===true||/进行中|处理中|维修中|答题中|巡检中/.test(item.status);
}
// These are actionable now, even when the source has no deadline. They
// must not acquire an invented due time or be counted as work in progress.
export function currentAction(item:WorkItem):boolean {
  if(taskDeadline(item)!==undefined)return false;
  switch(item.kind) {
    case 'inspection': return item.status==='待开始';
    case 'signatures': return item.status==='未签名'||item.status==='需重新签名';
    case 'accounts': return item.status==='待审核';
    case 'cabinet':
    case 'ali_confirmation': return item.status==='待确认';
    case 'panorama': return true;
    default: return false;
  }
}
export function visibleInWorkStatus(item:WorkItem,range:Pick<ReturnType<typeof taskPeriodRange>,'start'|'end'>):boolean {
  if(item.planEvidenceOnly || item.planOutcome==='已完成' || statusTone(item.status)==='done')return false;
  if(item.kind==='notices')return item.ongoing===true;
  // The inspection source returns only the assigned shift's next unfinished round.
  if(item.kind==='inspection')return taskIsRunning(item)||currentAction(item);
  if(item.kind==='panorama'&&item.dueAt!==undefined)return item.dueAt<range.end;
  if(/未开始|待开始|待发起|待实施/.test(item.sourceStatus||item.status))return false;
  // Ongoing work carries over. Pending work belongs to its Beijing-time due period.
  const due=taskDeadline(item);
  return taskIsRunning(item)||currentAction(item)||(due!==undefined&&due>=range.start&&due<range.end);
}
export function statusTone(status:string){
  if(/逾期|失败|驳回/.test(status))return 'late';
  if(/^(已完成|已结束|已通过|已归档|维修完成|已闭环|已提交)$/.test(status))return 'done';
  if(/进行中|处理中|维修中|答题中|巡检中|封网中|未结束/.test(status))return 'running';
  if(/^(未|待)/.test(status))return 'planned';
}
export function taskTileKey(item:WorkItem){
  if(item.kind==='event_notices')return 'events';
  return item.kind==='notices'?'notices:'+(item.detail||'通告'):item.kind;
}
