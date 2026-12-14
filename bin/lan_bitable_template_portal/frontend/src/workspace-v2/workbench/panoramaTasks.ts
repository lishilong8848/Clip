import { requestJson, type Dict } from '../../api/client';
import type { Source, WorkItem } from './sources';
import { todoTimestamp } from '../businessTodos';

const destinations = {
  monthly_report: ['体系月报','/system-monthly-report'],
  meeting: ['会议','/meeting-management'],
  attendance: ['考勤','/attendance-corrections'],
  purchase: ['采购','/purchase-inventory-management'],
  inbound: ['采购入库','/inventory-management'],
  leave: ['请假审批',''],
  overtime: ['加班',''],
  outbound: ['出库审批',''],
} as const;
const origin = 'https://www.sm.sjhl.online:3001';
const botLink = /^https:\/\/applink\.feishu\.cn\/client\/bot\/open\?appId=cli_[a-zA-Z0-9]{6,64}$/;
export const isCardTask = (url:string) => botLink.test(url);

export function panoramaEnabled(user:Dict) {
  return user.panorama_todos_enabled===true && user.enabled!==false && !user.impersonation
    && !['guest','temporary'].includes(user.role) && user.category!=='duty';
}

export function panoramaSource(user:Dict, scope:string, buildings:string[]):Source[] {
  if (!panoramaEnabled(user) || !scope) return [];
  const selected = new Set(buildings.filter(id=>['ALL','CAMPUS',id].includes(scope)));
  if (!selected.size) return [];
  const url='/api/personal-todos/panorama?'+new URLSearchParams({scope});
  return [{
    id:'panorama',label:'全景待办',section:'people',url,
    async load(signal) {
      // An unavailable external service must not block local work or replay requests.
      const data=await requestJson(url,{signal,cache:'no-store',timeoutMs:6500});
      if(!Array.isArray(data.items)||typeof data.partial!=='boolean')throw new Error('全景待办未完整返回。');
      const tasks=new Map<string,WorkItem>();
      for(const row of data.items) {
        const target=destinations[row?.kind as keyof typeof destinations];
        const due=todoTimestamp(row?.dueAt);
        if(!Array.isArray(target)||!selected.has(row.scope)||typeof row.url!=='string'
          ||(target[1] ? row.url!==origin+target[1] : !isCardTask(row.url))
          ||!/^[a-f0-9]{64}$/.test(row.id)||typeof row.status!=='string'||!row.status.trim()
          ||typeof row.title!=='string'||!row.title.trim()||(row.dueAt && due===undefined))
          throw new Error('全景待办数据待核对。');
        const key='panorama:'+row.id;
        tasks.set(key,{key,kind:'panorama',module:'panorama',scope:row.scope,
          title:target[0]+' · '+row.title,detail:target[0],status:row.status,
          dueAt:due,time:'',url:row.url});
      }
      return {rows:[...tasks.values()], delayed:data.partial};
    },
  }];
}

export function openPanorama(item:WorkItem) {
  if(!isCardTask(item.url)&&!Object.values(destinations).some(([,path])=>path&&item.url===origin+path))return;
  window.open(item.url,'_blank','noopener,noreferrer');
}
