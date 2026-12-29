import type { Dict } from './client';
import { defaultProfessionView } from './professionScope';

export const NOTICE_IDS = ['maintenance', 'change', 'repair', 'polling', 'adjust', 'power'];
export const noticePageNumber = (value: string | null) => Math.max(1, Math.trunc(Number(value) || 1));
export const noticePlanPeriod = () => new Date(Date.now()+8*3600_000).toISOString().slice(0,7);
export const noticeCurrentMonth = () => Number(noticePlanPeriod().slice(-2))+'月';
export const currentPlansOnly = (work: string) => work === 'maintenance' || work === 'all';
const pageSize = '20';

export function noticeListFilters(params: URLSearchParams, user: Dict) {
  const workType = params.get('work_type') || 'all';
  return {
    workType,
    month: currentPlansOnly(workType) ? noticeCurrentMonth() : params.get('month') || noticeCurrentMonth(),
    search: params.get('search') || '',
    specialty: params.get('profession_view') ?? params.get('specialty') ?? (defaultProfessionView(user) || 'all'),
  };
}

export function noticeListPages(params: URLSearchParams) {
  return {
    planned: noticePageNumber(params.get('records_page') || params.get('pending_page')),
    ongoing: noticePageNumber(params.get('ongoing_page')),
  };
}

export function noticeListQuery(scope: string, filters: ReturnType<typeof noticeListFilters>, pages: Record<string, number>) {
  return new URLSearchParams({
    scope, work_type: filters.workType, month: currentPlansOnly(filters.workType) ? noticePlanPeriod() : filters.month, search: filters.search,
    profession_view: filters.specialty || 'all', sections: 'records,ongoing',
    records_page: String(pages.planned), records_page_size: pageSize,
    ongoing_page: String(pages.ongoing), ongoing_page_size: pageSize,
  });
}

export function noticeListPath(query: URLSearchParams) {
  query.set('view', 'notice-list');
  return '/api/workbench?' + query;
}

export function noticeListBatchQuery(query: URLSearchParams, buildings: string[]) {
  const batch=new URLSearchParams(query);
  batch.set('sections','records,ongoing');
  batch.set('buildings',buildings.join(','));
  for(const lane of ['records','ongoing']){
    batch.set(lane+'_page_size',String(Math.min(200,noticePageNumber(query.get(lane+'_page'))*Number(pageSize)+1)));
    batch.set(lane+'_page','1');
  }
  return batch;
}

export function noticeListInitialQuery(scope: string, params: URLSearchParams, user: Dict, authorized: readonly Dict[]) {
  const query=noticeListQuery(scope,noticeListFilters(params,user),noticeListPages(params));
  if(!params.has('buildings'))return query;
  const allowed=new Set(authorized.map(option=>String(option.value)).filter(code=>/^(?:110|[ABCDEH])$/.test(code)));
  const selected=[...new Set((params.get('buildings')||'').split(','))];
  if(selected.some(code=>!allowed.has(code)))return null;
  if(selected.length===1)query.set('scope',selected[0]!);
  if(selected.length===1||scope==='ALL'&&selected.length===allowed.size)return query;
  return noticeListBatchQuery(query,selected);
}

export const NOTICE_LIST_TIMEOUT_MS = 16_000;
