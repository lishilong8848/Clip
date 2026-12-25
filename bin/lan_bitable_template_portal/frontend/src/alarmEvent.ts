import type { Dict } from './api/client';

export function isAlarmEventId(id?: string | null): id is string {
  return !!id && /^web_[a-zA-Z0-9_-]+$/.test(id);
}

export function alarmEventUrl(scope: string, id?: string) {
  const query = new URLSearchParams({ work_type: 'event', scope });
  if (id) query.set('alarm_event_id', id);
  return '/workbench-lite?' + query;
}

const syncLabels: Record<string, string> = {
  synced: '多维资料已同步', pending: '多维资料同步中', retry: '多维资料待重试', waiting: '资料待补充',
};
export function alarmSyncLabel(state?: string) {
  return state ? syncLabels[state] || '多维同步待核对' : '';
}

export function alarmDeliveryLabel(row: Dict) {
  return [row.alarm_trigger === 'manual' ? '告警手动首报' : '告警自动通报', row.auto_count != null ? row.auto_count + ' 次' : '',
    row.auto_delivery || '投递待核对', alarmSyncLabel(row.sync_state)].filter(Boolean).join(' · ');
}
