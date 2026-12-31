"""Read complete monthly snapshots for the assistant. No live refresh or business writes."""
import datetime as dt
import logging
import re
import sqlite3

from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_sources import record_codes
from .module_access import engineer_professions, professional_record_visible
from .identity_utils import maintenance_plan_period
from .workbench_calendar import FINISHED_SCHEDULE_STATUSES
from .zhihang_data_sources import _date, _drill_months
from .zhihang_data_sync import NS, TZ, WORKBENCH_DRILL_KEY

_MODULES = {'drill': 'drills', 'maintenance': 'maintenance', 'risk': 'risk_inspection', 'training':'daily'}
_DONE = FINISHED_SCHEDULE_STATUSES | {'已排查', '正常排查完成', '延期排查完成', '延迟排查完成', '维护完成'}
_OPEN = {'未开始', '延期未开始', '延迟未开始', '维护中', '实施中', '进行中', '待排查', '排查中',
         '未排查', '待开始', '已开始', '未完成', '逾期未完成', '逾期未排查', '待审核'}


def _counts(states, stamp, retained=False):
    return {'total': len(states), 'done': states.count(True), 'unknown': states.count(None),
            'as_of': stamp.astimezone(TZ).strftime('%Y-%m-%d %H:%M'), 'retained': retained}


def _state(value):
    label = str(value or '').strip().upper()
    if label in _DONE:
        return True
    return False if label in _OPEN else None


def _maintenance(store, month, scopes, allowed, professions):
    snapshot = store.get_source_table_scope_snapshot('maintenance', 'ALL')
    if not snapshot.get('exists'):
        return {'error': '维保计划尚未同步'}
    status = snapshot['meta'].get('source_status') or {}
    at = status.get('refreshed_at') or snapshot['updated_at']
    stamp = dt.datetime.fromtimestamp(at, TZ)
    # Plain month labels only identify dates inside the source's two-month window.
    current = stamp.date().replace(day=1)
    months = {d.strftime('%Y-%m') for d in (current, current - dt.timedelta(days=1))}
    if month not in months:
        return {'error': '维保快照未覆盖该月'}
    seen, states = set(), []
    for row in snapshot['records']:
        if row.get('work_type', 'maintenance') != 'maintenance' or not professional_record_visible(professions, row):
            continue
        places = record_codes(row)
        if not places.intersection(scopes) or places - allowed:
            continue
        fields = row.get('display_fields') or {}
        label, period = maintenance_plan_period(row)
        if label != f'{int(month[5:])}月' or period and period != month:
            continue
        rid = row.get('record_id')
        if not rid or rid in seen:
            continue
        seen.add(rid)
        state = fields.get('维护实施状态')
        if state not in ('已取消', '已作废', '取消', '作废', '终止'):
            states.append(_state(state))
    latest = store.source_snapshot_stats().get('last_failed') or {}
    return _counts(states, stamp, status.get('status') in ('failed', 'retained')
                   or latest.get('source_key') == 'maintenance' and latest.get('updated_at', 0) > at)


def _zhihang(store, runs, kind, month, scopes, professions):
    buildings = scopes.intersection('ABCDE')
    if not buildings:
        return {'error': '智航仅覆盖 A–E 楼'}
    labels = {b + '楼' for b in buildings}
    retained = False
    for reference, run in runs:
        if run.get('kind') != kind:
            continue
        window = _drill_months(reference) if kind == 'drill' else (reference,)
        if month not in {date.strftime('%Y-%m') for date in window}:
            continue
        if run.get('status') != 'success':
            retained |= run.get('status') == 'failed'
            continue
        prefix = WORKBENCH_DRILL_KEY if kind == 'drill' else 'rows:'
        rows = store.get_document(NS, prefix + run['id'])
        if not rows:
            retained = True
            continue
        states, assignments = [], set()
        partial = False
        for row in rows.values():
            if kind == 'risk':
                if row.get('楼栋') in labels and professional_record_visible(professions, row):
                    states.append(_state(row.get('排查状态')))
                continue
            if not row['active'] or row['period'] != [int(month[:4]), int(month[5:])]:
                continue
            if not professional_record_visible(professions, {'专业': row.get('specialty')}):
                continue
            for code in buildings.intersection(row['scopes']):
                groups = {key for key in row['assigned'] if key.startswith(code + ':')}
                if not groups or not row['id']:
                    partial = True
                    continue
                for group in groups:
                    key = row['id'], group
                    if key not in assignments:
                        states.append(group in row['completed'])
                        assignments.add(key)
        return {**_counts(states, reference, retained), 'partial': partial}
    return {'error': '该月暂无已核验的智航同步数据'}



def _training(store, month, scopes, allowed, professions):
    """Only explicit training tasks count. A quiz, meeting or attendance is not completion."""
    from .portal_service import DAILY_WORK_REPORT_NAMESPACE
    latest = {}
    stamp = None
    for doc in store.list_documents(DAILY_WORK_REPORT_NAMESPACE, key_prefix=month+'-'):
        payload = doc['payload']
        for code in scopes:
            report = (payload.get('reports') or {}).get(code) or {}
            if report.get('scope') != code:
                continue
            at = _date(report.get('generated_at') or payload.get('generated_at'))
            if not at:
                continue
            for task in report.get('tasks') or ():
                if task.get('category') != 'training' or not task.get('task_id'):
                    continue
                places = set(task.get('building_codes') or [code])
                if code not in places or places - allowed or not professional_record_visible(professions, {'专业':task.get('specialty')}):
                    continue
                day = task.get('sort_date') or doc['key']
                if str(day)[:7] != month:
                    continue
                identity = (code, task['task_id'])
                if identity in latest and latest[identity][0] >= at:
                    continue
                state = task.get('status')
                if state in ('已取消','取消','作废','已作废','终止'):
                    latest[identity] = (at, 'cancelled')
                else:
                    latest[identity] = (at, _state(state) if state else
                        {'completed':True,'ongoing':False}.get(task.get('status_tone')))
                stamp = max(stamp or at, at)
    if not stamp:
        return {'error':'每日工作汇总中没有可核实的培训计划，学练答题不计作培训完成'}
    return {**_counts([v for _,v in latest.values() if v != 'cancelled'], stamp),
            'partial':True,'coverage':'只统计每日工作汇总中已记录的培训任务，未核实整月计划'}


def monthly_progress(runtime, actor, payload):
    month, metrics = payload.get('month'), payload.get('metrics')
    if (not isinstance(month, str) or not re.fullmatch(r'20\d\d-(?:0[1-9]|1[0-2])', month)
            or not isinstance(metrics, list) or not 1 <= len(metrics) <= len(_MODULES)
            or any(not isinstance(key, str) or key not in _MODULES for key in metrics)
            or len(set(metrics)) != len(metrics)):
        raise AssistantError('月度指标查询参数无效。', 400)
    allowed, scopes = set(actor['scopes']), set(payload['scopes'])
    if not scopes or scopes - allowed:
        raise AssistantError('当前账号无权查询所选楼栋。', 403)
    professions = None
    if not actor.get('_shared_business_queries'):
        professions = engineer_professions(runtime.auth_manager.account_profile(actor['id']))
    store = runtime.state_store
    results, runs = {}, None
    with store.keep_wal_open():
        for kind in metrics:
            if _MODULES[kind] not in actor.get('modules', ()):
                results[kind] = {'error': '未获得该模块的查询权限'}
                continue
            try:
                if kind == 'maintenance':
                    results[kind] = _maintenance(store, month, scopes, allowed, professions)
                elif kind == 'training':
                    results[kind] = _training(store, month, scopes, allowed, professions)
                else:
                    if runs is None:
                        runs = []
                        for doc in store.list_documents(NS, key_prefix='run:'):
                            run = doc['payload']
                            if run.get('mode') == 'preview' or run.get('kind') not in ('drill', 'risk'):
                                continue
                            reference = _date(run.get('reference_at') or run.get('created_at'))
                            if reference and run.get('id'):
                                runs.append((reference, run))
                        runs.sort(key=lambda pair: (pair[0], pair[1].get('finished_at') or ''), reverse=True)
                    results[kind] = _zhihang(store, runs, kind, month, scopes, professions)
            except (AttributeError, KeyError, TypeError, ValueError, OverflowError, OSError, sqlite3.Error) as exc:
                logging.warning("月度进度读取失败 metric=%s error=%s", kind, type(exc).__name__)
                results[kind] = {'error': '数据不完整，暂时无法核实'}
    return results
