"""Read-only checks on the authorized live row set. Local copies are never extra business rows."""
from collections import Counter, defaultdict
from datetime import datetime
import json
import re
import sqlite3

from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_people_stats import building_codes
from openclaw_service.assistant.lighthouse_sources import SCOPES
from .assistant_evidence import clean, compact, ding_evidence, format_cell, keywords
from .assistant_monthly_tables import TZ, text
from .assistant_operations import BUSINESS, local_db
from .assistant_relations import authorized, relation_query, BUSINESS_KEYS, INCOMING, RECORD_REFS
from .assistant_shared_read import original_actor

# Local snapshot key, status, occurrence time, notice title, DingTalk work type.
MIRRORS = {
    'rounds': ('notice_target.polling', '轮巡状态', '实际开始时间', '标题（名称）', 'polling'),
    'adjust': ('notice_target.adjust', '调整状态', '实际开始时间', '名称', 'adjust'),
    'power_notice': ('notice_target.power', '上电状态', '实际开始时间', '名称', 'power'),
    'repair_notice': ('repair_notices', '检修状态', '实际开始时间', '名称（标题）', 'repair'),
    'maintenance_notice': ('notice_target.maintenance', '维保状态', '实际开始时间', '名称', 'maintenance'),
    'change_notice': ('notice_target.change', '变更状态', '变更开始时间', '名称', 'change'),
    'event': ('repair_events', '事件状态', '事件发生时间', '事件简述', 'event'),
    'maintenance': ('maintenance', '维护实施状态', '计划开始维护时间', '维护总项', ''),
    'change': ('change', '变更进度', '计划开始日期（阿里）', '变更简述', ''),
    'repair': ('repair_projects', '当前维修进度', '故障发生时间', '维修名称', ''),
    'follow': ('repair_followups', '维修进度', '创建时间', '维修进展描述', ''),
}
LABELS = {'same':'一致', 'different':'不一致', 'unknown':'待核实', 'absent':'本地未找到'}


def overlap(current, snapshots, fields):
    versions = defaultdict(set)
    for rid, row in snapshots:
        if rid in current:
            versions[rid].add(tuple((row.get(k) or '').strip() for k in fields))
    result = {key: set() for key in LABELS}
    for rid, row in current.items():
        if not versions[rid]:
            state = 'absent'
        elif len(versions[rid]) != 1:
            state = 'unknown'
        else:
            pairs = [((row.get(k) or '').strip(), v) for k, v in zip(fields, next(iter(versions[rid])))]
            if any(a and b and a != b for a, b in pairs):
                state = 'different'
            elif not pairs or any(not a or not b for a, b in pairs):
                state = 'unknown'
            else:
                state = 'same'
        result[state].add(rid)
    return result


def _snapshots(store, item, base, kind, fields, ids, actor):
    source = MIRRORS[kind][0]
    if kind in ('maintenance', 'change'):
        sql = """SELECT r.source_record_id, r.payload_json, m.updated_at
                 FROM source_table_snapshot_records r JOIN source_table_snapshot_manifest m
                 ON m.snapshot_id=r.snapshot_id WHERE m.status='active' AND r.work_type=?"""
    else:
        sql = 'SELECT record_id,payload_json,updated_at FROM repair_snapshot_records WHERE source_key=?'
    values, latest, outside = [], 0, 0
    with local_db(store) as db:
        for rid, raw, updated in db.execute(sql, (source,)):
            payload = json.loads(raw)
            if (payload.get('source_table_id') != item['table_id'] or
                    payload.get('source_app_token') != base or payload.get('record_id') != rid):
                outside += 1
                continue
            if rid not in ids:
                continue
            row = dict(payload.get('raw_fields') or {})
            # Select fields may store an option ID in the snapshot and a label in search.
            for key,label in (payload.get('display_fields') or {}).items():
                if key not in row or re.fullmatch(r'opt[A-Za-z0-9]+(?:,opt[A-Za-z0-9]+)*',text(row[key])):
                    row[key]=label
            for key in fields:
                if re.fullmatch(r'opt[A-Za-z0-9]+(?:,opt[A-Za-z0-9]+)*',text(row.get(key))):
                    row[key]=''
            if set(actor['scopes']) != SCOPES:
                from .assistant_evidence import FLOORS
                buildings = set().union(*(building_codes(text(row.get(k))) for k in FLOORS))
                if not buildings or not buildings <= set(actor['scopes']):
                    continue
            latest = max(latest, float(updated or 0))
            values.append((rid, {k: format_cell(k, row.get(k)) for k in fields}))
    return values, latest, outside


def _archive(store, actor, rows, meta, month):
    _, _, date, title, work = meta
    candidates = Counter()
    terms = set()
    for row in rows:
        f = row['fields']
        day = format_cell(date, f.get(date))[:10]
        name = clean(f.get(title), 85)
        if name and day.startswith(month+'-') and len(name) < 85:
            candidates[day[5:], compact(name)] += 1
            terms.update(keywords(name))
    if not terms:
        return [f'钉钉补查范围为 {month}，当前记录在该月缺少可核验的标题或日期。']
    hits, notes = ding_evidence(store, actor, month, terms, set(actor['scopes']), work=work, candidates=candidates)
    matches = Counter((stamp[:5], compact(name)) for stamp, name, *_ in hits if len(name)<85)
    count = sum(n for k,n in matches.items() if candidates.get(k)==1)
    subjects = sum(1 for k in matches if candidates.get(k)==1)
    if hits or not notes or all('仅覆盖' in note for note in notes):
        notes.insert(0, f'钉钉归档 {month} · 同类、同日、同标题候选 {count} 条消息，涉及 {subjects} 项。仅作线索，不据此判定完工。')
    return notes


def _supplement(tables, actor, item, ids, target, kind, refresh):
    if not ids:
        return []
    if not authorized(actor):
        return ['本轮楼栋范围或原账号权限不支持跨表展开。'] if target else []
    if len(ids)>5000:
        return ['关联核对超过 5,000 条，请先按月份或楼栋缩小范围。']
    tid = item['table_id']
    explicit = bool(target)
    if not target:
        other = {'repair_notice':'repair', 'repair':'follow', 'follow':'repair'}
        if kind in other:
            target = BUSINESS[other[kind]][0]
        else:
            # Prefer a registered direct relation. A number comparison must never expand a filtered set.
            _, columns = tables.schema(item)
            from .assistant_evidence import allowed_field
            visible = {v['table_id'] for v in tables.directory_rows()}
            target = next((c['related_table'] for c in columns if c['type'] in (18,21)
                           and c.get('related_table') in visible - {tid} and allowed_field(c['name'])), None)
            if not target:
                pairs = [(a,b) for a,_,b,_ in BUSINESS_KEYS] + [(a,b) for a,_,b in RECORD_REFS] + list(INCOMING)
                peers = [b if tid == a else a for a,b in pairs if tid in (a,b)]
                target = next((d for d in peers if d in visible),None)
    if not target:
        return []
    result = relation_query(tables, actor, dict(table_id=tid,target=target,refs=list(ids),refresh=refresh))
    if not result['lines']:
        return ['指定两表没有可证实的直接记录关联。'] if explicit else []
    return ['补查关联记录'] + result['lines']


def alternate_numbers(tables, actor, item, filters):
    """A missing exact business number can be searched in another authorized register.
    Never substitute a different register's population, or drop a user's extra filters.
    """
    if not authorized(actor) or len(filters) != 1 or filters[0][1] != 'is':
        return []
    key, _, value = filters[0]
    if not isinstance(value,str) or not value.strip() or len(value)>120:
        return []
    from .assistant_operations import indexed_rows
    from .assistant_evidence import PRIVATE, allowed_field
    notes=[]
    for a,k,b,f in BUSINESS_KEYS:
        if (item['table_id'],key)==(b,f):
            a,k,b,f=b,f,a,k
        if (item['table_id'],key)!=(a,k):
            continue
        try:
            other=tables.table(b)
            if PRIVATE.search(other['name']+other['category']) or not allowed_field(f):
                continue
            records,_=indexed_rows(tables,actor,other,[f],[[f,'is',value]],refresh=True)
            count=sum(text(r['fields'].get(f)).strip()==value.strip() for r in records)
            notes.append(f"补查{other['name']} · 同一{f}命中 {count} 条，未替代原表统计。")
        except (AssistantError,KeyError,TypeError,TimeoutError,OSError):
            continue
        if len(notes)>=2:
            break
    return notes


def crosscheck(tables, store, actor, item, rows, available, options, *, refresh=False, series=None):
    """Rows are already filtered by the current directory, view, scopes and field grants."""
    if (not isinstance(options,dict) or set(options)-{'month','date','focus','target','ding','compare','periods','period_only'}
            or any(not isinstance(options.get(k,''),str) for k in ('month','date','focus','target'))):
        raise AssistantError('核对条件无效。', 400)
    kind = next((k for k,(tid,_) in BUSINESS.items() if tid == item['table_id']), '')
    meta = MIRRORS.get(kind)
    fields = options.get('compare') or ([meta[1]] if meta and meta[1] in available else [])
    if not isinstance(fields,list) or len(fields)>4 or any(k not in available for k in fields):
        raise AssistantError('所选核对字段无效或不可访问。', 403)
    month = options.get('month') or ''
    date = options.get('date') or (meta[2] if meta else '')
    window = options.get('periods')
    if window is not None:
        from openclaw_service.assistant.lighthouse_periods import describe, required_months, windows
        windows(window)
        if month or date not in available or series is None:
            raise AssistantError('需要明确统计日期字段。',409)
        current_months=set(window['months'])
        all_months=set(required_months(window))
    focus = options.get('focus') or ''
    if focus and focus not in LABELS:
        raise AssistantError('核对分组无效。', 400)
    if month and (not re.fullmatch(r'20\d{2}-(0[1-9]|1[0-2])',month) or date not in available):
        raise AssistantError('需要明确查询月份和时间字段。',409)
    columns = fields + ([date] if month or window else [])
    if meta and meta[4]:
        columns += [k for k in (meta[2],meta[3]) if k in available]
    if rows is None:
        return columns
    notes = []
    if window:
        dated=[(r,format_cell(date,r['fields'].get(date))[:7]) for r in rows]
        rows=[r for r,m in dated if m in current_months]
        series.extend(r for r,m in dated if m in all_months)
        missing=sum(not re.fullmatch(r'\d{4}-(?:0[1-9]|1[0-2])',m) for _,m in dated)
        notes.append(f'按{date}统计 {describe(window["months"])}。'+
                     (f'筛选范围内另有 {missing} 条日期无法归月。' if missing else ''))
        if options.get('period_only') and not focus and not options.get('target'):
            return rows, notes
    if month:
        dates = [(r,format_cell(date,r['fields'].get(date))) for r in rows]
        rows = [r for r,d in dates if d.startswith(month+'-')]
        missing = sum(not re.match(r'^20\d\d-\d\d-\d\d',d) for _,d in dates)
        notes.append(f'按{date}统计 {month}。'+(f'另有 {missing} 条日期无法归月。' if missing else ''))
    if not rows and not (window and focus and series):
        return rows, notes + ['当前筛选未命中可核验的记录，不能据此推断未办理。']
    ids = {r['record_id'] for r in rows}
    groups = None
    personal = original_actor(actor)
    if meta and fields and (personal.get('is_admin') or 'links' in personal.get('modules',()) and
            ('ALL' in personal.get('scopes',()) or set(actor['scopes']) <= set(personal.get('scopes',())))):
        try:
            subset = series if window and focus else rows
            snapshots, latest, outside = _snapshots(store,item,tables.base(item),kind,fields,
                {r['record_id'] for r in subset},actor)
            current = {r['record_id']:{k:format_cell(k,r['fields'].get(k)) for k in fields} for r in subset}
            if outside:
                notes.append('已排除来源表或记录标识不一致的本地副本。')
            if snapshots or not outside:
                groups = overlap(current,snapshots,fields)
                if window and focus:
                    series[:]=[r for r in series if r['record_id'] in groups[focus]]
                    groups={k:values & ids for k,values in groups.items()}
                observed = datetime.fromtimestamp(latest,TZ).strftime('%Y-%m-%d') if latest else ''
                label = '本地快照'+('（所匹配记录最晚更新于'+observed+'）' if observed else '')
                notes.append(label+' · '+'、'.join(fields)+'　'+'，'.join(
                    LABELS[k]+' '+str(len(v)) for k,v in groups.items())+'。')
                if groups['absent'] or groups['different']:
                    notes.append('快照可能滞后，未将差异计为漏办或重复计入总数。')
        except (ValueError, KeyError, TypeError, OverflowError, OSError, sqlite3.Error, AttributeError):
            notes.append('本地快照暂无法完整读取。')
    if focus:
        if groups is None:
            raise AssistantError('缺少可核实的本地快照，无法选出该分组。',409)
        rows = [r for r in rows if r['record_id'] in groups[focus]]
        notes.insert(0,'仅统计“'+LABELS[focus]+'”分组，快照核对数量按筛选前的来源记录列示。')
    if groups is None:
        notes.append('未取得同源且已授权的本地快照，未判断两端一致。')
    gap = groups is None or len(groups['same']) < len(ids)
    remaining = {r['record_id'] for r in rows}
    if options.get('target') or gap:
        try:
            notes.extend(_supplement(tables,actor,item,remaining,options.get('target'),kind,refresh))
        except (AssistantError,ValueError,KeyError,TimeoutError,OSError):
            notes.append('相关表暂不可核验，未推断关联结果。')
    if meta and meta[4] and rows and (options.get('ding') or gap):
        archive_months = (window['months'] if window else [month or datetime.now(TZ).strftime('%Y-%m')])
        for archive_month in archive_months:
            try:
                for note in _archive(store,actor,rows,meta,archive_month):
                    if note not in notes:
                        notes.append(note)
            except (sqlite3.Error,ValueError,TypeError,KeyError,OSError,AttributeError):
                notes.append(archive_month+' 钉钉归档未能核实。')
    return rows, notes
