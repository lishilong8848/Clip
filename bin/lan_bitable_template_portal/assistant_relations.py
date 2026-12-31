"""Read-only Bitable links. Hints select schemas, never grant access or supply row IDs."""
import re
import time
from urllib.parse import parse_qs, urlsplit

from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_sources import SCOPES
from .assistant_evidence import PRIVATE, allowed_field
from .assistant_monthly_tables import text
from .assistant_shared_read import original_actor

RECORD = re.compile(r'rec[A-Za-z0-9]+')
LINK_TYPES = (18, 21)

# Only schema discovery hints. Always resolve both IDs via the current authorized directory.
INCOMING = (
    ('tblBvg6wCYSX3hcg', 'tblZZHIJCY3f551K'),
    ('tblschT48zXwigUG', 'tblkJByibuNWWGJh'),
    ('tblschT48zXwigUG', 'tblSA9euoote8aCA'),
    ('tblschT48zXwigUG', 'tblJTRguSUij2RUM'),
    ('tblkJByibuNWWGJh', 'tblschT48zXwigUG'),
    ('tblkJByibuNWWGJh', 'tblJTRguSUij2RUM'),
    ('tblkJByibuNWWGJh', 'tblcws1gwaFQnU6H'),
    ('tblJTRguSUij2RUM', 'tblschT48zXwigUG'),
    ('tblJTRguSUij2RUM', 'tblrHaapNI5Awp0t'),
    ('tblJTRguSUij2RUM', 'tblkJByibuNWWGJh'),
    ('tblJTRguSUij2RUM', 'tblG4UpMdgYHykUY'),
    ('tblYodlEKeWzqogu', 'tblj9XJLq5QzTAqX'),
    ('tblNY9N4UduGh9Db', 'tblZZHIJCY3f551K'),
    ('tblNY9N4UduGh9Db', 'tbl2cJuTBqRdIm8Z'),
    ('tblNY9N4UduGh9Db', 'tble2rRfETxwZFiA'),
    ('tblp3zGZHMEDsirH', 'tblBvg6wCYSX3hcg'),
    ('tble2rRfETxwZFiA', 'tblBvg6wCYSX3hcg'),
    ('tble2rRfETxwZFiA', 'tblNY9N4UduGh9Db'),
    ('tbl2cJuTBqRdIm8Z', 'tblBvg6wCYSX3hcg'),
    ('tbl2cJuTBqRdIm8Z', 'tblNY9N4UduGh9Db'),
    ('tblZZHIJCY3f551K', 'tblBvg6wCYSX3hcg'),
    ('tblZZHIJCY3f551K', 'tblNY9N4UduGh9Db'),
    ('tblSA9euoote8aCA', 'tblschT48zXwigUG'),
    ('tblrHaapNI5Awp0t', 'tblJTRguSUij2RUM'),
    ('tblrHaapNI5Awp0t', 'tblLO1LEnWN5AhjC'),
    ('tblLO1LEnWN5AhjC', 'tblrHaapNI5Awp0t'),
    ('tblG4UpMdgYHykUY', 'tblJTRguSUij2RUM'),
    ('tblBrALE11XCicNN', 'tblqhZOtdlkgP62m'),
    ('tblqhZOtdlkgP62m', 'tblBrALE11XCicNN'),
    ('tblBV1YfQouZHNc6', 'tblNpw5kmWkHnpmc'),
    ('tblBV1YfQouZHNc6', 'tblueinSHA6IdSG9'),
    ('tblBV1YfQouZHNc6', 'tbliLdpas4mQ6Cq5'),
    ('tblBV1YfQouZHNc6', 'tblpqwu1kQ0bmi0i'),
    ('tblBV1YfQouZHNc6', 'tblPGbazZiD8vxcd'),
    ('tblBV1YfQouZHNc6', 'tblzKmM9oQrtJwIw'),
    ('tblBDXe7LWFupiLC', 'tblYFHtEWe4E4Qjw'),
    ('tblYFHtEWe4E4Qjw', 'tblBDXe7LWFupiLC'),
)
RECORD_REFS = (
    ('tblschT48zXwigUG', '关联台账记录ID', 'tblPIgIZ5fyEeQnY'),
    ('tblkJByibuNWWGJh', '维修汇总记录ID-L', 'tblschT48zXwigUG'),
    ('tblpaHktT0mn0hwg', '维修汇总记录ID-L', 'tblschT48zXwigUG'),
    ('tblSA9euoote8aCA', '维修汇总记录ID-L', 'tblschT48zXwigUG'),
    ('tblik9rkLdyVqduz', '关联台账记录ID', 'tblPIgIZ5fyEeQnY'),
    ('tbl8gyVqSD0WLd8F', '原记录ID', 'tbl7OjLR9A7aeBFR'),
)
# Strong business-number matches are comparisons, not record-level foreign keys.
BUSINESS_KEYS = (
    ('tblqMJvYW5dxFFfU', '工单号', 'tbl2cJuTBqRdIm8Z', '工单号'),
    ('tblqMJvYW5dxFFfU', '工单号', 'tblWQRQKaiaZFZpW', '工单号'),
    ('tbl2cJuTBqRdIm8Z', '工单号', 'tblWQRQKaiaZFZpW', '工单号'),
    ('tblschT48zXwigUG', '维修单号', 'tblik9rkLdyVqduz', '维修单号'),
    ('tblj9XJLq5QzTAqX', '事件编号', 'tblI7YJqoNMxtm1K', '事件编号'),
    ('tblj9XJLq5QzTAqX', '事件编号', 'tblCbenQ2nUkUOAm', '事件编号'),
    ('tblI7YJqoNMxtm1K', '事件编号', 'tblCbenQ2nUkUOAm', '事件编号'),
    ('tblDM3ZpHHC3wqVq', '事件编号', 'tblU02Tt1SbUSu1o', '事件编号'),
    ('tblYodlEKeWzqogu', '变更编码', 'tble2rRfETxwZFiA', '变更编码'),
    ('tblzsRO2fe5RiOzL', '演练编码', 'tbla7cFQdzLJ2NLU', '演练编码'),
    ('tblPIgIZ5fyEeQnY', '设备编号', 'tbldSamGnjnLY9Wp', '设备编号'),
    ('tbl1nb4VWXXjcJrJ', '维护编号（用）', 'tblzk7WrXxNWQy6V', '维护编号'),
    ('tblrUkDdB4ooqMbV', '维护编号（用）', 'tblzk7WrXxNWQy6V', '维护编号'),
)


def link_ids(value, target):
    """Accept both records/search and single-record projections. Reject foreign IDs."""
    if value is None or value == {}:
        return set(), True
    entries = [value] if isinstance(value, dict) else value
    if not isinstance(entries, list):
        return set(), False
    ids = set()
    for entry in entries:
        if isinstance(entry, str):
            values = [entry]
        elif isinstance(entry, dict) and entry.get('table_id', target) == target:
            if 'link_record_ids' in entry:
                values = entry['link_record_ids']
            elif 'record_ids' in entry:
                values = entry['record_ids']
            elif 'record_id' in entry:
                values = [entry['record_id']]
            else:
                return set(), False
        else:
            return set(), False
        if not isinstance(values, list):
            return set(), False
        for rid in values:
            # Search returns empty placeholders even beside real links in an old relation.
            if rid == '' and isinstance(entry, dict) and 'link_record_ids' in entry:
                continue
            if isinstance(rid, dict) and rid.get('table_id', target) == target:
                rid = rid.get('record_id')
            if not isinstance(rid, str) or not RECORD.fullmatch(rid):
                return set(), False
            ids.add(rid)
    return ids, True


def authorized(actor):
    personal = original_actor(actor)
    scopes = set(personal.get('scopes', ()))
    return (actor.get('is_admin') and set(actor.get('scopes', ())) == set(SCOPES)
            and (personal.get('is_admin') or 'links' in personal.get('modules', ())
                 and ('ALL' in scopes or SCOPES <= scopes)))


def _visible(tables, tid):
    row = tables.table(tid)
    if PRIVATE.search(row['name'] + row['category']):
        raise AssistantError('请通过原业务入口查阅此表。', 403)
    return row


def _schema(tables, item):
    base, fields = tables.schema(item, ttl=60)
    return base, {col['name']: col for col in fields if allowed_field(col['name'])}


def _edges(item, schema, other, other_base):
    """Read current schema, never equate identical table names or infer a link from a label."""
    base, columns = schema
    if base == other_base:
        for key, col in columns.items():
            if col['type'] in LINK_TYPES and col.get('related_table') == other['table_id']:
                yield key, '原生关联'
    for src, field, dst in RECORD_REFS:
        if (src == item['table_id'] and dst == other['table_id']
                and columns.get(field, {}).get('type') == 1):
            yield field, '记录引用'


def _index(tables, item, schema, edges):
    """In-memory only. Keep the registered view, validate every page before joining."""
    base, columns = schema
    keys = list(dict.fromkeys(k for k, _ in edges))
    if not keys:
        # Feishu returns all fields for an empty selection. Read one non-sensitive column.
        keys = [k for t in (1001, 1002, 1005, 2, 5, 7, 3, 4, 1, 20, 19)
                for k, col in columns.items() if col['type'] == t][:1]
    if not keys:
        raise AssistantError('此表缺少可安全核对的字段。', 403)
    body = {'field_names': keys, 'automatic_fields': False}
    view = parse_qs(urlsplit(item['url']).query).get('view', [''])[0]
    if view:
        body['view_id'] = view
    path = f"bitable/v1/apps/{base}/tables/{item['table_id']}/records/search"
    params = {'page_size': 500}
    rows, seen, totals = {}, set(), set()
    deadline = time.monotonic() + 135
    for _ in range(100):
        page = tables.request('POST', path, params=dict(params), body=body)
        tables.valid_page(page)
        if type(page.get('total')) is int:
            totals.add(page['total'])
        for row in page['items']:
            rid = row.get('record_id')
            if not isinstance(rid, str) or not RECORD.fullmatch(rid) or rid in rows:
                raise AssistantError('分页中出现异常或重复记录，未计算关联。', 409)
            links = {}
            for key, kind in edges:
                raw = (row.get('fields') or {}).get(key)
                if kind == '原生关联':
                    values, valid = link_ids(raw, columns[key]['related_table'])
                else:
                    ref = text(raw).strip()
                    values = {v.strip() for v in ref.split(',')} if ref else set()
                    valid = all(RECORD.fullmatch(v) for v in values)
                if not valid:
                    raise AssistantError('关联值无法核验，未推断关联数量。', 409)
                links[key] = values
            rows[rid] = links
        if not page['has_more']:
            if not totals or totals == {len(rows)}:
                return rows
            break
        cursor = page['page_token']
        if cursor in seen or time.monotonic() >= deadline:
            break
        seen.add(cursor)
        params['page_token'] = cursor
    raise AssistantError('关联分页不完整或记录发生变化，未使用部分数据计算。', 409)


def _matches(origin, other, fields):
    pairs, absent = set(), set()
    for rid, links in origin.items():
        for name, _ in fields:
            for dest in links[name]:
                if dest in other:
                    pairs.add((rid, dest))
                else:
                    absent.add(dest)
    return pairs, absent


def _describe(tables, source, schema):
    tid = source['table_id']
    candidates = {v.get('related_table') for v in schema[1].values() if v['type'] in LINK_TYPES}
    candidates.update(s for s, d in INCOMING if d == tid)
    candidates.update(b if a == tid else a for a, _, b in RECORD_REFS if tid in (a, b))
    comparisons = []
    for a, k, b, f in BUSINESS_KEYS:
        if tid in (a, b):
            try:
                peer = _visible(tables, b if a == tid else a)
                if (k if a == tid else f) in schema[1]:
                    comparisons.append('可按' + (k if a == tid else f) + '比对　' + peer['name'])
            except AssistantError:
                continue
    lines = [source['name'] + ' · 已登记的关联字段']
    names = [source['name']]
    skipped = False
    for other_id in sorted(filter(None, candidates)):
        try:
            other = _visible(tables, other_id)
            other_schema = schema if other_id == tid else _schema(tables, other)
            direct = list(_edges(source, schema, other, other_schema[0]))
            reverse = [] if tid == other_id else list(_edges(other, other_schema, source, schema[0]))
            if not direct and not reverse:
                continue
            name = other['name'] if tid != other_id else '本表'
            direction = '双向' if direct and reverse else '指向' if direct else '反向'
            lines.append(direction + '　' + name + ' · ' + '、'.join(k for k, _ in direct or reverse))
            names.append(other['name'])
        except AssistantError:
            skipped = True
    if len(lines) == 1:
        lines.append('未找到可核验的直接关联。业务编号需另行比对。')
    lines.extend(comparisons)
    if skipped:
        lines.append('未登记、受限或暂不可见的关联未展示。')
    return dict(lines=lines, sources=list(dict.fromkeys(names)))


def relation_query(tables, actor, query):
    """Only match exact current record IDs. No raw references or out-of-view data in output."""
    if not authorized(actor):
        raise AssistantError('核对关联记录需要原账号有全域多维表读取权限。', 403)
    source = _visible(tables, query.get('table_id'))
    schema = _schema(tables, source)
    if not query.get('target'):
        return _describe(tables, source, schema)
    target = _visible(tables, query['target'])
    same = target['table_id'] == source['table_id']
    second = schema if same else _schema(tables, target)
    forward = list(_edges(source, schema, target, second[0]))
    back = [] if same else list(_edges(target, second, source, schema[0]))
    if not forward and not back:
        for a, k, b, f in BUSINESS_KEYS:
            if {a, b} == {source['table_id'], target['table_id']}:
                from .assistant_operations import compare_sources
                columns = (k, f) if a == source['table_id'] else (f, k)
                matched = compare_sources(tables, actor, {'keys': [
                    dict(table_id=item['table_id'], key=key) for item, key in zip((source,target),columns)
                ]},source_refs=set(query['refs']) if query.get('refs') else None,refresh=query.get('refresh') is True)
                matched['lines'].insert(0, '按业务编号核对，未按名称推断关联。')
                return matched
        return {'lines': [], 'sources': []}
    if same:
        rows = other = _index(tables, source, schema, forward)
    else:
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(_index, tables, source, schema, forward)
            second_read = pool.submit(_index, tables, target, second, back)
            rows, other = first.result(), second_read.result()
    refs = set(query.get('refs') or [])
    if refs and not refs <= rows.keys():
        raise AssistantError('上轮记录已变化或不在当前视图，未沿用旧结果。', 409)
    selected = {r: rows[r] for r in refs} if refs else rows
    left, missing = _matches(selected, other, forward)
    right, reverse_missing = _matches(other, rows, back)
    reverse = {(b, a) for a, b in right if b in selected}
    if refs:
        reverse_missing = set()
    pairs = left | reverse
    count = len(refs or rows)
    matched = len({a for a, _ in pairs})
    linked = len({b for _, b in pairs})
    fields = '、'.join(name for name, _ in forward + back)
    name, name2 = source['name'], target['name']
    lines = [f'{name} → {name2} · {fields}',
             f'来源 {count} 条，已关联 {matched} 条，未找到可见关联 {count-matched} 条。',
             f'对应 {linked} 条不同目标记录，共 {len(pairs)} 对关联。']
    if forward and back and left != reverse:
        lines.append(f'两侧有 {len(left ^ reverse)} 对仅一侧可见，以上按两侧并集去重。')
    if missing or reverse_missing:
        lines.append('部分引用在目标范围内不可见，未计入关联，不能据此判定未办理。')
    return dict(lines=lines, sources=[name, name2])
