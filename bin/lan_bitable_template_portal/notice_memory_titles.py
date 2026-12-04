"""Frozen schema-43 title rules for local notice memory and legacy projections."""
import re
from unicodedata import normalize


# Migration results must not depend on a later version of the live title parser.
_SITE = 'EA118_C01机房'
_OLD_SITE = re.compile(
    r'^EA118\s*(?:[_\-－—]?\s*C01\s*)?[_\-－—]?\s*(?:机房|数据中心)'
    r'|^EA118[-－—]?(?=110(?:KV|站|楼)|[A-EH]{1,6}(?:楼|栋)|园区)', re.I)
_FLOORS = 'ABCDEH'
_STATION = r'110(?:KV阿里中天变|KV站|KV|站|楼|机房)?'
_JOIN = r'\s*(?:以及|[,，、/／+＋&＆和及与])\s*'
_RANGE = r'\s*[-－—~～至到→]\s*'
_TOKEN = rf'(?:[A-Z]+(?:(?:{_JOIN}|{_RANGE})[A-Z]+)*(?:楼|栋)|110(?:KV阿里中天变|KV站|KV|站|楼|机房)|园区)'
_TITLE_SCOPE = re.compile(rf'^[\s_:：\-－—]*({_TOKEN}(?:(?:{_JOIN}|{_RANGE}){_TOKEN})*)', re.I)
_OTHER_SITE = re.compile(r'^EA\d|^南通(?:基地|数据中心)?\s*[A-Z](?:楼|栋)', re.I)
_NAMES = ('memory_name', 'maintenance_total', 'converted_title')
_TYPES = {'maintenance', 'change', 'repair', 'polling', 'adjust', 'power'}
_NOTICE_TYPES = {'维保通告': 'maintenance', '变更通告': 'change', '设备变更': 'change',
                 '设备检修': 'repair', '设备轮巡': 'polling', '设备调整': 'adjust',
                 '上下电通告': 'power', '上电通告': 'power', '下电通告': 'power'}


def _scope(value):
    """Accept whole building labels only. Room/device numbers are not scope evidence."""
    if isinstance(value, (list, tuple)):
        parts = [_scope(part) for part in value]
        return frozenset().union(*parts) if parts and all(parts) else None
    if not isinstance(value, str):
        return None
    value = normalize('NFKC', value).strip().upper()
    if value in {'园区', 'CAMPUS'}:
        return frozenset({'CAMPUS'})
    result = set()
    for part in re.split(_JOIN, value):
        if re.fullmatch(_STATION, part):
            result.add('110')
            continue
        span = re.fullmatch(rf'([A-EH])(?:楼|栋)?{_RANGE}([A-EH])(?:楼|栋)?', part)
        if span:
            first, last = map(_FLOORS.index, span.groups())
            if first > last:
                return None
            result.update(_FLOORS[first:last + 1])
            continue
        floor = re.fullmatch(r'(?:南通)?([A-EH]+)(楼|栋|数据中心)?', part)
        if not floor:
            return None
        if len(floor[1]) > 1 and (not floor[2] or len(set(floor[1])) != len(floor[1])):
            return None
        result.update(floor[1])
    return frozenset(result)


def _title(value, scope):
    body = _OLD_SITE.sub('', value.lstrip(), count=1)
    if not body.strip() or _OTHER_SITE.match(body.lstrip()):
        return None
    stated = _TITLE_SCOPE.match(body)
    if stated:
        rest = body[stated.end():]
        if _scope(stated[1]) != scope or not rest.strip().strip('　:：-－—') or _TITLE_SCOPE.match(rest):
            return None
    if len(scope) == 1 and next(iter(scope)) in _FLOORS:
        return _SITE + next(iter(scope)) + '楼' + (body[stated.end():] if stated else body)
    return _SITE + body


def _consistent_scope(record, scope):
    for field in ('building', 'building_code', 'building_codes', 'buildings', 'scope'):
        value = record.get(field)
        if value not in (None, '', []) and _scope(value) != scope:
            return False
    return True


def _title_updates(payload, building):
    scope = _scope(building)
    if (not scope or not isinstance(payload, dict) or not isinstance(payload.get('items'), dict)
            or payload.get('work_type') == 'event' or payload.get('notice_type') == '事件通告'
            or not _consistent_scope(payload, scope)):
        return
    for key, item in payload['items'].items():
        if not isinstance(key, str) or not isinstance(item, dict) or not _consistent_scope(item, scope):
            continue
        physical = key.split('|cycle:', 1)[0]
        family, sep, name = physical.partition(':')
        family = family.lower() if sep else ''
        if family == 'change-from-maintenance':
            family = 'change'
        notice_type = item.get('notice_type')
        inferred = _NOTICE_TYPES.get(notice_type) if isinstance(notice_type, str) else None
        work = item.get('work_type') or (family if family in _TYPES else inferred or 'maintenance')
        if (family in {'event', '事件通告'} or not isinstance(work, str) or work not in _TYPES
                or family in _TYPES and family != work
                or notice_type and (not isinstance(notice_type, str) or _NOTICE_TYPES.get(notice_type) != work)):
            continue
        key_scope = _TITLE_SCOPE.match(_OLD_SITE.sub('', name if family in _TYPES else physical, count=1))
        if key_scope and _scope(key_scope[1]) != scope:
            continue
        updates = {}
        for field in _NAMES:
            value = item.get(field)
            if value is None or value == '' or isinstance(value, str) and not value.strip():
                continue
            title = _title(value, scope) if isinstance(value, str) else None
            if title is None:
                break
            if title != value:
                updates[field] = title
        else:
            if updates:
                yield key, updates


def normalize_notice_memory_titles(payload, building) -> bool:
    """Update title fields of recognizable entries in payload['items']; no I/O or rekeying."""
    changed = False
    for key, updates in _title_updates(payload, building):
        payload['items'][key].update(updates)
        changed = True
    return changed
