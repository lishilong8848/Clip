"""Recognize a planned start without creating a binding until the user confirms."""
import re
import unicodedata

from upload_event_module.core.notice_titles import split_notice_title, validated_notice_title

from .module_access import profession_codes, profession_visible
from .planned_notices import TYPES, _ready


# Only a standalone classification tag can be removed for an optional name suggestion.
# A business name such as “非计划停机预防检查” must keep its original meaning.
_UNPLANNED = r'(?:非计划(?:性|内)?|计划外|(?:并非|不属于|不是|不在)(?:本期)?计划(?:性|内|中)?|未(?:纳入|列入)(?:本期)?计划)'
_UNPLANNED_TAG = re.compile(r'(?:\(' + _UNPLANNED + r'\)|【' + _UNPLANNED + r'】|\[' + _UNPLANNED + r'\])')
_DIESEL_EMPTY_LOAD = re.compile(r'(?:(?P<count>\d+)台)?(?:柴发|柴油发电机组?)(?:月度|每月)?空载测试(?:变更)?')


def _title_key(value, buildings):
    title = unicodedata.normalize('NFKC', str(value or ''))
    try:
        title = validated_notice_title(title, buildings)
    except ValueError:
        return ''
    name, stated_buildings = split_notice_title(title)
    if set(stated_buildings).issubset(buildings):
        title = name
    title = re.sub(r'\s+', '', title.casefold())
    return re.sub(r'(?:通告|\(计划内\)|【计划内】|\[计划内\])+$', '', title)


def _without_unplanned_label(title):
    text = unicodedata.normalize('NFKC', str(title)).strip()
    # Preserve sentence negation and names such as “非计划停机演练”.
    for tag in _UNPLANNED_TAG.finditer(re.sub(r'\s+', '', text)):
        compact = re.sub(r'\s+', '', text)
        if not compact[:tag.start()].endswith(('不是', '并非', '不属于', '排除', '非')):
            return compact[:tag.start()] + compact[tag.end():]
    suffix = re.search(r'(?:\s+|(?<=通告))' + _UNPLANNED + r'$', text)
    if suffix and not text[:suffix.start()].rstrip().endswith(('不是', '并非', '不属于', '排除', '非')):
        return text[:suffix.start()]
    return None


def _compatible(service, item, buildings, specialty, cycle, direction):
    if set(item.get('building_codes') or []) != buildings:
        return False
    actual = profession_codes(item.get('specialty'))
    if specialty and actual and not specialty.intersection(actual):
        return False
    item_cycle = service._normalize_memory_cycle(item.get('maintenance_cycle'))
    if cycle and item_cycle and item_cycle != cycle:
        return False
    if direction:
        item_direction = item.get('notice_type')
        if item_direction not in ('上电通告', '下电通告'):
            title = str(item.get('title') or '')
            item_direction = next((d for d in ('上电通告', '下电通告') if d[:2] in title and '上下电' not in title), '')
        return item_direction == direction
    return True


def binding_match(service, payload, *, ongoing_items=(), professions=None, selected='', manual_search=None):
    from .portal_service import PortalError

    work = payload.get('work_type')
    scope = service._normalize_scope(payload.get('scope') or 'ALL')
    buildings = set(service._building_codes_from_request_payload(payload))
    if not buildings and scope not in ('ALL', 'CAMPUS'):
        buildings = {scope}
    title = payload.get('title') or payload.get('name') or ''
    ordered_buildings = sorted(buildings)
    key = _title_key(title, ordered_buildings)
    result = dict(required=False, items=[], recommended=None, reason='')
    if manual_search is not None and not buildings:
        raise PortalError('请先选择通告楼栋，再选择本期计划。')
    if work not in TYPES or not buildings or (not key and manual_search is None):
        return result
    specialty = profession_codes(payload.get('specialty'))
    cycle = service._normalize_memory_cycle(payload.get('maintenance_cycle'))
    # An unplanned classification has no interval to compare to a manually selected plan.
    unplanned_cycle = cycle == 'unplanned' or bool(re.fullmatch(_UNPLANNED, cycle))
    base_title = _without_unplanned_label(title)
    unplanned = base_title is not None or unplanned_cycle
    if unplanned_cycle:
        cycle = ''
    optional_key = _title_key(base_title, ordered_buildings) if base_title is not None else ''
    direction = payload.get('notice_type') if work == 'power' and payload.get('notice_type') in ('上电通告','下电通告') else ''
    month = service._current_month_label()
    result['month'] = month
    candidates = service.list_bindable_source_items(scope=scope, work_type=work, month=month,
        ongoing_items=list(ongoing_items), strict_month=True, limit=None, include_linked=True,
        include_unavailable=True, professions=professions)
    compatible = [row for row in candidates if _compatible(service, row, buildings, specialty, cycle, direction)]
    exact, aliases, suggestions, diesel_suggestions, selected_item = {}, {}, {}, {}, None
    diesel = _DIESEL_EMPTY_LOAD.fullmatch(optional_key or key) if work == 'change' else None
    for row in compatible:
        source = row['source_record_id']
        if source == selected:
            selected_item = row
        candidate_key = _title_key(row['title'], ordered_buildings)
        if key and candidate_key == key:
            exact[source] = row
        elif optional_key and candidate_key == optional_key:
            suggestions[source] = row
        elif diesel:
            candidate_diesel = _DIESEL_EMPTY_LOAD.fullmatch(candidate_key)
            if candidate_diesel and (not diesel['count'] or candidate_diesel['count'] == diesel['count']):
                diesel_suggestions[source] = row
    history = set()
    if key and not exact:
        # Current exact matches always take precedence over historical aliases.
        history = {row['source_record_id'] for row in service._state_store.historical_plan_bindings(work)
                   if _title_key(row['title'], ordered_buildings) == key
                   and profession_visible(professions, row.get('specialty'))
                   and _compatible(service, row, buildings, specialty, cycle, direction)}
        aliases = {row['source_record_id']: row for row in compatible if row['source_record_id'] in history}
    # Past bindings and title annotations alone do not establish a current plan.
    # An explicitly unplanned notice may start independently even with an identical current title.
    confirmed = {} if unplanned else exact or aliases
    matches = exact or aliases or suggestions or diesel_suggestions
    required = bool(confirmed)
    reason = ('已标明非计划，可独立办理，也可手动确认绑定本期计划。' if unplanned else
              '名称匹配本期计划，请确认绑定。' if exact else
              '历史绑定的源记录已在本期计划中核实，请确认绑定。' if aliases else
              '找到名称相近的本期柴发空载测试变更，请核对设备和数量后手动确认。' if diesel_suggestions and not suggestions else
              '仅供参考，可确认绑定或作为独立通告。' if matches else
              '历史通告曾绑定计划，本期没有确切匹配，可独立办理或手动选计划。' if history else
              '本期没有确切匹配，可独立办理或手动选计划。')
    try:
        _ready(service, scope, (work,))
    except PortalError:
        if required or selected or manual_search is not None:
            raise
        return {**result, 'reason':'本期计划尚未读取完整，建议先刷新计划再核对。'}
    if not matches and not selected and manual_search is None:
        return {**result, 'reason': reason}
    search_rows = compatible if manual_search is not None else []
    if required:
        search_rows = [row for row in search_rows if row['source_record_id'] in confirmed]
    linked = service._state_store.notice_sources_with_targets(
        work, list(matches) + [row['source_record_id'] for row in search_rows] + ([selected] if selected else []))
    eligible = [row for source,row in matches.items() if source not in linked and not row.get('requires_verification')]
    if required and not eligible:
        reason = '匹配的本期计划已绑定、已办理或待核验，请核对原通告。'
    elif required and len(matches) > 1:
        reason = '本期有多条同名计划，请核对并选择对应计划。'
    elif matches and not eligible:
        reason = '相近的本期计划已绑定、已办理或待核验。'
    elif len(eligible) > 1:
        reason = '有多条可参考的本期计划，可手动选择或作为独立通告。'
    result.update(required=required, reason=reason, items=eligible,
                  recommended=eligible[0] if len(matches) == len(eligible) == 1 else None)
    if selected:
        result['selection_valid'] = bool(selected_item and (not required or selected in confirmed)
                                         and selected not in linked and not selected_item.get('requires_verification'))
    if manual_search is not None:
        def search_key(value):
            compact = unicodedata.normalize('NFKC', value).casefold().replace(' ', '')
            if diesel:
                compact = re.sub(r'柴油发电机组?', '柴发', compact)
                compact = re.sub(r'(柴发)(?:月度|每月)(?=空载测试)', r'\1', compact)
            return compact

        needle = search_key(manual_search.strip())
        result['items'] = [row for row in search_rows if row['source_record_id'] not in linked
                           and not row.get('requires_verification')
                           and (not needle or any(needle in search_key(str(row.get(field) or ''))
                             for field in ('title', 'source_record_id', 'building', 'specialty', 'progress', 'maintenance_cycle')))]
    return result


def validate_manual_start(service, payload):
    from .identity_utils import is_local_record_id
    from .portal_service import PortalError

    if payload.get('action') != 'start' or payload.get('work_type') not in TYPES:
        return
    if not (service._truthy_flag(payload.get('manual')) or is_local_record_id(payload.get('record_id'))):
        return
    selected = str(payload.get('source_record_id') or '')
    match = binding_match(service, payload, selected=selected,
        ongoing_items=service._state_store.list_qt_active_items(include_deleted=False))
    if match['required'] and (payload.get('manual_binding_choice') != 'bind' or not match.get('selection_valid')):
        raise PortalError(match['reason'] + '。此通告须确认绑定有效计划后才能发送开始。')
    if selected and payload.get('manual_binding_choice') == 'bind' and not match.get('selection_valid'):
        raise PortalError('所选计划的楼栋、专业、周期或办理状态已变化，请重新核对计划。')
    if payload.get('manual_binding_choice') == 'bind' and match.get('selection_valid'):
        payload['source_month'] = match['month']
