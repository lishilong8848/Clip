"""Anonymous access is limited to the current shift's D/E workbook, never a portal login."""
from hashlib import sha256
import re
from uuid import uuid4

VISIT_PATH = '/api/daily-inspection/visit'
VISIT_COOKIE = 'inspection_visit'
VISIT_ROUTES = {
    ('GET', VISIT_PATH), ('GET', VISIT_PATH + '/status'), ('GET', VISIT_PATH + '/templates'),
    *(('POST', VISIT_PATH + '/' + action) for action in (
        'day-sheet', 'start', 'view-sheet', 'draft', 'append-profession', 'confirm-profession', 'finish')),
}


def visit_identity(request):
    # This cookie only separates draft keys and per-browser viewing progress.
    # It is never a role, a building grant or an employee's identifier.
    key = request.cookies.get(VISIT_COOKIE, '')
    if not re.fullmatch('[0-9a-f]{32}', key):
        key = uuid4().hex
    digest = sha256(key.encode()).hexdigest()
    return key, 'inspection-visit:' + digest, '免登录巡检·' + digest[:6].upper()


def sheet_positions(active):
    """Return coordinates only. The workbook must not need raw devices or other users' reviews."""
    from .daily_inspection_original import catalog_locations
    slot = active['duty']['shift'] + str(active['round'])
    positions = {}

    def add(template, sheet, cell, manual=False):
        if template and sheet and cell:
            positions.setdefault((template, sheet.strip()), (set(), set()))[int(manual)].add(cell)

    for edit in active.get('manual_sheet_cells') or ():
        add(edit['template'], edit['sheet'], edit['cell'], True)
    legacy = active.get('manual_sheet_cells') is None or active.get('manual_sheet_cells_legacy')
    for group in ('devices', 'form_devices'):
        for device in active['batch'].get(group, ()):
            review = (active.get('reviews') or {}).get(device['id'], {})
            manual = review.get('values' if legacy else 'inherited_states') or {}
            points = {point['id']:point for point in device['points']}
            for param in device['parameters']:
                if param.get('read_only'):
                    continue
                target = param.get('configured_target')
                if target:
                    add(target['template'], target['sheet'], target['round_cells'].get(slot))
                filled = param['id'] in manual
                point = points.get(param.get('point'))
                if point and not point.get('mapping_issue'):
                    configured = point.get('enabled') is True and (group=='devices' or point.get('configured_point_id'))
                    address = (point.get('round_cells') or {}).get(slot)
                    if address and (configured or filled):
                        add(point.get('template'), point.get('sheet'), address, not configured)
                        if configured:
                            add(point.get('template'), point.get('sheet'), point.get('shared_plate_cell'))
                elif filled and 'section' in param:
                    section = device['sections'][param['section']]
                    item = catalog_locations().get((active['duty']['scope']+'楼', device['name'], device['profession'],
                                                    section['location'], section['form'].strip(), param['name']))
                    if item:
                        add(item['template'], item['sheet'], item['cells'].get(slot), True)
    return [[name, sheet, sorted(configured), sorted(manual)] for (name,sheet),(configured,manual) in positions.items()]


def visit_state(data):
    """The sheet UI reads measurements through day-sheet. Omit raw rows and personal history."""
    data['history'] = []
    for item in (data, data.get('active') or {}):
        if item.get('duty'):
            item['duty'] = {k: item['duty'][k] for k in ('scope', 'date', 'shift')}
    active = data.get('active')
    if active:
        if active.get('duty') != data.get('duty'):
            data['active'] = None
        else:
            if 'sheet_positions' not in active:
                active['sheet_positions'] = sheet_positions(active)
            active['batch'] = {'source_time': active['batch'].get('source_time'), 'devices': []}
            for key in ('orders', 'reviews', 'manual_sheet_cells'):
                active.pop(key, None)
    return data
