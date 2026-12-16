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
            active['batch'] = {'source_time': active['batch'].get('source_time'), 'devices': []}
            for key in ('orders', 'reviews', 'manual_sheet_cells'):
                active.pop(key, None)
    return data
