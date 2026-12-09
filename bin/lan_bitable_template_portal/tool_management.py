"""Tool inventory, periodic work orders and durable Feishu ledger synchronization."""

import calendar
import datetime as dt
import hashlib
import io
import json
import os
import re
from tempfile import NamedTemporaryFile
import time
import uuid
from zipfile import BadZipFile, ZIP_DEFLATED, ZipFile

from .risk_inspection import RiskError, digest, text
from .tool_management_lifecycle import ToolManagementLifecycle
from . import tool_result_notices
from .tool_self_check import BUILDINGS, TZ, ToolSelfChecks, can_scope as tool_can_scope, dumps, fill_template, month_key
from .tool_template_library import ToolTemplateLibrary
from .tool_workspace import ToolWorkspaceMixin


CYCLES = {'每月': 1, '季度': 3, '半年': 6, '一年': 12, '两年': 24, '三年': 36, '四年': 48, '五年': 60}
KINDS = {'self': '自检', 'external': '送检'}
OUTCOMES = {'normal': '正常', 'repair': '检修中', 'repaired': '检修完成',
            'scrap': '待报废审批', 'scrapped': '已批准报废', 'rejected': '报废未通过'}
DESTINATIONS = {'maintenance': '工具办理台账', 'inspection': '送检存档表', 'repair': '检修跟踪表',
                'scrap': '工具报废表', 'change': '异动台账'}
MAX_REPORT = 12 * 1024 * 1024
MAX_ORDER_DELETIONS = 200
MANUAL_DELETE = '手动删除工单'
HIDE_FOLLOWUP = '删除已归档处置记录'
PLAN_RESET = '月度清理，允许重新生成'
MAX_ORDER_CREATIONS = 200
SCRAP_APPROVERS = {'14258': '梅冰冰', '18871': '马进宇'}
WORK_ORDER_SCHEMA = """
    CREATE TABLE IF NOT EXISTS tool_work_orders(
        id TEXT PRIMARY KEY, month TEXT NOT NULL, asset_id TEXT NOT NULL, scope TEXT NOT NULL,
        kind TEXT NOT NULL, due TEXT NOT NULL, asset TEXT NOT NULL, supervisor TEXT NOT NULL DEFAULT '',
        owner TEXT NOT NULL DEFAULT '', owner_name TEXT NOT NULL DEFAULT '', revision INTEGER NOT NULL DEFAULT 0,
        records TEXT NOT NULL DEFAULT '[]', draft TEXT NOT NULL DEFAULT '{}',
        submit_key TEXT NOT NULL DEFAULT '', report_name TEXT NOT NULL DEFAULT '', report BLOB,
        actual TEXT NOT NULL DEFAULT '', outcome TEXT NOT NULL DEFAULT '',
        submitted_at TEXT, manager TEXT NOT NULL DEFAULT '', scrap_qty INTEGER NOT NULL DEFAULT 0,
        reason TEXT NOT NULL DEFAULT '', resolution TEXT NOT NULL DEFAULT '',
        scrap_reason TEXT NOT NULL DEFAULT '', scrap_status TEXT NOT NULL DEFAULT '', resolved_at TEXT NOT NULL DEFAULT '',
        inspection_meta TEXT NOT NULL DEFAULT '{}', workspace_direct INTEGER NOT NULL DEFAULT 0,
        repair_started_at TEXT NOT NULL DEFAULT '', scrap_photos TEXT NOT NULL DEFAULT '[]',
        ledger_deleted_at TEXT NOT NULL DEFAULT '')
"""

def tool_ledger_status(order):
    outcome = order['outcome']
    if order['kind'] == 'external':
        result = json.loads(order['inspection_meta']).get('result')
        return {'qualified': ('合格', '送检合格'), 'unqualified': ('不合格', '送检不合格')}.get(result, ('', '已送检'))
    return {
        'normal': ('合格', '合格'), 'repair': ('不合格', '检修中'),
        'repaired': ('合格', '检修后合格'), 'scrap': ('不合格', '待报废审批'),
        'scrapped': ('不合格', '检修后报废' if order['repair_started_at'] else '报废'),
        'rejected': ('不合格', '报废未通过'),
    }.get(outcome, ('', ''))


def inspection_meta(body, assets, actual, *, required=True):
    """Record the operator's comparison of the certificate with the selected tools."""
    raw = body.get('inspection')
    if raw is None and not required:
        return {}
    if not isinstance(raw, dict):
        raise RiskError('请核对送检报告并填写报告编号、检测机构和检测结论。')
    report_no = text(raw.get('report_no'), 120, True)
    institution = text(raw.get('institution'), 160, True)
    result = raw.get('result')
    if result not in ('qualified', 'unqualified'):
        raise RiskError('请选择报告上的检测结论。')
    checked = raw.get('confirmed_asset_ids')
    expected = {asset['id'] for asset in assets}
    if (not isinstance(checked, list) or len(checked) != len(expected)
            or not all(isinstance(item, str) for item in checked) or set(checked) != expected):
        raise RiskError('请核对报告覆盖本次选择的全部工具。')
    expires_on = date_value(raw.get('expires_on'))
    if expires_on and (expires_on < actual or result != 'qualified'):
        raise RiskError('有效期须晚于或等于检测日期，仅合格报告可填写有效期。')
    return {'report_no': report_no, 'institution': institution, 'result': result,
            'expires_on': expires_on, 'confirmed_asset_ids': sorted(expected)}


def inspection_end(asset, actual, meta):
    if not actual or meta.get('result') != 'qualified':
        return ''
    if meta.get('expires_on'):
        return meta['expires_on']
    cycle = CYCLES.get(asset.get('external_cycle'))
    return month_offset(dt.date.fromisoformat(actual), cycle).isoformat() if cycle else ''


def configured_kind(asset):
    modes = [kind for kind in KINDS if asset.get(kind + '_cycle') not in (None, '', '停用')]
    if len(modes) > 1:
        return '', '同时配置了维护和送检周期，请核对。'
    if not modes:
        return '', '尚未配置有效的维护或送检周期。'
    if asset[modes[0] + '_cycle'] not in CYCLES:
        return '', '工具周期不受支持，请核对。'
    return modes[0], ''


def full_access(actor):
    return actor.get('_tool_management_full_access') is True and not (
        actor.get('_tool_impersonation') or actor.get('inactive') or actor.get('explicit_disabled')
        or actor.get('role') in {'guest','temporary'})


def trusted_full_access(auth, open_id, person):
    """Resolve the two designated people from the authenticated employee directory only."""
    from .portal_service import LI_SHILONG_OPEN_ID
    if person.get('inactive') or person and not person.get('selectable'):return False
    if open_id==LI_SHILONG_OPEN_ID:return True
    if not person.get('id') or person.get('name') not in {'李世龙','刘小杏'} or not person.get('selectable') or person.get('inactive'):
        return False
    if open_id not in person.get('login_ids',[]) and open_id!='person:'+person['id']:
        return False
    read=auth._account_read_state()
    provider=getattr(auth,'_account_directory_provider',None)
    snapshot=read['snapshot'] if read is not None else provider() if provider else {}
    app_id=read['app_id'] if read is not None else auth.current_feishu_app_id()
    if snapshot.get('schema')!=4 or snapshot.get('app_id')!=app_id:return False
    matching=[p for p in snapshot.get('people',{}).values() if p.get('name')==person['name'] and not p.get('inactive')]
    return len(matching)==1 and matching[0].get('id')==person['id']


def can_scope(actor, scope):
    return scope in BUILDINGS and ('tool_management' in actor.get('modules', ()) and full_access(actor) or tool_can_scope(actor, scope))


def clock():
    return dt.datetime.now(TZ)


def month_offset(day, months):
    year, index = divmod(day.year * 12 + day.month - 1 + months, 12)
    return dt.date(year, index + 1, min(day.day, calendar.monthrange(year, index + 1)[1]))


def date_value(value, *, required=False):
    if not value and not required:
        return ''
    try:
        parsed = dt.date.fromisoformat(text(value, 10, True))
        if parsed.isoformat() != value:
            raise ValueError
    except ValueError:
        raise RiskError('请输入有效日期。') from None
    return value


def report_file(name, data):
    name = re.sub(r'[\\/:*?"<>|\x00-\x1f]', '_', text(name, 180, True)).strip('. ')
    if not data or len(data) > MAX_REPORT:
        raise RiskError('请选择 12 MB 以内的非空报告。')
    extension = name.rpartition('.')[2].lower()
    prefixes = {'pdf': b'%PDF-', 'png': b'\x89PNG\r\n\x1a\n', 'jpg': b'\xff\xd8\xff', 'jpeg': b'\xff\xd8\xff'}
    if extension in {'docx', 'xlsx'}:
        try:
            with ZipFile(io.BytesIO(data)) as package:
                items = set(package.namelist())
                valid = '[Content_Types].xml' in items and (
                    'word/document.xml' if extension == 'docx' else 'xl/workbook.xml') in items
                valid = valid and not any(item.endswith('vbaProject.bin') for item in items)
        except (BadZipFile, OSError, ValueError):
            valid = False
    else:
        valid = extension in prefixes and data.startswith(prefixes[extension])
    if not valid:
        raise RiskError('请选择内容有效的 PDF、Word、Excel 或 JPG／PNG 报告。')
    return name


class ToolManagement(ToolManagementLifecycle, ToolTemplateLibrary, ToolWorkspaceMixin, ToolSelfChecks):
    @staticmethod
    def access(actor):
        ToolSelfChecks.access(actor)

    @staticmethod
    def administrator(actor):
        return full_access(actor) or ToolSelfChecks.administrator(actor)

    def __init__(self, inspection, cloud, *, people=None, signature=None, directory_actor=None):
        super().__init__(inspection)
        self.cloud = cloud
        self.person_for = inspection.person_for
        self.workspace_directory = people
        self.directory_actor = directory_actor or (lambda row: self.person_for(row['record_id']))
        self.workspace_signature = signature
        self.archive_dir = inspection.db_path.parent / 'tool_management_archives'
        with self.connect(True) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS tool_inventory(
                    id TEXT PRIMARY KEY, source TEXT NOT NULL, active INTEGER NOT NULL,
                    config TEXT NOT NULL DEFAULT '{}', version INTEGER NOT NULL DEFAULT 0);
                CREATE TABLE IF NOT EXISTS tool_management_state(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS tool_work_audit(
                    id INTEGER PRIMARY KEY, order_id TEXT NOT NULL, action TEXT NOT NULL,
                    actor TEXT NOT NULL, name TEXT NOT NULL, at TEXT NOT NULL, detail TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS tool_work_sync(
                    order_id TEXT NOT NULL, dest TEXT NOT NULL, revision INTEGER NOT NULL DEFAULT 1,
                    synced INTEGER NOT NULL DEFAULT 0, remote_id TEXT NOT NULL DEFAULT '',
                    file_token TEXT NOT NULL DEFAULT '', error TEXT NOT NULL DEFAULT '', next_try INTEGER NOT NULL DEFAULT 0,
                    lease TEXT NOT NULL DEFAULT '', lease_until INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY(order_id,dest));
                CREATE TABLE IF NOT EXISTS tool_work_archives(
                    month TEXT PRIMARY KEY, created_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS tool_ledger_deletions(
                    receipt_key TEXT PRIMARY KEY, receipt TEXT NOT NULL, actor TEXT NOT NULL, name TEXT NOT NULL,
                    next_try INTEGER NOT NULL DEFAULT 0, lease TEXT NOT NULL DEFAULT '',
                    lease_until INTEGER NOT NULL DEFAULT 0, error TEXT NOT NULL DEFAULT '');
                CREATE TABLE IF NOT EXISTS tool_work_reviews(
                    order_id TEXT PRIMARY KEY, status TEXT NOT NULL, payload TEXT NOT NULL,
                    submitted_by TEXT NOT NULL, submitted_at TEXT NOT NULL,
                    reviewer TEXT NOT NULL DEFAULT '', reviewed_at TEXT NOT NULL DEFAULT '', note TEXT NOT NULL DEFAULT '');
                CREATE TABLE IF NOT EXISTS tool_scrap_votes(
                    order_id TEXT NOT NULL, request_revision INTEGER NOT NULL, employee_no TEXT NOT NULL,
                    decision TEXT NOT NULL DEFAULT '', at TEXT NOT NULL DEFAULT '', note TEXT NOT NULL DEFAULT '',
                    sent INTEGER NOT NULL DEFAULT 0, next_try REAL NOT NULL DEFAULT 0, card TEXT NOT NULL DEFAULT '',
                    PRIMARY KEY(order_id,request_revision,employee_no));
                CREATE TABLE IF NOT EXISTS tool_inventory_creation(
                    operation TEXT PRIMARY KEY, actor TEXT NOT NULL, fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL, record_id TEXT NOT NULL DEFAULT '');
            """)
            db.execute('BEGIN IMMEDIATE')
            if not any(row['name'] == 'needs_refresh' for row in db.execute('PRAGMA table_info(tool_work_archives)')):
                db.execute('ALTER TABLE tool_work_archives ADD COLUMN needs_refresh INTEGER NOT NULL DEFAULT 0')
            if not any(row['name'] == 'attempted_at' for row in db.execute('PRAGMA table_info(tool_work_sync)')):
                db.execute('ALTER TABLE tool_work_sync ADD COLUMN attempted_at REAL NOT NULL DEFAULT 0')
            if not any(row['name'] == 'candidate_id' for row in db.execute('PRAGMA table_info(tool_work_sync)')):
                db.execute("ALTER TABLE tool_work_sync ADD COLUMN candidate_id TEXT NOT NULL DEFAULT ''")
            if not any(row['name'] == 'card' for row in db.execute('PRAGMA table_info(tool_scrap_votes)')):
                db.execute("ALTER TABLE tool_scrap_votes ADD COLUMN card TEXT NOT NULL DEFAULT ''")
            columns = [row['name'] for row in db.execute('PRAGMA table_info(tool_work_orders)')]
            old_month_constraint = any(
                {column['name'] for column in db.execute('SELECT name FROM pragma_index_info(?)', (index['name'],))}
                == {'month', 'asset_id', 'kind'}
                for index in db.execute('PRAGMA index_list(tool_work_orders)') if index['unique'] and not index['partial']
            )
            if columns and ('workspace_direct' not in columns or old_month_constraint):
                # SQLite cannot drop the old table-level UNIQUE constraint. Keep
                # IDs intact so drafts, attachments, audits and receipts still link.
                db.execute('ALTER TABLE tool_work_orders RENAME TO tool_work_orders_before_workspace')
                db.execute(WORK_ORDER_SCHEMA)
                names = ','.join('"' + name.replace('"', '""') + '"' for name in columns)
                db.execute(f'INSERT INTO tool_work_orders({names}) SELECT {names} FROM tool_work_orders_before_workspace')
                db.execute('DROP TABLE tool_work_orders_before_workspace')
            else:
                db.execute(WORK_ORDER_SCHEMA)
            current = {column['name'] for column in db.execute('PRAGMA table_info(tool_work_orders)')}
            for name, default in (('repair_started_at', ''), ('scrap_photos', '[]'), ('ledger_deleted_at', '')):
                if name not in current:
                    db.execute(f"ALTER TABLE tool_work_orders ADD COLUMN {name} TEXT NOT NULL DEFAULT '{default}'")
            if not self.state(db, 'unified_ledger_v1'):
                self._migrate_tool_ledger(db)
            for order in db.execute("SELECT id,revision FROM tool_work_orders WHERE outcome='scrap' AND scrap_status='pending'").fetchall():
                self._queue_scrap_votes(db, order['id'], order['revision'])
            db.execute("UPDATE tool_work_orders SET scrap_status='pending_pair' WHERE outcome='scrap' AND scrap_status='pending'")
            db.execute('CREATE INDEX IF NOT EXISTS tool_work_orders_month ON tool_work_orders(month,scope)')
            db.execute('CREATE INDEX IF NOT EXISTS tool_work_orders_asset ON tool_work_orders(asset_id,kind)')
            db.execute('''CREATE UNIQUE INDEX IF NOT EXISTS tool_work_orders_legacy_month
                ON tool_work_orders(month,asset_id,kind) WHERE workspace_direct=0''')
        self._init_tool_workspace()
        self._finish_existing_scrap_approvals()

    def _migrate_tool_ledger(self, db):
        db.execute("""UPDATE tool_work_orders SET repair_started_at=COALESCE(submitted_at,'')
            WHERE repair_started_at='' AND (outcome IN ('repair','repaired') OR EXISTS (
                SELECT 1 FROM tool_work_sync WHERE order_id=tool_work_orders.id AND dest='repair'))""")
        db.execute("""CREATE TABLE IF NOT EXISTS tool_work_sync_legacy AS
            SELECT * FROM tool_work_sync WHERE 0""")
        db.execute("INSERT INTO tool_work_sync_legacy SELECT * FROM tool_work_sync WHERE dest<>'maintenance'")
        db.execute("""INSERT INTO tool_work_sync(order_id,dest,file_token)
            SELECT work.id,'maintenance',COALESCE((SELECT file_token FROM tool_work_sync
                WHERE order_id=work.id AND file_token<>'' ORDER BY dest LIMIT 1),'')
            FROM tool_work_orders work WHERE work.submitted_at IS NOT NULL
              AND work.outcome<>'cancelled'
            ON CONFLICT(order_id,dest) DO UPDATE SET revision=revision+1,next_try=0""")
        db.execute("DELETE FROM tool_work_sync WHERE dest<>'maintenance'")
        db.execute("INSERT INTO tool_management_state(key,value) VALUES('unified_ledger_v1','1')")

    @staticmethod
    def state(db, key):
        row = db.execute('SELECT value FROM tool_management_state WHERE key=?', (key,)).fetchone()
        return row[0] if row else ''

    @staticmethod
    def set_state(db, key, value):
        db.execute('INSERT INTO tool_management_state VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value',
                   (key, value))

    def refresh(self):
        assets, leaders = self.cloud.inventory()
        with self.connect(True) as db:
            db.execute('UPDATE tool_inventory SET active=0')
            db.executemany('''INSERT INTO tool_inventory(id,source,active) VALUES(?,?,1)
                ON CONFLICT(id) DO UPDATE SET source=excluded.source,active=1''',
                           [(asset['id'], dumps(asset)) for asset in assets])
            self.set_state(db, 'inventory_at', clock().isoformat(timespec='seconds'))
            self.set_state(db, 'inventory_error', '')
            self.set_state(db, 'leaders', dumps(leaders))

    @staticmethod
    def effective(row):
        return json.loads(row['source']) | json.loads(row['config'])

    def inventory(self, actor):
        self.access(actor)
        if not self.administrator(actor):
            raise RiskError('仅管理员可维护工具配置。', 403)
        with self.connect() as db:
            assets = []
            for row in db.execute('SELECT * FROM tool_inventory WHERE active=1'):
                source, config = json.loads(row['source']), json.loads(row['config'])
                attachment = source.pop('template_attachment', None)
                if attachment:
                    source['template_name'] = attachment['name']
                assets.append(source | config | {'revision': row['version'],
                    **{f'source_{kind}_cycle': source.get(f'{kind}_cycle', '') for kind in KINDS},
                    **{f'override_{kind}_cycle': config.get(f'{kind}_cycle', '') for kind in KINDS}})
            return {'items': [item for item in assets if can_scope(actor, item['scope'])],
                    'scrap_approvers': list(SCRAP_APPROVERS.values())}

    @classmethod
    def supervisor(cls, actor, scope):
        return can_scope(actor, scope) and (actor.get('category') == 'supervisor' or '主管' in (actor.get('position') or ''))

    @classmethod
    def available_to(cls, actor):
        try:
            cls.access(actor)
        except RiskError:
            return False
        return bool(cls.scrap_approver(actor)) or any(can_scope(actor, scope) for scope in BUILDINGS)

    def configuration_people(self, actor):
        self.access(actor)
        if not self.administrator(actor):
            raise RiskError('仅管理员可维护工具配置。', 403)
        scopes = [scope for scope in BUILDINGS if can_scope(actor, scope)]
        result = []
        for row in self.workspace_directory() if self.workspace_directory else []:
            if not row.get('selectable') or row.get('departed') or not row.get('open_id'):
                continue
            try:
                person = self.directory_actor(row)
            except RiskError:
                continue
            result.append({key: person.get(key, '') for key in ('id', 'name', 'category', 'position')} |
                          {'final_scopes': [scope for scope in scopes if tool_can_scope(person, scope)]})
        return {'items': result}

    def configure(self, actor, identity, body):
        self.access(actor)
        if not self.administrator(actor):
            raise RiskError('仅管理员可维护工具配置。', 403)
        if identity == 'park-manager':
            if not all(can_scope(actor, s) for s in BUILDINGS):
                raise RiskError('仅全楼管理员可配置园区经理。', 403)
            person = self.person_for(text(body.get('manager_id'), 120, True))
            if person.get('category') != 'manager' or not all(can_scope(person, s) for s in BUILDINGS):
                raise RiskError('请选择在岗且有六栋楼权限的园区经理。')
            with self.connect(True) as db:
                self.set_state(db, 'manager_id', person['id'])
                db.execute("UPDATE tool_work_orders SET manager=?,revision=revision+1 WHERE outcome='scrap' AND manager<>?",
                           (person['id'], person['id']))
                db.execute("""UPDATE tool_work_sync SET revision=revision+1,next_try=0
                    WHERE dest='maintenance' AND order_id IN(SELECT id FROM tool_work_orders WHERE outcome='scrap')""")
            return {'saved': True}
        with self.connect(True) as db:
            row = db.execute('SELECT * FROM tool_inventory WHERE id=? AND active=1', (identity,)).fetchone()
            if not row or not can_scope(actor, self.effective(row)['scope']):
                raise RiskError('没有权限配置该工具。', 403)
            scope = self.effective(row)['scope']
            if body.get('revision') != row['version']:
                raise RiskError('配置已更新，请刷新后重试。', 409)
        updates_cycle = any(kind + suffix in body for kind in KINDS for suffix in ('_cycle', '_first'))
        config = json.loads(row['config'])
        if updates_cycle:
            for kind in KINDS:
                config.pop(kind + '_cycle', None)
                config.pop(kind + '_first', None)
                cycle = text(body.get(kind + '_cycle', ''), 10)
                if cycle and cycle not in CYCLES and cycle != '停用':
                    raise RiskError('请选择有效周期。')
                if cycle:
                    config[kind + '_cycle'] = cycle
                first = date_value(body.get(kind + '_first', ''))
                if first:
                    config[kind + '_first'] = first
        assignments = {key: body[key] for key in ('supervisor', 'responsible_id') if key in body}
        if 'responsible_id' not in assignments:
            assignments.setdefault('supervisor', '')
        people = self._configuration_assignments(assignments)
        self._apply_configuration_assignments(config, scope, people)
        with self.connect(True) as db:
            row = db.execute('SELECT * FROM tool_inventory WHERE id=? AND active=1', (identity,)).fetchone()
            if not row or row['version'] != body['revision'] or self.effective(row)['scope'] != scope:
                raise RiskError('配置或工具归属已更新，请刷新后重试。', 409)
            _, cycle_problem = configured_kind(json.loads(row['source']) | config)
            if updates_cycle and cycle_problem.startswith('同时'):
                raise RiskError(cycle_problem, 409)
            self._save_inventory_configuration(db, identity, scope, config, 'supervisor' in people)
        return {'saved': True}

    def _configuration_assignments(self, assignments):
        people = {}
        for key, value in assignments.items():
            identity = text(value, 120)
            if key == 'responsible_id' and identity.startswith('account:'):
                raise RiskError('请从人员目录选择工具负责人。')
            people[key] = (identity, self.person_for(identity) if identity else None)
        return people

    def _apply_configuration_assignments(self, config, scope, people):
        if 'supervisor' in people:
            identity, person = people['supervisor']
            if identity:
                if not self.supervisor(person, scope):
                    raise RiskError(f'请选择对 {scope} 楼有权限的在岗专业主管。')
                config['supervisor'] = identity
            else:
                config.pop('supervisor', None)
        if 'responsible_id' in people:
            identity, person = people['responsible_id']
            if identity:
                if not person.get('name') or not tool_can_scope(person, scope):
                    raise RiskError(f'请选择对 {scope} 楼有权限的在岗负责人。')
                config.update(responsible_id=person['id'], responsible_name=person['name'])
            else:
                config.pop('responsible_id', None)
                config.pop('responsible_name', None)

    @staticmethod
    def _save_inventory_configuration(db, identity, scope, config, updates_supervisor):
        db.execute('UPDATE tool_inventory SET config=?,version=version+1 WHERE id=?', (dumps(config), identity))
        if updates_supervisor:
            supervisor = config.get('supervisor', '')
            db.execute("""UPDATE tool_work_orders SET supervisor=?,revision=revision+1
                WHERE asset_id=? AND scope=? AND kind='external' AND submitted_at IS NULL
                AND outcome='' AND supervisor<>?""", (supervisor, identity, scope, supervisor))

    def configure_batch(self, actor, body):
        self.access(actor)
        if not self.administrator(actor):
            raise RiskError('仅管理员可维护工具配置。', 403)
        items = body.get('items')
        assignments = {key: body[key] for key in ('supervisor', 'responsible_id') if key in body}
        if not assignments or any(not isinstance(value, str) for value in assignments.values()):
            raise RiskError('请指定要批量修改的责任人字段。')
        if not isinstance(items, list) or not items:
            raise RiskError('请先选择要配置的工具。')
        revisions = {}
        for item in items:
            if (not isinstance(item, dict) or not isinstance(item.get('id'), str) or not item['id'].strip()
                    or len(item['id']) > 120 or type(item.get('revision')) is not int or item['revision'] < 0
                    or item['id'] in revisions):
                raise RiskError('所选工具或版本无效，请刷新后重试。')
            revisions[item['id']] = item['revision']
        people = self._configuration_assignments(assignments)
        updated = 0
        with self.connect(True) as db:
            for identity, revision in revisions.items():
                row = db.execute('SELECT * FROM tool_inventory WHERE id=? AND active=1', (identity,)).fetchone()
                if not row:
                    raise RiskError('所选工具已变更，请刷新后重试。', 409)
                scope = self.effective(row)['scope']
                if not can_scope(actor, scope):
                    raise RiskError('没有权限配置所选工具。', 403)
                if row['version'] != revision:
                    raise RiskError('所选工具的配置已更新，请刷新后重试。', 409)
                if people.get('supervisor', ('', None))[0] and json.loads(row['source']).get('external_cycle') in (None, '', '停用'):
                    raise RiskError('所选工具中有未启用送检的记录，请重新选择。')
                original = json.loads(row['config'])
                config = dict(original)
                self._apply_configuration_assignments(config, scope, people)
                if config != original:
                    self._save_inventory_configuration(db, identity, scope, config, 'supervisor' in people)
                    updated += 1
        return {'saved': True, 'updated': updated}

    def order_candidates(self, actor):
        self.access(actor)
        with self.connect() as db:
            items=[]
            for row in db.execute('SELECT * FROM tool_inventory WHERE active=1'):
                asset=self.effective(row)
                if (can_scope(actor,asset['scope']) and not asset.get('retired') and
                        (self.is_building_leader(db,actor,asset['scope']) or self.administrator(actor))):
                    items.append({key:asset.get(key) for key in ('id','scope','name','model','location')})
            return {'items':items}

    def order_creation_scopes(self, db, actor):
        return {scope for scope in BUILDINGS if can_scope(actor, scope)
                and (self.administrator(actor) or self.is_building_leader(db, actor, scope))}

    def planned_order_candidates(self, actor):
        self.access(actor)
        with self.connect() as db:
            scopes = self.order_creation_scopes(db, actor)
            if not scopes:
                raise RiskError('仅本楼楼长或有权限的管理员可新增工单。', 403)
            today = clock().date()
            month = today.strftime('%Y-%m')
            archived = bool(db.execute('SELECT 1 FROM tool_work_archives WHERE month=?', (month,)).fetchone())
            inventory_at = self.state(db, 'inventory_at')
            inventory_error = self.state(db, 'inventory_error')
            excluded = {}
            def count(reason):
                excluded[reason] = excluded.get(reason, 0) + 1
            items = []
            tool_count = 0
            for row in db.execute('SELECT * FROM tool_inventory WHERE active=1'):
                asset = self.effective(row)
                if asset['scope'] not in scopes:
                    continue
                tool_count += 1
                for kind, due in self.planned_kinds(db, asset, today, count, allow_reset=True).items():
                    items.append({**{key: asset.get(key) for key in ('scope', 'name', 'model', 'location')},
                                  'asset_id': asset['id'], 'kind': kind, 'due': due})
            items.sort(key=lambda item: (item['scope'], item['due'], item['name'] or '', item['asset_id'], item['kind']))
            return {'month': month, 'items': items, 'archived': archived, 'limit': MAX_ORDER_CREATIONS,
                    'tool_count': tool_count, 'excluded': excluded,
                    'inventory_at': inventory_at, 'inventory_error': inventory_error}

    def refresh_inventory(self, actor):
        """Manual escape hatch for the monthly plan.

        The plan is built from the local inventory mirror, which only the background worker
        refreshes every five minutes. When that sync keeps failing the plan stays empty and
        「重读计划」 just re-reads the same stale mirror, so the monthly list can never appear.
        Letting the operator force a sync turns a silent dead end into either a list or a reason.
        """
        self.access(actor)
        with self.connect() as db:
            if not self.order_creation_scopes(db, actor):
                raise RiskError('仅本楼楼长或有权限的管理员可同步工具底表。', 403)
        try:
            self.refresh()
        except Exception as exc:
            reason = str(exc) if isinstance(exc, RiskError) else '工具底表读取失败，保留上次库存并自动重试。'
            with self.connect(True) as db:
                self.set_state(db, 'inventory_error', reason)
            raise RiskError('工具底表同步失败，本月清单暂无法生成：' + reason, 503) from None
        return self.planned_order_candidates(actor)

    def create_planned_orders(self, actor, body):
        self.access(actor)
        entries = body.get('orders')
        if not isinstance(entries, list) or not 1 <= len(entries) <= MAX_ORDER_CREATIONS:
            raise RiskError(f'请选择 1 至 {MAX_ORDER_CREATIONS} 项计划。')
        selection = {}
        for entry in entries:
            if not isinstance(entry, dict) or entry.get('kind') not in ('self', 'external'):
                raise RiskError('请选择自检或送检工单。')
            asset_id = text(entry.get('asset_id'), 120, True)
            kinds = selection.setdefault(asset_id, set())
            if entry['kind'] in kinds:
                raise RiskError('所选计划重复，请重新选择。')
            kinds.add(entry['kind'])
        with self.connect(True) as db:
            today = clock().date()
            month = today.strftime('%Y-%m')
            if body.get('month') != month:
                raise RiskError('计划月份已变更，请重新读取本月计划。', 409)
            scopes = self.order_creation_scopes(db, actor)
            if not scopes:
                raise RiskError('仅本楼楼长或有权限的管理员可新增工单。', 403)
            pending = []
            existing_count = 0
            for asset_id, kinds in selection.items():
                row = db.execute('SELECT * FROM tool_inventory WHERE id=? AND active=1', (asset_id,)).fetchone()
                if not row:
                    raise RiskError('所选工具已停用，请重新选择本月计划。', 409)
                asset = self.effective(row)
                if asset['scope'] not in scopes:
                    raise RiskError('所选工具超出可新增工单的楼栋范围。', 403)
                existing = {row['kind']: row for row in db.execute(
                    'SELECT id,kind,outcome FROM tool_work_orders WHERE month=? AND asset_id=?', (month, asset_id))}
                planned = self.planned_kinds(db, asset, today, allow_reset=True)
                for kind in KINDS.keys() & kinds:
                    previous = existing.get(kind)
                    if previous and previous['outcome'] != 'cancelled':
                        existing_count += 1
                    elif kind in planned:
                        pending.append((asset, kind, planned[kind], previous))
                    else:
                        raise RiskError(f'{asset["name"]}的{KINDS[kind]}已不在可创建的本月计划中，请重新选择。', 409)
            for asset, kind, due, previous in pending:
                if previous:
                    db.execute("""UPDATE tool_work_orders SET outcome='',resolution='',due=?,asset=?,supervisor=?,
                        revision=revision+1 WHERE id=?""", (due, dumps(asset),
                        asset.get('supervisor', '') if kind == 'external' else '', previous['id']))
                    self.audit(db, previous['id'], actor, '重新生成工单', '保留原领取人、草稿与附件')
                else:
                    order_id = uuid.uuid4().hex
                    self.insert_work_order(db, order_id, month, asset, kind, due)
                    self.audit(db, order_id, actor, '手动新增工单', '批量创建')
            if pending:
                db.execute('UPDATE tool_work_archives SET needs_refresh=1 WHERE month=?', (month,))
        return {'month': month, 'created_count': len(pending), 'existing_count': existing_count}

    def new_inventory_fields(self, actor):
        self.access(actor)
        if not self.available_to(actor):raise RiskError('当前账号没有工具管理权限。',403)
        fields=self.cloud.inventory_fields()
        return {'fields':fields,'scopes':[scope for scope in BUILDINGS if can_scope(actor,scope)]}

    def create_inventory(self, actor, body):
        self.access(actor)
        operation=text(body.get('operation_id'),32,True)
        if not re.fullmatch(r'[a-f0-9]{32}',operation):raise RiskError('新增操作编号无效。')
        values=body.get('fields')
        if not isinstance(values,dict):raise RiskError('工具资料格式无效。')
        schema={item['name']:item for item in self.cloud.inventory_fields()}
        if set(values)-set(schema):raise RiskError('包含不支持编辑的工具字段。')
        fields={}
        for key,value in values.items():
            field=schema[key];kind=field['type']
            if value in ('',None):continue
            if kind in (1,3):
                value=text(value,500,True)
                if kind==3 and field['options'] and value not in field['options']:raise RiskError(key+'选项已变化，请刷新。')
            elif kind==2:
                if type(value) not in (float,int) or value<0 or value>1000000:raise RiskError(key+'必须为有效数字。')
            elif kind==7:
                if type(value) is not bool:raise RiskError(key+'必须选择是或否。')
            elif kind==5:
                value=int(dt.datetime.combine(dt.date.fromisoformat(date_value(value,required=True)),dt.time.min,TZ).timestamp()*1000)
            fields[key]=value
        building=re.fullmatch(r'(?:南通)?([ABCDEH])楼',str(fields.get('楼栋') or ''))
        if not building or not fields.get('工具名称') or fields.get('一级分类')!='B工具类' or not fields.get('区域对应工具数量'):
            raise RiskError('请填写楼栋、工具名称、B工具类和工具数量。')
        scope=building[1]
        with self.connect(True) as db:
            if not can_scope(actor,scope) or not (self.is_building_leader(db,actor,scope) or self.administrator(actor)):
                raise RiskError('仅本楼楼长或有权限的管理员可新增工具。',403)
            old=db.execute('SELECT * FROM tool_inventory_creation WHERE operation=?',(operation,)).fetchone()
            fingerprint=digest(fields)
            if old:
                if old['actor']!=actor['id'] or old['fingerprint']!=fingerprint:raise RiskError('新增操作编号不匹配。',409)
                if old['status']=='done':return {'record_id':old['record_id'],'saved':True}
                raise RiskError('上次新增结果待核对，请先检查工具底表，勿重复新增。',409)
            db.execute("INSERT INTO tool_inventory_creation(operation,actor,fingerprint,status) VALUES(?,?,?,'posting')",(operation,actor['id'],fingerprint))
        try:
            record=self.cloud.create_inventory(fields,operation)
        except Exception:
            with self.connect(True) as db:db.execute("UPDATE tool_inventory_creation SET status='uncertain' WHERE operation=?",(operation,))
            raise RiskError('工具新增结果暂未确认，请先核对多维表，勿重复新增。',503) from None
        with self.connect(True) as db:
            db.execute("UPDATE tool_inventory_creation SET status='done',record_id=? WHERE operation=?",(record,operation))
        return {'record_id':record,'saved':True}

    def create_order(self, actor, body):
        self.access(actor)
        identity=text(body.get('asset_id'),120,True)
        kind=body.get('kind')
        if kind not in KINDS:raise RiskError('请选择自检或送检工单。')
        current=clock(); month=current.strftime('%Y-%m')
        with self.connect(True) as db:
            row=db.execute('SELECT * FROM tool_inventory WHERE id=? AND active=1',(identity,)).fetchone()
            if not row:raise RiskError('工具不存在或已停用。',404)
            asset=self.effective(row);scope=asset['scope']
            if not can_scope(actor,scope) or not (self.is_building_leader(db,actor,scope) or self.administrator(actor)):
                raise RiskError('仅本楼楼长或有权限的管理员可新增工单。',403)
            if not self.tool_available(db, asset):
                raise RiskError('工具在检修、报废审批中或已全部报废。', 409)
            configured, error = configured_kind(asset)
            if configured != kind:
                raise RiskError(error or '所选工具的周期与办理类型不一致。', 409)
            if db.execute("""SELECT 1 FROM tool_work_orders WHERE asset_id=?
                AND ((kind=? AND month=?) OR (submitted_at IS NULL AND outcome=''))""",
                (identity,kind,month)).fetchone():
                raise RiskError('该工具已有本月或未办结的原工单，请在列表中查看。',409)
            order_id=uuid.uuid4().hex
            self.insert_work_order(db, order_id, month, asset, kind, current.date().isoformat())
            db.execute('UPDATE tool_work_archives SET needs_refresh=1 WHERE month=?', (month,))
            self.audit(db,order_id,actor,'手动新增工单')
            return self.work_info(db,actor,self._work(db,actor,order_id))

    @staticmethod
    def insert_work_order(db, identity, month, asset, kind, due, *, workspace_direct=False):
        db.execute('''INSERT INTO tool_work_orders(id,month,asset_id,scope,kind,due,asset,supervisor,workspace_direct)
            VALUES(?,?,?,?,?,?,?,?,?)''', (identity, month, asset['id'], asset['scope'], kind, due,
                                           dumps(asset), asset.get('supervisor', '') if kind == 'external' else '',
                                           workspace_direct))

    def check_order_deletion(self, db, actor, identity, revision, month):
        row = self._work(db, actor, identity)
        if not (self.is_building_leader(db, actor, row['scope']) or self.administrator(actor)):
            raise RiskError('仅本楼楼长或有权限的管理员可删除工单。', 403)
        self.check_revision(row, revision)
        if row['month'] != month or row['submitted_at'] or row['outcome']:
            raise RiskError('仅本月未提交工单可删除。', 409)
        if db.execute('SELECT 1 FROM tool_work_archives WHERE month=? AND needs_refresh=0', (month,)).fetchone():
            raise RiskError('本月已归档，不能删除工单。', 409)
        if db.execute("SELECT 1 FROM tool_work_reviews WHERE order_id=? AND status='pending'", (identity,)).fetchone():
            raise RiskError('待审核工单不能删除，请先驳回。', 409)
        if db.execute('SELECT 1 FROM tool_work_sync WHERE order_id=?', (identity,)).fetchone():
            raise RiskError('已有台账同步记录，不能删除工单。', 409)

    def mark_order_deleted(self, db, actor, identity):
        db.execute("""UPDATE tool_work_orders SET outcome='cancelled',resolution=?,revision=revision+1
            WHERE id=?""", (MANUAL_DELETE, identity))
        self.audit(db, identity, actor, '删除工单', '保留历史及草稿')

    def cancel_order(self, actor, identity, body):
        with self.connect(True) as db:
            self.check_order_deletion(db, actor, identity, body.get('revision'), clock().strftime('%Y-%m'))
            self.mark_order_deleted(db, actor, identity)
            return self.work_info(db, actor, self._work(db, actor, identity))

    def restore_order(self, actor, identity, body):
        with self.connect(True) as db:
            row = self._work(db, actor, identity)
            if not (self.is_building_leader(db, actor, row['scope']) or self.administrator(actor)):
                raise RiskError('仅本楼楼长或有权限的管理员可恢复工单。', 403)
            if (type(body.get('revision')) is int and row['revision'] == body['revision'] + 1
                    and not row['outcome'] and not row['submitted_at']
                    and db.execute("""SELECT 1 FROM tool_work_audit WHERE id=(
                        SELECT MAX(id) FROM tool_work_audit WHERE order_id=?) AND action='恢复工单'""", (identity,)).fetchone()):
                return self.work_info(db, actor, row)
            self.check_revision(row, body.get('revision'))
            if not self.can_restore_order(row):
                raise RiskError('仅可恢复本月手动取消且未提交的工单。', 409)
            current = db.execute('SELECT * FROM tool_inventory WHERE id=? AND active=1', (row['asset_id'],)).fetchone()
            asset = self.effective(current) if current else {}
            if (asset.get('scope') != row['scope'] or configured_kind(asset)[0] != row['kind']
                    or not self.tool_available(db, asset)):
                raise RiskError('工具归属、状态或周期已变化，请先核对底表。', 409)
            if db.execute("""SELECT 1 FROM tool_work_orders WHERE asset_id=? AND id<>?
                AND submitted_at IS NULL AND outcome=''""", (row['asset_id'], identity)).fetchone():
                raise RiskError('该工具已有其他未办结工单，请继续办理原单。', 409)
            db.execute("UPDATE tool_work_orders SET outcome='',resolution='',revision=revision+1 WHERE id=?", (identity,))
            db.execute('UPDATE tool_work_archives SET needs_refresh=1 WHERE month=?', (row['month'],))
            self.audit(db, identity, actor, '恢复工单', '接续原工单')
            return self.work_info(db, actor, self._work(db, actor, identity))

    @staticmethod
    def can_restore_order(row):
        return (row['month'] == clock().strftime('%Y-%m') and not row['submitted_at']
                and row['outcome'] == 'cancelled' and row['resolution'] in (MANUAL_DELETE, PLAN_RESET))

    def cancel_orders(self, actor, body):
        entries = body.get('orders')
        if not isinstance(entries, list) or not 1 <= len(entries) <= MAX_ORDER_DELETIONS:
            raise RiskError(f'请选择 1 至 {MAX_ORDER_DELETIONS} 张工单。')
        revisions = {}
        for entry in entries:
            if not isinstance(entry, dict) or type(entry.get('revision')) is not int or entry['revision'] < 0:
                raise RiskError('批量删除工单或版本格式无效。')
            identity = text(entry.get('id'), 120, True)
            if identity in revisions:
                raise RiskError('所选工单重复，请重新选择。')
            revisions[identity] = entry['revision']
        with self.connect(True) as db:
            month = clock().strftime('%Y-%m')
            if body.get('month') != month:
                raise RiskError('仅支持批量删除本月工单，请刷新后重新选择。', 409)
            for identity, revision in revisions.items():
                self.check_order_deletion(db, actor, identity, revision, month)
            for identity in revisions:
                self.mark_order_deleted(db, actor, identity)
        return {'deleted_ids': list(revisions)}

    def clear_month_plan(self, actor, body=None):
        self.access(actor)
        with self.connect(body is not None) as db:
            month = clock().strftime('%Y-%m')
            scopes = self.order_creation_scopes(db, actor)
            if not scopes:
                raise RiskError('仅本楼楼长或有权限的管理员可清理本月工单。', 403)
            archived = db.execute('SELECT 1 FROM tool_work_archives WHERE month=? AND needs_refresh=0',
                                  (month,)).fetchone()
            rows = [row for row in db.execute("""SELECT id,scope,revision,outcome FROM tool_work_orders AS work
                WHERE month=? AND submitted_at IS NULL
                AND (outcome='' OR (outcome='cancelled' AND resolution=?))
                AND NOT EXISTS (SELECT 1 FROM tool_work_reviews WHERE order_id=work.id AND status='pending')
                AND NOT EXISTS (SELECT 1 FROM tool_work_sync WHERE order_id=work.id)
                ORDER BY id""", (month, MANUAL_DELETE)) if row['scope'] in scopes and (row['outcome'] or not archived)]
            fingerprint = digest([month, sorted(scopes), [(row['id'], row['revision']) for row in rows]])
            if body is None:
                return {'month': month, 'fingerprint': fingerprint,
                        'pending_count': sum(not row['outcome'] for row in rows),
                        'deleted_count': sum(bool(row['outcome']) for row in rows)}
            if body.get('month') != month or body.get('fingerprint') != fingerprint:
                raise RiskError('本月清理范围已变化，请重新预览后确认。', 409)
            for row in rows:
                db.execute("""UPDATE tool_work_orders SET outcome='cancelled',resolution=?,revision=revision+1
                    WHERE id=?""", (PLAN_RESET, row['id']))
                self.audit(db, row['id'], actor, '清理月度工单', '保留原领取人、草稿与附件')
            return {'cleared_count': len(rows)}

    @staticmethod
    def _tool_dispositions(db, asset_id=None):
        query = """SELECT asset_id, COALESCE(SUM(CASE WHEN outcome='scrapped' THEN scrap_qty END),0) AS scrapped,
            MAX(ledger_deleted_at='' AND outcome IN ('repair','scrap')) AS blocked
            FROM tool_work_orders WHERE outcome IN ('scrapped','repair','scrap')"""
        if asset_id is not None:
            query += " AND asset_id=?"
        return db.execute(query + " GROUP BY asset_id", () if asset_id is None else (asset_id,))

    @classmethod
    def tool_available(cls, db, asset, *, dispositions=None):
        state = (cls._tool_dispositions(db, asset['id']).fetchone() if dispositions is None
                 else dispositions.get(asset['id']))
        scrapped = state['scrapped'] if state else 0
        return not asset.get('retired') and not (state and state['blocked']) and scrapped < asset['quantity']

    @staticmethod
    def planned_kinds(db, asset, today, count=lambda _: None, *, allow_reset=False):
        month = today.strftime('%Y-%m')
        first_day = today.replace(day=1)
        end = month_offset(first_day, 1)
        history = db.execute('''SELECT month,kind,actual,outcome,submitted_at,scrap_qty,resolution,scope,inspection_meta,ledger_deleted_at
            FROM tool_work_orders WHERE asset_id=?''', (asset['id'],)).fetchall()
        scrapped = sum(entry['scrap_qty'] for entry in history if entry['outcome'] == 'scrapped')
        history = [entry for entry in history if not entry['ledger_deleted_at']]
        if asset.get('retired') or scrapped >= asset['quantity'] or any(
                entry['outcome'] in {'repair', 'scrap'} for entry in history):
            count('unavailable')
            return {}
        kind, error = configured_kind(asset)
        if error:
            count('cycle_conflict' if error.startswith('同时') else 'unscheduled')
            return {}
        cycle = CYCLES[asset[kind + '_cycle']]
        entries = [entry for entry in history if entry['kind'] == kind]
        same_month = next((entry for entry in entries if entry['month'] == month), None)
        if same_month and not (allow_reset and same_month['outcome'] == 'cancelled'
                               and same_month['resolution'] == PLAN_RESET and same_month['scope'] == asset['scope']):
            count('deleted' if same_month['outcome'] == 'cancelled' else 'created')
            return {}
        if any(not entry['submitted_at'] and entry['outcome'] != 'cancelled' for entry in history):
            count('unfinished')
            return {}
        latest = max([asset.get(kind + '_last', '')] + [entry['actual'] for entry in entries if entry['submitted_at']])
        due = month_offset(dt.date.fromisoformat(latest), cycle) if latest else dt.date.fromisoformat(
            asset.get(kind + '_first') or first_day.isoformat())
        if kind == 'external':
            recent = max((entry for entry in entries if entry['submitted_at'] and entry['actual']),
                         key=lambda entry: (entry['actual'], entry['submitted_at']), default=None)
            if recent and recent['actual'] == latest:
                meta = json.loads(recent['inspection_meta'])
                if meta.get('result') == 'unqualified':
                    due = dt.date.fromisoformat(recent['actual'])
                elif meta.get('expires_on'):
                    due = dt.date.fromisoformat(meta['expires_on'])
        if due < end:
            return {kind: due.isoformat()}
        count('later')
        return {}

    def schedule(self, current=None):
        today = (current or clock()).astimezone(TZ).date()
        month = today.strftime('%Y-%m')
        with self.connect(True) as db:
            if self.state(db, 'inventory_at')[:10] != today.isoformat():
                return
            for row in db.execute('SELECT * FROM tool_inventory WHERE active=1'):
                asset = self.effective(row)
                for kind, due in self.planned_kinds(db, asset, today).items():
                    identity = hashlib.sha256(f'{month}:{row["id"]}:{kind}'.encode()).hexdigest()[:32]
                    self.insert_work_order(db, identity, month, asset, kind, due)
                    db.execute('UPDATE tool_work_archives SET needs_refresh=1 WHERE month=?', (month,))

    def is_building_leader(self, db, actor, scope, *, leaders=None):
        if leaders is None:
            leaders = json.loads(self.state(db, 'leaders') or '{}')
        return can_scope(actor, scope) and actor['open_id'] in leaders.get(scope, ())

    def eligible(self, db, actor, row, *, leaders=None):
        return full_access(actor) or self.is_building_leader(db, actor, row['scope'], leaders=leaders) or (
            row['kind'] == 'external' and actor['id'] == row['supervisor'] and self.supervisor(actor, row['scope']))

    @staticmethod
    def _tool_profession(db, asset):
        if 'profession' not in asset:
            current = db.execute('SELECT source FROM tool_inventory WHERE id=?', (asset.get('id'),)).fetchone()
            if current:
                asset = json.loads(current['source'])
        return asset.get('profession', '')

    @classmethod
    def _tool_profession_visible(cls, db, actor, asset):
        from .module_access import engineer_professions, profession_visible

        professions = engineer_professions(actor)
        if professions is None:
            return True
        return profession_visible(professions, cls._tool_profession(db, json.loads(asset) if isinstance(asset, str) else asset))

    def visible(self, db, actor, row, *, leaders=None):
        if not self._tool_profession_visible(db, actor, row['asset']):
            return False
        if self.scrap_approver(actor) and row['outcome'] in {'scrap','scrapped','rejected'} and self._scrap_votes(db, row['id']):
            return True
        return can_scope(actor, row['scope']) and (self.administrator(actor) or self.eligible(db, actor, row, leaders=leaders)
                 or self.owns_workspace_item(actor, row)
                 or actor['id'] == row['manager'] and actor.get('category') == 'manager'
                 or tool_result_notices.current_participant(db, row['id'], actor))

    @staticmethod
    def owns_workspace_item(actor, row):
        return ('workspace_direct' in row.keys() and row['workspace_direct'] and row['owner'] == actor['id']
                and can_scope(actor, row['scope']))

    @staticmethod
    def scrap_approver(actor):
        number = str(actor.get('employee_no') or '')
        return number if (SCRAP_APPROVERS.get(number) == actor.get('name') and number
                          and not actor.get('inactive') and not actor.get('explicit_disabled')
                          and not actor.get('_tool_impersonation')) else ''

    @staticmethod
    def _queue_scrap_votes(db, order_id, revision):
        db.executemany('INSERT OR IGNORE INTO tool_scrap_votes(order_id,request_revision,employee_no) VALUES(?,?,?)',
                       [(order_id, revision, number) for number in SCRAP_APPROVERS])

    @staticmethod
    def _scrap_votes(db, order_id):
        return db.execute('''SELECT * FROM tool_scrap_votes WHERE order_id=? AND request_revision=(
            SELECT MAX(request_revision) FROM tool_scrap_votes WHERE order_id=?) ORDER BY employee_no''',
            (order_id, order_id)).fetchall()

    def _work(self, db, actor, identity):
        self.access(actor)
        row = db.execute('SELECT * FROM tool_work_orders WHERE id=?', (identity,)).fetchone()
        if not row or not self.visible(db, actor, row):
            raise RiskError('工单不存在或当前账号无权查看。', 404)
        return row

    def work_info(self, db, actor, row):
        eligible = self.eligible(db, actor, row)
        open_order = not row['submitted_at'] and row['outcome'] != 'cancelled'
        review = db.execute('SELECT status,note FROM tool_work_reviews WHERE order_id=?', (row['id'],)).fetchone()
        awaiting_review = bool(review and review['status'] == 'pending')
        mine = self.owns_workspace_item(actor, row) or eligible and (
            row['owner'] == actor['id'] or full_access(actor) and bool(row['owner']))
        refill = bool(review and review['status'] == 'rejected' and can_scope(actor, row['scope'])
                      and tool_result_notices.current_participant(db, row['id'], actor, refill=True))
        result = {key: row[key] for key in ('id', 'month', 'scope', 'kind', 'due', 'revision', 'owner_name', 'submitted_at',
                                            'outcome', 'report_name', 'actual', 'reason', 'resolution', 'scrap_qty',
                                            'repair_started_at', 'resolved_at')}
        result_label, tool_status_label = tool_ledger_status(row)
        votes = self._scrap_votes(db, row['id']) if row['outcome'] in {'scrap', 'scrapped', 'rejected'} else []
        voter = self.scrap_approver(actor)
        sync = [{'label': DESTINATIONS[job['dest']], 'state': 'done' if job['synced'] == job['revision'] else 'pending',
                 'error': job['error'], 'verifying': bool(job['attempted_at']) and not job['remote_id']} for job in db.execute(
                    'SELECT dest,revision,synced,error,attempted_at,remote_id FROM tool_work_sync WHERE order_id=?', (row['id'],))]
        asset = json.loads(row['asset'])
        meta = json.loads(row['inspection_meta'])
        if 'confirmed_asset_ids' in meta:
            meta['confirmed_asset_ids'] = [asset['id']]
        admin = self.is_building_leader(db, actor, row['scope']) or self.administrator(actor)
        workspace = db.execute('SELECT session_id FROM tool_workspace_items WHERE order_id=?', (row['id'],)).fetchone()
        deletion = self._tool_delete_job(db, row['id'])
        return result | {'tool_name': asset['name'], 'location': asset['location'], 'model': asset['model'],
                         'profession': self._tool_profession(db, asset),
                         'result_label': result_label, 'tool_status_label': tool_status_label,
                         'from_repair': bool(row['repair_started_at']),
                         'scrap_approvals': [{'name': SCRAP_APPROVERS[vote['employee_no']], 'decision': vote['decision'],
                                             'at': vote['at'], 'note': vote['note']} for vote in votes],
                         'quantity': asset['quantity'], 'supervisor_assigned': bool(row['supervisor']),
                         'assigned_to_me': row['supervisor'] == actor['id'] and eligible,
                         'status': 'cancelled' if row['outcome'] == 'cancelled' else 'review_pending' if awaiting_review else 'pending' if open_order else 'submitted',
                         'can_restore': admin and self.can_restore_order(row), 'inspection': meta,
                         'inspection_expires_on': inspection_end(asset, row['actual'], meta) if row['kind'] == 'external' else '',
                         'review_note': review['note'] if review else '',
                         'workspace_id': workspace['session_id'] if workspace else '',
                         'deletion_pending': bool(deletion), 'deletion_error': deletion['error'] if deletion else '',
                         'asset_id': asset['id'],
                         'can_review': awaiting_review and self.workspace_can_review(db, actor, row),
                         'can_delete': (open_order and not row['outcome'] and not awaiting_review and not sync
                                        and row['month'] == clock().strftime('%Y-%m')
                                        and (self.is_building_leader(db, actor, row['scope']) or self.administrator(actor))),
                         'can_claim': open_order and not awaiting_review and not row['owner'] and eligible,
                         'can_edit': open_order and not awaiting_review and (mine or refill),
                         'can_release': open_order and not awaiting_review and not workspace and bool(row['owner']) and self.administrator(actor),
                         'can_repair': row['outcome'] == 'repair' and (self.is_building_leader(db, actor, row['scope']) or self.administrator(actor)),
                         'can_approve': row['outcome'] == 'scrap' and any(
                             vote['employee_no'] == voter and not vote['decision'] for vote in votes), 'sync': sync}

    def _can_remove_followup(self, db, actor, row, sync):
        manager = self.administrator(actor) or self.is_building_leader(db, actor, row['scope'])
        closed = row['outcome'] in {'repaired', 'scrapped', 'rejected'}
        return (row['outcome'] in {'repair', 'scrap', 'repaired', 'scrapped', 'rejected'} and row['submitted_at']
                and bool(sync) and all(job['state'] == 'done' for job in sync)
                and can_scope(actor, row['scope'])
                and (manager or closed and self.owns_workspace_item(actor, row)))

    def remove_followup(self, actor, identity, revision):
        with self._workspace_open_lock, self.connect(True) as db:
            row = self._work(db, actor, identity)
            if row['ledger_deleted_at']:
                return {'deleted': True}
            info = self.work_info(db, actor, row)
            if not self._can_remove_followup(db, actor, row, info['sync']):
                raise RiskError('仅可删除已核验归档且获授权的办理记录。', 409)
            self.check_revision(row, revision)
            return self._queue_tool_ledger_delete(db, actor, identity)

    def list(self, actor, month='', *, followups_only=False):
        self.access(actor)
        if not self.available_to(actor):
            raise RiskError('当前账号没有工具管理权限。', 403)
        current = clock().strftime('%Y-%m')
        month = month_key(month or current)
        with self.connect() as db:
            db.execute('BEGIN')
            followup = "(outcome IN ('repair','scrap','scrapped','rejected') OR repair_started_at<>'')"
            selection = followup if followups_only else f"(month=? OR {followup} OR (?=? AND month<? AND submitted_at IS NULL AND outcome=''))"
            rows = db.execute(f"""SELECT id,month,scope,kind,due,asset,supervisor,owner,owner_name,revision,actual,outcome,
                submitted_at,manager,scrap_qty,reason,resolution,report_name,inspection_meta,
                repair_started_at,resolved_at,workspace_direct,{followup} AS is_followup FROM tool_work_orders
                WHERE ledger_deleted_at='' AND {selection}
                ORDER BY month DESC,scope,due,kind""", () if followups_only else (month, month, current, current))
            hidden_followups = {row[0] for row in db.execute('SELECT order_id FROM tool_work_audit WHERE action=?', (HIDE_FOLLOWUP,))}
            visible, followups = [], []
            for row in rows:
                if followups_only and row['id'] in hidden_followups:
                    continue
                if not self.visible(db, actor, row):
                    continue
                info = self.work_info(db, actor, row)
                visible.append(info)
                if row['id'] not in hidden_followups and row['is_followup']:
                    followups.append(info | {'can_remove_followup': bool(self._can_remove_followup(db, actor, row, info['sync']))})
            admin = self.administrator(actor)
            all_scopes = admin and all(can_scope(actor, scope) for scope in BUILDINGS)
            archive = db.execute('SELECT created_at,needs_refresh FROM tool_work_archives WHERE month=?', (month,)).fetchone()
            templates = self.list_templates(db, admin)
            board = {'month': month, 'followups': followups, 'can_create_orders': bool(self.order_creation_scopes(db, actor)),
                     'templates': templates, 'can_manage_templates': admin, 'can_download_month': all_scopes,
                     'archived_at': archive[0] if archive and all_scopes else None,
                     'inventory_at': self.state(db, 'inventory_at'), 'inventory_error': self.state(db, 'inventory_error'),
                     'actor_name': actor['name']}
            if followups_only:
                return board
            month_orders = [row for row in visible if row['month'] == month]
            carryovers = [row for row in visible if row['month'] < month and row['status'] in ('pending','review_pending')]
            waiting_sync = sum(any(job['state'] != 'done' for job in row['sync']) for row in month_orders)
            waiting_work = sum(row['status'] in ('pending', 'review_pending') for row in month_orders)
            archive_status = 'none'
            plan_count = None
            if archive and all_scopes:
                archive_status = 'snapshot'
                if (month == current and not carryovers and not waiting_sync and not waiting_work and not archive['needs_refresh']
                        and self.state(db, 'inventory_at') and not self.state(db, 'inventory_error')):
                    plan_count = sum(len(self.planned_kinds(db, self.effective(raw), clock().date(), allow_reset=True))
                                     for raw in db.execute('SELECT * FROM tool_inventory WHERE active=1'))
                    if plan_count == 0:
                        archive_status = 'settled'
            return {**board, 'orders': month_orders, 'carryovers': carryovers,
                    'plan_count': plan_count, 'waiting_sync': waiting_sync, 'archive_status': archive_status,
                    'archive_updating': bool(archive and archive['needs_refresh'] and all_scopes)}

    def detail(self, actor, identity):
        with self.connect() as db:
            row = self._work(db, actor, identity)
            records = [{**record, 'template': self.template_info(self._template(db, record['template_id'], record['version']))}
                       for record in json.loads(row['records'])]
            history = [dict(entry) for entry in db.execute(
                'SELECT action,name,at,detail FROM tool_work_audit WHERE order_id=? ORDER BY id', (identity,))]
            review = db.execute('SELECT * FROM tool_work_reviews WHERE order_id=?', (identity,)).fetchone()
            draft = json.loads(review['payload']) if review and review['status']=='pending' else json.loads(row['draft'])
            return self.work_info(db, actor, row) | {'records': records, 'actor_name': actor['name'],
                                                   'result_notice': tool_result_notices.pending_labels(db, [identity]).get(identity, ''),
                                                   'history': history, 'draft': draft}

    @staticmethod
    def audit(db, identity, actor, action, detail=''):
        db.execute('INSERT INTO tool_work_audit(order_id,action,actor,name,at,detail) VALUES(?,?,?,?,?,?)',
                   (identity, action, actor['id'], actor['name'], clock().isoformat(timespec='seconds'), detail))

    @staticmethod
    def enqueue(db, identity, *destinations):
        if destinations:
            db.execute("""INSERT INTO tool_work_sync(order_id,dest) VALUES(?,'maintenance')
                ON CONFLICT(order_id,dest) DO UPDATE SET revision=revision+1,error='',next_try=0""", (identity,))

    def attach(self, actor, identity, revision, name, data):
        name = report_file(name, data)
        with self.connect(True) as db:
            row = self._work(db, actor, identity)
            info = self.work_info(db, actor, row)
            if info['workspace_id']:
                raise RiskError('该工单使用原表办理，请打开原表继续。', 409)
            if row['kind'] != 'external' or not info['can_edit']:
                raise RiskError('仅已领取的送检工单可上传报告。', 403)
            if row['report_name'] == name and row['report'] == data:
                return info
            self.check_revision(row, revision)
            db.execute('UPDATE tool_work_orders SET report_name=?,report=?,revision=revision+1 WHERE id=?',
                       (name, data, identity))
            self.audit(db, identity, actor, '上传送检报告', name)
            return self.work_info(db, actor, self._work(db, actor, identity))

    def report_attachment(self, actor, identity):
        with self.connect() as db:
            row = self._work(db, actor, identity)
            self._check_order_report_scope(db, actor, row)
            _, name, content = self._workspace_order_report(db, row)
            if row['kind'] != 'external' or not content:
                raise RiskError('没有可查看的送检报告。', 404)
            return name, content

    @staticmethod
    def check_revision(row, revision):
        if type(revision) is not int or revision != row['revision']:
            raise RiskError('工单已变化，请重新打开核对后再操作。', 409)

    def action(self, actor, identity, action, body, *, require_report_check=False):
        if action == 'remove-followup':
            return self.remove_followup(actor, identity, body.get('revision'))
        with self.connect(True) as db:
            row = self._work(db, actor, identity)
            if row['ledger_deleted_at'] or self._tool_delete_job(db, identity):
                raise RiskError('该办理记录正在删除或已从飞书台账移除。', 409)
            if action in {'approve', 'reject'}:
                return self._decide_scrap(db, row, actor, action, body)
            info = self.work_info(db, actor, row)
            if action in {'submit', 'review-approve'} and self._workspace_legacy_overlaps(db, row['asset_id'], row['kind'], row['month']):
                raise RiskError('旧工作台批次可能已归档，请先核对原台账回执。', 409)
            if info['workspace_id'] and action in {'draft', 'submit', 'review-approve', 'review-reject'}:
                raise RiskError('该工单使用原表办理，请打开原表继续。', 409)
            submit_key = digest({k: v for k, v in body.items() if k != 'revision'}) if action == 'submit' else ''
            pending = db.execute('SELECT * FROM tool_work_reviews WHERE order_id=?', (identity,)).fetchone()
            if action in {'review-approve','review-reject'} and pending and pending['reviewer']==actor['id']:
                expected = 'approved' if action=='review-approve' else 'rejected'
                if pending['status']==expected and pending['note']==text(body.get('reason',''),1000):
                    return info
            if action == 'submit' and pending and pending['status'] == 'pending' and row['owner'] == actor['id'] and row['submit_key'] == submit_key:
                return info
            if action == 'claim' and info['can_edit'] or (action == 'submit' and row['submitted_at']
                    and row['owner'] == actor['id'] and row['submit_key'] == submit_key):
                return info
            self.check_revision(row, body.get('revision'))
            now = clock().isoformat(timespec='seconds')
            updates, dests, note = {}, (), ''
            reviewing = action == 'review-approve'
            if action in {'review-approve', 'review-reject'}:
                if not info['can_review']:
                    raise RiskError('仅本楼楼长可审核待审核的自检工单。', 403)
                note = text(body.get('reason', ''), 1000, action == 'review-reject')
                if action == 'review-reject':
                    db.execute("UPDATE tool_work_reviews SET status='rejected',reviewer=?,reviewed_at=?,note=? WHERE order_id=?", (actor['id'],now,note,identity))
                    saved=json.loads(pending['payload'])
                    draft={key:saved.get(key) for key in ('outcome','reason','quantity')}
                    db.execute('UPDATE tool_work_orders SET draft=?,revision=revision+1 WHERE id=?', (dumps(draft),identity))
                    self.audit(db, identity, actor, '驳回自检审核', note)
                    tool_result_notices.queue_result(db, row, 'rejected', actor, now, note)
                    return self.work_info(db, actor, self._work(db, actor, identity))
                body = json.loads(pending['payload'])
                action = 'submit'
                submit_key = row['submit_key']
            if action == 'submit' and row['kind'] == 'self' and not reviewing and info['can_edit']:
                records = self._records(db, body.get('records'), json.loads(row['records']), submit=True)
                for entry in records:
                    entry.update(reviewer='', reviewed_at='')
                body = {**body, 'records': records}
                outcome = body.get('outcome')
                if outcome not in ('normal','repair','scrap'):
                    raise RiskError('请选择工具状态。')
                if outcome == 'normal' and any('否' in item['checks'] for item in records):
                    raise RiskError('检查结果含未通过项，请核对工具状态。')
                if outcome == 'scrap': self.scrap_request(db, row, body)
                if outcome == 'repair': text(body.get('reason'), 1000, True)
                if any(item['checked_at'][:10] > now[:10] for item in records):
                    raise RiskError('实际检查日期不能晚于今天。')
                db.execute("""INSERT INTO tool_work_reviews(order_id,status,payload,submitted_by,submitted_at)
                    VALUES(?,'pending',?,?,?) ON CONFLICT(order_id) DO UPDATE SET status='pending',payload=excluded.payload,
                    submitted_by=excluded.submitted_by,submitted_at=excluded.submitted_at,reviewer='',reviewed_at='',note=''""",
                    (identity,dumps(body),actor['id'],now))
                db.execute("UPDATE tool_work_orders SET records=?,submit_key=?,revision=revision+1 WHERE id=?", (dumps(records),submit_key,identity))
                self.audit(db, identity, actor, '提交自检待审核')
                return self.work_info(db, actor, self._work(db, actor, identity))
            if action == 'claim' and info['can_claim']:
                updates = {'owner': actor['id'], 'owner_name': actor['name']}
                label = '领取工单'
            elif action == 'release' and info['can_release']:
                updates = {'owner': '', 'owner_name': ''}
                label = '释放领取'
            elif action in {'draft', 'submit'} and (info['can_edit'] or reviewing):
                if row['kind'] == 'self':
                    records = self._records(db, body.get('records'), json.loads(row['records']), submit=action == 'submit')
                    if reviewing:
                        for entry in records:
                            entry.update(reviewer=actor['name'],reviewed_at=now[:16])
                    updates['records'] = dumps(records)
                if action == 'draft' and row['kind'] == 'self':
                    label = '保存草稿'
                    draft_outcome, draft_qty = body.get('outcome'), body.get('quantity')
                    updates['draft'] = dumps({'outcome': draft_outcome if draft_outcome in ('normal', 'repair', 'scrap') else '',
                        'quantity': draft_qty if type(draft_qty) is int and draft_qty > 0 else 1,
                        'reason': text(body.get('reason', ''), 1000)})
                elif action == 'submit':
                    updates.update(submitted_at=now, submit_key=submit_key, draft='{}')
                    if full_access(actor) and not reviewing:updates.update(owner=actor['id'],owner_name=actor['name'])
                    label = '提交工单'
                    if row['kind'] == 'external':
                        if not row['report']:
                            raise RiskError('请先上传送检报告。')
                        updates['actual'] = date_value(body.get('actual'), required=True)
                        if updates['actual'] > now[:10]:
                            raise RiskError('实际检测日期不能晚于今天。')
                        updates['inspection_meta'] = dumps(inspection_meta(body, [json.loads(row['asset'])],
                            updates['actual'], required=require_report_check))
                        dests = ('inspection',)
                    else:
                        outcome = body.get('outcome')
                        if outcome not in ('normal', 'repair', 'scrap'):
                            raise RiskError('请选择工具状态。')
                        if outcome == 'normal' and any('否' in item['checks'] for item in records):
                            raise RiskError('检查结果含未通过项，请核对工具状态。')
                        updates.update(outcome=outcome, actual=max(item['checked_at'][:10] for item in records))
                        if outcome == 'scrap':
                            updates |= self.scrap_request(db, row, body)
                            dests = ('scrap', 'change')
                        elif outcome == 'repair':
                            updates['reason'] = text(body.get('reason'), 1000, True)
                            updates['repair_started_at'] = now
                            dests = ('repair', 'change')
                        else:
                            dests = ('maintenance',)
                else:
                    raise RiskError('送检报告已单独保存，请直接提交。')
            elif action in {'repaired', 'repair-scrap'} and info['can_repair']:
                note = text(body.get('reason'), 1000, True)
                updates = {'resolution': note, 'outcome': 'repaired' if action == 'repaired' else 'scrap',
                           'resolved_at': now, 'repair_started_at': row['repair_started_at'] or row['submitted_at']}
                label = '检修后合格' if action == 'repaired' else '检修后报废'
                dests = ('repair', 'change')
                if action == 'repair-scrap':
                    updates |= self.scrap_request(db, row, body)
                    dests += ('scrap',)
            else:
                raise RiskError('当前工单状态或账号权限不允许此操作。', 409)
            if updates.get('actual', '') > now[:10]:
                raise RiskError('实际检查日期不能晚于今天。')
            sql = ','.join(f'{field}=?' for field in updates)
            db.execute(f'UPDATE tool_work_orders SET {sql},revision=revision+1 WHERE id=?',
                       (*updates.values(), identity))
            if updates.get('outcome') == 'scrap':
                self._queue_scrap_votes(db, identity, row['revision'] + 1)
            self.audit(db, identity, actor, label, note or updates.get('reason') or updates.get('scrap_reason', ''))
            if reviewing:
                db.execute("UPDATE tool_work_reviews SET status='approved',reviewer=?,reviewed_at=?,note=? WHERE order_id=?", (actor['id'],now,note,identity))
                self.audit(db, identity, actor, '通过自检审核', note)
            self.enqueue(db, identity, *dests)
            if reviewing:
                tool_result_notices.queue_result(db, row, updates['outcome'], actor, now, note)
            if action == 'repaired':
                tool_result_notices.queue_result(db, row, 'repaired', actor, now, note,
                    profession=self._tool_profession(db, json.loads(row['asset'])))
            if row['submitted_at'] or updates.get('submitted_at'):
                db.execute('UPDATE tool_work_archives SET needs_refresh=1 WHERE month=?', (row['month'],))
            return self.work_info(db, actor, self._work(db, actor, identity))

    def cancel_scrapped_siblings(self, db, row, actor):
        quantity = db.execute("""SELECT COALESCE(SUM(scrap_qty),0) FROM tool_work_orders
            WHERE asset_id=? AND outcome='scrapped'""", (row['asset_id'],)).fetchone()[0]
        if quantity < json.loads(row['asset'])['quantity']:
            return
        for sibling in db.execute("""SELECT * FROM tool_work_orders WHERE asset_id=?
            AND submitted_at IS NULL AND outcome=''""", (row['asset_id'],)).fetchall():
            workspace = self._workspace_for_order(db, sibling['id'])
            if workspace:
                self._workspace_release_order(db, actor, sibling, workspace['session_id'], '工具已全部报废')
            else:
                db.execute("""UPDATE tool_work_orders SET outcome='cancelled',resolution='工具已全部报废',
                    revision=revision+1 WHERE id=?""", (sibling['id'],))
                db.execute("UPDATE tool_work_reviews SET status='cancelled' WHERE order_id=? AND status='pending'", (sibling['id'],))
                self.audit(db, sibling['id'], actor, '取消工单', '工具已全部报废')

    def scrap_request(self, db, row, body):
        from .tool_review_cards import validated_photos

        prior = db.execute("""SELECT COALESCE(SUM(scrap_qty),0) FROM tool_work_orders
            WHERE asset_id=? AND outcome='scrapped'""", (row['asset_id'],)).fetchone()[0]
        quantity = body.get('quantity')
        if type(quantity) is not int or not 1 <= quantity <= json.loads(row['asset'])['quantity'] - prior:
            raise RiskError('报废数量不能超过该工具的剩余数量。')
        reason = text(body.get('reason'), 1000, True)
        photos = validated_photos(body.get('scrap_photos', []))
        return {'outcome': 'scrap', 'scrap_qty': quantity, 'scrap_reason': reason, 'scrap_photos': dumps(photos),
                'scrap_status': 'pending_pair', 'resolved_at': ''}

    def _decide_scrap(self, db, row, actor, action, body, *, result_batch=None):
        votes = self._scrap_votes(db, row['id'])
        vote = next((item for item in votes if item['employee_no'] == self.scrap_approver(actor)), None)
        if vote is None:
            raise RiskError('只有指定的两位经理可处理报废审批。', 403)
        request_revision = body.get('approval_round')
        if request_revision is not None and request_revision != vote['request_revision']:
            raise RiskError('报废审批请求已更新，请使用最新卡片。', 409)
        if vote['decision'] == action:
            return self.work_info(db, actor, row)
        if row['outcome'] != 'scrap' or vote['decision']:
            raise RiskError('本轮报废审批已处理，请查看当前记录。', 409)
        if request_revision is None:
            self.check_revision(row, body.get('revision'))
        note = text(body.get('reason', ''), 1000, action == 'reject')
        now = clock().isoformat(timespec='seconds')
        if action == 'approve':
            self._validate_scrap_approval(db, row)
        db.execute('''UPDATE tool_scrap_votes SET decision=?,at=?,note=?
            WHERE order_id=? AND request_revision=? AND employee_no=?''',
            (action, now, note, row['id'], vote['request_revision'], vote['employee_no']))
        self._finish_scrap(db, row, actor, action, now)
        tool_result_notices.queue_result(db, row, 'manager_' + action, actor, now, note, result_batch)
        self.audit(db, row['id'], actor, '通过报废审批' if action == 'approve' else '驳回报废审批', note)
        updated = db.execute('SELECT * FROM tool_work_orders WHERE id=?', (row['id'],)).fetchone()
        return self.work_info(db, actor, updated)

    def _validate_scrap_approval(self, db, row):
        self.scrap_request(db, row, {'quantity': row['scrap_qty'], 'reason': row['scrap_reason'],
                                     'scrap_photos': json.loads(row['scrap_photos'])})

    def _finish_scrap(self, db, row, actor, action, now):
        if action == 'reject':
            outcome, status = ('repair' if row['repair_started_at'] else 'rejected'), 'rejected'
        else:
            outcome, status = 'scrapped', 'approved'
        changed = db.execute("""UPDATE tool_work_orders SET outcome=?,scrap_status=?,resolved_at=?,revision=revision+1
            WHERE id=? AND outcome='scrap'""", (outcome, status, now, row['id']))
        if not changed.rowcount:
            return
        if action == 'approve':
            self.cancel_scrapped_siblings(db, row, actor)
        self.enqueue(db, row['id'], 'maintenance')
        db.execute('UPDATE tool_work_archives SET needs_refresh=1 WHERE month=?', (row['month'],))

    def _finish_existing_scrap_approvals(self):
        # The old workflow kept a confirmed manager's vote while the order was still pending.
        with self.connect(True) as db:
            waiting = db.execute("""SELECT w.*, v.employee_no, v.at AS vote_at FROM tool_work_orders w
                JOIN tool_scrap_votes v ON v.order_id=w.id
                WHERE w.outcome='scrap' AND w.ledger_deleted_at='' AND v.decision='approve'
                  AND NOT EXISTS (SELECT 1 FROM tool_ledger_deletions d WHERE d.receipt_key=w.id)
                  AND v.request_revision=(SELECT MAX(request_revision) FROM tool_scrap_votes WHERE order_id=w.id)
                ORDER BY v.at,w.id""").fetchall()
            for row in waiting:
                name = SCRAP_APPROVERS.get(row['employee_no'])
                receipt = db.execute("""SELECT actor FROM tool_work_audit
                    WHERE order_id=? AND name=? AND action='通过报废审批' AND at>=? ORDER BY id LIMIT 1""",
                    (row['id'], name, row['vote_at'])).fetchone()
                if not receipt or not receipt['actor']:
                    continue
                try:
                    self._validate_scrap_approval(db, row)
                except RiskError:
                    continue
                self._finish_scrap(db, row, {'id': receipt['actor'], 'name': name}, 'approve',
                                   clock().isoformat(timespec='seconds'))

    def scrap_review_batch(self, actor, entries, action, note, *, card_receipt=''):
        self.access(actor)
        approver = self.scrap_approver(actor)
        if not approver:
            raise RiskError('只有指定的两位经理可处理报废审批。', 403)
        reviewed = 0
        result_batch = uuid.uuid4().hex
        with self.connect(True) as db:
            if card_receipt:
                count = self._card_review_count(db, card_receipt)
                if count is not None:
                    return count
            for entry in entries:
                row = db.execute('SELECT * FROM tool_work_orders WHERE id=?', (entry['order'],)).fetchone()
                if (not row or row['ledger_deleted_at'] or self._tool_delete_job(db, row['id'])
                        or not self.visible(db, actor, row)):
                    continue
                vote = next((vote for vote in self._scrap_votes(db, row['id'])
                             if vote['employee_no'] == approver), None)
                if not vote or vote['request_revision'] != entry['revision']:
                    continue
                if row['outcome'] != 'scrap' or vote['decision']:
                    continue
                result = self._decide_scrap(db, row, actor, action,
                                            {'approval_round': entry['revision'], 'reason': note}, result_batch=result_batch)
                reviewed += int(action == 'reject' or result['outcome'] == 'scrapped')
            self._save_card_review_count(db, card_receipt, reviewed)
        return reviewed

    def sync_one(self):
        now = int(time.time())
        lease = uuid.uuid4().hex
        with self.connect(True) as db:
            task = db.execute("""SELECT sync.* FROM tool_work_sync sync
                WHERE dest='maintenance' AND synced<revision AND next_try<=? AND lease_until<=?
                  AND NOT EXISTS (SELECT 1 FROM tool_ledger_deletions d WHERE d.receipt_key=sync.order_id)
                  AND NOT EXISTS (SELECT 1 FROM tool_workspace_items own
                    JOIN tool_workspace_items sibling ON sibling.session_id=own.session_id
                    JOIN tool_work_sync active ON active.order_id=sibling.order_id
                    JOIN tool_work_orders work ON work.id=own.order_id
                    WHERE own.order_id=sync.order_id AND work.kind='external'
                      AND active.order_id<>sync.order_id AND active.lease_until>?)
                ORDER BY next_try,order_id,dest LIMIT 1""", (now, now, now)).fetchone()
            if not task:
                return False
            job = dict(task)
            identity, dest = job['order_id'], job['dest']
            db.execute('UPDATE tool_work_sync SET lease=?,lease_until=? WHERE order_id=? AND dest=?',
                       (lease, now + 600, identity, dest))
            row = db.execute('SELECT * FROM tool_work_orders WHERE id=?', (identity,)).fetchone()
            linked = self._workspace_for_order(db, identity)
            external = row and row['kind'] == 'external'
            if linked and external:
                _, report_name, report = self._workspace_order_report(db, row)
                row = dict(row) | {'report_name': report_name, 'report': report}
            job.update(verify_write=True, unified_ledger=True)
            if row and row['outcome'] in {'scrap', 'scrapped', 'rejected', 'repair'}:
                job['scrap_votes'] = [dict(vote) for vote in self._scrap_votes(db, identity)]
            if linked and external and not job['file_token']:
                job['file_token'] = db.execute('SELECT file_token FROM tool_workspace_sessions WHERE id=?',
                                               (linked['session_id'],)).fetchone()[0]
            if row and row['kind']=='self':
                records=json.loads(row['records'])
                job['record_entries']=[(entry,dict(self._template(db,entry['template_id'],entry['version']))) for entry in records]

        def save_file(token):
            with self.connect(True) as db:
                update = db.execute('UPDATE tool_work_sync SET file_token=? WHERE order_id=? AND dest=? AND lease=?',
                                    (token, identity, dest, lease))
                if not update.rowcount:
                    raise RiskError('原工单同步租约已失效。', 409)
                if linked and external:
                    db.execute('UPDATE tool_workspace_sessions SET file_token=? WHERE id=?', (token, linked['session_id']))

        def save_attempt(attempt):
            with self.connect(True) as db:
                if not db.execute('UPDATE tool_work_sync SET attempted_at=? WHERE order_id=? AND dest=? AND lease=? AND attempted_at=0',
                                  (attempt, identity, dest, lease)).rowcount:
                    raise RiskError('原工单同步租约已失效。', 409)

        if job.get('verify_write'):
            job['save_attempt'] = save_attempt
            def save_candidate(record_id):
                with self.connect(True) as db:
                    if not db.execute("""UPDATE tool_work_sync SET candidate_id=?
                        WHERE order_id=? AND dest=? AND lease=? AND candidate_id IN ('',?)""",
                        (record_id, identity, dest, lease, record_id)).rowcount:
                        raise RiskError('飞书写入编号与原任务不一致。', 409)
            job['save_candidate'] = save_candidate

        try:
            entries=job.get('record_entries') or []
            if row['report'] and row['kind']=='self':
                job['record_name'], job['record_content'] = row['report_name'], row['report']
            elif entries:
                if len(entries)==1:
                    entry,template=entries[0]
                    job['record_name']='自检记录单.xlsx'
                    job['record_content']=fill_template(template['content'],json.loads(template['schema']),entry,row['scope'])
                else:
                    output=io.BytesIO()
                    with ZipFile(output,'w',ZIP_DEFLATED) as archive:
                        for index,(entry,template) in enumerate(entries,1):
                            archive.writestr(f'{index:02d}-自检记录单.xlsx',fill_template(template['content'],json.loads(template['schema']),entry,row['scope']))
                    job['record_name']='自检记录单.zip';job['record_content']=output.getvalue()
            remote_id = self.cloud.write(dest, row, json.loads(row['asset']), job, self.person_for, save_file)
        except Exception as exc:
            from .risk_inspection_cloud import CloudRejected

            if isinstance(exc, CloudRejected) and exc.provider_code == 1254043 and job['remote_id']:
                try:
                    exists = self.cloud.ledger_exists(dest, job['remote_id'], f'{identity}/{dest}')
                except Exception:
                    exists = True
                if not exists:
                    with self.connect(True) as db:
                        if db.execute('SELECT 1 FROM tool_work_sync WHERE order_id=? AND dest=? AND lease=?',
                                      (identity, dest, lease)).fetchone():
                            self._confirm_tool_ledger_deleted(db, {'order_id': identity, 'session_id': '',
                                'asset_id': row['asset_id']}, {'id': 'system', 'name': '飞书台账'})
                    return True
            error = str(exc) if isinstance(exc, RiskError) else '飞书同步结果未确认，将重试原工单。'
            with self.connect(True) as db:
                db.execute("""UPDATE tool_work_sync SET lease='',lease_until=0,
                    error=CASE WHEN revision=? THEN ? ELSE error END,
                    next_try=CASE WHEN revision=? THEN ? ELSE next_try END
                    WHERE order_id=? AND dest=? AND lease=?""",
                           (job['revision'], error, job['revision'], int(time.time()) + 60, identity, dest, lease))
        else:
            with self.connect(True) as db:
                db.execute("""UPDATE tool_work_sync SET remote_id=?,synced=?,error='',next_try=0,lease='',lease_until=0,
                    attempted_at=0,candidate_id='' WHERE order_id=? AND dest=? AND lease=?""",
                    (remote_id, job['revision'], identity, dest, lease))
        return True

    def package_work(self, db, month, rows, output):
        manifest = []
        shared_reports = {}
        written = set()
        with ZipFile(output, 'w', ZIP_DEFLATED) as archive:
            for row in rows:
                folder = f'{row["scope"]}楼/{KINDS[row["kind"]]}/{row["id"]}'
                files = []
                for index, entry in enumerate(json.loads(row['records']), 1):
                    if not row['submitted_at']:
                        break
                    template = self._template(db, entry['template_id'], entry['version'])
                    safe = re.sub(r'[\\/:*?"<>|\x00-\x1f]', '_', template['name'])
                    name = f'{folder}/{index:02d}-{safe}.xlsx'
                    archive.writestr(name, fill_template(template['content'], json.loads(template['schema']), entry, row['scope']))
                    files.append(name)
                if row['submitted_at']:
                    shared, report_name, report = self._workspace_order_report(db, row, shared_reports)
                    if report:
                        name = f'送检报告/{shared}/{report_name}' if shared else f'{folder}/{report_name}'
                        if name not in written:
                            archive.writestr(name, report)
                            written.add(name)
                        files.append(name)
                manifest.append({'id': row['id'], 'tool': json.loads(row['asset'])['name'], 'scope': row['scope'],
                    'type': KINDS[row['kind']], 'due': row['due'], 'actual': row['actual'],
                    'outcome': OUTCOMES.get(row['outcome'], '已提交' if row['submitted_at'] else '已取消'),
                    'submitted_at': row['submitted_at'], 'submitted_by': row['owner_name'], 'files': files,
                    **({'inspection': json.loads(row['inspection_meta'])} if row['kind'] == 'external' else {})})
            archive.writestr('归档清单.json', dumps({'month': month, 'orders': manifest}).encode())

    def archive_ready(self):
        self.archive_dir.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            ready = db.execute("""SELECT month FROM tool_work_orders WHERE month NOT IN(
                SELECT month FROM tool_work_archives WHERE needs_refresh=0)
                GROUP BY month HAVING SUM(submitted_at IS NOT NULL)>0
                  AND SUM(submitted_at IS NULL AND outcome<>'cancelled')=0
                  AND NOT EXISTS (SELECT 1 FROM tool_work_orders work JOIN tool_work_sync sync ON sync.order_id=work.id
                    WHERE work.month=tool_work_orders.month AND sync.synced<sync.revision)
                ORDER BY month LIMIT 1""").fetchone()
            if not ready:
                return
            month = ready[0]
        signature_sql = 'SELECT id,revision FROM tool_work_orders WHERE month=? ORDER BY scope,id'
        with NamedTemporaryFile(dir=self.archive_dir, suffix='.zip.tmp', delete=False) as temporary:
            path = self.archive_dir / os.path.basename(temporary.name)
        try:
            with self.connect() as db:
                signature = db.execute(signature_sql, (month,)).fetchall()
                rows = db.execute('SELECT * FROM tool_work_orders WHERE month=? ORDER BY scope,id', (month,))
                self.package_work(db, month, rows, path)
            with self.connect(True) as db:
                actual = db.execute(signature_sql, (month,)).fetchall()
                pending = db.execute("""SELECT 1 FROM tool_work_orders work WHERE month=? AND
                    ((submitted_at IS NULL AND outcome<>'cancelled') OR EXISTS (
                        SELECT 1 FROM tool_work_sync sync
                        WHERE sync.order_id=work.id AND sync.synced<sync.revision
                    )) LIMIT 1""", (month,)).fetchone()
                if actual == signature and not pending and not db.execute(
                        'SELECT 1 FROM tool_work_archives WHERE month=? AND needs_refresh=0', (month,)).fetchone():
                    os.replace(path, self.archive_dir / f'{month}.zip')
                    db.execute('''INSERT INTO tool_work_archives(month,created_at,needs_refresh) VALUES(?,?,0)
                        ON CONFLICT(month) DO UPDATE SET created_at=excluded.created_at,needs_refresh=0''',
                        (month, clock().isoformat(timespec='seconds')))
        finally:
            path.unlink(missing_ok=True)

    def download(self, actor, month='', identity=''):
        self.access(actor)
        with self.connect() as db:
            if identity:
                row = self._work(db, actor, identity)
                if not row['submitted_at']:
                    raise RiskError('工单尚未提交。', 409)
                self._check_order_report_scope(db, actor, row)
                output = io.BytesIO()
                self.package_work(db, row['month'], [row], output)
                return output.getvalue()
            if not self.administrator(actor) or not all(can_scope(actor, scope) for scope in BUILDINGS):
                raise RiskError('当前账号无权下载跨楼栋归档。', 403)
            row = db.execute('SELECT 1 FROM tool_work_archives WHERE month=?', (month_key(month),)).fetchone()
            if not row:
                raise RiskError('当月归档尚未生成。', 409)
            archive = self.archive_dir / f'{month}.zip'
            if not archive.is_file():
                raise RiskError('本地归档文件缺失，请联系管理员。', 503)
            return archive
