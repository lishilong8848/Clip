import io
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from unittest import TestCase
from zipfile import ZipFile

from bin.test_tool_self_check import actor
from bin.lan_bitable_template_portal.risk_inspection import RiskError, RiskInspections
from bin.lan_bitable_template_portal.tool_management import ToolManagement, clock
from bin.lan_bitable_template_portal.tool_management_cloud import DETAIL, INVENTORY, KEY, LEDGER_FIELDS, LEDGER_SELECTS, STATE, TABLES, ToolCloud


class LedgerFixture:
    def __init__(self):
        self.assets = [{'id': f'recTool{index}', 'name': f'验收工具{index}', 'scope': 'A', 'location': '工具间',
                        'model': '测试型号', 'quantity': 2, 'retired': False, 'self_cycle': '每月' if index else '',
                        'external_cycle': '一年' if index == 0 else '', 'self_last': '', 'external_last': ''}
                       for index in range(4)]
        self.writes = []
        self.files = []
        self.deletions = []

    def inventory(self):
        return self.assets, {'A': ['ou_leader']}

    def write(self, dest, order, asset, job, person_for, save_file):
        self.writes.append((dest, order['outcome'], job['remote_id']))
        if job.get('record_content'):
            self.files.append((dest,job['record_name'],job['record_content']))
        return job['remote_id'] or 'rec' + dest

    def delete_ledger_record(self, dest, identity, key):
        self.deletions.append((dest, identity, key))


class ToolManagementTest(TestCase):
    def test_completed_followup_waits_for_verified_ledger_delete(self):
        scrap = self.submit_self(next(row for row in self.orders if row['kind'] == 'self'), 'scrap')
        identity = scrap['id']
        with self.assertRaises(RiskError):
            self.svc.action(self.leader, identity, 'remove-followup', {'revision': scrap['revision']})
        completed = self.svc.action(self.park, identity, 'approve', {'revision': scrap['revision']})
        body = {'revision': completed['revision']}
        with self.assertRaises(RiskError):
            self.svc.action(self.leader, identity, 'remove-followup', body)
        while self.svc.sync_one():
            pass
        with self.assertRaises(RiskError):
            self.svc.action(actor(scope='B', identity='outsider'), identity, 'remove-followup', body)
        self.assertTrue(next(row for row in self.svc.list(self.leader)['followups'] if row['id'] == identity)['can_remove_followup'])
        self.assertTrue(self.svc.action(self.leader, identity, 'remove-followup', body)['deletion_pending'])
        self.assertIn(identity, {row['id'] for row in self.svc.list(self.leader)['followups']})
        self.assertTrue(self.svc.tool_ledger_delete_one())
        self.assertTrue(self.svc.action(self.leader, identity, 'remove-followup', body)['deleted'])
        self.assertNotIn(identity, {row['id'] for row in self.svc.list(self.leader)['followups']})
        detail = self.svc.detail(self.leader, identity)
        self.assertEqual(detail['outcome'], 'scrapped')
        self.assertEqual(self.cloud.deletions, [('maintenance', 'recmaintenance', identity + '/maintenance')])
        self.assertFalse(detail['sync'])
        self.assertEqual(sum(row['action'] == '核验飞书工具台账已删除' for row in detail['history']), 1)

    def full_actor(self,name):
        return actor(scope='H',identity=name) | {'name':name,'level':'L4','category':'engineer',
             'modules':['tool_management'],'scope_rules':['H'],'_tool_management_full_access':True}

    def test_designated_people_can_manage_all_buildings_without_expanding_risk_permissions(self):
        from bin.lan_bitable_template_portal.risk_inspection import can_scope
        for name in ('李世龙','刘小杏'):
            who=self.full_actor(name)
            self.assertTrue(self.svc.available_to(who))
            board=self.svc.list(who)
            self.assertEqual(len(board['orders']),4)
            self.assertTrue(board['can_manage_templates'])
            self.assertTrue(board['can_download_month'])
            self.assertEqual(len(self.svc.inventory(who)['items']),4)
            self.assertTrue(all(row['can_claim'] for row in board['orders']))
            self.assertFalse(can_scope(who,'A'),'工具专用授权不能改变专项排查权限')
        ordinary=self.full_actor('李世龙') | {'modules':[], '_tool_management_full_access':False}
        with self.assertRaises(RiskError):self.svc.list(ordinary)

    def test_designated_people_can_handle_claimed_report_and_either_manager_can_approve_scrap(self):
        li=self.full_actor('李世龙');liu=self.full_actor('刘小杏')
        external=next(row for row in self.orders if row['kind']=='external')
        claimed=self.svc.action(self.leader,external['id'],'claim',{'revision':external['revision']})
        self.assertTrue(self.svc.detail(liu,external['id'])['can_edit'])
        attached=self.svc.attach(li,external['id'],claimed['revision'],'报告.pdf',b'%PDF-1.7\nfixture')
        body={'revision':attached['revision'],'actual':self.date}
        submitted=self.svc.action(liu,external['id'],'submit',body)
        self.assertEqual(submitted['owner_name'],'刘小杏')
        self.assertEqual(self.svc.action(liu,external['id'],'submit',body),submitted)
        self.assertEqual(self.svc.detail(li,external['id'])['history'][-1]['name'],'刘小杏')
        scrap=self.submit_self(next(row for row in self.orders if row['kind']=='self'),'scrap')
        self.assertFalse(self.svc.detail(li,scrap['id'])['can_approve'])
        self.assertFalse(self.svc.detail(liu,scrap['id'])['can_approve'])
        self.assertFalse(self.svc.detail(self.admin,scrap['id'])['can_approve'])
        with self.assertRaises(RiskError):
            self.svc.action(liu,scrap['id'],'approve',{'revision':scrap['revision']})
        first = self.svc.action(self.park, scrap['id'], 'approve', {'revision': scrap['revision']})
        self.assertEqual(first['outcome'], 'scrapped')
        self.assertEqual(self.svc.action(self.park, scrap['id'], 'approve', {'revision': scrap['revision']}), first)
        self.assertFalse(self.svc.detail(self.second_manager, scrap['id'])['can_approve'])
        with self.assertRaisesRegex(RiskError, '已处理'):
            self.svc.action(self.second_manager, scrap['id'], 'approve', {'revision': first['revision']})

    def test_concurrent_manager_approvals_update_the_order_and_queue_once(self):
        scrap = self.submit_self(next(row for row in self.orders if row['kind'] == 'self'), 'scrap')
        identity = scrap['id']
        with self.svc.connect() as db:
            sync_before = db.execute('SELECT revision FROM tool_work_sync WHERE order_id=?', (identity,)).fetchone()[0]
        barrier = Barrier(2, timeout=10)

        def approve(manager):
            barrier.wait()
            try:
                return self.svc.action(manager, identity, 'approve', {'revision': scrap['revision']})['outcome']
            except RiskError as exc:
                self.assertIn('已处理', str(exc))
                return 'already_processed'

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(approve, (self.park, self.second_manager)))
        self.assertCountEqual(results, ['scrapped', 'already_processed'])
        detail = self.svc.detail(self.leader, identity)
        self.assertEqual(detail['revision'], scrap['revision'] + 1)
        self.assertEqual([vote['decision'] for vote in detail['scrap_approvals']].count('approve'), 1)
        self.assertEqual([entry['action'] for entry in detail['history']].count('通过报废审批'), 1)
        with self.svc.connect() as db:
            sync_revisions = db.execute('SELECT revision FROM tool_work_sync WHERE order_id=?', (identity,)).fetchall()
        self.assertEqual([row[0] for row in sync_revisions], [sync_before + 1])

    def test_restart_finishes_an_existing_single_approval_and_keeps_its_vote(self):
        scrap = self.submit_self(next(row for row in self.orders if row['kind'] == 'self'), 'scrap')
        identity = scrap['id']
        with self.svc.connect(True) as db:
            decided_at = clock().isoformat(timespec='seconds')
            db.execute("""UPDATE tool_scrap_votes SET decision='approve',at=?,note='旧审批备注'
                         WHERE order_id=? AND employee_no=?""", (decided_at, identity, self.park['employee_no']))
            db.execute('UPDATE tool_work_orders SET revision=revision+1 WHERE id=?', (identity,))
            self.svc.audit(db, identity, self.park, '通过报废审批', '旧审批备注')
            self.svc.enqueue(db, identity, 'maintenance')
        while self.svc.sync_one():
            pass
        risk = RiskInspections(self.db_path, self.people.__getitem__)
        migrated = ToolManagement(risk, self.cloud)
        detail = migrated.detail(self.leader, identity)
        self.assertEqual(detail['outcome'], 'scrapped')
        self.assertEqual(detail['revision'], scrap['revision'] + 2)
        self.assertEqual([vote['decision'] for vote in detail['scrap_approvals']], ['approve', ''])
        self.assertEqual([entry['action'] for entry in detail['history']].count('通过报废审批'), 1)
        self.assertTrue(migrated.sync_one())
        self.assertEqual(self.cloud.writes[-1], ('maintenance', 'scrapped', 'recmaintenance'))
        restarted = ToolManagement(risk, self.cloud)
        self.assertEqual(restarted.detail(self.leader, identity), migrated.detail(self.leader, identity))
        self.assertFalse(restarted.sync_one())

    def test_full_access_requires_current_unique_directory_identity(self):
        from types import SimpleNamespace
        from bin.lan_bitable_template_portal.tool_management import trusted_full_access
        person={'id':'recLiu','name':'刘小杏','selectable':True,'login_ids':['ou_new']}
        snapshot={'schema':4,'app_id':'current','people':{'recLiu':person}}
        auth=SimpleNamespace(_account_read_state=lambda:None,_account_directory_provider=lambda:snapshot,current_feishu_app_id=lambda:'current')
        self.assertTrue(trusted_full_access(auth,'ou_new',person))
        self.assertFalse(trusted_full_access(auth,'ou_someone_else',person))
        self.assertFalse(trusted_full_access(auth,'ou_new',{}))
        self.assertFalse(trusted_full_access(auth,'ou_new',person|{'inactive':True}))
        snapshot['people']['duplicate']={**person,'id':'duplicate'}
        self.assertFalse(trusted_full_access(auth,'ou_new',person))
        del snapshot['people']['duplicate'];snapshot['app_id']='outdated'
        self.assertFalse(trusted_full_access(auth,'ou_new',person))

    def test_module_gate_opens_tools_without_granting_risk_writes(self):
        import asyncio
        from types import SimpleNamespace
        from unittest.mock import patch
        from starlette.requests import Request
        from bin.lan_bitable_template_portal.module_access import module_denial
        who=self.full_actor('刘小杏')
        session={'user':{'open_id':who['open_id'],'name':who['name']},'role':'user'}
        runtime=SimpleNamespace(tool_management=lambda:self.svc,risk_inspection_actor=lambda *_:who,
                                auth_manager=SimpleNamespace(public_user=lambda s:dict(s['user'])))
        controller=SimpleNamespace(_current_session=lambda _:session)
        def check(path,method='GET'):
            return asyncio.run(module_denial(Request({'type':'http','path':path,'query_string':b'','headers':[],
                        'method':method,'scheme':'http','server':('testserver',80)}),controller,runtime))
        with patch('bin.lan_bitable_template_portal.module_access.allowed_modules',return_value={'tool_management'}):
            self.assertIsNone(check('/api/tool-self-check'))
            self.assertIsNone(check('/api/tool-self-check/orders/fixture/submit','POST'))
            self.assertIsNone(check('/api/tool-self-check/inventory/people'))
            self.assertEqual(check('/api/risk-inspections/people').status_code,403)
            self.assertEqual(check('/api/risk-inspections/template','POST').status_code,403)

    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.admin = actor(identity='admin', admin=True)
        self.leader = actor() | {'category': 'supervisor', 'position': '楼长'}
        self.supervisor = actor(identity='professional') | {'category': 'supervisor', 'position': '专业主管'}
        self.park = actor(identity='manager', admin=True) | {
            'level': 'L2', 'category': 'manager', 'name': '梅冰冰', 'employee_no': '14258'}
        self.second_manager = actor(identity='secondmanager', admin=True) | {
            'level': 'L2', 'category': 'manager', 'name': '马进宇', 'employee_no': '18871'}
        self.people = {person['id']: person for person in (self.admin, self.leader, self.supervisor, self.park)}
        self.cloud = LedgerFixture()
        self.db_path = Path(temp.name) / 'tool.db'
        self.svc = ToolManagement(RiskInspections(self.db_path, self.people.__getitem__), self.cloud)
        self.svc.refresh()
        self.svc.configure(self.admin, 'park-manager', {'manager_id': 'manager'})
        self.svc.configure(self.admin, 'recTool0', {'revision': 0, 'supervisor': 'professional'})
        self.svc.schedule()
        self.svc.schedule()
        self.month = clock().strftime('%Y-%m')
        self.date = clock().date().isoformat()
        self.orders = self.svc.list(self.leader)['orders']
        self.template = self.svc.list(self.admin)['templates'][0]

    def test_assigning_responsible_person_keeps_order_and_supervisor(self):
        external = next(row for row in self.orders if row['kind'] == 'external')
        person = actor(identity='custodian') | {'name': '工具负责人'}
        other_building = actor(identity='other') | {'scope_rules': ['B']}
        self.people.update(custodian=person, other=other_building)
        asset = lambda: next(row for row in self.svc.inventory(self.admin)['items'] if row['id'] == 'recTool0')

        revision = asset()['revision']
        with self.assertRaises(RiskError):
            self.svc.configure(self.admin, 'recTool0', {'revision': revision, 'responsible_id': 'other'})
        with self.assertRaises(RiskError):
            self.svc.configure(person, 'recTool0', {'revision': revision, 'responsible_id': 'custodian'})
        self.svc.configure(self.admin, 'recTool0', {'revision': revision, 'responsible_id': 'custodian'})
        self.assertEqual(asset()['responsible_name'], '工具负责人')
        self.assertEqual(asset()['supervisor'], 'professional')
        routed = self.svc.list(self.supervisor)['orders']
        self.assertEqual([(row['id'], row['revision'], row['can_claim']) for row in routed],
                         [(external['id'], external['revision'], True)])
        self.assertFalse(self.svc.list(person)['orders'])
        with self.assertRaises(RiskError):
            self.svc.configure(self.admin, 'recTool0', {'revision': revision, 'responsible_id': ''})
        self.svc.configure(self.admin, 'recTool0', {'revision': asset()['revision'], 'responsible_id': ''})
        self.assertNotIn('responsible_id', asset())
        self.assertEqual(asset()['supervisor'], 'professional')

    def test_configure_batch_is_atomic_across_tools_and_keeps_other_fields(self):
        custodian = actor(identity='custodian') | {'name': '工具负责人'}
        backup = actor(identity='backup') | {'category': 'supervisor'}
        self.people.update(custodian=custodian, backup=backup)
        self.cloud.assets[1].update(self_cycle='', external_cycle='一年')
        self.cloud.assets[3]['scope'] = 'B'
        self.svc.refresh()
        assets = lambda: {row['id']: row for row in self.svc.inventory(self.admin)['items']}
        before = assets()
        items = [{'id': name, 'revision': before[name]['revision']} for name in ('recTool0', 'recTool1')]
        cross_building = items[:1] + [{'id': 'recTool3', 'revision': before['recTool3']['revision']}]
        stale_batch = items[:1] + [items[1] | {'revision': items[1]['revision'] + 1}]
        limited_admin = self.admin | {'scope_rules': ['A']}
        for who, selected, code in ((self.admin, stale_batch, 409), (limited_admin, cross_building, 403),
                                    (self.admin, cross_building, 400), (custodian, items, 403)):
            with self.assertRaises(RiskError) as raised:
                self.svc.configure_batch(who, {'items': selected, 'responsible_id': 'custodian'})
            self.assertEqual(raised.exception.status, code)
            self.assertEqual(assets(), before)
        self.assertEqual(self.svc.configure_batch(self.admin, {'items': items, 'responsible_id': 'custodian'})['updated'], 2)
        assigned = assets()
        for name in ('recTool0', 'recTool1'):
            self.assertEqual(assigned[name]['responsible_name'], '工具负责人')
            self.assertEqual(assigned[name]['source_external_cycle'], before[name]['source_external_cycle'])
        self.assertEqual(assigned['recTool0']['supervisor'], before['recTool0']['supervisor'])
        self.assertEqual(assigned['recTool3'], before['recTool3'])
        current = [{'id': row['id'], 'revision': assigned[row['id']]['revision']} for row in items]
        self.svc.configure_batch(self.admin, {'items': current, 'supervisor': 'backup', 'responsible_id': ''})
        self.assertTrue(all(assets()[row['id']]['supervisor'] == 'backup' and 'responsible_id' not in assets()[row['id']]
                            for row in current))
        self.assertTrue(any(row['kind'] == 'external' and row['can_claim'] for row in self.svc.list(backup)['orders']))
        campus_custodian = custodian | {'id': 'campus-custodian', 'scope_rules': ['A', 'B']}
        self.people[campus_custodian['id']] = campus_custodian
        latest = assets()
        across_buildings = [{'id': key, 'revision': latest[key]['revision']} for key in ('recTool0', 'recTool3')]
        self.assertEqual(self.svc.configure_batch(self.admin, {
            'items': across_buildings, 'responsible_id': campus_custodian['id'],
        })['updated'], 2)
        final = assets()
        self.assertTrue(all(final[row['id']]['responsible_id'] == campus_custodian['id'] for row in across_buildings))
        self.assertEqual(final['recTool0']['supervisor'], 'backup')

    def submit_self(self, order, outcome):
        claimed = self.svc.action(self.leader, order['id'], 'claim', {'revision': order['revision']})
        records = [{'entry_id': '0' * 32, 'template_id': self.template['id'], 'version': self.template['version'],
                    'checks': ['是'] * len(self.template['schema']['checks']), 'location': '工具间',
                    'inspector': '验收楼长', 'checked_at': self.date + 'T09:00'}]
        body = {'revision': claimed['revision'], 'records': records, 'outcome': outcome, 'reason': '发现磨损', 'quantity': 1}
        result = self.svc.action(self.leader, order['id'], 'submit', body)
        self.assertEqual(result, self.svc.action(self.leader, order['id'], 'submit', body))
        self.assertEqual(result['status'], 'review_pending')
        self.assertFalse(result['sync'])
        with self.assertRaises(RiskError):
            self.svc.action(self.leader, order['id'], 'submit', body | {'outcome': 'normal' if outcome != 'normal' else 'repair'})
        with self.assertRaises(RiskError):
            self.svc.action(self.supervisor, order['id'], 'review-approve', {'revision': result['revision']})
        return self.svc.action(self.leader, order['id'], 'review-approve', {'revision': result['revision']})

    def test_routes_to_unified_ledger_and_archives_both_types(self):
        self.assertEqual(len(self.orders), 4)
        external = next(row for row in self.orders if row['kind'] == 'external')
        self.assertTrue(external['can_claim'])
        self.assertEqual([row['id'] for row in self.svc.list(self.supervisor)['orders']], [external['id']])
        claim = self.svc.action(self.supervisor, external['id'], 'claim', {'revision': external['revision']})
        with self.assertRaises(RiskError):
            self.svc.action(self.leader, external['id'], 'claim', {'revision': claim['revision']})
        with self.assertRaisesRegex(RiskError, '先上传'):
            self.svc.action(self.supervisor, external['id'], 'submit', {'revision': claim['revision'], 'actual': self.date})
        report = b'%PDF-1.7\nfixture'
        attached = self.svc.attach(self.supervisor, external['id'], claim['revision'], '检测报告.pdf', report)
        self.svc.action(self.supervisor, external['id'], 'submit', {'revision': attached['revision'], 'actual': self.date})
        normal, repair, scrap = [self.submit_self(row, outcome) for row, outcome in zip(
            [row for row in self.orders if row['kind'] == 'self'], ['normal', 'repair', 'scrap'], strict=True)]
        self.assertFalse(self.svc.detail(self.admin, scrap['id'])['can_approve'])
        self.assertTrue(self.svc.detail(self.park, scrap['id'])['can_approve'])
        while self.svc.sync_one():
            pass
        self.assertEqual(sorted(dest for dest, _, _ in self.cloud.writes),
                         ['maintenance'] * 4)
        self.assertEqual(sorted(dest for dest,_,_ in self.cloud.files), ['maintenance'] * 3)
        for _,name,content in self.cloud.files:
            self.assertTrue(name.endswith('.xlsx'))
            with ZipFile(__import__('io').BytesIO(content)) as record:
                self.assertIn('xl/workbook.xml',record.namelist())
        repair = self.svc.action(self.leader, repair['id'], 'repair-scrap',
                                 {'revision': repair['revision'], 'reason': '无法修复', 'quantity': 1})
        returned = self.svc.action(self.park, repair['id'], 'reject',
                                   {'revision': repair['revision'], 'reason': '继续检修'})
        self.assertEqual(returned['outcome'], 'repair')
        self.assertTrue(self.svc.detail(self.leader, repair['id'])['can_repair'])
        repair = self.svc.action(self.leader, repair['id'], 'repair-scrap',
                                 {'revision': returned['revision'], 'reason': '复核无法修复', 'quantity': 1})
        approved = self.svc.action(self.second_manager, repair['id'], 'approve', {'revision': repair['revision']})
        self.assertEqual(approved['outcome'], 'scrapped')
        self.assertEqual(approved['tool_status_label'], '检修后报废')
        rejected = self.svc.action(self.park, scrap['id'], 'reject', {'revision': scrap['revision'], 'reason': '继续使用'})
        self.assertEqual(rejected['outcome'], 'rejected')
        while self.svc.sync_one():
            pass
        self.assertIn(('maintenance', 'scrapped', 'recmaintenance'), self.cloud.writes)
        self.assertIn(('maintenance', 'rejected', 'recmaintenance'), self.cloud.writes)
        self.svc.archive_ready()
        with ZipFile(self.svc.download(self.admin, self.month)) as package:
            self.assertIsNone(package.testzip())
            manifest = json.loads(package.read('归档清单.json'))
            self.assertEqual(len(manifest['orders']), 4)
            self.assertEqual(package.read(next(name for name in package.namelist() if name.endswith('.pdf'))), report)
            self.assertEqual(sum(name.endswith('.xlsx') for name in package.namelist()), 3)
        with self.assertRaises(RiskError):
            self.svc.download(self.leader, self.month)

    def test_malformed_report_and_incomplete_month(self):
        with self.assertRaisesRegex(RiskError, '有效'):
            self.svc.attach(self.leader, self.orders[0]['id'], 0, '损坏.docx', b'invalid')
        self.svc.archive_ready()
        with self.assertRaisesRegex(RiskError, '尚未生成'):
            self.svc.download(self.admin, self.month)
        with self.assertRaises(RiskError):
            self.svc.detail(actor(scope='B'), self.orders[0]['id'])

    def test_review_rejection_preserves_draft_and_does_not_create_ledgers(self):
        order = next(row for row in self.orders if row['kind'] == 'self')
        claim = self.svc.action(self.leader, order['id'], 'claim', {'revision': order['revision']})
        records = [{'entry_id': '1' * 32, 'template_id': self.template['id'], 'version': self.template['version'],
                    'checks': ['是'] * len(self.template['schema']['checks']), 'location': '工具间',
                    'inspector': '验收人员', 'checked_at': self.date + 'T09:00'}]
        pending = self.svc.action(self.leader, order['id'], 'submit', {'revision': claim['revision'],
            'records': records, 'outcome': 'normal', 'reason': '', 'quantity': 1})
        self.assertEqual(pending['status'], 'review_pending')
        self.assertEqual(self.svc.detail(self.leader, order['id'])['draft']['outcome'], 'normal')
        self.assertFalse(self.svc.sync_one())
        with self.assertRaises(RiskError):
            self.svc.action(self.supervisor, order['id'], 'review-approve', {'revision': pending['revision']})
        rejected = self.svc.action(self.leader, order['id'], 'review-reject',
                                   {'revision': pending['revision'], 'reason': '请核对工具信息'})
        detail = self.svc.detail(self.leader, order['id'])
        self.assertTrue(rejected['can_edit'])
        self.assertEqual(detail['records'][0]['inspector'], '验收人员')
        self.assertEqual(detail['draft']['outcome'], 'normal')
        self.assertEqual(detail['review_note'], '请核对工具信息')
        self.assertEqual(self.cloud.writes, [])

    def test_delete_template_keeps_pinned_draft_and_download(self):
        with self.svc.connect() as db:
            content = self.svc._template(db, self.template['id'], self.template['version'])['content']
        template = self.svc.save_template(self.admin, '待删除测试模板', content)
        identity = template['id']
        version = {'version': template['version']}
        order = next(row for row in self.orders if row['kind'] == 'self')
        claim = self.svc.action(self.leader, order['id'], 'claim', {'revision': order['revision']})
        record = {'entry_id': '2' * 32, 'template_id': identity, **version,
                  'checks': ['是'] * len(template['schema']['checks']), 'location': '工具间',
                  'inspector': '验收人员', 'checked_at': self.date + 'T09:00'}
        body = {'revision': claim['revision'], 'records': [record], 'outcome': 'normal', 'quantity': 1}
        draft = self.svc.action(self.leader, order['id'], 'draft', body)
        with self.assertRaisesRegex(RiskError, '仅管理员'):
            self.svc.delete_template(self.leader, identity, version)
        self.assertEqual(self.svc.delete_template(self.admin, identity, version), {'deleted': True})
        self.assertEqual(self.svc.delete_template(self.admin, identity, version), {'deleted': True})
        for viewer in (self.admin, self.leader):
            self.assertNotIn(identity, [item['id'] for item in self.svc.list(viewer)['templates']])
        with self.assertRaises(RiskError):
            self.svc.availability(self.admin, identity, version | {'active': True})
        with self.assertRaises(RiskError):
            self.svc.clone_template(self.admin, identity, version | {'name': '不可复制'})

        body['revision'] = draft['revision']
        with self.assertRaises(RiskError):
            self.svc.action(self.leader, order['id'], 'draft', body | {'records': [record | {'entry_id': '3' * 32}]})
        self.assertEqual(self.svc.detail(self.leader, order['id'])['records'][0]['template'], template)
        pending = self.svc.action(self.leader, order['id'], 'submit', body)
        self.svc.action(self.leader, order['id'], 'review-approve', {'revision': pending['revision']})
        with ZipFile(io.BytesIO(self.svc.download(self.leader, identity=order['id']))) as archive:
            self.assertTrue(any(name.endswith('待删除测试模板.xlsx') for name in archive.namelist()))
        reimported = self.svc.save_template(self.admin, template['name'], content)
        self.assertEqual((reimported['id'], reimported['version']), (identity, template['version'] + 1))
        with self.assertRaisesRegex(RiskError, '模板已更新'):
            self.svc.delete_template(self.admin, identity, version)

    def test_manual_order_creation_and_safe_soft_delete(self):
        asset = self.cloud.assets[0] | {'id': 'recManual'}
        self.cloud.assets.append(asset)
        self.svc.refresh()
        self.assertTrue(any(item['id'] == asset['id'] for item in self.svc.order_candidates(self.leader)['items']))
        order = self.svc.create_order(self.leader, {'asset_id': asset['id'], 'kind': 'external'})
        self.assertTrue(order['can_delete'])
        with self.assertRaises(RiskError):
            self.svc.create_order(self.leader, {'asset_id': asset['id'], 'kind': 'external'})
        with self.assertRaises(RiskError):
            self.svc.cancel_order(self.supervisor, order['id'], {'revision': order['revision']})
        deleted = self.svc.cancel_order(self.leader, order['id'], {'revision': order['revision']})
        self.assertEqual(deleted['status'], 'cancelled')
        self.assertFalse(deleted['can_claim'])
        with self.svc.connect() as db:
            self.assertTrue(db.execute("SELECT 1 FROM tool_work_audit WHERE order_id=? AND action='删除工单'", (order['id'],)).fetchone())

    def test_batch_create_uses_current_month_plan_and_retries_without_duplicates(self):
        first_day = clock().date().replace(day=1)
        due = (first_day + timedelta(days=14)).isoformat()
        asset = self.cloud.assets[0] | {'id': 'recBatch', 'self_first': due, 'external_first': due}
        self_asset = asset | {'id': 'recBatchSelf', 'self_cycle': '每月', 'external_cycle': ''}
        conflict = asset | {'id': 'recConflict', 'self_cycle': '每月'}
        next_month = (first_day + timedelta(days=32)).replace(day=1).isoformat()
        future = asset | {'id': 'recFuture', 'self_first': next_month, 'external_first': next_month}
        other_scope = asset | {'id': 'recOther', 'scope': 'B'}
        self.cloud.assets.extend([asset, self_asset, conflict, future, other_scope])
        self.svc.refresh()

        plan = self.svc.planned_order_candidates(self.leader)
        self.assertEqual(plan['month'], self.month)
        self.assertEqual({(row['asset_id'], row['kind'], row['due']) for row in plan['items']},
                         {('recBatchSelf', 'self', due), ('recBatch', 'external', due)})
        self.assertEqual(plan['excluded']['cycle_conflict'], 1)
        selection = [{'asset_id': row['asset_id'], 'kind': row['kind']} for row in plan['items']]
        body = {'month': self.month, 'orders': selection}
        for invalid in ('recFuture', 'recOther'):
            with self.assertRaises(RiskError):
                self.svc.create_planned_orders(self.leader, body | {'orders': [*selection, {'asset_id': invalid, 'kind': 'self'}]})
        with self.assertRaises(RiskError):
            self.svc.create_planned_orders(self.supervisor, body)
        with self.assertRaises(RiskError):
            self.svc.create_planned_orders(self.leader, body | {'month': '2000-01'})
        self.assertEqual(len(self.svc.list(self.leader)['orders']), len(self.orders))
        self.assertEqual(self.svc.create_planned_orders(self.leader, body),
                         {'month': self.month, 'created_count': 2, 'existing_count': 0})
        self.assertEqual(self.svc.create_planned_orders(self.leader, body),
                         {'month': self.month, 'created_count': 0, 'existing_count': 2})
        self.svc.schedule()
        new_orders = [row for row in self.svc.list(self.leader)['orders'] if row['id'] not in {item['id'] for item in self.orders}]
        self.assertEqual(sorted((row['kind'], row['due']) for row in new_orders), [('external', due), ('self', due)])
        self.assertEqual(self.svc.planned_order_candidates(self.leader)['items'], [])

    def test_batch_delete_is_atomic_and_prevents_regeneration(self):
        first, second, untouched = self.orders[:3]
        entries = [{key: order[key] for key in ('id', 'revision')} for order in (first, second)]
        body = {'month': self.month, 'orders': entries}
        with self.assertRaises(RiskError):
            self.svc.cancel_orders(self.leader, body | {'orders': [entries[0], entries[1] | {'revision': second['revision'] + 1}]})
        with self.assertRaises(RiskError):
            self.svc.cancel_orders(self.leader, body | {'orders': [entries[0], entries[0]]})
        for order in (first, second):
            detail = self.svc.detail(self.leader, order['id'])
            self.assertEqual(detail['status'], 'pending')
            self.assertEqual(detail['revision'], order['revision'])
            self.assertNotIn('删除工单', [entry['action'] for entry in detail['history']])

        self.assertEqual(self.svc.cancel_orders(self.leader, body), {'deleted_ids': [first['id'], second['id']]})
        with self.assertRaises(RiskError):
            self.svc.cancel_orders(self.leader, body)
        self.svc.schedule()
        for order in (first, second):
            detail = self.svc.detail(self.leader, order['id'])
            self.assertEqual(detail['status'], 'cancelled')
            self.assertFalse(detail['can_delete'])
            self.assertEqual([entry['action'] for entry in detail['history']].count('删除工单'), 1)
        self.assertEqual(self.svc.detail(self.leader, untouched['id'])['status'], 'pending')
        self.assertEqual(len(self.svc.list(self.leader)['orders']), len(self.orders))
        self.assertEqual(self.cloud.writes, [])

    def test_archived_month_keeps_prior_archive_while_supplementing_due_plans(self):
        with self.svc.connect(True) as db:
            db.execute("UPDATE tool_work_orders SET submitted_at=?,actual=? WHERE month=?", (self.date, self.date, self.month))
        self.svc.archive_ready()
        archive = self.svc.download(self.admin, self.month)
        previous = archive.read_bytes()
        self.cloud.assets.append(self.cloud.assets[0] | {'id': 'recSupplement', 'self_cycle': ''})
        self.svc.refresh()
        plan = self.svc.planned_order_candidates(self.leader)
        self.assertTrue(plan['archived'])
        self.assertEqual([(item['asset_id'], item['kind']) for item in plan['items']], [('recSupplement', 'external')])
        self.assertEqual(plan['excluded']['created'], len(self.orders))
        payload = {'month': self.month, 'orders': [{'asset_id': 'recSupplement', 'kind': 'external'}]}
        self.assertEqual(self.svc.create_planned_orders(self.leader, payload)['created_count'], 1)
        self.assertEqual(self.svc.create_planned_orders(self.leader, payload)['existing_count'], 1)
        self.assertTrue(self.svc.list(self.admin)['archive_updating'])
        self.svc.archive_ready()
        self.assertEqual(archive.read_bytes(), previous)
        with self.svc.connect(True) as db:
            db.execute("UPDATE tool_work_orders SET submitted_at=?,actual=? WHERE asset_id='recSupplement'", (self.date, self.date))
        self.svc.archive_ready()
        self.assertFalse(self.svc.list(self.admin)['archive_updating'])
        with ZipFile(archive) as package:
            self.assertEqual(len(json.loads(package.read('归档清单.json'))['orders']), len(self.orders) + 1)

    def test_batch_delete_respects_delete_permission(self):
        order = next(row for row in self.orders if row['kind'] == 'external')
        self.assertFalse(self.svc.detail(self.supervisor, order['id'])['can_delete'])
        with self.assertRaises(RiskError):
            self.svc.cancel_orders(self.supervisor, {'month': self.month, 'orders': [{'id': order['id'], 'revision': order['revision']}]})
        self.assertEqual(self.svc.detail(self.leader, order['id'])['status'], 'pending')

    def test_month_clear_releases_deleted_plan_and_keeps_submitted_orders(self):
        first, second, submitted = self.orders[:3]
        self.svc.cancel_order(self.leader, first['id'], {'revision': first['revision']})
        with self.svc.connect(True) as db:
            db.execute('UPDATE tool_work_orders SET submitted_at=?,actual=? WHERE id=?',
                       (self.date, self.date, submitted['id']))
            db.execute('UPDATE tool_work_orders SET draft=? WHERE id=?',
                       ('{"reason":"现场记录"}', second['id']))
        self.assertEqual(self.svc.planned_order_candidates(self.leader)['items'], [])
        preview = self.svc.clear_month_plan(self.leader)
        self.assertEqual(preview['deleted_count'], 1)
        self.assertGreater(preview['pending_count'], 0)
        with self.assertRaises(RiskError):
            self.svc.clear_month_plan(self.supervisor, preview)
        with self.assertRaises(RiskError):
            self.svc.clear_month_plan(self.leader, preview | {'fingerprint': 'stale'})
        self.assertEqual(self.svc.detail(self.leader, second['id'])['status'], 'pending')
        self.svc.clear_month_plan(self.leader, preview)
        self.svc.schedule()
        self.assertEqual(self.svc.detail(self.leader, first['id'])['status'], 'cancelled')
        self.assertEqual(self.svc.detail(self.leader, submitted['id'])['status'], 'submitted')
        plan = self.svc.planned_order_candidates(self.leader)
        self.assertEqual(len(plan['items']), preview['pending_count'] + preview['deleted_count'])
        orders = [{'asset_id': item['asset_id'], 'kind': item['kind']} for item in plan['items']]
        body = {'month': self.month, 'orders': orders}
        self.assertEqual(self.svc.create_planned_orders(self.leader, body)['created_count'], len(orders))
        self.assertEqual(self.svc.create_planned_orders(self.leader, body)['existing_count'], len(orders))
        self.assertEqual(self.svc.detail(self.leader, second['id'])['draft']['reason'], '现场记录')
        self.assertEqual(self.cloud.writes, [])

    def test_manual_inventory_refresh_surfaces_failure_instead_of_silent_empty_plan(self):
        from bin.lan_bitable_template_portal.risk_inspection import RiskError

        # A building leader can force the sync the monthly plan is built from.
        plan = self.svc.refresh_inventory(self.leader)
        self.assertEqual(plan['inventory_error'], '')
        self.assertTrue(plan['inventory_at'])

        # When the cloud read fails the operator gets a reason, not a silently empty list.
        original = self.cloud.inventory
        self.cloud.inventory = lambda: (_ for _ in ()).throw(RiskError('飞书读取超时', 503))
        try:
            with self.assertRaisesRegex(RiskError, '本月清单暂无法生成'):
                self.svc.refresh_inventory(self.leader)
        finally:
            self.cloud.inventory = original
        self.assertIn('飞书读取超时', self.svc.planned_order_candidates(self.leader)['inventory_error'])
        self.assertEqual(self.svc.refresh_inventory(self.leader)['inventory_error'], '')

        # Plain supervisors cannot force a sync.
        with self.assertRaisesRegex(RiskError, '仅本楼楼长'):
            self.svc.refresh_inventory(self.supervisor)

    def test_inventory_create_idempotence_and_unconfirmed_result(self):
        schema=[{'name':'楼栋','type':3,'options':['南通A楼','南通B楼']},
                {'name':'工具名称','type':1,'options':[]},{'name':'一级分类','type':3,'options':['B工具类']},
                {'name':'区域对应工具数量','type':2,'options':[]}]
        calls=[]
        self.cloud.inventory_fields=lambda:schema
        def create(fields,operation):
            calls.append(operation)
            if operation.startswith('b'):raise RuntimeError('fixture: connection lost')
            return 'recNewFixture'
        self.cloud.create_inventory=create
        fields={'楼栋':'南通A楼','工具名称':'工具验收','一级分类':'B工具类','区域对应工具数量':1}
        body={'operation_id':'a'*32,'fields':fields}
        self.assertEqual(self.svc.create_inventory(self.leader,body)['record_id'],'recNewFixture')
        self.assertEqual(self.svc.create_inventory(self.leader,body)['record_id'],'recNewFixture')
        with self.assertRaises(RiskError):self.svc.create_inventory(self.leader,body|{'fields':fields|{'楼栋':'南通B楼'}})
        ambiguous=body|{'operation_id':'b'*32}
        with self.assertRaises(RiskError):self.svc.create_inventory(self.leader,ambiguous)
        with self.assertRaises(RiskError):self.svc.create_inventory(self.leader,ambiguous)
        self.assertEqual(len(calls),2)

    def test_report_receipt_reused_after_unconfirmed_create(self):
        class Transport:
            uploads = 0
            record = None

            @staticmethod
            def table_path(base, table):
                return f'{base}/{table}'

            def all(self, path):
                self_case.assertIn(TABLES['maintenance'], path)
                return [{'field_name': name, 'type': kind, 'property': props} for name, kind, props in
                        [(KEY, 1, {}), (STATE, 1, {}), (DETAIL, 1, {}), ('楼栋', 3, {}),
                         ('维护工具', 21, {'table_id': INVENTORY}), ('计划维护日期', 5, {}),
                         ('实际维护日期', 5, {}),
                         *((name, kind, {}) for name, kind in LEDGER_FIELDS.items()),
                         *((name, 3, {'options': [{'name': option} for option in options]})
                           for name, options in LEDGER_SELECTS.items())]]

            def request(self, method, path, **kwargs):
                if path.endswith('/upload_all'):
                    self.uploads += 1
                    return {'file_token': 'report-token'}
                if path.endswith('/search'):
                    return {'items': [self.record] if self.record else [], 'has_more': False}
                if method == 'POST':
                    self.record = {'record_id': 'recRemote', 'fields': kwargs['json']['fields']}
                    raise RiskError('连接中断，新增结果待确认。')
                self_case.assertEqual(method, 'GET')
                self_case.assertTrue(path.endswith('/recRemote'))
                return {'record': self.record}

        self_case = self
        transport = Transport()
        cloud = ToolCloud(transport)
        external = next(row for row in self.orders if row['kind'] == 'external')
        claim = self.svc.action(self.leader, external['id'], 'claim', {'revision': external['revision']})
        attached = self.svc.attach(self.leader, external['id'], claim['revision'], '报告.pdf', b'%PDF-1.7\nfixture')
        self.svc.action(self.leader, external['id'], 'submit', {
            'revision': attached['revision'], 'actual': self.date,
            'inspection': {'report_no': 'R-2026', 'institution': '测试检测机构',
                           'result': 'qualified', 'confirmed_asset_ids': [external['asset_id']]},
        }, require_report_check=True)
        self.svc.cloud = cloud
        self.svc.sync_one()
        with self.svc.connect(True) as db:
            db.execute('UPDATE tool_work_sync SET next_try=0')
        self.svc.sync_one()
        self.assertEqual(transport.uploads, 1)
        self.assertEqual(transport.record['fields']['送检报告编号'], 'R-2026')
        self.assertEqual(self.svc.detail(self.leader, external['id'])['sync'][0]['state'], 'done')

    def test_self_check_attachment_uses_existing_maintenance_field(self):
        class Transport:
            def __init__(self):self.uploads=0;self.fields=None
            def table_path(self,base,table):return f'{base}/{table}'
            def all(self,path):
                return [{'field_name':name,'type':kind,'property':props} for name,kind,props in [
                    (KEY,1,{}),(STATE,1,{}),(DETAIL,1,{}),('楼栋',3,{}),('维护工具',21,{'table_id':INVENTORY}),
                    ('计划维护日期',5,{}),('实际维护日期',5,{}),('工具检测是否合格',3,{}),('维护记录单',17,{})]]
            def request(self,method,path,**kwargs):
                if path.endswith('/upload_all'):
                    self.uploads+=1;return {'file_token':'fixture-file'}
                if path.endswith('/search'):return {'items':[],'has_more':False}
                self.fields=kwargs['json']['fields'];return {'record':{'record_id':'recFixture'}}
        transport=Transport();cloud=ToolCloud(transport)
        order=next(row for row in self.orders if row['kind']=='self')
        submitted=self.submit_self(order,'normal')
        with self.svc.connect() as db:
            row=db.execute('SELECT * FROM tool_work_orders WHERE id=?',(submitted['id'],)).fetchone()
        saved=[]
        cloud.write('maintenance',row,json.loads(row['asset']),{'file_token':'','remote_id':'',
            'record_name':'记录.xlsx','record_content':b'isolated'},self.svc.person_for,saved.append)
        self.assertEqual(transport.fields['维护记录单'],[{'file_token':'fixture-file'}])
        self.assertEqual(saved,['fixture-file'])
        self.assertEqual(transport.uploads,1)
