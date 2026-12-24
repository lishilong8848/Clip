"""End/undo/end uses real local stores and never calls business transports."""
import copy
import hashlib
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_lan_template_work_status import _TestMaintenancePortalService
from bin import test_polling_work_orders as fixtures
from lan_bitable_template_portal.polling_work_orders import PollingWorkOrderService, PollingWorkOrderTokenError, POLLING_WORK_ORDER_NAMESPACE
from lan_bitable_template_portal.server import PortalRuntime, PortalConflictError


class WorkOrderUndoTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch('socket.socket.connect', side_effect=AssertionError('No network')))
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        for module in ('portal_service', 'state_store', 'polling_work_orders'):
            self.enterContext(patch(f'lan_bitable_template_portal.{module}.get_data_file_path',
                                    side_effect=lambda name: str(self.root / name)))
        self.service = _TestMaintenancePortalService()
        self.store = self.service._state_store
        self.addCleanup(self.store.shutdown_write_worker, timeout=2)
        self.orders = PollingWorkOrderService(self.store)
        self.enterContext(patch.object(PortalRuntime, 'service', self.service))
        self.enterContext(patch.object(PortalRuntime, 'state_store', self.store))
        self.enterContext(patch.object(PortalRuntime, 'polling_work_orders', side_effect=lambda: self.orders))
        self.enterContext(patch('lan_bitable_template_portal.server.external_real_write_guard',
            return_value={'mock_external': True, 'real_write_allowed': False, 'reason': 'isolated test'}))
        for name in ('query_record_by_id', 'update_bitable_record_fields', 'create_bitable_record_fields', 'delete_bitable_record'):
            self.enterContext(patch('lan_bitable_template_portal.server.' + name,
                                    side_effect=AssertionError('No business transport')))

    def group(self, work_type='polling', target='rec-target', *, finished=True, uploaded=True, runs=None):
        staged = self.orders.work_order_root / 'pending' / target / 'manual.txt'
        staged.parent.mkdir(parents=True, exist_ok=True)
        staged.write_bytes(b'fixture instruction')
        spec = {'work_type': work_type, 'scope': 'A', 'sop_id': 'fixture-sop', 'sop_version': 1,
            'sop_name': 'Same SOP', 'runs': runs or [{'run_index': 1}, {'run_index': 2}],
            'steps': [{'step_id': 's1', 'content': '核实状态', 'operator_required': True,
                       'reviewer_required': True, 'photo_required': True}],
            'operator': {'record_id': 'op1', 'name': 'operator one', 'open_id': 'ou_one'},
            'operators': [{'record_id': 'op1', 'name': 'operator one', 'open_id': 'ou_one'},
                          {'record_id': 'op2', 'name': 'operator two', 'open_id': 'ou_two'}],
            'reviewer': {'record_id': 'reviewer', 'name': 'reviewer', 'open_id': 'ou_reviewer'},
            'attachments': [{'attachment_id': 'manual', 'name': 'manual.txt', 'staged_path': str(staged),
                             'sha256': hashlib.sha256(staged.read_bytes()).hexdigest()}]}
        self.orders.create_group({'polling_work_order_required': True, 'polling_work_order_spec': spec},
            target_record_id=target, title='Same title', public_base_url='https://fixture.invalid')
        if finished:
            for run in range(1, len(spec['runs']) + 1):
                operator = self.orders.role_token(target, 'operator')
                reviewer = self.orders.role_token(target, 'reviewer')
                current = self.orders.get_group(target)
                self.orders.activate(operator, run_index=run, expected_version=current['version'])
                self.orders.add_step_photo(operator, step_key=f'{run}:1',
                    expected_version=self.orders.get_group(target)['version'],
                    file_name='photo.png', mime_type='image/png', content=fixtures._png_bytes())
                self.orders.confirm(operator, step_key=f'{run}:1',
                    expected_version=self.orders.get_group(target)['version'])
                self.orders.confirm(reviewer, step_key=f'{run}:1',
                    expected_version=self.orders.get_group(target)['version'])
            if uploaded:
                self.orders.mark_upload_result(target, success=True, file_tokens=['fixture-workbook'],
                                               photo_file_tokens=['fixture-photo'])
        return self.orders.get_group(target)

    def context(self, target, work_type):
        return {'target_record_id': target, 'record_id': target, 'active_item_id': 'active-' + target,
                'source_record_id': 'same-plan', 'work_type': work_type, 'title': 'Same title',
                'notice_type': {'polling': '设备轮巡', 'maintenance': '维保通告', 'adjust': '设备调整'}[work_type],
                'scope': 'A', 'building_codes': ['A'], 'status': '进行中'}

    def checkpoint(self, target, work_type, action='end', *, required=True):
        context = self.context(target, work_type)
        self.store.upsert_qt_active_item(context, section='other', origin='test')
        fields = {'工单附件': [{'file_token': 'fixture-workbook'}]}
        if required is not None:
            fields['是否涉及重要操作'] = required
        return self.service.create_notice_undo_checkpoint(action, context, scope='A',
            remote_fields=fields)

    def end_error(self, target, work_type):
        return PortalRuntime._work_order_end_error(target_record_id=target, work_type=work_type,
            fields={'是否涉及重要操作': True, '工单附件': [{'file_token': 'fixture-workbook'}]})

    def stop_notice(self, target, work_type):
        PortalRuntime._enqueue_active_delete_for_ended_notice(self.context(target, work_type), remote_record_id=target)

    def test_completed_end_undo_end_preserves_steps_people_and_files_for_all_types(self):
        for work_type in ('polling', 'maintenance', 'adjust'):
            with self.subTest(work_type=work_type):
                target = 'rec-' + work_type
                before = self.group(work_type, target)
                files = [Path(a['path']) for a in before['attachments']]
                files += [Path(p['path']) for step in before['steps'] for p in step['photos']]
                hashes = {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in files}
                for _ in range(2):
                    self.assertEqual(self.end_error(target, work_type), '')
                    undo_id = self.checkpoint(target, work_type)
                    self.stop_notice(target, work_type)
                    self.assertEqual(self.orders.get_group(target)['state'], 'cancelled')
                    self.orders = PollingWorkOrderService(self.store)
                    result = PortalRuntime.execute_notice_undo(undo_id)
                    self.assertTrue(result['ok'])
                    self.assertEqual(self.end_error(target, work_type), '')
                    restored = self.orders.get_group(target)
                    for key in ('steps', 'runs', 'current_index', 'attachments', 'operator', 'operators',
                                'reviewer', 'uploaded_file_tokens', 'uploaded_photo_file_tokens', 'token_hashes'):
                        self.assertEqual(restored[key], before[key], key)
                    self.assertEqual({str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in files}, hashes)

    def test_rebind_retries_readback_and_delete_restore_keeps_only_the_new_group(self):
        target = 'rec-work-order-rebind'
        before = self.group('maintenance', target)
        old_token = self.orders.role_token(target, 'operator')
        staged = self.orders.work_order_root / 'pending' / 'new-binding' / 'new.txt'
        staged.parent.mkdir(parents=True)
        staged.write_bytes(b'new SOP')
        spec = {'work_type': 'maintenance', 'scope': 'A', 'sop_id': 'new-sop', 'sop_version': 2, 'sop_name': '新模板',
                'runs': [{'run_index': 1}], 'operator': {'name': '新操作人', 'record_id': 'op'},
                'reviewer': {'name': '新审核人', 'record_id': 'rv'}, 'steps': [{'step_id': 'new', 'content': '新步骤'}],
                'attachments': [{'attachment_id': 'new', 'name': 'new.txt', 'staged_path': str(staged),
                                 'sha256': hashlib.sha256(staged.read_bytes()).hexdigest()}]}
        upload = {'polling_work_order_required': True, 'polling_work_order_spec': spec}
        user = {'open_id': 'ou_fixture', 'name': '隔离账号'}
        request = {'operation_id': 'isolated-sop-rebind-0001', 'polling_sop_id': 'new-sop', 'polling_sop_version': 2}
        remote = {'楼栋': 'A楼', '维保状态': '开始', '是否涉及重要操作': True, '操作人': '旧人员',
                  '工单附件': [{'file_token': 'fixture-workbook'}, {'file_token': 'keep-other'}]}
        def read(*_):
            return True, {'record_id': target, 'fields': copy.deepcopy(remote)}
        def write(_, __, fields):
            remote.update(fields)
            return True, target
        with patch('lan_bitable_template_portal.server.query_record_by_id', side_effect=read), \
             patch.object(self.orders, 'prepare_start', return_value=upload) as prepare, \
             patch.object(self.service, '_load_signature_people', return_value=[]):
            result = PortalRuntime.replace_polling_work_order(target, request, user=user)
            self.assertEqual(result['state'], 'binding_pending')
            self.assertEqual(PortalRuntime.replace_polling_work_order(target, request, user=user), result)
            prepare.assert_called_once()
            with self.assertRaises(PollingWorkOrderTokenError):
                self.orders.validate_group_token(old_token, target)
            self.assertTrue(PortalRuntime._work_order_end_error(target_record_id=target, work_type='maintenance', fields=remote))
            self.orders = PollingWorkOrderService(self.store)
            with patch('lan_bitable_template_portal.server.update_bitable_record_fields', return_value=(False, 'not yet')):
                PortalRuntime._sync_polling_work_order_binding(self.orders.get_group(target))
            self.assertEqual(self.orders.get_group(target)['state'], 'binding_pending')
            with patch('lan_bitable_template_portal.server.update_bitable_record_fields', side_effect=write) as update:
                PortalRuntime._sync_polling_work_order_binding(self.orders.get_group(target))
                PortalRuntime._sync_polling_work_order_binding(self.orders.get_group(target))
                update.assert_called_once()
            self.assertEqual(self.orders.get_group(target)['state'], 'active')
            self.assertEqual(remote['操作人'], '新操作人')
            self.assertEqual(remote['工单附件'], [{'file_token': 'keep-other'}])
            self.assertTrue(Path(before['attachments'][0]['path']).is_file())
            replacement_token = self.orders.role_token(target, 'operator')
            self.orders.validate_group_token(replacement_token, target)
            self.stop_notice(target, 'maintenance')
            self.orders.restore_ended_group(target, work_type='maintenance')
            self.assertEqual(self.orders.get_group(target)['sop_id'], 'new-sop')
            self.orders.cancel_group(target, reason='target_deleted')
            for _ in range(2):
                self.orders.restore_deleted_group(target, 'rec-recreated', work_type='maintenance', undo_id='fixture-undo')
            restored = self.orders.get_group('rec-recreated')
            self.assertEqual(restored['sop_id'], 'new-sop')
            self.assertEqual(restored['storage_key'], self.orders.get_group(target)['storage_key'])
            with self.assertRaises(PollingWorkOrderTokenError):
                self.orders.validate_group_token(replacement_token, target)
            self.orders.validate_group_token(self.orders.role_token('rec-recreated', 'operator'), 'rec-recreated')

    def test_polling_manage_active_notice_add_remove_and_keep_completed_run(self):
        target = 'rec-manage-polling'
        first = {'run_index': 1, 'from_unit': '1#', 'to_unit': '2#', 'other_unit': '3#'}
        second = {'run_index': 2, 'from_unit': '4#', 'to_unit': '5#', 'other_unit': '6#'}
        before = self.group(target=target, runs=[first])
        old_token = self.orders.role_token(target, 'operator')
        remote = {'楼栋': 'A楼', '轮巡状态': '开始', '是否涉及重要操作': True,
                  '操作人': 'operator one、operator two', '现场复核人': 'reviewer',
                  '工单附件': [{'file_token': 'fixture-workbook'}, {'file_token': 'keep-other'}]}
        user = {'open_id': 'ou_fixture', 'name': '隔离账号'}

        def prepare(payload, *, job_id, **_):
            staged = self.orders.work_order_root / 'pending' / job_id / 'manual.txt'
            staged.parent.mkdir(parents=True, exist_ok=True)
            staged.write_bytes(b'fixture instruction')
            spec = {key: copy.deepcopy(before[key]) for key in ('work_type', 'scope', 'sop_id', 'sop_version', 'sop_name', 'operator', 'operators', 'reviewer')}
            spec['runs'] = [{**run, 'run_index': index} for index, run in enumerate(payload['polling_runs'], 1)]
            spec['steps'] = [{'step_id': 's1', 'content': '核实状态', 'operator_required': True, 'reviewer_required': True, 'photo_required': True}]
            spec['attachments'] = [{'attachment_id': 'manual', 'name': 'manual.txt', 'staged_path': str(staged),
                                    'sha256': hashlib.sha256(staged.read_bytes()).hexdigest()}]
            return {'polling_work_order_required': True, 'polling_work_order_spec': spec}

        def request(operation, runs, **extra):
            current = self.orders.get_group(target)
            return {'operation_id': operation, 'binding_id': current.get('binding_id', ''), 'version': current['version'],
                    'work_type': 'polling', 'scope': 'A', 'polling_sop_id': 'fixture-sop', 'polling_sop_version': 1,
                    'polling_operator_record_ids': ['op1', 'op2'], 'polling_reviewer_record_id': 'reviewer',
                    'polling_runs': runs, 'polling_run_count': len(runs), **extra}

        def read(*_):
            return True, {'record_id': target, 'fields': copy.deepcopy(remote)}

        def write(_, __, fields):
            remote.update(fields)
            return True, target

        with patch('lan_bitable_template_portal.server.query_record_by_id', side_effect=read), \
             patch('lan_bitable_template_portal.server.update_bitable_record_fields', side_effect=write), \
             patch.object(self.orders, 'prepare_start', side_effect=prepare), \
             patch.object(self.service, '_load_signature_people', return_value=[]):
            with self.assertRaisesRegex(PortalConflictError, '只能追加一份轮巡工单'):
                PortalRuntime.replace_polling_work_order(target, request('isolated-polling-wrong-add', [second], append_only=True), user=user)
            with self.assertRaisesRegex(PortalConflictError, '只能追加一份轮巡工单'):
                wrong_roles = request('isolated-polling-wrong-roles', [first, second], append_only=True,
                                      polling_operator_record_ids=['op2'])
                PortalRuntime.replace_polling_work_order(target, wrong_roles, user=user)
            self.assertEqual(self.orders.get_group(target), before)
            add = request('isolated-polling-add-0001', [first, second], append_only=True)
            added = PortalRuntime.replace_polling_work_order(target, add, user=user)
            self.assertEqual(added, PortalRuntime.replace_polling_work_order(target, add, user=user))
            self.assertTrue(PortalRuntime._work_order_end_error(target_record_id=target, work_type='polling', fields=remote))
            PortalRuntime._sync_polling_work_order_binding(self.orders.get_group(target))
            current = self.orders.get_group(target)
            self.assertEqual(current['state'], 'active')
            self.assertEqual(current['steps'][0]['operator_confirmation'], before['steps'][0]['operator_confirmation'])
            self.assertEqual(Path(current['steps'][0]['photos'][0]['path']).read_bytes(), Path(before['steps'][0]['photos'][0]['path']).read_bytes())
            self.assertFalse(current['steps'][1]['operator_confirmation'])
            self.assertEqual(remote['工单附件'], [{'file_token': 'keep-other'}])
            with self.assertRaises(PollingWorkOrderTokenError):
                self.orders.validate_group_token(old_token, target)
            with self.assertRaises(PortalConflictError):
                PortalRuntime.replace_polling_work_order(target, request('isolated-polling-deny-0002', [second]), user=user)
            remove_second = request('isolated-polling-remove-0003', [first])
            PortalRuntime.replace_polling_work_order(target, remove_second, user=user)
            PortalRuntime._sync_polling_work_order_binding(self.orders.get_group(target))
            self.assertEqual(self.orders.get_group(target)['state'], 'upload_pending')
            with self.assertRaises(PortalConflictError):
                PortalRuntime.replace_polling_work_order(target, request('isolated-polling-unbind-0004', [], remove=True), user=user)
            unbind = request('isolated-polling-unbind-0005', [], remove=True, discard_progress=True)
            PortalRuntime.replace_polling_work_order(target, unbind, user=user)
            PortalRuntime._sync_polling_work_order_binding(self.orders.get_group(target))
            self.assertFalse(remote['是否涉及重要操作'])
            self.assertFalse(PortalRuntime._work_order_end_error(target_record_id=target, work_type='polling', fields=remote))
            self.assertEqual(self.orders.get_group(target)['cancel_reason'], 'manual_unbound')
            PortalRuntime.replace_polling_work_order(target, request('isolated-polling-readd-0006', [first]), user=user)
            PortalRuntime._sync_polling_work_order_binding(self.orders.get_group(target))
            self.assertTrue(remote['是否涉及重要操作'])
            self.assertFalse(self.orders.get_group(target)['steps'][0]['operator_confirmation'])
            # An already-started notice that originally had no work order can add one, too.
            initial = request('isolated-polling-first-0007', [second], append_only=True)
            target = 'rec-initially-exempt'
            remote.update({'是否涉及重要操作': False, '操作人': '', '现场复核人': ''})
            initial.update(binding_id='', version=0)
            with patch.object(PortalRuntime, 'polling_work_order_public_relay_enabled', return_value=False):
                PortalRuntime.replace_polling_work_order(target, initial, user=user)
            PortalRuntime._sync_polling_work_order_binding(self.orders.get_group(target))
            self.assertTrue(remote['是否涉及重要操作'])
            self.assertEqual(self.orders.get_group(target)['runs'][0]['from_unit'], '4#')
            PortalRuntime.replace_polling_work_order(target, request('isolated-polling-add-0008', [first, second]), user=user)
            PortalRuntime._sync_polling_work_order_binding(self.orders.get_group(target))
            self.orders.activate(self.orders.role_token(target, 'operator'), run_index=2,
                                 expected_version=self.orders.get_group(target)['version'])
            active_step = self.orders.get_group(target)['steps'][1]
            PortalRuntime.replace_polling_work_order(target, request('isolated-polling-first-remove-0009', [second]), user=user)
            PortalRuntime._sync_polling_work_order_binding(self.orders.get_group(target))
            surviving = self.orders.get_group(target)
            self.assertEqual(surviving['selected_run_index'], 1)
            self.assertEqual(surviving['steps'][0]['activated_at_ts'], active_step['activated_at_ts'])
            self.assertEqual(surviving['steps'][0]['step_key'], '1:1')
            reversed_run = {**second, 'from_unit': '5#', 'to_unit': '4#'}
            with self.assertRaises(PortalConflictError):
                PortalRuntime.replace_polling_work_order(target, request('isolated-polling-change-0010', [reversed_run]), user=user)
            PortalRuntime.replace_polling_work_order(target, request('isolated-polling-change-0011', [reversed_run], discard_progress=True), user=user)
            PortalRuntime._sync_polling_work_order_binding(self.orders.get_group(target))
            changed = self.orders.get_group(target)
            self.assertEqual(changed['runs'][0]['from_unit'], '5#')
            self.assertEqual(changed['selected_run_index'], 0)
            self.assertEqual(changed['steps'][0]['activated_at_ts'], 0.0)

    def test_polling_notice_full_lifecycle_with_isolated_deliveries(self):
        from datetime import datetime, timedelta
        from clipflow_backend.main import FastAPIPortalController
        from lan_bitable_template_portal.dingtalk_notices import DingTalkNotices, NS as DINGTALK_NS
        from lan_bitable_template_portal.portal_service import CHANGE_CONFIRMATION_NAMESPACE
        from lan_bitable_template_portal.polling_work_orders import POLLING_WORK_ORDER_SUPERSEDED
        from upload_event_module.config import ALI_CONFIRMATION_FIELDS, POLLING_NOTICE_FIELDS as fields
        from upload_event_module.services.handlers.polling_notice import PollingNoticeHandler
        from openpyxl import load_workbook

        target = 'rec-isolated-polling-lifecycle'
        actor = 'ou_fixture_initiator'
        operator, reviewer = 'ou_fixture_operator', 'ou_fixture_reviewer'
        people = [{'record_id': 'fixture-op', 'name': '隔离操作人', 'open_id': operator},
                  {'record_id': 'fixture-replacement-op', 'name': '隔离替班操作人', 'open_id': 'ou_fixture_replacement_operator'},
                  {'record_id': 'fixture-review', 'name': '隔离审核人', 'open_id': reviewer}]
        handler = PollingNoticeHandler()
        records, remote_writes, messages, ding_messages, uploaded = {}, [], [], [], {}

        def query(record_id, notice_type):
            self.assertEqual(notice_type, '设备轮巡')
            if record_id not in records:
                return False, 'record not found'
            return True, {'record_id': record_id, 'fields': copy.deepcopy(records[record_id]),
                          'record_version': str(len(remote_writes))}

        def write(record_id, notice_type, patch_fields):
            self.assertEqual((record_id, notice_type), (target, '设备轮巡'))
            self.assertIn(record_id, records)
            records[record_id].update(copy.deepcopy(patch_fields))
            remote_writes.append(copy.deepcopy(patch_fields))
            return True, record_id

        def create(notice_type, payload, **kwargs):
            self.assertEqual(notice_type, '设备轮巡')
            self.assertFalse(records)
            records[target] = {}
            patch_fields = handler.build_create_fields(payload)
            payload._clipflow_written_fields = patch_fields
            return write(target, notice_type, patch_fields)

        def update(record_id, notice_type, payload):
            patch_fields = handler.build_update_fields(payload)
            payload._clipflow_written_fields = patch_fields
            return write(record_id, notice_type, patch_fields)

        def upload_file(*, file_path, file_name, **_):
            token = 'fixture-file-' + str(len(uploaded) + 1)
            uploaded[token] = {'name': file_name, 'bytes': Path(file_path).read_bytes()}
            return token

        def upload_image(content, *, file_name, **_):
            token = 'fixture-image-' + str(len(uploaded) + 1)
            uploaded[token] = {'name': file_name, 'bytes': bytes(content)}
            return True, token

        def send_personal(text, recipients, *, message_uuid):
            self.assertTrue(message_uuid)
            self.assertTrue(recipients)
            self.assertTrue(all(identity.startswith('ou_fixture_') for identity in recipients))
            self.assertNotIn(message_uuid, [entry['uuid'] for entry in messages], 'duplicate delivery')
            messages.append({'text': text, 'recipients': list(recipients), 'uuid': message_uuid})
            return True, 'fixture delivered', [{'open_id': identity, 'ok': True, 'message_id': 'fixture-msg-' + message_uuid}
                                                for identity in recipients]

        def send_ding(_transport, token, secret, text, **_):
            self.assertEqual((token, secret), ('fixture-token', 'fixture-secret'))
            ding_messages.append(text)
            return {'state': 'sent'}

        def require_fixture_module(_manager, session, module):
            self.assertEqual(session['user']['open_id'], actor)
            self.assertEqual(module, 'polling')

        guard = {'mock_external': False, 'real_write_allowed': True, 'reason': 'isolated transport fixture'}
        auth = Mock()
        auth.scope_allowed.side_effect = lambda session, scope: session['user']['open_id'] == actor and scope == 'A'
        for name, value in (
            ('external_real_write_guard', lambda: guard), ('query_record_by_id', query),
            ('create_bitable_record_by_payload', create), ('update_bitable_record_by_payload', update),
            ('update_bitable_record_fields', write), ('upload_media_to_feishu', upload_image),
            ('_send_text_to_open_ids_guarded', send_personal),
        ):
            self.enterContext(patch('lan_bitable_template_portal.server.' + name, side_effect=value))
        self.enterContext(patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value=guard))
        self.enterContext(patch('socket.socket.connect_ex', side_effect=AssertionError('No network')))
        self.enterContext(patch('socket.getaddrinfo', side_effect=AssertionError('No network resolution')))
        self.enterContext(patch('lan_bitable_template_portal.dingtalk_notice_time.query_record_by_id', side_effect=query))
        self.enterContext(patch('lan_bitable_template_portal.dingtalk_notice_time.update_bitable_record_fields', side_effect=write))
        self.enterContext(patch('lan_bitable_template_portal.portal_service.send_text_to_open_ids', side_effect=send_personal))
        self.enterContext(patch('lan_bitable_template_portal.module_access.require_module', side_effect=require_fixture_module))
        self.enterContext(patch('clipflow_backend.main._mock_external_enabled', return_value=False))
        self.enterContext(patch.object(PortalRuntime, 'auth_manager', auth))
        self.enterContext(patch.object(PortalRuntime, 'polling_work_order_public_relay_enabled', return_value=False))
        self.enterContext(patch.object(PortalRuntime, 'polling_work_order_public_relay_should_run', return_value=False))
        self.enterContext(patch.object(PortalRuntime, '_polling_work_order_public_base_url', return_value='http://fixture.invalid'))
        self.enterContext(patch.object(PortalRuntime, 'dispatch_notice_personal_messages', return_value=False))
        self.enterContext(patch.object(PortalRuntime, 'enqueue_message_job'))
        for worker in ('ensure_upload_wait_worker', 'ensure_source_refresh_worker', 'ensure_event_repair_worker',
                       'ensure_cabinet_notice_worker', 'ensure_message_workers', 'ensure_action_worker'):
            self.enterContext(patch.object(PortalRuntime, worker))
        self.enterContext(patch.object(self.service, '_polling_sop_cloud', None, create=True))
        self.enterContext(patch.object(self.service, '_load_signature_people', return_value=people))
        self.enterContext(patch.object(self.service, '_recipients_for_building_codes', return_value=('A', ['ou_fixture_duty'], '')))
        self.enterContext(patch.object(self.service, '_upload_bitable_file', side_effect=upload_file))
        self.enterContext(patch('openclaw_service.assistant.lighthouse_ai.unprotect_key', side_effect=lambda value: value))
        self.enterContext(patch('lan_bitable_template_portal.dingtalk_notices.DingTalkTransport.send', autospec=True, side_effect=send_ding))
        # Run the durable dispatcher synchronously so no test thread outlives the fake transport.
        self.enterContext(patch('lan_bitable_template_portal.dingtalk_notices.dispatch', side_effect=lambda runtime: DingTalkNotices(self.store).process(runtime)))
        group_send = self.enterContext(patch('upload_event_module.services.robot_webhook.send_text_to_chat_id', side_effect=AssertionError('No polling Feishu group delivery')))
        self.store.put_document(DINGTALK_NS, 'config', {'revision': 1, 'robots': [{
            'id': 'fixture-ding', 'revision': 1, 'name': '隔离钉钉群', 'enabled': True,
            'types': ['设备轮巡'], 'scopes': ['A'], 'token_cipher': 'fixture-token', 'secret_cipher': 'fixture-secret'}]})

        sop = self.orders.save_sop({'name': '隔离轮巡SOP', 'scope': 'A', 'work_type': 'polling', 'steps': [
            {'content': '核对{{from}}至{{to}}的状态', 'operator_required': True, 'reviewer_required': True, 'photo_required': True}]})
        sop = self.orders.add_sop_attachment(sop['sop_id'], file_name='fixture-sop.txt', content=b'fixture SOP', expected_version=sop['version'])
        site = self.store.put_notice_upload_attachment(open_id=actor, file_name='site.png', mime_type='image/png', content=fixtures._png_bytes())
        permit = self.store.put_notice_upload_attachment(open_id=actor, file_name='permit.png', mime_type='image/png', content=fixtures._png_bytes('#33a1cc'))
        first = {'from_unit': '1#', 'to_unit': '2#'}
        second = {'from_unit': '4#', 'to_unit': '5#'}
        revised = {'from_unit': '5#', 'to_unit': '4#'}
        selection = {'polling_sop_id': sop['sop_id'], 'polling_sop_version': sop['version'],
                     'polling_operator_record_ids': ['fixture-op'], 'polling_reviewer_record_id': 'fixture-review'}
        now = datetime.now().replace(second=0, microsecond=0)
        end_at = now + timedelta(minutes=30)
        common = {'_web_action_request': True, '_auth_open_id': actor, '_auth_user_name': '隔离发起人',
                  'work_type': 'polling', 'scope': 'A', 'manual': True, 'manual_id': 'manual:fixture-polling',
                  'title': 'A楼隔离冷源设备轮巡', 'building': 'A楼', 'building_codes': ['A'], 'specialty': '暖通',
                  'start_time': (now - timedelta(hours=1)).strftime('%Y-%m-%d %H:%M'),
                  'end_time': (now + timedelta(hours=3)).strftime('%Y-%m-%d %H:%M'), 'device': '制冷单元',
                  'content': '隔离测试两组制冷单元轮巡', 'impact': '无业务影响', 'progress': '准备就绪',
                  'dingtalk_robot_ids': ['fixture-ding']}

        def flush_deliveries():
            for _ in range(2):
                PortalRuntime.process_notice_personal_messages(limit=10)
                PortalRuntime.process_notice_robot_messages()
                FastAPIPortalController._run_scheduled_polling_relay(object())

        def submit(action, operation, **extra):
            payload = {**common, 'action': action, 'operation_id': operation, **extra}
            job_id, started = self.service.create_action_job(payload)
            self.assertTrue(started)
            PortalRuntime._process_maintenance_action_job(job_id)
            return job_id, self.service.get_job(job_id)

        def change(operation, runs, *, fail_sync=False, **extra):
            before = self.orders.get_group(target)
            payload = {**selection, 'work_type': 'polling', 'scope': 'A', 'operation_id': operation,
                       'binding_id': before.get('binding_id', ''), 'version': before['version'],
                       'polling_run_count': len(runs), 'polling_runs': runs, **extra}
            result = PortalRuntime.replace_polling_work_order(target, payload, user={'open_id': actor, 'name': '隔离发起人'})
            self.assertEqual(result['state'], 'binding_pending')
            self.assertEqual(PortalRuntime.replace_polling_work_order(target, payload, user={'open_id': actor, 'name': '隔离发起人'}), result)
            if fail_sync:
                count = len(messages)
                with patch('lan_bitable_template_portal.server.update_bitable_record_fields', return_value=(False, 'fixture temporary failure')):
                    PortalRuntime.process_polling_work_order_uploads()
                    FastAPIPortalController._run_scheduled_polling_relay(object())
                self.assertEqual(self.orders.get_group(target)['state'], 'binding_pending')
                self.assertEqual(len(messages), count, 'do not notify with incomplete Bitable synchronization')
            self.assertEqual(PortalRuntime.process_polling_work_order_uploads()['failed'], 0)
            flush_deliveries()
            current = self.orders.get_group(target)
            counts = (len(remote_writes), len(messages), len(ding_messages))
            replay = PortalRuntime.replace_polling_work_order(target, payload, user={'open_id': actor, 'name': '隔离发起人'})
            self.assertEqual((replay['binding_id'], replay['state']), (current['binding_id'], current['state']))
            flush_deliveries()
            self.assertEqual((len(remote_writes), len(messages), len(ding_messages)), counts)
            return current

        def complete_run(index):
            op_token, rv_token = (self.orders.role_token(target, role) for role in ('operator', 'reviewer'))
            self.orders.activate(op_token, run_index=index, expected_version=self.orders.get_group(target)['version'])
            step_key = f'{index}:1'
            self.orders.add_step_photo(op_token, step_key=step_key, expected_version=self.orders.get_group(target)['version'],
                                       file_name=f'run-{index}.png', mime_type='image/png', content=fixtures._png_bytes())
            self.orders.confirm(op_token, step_key=step_key, expected_version=self.orders.get_group(target)['version'], actual_open_id=operator)
            self.orders.confirm(rv_token, step_key=step_key, expected_version=self.orders.get_group(target)['version'], actual_open_id=reviewer)

        start_id, start = submit('start', 'fixture-lifecycle-start', record_id='manual:fixture-polling',
                                 **selection, polling_runs=[first, second], polling_run_count=2,
                                 extra_images=[{'upload_id': site['upload_id']}], ali_confirmation_images=[{'upload_id': permit['upload_id']}])
        self.assertEqual(start['phase'], 'success', start.get('error'))
        flush_deliveries()
        self.assertEqual(records[target][fields['status']], '开始')
        self.assertTrue(records[target][fields['work_order_required']])
        self.assertEqual(records[target][fields['work_order_operator']], '隔离操作人')
        self.assertEqual(records[target][fields['work_order_reviewer']], '隔离审核人')
        self.assertEqual(len(records), 1)
        self.assertEqual(self.service.get_job(start_id)['message_delivery_state'], 'sent')
        self.assertEqual(self.service.get_job(start_id)['feishu_group_state'], 'skipped')
        self.assertEqual(self.service.get_job(start_id)['dingtalk_state'], 'sent')
        actual_start = records[target][fields['actual_start']]
        permit_task = self.store.get_document(CHANGE_CONFIRMATION_NAMESPACE, target)
        self.assertTrue(permit_task)
        with patch('lan_bitable_template_portal.ali_screenshot_review.review', side_effect=lambda _, task: {
            'status': 'matched', 'fingerprint': task['screenshot_fingerprint'], 'reason': '隔离审核匹配'}):
            reviewed = PortalRuntime._process_change_confirmation_task(permit_task)
        self.assertEqual(reviewed['state'], 'confirmed')
        self.assertTrue(records[target][ALI_CONFIRMATION_FIELDS['h_confirmation']])
        initial = self.orders.get_group(target)
        self.assertEqual(initial['state'], 'active')
        self.assertTrue(initial['notifications']['operator']['sent'])
        self.assertTrue(initial['notifications']['reviewer']['sent'])
        old_token = self.orders.role_token(target, 'operator')
        complete_run(1)
        completed = self.orders.get_group(target)['steps'][0]
        changed = change('fixture-lifecycle-modify', [first, revised], fail_sync=True,
                         polling_operator_record_ids=['fixture-replacement-op'])
        self.assertEqual(changed['runs'][1]['from_unit'], '5#')
        self.assertEqual(records[target][fields['work_order_operator']], '隔离替班操作人')
        self.assertEqual(changed['notifications']['operator']['recipient_open_id'], 'ou_fixture_replacement_operator')
        self.assertEqual(changed['steps'][0]['operator_confirmation'], completed['operator_confirmation'])
        self.assertEqual(Path(changed['steps'][0]['photos'][0]['path']).read_bytes(), Path(completed['photos'][0]['path']).read_bytes())
        self.assertFalse(changed['steps'][1]['operator_confirmation'])
        with self.assertRaises(PollingWorkOrderTokenError):
            self.orders.validate_group_token(old_token, target)
        removed = change('fixture-lifecycle-delete', [first], polling_operator_record_ids=['fixture-replacement-op'])
        self.assertEqual(removed['state'], 'completed')
        old_workbook = records[target][fields['work_order_attachments']][0]['file_token']
        self.assertIn(old_workbook, uploaded)
        records[target][fields['work_order_attachments']].append({'file_token': 'fixture-manual-attachment'})
        new = change('fixture-lifecycle-add', [first, second])
        self.assertEqual(new['state'], 'active')
        self.assertEqual(records[target][fields['work_order_operator']], '隔离操作人')
        self.assertFalse(new['steps'][1]['operator_confirmation'])
        self.assertNotIn({'file_token': old_workbook}, records[target][fields['work_order_attachments']])
        self.assertIn({'file_token': 'fixture-manual-attachment'}, records[target][fields['work_order_attachments']])
        self.assertTrue(PortalRuntime._work_order_end_error(target_record_id=target, work_type='polling', fields=records[target]))
        messages_before_end = (len(messages), len(ding_messages))
        _, rejected = submit('end', 'fixture-lifecycle-premature-end', record_id=target, target_record_id=target,
                             active_item_id=target, progress='尚有工单待完成')
        self.assertEqual(rejected['phase'], 'failed')
        flush_deliveries()
        self.assertEqual((len(messages), len(ding_messages)), messages_before_end)
        self.assertEqual(records[target][fields['status']], '开始')
        complete_run(2)
        self.assertEqual(PortalRuntime.process_polling_work_order_uploads()['failed'], 0)
        final_group = self.orders.get_group(target)
        self.assertEqual(final_group['state'], 'completed')
        self.assertTrue(all(self.orders._step_done(step) for step in final_group['steps']))
        self.assertEqual(PortalRuntime._work_order_end_error(target_record_id=target, work_type='polling', fields=records[target]), '')
        final_file = next(item['file_token'] for item in records[target][fields['work_order_attachments']]
                          if item['file_token'] != 'fixture-manual-attachment')
        self.assertNotEqual(final_file, old_workbook)
        from io import BytesIO
        workbook = load_workbook(BytesIO(uploaded[final_file]['bytes']))
        try:
            self.assertEqual(len(workbook.sheetnames), 2)
            self.assertIn('1#', workbook.sheetnames[0])
            self.assertIn('4#', workbook.sheetnames[1])
            self.assertEqual(workbook.worksheets[0]['C3'].value, '隔离操作人')
        finally:
            workbook.close()
        # Advance the isolated robot rate window, rather than sleeping or touching a real group.
        self.store.put_document(DINGTALK_NS, 'rate:fixture-ding', {'next_at': 0})
        end_id, end = submit('end', 'fixture-lifecycle-end', record_id=target, target_record_id=target,
                             active_item_id=target, progress='全部轮巡操作已完成', actual_action_time=end_at.strftime('%Y-%m-%d %H:%M'))
        self.assertEqual(end['phase'], 'success', end.get('error'))
        flush_deliveries()
        self.assertEqual(records[target][fields['status']], '结束')
        self.assertEqual(records[target][fields['actual_start']], actual_start)
        self.assertEqual(records[target][fields['actual_end']], int(end_at.timestamp() * 1000))
        self.assertTrue(records[target][ALI_CONFIRMATION_FIELDS['ali_confirmation_snapshot']])
        self.assertTrue(records[target][ALI_CONFIRMATION_FIELDS['h_confirmation']])
        self.assertEqual(records[target][fields['work_order_attachments']], [{'file_token': 'fixture-manual-attachment'}, {'file_token': final_file}])
        self.assertFalse(self.store.list_visible_qt_active_items())
        self.assertEqual(self.service.get_job(end_id)['message_delivery_state'], 'sent')
        self.assertEqual(self.service.get_job(end_id)['dingtalk_state'], 'sent')
        closed_group = self.orders.get_group(target)
        self.assertEqual(closed_group['state'], 'cancelled')
        self.assertEqual(closed_group['cancel_reason'], 'target_terminal')
        self.assertEqual(closed_group['steps'], final_group['steps'])
        with self.assertRaises(PollingWorkOrderTokenError):
            self.orders.validate_group_token(self.orders.role_token(target, 'operator'), target)
        self.assertEqual(len(ding_messages), 2)
        self.assertIn('状态：开始', ding_messages[0])
        self.assertIn('状态：结束', ding_messages[1])
        group_send.assert_not_called()
        self.assertEqual(self.service.get_job(end_id)['feishu_group_state'], 'skipped')
        invites = [message for message in messages if '工单待确认' in message['text'] or '工单已重新绑定' in message['text']]
        self.assertEqual(len(invites), 6)
        self.assertEqual(len([message for message in messages if '【设备轮巡】状态：' in message['text']]), 2)
        self.assertTrue(self.store.get_document(POLLING_WORK_ORDER_SUPERSEDED, 'fixture-lifecycle-delete'))
        self.assertTrue(self.store.get_document(POLLING_WORK_ORDER_SUPERSEDED, 'fixture-lifecycle-add'))
        print('ISOLATED lifecycle: one Bitable record, two completed runs, two workbooks, 6 work-order invites, 2 personal notices, 2 DingTalk notices, Feishu group skipped by policy.')

    def test_local_restore_failure_retries_without_repeating_remote_undo(self):
        for work_type in ('polling', 'maintenance', 'adjust'):
            target = 'rec-failure-' + work_type
            self.group(work_type, target)
            undo_id = self.checkpoint(target, work_type)
            self.stop_notice(target, work_type)
            original = self.store.put_document
            def fail(namespace, key, payload):
                if namespace == POLLING_WORK_ORDER_NAMESPACE and key == target:
                    raise OSError('synthetic local write failure')
                return original(namespace, key, payload)
            with patch('lan_bitable_template_portal.server.external_real_write_guard',
                       return_value={'mock_external': False, 'real_write_allowed': True, 'reason': ''}), \
                 patch('lan_bitable_template_portal.server.update_bitable_record_fields', return_value=(True, target)) as update:
                with patch.object(self.store, 'put_document', side_effect=fail):
                    with self.assertRaisesRegex(OSError, 'local write failure'):
                        PortalRuntime.execute_notice_undo(undo_id)
                self.assertEqual(self.store.get_notice_undo_action(undo_id)['status'], 'available')
                self.assertEqual(self.orders.get_group(target)['state'], 'cancelled')
                self.orders = PollingWorkOrderService(self.store)
                PortalRuntime.execute_notice_undo(undo_id)
                update.assert_called_once()
            self.assertEqual(self.store.get_notice_undo_action(undo_id)['status'], 'undone')
            self.assertEqual(self.end_error(target, work_type), '')

    def test_final_undo_marker_failure_retries_local_repair_idempotently(self):
        target = 'rec-marker'
        self.group(target=target)
        undo_id = self.checkpoint(target, 'polling')
        self.stop_notice(target, 'polling')
        original = self.store.mark_notice_undo_action
        def fail(identity, status, **kwargs):
            return False if status == 'undone' else original(identity, status, **kwargs)
        with patch('lan_bitable_template_portal.server.external_real_write_guard',
                   return_value={'mock_external': False, 'real_write_allowed': True, 'reason': ''}), \
             patch('lan_bitable_template_portal.server.update_bitable_record_fields', return_value=(True, target)) as update:
            with patch.object(self.store, 'mark_notice_undo_action', side_effect=fail):
                with self.assertRaisesRegex(Exception, '回退状态保存未完成'):
                    PortalRuntime.execute_notice_undo(undo_id)
            before = self.orders.get_group(target)
            PortalRuntime.execute_notice_undo(undo_id)
            self.assertEqual(self.orders.get_group(target), before)
            update.assert_called_once()

    def test_legacy_cancelled_completion_and_pending_upload_are_recovered(self):
        for work_type in ('polling', 'maintenance', 'adjust'):
            for uploaded in (False, True):
                target = f'rec-legacy-{work_type}-{uploaded}'
                before = self.group(work_type, target, uploaded=uploaded)
                undo_id = self.checkpoint(target, work_type)
                legacy = {**before, 'state': 'cancelled', 'cancel_reason': 'target_terminal'}
                if work_type == 'polling':
                    legacy.pop('work_type')
                self.store.put_document(POLLING_WORK_ORDER_NAMESPACE, target, legacy)
                PortalRuntime.execute_notice_undo(undo_id)
                self.assertEqual(self.end_error(target, work_type), '')
                self.assertEqual(self.orders.get_group(target)['state'], 'completed' if uploaded else 'upload_pending')

    def test_incomplete_legacy_and_current_orders_stay_blocked(self):
        for legacy in (False, True):
            for work_type in ('polling', 'maintenance', 'adjust'):
                target = f'rec-incomplete-{work_type}-{legacy}'
                before = self.group(work_type, target, finished=False)
                before.update(uploaded_file_tokens=['old-workbook'], upload_completed_at='old timestamp')
                self.store.put_document(POLLING_WORK_ORDER_NAMESPACE, target, before)
                undo_id = self.checkpoint(target, work_type)
                self.stop_notice(target, work_type)
                if legacy:
                    cancelled = self.orders.get_group(target)
                    cancelled.pop('state_before_cancel', None)
                    self.store.put_document(POLLING_WORK_ORDER_NAMESPACE, target, cancelled)
                PortalRuntime.execute_notice_undo(undo_id)
                self.assertIn('尚未全部完成', self.end_error(target, work_type))
                self.assertEqual(self.orders.get_group(target)['steps'], before['steps'])

    def test_legacy_automatic_steps_use_original_completion_rule_and_finished_cursor(self):
        with self.assertRaisesRegex(Exception, '至少需要'):
            self.orders._normalized_steps([{'content': 'new unsigned', 'operator_required': False, 'reviewer_required': False}])
        for finished_cursor in (False, True):
            target = f'rec-auto-{finished_cursor}'
            group = self.group(target=target)
            group['steps'].append({'step_key': '2:2', 'operator_required': False, 'reviewer_required': False,
                                   'content': 'legacy automatic step'})
            group.update(current_index=len(group['steps']) if finished_cursor else 0,
                         state='cancelled', cancel_reason='target_terminal')
            self.store.put_document(POLLING_WORK_ORDER_NAMESPACE, target, group)
            undo_id = self.checkpoint(target, 'polling')
            PortalRuntime.execute_notice_undo(undo_id)
            self.assertEqual(self.end_error(target, 'polling') == '', finished_cursor)

    def test_restore_is_bound_to_target_type_and_terminal_reason(self):
        first = self.group(target='rec-first')
        second = self.group(target='rec-second')
        undo_id = self.checkpoint('rec-first', 'polling')
        self.stop_notice('rec-first', 'polling')
        self.stop_notice('rec-second', 'polling')
        other = self.orders.get_group('rec-second')
        PortalRuntime.execute_notice_undo(undo_id)
        self.assertEqual(self.orders.get_group('rec-second'), other)
        for changes in ({'cancel_reason': 'target_deleted'}, {'cancel_reason': 'work_order_exempt'},
                        {'work_type': 'maintenance'}, {'target_record_id': 'rec-other'},
                        {'group_id': 'rec-other'}, {'state': 'stopped'}):
            candidate = {**first, 'state': 'cancelled', 'cancel_reason': 'target_terminal', **changes}
            self.store.put_document(POLLING_WORK_ORDER_NAMESPACE, 'rec-first', candidate)
            self.orders.restore_ended_group('rec-first', work_type='polling')
            self.assertEqual(self.orders.get_group('rec-first'), candidate)

    def test_pending_attachment_and_delay_guards_are_preserved(self):
        for state in ('upload_pending', 'completed'):
            target = 'rec-delay-' + state
            before = self.group(target=target, uploaded=state == 'completed')
            undo_id = self.checkpoint(target, 'polling')
            self.stop_notice(target, 'polling')
            group = self.orders.get_group(target)
            group['steps'][0].update(delay_reminder_minutes=1, delay_reminder={'due_at_ts': time.time() + 120})
            self.store.put_document(POLLING_WORK_ORDER_NAMESPACE, target, group)
            PortalRuntime.execute_notice_undo(undo_id)
            self.assertEqual(self.orders.get_group(target)['state'], state)
            self.assertIn('延时提醒尚未到期', self.end_error(target, 'polling'))
            self.assertEqual(self.orders.get_group(target)['uploaded_file_tokens'], before['uploaded_file_tokens'])

    def test_legacy_already_applied_undo_recovers_only_from_current_exact_notice(self):
        for finished in (False, True):
            target = f'rec-already-undone-{finished}'
            self.group(target=target, finished=finished)
            undo_id = self.checkpoint(target, 'polling')
            self.stop_notice(target, 'polling')
            legacy = self.orders.get_group(target)
            legacy.pop('state_before_cancel')
            self.store.put_document(POLLING_WORK_ORDER_NAMESPACE, target, legacy)
            undo = self.store.get_notice_undo_action(undo_id)
            self.service.restore_notice_undo_local(undo, target_record_id=target)
            self.store.mark_notice_undo_action(undo_id, 'undone', payload_patch={'restored_target_record_id': target})
            self.orders = PollingWorkOrderService(self.store)
            self.assertEqual(self.end_error(target, 'polling') == '', finished)
            self.assertEqual(self.orders.get_group(target)['state'], 'completed' if finished else 'active')

    def test_cancelled_order_is_not_recovered_from_unapplied_or_other_notice_undo(self):
        target = 'rec-unconfirmed'
        self.group(target=target)
        undo_id = self.checkpoint(target, 'polling')
        self.stop_notice(target, 'polling')
        legacy = self.orders.get_group(target)
        legacy.pop('state_before_cancel')
        self.store.put_document(POLLING_WORK_ORDER_NAMESPACE, target, legacy)
        undo = self.store.get_notice_undo_action(undo_id)
        self.service.restore_notice_undo_local(undo, target_record_id=target)
        self.assertIn('尚未全部完成', self.end_error(target, 'polling'))
        self.assertEqual(self.orders.get_group(target), legacy)
        other_id = self.checkpoint('rec-other-undo', 'polling')
        self.store.mark_notice_undo_action(other_id, 'undone')
        row = next(row for row in self.store.list_qt_active_items() if row['record_id'] == target)
        self.store.upsert_qt_active_item({**row['payload'], 'undo_restored_id': other_id}, section='other', origin='test')
        self.assertIn('尚未全部完成', self.end_error(target, 'polling'))
        self.assertEqual(self.orders.get_group(target), legacy)

    def test_unknown_remote_receipt_does_not_repeat_remote_or_mark_undo_applied(self):
        target = 'rec-unknown-remote'
        self.group(target=target)
        undo_id = self.checkpoint(target, 'polling')
        self.stop_notice(target, 'polling')
        original = self.store.mark_notice_undo_action
        def fail(identity, status, **kwargs):
            receipt = (kwargs.get('payload_patch') or {}).get('work_order_end_remote_receipt') or {}
            return False if receipt.get('state') == 'restored' else original(identity, status, **kwargs)
        with patch('lan_bitable_template_portal.server.external_real_write_guard',
                   return_value={'mock_external': False, 'real_write_allowed': True, 'reason': ''}), \
             patch('lan_bitable_template_portal.server.update_bitable_record_fields', return_value=(True, target)) as update:
            with patch.object(self.store, 'mark_notice_undo_action', side_effect=fail):
                with self.assertRaisesRegex(Exception, '远端回执保存失败'):
                    PortalRuntime.execute_notice_undo(undo_id)
            with self.assertRaisesRegex(Exception, '远端回退结果尚未确认'):
                PortalRuntime.execute_notice_undo(undo_id)
            update.assert_called_once()
        self.assertEqual(self.store.get_notice_undo_action(undo_id)['status'], 'available')
        self.assertEqual(self.orders.get_group(target)['state'], 'cancelled')

    def test_no_work_order_keeps_original_remote_failure_retry_without_new_receipt(self):
        for work_type in ('polling', 'maintenance', 'adjust'):
            for required in (False, None):
                target = f'rec-no-order-{work_type}-{required}'
                undo_id = self.checkpoint(target, work_type, required=required)
                with patch('lan_bitable_template_portal.server.external_real_write_guard',
                           return_value={'mock_external': False, 'real_write_allowed': True, 'reason': ''}), \
                     patch('lan_bitable_template_portal.server.update_bitable_record_fields',
                           side_effect=[(False, 'fixture original failure'), (True, target)]) as update, \
                     patch.object(self.orders, 'restore_ended_group', side_effect=AssertionError('No work order to restore')):
                    with self.assertRaisesRegex(Exception, 'fixture original failure'):
                        PortalRuntime.execute_notice_undo(undo_id)
                    self.assertNotIn('work_order_end_remote_receipt', self.store.get_notice_undo_action(undo_id))
                    self.assertTrue(PortalRuntime.execute_notice_undo(undo_id)['ok'])
                    self.assertEqual(update.call_count, 2)
                self.assertNotIn('work_order_end_remote_receipt', self.store.get_notice_undo_action(undo_id))

    def test_receipt_requires_matching_target_type_or_explicit_required_flag(self):
        for changes in ({'work_type': 'maintenance'}, {'target_record_id': 'rec-other'}, {'group_id': 'rec-other'}):
            target = 'rec-mismatch-' + next(iter(changes))
            self.group(target=target)
            group = self.orders.get_group(target)
            group.update(changes)
            self.store.put_document(POLLING_WORK_ORDER_NAMESPACE, target, group)
            undo_id = self.checkpoint(target, 'polling', required=False)
            PortalRuntime.execute_notice_undo(undo_id)
            self.assertNotIn('work_order_end_remote_receipt', self.store.get_notice_undo_action(undo_id))
            self.assertEqual(self.orders.get_group(target), group)
        target = 'rec-matching-local'
        self.group(target=target)
        undo_id = self.checkpoint(target, 'polling', required=False)
        self.stop_notice(target, 'polling')
        PortalRuntime.execute_notice_undo(undo_id)
        self.assertEqual(self.store.get_notice_undo_action(undo_id)['work_order_end_remote_receipt']['state'], 'restored')
        target = 'rec-required-missing-local'
        undo_id = self.checkpoint(target, 'polling', required=True)
        PortalRuntime.execute_notice_undo(undo_id)
        self.assertEqual(self.store.get_notice_undo_action(undo_id)['work_order_end_remote_receipt']['state'], 'restored')
        self.assertIn('无法核验', self.end_error(target, 'polling'))

    def test_untyped_remote_failure_for_work_order_is_not_assumed_safe_to_replay(self):
        target = 'rec-untyped-rejection'
        self.group(target=target)
        undo_id = self.checkpoint(target, 'polling')
        self.stop_notice(target, 'polling')
        with patch('lan_bitable_template_portal.server.external_real_write_guard',
                   return_value={'mock_external': False, 'real_write_allowed': True, 'reason': ''}), \
             patch('lan_bitable_template_portal.server.update_bitable_record_fields',
                   return_value=(False, 'fixture provider rejection text')) as update:
            with self.assertRaisesRegex(Exception, 'provider rejection'):
                PortalRuntime.execute_notice_undo(undo_id)
            with self.assertRaisesRegex(Exception, '尚未确认'):
                PortalRuntime.execute_notice_undo(undo_id)
            update.assert_called_once()


if __name__ == '__main__':
    unittest.main()
