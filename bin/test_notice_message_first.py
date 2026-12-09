"""Isolated delivery-before-archive checks with durable queues and no network."""
import asyncio
import copy
import threading
import time
from contextlib import ExitStack
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from bin import test_notice_delivery_source_recovery as fixtures
from lan_bitable_template_portal.portal_service import STATE_NS_ACTION_JOB
from lan_bitable_template_portal.workbench_lite import _detail_form


class NoticeMessageFirstTests(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.NoticeDeliverySourceRecoveryTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.addCleanup(self.fixture.tearDown)
        self.service, self.store, self.runtime = self.fixture.service, self.fixture.store, self.fixture.runtime
        self.enterContext(patch('lan_bitable_template_portal.server.external_real_write_guard',
            return_value={'mock_external': False, 'real_write_allowed': True}))
        self.fixture.auth.account_profile.return_value = {'modules': ['adjust']}
        self.runtime.enqueue_message_job = Mock()
        self.runtime.enqueue_action_job = Mock()
        self.runtime._hold_for_active_event = Mock(return_value=False)
        self.runtime.action_queue_event = threading.Event()
        self.prepared = {**self.fixture.prepared, 'work_type': 'adjust', 'notice_type': '设备调整',
                         'action': 'update', 'status': '更新', 'scope': '110', 'building': '110站',
                         'target_record_id': 'rec-target', 'active_item_id': 'active-fixture'}
        job = self.service.get_job('job-end')
        job.update(phase='uploading', prepared=copy.deepcopy(self.prepared), remote_written=False,
                   request={**job['request'], '_web_action_request': True, 'work_type': 'adjust', 'action': 'update'})
        self.service._jobs['job-end'] = job
        self.store.put_document(STATE_NS_ACTION_JOB, 'job-end', job)
        self.operation = self.store.begin_notice_remote_operation(
            operation_id='notice_action:job-end', operation_type='update',
            target_record_id='rec-target', request={'action': 'update', 'dingtalk_robot_ids': []})

    def stage(self):
        with patch('lan_bitable_template_portal.dingtalk_notices.DingTalkNotices.snapshot', return_value=[]), patch(
                'lan_bitable_template_portal.server.query_record_by_id', return_value=(True, {'fields': {}})):
            self.runtime._stage_message_first_notice('job-end', self.prepared, self.operation)

    def test_finished_or_changed_target_is_rejected_before_delivery_is_queued(self):
        for fields, version in (({'状态': '结束'}, ''), ({}, 'new-version')):
            with self.subTest(fields=fields), patch(
                    'lan_bitable_template_portal.server.external_real_write_guard', return_value={'mock_external': False, 'real_write_allowed': True}), patch(
                    'lan_bitable_template_portal.server.query_record_by_id', return_value=(True, {'fields': fields, 'record_version': version})), patch.object(
                    self.service, '_target_record_lifecycle', return_value={'finished': bool(fields)}):
                prepared = {**self.prepared, 'expected_record_version': 'old-version'}
                with self.assertRaises(Exception):
                    self.runtime._stage_message_first_notice('job-end', prepared, self.operation)
                self.assertFalse(self.store.list_outbox_events('notice_robot'))
                self.assertFalse(self.store.list_outbox_events('notice_personal'))

    def test_stage_commits_delivery_queues_without_upload_or_send(self):
        with patch('lan_bitable_template_portal.portal_service.send_text_to_open_ids') as send:
            self.stage()
        send.assert_not_called()
        self.assertEqual(self.service.get_job('job-end')['phase'], 'uploading')
        operation = self.store.get_notice_remote_operation(self.operation['operation_id'])
        self.assertNotEqual(operation['status'], 'completed')
        self.assertTrue(operation['result']['message_first'])
        self.assertEqual(operation['result']['robot_payload']['text'], self.prepared['text'])
        self.assertEqual(len(self.store.list_outbox_events('notice_robot')), 1)
        self.assertEqual(len(self.store.list_outbox_events('notice_personal')), 1)
        self.runtime.enqueue_message_job.assert_called_once_with('job-end')

    def test_update_reuses_archive_target_read_and_stages_before_writing(self):
        prepared = {**self.prepared, '_remote_operation_id': self.operation['operation_id'],
                    'expected_record_version': 'expected'}
        with patch('lan_bitable_template_portal.dingtalk_notices.DingTalkNotices.snapshot', return_value=[]), patch(
                'lan_bitable_template_portal.server.query_record_by_id',
                return_value=(True, {'fields': {}, 'record_version': 'expected'})) as read, patch.object(
                self.runtime, '_create_backend_undo_checkpoint', return_value=''), patch.object(
                self.runtime, '_upload_extra_images_for_notice', return_value=(True, '', [], [])), patch.object(
                self.runtime, '_upload_change_confirmation_images', return_value=(True, '', [], [])), patch.object(
                self.runtime, '_mark_local_notice_images_target_written'), patch(
                'lan_bitable_template_portal.server.update_bitable_record_by_payload') as write:
            def archive(*_):
                self.assertTrue(self.service.get_job('job-end')['message_first'])
                self.assertEqual(len(self.store.list_outbox_events('notice_robot')), 1)
                return True, 'saved'

            write.side_effect = archive
            outcome = self.runtime._execute_backend_prepared_upload(
                prepared, on_target_verified=lambda record: self.runtime._stage_message_first_notice(
                    'job-end', prepared, self.operation, archive_record=record))
        self.assertEqual(outcome, (True, 'saved', 'rec-target'))
        read.assert_called_once_with('rec-target', self.prepared['notice_type'])
        write.assert_called_once()

    def test_end_prefetch_holds_exact_target_lock_and_preserves_attachment_checks(self):
        from lan_bitable_template_portal import server

        request = {**self.prepared, 'action': 'end', 'work_type': 'change', 'notice_type': '变更通告',
                   '_web_action_request': True, '_auth_open_id': 'isolated-owner'}
        self.fixture.auth.account_profile.return_value = {'modules': ['change']}
        started, let_read_finish = threading.Event(), threading.Event()

        def query(record_id, notice_type):
            self.assertEqual((record_id, notice_type), ('rec-target', '变更通告'))
            started.set()
            self.assertTrue(let_read_finish.wait(2))
            return True, {'record_id': record_id, 'record_version': 'current',
                          'fields': {'变更状态': '开始', '过程现场图片': [{'file_token': 'site'}]}}

        with (patch.object(server, 'query_record_by_id', side_effect=query) as fetch,
              patch.object(server, 'update_bitable_record_by_payload') as write,
              patch.object(self.runtime, '_has_cumulative_site_photo_for_notice', return_value=False),
              ExitStack() as stack):
            identity, read, check = self.runtime._prefetch_web_end_target({'request': request}, stack)
            try:
                self.assertTrue(started.wait(2))
                self.assertEqual(identity, ('change', '变更通告', 'rec-target'))
                _key, owner, error = self.runtime._acquire_event_operation_lock(request, action_type='undo')
                self.assertFalse(owner)
                self.assertTrue(error)
            finally:
                let_read_finish.set()
            stage = Mock()
            result = self.runtime._execute_backend_prepared_upload(request, on_target_verified=stage,
                read_locked_target=read, check_target_lock=check)
            self.assertFalse(result[0])
            self.assertIn('阿里确认截图', result[1])
            fetch.assert_called_once()
            stage.assert_not_called()
            write.assert_not_called()
        lock_key, owner, error = self.runtime._acquire_event_operation_lock(request, action_type='undo')
        try:
            self.assertTrue(owner)
            self.assertFalse(error)
        finally:
            self.runtime._release_event_operation_lock(lock_key, owner)

    def test_bound_start_validates_once_and_cannot_create_a_duplicate(self):
        from lan_bitable_template_portal import server

        title = '110站隔离设备调整'
        prepared = {**self.prepared, 'action': 'start', 'title': title, 'building_codes': ['110'],
                    'polling_work_order_required': False, 'polling_work_order_exempt': False}
        config = server.get_field_config(prepared['notice_type'])
        title_field = config.get('title') or config.get('name') or '名称'
        record = {'fields': {title_field: title}, 'record_version': 'fixture-v1'}
        with patch('lan_bitable_template_portal.dingtalk_notices.DingTalkNotices.snapshot', return_value=[]), patch.object(
                server, 'query_record_by_id', return_value=(True, record)) as read, patch.object(
                self.service, '_target_record_lifecycle', return_value={'active': True, 'finished': False}) as lifecycle, patch.object(
                self.service, '_target_record_building_codes', return_value=['110']), patch.object(
                self.runtime, '_upload_change_confirmation_images', return_value=(True, '', [], [])), patch.object(
                self.runtime, '_create_backend_undo_checkpoint', return_value='undo-fixture'), patch.object(
                self.store, 'bind_notice_undo_target', return_value=True), patch.object(
                server, 'create_bitable_record_by_payload') as create:
            def stage(_):
                self.runtime._stage_message_first_notice(
                    'job-end', prepared, self.operation, start_verified=True)

            outcome = self.runtime._execute_backend_prepared_upload(prepared, on_target_verified=stage)
            self.assertEqual(outcome, (True, 'rec-target', 'rec-target'))
            read.assert_called_once_with('rec-target', prepared['notice_type'])
            create.assert_not_called()
            self.runtime.enqueue_message_job.assert_called_once_with('job-end')

            lifecycle.return_value = {'active': False, 'finished': True}
            stage_again = Mock()
            with self.assertRaises(server.PortalError):
                self.runtime._execute_backend_prepared_upload(prepared, on_target_verified=stage_again)
            stage_again.assert_not_called()
            create.assert_not_called()

    def test_admission_saves_expected_draft_and_replays_the_same_task(self):
        from lan_bitable_template_portal.notice_actions import workbench_draft_admission
        from lan_bitable_template_portal.portal_service import PortalConflictError

        session = {'user': {'open_id': 'isolated-draft-owner'}}
        def accept(operation, version, progress):
            payload = {'action': 'update', 'work_type': 'adjust', 'notice_type': '设备调整', 'scope': '110',
                       'operation_id': operation, 'target_record_id': 'rec-draft', 'record_id': 'rec-draft',
                       'progress': progress, '_auth_open_id': session['user']['open_id'],
                       'submit_draft': {'expected_version': version, 'fields': {'progress': progress}}}
            return self.service.create_action_job(payload, **workbench_draft_admission(self.runtime, session, payload))

        identity, started = accept('once', 0, '正在隔离验证')
        self.assertTrue(started)
        self.assertEqual(self.store.get_document(STATE_NS_ACTION_JOB, identity)['request']['draft_version'], 1)
        args = {'open_id': session['user']['open_id'], 'work_type': 'adjust', 'target_record_id': 'rec-draft'}
        saved = self.runtime.get_workbench_notice_draft(**args)
        self.assertEqual(saved['fields']['progress'], '正在隔离验证')
        self.assertEqual(accept('once', 0, '正在隔离验证'), (identity, False))
        with self.assertRaises(PortalConflictError):
            accept('stale-window', 0, '不应覆盖的内容')
        self.assertEqual(self.runtime.get_workbench_notice_draft(**args), saved)
        self.assertFalse(any((row['payload'].get('request') or {}).get('operation_id') == 'stale-window'
                             for row in self.store.list_documents(STATE_NS_ACTION_JOB)))

    def test_queue_recovery_does_not_reset_a_processing_lease(self):
        self.store.queue_accepted_notice_if_missing('job-end')
        self.assertEqual(self.runtime._dequeue_runtime_job('qt_action'), 'job-end')
        self.store.queue_accepted_notice_if_missing('job-end')
        self.assertFalse(self.runtime._dequeue_runtime_job('qt_action'))

    def test_action_enqueued_during_an_empty_lease_keeps_its_wakeup(self):
        def empty_lease(*args, **kwargs):
            self.runtime.action_queue_event.set()
            return []

        with patch.object(self.store, 'lease_runtime_queue_items', side_effect=empty_lease):
            self.assertFalse(self.runtime._dequeue_runtime_job('qt_action'))
        self.assertTrue(self.runtime.action_queue_event.is_set())

    def test_atomic_submission_keeps_original_per_account_draft_retention(self):
        from lan_bitable_template_portal import server

        owner, other = 'fixture-owner-a', 'fixture-owner-b'
        namespace = server.WORKBENCH_NOTICE_DRAFT_NAMESPACE
        now = time.time()
        old = self.runtime._workbench_draft_key(owner, 'adjust', 'rec-old')
        recent = self.runtime._workbench_draft_key(owner, 'adjust', 'rec-recent')
        expired = self.runtime._workbench_draft_key(owner, 'adjust', 'rec-expired')
        unrelated = self.runtime._workbench_draft_key(other, 'adjust', 'rec-unrelated')
        for key, expires_at in ((old, now + 600), (recent, now + 600), (expired, now - 1), (unrelated, now + 600)):
            self.store.put_document(namespace, key, {'expires_at': expires_at, 'version': 1})

        job = {'job_id': 'admitted-with-draft', 'phase': 'accepted', 'request': {
            'action': 'update', 'scope': '110', 'work_type': 'adjust', 'target_record_id': 'rec-new',
        }}
        with patch.object(server, 'WORKBENCH_NOTICE_DRAFT_MAX_PER_USER', 2):
            self.runtime.persist_workbench_notice_submission(job, {}, owner=owner, target='rec-new',
                                                              version=0, fields={'progress': '隔离进度'})
        self.assertIsNone(self.store.get_document(namespace, old))
        self.assertIsNone(self.store.get_document(namespace, expired))
        self.assertIsNotNone(self.store.get_document(namespace, recent))
        self.assertIsNotNone(self.store.get_document(namespace, unrelated))
        self.assertEqual(self.store.get_document(STATE_NS_ACTION_JOB, job['job_id'])['request']['draft_version'], 1)

    def test_submitted_draft_cleanup_leaves_a_recreated_draft_with_the_same_version(self):
        from lan_bitable_template_portal import server

        identity = {'open_id': 'isolated-owner', 'work_type': 'adjust', 'target_record_id': 'rec-draft'}
        key = self.runtime._workbench_draft_key(**identity)
        namespace = server.WORKBENCH_NOTICE_DRAFT_NAMESPACE
        self.store.put_document(namespace, key, {'version': 1, 'submission_job_id': 'isolated-job'})
        expected = {**identity, 'expected_version': 1, 'expected_submission_job_id': 'isolated-job'}
        self.assertTrue(self.runtime.delete_workbench_notice_draft(**expected)['deleted'])
        self.store.put_document(namespace, key, {'version': 1, 'fields': {'progress': '另一窗口的新草稿'}})
        self.assertFalse(self.runtime.delete_workbench_notice_draft(**expected)['deleted'])
        self.assertEqual(self.store.get_document(namespace, key)['fields']['progress'], '另一窗口的新草稿')

    def test_real_preview_reuses_matching_content_for_all_notice_actions_without_creating_a_job(self):
        from lan_bitable_template_portal.notice_actions import prepare_notice_submission, preview_notice_convergence
        from lan_bitable_template_portal.plan_convergence_send import NoticeConvergenceGuard
        from lan_bitable_template_portal.portal_service import PortalError

        matcher = Mock(return_value={'records': [{'hits': [{'blockId': 'fixture'}]}]})
        self.service._notice_plan_guard = NoticeConvergenceGuard(
            self.service, self.store, lambda: SimpleNamespace(_check_records=matcher)
        ).check
        controller = SimpleNamespace(_authorized_scope_or_error=lambda _, scope: scope, _get_ongoing=lambda _: [])
        session = {'user': {'open_id': 'isolated-preview-user'}}
        self.fixture.auth.account_profile.return_value = {'modules': ['repair', 'change', 'maintenance']}
        before = self.store.list_documents(STATE_NS_ACTION_JOB)
        for work, title in (('change', 'EA118_C01机房A楼隔离变更'), ('repair', 'EA118_C01机房A楼隔离空调检修'),
                            ('maintenance', 'EA118_C01机房A楼BAS-101隔离维保')):
            for action in ('start', 'update', 'end'):
                request = {'command_format': 'notice_command', 'action': action, 'work_type': work, 'scope': 'A',
                           'operation_id': f'preview-test-{work}-{action}', 'manual': True, 'manual_binding_choice': 'unbound',
                           'patch': {'title': title, 'content': '隔离检查', 'building_codes': ['A'], 'location': 'A楼',
                                     'execution_party': '厂维', 'repair_device': 'A-201空调',
                                     'start_time': '2026-12-08 09:00', 'end_time': '2026-12-08 10:00'}}
                if action != 'start':
                    request.update(target_record_id=f'rec-{work}', active_item_id=f'rec-{work}')
                result = asyncio.run(preview_notice_convergence(controller, self.runtime, session, request))
                self.assertEqual(result['state'], 'matched')
                actual, _ = asyncio.run(prepare_notice_submission(controller, self.runtime, session, request))
                normalized = self.service._normalize_request_notice_type(actual)
                checked = matcher.call_count
                self.service._notice_plan_guard(normalized)
                self.assertEqual(matcher.call_count, checked)
                self.service._notice_plan_guard({**normalized, 'content': '预览后改过的内容'})
                self.assertEqual(matcher.call_count, checked + 1)
        self.assertEqual(matcher.call_count, 18)
        self.assertEqual(matcher.call_args.args[1], 'maintenance_notices')
        self.assertEqual(self.store.list_documents(STATE_NS_ACTION_JOB), before)
        self.runtime.enqueue_action_job.assert_not_called()
        self.runtime.enqueue_message_job.assert_not_called()
        self.fixture.auth.account_profile.return_value = {'modules': ['adjust']}
        with self.assertRaises(PortalError):
            asyncio.run(preview_notice_convergence(controller, self.runtime, session, request))
        self.assertEqual(matcher.call_count, 18)

    def test_personal_send_precedes_archive_and_restart_does_not_resend(self):
        executor = fixtures.ManualExecutor()
        self.runtime.action_executor = executor
        self.runtime.action_worker_stop = False
        self.stage()
        self.assertEqual(len(executor.calls), 1)
        self.store.upsert_runtime_queue_item('message', 'job-end')
        self.runtime.process_notice_robot_messages = Mock()
        self.runtime.message_running_job_ids = set()
        self.runtime.message_scope_inflight = set()
        self.runtime.message_queue_event = threading.Event()
        with patch('lan_bitable_template_portal.portal_service.send_text_to_open_ids', side_effect=self.fixture.send_ok) as send:
            self.assertEqual(self.runtime._dequeue_runtime_job('message'), 'job-end')
            self.runtime._process_initial_message_job('job-end')
            self.assertFalse(self.runtime.message_running_job_ids)
            self.assertFalse(self.runtime.message_scope_inflight)
            executor.run()
            executor.calls[0][0].result()
            self.assertEqual(send.call_count, 2)
            self.assertEqual(self.store.list_runtime_queue_items('message', statuses=('done',))[0]['job_id'], 'job-end')
            original = self.store.get_document('notice_personal_delivery', 'job-end')
            self.assertTrue(self.service.get_job('job-end')['message_sent'])
            self.assertFalse(self.service.get_job('job-end')['remote_written'])
            self.service._jobs.clear()
            self.runtime.process_notice_personal_messages(limit=5)
            self.assertEqual(send.call_count, 2)
            self.assertEqual(self.store.get_document('notice_personal_delivery', 'job-end')['results'], original['results'])

    def test_group_send_does_not_mark_archive_complete_or_repeat(self):
        self.stage()
        self.runtime.dispatch_notice_personal_messages = Mock()
        with patch('lan_bitable_template_portal.event_notice_delivery.dispatch'), patch(
                'lan_bitable_template_portal.dingtalk_notices.dispatch'), patch(
                'lan_bitable_template_portal.server.send_robot_message_by_payload',
                return_value={'robot_sent': True, 'robot_skipped': False}) as send:
            self.runtime.process_notice_robot_messages()
            self.runtime.process_notice_robot_messages()
        send.assert_called_once()
        operation = self.store.get_notice_remote_operation(self.operation['operation_id'])
        self.assertNotEqual(operation['status'], 'completed')
        self.assertEqual(operation['result']['robot_delivery_state'], 'sent')

    def test_transient_archive_error_defers_original_task_and_keeps_message_receipts(self):
        self.stage()
        self.store.upsert_runtime_queue_item('qt_action', 'job-end')
        self.assertTrue(self.runtime._defer_message_first_archive('job-end', self.prepared, 'HTTP 503 unavailable'))
        job = self.service.get_job('job-end')
        self.assertEqual(job['phase'], 'archive_pending')
        self.assertEqual(job['prepared'], self.prepared)
        self.assertEqual(job['archive_retry_count'], 1)
        self.assertFalse(job['remote_written'])
        self.assertEqual(len(self.store.list_outbox_events('notice_robot')), 1)
        self.assertFalse(self.runtime._defer_message_first_archive('job-end', self.prepared, 'forbidden 403'))
        self.assertFalse(self.runtime._defer_message_first_archive('job-end', self.prepared,
            '目标多维记录已被其他用户修改，请刷新后重新提交。'))

    def test_message_queue_temporary_failure_preserves_independent_archive_task(self):
        self.stage()
        self.store.upsert_runtime_queue_item('message', 'job-end')
        self.runtime.process_notice_robot_messages = Mock(side_effect=RuntimeError('isolated queue failure'))
        self.runtime._release_message_scope = Mock()
        self.runtime._process_initial_message_job('job-end')
        job = self.service.get_job('job-end')
        self.assertEqual(job['phase'], 'uploading')
        self.assertFalse(job['remote_written'])
        queued = self.store.list_runtime_queue_items('message', statuses=('queued',), due_only=False)
        self.assertEqual([item['job_id'] for item in queued], ['job-end'])

    def test_delivery_queue_positions_cannot_rewind_archive_phase(self):
        self.stage()
        self.store.upsert_runtime_queue_item('message', 'job-end')
        for phase in ('uploading', 'archive_pending', 'success', 'failed'):
            with self.subTest(phase=phase):
                self.service.mark_job('job-end', phase=phase)
                self.runtime._update_message_queue_positions_locked()
                job = self.service.get_job('job-end')
                self.assertEqual(job['phase'], phase)
                self.assertEqual(job['message_queue_position'], 1)

    def test_late_delivery_receipt_only_patches_result_preserving_archive_status(self):
        self.stage()
        self.store.mark_notice_remote_operation(self.operation['operation_id'], status='remote_written')
        self.store.mark_notice_remote_operation(self.operation['operation_id'], status=None,
                                                result={'robot_delivery_state': 'sent'})
        self.assertEqual(self.store.get_notice_remote_operation(self.operation['operation_id'])['status'], 'remote_written')

    def test_start_archive_retries_only_the_original_frozen_create_token(self):
        operation_id = 'notice_action:start-replay'
        self.store.begin_notice_remote_operation(operation_id=operation_id, operation_type='start', request={})
        fields = {'名称': '隔离工具调整', '通告状态': '开始'}
        token = 'c2a24d24-7118-4aa7-8a2b-bc7a5c392ca1'
        self.store.mark_notice_remote_operation(operation_id, status='executing', result={
            'message_first': True, 'create_fields': fields, 'create_client_token': token})
        prepared = {**self.prepared, 'action': 'start', 'target_record_id': '', 'record_id': ''}
        with patch.object(self.runtime, '_existing_target_for_prepared_start', return_value=''), patch.object(
                self.runtime, '_find_replayed_start_target', return_value=('', '')), patch.object(
                self.runtime, '_check_current_notice_actor'), patch.object(
                self.runtime, '_remote_record_matches_prepared', return_value=True), patch(
                'lan_bitable_template_portal.server.external_real_write_guard', return_value={'mock_external': False, 'real_write_allowed': True}), patch(
                'lan_bitable_template_portal.server.query_record_by_id', return_value=(True, {'fields': fields})), patch(
                'upload_event_module.services.feishu_service.create_bitable_record_fields',
                side_effect=[(False, 'HTTP 503'), (True, 'rec-created')]) as create:
            for expected in (False, True):
                operation = self.store.get_notice_remote_operation(operation_id)
                result = self.runtime._reconcile_notice_remote_intent(prepared, operation)
                self.assertEqual(result[0], expected)
            result = self.runtime._reconcile_notice_remote_intent(prepared, self.store.get_notice_remote_operation(operation_id))
            self.assertTrue(result[0])
        self.assertEqual(create.call_count, 2)
        for call in create.call_args_list:
            self.assertEqual(call.args[1], fields)
            self.assertEqual(call.kwargs['client_token'], token)
        self.assertEqual(self.store.get_notice_remote_operation(operation_id)['target_record_id'], 'rec-created')

    def test_message_staging_alone_is_not_an_uncertain_cloud_create(self):
        operation = {'operation_type': 'start', 'status': 'executing',
                     'result': {'message_first': True, 'robot_payload': {'text': '隔离通告'}}}
        self.assertFalse(self.runtime._remote_operation_outcome_uncertain(operation))
        operation['result']['create_client_token'] = 'persisted-token'
        self.assertTrue(self.runtime._remote_operation_outcome_uncertain(operation))

    def test_event_and_qt_requests_keep_their_existing_flow(self):
        self.runtime._stage_message_first_notice('job-end', {**self.prepared, 'work_type': 'event'}, self.operation)
        job = self.service.get_job('job-end')
        job['request'].pop('_web_action_request')
        self.service._jobs['job-end'] = job
        self.runtime._stage_message_first_notice('job-end', self.prepared, self.operation)
        self.runtime.enqueue_message_job.assert_not_called()

    def test_external_write_guard_prevents_message_staging(self):
        for guard in ({'real_write_allowed': False, 'mock_external': False},
                      {'real_write_allowed': False, 'mock_external': True}):
            with self.subTest(guard=guard), patch('lan_bitable_template_portal.server.external_real_write_guard', return_value=guard):
                self.stage()
            self.assertFalse(self.service.get_job('job-end').get('message_first'))
            self.assertFalse(self.store.list_outbox_events('notice_robot'))
            self.runtime.enqueue_message_job.assert_not_called()

    def test_prepared_text_follows_requested_action_for_all_regular_notice_types(self):
        methods = {'maintenance': 'prepare_maintenance_action', 'change': 'prepare_change_action',
                   'repair': 'prepare_repair_action', 'adjust': 'prepare_simple_manual_notice_action',
                   'polling': 'prepare_simple_manual_notice_action', 'power': 'prepare_simple_manual_notice_action'}
        for work, method in methods.items():
            for action, status in (('update', '更新'), ('end', '结束')):
                with self.subTest(work=work, action=action), patch.object(self.service, method,
                        return_value={**self.prepared, 'work_type': work, 'action': action, 'status': '开始'}), patch(
                        'lan_bitable_template_portal.dingtalk_notices.DingTalkNotices.snapshot', return_value=[]):
                    prepared = self.service.prepare_workbench_action(
                        {'work_type': work, 'action': action, 'dingtalk_robot_ids': ['isolated']}, job_id='job-end')
                    self.assertEqual(prepared['action'], action)
                    self.assertEqual(prepared['status'], status)
                    self.assertIn('状态：' + status, prepared['text'])

    def test_linked_ongoing_change_never_renders_as_a_new_start(self):
        ongoing = {'work_type': 'change', 'notice_type': '变更通告', 'title': '隔离变更',
                   'target_record_id': 'rec-target', 'source_record_id': 'rec-plan',
                   'active_item_id': 'active-fixture', 'building': 'D楼', 'status': '开始'}
        html = _detail_form(record=None, ongoing_item=ongoing, scope='D', work_type='change',
                            manual=True, parsed_action='start')
        self.assertIn('data-action="update"', html)
        self.assertNotIn('name="submit_action" value="start"', html)
        self.assertIn('name="submit_action" value="update"', html)


if __name__ == '__main__':
    unittest.main()
