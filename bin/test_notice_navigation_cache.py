"""Local-only notice reads; no cloud calls or business writes."""
import copy
from contextlib import closing, nullcontext
import ast
import asyncio
import hashlib
import json
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lan_bitable_template_portal.portal_service import MaintenancePortalService
from lan_bitable_template_portal.workbench_lite import _draft_from_record
from test_lighthouse_notice_command_regression import VALID_STARTS


class NoticeNavigationCacheTests(unittest.TestCase):
    def test_qt_refresh_reuses_one_handle_and_orders_partial_source_snapshots(self):
        from lan_bitable_template_portal.state_store import LanPortalStateStore
        with tempfile.TemporaryDirectory() as tmp:
            store = LanPortalStateStore(Path(tmp) / 'local.sqlite')
            keys = store.SOURCE_TABLE_KEYS
            with closing(store._connect()) as connection:
                store._ensure_schema_locked(connection)
                connection.execute("INSERT OR REPLACE INTO meta VALUES ('active_source_snapshot_id','legacy')")
                for index in (2, 1, 0):
                    key = keys[index]
                    sid = f'v{index}'
                    connection.execute("INSERT OR REPLACE INTO meta VALUES (?,?)", (store._source_table_active_meta_key(key), sid))
                    connection.execute("""INSERT INTO source_table_snapshot_manifest
                        (snapshot_id, source_key, status, started_at, created_at, updated_at)
                        VALUES(?,?,?,1,1,?)""", (sid, key, 'failed' if index == 1 else 'active', index + 1))
                connection.commit()
            with patch.object(store, '_connect', wraps=store._connect) as connect:
                with store.keep_wal_open():
                    store.get_ongoing_snapshot_meta()
                    result = store.active_source_snapshot_meta()
                    store.qt_active_items_meta()
                    store.get_ongoing_snapshot()
                    store.list_visible_qt_active_items()
                    store.qt_active_items_stats()
                self.assertEqual(connect.call_count, 1)
            self.assertEqual(result['snapshot_id'], 'v0|v2')
            self.assertEqual(result['updated_at'], 3)
            self.assertEqual(set(result['source_versions']), {keys[0], keys[2]})
            with closing(store._connect()) as connection:
                connection.execute("UPDATE source_table_snapshot_manifest SET status='failed'")
                connection.commit()
            self.assertEqual(store.active_source_snapshot_meta()['snapshot_id'], 'legacy')

    def service(self):
        service = object.__new__(MaintenancePortalService)
        service._jobs_lock = threading.RLock()
        service._jobs = {}
        return service

    def test_raw_clipboard_notices_recover_fields_without_cloud_queries(self):
        samples = {
            'maintenance': '【维保通告】状态：开始\n【名称】E楼维保\n【位置】E楼\n【内容】刷新电池\n【原因】周期\n【影响】无',
            'change': '【变更通告】状态：开始\n【名称】E楼变更\n【位置】E楼\n【内容】换电池',
            'repair': '【设备检修】状态：开始\n【标题】E楼设备检修\n【地点】E楼\n【维修设备】空调\n【故障现象】异响',
            'power': '【下电通告】状态：开始\n【名称】E楼下电\n【柜号】E-402包间B15\n【数量】1',
            'polling': '【设备轮巡】状态：开始\n【标题】E楼轮巡\n【设备】水泵\n【内容】轮巡',
            'adjust': '【设备调整】状态：开始\n【名称】E楼调整\n【位置】E楼\n【内容】调整参数',
        }
        keys = {'maintenance': 'content', 'change': 'content', 'repair': 'repair_device',
                'power': 'cabinet', 'polling': 'device', 'adjust': 'content'}
        for kind, text in samples.items():
            with self.subTest(kind=kind):
                record = {'active_item_id': 'active-1', 'work_type': kind, 'text': text}
                before = copy.deepcopy(record)
                draft = _draft_from_record(record, work_type=kind)
                self.assertTrue(draft[keys[kind]])
                self.assertEqual(record, before)
                record[keys[kind]] = 'Explicit local field'
                self.assertEqual(_draft_from_record(record, work_type=kind)[keys[kind]], 'Explicit local field')

    def test_frozen_job_fields_are_owner_and_target_bound(self):
        service = self.service()
        request = {**VALID_STARTS['maintenance'], '_auth_open_id': 'owner', 'work_type': 'maintenance',
                   'active_item_id': 'active-1', 'target_record_id': 'rec-1', 'title': 'Frozen title'}
        service._jobs['job-1'] = {'request': request, 'accepted_at': 20, 'phase': 'uploading'}
        item = {'work_type': 'maintenance', 'active_item_id': 'active-1', 'target_record_id': 'rec-1', '_local_updated_at': 10}
        self.assertEqual(service.submitted_notice_draft(item, 'owner')['title'], 'Frozen title')
        self.assertEqual(service.submitted_notice_draft(item, 'other'), {})
        self.assertEqual(service.submitted_notice_draft({**item, 'target_record_id': 'rec-other'}, 'owner'), {})
        self.assertEqual(service.submitted_notice_draft({**item, 'work_type': 'event'}, 'owner'), {})
        self.assertEqual(service.submitted_notice_draft({**item, '_local_updated_at': 30}, 'owner')['title'], 'Frozen title')
        service._jobs['job-1']['phase'] = 'failed'
        self.assertEqual(service.submitted_notice_draft({**item, '_local_updated_at': 30}, 'owner'), {})
        service._jobs['job-1'] = {'retry_request': request, 'accepted_at': 20, 'phase': 'failed'}
        self.assertEqual(service.submitted_notice_draft(item, 'owner')['title'], 'Frozen title')
        service._jobs['job-2'] = {'request': {**request, 'title': 'Latest title'}, 'accepted_at': 25, 'phase': 'remote_written'}
        self.assertEqual(service.submitted_notice_draft(item, 'owner')['title'], 'Latest title')
        service._jobs['job-2']['phase'] = 'success'
        self.assertEqual(service.submitted_notice_draft(item, 'owner'), {})

    def test_ongoing_only_skips_unrelated_reads_but_stats_keep_plan_counts(self):
        service = self.service()
        row = {'record_id': 'plan-1', 'work_type': 'maintenance'}
        service.ensure_snapshot_loaded = Mock()
        service._load_warnings = []
        service._last_loaded_at = 'fixture'
        service._state_store = SimpleNamespace(
            get_source_scope_snapshot=Mock(return_value={'exists': True}),
            active_source_snapshot_meta=Mock(return_value={'snapshot_id': 'source'}),
        )
        service._project_ongoing_items = Mock(return_value=[])
        service._workbench_records = Mock(return_value=[row])
        service._linked_zhihang_record_ids = Mock(return_value=set())
        service._filter_zhihang_change_records = Mock(return_value=[])
        service._pending_work_type_counts = lambda records, _: {'maintenance': len(records)}
        service._record_work_type = lambda record: record['work_type']
        service.get_daily_summary = Mock(return_value={'stats': {}, 'items': []})
        service._annotate_undo_items = Mock(side_effect=lambda rows, **_: rows)
        service._work_type_counts = Mock(return_value={})
        service._payload_version = Mock(return_value='fixture')
        service._scope_label = Mock(return_value='E楼')
        service._source_cache_ttl_seconds = Mock(return_value=60)
        service._current_load_warnings = Mock(return_value=[])
        service._maintenance_options_for_records = Mock(return_value=[])
        service._recent_month_labels = Mock(return_value=['10月'])
        service._sorted_unique_work_specialties = Mock(return_value=[])
        result = service.query_records(scope='E', month='10月', sections={'ongoing'}, ongoing_items_authoritative=True)
        self.assertEqual(result['ongoing'], [])
        self.assertTrue(result['source_snapshot_ready'])
        service.ensure_snapshot_loaded.assert_not_called()
        service._state_store.get_source_scope_snapshot.assert_not_called()
        service._workbench_records.assert_not_called()
        service._filter_zhihang_change_records.assert_not_called()
        service.get_daily_summary.assert_not_called()
        service._annotate_undo_items.assert_not_called()
        result = service.query_records(scope='E', month='10月', sections={'stats'}, ongoing_items_authoritative=True)
        self.assertEqual(result['record_type_counts']['maintenance'], 1)
        self.assertEqual(result['records'], [])
        service._workbench_records.assert_called_once()


class NoticeStreamResponsivenessTests(unittest.IsolatedAsyncioTestCase):
    async def test_job_stream_checks_access_and_projects_only_public_fields_off_loop(self):
        from clipflow_backend.main import FastAPIPortalController, PortalRuntime
        controller=FastAPIPortalController(host="127.0.0.1", port=18766)
        request=SimpleNamespace(client=None, cookies={}, query_params={"job_id":"fixture"},
                                is_disconnected=AsyncMock(return_value=False))
        loop_thread=threading.get_ident()
        restricted={"phase":"success", "private":"fixture-private"}
        def off_loop(result):
            def run(*_args):
                self.assertNotEqual(threading.get_ident(), loop_thread)
                return result
            return run
        self.enterContext(patch.object(controller, '_current_session', side_effect=off_loop({"user":{"open_id":"fixture"}})))
        allowed=self.enterContext(patch.object(controller, '_job_visible_to_session', side_effect=off_loop(True)))
        lookup=self.enterContext(patch.object(PortalRuntime.service,'get_job',side_effect=off_loop(restricted)))
        project=self.enterContext(patch('lan_bitable_template_portal.event_priority.public_job',
                                        side_effect=off_loop({"phase":"success"})))
        async def read():
            result=[chunk.decode() async for chunk in controller._job_stream(request)]
            self.assertEqual(len(result),1)
            self.assertNotIn('fixture-private', result[0])
            self.assertFalse(controller._sse_connections)
            return result[0]
        self.assertIn('success', await read())
        self.assertNotIn('job_id',restricted)
        allowed.side_effect=off_loop(False)
        self.assertIn('无权查看',await read())
        lookup.side_effect=off_loop(None)
        self.assertIn('任务状态已丢失',await read())
        project.assert_called_once()

    async def test_receipt_read_wakes_after_persistence_and_rechecks_access(self):
        import tempfile
        import httpx
        from clipflow_backend.main import FastAPIPortalController, PortalRuntime
        from lan_bitable_template_portal.state_store import LanPortalStateStore

        folder = self.enterContext(tempfile.TemporaryDirectory())
        service = NoticeNavigationCacheTests().service()
        service._state_store = LanPortalStateStore(Path(folder) / 'receipts.sqlite3')
        controller = FastAPIPortalController(host='127.0.0.1', port=18766)
        allowed = self.enterContext(patch.object(controller, '_job_visible_to_session', return_value=True))
        self.enterContext(patch.object(controller, '_current_session', return_value={'user': {'open_id': 'isolated'}}))
        self.enterContext(patch.object(PortalRuntime.auth_manager, 'account_profile', return_value={'modules': ['adjust']}))
        self.enterContext(patch.object(PortalRuntime.auth_manager, 'is_admin', return_value=False))
        self.enterContext(patch.object(controller, '_describe_notice_retry'))
        self.enterContext(patch.object(PortalRuntime, 'service', service))
        client = await self.enterAsyncContext(httpx.AsyncClient(transport=httpx.ASGITransport(app=controller._build_app()), base_url='http://test'))

        async def read_pending(job_id):
            service._jobs[job_id] = {'job_id': job_id, 'request': {'action': 'end'}, 'phase': 'remote_written',
                                     'message_first': True, 'archive_state': 'pending',
                                     'feishu_group_state': 'sent', 'dingtalk_state': 'sent',
                                     'message_delivery_state': 'pending'}
            read = asyncio.create_task(client.get(f'/api/jobs/{job_id}?wait=notice-receipt'))
            deadline = time.monotonic() + 0.6
            while job_id not in getattr(service, '_job_receipt_watchers', {}) and time.monotonic() < deadline:
                await asyncio.sleep(0.005)
            self.assertFalse(read.done(), (await read).text if read.done() else '')
            self.assertIn(job_id, service._job_receipt_watchers)
            return read

        read = await read_pending('job-first')
        service.mark_job('job-first', phase='success', _persist=False)
        await asyncio.sleep(0.02)
        self.assertFalse(read.done())
        service.mark_job('job-first', detail='projection still running')
        await asyncio.sleep(0.02)
        self.assertFalse(read.done())
        service.mark_job('job-first', archive_state='synced')
        response = await asyncio.wait_for(read, 0.5)
        self.assertEqual(response.headers['cache-control'], 'private, no-store')
        result = response.json()['data']
        self.assertEqual(result['phase'], 'success')
        self.assertEqual(result['message_delivery_state'], 'pending')
        self.assertTrue(result['notice_receipt_waited'])
        self.assertEqual(service._job_receipt_watchers, {})
        self.assertNotIn('notice_receipt_waited', (await client.get('/api/jobs/job-first')).json()['data'])

        read = await read_pending('job-revoked')
        allowed.return_value = False
        service.mark_job('job-revoked', phase='success', archive_state='synced')
        self.assertEqual((await asyncio.wait_for(read, 0.5)).status_code, 403)
        self.assertEqual(service._job_receipt_watchers, {})

    async def test_slow_sqlite_reads_do_not_block_page_or_health_requests(self):
        tree = ast.parse((Path(__file__).parent / 'clipflow_backend/main.py').read_text(encoding='utf-8-sig'))
        method = next(node for node in ast.walk(tree) if isinstance(node, ast.AsyncFunctionDef) and node.name == '_qt_active_items_stream')
        read_threads = []
        def slow_read(value):
            def read(*args, **kwargs):
                read_threads.append(threading.get_ident())
                time.sleep(0.06)
                return value
            return read
        store = SimpleNamespace(
            keep_wal_open=nullcontext,
            list_visible_qt_active_items=Mock(return_value=[{'active_item_id': 'same-id'}]),
            get_ongoing_snapshot_meta=slow_read({'snapshot_id': 'local', 'count': 1}),
            active_source_snapshot_meta=slow_read({'snapshot_id': 'source'}),
            qt_active_items_meta=slow_read({'active': 1}),
            get_ongoing_snapshot=slow_read({'snapshot_id': 'local', 'count': 1, 'items': []}),
            qt_active_items_stats=slow_read({'active': 1, 'checked_at': 'volatile'}))
        controller = SimpleNamespace(_current_session=slow_read({}), _authorized_scope_or_error=slow_read('E'),
            _register_sse=lambda *args: ('key', 1), _register_qt_active_stream_waker=lambda _: asyncio.Event(),
            _sse_active=lambda *args: True, _unregister_qt_active_stream_waker=Mock(), _unregister_sse=Mock(),
            _scoped_ongoing_signature=lambda *args: ('ongoing', 1),
            _scoped_qt_active_signature=Mock(side_effect=slow_read(('qt', 1))),
            _scoped_qt_active_identities=Mock(side_effect=slow_read([{'active_item_id': 'same-id'}])))
        namespace = {'asyncio': asyncio, 'json': json, 'time': time, 'hashlib': hashlib, 'Request': object,
                     'AsyncIterator': object, 'PortalRuntime': SimpleNamespace(state_store=store),
                     '_env_float': lambda name, default, **kwargs: default}
        module = ast.Module(body=[ast.ImportFrom(module='__future__', names=[ast.alias(name='annotations')], level=0), method], type_ignores=[])
        exec(compile(ast.fix_missing_locations(module), '<notice-stream>', 'exec'), namespace)
        request = SimpleNamespace(query_params={'scope': 'E'}, is_disconnected=AsyncMock(return_value=False))
        stream = namespace['_qt_active_items_stream'](controller, request)
        ticks = []
        async def heartbeat():
            while True:
                ticks.append(time.perf_counter())
                await asyncio.sleep(0.01)
        pulse = asyncio.create_task(heartbeat())
        await asyncio.sleep(0)
        try:
            result = (await anext(stream)).decode()
            self.assertIn('event: qt_active_items', result)
            self.assertIn('"scope": "E"', result)
            self.assertIn('same-id', result)
            store.list_visible_qt_active_items.assert_called_once()
            for read in (controller._scoped_qt_active_signature, controller._scoped_qt_active_identities):
                self.assertIs(read.call_args.kwargs["active_rows"], store.list_visible_qt_active_items.return_value)
            self.assertNotIn('volatile', result)
            self.assertTrue(read_threads)
            self.assertTrue(all(thread != threading.get_ident() for thread in read_threads))
            self.assertGreater(len(ticks), 10)
        finally:
            pulse.cancel()
            await asyncio.gather(pulse, return_exceptions=True)
            await stream.aclose()
        controller._unregister_sse.assert_called_once_with('key', 1)


class NoticePageRoundtripTests(unittest.TestCase):
    def test_desk_shares_repair_source_for_authorized_scopes_within_one_request(self):
        from fastapi.testclient import TestClient
        from clipflow_backend.main import FastAPIPortalController, PortalRuntime

        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        auth = PortalRuntime.auth_manager
        self.enterContext(patch.object(controller, "_current_session", return_value={"user": {"open_id": "fixture"}}))
        self.enterContext(patch.object(controller, "_ensure_source_snapshot_background"))
        self.enterContext(patch.object(controller, "_reconcile_orphan_started_items"))
        self.enterContext(patch.object(controller, "_get_ongoing", return_value=[]))
        self.enterContext(patch.object(auth, "account_profile", return_value={
            "role": "building", "scope_rules": ["A", "B"], "modules": ["repair"],
        }))
        self.enterContext(patch.object(auth, "scope_allowed", side_effect=lambda _, scope: scope in {"A", "B"}))
        self.enterContext(patch.object(controller, "_with_auth_context", lambda data, *_: data))
        reads = self.enterContext(patch.object(PortalRuntime.service, "_workbench_repair_snapshot",
                                              side_effect=["first", "second"]))
        def query(*, scope, repair_reader, **kwargs):
            return {"records": [{"work_type": "repair", "record_id": scope + repair_reader()}]}
        self.enterContext(patch.object(PortalRuntime.service, "query_records", side_effect=query))
        client = TestClient(controller._build_app())
        self.addCleanup(client.close)
        for count, tag in enumerate(("first", "second"), 1):
            result = client.get("/api/workbench/desk", params={"month": "1月", "scopes": "A,B,C", "sections": "records"})
            parts = result.json()["data"]["partitions"]
            self.assertEqual(parts["C"], {"status": 403})
            self.assertEqual([parts[k]["records"][0]["record_id"] for k in "AB"], ["A"+tag, "B"+tag])
            self.assertEqual(reads.call_count, count)

    def test_ongoing_list_loads_only_relevant_bindings_and_keeps_detail_attachments(self):
        import tempfile
        from pathlib import Path
        from clipflow_backend.main import FastAPIPortalController, PortalRuntime
        from lan_bitable_template_portal.state_store import LanPortalStateStore

        with tempfile.TemporaryDirectory() as folder:
            store = LanPortalStateStore(Path(folder) / 'state.sqlite3')
            item = {'active_item_id': 'active-a', 'notice_type': '维保通告', 'work_type': 'maintenance',
                    'title': 'EA118_C01机房A楼隔离维保', 'building_codes': ['A'], 'status': '开始'}
            store.upsert_qt_active_item(item, section='other')
            store.upsert_notice_identity({**item, 'target_record_id': 'rec-active-a'})
            store.upsert_notice_identity({**item, 'active_item_id': 'active-b', 'target_record_id': 'rec-other'})
            with patch.object(PortalRuntime, 'state_store', store), \
                 patch.object(store, 'list_notice_identities', side_effect=AssertionError('must not scan history')), \
                 patch.object(PortalRuntime, '_with_local_notice_images', side_effect=lambda row: {**row, 'local_site_images': ['fixture']}) as images:
                indexed = store.index_active_notice_identities([item])
                self.assertEqual(set(indexed['active_item_id']), {'active-a'})
                compact = FastAPIPortalController._get_ongoing('A', include_images=False)
                images.assert_not_called()
                detail = FastAPIPortalController._get_ongoing('A')
                self.assertEqual(len(compact), 1)
                self.assertEqual(compact[0]['target_record_id'], 'rec-active-a')
                self.assertEqual(detail, [{**compact[0], 'local_site_images': ['fixture']}])

    def test_batch_permissions_and_compact_editor_for_all_regular_notice_types(self):
        from fastapi.testclient import TestClient
        from clipflow_backend.main import FastAPIPortalController, PortalRuntime
        from lan_bitable_template_portal.workbench_lite import NOTICE_TYPE_BY_WORK_TYPE

        kinds = list(NOTICE_TYPE_BY_WORK_TYPE)
        rows = [{"active_item_id": f"active-{kind}", "record_id": f"rec-{kind}",
                 "target_record_id": f"rec-{kind}", "work_type": kind,
                 "notice_type": NOTICE_TYPE_BY_WORK_TYPE[kind], "building_codes": ["A"],
                 "title": f"EA118_C01机房A楼{kind}", "status": "开始"} for kind in kinds]
        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        auth = PortalRuntime.auth_manager
        self.enterContext(patch.object(auth, "account_profile", return_value={
            "enabled": True, "role": "building", "scope_rules": ["A", "B"],
            "modules": kinds, "can_delete_business": False,
        }))
        self.enterContext(patch.object(auth, "scope_allowed", side_effect=lambda _, scope: scope in {"A", "B"}))
        self.enterContext(patch.object(auth, "filter_scope_options", return_value=[]))
        self.enterContext(patch.object(auth, "is_admin", return_value=False))
        self.enterContext(patch.object(controller, "_current_session", return_value={"user": {"open_id": "fixture"}}))
        self.enterContext(patch.object(controller, "_ensure_source_snapshot_background"))
        self.enterContext(patch.object(controller, "_reconcile_orphan_started_items"))
        source = self.enterContext(patch.object(controller, "_get_ongoing", return_value=rows))
        draft = self.enterContext(patch.object(PortalRuntime, "get_workbench_notice_draft", side_effect=lambda **kw: {
            "scope": "C" if kw["work_type"] == "repair" else "A", "version": 7,
            "fields": {"progress": kw["target_record_id"]},
        }))

        def query(**kwargs):
            scope, kind = kwargs["scope"], kwargs["work_type"]
            ongoing = [row for row in kwargs["ongoing_items"] if row["work_type"] == kind]
            planned = [{"record_id": f"plan-{scope}-{kind}", "work_type": kind}]
            return {"source_snapshot_ready": True, "records": planned, "ongoing": ongoing,
                    "records_pagination": {"total": len(planned)}, "ongoing_pagination": {"total": len(ongoing)}}

        self.enterContext(patch.object(PortalRuntime.service, "query_records", side_effect=query))
        self.enterContext(patch.object(controller, "_cached_service_payload", side_effect=lambda _key, builder, **_: builder()))
        app = controller._build_app()
        client = TestClient(app)
        self.addCleanup(client.close)
        timings = {}
        for kind in kinds:
            with self.subTest(kind=kind):
                params = {"scope": "A", "work_type": kind, "month": "12月", "view": "notice-list", "sections": "records,ongoing"}
                start = time.perf_counter()
                response = client.get("/api/workbench", params={**params, "buildings": "A,B"})
                list_ms = (time.perf_counter() - start) * 1000
                self.assertEqual(response.status_code, 200, response.text)
                partitions = response.json()["data"]["partitions"]
                source.assert_called_with("ALL", require_available=True, include_images=False)
                self.assertEqual(partitions["A"]["ongoing"][0]["active_item_id"], f"active-{kind}")
                self.assertEqual(partitions["B"]["ongoing"], [])
                self.assertEqual(partitions["B"]["records"][0]["record_id"], f"plan-B-{kind}")
                start = time.perf_counter()
                response = client.get("/api/workbench/lite-detail", params={"scope": "A", "work_type": kind,
                                      "active_item_id": f"active-{kind}", "include_draft": "1"})
                detail_ms = (time.perf_counter() - start) * 1000
                self.assertEqual(response.status_code, 200, response.text[:400])
                detail = response.json()["data"]
                self.assertIn('id="lite-notice-form"', detail["fragments"]["detail"])
                self.assertNotIn("<script", detail["fragments"]["detail"])
                saved = detail["draft_read"]["result"]
                if kind == "repair":
                    self.assertNotIn("draft", saved)
                    self.assertEqual(saved["draft_base"]["version"], 7)
                else:
                    self.assertEqual(saved["draft"]["fields"]["progress"], f"rec-{kind}")
                timings[kind] = (round(list_ms), round(detail_ms))
        self.assertEqual(draft.call_count, len(kinds))
        denied = client.get("/api/workbench", params={**params, "buildings": "A,C"})
        self.assertEqual(denied.status_code, 403)
        print("regular notice fixture milliseconds (list, detail+draft):", timings)


if __name__ == '__main__':
    unittest.main()
