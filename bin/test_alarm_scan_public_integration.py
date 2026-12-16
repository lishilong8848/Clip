"""Exercise the public ingress and alarm delivery with all Feishu calls mocked."""
import asyncio
import hashlib
import hmac
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

sys.path.insert(0, str(Path(__file__).resolve().parent))
from alarm_scan import configuration, receiver
from alarm_scan.routes import install_alarm_scan_admin_routes, install_alarm_scan_routes, PUBLIC_PAGE, LEGACY_PAGE
from lan_bitable_template_portal.module_access import module_denial, required_modules
from public_access.config import Settings as PublicSettings
from public_access.ingress import MARKER, PublicGuard


ADMIN_STATUS_PATH = '/api/admin/alarm-scan/status'
ADMIN_ORIGIN = 'https://scan.example:18443'
ADMIN_MARKER = {MARKER.decode(): 'offline-ingress-marker'}
ADMIN_HEADERS = {**ADMIN_MARKER, 'Origin': ADMIN_ORIGIN, 'x-test-actor': 'authorized'}


class AlarmScanPublicTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.folder = tempfile.TemporaryDirectory(prefix='alarm_scan_public_')
        self.addCleanup(self.folder.cleanup)
        self.config_path = Path(self.folder.name) / 'config.json'
        self.signing_key = 'offline-signing-key'
        self.current = ('cli_fixture_qt', 'fixture-first')
        self.start_guard(patch.object(httpx.AsyncHTTPTransport, 'handle_async_request',
                                      side_effect=AssertionError('Real HTTP is disabled in scan tests')))
        self.start_guard(patch.dict(sys.modules, {'upload_event_module.config': SimpleNamespace(
            config=SimpleNamespace(refresh_credentials=self.refresh_credentials))}))
        self.start_guard(patch.dict(os.environ, {
            'FEISHU_APP_ID': 'cli_offline_env', 'FEISHU_APP_SECRET': 'fixture-env',
            'FEISHU_CHAT_ID': 'oc_offline_env', 'ALARM_RECEIVER_TOKEN': 'fixture-env',
            'FEISHU_WEBHOOK_URL': 'https://open.feishu.cn/open-apis/bot/v2/hook/fixture-env',
            'FEISHU_DEDUP_DB': str(self.config_path.with_suffix('.env-db')),
        }))
        self.config_path.write_text(json.dumps({
            'enabled': True,
            'FEISHU_APP_ID': 'cli_offline_fixture',
            'FEISHU_APP_SECRET': 'offline-only-secret',
            'FEISHU_CHAT_ID': 'oc_offline_fixture',
            'ALARM_RECEIVER_TOKEN': 'offline-receiver-token',
            'SCAN_RELAY_SIGNING_KEY': self.signing_key,
        }), encoding='utf-8')
        self.calls = []
        self.issued = []
        self.sent = []
        self.auth_hook = self.message_hook = None

        async def feishu(request):
            self.calls.append(str(request.url))
            if str(request.url) == receiver.TOKEN_URL:
                body = json.loads(request.content)
                self.issued.append((body['app_id'], body['app_secret']))
                token = f'fixture-token-{len(self.issued)}'
                if self.auth_hook:
                    await self.auth_hook()
                return httpx.Response(200, json={'code': 0, 'tenant_access_token': token, 'expire': 7200})
            if str(request.url) == receiver.MESSAGE_URL:
                self.sent.append((request.headers['Authorization'], json.loads(request.content)))
                if self.message_hook:
                    response = await self.message_hook()
                    if response is not None:
                        return response
                if getattr(self, 'timeout_message', False):
                    raise httpx.ReadTimeout('offline timeout', request=request)
                return httpx.Response(200, json={'code': 0, 'data': {'message_id': 'om_offline_fixture'}})
            raise AssertionError('Unexpected outbound HTTP')

        app = FastAPI()

        @app.get('/api/private-business')
        async def private_business():
            return {'unexpected': True}

        self.transport = httpx.MockTransport(feishu)
        install_alarm_scan_routes(app, self.config_path, self.transport)
        settings = PublicSettings(enabled=True, public_url='https://dt.sjhl.online',
                                  server_addr='192.0.2.2', token='offline-frp-token')
        self.guard = PublicGuard(app, 'offline-ingress-marker', settings, lambda request: None)
        self.app = app
        self.lifespan = app.router.lifespan_context(app)
        await self.lifespan.__aenter__()
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.guard, client=('127.0.0.1', 10000)),
            base_url='https://dt.sjhl.online',
            headers={MARKER.decode(): 'offline-ingress-marker'},
        )

    async def asyncTearDown(self):
        await self.client.aclose()
        await self.lifespan.__aexit__(None, None, None)

    def start_guard(self, guard):
        guard.start()
        self.addCleanup(guard.stop)

    def refresh_credentials(self):
        if isinstance(self.current, Exception):
            raise self.current
        return self.current

    async def restart(self):
        await self.lifespan.__aexit__(None, None, None)
        self.lifespan = self.app.router.lifespan_context(self.app)
        await self.lifespan.__aenter__()

    async def scan(self, stamp):
        return await self.client.post('/api/alarm-scan/events', json=self.payload(stamp),
                                      headers={'Origin': 'https://dt.sjhl.online'})

    def payload(self, stamp):
        building, text = 'E', '【事件通告】离线扫码，勿发送真实消息'
        body = json.dumps([building, text], ensure_ascii=False, separators=(',', ':')).encode('utf-8')
        return {'louhao': building, 'content': text, 'ts': stamp,
                'signature': hmac.new(self.signing_key.encode(), body, hashlib.sha256).hexdigest()}

    def v2_payload(self, stamp):
        payload = self.payload(stamp)
        identity = {'table': 'event_2025_12', 'point': '园区/E/配电间/UPS-01',
                    'id': '9007199254740993', 'time': 1767225540.25}
        signed = json.dumps([2, payload['louhao'], payload['content'], identity],
                            ensure_ascii=False, separators=(',', ':'), sort_keys=True).encode()
        return {**payload, 'version': 2, 'identity': identity,
                'signature': hmac.digest(self.signing_key.encode(), signed, 'sha256').hex()}

    async def matching_client(self, match, archive):
        app = FastAPI()
        install_alarm_scan_routes(app, self.config_path, self.transport, alarm_match=match, archive_event=archive)
        await self.enterAsyncContext(app.router.lifespan_context(app))
        return await self.enterAsyncContext(httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url='https://scan.example',
            headers={'Origin': 'https://scan.example'}))

    async def test_match_runs_only_after_valid_signature_without_version_downgrade(self):
        match, archive = Mock(return_value=None), Mock(return_value='pending')
        client = await self.matching_client(match, archive)
        payload = self.v2_payload(1)
        legacy = self.payload(1)
        path = '/api/alarm-scan/events'
        for key, value in [('id', 'other'), ('point', 'UPS-01'), ('table', 'event_2026_01'), ('time', 1767225541)]:
            changed = {**payload, 'identity': {**payload['identity'], key: value}}
            self.assertEqual((await client.post(path, json=changed)).status_code, 403)
        for changed in ({**payload, 'version': 3}, {**payload, 'version': 2.0},
                        {**payload, 'content': '改过的正文'}, {**payload, 'louhao': 'D'},
                        {**payload, 'identity': {**payload['identity'], 'time': True}},
                        {**payload, 'identity': {**payload['identity'], 'time': 1767225540000}},
                        {**payload, 'identity': {**payload['identity'], 'extra': ''}},
                        {**payload, 'signature': legacy['signature']},
                        {**legacy, 'identity': payload['identity']}, {**legacy, 'version': 2},
                        {**legacy, 'signature': payload['signature']}):
            self.assertIn((await client.post(path, json=changed)).status_code, (400, 403))
        absent = await self.client.post(path, json=payload, headers={'Origin': 'https://dt.sjhl.online'})
        self.assertEqual(absent.status_code, 503)
        match.assert_not_called()
        archive.assert_not_called()
        self.assertFalse(self.calls)

    async def test_existing_and_review_block_new_and_legacy_before_archive_and_feishu(self):
        match, archive = Mock(), Mock(return_value='pending')
        client = await self.matching_client(match, archive)
        for payload in (self.payload(1), self.v2_payload(2)):
            for status in ('existing', 'review'):
                match.return_value = {'status': status, 'message': '请查看原单', 'event_id': 'web_fixture',
                                      'internal': 'private'}
                response = await client.post('/api/alarm-scan/events', json=payload)
                match.assert_called_with('E', payload['content'], payload.get('identity'))
                self.assertEqual(response.status_code, 200)
                expected = {'status': status, 'message': '请查看原单'}
                if status == 'existing':
                    expected['event_id'] = 'web_fixture'
                self.assertEqual(response.json(), expected)
        archive.assert_not_called()
        self.assertFalse(self.calls)

    async def test_none_uses_original_archive_and_registered_skips_it_for_both_versions(self):
        hooks = Mock()
        hooks.archive.return_value = 'pending'
        client = await self.matching_client(hooks.match, hooks.archive)
        for number, factory in enumerate((self.payload, self.v2_payload)):
            payload = factory(2 * number + 1)
            args = ('E', payload['content'], payload.get('identity'))
            for result, expected in ((None, 'pending'), ({'status': 'registered', 'archive_status': 'synced'}, 'synced')):
                hooks.reset_mock()
                hooks.match.return_value = result
                response = await client.post('/api/alarm-scan/events', json=payload)
                self.assertEqual(hooks.mock_calls, [call.match(*args)] + ([call.archive(*args[:2])] if result is None else []))
                self.assertEqual(response.json()['archive'], {'status': expected})
                self.assertEqual(response.json()['feishu']['status'], 'sent')
                payload['ts'] += 1
        self.assertEqual(len(self.sent), 4)

    async def test_matcher_can_register_under_one_lock_across_old_and_new_scans(self):
        lock = threading.Lock()
        registered = set()
        def register(building, content, identity):
            with lock:
                key = (building, content)
                if key in registered:
                    return {'status': 'existing', 'event_id': 'web_once', 'message': '已登记'}
                registered.add(key)
                return {'status': 'registered', 'archive_status': 'pending'}

        archive = Mock()
        client = await self.matching_client(register, archive)
        results = await asyncio.gather(*(client.post('/api/alarm-scan/events', json=data)
                                         for data in (self.payload(10), self.v2_payload(11))))
        self.assertCountEqual([r.json()['status'] for r in results], ['accepted', 'existing'])
        archive.assert_not_called()
        self.assertEqual(len(self.sent), 1)

    async def test_registered_keeps_disabled_feishu_switch_and_existing_still_blocks(self):
        configuration.write_feishu_send_enabled(self.config_path.with_name('feishu-send.json'), False)
        match = Mock(side_effect=[{'status': 'registered', 'archive_status': 'pending'},
                                  {'status': 'existing', 'message': '已关联', 'event_id': 'web_first'}])
        archive = Mock()
        client = await self.matching_client(match, archive)
        first = await client.post('/api/alarm-scan/events', json=self.v2_payload(1))
        self.assertEqual(first.json()['feishu']['status'], 'disabled')
        self.assertEqual(first.json()['archive']['status'], 'pending')
        second = await client.post('/api/alarm-scan/events', json=self.v2_payload(2))
        self.assertEqual(second.json()['status'], 'existing')
        archive.assert_not_called()
        self.assertFalse(self.calls)

    async def test_exception_timeout_or_invalid_result_never_fall_through(self):
        match = Mock(side_effect=[RuntimeError('internal details'), False, {}, {'status': 'registered'},
                                  {'status': 'registered', 'archive_status': ''}, {'status': 'unexpected'}])
        archive = Mock(return_value='pending')
        client = await self.matching_client(match, archive)
        path = '/api/alarm-scan/events'
        with self.assertLogs('alarm_scan.routes', 'WARNING') as logs:
            for i in range(6):
                response = await client.post(path, json=self.v2_payload(i + 1))
                self.assertEqual(response.status_code, 503)
                self.assertNotIn('internal details', response.text)
            release, finished = threading.Event(), threading.Event()
            def slow(*args):
                release.wait(2)
                finished.set()
                return None
            match.side_effect = slow
            with patch('alarm_scan.routes.ALARM_MATCH_TIMEOUT', 0.05):
                response = await client.post(path, json=self.payload(7))
            release.set()
            self.assertEqual(response.status_code, 503)
            self.assertTrue(await asyncio.to_thread(finished.wait, 2))
        self.assertNotIn('internal details', str(logs.output))
        archive.assert_not_called()
        self.assertFalse(self.calls)

    async def test_public_scan_sends_each_new_scan_without_portal_login(self):
        page = await self.client.get('/alarm-scan/scan', params={'target': PUBLIC_PAGE})
        self.assertEqual(page.status_code, 200)
        self.assertIn("fetch('/api/alarm-scan/events'", page.text)
        self.assertIn('data-dingtalk-managed="false"', page.text)
        self.assertEqual((await self.client.get('/alarm-scan/scan', params={'target': LEGACY_PAGE})).status_code, 200)
        self.assertEqual((await self.client.get('/api/alarm-scan/health')).status_code, 200)
        headers = {'Origin': 'https://dt.sjhl.online'}
        first = await self.client.post('/api/alarm-scan/events', json=self.payload(1), headers=headers)
        repeat = await self.client.post('/api/alarm-scan/events', json=self.payload(1), headers=headers)
        second = await self.client.post('/api/alarm-scan/events', json=self.payload(2), headers=headers)
        self.assertEqual([r.json()['feishu']['status'] for r in (first, repeat, second)],
                         ['sent', 'duplicate', 'sent'])
        self.assertEqual(sum('/im/v1/messages' in call for call in self.calls), 2)
        self.assertEqual(self.issued, [self.current])
        self.assertTrue(all(auth == 'Bearer fixture-token-1' and body['receive_id'] == 'oc_offline_fixture'
                            for auth, body in self.sent))

    async def test_public_boundary_rejects_unsigned_and_private_routes(self):
        headers = {'Origin': 'https://dt.sjhl.online'}
        bad = self.payload(3)
        bad['content'] += ' altered'
        self.assertEqual((await self.client.post('/api/alarm-scan/events', json=bad, headers=headers)).status_code, 403)
        self.assertEqual((await self.client.post('/api/alarm-scan/events', json=self.payload(3),
                                                 headers={'Origin': 'https://example.org'})).status_code, 403)
        self.assertEqual((await self.client.get('/api/private-business')).status_code, 403)
        self.assertEqual((await self.client.get('/api/qt/status')).status_code, 403)
        self.assertFalse(self.calls)

    def admin_client(self):
        module = 'alarm_scan_status'
        profiles = {
            'authorized': {'role': 'admin', 'modules': [module]},
            'regular': {'role': 'building', 'modules': [module]},
            'no-module': {'role': 'admin', 'modules': ['accounts']},
        }

        def session(request):
            actor = request.headers.get('x-test-actor')
            return {'user': {'open_id': actor}} if actor in profiles else None

        def require_admin(request):
            current = session(request)
            if current is None:
                return JSONResponse({'ok': False}, status_code=401), {}
            actor = current['user']['open_id']
            denied = None if profiles[actor]['role'] == 'admin' else JSONResponse({'ok': False}, status_code=403)
            return denied, current

        runtime = SimpleNamespace(auth_manager=SimpleNamespace(account_profile=profiles.__getitem__))
        controller = SimpleNamespace(_current_session=session)
        self.start_guard(patch.dict(sys.modules, {
            'lan_bitable_template_portal.portal_auth': SimpleNamespace(topic_execution=lambda *_: None),
        }))

        @self.app.middleware('http')
        async def check_module(request: Request, call_next):
            denied = await module_denial(request, controller, runtime)
            return denied if denied is not None else await call_next(request)

        install_alarm_scan_admin_routes(self.app, require_admin)
        public_settings = PublicSettings(enabled=True, public_url=ADMIN_ORIGIN,
                                        server_addr='192.0.2.2', token='fixture-public-token')
        ingress = PublicGuard(self.app, 'offline-ingress-marker', public_settings, session)
        self.read_public_settings = self.enterContext(patch.object(PublicSettings, 'read', return_value=public_settings))
        return httpx.AsyncClient(
            transport=httpx.ASGITransport(app=ingress, client=('127.0.0.1', 10000)),
            base_url=ADMIN_ORIGIN,
        )

    async def test_admin_scan_status_requires_session_role_and_module(self):
        path = ADMIN_STATUS_PATH
        self.assertEqual(required_modules('/admin/settings', tab='alarm-scan'), {'alarm_scan_status'})
        self.assertEqual(required_modules(path, method='PUT'), {'alarm_scan_status'})
        self.current = ('', '')
        disable = {'feishu_send_enabled': False}
        async with self.admin_client() as client:
            self.assertEqual((await client.get(path)).status_code, 401)
            self.assertEqual((await client.get(path, headers=ADMIN_MARKER)).status_code, 401)
            unauthenticated = await client.put(path, headers={**ADMIN_MARKER, 'Origin': ADMIN_ORIGIN}, json=disable)
            self.assertEqual(unauthenticated.status_code, 401)
            for actor in ('regular', 'no-module'):
                with self.subTest(actor=actor):
                    denied = await client.get(path, headers={'x-test-actor': actor})
                    self.assertEqual(denied.status_code, 403)
                    denied = await client.put(path, headers={**ADMIN_HEADERS, 'x-test-actor': actor}, json=disable)
                    self.assertEqual(denied.status_code, 403)
            for ingress_headers in (ADMIN_MARKER, {}):
                cross_origin = await client.put(
                    path, headers={**ingress_headers, 'Origin': 'https://wrong.example',
                                   'x-test-actor': 'authorized'}, json=disable,
                )
                self.assertEqual(cross_origin.status_code, 403)
            no_origin = await client.put(path, headers={'x-test-actor': 'authorized'}, json=disable)
            self.assertEqual(no_origin.status_code, 403)
            for bad_payload in ({'feishu_send_enabled': 'false'}, {'feishu_send_enabled': 0},
                                {'feishu_send_enabled': None}, {**disable, 'enabled': False}, {}):
                with self.subTest(payload=bad_payload):
                    bad = await client.put(path, headers=ADMIN_HEADERS, json=bad_payload)
                    self.assertEqual(bad.status_code, 400)
            self.read_public_settings.assert_not_called()
            response = await client.get(path, headers=ADMIN_HEADERS)
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.headers['cache-control'], 'no-store')
            self.assertEqual(response.json()['reason_code'], 'qt_credentials_missing')
            self.assertIs(response.json()['feishu_send_enabled'], True)
            self.assertEqual(response.json()['public_scan_url'], ADMIN_ORIGIN + '/alarm-scan/scan')
            self.assertNotIn('fixture-public-token', response.text)
            self.assertNotIn(self.signing_key, response.text)
            health = await client.get('/api/alarm-scan/health')
            self.assertEqual(health.status_code, 503)
            self.assertNotIn('reason_code', health.json())
        self.assertFalse(self.calls)

    async def test_disable_persists_and_skips_only_feishu_delivery(self):
        config_before = self.config_path.read_bytes()
        async with self.admin_client() as client:
            health_before = (await self.client.get('/api/alarm-scan/health')).json()
            disabled = await client.put(ADMIN_STATUS_PATH, headers=ADMIN_HEADERS, json={'feishu_send_enabled': False})
            self.assertEqual(disabled.status_code, 200, disabled.text)
            self.assertIs(disabled.json()['feishu_send_enabled'], False)
            persisted = json.loads(self.config_path.with_name('feishu-send.json').read_text(encoding='utf-8'))
            self.assertEqual(persisted, {'feishu_send_enabled': False})
            await self.restart()

            status = await client.get(ADMIN_STATUS_PATH, headers=ADMIN_HEADERS)
            self.assertIs(status.json()['feishu_send_enabled'], False)
            self.assertEqual((await self.client.get('/api/alarm-scan/health')).json(), health_before)
            page = await self.client.get('/alarm-scan/scan', params={'target': PUBLIC_PAGE})
            self.assertEqual(page.status_code, 200)
            self.assertIn('data-dingtalk-managed="false"', page.text)
            bad = self.payload(7)
            bad['content'] += ' altered'
            unsigned = await self.client.post('/api/alarm-scan/events', json=bad,
                                              headers={'Origin': 'https://dt.sjhl.online'})
            self.assertEqual(unsigned.status_code, 403)

            skipped = await self.scan(7)
            self.assertEqual(skipped.status_code, 200)
            self.assertEqual(skipped.json(), {
                'status': 'accepted', 'feishu': {'status': 'disabled'}, 'dingtalk_managed': False,
            })
            self.assertFalse(self.calls)
            snapshot = (await client.get(ADMIN_STATUS_PATH, headers=ADMIN_HEADERS)).json()
            self.assertEqual(snapshot['sent_total'], 0)
            self.assertEqual(snapshot['pending_total'], 0)
            enabled = await client.put(ADMIN_STATUS_PATH, headers=ADMIN_HEADERS, json={'feishu_send_enabled': True})
            self.assertEqual(enabled.status_code, 200, enabled.text)
            self.assertIs(enabled.json()['feishu_send_enabled'], True)
            self.assertFalse(self.calls)
            self.assertEqual((await self.scan(7)).json()['feishu']['status'], 'sent')
            self.assertEqual(len(self.sent), 1)
        self.assertEqual(self.config_path.read_bytes(), config_before)

    async def test_admin_rotates_only_scan_key_and_new_signatures_work_after_restart(self):
        path = ADMIN_STATUS_PATH + '/signing-key'
        self.assertEqual(required_modules(path, method='PUT'), {'alarm_scan_status'})
        old_key = self.signing_key
        new_key = 'another-offline-signing-key-' + 'z' * 32
        old_config = self.config_path.read_bytes()
        receipts = self.config_path.with_name('delivered.sqlite3')
        original_receipts = receipts.read_bytes()
        body = {'signing_key': new_key, 'confirm': True}
        async with self.admin_client() as client:
            for headers in (ADMIN_MARKER,
                            {**ADMIN_HEADERS, 'x-test-actor': 'regular'},
                            {**ADMIN_HEADERS, 'x-test-actor': 'no-module'},
                            {**ADMIN_HEADERS, 'Origin': 'https://another.example'}):
                denied = await client.put(path, headers=headers, json=body)
                self.assertIn(denied.status_code, {401, 403})
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url='http://scan.local') as lan:
                insecure = await lan.put(path, headers={**ADMIN_HEADERS, 'Origin': 'http://scan.local'}, json=body)
                self.assertEqual(insecure.status_code, 403)
                self.assertIn('HTTPS', insecure.json()['error'])
            for invalid in ({**body, 'confirm': False}, {**body, 'signing_key': 'short'}, {**body, 'signing_key': None}):
                self.assertEqual((await client.put(path, headers=ADMIN_HEADERS, json=invalid)).status_code, 400)
            with patch('openclaw_service.assistant.lighthouse_ai.protect_key', side_effect=RuntimeError('private fixture path')):
                failed = await client.put(path, headers=ADMIN_HEADERS, json=body)
                self.assertEqual(failed.status_code, 503)
                self.assertNotIn('private fixture path', failed.text)
            self.assertEqual(self.config_path.read_bytes(), old_config)

            off = await client.put(ADMIN_STATUS_PATH, headers=ADMIN_HEADERS, json={'feishu_send_enabled': False})
            self.assertEqual(off.status_code, 200)
            self.assertEqual((await self.scan(41)).json()['feishu']['status'], 'disabled')
            response = await client.put(path, headers=ADMIN_HEADERS, json=body)
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json(), {'signing_key_configured': True})
            self.assertEqual((await self.scan(42)).status_code, 403)
            self.signing_key = new_key
            self.assertEqual((await self.scan(42)).json()['feishu']['status'], 'disabled')
            after = self.config_path.read_bytes()
            for secret in (old_key, new_key, 'oc_offline_fixture'):
                self.assertNotIn(secret.encode(), after)
            self.assertEqual(configuration.read(self.config_path)['FEISHU_CHAT_ID'], 'oc_offline_fixture')
            self.assertEqual((await client.put(path, headers=ADMIN_HEADERS, json=body)).status_code, 200)
            self.assertEqual(self.config_path.read_bytes(), after)
            await self.restart()
            self.assertEqual((await self.scan(43)).json()['feishu']['status'], 'disabled')
            report = await client.get(ADMIN_STATUS_PATH, headers=ADMIN_HEADERS)
            self.assertTrue(report.json()['signing_key_editable'])
            self.assertNotIn(new_key, report.text)
        self.assertEqual(receipts.read_bytes(), original_receipts)
        self.assertFalse(self.calls)

    async def test_unavailable_switch_storage_does_not_silently_change_delivery(self):
        async with self.admin_client() as client:
            with patch.object(configuration, 'write_feishu_send_enabled',
                              side_effect=PermissionError('fixture private path')):
                failed = await client.put(ADMIN_STATUS_PATH, headers=ADMIN_HEADERS,
                                          json={'feishu_send_enabled': False})
            self.assertEqual(failed.status_code, 503)
            self.assertNotIn('fixture private path', failed.text)
            status = await client.get(ADMIN_STATUS_PATH, headers=ADMIN_HEADERS)
            self.assertIs(status.json()['feishu_send_enabled'], True)
            self.assertFalse(self.config_path.with_name('feishu-send.json').exists())

            self.config_path.with_name('feishu-send.json').write_text('unreadable JSON', encoding='utf-8')
            await self.restart()
            status = await client.get(ADMIN_STATUS_PATH, headers=ADMIN_HEADERS)
            self.assertIsNone(status.json()['feishu_send_enabled'])
            response = await self.scan(9)
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()['feishu']['status'], 'disabled')
            self.assertFalse(self.calls)

    async def test_disabling_during_token_request_prevents_message_dispatch(self):
        fetching, resume = asyncio.Event(), asyncio.Event()

        async def pause_auth():
            self.auth_hook = None
            fetching.set()
            await asyncio.wait_for(resume.wait(), 5)

        async with self.admin_client() as client:
            self.auth_hook = pause_auth
            inflight = asyncio.create_task(self.scan(8))
            try:
                await asyncio.wait_for(fetching.wait(), 5)
                off = await client.put(ADMIN_STATUS_PATH, headers=ADMIN_HEADERS, json={'feishu_send_enabled': False})
                self.assertEqual(off.status_code, 200, off.text)
            finally:
                resume.set()
                skipped = await asyncio.wait_for(inflight, 5)
            self.assertEqual(skipped.status_code, 200, skipped.text)
            self.assertEqual(skipped.json()['feishu']['status'], 'disabled')
            self.assertEqual(self.calls, [receiver.TOKEN_URL])
            history = (await client.get(ADMIN_STATUS_PATH, headers=ADMIN_HEADERS)).json()
            self.assertEqual(history['sent_total'], 0)
            self.assertEqual(history['pending_total'], 0)

    async def test_uncertain_send_is_not_reported_success_or_repeated_after_restart(self):
        self.timeout_message = True
        headers = {'Origin': 'https://dt.sjhl.online'}
        first = await self.client.post('/api/alarm-scan/events', json=self.payload(10), headers=headers)
        self.assertEqual(first.status_code, 503)
        self.assertEqual(first.json()['status'], 'failed')
        await self.restart()
        second = await self.client.post('/api/alarm-scan/events', json=self.payload(10), headers=headers)
        self.assertEqual(second.status_code, 409)
        self.assertEqual(second.json()['status'], 'uncertain')
        self.assertEqual(sum('/im/v1/messages' in call for call in self.calls), 1)

    async def test_archive_receipt_survives_enabled_feishu_delivery_and_failure(self):
        app=FastAPI()
        registered=set()
        def archive(building,text):
            registered.add((building,text))
            return 'pending'
        install_alarm_scan_routes(app,self.config_path,self.transport,archive_event=archive)
        origin='https://scan.example'
        headers={'Origin':origin}
        async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),base_url=origin,
        ) as client:
            first=await client.post('/api/alarm-scan/events',json=self.payload(81),headers=headers)
            repeated=await client.post('/api/alarm-scan/events',json=self.payload(81),headers=headers)
            self.assertEqual([r.json()['feishu']['status'] for r in (first,repeated)],['sent','duplicate'])
            self.timeout_message=True
            failed=await client.post('/api/alarm-scan/events',json=self.payload(82),headers=headers)
            uncertain=await client.post('/api/alarm-scan/events',json=self.payload(82),headers=headers)
            self.assertEqual([r.json()['feishu']['status'] for r in (failed,uncertain)],['failed','uncertain'])
            for response in (first,repeated,failed,uncertain):
                self.assertEqual(response.status_code,200)
                self.assertEqual(response.json()['archive'],{'status':'pending'})
                self.assertFalse(response.json()['dingtalk_managed'])
        self.assertEqual(len(registered),1)
        self.assertEqual(len(self.sent),2)

    async def test_qt_rotation_including_secret_only_keeps_original_dedup(self):
        for i, credentials in enumerate((self.current, (self.current[0], 'fixture-next'),
                                         ('cli_fixture_other', 'fixture-next')), 1):
            self.current = credentials
            self.assertEqual((await self.scan(i)).json()['feishu']['status'], 'sent')
            self.assertEqual(self.issued[-1], credentials)
            self.assertEqual(self.sent[-1][0], f'Bearer fixture-token-{i}')
            self.assertEqual((await self.scan(1)).json()['feishu']['status'], 'duplicate')
        self.assertEqual(len(self.sent), 3)
        self.assertEqual(len(self.issued), 3)

    async def test_missing_partial_or_unreadable_qt_drops_cached_token(self):
        initial = self.current
        self.assertEqual((await self.scan(1)).status_code, 200)
        for unavailable in (('', ''), (initial[0], ''), ('', initial[1]), RuntimeError('fixture')):
            self.current = unavailable
            self.assertEqual((await self.scan(2)).status_code, 503)
            health = await self.client.get('/api/alarm-scan/health')
            self.assertEqual(health.status_code, 503)
            self.assertFalse(health.json()['feishu_configured'])
        self.assertEqual(len(self.calls), 2)
        self.current = initial
        self.assertEqual((await self.scan(2)).status_code, 200)
        self.assertEqual(self.sent[-1][0], 'Bearer fixture-token-2')

    async def test_env_alone_cannot_enable_standalone_receiver(self):
        standalone = receiver.create_app(transport=self.transport)
        async with standalone.router.lifespan_context(standalone):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=standalone),
                                         base_url='http://fixture') as client:
                self.assertFalse((await client.get('/health')).json()['ready'])
                result = await client.post('/api/alarms', json=self.payload(1),
                                           headers={'Authorization': 'Bearer fixture-env'})
                self.assertEqual(result.status_code, 503)
        self.assertFalse(self.calls)
        self.assertFalse(self.config_path.with_suffix('.env-db').exists())

    @unittest.skipUnless(sys.platform == 'win32', 'Windows DPAPI')
    async def test_protected_settings_without_independent_robot(self):
        self.config_path.unlink()
        self.signing_key = 'fixture-protected-signing-key-123456'
        configuration.install({'FEISHU_CHAT_ID': 'oc_protected', 'SCAN_RELAY_SIGNING_KEY': self.signing_key},
                              self.config_path)
        self.current = ('', '')
        await self.restart()
        self.assertEqual((await self.scan(1)).status_code, 503)
        self.current = ('cli_fixture_protected', 'fixture')
        self.assertEqual((await self.scan(1)).status_code, 200)
        self.assertEqual(self.issued, [self.current])
        self.assertEqual(self.sent[0][1]['receive_id'], 'oc_protected')
        self.config_path.write_text('{"protected":"broken"}', encoding='utf-8')
        await self.restart()
        self.assertEqual((await self.scan(2)).status_code, 503)
        self.assertEqual(len(self.calls), 2)

    async def test_inflight_auth_cannot_revive_a_retired_slot_and_queued_scan_gets_new_token(self):
        fetching, resume = asyncio.Event(), asyncio.Event()
        queued = asyncio.Event()

        class ObservedLock(asyncio.Lock):
            async def acquire(self):
                if self.locked():
                    queued.set()
                return await super().acquire()

        async def pause_auth():
            self.auth_hook = None
            fetching.set()
            await asyncio.wait_for(resume.wait(), 5)

        self.auth_hook = pause_auth
        self.app.state.alarm_scan['receiver'].state.receiver['lock'] = ObservedLock()
        first = asyncio.create_task(self.scan(1))
        await asyncio.wait_for(fetching.wait(), 5)
        second = asyncio.create_task(self.scan(2))
        await asyncio.wait_for(queued.wait(), 5)
        original = self.current
        self.current = ('', '')
        self.assertEqual((await self.client.get('/api/alarm-scan/health')).status_code, 503)
        self.current = original
        resume.set()
        results = await asyncio.gather(first, second)
        self.assertEqual([r.status_code for r in results], [503, 200])
        self.assertEqual([auth for auth, _ in self.sent], ['Bearer fixture-token-2'])
        self.assertEqual((await self.scan(1)).json()['feishu']['status'], 'sent')

    async def test_401_during_rotation_does_not_refresh_retired_credentials(self):
        original = self.current

        async def rotate():
            self.message_hook = None
            self.current = ('cli_fixture_next', 'fixture-next')
            return httpx.Response(401, json={'code': 1})

        self.message_hook = rotate
        self.assertEqual((await self.scan(1)).status_code, 503)
        self.assertEqual(self.issued, [original])
        self.assertEqual(len(self.sent), 1)
        self.assertEqual((await self.scan(1)).status_code, 200)
        self.assertEqual(self.issued, [original, self.current])
        self.assertEqual(self.sent[-1][0], 'Bearer fixture-token-2')

    async def test_rotation_after_dispatch_preserves_receipt_and_next_scan_uses_new_app(self):
        original = self.current
        arrived, release = asyncio.Event(), asyncio.Event()

        async def wait_for_receipt():
            self.message_hook = None
            arrived.set()
            await asyncio.wait_for(release.wait(), 5)

        self.message_hook = wait_for_receipt
        dispatched = asyncio.create_task(self.scan(1))
        await asyncio.wait_for(arrived.wait(), 5)
        self.current = ('cli_fixture_new', 'fixture-new')
        self.assertTrue((await self.client.get('/api/alarm-scan/health')).json()['ok'])
        release.set()
        self.assertEqual((await dispatched).json()['feishu']['status'], 'sent')
        self.assertEqual((await self.scan(1)).json()['feishu']['status'], 'duplicate')
        self.assertEqual((await self.scan(2)).json()['feishu']['status'], 'sent')
        self.assertEqual(self.issued, [original, self.current])
        self.assertEqual([auth for auth, _ in self.sent], ['Bearer fixture-token-1', 'Bearer fixture-token-2'])

    async def test_401_refresh_reuses_body_and_checks_qt_after_fetch_without_health_probe(self):
        async def unauthorized():
            self.message_hook = None
            return httpx.Response(401)

        self.message_hook = unauthorized
        self.assertEqual((await self.scan(1)).status_code, 200)
        self.assertEqual(self.sent[0][1], self.sent[1][1])
        self.assertEqual([auth for auth, _ in self.sent], ['Bearer fixture-token-1', 'Bearer fixture-token-2'])

        async def disable_during_refresh():
            self.auth_hook = None
            self.current = ('', '')

        self.message_hook = unauthorized
        self.auth_hook = disable_during_refresh
        self.assertEqual((await self.scan(2)).status_code, 503)
        self.assertEqual(len(self.issued), 3)
        self.assertEqual(len(self.sent), 3)
        self.current = ('cli_fixture_recovered', 'fixture')
        self.assertEqual((await self.scan(2)).status_code, 200)
        self.assertEqual(self.sent[-1][0], 'Bearer fixture-token-4')


if __name__ == '__main__':
    unittest.main()
