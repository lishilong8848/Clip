"""Exercise the public ingress and alarm delivery with all Feishu calls mocked."""
import asyncio
import hashlib
import hmac
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import httpx
from fastapi import FastAPI

sys.path.insert(0, str(Path(__file__).resolve().parent))
from alarm_scan import configuration, receiver
from alarm_scan.routes import install_alarm_scan_routes, PUBLIC_PAGE, LEGACY_PAGE
from public_access.config import Settings as PublicSettings
from public_access.ingress import MARKER, PublicGuard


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
