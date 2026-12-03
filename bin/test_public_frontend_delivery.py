"""Stable frontend entry metadata and web MIME types, independent of Windows registry."""
from pathlib import Path
import asyncio
import gzip
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from clipflow_backend.main import FastAPIPortalController
from starlette.requests import Request
from urllib.parse import parse_qs, urlsplit


class FrontendDeliveryTests(unittest.TestCase):
    def test_profile_snapshot_is_private_to_one_read_and_identity(self):
        from lan_bitable_template_portal.portal_auth import PortalAuthManager, request_profile_read
        auth = object.__new__(PortalAuthManager)
        auth._account_profile = Mock(side_effect=lambda actor: {"id":actor, "modules":["drills"]})
        auth._read_session = Mock(side_effect=lambda key: {"id":key, "expires_at":time.time()+60})
        with request_profile_read(auth):
            for _ in range(2):
                self.assertEqual(auth.get_session("cookie-A")["id"], "cookie-A")
            self.assertEqual(auth._read_session.call_count, 1)
            auth.account_profile("A")["modules"].clear()
            self.assertEqual(auth.account_profile("B")["id"], "B")
            self.assertEqual(auth.account_profile("A")["modules"], ["drills"])
            self.assertEqual(auth._account_profile.call_count, 2)
        auth._account_profile.side_effect = lambda actor: {"id":actor, "modules":[]}
        with request_profile_read(auth):
            auth._read_session.side_effect = lambda _: None
            self.assertIsNone(auth.get_session("cookie-A"))
            self.assertEqual(auth.account_profile("A")["modules"], [])

    def test_session_resolution_can_refresh_a_profile_already_read_in_this_request(self):
        from lan_bitable_template_portal.portal_auth import PortalAuthManager, request_profile_read
        auth = object.__new__(PortalAuthManager)
        auth._account_profile = Mock(return_value={"enabled": True, "scope_rules": ["A"]})
        with request_profile_read(auth):
            self.assertEqual(auth.account_profile("reader")["scope_rules"], ["A"])
            auth._account_profile.return_value = {"enabled": False, "scope_rules": []}
            self.assertFalse(auth._session_profile("reader")["enabled"])
            self.assertEqual(auth.account_profile("reader")["scope_rules"], [])

    def test_scoped_home_redirect_preserves_explicit_frontend_without_changing_scope(self):
        controller = FastAPIPortalController(host='127.0.0.1', port=18766)
        with patch.object(controller, '_root_oauth_callback_response', return_value=None):
            root = next(route.endpoint for route in controller._build_app().routes if getattr(route, 'path', '') == '/')
            for selected in ('', '&frontend=legacy', '&frontend=workspace'):
                query = 'scope=A&work_type=change' + selected
                request = Request({'type': 'http', 'method': 'GET', 'path': '/',
                    'query_string': query.encode(), 'headers': []})
                response = asyncio.run(root(request))
                self.assertEqual(response.status_code, 302)
                target = urlsplit(response.headers['location'])
                self.assertEqual(target.path, '/workbench-lite')
                self.assertEqual(parse_qs(target.query), parse_qs(query))

    def test_entry_is_not_cached_and_module_types_ignore_registry(self):
        controller = FastAPIPortalController(host='127.0.0.1', port=18766)
        with tempfile.TemporaryDirectory() as temp, \
                patch('clipflow_backend.main.portal_static_roots', return_value=[Path(temp).resolve()]), \
                patch('clipflow_backend.main.mimetypes.guess_type', return_value=('text/plain', None)):
            for name, media, cache in (
                ('index.html', 'text/html', 'no-store'),
                ('entry.json', 'application/json', 'no-store'),
                ('connection-guard.js', 'text/javascript', 'no-cache'),
                ('app-test.js', 'text/javascript', 'public, max-age=86400'),
                ('res-test.css', 'text/css', 'public, max-age=86400'),
                ('app-v2-1234Ab_c.js', 'text/javascript', 'public, max-age=31536000, immutable'),
                ('res-v2-FAz12345.css', 'text/css', 'public, max-age=31536000, immutable'),
                ('index-1234Ab_c.js', 'text/javascript', 'public, max-age=31536000, immutable'),
            ):
                with self.subTest(name=name):
                    path = Path(temp) / name
                    path.write_text('fixture', encoding='utf-8')
                    response = controller._static_file_response(Mock(headers={}), path)
                    self.assertEqual(response.status_code, 200)
                    self.assertTrue(response.headers['content-type'].startswith(media))
                    self.assertEqual(response.headers['cache-control'], cache)
                    again = controller._static_file_response(Mock(headers={'if-none-match': response.headers['etag']}), path)
                    self.assertEqual(again.status_code, 304)
                    self.assertEqual(again.headers['cache-control'], cache)
            missing = controller._static_file_response(Mock(headers={}), Path(temp) / 'part-v2-missing1.js')
            self.assertEqual(missing.status_code, 404)
            self.assertEqual(missing.headers['cache-control'], 'no-store')

    def test_workspace_entry_and_auth_do_not_wait_for_the_business_executor(self):
        from clipflow_backend.main import PortalRuntime
        from starlette.responses import Response
        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        endpoints = {route.path: route.endpoint for route in controller._build_app().routes if hasattr(route, "endpoint")}
        request = Request({"type": "http", "method": "GET", "scheme": "http", "path": "/",
                           "query_string": b"", "headers": [(b"host", b"testserver")],
                           "server": ("testserver", 80)})
        entered, release = threading.Event(), threading.Event()

        def hold_business_worker():
            entered.set()
            release.wait(5)

        async def check():
            loop = asyncio.get_running_loop()
            loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
            blocked = loop.run_in_executor(None, hold_business_worker)
            try:
                self.assertTrue(entered.wait(1))
                with patch.object(controller, "_static_file_response", return_value=Response("entry")), patch.object(
                    controller, "_current_session", return_value=None
                ), patch.object(PortalRuntime, "auth_manager", Mock(
                    public_status=Mock(return_value={"logged_in": False}), is_admin=Mock(return_value=False)
                )):
                    asset, auth = await asyncio.wait_for(asyncio.gather(
                        endpoints["/assets/{asset_path:path}"]("workspace-v2/index.html", request),
                        endpoints["/api/auth/status"](request),
                    ), timeout=1)
                self.assertEqual(asset.body, b"entry")
                self.assertEqual(auth.status_code, 200)
            finally:
                release.set()
                await blocked

        try:
            asyncio.run(check())
        finally:
            controller._frontend_entry_executor.shutdown()

    def test_slow_cold_asset_does_not_block_a_cached_page_asset(self):
        ctrl = FastAPIPortalController(host='127.0.0.1', port=18766)
        with tempfile.TemporaryDirectory() as temp, patch('clipflow_backend.main.portal_static_roots', return_value=[Path(temp)]):
            warm, cold = (Path(temp) / name for name in ('a-1234Ab_c.css', 'c-1234Ab_c.js'))
            for path in (warm, cold):
                path.write_bytes(b'test')
            request = Mock(headers={})
            self.assertEqual(ctrl._static_file_response(request, warm).body, b'test')
            started, release = threading.Event(), threading.Event()
            open_file = Path.open

            def slow_open(path, *args, **kwargs):
                if path == cold:
                    started.set()
                    release.wait(5)
                return open_file(path, *args, **kwargs)

            with patch.object(Path, 'open', slow_open), ThreadPoolExecutor(max_workers=2) as pool:
                first = pool.submit(ctrl._static_file_response, request, cold)
                try:
                    self.assertTrue(started.wait(2))
                    other = pool.submit(ctrl._static_file_response, request, warm)
                    self.assertEqual(other.result(timeout=1).body, b'test')
                finally:
                    release.set()
                self.assertEqual(first.result(timeout=2).body, b'test')

    def test_v2_upgrade_rotates_names_away_from_the_old_flat_generation(self):
        source = (Path(__file__).parent / 'lan_bitable_template_portal/frontend/vite.workspace-v2.config.ts').read_text(encoding='utf-8')
        for pattern in ('app-v2-[hash].js', 'part-v2-[hash].js', 'res-v2-[hash][extname]'):
            self.assertIn(pattern, source)

    def test_hashed_asset_compression_reused_and_invalidated(self):
        controller = FastAPIPortalController(host='127.0.0.1', port=18766)
        with tempfile.TemporaryDirectory() as temp, patch('clipflow_backend.main.portal_static_roots', return_value=[Path(temp)]):
            path = Path(temp) / 'part-v2-Fixture1.js'
            plain = b'const x=1;\n' * 800
            path.write_bytes(plain)
            get = lambda **headers: controller._static_file_response(Mock(headers=headers), path)
            enc = {'accept-encoding': 'gzip, deflate, br'}
            with patch('clipflow_backend.main.gzip.compress', wraps=gzip.compress) as compress:
                first = get(**enc)
                self.assertEqual(gzip.decompress(first.body), plain)
                self.assertEqual(first.headers['vary'], 'Accept-Encoding')
                self.assertEqual(get(**enc).body, first.body)
                self.assertEqual(get(**enc, **{'if-none-match': first.headers['etag']}).status_code, 304)
                raw = get(**{'accept-encoding':'identity', 'if-none-match':first.headers['etag']})
                self.assertEqual(raw.body, plain)
                self.assertNotEqual(raw.headers['etag'], first.headers['etag'])
                self.assertEqual(compress.call_count, 1)
                path.write_bytes(plain + b'changed')
                self.assertEqual(gzip.decompress(get(**enc).body), plain + b'changed')
                self.assertEqual(compress.call_count, 2)


    def test_v2_brotli_sidecar_keeps_separate_cache_validators(self):
        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        with tempfile.TemporaryDirectory() as temp, patch("clipflow_backend.main.portal_static_roots", return_value=[Path(temp)]):
            v2 = Path(temp) / "workspace-v2"
            v2.mkdir()
            script = v2 / "part-v2-Fixture1.js"
            plain = b"const workbench = true;\n" * 120
            script.write_bytes(plain)
            sidecar = script.with_suffix(".js.br")
            packed = b"opaque compressed build bytes"
            sidecar.write_bytes(packed)

            def read(accept, etag=""):
                return controller._static_file_response(Mock(headers={
                    "accept-encoding": accept, "if-none-match": etag,
                }), script)

            brotli = read("gzip, br")
            self.assertEqual(brotli.headers["content-encoding"], "br")
            self.assertEqual(brotli.headers["vary"], "Accept-Encoding")
            self.assertEqual(brotli.body, packed)
            self.assertEqual(read("br", brotli.headers["etag"]).status_code, 304)
            gzip_response = read("br;q=0, gzip", brotli.headers["etag"])
            self.assertEqual(gzip_response.status_code, 200)
            self.assertEqual(gzip.decompress(gzip_response.body), plain)
            self.assertEqual(read("identity", brotli.headers["etag"]).body, plain)
            sidecar.unlink()
            script.write_bytes(plain + b"changed")
            self.assertEqual(gzip.decompress(read("gzip, br").body), plain + b"changed")


if __name__ == '__main__':
    unittest.main()
