import asyncio
import httpx
import sqlite3
import tempfile
import threading
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from lan_bitable_template_portal import usage_metrics as usage
from lan_bitable_template_portal.usage_routes import install_usage_routes
from public_access.config import Settings
from public_access.ingress import MARKER, PublicGuard


class CatalogTests(unittest.TestCase):
    def test_shared_modules_group_under_the_same_feishu_name(self):
        web, qt = usage._catalog(False), usage._catalog(True)
        for module in web.keys() & qt.keys():
            self.assertEqual(web[module]["label"], qt[module]["label"], module)
        for catalog in (web, qt):
            for spec in catalog.values():
                self.assertTrue(spec["label"] and all(spec["pages"].values()))
                self.assertLessEqual(set(spec.get("public_pages", ())), spec["pages"].keys())


class UsageTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        catalog = {"test": {"label": "测试功能", "pages": {"list": "清单", "public": "公开入口"},
                            "requests": {"query": {"label": "查询接口", "paths": ["/api/test"]}},
                            "public_pages": ["public"]}}
        catalog["portal"] = usage._catalog(False)["portal"]
        mapping = patch.object(usage, "_catalog", return_value=catalog)
        mapping.start()
        self.addCleanup(mapping.stop)

    @staticmethod
    def event(**changes):
        return {"event_id": str(uuid.uuid4()), "module": "test", "page": "list",
                "client": "web_v2", **changes}

    def read(self):
        with closing(sqlite3.connect(self.root / "page_usage.sqlite3")) as db:
            return db.execute("SELECT day,client,count,synced,record_id FROM daily ORDER BY day,client").fetchall()

    def test_retry_parallel_and_midnight(self):
        before = int(datetime(2026,11,25,15,59,59,tzinfo=timezone.utc).timestamp() * 1000)
        events = [self.event(occurred_at=before), self.event(occurred_at=before+1000),
                  self.event(client="qt", occurred_at=before)]
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda _: usage.record_usage_events(self.root,events,now=before/1000+100),range(8)))
        self.assertEqual(self.read(), [
            ("2026-11-25","qt",1,0,""), ("2026-11-25","web_v2",1,0,""), ("2026-11-26","web_v2",1,0,"")])

    def test_unacknowledged_write_and_concurrent_visit(self):
        usage.record_usage_events(self.root,[self.event()])
        arrived, release = threading.Event(), threading.Event()
        attempts = []
        def write(row):
            attempts.append((row["key"],row["count"]))
            if len(attempts)==1:
                arrived.set()
                if not release.wait(5):
                    raise AssertionError("test writer stalled")
                raise TimeoutError("模拟丢回执")
            return "remote-row"
        sink=SimpleNamespace(upsert=write)
        with ThreadPoolExecutor(2) as pool:
            future=pool.submit(usage.sync_usage,self.root,sink)
            try:
                self.assertTrue(arrived.wait(5))
                self.assertEqual(usage.sync_usage(self.root,sink),0)
                usage.record_usage_events(self.root,[self.event()])
            finally:
                release.set()
            self.assertEqual(future.result(5),0)
        self.assertEqual(usage.sync_usage(self.root,sink),0, "respect backoff")
        with closing(sqlite3.connect(self.root/"page_usage.sqlite3")) as db, db:
            db.execute("UPDATE daily SET next_try=0")
        self.assertEqual(usage.sync_usage(self.root,sink),1)
        self.assertEqual(attempts,[(attempts[0][0],1),(attempts[0][0],2)])
        self.assertEqual(self.read()[0][2:],(2,2,"remote-row"))
        self.assertEqual(usage.sync_usage(self.root,sink),0)

    def test_visit_arriving_during_success_is_not_acknowledged_early(self):
        event=self.event()
        usage.record_usage_events(self.root,[event])
        def slow_success(row):
            usage.record_usage_events(self.root,[event,self.event()])
            return "record"
        usage.sync_usage(self.root,SimpleNamespace(upsert=slow_success))
        self.assertEqual(self.read()[0][2:],(2,1,"record"))
        sink=Mock()
        sink.upsert.return_value="record"
        self.assertEqual(usage.sync_usage(self.root,sink),1)
        self.assertEqual(sink.upsert.call_args.args[0]["record_id"],"record")
        self.assertEqual(self.read()[0][2:],(2,2,"record"))

    def test_burst_and_cancelled_client_keep_one_writer_and_one_count_per_visit(self):
        app = FastAPI()
        async def read(request, **kwargs):
            return await request.json()
        controller = SimpleNamespace(_request_base_url=lambda req: str(req.base_url),
                                     _current_session=lambda req: {"role": "building"}, _read_json_request=read)
        install_usage_routes(app, controller, SimpleNamespace(state_store=SimpleNamespace(db_path=self.root/"portal.db")))
        entered, resume, overlap = threading.Event(), threading.Event(), threading.Event()
        guard = threading.Lock()
        def store(*args, **kwargs):
            if not guard.acquire(blocking=False):
                overlap.set()
                raise AssertionError("second writer")
            try:
                entered.set()
                self.assertTrue(resume.wait(4))
                return usage.record_usage_events(*args, **kwargs)
            finally:
                guard.release()

        async def exercise():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver",
                                         headers={"Origin":"http://testserver"}) as client:
                visits = [self.event() for _ in range(8)]
                def submit(event):
                    return client.post("/api/usage/events", json={"events":[event]})
                first = asyncio.create_task(submit(visits[0]))
                try:
                    self.assertTrue(await asyncio.to_thread(entered.wait, 3))
                    first.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await first
                    pending = asyncio.gather(*(submit(event) for event in visits + visits[:2]))
                    await asyncio.sleep(.06)
                    self.assertFalse(overlap.is_set())
                finally:
                    resume.set()
                self.assertEqual([reply.status_code for reply in await pending], [200]*10)
        with patch("lan_bitable_template_portal.usage_routes.record_usage_events", side_effect=store):
            asyncio.run(exercise())
        self.assertEqual(self.read()[0][2], 8)

    def test_busy_database_not_acknowledged_and_retry_counts_once(self):
        app = FastAPI()
        async def read(request, **kwargs):
            return await request.json()
        controller = SimpleNamespace(_request_base_url=lambda req: str(req.base_url),
                                     _current_session=lambda req: {"role": "building"}, _read_json_request=read)
        install_usage_routes(app, controller, SimpleNamespace(state_store=SimpleNamespace(db_path=self.root/"portal.db")))
        data = {"events": [self.event()]}
        with TestClient(app) as client:
            def submit():
                return client.post("/api/usage/events", json=data, headers={"Origin": "http://testserver"})
            with patch("lan_bitable_template_portal.usage_routes.record_usage_events",
                       side_effect=sqlite3.OperationalError("busy")):
                failure = submit()
                self.assertEqual(failure.status_code, 503)
                self.assertFalse(failure.json()["ok"])
            for _ in range(2):
                self.assertEqual(submit().json()["data"]["accepted"], 1)
            self.assertEqual(self.read()[0][2], 1)

    def test_route_validation_and_deduplication(self):
        class Controller:
            session=None
            def _current_session(self, _request):
                return self.session
            def _request_base_url(self, request):
                return str(request.base_url)
            async def _read_json_request(self, request, *, max_bytes):
                if len(await request.body()) > max_bytes:
                    raise ValueError("size")
                return await request.json()
        controller=Controller()
        app=FastAPI()
        install_usage_routes(app,controller,SimpleNamespace(state_store=SimpleNamespace(db_path=self.root/"portal.db")))
        with TestClient(app) as client:
            def post(events,origin="http://testserver"):
                return client.post("/api/usage/events",json={"events":events},headers={"Origin":origin})
            event=self.event(page="public")
            self.assertEqual(post([event],origin="https://elsewhere.invalid").status_code,403)
            self.assertEqual(post([event,self.event()]).status_code,401)
            self.assertEqual(post([event]).json()["data"]["accepted"],1)
            controller.session={"role":"guest"}
            self.assertEqual(post([self.event()]).status_code,401)
            self.assertEqual(post([event]).json()["data"]["accepted"],1)
            controller.session={"user":{"open_id":"isolated"}}
            for invalid in [self.event(client="qt"),self.event(module="unknown"),self.event(page="unknown"),
                            self.event(url="private"),self.event(event_id="invalid")]:
                self.assertEqual(post([self.event(),invalid]).status_code,400)
            self.assertEqual(post([event,event]).json()["data"]["accepted"],2)
            self.assertEqual(self.read()[0][2],1)

    def test_busy_page_does_not_starve_unsynced_pages(self):
        a=self.event()
        sink=Mock()
        sink.upsert.return_value="record"
        usage.record_usage_events(self.root,[a,self.event(page="public")])
        usage.sync_usage(self.root,sink,limit=1)
        usage.record_usage_events(self.root,[self.event()])
        usage.sync_usage(self.root,sink,limit=1)
        self.assertEqual([c.args[0]["page"] for c in sink.upsert.call_args_list],["list","public"])
        usage.sync_usage(self.root,sink,limit=1)
        self.assertEqual(sink.upsert.call_args.args[0]["count"],2)

    def test_activity_is_deduplicated_and_stays_local(self):
        click = self.event(kind="click", action="button", detail="refresh")
        request = self.event(kind="request", page="query", duration_ms=120)
        for _ in range(2):
            usage.record_usage_events(self.root, [click, request])
        usage.record_usage_events(self.root, [self.event(kind="request", page="query", duration_ms=40), self.event()])
        summary = usage.read_usage_summary(self.root, 1)
        rows = {row["kind"]: row for row in summary["rows"]}
        self.assertEqual(rows["click"]["count"], 1)
        self.assertEqual(rows["click"]["action_label"], "按钮")
        self.assertEqual(rows["click"]["detail_label"], "刷新")
        self.assertEqual((rows["request"]["count"], rows["request"]["total_ms"], rows["request"]["max_ms"]), (2, 160, 120))
        self.assertNotIn(request["event_id"], str(summary))
        sink = Mock()
        sink.upsert.return_value = "fixture"
        self.assertEqual(usage.sync_usage(self.root, sink), 1)
        self.assertEqual(sink.upsert.call_args.args[0]["count"], 1)

    def test_activity_requires_catalog_codes_and_valid_duration(self):
        for changes in ({"kind": "click", "action": "private text"}, {"kind": "visit"},
                        {"kind": "click", "action": "button", "detail": "/secret?x=1"},
                        {"kind": "click", "action": "link", "detail": "nav:constructor"},
                        {"kind": "click", "action": "button", "detail": "刷新"},
                        {"kind": "request", "page": "query", "duration_ms": True},
                        {"kind": "request", "page": "query", "duration_ms": 10, "detail": "refresh"},
                        {"kind": "request", "page": "query", "duration_ms": 600_001},
                        {"kind": "request", "page": "list", "duration_ms": 50},
                        {"kind": "request", "page": "query", "duration_ms": 50, "url": "/private"},
                        {"kind": "click", "action": "link", "occurred_at": 1}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                usage.record_usage_events(self.root, [self.event(), self.event(**changes)])
        for access in ("public_only", "guest"):
            with self.assertRaises(PermissionError):
                usage.record_usage_events(self.root, [self.event(page="public", kind="click", action="link")],
                                          **{access: True})
        self.assertFalse((self.root / "page_usage.sqlite3").exists())

    def test_admin_summary_read_only_supports_an_existing_visit_database(self):
        class Controller:
            session = {}
            def _require_admin_response(self, _request):
                role = self.session.get("role")
                return (None if role == "admin" else JSONResponse({}, status_code=403 if role else 401),
                        self.session)

        controller = Controller()
        app = FastAPI()
        install_usage_routes(app, controller, SimpleNamespace(state_store=SimpleNamespace(db_path=self.root/"portal.db")))
        with TestClient(app) as client:
            url = "/api/usage/summary"
            self.assertEqual(client.get(url).status_code, 401)
            controller.session = {"role": "user"}
            self.assertEqual(client.get(url).status_code, 403)
            controller.session = {"role": "admin", "impersonation": {"id": "fixture"}}
            self.assertEqual(client.get(url).status_code, 403)
            controller.session = {"role": "admin"}
            response = client.get(url)
            self.assertEqual(response.headers["cache-control"], "no-store")
            self.assertEqual(response.json()["data"]["rows"], [])
            self.assertFalse((self.root / "page_usage.sqlite3").exists())
            self.assertEqual(client.get(url, params={"days": "365"}).status_code, 400)
            self.assertEqual(client.post(url).status_code, 405)
            usage.record_usage_events(self.root, [self.event()])
            db = self.root / "page_usage.sqlite3"
            before = db.read_bytes()
            self.assertEqual(client.get(url).json()["data"]["rows"][0]["kind"], "visit")
            self.assertEqual(db.read_bytes(), before)

    def test_public_guard_forwards_only_exact_usage_summary_to_admin_route(self):
        class Controller:
            session = None
            def _current_session(self, _request):
                return self.session
            def _require_admin_response(self, request):
                session = self._current_session(request) or {}
                return (None if session.get("role") == "admin" else JSONResponse({}, status_code=403),
                        session)

        controller = Controller()
        app = FastAPI()
        install_usage_routes(app, controller, SimpleNamespace(state_store=SimpleNamespace(db_path=self.root/"portal.db")))
        app.add_api_route("/api/usage/other", lambda: {"ok": True})
        origin = "https://usage.example.test"
        settings = Settings(public_url=origin)
        guarded = PublicGuard(app, "test-guard", settings, controller._current_session)
        with TestClient(guarded, base_url=origin, client=("127.0.0.1", 1234),
                        headers={MARKER.decode(): "test-guard"}) as client:
            url = "/api/usage/summary"
            self.assertEqual(client.get(url).status_code, 401)
            for role in ("guest", "user"):
                controller.session = {"role": role}
                self.assertEqual(client.get(url).status_code, 403)
            controller.session = {"role": "admin"}
            self.assertEqual(client.get(url).json()["data"]["rows"], [])
            self.assertEqual(client.get("/api/usage/other").status_code, 403)
            self.assertEqual(client.post(url, headers={"Origin": origin}).status_code, 404)
