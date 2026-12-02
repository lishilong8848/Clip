"""Local full-shell browser fixture: real frontend assets, portal adapter and fixture-only engine."""
import argparse
from contextlib import contextmanager
from pathlib import Path
from shutil import copyfile
import socket
import sys
import tempfile
import threading
import time
from types import SimpleNamespace

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
import uvicorn

sys.path.insert(0, str(Path(__file__).resolve().parents[4]))
from lan_bitable_template_portal.inventory_stocktake_portal import Engine, install_inventory_stocktake_portal


class FixtureEngine(Engine):
    historical = None

    def mount_copy(self, name):
        ledger = self.ledger.with_name(name + "-foreign-ledger.json")
        copyfile(self.ledger, ledger)
        self.historical = Engine(ledger, "fixture", self.runtime)
        return ledger

    def restore(self):
        if self.historical:
            history, self.historical = self.historical, None
            history.close()

    def connect(self):
        history = self.historical
        return history.connect() if history else super().connect()

    def close(self):
        self.restore()
        super().close()


class FixtureAuth:
    def __init__(self):
        self.overrides = {}

    def account_profile(self, owner):
        grants = {"writer": ["inventory_stocktake", "inventory_stocktake_manage"],
                  "reader": ["inventory_stocktake"], "both": ["inventory_stocktake", "inventory_stocktake_read"],
                  "view": ["inventory_stocktake_read"], "managed-view": ["inventory_stocktake_read","inventory_stocktake_manage"],
                  "only-action": ["inventory_stocktake_confirm"], "only-manage": ["inventory_stocktake_manage"]}.get(owner, [])
        if owner in ("export","create","update","confirm","delete"):
            grants = ["inventory_stocktake_read", "inventory_stocktake_"+owner]
        if owner == "second_writer":
            grants = ["inventory_stocktake", "inventory_stocktake_manage"]
        grants = self.overrides.get(owner, grants)
        return {"open_id": owner, "name": "隔离验收员", "role": "building", "level": "L4", "enabled": True,
                "home_scope": "A", "category": "operator", "modules": grants}

    def is_admin(self, session):
        return False

    def session_scopes(self, session):
        return ["A", "B"]


@contextmanager
def fixture(site, port=0, auth=None):
    site = Path(site).resolve(strict=True)
    assert (site / "assets/workspace-v2/index.html").is_file() and (site / "index.html").is_file()
    auth = auth or FixtureAuth()
    def session(req):
        return {"user": auth.account_profile(req.cookies.get("fixture_actor", "writer"))}
    with tempfile.TemporaryDirectory(prefix="stocktake-browser-") as tmp:
        app = FastAPI()
        ctrl = SimpleNamespace(_current_session=session, _request_base_url=lambda r: str(r.base_url))
        runtime = SimpleNamespace(auth_manager=auth, state_store=SimpleNamespace(db_path=Path(tmp) / "test.sqlite"))
        engine = FixtureEngine(Path(tmp) / "stocktake-fixture" / "inventory-stocktake-ledger.json", "fixture", runtime)
        install_inventory_stocktake_portal(app, ctrl, runtime, mode="fixture", engine=engine)

        @app.get("/api/auth/status")
        def status(req: Request):
            return {"ok": True, "data": {"logged_in": True, **session(req), "scope_options": [
                {"value": code, "label": code + "楼"} for code in ("A", "B")], "default_scope": "A"}}

        @app.get("/api/health")
        def health():
            return {"ok": True, "service": "clipflow_backend", "instance_id": "isolated-stocktake-fixture"}

        @app.api_route("/api/{path:path}", methods=["GET", "POST"])
        def shell_data(path: str):
            return {"ok": True, "data": {"items": [], "scopes": {}, "enabled": False, "source_snapshot_ready": True}}

        @app.get("/")
        @app.get("/stocktake")
        @app.get("/stocktake/")
        def entry():
            return FileResponse(site / "index.html")

        app.mount("/assets", StaticFiles(directory=site / "assets"))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", port))
            server = uvicorn.Server(uvicorn.Config(app, log_config=None, access_log=False))
            thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
            thread.start()
            try:
                for _ in range(200):
                    if server.started:
                        break
                    if not thread.is_alive():
                        raise RuntimeError("隔离服务启动失败")
                    time.sleep(.05)
                assert server.started
                yield "http://127.0.0.1:" + str(sock.getsockname()[1]), engine
            finally:
                server.should_exit = True
                thread.join(timeout=20)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("site")
    parser.add_argument("--port", type=int, default=0)
    args = parser.parse_args()
    with fixture(args.site, args.port) as (origin, _):
        print(origin, flush=True)
        threading.Event().wait()
