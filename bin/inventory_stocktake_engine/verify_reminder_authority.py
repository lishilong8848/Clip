"""Isolated regression tests for Lighthouse's authoritative stocktake recipient projection."""
import json
import argparse
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from inventory_stocktake_engine.reminder_authority import TTL_MS, refresh_reminder_roster


class Accounts:
    def __init__(self):
        self.app_id = "cli_fixture"
        self.modules = {id_: ["inventory_stocktake"] for id_ in ["ou_a", "ou_b", "ou_admin", "ou_110"]}
        self.scopes = {"ou_a": ["A"], "ou_b": ["B"], "ou_admin": ["ALL"], "ou_110": ["110"]}
        self.disabled = set()
        self.profiles = {}
        self.unavailable = False

    def current_feishu_app_id(self):
        return self.app_id

    def directory_block_reason(self, id_):
        if self.unavailable:
            raise RuntimeError("Synthetic directory failed")
        return "disabled" if id_ in self.disabled else None

    def account_profile(self, id_):
        return {"enabled": id_ in self.modules, "modules": self.modules.get(id_, []), **self.profiles.get(id_, {})}

    def scopes_for_open_id(self, id_):
        return self.scopes.get(id_, [])


owner = Path(__file__).resolve().parent
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--runtime", type=Path, help="Also exercise the offline reminder worker from this unpacked runtime")
args = parser.parse_args()
with TemporaryDirectory(prefix="stocktake-authority-test-") as temp:
    root = Path(temp)
    seed, snapshot = root / "warehouse-responsibility.json", root / "notice-authority.json"
    auth, app, now = Accounts(), "cli_fixture", 1_796_100_000_000
    checks = []

    def put(buildings, robot=app):
        seed.write_text(json.dumps({"appId": robot, "warehouseResponsibleByBuilding": buildings}, ensure_ascii=False),
                        encoding="utf-8")

    def refresh(path=seed):
        return refresh_reminder_roster(auth, path, snapshot, app, now_ms=now)

    def inspect():
        return json.loads(snapshot.read_text(encoding="utf-8"))

    put({"A":["ou_a", "ou_b"], "110站":["ou_110"]})
    assert refresh() == {"state":"ready", "recipients":2, "buildings":2}
    first = inspect()
    assert first["expiresAt"] == now + TTL_MS
    assert first["warehouseResponsibleByBuilding"] == {"A楼":["ou_a"], "110站":["ou_110"]}
    assert set(first["principals"]) == {"ou_a","ou_110"}  # explicit responsibility and scope, no generic admins
    assert first["principals"]["ou_110"]["purchaseBuilding"] == "110站"
    checks.append("explicit configured duties intersect current access and omit unrelated campus admins")

    put({"A": ["ou_a", "ou_b", "ou_admin", "ou_write", "ou_off", "ou_blocked", "ou_missing"],
         "B": ["ou_a", "ou_admin"], "110": ["ou_admin"]})
    auth.modules.update(ou_a=["inventory_stocktake_read"], ou_write=["inventory_stocktake_manage"],
                        ou_off=["inventory_stocktake"], ou_blocked=["inventory_stocktake_read"],
                        ou_outside=["inventory_stocktake_read"])
    auth.scopes.update({person:["ALL"] for person in ["ou_write", "ou_off", "ou_blocked", "ou_missing", "ou_outside"]})
    auth.profiles["ou_off"] = {"enabled": False}
    auth.disabled.add("ou_blocked")
    auth.profiles["ou_a"] = {"category":"engineer", "level":"L2", "specialties":["电气"]}
    auth.profiles["ou_b"] = {"category":"engineer", "level":"L2", "specialties":["未配置专业"]}
    auth.scopes["ou_a"] = ["A", "CAMPUS"]
    auth.scopes["ou_b"] = ["A"]
    assert refresh() == {"state":"ready", "recipients":2, "buildings":3}
    scoped = inspect()
    assert scoped["warehouseResponsibleByBuilding"] == {
        "A楼":["ou_a", "ou_admin"], "B楼":["ou_admin"], "110站":["ou_admin"]}
    rule = lambda principal: principal["effectiveAuthorization"]["baseline"]["rules"][0]
    assert rule(scoped["principals"]["ou_a"])["specialties"] == ["电气"]
    assert rule(scoped["principals"]["ou_admin"])["specialties"] is None
    assert set(scoped["principals"]) == {"ou_a", "ou_admin"}
    assert all(rule(p)["actions"] == ["read"] for p in scoped["principals"].values())
    checks.append("legacy view and read-only both route; manage-only, disabled, blocked, unknown and unlisted do not")
    if args.runtime:
        runtime = args.runtime.resolve(strict=True)
        node = str(runtime / "node.exe") if os.name == "nt" else "node"
        env = {k: v for k, v in os.environ.items() if k.upper() in {"SYSTEMROOT", "WINDIR", "PATH", "TMP", "TEMP", "TMPDIR"}}
        subprocess.run([node, str(owner / "verify_reminder_delivery.cjs"), str(runtime), str(root)],
                       input=json.dumps(scoped), text=True, cwd=root, env=env, check=True, timeout=45)
    auth.scopes["ou_a"] = ["CAMPUS"]
    auth.profiles["ou_b"]["specialties"] = []
    refresh()
    assert set(inspect()["principals"]) == {"ou_admin"}
    checks.append("explicit buildings and normalized specialties; CAMPUS alone and empty engineer grants do not route")
    auth.profiles.clear()
    auth.scopes.update(ou_a=["A"], ou_b=["B"])

    put({"B楼":["ou_a", "ou_b"], "110":["ou_110"]})
    refresh()
    assert inspect()["warehouseResponsibleByBuilding"] == {"B楼":["ou_b"], "110站":["ou_110"]}
    checks.append("changed responsibility replaces old links and scopes")

    auth.modules["ou_b"] = []
    auth.disabled.add("ou_110")
    assert refresh() == {"state":"ready", "recipients":0, "buildings":0}
    assert inspect()["principals"] == {}
    checks.append("revoked module and disabled identities lose all routing immediately")

    auth.modules["ou_b"] = ["inventory_stocktake"]
    refresh()
    assert "ou_b" in inspect()["principals"]
    seed.unlink()
    assert refresh() == {"state":"unconfigured", "recipients":0, "buildings":0}
    assert inspect()["expiresAt"] == now and inspect()["principals"] == {}
    checks.append("missing responsibility configuration invalidates old routing")

    put({"B":["ou_b"]})
    refresh()
    for invalid in ["wrong app", "directory unavailable", "duplicate building aliases"]:
        if invalid == "wrong app":
            auth.app_id = "cli_different"
        if invalid == "directory unavailable":
            auth.unavailable = True
        if invalid == "duplicate building aliases":
            put({"B":["ou_b"],"B楼":["ou_b"]})
        try:
            refresh()
        except (RuntimeError, ValueError):
            assert inspect()["expiresAt"] == now and inspect()["principals"] == {}
        else:
            raise AssertionError(invalid + " did not fail closed")
        auth.app_id, auth.unavailable = app, False
        put({"B":["ou_b"]})
        refresh()
        checks.append(invalid + " invalidates old routing")
print(json.dumps({"passed":len(checks), "checks":checks, "externalCalls":0}))
