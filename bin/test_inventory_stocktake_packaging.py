"""Exercise the full/patch file paths against a disposable stocktake source tree."""
import contextlib
import hashlib
import io
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import package_portable as pack

ENGINE = Path("bin/inventory_stocktake_engine")
PORTAL = Path("bin/lan_bitable_template_portal/inventory_stocktake_portal.py")
REQUIRED = {"engine.cjs", "fixture.cjs", "reminder_authority.py", "stocktake_authority.py",
            "unpack_runtime.py", "runtime-bundle-proof.json", "engine-runtime-win64.zip", "ledger_authority.cjs"}
PRIVATE = (
    ".runtime/inventory-stocktake-ledger.json", "private/inventory-stocktake-ledger.json",
    "private/inventory-stocktake-ledger.json.lock", "private/inventory-stocktake-ledger.json.fixture.tmp",
    "private/inventory-stocktake-photos/fixture.jpeg", "private/stocktake-reminder-authority.json",
    "private/warehouse-responsibility.json", "private/.stocktake-authority-fixture",
    "private/stocktake-runtime-cache/fixture/node.exe", "bin/data/stocktake/fixture.json",
    "private/ClipFlow/stocktake-local-authority/checkpoint.json",
    ".env", "private/.env.production", str(ENGINE / "generated-engine-test-x/ledger.json"),
    str(ENGINE / "development/src/private-fixture.ts"), str(ENGINE / "verify_engine.cjs"),
)


class StocktakePackagingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="lighthouse-stocktake-package-")
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        self.project = self.base / "project"
        for name in REQUIRED:
            target = self.project / ENGINE / name
            target.parent.mkdir(exist_ok=True, parents=True)
            shutil.copyfile(ROOT / ENGINE / name, target)
        for name in (PORTAL, Path("bin/lan_bitable_template_portal/module_access.py")):
            (self.project / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / name, self.project / name)
        for name in PRIVATE:
            f = self.project / name
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_bytes(b"synthetic fixture")
        self.enterContext(patch.multiple(pack, PROJECT_ROOT=self.project, BUILD_DIR=self.base / "build"))
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))

    def test_full_and_cumulative_patch(self):
        full = self.base / "full"
        pack.copy_project(full)
        # Same baseline forces this through the cumulative-patch path. Its private
        # files must also stay off the update client's deletion list.
        pack.build_patch(full, self.project, "fixture")
        update = pack.BUILD_DIR / "fixture_patch_only"
        for dest in (full, update):
            self.assertEqual({p.name for p in (dest / ENGINE).iterdir()}, REQUIRED)
            for name in REQUIRED:
                self.assertEqual(pack._hash_file(dest / ENGINE / name), pack._hash_file(self.project / ENGINE / name))
            self.assertTrue((dest / PORTAL).is_file())
            self.assertTrue((dest / "bin/lan_bitable_template_portal/module_access.py").is_file())
            self.assertFalse(any((dest / name).exists() for name in PRIVATE))
        manifest = (update / "patch_manifest.txt").read_text(encoding="utf8").replace("\\", "/")
        self.assertFalse(any(Path(name).as_posix() in manifest for name in PRIVATE))

    def test_missing_module_or_mismatched_runtime_stops_packaging(self):
        root = self.project / ENGINE
        (root / "stocktake_authority.py").unlink()
        with self.assertRaisesRegex(RuntimeError, "stocktake_authority"):
            pack.copy_project(self.base / "incomplete")
        shutil.copyfile(ROOT / ENGINE / "stocktake_authority.py", root / "stocktake_authority.py")
        proof = root / "runtime-bundle-proof.json"
        data = json.loads(proof.read_text(encoding="utf8"))
        data["sha256"] = hashlib.sha256(b"wrong runtime").hexdigest()
        proof.write_text(json.dumps(data), encoding="utf8")
        with self.assertRaisesRegex(RuntimeError, "摘要"):
            pack.build_patch(self.base / "full", None, "mismatch")


if __name__ == "__main__":
    unittest.main()
