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
from bin.lan_bitable_template_portal import stocktake_history_release as history
from bin.alarm_scan import bootstrap as alarm_bootstrap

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
        for name in (PORTAL, Path("bin/lan_bitable_template_portal/module_access.py"),
                     Path("bin/lan_bitable_template_portal/stocktake_history_release.py")):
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

    def test_normal_builds_ship_only_the_authenticated_history_envelope(self):
        private_json = b'{"sheets":["private-fixture-stock-data"]}'
        credentials = ("192.168.224.130", "cli_fixtures", "fixture-credential")
        with patch.multiple(history, HISTORY_BYTES=len(private_json),
                            HISTORY_SHA256=hashlib.sha256(private_json).hexdigest()):
            seed = history.seal_history(private_json, *credentials)
            full = self.base / "full"
            pack.copy_project(full, stocktake_history_seed=seed)
            pack.build_patch(full, full, "fixture", stocktake_history_seed=seed)
            update = pack.BUILD_DIR / "fixture_patch_only"
            for folder in (full, update):
                envelope = (folder / history.SEED_PATH).read_bytes()
                self.assertEqual(history.open_history(envelope, *credentials), private_json)
                self.assertNotIn(private_json, envelope)
                self.assertNotIn(credentials[2].encode(), envelope)
                self.assertFalse(any((folder / name).exists() for name in PRIVATE))
            self.assertNotIn(history.SEED_PATH.as_posix(), (update / "patch_manifest.txt").read_text(encoding="utf8"))
            self.assertFalse((self.project / history.SEED_PATH).exists())
            for invalid in (("192.168.224.131", *credentials[1:]), (credentials[0], credentials[1], "other-secret")):
                with self.assertRaises(ValueError):
                    history.open_history(seed, *invalid)
            with self.assertRaises(ValueError):
                history.open_history(seed[:-1] + bytes([seed[-1] ^ 1]), *credentials)

    def test_normal_build_ships_scan_envelope_without_bundling_runtime_data(self):
        settings = {'FEISHU_CHAT_ID': 'oc_mock_scan', 'SCAN_RELAY_SIGNING_KEY': 'fixture-signing-key-' + 'a' * 32}
        profile = {'deployment_host': '192.168.24.130', 'credential': {'sha256': 'f' * 64}}
        token = 'fixture-tunnel-token-' + 'b' * 32
        source = self.project / 'bin/data/alarm_scan/config.json'
        source.parent.mkdir(parents=True)
        source.write_text(json.dumps(settings), encoding='utf8')
        seed = alarm_bootstrap.seal(settings, profile, token)
        full = self.base / 'full'
        pack.copy_project(full, alarm_scan_seed=seed)
        pack.build_patch(full, full, 'fixture', alarm_scan_seed=seed)
        update = pack.BUILD_DIR / 'fixture_patch_only'
        for dest in (full, update):
            envelope = (dest / alarm_bootstrap.SEED_PATH).read_bytes()
            self.assertEqual(alarm_bootstrap.open_seed(envelope, profile, token), {'enabled': True, **settings})
            self.assertNotIn(settings['SCAN_RELAY_SIGNING_KEY'].encode(), envelope)
            self.assertNotIn(token.encode(), envelope)
            self.assertFalse((dest / source.relative_to(self.project)).exists())
        self.assertTrue(json.loads((update / 'bin/patch_meta.json').read_text(encoding='utf8'))['restart_required'])
        self.assertFalse((self.project / alarm_bootstrap.SEED_PATH).exists())


if __name__ == "__main__":
    unittest.main()
