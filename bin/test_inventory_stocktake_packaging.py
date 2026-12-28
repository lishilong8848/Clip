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
import zipfile
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import package_portable as pack
from bin.lan_bitable_template_portal import stocktake_history_release as history
from bin.alarm_scan import bootstrap as alarm_bootstrap

ENGINE = Path("bin/inventory_stocktake_engine")
PORTAL = Path("bin/lan_bitable_template_portal/inventory_stocktake_portal.py")
REQUIRED = {"engine.cjs", "fixture.cjs", "reminder_authority.py", "stocktake_authority.py",
            "unpack_runtime.py", "runtime-bundle-proof.json", "engine-runtime-win64.zip", "ledger_authority.cjs",
            "closed_history.cjs"}
PRIVATE = (
    ".runtime/inventory-stocktake-ledger.json", "private/inventory-stocktake-ledger.json",
    "private/inventory-stocktake-ledger.json.lock", "private/inventory-stocktake-ledger.json.fixture.tmp",
    "private/inventory-stocktake-frozen-reference.json", "private/inventory-stocktake-frozen-reference.json.fixture.tmp",
    "private/inventory-stocktake-photos/fixture.jpeg", "private/stocktake-reminder-authority.json",
    "private/warehouse-responsibility.json", "private/.stocktake-authority-fixture",
    "private/stocktake-runtime-cache/fixture/node.exe", "bin/data/stocktake/fixture.json",
    "private/ClipFlow/stocktake-local-authority/checkpoint.json",
    "视频重制_领导汇报版/render.py", "视频重制_领导汇报版/clip.mp4", "outputs/report.xlsx",
    "灯塔宣传片旁白稿-领导汇报版V2.md", "frame.JPG", "clip.mp4",
    "bin/lan_bitable_template_portal/frontend/.playwright-cli/preview.png",
    "bin/lan_bitable_template_portal/frontend/.tmp-v2-check.config.ts",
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

    def test_connector_full_patch_and_client_data_boundary(self):
        from bin.lan_bitable_template_portal import dingtalk_runtime as dws
        from upload_event_module.services import patch_mirror
        from upload_event_module.services.remote_patch_updater import RemotePatchUpdater
        from upload_event_module.ui.main_window_patch import PatchUpdateMixin

        # Use the real pinned archive if prepared. Clean checkout tests stay offline.
        asset = ROOT / dws.ARCHIVE
        if not asset.exists():
            asset = self.base / 'standin.zip'
            asset.write_bytes(b'isolated-distribution')
            self.enterContext(patch.object(dws, 'ZIP_SHA', pack._hash_file(asset)))
        portal = Path('bin/lan_bitable_template_portal')
        shutil.copyfile(ROOT / portal / 'dingtalk_connector.py', self.project / portal / 'dingtalk_connector.py')
        source = self.project / dws.ARCHIVE
        source.parent.mkdir(exist_ok=True)
        shutil.copyfile(asset, source)
        pack._prepare_dws()
        private = ('.dws/config.json', 'bin/.dws/session', 'bin/dws-runtime-cache/hash/dws.exe',
                   'bin/data/state.sqlite3', 'bin/data/dingtalk_inbox.sqlite3')
        full = self.base / 'installed'
        for name in private:
            path = self.project / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b'not for distribution')
        pack.copy_project(full)
        self.assertTrue(dws.checked(full / dws.ARCHIVE, dws.ZIP_SHA))
        for name in private:
            path = full / name
            self.assertFalse(path.exists())
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b'existing user data')
        pack.build_patch(full, self.project, 'dws')
        update = pack.BUILD_DIR / 'dws_patch_only'
        archive = pack._zip_patch_dir(update, recompress=False)
        _, manifest = pack._write_latest_patch_manifest(update, archive)
        class Mirror:
            parts = {}
            def __init__(self, **kwargs): pass
            def close(self): pass
            def publish(self, spec, folder, journal, **kwargs):
                for part in spec['parts']:
                    self.parts[part['index']] = (folder / part['name']).read_bytes()
                    part.update(record_id='rec' + str(part['index']), file_token='fixture' + str(part['index']))
                return spec
            def download_part(self, part, target):
                target.write_bytes(self.parts[part['index']])
        manifest['feishu_patch'] = patch_mirror.publish_patch(
            archive, manifest, self.base / 'journal.json', mirror_factory=Mirror)
        remote = RemotePatchUpdater(full, full / 'bin/data', '')
        real_download = patch_mirror.download_patch
        with patch.object(patch_mirror, 'download_patch',
                          lambda m, dst: real_download(m, dst, mirror_factory=Mirror)):
            stage = remote.prepare_remote_patch(manifest)
        updater = PatchUpdateMixin()
        self.assertTrue(dws.checked(stage / dws.ARCHIVE, dws.ZIP_SHA))
        (full / dws.ARCHIVE).write_bytes(b'old version')
        for name in private:
            self.assertFalse((stage / name).exists())
            self.assertTrue(updater._is_runtime_data_patch_path(Path(name)))
        for src in updater._collect_patch_files(stage):
            self.assertTrue(updater._copy_with_retry(src, full / src.relative_to(stage)))
        self.assertTrue(dws.checked(full / dws.ARCHIVE, dws.ZIP_SHA))
        for name in private:
            self.assertEqual((full / name).read_bytes(), b'existing user data')

    def test_portable_patch_reuses_only_a_published_matching_runtime(self):
        pack.build_patch(self.base / "full", None, "baseline")
        full = pack.BUILD_DIR / "baseline_patch_only"
        full_zip = pack._zip_patch_dir(full, recompress=False)
        manifest_path, manifest = pack._write_latest_patch_manifest(full, full_zip)
        self.assertIsNone(pack._published_stocktake_archive_source())
        manifest["feishu_patch"] = {"fixture": True}
        manifest_path.write_text(json.dumps(manifest), encoding="utf8")
        source = pack._published_stocktake_archive_source()
        self.assertEqual(source["target_version"], "baseline")
        self.assertGreater(source["zip_size"], 30_000_000)
        pack.build_patch(full, self.project, "compact", stocktake_archive_source=source)
        compact = pack.BUILD_DIR / "compact_patch_only"
        archive = ENGINE / "engine-runtime-win64.zip"
        self.assertFalse((compact / archive).exists())
        self.assertNotIn(archive.as_posix(), (compact / "patch_manifest.txt").read_text(encoding="utf8").replace("\\", "/"))
        meta = pack._read_build_meta(compact / "bin/patch_meta.json")
        self.assertNotIn(archive.as_posix(), meta["file_sha256"])
        self.assertEqual(pack._read_build_meta(compact / ENGINE / "runtime-bundle-proof.json")["archive_source"], source)
        compact_zip = pack._zip_patch_dir(compact)
        self.assertGreater(source["zip_size"] - compact_zip.stat().st_size, 30_000_000)
        manifest_path, manifest = pack._write_latest_patch_manifest(compact, compact_zip)
        manifest["feishu_patch"] = {"fixture": True}
        manifest_path.write_text(json.dumps(manifest), encoding="utf8")
        self.assertEqual(pack._published_stocktake_archive_source(), source)
        new_runtime = self.project / archive
        with zipfile.ZipFile(new_runtime, "a") as runtime:
            runtime.writestr("isolated-change", "new runtime")
        proof_path = self.project / ENGINE / "runtime-bundle-proof.json"
        proof = pack._read_build_meta(proof_path)
        proof_path.write_text(json.dumps({**proof, "bytes": new_runtime.stat().st_size,
                                          "sha256": pack._hash_file(new_runtime)}), encoding="utf8")
        self.assertIsNone(pack._published_stocktake_archive_source())

    def test_compact_runtime_reuses_cache_and_recovers_verified_missing_archive(self):
        from inventory_stocktake_engine.unpack_runtime import unpack_released_runtime

        package = self.base / "installed"
        package.mkdir()
        original = self.base / "runtime.zip"
        with zipfile.ZipFile(original, "w") as runtime:
            runtime.writestr("node.exe", b"isolated runtime")
            runtime.writestr("runtime-proof.json", '{"compiledFiles":{}}')
        older = self.base / "older.zip"
        with zipfile.ZipFile(older, "w") as patch_zip:
            patch_zip.write(original, "previous_patch_only/bin/inventory_stocktake_engine/engine-runtime-win64.zip")
        proof = {"sha256": pack._hash_file(original), "bytes": original.stat().st_size,
                 "archive_source": {"target_version": "previous"}}
        with patch("upload_event_module.services.patch_mirror.download_patch", return_value=older) as download:
            runtime = unpack_released_runtime(package, self.base / "cache", proof)
            self.assertEqual((runtime / "node.exe").read_bytes(), b"isolated runtime")
            self.assertEqual(unpack_released_runtime(package, self.base / "cache", proof), runtime)
            download.assert_called_once()
            shutil.copyfile(original, package / "engine-runtime-win64.zip")
            unpack_released_runtime(package, self.base / "cache-installed", proof)
            download.assert_called_once()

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
