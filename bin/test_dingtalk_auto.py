import base64
import asyncio
import sqlite3
from contextlib import closing
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from test_dingtalk_sync import Target, workbook
from lan_bitable_template_portal import dingtalk_drill as drill
from lan_bitable_template_portal import dingtalk_export as exporter
from lan_bitable_template_portal.dingtalk_auto import DrillAutomation
from lan_bitable_template_portal.dingtalk_sync import Conflict, DrillSync, TargetPermissionRequired
from lan_bitable_template_portal.state_store import LanPortalStateStore


class TestSchedule(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.store = LanPortalStateStore(Path(folder.name) / "portal.db")
        self.target = Target()
        self.auth = Mock()
        self.auth.account_profile.return_value = dict(enabled=True, role="admin", modules=["dingtalk_sync"])
        self.auth.scopes_for_open_id.return_value = ["ALL"]
        self.runtime = SimpleNamespace(state_store=self.store, auth_manager=self.auth)
        self.sync = DrillSync(self.store, lambda: self.target)
        self.auto = DrillAutomation(self.sync, self.runtime)
        self.export = self.enterContext(patch.object(exporter, "download", return_value=workbook()))

    def authorize(self):
        self.auto.authorize("first")
        self.auto.tick()
        self.assertTrue(self.auto.status()["authorized"])
        self.assertFalse(self.target.writes)

    def test_idle_status_does_not_create_or_lock_the_database(self):
        self.auto.tick()
        self.assertEqual(self.auto.status()["state"], "idle")
        self.assertFalse(self.auto.directory.exists())
        self.authorize()
        with closing(sqlite3.connect(self.auto.directory / "settings.sqlite3")) as other:
            other.execute("BEGIN IMMEDIATE")
            self.assertTrue(self.auto.status()["authorized"])

    def test_new_download_each_run_and_resume(self):
        self.auto.tick()
        self.export.assert_not_called()
        self.authorize()
        self.auto.configure("first", True, 30)
        self.auto = DrillAutomation(self.sync, self.runtime)
        self.auto.tick()
        self.assertEqual(self.auto.status()["state"], "success")
        self.assertEqual(len(self.target.writes), 1)
        self.auto.tick()
        self.assertEqual(self.export.call_count, 2)
        self.auto.run_now("first")
        with self.assertRaises(Conflict):
            self.auto.run_now("first")
        self.auto.tick()
        self.assertEqual(self.export.call_count, 3)
        self.assertEqual(len(self.target.writes), 1)
        self.assertEqual(self.auto.status()["last_counts"].get("skip"), 1)

    def test_no_fallback_to_previous_file_after_login_expires(self):
        self.authorize()
        self.auto.configure("first", True, 30)
        self.export.side_effect = exporter.AuthorizationNeeded("请重新授权")
        self.auto.tick()
        self.auto.tick()
        self.assertFalse(self.auto.status()["enabled"])
        self.assertEqual(self.auto.status()["state"], "needs_auth")
        self.assertEqual(self.export.call_count, 2)
        self.assertFalse(self.target.writes)

    def test_permission_revoked_during_download(self):
        self.authorize()
        self.auto.configure("first", True, 30)
        def revoke(*args, **kwargs):
            self.auth.account_profile.return_value["enabled"] = False
            return workbook()
        self.export.side_effect = revoke
        self.auto.tick()
        self.assertFalse(self.auto.status()["enabled"])
        self.assertFalse(self.target.writes)

    def test_explicit_feishu_permission_failure_pauses_schedule_and_keeps_dingtalk_login(self):
        self.authorize()
        self.auto.configure("first", True, 15)
        with patch.object(self.target, "all", side_effect=TargetPermissionRequired("请为灯塔应用授予目标表权限")):
            self.auto.tick()
        self.auto.tick()
        status = self.auto.status("first")
        self.assertEqual((status["state"], status["enabled"], status["next_run"]), ("needs_target_auth", False, 0))
        self.assertTrue(status["authorized"])
        self.assertTrue(status["owned_by_viewer"])
        self.assertFalse(self.auto.status("other")["owned_by_viewer"])
        self.assertNotIn("owner", status)
        self.assertEqual(self.export.call_count, 2)

    def test_login_owner_and_process_lock(self):
        self.authorize()
        self.auto.configure("first", True, 30)
        with self.assertRaises(Conflict):
            self.auto.authorize("other")
        calls = []
        def concurrent(profile, **kwargs):
            calls.append(profile)
            DrillAutomation(self.sync, self.runtime).tick()
            return workbook()
        self.export.side_effect = concurrent
        self.auto.tick()
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(self.target.writes), 1)


class TestBrowserExport(unittest.IsolatedAsyncioTestCase):
    async def test_stalled_download_times_out(self):
        from unittest.mock import AsyncMock
        async def never_finishes():
            await asyncio.Event().wait()
        file = SimpleNamespace(suggested_filename="整表.xlsx", path=never_finishes)
        page = SimpleNamespace(url=drill.SOURCE, goto=AsyncMock(), on=lambda event, listener: listener(file))
        with patch.object(exporter, "DOWNLOAD_TIMEOUT", 0.02), self.assertRaisesRegex(ValueError, "传输超时"):
            await exporter.export_workbook(page)

    async def test_whole_sheet_and_attachment_dialog(self):
        from playwright.async_api import async_playwright
        content = workbook()
        encoded = base64.b64encode(content).decode()
        html = """<button aria-label="更多" onclick="sub.hidden=false">···</button>
        <button id="sub" hidden onmouseenter="current.hidden=excel.hidden=false" onclick="excel.hidden=false">下载为</button>
        <button id="current" hidden onclick="window.wrongSheet=true">Excel (.xlsx，当前工作表)</button>
        <button id="excel" hidden onclick="this.hidden=true;modal.hidden=false">Excel (.xlsx，表格整体)</button>
        <section id="modal" hidden><label><input id="att" type="checkbox" checked>包含所选范围中的附件</label>
        <button onclick="if(!att.checked){link.click()}">导出</button></section>
        <a id="link" download="演练问题.xlsx" href="data:application/octet-stream;base64,DATA"></a>"""
        async with async_playwright() as driver:
            browser = await driver.chromium.launch(channel="msedge")
            try:
                page = await browser.new_page(accept_downloads=True)
                async def fixture(route):
                    if exporter.is_source(route.request.url):
                        await route.fulfill(content_type="text/html; charset=utf-8", body=html.replace("DATA", encoded))
                    else:
                        await route.abort()
                await page.route("**/*", fixture)
                self.assertEqual(await exporter.export_workbook(page), content)
                self.assertFalse(await page.evaluate("Boolean(window.wrongSheet)"))
            finally:
                await browser.close()


if __name__ == "__main__":
    unittest.main()
