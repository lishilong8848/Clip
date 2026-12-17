"""Legacy start drawer in Chromium. All page traffic is intercepted before the network."""
import datetime as dt
import sys
import unittest
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import expect, sync_playwright

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lan_bitable_template_portal.workbench_lite import render_workbench_lite


class LegacyNoticeStartTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        driver = sync_playwright().start()
        cls.addClassCleanup(driver.stop)
        cls.browser = driver.chromium.launch()
        cls.addClassCleanup(cls.browser.close)

    def setUp(self):
        self.context = self.browser.new_context(timezone_id="America/Los_Angeles", service_workers="block")
        self.addCleanup(self.context.close)
        self.page = self.context.new_page()
        self.page.set_default_timeout(4500)
        self.page.clock.set_fixed_time(dt.datetime(2026, 11, 30, 16, 5, tzinfo=dt.timezone.utc))
        self.errors, self.requests = [], []
        self.page.on("pageerror", lambda error: self.errors.append(str(error)))
        self.context.route("**/*", self.respond)
        self.seals = {"day": "2026-12-01", "month": "2026-12", "seal_status": "ready", "seal_windows": []}
        self.seal_code = 200
        self.rows = [{"source_record_id": "recPlan", "title": "隔离计划", "building": "C楼", "progress": "未开始"}]
        self.required = False
        self.draft = {"exists": False}
        self.form = self.page.locator("#lite-notice-form")
        self.title = self.form.locator('[name="title"]')
        self.seal_dialog = self.page.get_by_role("alertdialog", name="封网发送确认")
        self.choice = self.form.locator('[data-manual-binding-mode="unbound"]')

    def tearDown(self):
        self.assertEqual(self.errors, [])
        self.assertFalse([url for _, url in self.requests if "view=roster" in url])
        self.assertFalse([(method, url) for method, url in self.requests if method != "GET"])

    def respond(self, route):
        request = route.request
        url = urlsplit(request.url)
        self.requests.append((request.method, request.url))
        if url.hostname != "lite.test" or request.method != "GET":
            return route.abort()
        if url.path == "/workbench-lite":
            return route.fulfill(content_type="text/html; charset=utf-8", body=self.html)
        if url.path.startswith("/assets/"):
            return route.fulfill(content_type="text/css" if url.path.endswith(".css") else "text/javascript", body="")
        data = {}
        if url.path == "/api/personal-calendar":
            return route.fulfill(status=self.seal_code, json={"ok": self.seal_code == 200, "data": self.seals})
        if url.path == "/api/workbench/source-options":
            data = {"items": self.rows, "required": self.required, "reason": "核对本期计划"}
        if url.path == "/api/workbench/draft":
            data = self.draft
        if url.path == "/api/workbench/dingtalk-options":
            data = {"robots": [], "selected_robot_ids": []}
        return route.fulfill(json={"ok": True, "data": data})

    def open(self, *, scope="C", payload=None, manual=True, work_type="change", **options):
        self.html = render_workbench_lite(payload=payload or {}, session={"role": "building"},
            scope=scope, work_type=work_type, manual=manual, month="11月", **options)
        self.page.goto("http://lite.test/workbench-lite?scope=" + scope)

    def queries(self, path):
        return [parse_qs(urlsplit(url).query) for _, url in self.requests if urlsplit(url).path == path]

    def check_seal(self):
        self.page.evaluate("""() => {
            window.sealResult = null;
            confirmNoticeSeal(document.querySelector('#lite-notice-form')).then(result => { window.sealResult = result; });
        }""")

    def test_send_checks_active_and_matching_seals_only(self):
        self.page.set_viewport_size({"width": 390, "height": 844})
        def window(title, start, end, scopes):
            return dict(title=title, start=start + "+08:00", end=end + "+08:00", scopes=scopes)
        self.seals["seal_windows"] = [
            window("跨月窗口", "2026-11-30T19:00", "2026-12-01T00:30", ["C"]),
            window("全园区强管控", "2026-12-01T00:00", "2026-12-02T01:00", []),
            window("其他楼栋", "2026-12-01T00:00", "2026-12-02T00:00", ["D"]),
            window("午夜已结束", "2026-11-30T00:00", "2026-12-01T00:00", ["C"]),
            window("明日窗口", "2026-12-02T00:00", "2026-12-03T00:00", ["C"]),
        ]
        self.open(manual=False)
        expect(self.page.locator("#lite-home-seals,#lite-editor-seals")).to_have_count(0)
        self.open()
        self.choice.click()
        self.title.fill("EA118_C01机房C楼保留原通告填写")
        self.assertEqual(self.queries("/api/personal-calendar"), [])
        for button, approved in (("取消发送", False), ("确认发送", True)):
            self.check_seal()
            expect(self.seal_dialog.locator("li")).to_have_count(2)
            expect(self.seal_dialog).to_contain_text("2026-11-30 19:00")
            expect(self.seal_dialog).to_contain_text("全园区强管控")
            self.seal_dialog.get_by_role("button", name=button).click()
            self.page.wait_for_function("window.sealResult === " + str(approved).lower())
            expect(self.title).to_have_value("EA118_C01机房C楼保留原通告填写")
        self.assertEqual(self.queries("/api/personal-calendar")[-1]["scope"], ["C"])

    def test_confirm_then_bind_preserves_id_until_plan_is_no_longer_eligible(self):
        self.seals["seal_windows"] = [dict(title="隔离窗口", start="2026-12-01T09:00:00+08:00",
                                            end="2026-12-01T12:00:00+08:00", scopes=["C"])]
        self.open()
        expect(self.choice).to_be_visible()
        expect(self.title).to_be_hidden()
        self.form.get_by_role("button", name="绑定已有计划通告（推荐）").click()
        self.page.locator("#lite-manual-source-list button").click()
        self.page.locator("#lite-manual-source-confirm").click()
        expect(self.title).to_be_visible()
        with self.page.expect_response(lambda r: "manual_plan_options=1" in r.url and "title=" in r.url and "q=recPlan" in r.url
                                       and bool(parse_qs(urlsplit(r.url).query).get("title"))):
            self.title.fill("隔离开始")
        expect(self.form.locator('[name="source_record_id"]')).to_have_value("recPlan")
        self.rows = []
        self.title.fill("条件已变化")
        expect(self.form.locator('[name="source_record_id"]')).to_have_value("")
        expect(self.form.locator('[name="submit_action"]')).to_be_disabled()

    def test_independent_still_requires_binding_if_current_match_demands_it(self):
        self.open(scope="ALL")
        expect(self.title).to_be_hidden()
        self.form.locator('label:has([name="building_codes"][value="C"])').click()
        self.choice.click()
        expect(self.title).to_be_visible()
        expect(self.form.locator('[name="manual_binding_choice"]')).to_have_value("unbound")
        self.required = True
        self.title.fill("已有本期计划")
        expect(self.choice).to_be_disabled()
        expect(self.form.locator('[name="manual_binding_choice"]')).to_have_value("")
        self.assertEqual(self.queries("/api/personal-calendar"), [])

    def test_unknown_status_prompts_and_no_active_seal_goes_through(self):
        self.open()
        for status, code in (("stale", 200), ("failed", 200), ("ready", 403)):
            self.seals["seal_status"] = status
            self.seal_code = code
            self.check_seal()
            expect(self.seal_dialog).to_contain_text("封网信息暂未核实")
            self.seal_dialog.get_by_role("button", name="取消发送").click()
            self.page.wait_for_function("window.sealResult === false")
        self.seals["seal_status"] = "ready"
        self.seal_code = 200
        self.check_seal()
        self.page.wait_for_function("window.sealResult === true")
        expect(self.seal_dialog).to_have_count(0)

    def test_stale_scope_read_cannot_authorize_new_building(self):
        self.page.add_init_script("""const original = window.fetch;
          window.fetch = async (...args) => {
            const response = await original(...args);
            if (String(args[0]).includes('personal-calendar?scope=C&'))
              await new Promise(resolve => window.releaseC = resolve);
            return response;
          };""")
        self.open()
        self.check_seal()
        self.page.wait_for_function("typeof releaseC === 'function'")
        self.form.locator('[name="building_codes"][value="D"]').evaluate("input => { input.checked = true; }")
        self.page.evaluate("releaseC()")
        self.page.wait_for_function("window.sealResult === false")
        expect(self.seal_dialog).to_have_count(0)

    def test_selected_plan_row_keeps_its_source_after_the_seal_check(self):
        source = {"record_id": "recPlan", "work_type": "change", "display_fields": {
            "变更简述": "C楼隔离变更", "变更楼栋": "C楼", "变更进度": "未开始"}}
        self.open(manual=False, payload={"records": [source]})
        self.page.locator(".notice-row").click()
        expect(self.title).to_be_visible()
        expect(self.form.locator('[name="source_record_id"]')).to_have_value("recPlan")
        expect(self.choice).to_be_hidden()
        self.assertEqual(self.queries("/api/personal-calendar"), [])

    def test_maintenance_ali_panel_updates_only_for_water_cycle_in_content(self):
        ongoing = {
            "work_type": "maintenance", "target_record_id": "recWater", "record_id": "recWater",
            "active_item_id": "active-water", "building_codes": ["C"], "status": "更新",
            "title": "EA118_C01机房C楼水质维护（非计划性）", "content": "现场检查",
            "reason": "水质循环", "ali_confirmation_required": True,
        }
        self.open(payload={"ongoing": [ongoing]}, manual=False, work_type="maintenance",
                  active_item_id=ongoing["active_item_id"])
        panel = self.form.locator("[data-ali-confirmation-panel]")
        content = self.form.locator('[name="content"]')
        expect(panel).to_have_attribute("data-required", "0")
        expect(panel).to_be_hidden()
        content.fill("检查水质循环运行情况")
        expect(panel).to_be_visible()
        content.fill("现场检查")
        expect(panel).to_be_hidden()

    def test_existing_task_restores_draft_and_original_update_end_actions(self):
        self.draft = {"exists": True, "draft": {"fields": {"title": "EA118_C01机房C楼恢复的修改"}, "client_revision": 2, "version": 1}}
        self.seals["seal_windows"] = [dict(title="既有任务窗口", start="2026-12-01T00:00:00+08:00",
                                            end="2026-12-02T00:00:00+08:00", scopes=[])]
        ongoing = {"work_type": "change", "target_record_id": "recExisting", "record_id": "recExisting",
                   "active_item_id": "active-existing", "building_codes": ["C"], "title": "既有任务", "status": "更新"}
        self.open(payload={"ongoing": [ongoing]}, manual=False, active_item_id=ongoing["active_item_id"])
        expect(self.title).to_have_value("EA118_C01机房C楼恢复的修改")
        expect(self.form.get_by_role("button", name="发送更新")).to_be_visible()
        expect(self.form.get_by_role("button", name="发送结束")).to_be_visible()
        expect(self.choice).to_be_hidden()
        self.assertEqual(self.queries("/api/personal-calendar"), [])
