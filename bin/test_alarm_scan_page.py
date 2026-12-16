"""Offline browser checks for the scan page. All requests are intercepted."""
from base64 import urlsafe_b64encode
import json
from pathlib import Path
import unittest
from urllib.parse import parse_qs, urlencode, urlsplit

from playwright.sync_api import expect, sync_playwright


PAGE = Path(__file__).with_name('alarm_scan') / 'scan.html'
ORIGIN = 'https://scan.invalid'
NOTICE = '【事件通告】\n离线测试 🔋'
IDENTITY = {'id': '9007199254740993', 'table': 'event_2025_12', 'time': 1767225540.25, 'point': '园区/B/机房/UPS'}


def b64(text):
    return urlsafe_b64encode(text.encode()).decode().rstrip('=')


class AlarmScanPageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        driver = sync_playwright().start()
        cls.addClassCleanup(driver.stop)
        cls.browser = driver.chromium.launch()
        cls.addClassCleanup(cls.browser.close)

    def setUp(self):
        self.context = self.browser.new_context(service_workers='block', viewport={'width': 375, 'height': 740})
        self.addCleanup(self.context.close)
        self.context.route('**/*', self.respond)
        self.page = self.context.new_page()
        self.page.clock.install()
        self.errors, self.posts, self.outbound = [], [], []
        self.page.on('pageerror', lambda error: self.errors.append(str(error)))
        self.reply = None
        self.status = 200
        self.link = self.page.locator('#continue')
        self.event = self.page.locator('#event')
        self.retry = self.page.locator('#retry')

    def tearDown(self):
        self.assertEqual(self.errors, [])

    def respond(self, route):
        url = urlsplit(route.request.url)
        if url.netloc != 'scan.invalid':
            self.outbound.append(route.request.url)
            return route.fulfill(content_type='text/html', body='offline')
        if url.path == '/alarm-scan/scan':
            return route.fulfill(path=PAGE)
        if url.path == '/api/alarm-scan/events':
            self.posts.append(route.request.post_data_json)
            if self.reply is None:
                self.addCleanup(route.abort)
                return  # Hold the request through the browser's timeout.
            return route.fulfill(status=self.status, json=self.reply)
        if url.path == '/assets/usage-pages.js':
            return route.fulfill(content_type='application/javascript', body='')
        return route.abort()

    def scan(self, scope='B', legacy=False):
        fragment = 'b64:' + b64(NOTICE) if legacy else 'v2:' + b64(NOTICE) + '.' + b64(json.dumps(IDENTITY))
        query = urlencode({'l_hao': scope, 'sig': 'offline'})
        self.page.goto(f'{ORIGIN}/alarm-scan/scan?{query}#{fragment}')

    def assert_stopped(self):
        expect(self.link).to_be_hidden()
        self.assertIsNone(self.link.get_attribute('href'))
        self.page.clock.fast_forward(6000)
        self.assertEqual(self.outbound, [])
        self.assertEqual(urlsplit(self.page.url).path, '/alarm-scan/scan')

    def test_existing_is_manual_same_origin_for_allowed_buildings_only(self):
        self.reply = {'status': 'existing', 'message': '已关联 <b>测试</b>', 'event_id': 'web_test_123'}
        for scope in ('A', 'B', 'C', 'D', 'E', 'H', '110', 'F', 'ALL', 'B&scope=A'):
            with self.subTest(scope=scope):
                self.scan(scope)
                expect(self.page.locator('#status')).to_have_text(self.reply['message'])
                self.assert_stopped()
                if scope in ('F', 'ALL', 'B&scope=A'):
                    self.assertIsNone(self.event.get_attribute('href'))
                else:
                    expect(self.event).to_be_visible()
                    self.assertEqual(self.event.get_attribute('href'),
                                     f'/workbench-lite?work_type=event&scope={scope}&alarm_event_id=web_test_123')
        self.reply['event_id'] = 'web_test&scope=E'
        self.scan(legacy=True)
        expect(self.page.locator('h1')).to_have_text('告警已关联')
        self.assertIsNone(self.event.get_attribute('href'))
        self.assert_stopped()

    def test_timeout_and_error_remain_stopped_then_retry_can_return_review(self):
        self.scan()
        expect(self.page.locator('#status')).to_have_text('正在等待灯塔确认…')
        self.assert_stopped()
        self.page.clock.fast_forward(6500)
        expect(self.retry).to_be_visible()
        self.assert_stopped()
        self.status, self.reply = 503, {'error': '核对失败'}
        self.retry.click()
        expect(self.page.locator('#status')).to_have_text('核对失败')
        self.assert_stopped()
        self.status, self.reply = 200, {'status': 'review', 'message': '请人工核对', 'event_id': 'web_test'}
        self.retry.click()
        expect(self.page.locator('#status')).to_have_text('请人工核对')
        self.assertIsNone(self.event.get_attribute('href'))
        self.assert_stopped()
        self.assertEqual(self.posts, [self.posts[0]] * 3)

    def test_retry_revokes_old_link_and_cancels_pending_navigation(self):
        self.reply = {'status': 'accepted', 'archive': {'status': 'pending'}, 'feishu': {'status': 'failed'}}
        self.scan(legacy=True)
        expect(self.link).to_be_visible()
        self.reply = None
        self.retry.click()
        self.assert_stopped()

    def test_incomplete_or_unknown_version_never_falls_back_to_plain_content(self):
        for number, fragment in enumerate(('v2:' + b64(NOTICE), 'v2:' + b64(NOTICE) + '.!!!',
                                           'v3:' + b64(NOTICE))):
            self.page.goto(f'{ORIGIN}/alarm-scan/scan?case={number}#{fragment}')
            expect(self.page.locator('h1')).to_have_text('二维码无效')
            self.assert_stopped()
        self.assertEqual(self.posts, [])

    def test_accepted_old_and_new_send_only_original_notice_to_next_page(self):
        self.reply = {'status': 'accepted', 'archive': {'status': 'synced'}, 'feishu': {'status': 'sent'}}
        for legacy in (True, False):
            self.scan(legacy=legacy)
            expect(self.link).to_be_visible()
            payload = self.posts[-1]
            self.assertEqual(payload['content'], NOTICE)
            self.assertEqual(payload.get('identity'), None if legacy else IDENTITY)
            self.assertEqual(payload.get('version'), None if legacy else 2)
            self.page.clock.fast_forward(2000)
            self.page.wait_for_url('https://lishilong8848.github.io/**', timeout=3000)
            target = urlsplit(self.page.url)
            self.assertEqual(parse_qs(target.query), {'l_hao': ['B']})
            self.assertEqual(target.fragment, 'b64:' + b64(NOTICE))
        self.assertEqual(len(self.outbound), 2)
