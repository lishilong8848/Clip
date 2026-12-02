"""Notice undo checkpoint time from isolated SQLite through both workspace displays."""
from contextlib import closing
from datetime import datetime
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from lan_bitable_template_portal.notice_undo_time import BEIJING, undo_time_text
from lan_bitable_template_portal.portal_service import PortalError
from lan_bitable_template_portal.workbench_lite import render_workbench_lite

NOW = datetime(2026, 12, 2, 0, 0, 1, tzinfo=BEIJING).timestamp()
WINDOW = 72 * 3600
API = '/api/notice-undo/available'


class UndoTimeTests(unittest.TestCase):
    def setUp(self):
        from bin.test_portal_access_boundaries import PortalAccessBoundaries
        self.host = PortalAccessBoundaries()
        self.addCleanup(self.host.doCleanups)
        self.host.setUp()
        self.host.login()
        self.service = self.host.runtime.service
        self.store = self.service._state_store
        self.clock = Mock(wraps=time)
        self.clock.time.return_value = NOW
        for module in ('state_store', 'portal_service'):
            self.enterContext(patch('lan_bitable_template_portal.' + module + '.time', self.clock))

    def add(self, key, created, expires=None, *, historical=False):
        row = {'undo_id': key, 'identity_key': 'maintenance:'+key, 'title':key,
               'work_type':'maintenance', 'notice_type':'维保通告', 'action_type':'update',
               'scope':'D', 'building':'D楼', 'building_codes':['D'], 'created_at':created,
               'context': {'start_time':'2026-10-01 12:34', 'end_time':'2026-12-31 23:00'}}
        if expires is not None:
            row['expires_at'] = expires
        self.assertEqual(self.store.create_notice_undo_action(row), key)
        if historical:
            # Bypass the current writer to represent the original stored units/text.
            with closing(self.store._connect()) as db:
                db.execute('UPDATE notice_undo_actions SET created_at=?,expires_at=? WHERE undo_id=?',
                           (created, expires, key))
                db.commit()

    def recent(self):
        response = self.host.client.get(API, params={'scope':'D','work_type':'maintenance','since_seconds':WINDOW})
        self.assertEqual(response.status_code, 200, response.text[:300])
        return response.json()['data']['items']

    def test_operation_clock_and_old_records(self):
        from upload_event_module.ui.main_window_workflow import MainWindowWorkflowMixin
        text = '2026-12-01 23:59:59'
        for value in [NOW-1.001, (NOW-1.001)*1000, str(int(NOW*1000)-1001),
                      '2026-12-01 23:59:59.999', '2026-12-01T15:59:59.999Z']:
            with self.subTest(value=value):
                self.assertEqual(undo_time_text(value), text)
                self.assertIn(text, MainWindowWorkflowMixin._format_undo_deleted_item({'created_at':value}))
        for value in [None, False, '', 0, -1, 'bad', '2026-13-15 01:00', float('inf'), float('nan')]:
            self.assertEqual(undo_time_text(value), '')
        self.add('old-ms', (NOW-1.001)*1000, (NOW+24)*1000, historical=True)
        self.add('old-text', '2026-12-01T16:00:00Z', '2026-12-08 00:00:00', historical=True)
        self.add('seven-day-default', NOW)
        items = self.recent()
        self.assertEqual([i['undo_id'] for i in items], ['seven-day-default','old-text','old-ms'])
        self.assertEqual(items[0]['undo_expires_at'], NOW+7*86400)
        self.assertEqual(items[1]['undo_created_at_text'], '2026-12-02 00:00:00')
        self.assertEqual(items[2]['undo_created_at_text'], text)
        self.assertAlmostEqual(items[2]['undo_created_at'], NOW-1.001)

    def test_rolling_window_and_stored_expiration_boundaries(self):
        self.add('inclusive', NOW-WINDOW, NOW+1)
        self.add('too-old', int((NOW-WINDOW)*1000)-1, (NOW+7)*1000, historical=True)
        self.add('future', NOW+.001, NOW+1)
        self.add('expired', NOW-8, NOW*1000, historical=True)
        self.add('last-ms', NOW-8, NOW*1000+1, historical=True)
        self.assertEqual({r['undo_id'] for r in self.recent()}, {'inclusive','last-ms'})
        self.assertIn('too-old', {r['undo_id'] for r in self.store.list_notice_undo_actions()})
        with self.assertRaisesRegex(PortalError, '过期'):
            self.service.create_notice_undo_job('expired')
        self.clock.time.return_value += .001
        self.assertEqual([r['undo_id'] for r in self.recent()], ['future'])
        with self.assertRaisesRegex(PortalError, '过期'):
            self.service.create_notice_undo_job('last-ms')

    def test_checkpoint_clock_and_seven_day_job_admission_without_dispatch(self):
        from bin.test_notice_undo import NoticeUndoTests
        with tempfile.TemporaryDirectory() as folder:
            service = NoticeUndoTests()._service(folder)
            try:
                undo_id = service.create_notice_undo_checkpoint('update', {
                    'scope':'D', 'work_type':'maintenance', 'notice_type':'维保通告', 'building_codes':['D'],
                    'active_item_id':'fixture-active', 'target_record_id':'fixture-target', 'title':'隔离时间验证',
                    'start_time':'2026-10-01 12:00', 'end_time':'2026-12-31 18:00'}, scope='D')
                row = service.list_available_notice_undos(scope='D', since_seconds=WINDOW)[0]
                self.assertEqual(row['undo_id'], undo_id)
                self.assertEqual(row['undo_created_at'], NOW)
                self.assertEqual(row['undo_expires_at'], NOW+7*86400)
                self.clock.time.return_value = row['undo_expires_at']-.001
                self.assertEqual(service.list_available_notice_undos(scope='D', since_seconds=WINDOW), [])
                job = service.create_notice_undo_job(undo_id, scope='D')
                self.assertEqual(service.get_job(job)['phase'], 'undo_queued')
                self.clock.time.return_value = row['undo_expires_at']
                with self.assertRaisesRegex(PortalError, '过期'):
                    service.create_notice_undo_job(undo_id, scope='D')
            finally:
                service._state_store.shutdown_write_worker(timeout=2)

    @unittest.skipUnless(os.environ.get('NOTICE_UNDO_TEST_V2_DIR'), 'set NOTICE_UNDO_TEST_V2_DIR to an isolated V2 build')
    def test_two_workspaces_show_the_same_beijing_operation_time(self):
        from playwright.sync_api import sync_playwright
        assets = Path(os.environ['NOTICE_UNDO_TEST_V2_DIR']).resolve()
        self.assertTrue((assets/'index.html').is_file())
        self.add('跨零点测试', NOW*1000-1001, (NOW+86400)*1000, historical=True)
        self.add('四天前', NOW-4*86400)
        expected = '操作时间（北京时间）2026-12-01 23:59:59'
        expiry = '到期时间（北京时间）2026-12-03 00:00:01'
        queries, applies = [], []
        def intercept(route):
            req = route.request
            url = urlsplit(req.url)
            if url.hostname != 'undo.test':
                return route.abort()
            if url.path.endswith('/apply'):
                applies.append(url.path)
                return route.abort()
            if url.path == API:
                queries.append(parse_qs(url.query))
                res = self.host.client.get(API+'?'+url.query)
                return route.fulfill(status=res.status_code, json=res.json())
            if url.path == '/api/auth/status':
                return route.fulfill(json=self.host.client.get(url.path).json())
            if url.path.startswith('/assets/workspace-v2/'):
                asset = (assets/url.path.removeprefix('/assets/workspace-v2/')).resolve()
                if asset.is_relative_to(assets) and asset.is_file():
                    return route.fulfill(path=asset)
            if url.path == '/workbench-lite':
                undo_rows = self.recent() if url.query == 'preloaded' else []
                html = render_workbench_lite(payload={'records':[], 'ongoing':[], 'daily_summary':{'stats':{}}},
                    scope='D', work_type='maintenance', session={'user':{'name':'时间测试'}, 'is_admin':True},
                    notice_undos=undo_rows)
                return route.fulfill(content_type='text/html; charset=utf-8', body=html)
            return route.fulfill(json={'ok':True,'data':{'records':[],'ongoing':[],'items':[]}})
        with sync_playwright() as api:
            browser = api.chromium.launch(channel='chrome')
            with browser.new_context(timezone_id='America/Los_Angeles', service_workers='block') as context:
                context.route('**/*', intercept)
                page = context.new_page()
                page.set_default_timeout(10000)
                for query in ('preloaded', 'lazy'):
                    page.goto('http://undo.test/workbench-lite?'+query, wait_until='domcontentloaded')
                    page.locator('#lite-undo-fold summary').click()
                    row = page.locator('.undo-row').filter(has_text='跨零点测试')
                    row.wait_for()
                    self.assertIn(expected, row.inner_text())
                    row.click()
                    self.assertIn(expiry, page.locator('#lite-undo-confirm-meta').inner_text())
                page.goto('http://undo.test/assets/workspace-v2/index.html?__page=/workbench-lite&scope=D&work_type=maintenance')
                page.get_by_role('button',name='更多办理').click()
                page.get_by_text('近三天回退',exact=True).click()
                row = page.locator('.undo-list li').filter(has_text='跨零点测试')
                row.wait_for()
                self.assertIn(expected, row.inner_text())
                self.assertEqual(page.locator('.undo-list li').count(), 1)
                row.get_by_role('button').click()
                page.locator('.n-dialog').get_by_text(expiry, exact=False).wait_for()
            browser.close()
        self.assertEqual([q.get('since_seconds') for q in queries], [[str(WINDOW)], [str(WINDOW)]])
        self.assertEqual(applies, [])
