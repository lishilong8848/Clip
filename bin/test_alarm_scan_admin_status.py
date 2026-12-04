"""Exercise the private scan status with a temporary config and SQLite history."""

from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import httpx
from fastapi import FastAPI

sys.path.insert(0, str(Path(__file__).resolve().parent))
from alarm_scan import configuration
from alarm_scan.routes import alarm_scan_status, install_alarm_scan_routes


class AlarmScanAdminStatusTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        folder = TemporaryDirectory(prefix='alarm scan %20_')
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.config_path = self.folder / 'config.json'
        self.receipt_path = self.folder / 'delivered.sqlite3'
        self.signing_key = 'mock-status-signing-key-1234567890'
        self.qt_secret = 'mock-qt-secret-not-for-status'
        self.qt_app = 'cli_mock_status_app'
        self.chat_id = 'oc_mock_status_chat'
        self.enterContext(patch.object(httpx.AsyncHTTPTransport, 'handle_async_request',
                                      side_effect=AssertionError('Status must never make real HTTP requests')))
        self.enterContext(patch.object(configuration, 'data_dir', return_value=self.folder))
        self.qt_probe = self.enterContext(patch.object(configuration, 'qt_credentials',
                                                      return_value=(self.qt_app, self.qt_secret)))

    def new_app(self):
        def unexpected_http(_request):
            raise AssertionError('Status must not contact a messaging service')

        app = FastAPI()
        install_alarm_scan_routes(app, self.config_path, httpx.MockTransport(unexpected_http))
        return app

    def write_config(self, enabled):
        self.config_path.write_text(json.dumps({
            'enabled': enabled, 'FEISHU_CHAT_ID': self.chat_id,
            'SCAN_RELAY_SIGNING_KEY': self.signing_key,
        }), encoding='utf-8')

    async def test_missing_and_disabled_config_never_create_receipt_database(self):
        for enabled, reason in ((None, 'config_missing'), (False, 'config_disabled')):
            with self.subTest(reason=reason):
                if enabled is not None:
                    self.write_config(enabled)
                app = self.new_app()
                async with app.router.lifespan_context(app):
                    status = await alarm_scan_status(app)
                    self.assertIs(status['ready'], False)
                    self.assertEqual(status['reason_code'], reason)
                    self.assertIs(status['signing_key_configured'], enabled is False)
                    self.assertEqual(status['records_status'], 'missing')
                    self.assertIsNone(status['sent_total'])
                    self.assertIsNone(status['pending_total'])
                    self.assertEqual(status['recent_sent'], [])
                    self.assertEqual(status['recent_pending'], [])
                    self.assertFalse(self.receipt_path.exists())
                self.assertFalse(self.receipt_path.exists())

    async def test_invalid_configuration_has_specific_reason_and_preserves_history(self):
        self.receipt_path.write_bytes(b'offline malformed receipt store')
        cases = (
            ('not json', 'config_read_failed', None),
            (json.dumps({'enabled': True, 'FEISHU_CHAT_ID': 'invalid',
                         'SCAN_RELAY_SIGNING_KEY': self.signing_key}), 'config_invalid_chat', True),
            (json.dumps({'enabled': True, 'FEISHU_CHAT_ID': self.chat_id}), 'config_invalid_key', False),
        )
        for content, reason, key_configured in cases:
            with self.subTest(reason=reason):
                self.config_path.write_text(content, encoding='utf-8')
                before = self.files_snapshot()
                app = self.new_app()
                async with app.router.lifespan_context(app):
                    status = await alarm_scan_status(app)
                    self.assertEqual(status['reason_code'], reason)
                    self.assertIs(status['signing_key_configured'], key_configured)
                    self.assertEqual(status['records_status'], 'unavailable')
                    self.assertIsNone(status['sent_total'])
                self.assertEqual(self.files_snapshot(), before)
        self.qt_probe.assert_not_called()

    def seed_receipts(self):
        self.write_config(True)
        with closing(sqlite3.connect(self.receipt_path)) as db, db:
            db.execute('CREATE TABLE delivered (event_key TEXT PRIMARY KEY, sent_at REAL NOT NULL)')
            db.execute('CREATE TABLE pending_delivery (event_key TEXT PRIMARY KEY, created_at REAL NOT NULL)')
            db.executemany('INSERT INTO delivered VALUES (?, ?)',
                           [(f'mock-sent-hash-{i}', 100.5 + i) for i in range(12)])
            db.executemany('INSERT INTO pending_delivery VALUES (?, ?)',
                           [('mock-pending-hash-a', 201.25), ('mock-pending-hash-b', 204.75)])

    def files_snapshot(self):
        return {file.name: (file.stat().st_mtime_ns, hashlib.sha256(file.read_bytes()).hexdigest())
                for file in self.folder.iterdir()}

    async def test_ready_and_unavailable_qt_keep_history_read_only_and_sanitized(self):
        self.seed_receipts()
        app = self.new_app()
        async with app.router.lifespan_context(app):
            before = self.files_snapshot()
            ready = await alarm_scan_status(app)
            self.assertIs(ready['ready'], True)
            self.assertIs(ready['signing_key_configured'], True)
            self.assertIs(ready['feishu_configured'], True)
            self.assertEqual(ready['reason_code'], 'ready')
            self.assertFalse(ready['dingtalk_managed'])
            self.qt_probe.return_value = ('', '')
            missing_qt = await alarm_scan_status(app)
            self.assertEqual(missing_qt['reason_code'], 'qt_credentials_missing')
            diagnostic_secret = 'mock-config-read-exception-with-private-details'
            self.qt_probe.side_effect = RuntimeError(diagnostic_secret)
            unreadable_qt = await alarm_scan_status(app)
            self.assertEqual(unreadable_qt['reason_code'], 'qt_credentials_read_failed')
            migration = RuntimeError(diagnostic_secret)
            migration.code = 'migration_pending'
            self.qt_probe.side_effect = migration
            pending_migration = await alarm_scan_status(app)
            self.assertEqual(pending_migration['reason_code'], 'qt_migration_pending')
            for unavailable in (missing_qt, unreadable_qt, pending_migration):
                self.assertIs(unavailable['ready'], False)
                self.assertIs(unavailable['signing_key_configured'], True)
                self.assertIs(unavailable['feishu_configured'], False)
            for status in (ready, missing_qt, unreadable_qt, pending_migration):
                self.assertEqual(set(status), {
                    'ready', 'reason_code', 'reason', 'signing_key_configured', 'feishu_configured',
                    'feishu_send_enabled',
                    'records_status', 'sent_total', 'pending_total', 'recent_sent', 'recent_pending',
                    'dingtalk_managed',
                })
                self.assertEqual(status['records_status'], 'available')
                self.assertEqual(status['sent_total'], 12)
                self.assertEqual(status['pending_total'], 2)
                self.assertEqual(status['recent_sent'], [100.5 + i for i in range(11, 1, -1)])
                self.assertEqual(status['recent_pending'], [204.75, 201.25])
                encoded = json.dumps(status, ensure_ascii=False)
                for sensitive in (self.signing_key, self.qt_app, self.qt_secret, self.chat_id,
                                  'mock-sent-hash', 'mock-pending-hash', diagnostic_secret,
                                  self.receipt_path.name, str(self.config_path)):
                    self.assertNotIn(sensitive, encoded)
            self.assertEqual(self.files_snapshot(), before)


if __name__ == '__main__':
    unittest.main()
