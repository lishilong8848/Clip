"""Isolated per-person recall and stale-worker checks."""
import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from bin import test_learning_sharing as fixtures
from lan_bitable_template_portal.feishu_delivery import FeishuDeliveryError
from lan_bitable_template_portal.learning import LearningError
from lan_bitable_template_portal.learning_sharing_routes import SharingRuntime


class RecallTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.SharingTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.publish()
        self.bid, self.core, self.learning = fixture.bid, fixture.core, fixture.learning
        self.party, self.other, _ = self.core.attempts(self.bid)
        self.version = self.core.batch(self.bid)['version']
        self.runtime = SharingRuntime(SimpleNamespace(), lambda: self.learning)
        self.runtime.core = self.core
        self.runtime.bot = lambda: object()
        self.paper = 'paper:' + self.party['id']
        self.reminder = 'reminder:test:' + self.party['id']
        with self.learning.transaction() as conn:
            j = self.learning._get('sharing_delivery', self.paper, conn)
            j.update(status='sent', message_id='om_Paper')
            self.learning._put('sharing_delivery', self.paper, j, conn)
            self.core.enqueue(conn, 'reminder', self.reminder, batch_id=self.bid,
                              attempt_id=self.party['id'])

    def run_recall(self, admin=fixtures.ADMIN):
        return asyncio.run(self.runtime.recall_participant(self.bid, self.party['open_id'], self.version, admin))

    def test_recall_does_not_delete_records_or_touch_other_person_and_stale_send(self):
        job = self.learning._get('sharing_delivery', self.reminder)
        with patch('lan_bitable_template_portal.feishu_recall.recall_delivery', new_callable=AsyncMock) as cb:
            result = self.run_recall()
        self.assertEqual((result['recalled'], result['failed'], result['skipped']), (1, 0, 1))
        self.assertEqual(cb.call_args.args[1]['message_id'], 'om_Paper')
        self.assertEqual(self.learning._get('sharing_delivery', self.paper)['status'], 'recalled')
        self.assertTrue(self.learning._get('sharing_attempt', self.party['id'])['notifications_recalled'])
        self.assertEqual(self.learning._get('sharing_delivery', 'paper:' + self.other['id'])['status'], 'pending')
        with patch.object(self.runtime, '_send', new_callable=AsyncMock) as sender:
            asyncio.run(self.runtime.send(job))
            sender.assert_not_awaited()

    def test_failure_and_unauthorized_leave_paper_and_reminder_unchanged(self):
        with patch('lan_bitable_template_portal.feishu_recall.recall_delivery', new_callable=AsyncMock) as cb:
            with self.assertRaises(LearningError):
                self.run_recall({'id': self.party['open_id']})
            cb.assert_not_awaited()
            cb.side_effect = FeishuDeliveryError('飞书未确认撤回。')
            with self.assertRaises(LearningError):
                self.run_recall()
        self.assertEqual(self.learning._get('sharing_delivery', self.paper)['status'], 'sent')
        self.assertEqual(self.learning._get('sharing_delivery', self.reminder)['status'], 'pending')

    def test_retry_only_matching_failed_jobs_and_keeps_original_delivery_id(self):
        with self.learning.transaction() as conn:
            j = self.learning._get('sharing_delivery', self.paper, conn)
            j.update(status='failed', message_id='', failures=5, error='飞书拒绝')
            self.learning._put('sharing_delivery', self.paper, j, conn)
            other = self.learning._get('sharing_delivery', 'paper:' + self.other['id'], conn)
            other.update(status='failed', failures=5)
            self.learning._put('sharing_delivery', other['id'], other, conn)
        result = asyncio.run(self.runtime.retry_participant_delivery(
            self.bid, self.party['open_id'], self.version, fixtures.ADMIN))
        self.assertEqual(result['queued'], 1)
        latest = self.learning._get('sharing_delivery', self.paper)
        self.assertEqual((latest['id'], latest['status'], latest['failures'], latest['error']),
                         (self.paper, 'pending', 0, '飞书拒绝'))
        self.assertEqual(self.learning._get('sharing_delivery', other['id'])['status'], 'failed')
        with self.assertRaises(LearningError):
            asyncio.run(self.runtime.retry_participant_delivery(
                self.bid, self.party['open_id'], self.version, fixtures.ADMIN))
