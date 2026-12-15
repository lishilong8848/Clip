"""No live app or message access."""
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from lan_bitable_template_portal.feishu_recall import FeishuDeliveryError, MESSAGE_URL, recall_delivery


class RecallDeliveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.response = Mock(status_code=200)
        self.response.json.return_value = {'code': 0}
        self.client = SimpleNamespace(delete=AsyncMock(return_value=self.response))
        self.headers = {'Authorization': 'fixture'}
        self.bot = SimpleNamespace(messenger=SimpleNamespace(
            client=AsyncMock(return_value=self.client), headers=AsyncMock(return_value=self.headers)))
        self.receipt = {'message_id': 'om_ABCD1234', 'sender_app_id': 'cli_fixture', 'delivery_channel': 'agent'}
        self.guard = self.enterContext(patch('lan_bitable_template_portal.portal_service.external_real_write_guard',
                                             return_value={'real_write_allowed': True}))
        self.creds = self.enterContext(patch('lan_bitable_template_portal.feishu_recall.current_app_credentials',
                                             return_value=('cli_fixture', 'secret-fixture')))
        self.enterContext(patch('lan_bitable_template_portal.feishu_recall.active_bot_matches', return_value=True))

    async def recall(self, receipt=None):
        return await recall_delivery(None, receipt or self.receipt, bot=self.bot)

    async def test_calls_exact_private_message(self):
        await self.recall()
        self.client.delete.assert_awaited_once_with(MESSAGE_URL + 'om_ABCD1234', headers=self.headers)

    async def test_wrong_sender_guard_and_bad_receipts_never_delete(self):
        for changed in ({'sender_app_id': 'cli_other'}, {'delivery_channel': 'direct'},
                        {'message_id': 'om_123/other'}, {'message_id': ''}):
            with self.subTest(changed=changed), self.assertRaises(FeishuDeliveryError):
                await self.recall({**self.receipt, **changed})
        self.guard.side_effect = [{'real_write_allowed': True}, {'real_write_allowed': False}]
        with self.assertRaises(FeishuDeliveryError):
            await self.recall()
        self.client.delete.assert_not_awaited()

    async def test_changed_credentials_never_delete(self):
        self.creds.side_effect = [('cli_fixture', 'secret-fixture'), ('cli_fixture', 'changed')]
        with self.assertRaises(FeishuDeliveryError):
            await self.recall()
        self.client.delete.assert_not_awaited()

    async def test_rejection_and_bad_response_not_reported_as_success(self):
        for status, body, uncertain in ((400, {'code': 230027}, False), (500, {'code': 0}, True),
                                       (200, {'code': False}, True), (403, {'code': 0}, True)):
            self.response.status_code = status
            self.response.json.return_value = body
            with self.subTest(status=status, body=body), self.assertRaises(FeishuDeliveryError) as caught:
                await self.recall()
            self.assertEqual(uncertain, caught.exception.uncertain)

    async def test_feishu_explicitly_says_already_recalled(self):
        self.response.status_code = 400
        self.response.json.return_value = {'code': 230011}
        await self.recall()
