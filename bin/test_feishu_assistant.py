"""Feishu transport isolation tests: no network, messages or real business writes."""
import asyncio
import copy
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

sys.path.insert(0, str(Path(__file__).parent))
from lan_bitable_template_portal.feishu_assistant import FeishuAssistant, FeishuMessenger, Inbox, parse_message, _reply_text
from openclaw_service.assistant.lighthouse_ai import LighthouseAssistant, AssistantError
from lan_bitable_template_portal.lighthouse_bridge import actor_for
from lan_bitable_template_portal.portal_auth import PortalAuthManager
from starlette.requests import Request


def event(owner="onPerson", *, chat_type="p2p", bot="ouBot", message_id="omMessage", content="今天有哪些通告",
          app_id="cliTest", sender_id="ou_Person"):
    return {"header": {"app_id": app_id, "event_type": "im.message.receive_v1"}, "event": {
        "sender": {"sender_type": "user", "sender_id": {"open_id": sender_id, "union_id": "on_"+owner}},
        "message": {"message_id": "om_"+message_id, "chat_id": "oc_Chat", "chat_type": chat_type,
            "message_type": "text", "content": json.dumps({"text": content}),
            "mentions": [{"key": "@_user_1", "id": {"open_id": bot}}]}}}


class Memory:
    def __init__(self, path=None): self.docs = {}; self.db_path = path
    def get_document(self, ns, key): return copy.deepcopy(self.docs.get((ns, key)))
    def put_document(self, ns, key, value): self.docs[(ns, key)] = copy.deepcopy(value)
    def delete_document(self, ns, key): self.docs.pop((ns, key), None)
    def list_documents(self, ns, *, key_prefix=''):
        return [{'key': key, 'payload': copy.deepcopy(value)} for (namespace, key), value in self.docs.items()
                if namespace == ns and key.startswith(key_prefix)]


class ParsingTests(unittest.TestCase):
    def test_direct_and_mention_only_group(self):
        self.assertEqual(parse_message(event(), "cliTest", "ouBot")["question"], "今天有哪些通告")
        self.assertIsNone(parse_message(event(chat_type="group"), "cliTest", "anotherBot"))
        self.assertIsNotNone(parse_message(event(chat_type="group"), "cliTest", "ouBot"))
        self.assertIsNone(parse_message(event(), "wrongApp", "ouBot"))
        payload = event(); payload["event"]["sender"]["sender_type"] = "app"
        self.assertIsNone(parse_message(payload, "cliTest", "ouBot"))

    def test_requires_verified_union_identity(self):
        payload = event(); del payload["event"]["sender"]["sender_id"]["union_id"]
        self.assertEqual(parse_message(payload, "cliTest", "ouBot")["union_id"], "")

    def test_post_and_mention_removal(self):
        payload = event(content="@_user_1 你好")
        self.assertEqual(parse_message(payload, "cliTest", "ouBot")["question"], "你好")
        payload["event"]["message"].update(message_type="post", content=json.dumps({"title": "问题", "content": [[{"tag": "text", "text": "通告多少条"}]]}))
        self.assertIn("通告多少条", parse_message(payload, "cliTest", "ouBot")["question"])

    def test_recipient_mention_is_preserved_while_bot_mention_is_removed(self):
        payload = event(content='@_user_1 请给 @_user_2 发消息确认时间')
        payload['event']['message']['mentions'].append(
            {'key': '@_user_2', 'id': {'open_id': 'ou_Recipient'}, 'name': '测试收件人'})
        parsed = parse_message(payload, 'cliTest', 'ouBot')
        self.assertEqual(parsed['question'], '请给 测试收件人 发消息确认时间')
        self.assertNotIn('ou_Recipient', parsed['question'])

    def test_addressing_mentions_do_not_become_the_subject_of_a_card_question(self):
        payload = event(chat_type='group', content='@_user_1 @_user_10 这是啥？')
        raw = payload['event']['message']
        raw.update(parent_id='om_Card', root_id='om_Topic')
        raw['mentions'].append({'key': '@_user_10', 'id': {'open_id': 'ou_Colleague'}, 'name': '测试同事'})
        parsed = parse_message(payload, 'cliTest', 'ouBot')
        self.assertEqual(parsed['question'], '这是啥?')
        self.assertEqual(parsed['parent_id'], 'om_Card')
        self.assertEqual(parsed['root_id'], 'om_Topic')

    def test_rich_text_colleague_is_retained_only_when_part_of_the_question(self):
        raw = event(chat_type='group')
        message = raw['event']['message']
        message.update(message_type='post', parent_id='om_Card')
        message['mentions'].append({'key': '@_user_2', 'id': {'open_id': 'ou_Colleague'}, 'name': '同事甲'})
        at = {'tag': 'at', 'user_id': 'ou_Colleague'}
        for cells, expected in (
            ([at, {'tag': 'text', 'text': '，麻烦解释一下这张卡片'}], '麻烦解释一下这张卡片'),
            ([{'tag': 'text', 'text': '请联系'}, at, {'tag': 'text', 'text': '核对时间'}], '请联系同事甲核对时间'),
        ):
            message['content'] = json.dumps({'zh_cn': {'content': [cells]}})
            self.assertEqual(parse_message(raw, 'cliTest', 'ouBot')['question'], expected)

    def test_post_link_keeps_the_document_address_and_label(self):
        payload = event()
        url = 'https://vnet.feishu.cn/docx/FixtureMinutes'
        payload['event']['message'].update(message_type='post', content=json.dumps({'zh_cn': {
            'title': '请总结会议纪要', 'content': [[{'tag': 'a', 'text': '设备故障排查分享', 'href': url}]]}}))
        question = parse_message(payload, 'cliTest', 'ouBot')['question']
        self.assertIn('设备故障排查分享', question)
        self.assertIn(url, question)
        payload['event']['message']['content'] = json.dumps({'content': [[
            {'tag': 'a', 'text': url, 'href': url}, {'tag': 'a', 'text': '无效链接', 'href': 'javascript:bad()'}]]})
        question = parse_message(payload, 'cliTest', 'ouBot')['question']
        self.assertEqual(question.count(url), 1)
        self.assertNotIn('javascript:', question)

    def test_private_data_not_persisted(self):
        question = parse_message(event(content="请查询身份证号"), "cliTest", "ouBot")["question"]
        self.assertIn("敏感查询", question)

    def test_resource_message_reaches_shared_file_flow_without_raw_post_text(self):
        payload = event()
        payload['event']['message'].update(message_type='file', content=json.dumps({'file_key': 'file_v3_abc-def', 'file_name': '公司手册.txt'}))
        result = parse_message(payload, 'cliTest', 'ouBot')
        self.assertFalse(result['problem'])
        self.assertEqual(result['content']['file_key'], 'file_v3_abc-def')
        self.assertNotIn('text', result['content'])

    def test_conversation_separates_people_and_web_from_private_feishu(self):
        keys = [LighthouseAssistant._key(actor) for actor in [
            {"id": "a"}, {"id": "b"}, {"id": "a", "channel": "feishu:oc_1"},
            {"id": "a", "channel": "feishu:oc_2"}, {"id": "b", "channel": "feishu:oc_1"}]]
        self.assertEqual(len(set(keys)), 4)
        self.assertEqual(keys[0], "conversation:a")
        self.assertNotEqual(keys[0], keys[2])
        self.assertEqual(keys[2], keys[3])
        self.assertNotEqual(keys[1], keys[4])


class SenderDirectoryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.messenger = FeishuMessenger({'app_id': 'cliAgent'})
        self.messenger.headers = AsyncMock(return_value={'Authorization': 'Bearer fixture'})
        self.http = SimpleNamespace(post=AsyncMock())
        self.messenger.client = AsyncMock(return_value=self.http)

    @staticmethod
    def page(items, **pagination):
        return SimpleNamespace(json=lambda: {'code': 0, 'data': {'items': items, 'has_more': False, **pagination}})

    @staticmethod
    def person(rid='recZheng', identity='ou_AgentZheng', *, inactive=False):
        return {'record_id': rid, 'fields': {'员工姓名': [{'id': identity}], '离职/异动情况': inactive}}

    async def test_full_pagination_is_shared_across_concurrent_senders_without_sensitive_fields(self):
        self.http.post.side_effect = [self.page([self.person()], has_more=True, page_token='next'),
                                      self.page([self.person('recOther', 'ou_Other')])]
        results = await asyncio.gather(*(self.messenger.sender_record({'sender_id': identity}) for identity in
            ['ou_AgentZheng', 'ou_Other', 'ou_AgentZheng', 'ou_Unknown']))
        self.assertEqual(results, ['recZheng', 'recOther', 'recZheng', None])
        self.assertEqual(self.http.post.await_count, 2)
        first, second = self.http.post.call_args_list
        self.assertEqual(first.kwargs['params']['user_id_type'], 'open_id')
        self.assertEqual(second.kwargs['params']['page_token'], 'next')
        self.assertEqual(first.kwargs['json'], {'field_names': ['员工姓名', '离职/异动情况']})
        self.assertNotIn('view_id', first.kwargs['json'])
        self.messenger.headers.assert_awaited_once()

    async def test_partial_pages_errors_and_timeout_never_cache_a_match(self):
        import httpx
        first = self.page([self.person()], has_more=True, page_token='next')
        broken = [self.page([], has_more=True, page_token='next'), self.page([self.person()]),
                  SimpleNamespace(json=lambda: {'code': 99991672}),
                  SimpleNamespace(json=lambda: {'code': 0, 'data': {'items': []}}),
                  httpx.ReadTimeout('fixture')]
        for failure in broken:
            with self.subTest(failure=type(failure).__name__):
                self.http.post.side_effect = [first, failure]
                with self.assertRaises(AssistantError) as caught:
                    await self.messenger.sender_record({'sender_id': 'ou_AgentZheng'})
                self.assertEqual(caught.exception.category, 'feishu_sender_directory_unavailable')
                self.assertEqual(self.messenger.directory_records, {})
                self.assertEqual(self.messenger.directory_expires, 0)
        self.http.post.side_effect = [self.page([self.person()])]
        self.assertEqual(await self.messenger.sender_record({'sender_id': 'ou_AgentZheng'}), 'recZheng')

    async def test_duplicate_accounts_fail_closed_and_inactive_records_cannot_bind(self):
        self.http.post.return_value = self.page([self.person(), self.person('recDuplicate')])
        with self.assertRaisesRegex(AssistantError, '重复'):
            await self.messenger.sender_record({'sender_id': 'ou_AgentZheng'})
        self.messenger.directory_expires = 0
        self.http.post.return_value = self.page([self.person(inactive=True), self.person('recActive')])
        self.assertEqual(await self.messenger.sender_record({'sender_id': 'ou_AgentZheng'}), 'recActive')
        self.messenger.directory_expires = 0
        self.http.post.return_value = self.page([self.person(inactive=True)])
        self.assertIsNone(await self.messenger.sender_record({'sender_id': 'ou_AgentZheng'}))

    async def test_multi_person_rows_are_not_mapped_to_first_persons_portal_identity(self):
        row = self.person()
        row['fields']['员工姓名'].append({'id': 'ou_Another'})
        self.http.post.return_value = self.page([row])
        for identity in ['ou_AgentZheng', 'ou_Another']:
            self.assertIsNone(await self.messenger.sender_record({'sender_id': identity}))
        self.assertEqual(self.http.post.await_count, 1)

    async def test_recipient_uses_personnel_record_without_login_or_chat_binding(self):
        self.http.post.return_value = self.page([self.person(), self.person('recOther', 'ou_Other')])
        results = await asyncio.gather(
            self.messenger.recipient_open_id('recZheng'),
            self.messenger.sender_record({'sender_id': 'ou_Other'}),
            self.messenger.recipient_open_id('recOther'))
        self.assertEqual(results, ['ou_AgentZheng', 'recOther', 'ou_Other'])
        self.assertEqual(self.http.post.await_count, 1)
        self.assertIsNone(await self.messenger.recipient_open_id('recMissing'))

    async def test_recipient_never_uses_a_partial_or_expired_snapshot(self):
        self.messenger.directory_records = {'ou_Old': {'recZheng'}}
        self.http.post.side_effect = [self.page([self.person()], has_more=True, page_token='next'),
                                      SimpleNamespace(json=lambda:{'code':99991672})]
        with self.assertRaises(AssistantError) as caught:
            await self.messenger.recipient_open_id('recZheng')
        self.assertEqual(caught.exception.category, 'feishu_sender_directory_unavailable')
        self.assertEqual(self.messenger.directory_expires, 0)
        self.assertEqual(self.messenger.directory_records, {'ou_Old': {'recZheng'}})
        self.http.post.side_effect = [self.page([self.person()])]
        self.assertEqual(await self.messenger.recipient_open_id('recZheng'), 'ou_AgentZheng')

    async def test_recipient_rejects_shared_or_ambiguous_identities_and_departed_people(self):
        shared = [self.person(), self.person('recDuplicate')]
        self.http.post.return_value = self.page(shared)
        with self.assertRaisesRegex(AssistantError, '重复'):
            await self.messenger.recipient_open_id('recZheng')
        multi_user = self.person()
        multi_user['fields']['员工姓名'].append({'id': 'ou_Another'})
        for rows in ([multi_user], [self.person(inactive=True)]):
            with self.subTest(rows=rows):
                self.messenger.directory_expires = 0
                self.http.post.return_value = self.page(rows)
                self.assertIsNone(await self.messenger.recipient_open_id('recZheng'))
        with self.assertRaises(AssistantError):
            await self.messenger.recipient_open_id('not-a-record-id')


class InboxTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)/"inbox.sqlite3"
        self.inbox = Inbox(self.path)

    def test_dedup_fifo_and_restart_reply_recovery(self):
        first = parse_message(event(message_id="first"), "cliTest", "ouBot")
        second = parse_message(event(message_id="second"), "cliTest", "ouBot")
        self.assertTrue(self.inbox.add(first)); self.assertFalse(self.inbox.add(first))
        self.inbox.add(second)
        taken = self.inbox.take(first["union_id"])
        self.assertEqual(taken["message_id"], first["message_id"])
        self.inbox.set(first["message_id"], "reply", {"text": "已完成回答"})
        self.inbox.take(first["union_id"])
        restored = Inbox(self.path)
        self.assertEqual(restored.take(first["union_id"])["reply"]["text"], "已完成回答")
        restored.set(first["message_id"], "done")
        self.assertEqual(restored.take(first["union_id"])["message_id"], second["message_id"])

    def test_many_people_not_limited_to_twenty(self):
        for number in range(30):
            self.inbox.add(parse_message(event(str(number), message_id=str(number)), "cliTest", "ouBot"))
        self.assertEqual(len(self.inbox.owners()), 30)

    def test_known_group_topic_accepts_other_members_without_mentions_after_restart(self):
        original = parse_message(event(chat_type='group'), 'cliTest', 'ouBot')
        self.inbox.add(original)
        self.inbox.set(original['message_id'], 'reply', {'thread_route': {'chat_id': 'oc_Chat',
            'root_id': original['message_id'], 'thread_id': 'omt_Topic', 'chat_type': 'group'},
            'thread_messages': ['om_Card'], 'ticket': 'fixture-ticket'})
        restored = Inbox(self.path)
        payload = event('anotherPerson', chat_type='group', message_id='followup')
        payload['event']['message'].update(mentions=[], root_id=original['message_id'], thread_id='omt_Topic')
        received = parse_message(payload, 'cliTest', 'ouBot', inbox=restored)
        self.assertEqual(received['union_id'], 'on_anotherPerson')
        self.assertEqual(received['thread_id'], 'omt_Topic')
        self.assertEqual(restored.thread_for({'chat_id': 'oc_Chat', 'reply_to_message_id': 'om_Card'})['ticket'], 'fixture-ticket')
        for changes in ({'chat_id': 'oc_Other'}, {'thread_id': 'omt_Other'}, {'root_id': 'om_Other'}):
            changed = copy.deepcopy(payload)
            changed['event']['message'].update(changes)
            self.assertIsNone(parse_message(changed, 'cliTest', 'ouBot', inbox=restored))
        self.assertIsNone(parse_message(payload, 'wrong-app', 'ouBot', inbox=restored))


class ChannelTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.settings = SimpleNamespace(app_id='cliTest', app_secret='fixture-current-secret')
        self.enterContext(patch('lan_bitable_template_portal.portal_auth.config', self.settings))
        self.store = Memory(Path(self.temp.name)/"portal.sqlite3")
        self.runtime = SimpleNamespace(state_store=self.store, auth_manager=SimpleNamespace(
            current_feishu_app_id=PortalAuthManager.current_feishu_app_id,
            _open_id_explicitly_disabled=lambda _:False))
        self.controller = SimpleNamespace(bound_port=18766, preferred_port=18766)
        self.channel = FeishuAssistant(self.controller, self.runtime, AsyncMock())
        self.channel.config = {'app_id': self.settings.app_id}
        self.channel.inbox = Inbox(Path(self.temp.name)/"messages.sqlite3")

    async def test_parallel_people_and_same_person_fifo(self):
        running, maximum, seen = set(), 0, []
        all_entered = asyncio.Event()
        async def answer(message):
            nonlocal maximum
            owner = message["union_id"]
            self.assertNotIn(owner, running)
            running.add(owner); maximum = max(maximum, len(running))
            if len(running) >= 25: all_entered.set()
            await asyncio.wait_for(all_entered.wait(), 10)
            seen.append(message["message_id"]); running.remove(owner)
            return {"text": owner}
        self.channel.answer = answer
        self.channel.messenger = SimpleNamespace(send=AsyncMock())
        for number in range(25):
            self.channel.inbox.add(parse_message(event(str(number), message_id=f"a{number}"), "cliTest", "ouBot"))
        self.channel.inbox.add(parse_message(event("0", message_id="second"), "cliTest", "ouBot"))
        await asyncio.gather(*(self.channel._drain(owner) for owner in self.channel.inbox.owners()))
        self.assertGreater(maximum, 20)
        self.assertGreater(seen.index("om_second"), seen.index("om_a0"))
        self.assertEqual(self.channel.messenger.send.await_count, 26)

    async def test_reply_retry_never_reasks_model(self):
        message = parse_message(event(), "cliTest", "ouBot")
        self.channel.inbox.add(message)
        self.channel.answer = AsyncMock(return_value={"text": "saved"})
        self.channel.messenger = SimpleNamespace(send=AsyncMock(side_effect=TimeoutError()))
        await self.channel._drain(message["union_id"])
        self.channel.inbox.set(message["message_id"], "reply", delay=0)
        self.channel.messenger.send = AsyncMock()
        await self.channel._drain(message["union_id"])
        self.assertEqual(self.channel.answer.await_count, 1)
        self.assertEqual(self.channel.inbox.owners(), [])

    async def test_history_sync_retry_uses_saved_reply_without_reexecuting_business(self):
        message = parse_message(event(content='确认执行', message_id='history'), 'cliTest', 'ouBot')
        self.channel.inbox.add(message)
        reply = {'text': '操作已完成', 'sync_history': True, 'actor_id': 'ou_A', 'conversation_id': 'same'}
        self.channel.answer = AsyncMock(return_value=reply)
        self.channel._validate_delivery = AsyncMock()
        self.channel._request_context = AsyncMock(return_value=(None, {'id': 'ou_A', 'channel': 'feishu:oc_Chat'}))
        self.channel._call = AsyncMock(side_effect=[TimeoutError(), {'recorded': True}])
        delivered = []
        async def send(message, reply, **kwargs):
            if 'answer:0' not in reply.get('sent_parts', []):
                delivered.append(reply['text'])
                reply.setdefault('sent_parts', []).append('answer:0')
                await kwargs['checkpoint']()
        self.channel.messenger = SimpleNamespace(send=AsyncMock(side_effect=send), react=AsyncMock())
        await self.channel._drain(message['union_id'])
        self.assertEqual(delivered, ['操作已完成'])
        self.channel.inbox.set(message['message_id'], 'reply', delay=0)
        await self.channel._drain(message['union_id'])
        self.channel.answer.assert_awaited_once()
        self.assertEqual(delivered, ['操作已完成'])
        calls = self.channel._call.await_args_list
        self.assertEqual(calls[0].args[2], 'channel-replies')
        self.assertEqual(calls[0].args[3], calls[1].args[3])

    async def test_history_sync_after_clear_does_not_restore_previous_conversation(self):
        message = parse_message(event(message_id='historycleared'), 'cliTest', 'ouBot')
        self.channel.inbox.add(message)
        reply = {'text': '旧回复', 'sync_history': True, 'actor_id': 'ou_A', 'conversation_id': 'old'}
        self.channel._request_context = AsyncMock(return_value=(None, {'id': 'ou_A'}))
        self.channel._call = AsyncMock(side_effect=AssistantError('会话已变化', 409))
        await self.channel._sync_reply_history(message, reply)
        self.assertNotIn('sync_history', reply)

    async def test_delivered_topic_context_survives_web_history_outage(self):
        message = parse_message(event(chat_type='group', message_id='topicHistory'), 'cliTest', 'ouBot')
        self.channel.inbox.add(message)
        actor = {'id': 'ou_A', 'scopes': ['A'], 'modules': ['assistant'], 'is_admin': False}
        reply = {'text': '当前正在进行的通告有4条。', 'actor_id': actor['id'], 'conversation_id': 'same',
                 'delivery_access': self.channel._delivery_access(actor)}
        self.channel.answer = AsyncMock(return_value=reply)
        self.channel._react = AsyncMock()
        self.channel._validate_delivery = AsyncMock()
        self.channel._sync_reply_history = AsyncMock(side_effect=TimeoutError())
        async def send(message, reply, **kwargs):
            reply['thread_route'] = {'chat_id': message['chat_id'], 'chat_type': 'group',
                                     'root_id': message['message_id'], 'thread_id': 'omt_History'}
            reply['sent_parts'] = ['answer:0']
            await kwargs['checkpoint']()
        self.channel.messenger = SimpleNamespace(send=AsyncMock(side_effect=send))
        await self.channel._drain(message['union_id'])
        followup = {**message, 'message_id': 'om_Followup', 'root_id': message['message_id'], 'thread_id': 'omt_History'}
        self.assertIn('正在进行的通告有4条', self.channel.inbox.topic_context(followup, actor))
        self.assertEqual(self.channel.inbox.topic_context({**followup, 'chat_id': 'oc_Other'}, actor), '')
        self.channel.answer.assert_awaited_once()

    async def test_history_retry_after_restart_skips_already_delivered_expired_file(self):
        message = parse_message(event(message_id='historyFile'), 'cliTest', 'ouBot')
        self.channel.inbox.add(message)
        actor = {'id': 'ou_A', 'scopes': ['A'], 'modules': ['assistant']}
        reply = {'text': '完整附件说明', 'sync_history': True, 'actor_id': actor['id'], 'conversation_id': 'same',
                 'files': [{'id': 'a' * 32, 'file_key': 'fixture-key'}],
                 'delivery_access': self.channel._delivery_access(actor)}
        self.channel.answer = AsyncMock(return_value=reply)
        self.channel._react = AsyncMock()
        self.channel._request_context = AsyncMock(return_value=(None, actor))
        delivered, preflight_reads, reads, syncs = [], [], [], []
        async def call(request, actor, path, *a, **kw):
            if path == 'conversation':
                return {'conversation_id': 'same'}
            if path.startswith('files/'):
                (reads if delivered else preflight_reads).append(path)
                if syncs:
                    raise AssistantError('附件已过期', 404)
                return {'name': '说明.txt'}
            if path == 'channel-replies':
                syncs.append(path)
                if len(syncs) == 1:
                    raise AssistantError('暂不可用', 503)
                return {'recorded': True}
            raise AssertionError(path)
        async def post(url, *, headers, json):
            self.assertTrue(url.endswith('/' + message['message_id'] + '/reply'))
            delivered.append({'interactive': 'answer:0', 'file': 'file:' + 'a' * 32}[json['msg_type']])
            return SimpleNamespace(json=lambda: {'code': 0, 'data': {'message_id': 'om_Receipt'}})
        self.channel._call = AsyncMock(side_effect=call)
        self.channel.messenger = FeishuMessenger({})
        self.channel.messenger.client = AsyncMock(return_value=SimpleNamespace(post=post))
        self.channel.messenger.headers = AsyncMock(return_value={})
        self.enterContext(patch('lan_bitable_template_portal.portal_service.external_real_write_guard',
                                return_value={'real_write_allowed': True}))
        await self.channel._drain(message['union_id'])
        self.channel.inbox = Inbox(self.channel.inbox.path)
        self.channel.inbox.set(message['message_id'], 'reply', delay=0)
        await self.channel._drain(message['union_id'])
        self.assertEqual(preflight_reads, ['files/' + 'a' * 32])
        self.assertEqual(len(reads), 1)
        self.assertEqual(len(syncs), 2)
        self.assertEqual(delivered, ['answer:0', 'file:' + 'a' * 32])
        self.assertEqual(self.channel.inbox.owners(), [])
        self.channel.answer.assert_awaited_once()

    async def test_stopped_attachment_reply_retains_distinct_notice_until_delivery(self):
        message = parse_message(event(message_id='filestopped'), 'cliTest', 'ouBot')
        self.channel.inbox.add(message)
        actor = {'id': 'ou_A', 'scopes': ['A'], 'modules': ['assistant']}
        reply = {'text': '文件已经生成', 'actor_id': actor['id'], 'conversation_id': 'same',
                 'delivery_access': self.channel._delivery_access(actor),
                 'sent_parts': ['answer:0'], 'files': [{'id': 'a' * 32, 'file_key': 'old_key'}]}
        self.channel.inbox.set(message['message_id'], 'reply', reply)
        self.channel.answer = AsyncMock()
        self.channel._request_context = AsyncMock(return_value=(None, actor))
        async def call(request, actor, path, **kw):
            if path == 'conversation':
                return {'conversation_id': 'same'}
            self.assertEqual(path, 'files/' + 'a' * 32)
            raise AssistantError('文件权限失效', 403)
        self.channel._call = AsyncMock(side_effect=call)
        self.channel.messenger = FeishuMessenger({})
        client = SimpleNamespace(post=AsyncMock(side_effect=[TimeoutError(), SimpleNamespace(
            json=lambda: {'code': 0, 'data': {'message_id': 'om_Receipt'}})]))
        self.channel.messenger.client = AsyncMock(return_value=client)
        self.channel.messenger.headers = AsyncMock(return_value={})
        self.channel.messenger.send = AsyncMock(wraps=self.channel.messenger.send)
        self.enterContext(patch('lan_bitable_template_portal.portal_service.external_real_write_guard',
                                return_value={'real_write_allowed': True}))
        await self.channel._drain(message['union_id'])
        with self.channel.inbox.connect() as db:
            saved = json.loads(db.execute('SELECT reply FROM messages WHERE id=?', (message['message_id'],)).fetchone()[0])
        self.assertTrue(saved['attachment_stopped'])
        self.assertNotIn('files', saved)
        self.channel.inbox.set(message['message_id'], 'reply', saved, delay=0)
        await self.channel._drain(message['union_id'])
        self.channel.answer.assert_not_awaited()
        self.assertTrue(self.channel.messenger.send.call_args.args[1]['attachment_stopped'])
        self.assertEqual(client.post.await_count, 2)
        first, retry = (attempt.kwargs['json'] for attempt in client.post.await_args_list)
        self.assertEqual(first, retry)
        self.assertIn('停止发送', first['content'])
        self.assertEqual(self.channel.inbox.owners(), [])

    async def test_missing_file_upload_scope_preserves_answer_without_reasking_model(self):
        message = parse_message(event(message_id='uploadscope'), 'cliTest', 'ouBot')
        self.channel.inbox.add(message)
        self.channel.answer = AsyncMock(return_value={'text': '完整说明。' * 900})
        denied = AssistantError('飞书应用缺少文件上传权限，请联系管理员。', 403, category='feishu_file_upload_permission')
        self.channel.messenger = SimpleNamespace(send=AsyncMock(side_effect=denied), react=AsyncMock())
        await self.channel._drain(message['union_id'])
        with self.channel.inbox.connect() as db:
            saved = json.loads(db.execute('SELECT reply FROM messages WHERE id=?', (message['message_id'],)).fetchone()[0])
        self.assertEqual(saved['text'], '完整说明。' * 900)
        self.assertIn('文件上传权限', saved['file_notice'])
        self.channel.inbox.set(message['message_id'], 'reply', saved, delay=0)
        self.channel.messenger.send = AsyncMock()
        await self.channel._drain(message['union_id'])
        self.assertEqual(self.channel.answer.await_count, 1)
        self.assertEqual(self.channel.inbox.owners(), [])

    async def test_denied_file_preserves_full_answer_and_one_distinct_notice(self):
        message = parse_message(event(message_id='filebody'), 'cliTest', 'ouBot')
        self.channel.inbox.add(message)
        text = '完整业务说明。\n' * 900
        actor = {'id': 'ou_A', 'scopes': ['A'], 'modules': ['assistant']}
        self.channel.answer = AsyncMock(return_value={'text': text, 'files': [{'id': 'a' * 32}],
            'actor_id': actor['id'], 'conversation_id': 'same', 'delivery_access': self.channel._delivery_access(actor)})
        self.channel._request_context = AsyncMock(return_value=(None, actor))
        async def call(request, actor, path, **kw):
            if path == 'conversation':
                return {'conversation_id': 'same'}
            self.assertEqual(path, 'files/' + 'a' * 32)
            return {'name': '说明.txt'}
        self.channel._call = AsyncMock(side_effect=call)
        self.channel._react = AsyncMock()
        denied = AssistantError('飞书应用缺少文件上传权限，请联系管理员。', 403,
                                category='feishu_file_upload_permission')
        self.channel._prepare_reply_files = AsyncMock(side_effect=[denied, None])
        messenger = FeishuMessenger({})
        client = SimpleNamespace(post=AsyncMock(return_value=SimpleNamespace(
            json=lambda: {'code': 0, 'data': {'message_id': 'om_Receipt'}})))
        messenger.client = AsyncMock(return_value=client)
        messenger.headers = AsyncMock(return_value={})
        self.channel.messenger = messenger
        with patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value={'real_write_allowed': True}):
            await self.channel._drain(message['union_id'])
            self.channel.inbox.set(message['message_id'], 'reply', delay=0)
            await self.channel._drain(message['union_id'])
        sent = [json.loads(call.kwargs['json']['content'])['body']['elements'][0]['content']
                for call in client.post.await_args_list]
        self.assertEqual(''.join(sent[:-1]), text.strip())
        self.assertIn('缺少文件上传权限', sent[-1])
        self.assertEqual(len({call.kwargs['json']['uuid'] for call in client.post.await_args_list}), len(sent))
        self.channel.answer.assert_awaited_once()
        self.assertEqual(self.channel.inbox.owners(), [])

    async def test_untrusted_callback_cannot_submit(self):
        self.channel.secret = "private"
        for host, headers in [("192.168.1.2", [(b"authorization", b"Bearer private")]), ("127.0.0.1", []),
                              ("127.0.0.1", [(b"authorization", b"Bearer private"), (b"origin", b"http://evil")])]:
            request = Request({"type": "http", "client": (host, 1), "headers": headers})
            self.assertEqual((await self.channel.receive(request)).status_code, 403)

    async def test_learning_feedback_form_reaches_bank_through_private_card_callback(self):
        from uuid import NAMESPACE_URL, uuid5
        import httpx
        import lark_oapi as lark
        from lark_oapi.event.callback.model.p2_card_action_trigger import P2CardActionTrigger
        from bin.test_learning_cloud import FakeFeishu
        from lan_bitable_template_portal import (learning as core, learning_cloud as adapter,
                                                learning_issue_cards as issues)
        from lan_bitable_template_portal.learning_personnel_storage import PROGRESS_KEY
        from upload_event_module.services.feishu_token_manager import token_manager
        from upload_event_module.services.http_client import FeishuHttpClient

        fake = FakeFeishu()
        app_id, oid, name = self.settings.app_id, 'ou_Reviewer', issues.REVIEWERS[0]
        directory = {'reviewer': {'name': name, 'selectable': True, 'login_ids': [oid]}}
        self.runtime.auth_manager.account_profile = lambda _: {'enabled': True, 'modules': ['learning']}
        self.channel.secret = 'fixture-bridge'
        self.channel._configuration_current = AsyncMock(return_value=True)

        async def callback(payload):
            # The long-connection worker marshals this SDK model before posting to loopback.
            encoded = lark.JSON.marshal(P2CardActionTrigger(payload)).encode('utf-8')

            async def stream():
                return {'type': 'http.request', 'body': encoded, 'more_body': False}

            request = Request({'type': 'http', 'client': ('127.0.0.1', 1),
                               'headers': [(b'authorization', b'Bearer fixture-bridge')]}, receive=stream)
            response = await self.channel.receive(request)
            self.assertEqual(response.status_code, 200)
            return json.loads(response.body)

        def new_service(suffix):
            cloud = adapter.LearningCloud(enabled=True, http_client=FeishuHttpClient(
                transport=httpx.MockTransport(fake), retries=1))
            self.addCleanup(cloud.close)
            service = core.LearningService(Path(self.temp.name) / suffix, cloud=cloud,
                                           get_portal_url=lambda: 'https://fixture.invalid')
            self.runtime.learning_service = service
            return service

        choices = 'A. 原A项\nB. 原B项\nC. 原C项'
        cases = [
            ('Single', 'written', 'single', {'题型': '单选', '选项': choices, '答案': 'A'},
             {'option_0': '修订A项', 'delete_options': ['B'], 'new_options': '新增答案', 'correct': 'N1'},
             ['修订A项', '原C项', '新增答案'], 'C', '新增答案', (0, 2)),
            ('Multiple', 'supplemental', 'multiple', {'专业': '电气', '选项': choices + '\nD. 原D项', '答案': 'A,C'},
             {'option_0': '修订A项', 'delete_options': ['B', 'D'], 'new_options': '新增一\n新增二', 'correct': 'A、N2'},
             ['修订A项', '原C项', '新增一', '新增二'], 'A,D', '修订A项\n新增二', (0, 2)),
            ('Interview', 'supplemental', 'interview', {'选项': '', '答案': '原参考答案'},
             {'answer_text': '逐项确认隔离状态。\n复核并记录。'},
             [], '逐项确认隔离状态。\n复核并记录。', '逐项确认隔离状态。\n复核并记录。', ()),
        ]
        def receipt(target, card, identity):
            return True, '', [{'open_id': target, 'ok': True, 'message_id': 'om_FixtureCard',
                'chat_id': 'oc_FixtureChat', 'sender_app_id': app_id,
                'message_uuid': str(uuid5(NAMESPACE_URL, identity))}]

        with patch.object(issues, 'current_directory', return_value=(directory, True, app_id)), \
             patch('lan_bitable_template_portal.learning_shift_storage.current_directory', return_value=(directory, True, app_id)), \
             patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value={'real_write_allowed': True}), \
             patch.object(token_manager, '_credentials', return_value=(app_id, 'offline-fixture')), \
             patch.object(token_manager, 'get_tenant_token', return_value='offline-token'), \
             patch('lan_bitable_template_portal.learning_reminders.send_reminder', side_effect=receipt) as delivery, \
             patch('socket.socket.connect', side_effect=AssertionError('no network')), \
             patch('socket.create_connection', side_effect=AssertionError('no network')):
            # Only the fixture schema is initialized. The local DB models a migrated installation.
            new_service('schema').cloud.ensure_schema()
            for suffix, bank, kind, source, edits, options, remote_answer, answer, kept in cases:
                with self.subTest(kind=kind):
                    service = new_service(suffix)
                    rid = 'recFixture' + suffix
                    table = adapter.BANK_TABLES[bank]
                    path = f'tables/{table}/records/{rid}'
                    original_fields = {'题目': '原始题目', '备注': '原业务字段保留', **source}
                    target = {'record_id': rid, 'fields': copy.deepcopy(original_fields)}
                    # A different record with the same title is deliberately present.
                    neighbor = {'record_id': 'recOther' + suffix, 'fields': copy.deepcopy(original_fields)}
                    fake.records[table].extend([neighbor, target])
                    count = len(fake.records[table])
                    question = core.normalize_question({'bank': bank, **target})
                    self.assertEqual(question['type'], kind)
                    item = {'id': 'issue-' + suffix, 'question_id': question['id'], 'question': question,
                            'version': 1, 'scope': 'A', 'status': 'pending', 'description': '核对题目', 'comments': []}
                    with service.transaction() as conn:
                        service._put('settings', 'main', {**core.DEFAULT_SETTINGS, 'enabled': True}, conn, False)
                        service._put('local', PROGRESS_KEY, {'prepared': True, 'complete': True}, conn, False)
                        service._put('question', question['id'], question, conn, False)
                        service._put('issue', item['id'], item, conn, False)

                    fake.calls.clear()
                    self.assertTrue(issues.deliver(service, core.now(), name, oid, app_id, question['id'], [item]))
                    _, original, _ = delivery.call_args.args
                    form = next(e for e in original['body']['elements'] if e['tag'] == 'form')['elements']
                    action = form[-1]['behaviors'][0]['value']
                    fields = {e['name']: e['default_value'] for e in form if e['tag'] == 'input'}
                    if kind == 'interview':
                        self.assertNotIn('new_options', fields)
                        self.assertIn('answer_text', fields)
                    else:
                        self.assertTrue(any(e.get('name') == 'delete_options' for e in form))
                    fields.update(stem='修订题干' + suffix, remark='核对后修改', **edits)
                    payload = {'schema': '2.0', 'header': {'app_id': app_id, 'event_type': 'card.action.trigger'},
                               'event': {'operator': {'open_id': oid}, 'action': {'value': action, 'form_value': fields},
                                         'context': {'open_message_id': 'om_FixtureCard', 'open_chat_id': 'oc_FixtureChat'}}}
                    denied = copy.deepcopy(payload)
                    denied['event']['operator']['open_id'] = 'ou_Other'
                    self.assertFalse((await callback(denied))['ok'])
                    self.assertEqual(fake.mutations(), [])
                    result = await callback(payload)
                    self.assertTrue(result['ok'], result)
                    self.assertEqual(result['card']['header']['title']['content'], '质疑已处理')
                    self.assertTrue((await callback(payload))['ok'])
                    self.assertEqual(len(service._all('audit')), 1)
                    self.assertEqual(service._get('issue', item['id'])['status'], 'resolved')

                    def lose_response(request, response):
                        if request.method == 'PUT' and request.url.path.endswith(path):
                            # Bitable commits the edit before the HTTP reply is lost.
                            raise httpx.ReadTimeout('offline fixture: response lost', request=request)

                    fake.after = lose_response
                    self.assertEqual(service.sync_pending(force=True), {'pending_errors': 1})
                    saved = service._get('question', question['id'])
                    self.assertTrue(saved['_dirty'])
                    self.assertEqual(target['fields']['答案'], remote_answer)
                    self.assertEqual(saved['record_id'], rid)
                    self.assertEqual(saved['answer_text'], answer)
                    self.assertEqual([opt['text'] for opt in saved['options']], options)
                    self.assertEqual([opt['id'] for opt in saved['options'][:len(kept)]],
                                     [question['options'][i]['id'] for i in kept])

                    def rich_readback(request, response):
                        if request.method == 'GET' and request.url.path.endswith(path):
                            record = copy.deepcopy(response.json()['data']['record'])
                            # Bitable can read text as rich text and omit cleared fields.
                            record['fields'] = {
                                k: ([{'text': v, 'type': 'text'}] if k in {'题目', '答案', '选项', adapter.META_FIELD}
                                    and isinstance(v, str) else v)
                                for k, v in record['fields'].items() if v not in (None, '', [])
                            }
                            return fake.response({'record': record})

                    fake.after = rich_readback
                    service = new_service(suffix)
                    self.assertEqual(service.sync_pending(force=True), {'pending_errors': 0})
                    self.assertFalse(service._get('question', question['id'])['_dirty'])
                    self.assertTrue((await callback(payload))['ok'])
                    self.assertEqual(service.sync_pending(force=True), {'pending_errors': 0})
                    self.assertEqual(len(service._all('audit')), 1)
                    self.assertEqual(len(fake.records[table]), count)
                    self.assertEqual(neighbor['fields'], original_fields)
                    self.assertEqual(target['fields']['备注'], original_fields['备注'])
                    self.assertEqual(target['fields']['题目'], fields['stem'])
                    self.assertEqual([(m[0], m[1]) for m in fake.mutations()], [('PUT', path)])
                    fetched = next(row for row in service.cloud.fetch_questions() if row['record_id'] == rid)
                    readback = core.normalize_question(fetched)
                    self.assertEqual(readback['id'], question['id'])
                    self.assertEqual(readback['type'], kind)
                    self.assertEqual(readback['answer_text'], answer)
                    self.assertEqual(readback['correct_option_ids'], saved['correct_option_ids'])
                    self.assertEqual(readback['options'], saved['options'])
                    fake.after = None
            self.assertEqual(delivery.call_count, len(cases))

    async def test_topic_without_shared_form_does_not_confirm_private_pending_plan(self):
        message = parse_message(event(chat_type='group', content='确认执行'), 'cliTest', 'ouBot')
        message.update(root_id='om_TopicRoot', thread_id='omt_Topic')
        self.channel._request_context = AsyncMock(return_value=(None, {'id': 'ou_Actual'}))
        self.channel._call = AsyncMock(return_value={'conversation_id': 'own', 'turns': [
            {'plan': {'id': 'private', 'status': 'awaiting_confirmation', 'version': 1}}]})
        result = await self.channel.answer(message)
        self.assertIn('未处理你在其他会话中的待办', result['text'])
        self.channel._call.assert_awaited_once()

    async def test_shared_capability_does_not_replace_actual_authority(self):
        from lan_bitable_template_portal.lighthouse_bridge import PortalAuthority
        actor = {'id': 'ou_Actual', 'scopes': ['E'], 'modules': ['assistant', 'maintenance'],
                 'learning_scopes': [], 'is_admin': False, 'channel': 'feishu:oc_Group'}
        authority = PortalAuthority(None, self.controller, self.runtime, SimpleNamespace(lease='fixture'))
        grant = {'id': 'specific-plan', 'owner': 'ou_OriginAdmin', 'conversation_id': 'origin', 'chat_id': 'oc_Group'}
        key = authority.context(None, actor, plan_id='specific-plan', shared_plan=grant)
        with patch('lan_bitable_template_portal.lighthouse_bridge.actor_for', AsyncMock(return_value=copy.deepcopy(actor))):
            _, actual = await authority.authorize(key)
        self.assertEqual(actual['id'], 'ou_Actual')
        self.assertFalse(actual['is_admin'])
        from lan_bitable_template_portal.assistant_shared_read import original_actor
        self.assertEqual(original_actor(actual)['scopes'], ['E'])
        self.assertEqual(set(actual['scopes']), set('ABCDEH') | {'110'})
        self.assertEqual(actual['_shared_plan']['owner'], 'ou_OriginAdmin')
        revoked = {**actor, 'modules': ['assistant']}
        with patch('lan_bitable_template_portal.lighthouse_bridge.actor_for', AsyncMock(return_value=revoked)):
            with self.assertRaises(AssistantError): await authority.authorize(key)

    async def test_user_mapping_uses_union_not_names_or_sender_open_id(self):
        self.sender_directory([{'id': 'recOriginal', 'name': '同名员工',
                                'login_ids': ['ou_Original'], 'selectable': True}])
        self.store.put_document("feishu_assistant_identity", "on_user", {"union_id": "on_user", "open_id": "ou_Original", "name": "同名员工"})
        user = self.channel._user("on_user")
        self.assertEqual(user["open_id"], "ou_Original")
        self.runtime.auth_manager._open_id_explicitly_disabled=lambda _:True
        with self.assertRaises(AssistantError): self.channel._user("on_user")

    def sender_directory(self, people):
        import time
        snapshot = {'schema': 4, 'app_id': self.settings.app_id, 'loaded_at': time.time(),
                    'people': {person['id']: person for person in people}}
        self.runtime.auth_manager._account_directory_provider = lambda: snapshot
        self.runtime.auth_manager._account_read_state = PortalAuthManager._account_read_state.__get__(self.runtime.auth_manager)
        self.runtime.auth_manager.directory_person = PortalAuthManager.directory_person.__get__(self.runtime.auth_manager)
        self.channel.config = {'app_id': self.settings.app_id}
        return snapshot

    def migrate_fixture(self, person, current_open_id):
        import time
        from lan_bitable_template_portal.feishu_identity_migration import migrate_identity_databases, TARGET_APP_ID
        from lan_bitable_template_portal.personnel_password_login import DIRECTORY_NS, DIRECTORY_KEY

        root = Path(self.temp.name) / 'migration'
        with patch('lan_bitable_template_portal.portal_auth.get_data_file_path',
                   return_value=str(root / 'lan_portal_auth.json')):
            auth = PortalAuthManager()
        self.addCleanup(auth.shutdown)
        self.addCleanup(auth._state_store.shutdown_write_worker)
        self.store = self.runtime.state_store = auth._state_store
        self.runtime.auth_manager = auth
        previous = person['login_ids'][0]
        # Model an explicit assistant-only grant, using the same version as account edits.
        permission = {'enabled': True, 'role': 'building', 'level': 'L4', 'category': 'engineer',
                      'access_version': 1, 'module_grants_version': 2, 'modules': ['assistant'], 'scopes': ['A']}
        self.store.put_auth_permissions({'version': 2, 'users': {previous: permission}})
        stored_grant = self.store.get_auth_permissions()['users'][previous]
        self.store.put_document(DIRECTORY_NS, DIRECTORY_KEY, {
            'schema': 3, 'app_id': 'cliRetired', 'loaded_at': time.time(), 'people': {person['id']: person}})
        history = {'id': 'fixture-existing-conversation', 'unified_person': True, 'turns': [{
            'operation_id': 'fixture-existing-turn', 'question': 'Fixture question', 'answer': 'Fixture saved answer',
            'status': 'completed', 'access_scopes': ['A'], 'access_modules': ['assistant'],
        }]}
        self.store.put_document('lighthouse_ai', 'conversation:' + previous, history)
        profile = {'version': 1, 'target_app_id': TARGET_APP_ID, 'mappings': [{
            'old_open_id': previous, 'new_open_id': current_open_id, 'record_ids': [person['id']],
            'evidence': ['personnel_snapshot', 'target_hr_person_field'],
        }], 'unresolved': []}
        self.assertTrue(migrate_identity_databases(root, manifest=profile)['ready'])
        self.settings.app_id = TARGET_APP_ID
        self.channel.config = {'app_id': TARGET_APP_ID}
        auth._account_directory_provider = lambda: self.store.get_document(DIRECTORY_NS, DIRECTORY_KEY)
        snapshot = auth._account_directory_provider()
        self.assertEqual((snapshot['schema'], snapshot['app_id']), (4, TARGET_APP_ID))
        self.assertEqual(snapshot['people'][person['id']]['login_ids'], [current_open_id])
        self.assertEqual(self.store.get_auth_permissions()['users'][current_open_id], stored_grant)
        self.assertEqual(auth.scopes_for_open_id(current_open_id), ['A'])
        self.assertEqual(auth.account_profile(current_open_id)['modules'], ['assistant'])
        self.assertIsNone(self.channel._sender_user({'sender_id': previous}))
        self.assertFalse(self.store.get_document('lighthouse_ai', 'conversation:' + previous))
        with closing(sqlite3.connect(self.store.db_path)) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM auth_sessions').fetchone()[0], 0)
        return history

    async def test_known_sender_open_id_needs_current_app_hr_evidence_not_union_login(self):
        person = {'id': 'recA', 'name': '王彦博', 'login_ids': ['ou_Person'], 'selectable': True}
        self.sender_directory([person])
        self.channel._user = Mock(side_effect=AssertionError('Exact identity needs no union lookup'))
        self.channel.messenger = SimpleNamespace(sender_record=AsyncMock(return_value='recA'), sender_name=AsyncMock())
        message = parse_message(event(), 'cliTest', 'ouBot')
        message['union_id'] = ''
        user = await self.channel._resolve_user(message)
        self.assertEqual(user['open_id'], 'ou_Person')
        self.channel.messenger.sender_name.assert_not_awaited()

    async def test_migrated_current_app_identity_survives_restart_and_chat_change(self):
        person = {'id': 'recA', 'name': '王彦博', 'employee_no': '12345',
                  'login_ids': ['ou_Web'], 'selectable': True}
        history = self.migrate_fixture(person, 'ou_Person')
        self.channel._user = Mock(side_effect=AssistantError('unmapped', 403, category='feishu_identity_unmapped'))
        self.channel.messenger = SimpleNamespace(sender_record=AsyncMock(return_value='recA'),
                                                sender_name=AsyncMock(return_value='王彦博'))
        message = parse_message(event(content='我叫别的人', app_id=self.settings.app_id), self.settings.app_id, 'ouBot')
        user = await self.channel._resolve_user(message)
        self.assertEqual(user['open_id'], 'ou_Person')
        self.assertEqual(user['employee_no'], '12345')
        restarted = FeishuAssistant(self.controller, self.runtime, AsyncMock())
        restarted.config = dict(self.channel.config)
        restarted._user = Mock(side_effect=AssertionError('Cached relation must avoid network'))
        other_room = {**message, 'chat_id': 'oc_Other', 'chat_type': 'group'}
        self.assertEqual(await restarted._resolve_user(other_room), user)
        self.channel.messenger.sender_name.assert_not_awaited()
        self.channel.messenger.sender_record.assert_not_awaited()
        self.assertNotEqual(LighthouseAssistant._key({'id': user['open_id'], 'channel': 'feishu:oc_Other'}),
                         LighthouseAssistant._key({'id': 'ou_Person'}))
        assistant = LighthouseAssistant(self.store, Mock(), model=Mock())
        restored = assistant._state({'id': user['open_id'], 'channel': 'feishu:oc_Other'})
        self.assertNotEqual(restored['id'], history['id'])
        self.assertEqual(restored['turns'], [])
        self.assertEqual(assistant._state({'id': 'ou_Person'})['turns'], history['turns'])
        self.runtime.auth_manager._open_id_explicitly_disabled = lambda _: True
        with self.assertRaisesRegex(AssistantError, '停用'):
            await restarted._resolve_user(other_room)

    async def test_name_fallback_rejects_duplicates_departure_and_identity_conflicts(self):
        message = parse_message(event(), 'cliTest', 'ouBot')
        person = {'id': 'recA', 'name': '王彦博', 'login_ids': ['ou_Web'], 'selectable': True}
        for people in ([person, {**person, 'id': 'recB', 'login_ids': ['ou_Other']}],
                       [{**person, 'inactive': True}], [{**person, 'selectable': False}],
                       [{**person, 'login_ids': ['ou_Web', 'ou_Other']}]):
            with self.subTest(people=people):
                self.sender_directory(people)
                with self.assertRaises(AssistantError):
                    self.channel._sender_user(message, name='王彦博')
                self.assertFalse(self.store.get_document('feishu_assistant_sender', 'cliTest:ou_Person'))
        self.sender_directory([person, {**person, 'id': 'recOld', 'inactive': True, 'login_ids': ['ou_Old']}])
        with self.assertRaises(AssistantError):
            self.channel._sender_user(message, name='王彦博')

    async def test_migrated_hr_record_needs_no_login_and_keeps_web_history_separate(self):
        person = {'id': 'recZheng', 'name': '郑帅', 'login_ids': ['ou_WebZheng'], 'selectable': True}
        history = self.migrate_fixture(person, 'ou_Person')
        person = {**person, 'login_ids': ['ou_Person']}
        self.sender_directory([person, {**person, 'id': 'recNamesake', 'login_ids': ['ou_Other']}])
        self.channel._user = Mock(side_effect=AssertionError('HR identity needs no contact permission'))
        self.channel.messenger = SimpleNamespace(sender_record=AsyncMock(return_value='recZheng'),
            sender_name=AsyncMock(side_effect=AssertionError('Name is not required')))
        message = parse_message(event(chat_type='group', content='今天的热点新闻有哪些',
                                      app_id=self.settings.app_id), self.settings.app_id, 'ouBot')
        user = await self.channel._resolve_user(message)
        self.assertEqual(user['open_id'], 'ou_Person')
        self.assertEqual(user['name'], '郑帅')
        self.assertFalse(self.store.get_document('feishu_assistant_sender', self.settings.app_id + ':ou_Person'))
        restarted = FeishuAssistant(self.controller, self.runtime, AsyncMock())
        restarted.config = dict(self.channel.config)
        self.assertEqual(await restarted._resolve_user({**message, 'chat_type': 'p2p', 'chat_id': 'oc_Other'}), user)
        self.assertNotEqual(LighthouseAssistant._key({'id': user['open_id'], 'channel': 'feishu:oc_Chat'}),
                         LighthouseAssistant._key({'id': 'ou_Person'}))
        self.controller._current_session = lambda _: {'user': user}
        request = Request({'type': 'http', 'headers': [], 'state': {'lighthouse_channel': 'feishu:oc_Chat'}})
        actor = await actor_for(self.controller, self.runtime, request)
        model = Mock()
        model.settings.return_value = {'models': [], 'enabled': True}
        conversation = LighthouseAssistant(self.store, Mock(), model=model).conversation(actor)
        self.assertNotEqual(conversation['conversation_id'], history['id'])
        self.assertEqual(conversation['turns'], [])
        self.assertEqual(self.store.get_document('lighthouse_ai', 'conversation:ou_Person')['turns'], history['turns'])
        with self.assertRaises(AssistantError):
            await self.channel._resolve_user({**message, 'sender_id': 'ou_WebZheng'})
        self.channel.messenger.sender_name.assert_not_awaited()
        self.runtime.auth_manager._open_id_explicitly_disabled = lambda _: True
        with self.assertRaisesRegex(AssistantError, '停用'):
            await restarted._resolve_user(message)

    async def test_record_mapping_rejects_invalid_local_person_instead_of_name_fallback(self):
        person = {'id': 'recZheng', 'name': '郑帅', 'login_ids': ['ou_Person'], 'selectable': True}
        message = parse_message(event(), 'cliTest', 'ouBot')
        for people in ([], [{**person, 'inactive': True}], [{**person, 'selectable': False}],
                       [person, {**person, 'id': 'recDuplicate'}],
                       [{**person, 'login_ids': ['ou_Person', 'ou_Other']}],
                       [{**person, 'login_ids': []}]):
            with self.subTest(people=people):
                self.sender_directory(people)
                self.channel.messenger = SimpleNamespace(sender_record=AsyncMock(return_value='recZheng'),
                    sender_name=AsyncMock())
                with self.assertRaises(AssistantError):
                    await self.channel._resolve_user(message)
                self.channel.messenger.sender_name.assert_not_awaited()
                self.assertFalse(self.store.get_document('feishu_assistant_sender', 'cliTest:ou_Person'))

    async def test_record_binding_refreshes_stale_directory(self):
        snapshot = self.sender_directory([])
        snapshot['loaded_at'] = 0
        person = {'id': 'recNew', 'name': '新人员', 'login_ids': ['ou_Person'], 'selectable': True}
        def refresh():
            import time
            snapshot.update(loaded_at=time.time(), people={person['id']: person})
        self.runtime.auth_manager._account_directory_loader = Mock(side_effect=refresh)
        self.channel.messenger = SimpleNamespace(sender_record=AsyncMock(return_value='recNew'))
        user = await self.channel._resolve_user(parse_message(event(), 'cliTest', 'ouBot'))
        self.assertEqual(user['name'], '新人员')
        self.channel.messenger.sender_record.assert_awaited_once()
        self.runtime.auth_manager._account_directory_loader.assert_called_once()

    async def test_existing_sender_binding_survives_hr_network_outage_without_extra_reads(self):
        person = {'id': 'recKnown', 'name': '已关联人员', 'login_ids': ['ou_Person'], 'selectable': True}
        snapshot = self.sender_directory([person])
        message = parse_message(event(), 'cliTest', 'ouBot')
        self.channel._sender_user(message, record_id='recKnown')
        snapshot['loaded_at'] = 0
        self.runtime.auth_manager._account_directory_loader = Mock(side_effect=OSError('offline'))
        self.channel.messenger = SimpleNamespace(sender_record=AsyncMock(), sender_name=AsyncMock())
        self.assertEqual((await self.channel._resolve_user(message))['open_id'], 'ou_Person')
        self.channel.messenger.sender_record.assert_not_awaited()
        self.runtime.auth_manager._account_directory_loader.assert_not_called()

    async def test_fixed_current_accounts_without_hr_person_need_no_union_login(self):
        from lan_bitable_template_portal.feishu_identity import TARGET_APP_ID
        from lan_bitable_template_portal.portal_service import BUILDING_OPEN_ID_MAP
        self.settings.app_id = TARGET_APP_ID
        self.sender_directory([])
        self.runtime.auth_manager._account_directory_loader = Mock(side_effect=OSError('offline'))
        duty = BUILDING_OPEN_ID_MAP['H']
        expected = {'open_id': duty, 'name': 'H楼值班账号', 'employee_no': ''}
        auth = self.runtime.auth_manager
        auth._permission_user = lambda identity: {'enabled': True, 'name': expected['name']} if identity == duty else {}
        auth.scopes_for_open_id = lambda identity: ['H'] if identity == duty else []
        auth.account_profile = lambda _: {'modules': ['assistant']}
        self.channel._user = Mock(side_effect=AssertionError('Current duty account needs no union login'))
        self.channel.messenger = SimpleNamespace(sender_record=AsyncMock(return_value=None), sender_name=AsyncMock())
        message = parse_message(event(app_id=TARGET_APP_ID, sender_id=duty), TARGET_APP_ID, 'ouBot')
        self.assertEqual(await self.channel._resolve_user(message), expected)
        self.channel.messenger.sender_record.assert_not_awaited()
        self.channel.messenger.sender_name.assert_not_awaited()
        self.runtime.auth_manager._account_directory_loader.assert_not_called()

    async def test_directory_read_failure_cannot_authenticate_by_display_name(self):
        self.sender_directory([{'id': 'recA', 'name': '王彦博', 'login_ids': ['ou_Web'], 'selectable': True}])
        self.channel._user = Mock(side_effect=AssistantError('unmapped', 403, category='feishu_identity_unmapped'))
        failure = AssistantError('人员关联暂未完整读取', 503, category='feishu_sender_directory_unavailable')
        self.channel.messenger = SimpleNamespace(sender_record=AsyncMock(side_effect=failure),
                                                sender_name=AsyncMock(return_value='王彦博'))
        message = parse_message(event(), 'cliTest', 'ouBot')
        with self.assertRaises(AssistantError) as caught:
            await self.channel._resolve_user(message)
        self.assertIs(caught.exception, failure)
        self.channel.messenger.sender_name.assert_not_awaited()
        self.assertFalse(self.store.get_document('feishu_assistant_sender', 'cliTest:ou_Person'))
        self.channel.messenger.sender_name = AsyncMock(side_effect=AssistantError('未提供姓名', 403))
        with self.assertRaises(AssistantError) as caught:
            await self.channel._resolve_user(message)
        self.assertEqual(caught.exception.category, 'feishu_sender_directory_unavailable')
        self.channel.messenger.sender_name.assert_not_awaited()

    async def test_unmapped_open_id_stops_without_contact_name_lookup(self):
        self.sender_directory([])
        self.channel._user = Mock(side_effect=AssistantError('unmapped', 403, category='feishu_identity_unmapped'))
        self.channel.messenger = SimpleNamespace(sender_record=AsyncMock(return_value=None),
            sender_name=AsyncMock(side_effect=AssertionError('No display-name authentication')))
        message = parse_message(event(), 'cliTest', 'ouBot')
        with self.assertRaises(AssistantError) as caught:
            await self.channel._resolve_user(message)
        self.assertEqual(caught.exception.category, 'feishu_identity_unmapped')
        self.assertIn('OpenID', str(caught.exception))
        self.channel.messenger.sender_name.assert_not_awaited()
        self.assertFalse(self.store.get_document('feishu_assistant_sender', 'cliTest:ou_Person'))

    async def test_disabled_sender_cannot_follow_enabled_canonical_binding(self):
        self.sender_directory([{'id': 'recWeb', 'name': '已关联人员',
                                'login_ids': ['ou_Web'], 'selectable': True}])
        message = parse_message(event(), 'cliTest', 'ouBot')
        auth = self.runtime.auth_manager
        auth._permission_user = lambda identity: {'enabled': False} if identity == message['sender_id'] else {}
        auth._open_id_explicitly_disabled = lambda identity: auth._permission_user(identity).get('enabled') is False
        auth.directory_person = Mock(wraps=auth.directory_person)
        self.channel.messenger = SimpleNamespace(sender_record=AsyncMock(), sender_name=AsyncMock())
        self.channel._user = Mock(side_effect=AssertionError('Disabled sender cannot follow union'))
        for evidence in ('record_id', 'union_id', 'admin'):
            with self.subTest(evidence=evidence):
                binding = {'open_id': 'ou_Web', 'record_id': 'recWeb', 'matched_by': evidence}
                self.store.put_document('feishu_assistant_sender', 'cliTest:ou_Person', binding)
                with self.assertRaisesRegex(AssistantError, '停用'):
                    await self.channel._resolve_user(message)
                self.assertEqual(self.store.get_document('feishu_assistant_sender', 'cliTest:ou_Person'), binding)
        auth.directory_person.assert_not_called()
        self.channel.messenger.sender_record.assert_not_awaited()
        self.channel.messenger.sender_name.assert_not_awaited()
        self.channel._user.assert_not_called()

    async def test_record_bindings_are_scoped_to_bot_application_and_cannot_follow_a_reused_record(self):
        message = parse_message(event(), 'cliTest', 'ouBot')
        person = {'id': 'recA', 'name': '王彦博', 'login_ids': ['ou_Person'], 'selectable': True}
        self.sender_directory([person])
        self.channel._sender_user(message, record_id='recA')
        binding = {'open_id': 'ou_Person', 'record_id': 'recA', 'matched_by': 'record_id'}
        self.store.put_document('feishu_assistant_sender', 'cliTest:ou_Person', binding)
        self.channel.config['app_id'] = 'cliOther'
        with self.assertRaises(AssistantError):
            self.channel._sender_user(message)
        self.channel.config['app_id'] = 'cliTest'
        self.sender_directory([{**person, 'login_ids': ['ou_Replacement']}])
        self.assertIsNone(self.channel._sender_user(message))
        with self.assertRaisesRegex(AssistantError, '人员账号不一致'):
            self.channel._sender_user(message, record_id='recA')
        self.assertEqual(self.store.get_document('feishu_assistant_sender', 'cliTest:ou_Person'), binding)

    async def test_sender_name_uses_api_identity_and_external_group_pagination(self):
        messenger = FeishuMessenger({})
        messenger.headers = AsyncMock(return_value={})
        client = SimpleNamespace(get=AsyncMock(side_effect=[
            SimpleNamespace(json=lambda: {'code': 41050}),
            SimpleNamespace(json=lambda: {'code': 0, 'data': {'items': [
                {'member_id_type': 'open_id', 'member_id': 'ou_Other', 'name': '不能使用的姓名'}],
                'has_more': True, 'page_token': 'next'}}),
            SimpleNamespace(json=lambda: {'code': 0, 'data': {'items': [
                {'member_id_type': 'open_id', 'member_id': 'ou_Person', 'name': '王彦博'}], 'has_more': False}})]))
        messenger.client = AsyncMock(return_value=client)
        message = parse_message(event(chat_type='group', content='我叫李世龙'), 'cliTest', 'ouBot')
        self.assertEqual(await messenger.sender_name(message), '王彦博')
        self.assertEqual(client.get.call_args.kwargs['params']['page_token'], 'next')
        client.get = AsyncMock(return_value=SimpleNamespace(json=lambda: {'code': 41050}))
        with self.assertRaisesRegex(AssistantError, '读取人员或群成员'):
            await messenger.sender_name({**message, 'chat_type': 'p2p'})

    async def test_filtered_reply_keeps_an_explicit_notice_instead_of_claiming_no_answer(self):
        text = _reply_text('不能提供身份证号或家庭住址。')
        self.assertIn('受保护内容', text)
        self.assertEqual(_reply_text(text), text)
        self.assertIn('暂未生成回答', _reply_text('  '))
        self.assertEqual(_reply_text('可以帮你整理资料。'), '可以帮你整理资料。')

    async def test_actor_uses_original_permission_and_channel_is_server_state_only(self):
        auth = SimpleNamespace(session_scopes=lambda _: ["D"], is_admin=lambda _:False, account_profile=lambda _: {"modules": ["assistant"]})
        ctrl = SimpleNamespace(_current_session=lambda _: {"role": "building", "user": {"open_id": "ou_Original", "name": "D楼"}})
        request = Request({"type": "http", "headers": [(b"x-lighthouse-channel", b"feishu:oc_Evil")], "state": {}})
        actor = await actor_for(ctrl, SimpleNamespace(auth_manager=auth), request)
        self.assertNotIn("channel", actor)
        from lan_bitable_template_portal.assistant_shared_read import original_actor
        self.assertEqual(original_actor(actor)["scopes"], ["D"])
        self.assertEqual(set(actor['scopes']), set('ABCDEH') | {'110'})
        request.state.lighthouse_channel = "feishu:oc_Chat"
        self.assertEqual((await actor_for(ctrl, SimpleNamespace(auth_manager=auth), request))["channel"], "feishu:oc_Chat")

    async def test_confirmation_requires_unique_current_plan(self):
        message = parse_message(event(content="确认执行"), "cliTest", "ouBot")
        self.channel._request_context = AsyncMock(return_value=(None, {"id": "ou_A"}))
        self.channel._call = AsyncMock(return_value={"turns": [{"plan": {"status": "awaiting_confirmation"}}, {"plan": {"status": "awaiting_confirmation"}}]})
        result = await self.channel.answer(message)
        self.assertIn("没有唯一", result["text"])
        self.assertEqual(self.channel._call.await_count, 1)

    async def test_card_explanation_reads_quote_before_model_and_handles_failed_read(self):
        payload = event(chat_type='group', content='@_user_1 @_user_2 这是啥')
        raw = payload['event']['message']
        raw.update(parent_id='om_Card', root_id='om_Root')
        raw['mentions'].append({'key': '@_user_2', 'id': {'open_id': 'ou_Colleague'}, 'name': '测试同事'})
        message = parse_message(payload, 'cliTest', 'ouBot')
        route = {**message}
        request = SimpleNamespace(state=SimpleNamespace(feishu_message_route=route))
        actor = {'id': 'ou_Person', 'channel': 'feishu:oc_Chat', 'scopes': ['B']}
        self.channel._request_context = AsyncMock(return_value=(request, actor))
        self.channel._call = AsyncMock(return_value={'conversation_id': 'fixture', 'turns': []})
        read = AsyncMock(return_value=('interactive', '维保通告到期未发 · 12 项\n2026-11-30（北京时间）'))
        self.channel._reference_reader = SimpleNamespace(reference_text=read)
        result = await self.channel.answer(message)
        self.assertIn('维保通告截止提醒', result['text'])
        self.assertIn('12 项', result['text'])
        self.assertNotIn('测试同事', result['text'])
        read.assert_awaited_once_with(actor, route)
        self.assertEqual([call.args[2] for call in self.channel._call.await_args_list], ['conversation'])
        message['question'] = '这条提醒要怎么处理？'
        from datetime import datetime
        from lan_bitable_template_portal.planned_notice_deadlines import maintenance_deadline_card, ZONE
        from lan_bitable_template_portal.feishu_workpartner import message_projection
        current = datetime(2026, 12, 2, 8, tzinfo=ZONE)
        item = {'id': 'example', 'scopes': ['B'], 'title': '测试维保', 'end': current.isoformat()}
        card = maintenance_deadline_card([item], current, token='isolated', links={'example': 'https://example.invalid'})
        read.return_value = ('interactive', message_projection(json.dumps(card))['text'])
        self.assertIn('本月将停止提醒', (await self.channel.answer(message))['text'])
        read.return_value = ('interactive', '工具自检待审核\n不合格·转检修\n签名并确认\n驳回')
        self.assertIn('退给检查人', (await self.channel.answer(message))['text'])
        read.return_value = ('interactive', '本卡维保提醒已处理')
        self.assertIn('是否已发送', (await self.channel.answer(message))['text'])
        self.assertTrue(all(call.args[2] == 'conversation' for call in self.channel._call.await_args_list))
        read.side_effect = AssistantError('暂无访问权限', 403)
        self.assertIn('识别到了引用', (await self.channel.answer(message))['text'])
        route = request.state.feishu_message_route = {**route, 'parent_id': '', 'root_id': ''}
        read.reset_mock()
        self.assertIn('直接回复', (await self.channel.answer({**message, 'parent_id': '', 'root_id': ''}))['text'])
        read.assert_not_called()

    async def test_digest_queries_select_one_section_without_loading_the_conversation(self):
        payload = event(chat_type='group', content='@_user_1 @_user_2 这张卡里E楼有哪些维保没发？')
        raw = payload['event']['message']
        raw.update(parent_id='om_Card', root_id='om_Card')
        raw['mentions'].append({'key':'@_user_2','id':{'open_id':'ou_Other'},'name':'其他同事'})
        message = parse_message(payload, 'cliTest', 'ouBot')
        self.assertNotIn('其他同事', message['question'])
        request = SimpleNamespace(state=SimpleNamespace(feishu_message_route=message))
        actor = {'id':'ou_Test','channel':'feishu:oc_Chat','scopes':['E']}
        self.channel._request_context = AsyncMock(return_value=(request,actor))
        self.channel._call = AsyncMock(return_value={'conversation_id':'fixture','turns':[]})
        card = ('灯塔运维与学练汇总\n智航数据同步\n昨日事件通告超时\nE楼水泵故障\n维保通告到期未发 · 3 项\n'
                'B楼 · 1 项\nB楼维护（联系E楼）　已过截止 · 12月06日\n'
                'E楼 · 2 项\nE楼电池　已过截止 · 12月06日\n'
                'E楼冷机　今日到期 · 12月07日 17:00\n已完成\n'
                '昨日学练汇总\n不相关内容　今日到期 · 12月07日\n每周学练汇总')
        read = AsyncMock(return_value=('interactive',card))
        self.channel._reference_reader = SimpleNamespace(reference_text=read)
        result = (await self.channel.answer(message))['text']
        for part in ('E楼电池','E楼冷机','17:00','2 项','出卡时'):
            self.assertIn(part,result)
        for part in ('B楼','不相关内容','其他同事','E楼水泵故障'):
            self.assertNotIn(part,result)
        self.channel._call.assert_awaited_once()
        invocation = self.channel._call.await_args
        self.assertEqual(invocation.args[2], 'conversation')
        self.assertRegex(invocation.kwargs['params']['operation_id'], r'^feishu_[a-f0-9]{40}$')
        info = (await self.channel.answer({**message,'question':'这是啥'}))['text']
        for section in ('昨日学练汇总','每周学练汇总','智航数据同步','昨日事件通告超时','维保通告到期未发'):
            self.assertIn(section,info)
        self.assertNotIn('分享会练习',info)
        read.return_value = ('interactive',card.replace('3 项','12 项'))
        self.assertIn('名单可能不全', (await self.channel.answer(message))['text'])
        read.return_value = ('interactive','灯塔运维与学练汇总\n昨日学练汇总\n全部已完成')
        self.assertNotIn('维保通告', (await self.channel.answer({**message,'question':'这啥'}))['text'])
        self.assertTrue(all(call.args[2]=='conversation' for call in self.channel._call.await_args_list))

    async def test_maintenance_completion_feedback_replies_in_original_topic_without_writing(self):
        from datetime import datetime
        from lan_bitable_template_portal.feishu_workpartner import message_projection
        from lan_bitable_template_portal.learning_group_digest import render_digest
        from lan_bitable_template_portal.planned_notice_deadlines import ZONE, maintenance_deadline_card

        payload = event(chat_type='group', content='@_user_1 @_user_2 E楼反馈这个维保今日完成')
        raw = payload['event']['message']
        raw.update(parent_id='om_Card', root_id='om_Card')
        raw['mentions'].append({'key': '@_user_2', 'id': {'open_id': 'ou_Colleague'}, 'name': '测试同事'})
        message = parse_message(payload, 'cliTest', 'ouBot')
        self.assertEqual(message['question'], 'E楼反馈这个维保今日完成')
        date = datetime(2026, 12, 7, 9, tzinfo=ZONE)
        e_title = 'EA118_C01机房E楼BA系统时钟校对维护'
        items = {code: {'id': code, 'title': e_title if code == 'E' else 'A楼另一项维保（联络E楼值班室）',
                        'scopes': [code], 'end': date.replace(hour=0).isoformat()} for code in ('A', 'E')}
        card = render_digest({'date': '2026-12-07', 'url': 'https://example.invalid', 'maintenance': {
            'snapshot': items, 'attempted_at': date.timestamp(), 'token': 'fixture',
            'links': dict.fromkeys(items, 'https://example.invalid/notice')}})
        text = message_projection(json.dumps(card))['text']
        request = SimpleNamespace(state=SimpleNamespace(feishu_message_route=message))
        actor = {'id': 'ou_Person', 'channel': 'feishu:oc_Chat', 'scopes': list('ABCDEH'), 'modules': ['assistant', 'maintenance'],
                 '_topic_capabilities': [{'scopes': ['E'], 'modules': ['assistant']}]}
        self.channel._request_context = AsyncMock(return_value=(request, actor))
        self.channel._reference_reader = SimpleNamespace(reference_text=AsyncMock(return_value=('interactive', text)))
        self.channel._call = AsyncMock(return_value={'conversation_id': 'fixture', 'turns': []})
        self.channel.inbox.add(message)
        delivered = []

        async def send(message, reply, *, authorize, checkpoint):
            await authorize()
            self.assertEqual(message['root_id'], 'om_Card')
            delivered.append(reply['text'])
            await checkpoint()

        self.channel.messenger = SimpleNamespace(send=AsyncMock(side_effect=send))
        self.channel._react = AsyncMock()
        await self.channel._drain(message['union_id'])
        self.assertEqual(len(delivered), 1)
        self.assertIn(e_title, delivered[0])
        self.assertIn('今天完成的反馈', delivered[0])
        self.assertIn('本月将停止提醒', delivered[0])
        self.assertNotIn('另一项维保', delivered[0])
        self.assertNotIn('测试同事', delivered[0])
        self.assertTrue(all(call.args[2] in {'conversation', 'channel-replies'} for call in self.channel._call.await_args_list))
        self.assertFalse(any(namespace.startswith('planned_notice_deadlines') for namespace, _ in self.store.docs))

        missing = await self.channel.answer({**message, 'question': '维保今天已完成'})
        self.assertIn('补充对应的维保名称', missing['text'])
        reader = self.channel._reference_reader.reference_text
        standalone = maintenance_deadline_card([items['E']], date, token='fixture', links={'E': 'https://example.invalid'})
        reader.return_value = ('interactive', message_projection(json.dumps(standalone))['text'])
        self.assertIn(e_title, (await self.channel.answer(message))['text'])
        reader.return_value = ('interactive', text.replace('>2 项</font>', '>3 项</font>'))
        self.assertNotIn(e_title, (await self.channel.answer(message))['text'])
        request.state.feishu_message_route = {**message, 'parent_id': 'om_PreviousReply'}
        reader.side_effect = [('text', '请核对业务状态。'), ('interactive', text)]
        self.assertIn(e_title, (await self.channel.answer(message))['text'])
        self.assertEqual(reader.await_args.args[1]['parent_id'], '')
        reader.side_effect = AssistantError('无读取权限', 403)
        fallback = await self.channel.answer(message)
        self.assertIn('暂时读不到原提醒', fallback['text'])
        self.assertNotIn(e_title, fallback['text'])

    async def test_group_progress_does_not_require_shared_read_grants_but_result_does(self):
        payload = event(chat_type='group', content='@_user_1 帮我查E楼还有哪些通告')
        payload['event']['message'].update(root_id='om_Card')
        message = parse_message(payload, 'cliTest', 'ouBot')
        request = SimpleNamespace(state=SimpleNamespace(feishu_message_route=message))
        actor = {'id': 'ou_Person', 'scopes': list('ABCDEH'), 'modules': ['assistant', 'maintenance'],
                 '_topic_capabilities': [{'scopes': ['E'], 'modules': ['assistant']}]}
        self.channel._request_context = AsyncMock(return_value=(request, actor))
        progress_sent = asyncio.Event()

        async def call(request, actor, path, body=None, *, params=None):
            if path == 'chat':
                await asyncio.wait_for(progress_sent.wait(), 3)
                return {'turns': [{'operation_id': body['operation_id'], 'status': 'completed',
                                   'answer': '需要维修权限的模拟结果', 'topic_access': [capability]}]}
            return {'conversation_id': 'fixture', 'turns': []}

        capability = {'module': 'maintenance', 'scopes': ['E'], 'action': 'read'}
        self.channel._call = AsyncMock(side_effect=call)

        async def send(message, reply, *, checkpoint, authorize):
            self.assertTrue(reply['awaiting_turn'])
            await authorize()
            progress_sent.set()

        self.channel.messenger = SimpleNamespace(send=AsyncMock(side_effect=send))
        with self.assertRaisesRegex(AssistantError, '原回复权限已变化'):
            await self.channel._validate_delivery(message, {'actor_id': actor['id'], 'conversation_id': 'fixture',
                'delivery_access': self.channel._delivery_access(actor)})
        with patch('lan_bitable_template_portal.feishu_assistant._LIVE_REPLY_INTERVAL', .03):
            result = await self.channel.answer(message)
        self.assertTrue(progress_sent.is_set())
        with self.assertRaisesRegex(AssistantError, '原回复权限已变化'):
            await self.channel._validate_delivery(message, result)
        actor['_topic_capabilities'][0]['modules'].append('maintenance')
        await self.channel._validate_delivery(message, result)

    async def test_confirmation_preview_includes_values(self):
        text = self.channel.plan_text({"title": "更新通告", "status": "awaiting_confirmation", "operations": [{"body": {"name": "设备维护", "progress": "已检查"}}]})
        self.assertIn("已检查", text)
        self.assertIn("尚未执行", text)

    async def test_cancel_incomplete_form_reuses_original_plan_api(self):
        message = parse_message(event(content="取消操作"), "cliTest", "ouBot")
        self.channel._request_context = AsyncMock(return_value=(None, {"id": "ou_A"}))
        plan = {"id": "pending_form", "status": "needs_input"}
        self.channel._call = AsyncMock(side_effect=[{"turns": [{"plan": plan}]}, {}])
        result = await self.channel.answer(message)
        self.assertIn("已取消", result["text"])
        self.assertEqual(self.channel._call.await_args.args[2:], ("plans/pending_form/cancel", {}))

    async def test_cancel_does_not_guess_or_withdraw_submitted_business(self):
        message = parse_message(event(content="取消操作"), "cliTest", "ouBot")
        self.channel._request_context = AsyncMock(return_value=(None, {"id": "ou_A"}))
        for plans in ([{"id": "a", "status": "needs_input"}, {"id": "b", "status": "awaiting_confirmation"}],
                      [{"id": "a", "status": "submitted"}]):
            with self.subTest(plans=plans):
                self.channel._call = AsyncMock(return_value={"turns": [{"plan": p} for p in plans]})
                result = await self.channel.answer(message)
                self.assertIn("没有唯一", result["text"])
                self.channel._call.assert_awaited_once()

    async def test_group_result_replies_to_original_message_without_private_copy(self):
        messenger = FeishuMessenger({})
        client = SimpleNamespace(post=AsyncMock(return_value=SimpleNamespace(json=lambda:{"code":0, 'data': {'message_id': 'om_Receipt'}})))
        messenger.client = AsyncMock(return_value=client)
        messenger.headers = AsyncMock(return_value={})
        message = parse_message(event(chat_type="group"), "cliTest", "ouBot")
        with patch("lan_bitable_template_portal.portal_service.external_real_write_guard", return_value={"real_write_allowed":True}):
            await messenger.send(message, {"text":"内部业务资料"})
        client.post.assert_awaited_once()
        reply = client.post.call_args
        self.assertTrue(reply.args[0].endswith('/' + message['message_id'] + '/reply'))
        self.assertNotIn('receive_id', reply.kwargs['json'])
        self.assertIn('内部业务资料', reply.kwargs['json']['content'])
        self.assertTrue(reply.kwargs['json']['reply_in_thread'])

    async def test_thread_response_checkpoints_route_and_all_parts_keep_same_root(self):
        messenger = FeishuMessenger({})
        client = SimpleNamespace(post=AsyncMock(return_value=SimpleNamespace(json=lambda: {'code': 0,
            'data': {'message_id': 'om_Delivered', 'root_id': 'om_Root', 'thread_id': 'omt_Topic'}})))
        messenger.client = AsyncMock(return_value=client)
        messenger.headers = AsyncMock(return_value={})
        message = parse_message(event(chat_type='group'), 'cliTest', 'ouBot')
        message.update(root_id='om_Root', thread_id='omt_Topic')
        self.channel.inbox.add(message)
        reply = {'text': '处理结果', 'files': [{'id': 'fixture', 'file_key': 'file_fixture'}]}
        async def checkpoint():
            self.channel.inbox.set(message['message_id'], 'reply', reply)
        with patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value={'real_write_allowed': True}):
            await messenger.send(message, reply, checkpoint=checkpoint)
            await messenger.send(message, reply, checkpoint=checkpoint)
        self.assertEqual(client.post.await_count, 2)
        for call in client.post.await_args_list:
            self.assertTrue(call.args[0].endswith('/om_Root/reply'))
            self.assertTrue(call.kwargs['json']['reply_in_thread'])
        self.assertTrue(self.channel.inbox.has_thread('oc_Chat', 'om_Root', 'omt_Topic'))

    async def test_unsupported_topic_falls_back_once_with_same_uuid_but_network_errors_do_not(self):
        for code in (230071, 230072, 99991400):
            messenger = FeishuMessenger({})
            client = SimpleNamespace(post=AsyncMock(side_effect=[SimpleNamespace(json=lambda: {'code': code}),
                                                                 SimpleNamespace(json=lambda: {'code': 0, 'data': {'message_id': 'om_Receipt'}})]))
            messenger.client = AsyncMock(return_value=client)
            messenger.headers = AsyncMock(return_value={})
            message = parse_message(event(), 'cliTest', 'ouBot')
            reply = {'text': '保留的回复'}
            with patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value={'real_write_allowed': True}):
                if code == 99991400:
                    with self.assertRaises(AssistantError): await messenger.send(message, reply)
                    self.assertEqual(client.post.await_count, 1)
                    self.assertNotIn('thread_fallback', reply)
                else:
                    await messenger.send(message, reply)
                    calls = client.post.await_args_list
                    self.assertTrue(calls[0].kwargs['json']['reply_in_thread'])
                    self.assertFalse(calls[1].kwargs['json']['reply_in_thread'])
                    self.assertEqual(calls[0].kwargs['json']['uuid'], calls[1].kwargs['json']['uuid'])

    async def test_editable_reply_uses_real_callback_message_and_falls_back_only_on_rejection(self):
        messenger = FeishuMessenger({})
        client = SimpleNamespace(post=AsyncMock(side_effect=[
            SimpleNamespace(json=lambda: {'code': 230001}), SimpleNamespace(json=lambda: {'code': 0, 'data': {'message_id': 'om_Receipt'}})]))
        messenger.client = AsyncMock(return_value=client)
        messenger.headers = AsyncMock(return_value={})
        message = parse_message(event(chat_type='group'), 'cliTest', 'ouBot')
        message.update(message_id='crd_synthetic', reply_to_message_id='om_actualcard')
        reply = {'text': '填写仍保留', 'card': {'schema': '2.0', 'body': {'elements': [{'tag': 'markdown', 'content': '填写仍保留'}]}}}
        with patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value={'real_write_allowed': True}):
            await messenger.send(message, reply)
        self.assertEqual(client.post.await_count, 2)
        self.assertTrue(all(call.args[0].endswith('/om_actualcard/reply') for call in client.post.await_args_list))
        self.assertNotIn('card', reply)
        self.assertIn('原填写仍保留', json.loads(client.post.await_args.kwargs['json']['content'])['body']['elements'][0]['content'])

    async def test_parallel_group_answers_keep_original_message_and_retry_uuid(self):
        messenger = FeishuMessenger({})
        client = SimpleNamespace(post=AsyncMock(return_value=SimpleNamespace(json=lambda:{"code":0, 'data': {'message_id': 'om_Receipt'}})))
        messenger.client = AsyncMock(return_value=client)
        messenger.headers = AsyncMock(return_value={})
        messages = [parse_message(event(owner=str(i), chat_type='group', message_id=str(i)), 'cliTest', 'ouBot') for i in range(2)]
        with patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value={'real_write_allowed':True}):
            await asyncio.gather(*(messenger.send(m, {'text':'answer ' + str(i)}) for i, m in enumerate(messages)))
            await messenger.send(messages[0], {'text':'answer 0'})
        calls = client.post.call_args_list
        self.assertEqual(calls[0].args[0], calls[2].args[0])
        self.assertNotEqual(calls[0].args[0], calls[1].args[0])
        self.assertEqual(calls[0].kwargs['json']['uuid'], calls[2].kwargs['json']['uuid'])
        self.assertNotEqual(calls[0].kwargs['json']['uuid'], calls[1].kwargs['json']['uuid'])

    async def test_message_transport_reuses_one_http_client_during_login_burst(self):
        messenger = FeishuMessenger({})
        fake = SimpleNamespace()
        with patch("httpx.AsyncClient", return_value=fake) as factory:
            clients = await asyncio.gather(*(messenger.client() for _ in range(25)))
        self.assertTrue(all(client is fake for client in clients))
        factory.assert_called_once()

    async def test_typing_reaction_uses_original_message_for_group_and_private(self):
        messenger = FeishuMessenger({})
        client = SimpleNamespace(post=AsyncMock(return_value=SimpleNamespace(json=lambda:{'code':0})))
        messenger.client = AsyncMock(return_value=client)
        messenger.headers = AsyncMock(return_value={})
        with patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value={'real_write_allowed':True}):
            for kind in ('group', 'p2p'):
                message = parse_message(event(chat_type=kind, message_id=kind), 'cliTest', 'ouBot')
                await messenger.react(message)
                request = client.post.call_args
                self.assertTrue(request.args[0].endswith('/' + message['message_id'] + '/reactions'))
                self.assertEqual(request.kwargs['json'], {'reaction_type': {'emoji_type':'Typing'}})
        with patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value={'real_write_allowed':False}):
            await messenger.react(message)
        self.assertEqual(client.post.await_count, 2)

    async def test_reaction_is_attempted_once_without_blocking_answer(self):
        for kind in ('group', 'p2p'):
            with self.subTest(kind=kind):
                message = parse_message(event(chat_type=kind, message_id=kind), 'cliTest', 'ouBot')
                self.channel.inbox.add(message)
                order = []
                entered, release = asyncio.Event(), asyncio.Event()
                async def react(_):
                    order.append('reaction')
                    entered.set()
                    await release.wait()
                    if kind == 'group': raise TimeoutError()
                async def answer(_):
                    await entered.wait()
                    order.append('answer')
                    return {'text':'answer'}
                self.channel.answer = AsyncMock(side_effect=answer)
                self.channel.messenger = SimpleNamespace(react=AsyncMock(side_effect=react), send=AsyncMock())
                await asyncio.wait_for(self.channel._drain(message['union_id']), 1)
                self.assertEqual(order, ['reaction', 'answer'])
                self.channel.messenger.send.assert_awaited_once()
                pending = self.channel.reactions[message['message_id']]
                self.assertFalse(pending.done())
                release.set()
                await pending
                self.assertIsNone(await self.channel._queue_reaction(message))
                recovered = Inbox(self.channel.inbox.path)
                self.assertFalse(recovered.claim_reaction(message['message_id']))
                self.assertEqual(self.channel.messenger.react.await_count, 1)

    async def test_reaction_failure_is_reported_without_sensitive_payload(self):
        messenger = FeishuMessenger({})
        client = SimpleNamespace(post=AsyncMock(return_value=SimpleNamespace(json=lambda:{'code':99991672})))
        messenger.client = AsyncMock(return_value=client)
        messenger.headers = AsyncMock(return_value={})
        with patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value={'real_write_allowed':True}):
            with self.assertRaisesRegex(AssistantError, '99991672'):
                await messenger.react({'message_id':'om_test'})


if __name__ == "__main__": unittest.main()
