"""Synthetic database, plan source and Feishu transport for the combined group card."""
import asyncio
import copy
import datetime as dt
import json
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock, patch

from bin import test_planned_notice_deadlines as plan_fixtures
from lan_bitable_template_portal import learning as core, learning_group_digest as group
from lan_bitable_template_portal import learning_daily_report as daily, learning_engagement as engagement
from lan_bitable_template_portal import planned_notice_deadlines as deadlines


class GroupDigestTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(); self.addCleanup(temp.cleanup)
        self.service = core.LearningService(temp.name, get_portal_url=lambda: 'https://fixture.invalid')
        self.service._restored = True
        self.plans = plan_fixtures.DeadlineTests()
        self.plans.setUp(); self.addCleanup(self.plans.doCleanups)
        self.plans.current = dt.datetime(2026, 12, 7, 9, 0, 10, tzinfo=core.TZ)
        self.plans.advance(0)
        self.runtime = SimpleNamespace(service=self.plans.service, state_store=self.plans.store,
                                       auth_manager=self.plans.auth, learning_service=self.service)
        self.digest = group.GroupDigest(self.runtime, self.service)
        self.service._group_digest_enabled = True
        self.send = Mock(side_effect=self.receipt)
        self.digest.deliver = self.send
        self.put('settings', dict(core.DEFAULT_SETTINGS, id='main', enabled=True, weekly_report_enabled=True))
        self.daily_report = {k: [] for k in ('completed', 'unfinished', 'failed', 'unverified', 'question_issues')}
        self.daily_report.update(date='2026-12-06', question_problem_count=0)
        self.guard = Mock(return_value={'real_write_allowed': True, 'mock_external': False})
        patches = (patch.object(core, 'now', side_effect=lambda: self.plans.current),
                   patch.object(deadlines, 'now', side_effect=lambda: self.plans.current),
                   patch('lan_bitable_template_portal.portal_service.external_real_write_guard', self.guard),
                   patch('lan_bitable_template_portal.learning_shift_storage.current_directory', return_value=({}, True, 'cli_fixture')),
                   patch.object(daily, 'collect', side_effect=lambda *args: copy.deepcopy(self.daily_report)))
        for override in patches:
            override.start(); self.addCleanup(override.stop)

    def put(self, kind, document):
        with self.service.transaction() as conn:
            self.service._put(kind, document['id'], document, conn, False)

    def receipt(self, job):
        return {'chat_id': group.WEEKLY_CHAT_ID, 'message_id': 'om_fixture', 'message_uuid': job['uuid'],
                'sender_app_id': 'cli_fixture', 'delivery_channel': 'agent', 'ok': True}

    def batch(self, identity, published_at, title):
        batch = {'id': identity, 'status': 'published', 'title': title, 'published_at': published_at,
                 'participants': [{'open_id': 'ou_member'}], 'questions': [{'id': 'q1', 'type': 'single'}]}
        self.put('sharing_batch', batch)
        self.put('sharing_attempt', {'id': identity + ':member', 'batch_id': identity, 'open_id': 'ou_member',
            'submitted_at': '2026-12-05T15:00:00+08:00', 'question_ids': ['q1'], 'correct': 1})

    def add_content(self, *, sharing=True):
        self.plans.plan('recFixture', scopes=['E'], 计划结束维护时间='2026-12-07 18:30')
        self.daily_report['completed'] = [{'person_id': 'p1'}]
        self.put('engagement', {'id': 'week:2026-11-30:summary:group', 'kind': 'weekly_summary', 'audience': 'group',
             'status': 'pending', 'date': '2026-11-30', 'end': '2026-12-06',
             'items': [{'answered': 5, 'choices': 4, 'correct': 3}], 'due_at': self.plans.current.timestamp()})
        self.batch('old', '2026-11-29T15:59:59Z', '跨周旧分享会')
        if sharing:
            self.batch('new', '2026-11-29T16:00:00Z', '本周发布分享会')

    def tick(self):
        self.digest.tick(self.plans.current)
        return self.service._get('local', group.digest_key(self.plans.current.date().isoformat()))

    def test_one_card_all_sections_and_completion_keeps_learning(self):
        self.add_content()
        self.assertIsNone(self.digest.tick(self.plans.current.replace(hour=8)))
        self.send.assert_not_called()
        receipt = self.tick()
        self.assertEqual(receipt['status'], 'sent')
        card = receipt['card']
        raw = json.dumps(card, ensure_ascii=False)
        for phrase in ('维保通告到期未发', '昨日学练汇总', '每周学练汇总', '本周发布分享会', '75%'):
            self.assertIn(phrase, raw)
        self.assertNotIn('跨周旧分享会', raw)
        self.assertNotIn('个人正确率分布', raw)
        values = [e['columns'][1]['elements'][0]['value'] for e in card['body']['elements']
                  if e.get('tag') == 'column_set' and len(e['columns']) == 3]
        self.assertEqual(len(values), 1)
        sender = deadlines.BUILDING_OPEN_ID_MAP['E']
        payload = {'header': {'event_type': 'card.action.trigger', 'app_id': 'cli_fixture'},
                   'event': {'context': {'open_message_id': 'om_unsafe', 'open_chat_id': group.WEEKLY_CHAT_ID},
                             'operator': {'open_id': sender}, 'action': {'value': values[0]}}}
        with self.assertRaises(ValueError):
            deadlines.complete_from_card(self.runtime, payload, 'cli_fixture')
        payload['event']['context']['open_message_id'] = 'om_fixture'
        updated = json.dumps(deadlines.complete_from_card(self.runtime, payload, 'cli_fixture')['card'], ensure_ascii=False)
        self.assertNotIn('recFixture', updated)
        self.assertIn('昨日学练汇总', updated)
        self.assertIn('本周发布分享会', updated)
        self.assertEqual(self.service._get('sharing_delivery', 'weekly:2026-11-30:group')['message_id'], 'om_fixture')
        self.assertEqual(self.service._get('engagement', 'daily-report:2026-12-06')['message_id'], 'om_fixture')
        self.assertEqual(self.service._get('engagement', 'week:2026-11-30:summary:group')['message_id'], 'om_fixture')
        self.tick()
        self.send.assert_called_once()

    def test_no_sharing_section_or_button_outside_publication_week(self):
        self.add_content(sharing=False)
        raw = json.dumps(self.tick()['card'], ensure_ascii=False)
        self.assertIn('每周学练汇总', raw)
        self.assertNotIn('分享会练习', raw)
        self.assertNotIn('tab=sharing', raw)
        self.assertIsNone(self.service._get('sharing_delivery', 'weekly:2026-11-30:group'))

    def test_weekday_shows_only_due_daily_sections_even_when_weeklies_were_never_sent(self):
        self.add_content()
        self.plans.advance(24 * 60)
        self.daily_report['date'] = '2026-12-07'
        self.plans.plan('recToday', 计划结束维护时间='2026-12-08 18:30')
        self.plans.plan('recTomorrow', 计划结束维护时间='2026-12-09 09:00')
        with patch.object(self.digest, 'sharing', side_effect=AssertionError('周二不读取分享会周报')) as sharing:
            raw = json.dumps(self.tick()['card'], ensure_ascii=False)
        sharing.assert_not_called()
        self.assertIn('昨日学练汇总', raw)
        self.assertIn('recToday', raw)
        for omitted in ('每周学练汇总', '分享会练习', 'tab=sharing', 'recFixture', 'recTomorrow'):
            self.assertNotIn(omitted, raw)
        self.assertEqual(self.service._get('engagement', 'week:2026-11-30:summary:group')['status'], 'pending')

    def test_monday_trigger_uses_beijing_nine_even_when_clock_is_utc(self):
        self.add_content()
        utc_tick = self.plans.current.astimezone(dt.timezone.utc)
        self.digest.tick(utc_tick - dt.timedelta(seconds=11))
        self.send.assert_not_called()
        self.digest.tick(utc_tick)
        self.send.assert_called_once()
        self.assertIn('每周学练汇总', json.dumps(self.send.call_args.args[0]['card'], ensure_ascii=False))

    def test_legacy_weekday_card_is_rebuilt_only_before_transport_claim(self):
        self.plans.advance(24 * 60)
        day = self.plans.current.date().isoformat()
        self.daily_report.update(date='2026-12-07', completed=[{'person_id': 'p1'}])
        job = {'id': group.digest_key(day), 'date': day, 'status': 'pending', 'app_id': 'cli_fixture',
               'url': 'https://fixture.invalid', 'uuid': 'old-uuid', 'attempted_at': self.plans.current.timestamp(),
               'card': {'old_payload': True}, 'daily': self.daily_report, 'weekly': {}, 'sharing': {}}
        route = group.PublicFeishuSender.route_key(group.WEEKLY_CHAT_ID, 'chat_id', job['uuid'])
        self.plans.store.put_document('feishu_public_delivery', route, {'status': 'posting'})
        self.put('local', job)
        self.assertEqual(self.tick()['status'], 'needs_review')
        self.send.assert_not_called()

        self.put('local', {**job, 'uuid': 'not-claimed'})
        sent = self.tick()
        self.assertEqual(sent['status'], 'sent')
        self.assertNotIn('weekly', sent)
        self.assertNotIn('sharing', sent)
        self.assertIn('昨日学练汇总', json.dumps(sent['card'], ensure_ascii=False))
        self.send.assert_called_once()

    def test_empty_unknown_or_mocked_sources_do_not_send(self):
        self.batch('outside', '2026-11-29T15:59:59Z', '旧分享会')
        self.daily_report.update(roster_unavailable=True, unverified=[{'reason': '排班快照缺失'}])
        self.tick()
        self.plans.advance(10)
        self.assertNotIn('card', self.tick())
        self.add_content()
        self.plans.advance()
        self.guard.return_value['mock_external'] = True
        self.tick()
        self.send.assert_not_called()

    def test_retry_after_restart_reuses_frozen_payload_and_uuid(self):
        self.add_content()
        self.send.side_effect = TimeoutError
        first = self.tick()
        self.assertEqual(first['status'], 'pending')
        self.assertEqual(self.service._get('engagement', 'daily-report:2026-12-06')['status'], 'group_reserved')
        self.daily_report['completed'].clear()
        self.plans.records.clear()
        self.plans.advance()
        restarted = group.GroupDigest(self.runtime, self.service)
        restarted.deliver = Mock(side_effect=self.receipt)
        self.digest = restarted
        sent = self.tick()
        self.assertEqual((sent['uuid'], sent['card']), (first['uuid'], first['card']))
        self.assertEqual(sent['status'], 'sent')
        self.tick()
        restarted.deliver.assert_called_once()

    def test_uncertain_delivery_past_dedup_window_is_not_replayed(self):
        self.add_content()
        self.send.side_effect = TimeoutError
        first = self.tick()
        route = group.PublicFeishuSender.route_key(group.WEEKLY_CHAT_ID, 'chat_id', first['uuid'])
        self.plans.store.put_document('feishu_public_delivery', route, {'status': 'posting'})
        self.plans.advance(51)
        self.assertEqual(self.tick()['status'], 'needs_review')
        self.send.assert_called_once()

    def test_ignores_sections_already_attempted_by_old_sender(self):
        self.add_content()
        state = {'date': '2026-12-07', 'group_delivery': {'attempted_at': self.plans.current.timestamp()}}
        self.plans.store.put_document(deadlines.NS, state['date'], state)
        self.put('engagement', {'id': 'daily-report:2026-12-06', 'date': '2026-12-06', 'status': 'sent'})
        weekly = 'week:2026-11-30:summary:group'
        self.put('engagement', {'id': 'weekly-card:' + group.weekly_ticket_key(weekly, group.WEEKLY_CHAT_ID),
                                 'attempted_at': self.plans.current.timestamp()})
        self.put('sharing_delivery', {'id': 'weekly:2026-11-30:group', 'date': '2026-11-30', 'kind': 'weekly',
                                       'status': 'pending', 'failures': 1, 'reports': []})
        self.assertNotIn('card', self.tick())
        self.send.assert_not_called()

    def test_personal_reminders_continue_when_group_moves(self):
        self.plans.plan(计划结束维护时间='2026-12-07 18:30')
        self.plans.worker.tick()
        self.plans.sender.assert_called_once()
        self.assertEqual(self.plans.recipients(), [deadlines.BUILDING_OPEN_ID_MAP['A']])
        self.add_content()
        with patch.object(engagement, 'duty_recipients', return_value={}), patch.object(
                engagement, 'repeated_reminders', return_value=({}, set())), patch.object(
                engagement, 'enqueue_weekly'), patch.object(daily, 'send_due') as legacy:
            engagement.send_due(self.service, self.plans.current)
        legacy.assert_not_called()
        self.assertEqual(self.service._get('engagement', 'week:2026-11-30:summary:group')['status'], 'pending')


class GroupTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_uses_original_group_and_one_lighthouse_app(self):
        runtime = SimpleNamespace(feishu_public_sender=SimpleNamespace(loop=asyncio.get_running_loop()))
        digest = group.GroupDigest(runtime, MagicMock())
        card = {'schema': '2.0', 'body': {'elements': []}}
        with patch.object(group, 'send_agent_message', new_callable=AsyncMock) as send:
            send.return_value = {'message_id': 'om_fixture'}
            receipt = await asyncio.to_thread(digest.deliver, {'card': card, 'uuid': 'uuid-fixture', 'app_id': 'cli_fixture'})
        send.assert_awaited_once_with(runtime, group.WEEKLY_CHAT_ID, card, receive_id_type='chat_id',
                                     message_uuid='uuid-fixture', expected_app_id='cli_fixture')
        self.assertEqual(receipt['message_id'], 'om_fixture')
