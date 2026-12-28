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
from lan_bitable_template_portal import zhihang_data_digest as zhihang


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
        self.plans.plan('recFixture', scopes=['E'], 计划结束维护时间='2026-12-06')
        self.plans.plan('今日到期的维保', scopes=['E'], 计划结束维护时间='2026-12-07 18:30')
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

    def connect_zhihang(self, pull):
        sync = SimpleNamespace(store=self.plans.store,
                               settings=lambda _: {'enabled': True, 'confirmed': True, 'notify': True})
        self.old_zhihang_send = Mock(side_effect=AssertionError('合并后不单发智航日报'))
        self.vpn_send = Mock()
        service = zhihang.ZhihangDigests(sync, group_chat=group.WEEKLY_CHAT_ID, pull=pull,
                                        deliver=self.old_zhihang_send, notify_vpn=self.vpn_send, clock=lambda: self.plans.current)
        self.addCleanup(service.close)
        self.digest.zhihang = service
        patcher = patch.object(zhihang, '_target', return_value={'chat_id': group.WEEKLY_CHAT_ID})
        patcher.start(); self.addCleanup(patcher.stop)
        return service

    def test_zhihang_outage_omits_main_section_and_sends_one_same_group_followup_after_recovery(self):
        self.add_content()
        rows = {'inspection': {'normal': {'工单状态': '已完成', '巡检结果': '总:40 正常:40 异常:0',
                                         '计划区间': '2026/12/06 09:00-2026/12/06 12:00', '提交时间': '2026-12-06 10:00'}},
                'change': zhihang.sources.ZhihangSourceError('auth_required', '模拟变更登录失效'),
                'event': {'one': {'事件标题': '昨日样例', '发生时间': '2026-12-06 20:30', '当前等级': 'I2'},
                          'today': {'事件标题': '今日不计入', '发生时间': '2026-12-07 00:00', '当前等级': 'I2'}}}

        def pull(member, reference):
            self.assertEqual(reference.date().isoformat(), '2026-12-06')
            value = rows[member]
            if isinstance(value, Exception):
                raise value
            return value

        service = self.connect_zhihang(Mock(side_effect=pull))
        self.plans.advance(-60)
        service.run()
        self.assertIsNone(self.tick())
        self.plans.advance(60)
        service.run()
        self.send.side_effect = TimeoutError
        first = self.tick()
        self.assertEqual(first['status'], 'pending')
        self.assertIsNone(service.group_receipt(first['date']))
        self.old_zhihang_send.assert_not_called()
        self.plans.advance()
        self.digest = group.GroupDigest(self.runtime, self.service, zhihang=service)
        self.send.side_effect = self.receipt
        self.digest.deliver = self.send
        sent = self.tick()
        self.assertEqual((sent['uuid'], sent['card']), (first['uuid'], first['card']))
        self.assertEqual(service.status()[0]['latest']['status'], 'waiting_source')
        self.assertEqual(service.status()[0]['times'], ['09:00'])
        card = json.dumps(sent['card'], ensure_ascii=False)
        for included in ('每周学练汇总', '本周发布分享会'):
            self.assertIn(included, card)
        for absent in ('智航数据同步', '昨日样例', '数据待核对', '今日不计入'):
            self.assertNotIn(absent, card)
        service.run()
        self.vpn_send.assert_called_once()
        self.assertIn('智航 VPN', self.vpn_send.call_args.args[0])
        self.old_zhihang_send.assert_not_called()
        self.plans.advance(10)
        rows['change'] = {'sample': {'标题': '恢复后变更', '当前节点': '客服审核'}}
        self.old_zhihang_send.side_effect = None
        self.old_zhihang_send.return_value = {'ok': False, 'failure_kind': 'uncertain'}
        with patch.object(zhihang, '_target', return_value={'chat_id': 'oc_other'}):
            service.run()
        self.old_zhihang_send.assert_not_called()
        service.run()
        again = zhihang.ZhihangDigests(service.sync, group_chat=group.WEEKLY_CHAT_ID, pull=service.pull,
                                      deliver=self.old_zhihang_send, notify_vpn=self.vpn_send, clock=lambda: self.plans.current)
        self.addCleanup(again.close)
        self.old_zhihang_send.return_value = {'ok': True, 'chat_id': group.WEEKLY_CHAT_ID, 'message_id': 'om_followup'}
        self.plans.advance(10)
        again.run()
        again.run()
        first_followup, second_followup = self.old_zhihang_send.call_args_list
        self.assertEqual(first_followup, second_followup)
        payload, chat, identity = first_followup.args
        self.assertNotEqual(identity, sent['uuid'])
        self.assertEqual(chat, group.WEEKLY_CHAT_ID)
        raw = json.dumps(payload, ensure_ascii=False)
        for present in ('智航数据同步补报', '2026-12-06', '异常工单 0 张', '恢复后变更', '昨日样例'):
            self.assertIn(present, raw)
        for absent in ('昨日学练汇总', '数据待核对', '今日不计入'):
            self.assertNotIn(absent, raw)
        self.assertEqual(again.status()[0]['latest']['status'], 'sent')
        self.assertEqual(self.send.call_count, 2)
        self.vpn_send.assert_called_once()
        self.assertEqual([call.args[0] for call in service.pull.call_args_list].count('inspection'), 1)

    def test_existing_same_day_main_card_without_zhihang_gets_one_app_bound_followup(self):
        service = self.connect_zhihang(lambda member, _: {} if member == 'event' else {
            'one': {'状态': '关闭', '工单状态': '已完成', '巡检结果': '总:40 正常:40 异常:0'}})
        service.run()
        day = self.plans.current.date().isoformat()
        self.put('local', {'id': group.digest_key(day), 'date': day, 'status': 'sent', 'app_id': 'cli_fixture',
                          'message_id': 'om_previous', 'receipt': {'chat_id': group.WEEKLY_CHAT_ID,
                                                                  'message_id': 'om_previous', 'sender_app_id': 'cli_fixture'}})
        self.tick()
        self.tick()
        service.group_app_id = lambda: 'cli_different'
        service.deliver_followup = Mock(side_effect=lambda card, chat, msg_uuid, app: {
            'chat_id': chat, 'message_uuid': msg_uuid, 'sender_app_id': app, 'message_id': 'om_followup'})
        service.run()
        service.deliver_followup.assert_not_called()
        service.group_app_id = lambda: 'cli_fixture'
        service.run()
        service.run()
        service.deliver_followup.assert_called_once()
        self.assertEqual(service.deliver_followup.call_args.args[3], 'cli_fixture')
        self.send.assert_not_called()
        self.vpn_send.assert_not_called()

    def test_vpn_reminder_throttles_across_restart_and_original_report_follows_up_next_day(self):
        self.add_content()
        connected = False

        def pull(member, reference):
            self.assertEqual(reference.date().isoformat(), '2026-12-06')
            if not connected:
                raise zhihang.sources.ZhihangSourceError('source_unavailable', '隔离 VPN 断开')
            return {} if member == 'event' else {'one': {'状态': '关闭', '工单状态': '已完成'}}

        service = self.connect_zhihang(pull)
        service.run()
        self.vpn_send.assert_called_once()
        self.assertEqual(self.tick()['status'], 'sent')
        restarted = zhihang.ZhihangDigests(service.sync, group_chat=group.WEEKLY_CHAT_ID, pull=pull,
                                           deliver=self.old_zhihang_send, notify_vpn=self.vpn_send, clock=lambda: self.plans.current)
        self.addCleanup(restarted.close)
        self.plans.advance(10)
        restarted.run()
        self.plans.advance(10)
        restarted.run()
        self.vpn_send.assert_called_once()
        self.plans.advance(10)
        restarted.run()
        restarted.run()
        self.assertEqual(self.vpn_send.call_count, 2)
        self.assertNotEqual(self.vpn_send.call_args_list[0].args[1], self.vpn_send.call_args_list[1].args[1])
        self.old_zhihang_send.assert_not_called()

        connected = True
        self.plans.current = self.plans.current.replace(day=8, hour=0, minute=5)
        self.old_zhihang_send.side_effect = None
        self.old_zhihang_send.return_value = {'ok': True, 'chat_id': group.WEEKLY_CHAT_ID, 'message_id': 'om_late'}
        restarted.run()
        restarted.run()
        self.old_zhihang_send.assert_called_once()
        self.assertIn('2026-12-06', json.dumps(self.old_zhihang_send.call_args.args[0], ensure_ascii=False))
        self.assertIsNone(restarted.group_receipt('2026-12-08'))
        self.assertEqual(self.vpn_send.call_count, 2)

    def test_vpn_reminder_uses_only_h_duty_private_channel(self):
        from lan_bitable_template_portal.portal_service import BUILDING_OPEN_ID_MAP

        with patch('clipflow_backend.runtime_helpers.send_text_to_open_ids_guarded', return_value=(True, '', [])) as send:
            zhihang._notify_vpn('隔离 VPN 提醒', 'vpn-fixture')
        send.assert_called_once_with('隔离 VPN 提醒', [BUILDING_OPEN_ID_MAP['H']], message_uuid='vpn-fixture')

    def test_vpn_check_runs_after_main_delivery_and_stops_reminding_on_recovery(self):
        self.add_content()
        service = self.connect_zhihang(lambda member, _: {} if member == 'event' else {
            'one': {'状态': '关闭', '工单状态': '已完成', '巡检结果': '总:40 正常:40 异常:0'}})
        service.run()
        self.assertEqual(self.tick()['status'], 'sent')

        probe = Mock(side_effect=OSError('模拟 VPN 断开'))
        service.check_vpn = probe
        self.plans.advance(120)
        service.run()
        self.vpn_send.assert_called_once()
        probe.assert_called_once()

        self.plans.advance(29)
        service.run()
        self.vpn_send.assert_called_once()
        probe.assert_called_once()
        self.plans.advance(1)
        service.run()
        self.assertEqual(self.vpn_send.call_count, 2)

        probe.side_effect = None
        probe.return_value = {'connected': True}
        self.plans.advance(30)
        service.run()
        self.assertEqual(probe.call_count, 3)
        self.assertEqual(self.vpn_send.call_count, 2)
        self.old_zhihang_send.assert_not_called()

    def test_zhihang_all_normal_shows_verified_counts_without_queuing_a_followup(self):
        service = self.connect_zhihang(lambda member, _: {} if member == 'event' else {
            'one': {'状态': '关闭', '工单状态': '已完成', '巡检结果': '总:40 正常:40 异常:0',
                    '计划区间': '2026/12/06 09:00-2026/12/06 12:00', '提交时间': '2026-12-06 10:00'}})
        service.run()
        self.assertEqual(service.status()[0]['latest']['status'], 'prepared')
        sent = self.tick()
        self.assertEqual(sent['status'], 'sent')
        self.assertFalse(sent['zhihang_followup'])
        self.assertEqual([item['kind'] for item in sent['zhihang']['sections']], ['inspection', 'change', 'event'])
        self.assertIn('异常工单 0 张', json.dumps(sent['card'], ensure_ascii=False))
        self.old_zhihang_send.assert_not_called()

    def test_prior_standalone_receipt_never_queues_a_group_followup(self):
        service = self.connect_zhihang(Mock(side_effect=AssertionError('应保留原投递记录')))
        key = 'digest:daily:2026-12-06'
        for legacy in ({'status': 'sent'}, {'status': 'pending', 'uncertain_at': '2026-12-07T08:00:00+08:00'}):
            self.plans.store.put_document(zhihang.NS, key, {'kind': zhihang.DAILY, **legacy})
            service.run()
            self.assertIn(self.plans.store.get_document(zhihang.NS, key)['status'], {'sent', 'delivery_unknown'})
            self.assertNotIn('card', self.tick())
            self.plans.advance()
        self.send.assert_not_called()
        self.old_zhihang_send.assert_not_called()

    def test_private_preview_has_no_group_actions(self):
        from upload_event_module.services.robot_webhook import card_requires_agent
        self.add_content()
        job = self.tick()
        self.assertTrue(card_requires_agent(job['card']))
        preview = group.render_digest(job, preview=True)
        self.assertIn('样式预览', preview['header']['title']['content'])
        self.assertFalse(card_requires_agent(preview))
        self.assertNotIn('note', {item['tag'] for item in preview['body']['elements']})
        self.assertTrue(card_requires_agent(group.render_digest(job)))

    def connect_events(self, *, late=True):
        from lan_bitable_template_portal import dingtalk_deadlines as dd
        from lan_bitable_template_portal.portal_service import MaintenancePortalService
        inbox = self.digest.inbox = Mock(store=self.plans.store)
        inbox.runtime.service = object.__new__(MaintenancePortalService)
        inbox.runtime.auth_manager.account_profile.return_value = dict(
            role='admin', enabled=True, modules=['event', 'dingtalk_settings'])
        inbox.runtime.auth_manager.scopes_for_open_id.return_value = ['ALL']
        inbox.stop.is_set.return_value = False
        inbox.config.return_value = dict(owner='admin', profile='p', accounts={
            'p': {'cid': {'publishers': ['publisher'], 'deadlines': True}}})
        inbox.connector.messages.return_value = [dict(
            messageId='id', messageType='text', senderId='publisher',
            createTime='2026-12-06 09:02:01' if late else '2026-12-06 09:02:00',
            text='【事件通告】状态：新增\n【标题】EA118机房B楼I3级事件通报水泵\n'
                 '【时间】2026-12-06 09:00:00\n【概述】水泵故障\n【进度】检查中')]
        self.enterContext(patch.object(dd, 'external_real_write_guard', self.guard))
        return inbox

    def test_no_late_notices_leave_no_section(self):
        self.add_content()
        self.connect_events(late=False)
        sent = self.tick()
        self.assertNotIn('event_overdue', sent)
        self.assertNotIn('昨日事件通告超时', str(sent['card']))
        self.assertIn('昨日学练汇总', str(sent['card']))
        self.send.assert_called_once()

    def test_unclaimed_retry_removes_events_if_monitor_disabled(self):
        self.add_content()
        inbox = self.connect_events()
        self.send.side_effect = TimeoutError
        self.assertIn('event_overdue', self.tick())
        inbox.config.return_value['accounts']['p']['cid']['deadlines'] = False
        self.plans.advance()
        self.send.side_effect = self.receipt
        sent = self.tick()
        self.assertEqual(sent['status'], 'sent')
        self.assertNotIn('昨日事件通告超时', str(sent['card']))
        self.assertIn('昨日学练汇总', str(sent['card']))

    def test_incomplete_event_scan_does_not_block_other_sections_indefinitely(self):
        self.add_content()
        inbox = self.connect_events()
        inbox.connector.messages.side_effect = TimeoutError
        self.tick()
        self.send.assert_not_called()
        self.plans.advance(10)
        sent = self.tick()
        self.assertNotIn('event_overdue', sent)
        self.assertIn('昨日学练汇总', str(sent['card']))
        self.send.assert_called_once()

    def test_one_card_all_sections_and_completion_keeps_learning(self):
        self.add_content()
        inbox = self.connect_events()
        self.assertIsNone(self.digest.tick(self.plans.current.replace(hour=8)))
        inbox.connector.messages.assert_not_called()
        self.send.assert_not_called()
        receipt = self.tick()
        self.assertEqual(receipt['status'], 'sent')
        card = receipt['card']
        raw = json.dumps(card, ensure_ascii=False)
        self.assertEqual(raw.count('昨日事件通告超时'), 1)
        self.assertIn('12-06 · 1 起事件，1 条通告超时', raw)
        self.assertIn('09:02:01 新增通告 超1秒', raw)
        for phrase in ('维保通告到期未发', '昨日学练汇总', '每周学练汇总', '本周发布分享会', '75%'):
            self.assertIn(phrase, raw)
        self.assertIn('<font color=\\"grey\\">2026-12-07（北京时间）</font>', raw)
        self.assertNotIn('跨周旧分享会', raw)
        self.assertNotIn('个人正确率分布', raw)
        self.assertNotIn('今日到期的维保', raw)
        self.assertIn('已过截止 · 12月06日', raw)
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
        self.assertIn('本卡维保提醒已处理。', updated)
        self.assertIn('昨日事件通告超时', updated)
        self.assertIn('水泵故障', updated)
        self.assertIn('昨日学练汇总', updated)
        self.assertIn('本周发布分享会', updated)
        self.assertEqual(self.service._get('sharing_delivery', 'weekly:2026-11-30:group')['message_id'], 'om_fixture')
        self.assertEqual(self.service._get('engagement', 'daily-report:2026-12-06')['message_id'], 'om_fixture')
        self.assertEqual(self.service._get('engagement', 'week:2026-11-30:summary:group')['message_id'], 'om_fixture')
        self.tick()
        self.send.assert_called_once()

    def test_card_prioritizes_anomalies_shows_three_details_and_places_links_by_section(self):
        self.add_content()
        day, yesterday = '2026-12-07', '2026-12-06'
        for index in range(4):
            self.batch(f'sharing-{index}', '2026-12-03T12:00:00+08:00', f'本周分享会-{index}')
        events = {
            f'case-{index}': {'事件标题': f'样例事件-{index}', '当前等级': 'I2', '发生时间': yesterday + ' 12:00'}
            for index in range(7)
        }
        events['recover'] = {'事件标题': '恢复待解决样例', '恢复时间': yesterday + ' 12:00',
                             '告警状态': '已恢复', '处理状态': '待解决'}
        service = self.connect_zhihang(lambda kind, _: events if kind == 'event' else {'one': {'状态': '关闭'}})
        service.run()
        elements = self.tick()['card']['body']['elements']
        titles = ['智航数据同步', '维保通告到期未发', '昨日学练汇总', '每周学练汇总', '分享会练习 · 每周汇总']
        text = [row.get('content', '') for row in elements]
        self.assertEqual(text[0], f'<font color="grey">{day}（北京时间）</font>')
        self.assertEqual(elements[1]['tag'], 'hr')
        starts = [next(i for i, row in enumerate(text) if row.startswith('**' + title)) for title in titles]
        self.assertEqual(starts, sorted(starts))
        event_row = next(row for row in text if row.startswith('**事件**'))
        self.assertIn('I2 <font color="red">**7**</font> 条', event_row)
        self.assertIn('已恢复待解决 <font color="orange">**1**</font> 条', event_row)
        self.assertEqual(event_row.count('• '), 3)
        self.assertIn('另有 5 项</font> · [查看原表]', event_row)
        self.assertNotIn('恢复待解决样例', event_row)
        self.assertIn('[通告办理]', text[starts[2] - 2])
        self.assertIn('[查看学练完成情况]', text[starts[3] - 2])
        self.assertIn('[查看周报明细]', text[starts[4] - 2])
        sharing = json.dumps(elements[starts[4]:], ensure_ascii=False)
        self.assertIn('分享会 5 场', sharing)
        self.assertIn('其余 2 场计入上方汇总', sharing)
        self.assertIn('[查看分享会练习]', sharing)

    def test_no_sharing_section_or_button_outside_publication_week(self):
        self.add_content(sharing=False)
        raw = json.dumps(self.tick()['card'], ensure_ascii=False)
        self.assertIn('每周学练汇总', raw)
        self.assertNotIn('分享会练习', raw)
        self.assertNotIn('tab=sharing', raw)
        self.assertIsNone(self.service._get('sharing_delivery', 'weekly:2026-11-30:group'))

    def test_monthly_feedback_ranks_previous_month_in_one_card_and_retries_same_payload(self):
        self.plans.current = dt.datetime(2026, 12, 1, 9, 0, 10, tzinfo=core.TZ)
        self.plans.advance(0)
        self.put('person', {'id': 'p1', 'name': '学员甲', 'scopes': ['D']})
        self.put('person', {'id': 'p2', 'name': '学员乙', 'scopes': ['E']})
        rows = [
            ('i1', 'p1', '旧姓名甲', '2026-11-01T00:00:00+08:00', 'A', 'pending'),
            ('i2', 'p1', '学员甲', '2026-11-30T15:59:59Z', 'D', 'resolved'),
            ('i3', 'p1', '学员甲', '2026-11-20T10:00:00+08:00', 'B', 'withdrawn'),
            ('i4', 'p2', '学员乙', '2026-11-18T10:00:00+08:00', 'E', 'processing'),
            ('i5', 'p2', '学员乙', '2026-11-22T10:00:00+08:00', 'A', 'no_change'),
            ('i6', 'p3', '学员丙', '2026-11-05T10:00:00+08:00', 'C', 'pending'),
            ('before', 'p1', '学员甲', '2026-10-31T15:59:59Z', 'D', 'resolved'),
            ('after', 'p2', '学员乙', '2026-11-30T16:00:00Z', 'E', 'pending'),
            ('unknown', '', '', '2026-11-28T10:00:00+08:00', 'A', 'pending'),
        ]
        for identity, pid, name, date, scope, status in rows:
            self.put('issue', {'id': identity, 'person_id': pid, 'person': {'name': name, 'scopes': [scope]},
                               'scope': scope, 'date': date[:10], 'created_at': date, 'status': status,
                               'comments': [{'text': '初次提出'}, {'text': '补充说明'}, {'text': '处理完成', 'is_admin': True}]})
        self.daily_report.update(date='2026-11-30', completed=[{'person_id': 'p1'}])
        self.send.side_effect = TimeoutError
        first = self.tick()
        rank = first['monthly_issues']
        self.assertEqual((rank['date'], rank['end']), ('2026-11-01', '2026-11-30'))
        self.assertEqual(rank['items'], [{'name': '学员甲', 'count': 3}, {'name': '学员乙', 'count': 2},
                                         {'name': '学员丙', 'count': 1}])
        self.assertEqual((rank['total'], rank['unidentified']), (7, 1))
        elements = first['card']['body']['elements']
        index = next(i for i, e in enumerate(elements) if '每月画像学练' in e.get('content', ''))
        columns = elements[index + 3]['columns']
        self.assertEqual([col['elements'][0]['text']['content'] for col in columns],
                         ['学员甲  3 次\n学员丙  1 次', '学员乙  2 次'])
        raw = json.dumps(elements[index:], ensure_ascii=False)
        self.assertNotIn('楼', raw)
        self.assertNotIn('旧姓名甲', raw)
        self.assertNotIn('person_id', raw)
        self.assertIn('另有 1 条提交人员待核对', raw)
        self.put('issue', {'id': 'late', 'person_id': 'p2', 'created_at': '2026-11-15T10:00:00+08:00'})
        self.plans.advance()
        self.digest = group.GroupDigest(self.runtime, self.service)
        self.digest.deliver = Mock(side_effect=self.receipt)
        sent = self.tick()
        self.assertEqual((sent['card'], sent['uuid']), (first['card'], first['uuid']))
        self.tick()
        self.digest.deliver.assert_called_once()
        self.plans.advance(24 * 60)
        self.daily_report.update(date='2026-12-01', completed=[{'person_id': 'p1'}])
        self.assertNotIn('monthly_issues', self.tick())

    def test_monthly_feedback_only_when_due_and_learning_reports_enabled(self):
        # 2027-02-01 is both the first of the month and a Monday (Beijing).
        self.plans.current = dt.datetime(2027, 2, 1, 9, 0, 10, tzinfo=core.TZ)
        self.plans.advance(0)
        self.assertNotIn('card', self.tick())
        self.send.assert_not_called()
        self.put('issue', {'id': 'one', 'person_id': 'p1', 'person': {'name': '某学员'},
                           'date': '2027-01-31', 'status': 'resolved'})
        self.plans.advance()
        self.put('settings', dict(core.DEFAULT_SETTINGS, id='main', enabled=True, weekly_report_enabled=False))
        self.assertNotIn('card', self.tick())
        self.send.assert_not_called()
        self.plans.advance()
        self.put('settings', dict(core.DEFAULT_SETTINGS, id='main', enabled=True, weekly_report_enabled=True))
        # Monthly feedback alone is a valid group card.
        sent = self.tick()
        self.assertEqual(sent['status'], 'sent')
        self.assertEqual(sent['monthly_issues']['items'], [{'name': '某学员', 'count': 1}])
        self.send.assert_called_once()
        both = group.render_digest({**sent, 'weekly': {'date':'2027-01-25','end':'2027-01-31',
                                     'items':[{'answered':2,'choices':2,'correct':2}]}})
        raw = json.dumps(both, ensure_ascii=False)
        self.assertIn('每月画像学练', raw)
        self.assertIn('每周学练汇总', raw)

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
        self.assertIn('recFixture', raw)
        self.assertIn('已过截止 · 12月07日 18:30', raw)
        for omitted in ('每周学练汇总', '分享会练习', 'tab=sharing', 'recToday', 'recTomorrow'):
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

    def test_old_group_payload_cannot_retry_todays_maintenance(self):
        self.add_content()
        current = self.plans.current
        day = current.date().isoformat()
        items = {**self.plans.worker.due(current, overdue_maintenance_only=True), **self.plans.worker.due(current)}
        job = {'id': group.digest_key(day), 'date': day, 'status': 'pending', 'app_id': 'cli_fixture',
               'url': 'https://fixture.invalid', 'uuid': 'old-today', 'attempted_at': current.timestamp(),
               'daily': self.daily_report, 'maintenance': {
                   'snapshot': items, 'token': 'fixture', 'links': dict.fromkeys(items, 'https://fixture.invalid/notice'),
                   'attempted_at': current.timestamp(), 'app_id': 'cli_fixture',
               }}
        job['card'] = group.render_digest(job)
        self.assertIn('今日到期的维保', json.dumps(job['card'], ensure_ascii=False))
        route = group.PublicFeishuSender.route_key(group.WEEKLY_CHAT_ID, 'chat_id', job['uuid'])
        self.plans.store.put_document('feishu_public_delivery', route, {'status': 'posting'})
        self.put('local', job)
        self.assertEqual(self.tick()['status'], 'needs_review')
        self.send.assert_not_called()

        self.put('local', {**job, 'uuid': 'not-claimed-today'})
        sent = self.tick()
        self.assertEqual(sent['status'], 'sent')
        raw = json.dumps(sent['card'], ensure_ascii=False)
        self.assertIn('recFixture', raw)
        self.assertIn('昨日学练汇总', raw)
        self.assertNotIn('今日到期的维保', raw)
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
        inbox = self.connect_events()
        self.send.side_effect = TimeoutError
        first = self.tick()
        self.assertEqual(first['status'], 'pending')
        self.assertEqual(self.service._get('engagement', 'daily-report:2026-12-06')['status'], 'group_reserved')
        self.daily_report['completed'].clear()
        self.plans.records.clear()
        self.plans.advance()
        restarted = group.GroupDigest(self.runtime, self.service, inbox=inbox)
        restarted.deliver = Mock(side_effect=self.receipt)
        self.digest = restarted
        sent = self.tick()
        inbox.connector.messages.assert_called_once()
        self.assertIn('昨日事件通告超时', str(sent['card']))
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
        self.assertEqual(self.plans.recipients(), [deadlines.BUILDING_OPEN_ID_MAP['H']])

    def test_today_only_sends_no_group_card(self):
        self.put('settings', dict(core.DEFAULT_SETTINGS, id='main', enabled=False, weekly_report_enabled=False))
        self.plans.plan('E楼BA系统时钟校对维护', scopes=['E'], 专业='弱电', 计划结束维护时间='2026-12-07')
        self.plans.engineer('Eengineer', scopes=['E'], specialties=['弱电'])
        self.plans.engineer('Esupervisor', scopes=['E'], position='运维主管')
        self.plans.engineer('Eotherengineer', scopes=['E'], specialties=['暖通'])
        self.assertNotIn('card', self.tick())
        self.send.assert_not_called()
        self.plans.worker.tick()
        self.assertEqual(set(self.plans.recipients()), {
            deadlines.BUILDING_OPEN_ID_MAP['H'], 'ou_Eengineer', 'ou_Esupervisor',
        })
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
