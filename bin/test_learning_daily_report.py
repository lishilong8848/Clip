"""Synthetic SQLite only: daily scope, delivery evidence, and worker race regressions."""
import copy
import datetime as dt
import json
import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from bin import test_learning as support
from lan_bitable_template_portal import learning as core, learning_completion as completion
from lan_bitable_template_portal import learning_daily_report as daily, learning_engagement as engagement
from lan_bitable_template_portal import learning_issue_cards as issue_cards
from lan_bitable_template_portal.learning_reminders import ROSTER_VERSION
from lan_bitable_template_portal.pre_shift_checks import windows

DATE = '2026-10-26'
NOW = dt.datetime(2026, 10, 27, 9, tzinfo=core.TZ)
REAL_THREAD_START = threading.Thread.start
REAL_SEND = daily._send


class DailyReportTests(unittest.TestCase):
    question = support.LearningTests.question

    def setUp(self):
        support.LearningTests.setUp(self)
        self.clock = NOW
        self.directory = {}
        for target, kwargs in (
            ('lan_bitable_template_portal.learning.now', {'side_effect': lambda: self.clock}),
            ('lan_bitable_template_portal.learning_shift_storage.current_directory',
             {'side_effect': lambda service: (self.directory, True, 'cli_current')}),
            ('lan_bitable_template_portal.learning_daily_report._send', {'side_effect': self.accept}),
        ):
            guard = patch(target, **kwargs)
            value = guard.start(); self.addCleanup(guard.stop)
            if target.endswith('._send'):
                self.send_mock = value
        guard = patch.dict(sys.modules, {'lan_bitable_template_portal.portal_service': SimpleNamespace(
            BUILDING_OPEN_ID_MAP={'A': 'ou_shared'}, external_real_write_guard=lambda: {'real_write_allowed': True})})
        guard.start(); self.addCleanup(guard.stop)
        self.service._portal_url = lambda: 'https://portal.invalid'
        self.service._restored = True
        self.roster = []
        self.put('settings', {**core.DEFAULT_SETTINGS, 'id': 'main', 'enabled': True,
                             'weekly_report_enabled': False, 'timeout_reminder_enabled': False})
        self.put('publication', {'id': self.service._publication_key(DATE), 'date': DATE,
            'created_at': DATE + 'T13:00:00+08:00', 'reserve_ids': ['reserve']})
        self.put('reserve', {'id': 'reserve', 'date': DATE, 'scope': 'A',
                            'questions': [self.question(n) for n in range(15)]})
        self.member()

    def put(self, kind, value, dirty=False):
        with self.service.transaction() as conn:
            self.service._put(kind, value['id'], value, conn, dirty)
        return value

    def delete(self, kind, identity):
        with self.service.transaction() as conn:
            conn.execute('DELETE FROM documents WHERE kind=? AND key=?', (kind, identity))

    def save_roster(self):
        self.put('local', {'id': 'shift_roster:' + DATE, 'date': DATE, 'version': ROSTER_VERSION,
                           'people': self.roster, 'issues': [], 'observed_at': dt.datetime.fromisoformat(DATE + 'T15:00:00+08:00').timestamp()})

    def member(self, pid='p1', shift='白', *, scope='A', paper=True):
        person = self.put('person', {'id': pid, 'name': '示例' + pid, 'active': True,
                                    'scopes': [scope], 'login_ids': ['ou_' + pid]})
        self.directory[pid] = {'name': person['name'], 'scopes': [scope], 'selectable': True,
                               'position': '值班员', 'login_ids': person['login_ids']}
        self.roster.append({'person_id': pid, 'name': person['name'], 'scope': scope,
                            'shift': shift, 'open_id': 'ou_' + pid})
        self.save_roster()
        if paper:
            self.put('paper', {'id': 'paper:' + pid, 'person_id': pid, 'person': person,
                'date': DATE, 'scope': scope, 'shift': shift, 'mode': 'daily',
                'created_at': DATE + ('T20:00:00+08:00' if shift == '夜' else 'T13:00:00+08:00'),
                'questions': [self.question(n) for n in range(2)]})
        self.notice(pid, shift)
        return person

    def notice(self, pid='p1', shift='白', status='sent', **changes):
        return self.put('notification', {'id': f'shift:{DATE}:{shift}:ou_{pid}', 'kind': 'shift',
            'date': DATE, 'shift': shift, 'open_id': 'ou_' + pid, 'status': status,
            'sent_at': DATE + ('T20:00:00+08:00' if shift == '夜' else 'T13:00:00+08:00'),
            'delivery': [{'open_id': 'ou_' + pid, 'ok': True, 'message_id': 'om_notice',
                          'sender_app_id': 'cli_current'}], **changes})

    def answer(self, pid='p1', count=2, correct=0):
        paper = self.service._get('paper', 'paper:' + pid)
        return self.put('record', {'id': paper['id'], 'person_id': pid, 'date': DATE, 'scope': paper['scope'],
            'entries': {q['id']: {'attempt': {'correct': index < correct, 'submitted_at': self.clock.isoformat()}}
                        for index, q in enumerate(paper['questions'][:count])}})

    def report(self):
        with self.service.transaction() as conn:
            return daily.collect(self.service, DATE, self.clock, conn, self.directory, 'cli_current')

    def accept(self, card, identity):
        return True, '', [{'chat_id': engagement.WEEKLY_CHAT_ID, 'ok': True,
            'message_uuid': identity, 'message_id': 'om_report', 'sender_app_id': 'cli_current'}]

    def reject(self, card, identity):
        return False, 'offline rejection', [{'chat_id': engagement.WEEKLY_CHAT_ID, 'ok': False,
            'message_uuid': identity, 'failure_kind': 'not_sent'}]

    def job(self):
        return self.service._get('engagement', 'daily-report:' + DATE)

    def run_due(self, current=NOW):
        self.clock = current
        daily.send_due(self.service, current)

    def restart(self):
        self.service = core.LearningService(self.root, self.cloud, self.sender,
                                           get_portal_url=lambda: 'https://portal.invalid')
        self.service._restored = True

    def test_partial_and_cross_midnight_completed_use_daily_not_score(self):
        self.member('night', '夜'); self.answer('night')
        self.answer(count=1)
        report = self.report()
        self.assertEqual([(r['person_id'], r['answered'], r['assigned']) for r in report['unfinished']], [('p1', 1, 2)])
        self.assertFalse(report['unverified'])

    def test_autonomous_answers_are_in_daily_group_card_without_relabelling_daily_paper(self):
        practice = {'id': 'practice:p1', 'person_id': 'p1', 'date': DATE, 'scope': 'A',
                    'mode': 'practice', 'questions': [self.question(n + 20) for n in range(2)]}
        self.put('paper', practice)
        self.put('record', {'id': practice['id'], 'person_id': 'p1', 'entries': {
            q['id']: {'attempt': {'correct': n == 0, 'submitted_at': DATE + 'T14:00:00+08:00'},
                      'practice': [{'correct': True, 'submitted_at': DATE + 'T15:00:00+08:00'}]}
            for n, q in enumerate(practice['questions'])}})
        report = self.report()
        self.assertFalse(report['unfinished'])
        self.assertEqual([(r['answered'], r['assigned'], r['correct']) for r in report['completed']], [(2, 2, 1)])
        self.assertIsNone(self.service._get('record', 'paper:p1'))
        self.run_due()
        card = json.dumps(self.send_mock.call_args.args[0], ensure_ascii=False)
        self.assertIn('全部已完成', card)
        self.assertNotIn('正确率', card)
        self.assertNotIn('当班自主练习', card)
        self.assertNotIn('<font color="red">', card)

    def test_next_day_autonomous_answers_complete_previous_night_only(self):
        self.member('night', '夜')
        self.answer()
        practice = {'id': 'practice:night', 'person_id': 'night', 'date': '2026-10-27', 'scope': 'A',
                    'mode': 'practice', 'questions': [self.question(n + 20) for n in range(2)]}
        self.put('paper', practice)
        self.put('record', {'id': practice['id'], 'person_id': 'night', 'entries': {
            q['id']: {'attempt': {'correct': True, 'submitted_at': '2026-10-27T02:00:00+08:00'}}
            for q in practice['questions']}})
        self.assertEqual({r['person_id'] for r in self.report()['completed']}, {'p1', 'night'})
        self.assertFalse(self.report()['unfinished'])

    def test_no_publication_or_dirty_publication_never_accuses(self):
        original = self.service._get('publication', self.service._publication_key(DATE))
        for value in (None, original):
            with self.subTest(value=value is not None):
                if value is None:
                    self.delete('publication', original['id'])
                else:
                    self.put('publication', value, dirty=True)
                self.assertFalse(self.report()['unfinished'])
                self.assertTrue(self.report()['unverified'])

    def test_failed_unknown_old_app_and_missing_delivery_are_separate(self):
        cases = [('pending', [{'ok': False, 'failure_kind': 'not_sent', 'open_id': 'ou_p1'}], 'failed'),
                 ('pending', [{'ok': False, 'failure_kind': 'uncertain', 'open_id': 'ou_p1'}], 'unverified'),
                 ('sent', [{'ok': True, 'message_id': 'om_old', 'sender_app_id': 'cli_old', 'open_id': 'ou_p1'}], 'unverified'),
                 ('sent', [], 'unverified'), ('cancelled', [], 'failed')]
        for status, delivery, key in cases:
            with self.subTest(status=status, delivery=delivery):
                self.notice(status=status, delivery=delivery)
                report = self.report()
                self.assertFalse(report['unfinished'])
                self.assertEqual(len(report[key]), 1)
                card = json.dumps(daily.render_card(report, 'https://portal.invalid'), ensure_ascii=False)
                self.assertNotIn('<font color=\\"red\\"', card)

    def test_duplicate_roster_counts_once_duplicate_identity_counts_unknown(self):
        self.roster.append(copy.deepcopy(self.roster[0])); self.save_roster()
        self.assertEqual(len(self.report()['unfinished']), 1)
        person = self.service._get('person', 'p1')
        self.put('person', {**person, 'id': 'duplicate'})
        self.assertFalse(self.report()['unfinished'])
        self.assertEqual(len(self.report()['unverified']), 1)

    def test_current_app_alias_preserves_canonical_person_and_completion(self):
        person = self.service._get('person', 'p1')
        self.put('person', {**person, 'aliases': ['directory:p1']})
        self.directory['p1']['login_ids'] = ['ou_current']
        self.roster[0]['open_id'] = 'ou_current'; self.save_roster()
        self.notice(open_id='ou_current', delivery=[{'open_id': 'ou_current', 'ok': True,
                    'message_id': 'om_current', 'sender_app_id': 'cli_current'}])
        self.assertEqual([r['person_id'] for r in self.report()['unfinished']], ['p1'])
        self.answer(); self.assertFalse(self.report()['unfinished'])
        self.assertEqual(self.service._get('person', 'p1')['login_ids'], ['ou_p1'])
        self.put('person', {**person, 'id': 'duplicate', 'aliases': ['directory:p1']})
        self.assertTrue(self.report()['unverified'])

    def test_staff_record_link_recovers_completed_intern_without_cached_open_id(self):
        self.roster[0].update(record_id='p1', employee_linked=True, group='长白',
                              duty_kind='长白', position='运维实习生')
        self.save_roster()
        person = self.service._get('person', 'p1')
        self.put('person', {**person, 'aliases': ['staff:p1'], 'login_ids': []})
        self.answer(correct=2)
        self.assertEqual(completion.project(self.service, DATE, current=NOW)[0]['tasks'][0]['status'], '已完成')
        report = self.report()
        self.assertEqual([(r['person_id'], r['answered'], r['assigned']) for r in report['completed']], [('p1', 2, 2)])
        self.assertFalse(report['unverified'])
        self.assertFalse(report['unfinished'])
        self.assertEqual(self.service._get('person', 'p1')['login_ids'], [])

    def test_staff_migration_alias_recovers_current_account_but_rejects_conflicts(self):
        self.roster[0].update(record_id='p1', employee_linked=True)
        self.save_roster()
        self.directory['p1']['login_ids'] = ['ou_current']
        self.notice(open_id='ou_current', delivery=[{'open_id': 'ou_current', 'ok': True,
                    'message_id': 'om_current', 'sender_app_id': 'cli_current'}])
        person = self.service._get('person', 'p1')
        self.put('person', {**person, 'aliases': ['staff:recOld'], 'login_ids': ['ou_old']})
        with patch('lan_bitable_template_portal.personnel_source.signature_aliases', return_value={'recOld': 'p1'}):
            self.assertEqual([row['person_id'] for row in self.report()['unfinished']], ['p1'])
            self.put('person', {**person, 'id': 'duplicate', 'aliases': ['directory:p1']})
            report = self.report()
            self.assertFalse(report['unfinished'])
            self.assertEqual(report['unverified'][0]['reason'], '飞书账号未匹配到唯一的有效学练档案。')
            self.delete('person', 'duplicate')
            self.roster[0]['person_id'] = 'unrelated'
            self.save_roster()
            self.assertIn('人员标识不一致', self.report()['unverified'][0]['reason'])
            self.roster[0].pop('person_id')
            self.save_roster()
            self.put('person', {**person, 'aliases': ['staff:recMissing'], 'login_ids': ['ou_current']})
            report = self.report()
            self.assertFalse(report['unfinished'])
            self.assertEqual(report['unverified'][0]['reason'], '飞书账号未匹配到唯一的有效学练档案。')

    def test_cross_shift_explicit_paper_not_reused_for_other_shift(self):
        self.roster.append({**self.roster[0], 'shift': '夜'}); self.save_roster()
        self.notice(shift='夜')
        self.assertEqual([r['shift'] for r in self.report()['unfinished']], ['白'])
        self.assertEqual([r['shift'] for r in self.report()['unverified']], ['夜'])
        self.answer()
        self.assertFalse(self.report()['unfinished'])
        self.assertTrue(self.report()['unverified'])

    def test_legacy_paper_without_shift_is_ambiguous_across_shifts(self):
        self.roster.append({**self.roster[0], 'shift': '夜'}); self.save_roster()
        paper = self.service._get('paper', 'paper:p1'); paper.pop('shift')
        self.put('paper', paper)
        self.assertFalse(self.report()['unfinished'])
        self.assertEqual(len(self.report()['unverified']), 2)

    def test_long_day_practice_sharing_unassigned_and_deleted_are_excluded(self):
        self.answer()
        self.member('long'); self.roster[-1]['duty_kind'] = '长白'
        self.member('practice', paper=False)
        self.roster.pop(); self.save_roster()
        self.put('paper', {'id': 'practice', 'mode': 'practice', 'person_id': 'practice', 'date': DATE,
                          'scope': 'A', 'questions': [self.question(2)]})
        self.put('sharing_attempt', {'id': 'sharing', 'person_id': 'p1', 'date': DATE})
        self.put('sharing_batch', {'id': 'sharing', 'date': DATE, 'status': 'published'})
        self.member('deleted')
        self.put('paper', {**self.service._get('paper', 'paper:deleted'), 'deleted_at': DATE})
        report = self.report()
        self.assertFalse(any(report[key] for key in ('unfinished', 'failed', 'unverified')))

    def test_missing_yesterday_roster_does_not_read_today_or_return_zero(self):
        self.delete('local', 'shift_roster:' + DATE)
        self.put('local', {'id': 'shift_roster', 'date': '2026-10-27', 'version': ROSTER_VERSION, 'people': []})
        self.service._shift_roster_reader = Mock(side_effect=AssertionError('never read live roster'))
        report = self.report()
        self.assertTrue(report['unverified']); self.assertFalse(report['unfinished'])
        self.service._shift_roster_reader.assert_not_called()

    def test_today_capture_must_not_be_reported_as_yesterdays_roster(self):
        self.save_roster()
        roster=self.service._get('local','shift_roster:'+DATE)
        roster['observed_at']=NOW.timestamp()
        self.put('local',roster)
        report=self.report()
        self.assertFalse(report['unfinished'])
        self.assertIn('采集日期待核对',report['unverified'][0]['reason'])

    def test_todays_receipt_does_not_turn_yesterdays_roster_into_unfinished(self):
        notice=self.service._get('notification','shift:'+DATE+':白:ou_p1')
        if notice is None:
            notice=next(n for n in self.service._all('notification') if n.get('shift')=='白')
        notice['sent_at']=NOW.isoformat()
        self.put('notification',notice)
        report=self.report()
        self.assertFalse(report['unfinished'])
        self.assertTrue(any('发送时间' in row['reason'] for row in report['unverified']))

    def test_working_long_day_operations_intern_in_daily_report_but_other_jobs_excluded(self):
        self.roster[0].update(group='长白', duty_kind='长白', position='运维实习生')
        self.directory['p1']['position']='实习生'
        self.member('foc'); self.roster[-1].update(group='长白',duty_kind='长白',position='FOC')
        self.member('engineer'); self.roster[-1].update(group='长白',duty_kind='长白',position='电气工程师')
        self.save_roster()
        result=self.report()
        self.assertEqual([r['person_id'] for r in result['unfinished']],['p1'])
        self.answer('p1')
        result=self.report()
        self.assertEqual([r['person_id'] for r in result['completed']],['p1'])
        self.assertEqual(result['unfinished'],[])

    def test_empty_roster_is_zero_but_roster_issue_is_not(self):
        self.roster = []; self.save_roster()
        self.run_due(); self.assertEqual(self.job()['status'], 'skipped_completed')
        self.send_mock.assert_not_called()
        self.delete('engagement', self.job()['id'])
        self.put('local', {'id': 'shift_roster:' + DATE, 'date': DATE, 'version': ROSTER_VERSION,
                          'people': [], 'issues': [{'scope': 'B', 'reason': '名单读取不全'}]})
        self.run_due(); self.assertEqual(self.job()['status'], 'sent')
        self.assertTrue(self.job()['report']['unverified'])

    def test_legacy_record_without_date_still_counts_submitted_answers(self):
        record = self.answer(); record.pop('date')
        self.put('record', record)
        self.assertFalse(self.report()['unfinished'])

    def test_unclaimed_uses_frozen_reserve_not_todays_bank(self):
        self.delete('paper', 'paper:p1')
        self.assertEqual(self.report()['unfinished'][0]['assigned'], sum(core.QUOTAS.values()))
        self.put('reserve', {'id': 'reserve', 'date': DATE, 'scope': 'A', 'questions': []})
        for n in range(20):
            self.put('question', self.question(n))
        self.assertFalse(self.report()['unfinished']); self.assertTrue(self.report()['unverified'])
        self.delete('reserve', 'reserve')
        self.assertTrue(self.report()['unverified'])

    def test_saved_completed_projection_cannot_mask_missing_source_cache(self):
        self.answer()
        row = completion.project(self.service, DATE, current=NOW)[0]
        self.assertTrue(completion.valid(row))
        self.put(completion.KIND, row)
        self.delete('record', 'paper:p1')
        self.assertFalse(self.report()['unfinished']); self.assertTrue(self.report()['unverified'])
        self.delete('paper', 'paper:p1')
        self.assertFalse(self.report()['unfinished']); self.assertTrue(self.report()['unverified'])

    def test_restored_gate_disabled_gate_and_before_09_even_in_utc(self):
        self.run_due(NOW - dt.timedelta(seconds=1))
        self.assertIsNone(self.job())
        self.service._restored = False
        self.run_due(); self.assertIsNone(self.job())
        self.service._restored = True
        self.put('settings', {**self.service.settings(), 'id': 'main', 'enabled': False})
        self.run_due(); self.assertIsNone(self.job()); self.send_mock.assert_not_called()
        self.put('settings', {**self.service.settings(), 'id': 'main', 'enabled': True})
        self.run_due(NOW.astimezone(dt.timezone.utc)); self.assertEqual(self.job()['status'], 'sent')

    def test_shift_end_exactly_09_due_later_end_not_accused(self):
        self.member('night', '夜')
        for minutes, expected in ((0, True), (1, False)):
            with self.subTest(minutes=minutes), patch('lan_bitable_template_portal.learning_schedule.duty_windows',
                    side_effect=lambda date, shift: (windows(date, shift)[0],
                        NOW + dt.timedelta(minutes=minutes) if shift == '夜' else windows(date, shift)[1])):
                report = self.report()
                self.assertEqual(any(r['person_id'] == 'night' for r in report['unfinished']), expected)

    def test_restart_after_09_catches_once_and_no_backlog_before_09(self):
        old = {'id': 'daily-report:2026-10-25', 'kind': daily.KIND, 'date': '2026-10-25', 'status': 'pending', 'due_at': 0}
        self.put('engagement', old)
        self.restart(); self.run_due(NOW.replace(hour=0))
        self.assertEqual(self.service._get('engagement', old['id'])['status'], 'expired')
        self.send_mock.assert_not_called()
        self.run_due(NOW.replace(hour=11)); self.restart(); self.run_due(NOW.replace(hour=12))
        self.assertEqual(self.send_mock.call_count, 1)
        self.assertEqual(self.job()['status'], 'sent')

    def test_all_completed_sends_two_green_shift_results_once(self):
        self.member('night', '夜')
        self.answer(correct=2); self.answer('night', correct=1)
        self.run_due()
        self.assertEqual(self.job()['status'], 'sent')
        card = self.send_mock.call_args.args[0]
        self.assertEqual(card['header']['template'], 'green')
        blocks = [element.get('text', {}).get('content') for element in card['elements']]
        for shift in ('白', '夜'):
            self.assertIn(f'**{shift}班**\n<font color="green">全部已完成</font>', blocks)
        self.assertNotIn('正确率', str(blocks))
        self.restart(); self.run_due(NOW + dt.timedelta(hours=1))
        self.assertEqual(self.send_mock.call_count, 1)

    def test_completed_shift_keeps_unverified_or_failed_duties_separate(self):
        self.answer(correct=1); self.member('night', '夜')
        for status, delivery in (('pending', []), ('sent', [])):
            with self.subTest(status=status):
                self.notice('night', '夜', status=status, delivery=delivery)
                report = self.report()
                card = daily.render_card(report, 'https://portal.invalid')
                self.assertEqual(card['header']['template'], 'orange')
                content = json.dumps(card, ensure_ascii=False)
                self.assertEqual(content.count('全部已完成'), 1)
                self.assertIn('已完成 0 人', content)
                self.assertTrue('资料 / 名单待核对' in content or '发送失败 / 未送达' in content)
                if report['unverified']:
                    self.assertIn('不代表已派题或未完成', content)

    def test_substitute_night_is_sent_claimed_and_counted_once_in_duty_building(self):
        from lan_bitable_template_portal import learning_delivery_status as delivery, learning_shift_storage as shifts
        from lan_bitable_template_portal.learning_schedule import current_daily_duty

        self.delete('paper', 'paper:p1')
        self.delete('notification', 'shift:' + DATE + ':白:ou_p1')
        self.put('publication', {**self.service._get('publication', self.service._publication_key(DATE)), 'notify': True})
        for bank, count in core.QUOTAS.items():
            for i in range(count):
                self.put('question', self.question(i + 100, bank, 'single' if bank in ('written', 'supplemental') else 'interview'))
        self.directory['p1'].update(scopes=['B'], entry_date='2025-01-01')
        person = self.put('person', {**self.service._get('person', 'p1'), 'scopes': ['B'],
                                     'aliases': ['directory:p1']})
        duty = {'name': person['name'], 'scope': 'A', 'home_scope': 'B', 'record_id': 'p1',
                'shift': '夜', 'open_id': 'ou_p1', 'employee_linked': True}
        self.service._dated_roster = True
        self.service._login_people_reader = lambda: {'people': self.directory}
        self.service._shift_roster_reader = lambda day: {'people': [duty] if day == DATE else [],
            'source_date': day, 'dated_source': True, 'issues': []}
        actor = {'id': 'ou_p1', 'person_id': 'p1', 'can_answer': True}
        payload = {'date': DATE, 'shift': '夜', 'scope': 'A', 'person_id': 'p1'}
        self.clock = dt.datetime.fromisoformat(DATE + 'T20:10:00+08:00')
        with patch.object(self.service, '_send', return_value=(True, '', [
                {'ok': True, 'open_id': 'ou_p1', 'message_id': 'om_1', 'sender_app_id': 'cli_current'}])) as sent:
            self.service.send_notifications(self.clock)
            self.clock = NOW.replace(hour=2)
            self.service.send_notifications(self.clock)
            self.assertEqual([call.args[0] for call in sent.call_args_list], ['ou_p1'])
        with patch.object(delivery, 'current_directory', return_value=(self.directory, True, 'cli_current')):
            night = delivery.report(self.service, self.clock)['shifts'][1]
        self.assertEqual((night['expected'], night['sent'], night['issues']), (1, 1, []))
        self.assertEqual(current_daily_duty(self.service, person, self.clock)['scope'], 'A')
        self.assertEqual(self.service.profile(actor, {})['daily_tasks'][0]['scope'], 'A')
        self.put('settings', {**self.service.settings(), 'id': 'main', 'timeout_reminder_enabled': True})
        contexts, _ = engagement.repeated_reminders(self.service, self.clock)
        self.assertEqual(list(contexts), ['unfinished:' + DATE + ':夜:A:p1'])
        for bad in ({'scope': 'B'}, {'scope': 'C'}, {'person_id': 'someone_else'}):
            with self.assertRaises(core.LearningError):
                self.service.dispatch('paper.claim', {**payload, **bad}, actor, {})
        paper = self.service.dispatch('paper.claim', payload, actor, {})
        self.assertEqual((paper['scope'], len(paper['questions'])), ('A', 15))
        self.assertEqual(self.service.dispatch('paper.claim', {}, actor, {})['id'], paper['id'])
        self.assertEqual(self.service._get('person', 'p1')['scopes'], ['B'])
        for i, q in enumerate(paper['questions']):
            self.service.dispatch('paper.answer', {'id': paper['id'], 'version': i, 'person_id': 'p1',
                'question_id': q['id'], 'operation_id': 'test-' + str(i),
                **({'answer_text': '测试答复', 'self_rating': '部分掌握'} if q['type'] == 'interview'
                   else {'option_ids': ['o0']})}, actor, {})
        self.assertFalse(self.service._get('record', paper['id'])['late'])
        self.assertFalse(engagement.repeated_reminders(self.service, self.clock)[0])
        self.assertEqual(self.service.list_papers(actor, {**payload, 'mode': 'daily'})['total'], 1)
        self.clock = NOW
        report = self.report()
        self.assertFalse(report['unverified'] + report['unfinished'] + report['failed'])
        self.assertEqual([(r['scope'], r['shift'], r['answered']) for r in report['completed']], [('A', '夜', 15)])
        state = shifts.Snapshot(shifts.snapshot(self.service), include_legacy=True)
        groups, _ = state.groups()
        owner = (DATE, '夜', 'p1')
        result = state.summary(owner, groups[owner])
        self.assertEqual((result['scopes'], result['status'], result['answered']), (['A'], '已完成', 15))
        self.assertFalse(any(t for row in completion.project(self.service, DATE, scope='B', current=NOW)
                             for t in row['tasks']))

    def test_changed_duty_building_keeps_original_paper_answers_and_notification(self):
        from lan_bitable_template_portal import learning_shift_storage as shifts
        self.clock = dt.datetime.fromisoformat(DATE + 'T15:10:00+08:00')
        self.put('paper', {**self.service._get('paper', 'paper:p1'), 'shortage': {}})
        self.answer()
        original = self.service._get('record', 'paper:p1')
        self.service._dated_roster = True
        self.service._login_people_reader = lambda: {'people': self.directory}
        self.service._shift_roster_reader = lambda day: {'source_date': day, 'dated_source': True, 'people': [
            {**self.roster[0], 'scope': 'C', 'home_scope': 'A', 'record_id': 'p1'}]}
        actor = {'id': 'ou_p1', 'person_id': 'p1', 'can_answer': True}
        payload = {'scope': 'C', 'date': DATE, 'shift': '白'}
        with patch.object(self.service, '_send') as sent:
            self.service.send_notifications(self.clock)
            sent.assert_not_called()
        claimed = self.service.dispatch('paper.claim', payload, actor, {})
        self.assertEqual((claimed['id'], claimed['scope'], claimed['status']), ('paper:p1', 'C', 'completed'))
        self.assertEqual(len(self.service._all('paper')), 1)
        self.assertEqual(self.service.list_papers(actor, payload)['items'][0]['scope'], 'C')
        self.assertEqual(self.service._get('record', 'paper:p1'), original)
        self.assertEqual(self.service._get('paper', 'paper:p1')['scope'], 'A')
        self.clock = NOW
        report = self.report()
        self.assertEqual([(r['scope'], r['answered']) for r in report['completed']], [('C', 2)])
        self.assertFalse(report['unverified'] + report['unfinished'] + report['failed'])
        state = shifts.Snapshot(shifts.snapshot(self.service), include_legacy=True)
        groups, _ = state.groups()
        owner = (DATE, '白', 'p1')
        self.assertEqual(state.summary(owner, groups[owner])['scopes'], ['C'])

    def test_december_17_rollover_reconciles_actual_duties_and_keeps_answers(self):
        from lan_bitable_template_portal import learning_reminders as reminders, learning_shift_storage as shifts
        day, next_day = '2026-12-17', '2026-12-18'
        self.clock = dt.datetime.fromisoformat(next_day + 'T09:10:00+08:00')
        self.roster = []
        self.service._dated_roster = True
        with patch(__name__ + '.DATE', day):
            self.put('publication', {'id': self.service._publication_key(day), 'date': day,
                'created_at': day + 'T13:00:00+08:00', 'reserve_ids': ['reserve-' + scope for scope in core.SCOPES]})
            for scope in core.SCOPES:
                self.put('reserve', {'id': 'reserve-' + scope, 'date': day, 'scope': scope,
                                    'questions': [self.question(n + 50) for n in range(15)]})
            white, night, interns = [f'w{i}' for i in range(12)], [f'n{i}' for i in range(12)], [f'i{i}' for i in range(7)]
            peers = [f'x{i}' for i in range(12)]
            for pid in white + night + interns:
                shift = '夜' if pid in night else '白'
                scope = 'D' if pid in interns[:2] else core.SCOPES[int(pid[1:]) % len(core.SCOPES)]
                self.member(pid, shift, scope=scope, paper=pid not in interns[:2] + night[-2:])
                if pid in interns:
                    self.roster[-1].update(duty_kind='长白', group='长白', position='运维实习生')
                    self.directory[pid].update(account_nature='无账号' if pid in interns[:2] else '非VNET', position='运维实习生')
                if paper := self.service._get('paper', 'paper:' + pid):
                    self.put('paper', {**paper, 'questions': [self.question(n) for n in range(15)]})
                    count = 5 if pid in night[-4:-2] else 15
                    self.clock = dt.datetime.fromisoformat((next_day + 'T04:00:00+08:00') if shift == '夜' else day + 'T16:30:00+08:00')
                    self.answer(pid, count=count)
                if pid in interns[:2]:
                    self.notice(pid, status='expired', delivery=[{'open_id': 'ou_' + pid, 'ok': False,
                        'failure_kind': 'bot_unavailable'}])
            actual = copy.deepcopy(self.roster)
            original_answers = {r['id']: r for r in self.service._all('record')}
            # Eleven actual white workers were also attached to yesterday's night:
            # twelve next-day workers were attached to yesterday's white roster.
            for pid in white[:11]:
                duty = next(p for p in actual if p['person_id'] == pid)
                self.roster.append({**duty, 'shift': '夜'})
                self.notice(pid, '夜', sent_at=next_day + 'T00:00:01+08:00')
            for pid in peers:
                self.member(pid, '白', scope=core.SCOPES[int(pid[1:]) % len(core.SCOPES)], paper=False)
                self.notice(pid, '白', sent_at=next_day + 'T00:00:12+08:00')
            self.save_roster()
            false_owner = (day, '夜', white[0])
            self.put('local', {'id': 'shift_cloud:' + shifts.key(false_owner), 'fingerprint': 'old'})
            self.clock = dt.datetime.fromisoformat(next_day + 'T09:10:00+08:00')
            self.service._shift_roster_reader = Mock(side_effect=lambda requested: {
                'source_date': requested, 'source_observed_at': self.clock.timestamp(), 'dated_source': True,
                'people': copy.deepcopy(actual if requested == day else []), 'issues': []})
            self.service._completion_enabled = True
            completion.refresh(self.service, self.clock)
            report = self.report()
            self.assertEqual(len(report['completed']), 25)
            self.assertEqual({r['person_id'] for r in report['unfinished']}, set(night[-4:]))
            self.assertEqual({r['person_id'] for r in report['failed']}, set(interns[:2]))
            self.assertEqual(report['unverified'], [])
            self.assertEqual({r['id']: r for r in self.service._all('record')}, original_answers)
            self.assertEqual(len(reminders.roster_snapshot(self.service, day, current=self.clock)['people']), 31)
            state = shifts.Snapshot(shifts.snapshot(self.service), include_legacy=True)
            groups, _ = state.groups()
            removed = state.summary(false_owner, groups[false_owner])
            self.assertEqual((removed['status'], removed['assigned'], removed['answered']), ('未安排', 0, 0))
            self.assertEqual(state.summary((day, '白', white[0]), groups[(day, '白', white[0])])['answered'], 15)
            self.assertTrue(self.service._get('local', 'shift_summary_pending:' + shifts.key(false_owner)))
            self.run_due(self.clock)
            card = json.dumps(self.send_mock.call_args.args[0], ensure_ascii=False)
            self.assertNotIn('全部已完成', card)
            self.assertNotIn('示例x0', card)
            self.run_due(self.clock + dt.timedelta(minutes=5))
            self.send_mock.assert_called_once()
            self.assertEqual({r['id']: r for r in self.service._all('record')}, original_answers)

    def test_failure_rechecks_completed_and_never_retries_early(self):
        self.send_mock.side_effect = self.reject
        self.run_due(); self.assertEqual(self.job()['status'], 'pending')
        self.run_due(NOW + dt.timedelta(minutes=1)); self.assertEqual(self.send_mock.call_count, 1)
        self.send_mock.side_effect = self.accept
        self.answer(); self.run_due(NOW + dt.timedelta(minutes=5))
        self.assertEqual(self.job()['status'], 'sent'); self.assertEqual(self.send_mock.call_count, 2)
        self.assertIn('全部已完成', json.dumps(self.send_mock.call_args.args[0], ensure_ascii=False))

    def test_definite_failure_retries_new_verified_payload_only(self):
        self.send_mock.side_effect = self.reject
        self.run_due(); self.answer(count=1)
        self.send_mock.side_effect = self.accept
        self.run_due(NOW + dt.timedelta(minutes=5))
        first, second = self.send_mock.call_args_list
        self.assertNotEqual(first.args[1], second.args[1])
        self.assertIn('1/2题', json.dumps(second.args[0], ensure_ascii=False))
        self.assertEqual(self.job()['status'], 'sent')

    def test_unknown_malformed_boolean_and_wrong_receipts_never_replay(self):
        for response in (True, (True, ''), (False, '', []),
                         (True, '', [{'chat_id': 'oc_wrong', 'ok': True, 'message_id': 'om_wrong'}])):
            with self.subTest(response=response):
                self.delete('engagement', 'daily-report:' + DATE)
                self.send_mock.reset_mock(); self.send_mock.side_effect = lambda *args: response
                self.run_due(); self.assertEqual(self.job()['status'], 'needs_review')
                self.assertIn('未确认', self.service._last_error)
                self.restart(); self.run_due(NOW + dt.timedelta(hours=2))
                self.assertEqual(self.send_mock.call_count, 1)

    def test_blocked_fingerprint_conflict_and_wrong_app_are_not_safe_rejections(self):
        def blocked(card, identity):
            return False, '', [{'chat_id': engagement.WEEKLY_CHAT_ID, 'ok': False,
                'message_uuid': identity, 'failure_kind': 'blocked'}]
        def wrong_app(card, identity):
            ok, message, rows = self.accept(card, identity)
            rows[0]['sender_app_id'] = 'cli_previous'
            return ok, message, rows
        def contradictory(card, identity):
            _, message, rows = self.accept(card, identity)
            return False, message, rows
        def contradictory_rejection(card, identity):
            _, message, rows = self.reject(card, identity)
            return True, message, rows
        for sender in (blocked, wrong_app, contradictory, contradictory_rejection):
            with self.subTest(sender=sender.__name__):
                self.delete('engagement', 'daily-report:' + DATE)
                self.send_mock.reset_mock(); self.send_mock.side_effect = sender
                self.run_due(); self.assertEqual(self.job()['status'], 'needs_review')
                self.run_due(NOW + dt.timedelta(hours=2)); self.assertEqual(self.send_mock.call_count, 1)

    def test_prep_exception_retries_without_claiming_an_unknown_delivery(self):
        with patch.object(daily, 'render_card', side_effect=ValueError('synthetic render error')):
            self.run_due()
        self.assertEqual(self.job()['status'], 'pending')
        self.assertFalse(self.job().get('attempted_at')); self.send_mock.assert_not_called()
        self.run_due(NOW + dt.timedelta(minutes=5)); self.assertEqual(self.job()['status'], 'sent')

    def test_send_exception_and_lost_local_receipt_do_not_replay(self):
        self.send_mock.side_effect = TimeoutError('synthetic')
        self.run_due(); self.assertEqual(self.job()['status'], 'needs_review')
        self.restart(); self.run_due(NOW + dt.timedelta(hours=2))
        self.assertEqual(self.send_mock.call_count, 1)
        self.delete('engagement', self.job()['id']); self.send_mock.side_effect = self.accept
        original = self.service._put
        def lose_receipt(kind, key, value, *args, **kwargs):
            if kind == 'engagement' and value.get('kind') == daily.KIND and value.get('status') == 'sent':
                raise OSError('synthetic disk failure after delivery')
            return original(kind, key, value, *args, **kwargs)
        with patch.object(self.service, '_put', side_effect=lose_receipt):
            self.run_due()
        self.assertEqual(self.job()['status'], 'needs_review')
        self.restart(); self.run_due(NOW + dt.timedelta(hours=2)); self.assertEqual(self.send_mock.call_count, 2)

    def test_parallel_instances_share_one_durable_claim(self):
        other = core.LearningService(self.root, self.cloud, self.sender, get_portal_url=self.service._portal_url)
        other._restored = True
        with patch('threading.Thread.start', REAL_THREAD_START), ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(lambda i: daily.send_due(self.service if i % 2 else other, NOW), range(8)))
        self.assertEqual(self.send_mock.call_count, 1); self.assertEqual(self.job()['status'], 'sent')

    def test_exact_lease_expiry_recovers_unattempted_but_not_attempted(self):
        for attempted, count, status in ((None, 1, 'sent'), (NOW.timestamp(), 0, 'needs_review')):
            with self.subTest(attempted=attempted):
                self.put('engagement', {'id': 'daily-report:' + DATE, 'kind': daily.KIND, 'date': DATE,
                    'status': 'pending', 'due_at': NOW.timestamp(), 'attempt': 0,
                    'sending_until': NOW.timestamp() + daily.LEASE_SECONDS, 'attempted_at': attempted, 'lease': 'old'})
                self.send_mock.reset_mock()
                self.run_due(NOW + dt.timedelta(seconds=daily.LEASE_SECONDS - 1))
                self.send_mock.assert_not_called()
                self.run_due(NOW + dt.timedelta(seconds=daily.LEASE_SECONDS))
                self.assertEqual(self.send_mock.call_count, count); self.assertEqual(self.job()['status'], status)

    def test_inflight_lease_expiry_and_late_success_do_not_send_twice(self):
        def late(card, identity):
            self.clock = NOW + dt.timedelta(seconds=daily.LEASE_SECONDS)
            daily.send_due(self.service, self.clock)
            self.assertEqual(self.job()['status'], 'needs_review')
            return self.accept(card, identity)
        self.send_mock.side_effect = late
        self.run_due(); self.assertEqual(self.send_mock.call_count, 1)
        self.assertEqual(self.job()['status'], 'sent')

    def test_cancel_and_stop_during_preparation_prevent_send(self):
        def cancel():
            self.put('engagement', {**self.job(), 'status': 'cancelled'})
            return 'https://portal.invalid'
        self.service._portal_url = cancel
        self.run_due(); self.assertEqual(self.job()['status'], 'cancelled'); self.send_mock.assert_not_called()
        self.restart(); self.run_due(); self.send_mock.assert_not_called()

    def test_stop_or_disable_after_first_snapshot_never_sends(self):
        original = daily.collect
        for stop in (False, True):
            with self.subTest(stop=stop):
                self.delete('engagement', 'daily-report:' + DATE)
                self.service._stop.clear()
                self.put('settings', {**self.service.settings(), 'id': 'main', 'enabled': True})
                def change(*args):
                    result = original(*args)
                    if stop:
                        self.service._stop.set()
                    else:
                        self.service._put('settings', 'main', {**self.service.settings(), 'enabled': False}, args[3], False)
                    return result
                with patch.object(daily, 'collect', side_effect=change):
                    self.run_due()
                self.send_mock.assert_not_called()
                self.assertEqual(self.job()['status'], 'pending')
                self.assertFalse(self.job().get('attempted_at'))

    def test_stale_worker_after_lease_takeover_cannot_overwrite_success(self):
        other = core.LearningService(self.root, self.cloud, self.sender, get_portal_url=lambda: 'https://portal.invalid')
        other._restored = True
        def slow_url():
            self.clock = NOW + dt.timedelta(seconds=daily.LEASE_SECONDS)
            daily.send_due(other, self.clock)
            return 'https://portal.invalid'
        self.service._portal_url = slow_url
        self.run_due()
        self.assertEqual(self.send_mock.call_count, 1)
        self.assertEqual(self.job()['status'], 'sent')

    def test_no_business_database_write_lock_is_held_during_delivery(self):
        other = core.LearningService(self.root, self.cloud, self.sender)
        def unlocked(card, identity):
            with other.transaction() as conn:
                other._put('local', 'concurrent_answer', {'ok': True}, conn, False)
            return self.accept(card, identity)
        self.send_mock.side_effect = unlocked
        self.run_due(); self.assertEqual(self.job()['status'], 'sent')
        self.assertTrue(other._get('local', 'concurrent_answer')['ok'])

    def test_rollover_only_parses_pending_old_daily_reports(self):
        self.put('engagement', {'id': 'old-weekly', 'kind': 'weekly', 'status': 'pending', 'date': '2026-10-01'})
        self.put('engagement', {'id': 'daily-report:2026-10-25', 'kind': daily.KIND,
            'date': '2026-10-25', 'status': 'sending', 'attempted_at': NOW.timestamp() - 10000})
        original = self.service._all
        def bounded(kind, *args):
            self.assertNotEqual(kind, 'engagement', 'daily scheduler must not decode all historical engagements')
            return original(kind, *args)
        with patch.object(self.service, '_all', side_effect=bounded):
            self.run_due(NOW.replace(hour=0))
        self.send_mock.assert_not_called()
        self.assertEqual(self.service._get('engagement', 'old-weekly')['status'], 'pending')
        self.assertEqual(self.service._get('engagement', 'daily-report:2026-10-25')['status'], 'needs_review')

    def test_late_callback_cannot_resurrect_cancelled_job(self):
        def cancelled(card, identity):
            self.put('engagement', {**self.job(), 'status': 'cancelled'})
            return self.accept(card, identity)
        self.send_mock.side_effect = cancelled
        self.run_due(); self.assertEqual(self.job()['status'], 'cancelled')
        self.assertEqual(self.job()['delivery'][0]['message_id'], 'om_report')
        self.restart(); self.run_due(NOW + dt.timedelta(minutes=5)); self.assertEqual(self.send_mock.call_count, 1)

    def test_completion_between_first_snapshot_and_send_is_rechecked(self):
        original = daily.collect
        calls = []
        def changed(*args):
            # Simulate a committed answer between the two report transactions.
            if calls:
                conn = args[3]
                paper = self.service._get('paper', 'paper:p1', conn)
                self.service._put('record', paper['id'], {'id': paper['id'], 'date': DATE, 'person_id': 'p1',
                    'entries': {q['id']: {'attempt': {'correct': True, 'submitted_at': NOW.isoformat()}}
                                for q in paper['questions']}}, conn, False)
            calls.append(True)
            return original(*args)
        with patch.object(daily, 'collect', side_effect=changed):
            self.run_due()
        self.assertEqual(len(calls), 2); self.send_mock.assert_called_once()
        self.assertEqual(self.job()['status'], 'sent')
        self.assertIn('全部已完成', json.dumps(self.send_mock.call_args.args[0], ensure_ascii=False))

    def test_midnight_during_preparation_expires_original_day(self):
        def rollover():
            self.clock = NOW + dt.timedelta(days=1)
            return 'https://portal.invalid'
        self.service._portal_url = rollover
        self.run_due(); self.send_mock.assert_not_called()
        self.assertEqual(self.job()['status'], 'expired')

    def test_public_dispatcher_keeps_qt_receipts_and_no_callback_permissions(self):
        card = daily.render_card(self.report(), 'https://portal.invalid')
        dispatch = Mock(return_value=self.accept(card, 'uuid'))
        # Importing the production config would initialize real log/data paths.
        with patch.dict(sys.modules, {'upload_event_module.services.robot_webhook':
                                     SimpleNamespace(_deliver_many=dispatch)}):
            self.assertEqual(REAL_SEND(card, 'uuid')[2][0]['sender_app_id'], 'cli_current')
        dispatch.assert_called_once_with('interactive', card, [engagement.WEEKLY_CHAT_ID], 'chat_id', 'uuid')
        button = card['elements'][-1]['actions'][0]
        self.assertIn('/learning?', button['url']); self.assertNotIn('value', button)

    def test_mock_or_blocked_mode_never_reaches_public_dispatcher(self):
        portal = sys.modules['lan_bitable_template_portal.portal_service']
        for guard in ({'real_write_allowed': False}, {'real_write_allowed': True, 'mock_external': True}):
            dispatch = Mock(side_effect=AssertionError('real send forbidden'))
            with self.subTest(guard=guard), patch.object(portal, 'external_real_write_guard', return_value=guard), \
                 patch.dict(sys.modules, {'upload_event_module.services.robot_webhook': SimpleNamespace(_deliver_many=dispatch)}):
                result = REAL_SEND(daily.render_card(self.report(), 'https://portal.invalid'), 'uuid')
                self.assertFalse(result[0]); self.assertEqual(result[2][0]['failure_kind'], 'not_sent')
                self.assertEqual(result[2][0]['chat_id'], engagement.WEEKLY_CHAT_ID)
                self.assertEqual(result[2][0]['message_uuid'], 'uuid')
                dispatch.assert_not_called()

    def test_stop_while_rendering_does_not_send(self):
        original = daily.render_card
        def stop(report, url):
            self.service._stop.set()
            return original(report, url)
        with patch.object(daily, 'render_card', side_effect=stop):
            self.run_due()
        self.send_mock.assert_not_called(); self.assertEqual(self.job()['status'], 'pending')
        self.assertFalse(self.job().get('attempted_at'))

    def test_worker_hook_excludes_daily_from_legacy_dispatch(self):
        with patch.object(engagement, 'duty_recipients', return_value=set()), \
             patch.object(engagement, 'repeated_reminders', return_value=({}, set())), \
             patch.object(daily, 'send_due') as hook:
            self.put('engagement', {'id': 'daily-report:' + DATE, 'kind': daily.KIND,
                'date': DATE, 'status': 'pending', 'due_at': 0})
            engagement.send_due(self.service, NOW)
        hook.assert_called_once_with(self.service, NOW)
        self.assertEqual(self.job()['status'], 'pending'); self.assertFalse(self.sender.calls)

    def test_restore_preserves_old_kinds_and_completed_daily_receipt(self):
        self.run_due()
        self.cloud.entities['engagement', self.job()['id']] = copy.deepcopy(self.job())
        self.cloud.entities['engagement', 'old-week'] = {'id': 'old-week', 'kind': 'weekly_batch', 'status': 'prepared'}
        self.delete('engagement', self.job()['id'])
        self.restart(); self.service.restore(); self.run_due()
        self.assertEqual(self.send_mock.call_count, 1)
        self.assertEqual(self.service._get('engagement', 'old-week')['kind'], 'weekly_batch')

    def test_red_render_deduplicates_person_shifts_and_separates_unknown(self):
        report = self.report(); row = report['unfinished'][0]
        report['unfinished'] += [dict(row), {**row, 'shift': '夜'}]
        report['failed'] = [{'name': '发送失败人员', 'reason': '投递失败'}]
        report['example'] = True
        card = daily.render_card(report, 'https://portal.invalid/')
        text = json.dumps(card, ensure_ascii=False)
        self.assertEqual(card['header']['template'], 'orange')
        for removed in ('人班 · 去重', '口径：', '核实时间：', '以上仅计'):
            self.assertNotIn(removed, text)
        self.assertIn('不代表实际进度', text)
        self.assertEqual(text.count('<font color='), 2)
        failure = next(e for e in card['elements'] if '发送失败人员' in str(e))
        self.assertEqual(failure['text']['tag'], 'plain_text')
        query = parse_qs(urlsplit(card['elements'][-1]['actions'][0]['url']).query)
        self.assertEqual(query, {'tab': ['completion']})
        self.assertEqual(card['elements'][-1]['actions'][0]['text']['content'], '查看学练完成情况')

    def issue(self, identity='issue1', question=None, **changes):
        question = question or self.question(0)
        return self.put('issue', {'id': identity, 'question_id': question['id'],
            'question': question, 'status': 'pending', 'description': '选项存在歧义',
            'updated_at': NOW.isoformat(), 'comments': [], **changes})

    def test_open_question_issues_merge_and_use_current_bank_answer(self):
        old = self.question(0, stem='旧题干')
        current = self.question(0, stem='新的\n题干', type='multiple', correct_option_ids=['o1', 'o2'])
        self.put('question', current)
        self.issue(question=old)
        self.issue('issue2', question=old, status='processing', description='答案\n有误',
            comments=[{'text': '补充依据', 'is_admin': False}, {'text': '内部处理备注', 'is_admin': True}])
        self.issue('issue3', question=self.question(1), status='needs_info')
        for state in ('resolved', 'no_change', 'withdrawn'):
            self.issue('closed-' + state, question=self.question(2), status=state)
        report = self.report()
        self.assertEqual(len(report['question_issues']), 2)
        row = next(row for row in report['question_issues'] if row['question_id'] == current['id'])
        self.assertEqual(row['stem'], '新的 题干')
        self.assertEqual(row['answer'], 'B. Choice 1；C. Choice 2')
        self.assertEqual(row['reasons'], ['选项存在歧义', '答案 有误', '补充依据'])
        card = daily.render_card(report, 'https://portal.invalid')
        block = next(e['text'] for e in card['elements'] if '待处理质疑' in e.get('text', {}).get('content', ''))
        self.assertEqual(block['tag'], 'plain_text')
        self.assertEqual(block['content'], '待处理质疑 2 题')
        self.assertNotIn('新的 题干', str(card))
        self.assertNotIn('质疑原因', str(card))

    def test_question_sections_are_independently_hidden_when_empty(self):
        report = self.report()
        content = json.dumps(daily.render_card(report, 'https://portal.invalid'), ensure_ascii=False)
        self.assertNotIn('待处理质疑', content)
        self.assertNotIn('题库待核对', content)
        self.put('question', self.question(8, problems=['缺少参考答案'], status='draft'))
        self.put('question', self.question(9, problems=['选项缺失'], status='deleted'))
        self.put('question', self.question(10, status='draft'))
        report = self.report()
        self.assertEqual(report['question_problem_count'], 1)
        self.assertEqual(self.service.pending_questions(support.ADMIN, {})['total'], 0)
        self.assertEqual(self.service.questions(support.ADMIN, {'problems': '1'})['total'], 1)
        card = daily.render_card(report, 'https://portal.invalid')
        content = json.dumps(card, ensure_ascii=False)
        self.assertIn('题库待核对 1 题', content)
        self.assertNotIn('待处理质疑', content)
        button = card['elements'][-1]['actions'][1]
        self.assertEqual(button['text']['content'], '查看题库待核对')
        self.assertEqual(urlsplit(button['url']).path, '/learning')
        self.assertEqual(parse_qs(urlsplit(button['url']).query), {'tab': ['questions'], 'problems': ['1']})
        self.delete('question', 'written:8')
        self.issue(question=self.question(11, bank='duty', stem='面试题', answer_text='参考\n操作方法'))
        report = self.report()
        self.assertEqual(report['question_issues'][0]['answer'], '参考 操作方法')
        content = json.dumps(daily.render_card(report, 'https://portal.invalid'), ensure_ascii=False)
        self.assertIn('待处理质疑', content)
        self.assertNotIn('题库待核对', content)

    def test_private_issue_cards_deliver_once_and_save_question_atomically(self):
        question = self.put('question', self.question(8))
        self.issue(question=question, version=1, scope='A')
        auth = SimpleNamespace(current_feishu_app_id=lambda: 'cli_current',
                               account_profile=lambda oid: {'enabled': True, 'modules': ['learning']})
        for index, name in enumerate(issue_cards.REVIEWERS):
            self.directory[str(index)] = {'name': name, 'selectable': True, 'login_ids': [f'ou_review{index}']}
        self.directory['retired-reviewer'] = {
            'name': '李世龙', 'selectable': False, 'inactive': True, 'login_ids': ['ou_retired'],
        }
        duplicate = {'name': '李世龙', 'selectable': True, 'login_ids': ['ou_duplicate']}
        self.assertEqual(issue_cards.reviewer_open_id(self.directory | {'duplicate': duplicate},
                                                     '李世龙', 'cli_current'), '')

        def accept(oid, card, identity):
            return True, '', [{'open_id': oid, 'ok': True, 'message_id': 'om_' + oid[-1],
                'chat_id': 'oc_' + oid[-1], 'sender_app_id': 'cli_current',
                'message_uuid': str(issue_cards.uuid5(issue_cards.NAMESPACE_URL, identity))}]

        with patch.object(issue_cards, 'current_directory', return_value=(self.directory, True, 'cli_current')), \
             patch('lan_bitable_template_portal.learning_reminders.send_reminder', side_effect=accept) as send, \
             patch.object(issue_cards, 'expired', return_value=False):
            issue_cards.send_due(self.service, auth)
            issue_cards.send_due(self.service, auth)
            self.assertEqual(send.call_count, 2)
            oid, card, identity = send.call_args_list[0].args
            summary = card['body']['elements']
            self.assertTrue(any('质疑原因' in element.get('text', {}).get('content', '') for element in summary))
            form = next(element for element in summary if element['tag'] == 'form')['elements']
            controls = {element['name']: element for element in form if 'name' in element}
            self.assertEqual(controls['stem']['default_value'], question['stem'])
            self.assertEqual(controls['option_0']['default_value'], question['options'][0]['text'])
            self.assertEqual(controls['correct']['default_value'], 'A')
            self.assertEqual(controls['delete_options']['tag'], 'multi_select_static')
            self.assertEqual(controls['save']['form_action_type'], 'submit')
            save_value = controls['save']['behaviors'][0]['value']
            from upload_event_module.services.robot_webhook import card_requires_agent
            self.assertTrue(card_requires_agent(card))
            link = summary[-1]['behaviors'][0]
            self.assertEqual(link['type'], 'open_url')
            from urllib.parse import urlsplit, parse_qs
            url = urlsplit(link['default_url'])
            self.assertEqual(url.path, '/learning')
            self.assertEqual(parse_qs(url.query)['review_ticket'], [identity])
            self.assertEqual(parse_qs(url.query)['issue_id'], ['issue1'])
            ticket = self.service._get('local', identity)
            # Previously delivered cards with an open callback get the current form.
            value = {'ticket':identity, 'token':ticket['token'], 'kind':issue_cards.KIND, 'action':'open'}
            payload = {'header': {'app_id': 'cli_current', 'event_type': 'card.action.trigger'},
                       'event': {'operator': {'open_id': oid}, 'action': {'value': value},
                                 'context': {'open_message_id': 'om_0', 'open_chat_id': 'oc_0'}}}
            reopened = issue_cards.apply(self.service, auth, payload, 'cli_current')['card']
            self.assertEqual(reopened['body']['elements'][-1]['behaviors'], [link])
            self.assertIn('form', [e['tag'] for e in reopened['body']['elements']])
            actor = {'id': oid, 'name':'reviewer'}
            read = issue_cards.review_question(self.service, auth, actor, 'issue1', identity)
            for denied in [{**actor,'shared_account':True},{'id':'ou_outsider'}]:
                with self.assertRaises(core.LearningError):
                    issue_cards.review_question(self.service, auth, denied, 'issue1', identity)
            with self.assertRaises(core.LearningError):
                issue_cards.review_question(self.service, auth, actor, 'unrelated', identity)
            action = payload['event']['action']
            self.assertEqual(save_value, {**value, 'action':'save', 'version':question['version'], 'issues':read['issues_version']})
            action['value'] = save_value
            action['form_value'] = {
                **{name: element['default_value'] for name, element in controls.items() if element['tag'] == 'input'},
                'stem': '修订后的单选题', 'analysis': '已核对规范', 'option_1': '已修改原B项',
                'remark': '修正选项', 'delete_options': ['A'], 'new_options': '正确的选项', 'correct': 'A',
            }
            with self.assertRaises(core.LearningError):
                issue_cards.apply(self.service, auth, payload, 'cli_current')
            self.assertEqual(self.service._get('issue', 'issue1')['status'], 'pending')
            action['form_value']['correct'] = 'N1'
            payload['event']['operator']['open_id'] = 'ou_review1'
            with self.assertRaises(core.LearningError):
                issue_cards.apply(self.service, auth, payload, 'cli_current')
            payload['event']['operator']['open_id'] = oid
            action['value'] = {**save_value, 'version': 'old-version'}
            with self.assertRaises(core.LearningError) as stale:
                issue_cards.apply(self.service, auth, payload, 'cli_current')
            self.assertEqual(stale.exception.status, 409)
            action['value'] = {**save_value, 'issues': 'old-issues-version'}
            with self.assertRaises(core.LearningError) as stale:
                issue_cards.apply(self.service, auth, payload, 'cli_current')
            self.assertEqual(stale.exception.status, 409)
            action['value'] = save_value
            with patch.object(self.service, '_update_issue', side_effect=core.LearningError('模拟处理失败')):
                with self.assertRaises(core.LearningError):
                    issue_cards.apply(self.service, auth, payload, 'cli_current')
            self.assertEqual(self.service._get('question', question['id'])['version'], question['version'])
            result = issue_cards.apply(self.service, auth, payload, 'cli_current')
            self.assertIn('已保存', result['toast'])
            revised = self.service._get('question', question['id'])
            self.assertEqual([option['text'] for option in revised['options']], ['已修改原B项', 'Choice 2', '正确的选项'])
            self.assertEqual([option['id'] for option in revised['options'][:2]], ['o1', 'o2'])
            self.assertEqual(revised['answer_text'], '正确的选项')
            self.assertEqual(revised['stem'], '修订后的单选题')
            self.assertEqual(revised['analysis'], '已核对规范')
            self.assertEqual(self.service._get('issue', 'issue1')['status'], 'resolved')
            issue_cards.apply(self.service, auth, payload, 'cli_current')
            self.assertEqual(len(self.service._all('audit')), 1)
            self.assertEqual(self.service._all('audit')[0]['reason'], '修正选项')
            # The other original recipient's card cannot apply a second edit.
            other_oid, other_card, other_ticket = send.call_args_list[1].args
            other_form = next(e for e in other_card['body']['elements'] if e['tag'] == 'form')
            other_value = other_form['elements'][-1]['behaviors'][0]['value']
            other_payload = copy.deepcopy(payload)
            other_payload['event'].update(operator={'open_id': other_oid},
                                          context={'open_message_id': 'om_1', 'open_chat_id': 'oc_1'})
            other_payload['event']['action']['value'] = other_value
            self.assertEqual(other_ticket, other_value['ticket'])
            self.assertIn('已处理', issue_cards.apply(self.service, auth, other_payload, 'cli_current')['toast'])
            self.assertEqual(len(self.service._all('audit')), 1)

    def test_review_cards_support_multiple_choice_and_long_interview_answers(self):
        long_answer = '依据A项核对现场。' * 145
        self.assertGreater(len(long_answer), issue_cards.MAX_INPUT)
        questions = [self.question(4, kind='multiple'),
                     self.question(5, bank='duty', answer_text=long_answer)]
        auth = SimpleNamespace(current_feishu_app_id=lambda: 'cli_current',
                               account_profile=lambda _: {'enabled': True, 'modules': ['learning']})
        name, oid = issue_cards.REVIEWERS[0], 'ou_review0'
        self.directory['reviewer'] = {'name': name, 'selectable': True, 'login_ids': [oid]}

        def receipt(target, card, identity):
            return True, '', [{'open_id': target, 'ok': True, 'message_id': 'om_review',
                'chat_id': 'oc_review', 'sender_app_id': 'cli_current',
                'message_uuid': str(issue_cards.uuid5(issue_cards.NAMESPACE_URL, identity))}]

        with patch.object(issue_cards, 'current_directory', return_value=(self.directory, True, 'cli_current')), \
             patch('lan_bitable_template_portal.learning_reminders.send_reminder', side_effect=receipt) as send, \
             patch.object(issue_cards, 'expired', return_value=False):
            for question in questions:
                qid = question['id']
                self.put('question', question)
                item = self.issue('issue-' + qid, question, version=1, scope='A')
                issue_cards.send_due(self.service, auth)
                _, card, _ = send.call_args.args
                form = next(e for e in card['body']['elements'] if e['tag'] == 'form')['elements']
                self.assertLessEqual(len(json.dumps(card, ensure_ascii=False).encode()), issue_cards.MAX_CARD_BYTES)
                value = form[-1]['behaviors'][0]['value']
                fields = {e['name']: e['default_value'] for e in form if e['tag'] == 'input'}
                fields['remark'] = '人工核对完成'
                if question['type'] == 'multiple':
                    self.assertEqual(fields['correct'], 'A、C')
                    fields.update(correct='Ｂ、Ｎ１', new_options='新增正确答案\n新增备选答案', delete_options=['C'])
                else:
                    parts = [fields[key] for key in sorted(fields) if key.startswith('answer_text_part_')]
                    self.assertEqual(''.join(parts), long_answer)
                    fields['answer_text_part_1'] = '修订第二段。'
                    self.assertNotIn('delete_options', fields)
                payload = {'header': {'app_id': 'cli_current', 'event_type': 'card.action.trigger'},
                           'event': {'operator': {'open_id': oid}, 'action': {'value': value, 'form_value': fields},
                                     'context': {'open_message_id': 'om_review', 'open_chat_id': 'oc_review'}}}
                denied = copy.deepcopy(payload)
                denied['event']['context']['open_message_id'] = 'om_wrong'
                with self.assertRaises(core.LearningError):
                    issue_cards.apply(self.service, auth, denied, 'cli_current')
                result = issue_cards.apply(self.service, auth, payload, 'cli_current')
                self.assertTrue(result['ok'], result)
                self.assertEqual(result['card']['header']['template'], 'green')
                saved = self.service._get('question', qid)
                if question['type'] == 'multiple':
                    self.assertEqual(saved['answer_text'], 'Choice 1\n新增正确答案')
                    self.assertEqual(len(saved['options']), 4)
                    self.assertEqual(saved['options'][1]['id'], 'o1')
                else:
                    self.assertEqual(saved['answer_text'], parts[0] + '修订第二段。')
                self.assertEqual(self.service._get('issue', item['id'])['status'], 'resolved')
        self.assertEqual(len(self.service._all('audit')), 2)
        self.assertEqual(send.call_count, 2)

    def test_review_notification_retry_keeps_original_uuid_card(self):
        q = self.put('question', self.question(3))
        item = self.issue(question=q, scope='A', version=1)
        oid, name = 'ou_testreviewer', issue_cards.REVIEWERS[0]

        def receipt(target, card, identity):
            return False, '模拟明确失败', [{'open_id': target, 'ok': False, 'failure_kind': 'not_sent',
                'message_uuid': str(issue_cards.uuid5(issue_cards.NAMESPACE_URL, identity))}]

        with patch('lan_bitable_template_portal.learning_reminders.send_reminder', side_effect=receipt) as send:
            self.assertTrue(issue_cards.deliver(self.service, NOW, name, oid, 'cli_current', q['id'], [item]))
            before = copy.deepcopy(send.call_args.args)
            identity = before[-1]
            self.assertEqual(self.service._get('local', identity)['status'], 'pending')
            self.assertFalse(issue_cards.deliver(self.service, NOW, name, oid, 'cli_current', q['id'], [item]))
            with patch.object(issue_cards, 'summary', side_effect=AssertionError('重试不可变更原卡片')):
                self.assertTrue(issue_cards.deliver(self.service, NOW + dt.timedelta(minutes=5), name, oid,
                                                   'cli_current', q['id'], [item]))
            self.assertEqual(send.call_args.args, before)
            self.assertEqual(send.call_count, 2)

    def test_review_card_oversized_question_uses_complete_bank_editor(self):
        question = self.question(9, analysis='长' * 12000)
        card = issue_cards.summary(self.service, {'id': 'fixture', 'token': 'fixture'}, question,
                                   [{'id': 'issue', 'version': 1, 'description': '核对长解析'}])
        self.assertLessEqual(len(json.dumps(card, ensure_ascii=False).encode()), issue_cards.MAX_CARD_BYTES)
        self.assertNotIn('form', [e['tag'] for e in card['body']['elements']])
        self.assertEqual(card['body']['elements'][-1]['text']['content'], '在灯塔完整编辑')
        changes, _ = issue_cards.changes(question, {'remark': '保留原解析'})
        self.assertEqual(changes['analysis'], question['analysis'])

    def test_ticket_revision_checks_recipient_expiry_and_only_resolves_assigned_issues(self):
        q = self.put('question', self.question(7))
        for key,scope in [('i-a','A'),('i-b','B')]:
            self.issue(key, q, scope=scope, version=1, question_version=q['version'])
        name = issue_cards.REVIEWERS[0]
        oid = 'ou_testreviewer'
        identity = 'issue-card:'+'a'*64
        self.directory['person-reviewer'] = {'name':name, 'selectable':True, 'login_ids':[oid]}
        self.put('local',{'id':identity,'name':name,'target':oid,'status':'sent','app_id':'cli_current',
                          'created_at':NOW.timestamp(),'issue_ids':['i-a'],'question_id':q['id']})
        actor={'id':oid,'name':name}
        auth=SimpleNamespace(current_feishu_app_id=lambda:'cli_current',account_profile=lambda _: {'enabled':True,'modules':['learning']})
        with patch.object(issue_cards,'current_directory',return_value=(self.directory,True,'cli_current')), patch.object(issue_cards,'expired') as expired:
            expired.return_value=True
            with self.assertRaises(core.LearningError):
                issue_cards.review_question(self.service,auth,actor,'i-a',identity)
            expired.return_value=False
            with self.assertRaises(core.LearningError):
                issue_cards.review_question(self.service,auth,actor,'i-b',identity)
            opened=issue_cards.review_question(self.service,auth,actor,'i-a',identity)
            edits={'version':q['version'],'analysis':'已核对最新版说明','issues_version':opened['issues_version']}
            saved=issue_cards.review_question(self.service,auth,actor,'i-a',identity,edits)
            self.assertFalse(saved['editable'])
            self.assertEqual(saved['question']['analysis'],'已核对最新版说明')
            self.assertEqual(self.service._get('issue','i-b')['status'],'pending')
            self.assertEqual(self.service._get('issue','i-a')['status'],'resolved')
            self.assertEqual(issue_cards.review_question(self.service,auth,actor,'i-a',identity,edits)['question'],saved['question'])
            self.assertEqual(len(self.service._all('audit')),1)

    def test_web_issue_revision_returns_live_bank_and_freezes_paper(self):
        q = self.put('question', self.question(2))
        self.issue(question=q, scope='A', version=1, question_version=q['version'])
        paper = self.put('paper', {**self.service._get('paper','paper:p1'),'questions':[q],'scope':'A'})
        self.answer('p1', count=1, correct=1)
        previous_answers = self.service._get('record', paper['id'])
        admin = {'id':'admin','is_admin':True}
        def review(edits=None):
            return issue_cards.review_question(self.service, None, admin, 'issue1', '', edits)
        read = review()
        for actor in [{'id':'shared','shared_account':True,'scope':'A'}, {'id':'author','person_id':'p'}]:
            with self.assertRaises(core.LearningError):
                issue_cards.review_question(self.service,None,actor,'issue1','')
        payload = {'version':q['version'],'issues_version':read['issues_version'],'stem':'修订后的设备题目',
                   'options':[q['options'][0],{'id':'extra','text':'切换前核实状态'}],'correct_option_ids':['extra'],
                   'analysis':'对照实际反馈信号','bank':'supplemental','status':'deleted'}
        with self.assertRaises(core.LearningError):
            review({**payload,'issues_version':'stale'})
        self.assertEqual(self.service._get('question',q['id'])['version'],q['version'])
        saved = review(payload)
        self.assertTrue(saved['resolved'])
        self.assertNotEqual(saved['question']['version'],q['version'])
        self.assertEqual(saved['question']['stem'],payload['stem'])
        self.assertEqual(saved['question']['answer_text'],'切换前核实状态')
        self.assertEqual(saved['question']['bank'],q['bank'])
        self.assertEqual(review()['question'],saved['question'])
        self.assertEqual(review(payload)['question'],saved['question'])
        self.assertEqual(len(self.service._all('audit')),1)
        with self.assertRaises(core.LearningError) as stale:
            review({**payload,'issues_version':saved['issues_version']})
        self.assertEqual(stale.exception.status,409)
        self.assertEqual(self.service._get('paper',paper['id'])['questions'],[q])
        self.assertEqual(self.service._get('record',paper['id']),previous_answers)
        row = self.service.list_issues(admin,{'search':'修订后的设备'})['items'][0]
        self.assertEqual(row['current_stem'],payload['stem'])
        self.assertEqual(row['question']['stem'],q['stem'])
        self.assertEqual(row['question_version'],q['version'])

    def test_question_only_report_sends_once_without_daily_assignments(self):
        self.roster = []; self.save_roster()
        self.issue()
        self.run_due()
        self.assertEqual(self.job()['status'], 'sent')
        self.assertIn('待处理质疑', json.dumps(self.send_mock.call_args.args[0], ensure_ascii=False))
        self.restart(); self.run_due()
        self.assertEqual(self.send_mock.call_count, 1)

    def test_problem_count_only_report_is_not_skipped(self):
        self.roster = []; self.save_roster()
        self.put('question', self.question(8, status='draft', problems=['选项缺失']))
        self.run_due()
        self.assertEqual(self.job()['status'], 'sent')
        content = json.dumps(self.send_mock.call_args.args[0], ensure_ascii=False)
        self.assertIn('题库待核对 1 题', content)
        self.assertNotIn('待处理质疑', content)

    def test_answer_attachment_and_unset_answer_are_not_misrepresented(self):
        self.issue(question=self.question(1, bank='duty', answer_text='', attachments=[{'kind': 'answer'}]))
        self.issue('issue2', question=self.question(2, answer_text='', correct_option_ids=[]))
        report = self.report()
        self.assertEqual([row['answer'] for row in report['question_issues']], ['见参考答案附件', '未设置'])

    def test_question_section_does_not_depend_on_yesterdays_roster(self):
        self.delete('local', 'shift_roster:' + DATE)
        self.issue()
        report = self.report()
        self.assertTrue(report['unverified'])
        self.assertEqual(len(report['question_issues']), 1)

    def test_question_correction_or_resolution_is_rechecked_before_send(self):
        self.issue()
        original = daily.collect
        def collect(*args):
            report = original(*args)
            if not getattr(collect, 'called', False):
                collect.called = True
                issue = self.service._get('issue', 'issue1', args[3])
                issue['status'] = 'resolved'
                self.service._put('issue', issue['id'], issue, args[3])
            return report
        with patch.object(daily, 'collect', side_effect=collect):
            self.run_due()
        self.assertEqual(self.job()['status'], 'sent')
        self.assertNotIn('待处理质疑', json.dumps(self.send_mock.call_args.args[0], ensure_ascii=False))


if __name__ == '__main__':
    unittest.main()
