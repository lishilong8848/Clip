"""Offline shift-bound reminder periods and durable delivery deduplication."""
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
from bin.test_learning import learning
from lan_bitable_template_portal import learning_engagement as engagement
from lan_bitable_template_portal.learning_schedule import windows

REAL_THREAD_START = threading.Thread.start
DAY = '2026-10-10'


class RepeatedReminderTests(unittest.TestCase):
    question = support.LearningTests.question

    def setUp(self):
        support.LearningTests.setUp(self)
        # This suite owns shift reminders; daily reports have a separate offline suite.
        daily = patch('lan_bitable_template_portal.learning_daily_report.send_due')
        daily.start(); self.addCleanup(daily.stop)
        fake_portal = SimpleNamespace(BUILDING_OPEN_ID_MAP={'A': 'ou_shared'})
        guard = patch.dict(sys.modules, {'lan_bitable_template_portal.portal_service': fake_portal})
        guard.start(); self.addCleanup(guard.stop)
        self.hr = {'people': {'r1': {'name': 'Worker', 'scopes': ['A'], 'selectable': True,
            'position': '值班员', 'login_ids': ['ou_person']}}}
        self.roster = [{'name': 'Worker', 'scope': 'A', 'shift': '白', 'open_id': 'ou_person'}]
        self.reader = Mock(side_effect=lambda day: {'source_date': day,
            'source_observed_at': dt.datetime.fromisoformat(day + 'T08:00:00+08:00').timestamp(),
            'people': copy.deepcopy(self.roster) if day == DAY else []})
        self.service._login_people_reader = lambda: self.hr
        self.service._shift_roster_reader = self.reader
        self.service._portal_url = lambda: 'http://portal.test:18766'
        self.service._restored = True
        with self.service.transaction() as conn:
            self.service._put('question', 'written:1', self.question(1), conn, False)
            self.service._put('settings', 'main', {**learning.DEFAULT_SETTINGS, 'enabled': True,
                'weekly_report_enabled': False}, conn, False)
            self.service._put('person', 'canonical', {'id': 'canonical', 'name': 'Worker', 'active': True,
                'scopes': ['A'], 'aliases': ['directory:r1'], 'login_ids': ['ou_person']}, conn, False)
            self.service._put('reserve', 'reserve', {'id': 'reserve', 'scope': 'A', 'date': DAY,
                'questions': [self.question(1)]}, conn, False)
            self.service._put('publication', 'personal:' + DAY, {'date': DAY,
                'created_at': DAY + 'T13:00:00+08:00', 'reserve_ids': ['reserve'], 'notify': True}, conn, False)

    def at(self, hour, minute=0, day=10):
        return dt.datetime(2026, 10, day, hour, minute, tzinfo=learning.TZ)

    def send(self, current):
        with self.service._notification_lock:
            engagement.send_due(self.service, current)

    def claim(self, *, started=False, complete=False):
        paper = {'id': 'daily', 'person_id': 'canonical', 'scope': 'A', 'date': DAY,
                 'questions': [self.question(1)]}
        if started:
            paper['started_at'] = DAY + 'T13:00:00+08:00'
        with self.service.transaction() as conn:
            self.service._put('paper', paper['id'], paper, conn, False)
            if complete:
                self.service._put('record', paper['id'], {'id': paper['id'], 'entries': {'written:1': {
                    'attempt': {'correct': True, 'submitted_at': DAY + 'T14:00:00+08:00'}}}}, conn, False)
        return paper

    def deadline_progress(self, answered, *, required=15, shift='白', needs_review=False):
        self.hr['people']['r1'].setdefault('entry_date', '2026-08-01')
        self.roster[0]['shift'] = shift
        paper = {'id': 'daily', 'person_id': 'canonical', 'scope': 'A', 'date': DAY, 'shift': shift,
                 'questions': [self.question(n) for n in range(1, required + 1)]}
        submitted_at = DAY + ('T21:00:00+08:00' if shift == '夜' else 'T14:00:00+08:00')
        entries = {f'written:{n}': {'attempt': {'correct': True, 'submitted_at': submitted_at}}
                   for n in range(1, answered + 1)}
        if needs_review:
            entries[f'written:{required}'] = {'attempt': {'submitted_at': submitted_at}, 'needs_review': True}
        with self.service.transaction() as conn:
            self.service._put('paper', 'daily', paper, conn, False)
            self.service._put('record', 'daily', {'id': 'daily', 'person_id': 'canonical', 'entries': entries}, conn, False)

    def test_deadline_day_sends_once_after_earlier_regular_reminder(self):
        self.deadline_progress(14)
        self.send(self.at(17, 29))
        self.send(self.at(17, 30))
        self.send(self.at(17, 59))
        self.send(self.at(18))
        self.assertEqual(len(self.sender.calls), 2)
        target, card, identity = self.sender.calls[-1]
        self.assertEqual(target, 'ou_person')
        self.assertIn('本班已答14/15题，只差1题', card['elements'][0]['text']['content'])
        self.assertIn('18:00', card['elements'][0]['text']['content'])
        self.assertEqual(identity, 'deadline:2026-10-10:白:canonical')
        self.assertEqual(self.service._get('engagement', identity)['status'], 'sent')

    def test_deadline_night_uses_roster_date_and_actual_required_count(self):
        self.deadline_progress(12, required=13, shift='夜')
        self.service._portal_url = lambda: 'https://lighthouse.example.test/'
        self.send(self.at(8, 30, day=11).astimezone(dt.timezone.utc))
        self.assertEqual(len(self.sender.calls), 1)
        _, card, _ = self.sender.calls[0]
        self.assertIn('12/13题，只差1题', card['elements'][0]['text']['content'])
        self.assertIn('10-11 09:00', card['elements'][0]['text']['content'])
        link = urlsplit(card['elements'][-1]['actions'][0]['url'])
        self.assertEqual((link.scheme, link.netloc, link.path), ('https', 'lighthouse.example.test', '/learning'))
        self.assertEqual(parse_qs(link.query), {'view': ['practice'], 'tab': ['today']})
        with patch.object(learning, 'now', return_value=self.at(8, 31, day=11)):
            boot = self.service.bootstrap('', {'id': 'ou_person', 'person_id': 'canonical', 'can_answer': True})
        self.assertEqual((boot['daily_duty']['date'], boot['daily_duty']['shift']), (DAY, '夜'))

    def test_deadline_excludes_unconfirmed_shortfall_or_ineligible_learner(self):
        for answered, review, entry, on_duty, open_id in (
            (13, False, '2026-08-01', True, 'ou_person'),
            (15, False, '2026-08-01', True, 'ou_person'),
            (14, True, '2026-08-01', True, 'ou_person'),
            (14, False, '2026-09-11', True, 'ou_person'),
            (14, False, '', True, 'ou_person'),
            (14, False, '2026-08-01', False, 'ou_person'),
            (14, False, '2026-08-01', True, 'ou_shared'),
        ):
            with self.subTest(answered=answered, review=review, entry=entry, on_duty=on_duty, open_id=open_id):
                self.roster[:] = [{'name': 'Worker', 'scope': 'A', 'shift': '白', 'open_id': open_id}]
                self.deadline_progress(answered, needs_review=review)
                row = self.hr['people']['r1']
                row.update(entry_date=entry, login_ids=[open_id])
                if not on_duty:
                    self.roster.clear()
                with self.service.transaction() as conn:
                    self.service._put('local', 'shift_roster', {}, conn, False)
                    self.service._put('local', 'shift_roster:' + DAY, {}, conn, False)
                self.send(self.at(17, 30))
                self.send(self.at(18))
                self.assertFalse(any(job.get('near_deadline') for job in self.service._all('engagement')))

    def test_deadline_rechecks_progress_after_queue_and_before_delivery(self):
        self.deadline_progress(14)

        def complete_with_practice():
            with self.service.transaction() as conn:
                self.service._put('paper', 'practice', {'id': 'practice', 'person_id': 'canonical',
                    'scope': 'A', 'date': DAY, 'mode': 'practice', 'questions': [self.question(16)]}, conn, False)
                self.service._put('record', 'practice', {'id': 'practice', 'person_id': 'canonical',
                    'entries': {'written:16': {'attempt': {'correct': True,
                        'submitted_at': DAY + 'T17:30:00+08:00'}}}}, conn, False)
            return 'https://lighthouse.example.test'

        self.service._portal_url = complete_with_practice
        self.send(self.at(17, 30))
        self.assertFalse(self.sender.calls)
        job = self.service._get('engagement', 'deadline:2026-10-10:白:canonical')
        self.assertEqual(job['status'], 'skipped_progress')

    def test_deadline_yields_to_regular_reminder_delivered_in_final_window(self):
        self.deadline_progress(13)
        self.send(self.at(17, 30))
        self.deadline_progress(14)
        self.send(self.at(17, 35))
        self.assertEqual(len(self.sender.calls), 1)
        self.assertTrue(self.sender.calls[0][2].startswith('unfinished:'))

    def test_deadline_replaces_pending_practice_timer_in_final_window(self):
        self.deadline_progress(14)
        with self.service.transaction() as conn:
            paper = {'id': 'practice', 'person_id': 'canonical', 'scope': 'A', 'date': DAY,
                     'mode': 'practice', 'questions': [self.question(16)], 'started_at': self.at(15, 30).isoformat()}
            self.service._put('paper', 'practice', paper, conn, False)
            engagement.ensure_timeout(self.service, paper, conn)
        self.send(self.at(17, 30))
        self.assertEqual(len(self.sender.calls), 1)
        self.assertTrue(self.sender.calls[0][2].startswith('deadline:'))
        self.assertEqual(self.service._get('engagement', 'timeout:practice')['status'], 'skipped_deadline')

    def test_deadline_without_public_url_expires_at_cutoff(self):
        self.deadline_progress(14)
        self.service._portal_url = lambda: 'http://localhost:8000'
        self.send(self.at(17, 54))
        self.service._portal_url = lambda: 'https://lighthouse.example.test'
        self.send(self.at(18))
        self.assertFalse(self.sender.calls)
        self.assertEqual(self.service._get('engagement', 'deadline:2026-10-10:白:canonical')['status'], 'expired')

    def test_deadline_retry_and_parallel_restart_keep_one_identity(self):
        self.deadline_progress(14)
        engagement.repeated_reminders(self.service, self.at(17, 25))
        self.sender.fail_once = True
        self.send(self.at(17, 30))
        self.assertEqual(len(self.sender.calls), 1, 'no regular card while the deadline card is pending')
        other = learning.LearningService(self.root, self.cloud, self.sender,
            get_login_people=lambda: self.hr, get_shift_roster=self.reader, get_portal_url=self.service._portal_url)
        other._restored = True
        with patch('threading.Thread.start', REAL_THREAD_START), ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(lambda n: engagement.send_due(self.service if n % 2 else other, self.at(17, 35)), range(8)))
        self.assertEqual(len(self.sender.calls), 2)
        self.assertEqual(len(self.sender.delivered), 1)
        self.assertEqual(self.sender.calls[0][2], self.sender.calls[1][2])

    def test_unclaimed_day_reminds_at_15_17_and_stops_at_existing_shift_end(self):
        for current in (self.at(13), self.at(14, 59), self.at(15), self.at(15), self.at(17), self.at(18), self.at(19)):
            self.send(current)
        self.assertEqual(len(self.sender.calls), 2)
        self.assertIn('尚未开始', json.dumps(self.sender.calls[0][1], ensure_ascii=False))
        self.assertEqual([c[0] for c in self.sender.calls], ['ou_person'] * 2)
        self.assertNotEqual(self.sender.calls[0][2], self.sender.calls[1][2])
        self.reader.assert_called_once_with(DAY)

    def test_started_unsubmitted_and_claimed_unstarted_are_both_covered(self):
        self.claim()
        self.send(self.at(15))
        self.assertIn('1题未提交', json.dumps(self.sender.calls[0][1], ensure_ascii=False))
        self.claim(started=True)
        self.send(self.at(17))
        self.assertEqual(len(self.sender.calls), 2)

    def test_long_day_intern_reminds_until_completed_or_day_shift_end(self):
        self.roster[0].update(group='长白',duty_kind='长白',position='运维实习生')
        self.hr['people']['r1']['position']='实习生'
        self.send(self.at(15))
        self.assertEqual([c[0] for c in self.sender.calls],['ou_person'])
        self.claim(complete=True)
        for current in (self.at(17),self.at(18),self.at(20)):
            self.send(current)
        self.assertEqual(len(self.sender.calls),1,'completion and shift end stop reminders')

    def test_autonomous_completion_stops_queued_and_future_daily_reminders(self):
        self.claim()
        engagement.repeated_reminders(self.service, self.at(15))
        pending = [j for j in self.service._all('engagement') if j.get('kind') == 'shift_timeout']
        self.assertEqual(len(pending), 1)
        with self.service.transaction() as conn:
            self.service._put('paper', 'practice', {'id': 'practice', 'person_id': 'canonical',
                'scope': 'A', 'date': DAY, 'mode': 'practice', 'questions': [self.question(1)]}, conn, False)
            self.service._put('record', 'practice', {'id': 'practice', 'person_id': 'canonical',
                'entries': {'written:1': {'attempt': {'correct': False,
                    'submitted_at': DAY + 'T14:00:00+08:00'}}}}, conn, False)
        self.send(self.at(15)); self.send(self.at(17))
        self.assertFalse(self.sender.calls)
        self.assertEqual(self.service._get('engagement', pending[0]['id'])['status'], 'skipped_completed')
        self.assertEqual(len([j for j in self.service._all('engagement') if j.get('kind') == 'shift_timeout']), 1)
        self.assertIsNone(self.service._get('record', 'daily'))

    def test_partial_autonomous_counts_are_shown_in_reminder_card(self):
        self.claim()
        with self.service.transaction() as conn:
            paper = self.service._get('paper', 'daily', conn)
            paper['questions'].append(self.question(2))
            self.service._put('paper', paper['id'], paper, conn, False)
            self.service._put('paper', 'practice', {'id': 'practice', 'person_id': 'canonical',
                'scope': 'A', 'date': DAY, 'mode': 'practice', 'questions': [self.question(1)]}, conn, False)
            self.service._put('record', 'practice', {'id': 'practice', 'person_id': 'canonical',
                'entries': {'written:1': {'attempt': {'correct': True,
                    'submitted_at': DAY + 'T14:00:00+08:00'}}}}, conn, False)
        self.send(self.at(15))
        card = json.dumps(self.sender.calls[0][1], ensure_ascii=False)
        self.assertIn('已答1/2题', card)
        self.assertIn('还有1题未提交', card)
        self.assertIn('当班自主练习', card)

    def test_night_crosses_midnight_uses_roster_date_and_authoritative_window(self):
        self.roster[0]['shift'] = '夜'
        for hour, day in ((20, 10), (22, 10), (0, 11), (2, 11), (4, 11), (6, 11), (8, 11), (9, 11)):
            self.send(self.at(hour, day=day).astimezone(dt.timezone.utc))
        deadline = windows(DAY, '夜')[1]
        expected = list(range(22, 24, 2)) + list(range(0, deadline.hour, 2))
        self.assertEqual(len(self.sender.calls), len(expected))
        self.assertTrue(all('2026-10-10:夜:A:canonical:' in c[2] for c in self.sender.calls))
        self.reader.assert_called_once_with(DAY)

    def test_finished_deleted_no_publication_no_scope_paper_or_off_duty_stop(self):
        self.claim(complete=True)
        self.send(self.at(15))
        self.assertFalse(self.sender.calls)
        with self.service.transaction() as conn:
            paper = self.service._get('paper', 'daily', conn)
            paper['deleted_at'] = DAY
            self.service._put('paper', 'daily', paper, conn, False)
        self.send(self.at(17))
        self.assertFalse(self.sender.calls)

    def test_no_applicable_published_questions_or_roster_identity_never_sends(self):
        with self.service.transaction() as conn:
            reserve = self.service._get('reserve', 'reserve', conn)
            reserve['scope'] = 'B'
            self.service._put('reserve', 'reserve', reserve, conn, False)
        self.send(self.at(15))
        self.assertFalse(self.sender.calls)
        self.assertFalse(self.service._all('engagement'))
        with self.service.transaction() as conn:
            reserve['scope'] = 'A'
            self.service._put('reserve', 'reserve', reserve, conn, False)
        self.hr['people']['r1']['inactive'] = True
        self.send(self.at(17))
        self.assertFalse(self.sender.calls)

    def test_restart_and_parallel_schedulers_send_only_one_per_period(self):
        other = learning.LearningService(self.root, self.cloud, self.sender,
            get_login_people=lambda: self.hr, get_shift_roster=self.reader, get_portal_url=self.service._portal_url)
        other._restored = True
        with patch('threading.Thread.start', REAL_THREAD_START), ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(lambda n: engagement.send_due(self.service if n % 2 else other, self.at(15)), range(8)))
        self.assertEqual(len(self.sender.calls), 1)
        self.service = other
        self.send(self.at(15))
        self.send(self.at(17))
        self.assertEqual(len(self.sender.calls), 2)

    def test_failed_send_retries_same_period_id_and_completed_paper_stops_retry(self):
        self.claim(started=True)
        self.sender.fail_once = True
        self.send(self.at(15))
        self.send(self.at(15, 1))
        self.assertEqual(len(self.sender.calls), 1)
        self.send(self.at(15, 6))
        self.assertEqual(self.sender.calls[0][2], self.sender.calls[1][2])
        self.claim(complete=True)
        self.send(self.at(17))
        self.assertEqual(len(self.sender.calls), 2)

    def test_old_delivered_period_and_original_history_are_preserved(self):
        paper = self.claim(started=True)
        old = {'id': 'timeout:daily', 'kind': 'timeout', 'paper_id': paper['id'], 'person_id': 'canonical',
               'date': DAY, 'status': 'sent', 'due_at': self.at(15).timestamp(),
               'sent_at': self.at(15).isoformat(), 'sent_to': ['ou_person']}
        with self.service.transaction() as conn:
            self.service._put('engagement', old['id'], old, conn, False)
        before = self.service._get('engagement', old['id'])
        self.send(self.at(15))
        self.assertFalse(self.sender.calls)
        self.send(self.at(17))
        self.assertEqual(len(self.sender.calls), 1)
        self.assertEqual(self.service._get('engagement', old['id']), before)

    def test_missing_roster_retains_pending_job_and_shared_accounts_never_receive(self):
        self.send(self.at(15))
        self.service._shift_roster_reader = None
        self.send(self.at(17))
        self.assertEqual(len(self.sender.calls), 1)
        self.hr['people']['r1']['login_ids'] = ['ou_shared']
        self.service._shift_roster_reader = self.reader
        self.send(self.at(17))
        self.assertEqual(len(self.sender.calls), 1)

    def test_new_app_roster_uses_canonical_alias_without_replacing_old_logins(self):
        self.claim(complete=True)
        self.hr['people']['r1']['login_ids'] = ['ou_newApp']
        self.roster[0]['open_id'] = 'ou_newApp'
        self.send(self.at(15))
        self.assertFalse(self.sender.calls, 'completion belongs to the existing canonical person')
        with self.service.transaction() as conn:
            conn.execute("DELETE FROM documents WHERE kind='record' AND key='daily'")
            paper = self.service._get('paper', 'daily', conn)
            self.service._put('paper', 'daily', paper, conn, False)
        self.send(self.at(17))
        self.assertEqual(len(self.sender.calls), 1)
        self.assertEqual(self.sender.calls[0][0], 'ou_newApp')
        self.assertIn(':canonical:', self.sender.calls[0][2])
        self.assertEqual(self.service._get('person', 'canonical')['login_ids'], ['ou_person'])
        self.assertEqual(len(self.service._all('person')), 1)

    def test_duplicate_alias_or_roster_name_does_not_guess_a_person(self):
        with self.service.transaction() as conn:
            other = {**self.service._get('person', 'canonical', conn), 'id': 'other'}
            self.service._put('person', 'other', other, conn, False)
        self.send(self.at(15))
        self.assertFalse(self.sender.calls)
        self.assertFalse(self.service._all('engagement'))

    def test_new_app_shared_duty_mapping_is_never_a_personal_recipient(self):
        from lan_bitable_template_portal.feishu_identity import TARGET_DUTY_OPEN_IDS
        shared = TARGET_DUTY_OPEN_IDS['A']
        self.hr['people']['r1']['login_ids'] = [shared]
        self.roster[0]['open_id'] = shared
        self.send(self.at(15))
        self.assertFalse(self.sender.calls)
        self.assertFalse(self.service._all('engagement'))

    def test_fresh_roster_alias_can_keep_trusted_old_hr_principal(self):
        self.claim(complete=True)
        self.roster[0]['open_id'] = 'ou_newApp'
        self.hr['people']['r1']['feishu_open_ids'] = {'current_app': 'ou_newApp'}
        self.send(self.at(15))
        self.assertFalse(self.sender.calls)
        self.assertEqual(len(self.service._all('person')), 1)

    def test_completed_after_failed_delivery_stops_retry_in_same_period(self):
        self.claim()
        self.sender.fail_once = True
        self.send(self.at(15))
        self.claim(complete=True)
        self.send(self.at(15, 6))
        self.assertEqual(len(self.sender.calls), 1)
        job = self.service._all('engagement')[0]
        self.assertEqual(job['status'], 'skipped_completed')

    def test_late_publication_and_configured_time_never_start_early(self):
        with self.service.transaction() as conn:
            publication = self.service._get('publication', 'personal:' + DAY, conn)
            publication['created_at'] = DAY + 'T14:00:00+08:00'
            self.service._put('publication', 'personal:' + DAY, publication, conn, False)
        for hour in (13, 15, 16, 17, 18):
            self.send(self.at(hour))
        self.assertEqual(len(self.sender.calls), 1)
        self.assertEqual(self.service._all('engagement')[0]['due_at'], self.at(16).timestamp() + 300)

    def test_pending_old_daily_timer_cannot_send_before_or_after_shift(self):
        paper = self.claim(started=True)
        old = {'id': 'timeout:daily', 'kind': 'timeout', 'paper_id': paper['id'], 'person_id': 'canonical',
               'date': DAY, 'status': 'pending', 'due_at': self.at(11).timestamp()}
        with self.service.transaction() as conn:
            self.service._put('engagement', old['id'], old, conn, False)
        self.send(self.at(11))
        self.send(self.at(18))
        self.assertFalse(self.sender.calls)
        self.assertEqual(self.service._get('engagement', old['id'])['status'], 'superseded')

    def test_missing_publication_and_next_day_do_not_reuse_old_questions(self):
        with self.service.transaction() as conn:
            conn.execute("DELETE FROM documents WHERE kind='publication'")
        self.send(self.at(15))
        self.send(self.at(15, day=11))
        self.assertFalse(self.sender.calls)
        self.reader.assert_not_called()

    def test_withdrawn_or_consumed_questions_do_not_remind_unclaimed_learners(self):
        with self.service.transaction() as conn:
            q = self.service._get('question', 'written:1', conn)
            q['status'] = 'draft'
            self.service._put('question', q['id'], q, conn, False)
        self.send(self.at(15))
        self.assertFalse(self.sender.calls)
        with self.service.transaction() as conn:
            q['status'] = 'published'
            self.service._put('question', q['id'], q, conn, False)
            conn.execute('INSERT INTO learning_usage VALUES(?,?,?,?,?)', ('old', q['family_id'], 'canonical', 'A', '2026-10-09'))
        self.send(self.at(17))
        self.assertFalse(self.sender.calls)

    def test_same_name_people_are_isolated_by_canonical_id_scope_and_roster_date(self):
        self.hr['people']['r2'] = {**self.hr['people']['r1'], 'scopes': ['B'], 'login_ids': ['ou_other']}
        self.roster.append({**self.roster[0], 'scope': 'B', 'shift': '夜', 'open_id': 'ou_other'})
        with self.service.transaction() as conn:
            person = {**self.service._get('person', 'canonical', conn), 'id': 'canonicalB',
                      'aliases': ['directory:r2'], 'scopes': ['B'], 'login_ids': ['ou_other']}
            self.service._put('person', 'canonicalB', person, conn, False)
            reserve = {**self.service._get('reserve', 'reserve', conn), 'id': 'reserveB', 'scope': 'B'}
            self.service._put('reserve', 'reserveB', reserve, conn, False)
            publication = self.service._get('publication', 'personal:' + DAY, conn)
            publication['reserve_ids'].append('reserveB')
            self.service._put('publication', 'personal:' + DAY, publication, conn, False)
        self.send(self.at(15))
        self.assertEqual([c[0] for c in self.sender.calls], ['ou_person'])
        self.send(self.at(22))
        self.assertEqual([c[0] for c in self.sender.calls], ['ou_person', 'ou_other'])
        self.send(self.at(0, day=11))
        self.assertEqual([c[0] for c in self.sender.calls], ['ou_person', 'ou_other', 'ou_other'])
        self.assertIn('2026-10-10:夜:B:canonicalB', self.sender.calls[-1][2])

    def test_expired_pending_period_is_not_backfilled_and_crash_lease_is_retried(self):
        engagement.repeated_reminders(self.service, self.at(15))
        job = self.service._all('engagement')[0]
        with self.service.transaction() as conn:
            job['sending_until'] = self.at(15, 1).timestamp()
            self.service._put('engagement', job['id'], job, conn, False)
        self.send(self.at(15))
        self.assertFalse(self.sender.calls)
        self.send(self.at(15, 2))
        self.assertEqual(len(self.sender.calls), 1)
        self.assertEqual(self.sender.calls[0][2], job['id'])
        engagement.repeated_reminders(self.service, self.at(17))
        self.send(self.at(18))
        self.assertEqual(len(self.sender.calls), 1)
        self.assertIn('expired', [j['status'] for j in self.service._all('engagement')])

    def test_dated_double_duty_claim_is_per_shift_and_night_completion_not_late(self):
        self.service._dated_roster = True
        self.roster.append({**self.roster[0], 'shift': '夜'})
        self.reader.side_effect = lambda day: {
            'source_date': day, 'dated_source': True,
            'source_observed_at': self.at(1, day=11).timestamp(),
            'people': copy.deepcopy(self.roster) if day == DAY else [], 'issues': []}
        actor = {'id': 'personnel_r1', 'person_id': 'canonical', 'can_answer': True,
                 'shared_account': False, 'scope': '', 'is_admin': False}
        payload = {'person_id': 'canonical', 'scope': 'A', 'date': DAY}
        with self.service.transaction() as conn:
            for number in range(2, 20):
                question = self.question(number)
                self.service._put('question', question['id'], question, conn, False)
        with patch.object(learning, 'now', return_value=self.at(13)):
            white = self.service.dispatch('paper.claim', {**payload, 'shift': '白'}, actor, {})
            self.assertEqual(self.service.dispatch('paper.claim', {**payload, 'shift': '白'}, actor, {})['id'], white['id'])
            raw_white = self.service._get('paper', white['id'])
            for question in raw_white['questions']:
                self.service.dispatch('paper.answer', {'id': white['id'], 'person_id': 'canonical',
                    'question_id': question['id'], 'option_ids': question['correct_option_ids'],
                    'operation_id': 'before-upgrade-' + question['id'],
                    'version': (self.service._get('record', white['id']) or {}).get('version', 0)}, actor, {})
            old_record = self.service._get('record', white['id'])
        with self.service.transaction() as conn:
            conn.execute('DROP INDEX learning_paper_identity')
            conn.execute('DROP INDEX learning_reserve_claim')
            conn.execute("CREATE UNIQUE INDEX learning_paper_identity ON documents(person_id,day) WHERE kind='paper' AND person_id<>'' AND COALESCE(json_extract(payload,'$.mode'),'daily')<>'practice'")
            conn.execute("CREATE UNIQUE INDEX learning_reserve_claim ON documents(person_id,day) WHERE kind='reserve' AND person_id<>''")
            conn.execute('PRAGMA user_version=4')
        self.service = learning.LearningService(self.root, self.cloud, self.sender,
            get_login_people=lambda: self.hr, get_shift_roster=self.reader,
            dated_roster=True, get_portal_url=lambda: 'http://portal.test:18766')
        self.service._restored = True
        self.assertEqual(self.service._get('record', white['id']), old_record)
        self.assertTrue((self.root / 'backups' / 'learning-before-dated-shifts.sqlite3').exists())
        with patch.object(learning, 'now', return_value=self.at(20)):
            night = self.service.dispatch('paper.claim', {**payload, 'shift': '夜'}, actor, {})
            self.assertNotEqual(night['id'], white['id'])
        with patch.object(learning, 'now', return_value=self.at(1, day=11)):
            copied = self.service.dispatch('paper.claim', {**payload, 'shift': '夜'}, actor, {})
            self.assertEqual(copied['id'], night['id'])
            listed = self.service.list_papers(actor, {'date': DAY, 'mode': 'daily', 'shift': '夜'})
            self.assertEqual([p['id'] for p in listed['items']], [night['id']])
            self.assertEqual(self.service.bootstrap('A', actor)['daily_duty']['date'], DAY)
            raw = self.service._get('paper', night['id'])
            self.assertTrue(raw['questions'])
            for question in raw['questions']:
                self.service.dispatch('paper.answer', {'id': night['id'], 'person_id': 'canonical',
                    'question_id': question['id'], 'option_ids': question['correct_option_ids'],
                    'operation_id': 'after-midnight-' + question['id'],
                    'version': (self.service._get('record', night['id']) or {}).get('version', 0)}, actor, {})
            self.assertFalse(self.service._get('record', night['id'])['late'])
            self.service.send_notifications(self.at(1, day=11))
            self.assertEqual(self.service._get('notification', 'shift:' + DAY + ':夜:ou_person')['status'], 'skipped_completed')
            self.assertFalse(self.sender.calls)
        self.assertEqual(len([p for p in self.service._all('paper') if p.get('mode') != 'practice']), 2)
        self.assertEqual(self.service._get('paper', white['id'])['shift'], '白')
        self.assertEqual(self.service._get('paper', night['id'])['shift'], '夜')
        self.assertEqual(self.service._get('record', white['id']), old_record)

    def test_unclaimed_night_link_claims_and_reopens_roster_day_after_midnight(self):
        self.roster[0]['shift'] = '夜'
        current = self.at(0, day=11)
        self.send(current)
        url = self.sender.calls[-1][1]['elements'][-1]['actions'][0]['url']
        query = parse_qs(urlsplit(url).query)
        self.assertEqual((query['date'], query['shift']), ([DAY], ['夜']))
        actor = {'id': 'personnel_r1', 'person_id': 'canonical', 'can_answer': True,
                 'shared_account': False, 'scope': '', 'is_admin': False}
        payload = {'person_id': 'canonical', 'scope': 'A', 'date': query['date'][0], 'shift': query['shift'][0]}
        with self.service.transaction() as conn:
            self.service._put('publication', 'personal:2026-10-11', {'date': '2026-10-11',
                'created_at': '2026-10-11T00:00:00+08:00', 'reserve_ids': [], 'notify': True}, conn, False)
        with patch.object(learning, 'now', return_value=current):
            claimed = self.service.dispatch('paper.claim', payload, actor, {})
            again = self.service.dispatch('paper.claim', payload, actor, {})
            opened = self.service.dispatch('paper.get', {'id': claimed['id']}, actor, {})
        self.assertEqual(claimed['date'], DAY)
        self.assertEqual(claimed['id'], 'personal:' + DAY + ':canonical')
        self.assertEqual(again['id'], claimed['id'])
        self.assertEqual(opened['date'], DAY)
        self.assertEqual(len(self.service._all('paper')), 1)
        with patch.object(learning, 'now', return_value=windows(DAY, '夜')[1]):
            with self.assertRaisesRegex(learning.LearningError, '班次已结束'):
                self.service.dispatch('paper.claim', payload, actor, {})

    def test_current_duty_entry_uses_roster_and_preserves_night_date(self):
        self.roster[0]['shift'] = '夜'
        self.send(self.at(20))
        actor = {'id': 'ou_person', 'person_id': 'canonical', 'can_answer': True}
        with patch.object(learning, 'now', return_value=self.at(8, 30, day=11)):
            duty = self.service.bootstrap('', actor)['daily_duty']
            self.assertEqual(duty, {'date': DAY, 'shift': '夜', 'scope': 'A', 'end_at': '2026-10-11T09:00:00+08:00'})
            claimed = self.service.dispatch('paper.claim', {}, actor, {})
            self.assertEqual(claimed['date'], DAY)
            result = self.service.list_papers(actor, {'date': DAY, 'mode': 'daily'})
            self.assertEqual([row['id'] for row in result['items']], [claimed['id']])
        with patch.object(learning, 'now', return_value=self.at(9, day=11)):
            self.assertIsNone(self.service.bootstrap('', actor)['daily_duty'])
            with self.assertRaisesRegex(learning.LearningError, '当前没有可领取'):
                self.service.dispatch('paper.claim', {}, actor, {})
            self.assertEqual(len(self.service._all('paper')), 1)

    def test_current_duty_entry_respects_new_hire_exemption(self):
        self.hr['people']['r1']['entry_date'] = '2026-10-01'
        actor = {'id': 'ou_person', 'person_id': 'canonical', 'can_answer': True}
        with patch.object(learning, 'now', return_value=self.at(14)):
            boot = self.service.bootstrap('', actor)
            self.assertIsNone(boot['daily_duty'])
            self.assertEqual(boot['daily_exemption']['resume_date'], '2026-11-01')
            with self.assertRaises(learning.LearningError):
                self.service.dispatch('paper.claim', {}, actor, {})

    def test_night_claim_rejects_wrong_roster_scope_person_and_invalid_window(self):
        self.roster[0]['shift'] = '夜'
        actor = {'id': 'personnel_r1', 'person_id': 'canonical', 'can_answer': True,
                 'shared_account': False, 'scope': '', 'is_admin': False}
        base = {'person_id': 'canonical', 'scope': 'A', 'date': DAY, 'shift': '夜'}
        for changed in ({'scope': 'B'}, {'person_id': 'other'}, {'shift': '白'}, {'shift': 'invalid'},
                        {'date': '2026-10-12'}, {'date': '20261010'}, {'date': DAY, 'shift': ''}):
            with self.subTest(changed=changed), patch.object(learning, 'now', return_value=self.at(0, day=11)):
                with self.assertRaises(learning.LearningError):
                    self.service.dispatch('paper.claim', {**base, **changed}, actor, {})
        self.roster[0]['scope'] = 'B'
        with patch.object(learning, 'now', return_value=self.at(0, day=11)):
            with self.assertRaisesRegex(learning.LearningError, '本人当前值班'):
                self.service.dispatch('paper.claim', base, actor, {})
        self.assertFalse(self.service._all('paper'))

    def test_cold_secondary_service_cannot_cancel_or_delay_restored_workers_period(self):
        engagement.repeated_reminders(self.service, self.at(15))
        before = self.service._all('engagement')
        cold = learning.LearningService(self.root, self.cloud, self.sender,
            get_login_people=lambda: self.hr, get_shift_roster=self.reader, get_portal_url=self.service._portal_url)
        engagement.send_due(cold, self.at(15))
        self.assertEqual(cold._all('engagement'), before)
        self.assertFalse(self.sender.calls)
        self.send(self.at(15))
        self.assertEqual(len(self.sender.calls), 1)

    def test_night_claim_rechecks_shift_end_after_roster_lookup(self):
        from lan_bitable_template_portal import learning_reminders as reminders
        self.roster[0]['shift'] = '夜'
        deadline = windows(DAY, '夜')[1]
        current = [deadline - dt.timedelta(seconds=1)]
        lookup = reminders.shift_learners
        def delayed_lookup(*args):
            result = lookup(*args)
            current[0] = deadline
            return result
        actor = {'id': 'personnel_r1', 'person_id': 'canonical', 'can_answer': True,
                 'shared_account': False, 'scope': '', 'is_admin': False}
        with patch.object(learning, 'now', side_effect=lambda: current[0]), \
             patch.object(reminders, 'shift_learners', side_effect=delayed_lookup):
            with self.assertRaisesRegex(learning.LearningError, '班次已结束'):
                self.service.dispatch('paper.claim', {'date': DAY, 'shift': '夜'}, actor, {})
        self.assertFalse(self.service._all('paper'))


if __name__ == '__main__':
    unittest.main()
