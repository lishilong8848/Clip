"""Offline sharing-exercise contracts; no production DB, model or Feishu writes."""
import asyncio
import copy
import datetime as dt
import json
import itertools
import random
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lan_bitable_template_portal.learning import LearningService, LearningError, TZ
from lan_bitable_template_portal import learning_sharing as sharing
from lan_bitable_template_portal.learning_sharing_routes import SharingRuntime
from openclaw_service.assistant.lighthouse_sharing import generate

URL = 'https://vnet.feishu.cn/docx/TestMeeting'
SOURCE = '运行参数核验后发现冷却水压差水流开关内部细小水流孔脏堵，需由获准人员按审批流程处理。' * 10
ADMIN = {'id': 'ou_admin', 'is_admin': True}
TODAY = dt.datetime(2026, 10, 14, 12, tzinfo=TZ)


def questions(count=20):
    return [{'stem': f'知识点{i}，纪要记录的故障原因为何？', 'options': ['水流孔脏堵', '设备未供电', '通讯中断', '尚未确认'],
             'correct': [0, 2] if i % 2 else [0], 'explanation': '按纪要核验原因，不自行操作。',
             'evidence': '运行参数核验后发现冷却水压差水流开关内部细小水流孔脏堵'} for i in range(count)]


def typed_questions(types, count=20):
    values = questions(count)
    for q, kind in zip(values, sharing.question_mix(count, types)):
        q['type'] = kind
        q['correct'] = [0] if kind == 'single' else [0, 2]
        if kind == 'interview':
            q.update(options=[], correct=[], reference_answer='按审批流程核验水流孔脏堵，交获准人员处理。')
    return sharing.validate_questions(values, SOURCE, types)


class SharingTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory(); self.addCleanup(self.folder.cleanup)
        self.learning = LearningService(self.folder.name)
        self.learning._restored = True
        self.core = sharing.SharingExercises(self.learning)
        self.clock = patch.object(sharing, 'now', return_value=TODAY); self.clock.start(); self.addCleanup(self.clock.stop)
        self.stamp = patch.object(sharing, 'stamp', return_value=TODAY.isoformat(timespec='seconds')); self.stamp.start(); self.addCleanup(self.stamp.stop)
        self.bid = self.core.create(URL, 'operation-fixture-01', ADMIN, ['single', 'multiple'])['id']
        with self.learning.transaction() as conn:
            batch = self.core.batch(self.bid, conn)
            batch.update(title='冷机故障分享会', status='draft', source={'text': SOURCE}, questions=sharing.validate_questions(questions(), SOURCE),
                         participants=[{'name': f'人员{i}', 'open_id': f'ou_person{i}', 'union_id': f'on_person{i}', 'person_id': f'p{i}', 'scope': 'A' if i == 0 else 'B'} for i in range(3)])
            self.learning._put('sharing_batch', self.bid, batch, conn)

    def publish(self):
        return self.core.publish(self.bid, 1, ADMIN, 'cli_bot')

    def submit(self, attempt, **kwargs):
        batch = self.core.batch(self.bid)
        qs = {q['id']: q for q in batch['questions']}
        fields = {qid: '已核验，按审批流程处理。' if qs[qid]['type'] == 'interview' else [str(i) for i in reversed(qs[qid]['correct'])] for qid in attempt['question_ids']}
        return self.core.submit({'attempt_id': attempt['id'], 'ticket': attempt['ticket']}, kwargs.get('fields', fields),
            {'union_id': kwargs.get('uid', attempt['union_id'])}, kwargs.get('app_id', 'cli_bot'), kwargs.get('allowed', lambda oid: True))

    def test_expired_card_preserves_answers_and_web_can_still_submit(self):
        self.publish()
        attempt = self.core.attempts(self.bid)[0]
        batch = self.core.batch(self.bid)
        qs = {q['id']: q for q in batch['questions']}
        answers = {qid: '现场操作说明' if qs[qid]['type'] == 'interview' else [str(i) for i in qs[qid]['correct']] for qid in attempt['question_ids']}
        with patch.object(sharing, 'now', return_value=TODAY + dt.timedelta(days=7)):
            result = self.submit(attempt)
            self.assertIn('7天', result['toast'])
            self.assertFalse(self.learning._get('sharing_attempt', attempt['id'])['submitted_at'])
            self.assertNotIn('callback', json.dumps(sharing.exercise_card(batch, attempt)))
            actor = {'id': attempt['open_id']}
            self.core.answer(self.bid, {'answers': answers, 'page': 0, 'target_page': 0, 'version': 0,
                'operation_id': 'web-after-card-expiry', 'submit': True}, actor, lambda _: True)
        self.assertTrue(self.learning._get('sharing_attempt', attempt['id'])['submitted_at'])

    def test_create_idempotency_and_admin_gate(self):
        self.assertEqual(self.core.create(URL, 'operation-fixture-01', ADMIN, ['single', 'multiple'])['id'], self.bid)
        with self.assertRaises(LearningError): self.core.create(URL, 'operation-fixture-01', {'id': 'ou_person0'})
        with self.assertRaises(LearningError): self.core.create('http://localhost/docx/Test', 'operation-fixture-02', ADMIN)

    def test_delete_one_participant_tombstones_answers_and_stops_future_private_jobs(self):
        self.publish()
        oid = 'ou_person0'
        aid = sharing.key(self.bid, oid)
        person = {'id': oid}
        version = self.core.batch(self.bid)['version']
        with self.assertRaises(LearningError):
            self.core.delete_participant(self.bid, oid, version, person)
        with self.assertRaises(LearningError):
            self.core.delete_participant(self.bid, oid, version - 1, ADMIN)
        before = self.learning._get('sharing_attempt', aid)
        with self.learning.transaction() as conn:
            attempt = self.learning._get('sharing_attempt', aid, conn)
            attempt.update(draft_answers={attempt['question_ids'][0]: [0]})
            self.learning._put('sharing_attempt', aid, attempt, conn)
            job = self.learning._get('sharing_delivery', 'paper:' + aid, conn)
            job.update(status='sent', message_id='om_demo')
            self.learning._put('sharing_delivery', job['id'], job, conn)
            self.core.enqueue(conn, 'reminder', 'pending-reminder', batch_id=self.bid, attempt_id=aid)
        self.assertTrue(next(p['can_recall'] for p in self.core.detail(self.bid, ADMIN)['participants'] if p['open_id'] == oid))
        self.assertTrue(self.core.delete_participant(self.bid, oid, version, ADMIN)['deleted'])
        tombstone = self.learning._get('sharing_attempt', aid)
        self.assertTrue(tombstone['deleted_at'])
        self.assertFalse(set(tombstone).intersection({'ticket', 'answers', 'draft_answers', 'correct'}))
        self.assertEqual(self.learning._get('sharing_delivery', 'paper:' + aid)['message_id'], 'om_demo')
        self.assertEqual(self.learning._get('sharing_delivery', 'pending-reminder')['status'], 'skipped')
        self.assertEqual(self.core.detail(self.bid, ADMIN)['total'], 2)
        self.assertEqual(len(self.core.attempts(self.bid)), 2)
        with self.assertRaises(LearningError):
            self.core.answer_detail(self.bid, ADMIN, oid)
        with self.assertRaises(LearningError):
            self.submit(before)
        with patch.object(sharing, 'now', return_value=TODAY + dt.timedelta(hours=2)):
            self.core.schedule(sharing.now())
        day = TODAY.date().isoformat()
        self.assertIsNone(self.learning._get('sharing_delivery', 'reminder:' + day + ':' + aid))
        self.assertIsNotNone(self.learning._get('sharing_delivery', 'reminder:' + day + ':' + sharing.key(self.bid, 'ou_person1')))

    def test_delete_hides_batch_stops_jobs_and_preserves_uploaded_bank_receipts(self):
        self.publish()
        jobs = self.learning._all('sharing_delivery')
        sent = next(job for job in jobs if job['kind'] == 'bank')
        sent.update(status='sent', record_id='recExistingQuestion')
        with self.learning.transaction() as conn:
            self.learning._put('sharing_delivery', sent['id'], sent, conn)
        sent = self.learning._get('sharing_delivery', sent['id'])
        version = self.core.batch(self.bid)['version']
        with self.assertRaises(LearningError): self.core.delete(self.bid, version, {'id':'ou_member'})
        with self.assertRaises(LearningError): self.core.delete(self.bid, version - 1, ADMIN)
        self.core.delete(self.bid, version, ADMIN)
        self.assertEqual(self.core.listing(ADMIN)['total'], 0)
        with self.assertRaises(LearningError): self.core.detail(self.bid, ADMIN)
        self.assertEqual(self.learning._get('sharing_delivery', sent['id']), sent)
        self.assertTrue(all(j['status'] in {'sent','skipped'} for j in self.learning._all('sharing_delivery')))
        self.core.schedule(TODAY.replace(hour=13))
        remaining = self.learning._all('sharing_delivery')
        self.assertEqual(len([job for job in remaining if job['kind'] != 'weekly']), len(jobs))
        self.assertFalse([job for job in remaining if job['kind'] == 'weekly'])
        self.assertTrue(self.core.delete(self.bid, version, ADMIN)['deleted'])
        worker = SharingRuntime(SimpleNamespace(), lambda:self.learning); worker.core = self.core
        self.assertFalse(worker.update_batch(self.bid, status='draft'))
        self.assertEqual(self.learning._get('sharing_batch', self.bid)['status'], 'deleted')

    def test_question_contracts(self):
        for mutation in ('too_few', 'too_many', 'duplicate', 'evidence', 'correct', 'duplicate_options', 'empty'):
            with self.subTest(mutation=mutation):
                qs = questions()
                if mutation == 'too_few': qs = questions(4)
                if mutation == 'too_many': qs = questions(41)
                if mutation == 'duplicate': qs[1]['stem'] = qs[0]['stem']
                if mutation == 'evidence': qs[0]['evidence'] = '原文没有这段内容，禁止生成。'
                if mutation == 'correct': qs[0]['correct'] = [True]
                if mutation == 'duplicate_options': qs[0]['options'][1] = qs[0]['options'][0]
                if mutation == 'empty': qs[0]['stem'] = ' '
                with self.assertRaises(LearningError): sharing.validate_questions(qs, SOURCE)

    def test_five_question_batch_can_edit_publish_and_grade(self):
        detail = self.core.edit(self.bid, {'version': 1, 'questions': questions(5)}, ADMIN)
        self.assertEqual(detail['question_count'], 5)
        self.core.publish(self.bid, detail['version'], ADMIN, 'cli_bot')
        expected = {q['id'] for q in self.core.batch(self.bid)['questions']}
        for attempt in self.core.attempts(self.bid):
            self.assertEqual(set(attempt['question_ids']), expected)
            self.assertEqual(len(attempt['question_ids']), 5)
            self.submit(attempt)
            self.assertEqual(self.learning._get('sharing_attempt', attempt['id'])['correct'], 5)
        self.assertEqual(self.core.detail(self.bid, ADMIN)['completed'], 3)

    def test_publish_restoration_and_version_guards(self):
        self.learning._restored = False
        with self.assertRaises(LearningError): self.publish()
        self.learning._restored = True
        with self.assertRaises(LearningError): self.core.publish(self.bid, 99, ADMIN, 'cli_bot')
        with self.assertRaises(LearningError): self.core.publish(self.bid, 1, ADMIN, '')

    def test_exempt_attendee_is_kept_but_not_assigned_reminded_or_counted(self):
        detail = self.core.edit(self.bid, {'version': 1, 'questions': questions(), 'excluded_open_ids': ['ou_person1']}, ADMIN)
        self.assertEqual((detail['attendee_total'], detail['total']), (3, 2))
        self.assertTrue(next(p for p in detail['participants'] if p['open_id'] == 'ou_person1')['exempted'])
        self.core.publish(self.bid, detail['version'], ADMIN, 'cli_bot')
        self.assertEqual({p['open_id'] for p in self.core.attempts(self.bid)}, {'ou_person0', 'ou_person2'})
        self.assertEqual(len([j for j in self.learning._all('sharing_delivery') if j['kind'] == 'paper']), 2)
        self.assertFalse(self.core.detail(self.bid, ADMIN)['error'])
        exempted = self.core.detail(self.bid, {'id': 'ou_person1'})
        self.assertEqual((exempted['total'], exempted['questions']), (0, []))
        self.core.schedule(TODAY.replace(hour=13))
        self.assertEqual(len([j for j in self.learning._all('sharing_delivery') if j['kind'] == 'reminder']), 2)
        self.submit(self.core.attempts(self.bid)[0])
        self.core.schedule(dt.datetime(2026, 10, 19, 0, tzinfo=TZ))
        job = next(j for j in self.learning._all('sharing_delivery') if j['kind'] == 'weekly' and j['date'] == '2026-10-12')
        self.assertEqual(job['reports'][0]['assigned'], 2)
        text = json.dumps(sharing.weekly_card(job, self.core.batch(self.bid), 'http://portal.test'), ensure_ascii=False)
        self.assertIn('参会 3 人 · 需答 2 人 · 免做 1 人', text)
        self.assertNotIn('人员1', text)
        with self.assertRaises(LearningError):
            self.core.edit(self.bid, {'version': self.core.batch(self.bid)['version'], 'questions': questions(), 'excluded_open_ids': []}, ADMIN)

    def test_exemptions_validate_membership_version_admin_and_empty_assignment(self):
        for excluded in ('ou_person0', ['ou_unknown'], ['ou_person0', 'ou_person0'], [None], [{}]):
            with self.subTest(excluded=excluded), self.assertRaises(LearningError):
                self.core.edit(self.bid, {'version': 1, 'questions': questions(), 'excluded_open_ids': excluded}, ADMIN)
        with self.assertRaises(LearningError):
            self.core.edit(self.bid, {'version': 1, 'questions': questions(), 'excluded_open_ids': ['ou_person0']}, {'id': 'ou_person0'})
        with self.assertRaises(LearningError):
            self.core.edit(self.bid, {'version': 0, 'questions': questions(), 'excluded_open_ids': ['ou_person0']}, ADMIN)
        detail = self.core.edit(self.bid, {'version': 1, 'questions': questions(), 'excluded_open_ids': [f'ou_person{i}' for i in range(3)]}, ADMIN)
        with self.assertRaisesRegex(LearningError, '至少保留一位'):
            self.core.publish(self.bid, detail['version'], ADMIN, 'cli_bot')
        self.assertEqual(self.core.attempts(self.bid), [])
        self.assertEqual(self.learning._all('sharing_delivery'), [])

    def test_exemptions_roundtrip_and_cloud_marker_count_only_assignments(self):
        detail = self.core.edit(self.bid, {'version': 1, 'questions': questions(), 'excluded_open_ids': ['ou_person1']}, ADMIN)
        self.core.publish(self.bid, detail['version'], ADMIN, 'cli_bot')
        batch = self.learning._get('sharing_batch', self.bid)
        self.learning._cloud = Mock()
        self.assertFalse(self.learning._sync_document(('sharing_batch', self.bid, batch['_revision'])))
        with self.learning.transaction() as conn:
            for item in self.core.attempts(self.bid, conn):
                self.learning._put('sharing_attempt', item['id'], item, conn, False)
        self.learning._sync_document(('sharing_batch', self.bid, batch['_revision']))
        self.learning._cloud.upsert_entity.assert_called_once()
        entities = [{'kind': kind, 'key': value['id'], 'payload': value}
                    for kind in sharing.KINDS for value in self.learning._all(kind)]
        with tempfile.TemporaryDirectory() as restored_root:
            recovered = LearningService(restored_root, cloud=SimpleNamespace(load_entities=lambda: entities))
            recovered.restore()
            core = sharing.SharingExercises(recovered)
            self.assertEqual((core.detail(self.bid, ADMIN)['total'], core.detail(self.bid, ADMIN)['error']), (2, ''))
            self.assertEqual(core.batch(self.bid)['excluded_open_ids'], ['ou_person1'])
            core.schedule(TODAY.replace(hour=13))
            self.assertEqual(len([j for j in recovered._all('sharing_delivery') if j['kind'] == 'reminder']), 2)

    def test_concurrent_publish_and_restart_keep_same_five(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(lambda _: self.publish(), range(8)))
        attempts = self.core.attempts(self.bid)
        self.assertEqual(len(attempts), 3)
        self.assertTrue(all(len(set(a['question_ids'])) == 5 for a in attempts))
        self.assertEqual(len([j for j in self.learning._all('sharing_delivery') if j['kind'] == 'paper']), 3)
        self.assertEqual(len([j for j in self.learning._all('sharing_delivery') if j['kind'] == 'bank']), 20)
        restored = sharing.SharingExercises(LearningService(self.folder.name))
        self.assertEqual(attempts, restored.attempts(self.bid))
        self.assertFalse(self.learning._all('paper'))

    def test_submission_set_grading_immutable_and_result_outbox_once(self):
        self.publish(); attempt = self.core.attempts(self.bid)[0]
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(lambda _: self.submit(attempt), range(8)))
        current = self.learning._get('sharing_attempt', attempt['id'])
        self.assertEqual(current['correct'], 5)
        self.submit(attempt, fields={})
        self.assertEqual(current['answers'], self.learning._get('sharing_attempt', attempt['id'])['answers'])
        self.assertEqual(len([j for j in self.learning._all('sharing_delivery') if j['kind'] == 'result']), 1)

    def test_forged_forwarded_revoked_or_partial_card_rejected(self):
        self.publish(); attempt = self.core.attempts(self.bid)[0]
        for kwargs in ({'uid': 'on_other'}, {'app_id': 'cli_other'}, {'allowed': lambda _: False}, {'fields': {}}):
            with self.subTest(kwargs=kwargs), self.assertRaises(LearningError): self.submit(attempt, **kwargs)
        with self.assertRaises(LearningError):
            self.core.submit({'attempt_id': attempt['id'], 'ticket': 'wrong'}, {}, {'union_id': attempt['union_id']}, 'cli_bot', lambda _: True)
        self.assertFalse(self.learning._get('sharing_attempt', attempt['id'])['submitted_at'])

    def test_revise_corrects_results_preserves_assignments_and_blocks_old_cards(self):
        draft = self.core.edit(self.bid, {'version': 1, 'questions': questions(5)}, ADMIN)
        self.core.publish(self.bid, draft['version'], ADMIN, 'cli_bot')
        first, second, third = self.core.attempts(self.bid)
        self.submit(first)
        stored = self.learning._get('sharing_attempt', first['id'])
        actor = {'id': second['open_id']}
        saved = {'version': 0, 'operation_id': 'fixture-draft-first', 'answers': {'q1': ['0']}}
        self.core.answer(self.bid, saved, actor, lambda _: True)
        old_jobs = {j['id'] for j in self.learning._all('sharing_delivery')}
        batch = self.core.batch(self.bid)
        qs = batch['questions']
        qs[0].update(stem='已订正的题干', correct=[1], explanation='订正解析')
        qs[1].update(correct=[1, 3])
        result = self.core.revise(self.bid, {'version': batch['version'], 'questions': qs, 'confirmed': True}, ADMIN)
        self.assertEqual((result['changed'], result['regraded']), (2, 1))
        self.assertEqual(old_jobs, {j['id'] for j in self.learning._all('sharing_delivery')})
        current = self.learning._get('sharing_attempt', first['id'])
        self.assertEqual((current['original_correct'], current['correct']), (5, 3))
        for k in ('question_ids', 'answers', 'submitted_at', 'ticket'):
            self.assertEqual(stored[k], current[k])
        self.assertEqual(self.core.answer_detail(self.bid, ADMIN, first['open_id'])['correct'], 3)
        draft = self.core.detail(self.bid, actor, compact=True)
        self.assertEqual(draft['paper']['review_ids'], ['q1'])
        self.assertEqual(draft['paper']['draft_answers'], {'q1': [0]})
        self.assertEqual(draft['paper']['question_ids'], second['question_ids'])
        self.assertTrue(all('correct' not in q and 'explanation' not in q for q in draft['questions']))
        with self.assertRaisesRegex(LearningError, '试题已更新'):
            self.core.answer(self.bid, saved, actor, lambda _: True)
        old_card = self.core.submit({'attempt_id': third['id'], 'ticket': third['ticket'], 'version': 0},
                                    {}, {'union_id': third['union_id']}, 'cli_bot', lambda _: True)
        self.assertIn('试题已更新', old_card['toast'])
        self.assertIn('已订正的题干', json.dumps(old_card['card'], ensure_ascii=False))
        self.assertFalse(self.learning._get('sharing_attempt', third['id'])['submitted_at'])
        fields = {q['id']: list(map(str, q['correct'])) for q in qs}
        self.core.answer(self.bid, dict(saved, operation_id='fixture-revised-answer', answers=fields,
                         version=draft['paper']['progress_version'], submit=True), actor, lambda _: True)
        self.assertEqual(self.learning._get('sharing_attempt', second['id'])['correct'], 5)
        self.assertEqual(len([j for j in self.learning._all('sharing_delivery') if j['kind']=='result']), 2)

    def test_revise_earlier_page_requires_review_keeps_saved_answers(self):
        draft = self.core.edit(self.bid, {'version':1, 'questions':[
            {**q,'origin':'manual'} for q in questions(6)]}, ADMIN)
        self.core.publish(self.bid, draft['version'], ADMIN, 'cli_bot')
        a = self.core.attempts(self.bid)[0]
        actor = {'id': a['open_id']}
        batch = self.core.batch(self.bid)
        page1 = {q['id']: list(map(str, q['correct'])) for q in batch['questions'][:5]}
        def answer(version, page, fields, submit=False):
            return self.core.answer(self.bid, {'page':page, 'operation_id':'fixture-operation-'+str(version),
                'version':version, 'submit':submit, 'answers':fields}, actor, lambda _:True)
        answer(0,0,page1)
        batch['questions'][0]['options'][0] = '核实后订正的选项文字'
        self.core.revise(self.bid, {'version':batch['version'],'questions':batch['questions'],'confirmed':True}, ADMIN)
        with self.assertRaisesRegex(LearningError,'第1页'):
            answer(2,1,{'q6':['0','2']},True)
        self.assertEqual(self.learning._get('sharing_attempt',a['id'])['draft_answers']['q1'],[0])
        answer(2,0,page1)
        self.assertTrue(answer(3,1,{'q6':['0','2']},True)['submitted'])

    def test_revise_version_scope_and_rollback(self):
        self.publish()
        batch = self.core.batch(self.bid)
        payload = {'version': batch['version'], 'confirmed': True, 'questions': copy.deepcopy(batch['questions'])}
        payload['questions'][0]['stem'] = '订正第一题题干'
        with self.assertRaises(LearningError):
            self.core.revise(self.bid, payload, {'id': 'ou_person0'})
        for changes in ({'confirmed': False}, {'participant_ids': []}, {'version': 1},
                        {'questions': payload['questions'][1:]}, {'questions': payload['questions'][::-1]}):
            with self.assertRaises(LearningError):
                self.core.revise(self.bid, {**payload, **changes}, ADMIN)
        for changes in ({'origin':'manual'}, {'type':'interview'}, {'correct':[20]},
                        {'options':['新内容','其它']}, {'options':batch['questions'][0]['options'][::-1]}):
            invalid = copy.deepcopy(payload)
            invalid['questions'][0].update(changes)
            with self.assertRaises(LearningError):
                self.core.revise(self.bid, invalid, ADMIN)
        self.assertEqual(self.core.batch(self.bid), batch)
        before = {a['id']:a for a in self.core.attempts(self.bid)}
        self.core.revise(self.bid, payload, ADMIN)
        with self.assertRaises(LearningError):
            self.core.revise(self.bid, payload, ADMIN)
        for a in self.core.attempts(self.bid):
            self.assertEqual(a['progress_version'], int('q1' in a['question_ids']))
            if 'q1' not in a['question_ids']:
                self.assertEqual(a, before[a['id']])

    def test_revise_closed_interview_preserves_answer_and_closed_state(self):
        qs = typed_questions(['single','multiple','interview'], 5)
        with self.learning.transaction() as conn:
            batch = self.core.batch(self.bid, conn)
            batch.update(questions=qs, question_types=['single','multiple','interview'])
            self.learning._put('sharing_batch', self.bid, batch, conn)
        self.publish()
        a = self.core.attempts(self.bid)[0]
        self.submit(a)
        before = self.learning._get('sharing_attempt', a['id'])
        with self.learning.transaction() as conn:
            batch = self.core.batch(self.bid, conn)
            batch['status'] = 'closed'
            self.learning._put('sharing_batch', self.bid, batch, conn)
        q = next(q for q in qs if q['type']=='interview')
        q.update(reference_answer='已核对的参考答案')
        self.core.revise(self.bid, {'version':batch['version'], 'confirmed':True,'questions':qs}, ADMIN)
        self.assertEqual(self.core.batch(self.bid)['status'], 'closed')
        self.assertEqual(self.core.batch(self.bid)['questions'], qs)
        self.assertEqual(self.learning._get('sharing_attempt', a['id']),before)

    def test_closed_or_published_batch_cannot_edit(self):
        self.publish()
        with self.assertRaises(LearningError): self.core.edit(self.bid, {'version': 2, 'questions': questions()}, ADMIN)
        with self.learning.transaction() as conn:
            batch = self.core.batch(self.bid, conn); batch['status'] = 'closed'
            self.learning._put('sharing_batch', self.bid, batch, conn)
        with self.assertRaises(LearningError): self.submit(self.core.attempts(self.bid)[0])

    def test_answers_hidden_until_own_submission_and_roles_isolated(self):
        self.publish()
        actor = {'id': 'ou_person0'}
        detail = self.core.detail(self.bid, actor)
        self.assertEqual(detail['total'], 1)
        self.assertEqual(len(detail['questions']), 5)
        self.assertNotIn('correct', detail['questions'][0])
        self.assertNotIn('source_text', detail)
        self.assertNotIn('ticket', json.dumps(detail))
        self.assertNotIn('union_id', json.dumps(detail))
        with self.assertRaises(LearningError): self.core.detail(self.bid, {'id': 'ou_other'})
        duty = self.core.detail(self.bid, {'id': 'ou_dutyA', 'shared_account': True, 'scope': 'A'})
        self.assertEqual(duty['total'], 1); self.assertEqual(duty['questions'], [])
        attempt = next(p for p in self.core.attempts(self.bid) if p['open_id'] == actor['id'])
        self.submit(attempt)
        self.assertIn('correct', self.core.detail(self.bid, actor)['questions'][0])

    def test_daily_reminders_at_13_only_pending_people(self):
        self.publish(); self.submit(self.core.attempts(self.bid)[0])
        self.core.schedule(TODAY)
        self.assertFalse([j for j in self.learning._all('sharing_delivery') if j['kind'] == 'reminder'])
        self.core.schedule(TODAY.replace(hour=13)); self.core.schedule(TODAY.replace(hour=14))
        self.assertEqual(len([j for j in self.learning._all('sharing_delivery') if j['kind'] == 'reminder']), 2)
        self.core.schedule((TODAY + dt.timedelta(days=1)).replace(hour=13))
        self.assertEqual(len([j for j in self.learning._all('sharing_delivery') if j['kind'] == 'reminder']), 4)

    def test_weekly_snapshot_pending_and_zero_not_conflated(self):
        self.publish(); self.submit(self.core.attempts(self.bid)[0])
        monday = dt.datetime(2026, 10, 19, 9, tzinfo=TZ)
        self.core.schedule(monday); self.core.schedule(monday)
        jobs = [j for j in self.learning._all('sharing_delivery') if j['kind'] == 'weekly']
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]['reports'][0]['submitted'], 1)
        self.assertGreater(jobs[0]['reports'][0]['choices'], 0)
        card = sharing.weekly_card(jobs[0], self.core.batch(self.bid), 'http://portal.test')
        text = json.dumps(card, ensure_ascii=False)
        self.assertIn('参会 3 人 · 已答 1 人 · 未答 2 人', text)
        self.assertIn('选择题首答平均正确率', text)
        self.assertIn('分享会练习 · 每周汇总', text)

    def test_previous_publication_never_enters_weekly_report(self):
        self.publish()
        self.submit(self.core.attempts(self.bid)[0])
        monday = dt.datetime(2026, 10, 19, 9, tzinfo=TZ)
        for status in ('published', 'closed'):
            with self.subTest(status=status), self.learning.transaction() as conn:
                batch = self.core.batch(self.bid, conn)
                batch.update(status=status, published_at='2026-10-11T23:59:59+08:00',
                             closed_at='2026-10-16T10:00:00+08:00' if status == 'closed' else '')
                self.learning._put('sharing_batch', self.bid, batch, conn)
            self.core.schedule(monday)
            self.assertFalse([j for j in self.learning._all('sharing_delivery') if j['kind'] == 'weekly'])
        with self.learning.transaction() as conn:
            batch = self.core.batch(self.bid, conn)
            batch['status'] = 'published'
            self.learning._put('sharing_batch', self.bid, batch, conn)
        self.core.schedule(monday.replace(hour=13))
        self.assertEqual(len([j for j in self.learning._all('sharing_delivery') if j['kind'] == 'reminder']), 2)

    def test_weekly_publication_uses_beijing_day_and_excludes_drafts(self):
        start, end = '2026-11-30', '2026-12-06'
        batch = {'status': 'published'}
        for value, expected in [('2026-11-29T15:59:59Z', False), ('2026-11-29T16:00:00Z', True),
                                ('2026-12-06T15:59:59Z', True), ('2026-12-06T16:00:00Z', False),
                                (None, False), ('unknown', False)]:
            with self.subTest(value=value):
                self.assertEqual(sharing.published_in_week({**batch, 'published_at': value}, start, end), expected)
        self.assertFalse(sharing.published_in_week({'status': 'draft', 'published_at': start}, start, end))

    def test_weekly_group_receipt_covers_multiple_batches_once(self):
        self.publish()
        second = self.core.create(URL, 'operation-fixture-02', ADMIN, ['single', 'multiple'])['id']
        with self.learning.transaction() as conn:
            first = self.core.batch(self.bid, conn)
            draft = self.core.batch(second, conn)
            draft.update(status='draft', title='第二场分享会', source=first['source'],
                         questions=first['questions'], participants=first['participants'])
            self.learning._put('sharing_batch', second, draft, conn)
        self.core.publish(second, 1, ADMIN, 'cli_bot')
        monday = dt.datetime(2026, 10, 19, 9, tzinfo=TZ)
        self.core.schedule(monday)
        self.core.schedule(monday)
        jobs = [job for job in self.learning._all('sharing_delivery') if job['kind'] == 'weekly']
        self.assertEqual(len(jobs), 1)
        job = jobs[0]
        self.assertEqual({row['batch_id'] for row in job['reports']}, {self.bid, second})
        card = json.dumps(sharing.weekly_card(job, None, 'http://portal.test'), ensure_ascii=False)
        self.assertIn('分享会 2 场', card)
        self.assertIn('冷机故障分享会', card)
        self.assertIn('第二场分享会', card)
        for batch_id in (self.bid, second):
            self.assertEqual(self.core.detail(batch_id, ADMIN)['weekly_reports'][0]['date'], job['date'])
        cloud = SimpleNamespace(upsert_entity=Mock())
        with patch.object(self.learning, '_cloud', cloud):
            self.learning._sync_document(('sharing_delivery', job['id'], job['_revision']))
        cloud.upsert_entity.assert_called_once()
        self.assertFalse(self.learning._get('sharing_delivery', job['id'])['_dirty'])

    def test_weekly_late_restart_counts_cutoff_not_mondays_answers(self):
        self.publish()
        with patch.object(sharing, 'stamp', return_value='2026-10-19T08:00:00+08:00'):
            for attempt in self.core.attempts(self.bid): self.submit(attempt)
        self.core.schedule(dt.datetime(2026, 10, 20, 9, tzinfo=TZ))
        job = next(j for j in self.learning._all('sharing_delivery') if j['kind'] == 'weekly')
        self.assertEqual(job['reports'][0]['choices'], 0)

    def test_cloud_roundtrip_preserves_papers_grades_and_tickets(self):
        self.publish(); self.submit(self.core.attempts(self.bid)[0])
        entities = [{'kind': kind, 'key': value['id'], 'payload': value}
                    for kind in sharing.KINDS for value in self.learning._all(kind)]
        cloud = SimpleNamespace(load_entities=lambda: entities)
        with tempfile.TemporaryDirectory() as restored_root:
            restored = LearningService(restored_root, cloud=cloud)
            restored.restore()
            recovered = sharing.SharingExercises(restored)
            self.assertEqual(self.core.attempts(self.bid), recovered.attempts(self.bid))
            self.assertEqual(len(recovered.detail(self.bid, ADMIN)['questions']), 20)

    def test_normalized_punctuation_evidence_and_partial_restore(self):
        qs = questions(); qs[0]['evidence'] = '注意:仅核验,不得操作。'
        sharing.validate_questions(qs, SOURCE + '注意：仅核验，不得操作。')
        self.publish()
        with self.learning.transaction() as conn:
            conn.execute("DELETE FROM documents WHERE kind='sharing_attempt' AND key=?", (self.core.attempts(self.bid, conn)[0]['id'],))
        self.assertIn('恢复不完整', self.core.detail(self.bid, ADMIN)['error'])
        self.core.schedule(TODAY.replace(hour=13))
        self.assertFalse([j for j in self.learning._all('sharing_delivery') if j['kind'] == 'reminder'])

    def test_cloud_publication_marker_waits_for_all_assignments(self):
        self.publish()
        batch = self.learning._get('sharing_batch', self.bid)
        self.learning._cloud = Mock()
        self.assertFalse(self.learning._sync_document(('sharing_batch', self.bid, batch['_revision'])))
        self.learning._cloud.upsert_entity.assert_not_called()
        with self.learning.transaction() as conn:
            for item in self.core.attempts(self.bid, conn): self.learning._put('sharing_attempt', item['id'], item, conn, False)
        self.learning._sync_document(('sharing_batch', self.bid, batch['_revision']))
        self.learning._cloud.upsert_entity.assert_called_once()
        with self.learning.transaction() as conn:
            batch = self.core.batch(self.bid, conn); batch.update(status='draft', version=1)
            self.learning._put('sharing_batch', self.bid, batch, conn)
        with self.assertRaises(LearningError): self.publish()

    def test_large_cards_are_rejected_atomically_before_any_assignment(self):
        with self.learning.transaction() as conn:
            batch = self.core.batch(self.bid, conn)
            for i, q in enumerate(batch['questions']):
                q['stem'] = str(i) + '题' * 490
                q['options'] = [str(n) + '选' * 290 for n in range(6)]
                q['explanation'] = '析' * 590
                q['evidence'] = '据' * 790
            batch['source']['text'] += '据' * 790
            self.learning._put('sharing_batch', self.bid, batch, conn)
        with self.assertRaises(LearningError): self.publish()
        self.assertEqual(self.core.attempts(self.bid), [])
        self.assertEqual(self.learning._all('sharing_delivery'), [])

    def test_card_five_questions_and_no_answers_before_submission(self):
        self.publish(); batch = self.core.batch(self.bid); attempt = self.core.attempts(self.bid)[0]
        card = sharing.exercise_card(batch, attempt)
        form = card['body']['elements'][-1]
        selectors = [e for e in form['elements'] if e['tag'] in {'select_static', 'multi_select_static'}]
        self.assertEqual(len(selectors), 5)
        self.assertNotIn('正确答案', json.dumps(card, ensure_ascii=False))
        self.assertNotIn('正确选项', json.dumps(card, ensure_ascii=False))
        self.submit(attempt)
        result = sharing.exercise_card(batch, self.learning._get('sharing_attempt', attempt['id']), result=True)
        self.assertEqual(json.dumps(result, ensure_ascii=False).count('正确答案'), 5)

    def test_result_marks_wrong_selected_red_correct_and_missed_green_without_regrading(self):
        qs = questions(5)
        qs[0]['options'][1] = '<at id=all>所有人</at> [链接](https://example.invalid)'
        with self.learning.transaction() as conn:
            batch = self.core.batch(self.bid, conn)
            batch['questions'] = sharing.validate_questions(qs, SOURCE)
            self.learning._put('sharing_batch', self.bid, batch, conn)
        self.publish()
        attempt = self.core.attempts(self.bid)[0]
        fields = {q['id']: [str(i) for i in q['correct']] for q in self.core.batch(self.bid)['questions']}
        fields.update(q1=['1'], q2=['0', '1'])
        before = json.dumps(sharing.exercise_card(self.core.batch(self.bid), attempt), ensure_ascii=False)
        self.assertNotIn('【正确', before)
        response = self.submit(attempt, fields=fields)
        content = '\n'.join(e['content'] for e in response['card']['body']['elements'] if e['tag'] == 'markdown')
        self.assertIn('<font color="red">B. &lt;at', content)
        self.assertNotIn('<at id=', content)
        self.assertIn(r'\[链接\]\(https://example.invalid\)', content)
        self.assertIn('<font color="green">A. 水流孔脏堵 【正确·漏选】</font>', content)
        self.assertIn('<font color="green">A. 水流孔脏堵 【正确·已选】</font>', content)
        self.assertIn('<font color="green">C. 通讯中断 【正确·漏选】</font>', content)
        self.assertIn('<font color="red">B. 设备未供电 【错选】</font>', content)
        self.assertNotIn('<font color="red">D.', content)
        saved = self.learning._get('sharing_attempt', attempt['id'])
        self.assertEqual(saved['correct'], 3)
        replay = self.submit(attempt)
        self.assertEqual(response['card'], replay['card'])
        self.assertEqual(len([j for j in self.learning._all('sharing_delivery') if j['kind'] == 'result']), 1)

    def test_model_generation_is_structured_and_no_attendance_leak(self):
        model = Mock(); model.complete.return_value = json.dumps({'questions': questions()[:5]})
        result = generate(model, {'source': SOURCE + '\n参会人：@保密人员\n', 'previous': [], 'count': 5})
        self.assertEqual(len(result['questions']), 5)
        self.assertIsNone(model.complete.call_args.kwargs['max_tokens'])
        self.assertNotIn('保密人员', json.dumps(model.complete.call_args.args, ensure_ascii=False))
        model.complete.return_value = '{bad json'
        with self.assertRaises(ValueError): generate(model, {'source': SOURCE, 'previous': [], 'count': 5})

    def test_all_type_combinations_and_weighted_personal_papers(self):
        for size in range(1, 4):
            for types in itertools.combinations(sharing.QUESTION_TYPES, size):
                types = list(types)
                for count in (5, 10, 20, 40):
                    with self.subTest(types=types, count=count):
                        qs = typed_questions(types, count)
                        self.assertEqual({q['type'] for q in qs}, set(types))
                        selected = sharing.sample_questions(qs, random.Random(1))
                        self.assertEqual(len(set(selected)), 5)
                        self.assertEqual({q['type'] for q in qs if q['id'] in selected}, set(types))
        mix = sharing.question_mix(20, list(sharing.QUESTION_TYPES))
        self.assertEqual([mix.count(k) for k in sharing.QUESTION_TYPES], [12, 6, 2])

    def test_question_type_input_and_reference_validation(self):
        for values in ([], None, 'single', ['single', 'single'], ['unknown'], [{}]):
            with self.subTest(values=values), self.assertRaises(LearningError): sharing.selected_types(values)
        qs = typed_questions(['interview'], 5)
        for bad in ('', '答' * 1001, []):
            invalid = copy.deepcopy(qs); invalid[0]['reference_answer'] = bad
            with self.assertRaises(LearningError): sharing.validate_questions(invalid, SOURCE, ['interview'])
        with self.assertRaises(LearningError): sharing.validate_questions(qs, SOURCE, ['single'])
        with self.assertRaises(LearningError): sharing.validate_questions(qs, SOURCE, ['single', 'interview'])
        with self.assertRaises(LearningError): self.core.create(URL, 'operation-fixture-01', ADMIN, ['interview'])

    def test_new_batches_default_single_and_legacy_drafts_remain_publishable(self):
        bid = self.core.create(URL, 'default-type-operation', ADMIN)['id']
        self.assertEqual(self.core.batch(bid)['question_types'], ['single'])
        with self.learning.transaction() as conn:
            batch = self.core.batch(self.bid, conn); batch.pop('question_types')
            self.learning._put('sharing_batch', self.bid, batch, conn)
        self.publish()
        self.assertEqual(len(self.core.attempts(self.bid)), 3)
        self.assertEqual(self.core.detail(self.bid, ADMIN)['question_types'], ['single', 'multiple'])

    def test_mixed_and_all_text_cards_keep_answers_without_fabricating_grades(self):
        expected_choices = {}
        for types, choice_count in ((list(sharing.QUESTION_TYPES), 4), (['interview'], 0)):
            with self.subTest(types=types):
                bid = self.core.create(URL, 'new-batch-' + '-'.join(types), ADMIN, types)['id']
                batch = self.core.batch(self.bid)
                batch.update(id=bid, question_types=types, questions=typed_questions(types), version=1)
                with self.learning.transaction() as conn: self.learning._put('sharing_batch', bid, batch, conn)
                self.core.publish(bid, 1, ADMIN, 'cli_bot')
                batch = self.core.batch(bid); attempt = self.core.attempts(bid)[0]
                qmap = {q['id']: q for q in batch['questions']}
                form = sharing.exercise_card(batch, attempt)['body']['elements'][-1]['elements']
                self.assertEqual(len([e for e in form if e['tag'] == 'input']), 5 - choice_count)
                hidden = self.core.detail(bid, {'id': attempt['open_id']})['questions']
                self.assertTrue(all('reference_answer' not in q for q in hidden))
                raw = '先按审批流程核验。' * 50
                fields = {qid: raw if qmap[qid]['type'] == 'interview' else [str(i) for i in reversed(qmap[qid]['correct'])] for qid in attempt['question_ids']}
                text_id = next(qid for qid in attempt['question_ids'] if qmap[qid]['type'] == 'interview')
                for invalid in (' ', '答' * 1001, ['0']):
                    with self.assertRaises(LearningError):
                        self.core.submit({'attempt_id': attempt['id'], 'ticket': attempt['ticket']}, {**fields, text_id: invalid},
                                         {'union_id': attempt['union_id']}, 'cli_bot', lambda _: True)
                response = self.core.submit({'attempt_id': attempt['id'], 'ticket': attempt['ticket']}, fields,
                                           {'union_id': attempt['union_id']}, 'cli_bot', lambda _: True)
                self.assertTrue(response['ok'])
                saved = self.learning._get('sharing_attempt', attempt['id'])
                self.assertEqual(saved['correct'], choice_count)
                self.assertEqual(saved['answers'][text_id], raw)
                card = json.dumps(sharing.exercise_card(batch, saved, result=True), ensure_ascii=False)
                self.assertIn('参考答案', card)
                self.assertIn('不计入选择题正确率', card)
                self.assertIn('完整作答已保存', card)
                expected_choices[bid] = choice_count
                sync = self.core.detail(bid, ADMIN)['bank_sync']
                self.assertEqual(sync, {'total': 20, 'synced': 0, 'failed': 0, 'error': ''})

        self.core.schedule(dt.datetime(2026, 10, 19, tzinfo=TZ))
        weekly = next(j for j in self.learning._all('sharing_delivery') if j['kind'] == 'weekly')
        self.assertEqual({row['batch_id']: row['choices'] for row in weekly['reports']}, expected_choices)
        self.assertTrue(all(row['answered'] == 5 for row in weekly['reports']))

    def test_model_obeys_requested_types_and_defers_mismatch_to_shared_validation(self):
        qs = typed_questions(list(sharing.QUESTION_TYPES), 5)
        payload = {'source': SOURCE, 'previous': [], 'count': 5, 'question_types': [q['type'] for q in qs]}
        model = Mock(); model.complete.return_value = json.dumps({'questions': qs})
        self.assertEqual(generate(model, payload)['questions'], qs)
        model.complete.return_value = json.dumps({'questions': questions(5)})
        values = generate(model, payload)['questions']
        self.assertEqual(values, questions(5))
        with self.assertRaises(LearningError):
            sharing.validate_questions(values, SOURCE, list(sharing.QUESTION_TYPES))


class SourceTests(unittest.TestCase):
    def portal(self, *, repeated=False, changed=False):
        def call(method, url, **kwargs):
            if url.endswith('/raw_content'):
                data = {'content': SOURCE + '\n参会人：@人员甲@人员乙\n'}
            elif url.endswith('/blocks'):
                prefix = 'on_' if kwargs['params']['user_id_type'] == 'union_id' else 'ou_'
                data = {'items': [{'text': {'elements': [{'text_run': {'content': '参会人：'}}, {'mention_user': {'user_id': prefix + 'one'}}, {'mention_user': {'user_id': prefix + 'two'}}]}},
                    {'text': {'elements': [{'text_run': {'content': '待办负责人'}}, {'mention_user': {'user_id': prefix + 'notattending'}}]}}],
                    'has_more': repeated, 'page_token': 'same'}
            else:
                calls[0] += 1
                data = {'document': {'revision_id': calls[0] if changed else 1, 'title': '纪要'}}
            return {'code': 0, 'data': data}
        calls = [0]
        return SimpleNamespace(_auth_headers=lambda: {}, _request_payload=call)

    def test_explicit_attendance_only_and_both_app_identity_types(self):
        source = sharing.read_source(self.portal(), URL)
        self.assertEqual([p['open_id'] for p in source['participants']], ['ou_one', 'ou_two'])
        self.assertEqual(source['participants'][0]['union_id'], 'on_one')

    def test_pagination_loops_and_moving_revision_rejected(self):
        for portal in (self.portal(repeated=True), self.portal(changed=True)):
            with self.assertRaises(LearningError): sharing.read_source(portal, URL)


class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_weekly_pending_legacy_empty_or_carryover_never_sends(self):
        setup = SharingTests(); setup.setUp(); self.addCleanup(setup.doCleanups)
        setup.publish()
        worker = SharingRuntime(SimpleNamespace(), lambda: setup.learning); worker.core = setup.core
        for suffix, reports in [('empty', []), ('carryover', [{'batch_id': setup.bid}])]:
            identity = 'weekly:legacy:' + suffix
            with setup.learning.transaction() as conn:
                setup.core.enqueue(conn, 'weekly', identity, date='2026-10-19', end='2026-10-25', reports=reports)
            job = setup.learning._get('sharing_delivery', identity)
            with patch('lan_bitable_template_portal.feishu_delivery.send_agent_message', new_callable=AsyncMock) as sender:
                await worker.send(job)
                sender.assert_not_awaited()
            saved = setup.learning._get('sharing_delivery', identity)
            self.assertEqual(saved['status'], 'skipped')
            self.assertFalse(saved.get('message_id'))

    async def test_legacy_weekly_mixed_reports_filter_before_first_attempt(self):
        setup = SharingTests(); setup.setUp(); self.addCleanup(setup.doCleanups)
        setup.publish()
        setup.core.schedule(dt.datetime(2026, 10, 19, tzinfo=TZ))
        job = next(j for j in setup.learning._all('sharing_delivery') if j['kind'] == 'weekly')
        outside = {**job['reports'][0], 'batch_id': 'old-batch', 'title': '周外分享会'}
        with setup.learning.transaction() as conn:
            batch = setup.core.batch(setup.bid, conn)
            setup.learning._put('sharing_batch', 'old-batch',
                                {**batch, 'id': 'old-batch', 'published_at': '2026-10-11T09:00:00+08:00'}, conn)
        worker = SharingRuntime(SimpleNamespace(), lambda: setup.learning); worker.core = setup.core
        setup.learning._portal_url = lambda: 'http://portal.test'
        guard = SimpleNamespace(external_real_write_guard=lambda: {'real_write_allowed': True})
        sender = AsyncMock(return_value={'message_id': 'om_summary'})
        with patch.dict(sys.modules, {'lan_bitable_template_portal.portal_service': guard}), patch(
                'lan_bitable_template_portal.feishu_delivery.send_agent_message', sender):
            legacy = {**job, 'reports': [*job['reports'], outside]}
            await worker.send(legacy)
            sender.assert_awaited_once()
            self.assertNotIn(outside['title'], json.dumps(sender.call_args.args[2], ensure_ascii=False))
            self.assertEqual(legacy['reports'], job['reports'])
            await worker.send(legacy)
            attempted = {**job, 'id': 'weekly:legacy:attempted', 'reports': [*job['reports'], outside], 'failures': 1}
            await worker.send(attempted)
            sender.assert_awaited_once()
        self.assertEqual(attempted['status'], 'skipped')
        self.assertIn('核对原回执', attempted['error'])

    async def test_weekly_group_summary_uses_agent_only_and_preserves_pending_on_failure(self):
        from lan_bitable_template_portal.feishu_delivery import FeishuDeliveryError
        from lan_bitable_template_portal.learning_engagement import WEEKLY_CHAT_ID
        setup = SharingTests(); setup.setUp(); self.addCleanup(setup.doCleanups)
        setup.publish(); setup.core.schedule(dt.datetime(2026, 10, 19, tzinfo=TZ))
        job = next(j for j in setup.learning._all('sharing_delivery') if j['kind'] == 'weekly')
        setup.learning._portal_url = lambda: 'http://portal.test'
        setup.learning._send = Mock(side_effect=AssertionError('weekly reports must not use the old app'))
        worker = SharingRuntime(SimpleNamespace(), lambda: setup.learning); worker.core = setup.core
        guard = SimpleNamespace(external_real_write_guard=lambda: {'real_write_allowed': True})
        sender = AsyncMock(side_effect=FeishuDeliveryError('智能体未加入汇总群'))
        with patch.dict(sys.modules, {'lan_bitable_template_portal.portal_service': guard}), patch(
                'lan_bitable_template_portal.feishu_delivery.send_agent_message', sender):
            for _ in range(6):
                await worker.send(job)
                job = setup.learning._get('sharing_delivery', job['id'])
            self.assertEqual(job['status'], 'pending')
            self.assertIn('智能体未加入', job['error'])
            sender.side_effect = None; sender.return_value = {'message_id': 'om_summary', 'chat_id': WEEKLY_CHAT_ID}
            await worker.send(job)
        self.assertEqual(setup.learning._get('sharing_delivery', job['id'])['status'], 'sent')
        self.assertEqual(setup.learning._get('sharing_delivery', job['id'])['message_id'], 'om_summary')
        self.assertTrue(all(call.args[1] == WEEKLY_CHAT_ID for call in sender.call_args_list))
        self.assertEqual(len({call.kwargs['message_uuid'] for call in sender.call_args_list}), 1)
        setup.learning._send.assert_not_called()

    async def test_new_answer_results_take_priority_over_older_bank_uploads(self):
        setup = SharingTests(); setup.setUp(); self.addCleanup(setup.doCleanups)
        setup.publish(); setup.submit(setup.core.attempts(setup.bid)[0])
        with setup.learning.transaction() as conn:
            for job in setup.learning._all('sharing_delivery', conn):
                if job['kind'] == 'paper':
                    job['status'] = 'sent'; setup.learning._put('sharing_delivery', job['id'], job, conn)
        worker = SharingRuntime(SimpleNamespace(), lambda: setup.learning); worker.core = setup.core
        with patch('lan_bitable_template_portal.learning_sharing_routes.now', return_value=TODAY):
            jobs = worker.pending('sharing_delivery', 5)
        self.assertEqual(jobs[0]['kind'], 'result')
        self.assertTrue(all(job['kind'] == 'bank' for job in jobs[1:]))

    async def test_bank_retry_does_not_send_cards_and_persists_record_receipt(self):
        setup = SharingTests(); setup.setUp(); self.addCleanup(setup.doCleanups)
        setup.publish()
        jobs = setup.learning._all('sharing_delivery')
        paper_jobs = [j for j in jobs if j['kind'] == 'paper']
        bank_job = next(j for j in jobs if j['kind'] == 'bank')
        worker = SharingRuntime(SimpleNamespace(), lambda: setup.learning); worker.core = setup.core
        worker.bot = Mock(side_effect=AssertionError('Bank sync must not send messages'))
        from lan_bitable_template_portal.learning_cloud import LearningCloudWriteUncertain
        worker.question_bank = Mock()
        worker.question_bank.save_sharing_question.side_effect = [LearningCloudWriteUncertain('写入结果未知'), 'recSaved']
        guard = SimpleNamespace(external_real_write_guard=lambda: {'real_write_allowed': True})
        with patch.dict(sys.modules, {'lan_bitable_template_portal.portal_service': guard}):
            await worker.send(bank_job)
            current = setup.learning._get('sharing_delivery', bank_job['id'])
            self.assertEqual(current['status'], 'pending')
            self.assertEqual(current['failures'], 1)
            self.assertIn('写入结果未知', setup.core.detail(setup.bid, ADMIN)['bank_sync']['error'])
            worker.update_batch(setup.bid, status='closed')
            await worker.send(current)
        receipt = setup.learning._get('sharing_delivery', bank_job['id'])
        self.assertEqual((receipt['status'], receipt['record_id']), ('sent', 'recSaved'))
        self.assertEqual([c.args[-1] for c in worker.question_bank.save_sharing_question.call_args_list], [bank_job['id']] * 2)
        self.assertEqual([j for j in setup.learning._all('sharing_delivery') if j['kind'] == 'paper'], paper_jobs)
        self.assertEqual(setup.core.detail(setup.bid, ADMIN)['bank_sync']['synced'], 1)
        await worker.close(); worker.question_bank.close.assert_called_once()

    async def test_revision_worker_uses_latest_question_and_original_receipt_for_stale_job(self):
        setup = SharingTests(); setup.setUp(); self.addCleanup(setup.doCleanups)
        setup.publish()
        jid = f'bank:{setup.bid}:q1'
        stale = setup.learning._get('sharing_delivery', jid)
        worker = SharingRuntime(SimpleNamespace(), lambda: setup.learning); worker.core = setup.core
        worker.bot = Mock(side_effect=AssertionError('Revision must not send cards'))
        worker.question_bank = Mock()
        worker.question_bank.save_sharing_question.return_value = 'recSaved'
        guard = SimpleNamespace(external_real_write_guard=lambda: {'real_write_allowed': True})
        with patch.dict(sys.modules, {'lan_bitable_template_portal.portal_service': guard}):
            await worker.send(stale)
            batch = setup.core.batch(setup.bid)
            original = batch['questions'][0]['stem']
            batch['questions'][0]['stem'] = '订正后的冷机故障分享会第一题'
            setup.core.revise(setup.bid, {'version': batch['version'], 'confirmed': True,
                                          'questions': batch['questions']}, ADMIN)
            writes = []

            def capture(current, question, job_id, *, revision):
                writes.append((job_id, revision['record_id'], revision['previous_questions'][0]['stem'], question['stem']))
                return revision['record_id']

            worker.question_bank.save_sharing_question.side_effect = capture
            await worker.send(stale)
            await worker.send(stale)
        self.assertEqual(writes, [(jid, 'recSaved', original, batch['questions'][0]['stem'])])
        receipt = setup.learning._get('sharing_delivery', jid)
        self.assertEqual((receipt['status'], receipt['record_id']), ('sent', 'recSaved'))
        self.assertNotIn('previous_questions', receipt)
        worker.bot.assert_not_called()
        await worker.close()

    async def test_bank_guard_blocks_remote_write(self):
        setup = SharingTests(); setup.setUp(); self.addCleanup(setup.doCleanups)
        setup.publish()
        worker = SharingRuntime(SimpleNamespace(), lambda: setup.learning); worker.core = setup.core
        worker.question_bank = Mock()
        guard = SimpleNamespace(external_real_write_guard=lambda: {'real_write_allowed': False})
        job = next(j for j in setup.learning._all('sharing_delivery') if j['kind'] == 'bank')
        with patch.dict(sys.modules, {'lan_bitable_template_portal.portal_service': guard}): await worker.send(job)
        worker.question_bank.save_sharing_question.assert_not_called()
        self.assertEqual(setup.learning._get('sharing_delivery', job['id'])['status'], 'pending')

    async def test_meeting_questions_reach_non_duty_attendees_only(self):
        setup = SharingTests(); setup.setUp(); self.addCleanup(setup.doCleanups)
        setup.learning._login_people_reader = lambda: {'people': {
            str(i): {'scopes': ['A'], 'selectable': True, 'position': '工程师', 'login_ids': [f'ou_person{i}']}
            for i in range(4)}}
        setup.publish()
        post = AsyncMock(return_value=SimpleNamespace(json=lambda: {'code': 0, 'data': {'message_id': 'om_fixture'}}))
        bot = SimpleNamespace(config={'app_id': 'cli_bot'}, messenger=SimpleNamespace(
            client=AsyncMock(return_value=SimpleNamespace(post=post)), headers=AsyncMock(return_value={})))
        worker = SharingRuntime(SimpleNamespace(feishu_assistant_channel=bot), lambda: setup.learning)
        worker.core = setup.core; worker.allowed = lambda _: True
        guard = SimpleNamespace(BUILDING_OPEN_ID_MAP={}, external_real_write_guard=lambda: {'real_write_allowed': True})
        with patch.dict(sys.modules, {'lan_bitable_template_portal.portal_service': guard}):
            from lan_bitable_template_portal.learning_reminders import duty_recipients
            self.assertEqual(duty_recipients(setup.learning), set())
            for job in setup.learning._all('sharing_delivery'):
                if job['kind'] != 'paper': continue
                await worker.send(job)
        self.assertEqual({call.kwargs['json']['receive_id'] for call in post.await_args_list},
                         {'on_person0', 'on_person1', 'on_person2'})
        self.assertTrue(all(job['status'] == 'sent' for job in setup.learning._all('sharing_delivery') if job['kind'] == 'paper'))

    async def test_generation_exhausts_grounded_content_instead_of_fixing_short_minutes_to_five(self):
        setup = SharingTests(); setup.setUp(); self.addCleanup(setup.doCleanups)
        for text, expected in ((SOURCE, 5), (SOURCE, 8), (SOURCE + '补' * (24000 - len(SOURCE)), 40)):
            with self.subTest(expected=expected):
                async def generate_questions(owner, source, previous, count, question_types):
                    self.assertEqual(owner, ADMIN['id'])
                    self.assertEqual(source, text)
                    values = questions(expected)[len(previous):len(previous) + count]
                    for q, kind in zip(values, question_types):
                        q.update(type=kind, correct=[0] if kind == 'single' else [0,2])
                    return values
                generate_mock = AsyncMock(side_effect=generate_questions)
                worker = SharingRuntime(SimpleNamespace(service=object(), generate_sharing_questions=generate_mock), lambda: setup.learning)
                worker.core = setup.core
                source = {'text': text, 'title': '纪要', 'participants': []}
                with patch('lan_bitable_template_portal.learning_sharing_routes.read_source', return_value=source):
                    await worker.generate(setup.core.batch(setup.bid))
                batch = setup.core.batch(setup.bid)
                self.assertEqual(batch['status'], 'draft', batch.get('error'))
                self.assertEqual(len(batch['questions']), expected)
                self.assertEqual(generate_mock.await_count, min(8, expected // 5 + 1))
                self.assertEqual(setup.learning._all('sharing_attempt'), [])
                self.assertEqual(setup.learning._all('sharing_delivery'), [])

    async def test_callback_stays_local_and_enforces_app_identity(self):
        setup = SharingTests(); setup.setUp(); self.addCleanup(setup.doCleanups)
        setup.publish(); attempt = setup.core.attempts(setup.bid)[0]
        worker = SharingRuntime(SimpleNamespace(), lambda: setup.learning)
        worker.core = setup.core; worker.allowed = lambda _: True
        batch = setup.core.batch(setup.bid); qs = {q['id']: q for q in batch['questions']}
        payload = {'header': {'app_id': 'cli_bot', 'event_type': 'card.action.trigger'}, 'event': {
            'operator': {'union_id': attempt['union_id']}, 'action': {'value': {'kind': 'sharing_exercise', 'attempt_id': attempt['id'], 'ticket': attempt['ticket']},
                'form_value': {qid: [str(i) for i in qs[qid]['correct']] for qid in attempt['question_ids']}}}}
        self.assertFalse((await worker.callback(payload, 'cli_other'))['ok'])
        self.assertTrue((await worker.callback(payload, 'cli_bot'))['ok'])
        self.assertTrue(worker.wake.is_set())

    async def test_completed_person_skips_queued_reminder(self):
        setup = SharingTests(); setup.setUp(); self.addCleanup(setup.doCleanups)
        setup.publish(); attempt = setup.core.attempts(setup.bid)[0]
        setup.core.schedule(TODAY.replace(hour=13))
        setup.submit(attempt)
        job = next(j for j in setup.learning._all('sharing_delivery') if j['kind'] == 'reminder' and j['attempt_id'] == attempt['id'])
        worker = SharingRuntime(SimpleNamespace(), lambda: setup.learning); worker.core = setup.core
        guard = SimpleNamespace(external_real_write_guard=Mock(side_effect=AssertionError('Must not send')))
        with patch.dict(sys.modules, {'lan_bitable_template_portal.portal_service': guard}):
            await worker.send(job)
        self.assertEqual(setup.learning._get('sharing_delivery', job['id'])['status'], 'skipped')

    async def test_send_preserves_concurrent_answers_and_retries_with_same_identity(self):
        setup = SharingTests(); setup.setUp()
        self.addCleanup(setup.doCleanups)
        setup.publish()
        learning, core = setup.learning, setup.core
        attempt = core.attempts(setup.bid)[0]
        job = next(j for j in learning._all('sharing_delivery') if j.get('attempt_id') == attempt['id'])
        calls = []
        async def send(url, **kwargs):
            calls.append(kwargs)
            if len(calls) == 1: raise TimeoutError()
            setup.submit(attempt)
            return SimpleNamespace(json=lambda: {'code': 0, 'data': {'message_id': 'om_fixture'}})
        bot = SimpleNamespace(config={'app_id': 'cli_bot'}, messenger=SimpleNamespace(client=AsyncMock(return_value=SimpleNamespace(post=send)), headers=AsyncMock(return_value={})))
        runtime = SimpleNamespace(feishu_assistant_channel=bot)
        worker = SharingRuntime(runtime, lambda: learning); worker.core = core; worker.allowed = lambda oid: True
        guard = SimpleNamespace(external_real_write_guard=lambda: {'real_write_allowed': True})
        with patch.dict(sys.modules, {'lan_bitable_template_portal.portal_service': guard}):
            await worker.send(job)
            await worker.send(learning._get('sharing_delivery', job['id']))
        self.assertEqual(calls[0]['json']['uuid'], calls[1]['json']['uuid'])
        self.assertEqual(calls[0]['params']['receive_id_type'], 'union_id')
        self.assertEqual(calls[0]['json']['receive_id'], attempt['union_id'])
        self.assertEqual(learning._get('sharing_attempt', attempt['id'])['correct'], 5)
        self.assertEqual(learning._get('sharing_delivery', job['id'])['status'], 'sent')


class SharingRouteTests(unittest.TestCase):
    def setUp(self):
        from fastapi import FastAPI
        from fastapi.responses import JSONResponse
        from fastapi.testclient import TestClient
        from lan_bitable_template_portal.learning_sharing_routes import install
        self.fixture = SharingTests(); self.fixture.setUp(); self.addCleanup(self.fixture.doCleanups)
        self.actor = ADMIN
        self.session = {'user': {'open_id': 'ou_admin'}}
        self.app = FastAPI()
        controller = SimpleNamespace(_auth_required_response=lambda: JSONResponse({'ok': False}, status_code=401),
            _json_ok=lambda request, session, data: JSONResponse({'ok': True, 'data': data}))
        def identity(request): return self.session, self.actor
        async def body(request): return await request.json()
        def origin(request):
            if request.headers.get('origin') == 'https://foreign.test': raise LearningError('跨来源请求', 403)
        def error(exc): return JSONResponse({'ok': False, 'error': str(exc)}, status_code=getattr(exc, 'status', 500))
        runtime = SimpleNamespace(feishu_assistant_channel=SimpleNamespace(config={'app_id': 'cli_bot'}, messenger=object()))
        install(self.app, controller, runtime, lambda: self.fixture.learning, identity, body, origin, error)
        self.client = TestClient(self.app); self.addCleanup(self.client.close)

    def quiz_payload(self, count=1):
        from bin.test_learning_sharing_materials import manual
        with self.fixture.learning.transaction() as conn:
            for pid in ('one', 'two'):
                self.fixture.learning._put('person', pid, {'id': pid, 'name': pid, 'active': True,
                    'login_ids': ['ou_' + pid], 'scopes': ['A']}, conn, False)
        return {'exercise_kind': 'quiz', 'auto_generate': False, 'participant_ids': ['one', 'two'],
                'title': '交接班小测', 'operation_id': 'classroom-test-001', 'initial_questions': manual(count)}

    def seed_quiz_bank(self, count=1):
        with self.fixture.learning.transaction() as conn:
            for i in range(count):
                # Deliberately use IDs and an order that do not match answer letters.
                question = dict(id=f'source-{i}', bank='written', type='single', version='1',
                                family_id=f'family-{i}', status='published', stem=f'题库练习 {i}',
                                options=[{'id': 'o_b', 'text': '错误'}, {'id': 'o_a', 'text': '正确'}],
                                correct_option_ids=['o_a'], analysis='')
                self.fixture.learning._put('question', question['id'], question, conn, False)
        return question

    def test_quiz_draw_permissions_counts_and_eligibility(self):
        endpoint = '/api/learning/sharing/quiz-draw'
        self.actor = {'id': 'ou_one'}
        self.assertEqual(self.client.post(endpoint, json={'count': 1}).status_code, 403)
        self.actor = ADMIN
        self.assertEqual(self.client.post(endpoint, json={'count': 1}, headers={'origin': 'https://foreign.test'}).status_code, 403)
        for invalid in [None, 0, -1, 101, 1.5, '10', True]:
            self.assertEqual(self.client.post(endpoint, json={'count': invalid}).status_code, 400)
        self.assertEqual(self.client.post(endpoint, json={'count': 1, 'bank': 'other'}).status_code, 400)
        source = self.seed_quiz_bank()
        variants = [{'status': 'disabled'}, {'status': 'draft'}, {'status': 'deleted'}, {'problems': ['待核实']},
                    {'correct_option_ids': ['missing']}, {'attachments': [{'kind': 'answer'}]},
                    {'family_id': source['family_id']}, {'stem': '题库练习0？'}, {'analysis': '长' * 601}, {}]
        with self.fixture.learning.transaction() as conn:
            for i, fields in enumerate(variants):
                item = {**source, 'id': f'z{i}', 'stem': f'样本{i}', 'family_id': f'z{i}', **fields}
                self.fixture.learning._put('question', item['id'], item, conn, dirty=not fields)
        preview = self.client.post(endpoint, json={'count': 1, 'bank': 'written'}).json()['data']
        self.assertEqual(preview['available'], 1)
        self.assertEqual(preview['questions'][0]['correct'], [1])
        for params in ({'count': 2}, {'bank': 'duty', 'count': 1}, {'count': 1, 'exclude_stems': ['题库练习 0']},
                       {'count': 100, 'exclude_stems': ['手写题']}):
            self.assertEqual(self.client.post(endpoint, json=params).status_code, 400, params)
        self.assertEqual(self.fixture.core.listing(ADMIN, exercise_kind='quiz')['total'], 0)
        self.assertFalse(self.fixture.learning._all('sharing_delivery'))

    def test_quiz_draw_100_preserves_snapshot_and_all_pages(self):
        core, learning = self.fixture.core, self.fixture.learning
        self.seed_quiz_bank(110)
        payload = self.quiz_payload()
        base = '/api/learning/sharing'
        picked = self.client.post(base + '/quiz-draw', json={'count': 100}).json()['data']['questions']
        self.assertEqual(len({q['bank_ref']['id'] for q in picked}), 100)
        payload['initial_questions'] = picked
        bid = self.client.post(base, json=payload).json()['data']['id']
        self.assertEqual(self.client.post(base, json=payload).json()['data']['id'], bid)
        self.assertEqual(core.detail(bid, ADMIN)['questions'], picked)
        for _ in range(2):
            core.publish(bid, 1, ADMIN, 'cli_bot')
        ids = [f'q{i}' for i in range(1, 101)]
        self.assertEqual([a['question_ids'] for a in core.attempts(bid)], [ids, ids])
        self.assertEqual([d['kind'] for d in learning._all('sharing_delivery')], ['paper', 'paper'])
        actor = {'id': 'ou_one'}
        paper = core.detail(bid, actor)['questions']
        self.assertTrue(all('bank_ref' not in q and 'correct' not in q for q in paper))
        self.assertEqual([q['stem'] for q in paper], [q['stem'] for q in picked])
        for page in range(20):
            core.answer(bid, {'page': page, 'version': page, 'operation_id': f'quiz-bank-page-{page:02d}',
                        'answers': {qid: ['1'] for qid in ids[page * 5:page * 5 + 5]}, 'submit': page == 19},
                        actor, lambda _: True)
        self.assertEqual(core.answer_detail(bid, ADMIN, actor['id'])['correct'], 100)
        revised = copy.deepcopy(picked)
        revised[0]['correct'] = [0]
        self.assertEqual(core.revise(bid, {'confirmed': True, 'questions': revised, 'version': 2}, ADMIN)['regraded'], 1)
        self.assertEqual(learning._get('question', picked[0]['bank_ref']['id'])['correct_option_ids'], ['o_a'])
        self.assertFalse(any(row['kind'] == 'bank' for row in learning._all('sharing_delivery')))

    def test_quiz_draw_mixed_sources_manual_and_stale_bank(self):
        source = self.seed_quiz_bank()
        core, learning = self.fixture.core, self.fixture.learning
        multiple = {**source, 'id': 'multi', 'family_id': 'multi', 'stem': '可选哪些项目？',
                    'type': 'multiple', 'bank': 'supplemental', 'correct_option_ids': ['o_a', 'o_b']}
        interview = dict(id='interview', bank='duty', version='1', type='interview', stem='请叙述交接流程',
                         status='published', answer_text='核对交接事项。')
        with learning.transaction() as conn:
            for q in [multiple, interview]:
                learning._put('question', q['id'], q, conn, False)
        picked = core.draw_quiz({'count': 3}, ADMIN)['questions']
        self.assertEqual(next(q for q in picked if q['type'] == 'multiple')['correct'], [0, 1])
        self.assertEqual(next(q for q in picked if q['type'] == 'interview')['reference_answer'], interview['answer_text'])
        payload = self.quiz_payload()
        payload['initial_questions'].extend(picked)
        bid = self.client.post('/api/learning/sharing', json=payload).json()['data']['id']
        with learning.transaction() as conn:
            learning._put('question', 'interview', {**interview, 'version': '2'}, conn, False)
        with self.assertRaisesRegex(LearningError, '原题已变更'):
            core.publish(bid, 1, ADMIN, 'cli_bot')
        self.assertFalse(core.attempts(bid))
        self.assertFalse(learning._all('sharing_delivery'))
        replacement = core.draw_quiz({'count': 1, 'bank': 'duty'}, ADMIN)['questions']
        core.edit(bid, {'questions': payload['initial_questions'][:1] + replacement, 'version': 1}, ADMIN)
        core.publish(bid, 2, ADMIN, 'cli_bot')
        self.assertEqual(core.attempts(bid)[0]['question_ids'], ['q1', 'q2'])

    def test_classroom_one_question_permissions_and_separate_list(self):
        base, payload = '/api/learning/sharing', self.quiz_payload()
        self.actor = {'id': 'ou_one'}
        self.assertEqual(self.client.post(base, json=payload).status_code, 403)
        self.actor = ADMIN
        bid = self.client.post(base, json=payload).json()['data']['id']
        self.assertEqual(self.client.post(base, json=payload).json()['data']['id'], bid)
        self.assertEqual(self.client.post(base, json={**payload, 'exercise_kind': 'sharing'}).status_code, 409)
        self.assertEqual(self.client.get(base).json()['data']['total'], 1)
        quizzes = base + '?exercise_kind=quiz'
        self.assertEqual([i['id'] for i in self.client.get(quizzes).json()['data']['items']], [bid])
        self.actor = {'id': 'ou_one'}
        self.assertEqual(self.client.get(quizzes).json()['data']['total'], 0)
        detail = base + '/' + bid
        self.assertEqual(self.client.get(detail).status_code, 403)
        self.assertEqual(self.client.post(detail + '/publish', json={'version': 1}).status_code, 403)
        self.actor = ADMIN
        for _ in range(2):
            self.assertEqual(self.client.post(detail + '/publish', json={'version': 1}).status_code, 200)
        core = self.fixture.core
        self.assertEqual([a['question_ids'] for a in core.attempts(bid)], [['q1'], ['q1']])
        self.assertEqual([j['kind'] for j in self.fixture.learning._all('sharing_delivery')], ['paper', 'paper'])
        self.actor = {'id': 'ou_other'}
        self.assertEqual(self.client.get(quizzes).json()['data']['total'], 0)
        self.assertEqual(self.client.get(detail).status_code, 403)
        self.actor = {'id': 'ou_one'}
        self.assertEqual(self.client.get(quizzes).json()['data']['total'], 1)
        paper = self.client.get(detail + '?compact=1').json()['data']
        self.assertEqual(paper['exercise_kind'], 'quiz')
        self.assertFalse(set(paper['questions'][0]) & {'correct', 'explanation', 'reference_answer'})
        with patch.object(SharingRuntime, 'allowed', return_value=True):
            for _ in range(2):
                response = self.client.post(detail + '/answers', json={'version': 0, 'operation_id': 'classroom-answer-01',
                                             'answers': {'q1': ['0']}, 'submit': True})
                self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(core.detail(bid, ADMIN)['completed'], 1)
        self.assertEqual(core.answer_detail(bid, ADMIN, 'ou_one')['correct'], 1)
        self.actor = ADMIN
        batch = core.batch(bid)
        batch['questions'][0]['correct'] = [1]
        revision = self.client.post(detail + '/revise', json={'confirmed': True, 'version': batch['version'],
                                                              'questions': batch['questions']})
        self.assertEqual(revision.json()['data']['regraded'], 1)
        self.assertEqual(core.answer_detail(bid, ADMIN, 'ou_one')['correct'], 0)
        self.assertCountEqual([j['kind'] for j in self.fixture.learning._all('sharing_delivery')], ['paper', 'paper', 'result'])
        self.assertEqual(self.client.post(detail + '/close', json={'version': core.batch(bid)['version']}).status_code, 200)
        with self.assertRaises(LearningError):
            core.answer(bid, {}, {'id': 'ou_two'}, lambda _: True)

    def test_home_pending_only_own_active_exercises_and_filtered_paging(self):
        core, learning = self.fixture.core, self.fixture.learning
        payload = self.quiz_payload(6)
        root = '/api/learning/sharing'
        quiz = self.client.post(root, json=payload).json()['data']['id']
        core.publish(quiz, 1, ADMIN, 'cli_bot')
        sharing_id = self.client.post(root, json={**payload, 'title': '交流记录', 'exercise_kind': 'sharing',
                                                  'operation_id': 'other-session-test-01'}).json()['data']['id']
        core.publish(sharing_id, 1, ADMIN, 'cli_bot')
        self.actor = {'id': 'ou_one'}
        core.answer(quiz, {'operation_id': 'fixture-first-page', 'answers': {'q1': ['0']}, 'version': 0}, self.actor, lambda _: True)
        def pending():
            return self.client.get(root + '?pending=1').json()['data']['items']
        self.assertEqual({q['id'] for q in pending()}, {quiz, sharing_id})
        item = next(q for q in pending() if q['id'] == quiz)
        self.assertEqual((item['exercise_kind'], item['answered'], item['question_count']), ('quiz', 1, 6))
        self.assertEqual(set(item), {'id','title','exercise_kind','answered','question_count','review_count'})
        self.assertEqual(core.listing(self.actor, exercise_kind='quiz')['items'][0]['mine']['answered'], 1)
        for actor in (ADMIN, {'id': 'ou_other'}, {'id': 'ou_one', 'scope': 'A', 'shared_account': True}):
            self.assertFalse(core.pending_for_user(actor)['items'])
        with learning.transaction() as conn:
            for i in range(18):
                batch = {**core.batch(quiz, conn), 'id': f'draft-{i}', 'title': f'Unit试卷{i}', 'status': 'draft'}
                learning._put('sharing_batch', batch['id'], batch, conn, False)
        query = root + '?exercise_kind=quiz&search=unit&status=draft&page=5'
        self.assertEqual(self.client.get(query).json()['data']['total'], 0)
        self.actor = ADMIN
        filtered = self.client.get(query).json()['data']
        self.assertEqual((filtered['total'], filtered['page'], len(filtered['items'])), (18, 2, 3))
        self.assertEqual(self.client.get(root+'?status=unsupported').status_code, 400)
        self.assertEqual(self.client.post(root+'/'+sharing_id+'/close',json={'version':2}).status_code,200)
        self.actor = {'id':'ou_one'}
        self.assertEqual([p['id'] for p in pending()], [quiz])
        core.delete_participant(quiz, 'ou_one', 2, ADMIN)
        self.assertFalse(pending())
        self.assertEqual(len(core.pending_for_user({'id':'ou_two'})['items']), 1)

    def test_quiz_cards_mixed_questions_and_no_sharing_or_shift_credit(self):
        from lan_bitable_template_portal.learning_completion import _sharing_tasks
        payload = self.quiz_payload(3)
        core = self.fixture.core
        bid = self.client.post('/api/learning/sharing', json=payload).json()['data']['id']
        core.publish(bid, 1, ADMIN, 'cli_bot')
        batch = core.batch(bid)
        attempt = core.attempts(bid)[0]
        self.assertEqual(attempt['question_ids'], ['q1', 'q2', 'q3'])
        self.assertIn('随堂测验', sharing.exercise_card(batch, attempt)['header']['title']['content'])
        self.assertIn('随堂测验', sharing.exercise_card(batch, attempt, reminder=True)['header']['title']['content'])
        self.assertEqual(sharing.exercise_path(batch), '/learning?tab=quiz&batch_id=' + bid)
        value = {'attempt_id': attempt['id'], 'ticket': attempt['ticket']}
        result = core.submit(value, {'q1': ['0'], 'q2': ['0', '1'], 'q3': '已核对'},
                             {'open_id': attempt['open_id']}, 'cli_bot', lambda _: True)
        self.assertIn('随堂测验', result['card']['header']['title']['content'])
        self.assertEqual(core.answer_detail(bid, ADMIN, attempt['open_id'])['correct'], 2)
        self.assertFalse(sharing.published_in_week(batch, '2026-10-12', '2026-10-18'))
        data = {'_sharing_batches': {bid: batch}, '_sharing_by_person': {attempt['person_id']: [attempt]}}
        self.assertFalse(list(_sharing_tasks(data, attempt['person_id'], batch['date'], TODAY)))
        core.schedule(TODAY + dt.timedelta(days=7))
        self.assertFalse(any(job['kind'] in ('bank', 'weekly') for job in self.fixture.learning._all('sharing_delivery')))

    def test_quiz_rechecks_accounts_before_private_delivery(self):
        payload = self.quiz_payload()
        core, learning = self.fixture.core, self.fixture.learning
        bid = self.client.post('/api/learning/sharing', json=payload).json()['data']['id']
        with learning.transaction() as conn:
            person = learning._get('person', 'two', conn)
            learning._put('person', 'two', {**person, 'login_ids': ['ou_replacement']}, conn, False)
        with self.assertRaisesRegex(LearningError, '账号已变化'):
            core.publish(bid, 1, ADMIN, 'cli_bot')
        self.assertEqual(core.attempts(bid), [])
        self.assertEqual(learning._all('sharing_delivery'), [])
        core.edit(bid, {'version': 1, 'questions': payload['initial_questions'], 'excluded_open_ids': ['ou_two']}, ADMIN)
        core.publish(bid, 2, ADMIN, 'cli_bot')
        job, = learning._all('sharing_delivery')
        send = AsyncMock(return_value=SimpleNamespace(json=lambda: {'code': 0, 'data': {'message_id': 'om_quiz'}}))
        messenger = SimpleNamespace(client=AsyncMock(return_value=SimpleNamespace(post=send)), headers=AsyncMock(return_value={}))
        bot = SimpleNamespace(config={'app_id': 'cli_bot'}, messenger=messenger)
        worker = SharingRuntime(SimpleNamespace(feishu_assistant_channel=bot), lambda: learning)
        guard = SimpleNamespace(external_real_write_guard=lambda: {'real_write_allowed': True})
        with patch.dict(sys.modules, {'lan_bitable_template_portal.portal_service': guard}), patch.object(worker, 'allowed', return_value=True):
            asyncio.run(worker.send(job))
            asyncio.run(worker.send(job))
        send.assert_awaited_once()
        request = send.call_args.kwargs
        self.assertEqual(request['params']['receive_id_type'], 'open_id')
        self.assertEqual(request['json']['receive_id'], 'ou_one')
        self.assertIn('随堂测验', request['json']['content'])
        self.assertEqual(learning._get('sharing_delivery', job['id'])['status'], 'sent')

    def test_quiz_rejects_invalid_input_and_keeps_old_manual_rules(self):
        base, payload = '/api/learning/sharing', self.quiz_payload()
        for invalid in ({'participant_ids': []}, {'participant_ids': ['unknown']}, {'auto_generate': True},
                        {'url': URL}, {'exercise_kind': 'unknown'}, {'initial_questions': questions(5)}):
            self.assertIn(self.client.post(base, json={**payload, **invalid}).status_code, (400, 403))
        bid = self.client.post(base, json={**payload, 'initial_questions': []}).json()['data']['id']
        core = self.fixture.core
        with self.assertRaises(LearningError):
            core.publish(bid, 1, ADMIN, 'cli_bot')
        draft = core.edit(bid, {'version': 1, 'questions': payload['initial_questions'], 'excluded_open_ids': ['ou_two']}, ADMIN)
        core.publish(bid, draft['version'], ADMIN, 'cli_bot')
        self.assertEqual([a['open_id'] for a in core.attempts(bid)], ['ou_one'])
        original = {**payload, 'exercise_kind': 'sharing', 'operation_id': 'old-sharing-only-001'}
        old = self.client.post(base, json=original).json()['data']['id']
        with self.fixture.learning.transaction() as conn:
            batch = core.batch(old, conn)
            batch.pop('exercise_kind')
            self.fixture.learning._put('sharing_batch', old, batch, conn)
        self.assertIn(old, [b['id'] for b in core.listing(ADMIN)['items']])
        self.assertEqual(core.listing(ADMIN, exercise_kind='quiz')['total'], 1)
        with self.assertRaises(LearningError):
            core.publish(old, 1, ADMIN, 'cli_bot')

    def test_unauthenticated_and_nonadmin_cannot_create_edit_publish(self):
        self.session = None
        self.assertEqual(self.client.get('/api/learning/sharing').status_code, 401)
        self.session = {'user': {'open_id': 'ou_user'}}; self.actor = {'id': 'ou_user'}
        for method, path in [('POST', ''), ('PUT', '/' + self.fixture.bid), ('POST', '/' + self.fixture.bid + '/publish')]:
            with self.subTest(path=path):
                self.assertEqual(self.client.request(method, '/api/learning/sharing' + path, json={}).status_code, 403)

    def test_csrf_revision_and_real_publish_routing(self):
        base = '/api/learning/sharing/' + self.fixture.bid
        self.assertEqual(self.client.post(base + '/publish', json={'version': 1}, headers={'origin': 'https://foreign.test'}).status_code, 403)
        self.assertEqual(self.client.put(base, json={'version': 99, 'questions': questions()}).status_code, 409)
        self.assertEqual(self.client.post(base + '/publish', json={'version': 1}).status_code, 200)
        self.assertEqual(len(self.fixture.core.attempts(self.fixture.bid)), 3)
        self.assertEqual(self.client.get(base).json()['data']['question_count'], 20)

    def test_revise_endpoint_requires_admin_confirmed_version_and_original_bank_job(self):
        self.fixture.publish()
        url = '/api/learning/sharing/' + self.fixture.bid
        doc = self.client.get(url+'?compact=1').json()['data']
        doc['questions'][0]['stem'] = '改正后的第一道题目'
        body = {'version':doc['version'], 'questions':doc['questions'], 'confirmed':True}
        path = url+'/revise'
        self.actor = {'id':'ou_person0'}
        self.assertEqual(self.client.post(path,json=body).status_code,403)
        self.actor = ADMIN
        self.assertEqual(self.client.post(path,json=body,headers={'origin':'https://foreign.test'}).status_code,403)
        store = self.fixture.learning
        jid = 'bank:' + self.fixture.bid + ':q1'
        with store.transaction() as conn:
            job = store._get('sharing_delivery',jid,conn)
            job.update(status='sent',record_id='recSaved')
            store._put('sharing_delivery',jid,job,conn)
        self.assertEqual(self.client.post(path,json=body).status_code,200)
        self.assertEqual(self.client.post(path,json=body).status_code,409)
        after = self.client.get(url+'?compact=1').json()['data']
        self.assertEqual(after['questions'][0]['stem'],'改正后的第一道题目')
        self.assertEqual(after['version'],doc['version']+1)
        self.assertEqual(after['published_at'],doc['published_at'])
        self.assertEqual(after['bank_sync']['total'],20)
        job = store._get('sharing_delivery',jid)
        self.assertEqual((job['status'],job['record_id'],len(job['previous_questions'])),('pending','recSaved',1))

    def test_create_types_and_bank_retry_leave_sent_cards_untouched(self):
        root = '/api/learning/sharing'
        payload = {'url': URL, 'operation_id': 'new-type-operation-01', 'question_types': ['multiple', 'interview']}
        response = self.client.post(root, json=payload)
        self.assertEqual(response.status_code, 200)
        bid = response.json()['data']['id']
        self.assertEqual(self.fixture.core.batch(bid)['question_types'], payload['question_types'])
        self.assertEqual(self.client.post(root, json={**payload, 'operation_id': 'invalid-type-operation', 'question_types': []}).status_code, 400)
        self.fixture.publish()
        with self.fixture.learning.transaction() as conn:
            for job in self.fixture.learning._all('sharing_delivery', conn):
                job.update(status='failed' if job['kind'] == 'bank' else 'sent', failures=5)
                self.fixture.learning._put('sharing_delivery', job['id'], job, conn)
        response = self.client.post(root + '/' + self.fixture.bid + '/retry-delivery', json={'version': 2})
        self.assertEqual(response.status_code, 200)
        jobs = self.fixture.learning._all('sharing_delivery')
        self.assertTrue(all(j['status'] == 'sent' for j in jobs if j['kind'] == 'paper'))
        self.assertTrue(all(j['status'] == 'pending' and j['failures'] == 0 for j in jobs if j['kind'] == 'bank'))


if __name__ == '__main__': unittest.main()
