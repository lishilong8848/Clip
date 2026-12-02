"""Web and Feishu answers share a single, private answer history."""
import io
import json
import unittest

from PIL import Image
from bin import test_learning_sharing as fixture
from lan_bitable_template_portal.learning import LearningError
from lan_bitable_template_portal.learning_answer_images import upload_answer_images


class SharingAnswerImageTests(unittest.TestCase):
    def setUp(self):
        data = fixture.SharingTests()
        self.addCleanup(data.doCleanups)
        data.setUp()
        self.service, self.core, self.bid = data.learning, data.core, data.bid
        batch = self.core.batch(self.bid)
        batch.update(question_types=['interview'], questions=fixture.typed_questions(['interview']))
        with self.service.transaction() as conn:
            self.service._put('sharing_batch', self.bid, batch, conn)
        data.publish()
        self.paper = self.core.attempts(self.bid)[0]
        self.actor = {'id': self.paper['open_id']}
        self.qid = self.paper['question_ids'][0]
        image = io.BytesIO()
        Image.new('RGB', (8, 8), 'blue').save(image, 'PNG')
        self.image = upload_answer_images(self.service, [('drawing.png', image.getvalue())],
            {'question_id': self.qid, 'batch_id': self.bid}, self.actor, sharing_allowed=True)['attachments'][0]

    def test_image_only_save_card_edit_and_result(self):
        payload = {'answers': {self.qid: {'text': '', 'answer_image_ids': [self.image['id']]}},
                   'page': 0, 'submit': False, 'operation_id': 'save-first-picture', 'version': 0}
        self.core.answer(self.bid, payload, self.actor, lambda actor: True)
        self.core.answer(self.bid, payload, self.actor, lambda actor: True)
        draft = self.core.detail(self.bid, self.actor)['paper']['draft_answers'][self.qid]
        self.assertEqual(draft['answer_images'][0]['id'], self.image['id'])
        with self.assertRaises(LearningError):
            self.service.attachment(self.image['id'], fixture.ADMIN)
        fields = {qid: '' if qid == self.qid else '文字答案' for qid in self.paper['question_ids']}
        result = self.core.submit({'attempt_id': self.paper['id'], 'ticket': self.paper['ticket'], 'version': 1},
            fields, {'union_id': self.paper['union_id']}, 'cli_bot', lambda actor: True)
        self.assertIn('作答图片 1 张', json.dumps(result['card'], ensure_ascii=False))
        answer = self.core.answer_detail(self.bid, fixture.ADMIN, self.actor['id'])['answers'][self.qid]
        self.assertEqual(answer, draft)
        path, _, _ = self.service.attachment(self.image['id'], fixture.ADMIN)
        self.assertTrue(path.is_file())

    def test_image_for_another_question_is_rejected_without_advancing_progress(self):
        other = self.paper['question_ids'][1]
        with self.assertRaises(LearningError):
            self.core.answer(self.bid, {'answers': {other: {'text':'', 'answer_image_ids':[self.image['id']]}},
                'page':0,'submit':False,'operation_id':'save-other-picture','version':0}, self.actor, lambda actor: True)
        self.assertEqual(self.core.detail(self.bid, self.actor)['paper']['progress_version'], 0)

    def test_final_submit_rechecks_images_from_an_earlier_draft(self):
        draft = {'answers': {self.qid: {'answer_image_ids': [self.image['id']]}}, 'submit': False,
                 'page': 0, 'version': 0, 'operation_id': 'first-drawing-only'}
        self.core.answer(self.bid, draft, self.actor, lambda actor: True)
        image_path, _, _ = self.service.attachment(self.image['id'], self.actor)
        image_path.unlink()
        remaining = {qid: '另题已作答' for qid in self.paper['question_ids'] if qid != self.qid}
        with self.assertRaisesRegex(LearningError, '重新上传'):
            self.core.answer(self.bid, {**draft, 'answers':remaining,'submit':True,'version':1,
                                       'operation_id':'finish-drawing-test'}, self.actor, lambda actor: True)
        self.assertFalse(self.core.detail(self.bid, self.actor)['paper']['submitted_at'])
