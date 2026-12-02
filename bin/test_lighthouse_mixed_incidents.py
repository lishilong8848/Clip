"""Exercise both entry channels with a local knowledge base, synthetic incident receipts and a scripted model."""
import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from bin import test_lighthouse_knowledge_evidence as fixtures
from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_context import execution_lane, task_context
from openclaw_service.assistant.lighthouse_knowledge_answer import company_request, requests_rule_comparison
from openclaw_service.assistant.lighthouse_model import LighthouseModel
from openclaw_service.assistant.lighthouse_openclaw import LighthouseOpenClaw


QUESTION = '今天E楼有哪些未闭环事件，按公司规程分别该怎么处理？'
BUSINESS = '今天E楼有哪些未闭环事件'
DOCUMENT = '公司规程对告警的登记要求'
RULE = '标签模糊时应在记录中登记编号，注明待核对。'
ANSWER = '记录甲：标签模糊[1]，按登记条款注明待核对[2]。\n记录乙：现场情况未知[1]，条款是否适用仍需核对。'


class MixedIncidents(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.fixture = fixtures.EvidenceTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.fixture.upload('告警登记规程.txt', sections=[{'location': '登记条款', 'text': RULE}])
        self.actor = {**self.fixture.actor, 'modules': ['assistant', 'knowledge', 'event']}
        self.profile = {**fixtures.TEXT, 'id': 'fixture', 'configured': True, 'key_cipher': 'synthetic'}
        self.model = Mock()
        self.model.settings.return_value = {'enabled': True, 'configured': True, 'models': [self.profile]}
        self.model.profile.return_value = self.profile
        self.model.complete.side_effect = self.model_reply
        portal = SimpleNamespace(assistant=SimpleNamespace(model_for=lambda _: self.model),
                                 get_knowledge=lambda: self.fixture.kb)
        self.engine = LighthouseModel(portal, model_factory=Mock(side_effect=AssertionError('Unexpected live model')))
        self.addAsyncCleanup(self.engine.close)
        self.engine._answer_candidate = AsyncMock(side_effect=self.read_records)
        self.emitted = []
        self.candidates = [ANSWER]
        self.packets = []
        self.partial = False

    def model_reply(self, messages, **options):
        packet = json.loads(messages[-1]['content'])
        if options.get('max_tokens') == 1800:
            return json.dumps({'kind': 'mixed', 'continued': False, 'query': packet['question'],
                               'business_query': BUSINESS, 'document_query': DOCUMENT}, ensure_ascii=False)
        self.assertIn(RULE, str(packet['documents']))
        self.packets.append(packet)
        answer = self.candidates.pop(0) if len(self.candidates) > 1 else self.candidates[0]
        return json.dumps({'answer': answer, 'queries': [], 'gaps': []}, ensure_ascii=False)

    async def read_records(self, actor, phase, history, request, emit, authorize, context):
        self.assertEqual(phase['question'], BUSINESS)
        self.assertTrue(phase['_read_only_phase'])
        self.assertEqual(actor['scopes'], ['E'])
        self.assertEqual(history, [])
        self.assertFalse(phase['commands'])
        self.assertNotIn(RULE, str(phase))
        await emit('text', {'delta': '隔离的中间草稿'})
        return {'answer': '记录甲、记录乙。[1]', 'sources': [{'number': 1, 'title': '事件记录',
                'data': {'records': [{'title': '记录甲', 'status': '标签模糊'}, {'title': '记录乙', 'status': '现场情况未知'}],
                         'complete': not self.partial}}]}

    async def ask(self, question=QUESTION, selection=()):
        self.emitted.clear()
        turn = {'question': question, '_profile': self.profile, 'execution_lane': execution_lane(self.actor),
                'scopes': ['E'], 'submitted_commands': list(selection), '_task_context': task_context(question, None, self.actor)}
        async def emit(kind, data):
            if kind == 'text':
                self.emitted.append(data['delta'])
        return await self.engine.answer(self.actor, turn, [], None, emit, AsyncMock(return_value=self.actor), {})

    async def test_natural_request_prefix_and_picker_share_real_document_synthesis(self):
        for channel in ('', 'feishu:oc_example'):
            self.actor['channel'] = channel
            for question, commands in ((QUESTION, []), ('查询公司资料：' + QUESTION, []),
                                       (QUESTION, [{'kind': 'tool', 'id': 'company_documents'}]),
                                       (QUESTION, [{'kind': 'skill', 'id': 'company-knowledge'}])):
                with self.subTest(channel=channel, prefix=question, commands=commands):
                    self.assertFalse(LighthouseOpenClaw._simple_question(self.actor, {'question': question,
                                     'submitted_commands': commands}, []))
                    result = await self.ask(question, commands)
                    self.assertEqual(self.emitted, [result['answer']])
                    self.assertIn('记录乙', result['answer'])
                    self.assertIn('登记条款', result['answer'])
                    self.assertEqual([s['number'] for s in result['sources']], [1, 2])
                    self.assertIn('记录乙', str(self.packets[-1]['business_evidence']))
                    self.assertNotIn(RULE, str(result['sources']))

    async def test_single_sided_citations_are_corrected_before_display(self):
        self.candidates = ['仅这份文档适用。[2]', ANSWER]
        result = await self.ask()
        self.assertEqual(len(self.packets), 2)
        self.assertEqual(self.emitted, [result['answer']])
        self.assertNotIn('仅这份', result['answer'])
        self.assertIn('[1]', result['answer'])

    async def test_two_citations_do_not_hide_an_omitted_record(self):
        first_only = '记录甲：标签模糊[1]，按登记条款注明待核对[2]。'
        self.candidates = [first_only, ANSWER]
        result = await self.ask()
        self.assertEqual(len(self.packets), 2)
        self.assertIn('记录乙', str(self.packets[-1]['review_feedback']))
        self.assertEqual(self.emitted, [result['answer']])
        self.assertIn('记录乙', result['answer'])
        self.assertNotIn('尚未按名称', result['answer'])
        self.candidates = [first_only]
        result = await self.ask()
        self.assertIn('有 1 条可见记录尚未', result['answer'])
        self.assertFalse(result['knowledge_retrieval']['complete'])

    async def test_partial_or_timed_out_business_data_never_confirms_the_total(self):
        self.partial = True
        result = await self.ask()
        self.assertIn('业务明细尚未读全', result['answer'])
        self.assertIs(result['knowledge_retrieval']['complete'], False)
        self.engine._answer_candidate.side_effect = TimeoutError('synthetic')
        self.candidates = ['规程要求登记编号[2]。']
        result = await self.ask()
        self.assertIn('实时业务查询未完成', result['answer'])
        self.assertNotIn('记录甲', result['answer'])
        self.assertIs(result['sources'][0]['available'], False)
        self.assertEqual(self.emitted, [result['answer']])

    async def test_cancel_denial_and_changed_document_do_not_emit_a_draft(self):
        self.engine._answer_candidate.side_effect = asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await self.ask()
        self.assertEqual(self.packets, [])
        self.assertEqual(self.emitted, [])
        self.engine._answer_candidate.side_effect = self.read_records
        with patch.object(self.fixture.kb, 'search', side_effect=AssistantError('无权读取此规程', 403)):
            with self.assertRaises(AssistantError) as denied:
                await self.ask()
            self.assertEqual(denied.exception.status, 403)
            self.assertEqual(self.emitted, [])
        with patch.object(self.engine, '_check_company_delivery', side_effect=AssistantError('文档版本已变化', 403)):
            with self.assertRaises(AssistantError):
                await self.ask()
        self.assertEqual(self.emitted, [])

    def test_document_terms_and_quoted_examples_are_not_an_instruction(self):
        for text in ('现场规程是什么', '今天的事件，不用按公司规程核对', '解释“今天的事件，按公司规程核对”这句话'):
            self.assertFalse(requests_rule_comparison(text))
        self.assertTrue(requests_rule_comparison('不合格的事件，按公司规程逐项核对'))
        self.assertTrue(requests_rule_comparison('查一下事件，并分别按照公司制度核对'))
        self.assertIsNone(company_request({'question': '查事件，不用参考公司规程',
                          'submitted_commands': [{'kind': 'tool', 'id': 'company_documents'}]}))

    async def test_large_business_packet_marks_sampling_in_answer(self):
        original = self.read_records
        async def many_rows(*args):
            result = await original(*args)
            rows = result['sources'][0]['data']['records']
            rows.extend({'title': f'记录{i}', 'detail': '在场设备待登记。' * 18} for i in range(600))
            return result
        self.engine._answer_candidate.side_effect = many_rows
        result = await self.ask()
        self.assertFalse(self.packets[-1]['business_evidence']['coverage']['full_detail'])
        self.assertIn('业务明细节选', result['answer'])
        self.assertFalse(result['knowledge_retrieval']['complete'])
