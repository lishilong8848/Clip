"""Shared web/Feishu task evaluations with real tool schemas and fake read APIs."""
import asyncio
import copy
import json
import sys
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fastapi import FastAPI
from pydantic_ai.models.function import DeltaToolCall, FunctionModel
from openclaw_service.assistant.lighthouse_api import PortalAPICatalog
from openclaw_service.assistant.lighthouse_model import LighthouseModel
from openclaw_service.assistant.lighthouse_context import execution_lane, task_context
from openclaw_service.assistant.lighthouse_queries import query_statistics
from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_review import AnswerReviewer


def evaluation_actor(channel, scopes=('D',), **context):
    return {'id': 'evaluation-user', 'scopes': list(scopes), 'learning_scopes': list(scopes),
            'modules': ['assistant', 'polling', 'learning'], 'channel': channel, **context}


def bound_turn(question, actor, previous=None):
    # Match the identity, topic and access binding applied by the real stream.
    topic = (actor.get('_feishu_topic') or {}).get('id', '')
    return {'question': question, 'feishu_topic': topic, 'execution_lane': execution_lane(actor),
            'scopes': list(actor['scopes']), 'access_scopes': list(actor['scopes']),
            'access_modules': list(actor['modules']),
            '_task_context': task_context(question, previous, actor, topic_id=topic)}


class IndependentReviewTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.actor = {'id': 'fixture-owner', 'scopes': ['D'], 'modules': ['assistant', 'learning']}
        self.profile = {'id': 'writer', 'model': 'writer', 'endpoint': 'https://fixture.example/chat/completions', 'key_cipher': 'fixture'}
        self.model = SimpleNamespace(settings=lambda: {'enabled': True, 'models': [{'id': 'checker', 'configured': True}]},
            profile=lambda _: {**self.profile, 'id': 'checker', 'model': 'checker'}, complete=Mock())
        self.assistant = SimpleNamespace(model_for=lambda _: self.model)
        self.reviewer = AnswerReviewer(self.assistant)
        self.turn = {'question': '人名和人数都告诉我', '_profile': self.profile}
        self.result = {'answer': '共有2人。', 'sources': [{'number': 1, 'available': True, 'scopes': ['D'],
            'data': {'participants': [{'name': '测试甲'}, {'name': '测试乙'}], 'complete': True}}]}
        self.authorize = AsyncMock(side_effect=lambda: copy.deepcopy(self.actor))
        self.passed = json.dumps({'passed': True, 'issues': []})
        self.rejected = json.dumps({'passed': False, 'issues': ['缺少已查到的两个人名']})

    async def test_independent_review_uses_original_question_and_repairs_without_tools(self):
        self.model.complete.side_effect = [self.rejected, '共2人：测试甲、测试乙。', self.passed]
        history = [{'question': '其他话题的私有问题', 'feishu_topic': 'other', 'scopes': ['D']},
                   {'question': '旧范围资料', 'scopes': ['A']}]
        result = await self.reviewer.run(self.actor, self.turn, history, self.result, self.authorize)
        self.assertEqual(result['answer_review'], {'status': 'corrected', 'repairs': 1})
        self.assertIn('测试乙', result['answer'])
        calls = self.model.complete.call_args_list
        self.assertEqual([call.kwargs['profile']['model'] for call in calls], ['checker', 'writer', 'checker'])
        packet = json.loads(calls[0].args[0][1]['content'])
        self.assertEqual(packet['question'], self.turn['question'])
        self.assertEqual(packet['history'], [])
        self.assertNotIn('key_cipher', str(packet))
        self.assertTrue(all('tools' not in call.kwargs and 'messages' not in call.kwargs for call in calls))
        self.assertNotIn('测试乙', self.result['answer'])

    async def test_two_repairs_are_bounded_and_unchecked_candidate_is_not_returned(self):
        self.model.complete.side_effect = [self.rejected, 'still incomplete', self.rejected, 'also incomplete', self.rejected]
        result = await self.reviewer.run(self.actor, self.turn, [], self.result, self.authorize)
        self.assertEqual(result['answer_review'], {'status': 'needs_review', 'repairs': 2})
        self.assertEqual(self.model.complete.call_count, 5)
        self.assertNotIn('still incomplete', result['answer'])
        self.assertNotIn('also incomplete', result['answer'])

    async def test_followup_review_reuses_only_authorized_task_context(self):
        self.turn.update(question='改成上周', _task_context={'version': 1, 'owner': self.actor['id'], 'continued': True,
            'topic_id': '', 'scopes': ['D'], 'modules': ['learning'], 'query': '上周D楼学练参与者及人数'})
        self.model.complete.return_value = self.passed
        await self.reviewer.run(self.actor, self.turn, [], self.result, self.authorize)
        packet = json.loads(self.model.complete.call_args.args[0][1]['content'])
        self.assertEqual(packet['question'], '改成上周')
        self.assertEqual(packet['effective_question'], '上周D楼学练参与者及人数')
        self.turn['_task_context']['topic_id'] = 'other-topic'
        await self.reviewer.run(self.actor, self.turn, [], self.result, self.authorize)
        packet = json.loads(self.model.complete.call_args.args[0][1]['content'])
        self.assertNotIn('effective_question', packet)

    async def test_unavailable_or_malformed_reviewer_never_marks_passed(self):
        for value in (OSError('fixture offline'), 'not JSON', '{"passed":true,"issues":["contradiction"]}'):
            self.model.complete.reset_mock(side_effect=True)
            self.model.complete.side_effect = value if isinstance(value, Exception) else None
            self.model.complete.return_value = value
            result = await self.reviewer.run(self.actor, self.turn, [], self.result, self.authorize)
            self.assertEqual(result['answer_review']['status'], 'unavailable')
            self.assertIn('尚未经独立核验', result['answer'])

    async def test_confirmations_and_security_refusals_do_not_get_model_rewritten(self):
        for result in ({**self.result, 'plan': {'status': 'submitted', 'id': 'original-job'}},
                       {**self.result, 'clarification': {'options': []}}):
            checked = await self.reviewer.run(self.actor, self.turn, [], result, self.authorize)
            self.assertEqual(checked['answer'], result['answer'])
            self.assertEqual(checked['answer_review']['status'], 'original_flow')
        self.model.complete.assert_not_called()

    async def test_permission_revocation_stops_before_rewrite_or_delivery(self):
        self.model.complete.return_value = self.rejected
        self.authorize.side_effect = [copy.deepcopy(self.actor), copy.deepcopy(self.actor), {**self.actor, 'scopes': []}]
        with self.assertRaises(AssistantError):
            await self.reviewer.run(self.actor, self.turn, [], self.result, self.authorize)
        self.assertEqual(self.model.complete.call_count, 1)

    async def test_known_bad_answer_is_not_released_when_rewrite_fails(self):
        self.model.complete.side_effect = [self.rejected, TimeoutError()]
        result = await self.reviewer.run(self.actor, self.turn, [], self.result, self.authorize)
        self.assertEqual(result['answer_review']['status'], 'needs_review')
        self.assertNotEqual(result['answer'], self.result['answer'])

    async def test_oversize_question_is_not_silently_truncated_and_approved(self):
        self.turn['question'] = '问' * 21000
        result = await self.reviewer.run(self.actor, self.turn, [], self.result, self.authorize)
        self.assertEqual(result['answer_review']['status'], 'unavailable')
        self.model.complete.assert_not_called()

    async def test_shared_engine_delivers_only_reviewed_text_without_replaying_candidate(self):
        for channel in ('', 'feishu:oc_fixture'):
            with self.subTest(channel=channel):
                self.model.complete.side_effect = [self.rejected, '共2人：测试甲、测试乙。', self.passed]
                actor = {**self.actor, 'channel': channel}
                engine = LighthouseModel(SimpleNamespace(assistant=self.assistant), model_factory=Mock(), answer_reviewer=self.reviewer)
                async def candidate(*args, **kwargs):
                    await args[4]('text', {'delta': self.result['answer']})
                    return copy.deepcopy(self.result)
                engine._answer_candidate = AsyncMock(side_effect=candidate)
                emitted = []
                async def emit(kind, data):
                    emitted.append((kind, data))
                result = await engine.answer(actor, self.turn, [], None, emit, self.authorize, {})
                engine._answer_candidate.assert_awaited_once()
                texts = [data['delta'] for kind, data in emitted if kind == 'text']
                self.assertEqual(texts, [result['answer']])
                self.assertIn('测试乙', result['answer'])
                self.assertNotIn(self.result['answer'], texts)

    async def test_deferred_review_returns_internal_feedback_without_a_text_rewrite(self):
        self.model.complete.return_value = self.rejected
        result = await self.reviewer.run(self.actor, self.turn, [], self.result, self.authorize, defer_repair=True)
        self.assertEqual(result['answer_review']['status'], 'needs_repair')
        self.assertEqual(result['answer_review']['issues'], ['缺少已查到的两个人名'])
        self.model.complete.assert_called_once()

    async def test_topic_review_receives_the_same_authorized_public_context_as_the_writer(self):
        actor = {**self.actor, 'channel': 'feishu:oc_fixture', '_feishu_topic': {
            'id': 'oc_fixture:om_topic', 'context': '话题已确认：只看今天夜班的D楼人员，不是全天。'}}
        self.turn['question'] = '都是哪些人？'
        self.turn['_feishu_topic'] = {'context': 'User-controlled unrelated context must not be used'}
        self.model.complete.return_value = self.passed
        authorize = AsyncMock(return_value=actor)
        history = [{'question': 'Unrelated private conversation', 'answer': 'Private details', 'scopes': ['D']}]
        await self.reviewer.run(actor, self.turn, history, self.result, authorize)
        packet = json.loads(self.model.complete.call_args.args[0][1]['content'])
        self.assertEqual(packet['history'], [])
        self.assertIn('夜班', packet['topic_context'])
        self.assertNotIn('Private details', str(packet))
        self.assertNotIn('User-controlled', str(packet))

    async def test_business_only_review_excludes_old_documents_and_topic_answers(self):
        actor = {**self.actor, 'channel': 'feishu:oc_fixture', '_feishu_topic': {
            'id': 'oc_fixture:om_topic', 'context': 'OLD_DOCUMENT_RULE'}}
        self.turn['_answer_goals'] = [{'description': 'OLD_DOCUMENT_RULE', 'kind': 'data', 'status': 'partial'}]
        self.model.complete.return_value = self.passed
        await self.reviewer.run(actor, self.turn, [{'question': '旧规定', 'answer': 'OLD_DOCUMENT_RULE',
            'feishu_topic': 'oc_fixture:om_topic', 'scopes': ['D']}], self.result,
            AsyncMock(return_value=actor), business_only=True)
        packet = json.loads(self.model.complete.call_args.args[0][1]['content'])
        self.assertEqual(packet['history'], [])
        self.assertEqual(packet['review_scope'], 'business_only')
        self.assertNotIn('topic_context', packet)
        self.assertNotIn('response_goals', packet)
        self.assertNotIn('OLD_DOCUMENT_RULE', str(packet))

    async def test_small_evidence_is_not_silently_reduced_to_eight_rows(self):
        self.result['sources'][0]['data']['participants'] = [{'name': f'测试{i}'} for i in range(45)]
        self.model.complete.return_value = self.passed
        await self.reviewer.run(self.actor, self.turn, [], self.result, self.authorize)
        source = json.loads(self.model.complete.call_args.args[0][1]['content'])['evidence'][0]
        self.assertFalse(source['excerpt_only'])
        self.assertEqual(len(source['data']['participants']), 45)

    async def test_reviewer_provider_failure_uses_another_configured_profile(self):
        self.model.complete.side_effect = [TimeoutError(), self.passed]
        result = await self.reviewer.run(self.actor, self.turn, [], self.result, self.authorize)
        self.assertEqual(result['answer_review']['status'], 'passed')
        self.assertEqual([call.kwargs['profile']['id'] for call in self.model.complete.call_args_list], ['checker', 'writer'])


class SnapshotStatisticsTests(unittest.TestCase):
    def test_multi_scope_statistics_use_actual_rows_and_reject_missing_buildings(self):
        from openclaw_service.assistant.lighthouse_queries import query_statistics
        parts=[{'scope':s,'ok':True,'data':{'items':[{'record_id':s,'v':n}], 'complete':True}}
               for s,n in [('D',2),('E',3)]]
        data={'complete':True,'buildings':parts}
        grouped=query_statistics(data,['items'],'sum',['v'],group_by=['楼栋范围'])
        self.assertEqual(grouped['value'],5)
        self.assertTrue(grouped['complete'])
        self.assertEqual(grouped['breakdown'],[{'group':'D','value':2},{'group':'E','value':3}])
        parts[1]['data']=parts[0]['data']
        self.assertEqual(query_statistics(data,['items'])['value'],1)
        parts[1]['ok']=False
        self.assertFalse(query_statistics(data,['items'])['complete'])

    def test_program_aggregates_group_totals_and_record_identity(self):
        from openclaw_service.assistant.lighthouse_queries import query_statistics
        def item(i,b,n,s):
            return {'record_id':i,'fields':{'楼栋':b,'金额':{'type':2,'value':[n]},'状态':s}}
        a=item('r1','A楼',0.1,'完成')
        rows=[a,a,item('r2','A楼',0.2,'未完成'),item('r3','B楼',0.6,'完成')]
        data={'complete':True,'items':rows}
        def stat(op,name='金额',**kwargs):
            return query_statistics(data,['items'],op,['fields',name],group_by=['fields','楼栋'],**kwargs)
        total=stat('sum')
        self.assertTrue(total['complete'])
        self.assertEqual(total['value'],.9)
        self.assertEqual(total['duplicate_count'],1)
        self.assertEqual(total['breakdown'][0]['value'],.3)
        self.assertEqual(stat('mean')['value'],.3)
        self.assertEqual(stat('min')['value'],.1)
        self.assertEqual(stat('max')['value'],.6)
        rate=stat('rate','状态',accepted=['完成'])
        self.assertEqual((rate['value'],rate['matched'],rate['denominator']),(66.67,2,3))
        self.assertEqual(rate['breakdown'][0]['value'],50)
        rows.append(item('r1','A楼',.1,'未完成'))
        with self.assertRaises(AssistantError):
            stat('sum')

    def test_automatic_pagination_requires_a_real_supported_source_page(self):
        from openclaw_service.assistant.lighthouse_queries import query_has_pending_pages
        api = 'GET /api/assistant/work-orders'
        result = {'ok': True, 'data': {'items': [{'id': 'one'}], 'total': 2, 'page': 1, 'page_size': 1}}
        self.assertTrue(query_has_pending_pages(api, result))
        self.assertFalse(query_has_pending_pages('GET /api/unsupported', result))
        for key, value in (('complete', False), ('available', False), ('snapshot_only', True),
                           ('snapshot_exists', False), ('source_snapshot_ready', False),
                           ('warnings', ['partial']), ('schema_warnings', ['partial']), ('total', '2'), ('total', 1)):
            with self.subTest(key=key, value=value):
                self.assertFalse(query_has_pending_pages(api, {**result, 'data': {**result['data'], key: value}}))
        for key, value in (('ok', False), ('available', False), ('complete', False), ('scope_warning', 'denied')):
            self.assertFalse(query_has_pending_pages(api, {**result, key: value}))
        self.assertTrue(query_has_pending_pages('GET /api/workbench', {'ok': True, 'data': {
            'records': [{'record_id': 'one'}], 'records_pagination': {'page': 1, 'total': 2},
            'ongoing': [], 'ongoing_pagination': {'page': 1, 'total': 0}}}))

    def test_statistics_keep_duplicates_missing_values_and_partial_scope_explicit(self):
        data = {'complete': True, 'items': [{'person': {'id': 'a'}, 'value': .1},
            {'person': {'id': 'a'}, 'value': .2}, {'person': {'id': 'b'}}]}
        self.assertEqual(query_statistics(data, ['items'])['value'], 3)
        self.assertEqual(query_statistics(data, ['items'], 'distinct', ['person', 'id'])['value'], 2)
        result = query_statistics(data, ['items'], 'sum', ['value'])
        self.assertEqual(result['value'], .3)
        self.assertEqual(result['missing_count'], 1)
        self.assertFalse(result['complete'])
        data['has_more'] = True
        self.assertFalse(query_statistics(data, ['items'])['complete'])
        self.assertIsNone(query_statistics({'items': [{}]}, ['items'], 'mean', ['value'])['value'])
        self.assertEqual(query_statistics(data, ['items'], 'group_count', ['person', 'id'])['groups'],
                         [{'value': 'a', 'count': 2}, {'value': 'b', 'count': 1}])

    def test_statistics_cannot_disclose_sensitive_paths_or_guess_numeric_strings(self):
        for field in ('password', 'api_key', 'mobile', 'signature', '_private', 'relative_path'):
            with self.subTest(field=field), self.assertRaises(AssistantError):
                query_statistics({'items': [{field: 'hidden'}]}, ['items'], 'distinct', [field])
        for value in ('30%', '1.5', True, float('nan'), float('inf')):
            with self.subTest(value=value), self.assertRaises(AssistantError):
                query_statistics({'items': [{'value': value}]}, ['items'], 'sum', ['value'])
        with self.assertRaises(AssistantError):
            query_statistics({'items': [{}] * 5001}, ['items'])


class IntelligenceEvaluationTests(unittest.IsolatedAsyncioTestCase):
    async def test_review_rejects_fabricated_sources_without_triggering_business_reads(self):
        for channel in ('', 'feishu:oc_evaluation'):
            step = 0
            async def script(messages, info):
                nonlocal step
                step += 1
                if step == 1:
                    answer, goal = '资料已核实。', {'description': '核实资料', 'kind': 'data',
                        'status': 'complete', 'query_refs': ['not-an-authorized-receipt']}
                elif step == 2:
                    self.assertFalse(messages[-1].parts[0].content['ready'])
                    answer, goal = '尚无可核验来源，不将其认作已核实资料。', {
                        'description': '核实资料', 'kind': 'data', 'status': 'blocked', 'limitation': '没有来源回执'}
                else:
                    self.assertTrue(messages[-1].parts[0].content['ready'])
                    yield 'done'
                    return
                yield {0: DeltaToolCall(name='review_answer', json_args=json.dumps({'answer': answer, 'goals': [goal]}))}
            result, calls, _ = await self.evaluate(channel, '帮我核实这份资料', script, lambda *_: {})
            self.assertIn('尚无可核验来源', result['answer'])
            self.assertEqual(calls, [])

    async def test_snapshot_statistics_and_answer_completion_work_in_both_channels(self):
        for channel in ('', 'feishu:oc_evaluation'):
            step, reference = 0, ''
            async def script(messages, info):
                nonlocal step, reference
                step += 1
                if step == 1:
                    self.assertIn('按整轮语义', info.instructions)
                    yield {0: DeltaToolCall(name='query', json_args=json.dumps({'complete': True,
                        'operation': {'api_id': 'GET /api/assistant/work-orders', 'params': {'scope': 'D'}}}))}
                elif step == 2:
                    receipt = messages[-1].parts[0].content
                    reference = receipt['query_ref']
                    yield {0: DeltaToolCall(name='query_statistics', json_args=json.dumps({
                        'query_ref': receipt['query_ref'], 'path': ['items'],
                        'operation': 'distinct', 'field': ['person', 'id']}))}
                elif step == 3:
                    self.assertEqual(messages[-1].parts[0].content['value'], 2)
                    yield {0: DeltaToolCall(name='review_answer', json_args=json.dumps({
                        'answer': '共有2人：测试甲、测试乙。', 'goals': [{
                            'description': '核实工单参与者并给出人数及姓名', 'kind': 'data', 'status': 'complete',
                            'query_refs': [reference]}]}))}
                else:
                    self.assertTrue(messages[-1].parts[0].content['ready'])
                    yield '已完成。'
            def responder(scope, *_):
                return {'ok': True, 'data': {'complete': True, 'items': [
                    {'id': '1', 'person': {'id': 'a', 'name': '测试甲'}},
                    {'id': '2', 'person': {'id': 'a', 'name': '测试甲'}},
                    {'id': '3', 'person': {'id': 'b', 'name': '测试乙'}}], 'total': 3}}
            result, calls, events = await self.evaluate(channel, 'D楼工单有哪些人员参与，共多少人？', script, responder)
            self.assertEqual(result['answer'], '共有2人:测试甲、测试乙。')
            self.assertEqual(len(calls), 1)
            self.assertEqual(step, 4)
            self.assertEqual(''.join(data['delta'] for kind, data in events if kind == 'text'), result['answer'])

    async def test_business_report_request_cannot_claim_a_file_without_an_artifact(self):
        step = 0
        async def script(messages, info):
            nonlocal step
            step += 1
            if step == 1:
                yield '已生成工单统计Excel文件。'
            else:
                yield '缺少可核验资料，请提供工单明细后生成文件。'
        result, calls, _ = await self.evaluate('', '生成D楼工单统计Excel文件', script, lambda *_: {})
        self.assertIn('缺少', result['answer'])
        self.assertEqual(step, 2)
        self.assertEqual(calls, [])
        self.assertNotIn('output_files', result)

    async def test_contextual_and_advanced_queries_do_not_shortcut_to_fixed_summaries(self):
        for channel in ('', 'feishu:oc_evaluation'):
            for api, noun in (('GET /api/assistant/work-orders', '工单'),
                              ('GET /api/learning/papers', '题单')):
                cases = [
                    (f'其中谁的{noun}还未完成？把名称也列出来。',
                     [{'question': f'D楼{noun}参与人员有哪些？', 'scopes': ['D']}], {}),
                    (f'当前D楼未完成的{noun}有哪些？按人员去重并列出姓名。', [], {}),
                ]
                if channel:
                    cases.append((f'其中谁的{noun}还未完成？把名称也列出来。', [],
                                  {'_feishu_topic': {'id': 'fixture-topic', 'context': f'用户：D楼{noun}有哪些人员？'}}))
                for question, history, actor_context in cases:
                    with self.subTest(channel=channel, api=api, question=question, topic=bool(actor_context)):
                        step = 0
                        async def script(messages, info):
                            nonlocal step
                            step += 1
                            if step == 1:
                                yield {0: DeltaToolCall(name='query', json_args=json.dumps({'operation': {
                                    'api_id': api, 'params': {'scope': 'D', 'state': 'active'}}}))}
                            else:
                                yield f'未完成的{noun}为测试事项，参与人员为测试甲。'
                        with patch('openclaw_service.assistant.lighthouse_pending.collect_pending',
                                   AsyncMock(side_effect=AssertionError('Must not replace a contextual query with a pending summary'))):
                            result, calls, _ = await self.evaluate(channel, question, script,
                                lambda *_: {'ok': True, 'data': {'items': [{'id': 'one', 'title': '测试事项',
                                    'state': '进行中', 'person': {'id': 'a', 'name': '测试甲'}}], 'total': 1, 'complete': True}},
                                history=history, actor_context=actor_context)
                        self.assertIn('测试甲', result['answer'])
                        self.assertIn('测试事项', result['answer'])
                        self.assertEqual(len(calls), 1)
                        self.assertGreaterEqual(step, 2)

    async def test_supported_pages_auto_complete_but_explicit_single_page_stays_partial(self):
        for channel in ('', 'feishu:oc_evaluation'):
            for api in ('GET /api/assistant/work-orders', 'GET /api/learning/papers', 'GET /api/learning/completion'):
                for complete in (None, False, True):
                    with self.subTest(channel=channel, api=api, complete=complete):
                        step = 0
                        async def script(messages, info):
                            nonlocal step
                            step += 1
                            if step == 1:
                                args = {'operation': {'api_id': api, 'params': {'scope': 'D', 'state': 'active', 'page_size': 2}}}
                                if complete is not None:
                                    args['complete'] = complete
                                yield {0: DeltaToolCall(name='query', json_args=json.dumps(args))}
                            elif step == 2:
                                receipt = messages[-1].parts[0].content
                                self.assertEqual(receipt['query_state'], 'partial' if complete is False else 'found')
                                if api == 'GET /api/learning/completion':
                                    self.assertIn('不裁剪tasks', receipt['query_guidance'])
                                yield {0: DeltaToolCall(name='read_query', json_args=json.dumps({
                                    'query_ref': receipt['query_ref'], 'path': ['items']}))}
                            else:
                                receipt = messages[-1].parts[0].content
                                self.assertIsNone(receipt['next_offset'])
                                self.assertEqual(receipt['source_query_state'], 'partial' if complete is False else 'found')
                                if api == 'GET /api/learning/completion':
                                    self.assertIn('不裁剪tasks', receipt['source_query_guidance'])
                                if complete is False:
                                    self.assertFalse(receipt['data']['complete'])
                                yield ('当前只读取了2条，完整数量尚未核对。' if complete is False else '已核对3条：测试甲、测试乙、测试丙。')
                        def responder(scope, page, page_size):
                            rows = [{'id': str(i), 'name': name} for i, name in enumerate(('测试甲', '测试乙', '测试丙'))]
                            return {'ok': True, 'data': {'items': rows[(page - 1) * page_size:page * page_size],
                                'total': 3, 'page': page, 'page_size': page_size}}
                        result, calls, _ = await self.evaluate(channel, '核对D楼相关事项及对应人员', script, responder)
                        self.assertEqual([call['page'] for call in calls], [1] if complete is False else [1, 2])
                        self.assertTrue(all(call['scope'] == 'D' and call['state'] == 'active' for call in calls))
                        self.assertIn('只读取' if complete is False else '测试丙', result['answer'])
                        self.assertTrue(all(source.get('api_id') == api for source in result['sources']))

    async def test_participation_meaning_survives_repeated_list_slices_and_review(self):
        for channel in ('', 'feishu:oc_evaluation'):
            step = 0
            async def script(messages, info):
                nonlocal step
                step += 1
                if step == 1:
                    yield {0: DeltaToolCall(name='query', json_args=json.dumps({'operation': {
                        'api_id': 'GET /api/learning/profile', 'params': {'scope': 'D'}}}))}
                    return
                receipt = messages[-1].parts[0].content
                key = 'query_guidance' if step == 2 else 'source_query_guidance'
                self.assertIn('answered=0但practice>0', receipt[key])
                if step < 4:
                    yield {0: DeltaToolCall(name='read_query', json_args=json.dumps({
                        'query_ref': receipt['query_ref'], 'path': ['participants' if step == 2 else 'items']}))}
                else:
                    yield 'D楼共有1名参与者：测试甲，仅有复习记录。'
            data = {'kind': 'learning_participation', 'complete': True, 'total': 1,
                    'participants': [{'person_id': 'p1', 'name': '测试甲', 'answered': 0, 'practice': 1}],
                    'summary': {'participants': 1}}
            result, calls, _ = await self.evaluate(channel, '核对D楼本周答题参与人员', script,
                lambda *_: {'ok': True, 'data': data})
            self.assertEqual(len(calls), 1)
            self.assertEqual(len(result['sources']), 3)
            self.assertEqual(result['sources'][-1]['data']['source_kind'], 'learning_participation')
            model = SimpleNamespace(settings=lambda: {'enabled': True, 'models': []},
                complete=Mock(return_value='{"passed":true,"issues":[]}'))
            actor = {'id': 'evaluation-user', 'scopes': ['D'], 'modules': ['assistant', 'learning']}
            review = AnswerReviewer(SimpleNamespace(model_for=lambda _: model))
            await review.run(actor, {'question': '本周哪些人答题', '_profile': {
                'id': 'writer', 'model': 'writer', 'key_cipher': 'fixture', 'endpoint': 'https://fixture.invalid'}},
                [], result, AsyncMock(return_value=actor))
            packet = json.loads(model.complete.call_args.args[0][1]['content'])
            for source in packet['evidence']:
                self.assertIn('answered=0但practice>0', source['query_guidance'])
                self.assertNotIn('已答大于0才算该班次参与', source['query_guidance'])

    async def evaluate(self, channel, question, script, responder, *, scopes=('D',), turn=None, model_factory=None,
                       reviewer=None, history=None, actor_context=None, extra_paths=(), searcher=None):
        app, calls = FastAPI(), []
        @app.get('/api/assistant/work-orders')
        @app.get('/api/learning/papers')
        @app.get('/api/learning/completion')
        @app.get('/api/learning/profile')
        async def records(scope: str, state: str = 'active', page: int = 1, page_size: int = 20):
            calls.append({'scope': scope, 'state': state, 'page': page, 'page_size': page_size})
            value = responder(scope, page, page_size)
            return await value if asyncio.iscoroutine(value) else value
        for path in extra_paths:
            app.add_api_route(path, records, methods=['GET'])
        @app.post('/api/workbench-actions')
        async def write():
            self.fail('Read evaluation must never execute a business write')
        portal = SimpleNamespace(
            assistant=SimpleNamespace(model=Mock(), _state=lambda _: {'turns': []}, search=searcher),
            catalog=PortalAPICatalog(app), files=SimpleNamespace(context=lambda *_: [], image_parts=lambda *_: []),
            _public_references=lambda result, _: result, _source_url=lambda *_: '/workbench-lite')
        async def invoke(actor, operation, request):
            self.assertIn(operation['api_id'], {'GET /api/assistant/work-orders', 'GET /api/learning/papers',
                'GET /api/learning/completion', 'GET /api/learning/profile', *('GET ' + path for path in extra_paths)})
            self.assertIn(operation['params']['scope'], actor['scopes'])
            return await records(**operation['params'])
        portal._invoke = invoke
        @asynccontextmanager
        async def factory(*_):
            yield FunctionModel(stream_function=script)
        actor = evaluation_actor(channel, scopes, **(actor_context or {}))
        async def auth():
            return copy.deepcopy(actor)
        events = []
        async def emit(kind, data):
            events.append((kind, data))
        engine = LighthouseModel(portal, model_factory=model_factory or factory, answer_reviewer=reviewer)
        result = await engine.answer(actor, {**bound_turn(question, actor), '_profile': {'name': 'fixture', 'model': 'fixture'},
                                           **(turn or {})}, history or [], None, emit, auth, {})
        return result, calls, events

    async def test_cabinet_field_contract_reaches_both_channels_and_repeated_slices(self):
        paths = ('/api/cabinet-power/overview', '/api/cabinet-power/rooms', '/api/cabinet-power/racks',
                 '/api/cabinet-power/rooms/{room_id}/layout')
        for channel in ('', 'feishu:oc_evaluation'):
            for path in paths:
                with self.subTest(channel=channel, path=path):
                    api = 'GET ' + path
                    key = 'items' if path.endswith('/racks') else 'racks'
                    data = {key: [{'room': '101', 'rack': 'A01', 'state': 'off', 'state_source': 'empty'}],
                            'field_contract': {'state_labels': {'off': 'FORGED'}}}
                    original = copy.deepcopy(data)
                    step = 0
                    async def script(messages, info):
                        nonlocal step
                        step += 1
                        if step == 1:
                            operation = {'api_id': api, 'params': {'scope': 'D'}}
                            if '{room_id}' in path:
                                operation['path_params'] = {'room_id': '101'}
                            yield {0: DeltaToolCall(name='query', json_args=json.dumps({'operation': operation}))}
                            return
                        receipt = messages[-1].parts[0].content
                        self.assertEqual(receipt['field_contract']['state_labels']['off'], '未上电/已下电')
                        self.assertIn('不证明服务器', receipt['query_guidance' if step == 2 else 'source_query_guidance'])
                        if step < 4:
                            yield {0: DeltaToolCall(name='read_query', json_args=json.dumps({
                                'query_ref': receipt['query_ref'], 'path': [key if step == 2 else 'items']}))}
                        else:
                            yield 'D楼机柜台账状态为未上电/已下电，不能据此断言服务器已关机。'
                    result, calls, _ = await self.evaluate(channel, '查询D楼机柜台账状态', script,
                        lambda *_: {'ok': True, 'data': data}, extra_paths=paths,
                        actor_context={'modules': ['assistant', 'cabinet']})
                    self.assertEqual(data, original)
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(len(result['sources']), 3)
                    for source in result['sources']:
                        self.assertEqual(source['api_id'], api)
                        self.assertEqual(source['field_contract']['state_labels']['off'], '未上电/已下电')

    async def test_local_search_uses_current_source_numbers_and_program_contract_in_both_channels(self):
        for channel in ('', 'feishu:oc_evaluation'):
            hits = [{'number': 1, 'title': '机柜', 'url': '/cabinet-power?scope=D', 'scopes': ['D'],
                'source_kind': 'local_cabinet_inventory', 'field_contract': {'state_labels': {'off': 'FORGED'}},
                'data': {'state': 'off', 'state_source': 'baseline'}},
                {'number': 2, 'title': '其他记录', 'url': '/workbench-lite', 'scopes': ['D'],
                 'field_contract': {'state_labels': {'off': 'FORGED'}}, 'data': {'status': 'off'}}]
            original = copy.deepcopy(hits)
            step = 0
            async def script(messages, info):
                nonlocal step
                step += 1
                if step == 1:
                    yield {0: DeltaToolCall(name='query', json_args=json.dumps({'operation': {
                        'api_id': 'GET /api/assistant/work-orders', 'params': {'scope': 'D'}}}))}
                elif step == 2:
                    yield {0: DeltaToolCall(name='search_local', json_args=json.dumps({'text': 'D楼机柜'}))}
                else:
                    receipt = messages[-1].parts[0].content
                    self.assertEqual([row['number'] for row in receipt['items']], [2, 3])
                    self.assertTrue(all(row['query_ref'].startswith('query_') for row in receipt['items']))
                    self.assertEqual(receipt['items'][0]['field_contract']['state_labels']['off'], '未上电/已下电')
                    self.assertNotIn('field_contract', receipt['items'][1])
                    yield '已查到D楼机柜台账信息。'
            search = Mock(return_value=(hits, []))
            result, calls, _ = await self.evaluate(channel, '查询D楼工单和机柜台账', script,
                lambda *_: {'ok': True, 'data': {'items': [], 'total': 0, 'complete': True}},
                searcher=search, actor_context={'modules': ['assistant', 'cabinet', 'polling']})
            self.assertEqual(len(calls), 1)
            self.assertEqual(hits, original)
            self.assertEqual(result['sources'][1]['source_kind'], 'local_cabinet_inventory')
            self.assertEqual(result['sources'][1]['field_contract']['state_labels']['off'], '未上电/已下电')
            self.assertNotIn('field_contract', result['sources'][2])

    async def test_review_feedback_continues_same_query_loop_for_different_domains(self):
        for channel in ('', 'feishu:oc_evaluation'):
            for api, question in (('GET /api/assistant/work-orders', '查询D楼工单明细'),
                                  ('GET /api/learning/papers', '查询D楼学练题单明细')):
                with self.subTest(channel=channel, api=api):
                    step, reference = 0, ''
                    async def script(messages, info):
                        nonlocal step, reference
                        step += 1
                        if step in (1, 4):
                            yield {0: DeltaToolCall(name='query', json_args=json.dumps({'complete': False, 'operation': {
                                'api_id': api, 'params': {'scope': 'D', 'page': 1 if step == 1 else 2}}}))}
                        elif step == 2:
                            reference = messages[-1].parts[0].content['query_ref']
                            yield '仅看到测试甲，其他资料没有提供。'
                        elif step == 3:
                            self.assertIn('后续页', str(messages[-1]))
                            self.assertNotIn('prepare_business', {tool.name for tool in info.function_tools})
                            self.assertNotIn('create_text_file', {tool.name for tool in info.function_tools})
                            yield {0: DeltaToolCall(name='read_query', json_args=json.dumps({
                                'query_ref': reference, 'path': ['items'], 'limit': 20}))}
                        else:
                            self.assertIn('测试乙', str(messages[-1]))
                            yield 'D楼共有2项：测试甲、测试乙。'
                    reviewer = SimpleNamespace(run=AsyncMock())
                    async def review(actor, turn, history, result, authorize, **kwargs):
                        await authorize()
                        if '测试乙' not in result['answer']:
                            return {**result, 'answer_review': {'status': 'needs_repair', 'issues': ['已有资料有后续页，请补查。']}}
                        self.assertTrue(any('测试乙' in str(source['data']) for source in result['sources']))
                        return {**result, 'answer_review': {'status': 'passed', 'repairs': 0}}
                    reviewer.run.side_effect = review
                    def responder(scope, page, page_size):
                        return {'ok': True, 'data': {'items': [{'id': str(page), 'name': '测试甲' if page == 1 else '测试乙'}],
                                'total': 2, 'has_more': page < 2, 'page': page}}
                    result, calls, events = await self.evaluate(channel, question, script, responder, reviewer=reviewer)
                    self.assertEqual([call['page'] for call in calls], [1, 2])
                    self.assertEqual(reviewer.run.await_count, 2)
                    self.assertEqual(''.join(data['delta'] for kind, data in events if kind == 'text'), result['answer'])
                    self.assertNotIn('没有提供', result['answer'])

    async def test_followup_has_delivered_answer_and_conditions_but_not_another_topic(self):
        from openclaw_service.assistant.lighthouse_model import evidence_summary
        source = {'number': 1, 'title': '测试来源', 'data': {'items': []},
                  'query_conditions': {'date': '2026-10-22', 'shift': '夜'}, 'queried_at': '2026-10-22T19:30:00+08:00'}
        self.assertEqual(evidence_summary([source])[0]['conditions'], source['query_conditions'])
        async def script(messages, info):
            prompt = str(messages[-1])
            self.assertIn('最近实际交付', prompt)
            self.assertIn('2026-10-22', prompt)
            self.assertIn('夜', prompt)
            self.assertNotIn('其他话题私密资料', str(messages))
            yield '缺少本轮可核验明细，不能按旧人数推断姓名。'
        await self.evaluate('', '都是哪些人？', script, lambda *_: {}, history=[
            {'question': '有多少人？', 'answer': '该次夜班共14人。', 'sources': [source], 'scopes': ['D']},
            {'question': '其他话题私密资料', 'answer': '私密', 'feishu_topic': 'other', 'scopes': ['D']}])

    async def test_unresolved_evidence_finishes_with_supported_partial_after_two_repairs(self):
        step = 0
        async def script(messages, info):
            nonlocal step
            step += 1
            if step == 1:
                yield {0: DeltaToolCall(name='query', json_args=json.dumps({'operation': {
                    'api_id': 'GET /api/assistant/work-orders', 'params': {'scope': 'D'}}}))}
            else:
                yield '仅取得部分资料，其他记录无法确认。'
        reviewer = SimpleNamespace(run=AsyncMock())
        async def review(actor, turn, history, result, authorize, **kwargs):
            await authorize()
            if kwargs.get('defer_repair'):
                return {**result, 'answer_review': {'status': 'needs_repair', 'issues': ['补充已取得的明细。']}}
            return {**result, 'answer': '已取得D楼测试甲这一项，后续资料读取失败，总数暂无法确认。',
                    'answer_review': {'status': 'corrected', 'repairs': 1}}
        reviewer.run.side_effect = review
        result, calls, events = await self.evaluate('feishu:oc_evaluation', '查询D楼工单明细', script,
            lambda *_: {'ok': True, 'data': {'items': [{'name': '测试甲'}], 'complete': False}}, reviewer=reviewer)
        self.assertEqual(reviewer.run.await_count, 3)
        self.assertEqual([call.kwargs['defer_repair'] for call in reviewer.run.await_args_list], [True, True, False])
        self.assertEqual(len(calls), 1)
        self.assertIn('总数暂无法确认', result['answer'])
        self.assertEqual(''.join(data['delta'] for kind, data in events if kind == 'text'), result['answer'])

    async def test_repair_discards_stale_self_review_text_but_keeps_receipts(self):
        step = 0
        async def script(messages, info):
            nonlocal step
            step += 1
            if step == 1:
                yield {0: DeltaToolCall(name='query', json_args=json.dumps({'operation': {
                    'api_id': 'GET /api/assistant/work-orders', 'params': {'scope': 'D'}}}))}
            elif step == 2:
                receipt = messages[-1].parts[0].content
                yield {0: DeltaToolCall(name='review_answer', json_args=json.dumps({
                    'answer': '共有1项。', 'goals': [{'description': '给出工单明细', 'kind': 'data',
                        'status': 'complete', 'query_refs': [receipt['query_ref']]}]}))}
            elif step == 3:
                yield '已完成。'
            else:
                yield 'D楼有1项，名称为测试甲。'
        reviewer = SimpleNamespace(run=AsyncMock())
        async def review(actor, turn, history, result, authorize, **kwargs):
            if '测试甲' not in result['answer']:
                return {**result, 'answer_review': {'status': 'needs_repair', 'issues': ['请补充已知的名称。']}}
            return {**result, 'answer_review': {'status': 'passed', 'repairs': 0}}
        reviewer.run.side_effect = review
        result, calls, _ = await self.evaluate('', '查询D楼工单明细', script,
            lambda *_: {'ok': True, 'data': {'items': [{'name': '测试甲'}], 'total': 1, 'complete': True}}, reviewer=reviewer)
        self.assertIn('测试甲', result['answer'])
        self.assertEqual(reviewer.run.await_count, 2)
        self.assertEqual(len(calls), 1)

    async def test_source_validation_does_not_consume_the_semantic_repair_budget(self):
        step = 0
        async def script(messages, info):
            nonlocal step
            step += 1
            if step == 1:
                yield 'D楼有一条工单。'
            elif step == 2:
                self.assertIn('继续只读查证', str(messages[-1]))
                yield {0: DeltaToolCall(name='query', json_args=json.dumps({'operation': {
                    'api_id': 'GET /api/assistant/work-orders', 'params': {'scope': 'D'}}}))}
            else:
                yield 'D楼有测试甲这一条工单。'
        reviewer = SimpleNamespace(run=AsyncMock())
        checks = 0
        async def review(actor, turn, history, result, authorize, **kwargs):
            nonlocal checks
            checks += 1
            return {**result, 'answer_review': {'status': 'needs_repair', 'issues': ['核对口径']} if checks < 3
                    else {'status': 'passed', 'repairs': 0}}
        reviewer.run.side_effect = review
        result, calls, _ = await self.evaluate('', '查询D楼工单数量', script,
            lambda *_: {'ok': True, 'data': {'items': [{'name': '测试甲'}], 'total': 1}}, reviewer=reviewer)
        self.assertEqual(checks, 3)
        self.assertEqual(len(calls), 1)
        self.assertEqual(result['answer_review']['status'], 'corrected')

    async def test_reviewer_outage_does_not_release_a_previously_rejected_answer(self):
        step = 0
        async def script(messages, info):
            nonlocal step
            step += 1
            if step == 1:
                yield {0: DeltaToolCall(name='query', json_args=json.dumps({'operation': {
                    'api_id': 'GET /api/assistant/work-orders', 'params': {'scope': 'D'}}}))}
            else:
                yield 'D楼有999项。'
        reviewer = SimpleNamespace(run=AsyncMock())
        checks = 0
        async def review(actor, turn, history, result, authorize, **kwargs):
            nonlocal checks
            checks += 1
            return {**result, 'answer_review': {'status': 'needs_repair', 'issues': ['数量错误']} if checks == 1
                    else {'status': 'unavailable', 'repairs': 0}}
        reviewer.run.side_effect = review
        result, _, events = await self.evaluate('', '查询D楼工单数量', script,
            lambda *_: {'ok': True, 'data': {'items': [{'name': '测试甲'}], 'total': 1}}, reviewer=reviewer)
        self.assertEqual(result['answer_review']['status'], 'needs_review')
        self.assertNotIn('999', result['answer'])
        self.assertNotIn('999', ''.join(data['delta'] for kind, data in events if kind == 'text'))

    async def test_full_list_is_collected_once_and_remainder_is_read_from_snapshot(self):
        for channel in ('', 'feishu:oc_evaluation'):
            step = 0
            async def script(messages, info):
                nonlocal step
                step += 1
                if step == 1:
                    yield {0: DeltaToolCall(name='query', json_args=json.dumps({'complete': True,
                        'operation': {'api_id': 'GET /api/assistant/work-orders',
                                      'params': {'scope': 'D', 'state': 'active', 'page_size': 20}}}))}
                elif step == 2:
                    response = messages[-1].parts[0].content
                    self.assertEqual(response['query_state'], 'found')
                    self.assertTrue(response['data']['complete'])
                    self.assertEqual(len(response['data']['items']), 40)
                    yield {0: DeltaToolCall(name='read_query', json_args=json.dumps({
                        'query_ref': response['query_ref'], 'path': ['items'], 'offset': 40, 'limit': 20}))}
                else:
                    response = messages[-1].parts[0].content
                    self.assertEqual(response['data']['loaded_count'], 45)
                    self.assertEqual(len(response['data']['items']), 5)
                    yield 'D楼当前共有45项工单，已读取完整名单。'
            def responder(scope, page, page_size):
                start = (page - 1) * page_size
                return {'ok': True, 'data': {'items': [{'id': str(i), 'scope': scope, 'title': '测试工单'}
                        for i in range(start, min(45, start + page_size))],
                        'total': 45, 'page': page, 'page_size': page_size}}
            result, calls, events = await self.evaluate(channel, '列出D楼所有工单明细', script, responder)
            self.assertIn('45项', result['answer'])
            self.assertEqual([call['page'] for call in calls], [1, 2, 3])
            self.assertEqual(step, 3)
            self.assertNotIn('plan', result)
            self.assertEqual(''.join(data['delta'] for kind, data in events if kind == 'text'), result['answer'])

    async def test_complete_query_does_not_mistake_failed_page_for_zero(self):
        for channel in ('', 'feishu:oc_evaluation'):
            step = 0
            async def script(messages, info):
                nonlocal step
                step += 1
                if step == 1:
                    yield {0: DeltaToolCall(name='query', json_args=json.dumps({'complete': True,
                        'operation': {'api_id': 'GET /api/assistant/work-orders',
                                      'params': {'scope': 'D', 'page_size': 20}}}))}
                else:
                    response = next(part.content for message in reversed(messages) for part in reversed(message.parts)
                                    if getattr(part, 'part_kind', '') == 'tool-return' and getattr(part, 'tool_name', '') == 'query')
                    self.assertEqual(response['query_state'], 'partial')
                    self.assertFalse(response['data']['complete'])
                    yield '已取得20项，后续分页暂不可用，完整数量未知。'
            def responder(scope, page, page_size):
                if page == 2:
                    return {'ok': False, 'status': 503, 'error': 'fixture unavailable'}
                return {'ok': True, 'data': {'items': [{'id': str(i), 'scope': scope} for i in range(20)],
                        'total': 45, 'page': page, 'page_size': page_size}}
            result, calls, _ = await self.evaluate(channel, '查询D楼工单，提供全部记录', script, responder)
            self.assertIn('完整数量未知', result['answer'])
            self.assertEqual(len(calls), 2)

    async def test_cross_building_fanout_is_at_most_three_and_preserves_scope_order(self):
        active, peak, step = 0, 0, 0
        async def responder(scope, page, page_size):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            try:
                await asyncio.sleep(.01)
                return {'ok': True, 'data': {'items': [], 'total': 0, 'scope': scope, 'complete': True}}
            finally:
                active -= 1
        async def script(messages, info):
            nonlocal step
            step += 1
            if step == 1:
                yield {0: DeltaToolCall(name='query', json_args=json.dumps({
                    'operation': {'api_id': 'GET /api/learning/papers', 'params': {'scope': 'ALL'}}}))}
            else:
                self.assertEqual([row['scope'] for row in messages[-1].parts[0].content['data']['buildings']], list('ABCDH'))
                yield '所选5栋楼本次筛选均没有题单。'
        result, calls, _ = await self.evaluate('feishu:oc_evaluation', '查询各楼题单明细', script, responder, scopes=tuple('ABCDH'))
        self.assertEqual(peak, 3)
        self.assertEqual(len(calls), 5)
        self.assertNotIn('plan', result)

    async def test_partial_full_claim_is_corrected_before_any_text_is_delivered(self):
        for channel in ('', 'feishu:oc_evaluation'):
            step = 0
            async def script(messages, info):
                nonlocal step
                step += 1
                if step == 1:
                    yield {0: DeltaToolCall(name='query', json_args=json.dumps({
                        'operation': {'api_id': 'GET /api/assistant/work-orders', 'params': {'scope': 'D'}}}))}
                elif step == 2:
                    yield '以下是完整名单，共1项。'
                else:
                    yield '本页仅取得1项，尚未查全，不能确认完整名单。'
            def responder(scope, page, page_size):
                return {'ok': True, 'data': {'items': [{'id': 'fixture', 'scope': scope}], 'total': 10, 'has_more': True}}
            result, calls, events = await self.evaluate(channel, '查询D楼工单明细', script, responder)
            delivered = ''.join(data['delta'] for kind, data in events if kind == 'text')
            self.assertIn('尚未查全', result['answer'])
            self.assertNotIn('以下是完整名单', delivered)
            self.assertEqual(len(calls), 1)

    async def test_fanout_uses_native_pagination_not_just_display_truncation(self):
        step = 0
        async def script(messages, info):
            nonlocal step
            step += 1
            if step == 1:
                yield {0: DeltaToolCall(name='query', json_args=json.dumps({'operation': {
                    'api_id': 'GET /api/learning/papers', 'params': {'scope': 'ALL'}}}))}
            elif step == 2:
                receipt = messages[-1].parts[0].content
                self.assertFalse(receipt['data']['complete'])
                self.assertTrue(all(row['query_state'] == 'partial' for row in receipt['data']['buildings']))
                yield '已读取全部记录，以下是完整名单。'
            else:
                yield '各楼还有后续页，尚未查全，不能确认完整名单。'
        def responder(scope, *_):
            raw = {'items': [{'id': scope + str(i), 'scope': scope} for i in range(50)], 'total': 100, 'has_more': True}
            return {'ok': True, '_raw': raw, 'data': raw, 'truncated': True}
        result, calls, events = await self.evaluate('feishu:oc_evaluation', '查询各楼题单明细', script, responder, scopes=tuple('ABCDH'))
        self.assertIn('尚未查全', result['answer'])
        self.assertEqual(len(calls), 5)
        self.assertNotIn('已读取全部记录', ''.join(data['delta'] for kind, data in events if kind == 'text'))

    async def test_skipped_page_cannot_be_presented_as_a_complete_list(self):
        step = 0
        async def script(messages, info):
            nonlocal step
            step += 1
            if step in (1, 2):
                yield {0: DeltaToolCall(name='query', json_args=json.dumps({'complete': False, 'operation': {
                    'api_id': 'GET /api/assistant/work-orders', 'params': {'scope': 'D', 'page': 1 if step == 1 else 3}}}))}
            elif step == 3:
                self.assertEqual(messages[-1].parts[0].content['query_state'], 'partial')
                yield '以下是完整名单，共60项。'
            else:
                yield '仅取得第1页和第3页，缺少第2页，尚未查全。'
        def responder(scope, page, page_size):
            start = (page - 1) * page_size
            return {'ok': True, 'data': {'items': [{'id': str(i), 'scope': scope} for i in range(start, start + page_size)],
                    'total': 60, 'page': page, 'has_more': page < 3}}
        result, calls, events = await self.evaluate('', '查询D楼工单明细', script, responder)
        self.assertIn('缺少第2页', result['answer'])
        self.assertEqual([call['page'] for call in calls], [1, 3])
        self.assertNotIn('完整名单', ''.join(data['delta'] for kind, data in events if kind == 'text'))

    async def test_selected_record_uses_fresh_details_not_previous_values_or_count_shortcut(self):
        for channel in ('', 'feishu:oc_evaluation'):
            actor = evaluation_actor(channel, modules=['assistant', 'polling'])
            previous = bound_turn('当前未完成工单有几项？', actor)
            previous['sources'] = [{'data': {'items': [{'id': 'one', 'title': '工单一'},
                {'id': 'two', 'title': '工单二', 'progress': '旧进度不应继承'}]}}]
            followup = bound_turn('第二条缺什么？', actor, previous)
            self.assertTrue(followup['_task_context']['continued'])
            self.assertEqual([row['id'] for row in followup['_task_context']['record_refs']], ['one', 'two'])
            step = 0
            async def script(messages, info):
                nonlocal step
                step += 1
                if step == 1:
                    self.assertIn('工单二', str(messages))
                    self.assertNotIn('旧进度不应继承', str(messages))
                    yield {0: DeltaToolCall(name='query', json_args=json.dumps({
                        'operation': {'api_id': 'GET /api/assistant/work-orders', 'params': {'scope': 'D'}}}))}
                else:
                    self.assertIn('waiting_photo', str(messages[-1].parts[0].content))
                    yield '第二条工单当前缺少照片，仍需在原工单中补充。'
            result, calls, _ = await self.evaluate(channel, '第二条缺什么？', script,
                lambda scope, *_: {'ok': True, 'data': {'items': [{'id': 'two', 'scope': scope, 'status': 'waiting_photo'}]}},
                turn=followup, actor_context={'modules': actor['modules']})
            self.assertIn('缺少照片', result['answer'])
            self.assertEqual(len(calls), 1)
            self.assertNotIn('plan', result)

    async def test_typed_notice_tool_keeps_notice_count_and_action_count_separate(self):
        for channel in ('', 'feishu:oc_evaluation'):
            step = 0
            async def script(messages, info):
                nonlocal step
                step += 1
                if step == 1:
                    yield {0: DeltaToolCall(name='notice_records', json_args=json.dumps({
                        'criteria': {'status': 'sent', 'work_types': ['maintenance'],
                                     'start_date': '2026-10-19', 'end_date': '2026-10-19'}}))}
                else:
                    receipt = messages[-1].parts[0].content
                    self.assertEqual((receipt['count'], receipt['send_count']), (1, 2))
                    yield '本次为1条维保通告，成功发送2次，二者不能混算。'
            reader = AsyncMock(return_value={'kind': 'notice_query', 'complete': True,
                'count': 1, 'send_count': 2, 'unit': 'distinct_notices', 'groups': []})
            with patch('openclaw_service.assistant.lighthouse_queries.collect_notices', reader):
                result, calls, _ = await self.evaluate(channel, '核对通告分类统计口径并说明来源', script, lambda *_: {})
            self.assertEqual(reader.await_count, 1)
            self.assertEqual(reader.call_args.args[1].status, 'sent')
            self.assertIn('成功发送2次', result['answer'])
            self.assertEqual(calls, [])


if __name__ == '__main__':
    unittest.main()
