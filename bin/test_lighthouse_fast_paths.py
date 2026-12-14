"""Local/native fast paths must not require an LLM, gateway, or cloud writes."""
import asyncio
import datetime as dt
import json
import os
import sys
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from clipflow_backend.api_models import WorkbenchActionRequest
from lan_bitable_template_portal.lighthouse_api import PortalAPICatalog
from lan_bitable_template_portal.lighthouse_model import LighthouseModel
from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_knowledge_answer import company_request
from openclaw_service.assistant.lighthouse_openclaw import LighthouseOpenClaw
from openclaw_service.assistant import lighthouse_public as public
from upload_event_module.services import http_client as tls_policy
import test_lighthouse_stream as stream_tests


@asynccontextmanager
async def no_model(*_, **__):
    raise AssertionError('Native fast path entered the model/gateway')
    yield


class FastPathTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await stream_tests.StreamTests.asyncSetUp(self)

    async def asyncTearDown(self):
        await self.runtime.close()

    async def authorize(self):
        return self.actor

    async def submit_ups_question(self):
        payload = stream_tests.StreamTests.payload(self, 'UPS的基本原理是什么')
        await self.runtime.submit(self.actor, payload, self.request, self.authorize)
        await stream_tests.StreamTests.finish(self)

    async def test_named_repair_lookup_and_floor_followup_use_only_the_requested_read(self):
        self.actor['scopes'] = ['D', 'E']
        self.portal.get_plan = Mock(side_effect=AssertionError('Unrelated historical plan loaded'))
        self.portal.get_knowledge = Mock(side_effect=AssertionError('Company documents loaded'))
        manager = Mock(acquire=AsyncMock(side_effect=AssertionError('Gateway entered')), close=AsyncMock())
        engine = self.runtime.engine = LighthouseOpenClaw(self.portal, bridge_url=lambda: '', manager=manager)
        engine.answer_reviewer.run = AsyncMock(side_effect=AssertionError('Independent model entered'))

        async def read(actor, op, request):
            params = op['params']
            scope = params['scope']
            self.reads.append((op['api_id'], scope))
            rows = [{'record_id': 'repair' + scope, 'scope': scope, 'title': scope + '楼隔离维修', 'status': '未完成'}]
            return {'ok': True, 'data': {'records': rows, 'total': 1, 'offset': 0}}

        self.portal._invoke = AsyncMock(side_effect=read)
        with patch('openclaw_service.assistant.lighthouse_query_intent.resolve_query_intent',
                   AsyncMock(side_effect=AssertionError('Model classification entered'))):
            for question, scope in (('D楼还有哪些维修没完成？', 'D'), ('那E楼呢？', 'E'),
                                    ('那D楼呢？', 'D'), ('具体哪几条？', 'D'), ('换成E楼呢？', 'E')):
                payload = stream_tests.StreamTests.payload(self, question)
                ack = await self.runtime.submit(self.actor, payload, self.request, self.authorize)
                await stream_tests.StreamTests.finish(self)
                turn = (await self.runtime.conversation(self.actor, operation=ack['turn']['operation_id']))['turns'][0]
                self.assertEqual(turn['status'], 'completed', turn.get('error'))
                self.assertIn(scope + '楼隔离维修', turn['answer'])
                self.assertEqual(turn['answer_review']['reason'], 'local_tool')
        self.assertEqual(self.reads, [('GET /api/repair-management/records', code) for code in 'DEDDE'])
        self.model.complete.assert_not_called()

    async def test_direct_general_uses_no_old_turns_unless_asked_and_keeps_reasoning_when_needed(self):
        manager = Mock(acquire=AsyncMock(side_effect=AssertionError('Gateway entered')), close=AsyncMock())
        engine = LighthouseOpenClaw(self.portal, bridge_url=lambda: '', manager=manager)
        profile = {**self.model.profile(), 'reasoning': True}
        history = [{'question': '上轮主题', 'answer': '上轮通用解释', 'status': 'completed', 'scopes': ['D'],
                    'answer_review': {'reason': 'direct_general'}}]
        for question, include_history, uses_reasoning in (
                ('变压器原理是什么？', False, False), ('举个例子', True, False), ('比较铅酸和锂电池的优缺点', False, True)):
            with self.subTest(question=question):
                self.model.complete.return_value = '这是有效的中文答复。'
                await engine.answer(self.actor, {'question': question, '_profile': profile}, history,
                                    self.request, AsyncMock(), self.authorize, {})
                call = self.model.complete.call_args
                self.assertEqual('上轮通用解释' in str(call.args[0]), include_history)
                self.assertEqual(call.kwargs['profile']['reasoning'], uses_reasoning)
        self.model.complete.reset_mock()
        result = await engine.answer(self.actor, {'question': '谢谢'}, history, self.request, AsyncMock(), self.authorize, {})
        self.assertEqual(result['answer'], '不客气。')
        self.model.complete.assert_not_called()

    def test_native_work_routing_does_not_drop_conditions(self):
        from openclaw_service.assistant.lighthouse_queries import native_work_read

        for question in ('E楼现在还有多少项未完成维修？', '今天D楼已发送多少条维保通告？', 'D楼本月发生了多少条事件？',
                         '今天E楼发了哪些维保通告？', '昨天已发送的检修通告有哪些？'):
            self.assertTrue(native_work_read(question), question)
        for question in ('D楼还有哪些冷却泵维修没完成？', 'E楼还有几项暖通维修没完成？',
                         'D楼本月及上月发生的事件分别有多少？', 'D楼发生了多少未结束事件？', 'D楼今天已发送多少条事件通告？',
                         '帮我结束E楼维保通告', '昨天E楼还有多少维修没完成？',
                         '帮我发送E楼维保通告', '今天E楼发了哪些空调维保通告？'):
            self.assertFalse(native_work_read(question), question)

    def test_followup_reuses_only_trusted_read_filters(self):
        from openclaw_service.assistant.lighthouse_context import task_context
        from openclaw_service.assistant.lighthouse_model import native_work_question

        actor = {**self.actor, 'scopes': ['D', 'E'], 'allowed_scopes': ['D', 'E']}
        def refine(base, question):
            return {'question': question, '_task_context': task_context(question, {'question': base}, actor)}

        turn = refine('D楼本月发生了多少条事件？', '那上月呢？')
        updated = native_work_question(actor, turn)
        self.assertIn('上月', updated)
        self.assertNotIn('本月', updated)
        self.assertIn('D楼', updated)
        self.assertFalse(native_work_question({**actor, 'id':'other'}, turn))
        self.assertFalse(native_work_question({**actor, 'scopes':['E']}, turn))
        self.assertFalse(native_work_question(actor, {**turn, 'file_ids':['attachment']}))
        for base, question in [('D楼还有哪些暖通维修没完成？','E楼呢？'),
                               ('D楼还有哪些维修没完成？','第二条呢？'),
                               ('D楼还有哪些维修没完成？','也看E楼'),
                               ('D楼还有哪些维修没完成？','帮我改成已完成'),
                               ('D楼还有哪些维修没完成？','昨天呢？')]:
            self.assertFalse(native_work_question(actor, refine(base, question)), (base, question))

    async def test_ups_question_bypasses_unavailable_gateway_and_knowledge(self):
        manager = Mock(acquire=AsyncMock(side_effect=AssertionError('Startup gate entered')), close=AsyncMock())
        engine = LighthouseOpenClaw(self.portal, bridge_url=lambda: '', manager=manager)
        self.runtime.engine = engine
        self.portal.get_knowledge = Mock(side_effect=AssertionError('Company search entered'))
        self.model.complete.return_value = 'UPS在市电中断时由电池经逆变器继续向负载供电。'
        with patch('openclaw_service.assistant.lighthouse_query_intent.resolve_query_intent',
                   AsyncMock(side_effect=AssertionError('Classifier entered'))):
            await self.submit_ups_question()
        state = await self.runtime.conversation(self.actor)
        self.assertEqual(state['turns'][-1]['status'], 'completed')
        self.assertIn('逆变器', state['turns'][-1]['answer'])
        self.model.complete.assert_called_once()
        self.assertFalse(self.model.complete.call_args.kwargs['profile']['reasoning'])
        self.assertEqual(self.model.complete.call_args.kwargs['timeout'], 25)
        manager.acquire.assert_not_awaited()
        self.portal.get_knowledge.assert_not_called()
        self.assertEqual(self.reads, [])

    async def test_general_provider_failure_keeps_its_own_error(self):
        manager = Mock(acquire=AsyncMock(), close=AsyncMock())
        engine = LighthouseOpenClaw(self.portal, bridge_url=lambda: '', manager=manager)
        self.runtime.engine = engine
        self.model.complete.side_effect = AssistantError('模型服务响应超时', 504, category='timeout')
        await self.submit_ups_question()
        result = (await self.runtime.conversation(self.actor))['turns'][-1]
        self.assertEqual(result['status'], 'failed')
        self.assertIn('模型服务响应超时', result['error'])
        manager.acquire.assert_not_awaited()

    async def transformer_question(self, *drafts):
        manager = Mock(acquire=AsyncMock(side_effect=AssertionError('Gateway entered')), close=AsyncMock())
        self.runtime.engine = LighthouseOpenClaw(self.portal, bridge_url=lambda: '', manager=manager)
        self.portal.get_knowledge = Mock(side_effect=AssertionError('Company search entered'))
        self.model.complete.side_effect = drafts
        payload = stream_tests.StreamTests.payload(self, '变压器原理是什么?')
        await self.runtime.submit(self.actor, payload, self.request, self.authorize)
        await stream_tests.StreamTests.finish(self)
        turn = (await self.runtime.conversation(self.actor))['turns'][-1]
        manager.acquire.assert_not_awaited()
        self.portal.get_knowledge.assert_not_called()
        self.assertTrue(all(step['label'].strip() for step in turn['process']))
        return turn

    async def test_general_transformer_formula_reaches_saved_answer(self):
        answer = '变压器利用电磁感应传递电能。理想变压器的电压比等于匝数比。\nU₁/U₂ = N₁/N₂\n例如从高压降到低压：\n10 kV → 400 V'
        turn = await self.transformer_question(answer)
        self.assertEqual((turn['status'], turn['answer']), ('completed', answer))
        self.model.complete.assert_called_once()

    async def test_general_question_corrects_language_before_publishing(self):
        rejected = 'I should explain the principle of a transformer.'
        answer = '一次绕组通入交流电，在铁芯中形成交变磁通，二次绕组由此感应出电压。'
        turn = await self.transformer_question(rejected, answer)
        self.assertEqual(turn['answer'], answer)
        self.assertEqual(turn['answer_review']['repairs'], 1)
        self.assertNotIn(rejected, str(self.model.complete.call_args))
        self.assertEqual(self.model.complete.call_count, 2)

    async def test_twice_invalid_general_answer_stays_retryable(self):
        turn = await self.transformer_question('First English draft.', 'Second English draft.')
        self.assertEqual((turn['status'], turn['error_code'], turn['answer']), ('failed', 'general_presentation', ''))
        self.assertEqual(self.model.complete.call_count, 2)
        self.model.complete.side_effect = None
        self.model.complete.return_value = '变压器通过交变磁通在二次绕组感应出电压。'
        retry = stream_tests.StreamTests.payload(self, turn['question'],
            operation_id=turn['operation_id'], attempt_id='fixture_regenerate_1')
        await self.runtime.submit(self.actor, retry, self.request, self.authorize)
        await stream_tests.StreamTests.finish(self)
        turns = (await self.runtime.conversation(self.actor))['turns']
        self.assertEqual([(t['operation_id'], t['status'], t['answer']) for t in turns],
                         [(turn['operation_id'], 'completed', self.model.complete.return_value)])

    def test_notation_and_public_milestones(self):
        from openclaw_service.assistant.lighthouse_output import presentation_issue
        from openclaw_service.assistant.lighthouse_stream import public_turn
        for formula in (r'\[ \frac{U_1}{U_2} = \frac{N_1}{N_2} \]', 'E = 4.44 f N Φm', 'P = UI', '50 Hz'):
            with self.subTest(formula=formula):
                self.assertFalse(presentation_issue('计算示例\n' + formula))
        for text in ('I should explain the answer.', 'The transformer transfers energy.', 'P = UI means electric power.'):
            self.assertTrue(presentation_issue('变压器\n' + text))
        rows = public_turn({'process': ['正在准备回答', {'phase': 'model'}, {'label': '  '}, None]})['process']
        self.assertEqual([row['label'] for row in rows], ['正在准备回答', '正在生成回答'])

    def test_explicit_company_command_and_special_queries_keep_existing_routes(self):
        cases = (
            ('D楼本周有哪些未结束的维修', {}),
            ('查询公司资料：UPS巡检要求', {}),
            ('UPS巡检要求', {'commands': [{'kind': 'tool', 'id': 'company_documents'}]}),
            ('按照文件解释这个参数', {'file_ids': ['fixture']}),
            ('联网查一下UPS最新规格', {}),
            ('每天早上九点提醒我填表', {}),
            ('明天南通天气怎么样', {}),
        )
        for question, fields in cases:
            with self.subTest(question=question):
                self.assertFalse(LighthouseOpenClaw._simple_question(self.actor, {'question': question, **fields}, []))
        self.assertEqual(company_request({'question': '查询公司资料：UPS巡检要求'}), 'UPS巡检要求')
        self.assertEqual(company_request({'question': '/查询公司资料 UPS巡检要求'}), 'UPS巡检要求')
        self.assertIsNone(company_request({'question': '我们的UPS巡检要求是什么'}))

    async def test_company_lookup_requires_an_explicit_choice_for_each_question(self):
        self.actor['modules'] = ['assistant', 'knowledge']
        engine = LighthouseModel(self.portal, model_factory=no_model)
        self.portal.get_knowledge = Mock(side_effect=AssertionError('Unexpected company search'))
        emit = AsyncMock()
        evidence = {'answer': '已按原文核对。', 'sources': []}
        with patch('openclaw_service.assistant.lighthouse_query_intent.resolve_query_intent',
                   AsyncMock(return_value={'kind': 'knowledge'})) as classify, patch(
                   'openclaw_service.assistant.lighthouse_knowledge_answer.answer_company',
                   AsyncMock(return_value=evidence)) as search:
            question = '我们的UPS巡检要求是什么'
            result = await engine.answer(self.actor, {'question': question}, [], self.request, emit, self.authorize, {})
            self.assertIn('请选择「查询公司资料」', result['answer'])
            search.assert_not_awaited()
            self.assertFalse(classify.call_args.kwargs['include_document_context'])
            turn = {'question': 'UPS巡检要求', 'submitted_commands': [{'kind': 'tool', 'id': 'company_documents'}]}
            result = await engine.answer(self.actor, turn, [], self.request, emit, self.authorize, {})
            self.assertEqual(result['answer'], evidence['answer'])
            self.assertEqual(search.await_args.args[3], 'UPS巡检要求')
            self.assertEqual(classify.await_count, 1)
        self.portal.get_knowledge.assert_not_called()

    async def test_weather_skill_and_failure_do_not_call_model_or_business(self):
        weather = Mock(weather=AsyncMock(return_value={'ok': False, 'note': 'Source unavailable'}))
        engine = LighthouseModel(self.portal, model_factory=no_model, public_sources=weather)
        turn = {'question': '明天南通天气怎么样?', 'operation_id': 'weather-fast',
                '_profile': self.model.profile(), 'commands': [{'kind': 'skill', 'id': 'workbuddy-tencent-weather'}]}
        result = await engine.answer(self.actor, turn, [], self.request, AsyncMock(), self.authorize, {})
        weather.weather.assert_awaited_once_with('南通', turn['question'])
        self.assertIn('暂未取得', result['answer'])
        self.assertEqual(self.reads, [])

    async def test_location_free_weather_uses_site_without_model_or_business(self):
        source = Mock(weather=AsyncMock(return_value={'ok': False, 'note': '隔离天气源暂不可用'}))
        engine = LighthouseModel(self.portal, model_factory=no_model, public_sources=source)
        for question, history, city in (
            ('今天天气怎么样', [], '南通'),
            ('明天呢', [{'question': '今天天气怎么样', 'status': 'completed'}], '南通'),
            ('石家庄今天天气怎么样', [], '石家庄'),
            ('今天天气怎么样', [{'question': '上海明天天气怎么样', 'status': 'completed'}], '上海'),
        ):
            with self.subTest(question=question, city=city):
                source.weather.reset_mock()
                result = await engine.answer(self.actor, {'question': question, '_profile': self.model.profile()},
                    history, self.request, AsyncMock(), self.authorize, {})
                self.assertEqual(source.weather.call_args.args[0], city)
                self.assertIn(city, result['answer'])
                public._ensure_public_city(city, question, history[-1]['question'] if history else '')
        self.assertEqual(self.reads, [])
        with self.assertRaises(ValueError):
            public._ensure_public_city('南通', '石家庄今天天气怎么样')

    async def test_pasted_start_prepares_native_form_only_with_scope_protection(self):
        writes = []
        @self.app.post('/api/workbench-actions')
        async def send(body: WorkbenchActionRequest):
            writes.append(body)
            raise AssertionError('No write before confirmation')
        self.portal.catalog = PortalAPICatalog(self.app)
        engine = LighthouseModel(self.portal, model_factory=no_model)
        question = ('发送通告:\n【维保通告】状态:开始\n【名称】EA118-D楼维护\n'
                    '【时间】2026年10月5日9:30-20:50\n【位置】D楼\n'
                    '【内容】维护\n【原因】周期维护\n【影响】无\n【进度】人员就位')
        turn = {'question': question, 'operation_id': 'notice-fast-00001', '_profile': self.model.profile()}
        result = await engine.answer(self.actor, turn, [], self.request, AsyncMock(), self.authorize, {})
        self.assertEqual(result['plan']['status'], 'needs_input')
        fields = result['plan']['fields']
        self.assertTrue(any(field.get('native_notice') for field in fields))
        self.assertTrue(any(field['path'] == 'manual_binding_choice' for field in fields))
        self.assertFalse(any(field['path'] in {'building', 'location', 'notice_type', 'polling_runs'} for field in fields))
        self.assertEqual(writes, [])
        denied = await engine.answer(self.actor, {**turn, 'question': question.replace('D楼', 'E楼')}, [],
                                     self.request, AsyncMock(), self.authorize, {})
        self.assertNotIn('plan', denied)
        self.assertIn('权限', denied['answer'])

    async def test_builtin_module_guide_keeps_direct_pending_query(self):
        engine = LighthouseModel(self.portal, model_factory=no_model)
        with patch('lan_bitable_template_portal.lighthouse_pending.collect_repair_overview',
                   AsyncMock(return_value={'groups': [], 'scopes': ['D'], 'queried_at': 'fixture'})) as read:
            await engine.answer(self.actor, {'question': '当前有多少未完成维修单', '_profile': self.model.profile(),
                'commands': [{'kind': 'skill', 'id': 'lighthouse-repairs'}],
                '_command_context': [{'kind': 'guide', 'source': 'builtin', 'name': 'lighthouse-repairs'}]},
                [], self.request, AsyncMock(), self.authorize, {})
        read.assert_awaited_once()

    async def test_public_pool_is_reused_and_closed_without_disabling_tls(self):
        factory = Mock(return_value=httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200))))
        source = public.PublicSources()
        source._client_factory = factory
        async with source._client() as first:
            async with source._client() as second:
                self.assertIs(first, second)
        factory.assert_called_once()
        self.assertFalse(first.is_closed)
        await source.close()
        self.assertTrue(first.is_closed)
        with patch.dict(os.environ, {}, clear=True), patch.object(tls_policy, '_tls_contexts', {}), patch('ssl.create_default_context', return_value='verified-ca') as context:
            self.assertEqual(public._verified_tls_context(), 'verified-ca')
            self.assertEqual(public._verified_tls_context(), 'verified-ca')
        self.assertEqual(context.call_count, 1)
        self.assertEqual(set(context.call_args.kwargs), {'cadata'})

    def test_weather_request_and_reply_never_replace_missing_dates(self):
        self.assertIsNone(public.weather_request('D楼机房南通天气'))
        self.assertIsNone(public.weather_request('比较南通和上海明天天气'))
        self.assertIsNone(public.weather_request('南通今天和明天的天气'))
        today = dt.datetime.now(public.TZ).date()
        self.assertEqual(public.weather_request('明天南通天气'), ('南通', (today + dt.timedelta(days=1)).isoformat()))
        self.assertIn('覆盖范围', public.weather_reply({'ok': True, 'daily': []}, '南通', '2026-10-01'))

    def test_explicit_city_never_inherits_previous_city(self):
        previous = '南通今天天气怎么样'
        today = dt.datetime.now(public.TZ).date().isoformat()
        self.assertEqual(public.weather_request('石家庄今天天气怎么样', previous), ('石家庄', today))
        for question in ('保定今天天气怎么样', '哈尔滨明天有雨吗', 'Tokyo weather today?',
                         '巴黎明天气温多少', '今天哪里下雨'):
            with self.subTest(question=question):
                result = public.weather_request(question, previous)
                self.assertTrue(result is None or result[0] != '南通')
                with self.assertRaises(public.PublicQueryError):
                    public._ensure_public_city('南通', question, previous)
        for question in ('明天呢', '今天天气怎么样', '明天会不会下雨', '那明天温度多少度？', 'What about tomorrow?'):
            with self.subTest(question=question):
                self.assertEqual(public.weather_request(question, previous)[0], '南通')
                public._ensure_public_city('南通', question, previous)

    async def test_city_switch_and_followup_are_correct_in_web_and_feishu(self):
        today = dt.datetime.now(public.TZ).date()
        async def forecast(city, question, **kwargs):
            return {'ok': True, 'city': city, 'sourceURL': 'https://example.com/forecast',
                    'daily': [{'date': (today + dt.timedelta(days=offset)).isoformat(), 'min': 15, 'max': 23}
                              for offset in (0, 1)]}
        weather = Mock(weather=AsyncMock(side_effect=forecast))
        engine = LighthouseModel(self.portal, model_factory=no_model, public_sources=weather)
        for channel in ('', 'feishu:fixture-group'):
            actor = {**self.actor, 'channel': channel}
            question = '石家庄今天天气怎么样'
            history = [{'question': '南通今天天气怎么样', 'status': 'completed'}]
            result = await engine.answer(actor, {'question': question, 'operation_id': 'switched-weather',
                '_profile': self.model.profile()}, history, self.request, AsyncMock(), self.authorize, {})
            weather.weather.assert_awaited_with('石家庄', question)
            self.assertIn('石家庄', result['answer'])
            self.assertNotIn('南通', result['answer'])
            result = await engine.answer(actor, {'question': '明天呢', 'operation_id': 'switched-followup',
                '_profile': self.model.profile()}, [{'question': question, 'status': 'completed'}],
                self.request, AsyncMock(), self.authorize, {})
            weather.weather.assert_awaited_with('石家庄', '明天呢', previous_question=question)
            self.assertIn('石家庄', result['answer'])
            self.assertNotIn('南通', result['answer'])
        self.assertEqual(self.reads, [])

    def test_weather_parses_nationwide_places_and_keeps_county_names(self):
        day = dt.datetime.now(public.TZ).date().isoformat()
        for city in ('保定', '哈尔滨', '伊宁', '三亚', '嘉峪关', '会宁', '新会', '易县', '海门区', '呼和浩特', '和田',
                     '河北省保定市易县', '广西壮族自治区北海市', '北京市朝阳区'):
            with self.subTest(city=city):
                question = city + '今天天气怎么样'
                self.assertEqual(public.weather_request(question), (city, day))
                self.assertEqual(public.weather_request('今天天气怎么样', question), (city, day))
        self.assertEqual(public.weather_request('帮我查一下哈尔滨明天有雨吗')[0], '哈尔滨')
        self.assertEqual(public.weather_request('会宁县今天会不会下雨')[0], '会宁县')
        for question in ('今天全国天气怎么样', '保定和南通今天天气', '今天哪里下雨'):
            self.assertIsNone(public.weather_request(question, '南通今天天气'))

    async def test_nationwide_catalogue_is_cached_for_concurrent_city_queries(self):
        now = dt.datetime.now(public.TZ)
        locations = [('河北', '保定', '易县', '101090212'), ('黑龙江', '哈尔滨', '哈尔滨', '101050101'),
                     ('新疆', '伊犁', '伊宁', '101131001'), ('海南', '三亚', '三亚', '101310201'),
                     ('广东', '江门', '新会', '101281104'), ('甘肃', '白银', '会宁', '101161303'),
                     ('江苏', '南通', '海门', '101190508'), ('新疆', '伊犁', '伊宁县', '101131004')]
        catalog, names, calls = {}, {}, []
        for province, prefecture, district, code in locations:
            catalog.setdefault(province, {}).setdefault(prefecture, {})[district] = {'AREAID': code, 'NAMECN': district}
            names[code] = district
        async def handler(request):
            calls.append(str(request.url))
            if str(request.url) == public.CHINA_WEATHER_CATALOG_URL:
                await asyncio.sleep(.01)
                return httpx.Response(200, text='var city_data = ' + json.dumps(catalog, ensure_ascii=False) + ';')
            name = names.get(request.url.path.split('/')[-1].removesuffix('.shtml'))
            if name:
                return httpx.Response(200, text=f'<title>{name}天气</title><input id="fc_24h_internal_update_time" value="{now:%Y%m%d%H}">'
                                      f'<li class="sky"><h1>{now.day}日（今天）</h1><p class="wea">晴</p><p class="tem"><span>23</span><i>12℃</i></p></li>')
            return httpx.Response(404)
        source = public.PublicSources(client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(handler)))
        with patch.dict(os.environ, {public.CUSTOM_KEY_ENV: ''}):
            cities = [row[2] for row in locations] * 3
            results = await asyncio.gather(*(source.weather(city, city + '今天天气') for city in cities))
            for city, result in zip(cities, results):
                self.assertTrue(result['ok'], result)
                self.assertEqual(result['city'], city)
                self.assertEqual(result['capability']['provider'], 'china-weather')
            qualified = await source.weather('河北省保定市易县', '河北省保定市易县今天天气')
            self.assertTrue(qualified['ok'], qualified)
            self.assertIn('101090212', qualified['sourceURL'])
            for city, code in (('新疆伊宁市', '101131001'), ('新疆伊宁县', '101131004')):
                result = await source.weather(city, city + '今天天气')
                self.assertTrue(result['ok'], result)
                self.assertIn(code, result['sourceURL'])
            rainy = await source.weather('新会会', '新会会下雨吗')
            self.assertTrue(rainy['ok'], rainy)
            self.assertEqual(rainy['city'], '新会')
        self.assertEqual(calls.count(public.CHINA_WEATHER_CATALOG_URL), 1)
        await source.close()

    async def test_same_named_counties_require_province_before_weather_fetch(self):
        now = dt.datetime.now(public.TZ)
        catalog = {province: {prefecture: {'朝阳': {'AREAID': code, 'NAMECN': '朝阳'}}}
                   for province, prefecture, code in [('北京', '北京', '101010300'), ('辽宁', '朝阳', '101071201')]}
        calls = []
        def handler(request):
            calls.append(str(request.url))
            if str(request.url) == public.CHINA_WEATHER_CATALOG_URL:
                return httpx.Response(200, text='var city_data = ' + json.dumps(catalog, ensure_ascii=False))
            return httpx.Response(200, text=f'<title>朝阳天气</title><input id="fc_24h_internal_update_time" value="{now:%Y%m%d%H}">'
                                  f'<li class="sky"><h1>{now.day}日（今天）</h1><p class="wea">晴</p><p class="tem"><span>23</span><i>12℃</i></p></li>')
        source = public.PublicSources(client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(handler)))
        with patch.dict(os.environ, {public.CUSTOM_KEY_ENV: ''}):
            ambiguous = await source.weather('朝阳', '朝阳今天天气')
            self.assertFalse(ambiguous['ok'])
            self.assertTrue(ambiguous['ambiguous'])
            self.assertIn('请补充省市', ambiguous['note'])
            self.assertEqual(calls, [public.CHINA_WEATHER_CATALOG_URL])
            result = await source.weather('辽宁省朝阳市', '辽宁省朝阳市今天天气')
            self.assertTrue(result['ok'], result)
            self.assertIn('101071201', result['sourceURL'])
        await source.close()

    def test_selected_weather_understands_english_dates_and_rejects_conflicts(self):
        today = dt.datetime.now(public.TZ).date()
        for phrase, offset in (('tomorrow', 1), ('yesterday', -1), ('day after tomorrow', 2),
                               ('day before yesterday', -2), ('tonight', 0)):
            with self.subTest(phrase=phrase):
                self.assertEqual(public.weather_request('Nantong ' + phrase, selected=True),
                                 ('南通', (today + dt.timedelta(days=offset)).isoformat()))
        self.assertIsNone(public.weather_request('Nantong today and tomorrow', selected=True))
        self.assertIsNone(public.weather_request('南通后天和明天天气'))
        self.assertIsNone(public.weather_request('南通明天 ' + (today + dt.timedelta(days=2)).isoformat() + ' 天气'))

    def test_weather_never_defaults_unsupported_calendar_or_hour_to_today(self):
        for question in ('南通下周天气怎么样？', '南通星期五天气', '南通本月底天气', '南通三天后天气',
                '南通10月份天气', '南通7号天气', '南通今晚20点天气', '南通现在气温',
                'Nantong weather next Monday', 'Nantong weather this weekend', 'Nantong weather October 7',
                'Nantong weather next month', 'Nantong weather last night', 'Nantong weather in two days', '南通明年10月7日天气',
                'Nantong temperature right now', 'Nantong weather at 20:00'):
            with self.subTest(question=question):
                self.assertIsNone(public.weather_request(question, selected=True))

    def test_weather_parses_all_explicit_dates_and_month_day_without_losing_year(self):
        today = dt.datetime.now(public.TZ).date()
        self.assertEqual(public.weather_request('南通10月7日天气'), ('南通', f'{today.year}-10-07'))
        self.assertEqual(public.weather_request('南通2027年10月7日天气'), ('南通', '2027-10-07'))
        for question in ('南通2026-10-06和2026-10-07天气', '南通10月6日和10月7日天气',
                         '南通2026-02-30天气', '南通13月7日天气'):
            with self.subTest(question=question):
                self.assertIsNone(public.weather_request(question))

    async def test_english_weather_and_followup_use_real_fast_path_without_model(self):
        today = dt.datetime.now(public.TZ).date()
        tomorrow = (today + dt.timedelta(days=1)).isoformat()
        weather = Mock(weather=AsyncMock(return_value={'ok': True,
            'sourceURL': 'https://example.com/forecast', 'daily': [{'date': tomorrow, 'min': 12, 'max': 23}]}))
        engine = LighthouseModel(self.portal, model_factory=no_model, public_sources=weather)
        for question, history in (('Nantong weather tomorrow?', []),
                ('What about tomorrow?', [{'question': 'Nantong weather today?', 'status': 'completed'}])):
            with self.subTest(question=question):
                before = weather.weather.await_count
                result = await engine.answer(self.actor, {'question': question, 'operation_id': 'english-weather',
                    '_profile': self.model.profile()}, history, self.request, AsyncMock(), self.authorize, {})
                self.assertEqual(weather.weather.await_count - before, 1)
                self.assertIn(tomorrow, result['answer'])
                self.assertIn('12', result['answer'])
                self.assertTrue(result['sources'])
        self.assertEqual(self.reads, [])

    def test_weather_followup_does_not_take_over_translation_or_new_subject(self):
        self.assertIsNone(public.weather_request('明天英文怎么说', '南通今天天气怎么样？'))
        self.assertIsNone(public.weather_request('Translate weather into Chinese', 'Nantong weather today?'))
        self.assertIsNone(public.WEATHER_FOLLOWUP.search('What are my tasks tomorrow?'))
        self.assertIsNone(public.WEATHER_FOLLOWUP.search('明天英语怎么说'))

    async def test_china_weather_fallback_validates_date_temperature_and_city(self):
        today = dt.datetime.now(public.TZ)
        content = (f'<title>南通天气</title><input id="fc_24h_internal_update_time" value="{today:%Y%m%d%H}">'
                   f'<li class="sky"><h1>{today.day}日（今天）</h1><p class="wea">晴</p>'
                   '<p class="tem"><span>22</span>/<i>11℃</i></p><p class="win">东风3级</p></li>').encode()
        parsed = public._china_forecast(content, '南通', today.isoformat())
        self.assertEqual(parsed[0]['min'], 11)
        self.assertEqual(parsed[0]['date'], today.date().isoformat())
        self.assertIsNone(public._china_forecast(content.replace(b'22', b'999'), '南通', today.isoformat()))
        self.assertIsNone(public._china_forecast(content, '上海', today.isoformat()))
        self.assertIsNone(public._china_forecast(content, '南通', (today + dt.timedelta(days=2)).isoformat()))
        calls = []
        def handler(request):
            calls.append(request.url.host)
            return httpx.Response(200, content=content) if request.url.host == 'www.weather.com.cn' else httpx.Response(503)
        source = public.PublicSources(client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(handler)))
        with patch.dict('os.environ', {public.CUSTOM_KEY_ENV: ''}):
            result = await source.weather('南通', '南通今天天气怎么样')
        self.assertTrue(result['ok'])
        self.assertEqual(result['source'], '中国天气网')
        self.assertEqual(calls, ['www.weather.com.cn'])
        self.assertIsNone(result['current'])
        self.assertTrue(result['observation_unavailable'])

    def test_china_weather_keeps_today_night_forecast_without_inventing_maximum(self):
        today = dt.datetime.now(public.TZ).replace(hour=22)
        content = (f'<title>南通天气</title><input id="fc_24h_internal_update_time" value="{today:%Y%m%d%H}">'
                   f'<li class="sky"><h1>{today.day}日（今天）</h1><p class="wea">晴</p>'
                   '<p class="tem"><span></span><i>10℃</i></p><p class="win">西北风&lt;3级</p></li>').encode()
        parsed = public._china_forecast(content, '南通', today.isoformat())
        self.assertEqual(parsed, [{'date': today.date().isoformat(), 'max': None, 'min': 10,
                                  'weather_desc': '晴', 'wind': '西北风<3级', 'night_only': True}])
        reply = public.weather_reply({'ok': True, 'daily': parsed}, '南通', today.date().isoformat())
        self.assertIn('今夜最低 10', reply)
        self.assertIn('白天最高气温未提供', reply)
        self.assertNotIn('覆盖范围', reply)
        self.assertIsNone(public._china_forecast(content.replace(b'<i>10', b'<i>999'), '南通', today.isoformat()))
        self.assertIsNone(public._china_forecast(content.replace(b'<i>10', b'<span>10').replace(b'</i>', b'</span>'),
                                                '南通', today.isoformat()))

    def test_cached_china_forecast_after_midnight_preserves_future_dates_not_yesterday(self):
        published = dt.datetime(2026, 9, 30, 20, tzinfo=public.TZ)
        now = published + dt.timedelta(hours=5)
        content = ('<title>南通天气</title><input id="fc_24h_internal_update_time" value="2026093020">'
                   '<li class="sky"><h1>30日（今天）</h1><p class="wea">晴</p><p class="tem"><i>12℃</i></p></li>'
                   '<li class="sky"><h1>1日（明天）</h1><p class="wea">多云</p><p class="tem"><span>23</span><i>10℃</i></p></li>'
                   '<li class="sky"><h1>2日（后天）</h1><p class="wea">阴</p><p class="tem"><span>22</span><i>11℃</i></p></li>').encode()
        parsed = public._china_forecast(content, '南通', now.isoformat())
        self.assertEqual([row['date'] for row in parsed], ['2026-10-01', '2026-10-02'])
        self.assertEqual((parsed[0]['min'], parsed[0]['max']), (10, 23))
        self.assertIn('覆盖范围', public.weather_reply({'ok': True, 'daily': parsed}, '南通', '2026-09-30'))
        self.assertIsNone(public._china_forecast(content.replace('1日（明天）'.encode(), '3日（明天）'.encode()),
                                                '南通', now.isoformat()))
        self.assertIsNone(public._china_forecast(content, '南通', (now + dt.timedelta(days=2)).isoformat()))


if __name__ == '__main__':
    unittest.main()
