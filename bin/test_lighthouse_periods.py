import datetime
import unittest
import asyncio
from unittest.mock import AsyncMock,patch
from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_periods import summarize, windows, required_months
from openclaw_service.assistant.lighthouse_investigate import investigate, inquiry_state, _ordered_reads
from openclaw_service.assistant.lighthouse_periods import periods, shift


class TestPeriods(unittest.TestCase):
    def test_shift(self):
        self.assertEqual(shift("2026-01", -1), "2025-12")

    def test_cross_year_range(self):
        r = periods("2025年11月至2026年2月", today=datetime.date(2026, 12, 31))
        self.assertIsInstance(r, dict)
        self.assertEqual(r["months"], ["2025-11", "2025-12", "2026-01", "2026-02"])
        self.assertEqual(r["comparisons"], [])

    def test_non_contiguous(self):
        r = periods("2026年1月和3月")
        self.assertEqual(r["months"], ["2026-01", "2026-03"])

    def test_followup_inherits_range(self):
        today = datetime.date(2026, 12, 31)
        prev = periods("2025年11月至2026年2月", today=today)
        r = periods("再看同比和环比", previous=prev, today=today)
        self.assertEqual(r["months"], ["2025-11", "2025-12", "2026-01", "2026-02"])
        self.assertIn("yoy", r["comparisons"])
        self.assertIn("mom", r["comparisons"])

    def test_recent_three_months_cross_year(self):
        r = periods("最近3个月", today=datetime.date(2026, 1, 20))
        self.assertEqual(r["months"], ["2025-11", "2025-12", "2026-01"])

    def test_last_year_full(self):
        r = periods("去年全年", today=datetime.date(2026, 12, 31))
        self.assertEqual(r["months"], [f"2025-{m:02d}" for m in range(1, 13)])


    def test_shorthand_dates_and_invalid_ranges(self):
        self.assertEqual(periods('2025-12-2026-02')['months'], ['2025-12','2026-01','2026-02'])
        self.assertEqual(periods('2026年1、3、7月')['months'], ['2026-01','2026-03','2026-07'])
        self.assertEqual(periods('2026年第四季度')['months'], ['2026-10','2026-11','2026-12'])
        self.assertEqual(periods('2025年12月到2月')['months'], ['2025-12','2026-01','2026-02'])
        self.assertEqual(periods('2026年12月和上月环比')['months'],['2026-12'])
        for q in ['2026年1月至2025年12月','2026年13月','2026年1月2日']:
            with self.assertRaises(AssistantError):
                periods(q)
        for raw in [None,{},dict(months=['2025-02','2025-01'],grain='month',comparisons=[])]:
            with self.assertRaises(AssistantError):
                windows(raw)

    def test_no_zero_or_missing_denominator_in_percentages(self):
        interval=periods('2026年1月同比和环比')
        self.assertEqual(required_months(interval),['2025-01','2025-12','2026-01'])
        records=[{'fields':{'日期':d+'-01','量':v}} for d,v in [('2025-12','0'),('2026-01','2.5')]]
        lines=summarize(records,interval,{'op':'sum','column':'量'},'日期',lambda k,v:v)
        self.assertIn('基期为零',str(lines))
        self.assertIn('数据不足',str(lines))
        self.assertNotIn('%',str(lines))

    def test_year_and_count_coverage(self):
        interval=periods('2025年至2026年按年同比')
        rows=[{'fields':{'日期':m+'-01'}} for m in interval['months']]
        rows+=rows[-6:]
        lines=summarize(rows,interval,{'op':'count'},'日期',lambda k,v:v)
        self.assertEqual(len(lines),2)
        self.assertIn('2025 12 条',lines[0])
        self.assertIn('2026 18 条',lines[1])
        self.assertIn('+50.00%',lines[1])


class TestBatch(unittest.IsolatedAsyncioTestCase):
    async def test_more_than_32_named_sources_and_partial_failure(self):
        directory=[dict(table_id='t'+str(i),name=f'测试表{i:02d}',category='测试') for i in range(41)]
        question='统计2025年12月至2026年1月'+ '、'.join('“'+v['name']+'”' for v in directory)+'各有多少条'
        reads=[]
        active=0
        async def call(req):
            nonlocal active
            if req['action']=='directory':
                return directory
            if req['action']=='schema':
                return {'fields':['日期'],'date':'日期'}
            active+=1
            self.assertLessEqual(active,6)
            reads.append(req['table_id'])
            await asyncio.sleep(0)
            active-=1
            if req['table_id']=='t5':
                raise AssistantError('timeout',503)
            return {'items':[], 'notes':[], 'total':2, 'analysis':['2025-12 1 条','2026-01 1 条']}
        model=AsyncMock(return_value={'tasks':[{'source':0},{'source':0},{'source':9999}]})
        with patch('openclaw_service.assistant.lighthouse_project.json_model',new=model):
            state=inquiry_state(question,None)
            result=await investigate(None,{'scopes':['A']},{'question':question},call,state,None)
            self.assertCountEqual(reads,[r['table_id'] for r in directory])
            self.assertEqual([s['table_id'] for s in result['_project_query']['steps']],
                             [r['table_id'] for r in directory])
            self.assertLess(reads.index('t40'),4)
            self.assertLess(result['answer'].index('测试表01 ·'),result['answer'].index('测试表40 ·'))
            self.assertIn('未按零条统计',result['answer'])
            self.assertIn('测试表40 · 2 条',result['answer'])
            self.assertEqual(len(result['_project_query']['steps']),41)
            self.assertGreaterEqual(model.await_count,2)
            reads.clear()
            follow='这些表继续看同比和环比'
            state=inquiry_state(follow,result['_project_query'])
            await investigate(None,{'scopes':['A']},{'question':follow},call,state,None)
            self.assertEqual(len(set(reads)),41)
            self.assertEqual(len(reads),41)

    async def test_calendar_does_not_mix_baseline_with_cursor_totals(self):
        from lan_bitable_template_portal.assistant_evidence import project_query
        from types import SimpleNamespace
        item=dict(table_id='test',name='样例表',category='演示')
        fake=SimpleNamespace(table=lambda _:item, read=lambda *a,**kw:dict(fields=['日期']))
        data=[dict(record_id=f'rec{i}',fields={'日期':d}) for i,d in enumerate([
            '2025-01-01','2025-12-01','2025-12-02','2026-01-01','2026-01-02','2026-01-03',''])]
        with patch('lan_bitable_template_portal.assistant_operations.indexed_rows',return_value=(data,{})) as read:
            result=project_query(fake,None,{'_shared_business_queries':True},dict(action='rows',table_id='test',
                fields=['日期'],analysis={'op':'count'},verify=dict(periods=periods('2026年1月同比和环比'),date='日期',period_only=True)))
        self.assertEqual(read.call_count,1)
        self.assertEqual(result['total'],3)
        self.assertIn('+200.00%',str(result['analysis']))
        self.assertIn('+50.00%',str(result['analysis']))
        self.assertIn('1 条日期无法归月',str(result['notes']))

    async def test_weighted_completion_rate_and_missing_month(self):
        from openclaw_service.assistant.lighthouse_investigate import _monthly_series
        data={'2026-01':{'done':1,'total':1},'2026-02':{'done':1,'total':9}}
        async def read(q):
            return {'drill':data[q['month']]}
        win=periods('2026年1月到2月按年')
        turn={'question':'2026年1月到2月按年统计演练完成率'}
        answer=await _monthly_series(type('Stub',(),{'model':None})(),{}, turn,read,['drill'],win)
        self.assertIn('2/10（20.00%）',str(answer))
        del data['2026-01']
        answer=await _monthly_series(type('Stub',(),{'model':None})(),{}, turn,read,['drill'],win)
        self.assertIn('数据不足',str(answer))

    def test_mixed_aliases_and_quoted_tables(self):
        from openclaw_service.assistant.lighthouse_investigate import _pick
        directory=[dict(table_id='tbl'+str(i),name=t,category='正式',aliases=a) for i,(t,a) in enumerate([
            ('第一张表',''),('第二张表',''),('第三张表','设备轮巡'),('第四张表','检修通告'),('第五张表','设备调整')])]
        tasks=_pick('“第一张表”、“第二张表”、设备轮巡、检修通告和设备调整，按年核对数量',
                    directory,{'tasks':[{'source':2}]},{},[])
        self.assertEqual([item for item,_,_ in tasks],directory)

    def test_years_incomplete_history(self):
        interval=periods('2026年全年同比')
        months=required_months(interval)
        self.assertEqual(len(months),24)
        records=[{'fields':{'日期':m+'-01'}} for m in months[8:]]
        msg=summarize(records,interval,{'op':'count'},'日期',lambda k,v:v)
        self.assertIn('数据不足',str(msg))
        self.assertNotIn('%',str(msg))

    async def test_previous_month_ignored_when_not_authorized(self):
        from openclaw_service.assistant.lighthouse_project import route
        actor={'_shared_business_queries':True}
        q='2025年11月到2026年3月，统计检修通告、设备轮巡、设备调整的数量'
        self.assertIsNone(route({'question':q},None,{}))
        self.assertIsNone(route({'question':q,'feishu_topic':'external'},None,actor))
        self.assertIsNone(route({'question':q+'并发群'},None,actor))

    def test_training_missing_method_does_not_suppress_verified_attendance(self):
        from lan_bitable_template_portal.assistant_monthly_tables import _reconcile_training
        from openclaw_service.assistant.lighthouse_monthly import TZ
        summary=[({'H'},dict(本月培训课程数量=1,应考=1,已完成考核人次=1,本月需签到人次=1,已签到人次=1))]
        scores=[({'H'},{'课程':'test','员工 （文本）':'甲','考试分数':95,'签到':True})]
        result=_reconcile_training([(('H','test'),{})],scores,summary,'应考',datetime.datetime.now(TZ))
        self.assertEqual(result['attendance']['signed'],1)
        self.assertEqual((result['done'],result['unknown']),(0,1))
        self.assertIn('缺少考核方式',result['coverage'])



class WindowTests(unittest.IsolatedAsyncioTestCase):
    async def test_window_order_and_fifth_starts(self):
        gate, fifth, started, live, peak = asyncio.Event(), asyncio.Event(), [], set(), [0]

        async def read(i):
            started.append(i)
            live.add(i)
            peak[0] = max(peak[0], len(live))
            if i == 4:
                fifth.set()
            try:
                if i == 0:
                    await gate.wait()
                await asyncio.sleep(0)
                return i * 10
            finally:
                live.discard(i)

        task = asyncio.create_task(_ordered_reads(range(6), read, width=4))
        await asyncio.wait_for(fifth.wait(), 2)
        self.assertFalse(gate.is_set())
        self.assertTrue(0 in started and 4 in started)
        gate.set()
        self.assertEqual(await asyncio.wait_for(task, 2), [0, 10, 20, 30, 40, 50])
        self.assertLessEqual(peak[0], 4)
        self.assertEqual(live, set())

    async def test_failure_cleans_children(self):
        live = set()

        async def read(i):
            live.add(i)
            try:
                if i == 0:
                    raise ValueError("boom")
                await asyncio.Event().wait()
            finally:
                live.discard(i)

        task = asyncio.create_task(_ordered_reads(range(6), read, width=4))
        with self.assertRaises(ValueError):
            await asyncio.wait_for(task, 2)
        self.assertEqual(live, set())



class CalendarCacheTests(unittest.TestCase):
    def setUp(self):
        import threading
        from types import SimpleNamespace
        self.revision = 1
        self.cache=SimpleNamespace(projection_lock=threading.RLock(),month_counts={},
                                  service=SimpleNamespace(state_cache_version=lambda:self.revision))
        self.actor=dict(id='first',modules=['links'],scopes=['A'])
        self.rows=[dict(fields={'日期':'2025-12-01'}),dict(fields={'日期':'2026-01-02'}),
                   dict(fields={'日期':'2026-01-09'}),dict(fields={'日期':''})]
        self.calls=0

    def invoke(self, *, filters=(), refresh=False, view='view1', stamp=1, fail=False):
        from lan_bitable_template_portal.assistant_operations import period_counts
        from lan_bitable_template_portal.assistant_monthly_tables import TZ
        def read(*args):
            self.calls+=1
            if fail:
                raise AssistantError('incomplete',409)
            when=datetime.datetime.now(TZ).strftime('%Y-%m-%d %H:%M:%S')
            return self.rows,dict(observed=when,cached=False)
        return period_counts(self.cache,self.actor,dict(url=view,table_id='test'),
                             '日期',filters,refresh,stamp,read)

    def test_reuse_only_for_same_view_scope_owner_schema_revision_and_filters(self):
        counts,info=self.invoke()
        self.assertFalse(info['cached'])
        self.assertEqual(counts,{'2025-12':1,'2026-01':2,'':1})
        self.assertTrue(self.invoke()[1]['cached'])
        self.assertEqual(self.calls,1)
        self.assertFalse(self.invoke(filters=[['楼栋','is','A楼']])[1]['cached'])
        self.assertFalse(self.invoke(stamp=2)[1]['cached'])
        self.assertFalse(self.invoke(view='view2')[1]['cached'])
        self.actor['scopes']=['D']
        self.assertFalse(self.invoke()[1]['cached'])
        self.actor['id']='second'
        self.assertFalse(self.invoke()[1]['cached'])
        self.actor['modules']=[]
        self.assertFalse(self.invoke()[1]['cached'])
        self.revision+=1
        self.assertFalse(self.invoke()[1]['cached'])
        self.assertEqual(self.calls,8)

    def test_expiration_refresh_failure_and_retry(self):
        self.invoke()
        key=next(iter(self.cache.month_counts))
        version,stamp,counts,receipt=self.cache.month_counts[key]
        self.cache.month_counts[key]=(version,stamp-121,counts,receipt)
        self.assertFalse(self.invoke()[1]['cached'])
        with self.assertRaises(AssistantError):
            self.invoke(refresh=True,fail=True)
        self.rows.pop()
        values,meta=self.invoke()
        self.assertFalse(meta['cached'])
        self.assertEqual(values[''],0)
        self.assertEqual(self.calls,4)


class WideCalendarTests(unittest.IsolatedAsyncioTestCase):
    async def test_24_tables_one_plan_per_turn_and_manual_refresh(self):
        directory=[dict(table_id=f'tbl{i}',name=name,category='普通') for i,name in enumerate(
            ['智航演练数据-定时删除刷新','维修项目跟进记录底表']+[f'业务表{i}' for i in range(22)])]
        reads=[]
        async def call(request):
            if request['action']=='directory':
                return directory
            if request['action']=='schema':
                return {'fields':['日期','楼栋'],'date':'日期'}
            reads.append(request)
            return dict(items=[],total=2,analysis=['核验'],notes=[])
        questions=['统计以下多维表2025年12月至2026年1月每月的记录条数。'+'、'.join('“'+r['name']+'”' for r in directory),
                   '以上各表只看2026年1月，分别计算同比和环比。','重新核对']
        state={}
        model=AsyncMock(return_value={'sources':list(range(24))})
        with patch('openclaw_service.assistant.lighthouse_project.json_model',new=model):
            for i,q in enumerate(questions):
                reads.clear()
                result=await investigate(None,{'scopes':['A']},{'question':q},call,state,None)
                state=result['_project_query']
                self.assertEqual(model.await_count,i+1)
                self.assertEqual(len(reads),24)
                self.assertEqual({r['refresh'] for r in reads},{i==2})
                self.assertTrue(all(r['analysis']['op']=='count' and not r['analysis']['group'] for r in reads))
                if i:
                    self.assertEqual(state['periods']['comparisons'],['yoy','mom'])

    def test_date_priority(self):
        from types import SimpleNamespace
        from lan_bitable_template_portal.assistant_evidence import project_query
        from lan_bitable_template_portal.assistant_operations import BUSINESS
        def select(tid, fields):
            fake=SimpleNamespace(table=lambda t:dict(name='表',table_id=t,category='业务'),
                                 read=lambda *a,**kw:dict(fields=fields))
            return project_query(fake,None,{'_shared_business_queries':True},dict(action='schema',table_id=tid))
        self.assertEqual(select(BUSINESS['inspection'][0],['创建时间','提交时间'])['date'],'提交时间')
        self.assertEqual(select('tblNew',['产生时间','确认时间','恢复时间'])['date'],'产生时间')
        self.assertNotIn('date',select('tblNew',['统计日期','执行日期']))
