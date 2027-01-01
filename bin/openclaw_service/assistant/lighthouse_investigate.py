"""Bounded read-only multi-source questions shared by the two private assistant channels."""
import asyncio
import re

from .lighthouse_ai import AssistantError
from .lighthouse_dialog import BREAK, CONTINUE, PERIOD, FLOOR, domains, reporting_month
from .lighthouse_monthly import METRICS, monthly_reply
from .lighthouse_periods import TIME, periods, windows, required_months, describe, change

BATCH_SIZE = 4

_VERIFY = re.compile('本地|快照|交叉验证|多源|相互验证|再找|补查|核对.*钉钉|钉钉.*核对')
_MORE = re.compile('同比|环比|趋势|按年|按月|逐月|同期|这些表|其中|上面|那几|刚才|这些|这批|上次|继续|仅看|只看|改按|改成按|分别按|再按|换成|重新核对|剩下|还是这些|按楼|呢[？?]?$')
_LOCAL_GROUP = {
    'absent': '本地(?:快照)?(?:中|里)?(?:未找到|没有|缺少|缺失|不存在|没找到|未命中|没查到)|没在本地|本地缺的',
    'different': '状态不同|不一致|有差异|字段不同',
    'unknown': '待核实|无法判定',
    'same': '完全一致|状态一致',
}


async def _ordered_reads(items, read, *, width):
    """Keep the pipeline full without launching one coroutine per table."""
    # Lists are often clustered by business. Start from both ends on long lists,
    # so later groups can begin paginating without waiting for the front to drain.
    def schedule():
        for i in range(len(items)):
            index = i
            if len(items) >= 4*BATCH_SIZE:
                index = i//2 if i%2==0 else len(items)-1-i//2
            yield index,items[index]
    queue=schedule()
    results=[None]*len(items)
    async def worker():
        for index,item in queue:
            results[index]=await read(item)
    workers=[asyncio.create_task(worker()) for _ in range(min(len(items),width))]
    try:
        await asyncio.gather(*workers)
    finally:
        for task in workers:
            task.cancel()
        await asyncio.gather(*workers,return_exceptions=True)
    return results


def inquiry_state(q, previous):
    if previous and previous.get('kind') == 'table' and (_VERIFY.search(q) or TIME.search(q)) and (_MORE.search(q) or not domains(q)):
        return {'kind':'inquiry','action':'inquiry','steps':[previous], 'month':previous.get('period','')}
    if previous and previous.get('kind') == 'inquiry' and not BREAK.search(q) and (
            _MORE.search(q) or CONTINUE.search(q) or FLOOR.search(q) or TIME.search(q)):
        return {**previous, 'action':'inquiry'}
    labels = domains(q) | {s for s in ('轮巡','设备调整','重保') if s in q}
    temporal = bool(re.search(r'同比|环比|去年同期|逐月|按年|按月|季度|半年|全年|跨年|跨月|(?:最近|近|过去).{1,3}个月|20\d\d年(?!\d{1,2}月)|20\d\d[-/]\d',q)
                    or len(list(PERIOD.finditer(q)))>1 or re.search(r'\d{1,2}[-~～到至、]\d{1,2}月',q))
    if (temporal and (labels or '表' in q or '通告' in q or '月度任务' in q)
            or len(re.findall('[、，,；;]',q))>=4 and re.search('统计|汇总|核对|几条|多少|查询',q) and (labels or '表' in q)
            or _VERIFY.search(q) and (labels or re.search('多维表|数据表|统计表|业务|底表|台账',q))
            or len(re.findall(r'[“"《「][^”"》」]{1,120}[”"》」]',q)) >= 2 and re.search('分别统计|分别有|各有|各自|分开统计',q)
            or len(labels)>1 and re.search('分别.{0,10}(?:多少|统计|完成|几条|几项)|各有多少|一并统计|分别有|各自|跨业务',q)):
        if re.search('怎么设置|怎么配置|如何配置|什么是|如何使用|怎么使用|有哪些功能', q):
            return None
        return {'kind':'inquiry','action':'inquiry'}
    return None


def _focus(question, old):
    if re.search('恢复全部|不再筛选|所有记录|全部数据|全部记录',question):
        return ''
    if re.search('只看|仅看|其中|筛选|列出|哪些是|只统计|有没有|有多少|那几条|这些|分别有多少', question):
        for code, pattern in _LOCAL_GROUP.items():
            if re.search(pattern,question):
                return code
    return old or ''


def _sources(directory, question):
    from .lighthouse_project import _QUOTED, _mentioned
    if len(_QUOTED.findall(question))<2:
        return _mentioned(directory,question)
    # A prompt can mix quoted table names and unquoted business aliases.
    result=[]
    for index,part in enumerate(_QUOTED.split(question)):
        if not part:
            continue
        if index%2:
            from .lighthouse_project import _quoted_tables
            matches, ambiguous=_quoted_tables(directory,'“'+part+'”')
            if ambiguous:
                matches=[item for item in ambiguous if item.get('category') and item['category'] in question]
                if len(matches)==1:
                    ambiguous=[]
        else:
            matches, ambiguous=_mentioned(directory,part)
        if ambiguous:
            return [],ambiguous
        result.extend(r for r in matches if r not in result)
    return result, []


def _intent(question):
    # Words inside registered names (e.g. “定时删除刷新” or “跟进记录”) are not directives.
    from .lighthouse_project import _QUOTED
    return _QUOTED.sub('',question).replace('定时删除刷新','')


def _catalog_candidates(directory, question, old):
    from .lighthouse_project import candidates
    named, ambiguous = _sources(directory,question)
    if ambiguous:
        return [], ambiguous
    hits = list(named)
    # A fully enumerated batch and its period-only follow-ups need no fuzzy neighbours.
    if len(hits)>BATCH_SIZE and not re.search('再加|还有|以及其他|补查|关联|对应',question):
        return hits, []
    for item in directory:
        if item['table_id'] in old and item not in hits:
            hits.append(item)
    if len(old)>BATCH_SIZE and not named and not domains(question) and not re.search('补查|关联|对应|加上',question):
        return hits, []
    for term in [question, *re.split('[，。；、]|以及|还有|和|再查',question)]:
        for r in candidates(directory,term) if len(term)>=2 else ():
            if r not in hits:
                hits.append(r)
    return (hits or directory), []


def _metrics(q, state):
    if re.search(r'多维表\s*[“《"]|数据表|底表|统计表',q):
        return []
    chosen = [key for key in METRICS if key in domains(q)]
    if state.get('metrics') and not chosen and (_MORE.search(q) or FLOOR.search(q) or PERIOD.search(q)) and not domains(q):
        return state['metrics']
    if not (TIME.search(q) or re.search('月度|本月|上月|当月|计划|完成率|考核|签到|进度|上个月|[0-9]月',q)) and not state.get('metrics'):
        return []
    if re.search('维护通告|维保通告|维护通报|维保通报',q) and not re.search('维护计划|维保计划',q):
        chosen = [k for k in chosen if k!='maintenance']
    return chosen


async def _plan(assistant, actor, turn, choices, old, metrics):
    from .lighthouse_project import json_model
    question = turn['question']
    catalog = [{'序号':i, '表':row['name'], '分类':row['category'], '用途':row.get('aliases',''),
                '上轮来源':row['table_id'] in old} for i,row in enumerate(choices)]
    async def plan_page(page):
        if len(choices)>BATCH_SIZE and not re.search('关联|对应|匹配|跟进记录|补查|查证',_intent(question)):
            # One short plan per catalog page. Field choices are still validated against live schemas.
            plan=await json_model(assistant,actor,turn,
                '为跨表只读问题选择当前页的主表。只输出 {"sources":[目录整数序号],"question":"各表共同的子问题"}。'
                '沿用上轮的表时只选上轮来源，明确指定一组表时保留全部。保留筛选、分组和时间口径，不编造条件。',
                {'问题':question,'候选表':page,'另行办理的月度计划':[METRICS[k][0] for k in metrics]},
                timeout=12,tokens=500)
            selected=plan.get('sources')
            return {'tasks':[{'source':i,'question':plan.get('question')} for i in selected if type(i) is int]
                    if isinstance(selected,list) else []}
        return await json_model(assistant,actor,turn,
        '把跨业务请求按主表拆成独立只读查询，覆盖本批所有涉及的表。仅从本批目录选表，严格使用给定序号。只输出 JSON '
        '{"tasks":[{"source":整数序号,"target":关联目标序号或null,"question":"该表的子问题"}]}。'
        '每个请求的主业务一项，不混合分母。优先当前正式底表或通告统计表，避免副本、旧表、测试表。'
        '使用本地快照、钉钉是核对手段，不是另一张来源表。需要查关联时target指向指定的另一个表。'
        '追问沿用上次来源，明确只看某项时只选该项。保留筛选、统计、时间与分组条件，禁止编造。'
        '月度专项已由程序核对，不重复选择这些计划表。若只有专项或找不到对应的表，tasks返回空列表。',
        {'问题':question,'已单独核对的月度专项':[METRICS[k][0] for k in metrics],
         '候选表':page},timeout=15,tokens=1400)
    tasks=[]
    for start in range(0,len(catalog),32):
        page=catalog[start:start+32]
        try:
            result=await plan_page(page)
            actions=result.get('tasks')
            if isinstance(actions,list):
                tasks.extend(a for a in actions if isinstance(a,dict) and type(a.get('source')) is int
                             and start <= a['source'] < start+len(page))
        except (ValueError,TypeError,TimeoutError,OSError):
            # Explicit sources are still resolved locally below, including later pages.
            continue
    return {'tasks':tasks}


def _pick(q, choices, plan, old, metrics):
    matched, ambiguous = _sources(choices,q)
    if ambiguous:
        return []
    relation = bool(re.search('关联|对应|跟进记录|匹配|按.{1,6}(?:编号|单号|编码).*核|查证|(?:再核对|补查|再查).{1,16}表',_intent(q)))
    main = [r for r in matched if r.get('domain') not in metrics]
    if old and _MORE.search(q) and relation and len(old)==1:
        # "其中" is a subset of the previous source, never of the lookup table.
        parent = next((r for r in choices if r['table_id'] in old),None)
        children = [v for v in main if v['table_id'] not in old]
        if parent and len(children)<=1:
            return [(parent,q,children[0]['table_id'] if children else '')]
    if not main and old and (_MORE.search(q) or not domains(q) or FLOOR.search(q) or PERIOD.search(q)):
        main = [r for r in choices if r['table_id'] in old]
    selected = {}
    if relation and len(main)==2 and not re.search('分别|各有|各自',q):
        origin,peer=main
        return [(origin,q,peer['table_id'])]
    for action in plan.get('tasks') or []:
        if not isinstance(action,dict):
            continue
        index, target = action.get('source'), action.get('target')
        if type(index) is not int or not 0<=index<len(choices):
            continue
        t = choices[index]
        if t.get('domain') in metrics or (main and t not in main and not relation):
            continue
        if not any(tag in q for tag in ('旧','副本','测试','草稿','回收')) and re.search('副本|草稿|回收|底表旧', t['name']):
            continue
        if t not in matched and not main and t['table_id'] not in old:
            if not any(q[i:i+2] in t['name'] and q[i:i+2] not in ('数据','统计','记录','业务','本地','通告','多维','维表','底表')
                       for i in range(len(q)-1)):
                continue
        peer = choices[target] if relation and type(target) is int and 0<=target<len(choices) else None
        sub = action.get('question')
        selected[t['table_id']] = (t, sub[:220] if isinstance(sub,str) else q,
                                   peer['table_id'] if peer and peer != t else '')
    if not relation or len(main)>2 or not selected:
        for item in main:
            selected.setdefault(item['table_id'],(item,q,''))
    if main and (not relation or len(main)>2):
        return [selected[r['table_id']] for r in main]
    return list(selected.values())


async def _query(assistant,actor,turn,call,task,prior,month,refresh,window=None,verify=False,subjects=()):
    from .lighthouse_project import json_model
    item, sub, target = task
    q=turn['question']
    tid=item['table_id']
    meta=await call(dict(action='schema',table_id=tid))
    fields=meta['fields']
    if not fields:
        raise AssistantError('没有可读的统计字段。',409)
    focus=_focus(q,prior.get('focus'))
    # Snapshot verdicts are derived after matching. They are never Feishu status values.
    def source_only(value):
        value=re.sub('|'.join(_LOCAL_GROUP.values()),'',value)
        value=re.sub('与本地快照交叉核对|核对本地快照|对照本地快照|本地快照|核对钉钉|补查钉钉','',value)
        return value.strip('，。 ')
    # Do not ask the model to turn a derived partition or a floor into a source filter.
    def basic_count():
        value=PERIOD.sub('',source_only(q))
        value=re.sub('设备轮巡|检修通告|变更通告|维保通告|事件通告','',value)
        value=re.sub(r'^(?:那么|那|再看|改看|换成)', '', value)
        value=FLOOR.sub('',value)
        value=value.replace('分组统计','统计')
        if window:
            # Only omit field planning when the remaining text is pure calendar/count syntax.
            for name in subjects:
                value=value.replace(name,'')
            value=re.sub('各有多少条|按月统计|如何|怎么样|变化|分别|情况|以下|以上|每张|这几张|各张|跨年|一共|多维表|各表|计算|比较|查询|统计|汇总|每个|全部|总计|给出','',value)
            value=re.sub(r'(?<!\d)20\d\d年?|(?:最近|近|过去)(?:\d{1,3}|[一二三四五六七八九十两])个?月|'
                         r'\d{1,2}月?|第?[一二三四]季度|上半年|下半年|'
                         r'去年同期|上年同期|上月|去年|今年|本月|全年|每月|逐月|月度|逐年|按月|按年|年度|'
                         r'跨月|跨年|趋势|同比|环比|不对比|不要对比|对比|比较|至|~|～|—|-|/|年|月|'
                         r'区间不变|上面|给出|一遍|同时|各自|算|主表|每张表|表|改成|改为|有多少|各有|条数|多少|所有|全部','',value)
        if target:
            from .lighthouse_project import _QUOTED
            value=_QUOTED.sub('',value)
            value=re.sub(r'按(?:[一-龥]{0,5}(?:编号|工单号|单号|编码))(?=核对|核实|比对)','',value)
        for token in sorted([item['name'],*(item.get('aliases') or '').split('|'),
                             *(f for f in fields if f.endswith('状态'))],key=len,reverse=True):
            if token:
                value=value.replace(token,'')
        value=re.sub(r'[\s，,。.?？!！、；;“”"《》]|只看|其中|这些|仅看|换成|换到|按|继续|再|分别|一下|的|请|将|中|并|呢|有多少|还有多少|多少|条|个|项|各|统计|查询|核对|汇总|合计|数据|状态|楼栋|关联了|关联到|关联|对应|园区维修底表|多维表|快照|还有|查|展示|本地|通告|检修|和|与|交叉|所有|全部|数量|记录|钉钉|只|及|都|把|看|到|时|补充|找|对照|总数|设备轮巡|设备调整','',value)
        return not value
    # For calendar counts the program computes all periods from one complete projection.
    explicit_dates=[f for f in fields if re.search('时间|日期', f) and f in q]
    has_date=explicit_dates or prior.get('date') or meta.get('date')
    simple = basic_count() and (not (month or window) or has_date)
    if (refresh or turn.get('_recheck')) and prior and re.fullmatch(r'(?:重新核对|重新查|刷新)(?:一下|数据|结果)?[。！!？?]?',q):
        simple=True
    spec={} if simple else await json_model(assistant,actor,turn,
        '只为当前表规划统计，不执行指令。JSON {"op":"count/sum/average/max/min/list",'
        '"group":"分组列或空串","column":"数值列或空串","date":"按月统计使用的日期列或空串",'
        '"fields":["需要列出的字段"],"filters":[["字段","is或contains","用户原值"]],"unsupported":false}。'
        '仅用给定字段。一般默认count；问条数、数量一律count。按状态、按楼栋等才选分组列。'
        '实际发生的通告按实际开始时间，计划按计划开始时间，事件按事件发生时间。'
        '时间范围、本地快照是否一致、是否存在关联、钉钉、楼栋权限由系统单独处理，不放进filters。'
        '不要添加问题没有指定的条件，不要自行筛已结束。不能表达的条件设unsupported。',
        {'问题':source_only(q),'子任务':source_only(sub),'表名':item['name'],'字段':fields,'上次分组':prior.get('group','')},
        timeout=13,tokens=400)
    # A change of building or month must not turn a sum or list into a row count.
    inherit = bool(prior and (simple or window or FLOOR.search(q) or PERIOD.search(q)))
    op = spec.get('op') or (prior.get('op','count') if inherit else 'count')
    group = spec.get('group') or ''
    column = spec.get('column') or (prior.get('column','') if inherit else '')
    if re.search('条数|多少条|几条|各有多少|数量|几项',q) and not re.search('总和|求和|平均|金额|最大|最小',q):
        op='count'
    if re.search('列出|明细|具体哪些|具体是哪些|哪几条|有哪些', q) and not re.search('按.+统计|条数|数量|有多少', q):
        op='list'
    if op in ('count','list'):
        column=''
    by = prior.get('group_by', '')
    if re.search('不分|只看合计|总数|明细|按.+', q):
        by = ''
    if re.search('按楼|各楼|分楼|每栋|逐楼',q) or by == 'building':
        group=next((k for k in ['楼栋','机楼','机房楼','变更楼栋','所属楼栋','所属数据中心/楼栋-使用'] if k in fields),group)
        if not group:
            raise AssistantError('没有可确认的楼栋字段，请指定分组列。',409)
    elif re.search('按.{0,4}状态|各状态',q) or by == 'status':
        group=next((f for f in fields if len(f)>2 and f in q and f.endswith('状态')),
                   next((f for f in fields if f in ('轮巡状态','调整状态','检修状态','事件状态','维保状态','变更状态','上电状态','状态','排查状态','维护实施状态')),group))
        if not group:
            statuses = [k for k in fields if k.endswith('状态')]
            if len(statuses) != 1:
                raise AssistantError('没有可确认的状态字段，请指定分组列。',409)
            group = statuses[0]
    elif not group and not re.search('不分|总数|只看合计|明细',q):
        group=prior.get('group','')
    from .lighthouse_insights import preferred_group
    group = group or preferred_group(turn,fields,op)
    if spec.get('unsupported') or op not in ('count','list','average','sum','min','max') or (
            op not in ('count','list') and not column) or any(c and c not in fields for c in (group,column)):
        raise AssistantError('无法确认统计字段或筛选条件。',409)
    filters=spec.get('filters') or []
    if not isinstance(filters,list) or any(not isinstance(f,list) or len(f)!=3 or
            not all(isinstance(v,str) for v in f) or f[0] not in fields or f[1] not in ('is','contains','isNot','doesNotContain')
            or not f[2] or f[2] not in source_only(q) for f in filters):
        raise AssistantError('筛选条件缺少依据。',409)
    from .lighthouse_dialog import merge_query
    filters,refs=merge_query(prior,q,filters,actor.get('scopes',[]))
    if re.search('取消筛选|清除筛选|不分状态|全部状态|所有状态|不限状态',q):
        filters = [f for f in filters if not f[0].endswith('状态')]
        refs = []
    if any(f[0] not in fields for f in filters):
        raise AssistantError('上次使用的筛选字段已不可读，请重新选择。',409)
    opts={'focus':focus,'ding':'钉钉' in q,'target':target or prior.get('target','')}
    if month or window:
        opts['date']=max(explicit_dates,key=len) if explicit_dates else (prior.get('date') or meta.get('date') or spec.get('date') or '')
        if not opts['date']:
            reasonable=[f for f in fields if f.endswith(('日期','时间'))]
            if len(reasonable)==1:
                opts['date']=reasonable[0]
        if window:
            opts.update(periods=window,period_only=not verify)
            if op=='list':
                raise AssistantError('分期汇总需要选择条数或数值指标。',409)
        else:
            opts['month']=month
    if '快照' in q or '本地' in q:
        compare=[k for k in fields if k in q and re.search('状态$|时间$|进度$',k)]
        if compare:
            opts['compare']=compare[:4]
    if prior.get('compare') and 'compare' not in opts:
        opts['compare']=prior['compare']
    if turn.get('_recheck'):
        for key in ('focus','ding','target','compare','period_only'):
            if key in prior:
                opts[key]=prior[key]
    show=[k for k in spec.get('fields') or prior.get('fields') or [] if k in fields][:6] if op=='list' else []
    if op=='list' and not show:
        show = [k for k in fields if re.search('名称|标题|编号|状态|楼栋|时间|日期',k)][:6] or fields[:4]
    columns=list(dict.fromkeys(k for k in [group,column,*show] if k)) or ([opts['date']] if opts.get('date') else fields[:1])
    data=await call({'action':'rows','table_id':tid,'fields':columns,'filters':filters,'refresh':refresh,
                     **({'refs':refs} if refs and not refresh and not window and re.search('其中|这批|这些',q) else {}),
                     'analysis':{'op':op,'group':group,'column':column} if op!='list' else {},
                     **({'verify':opts} if verify or any(opts.values()) else {})})
    if data.get('unavailable'):
        return [item['name'],*data['notes']],None
    count=data.get('total',len(data['items']))
    lines=[item['name']+' · '+str(count)+' 条']
    if filters:
        operators={'is':'等于','isNot':'不等于','contains':'包含','doesNotContain':'不含'}
        lines.append('筛选　'+'、'.join(k+operators[p]+v for k,p,v in filters))
    if group:
        lines[0]+=' · 按'+group
    if data.get('analysis'):
        lines.extend(data['analysis'] if window else data['analysis'][:14])
        if not window and len(data['analysis'])>14:
            lines.append('已统计全部记录，仅展示前 14 行。')
    elif op=='list':
        lines.extend('　'.join(k+' '+(v or '未填') for k,v in zip(columns,vs))
                     for _,vs in data['items'][:8])
        if count>8:
            lines.append('仅列前 8 条。')
    lines.extend(data['notes'])
    if data.get('receipt'):
        lines.append('多维表读取于 '+data['receipt']['observed']+('（有效缓存）' if data['receipt'].get('cached') else ''))
    opts.pop('periods',None)
    from .lighthouse_insights import table_stat
    return lines,dict(_stat=table_stat(data,op,group,window),table_id=tid,group=group,op=op,column=column,fields=show,filters=filters,scopes=list(actor['scopes']),**opts)



async def _monthly_series(assistant, actor, turn, monthly, metrics, window):
    """All required months, including comparison bases, read once per request."""
    from decimal import Decimal
    from .lighthouse_monthly import monthly_focus
    by_floor = bool(re.search('按楼|各楼|每栋|分楼',turn['question']) or turn.get('_prefs',{}).get('group')=='楼栋')
    async def read(month):
        try:
            return await monthly(dict(month=month, metrics=metrics, by_building=by_floor))
        except (ValueError, KeyError, TypeError, TimeoutError, OSError):
            return {}
    data={}
    requested=required_months(window)
    for start in range(0,len(requested),2):
        chunk=requested[start:start+2]
        data.update(zip(chunk,await asyncio.gather(*(read(m) for m in chunk))))
    from .lighthouse_insights import monthly_stats
    turn.setdefault('_stats',[]).extend(monthly_stats(data,metrics,window))
    latest=window['months'][-1]
    focus=await monthly_focus(assistant,actor,turn,dict(month=latest,metrics=metrics),data[latest])
    lines=[]
    ordered=sorted(metrics,key=lambda k:not(focus and k==focus[0]))
    def aggregate(months, key, floor):
        done=total=unknown=0
        for month in months:
            row=data[month].get(key) or {}
            if 'total' not in row or row.get('error') or row.get('partial'):
                return None
            if floor:
                values=(row.get('by_building') or {}).get(floor)
                if values is None:
                    return None
                a,b,c=values
            else:
                a,b,c=row['done'],row['total'],row.get('unknown',0)
            done+=a
            total+=b
            unknown+=c
        if not total or unknown:
            return None
        return done,total,Decimal(done)*100/total
    for key in ordered:
        lines.append(METRICS[key][0]+' · 完成数 / 任务数')
        floors=sorted({f for month in data for f in (data[month].get(key) or {}).get('by_building',{})}) if by_floor else []
        for floor in ['',*floors]:
            for label,interval,comparisons in windows(window):
                current=aggregate(interval,key,floor)
                line=(floor+' ' if floor else '')+label+' '
                if current:
                    line+=f'{current[0]}/{current[1]}（{current[2]:.2f}%）'
                else:
                    record=data[interval[0]].get(key) if len(interval)==1 else None
                    if not floor and record and 'total' in record:
                        line+=f"已核实完成 {record['done']}/{record['total']}，待核实 {record.get('unknown',0)}，完成率未计算"
                    else:
                        line+='数据不足，完成率待核实'
                for title,base in comparisons:
                    old=aggregate(base,key,floor)
                    line+=' · '+title+'（'+describe(base)+'）'
                    if current and old:
                        line+=f'基期 {old[0]}/{old[1]}，完成数 {change(current[0],old[0])}，完成率 {current[2]-old[2]:+.2f} 个百分点'
                    else:
                        line+='数据不足'
                lines.append(line)
        for m in requested:
            row=data[m].get(key) or {}
            if m in window['months']:
                lines.extend(m+' '+note for note in row.get('alerts',[]))
            if row.get('unclosed') and m in window['months']:
                lines.append(f"{m} 有 {row['unclosed']} 条培训计划状态和完成时间为空，按签到和成绩核对。")
            if row.get('retained') or row.get('discrepancy') or row.get('partial') or row.get('unknown'):
                lines.append(m+' '+('沿用本地同步结果' if row.get('retained') else
                                   row.get('coverage') or '存在待核实数据或快照差异'))
            attendance=row.get('attendance')
            if attendance and m in window['months']:
                lines.append(f"{m} 签到 {attendance.get('signed',0)} 人次，有成绩 {attendance.get('scored',0)} 人次")
    return ['\n'.join(lines)]


async def investigate(assistant,actor,turn,call,state,monthly):
    from .lighthouse_project import _disambiguate, reply, audit
    q = turn['question']
    old = {step['table_id']:step for step in state.get('steps',[])}
    previous = state.get('periods') or ({'months':[state['month']]} if state.get('month') else {})
    try:
        # Start a fresh comparison when the user names a different set of monthly KPIs.
        if (not turn.get('_recheck') and state.get('steps') and set(domains(q)) & set(METRICS)
                and re.search('完成率|完成情况|完成进度',q) and not re.search('也按|同样|照旧|沿用',q)):
            previous={**previous,'comparisons':[]}
        interval = state['periods'] if turn.get('_recheck') and state.get('periods') else periods(q,previous)
        if interval:
            windows(interval)
    except AssistantError as exc:
        return reply(turn,[str(exc)],state,[])
    months=interval.get('months',[])
    window=interval if len(months)>1 or interval.get('comparisons') else None
    month=months[0] if months and not window else ''
    verify=bool(state.get('verify') or _VERIFY.search(_intent(q)) or re.search('关联|证据|钉钉|未找到|快照',_intent(q)))
    metrics = state.get('metrics',[]) if turn.get('_recheck') else _metrics(q,state)
    directory = await call({'action':'directory'})
    # Match the authorized directory on every turn. A new subject can inherit the
    # reporting period but cannot use another table's fields, status or record ids.
    named, ambiguous = _sources(directory, q)
    if ambiguous:
        return _disambiguate(turn, ambiguous)
    if old and not set(old).issubset({r['table_id'] for r in directory}):
        raise AssistantError('上次查询的表已不在当前授权目录。', 403)
    follow = bool(state.get('follow_read'))
    carried = {}
    if follow and not re.search('关联|对应|核对|对照|同时|一起|以及|加上|跨表', _intent(q)):
        # A bare subject like “备件采购呢” is a new lookup even if it has no
        # dedicated module. Never quietly reuse the old table when resolution fails.
        subject = re.fullmatch(r'(?:那|那么|再看|改看|换成)?(.{2,36}?)呢[?？。!！]*', q)
        if subject and not named and not re.search(
                r'楼|栋|站|月|年|季度|同期|同比|环比|明细|具体|多少|哪些|状态|其中|这些|未|完成|进行中|已|合计|总数|按|分组|排名|汇总|第.+条',
                subject[1]):
            aliases = [r for r in directory if subject[1] in (r.get('aliases') or '').split('|')]
            if len(aliases) > 1:
                return _disambiguate(turn, aliases)
            named = aliases
            if not named:
                old = {}
        if named and not any(r['table_id'] in old for r in named):
            if len(old) == 1:
                previous_step = next(iter(old.values()))
                last_group = previous_step.get('group') or ''
                if last_group.endswith('状态'):
                    carried['group_by'] = 'status'
                elif last_group.endswith(('楼栋','机楼')):
                    carried['group_by'] = 'building'
                if previous_step.get('op') in ('count','list'):
                    carried['op'] = previous_step['op']
            old = {}
            verify = False
        if named or old and not domains(q) and not turn.get('_recheck'):
            metrics = []
    choices, ambiguous = _catalog_candidates(directory,q,old)
    if ambiguous:
        return _disambiguate(turn,ambiguous)
    if re.search(r'上周|昨天|今天|最近\d+天',q):
        return reply(turn,['当前跨表汇总以月为单位，请指定起止月份。'],state,[])
    only_monthly = bool(metrics and not (domains(q)-set(METRICS)) and not re.search('设备调整|设备轮巡|重保|上电|下电|通告统计表', q))
    if follow and not old and not metrics and not named and choices == directory:
        # No structured match. Let the authorized local/API reader handle the question.
        return None
    exact = bool(follow and len(named) == 1 and named[0].get('domain') not in metrics
                 and not re.search('关联|对应|对照|交叉|核对|补查',_intent(q)))
    try:
        same_sources = len(old) == 1 and not named and not domains(q) and not verify
        plan = {} if turn.get('_recheck') or only_monthly or exact or same_sources else await _plan(assistant,actor,turn,choices,old,metrics)
        if not isinstance(plan.get('tasks'), list):
            plan={}
    except (ValueError,TypeError,TimeoutError,OSError):
        plan={}
    tasks = [] if only_monthly else ([(r,q,'') for r in named] if exact else _pick(q,choices,plan,old,metrics))
    if not verify and named and window and re.search('各有多少|分别有多少|各多少|各有几条',q):
        tasks=[(r,q,'') for r in named if r.get('domain') not in metrics]
    if turn.get('_recheck') and not old:
        tasks=[]
    if turn.get('_recheck') and old:
        authorized={item['table_id']:item for item in directory}
        if not old.keys()<=authorized.keys():
            raise AssistantError('原查询数据源已变化，请重新选择。',409)
        tasks=[(authorized[tid],q,'') for tid in old]
    subjects=sorted({s for item,_,_ in tasks for s in (item['name'],*(item.get('aliases') or '').split('|')) if s},key=len,reverse=True)
    refresh = turn.get('_force_refresh',bool(re.search('重新核对|重新查|刷新',_intent(q))))
    results, names, saved = [], [], []
    if len(tasks)>BATCH_SIZE:
        results.append(f'共 {len(tasks)} 张主表，分 {(len(tasks)+BATCH_SIZE-1)//BATCH_SIZE} 批核对。')
    scopes=actor.get('scopes') or []
    floors='、'.join('110站' if s=='110' else s+'楼' for s in scopes) if 0<len(scopes)<7 else ''
    if tasks and not window and (month or floors):
        heading = ('统计月份 '+month) if month else '统计范围'
        results.append(heading + (' · '+floors+'（仅计楼栋完全在所选范围内的记录）' if floors else ''))
    if window:
        floors=' · '+floors if floors else ''
        note='，比较基期不计入本期合计。' if window['comparisons'] else ''
        results.append('统计区间 '+describe(months)+floors+note)
    async def check(task):
        item=task[0]
        try:
            return await _query(assistant,actor,turn,call,task,old.get(item['table_id'],carried),month,refresh,window,verify,subjects)
        except AssistantError as exc:
            if exc.status == 403 and '缺少可核验的楼栋字段' in str(exc):
                return [item['name']+' · 缺少可核验的楼栋字段，无法确认记录归属，未统计。'],None
            if exc.status in (401,403):
                return [item['name']+' · 当前权限不足，未改用其他身份查询。'],None
            reason=str(exc) if exc.status==409 else '来源读取未完成。'
        except (ValueError,TypeError,KeyError,TimeoutError,OSError,IndexError):
            reason='未能核实查询条件或来源。'
        return [item['name']+' · '+reason+' 未按零条统计。'],None

    async def progress():
        query=dict(month=month or reporting_month(q),metrics=metrics,by_building=bool(re.search('按楼|各楼|每栋',q) or turn.get('_prefs',{}).get('group')=='楼栋'))
        try:
            if window:
                return await _monthly_series(assistant,actor,turn,monthly,metrics,window)
            info=await monthly(query)
            from .lighthouse_monthly import monthly_focus
            emphasis=await monthly_focus(assistant,actor,turn,query,info)
            part=monthly_reply(query,actor['scopes'],info,emphasis)
            turn.setdefault('_stats',[]).extend(part.get('_stats',[]))
            lines=[part['answer']]
            pending=info.get('maintenance') or {}
            refs=pending.get('pending_ids')
            if refs and re.search('通告|核实|实际完成|漏同步|未同步|钉钉|交叉|证据|佐证|查证',q):
                try:
                    extra=await audit(assistant,actor,turn,call,dict(month=query['month'],refs=refs))
                    lines.append(extra['answer'])
                except (AssistantError,ValueError,TimeoutError,OSError,KeyError):
                    lines.append('未完成维护的执行材料暂未核实，未推断已完成。')
            return lines
        except (AssistantError,ValueError,TypeError,TimeoutError,OSError,KeyError):
            return ['月度专项未完整读取，未按零项统计。']
    width=2
    if window and not verify:
        width=6 if len(tasks)>=4*BATCH_SIZE else BATCH_SIZE
    replies=await _ordered_reads(tasks,check,width=width)
    if metrics:
        results.extend(await progress())
        names.extend(METRICS[k][0]+'月度进度' for k in metrics)
    for task,(lines,step) in zip(tasks,replies):
        results.append('\n'.join(lines))
        if not step:
            saved.append(old.get(task[0]['table_id'],{'table_id':task[0]['table_id']}))
        if step:
            stat=step.pop('_stat',None)
            if stat:
                turn.setdefault('_stats',[]).append(stat)
            saved.append(step)
            names.append(task[0]['name'])
            if any('本地快照（' in s for s in lines):
                names.append('本地业务快照')
            if any('钉钉归档 ' in s for s in lines):
                names.append('钉钉归档')
    if not tasks and not metrics:
        if state.get('follow_read'):
            return None
        return reply(turn,['没有定位到可核实的来源，请补充业务名称或目录中的表名。'],state,[])
    if old:
        results.insert(0,'沿用前次条件核对，结果以本轮标注的读取时间为准。')
    current={'kind':'inquiry','steps':saved,'metrics':metrics,'month':month,
             'periods':interval,'verify':verify}
    return dict(reply(turn,['\n\n'.join(results)],current,names),_stats=turn.pop('_stats',[]))
