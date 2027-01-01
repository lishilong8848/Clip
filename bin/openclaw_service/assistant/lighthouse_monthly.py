"""Exact, read-only monthly progress questions shared by Feishu and web chat."""
import asyncio
import datetime as dt
import json
import re
import unicodedata

TZ = dt.timezone(dt.timedelta(hours=8))
METRICS = {
    'drill': ('演练', '项班组任务', '/drill-management'),
    'maintenance': ('维护', '项计划', '/workbench-lite?work_type=maintenance'),
    'risk': ('风险排查', '条明细', '/risk-inspections'),
    'training': ('培训', '项培训任务', '/daily-tasks'),
}
_LABELS = re.compile(r'应急演练|演练|维护保养|维保|维护|风险排查|专项排查|隐患排查|培训')
_MONTH = re.compile(r'上个月|这个月|本月|当月|上月|月度|(?:(20\d\d)年)?(1[0-2]|0?[1-9])月')
_FILLER = re.compile(
    r'看下|查下|确认一下|核对一下|是不是|有没有|是否|所有楼栋|所有|均已|都|已经|了没|做完|了|没|已|呢|的|呀|如下|包括|比如|各类|'
    r'请问|请|麻烦|帮我|帮忙|把|将|给我|发给我|发我|看一下|查一下|看看|查询|查看|统计|汇总|展示|列出|一下|'
    r'本次|目前|当前|截至目前|截止目前|各项|各个|运维|业务|指标|任务|计划|工作|这些|等|的|以及|还有|和|与|'
    r'完成情况|完成率|完成进度|完成了多少|完成多少|完成得怎么样|完成怎么样|完成了吗|进展情况|进展|进度|情况|如何|是多少|多少|怎么样|排名|排行|由高到低|从高到低|'
    r'完成|全部楼栋|全部|园区|[ABCDEH]楼|110站|[、,。()!?：:/.～~…吧吗下了]', re.I)


def metric_followup(question, previous, *, now=None):
    """Resolve a short completion question from a verified month, never from answer text."""
    if not previous or previous.get('status') != 'completed' or len(question) > 96:
        return None
    old = previous.get('_monthly_query') or {}
    if not old:
        # Coming back from an arbitrary registered table, reuse only a single
        # verified month. Never collapse a range, or reinterpret its filters.
        state = previous.get('_project_query') or {}
        interval = state.get('periods') or {}
        if (state.get('kind') != 'inquiry' or interval.get('comparisons')
                or len(interval.get('months', [])) > 1 or not _LABELS.search(question)):
            return None
        old = {'month': state.get('month'), 'metrics': []}
    if not re.fullmatch(r'20\d\d-(?:0[1-9]|1[0-2])', old.get('month') or ''):
        return None
    text = re.sub(r'\s+', '', unicodedata.normalize('NFKC', question)).rstrip('。?!')
    # Restrict ellipses to metric labels, month, building and progress words.
    # Leave source checks, actions, comparisons and specific records to their own handlers.
    text = re.sub(r'^(?:那么|那|还有|再看看|再看|换成|改看|只看|看看|再查|查一下|也看看|请问)[,]?', '', text)
    text = re.sub(r'(?:怎么样|如何|是多少|多少|咋样)?(?:呢|吗)?$', '', text)
    if re.search(r'完成(?:上月|本月|这个月|上个月|培训|应急演练|演练|维保|维护|风险排查)', text):
        return None
    text = text.replace('在岗员工培训', '培训').replace('在岗培训', '培训')
    labels = _LABELS.findall(text)
    if not labels and not (_MONTH.search(text) or re.search(r'按楼|分楼|各楼|每栋|完成率|完成情况|[ABCDEH][楼栋]|110站', text, re.I)):
        return None
    rest = _MONTH.sub('', _LABELS.sub('', text))
    rest = re.sub(r'按楼栋?|分楼栋?|各楼栋?|每栋楼?|全园区|所有楼栋|全部楼栋|[ABCDEH][楼栋]|110站', '', rest, flags=re.I)
    rest = re.sub(r'完成情况|完成进度|完成比例|完成率|完成了多少|完成|进展|进度|情况|分别|统计|任务|计划|的|[、,和与及]', '', rest)
    if rest:
        return None
    dates = [m for m in _MONTH.finditer(text) if m[0] != '月度']
    if len(dates) > 1:
        return None
    month = _month(dates[0], now) if dates else old['month']
    metrics = _metrics(labels) if labels else [k for k in old['metrics'] if k in METRICS]
    if not metrics:
        return None
    grouped = old.get('by_building') or re.search(r'按楼|分楼|各楼|每栋', text)
    return {'month': month, 'metrics': metrics, **({'by_building': True} if grouped else {})}


def monthly_request(turn, *, now=None):
    if any(turn.get(k) for k in ('file_ids', 'preview_file', 'submitted_commands', 'commands',
            '_command_context', '_research_mode', '_private_request', '_clarification_reply', '_read_only_phase')):
        return None
    question = turn.get('question', '')
    if not question or len(question) > 160:
        return None
    text = re.sub(r'\s+', '', unicodedata.normalize('NFKC', question))
    when = list(_MONTH.finditer(text))
    if re.search(r'(?:帮我|请|直接|替我|一键)(?:把|将)?.*?(?:标记|设置|提交|办结|完成(?:上月|本月|月度|维护|培训|演练|风险))',text):
        return None
    if not when or not re.search(r'指标|完成|做完|进度|进展|情况|签到|成绩|考核|达标|未结束', text):
        return None
    explicit = [m for m in when if m[0] != '月度']
    if len(explicit) > 1:
        return None
    labels = _LABELS.findall(text)
    by_building = bool(re.search('各楼|逐楼|分楼|按楼|每栋',text))
    if '培训' in labels:
        text = re.sub('在岗员工|在岗|考试成绩|签到|有成绩|成绩|考核|人次','',text)
    text = re.sub('按楼栋|按楼|各楼栋|各楼|分楼栋|分楼|逐楼|每栋楼?|分别|未完成|没完成|未结束|还剩|列一下|清单|明细|达标|有哪些|哪些|没做完','',text)
    # Full coverage prevents a group-send, edit, export or filtered question
    # from being silently replaced by a general summary.
    if (not labels and not re.search(r'指标|任务|计划',text)) or _FILLER.sub('', _LABELS.sub('', _MONTH.sub('', text))):
        return None
    if re.search(r'(?:所有|全部|各项)(?:月度|本月|当月)?(?:任务|指标|计划)', text):
        labels = []
    return {'month': _month(explicit[0] if explicit else when[0], now), 'metrics': _metrics(labels),
            **({'by_building': True} if by_building else {})}


def _month(stamp, now):
    now = now or dt.datetime.now(TZ)
    if stamp[0] in ('上月', '上个月'):
        now = now.replace(day=1) - dt.timedelta(days=1)
    if stamp[2]:
        m = int(stamp[2])
        now = now.replace(day=1, year=int(stamp[1] or now.year - (m > now.month)), month=m)
    return now.strftime('%Y-%m')


def _metrics(labels):
    selected = {'drill' if '演练' in label else 'risk' if '排查' in label else 'training' if label=='培训' else 'maintenance'
                for label in labels}
    return [k for k in METRICS if not selected or k in selected]


async def monthly_focus(assistant, actor, turn, query, data):
    """Choose an emphasis, never delegate arithmetic or completion decisions."""
    from .lighthouse_ai import CustomModel
    if not isinstance(assistant.model, CustomModel):
        return None
    # No names, source rows, course names, links or private identifiers sent to the model.
    facts = {}
    for key in query['metrics']:
        row=data.get(key) or {}
        facts[METRICS[key][0]] = {k:row.get(k) for k in (
            'total','done','unknown','retained','partial','unclosed','attendance','discrepancy') if k in row}
    prompt = ('只做灯塔业务问答的重点选择。数字已经由程序计算，不得改写或另算。'
              '根据用户问题和核对结果决定优先展开哪项及提醒。优先关注仍未完成的业务。'
              '只输出 JSON {"first":"演练或维护或风险排查或培训","focus":"未完成或资料核对或签到考核或进度"}。')
    try:
        profile=turn.get('_profile') or {}
        model=assistant.model_for(actor)
        answer=await asyncio.wait_for(asyncio.to_thread(model.complete,[
            {'role':'system','content':prompt},
            {'role':'user','content':json.dumps({'问题':turn['question'],'已核实统计':facts},ensure_ascii=False)}
        ], profile=profile, structured=True, max_tokens=256, timeout=6),timeout=7)
        item=json.loads(answer.strip().removeprefix('```json').removesuffix('```').strip())
        first=next(k for k in query['metrics'] if METRICS[k][0]==item['first'])
        if item['focus'] in ('未完成','资料核对','签到考核','进度'):
            return first,item['focus'],profile.get('model','')
    except Exception:
        # A slow or unavailable language model must not suppress verified data.
        return None


def monthly_reply(query, scopes, data, focus=None):
    month = query['month']
    label = f"{month[:4]}年{int(month[5:])}月"
    single = query['metrics'][0] if len(query['metrics']) == 1 else ''
    subject = METRICS[single][0] if single else '运维'
    covered = [c for c in scopes if c in 'ABCDE'] if single in ('drill', 'risk') else scopes
    buildings = '、'.join('110站' if code == '110' else code+'楼' for code in covered or scopes)
    lines = [f'{label}{subject}完成情况 · {buildings}']
    times = {}
    sources = []
    unfinished, unverified = [], []
    ordered = list(query['metrics'])
    if focus and focus[0] in ordered:
        ordered.remove(focus[0])
        ordered.insert(0,focus[0])
    extras,details=[],[]
    for key in ordered:
        name, unit, url = METRICS[key]
        row = data.get(key, {})
        if row.get('error') or not row.get('total') or row.get('unknown') or row.get('retained') or row.get('partial') or row.get('discrepancy'):
            unverified.append(name)
        if row.get('error') or 'total' not in row:
            lines.append(f"{name}　{row.get('error') or '暂无可核实的数据'}")
            continue
        total, done, unknown = row['total'], row['done'], row['unknown']
        pending = total - done - unknown
        if pending:
            unfinished.append(f'{name} {pending} 项')
        if not total:
            text = '暂无匹配记录'
        elif unknown == total:
            text = f'共 {total} {unit}，完成状态待核实'
        else:
            text = f'已完成 {done}/{total} {unit}'
            if not unknown and not row.get('partial') and not row.get('retained'):
                rate = f'{done/total:.2%}' if row.get('basis') and 0<done<total else f'{done/total:.1%}'
                text += f'（{rate}）'
            text += f'，未完成 {pending}'
            if unknown:
                text += f'，待核实 {unknown}'
        if row.get('partial'):
            text += '，' + (row.get('coverage') or '部分计划缺少班组分配')
        if row.get('retained'):
            text += '（上次同步结果）'
        if row.get('alerts'):
            extras.extend(row['alerts'])
        if row.get('discrepancy'):
            a,b=row['local_counts']
            extras.append(f'{name}多维表与本地快照（{a}/{b}）有差异，以上为多维表结果，需核对。')
        if row.get('attendance'):
            attendance=row['attendance']
            text += f"。应考 {attendance['expected']} 人次，签到 {attendance.get('signed',0)} 人次，有成绩 {attendance.get('scored',0)} 人次"
        if row.get('unclosed'):
            extras.append(f"培训按签到及成绩核对，{row['unclosed']} 条原计划的状态和完成时间仍为空。")
        if row.get('unfinished'):
            details.append(name+'未完成项目'+('（前12项）' if pending>12 else '')+'\n'+'\n'.join('· '+v for v in row['unfinished']))
        name = row.get('source') or name
        lines.append(f'{name}　{text}')
        if query.get('by_building') and row.get('by_building'):
            groups=row['by_building'].items()
            rankable=query.get('rank') and not (row.get('partial') or row.get('retained') or row.get('discrepancy'))
            if rankable:
                groups=sorted(groups,key=lambda pair:(
                    -pair[1][0]/pair[1][1] if pair[1][1] and not pair[1][2] else 1,pair[0]))
                lines.append('按完成率降序，待核实项不参与排名。')
            for group,(completed,num,uncertain) in groups:
                detail=f'{group} {completed}/{num}'+(f'（待核实 {uncertain}）' if uncertain else '')
                if num and not uncertain and not row.get('partial') and not row.get('retained'):
                    detail+=f' · {completed/num:.2%}'
                checks=row.get('by_building_attendance',{}).get(group.removesuffix('楼'))
                if checks:
                    detail+=f" · 应考 {checks['expected']}，签到 {checks.get('signed',0)}，有成绩 {checks.get('scored',0)} 人次"
                lines.append(detail)
        if key=='risk' and row.get('basis'):
            lines.append(row['basis'])
        if row.get('as_of'):
            times.setdefault(row['as_of'], []).append(name)
        sources.append({'number':len(sources)+1, 'title':name+'月度进度', 'url':row.get('url') or url,
                        'scopes':list(scopes), 'data':{'month':month, **{k:v for k,v in row.items() if k not in ('url','pending_ids','table_id')}}})
    if not single:
        if unfinished:
            lines.insert(1,'尚未全部完成，未完成的有'+'、'.join(unfinished)+'。')
        elif not unverified:
            lines.insert(1,'截至数据同步时，所查记录均已完成。')
        else:
            lines.insert(1,'暂时无法确认全部完成，以下项目仍需核实。')
    if unverified:
        lines.append('待核实范围　'+'、'.join(unverified))
    if focus and focus[1] in ('签到考核','资料核对'):
        lines.extend(extras+details)
    else:
        lines.extend(details+extras)
    if times:
        lines.append('')
        for stamp, names in times.items():
            lines.append(('数据' if len(times) == 1 else '、'.join(names)) + '截至 ' + stamp)
    if not single and set(scopes) - set('ABCDE') and set(scopes) & set('ABCDE') and {'risk','drill'}.intersection(query['metrics']):
        lines.append('智航演练与风险排查仅统计所选范围内的 A–E 楼。')
    from .lighthouse_insights import monthly_stats
    return {'answer':'\n'.join(lines), 'sources':sources,
            '_stats':monthly_stats({query['month']:data},query['metrics']),
            'model_name':'灯塔业务查询'+(' · '+focus[2] if focus and focus[2] else '')}
