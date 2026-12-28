"""Exact, read-only monthly progress questions shared by Feishu and web chat."""
import datetime as dt
import re
import unicodedata

TZ = dt.timezone(dt.timedelta(hours=8))
METRICS = {
    'drill': ('演练', '项班组任务', '/drill-management'),
    'maintenance': ('维护', '项计划', '/workbench-lite?work_type=maintenance'),
    'risk': ('风险排查', '条明细', '/risk-inspections'),
}
_LABELS = re.compile(r'应急演练|演练|维护保养|维保|维护|风险排查|专项排查|隐患排查')
_MONTH = re.compile(r'上个月|这个月|本月|当月|上月|月度|(?:(20\d\d)年)?(1[0-2]|0?[1-9])月')
_FILLER = re.compile(
    r'请问|请|麻烦|帮我|帮忙|把|将|给我|发给我|发我|看一下|查一下|看看|查询|查看|统计|汇总|展示|列出|一下|'
    r'本次|目前|当前|截至目前|截止目前|各项|各个|运维|业务|指标|任务|计划|工作|这些|等|的|以及|还有|和|与|'
    r'完成情况|完成率|完成进度|完成了多少|完成多少|完成得怎么样|完成怎么样|完成了吗|进展情况|进展|进度|情况|如何|多少|怎么样|'
    r'全部楼栋|所有楼栋|园区|[ABCDEH]楼|110站|[、,。()!?：:/.～~…吧吗下了]', re.I)


def monthly_request(turn, *, now=None):
    if any(turn.get(k) for k in ('file_ids', 'preview_file', 'submitted_commands', 'commands',
            '_command_context', '_research_mode', '_private_request', '_clarification_reply', '_read_only_phase')):
        return None
    question = turn.get('question', '')
    if not question or len(question) > 160:
        return None
    text = re.sub(r'\s+', '', unicodedata.normalize('NFKC', question))
    when = list(_MONTH.finditer(text))
    if not when or not re.search(r'指标|完成|进度|进展|情况', text):
        return None
    explicit = [m for m in when if m[0] != '月度']
    if len(explicit) > 1:
        return None
    labels = _LABELS.findall(text)
    # Full coverage prevents a group-send, edit, export or filtered question
    # from being silently replaced by a general summary.
    if (not labels and '指标' not in text) or _FILLER.sub('', _LABELS.sub('', _MONTH.sub('', text))):
        return None
    now = now or dt.datetime.now(TZ)
    stamp = explicit[0] if explicit else when[0]
    if stamp[0] in ('上月', '上个月'):
        now = now.replace(day=1) - dt.timedelta(days=1)
    if stamp[2]:
        m = int(stamp[2])
        now = now.replace(day=1, year=int(stamp[1] or now.year - (m > now.month)), month=m)
    selected = {'drill' if '演练' in label else 'risk' if '排查' in label else 'maintenance'
                for label in labels}
    return {'month': now.strftime('%Y-%m'), 'metrics': [k for k in METRICS if not selected or k in selected]}


def monthly_reply(query, scopes, data):
    month = query['month']
    label = f"{month[:4]}年{int(month[5:])}月"
    buildings = '、'.join('110站' if code == '110' else code+'楼' for code in scopes)
    lines = [f'{label}运维完成情况 · {buildings}']
    times = {}
    sources = []
    for key in query['metrics']:
        name, unit, url = METRICS[key]
        row = data.get(key, {})
        if row.get('error') or 'total' not in row:
            lines.append(f"{name}　{row.get('error') or '暂无可核实的数据'}")
            continue
        total, done, unknown = row['total'], row['done'], row['unknown']
        pending = total - done - unknown
        if not total:
            text = '暂无匹配记录'
        elif unknown == total:
            text = f'共 {total} {unit}，完成状态待核实'
        else:
            text = f'已完成 {done}/{total} {unit}'
            if not unknown and not row.get('partial'):
                text += f'（{done/total:.1%}）'
            text += f'，未完成 {pending}'
            if unknown:
                text += f'，待核实 {unknown}'
        if row.get('partial'):
            text += '，部分计划缺少班组分配'
        if row.get('retained'):
            text += '（上次同步结果）'
        lines.append(f'{name}　{text}')
        if row.get('as_of'):
            times.setdefault(row['as_of'], []).append(name)
        sources.append({'number':len(sources)+1, 'title':name+'月度进度', 'url':url,
                        'scopes':list(scopes), 'data':{'month':month, **row}})
    if times:
        lines.append('')
        for stamp, names in times.items():
            lines.append(('数据' if len(times) == 1 else '、'.join(names)) + '截至 ' + stamp)
    if set(scopes) - set('ABCDE') and set(scopes) & set('ABCDE') and {'risk','drill'}.intersection(query['metrics']):
        lines.append('智航演练与风险排查仅统计所选范围内的 A–E 楼。')
    return {'answer':'\n'.join(lines), 'sources':sources, 'model_name':'灯塔业务查询'}
