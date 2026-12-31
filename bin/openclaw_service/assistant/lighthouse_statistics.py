"""Render aggregates only from complete, current, scoped tool results."""
import re
from .lighthouse_ai import safe_text
from .lighthouse_queries import COUNT, query_statistics

_NUMBER_REQUEST = re.compile(r'统计(?!表)|合计|总计|求和|之和|平均|均值|多少|各有|占比|比例|完成率|合格率|通过率|最大值|最小值|去重|人数|人次|几人|总额|总量')
_GROUP_REQUEST = re.compile(r'各楼|每栋|逐楼|分楼|各专业|分组|按.{1,9}(?:统计|汇总|分|各)|分别有')
_LABELS = {'count':'记录数','distinct':'去重数','group_count':'分组计数','mean':'平均值',
           'sum':'合计','max':'最大值','min':'最小值','rate':'占比'}


def needs_statistics(question):
    return bool(COUNT.search(question) or _NUMBER_REQUEST.search(question))


def direct_table_count(question, source, data, query):
    """Finish explicit whole-table counts at the tool boundary, before another model round."""
    if (not data.get('complete') or query.get('filters') or query.get('cursor')
            or not data.get('name') or data['name'] not in question
            or not re.search('所有记录|全部记录|全部明细|全表', question)):
        return None
    rest=question.replace(data['name'],'').replace('不按月份筛选','')
    if re.search(r'对比|明细清单|名单|去重|完成率|比例|百分比|金额|平均|总和|去年|今年|月|周|今天|昨日|筛选|仅统计|未完成|已完成|只统计|[0-9]',rest):
        return None
    if not re.search('记录数|多少|几条|条数|数量|计数|总数',rest):
        return None
    by=[]
    if _GROUP_REQUEST.search(rest):
        requested=[k for k in query.get('fields',()) if '按'+k in rest or '各'+k in rest]
        if len(requested)!=1:
            return None
        by=['fields',requested[0]]
    metric=query_statistics(data,['items'],'count',group_by=by)
    if metric['complete']:
        return render_statistics([(source,['items'],'',by[-1] if by else '',[],metric)])


def list_paths(data):
    if not isinstance(data, dict) or data.get('metadata_only') or data.get('snapshot_only'):
        return []
    if isinstance(data.get('buildings'),list):
        return sorted({k for part in data['buildings'] if isinstance(part,dict)
                       for k in list_paths(part.get('data'))})
    return [key for key in ('items','rows','records','tasks','ongoing','participants','pending')
            if isinstance(data.get(key),list)]


def _value(metric):
    if 'groups' in metric:
        return '、'.join(f"{safe_text(str(r['value']),limit=70)} {r['count']}" for r in metric['groups']) or '无记录'
    if 'denominator' in metric:
        return (f"{metric['matched']}/{metric['denominator']}（{metric['value']}%）"
                if metric['denominator'] else '无可用分母')
    return str(metric['value']) if metric.get('value') is not None else '没有可计算的值'


def render_statistics(receipts, incomplete=False):
    lines=[]
    for source, path, field, group, accepted, metric in receipts:
        title = safe_text(source['title'], limit=100)
        name = ' · '.join(filter(None,[title,field,'按'+group if group else '',_LABELS[metric['operation']]]))
        if accepted:
            name += '（计入'+'、'.join(safe_text(x,limit=50) for x in accepted)+'）'
        lines.append(f"{name}　{_value(metric)} [{source['number']}]")
        if metric.get('breakdown'):
            lines.append('、'.join(f"{safe_text(str(v['group']),limit=70)} {_value(v)}"
                                for v in sorted(metric['breakdown'],key=lambda row:str(row['group']))))
    if incomplete:
        lines.append('另有数据未完整读取或字段缺失，未计入以上结果。')
    return '\n'.join(lines)


def statistics_report(question, receipts, queries, sources):
    """None => native scalar result/other question. Empty => require verified calculation."""
    if not needs_statistics(question):
        return None
    candidates = {k for k,s in sources.items() if s.get('available') and list_paths(queries.get(k))}
    if not candidates and not receipts:
        return None
    ready=[]
    expected = {op for op,pattern in (
        ('sum','求和|之和|总额|总金额'), ('mean','平均|均值'), ('rate','完成率|合格率|通过率|占比|比例'),
        ('min','最小值'), ('max','最大值'), ('distinct','去重人数|去重数量|去重计数'))
        if re.search(pattern,question)}
    for entry in receipts.values():
        src,path,field,group,accepted,metric = entry
        if not metric['complete'] or src['query_ref'] not in candidates:
            continue
        if _GROUP_REQUEST.search(question) and not group and 'groups' not in metric:
            continue
        if expected and metric['operation'] not in expected:
            continue
        ready.append(entry)
    if not ready or expected-{entry[-1]['operation'] for entry in ready}:
        return ''
    return render_statistics(ready,any(not v[-1]['complete'] for v in receipts.values()))
