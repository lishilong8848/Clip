"""Calendar periods and deterministic comparisons shared by table and monthly readers."""
import re
from collections import defaultdict
from datetime import datetime
from decimal import Decimal

from .lighthouse_ai import AssistantError
from .lighthouse_analytics import _fmt, _safe_decimal
from .lighthouse_monthly import TZ

_MONTH = re.compile(r'20\d\d-(?:0[1-9]|1[0-2])')
_YEAR = r'(?:20\d{2}年|今年|去年|前年|本年|上年)'
_TOKEN = re.compile(
    rf'(?P<year>{_YEAR})?(?:(?P<num>\d{{1,2}})月|第?(?P<quarter>[一二三四1-4])季度|(?P<half>[上下])半年)'
    rf'|(?P<annual>{_YEAR})(?:全年|度)?|(?P<relative>上上月|上个月|上月|本月|这个月|当月|下月|本季度|上季度)')
_JOIN = re.compile(r'(?:起)?(?:到|至|~|～|[-—–]+)')
RECENT = re.compile(r'(?:最近|近|过去)(\d{1,3}|[一二两三四五六七八九十])个?月')
TIME = re.compile(r'同比|环比|去年同期|上年同期|逐月|每月|各月|按月|分月|按年|跨年|跨月|季度|半年|全年|今年|去年|20\d{2}年|\d+月|20\d\d[-/]\d{1,2}\b')
_DIGITS = dict(zip('一二三四五六七八九十', range(1,11)), 两=2)


def shift(month, delta):
    year, index = divmod(int(month[:4])*12 + int(month[5:]) - 1 + delta,12)
    return f'{year:04d}-{index+1:02d}'


def span(start, end):
    size = (int(end[:4])-int(start[:4]))*12 + int(end[5:])-int(start[5:])
    if size < 0:
        raise AssistantError('开始月份晚于结束月份，请核对起止年份。', 409)
    return [shift(start, i) for i in range(size+1)]


def _year(token, today):
    if token[0].isdigit():
        return int(token[:4])
    return today.year - {'去年':1,'上年':1,'前年':2}.get(token,0)


def periods(question, previous=None, *, today=None):
    today = today or datetime.now(TZ).date()
    previous = previous or {}
    anchor = today.strftime('%Y-%m')
    q = re.sub(r'\s+','',question)
    q = re.sub(r'[“《「"][^”》」"\n]+[”》」"]','',q)
    if re.search('不限月份|全部月份|不分月份|去掉月份|所有月份',q):
        return {}
    if re.search(r'\d月\d{1,2}[日号]|\d{4}[-/]\d{1,2}[-/]\d{1,2}(?!\d)',q):
        raise AssistantError('按月核对不支持指定到某日，请给出起止月份。',409)
    q = re.sub(r'(20\d\d[-/]\d{1,2})-(?=20\d\d[-/])',r'\1至',q)
    q = re.sub(r'(?<![A-Za-z0-9-])(20\d\d)[-/](\d{1,2})(?!\d)(?:月)?',r'\1年\2月',q)
    q = re.sub(r'(?<!\d)(\d{1,2})(?=(?:(?:到|至|~|～|-|、|和|与)(?:20\d\d年)?\d{1,2})+月)',r'\1月',q)
    q = re.sub(r'(20\d\d)(?=(?:到|至|~|～|-|和|与|、)20\d\d年)',r'\1年',q)
    requested = [k for k,word in [('yoy','同比|去年同期|上年同期'),('mom','环比')] if re.search(word,q)]
    q = re.sub('去年同期|上年同期','',q)
    if 'mom' in requested and re.search(r'\d+月|本月|当月',q):
        q = re.sub(r'(?:与|和|比|对比)上个?月','',q)
    recent = RECENT.search(q)
    if recent:
        q = RECENT.sub('',q)
    old = previous.get('months') or []
    year = int(old[-1][:4]) if old else today.year
    chosen, endpos, grain = [], 0, 'year'
    for token in _TOKEN.finditer(q):
        named = token['year'] or token['annual']
        relative = token['relative']
        if named:
            year = _year(named,today)
        size = 1
        if token['annual']:
            start, size = f'{year:04d}-01',12
        elif relative in ('本季度','上季度'):
            start = shift(anchor,-((today.month-1)%3) - (3 if relative=='上季度' else 0))
            size=3
        elif relative:
            start=shift(anchor,{'上上月':-2,'上个月':-1,'上月':-1,'下月':1}.get(relative,0))
        elif token['quarter']:
            n = _DIGITS.get(token['quarter']) or int(token['quarter'])
            start,size=f'{year:04d}-{3*n-2:02d}',3
        elif token['half']:
            start,size=f"{year:04d}-"+('01' if token['half']=='上' else '07'),6
        else:
            n=int(token['num'])
            if not 1<=n<=12:
                raise AssistantError('月份需在 1 至 12 之间。',409)
            start=f'{year:04d}-{n:02d}'
        if size!=12:
            grain='month'
        if chosen and _JOIN.fullmatch(q[endpos:token.start()]):
            if start < chosen[-1] and not named and not relative:
                start=shift(start,12)
                year+=1
            chosen.extend(span(chosen[-1],shift(start,size-1))[1:])
        else:
            chosen.extend(shift(start,i) for i in range(size))
        endpos=token.end()
    if recent:
        number=_DIGITS.get(recent[1]) or int(recent[1])
        end=chosen[-1] if chosen else anchor
        if not number or shift(end,1-number)<'2000-01':
            raise AssistantError('请核对近几个月的统计范围。',409)
        chosen=span(shift(end,1-number),end)
        grain='month'
    if not chosen:
        chosen=old or ([anchor] if requested or '月度' in q else [])
        grain=previous.get('grain','month')
    if not chosen:
        return {}
    comparisons=requested or ([] if re.search('不比|取消对比|只看数量|不要对比',q)
                              else previous.get('comparisons',[]))
    if re.search('逐月|每月|各月|按月|分月|月度趋势',q) or 'mom' in comparisons:
        grain='month'
    elif re.search('按年|逐年|分年|每年',q):
        grain='year'
    return {'months':sorted(set(chosen)),'grain':grain,'comparisons':comparisons}


def windows(spec):
    months=spec.get('months') if isinstance(spec,dict) else None
    if (not isinstance(months,list) or not months or not all(isinstance(m,str) and _MONTH.fullmatch(m) for m in months)
            or months!=sorted(set(months)) or spec.get('grain') not in ('month','year')
            or spec.get('comparisons') not in ([],['yoy'],['mom'],['yoy','mom'])
            or spec['grain']=='year' and 'mom' in spec['comparisons']):
        raise AssistantError('统计区间或比较方式无效。',400)
    grouped=defaultdict(list)
    for m in months:
        grouped[m[:4] if spec['grain']=='year' else m].append(m)
    return [(label,interval,[
        ('同比' if mode=='yoy' else '环比',[shift(m,-12 if mode=='yoy' else -1) for m in interval])
        for mode in spec['comparisons']]) for label,interval in grouped.items()]


def required_months(spec):
    result=set(spec['months'])
    for _,_,comparisons in windows(spec):
        for _,base in comparisons:
            result.update(base)
    return sorted(result)


def describe(months):
    if len(months)>1 and len(span(months[0],months[-1]))==len(months):
        return months[0]+' 至 '+months[-1]
    return '、'.join(months)


def change(current, base):
    if current is None or base is None:
        return '数据不足'
    if not base:
        return '基期为零，无法计算'
    return f'{(current-base)*100/base:+.2f}%'


def summarize(rows, spec, analysis, date, render, *, counts=None):
    """Read each visible row once. Comparison periods never contribute to current totals."""
    op=analysis.get('op')
    group,column=analysis.get('group'),analysis.get('column')
    if op not in ('count','sum','average','min','max') or (op!='count' and not column):
        raise AssistantError('请指定分期统计方式和数值字段。',409)
    periods_to_show=windows(spec)
    buckets=defaultdict(list)
    groups=set()
    for row in rows:
        fields=row['fields']
        key=render(date,fields.get(date))[:7]
        name=(render(group,fields.get(group)) or '未填写') if group else ''
        groups.add(name)
        buckets[name,key].append(_safe_decimal(render(column,fields.get(column))) if op!='count' else 1)
    if counts is not None:
        if op!='count' or group or rows:
            raise AssistantError('分组明细不可套用全表月度计数。',409)
        buckets={('',key):n for key,n in counts.items() if key and n}
    def result(name,interval):
        if counts is not None:
            total=sum(buckets.get((name,m),0) for m in interval)
            return Decimal(total) if total else None
        values=[x for m in interval for x in buckets.get((name,m),[])]
        if not values or None in values:
            return None
        if op=='count':
            return Decimal(len(values))
        if op=='average':
            return sum(values)/len(values)
        return {'sum':sum,'min':min,'max':max}[op](values)
    lines=[]
    unit=' 条' if op=='count' else ''
    if op!='count':
        lines.append(column+' · '+{'sum':'合计','min':'最小值','max':'最大值','average':'平均值'}[op])
    for name in sorted(groups or {''}):
        if name:
            lines.append(group+' · '+name)
        for label,interval,comparisons in periods_to_show:
            cur=result(name,interval)
            line=label+' '+(_fmt(cur)+unit if cur is not None else '无匹配记录或有效值')
            missing=any((name,m) not in buckets for m in interval)
            if missing and len(interval)>1 and cur is not None:
                line+='（部分月份未见记录）'
            for title,base in comparisons:
                old=result(name,base)
                complete=not missing and all((name,m) in buckets for m in base)
                delta=change(cur,old) if complete else '数据不足'
                line+=f' · {title}（{describe(base)} '+(_fmt(old)+unit if old is not None else '无有效值')+'）'+delta
            lines.append(line)
    return lines
