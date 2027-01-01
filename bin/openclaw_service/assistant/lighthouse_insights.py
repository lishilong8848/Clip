"""Read-only comparisons from scoped aggregates. The model does not compute the figures."""
import hashlib
import re
from .lighthouse_ai import AssistantError

PREF = re.compile(r'^(?:请)?(记住|设置|查看|清除|忘记)(?:我的)?(?:统计|查询|汇报)?偏好[ ：:，]*(.*?)[。！]?$')
CHECK = re.compile(r'^(?:请)?(?:回答不准确|数据遗漏|重新核对|数据不对|算错了|重新查一下|数据有误)(?:[ ：:].*)?[。！]?$')
EXPLAIN = re.compile(r'^(?:请|帮我|那|再|继续)*(?:(?:为什么|怎么|分析|解释|看下|哪些楼栋|哪个楼|主要是|具体是|哪栋楼|原因|对比).{0,22}(?:下降|原因|拉低|贡献|影响|没完成|未完成|变化|导致|拖累|造成|哪栋楼)|为什么|查原因|追因|哪些楼栋|哪些没完成|(?:生成|给我|画|做|展示|按楼栋|看|来)(?:一张|一下|个|成)?(?:排名|排行|趋势图|对比图|图表|图))[呢了吗？?。！]*$')


def defaults(store, actor):
    key='query-preferences:'+hashlib.sha256(actor['id'].encode()).hexdigest()
    raw=store.get_document('lighthouse_ai',key) or {}
    prefs={}
    if raw.get('scopes') and set(raw['scopes'])<=set(actor['scopes']):
        prefs['scopes']=sorted(set(raw['scopes']))
    if raw.get('group') in ('专业','楼栋'):
        prefs['group']=raw['group']
    if raw.get('style') in ('图文','简报','明细'):
        prefs['style']=raw['style']
    return key,prefs


def preference(store,actor,q):
    from .lighthouse_scope import resolve_scopes
    cmd,detail=PREF.fullmatch(q).groups()
    key,prefs=defaults(store,actor)
    if cmd in ('清除','忘记'):
        store.put_document('lighthouse_ai',key,{})
        return '个人统计偏好已清除。'
    if cmd!='查看':
        if not re.search('楼|栋|110站|简报|精简|简洁|明细|图|按专业|全园区',detail):
            return '可以这样设置，例如“记住我的偏好 D楼，按专业，图文”。'
        if re.search(r'[A-Za-z][楼栋]|110站|全园区|全部楼',detail):
            prefs['scopes']=resolve_scopes(actor,detail)
        if re.search('按楼|分楼|各楼',detail):
            prefs['group']='楼栋'
        elif '按专业' in detail:
            prefs['group']='专业'
        for pattern,style in [('图','图文'),('简报|简洁|精简','简报'),('明细','明细')]:
            if re.search(pattern,detail):
                prefs['style']=style
                break
        if not prefs:
            return '请指定楼栋、分组方式或汇报形式。'
        store.put_document('lighthouse_ai',key,prefs)
    labels=['、'.join('110站' if x=='110' else x+'楼' for x in prefs.get('scopes',[])),
            '按'+prefs['group'] if prefs.get('group') else '',prefs.get('style')]
    return ('个人统计偏好 · '+'，'.join(filter(None,labels))+'。本次明确指定的条件优先。'
            if prefs else '暂未设置个人统计偏好。')


def preferred_group(turn,fields,op):
    if op!='count' or re.search('按|不分|合计|只看总|不需要分组',turn['question']):
        return ''
    group=turn.get('_prefs',{}).get('group')
    choices={'楼栋':['楼栋','机楼','变更楼栋','所属楼栋'],'专业':['专业','所属专业','维修专业']}
    return next((k for k in choices.get(group,[]) if k in fields),'')


def table_stat(data,op,group,window=None):
    return dict(name=data.get('name',''),op=op,total=data.get('total',len(data.get('items',[]))),group=group,window=window or {},
                points=data.get('points',{}),groups=data.get('groups',{}),
                stamp=(data.get('receipt') or {}).get('observed',''))


def monthly_stats(data,metrics,window=None):
    from .lighthouse_monthly import METRICS
    stats=[]
    for metric in metrics:
        if metric not in METRICS:
            continue
        months={}
        for m,raw in sorted(data.items()):
            row=raw.get(metric) or {}
            valid=not any(row.get(k) for k in ('partial','error','retained','unknown','discrepancy'))
            valid=bool(valid and row.get('total') and row.get('done') is not None)
            months[m]={'rate':round(100*row['done']/row['total'],2) if valid else None,
                       'total':row.get('total'),'done':row.get('done'),'unknown':row.get('unknown'),
                       'missing':row.get('unclosed',0),'floors':row.get('by_building') or {} if valid else {},
                       'examples':(row.get('unfinished') or [])[:3] if valid else []}
        stats.append(dict(name=METRICS[metric][0],op='completion',months=months,window=window or {},
                          points={m:v['rate'] for m,v in months.items()}))
    return stats


def explain(stats, requested=False):
    notes=[]
    for s in stats:
        months=s.get('months') or {}
        if not months:
            points=s.get('points') or {}
            if requested and len(points)>1 and s['op']=='count':
                a,b=sorted(points)[-2:]
                if points[a] is not None and points[b] is not None:
                    notes.append(f"{s['name']} {a} 至 {b} 从 {points[a]} 条变为 {points[b]} 条，"
                                 "仅凭数量不能推断业务原因。")
            continue
        m=max(months)
        last=months[m]
        if last['rate'] is None:
            if requested:
                notes.append(s['name']+'缺少完整数据，无法归因。')
            continue
        prev=sorted(months)[-2] if len(months)>1 else None
        if prev and s['window'].get('comparisons')==['yoy']:
            prev=str(int(m[:4])-1)+m[4:]
        old=months.get(prev,{})
        before=old.get('rate')
        if before is not None and before>last['rate']:
            delta=100*(old['done']/old['total']-last['done']/last['total'])
            note=f"{s['name']} {prev} 至 {m} 下降 {delta:.2f} 个百分点"
            def complete(row):
                values=list(row['floors'].values())
                return (all(not u for a,b,u in values) and sum(b for a,b,u in values)==row['total']
                        and sum(a for a,b,u in values)==row['done'])
            if complete(last) and complete(old):
                def gap(row,f):
                    a,b,_=row['floors'].get(f,(0,0,0))
                    return (b-a)*100/row['total']
                diffs=sorted(((gap(last,f)-gap(old,f),f) for f in set(last['floors'])|set(old['floors'])), reverse=True)
                note+='。按未完成数占全部任务的比重分解，增加最多的是'+'、'.join(
                    f'{f}（+{v:.2f} 个百分点）' for v,f in diffs[:3] if v>0)
            notes.append(note+'。实际原因还需核对执行记录。')
        elif requested and not prev:
            notes.append(s['name']+'仅查到一个月份，不能据此判断变化幅度。')
        elif requested and prev:
            notes.append(s['name']+('没有完整可比基期。' if before is None else f' {prev} 至 {m} 完成率没有下降。'))
        elif not requested:
            continue
        gaps=sorted(((b-a,f) for f,(a,b,u) in last['floors'].items() if b>a and not u),reverse=True)
        if gaps:
            notes.append(s['name']+'未完成分布 · '+'，'.join(f'{f} {n} 项' for n,f in gaps[:7]))
        if prev and last['examples']:
            notes.extend('待核对 · '+v for v in last['examples'])
    return notes


def chart_for(stats,scope,question):
    eligible=[s for s in stats if len(s.get('points',{}))>1 and
              sum(v is not None for v in s['points'].values())>=2]
    if eligible and not re.search('排名|排行',question):
        first=eligible[0]
        rows=[s for s in eligible if s['op']==first['op'] and s['points'].keys()==first['points'].keys()][:3]
        labels=sorted(first['points'])[-12:]
        rate=first['op']=='completion'
        window=first.get('window') or {}
        if rate and 1<len(labels)<=3 and len(eligible)>1 and not window.get('comparisons'):
            rows=[s for s in eligible if s['op']==first['op'] and s['points'].keys()==first['points'].keys()][:12]
            return dict(kind='rank',title='各项任务完成率',subtitle=scope,
                        labels=[s['name'] for s in rows],unit='%',
                        series=[dict(name=m,values=[s['points'][m] for s in rows]) for m in labels])
        if window.get('comparisons') and window.get('grain')=='month':
            from .lighthouse_periods import windows
            month,_,bases=windows(window)[-1]
            periods=[('本期',month)]+[(k+'基期',period[0]) for k,period in bases]
            return dict(kind='rank',title='完成率对比' if rate else '记录数对比',
                        subtitle=scope+' · '+month+(' · 仅展示末月' if len(window['months'])>1 else ''),
                        labels=[s['name'] for s in rows],unit='%' if rate else '条',
                        series=[dict(name=k+' '+m,values=[s['points'].get(m) for s in rows]) for k,m in periods])
        return dict(kind='trend',title='月度完成率' if rate else '月度记录数',subtitle=scope+' · 按实际月份列示，含比较基期',
                    labels=labels,series=[dict(name=s['name'],values=[s['points'][m] for m in labels]) for s in rows],
                    unit='%' if rate else '条')
    for s in stats:
        values=s.get('groups',{})
        rate=s['op']=='completion'
        if rate and re.search('楼|排名|排行|图',question):
            row=s['months'][max(s['months'])]
            values={k:round(100*a/b,2) for k,(a,b,u) in row['floors'].items() if b and not u}
        if len(values)>1:
            items=sorted(values.items(),key=lambda kv:(-kv[1],kv[0]))[:12]
            return dict(kind='rank',title=s['name']+(' · 分楼完成率' if rate else ' · 按'+s['group']+'统计'),
                        subtitle=scope+(' · '+max(s['months']) if rate else ' · 按记录数降序'),
                        labels=[k for k,v in items],series=[dict(name=s['name'],values=[v for k,v in items])],
                        unit='%' if rate else '条')


def enrich(files,actor,run,result):
    turn=run['_turn']
    q=turn['question']
    stats=result.get('_stats',[])
    if not stats or (result.get('answer_review') or {}).get('reason')=='presentation_rejected':
        return
    prefs=turn.get('_prefs',{})
    scope='、'.join('110站' if x=='110' else x+'楼' for x in run['scopes'])
    if turn.get('_default_scope'):
        result['answer']='默认统计范围 · '+scope+'\n'+result['answer']
    requested=bool(re.search('下降|追因|原因|为什么|拉低|贡献|哪些没完成',q))
    notes=explain(stats,requested)
    if notes:
        result['answer']+='\n'+'\n'.join(notes)
    if prefs.get('style')=='简报' and not re.search('明细|展开|详细|原因|为什么',q):
        result['answer']=re.sub(r'(?m)^· .+\n?', '', result['answer'])
    if (actor.get('_feishu_topic') or actor.get('_scheduled_task')
            or re.search('纯文字|不要图|不画图|只要文字',q)
            or prefs.get('style')=='简报' and not re.search('图|排名|排行',q)):
        return
    if not callable(getattr(files,'upload',None)):
        return
    chart=chart_for(stats,scope,q+('图' if prefs.get('style')=='图文' else ''))
    if not chart:
        if re.search('画图|生成趋势图|生成图表',q):
            result['answer']+='\n当前没有两组可核对的同口径数据，未绘图。'
        return
    try:
        from .lighthouse_chart import render_chart
        png=render_chart(chart)
        file=files.upload(actor,'统计图.png',png,extract=False,source_scopes=run['scopes'],
                          source_modules=actor.get('modules',[]))
        result.setdefault('output_files',[]).append(dict(file,inline_image=True))
        result.setdefault('file_ids',[]).append(file['id'])
        if len(stats)> (len(chart['labels']) if '对比' in chart['title'] or chart['title']=='各项任务完成率' else len(chart['series'])):
            result['answer']+='\n配图选取部分可比指标，全部查询结果见正文。'
    except (AssistantError,ImportError,OSError,ValueError,RuntimeError):
        result['answer']+='\n本次图表生成失败，已保留文字统计。'


def record_check(store,actor,run,result):
    import time
    from .lighthouse_dialog import review_command
    turn=run['_turn']
    parent=run.get('_check_parent')
    if not parent or not CHECK.fullmatch(turn['question']):
        return
    if (result.get('answer_review') or {}).get('reason')=='presentation_rejected':
        return
    note=review_command(store,actor,turn,parent) or ''
    def summary(reply):
        values={}
        for s in reply.get('_stats',()):
            if s.get('months'):
                for m,r in s['months'].items():
                    if r.get('rate') is not None:
                        values[s['name']+' '+m]=f"{r['done']}/{r['total']}"
            elif s.get('op')=='count' and s.get('total') is not None:
                values[s['name']]=str(s['total'])
                for key,v in (s.get('points') or {}).items():
                    values[s['name']+' '+key]=str(v)
                for key,v in (s.get('groups') or {}).items():
                    values[s['name']+' '+key]=str(v)
        return values
    old,new=summary(parent),summary(result)
    changes=[f'{k} 从 {v} 变为 {new[k]}' for k,v in old.items() if k in new and v!=new[k]]
    outcome=('本轮可核对的合计有变化 · '+'，'.join(changes[:6]) if changes else
             '两次可核对的合计一致，明细以本轮为准。' if new and old==new else
             '两次查询缺少完整可比合计，请核对下方来源。')
    key=hashlib.sha256((actor['id']+':'+turn['operation_id']).encode()).hexdigest()
    store.put_document('lighthouse_ai','query-recheck:'+key,{
        'target':parent['operation_id'],'operation_id':turn['operation_id'],'time':time.time(),
        'before':old,'after':new,'sources':[v['title'] for v in result.get('sources',[]) if v.get('title')]})
    result['answer']='已按原范围重新查询。'+outcome+'\n'+result['answer']+('\n'+note if note else '')
