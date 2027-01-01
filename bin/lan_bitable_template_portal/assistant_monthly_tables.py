"""Read and reconcile registered monthly tables without exposing personal records."""
import datetime as dt
import re
import unicodedata
from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation

from openclaw_service.assistant.lighthouse_people_stats import building_codes
from .assistant_monthly import _counts, _state
from .identity_utils import maintenance_plan_period
from .zhihang_data_sources import _date
from .zhihang_data_sync import TZ


def text(value):
    if isinstance(value, dict):
        return text(value.get('value', value.get('text', value.get('name'))))
    if isinstance(value, list):
        return ','.join(text(v) for v in value)
    return str(value if value is not None else '').strip()


def _number(value):
    try:
        n = Decimal(text(value))
        return n if n.is_finite() else None
    except InvalidOperation:
        return None


def _period(value):
    stamp = _date(text(value))
    return stamp.strftime('%Y-%m') if stamp else ''


def _name(value):
    return re.sub(r'\s+', '', unicodedata.normalize('NFKC', text(value)))


_SOURCE_IDS = {
    '配置年度维护计划': 'tblzk7WrXxNWQy6V', '园区变更底表': 'tblBvg6wCYSX3hcg',
    '通告变更统计表': 'tblYodlEKeWzqogu', '通告维保统计表': 'tblk7QuEsiE4p3nZ',
    '引用维护通报表': 'tbl1nb4VWXXjcJrJ', '变更关单需提交附件': 'tblZZHIJCY3f551K',
    '智航风险排查数据': 'tblNddknaoXp2ASG', '智航演练数据定时删除刷新': 'tbleCzxRd2yF7lT7',
    '在岗员工培训情况统计表': 'tblACdnEXt1FVcPV', '在岗员工成绩表': 'tblvFrkTTUvyRaYT',
    '在岗员工培训考核计划': 'tbla7aC5nOPj883v',
}


def _table(catalog, *names):
    # Match only within the current authorized directory. A renamed table retains its ID.
    ids = {_SOURCE_IDS[name] for name in names if name in _SOURCE_IDS}
    by_id = [row for row in catalog if row.get('table_id') in ids]
    if len(by_id) == 1:
        return by_id[0]
    entries = [row for row in catalog if re.sub('[^一-龥A-Za-z]', '', row['name']) in names]
    if len(entries) != 1:
        raise ValueError('未找到唯一的已登记来源')
    return entries[0]


def _read(tables, actor, item, fields, scope_field, filters=None):
    filters = filters or {}
    result = tables.read(actor, {
        'table_id':item['table_id'], 'complete':True,
        'fields':list(dict.fromkeys([*filters, scope_field, *fields])),
        'filters':[{'field_name':k, 'operator':'is', 'value':[v]} for k,v in filters.items()],
    }, scope_names={scope_field})
    if not result.get('complete'):
        raise ValueError('来源未完整读取')
    seen = {}
    rows = []
    for document in result['items']:
        rid, row = document['record_id'], document['fields']
        if not rid or rid in seen and seen[rid] != row:
            raise ValueError('原记录标识缺失或冲突')
        if rid in seen:
            continue
        seen[rid] = row
        if any(text(row.get(k)) != expected for k,expected in filters.items()):
            raise ValueError('源表筛选条件未生效')
        places = set(building_codes(text(row.get(scope_field))))
        if not places:
            raise ValueError('楼栋归属不明确')
        if places <= set(actor['scopes']):
            rows.append((places,{**row, '_row_id':rid}))
    return rows, dt.datetime.fromtimestamp(result['observed_at'],TZ)


def _result(states, stamp, source, details=(), **extra):
    if not states:
        return None
    groups = defaultdict(list)
    for codes,state in states:
        groups['、'.join('110站' if c=='110' else c+'楼' for c in sorted(codes) if c) or '跨楼'].append(state)
    if not extra.get('partial'):
        extra.pop('coverage',None)
    return {**_counts([state for _,state in states],stamp), 'source':source,
            'by_building':{scope:[values.count(True),len(values),values.count(None)]
                           for scope,values in sorted(groups.items())},
            'unfinished':list(details)[:12], **extra}


def _maintenance_plans(tables, actor, month, catalog):
    item = _table(catalog,'配置年度维护计划','年度维护计划','数据源表园区维护底表')
    rows, stamp = _read(tables,actor,item,[
        '计划维护年份','计划开始维护时间','计划结束维护时间','维护实施状态','维护总项','维护编号',
    ],'楼栋',{'计划维护月份':str(int(month[5:]))+'月'})
    states, details, pending_ids = [], [], []
    overdue=[]
    today=dt.datetime.now(TZ).date()
    for codes, row in rows:
        _, period = maintenance_plan_period({'raw_fields':row})
        year = text(row.get('计划维护年份')).rstrip('年')
        if period and year and year != period[:4]:
            raise ValueError('计划年月不一致')
        if not period and not year:
            raise ValueError('无法区分同月不同年份')
        if (period or year+month[4:])!=month:
            continue
        status = text(row.get('维护实施状态'))
        if status in ('已取消','取消','作废','已作废','终止'):
            continue
        state = _state(status)
        states.append((codes,state))
        if state is False:
            pending_ids.append(row['_row_id'])
            from openclaw_service.assistant.lighthouse_ai import safe_text
            title = re.sub(r'^EA118_C01机房', '', text(row.get('维护总项')))
            if title:
                number = safe_text(text(row.get('维护编号')), limit=48)
                due = _date(text(row.get('计划结束维护时间')))
                if due and due.date()<today:
                    overdue.append(number or safe_text(title,limit=48))
                details.append(('110站 · ' if codes=={'110'} else '')+safe_text(title,limit=72)
                               + (' · '+number if number else ''))
    return _result(states,stamp,'维护计划',details, basis='按计划年月和维护实施状态',
                   pending_ids=pending_ids,table_id=item['table_id'],
                   alerts=([f'有 {len(overdue)} 项已过计划结束日但状态未完成，需核对延期或漏同步。'
                            +'、'.join(overdue[:3])] if overdue else []))


def _exercise(tables, actor, month, catalog):
    item = _table(catalog,'智航演练数据定时删除刷新','智航演练数据')
    label = ('Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec')[int(month[5:])-1]
    rows, stamp = _read(tables,actor,item,[
        '计划ID','审批状态','演练状态','班组','执行状态',
    ],'实施区域',{'演练年份':month[:4],'演练月份':label})
    tasks = {}
    partial = False
    for codes, row in rows:
        if not codes <= set('ABCDE') or text(row.get('审批状态'))!='审批完成':
            continue
        status = text(row.get('演练状态'))
        if status=='终止':
            continue
        plan, group = text(row.get('计划ID')), text(row.get('班组'))
        if not plan or len(codes)!=1 or not re.fullmatch('[ABCD]班',group):
            partial = True
            continue
        key = (plan, next(iter(codes)), group)
        executed = text(row.get('执行状态'))
        state = None
        if status in ('完成','已完成') and executed in ('已执行','已完成'):
            state = True
        elif status in ('待演练','演练中','待评估','待执行','执行中'):
            state = False
        if key in tasks and tasks[key][1] != state:
            state = None
        tasks[key] = (codes,state)
    details=[f'{code}楼 · {shift} · {serial}' for (serial,code,shift),(_,v) in tasks.items() if v is False]
    return _result(list(tasks.values()),stamp,'智航演练',details,partial=partial,
                   coverage='部分计划缺少唯一班组或计划编号',basis='审批通过的计划和班组，排除终止项')


def _risks(tables, actor, month, catalog):
    item = _table(catalog,'智航风险排查数据')
    rows, stamp = _read(tables,actor,item,[
        '风险排查编码','排查时间','审核时间','记录创建时间','排查状态',
    ],'楼栋')
    tasks = {}
    incomplete = False
    for codes,row in rows:
        if not codes <= set('ABCDE'):
            continue
        check, audit = _period(row.get('排查时间')), _period(row.get('审核时间'))
        if check and check!=month:
            continue
        if not check and _period(row.get('记录创建时间'))!=month:
            incomplete = True
            continue
        identity = text(row.get('风险排查编码'))
        if not identity:
            incomplete=True
            continue
        state = _state(text(row.get('排查状态')))
        if state and (not check or not audit or audit!=month):
            state = None
        if identity in tasks and tasks[identity]!=(codes,state):
            state=None
        tasks[identity]=(codes,state)
    details=['、'.join(sorted(places))+'楼 · '+serial for serial,(places,v) in tasks.items() if v is False]
    return _result(list(tasks.values()),stamp,'风险排查',details,partial=incomplete,
                   coverage='有明细的排查月份或编号无法确认',basis='按实际排查月份，含审核核验')


_PLAN_STATUS = '培训状态（此格为系统修改）'


def _training(tables, actor, month, catalog):
    item = _table(catalog,'在岗员工培训考核计划','在岗员工培训考核计划表')
    year, number = month[:4]+'年', str(int(month[5:]))+'月'
    rows, stamp = _read(tables,actor,item,[
        '培训课程名称','考核方式',_PLAN_STATUS,'培训考核完成时间',
    ],'楼栋/专业',{'机房名称':'南通机房','培训年份':year,'培训月份':number})
    plans = []
    for codes, row in rows:
        label = text(row.get(_PLAN_STATUS))
        if label in ('取消','已取消','作废','已作废','终止'):
            continue
        key = (next(iter(codes)) if len(codes)==1 else '', _name(row.get('培训课程名称')))
        plans.append((key, row))
    if not plans:
        return None
    # All three sources must be uniquely registered, scoped and from the same base.
    # Neither a blank plan nor zero outstanding personnel proves attendance.
    try:
        scores = _table(catalog,'在岗员工成绩表')
        checks = _table(catalog,'在岗员工培训情况统计表')
        if len({tables.base(t) for t in (item,scores,checks)})!=1:
            raise ValueError('培训来源不一致')
        exam_total = '本月需考试人次（'+year[:4]+'）'
        summary, summary_time = _read(tables,actor,checks,[
            '本月培训课程数量',exam_total,'已完成考核人次','本月需签到人次','已签到人次',
        ],'楼栋',{'机房名称':'南通机房','年份':year,'月份':number})
        grades, grade_time = _read(tables,actor,scores,[
            '员工 （文本）','课程','签到','考试分数',
        ],'楼栋',{'年份':year,'月份（计划）':number})
    except (ValueError,KeyError):
        return _unverified_plans(plans,stamp)
    return _reconcile_training(plans,grades,summary,exam_total,min(stamp,summary_time,grade_time))


def _unverified_plans(plans, stamp):
    states=[]
    for (code,_),row in plans:
        label=text(row.get(_PLAN_STATUS))
        status = True if label=='已完成培训考核' else False if label in (
            '培训已启动','等待讲师确认培训计划','培训结束开始考核') else None
        states.append(({code},status))
    return _result(states,stamp,'在岗培训计划状态',partial=True,
                   coverage='仅为原计划标记，未能核对签到、成绩和应考人数')


def _reconcile_training(plans, grades, summary, exam_total, stamp):
    grouped = defaultdict(dict)
    conflicting = set()
    totals = {}
    invalid = set()
    for codes,row in summary:
        if len(codes)!=1:
            invalid.update(codes)
            continue
        code=next(iter(codes))
        if code in totals:
            invalid.add(code)
        totals[code]=tuple(_number(row.get(k)) for k in (
            '本月培训课程数量', exam_total, '已完成考核人次','本月需签到人次','已签到人次'))
    # Employee labels never leave this function. Repeated rows are not extra people.
    for codes,row in grades:
        if len(codes)!=1:
            invalid.update(codes)
            continue
        code=next(iter(codes))
        key=(code,_name(row.get('课程')))
        person=_name(row.get('员工 （文本）'))
        score=_number(row.get('考试分数'))
        value=(row.get('签到') is True, score is not None and score>=0)
        if not key[1] or not person or person in grouped[key] and grouped[key][person]!=value:
            conflicting.add(key)
        if person:
            grouped[key][person]=value
    course_counts = Counter(key for key,_ in plans)
    counts = defaultdict(Counter)
    for (code,course),members in grouped.items():
        if (code,course) not in course_counts:
            invalid.add(code)
        counts[code].update(expected=len(members), signed=sum(v[0] for v in members.values()),
                            scored=sum(v[1] for v in members.values()))
    for code,n in Counter(key[0] for key,_ in plans).items():
        c=counts[code]
        if totals.get(code)!=(n,c['expected'],c['scored'],c['expected'],c['signed']):
            invalid.add(code)
    states=[]
    unclosed=0
    details=[]
    for key,row in plans:
        code,course=key
        if not text(row.get(_PLAN_STATUS)) and not row.get('培训考核完成时间'):
            unclosed+=1
        members=grouped.get(key)
        verified = (code and course and course_counts[key]==1 and code not in invalid and
                    key not in conflicting and members and text(row.get('考核方式'))=='理论考核')
        state = all(signed and scored for signed,scored in members.values()) if verified else None
        if state is False:
            from openclaw_service.assistant.lighthouse_ai import safe_text
            details.append(f"{code}楼 · {safe_text(course,limit=70)} · 缺签到 {sum(not a for a,_ in members.values())}，缺成绩 {sum(not b for _,b in members.values())}")
        states.append(({code},state))
    partial=any(v is None for _,v in states) or bool(invalid)
    # Signed/scored headcounts can be verified independently of a missing assessment type.
    aligned=(not invalid and not conflicting and set(course_counts)==set(grouped)
             and all(k[0] and k[1] and n==1 and grouped[k] for k,n in course_counts.items()))
    missing_method=Counter(key[0] for key,row in plans if not text(row.get('考核方式')))
    coverage='有课程、应考人次或统计表未能对应，未据此认定全部完成'
    if aligned and missing_method:
        coverage='、'.join(f'{k}楼 {n} 项' for k,n in sorted(missing_method.items()))+'缺少考核方式，未判定为完成'
    metrics = {} if not aligned else {'attendance':dict(sum(counts.values(), Counter())),
                                  'by_building_attendance':{code:dict(c) for code,c in counts.items()}}
    return _result(states,stamp,'在岗培训',details,partial=partial,unclosed=unclosed,
                   basis='按计划月份、楼栋和课程核对签到及成绩',**metrics,
                   coverage=coverage)


_READERS = {'maintenance':_maintenance_plans, 'drill':_exercise, 'risk':_risks, 'training':_training}


async def reconcile_monthly(tables, actor, query, local):
    """Read modules independently. One unavailable source cannot erase verified results."""
    import asyncio
    import logging
    from .assistant_monthly import _MODULES

    async def reconcile(kind):
        if _MODULES[kind] not in actor.get('modules', ()):
            return
        if kind in ('risk','drill') and not set(actor['scopes']).intersection('ABCDE'):
            return
        current=local[kind]
        try:
            fresh = await asyncio.wait_for(asyncio.to_thread(
                _READERS[kind],tables,actor,query['month'],catalog),timeout=17)
        except Exception as exc:
            logging.getLogger(__name__).warning('月度资料核对未完成 %s %s',kind,type(exc).__name__)
            fresh=None
        if fresh:
            # Local and cloud data describe the same activity, never add both totals.
            if 'total' in current and not current.get('partial') and kind!='training':
                if any(current.get(k)!=fresh.get(k) for k in ('total','done','unknown')):
                    fresh['discrepancy'] = True
                    fresh['local_counts'] = [current['done'],current['total']]
            local[kind]=fresh
        elif 'total' in current:
            current['retained']=True
        else:
            current['error']='未取得该月完整的本地记录或多维表数据'

    try:
        catalog=await asyncio.wait_for(asyncio.to_thread(tables.directory_rows),timeout=5)
    except Exception as exc:
        logging.getLogger(__name__).warning('月度表目录不可用 %s',type(exc).__name__)
        catalog=[]
    await asyncio.gather(*(reconcile(kind) for kind in local))
    return local
