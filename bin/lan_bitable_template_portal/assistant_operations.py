"""Operational facts, sanitized diagnostics and explicitly requested business checks."""
import datetime as dt
import json
import re
import sqlite3
import time
from collections import Counter
from contextlib import closing
from pathlib import Path

from .assistant_shared_read import original_actor
from .assistant_monthly_tables import TZ, text
from .assistant_evidence import clean, format_cell
from .module_access import MODULE_OPTIONS, PREFIXES
from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_sources import SCOPES
from openclaw_service.assistant.lighthouse_queries import date_window


# Business anchors are stable table identities. Resolve against the current directory on every read.
BUSINESS = {
    'maintenance':('tblzk7WrXxNWQy6V','维护计划|年度维护|园区维护|维保计划'),
    'change':('tblBvg6wCYSX3hcg','变更计划|园区变更'),
    'zhihang':('tblqMJvYW5dxFFfU','智航变更|变更工单'),
    'repair':('tblschT48zXwigUG','维修项目|维修单|维修记录|设备故障|重复故障|维修耗时|维修时长|维修时间'),
    'follow':('tblkJByibuNWWGJh','跟进记录|维修跟进'),
    'inspection':('tblTXHrDH4Mv0971','巡检|巡查工单'),
    'cabinet':('tblPuXz8ONJQVrDe','机柜上下电|上下电管理'),
    'power_notice':('tblf2uQrzCWw5eIV','上电通告|上下电通告'),
    'event':('tblj9XJLq5QzTAqX','事件通告|事件通报|事件统计'),
    'repair_notice':('tblpaHktT0mn0hwg','检修通告|设备检修'),
    'change_notice':('tblYodlEKeWzqogu','变更通告|变更通报'),
    'maintenance_notice':('tblk7QuEsiE4p3nZ','维保通告|维护通告|维保通报'),
    'rounds':('tbl0XK1iQ1P6VY5Y','设备轮巡|轮巡通告'),
    'adjust':('tbleqBZdQu1n8qqK','设备调整|调整通告'),
    'training':('tbla7aC5nOPj883v','培训计划|在岗培训'),
    'scores':('tblvFrkTTUvyRaYT','培训成绩|考试成绩'),
    'risk':('tblNddknaoXp2ASG','风险排查|隐患排查'),
    'drill':('tbleCzxRd2yF7lT7','演练任务|智航演练|演练计划'),
}
RULES = [
    ('计划维护|维护计划|维保|维护通告','维护按楼栋、项目、周期、专业和计划年月核对。涉及变更还需查变更及关单报告，分批结束不能证明整项完成。'),
    ('变更|延时','变更优先核对延期结束时间，再看计划结束时间。分别核对实际执行、关联通告是否结束和变更总结。'),
    ('事件|检修|维修','从事件编号定位事件，核对关联检修、维修底表及跟进记录，再看恢复时间、结束时间与检修进度。'),
    ('钉钉|通告','群消息时间以原始发送时刻为依据。核对监听群、通告类别、原消息引用和撤回状态，同名不代表同一计划。'),
    ('培训|考试|签到','在岗培训按计划、签到统计和成绩交叉核对，缺少关联数据保留待核实，不能把空状态当成零。'),
    ('风险排查|演练','风险排查按实际排查月份和审核状态统计。演练按审批通过计划和班组核对完成情况。'),
    ('盘点|库存|采购|备件','分别核对采购审批、到货、入库和领用记录，按物料、库房及单位区分。采购结束不等于入库完成。'),
    ('权限|登录','请在账号与权限中核对账号启用状态、功能授权和楼栋范围。页面入口、查看和办理权限需要分别核对。'),
    ('消息|推送|没收到','先核对适用规则、接收范围，再看发送队列和送达回执。没有回执不能直接判定人员已经收到。'),
    ('维修进度|维修跟进','维修项目进入维修中后，按楼栋记录通知时间。距离上次通知或提醒满24小时才进入每日汇总，群卡片失败按15分钟退避，专业工程师副本单独记录。'),
    ('钉钉监听|扫码登录','请在钉钉群消息中查看当前账号、已监听群及来源分类。授权失效后按30分钟间隔提醒，恢复后从断点补拉。'),
    ('别名|纠错|回答反馈','对有明确来源的回答，可回复“补充依据 别名 常用叫法”。管理员可发送“查看纠错”“确认纠错 编号”或“驳回纠错 编号”。反馈本身不修改正式资料。'),
    ('查询记忆|跨端','同一账号在个人对话发送“继续上次查询”，可延续一天内的查询条件并重查权限。发送“清除查询记忆”可撤销。'),
    ('定时任务|体检','可创建个人定时任务，指令填写“运维体检”或“异常巡查”。沿用任务原有确认和接收渠道，不自动订阅。'),
]


def catalog_info(tables,actor,question,descriptors):
    """Index current navigation, not source code, secrets or arbitrary API paths."""
    modules=set(original_actor(actor).get('modules',[]))
    visible={row['value']:row['label'] for row in MODULE_OPTIONS if row['value'] in modules}
    routes={m:p for p,m in PREFIXES if m in visible and not p.startswith('/api/') and '{' not in p}
    terms=set(re.findall(r'(?=([一-龥]{2}))',question))-{'哪些','怎么','系统','什么','需要','可以','查看','查询','项目','数据'}
    def score(v):
        return sum(a in v for a in terms)
    pages=[n+(' · '+routes[k] if k in routes else '') for k,n in visible.items()]
    rules=[s for pattern,s in RULES if re.search(pattern,question)]
    try:
        listed=tables.directory_rows()
    except Exception:
        listed=[]
        rules.append('导航源暂不可用，以下仅含已注册功能。')
    from .assistant_evidence import PRIVATE
    names=[i['name'] for i in listed if not PRIVATE.search(i['name']+i['category'])]
    apis=[]
    for desc in descriptors:
        if not desc.get('read_only'):
            continue
        path=desc.get('path','')
        if not any(path.startswith(p) for p,m in PREFIXES if m in visible):
            continue
        title=clean(desc.get('summary') or desc.get('group'),70)
        if title and score(title) and title not in apis:
            apis.append(title)
    def best(items):
        return [s for s in sorted(items,key=score,reverse=True) if score(s)][:12]
    lines=rules[:5]
    if pages:
        hits=best(pages)
        lines.append('可用入口　'+'、'.join(hits or list(visible.values())[:24]))
    if best(names):
        lines.append('相关表　'+'、'.join(best(names)))
    if apis:
        lines.append('可查询的服务　'+'、'.join(best(apis)))
    if not lines:
        lines.append('没有匹配到可见的功能或资料，请提供功能名称或编号。')
    return dict(lines=lines,sources=['项目功能目录','多维表导航'])


def local_db(store):
    path=Path(store.db_path).resolve()
    conn=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=.5)
    conn.execute('pragma query_only=on')
    end=time.monotonic()+2
    conn.set_progress_handler(lambda:time.monotonic()>end,2000)
    return closing(conn)


def reason(value):
    for pattern,label in [(r'403|权限|forbidden','授权范围不足'),(r'401|token|登录|授权失效','身份验证失败'),
            ('timeout|超时','读取或发送超时'),('429|限流','服务限流'),('50[0234]|连接|connect','连接或服务异常'),
            ('lock|锁','本地数据繁忙'),('接收人|recipient','接收人待核对')]:
        if re.search(pattern,str(value),re.I):
            return label
    return '需查看原任务回执'


def diagnose(store,actor,q):
    account=original_actor(actor)
    now=dt.datetime.now(TZ)
    if '权限诊断' in q or '权限' in q or '看不到' in q or '填不了' in q:
        mods=[m['label'] for m in MODULE_OPTIONS if m['value'] in account.get('modules',())]
        return dict(lines=['当前登录账号的实际授权','楼栋　'+'、'.join(account.get('scopes',[])),
            '已授权功能　'+'、'.join(mods),'只核对当前账号，其他人员需在账号与权限中单独核对。'],sources=['账号授权'])
    if not account.get('is_admin'):
        raise AssistantError('平台运行诊断仅向管理员开放。',403)
    start,end=date_window(q,now.date()) or (now.date(),now.date())
    low=dt.datetime.combine(start,dt.time(),TZ).timestamp()
    high=dt.datetime.combine(end+dt.timedelta(days=1),dt.time(),TZ).timestamp()
    lines=[f'服务运行核对 · {start} 至 {end}']
    with local_db(store) as db:
        if '维修' in q or '跟进' in q:
            from .repair_progress_notifications import NAMESPACE,DIGEST_PREFIX,REMINDER_INTERVAL_SECONDS
            from openclaw_service.assistant.lighthouse_sources import codes
            places=codes(q) or set(actor.get('scopes',()))
            if (end-start).days>30:
                raise AssistantError('维修跟进回执请按31天内的时段查询。')
            for code in sorted(places & set(actor.get('scopes',()))):
                day=start
                seen=[]
                while day<=end:
                    key=f'{DIGEST_PREFIX}{day}:{code}'
                    entry=store.get_document(NAMESPACE,key) or {}
                    stamp=entry.get('sent_at')
                    if stamp:
                        seen.append(datetime_label(stamp)+' 群汇总已发送')
                        pending=len(entry.get('pending_engineers') or {})
                        if pending:
                            seen.append(f'{pending} 份工程师副本待确认')
                    elif entry.get('attempted_at'):
                        seen.append(datetime_label(entry['attempted_at'])+' 有尝试但无成功回执')
                    day+=dt.timedelta(days=1)
                if not seen:
                    last=store.get_document(NAMESPACE,f'{DIGEST_PREFIX}{start-dt.timedelta(days=1)}:{code}') or {}
                    if last.get('sent_at') and last['sent_at']+REMINDER_INTERVAL_SECONDS>min(high,now.timestamp()):
                        seen.append('上次群汇总发送于'+datetime_label(last['sent_at'])+'，截至查询时尚未满24小时')
                lines.append(('110站' if code=='110' else code+'楼')+'维修跟进　'+('、'.join(seen) or '没有该时段的汇总凭据，不能直接判定漏发'))
        try:
            receipts=Counter()
            for status,n in db.execute("""SELECT json_extract(payload_json,'$.status'), count(*)
                FROM json_documents WHERE namespace='feishu_public_delivery' AND updated_at>=? AND updated_at<?
                AND json_valid(payload_json) GROUP BY 1""",(low,high)):
                receipts[{'sent':'接口已接受','not_sent':'未发出','posting':'提交中','pending':'待处理',
                          'uncertain':'回执不确定'}.get(status,'其他状态')]+=n
            lines.append('飞书公共发送回执　'+('、'.join(f'{k} {v}' for k,v in receipts.items()) or '该时段暂无记录'))
            recent=db.execute("""SELECT updated_at,json_extract(payload_json,'$.kind'),json_extract(payload_json,'$.status')
                FROM json_documents WHERE namespace='zhihang_data' AND key LIKE 'run:%' AND json_valid(payload_json)
                ORDER BY updated_at DESC LIMIT 60""")
            seen=set()
            for stamp,kind,status in recent:
                item={'change':'变更','change_workorder':'变更工单','inspection':'巡检','risk':'风险排查',
                      'drill':'演练','event':'事件','change_basic':'变更信息'}.get(kind)
                if item and item not in seen:
                    seen.add(item)
                    state={'failed':'失败','completed':'完成','success':'成功','running':'运行中','pending':'待执行'}.get(status,'待核实')
                    lines.append('智航'+item+'最近任务 '+dt.datetime.fromtimestamp(stamp,TZ).strftime('%m-%d %H:%M')+' '+state)
        except sqlite3.Error:
            lines.append('当前实例未取得发送回执或同步任务记录。')
        for name,label in [('event_outbox','业务发件队列'),('runtime_task_queue','后台任务'),('notice_remote_operations','通告同步'),('repair_link_tasks','维修关联')]:
            column='error' if name=='notice_remote_operations' else 'last_error'
            try:
                rows=db.execute(f'SELECT status,{column} FROM {name} WHERE updated_at>=? AND updated_at<?',
                                (low,high))
                counts,failures=Counter(),Counter()
                for status,err in rows:
                    key={'done':'成功','completed':'完成','pending':'等待','failed':'失败','interrupted':'中断','running':'运行中','retry':'重试'}.get(status,'其他状态')
                    counts[key]+=1
                    if err and key not in ('成功','完成'):
                        failures[reason(err)]+=1
                lines.append(label+'　'+('、'.join(k+str(v) for k,v in counts.items()) or '无该时段记录')+
                             ('。'+'、'.join(k+str(v) for k,v in failures.items()) if failures else ''))
            except sqlite3.Error:
                lines.append(label+'暂不可用。')
        try:
            rows=db.execute('SELECT source_key,updated_at,status FROM source_table_snapshot_manifest ORDER BY updated_at DESC')
            seen=set()
            for k,stamp,status in rows:
                title={'maintenance':'维护','change':'变更','repair':'维修','zhihang_change':'智航变更'}.get(k)
                if not title or title in seen:
                    continue
                seen.add(title)
                lines.append(title+'最近一次快照 '+dt.datetime.fromtimestamp(stamp,TZ).strftime('%m-%d %H:%M')+
                             ('，失败' if status=='failed' else '，'+clean(status,24)))
        except sqlite3.Error:
            lines.append('快照记录不可用。')
    if '钉钉' in q or '健康' in q:
        from .dingtalk_inbox import NS,digest
        cfg=store.get_document(NS,'settings') or {}
        profile=cfg.get('profile')
        rooms=cfg.get('accounts',{}).get(profile,{})
        if not rooms:
            lines.append('当前实例未配置钉钉监听群。')
        elif 'dingtalk_messages' in account.get('modules',()) or cfg.get('owner')==account.get('id'):
            login=store.get_document(NS,'auth:'+digest(profile)) or {}
            if login.get('since') and not login.get('resume_at'):
                lines.append('监听端登记的授权中断始于 '+datetime_label(login['since'])+'，请核对当前扫码登录状态。')
            path=Path(store.db_path).with_name('dingtalk_inbox.sqlite3')
            try:
                with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True,timeout=.5)) as db:
                    last=max(db.execute("select max(stamp) from messages where room=?",(digest(profile,cid),)).fetchone()[0] or 0 for cid in rooms)
                lines.append(f'监听 {len(rooms)} 群，最近归档消息 '+(dt.datetime.fromtimestamp(last,TZ).strftime('%m-%d %H:%M') if last else '无')+'。仅凭消息时间不能判定连接状态。')
            except sqlite3.Error:
                lines.append('钉钉本地归档不可用。')
    lines.append('统计按任务最后更新时间，范围为当前实例。汇总不能证明特定人员已收到消息。')
    return dict(lines=lines,sources=['运行任务与发送队列','源表刷新记录'])


def datetime_label(stamp):
    return dt.datetime.fromtimestamp(float(stamp),TZ).strftime('%m-%d %H:%M')


def _version(tables, item):
    if getattr(tables, 'watch_changes', False) is True:
        return tables.revision(item)
    get = getattr(getattr(tables,'service',None),'state_cache_version',None)
    return get() if callable(get) else None


def indexed_rows(tables,actor,item,fields,filters,refresh=False,refs=()):
    """Build an index over complete scoped pages. Never serve hidden rows out of a global index."""
    from .assistant_evidence import FLOORS
    query={'table_id':item['table_id'],'fields':fields,'complete':True,
           'filters':[dict(field_name=k,operator=op,value=[v]) for k,op,v in filters]}
    from .assistant_tables import RECHECK
    revision = _version(tables,item)
    refresh = refresh or RECHECK.get() or (getattr(tables,'watch_changes',False) is True and revision is None)
    if not item.get('url'):
        raise AssistantError('来源目录缺少可核验的表地址，请重新读取。',409)
    key=(actor.get('id'),bool(actor.get('is_admin')),tuple(sorted(actor.get('scopes',()))),
         tuple(sorted(actor.get('modules',()))),item['url'],json.dumps(query,ensure_ascii=False,sort_keys=True))
    with tables.projection_lock:
        saved=tables.projections.get(key)
    if not refresh and saved and saved[0]==revision and 0<=time.time()-saved[1]<120:
        index=saved[2]
        if refs and not filters and not set(refs)<=index.keys():
            raise AssistantError('原记录不可见，未沿用旧结果。',409)
        return ([index[r] for r in dict.fromkeys(refs) if r in index] if refs else list(index.values())),dict(saved[3],cached=True)
    read=tables.read(actor,query,scope_names=FLOORS,extended=True,refresh=refresh)
    if not read.get('complete'):
        raise AssistantError('授权数据分页未完成或读取中有变动，无法报告总数。请缩小时间或楼栋范围。',409)
    stamp=read.get('observed_at') or time.time()
    receipt=dict(observed=dt.datetime.fromtimestamp(stamp,TZ).strftime('%Y-%m-%d %H:%M:%S'),
        cached=bool(read.get('freshness',{}).get('cache_hit')),count=len(read['items']),
        pages=read.get('coverage',{}).get('pages_read',1))
    if len(read['items'])*len(fields)<=24000 and revision == _version(tables,item):
        with tables.projection_lock:
            if len(tables.projections)>=12:
                tables.projections.pop(next(iter(tables.projections)))
            tables.projections[key]=(revision,stamp,{r['record_id']:r for r in read['items']},receipt)
    return read['items'],receipt


def period_counts(tables,actor,item,date,filters,refresh,observed,read):
    """Small per-actor projection. Only completed scans can populate it, never extend page TTL."""
    from .zhihang_data_sources import _date
    memo = getattr(tables,'month_counts',None)
    from .assistant_tables import RECHECK
    def revision():
        return _version(tables,item)
    key=(actor.get('id'),bool(actor.get('is_admin')),tuple(sorted(actor.get('scopes',()))),
         tuple(sorted(actor.get('modules',()))),item.get('url'),item['table_id'],observed,date,
         json.dumps(filters,sort_keys=True,ensure_ascii=False))
    version=revision()
    refresh = refresh or RECHECK.get() or (getattr(tables,'watch_changes',False) is True and version is None)
    if isinstance(memo,dict):
        with tables.projection_lock:
            cached=memo.get(key)
            if refresh:
                memo.pop(key,None)
            elif cached and cached[0]==version and 0<=time.time()-cached[1]<120:
                return cached[2],dict(cached[3],cached=True)
    rows,receipt=read(tables,actor,item,[date],filters,refresh)
    counts=Counter()
    for row in rows:
        stamp=_date(text(row['fields'].get(date)))
        if stamp and not 2000<=stamp.year<=2099:
            stamp=None
        counts[f'{stamp.year:04d}-{stamp.month:02d}' if stamp else '']+=1
    # observed is the earliest page read, in local time to second precision.
    if isinstance(memo,dict) and item.get('url') and version==revision():
        earliest=dt.datetime.strptime(receipt['observed'],'%Y-%m-%d %H:%M:%S').replace(tzinfo=TZ).timestamp()
        with tables.projection_lock:
            if len(memo)>=256:
                memo.pop(next(iter(memo)))
            if key not in memo or memo[key][1]<earliest:
                memo[key]=(version,earliest,counts,receipt)
    return counts,receipt


def inspect_records(name, rows, now, *, period=None):
    """Use explicit states/identities only. No automatic writes or inferred closure."""
    findings=[]
    counts=Counter()
    seen={}
    def add(issue,title):
        counts[issue]+=1
        if len(findings)<8:
            findings.append(f'{issue} · {clean(title,64)}')
    for r in rows:
        f=r['fields']
        def get(*keys):
            return next((format_cell(k,f[k]) for k in keys if text(f.get(k))),'')
        title=get('维护总项','变更简述','标题','名称','维修名称','工单名称','事件简述','设备名称','物料名称','备件名称','商品名称','采购名称','工单号','名称（标题）')
        ident=get('维护编号','维保编码','变更编码','工单号','事件编号','检修编号','采购编号')
        status=get('维护实施状态','变更进度','状态','工单状态','事件状态','维保状态','检修状态','变更状态','采购状态','当前维修进度')
        start=get('实际开始时间','维修开始时间','事件发生时间')
        finish=get('实际结束时间','维修结束时间（2026）','维修结束时间','事件结束时间','变更结束时间')
        due=get('计划延时结束时间','计划延迟结束日期','计划延期结束时间','计划结束时间','计划结束维护时间','计划结束日期（阿里）','期望完成时间')
        planned=get('计划开始维护时间','计划开始日期（阿里）','计划开始时间','创建时间','记录创建时间')
        if period and not any(day.startswith(period) for day in [planned,due,start,finish]):
            continue
        if re.search('取消|作废|终止',status):
            continue
        label=' '.join([s for s in [get('楼栋','变更楼栋'),ident,title] if s]) or '缺少可核对的名称'
        if ident and ident in seen and seen[ident]!=r['record_id']:
            add('编号重复',label)
        if ident:
            seen[ident]=r['record_id']
        complete=bool(re.fullmatch('(?:已|正常|延迟|延期)?(?:完成|结束|关闭|关单|闭环|入库)|实施成功',status))
        if finish and start and finish<start and re.match('20..-',finish) and re.match('20..-',start):
            add('实际结束早于开始',label)
        if finish and status in ('未开始','新建','实施中','进行中','维护中'):
            add('有结束时间但状态未闭环',label)
        if complete and not finish and any(x in name for x in ('维护底表','变更底表','维保统计表','设备检修统计表')):
            add('已结束但缺少结束时间',label)
        if not complete and not finish and due:
            try:
                at=dt.datetime.fromisoformat(due).replace(tzinfo=TZ)
                if '维护底表' in name and at.time()==dt.time():
                    at+=dt.timedelta(days=1)
                if at<now:
                    add('超期未结束',label)
                elif at<=now+dt.timedelta(minutes=30):
                    add('距计划结束不足30分钟',label)
            except ValueError:
                add('截止时间格式待核对',label)
        if '维修底表' in name and start and not finish and not complete:
            try:
                last=dt.datetime.fromisoformat(get('最新维修跟进时间') or start).replace(tzinfo=TZ)
                if (now-last).days>=7:
                    add('至少7天无跟进',label)
            except ValueError:
                pass
        if '采购' in name and status in ('采购完成','已到货','到货完成') and '入库状态' in f and get('入库状态') in ('未入库','待入库'):
            add('到货待入库',label)
        remaining=get('可用库存','剩余库存','剩余数量','库存数量')
        threshold=get('安全库存','最低库存','库存下限')
        if re.fullmatch(r'-?\d+(?:\.\d+)?',remaining):
            if float(remaining)<=0 or re.fullmatch(r'\d+(?:\.\d+)?',threshold) and float(remaining)<float(threshold):
                add('库存低于下限或已用尽',label)
    return counts,findings


def scan(tables,store,actor,question):
    from concurrent.futures import ThreadPoolExecutor
    from openclaw_service.assistant.lighthouse_dialog import reporting_month
    from .assistant_evidence import allowed_field
    from .assistant_monthly_tables import reconcile_monthly
    from .assistant_monthly import _MODULES
    import asyncio
    now=dt.datetime.now(TZ)
    month=reporting_month(question)
    rows=tables.directory_rows()
    selected={v[0]:k for k,v in BUSINESS.items() if k in ('change','maintenance','repair','inspection','zhihang','event','repair_notice','maintenance_notice','change_notice')}
    sources=[t for t in rows if t['table_id'] in selected or re.search('库存明细|备件库存|采购订单|库存底表',t['name'])]
    lines=[f'{month} 运维体检 · 只读','库存按当前余额，维修含历史未关闭单。其余按实际或计划时间涉及本月的记录。']
    def one(item):
        name=item['name']
        try:
            meta=tables.read(actor,dict(table_id=item['table_id'],metadata_only=True))
            fields=[k for k in meta['fields'] if allowed_field(k) and re.fullmatch(
                '楼栋|变更楼栋|维护总项|变更简述|标题|名称|维修名称|工单名称|事件简述|设备名称|物料名称|备件名称|商品名称|采购名称|名称（标题）|维护编号|维保编码|变更编码|工单号|事件编号|检修编号|采购编号|维护实施状态|变更进度|状态|工单状态|事件状态|维保状态|检修状态|变更状态|采购状态|当前维修进度|实际开始时间|维修开始时间|事件发生时间|实际结束时间|维修结束时间（2026）|维修结束时间|事件结束时间|计划延时结束时间|计划延迟结束日期|计划延期结束时间|计划结束时间|计划结束维护时间|计划结束日期（阿里）|期望完成时间|计划开始维护时间|计划开始日期（阿里）|计划开始时间|创建时间|记录创建时间|最新维修跟进时间|入库状态|可用库存|剩余库存|剩余数量|库存数量|安全库存|最低库存|库存下限|计划维护月份|变更开始年份|变更开始月份',k)]
            if not any(re.search('状态|进度|库存|数量|结束时间',k) for k in fields):
                raise ValueError()
            fields+= [k for k in ('变更开始时间','变更结束时间','事件编号','维修汇总记录ID-L','检修完成时间','维修结束时间（2026）')
                       if k in meta['fields'] and k not in fields]
            filters=[]
            if '计划维护月份' in fields:
                filters=[('计划维护月份','is',str(int(month[5:]))+'月')]
            data,receipt=indexed_rows(tables,actor,item,fields,filters)
            period=None if re.search('维修底表|库存|采购',name) else month
            counts,hits=inspect_records(name,data,now,period=period)
            return name,counts,hits,receipt,data
        except Exception:
            return name,None,[],{},[]
    with ThreadPoolExecutor(max_workers=3) as pool:
        checked=list(pool.map(one,sources))
    names=[]
    for title,counts,hits,receipt,records in checked:
        if counts is None:
            lines.append(title+'未取得完整授权记录，不计为零。')
            continue
        names.append(title)
        if counts:
            lines.append(title+'　'+'，'.join(f'{k} {n}' for k,n in counts.items()))
            lines.extend('· '+v for v in hits[:3])
    sources_by_topic={selected.get(t['table_id']):rows for t,(_,c,_,_,rows) in zip(sources,checked) if c is not None}
    cross=cross_checks(sources_by_topic,month)
    if cross:
        lines.append(f'跨表状态或时间差异 {len(cross)} 项，需人工核实。')
        lines.extend('· '+v for v in cross[:6])
    metrics={k:{} for k,v in _MODULES.items() if v in actor.get('modules',()) and k in ('training','drill','risk')}
    if metrics:
        data=asyncio.run(reconcile_monthly(tables,actor,{'month':month,'metrics':list(metrics)},metrics))
        for k,row in data.items():
            t={'training':'培训','drill':'演练','risk':'风险排查'}[k]
            if 'total' not in row or row.get('partial') or row.get('unknown'):
                lines.append(t+'存在未核实数据。')
            else:
                names.append(t)
                lines.append(f"{t} 已完成 {row['done']}/{row['total']}")
    if not names:
        lines.append('没有取得可核对的数据。')
    else:
        lines.append(f'本轮核对 {len(names)} 个来源或指标，单表最多列出3条线索，未核对的来源不作判断。')
    if not any(re.search('库存|采购',t['name']) for t in sources):
        lines.append('未找到已登记的库存或采购明细表，未核对库存与采购。')
    return dict(lines=lines,sources=names)


def cross_checks(sources,month):
    """Report discrepancies only for unique identities or strict same-scope candidates."""
    from .assistant_evidence import compact
    issues=[]
    repairs={r['record_id']:r['fields'] for r in sources.get('repair',[])}
    for row in sources.get('repair_notice',[]):
        record=row['fields']
        parent=repairs.get(text(record.get('维修汇总记录ID-L')))
        if parent and text(record.get('检修状态')) in ('结束','已结束') and not (
                text(parent.get('维修结束时间（2026）')) or text(parent.get('维修结束时间'))):
            issues.append('检修结束，关联维修缺少结束时间 · '+clean(parent.get('维修名称'),65))
    for topic,title,status,start,end in [('maintenance','维护总项','维保状态','实际开始时间','实际结束时间'),
                                          ('change','变更简述','变更状态','变更开始时间','变更结束时间')]:
        def index(rows,field,place,time_field):
            groups={}
            for row in rows:
                f=row['fields']
                key=compact(text(f.get(field))),text(f.get(place))
                if all(key) and format_cell(time_field,f.get(time_field)).startswith(month):
                    groups.setdefault(key,[]).append(f)
            return groups
        plans=index(sources.get(topic,[]),title,'楼栋' if topic=='maintenance' else '变更楼栋',
                    '计划开始维护时间' if topic=='maintenance' else '计划开始日期（阿里）')
        notices=index(sources.get(topic+'_notice',[]),'名称','楼栋',start)
        for key,group in plans.items():
            if len(group)!=1 or len(notices.get(key,[]))!=1:
                continue
            plan=group[0]
            notice=notices[key][0]
            if text(notice.get(status)) not in ('结束','已结束') or not text(notice.get(end)):
                continue
            if not text(plan.get('实际结束时间')):
                issues.append('同楼同名通告已结束，计划缺少实际结束时间 · '+clean(plan.get(title),75))
            elif format_cell(end,notice[end])!=format_cell('实际结束时间',plan['实际结束时间']):
                issues.append('计划与同名通告实际结束时间不同 · '+clean(plan.get(title),75))
    return issues


def endpoint_performance(snapshot):
    lines=[]
    for endpoint,value in sorted(snapshot.items(),key=lambda item:-item[1].get('p95_ms',0)):
        if not value.get('count') or not re.fullmatch('[A-Z]+ /api/[a-z0-9/_-]+',endpoint):
            continue
        path=re.sub(r'(?<=/)(?:[a-z0-9_-]{20,}|\d+)(?=/|$)','*',endpoint)
        errors=sum(n for code,n in value.get('status_counts',{}).items() if str(code).startswith('5'))
        lines.append(f"{path}　请求 {value['count']} 次，P95 耗时 {value['p95_ms']:.0f} 毫秒，服务端错误 {errors} 次")
        if len(lines)==5:
            break
    return ['当前实例近期接口样本，按 P95 耗时降序']+lines if lines else ['暂无可用的本实例接口样本。']


def compare_sources(tables,actor,spec,*,source_refs=None,refresh=False):
    """Only equi-join on a registered ID or explicit business number. Exclude ambiguous matches."""
    from .assistant_evidence import allowed_field
    from concurrent.futures import ThreadPoolExecutor
    keys=spec.get('keys')
    if not isinstance(keys,list) or len(keys)!=2 or not all(isinstance(k,dict) for k in keys):
        raise AssistantError('请指定两张表及核对字段。')
    if keys[0].get('table_id')==keys[1].get('table_id'):
        raise AssistantError('两张表相同，请明确另一张来源表。')
    def business_key(value):
        if not isinstance(value,str):
            return ''
        column = re.sub(r'(?:-L|（用）)$', '', value).strip()
        if column in ('ID','编号','编码','单号','记录ID','序列号') or re.search(
                '自增|自动编|流水|记录ID|SourceID|^序号|测试|副本', column, re.I):
            return ''
        if not re.fullmatch(r'[一-龥A-Za-z0-9]*(?:编号|工单号|编码|单号|资产号|设备号|条码|计划ID)',column):
            return ''
        return column
    left_key, right_key = [business_key(step.get('key')) for step in keys]
    if not left_key or left_key != right_key:
        raise AssistantError('未找到含义一致的公共业务编号，未使用自增编码或不同类型的编号配对。', 409)
    def collect(step):
        tid=step.get('table_id')
        item=tables.table(tid)
        col=step.get('key')
        selected=step.get('fields',[])
        category=step.get('value','')
        if not isinstance(selected,list) or len(selected)>6 or not isinstance(col,str):
            raise AssistantError('比对字段不正确。')
        schema=tables.read(actor,dict(table_id=tid,metadata_only=True))['fields']
        fields=list(dict.fromkeys([col,*selected]+([category] if category else [])))
        from .assistant_evidence import PRIVATE
        if (PRIVATE.search(item['name']+item['category']) or
                not all(k in schema and allowed_field(k) for k in fields)):
            raise AssistantError('没有可核验的公共业务编号，请按授权的关联记录检查。',409)
        filters=step.get('filters',[])
        if not isinstance(filters,list) or any(not isinstance(f,list) or len(f)!=3 or
                                               f[0] not in schema or not allowed_field(f[0]) for f in filters):
            raise AssistantError('筛选字段无效。')
        records,receipt=indexed_rows(tables,actor,item,fields,filters,refresh=refresh)
        if source_refs is not None and tid == keys[0]['table_id']:
            records=[row for row in records if row['record_id'] in source_refs]
            if len(records)!=len(source_refs):
                raise AssistantError('来源记录范围变化，未用整张表代替原结果。',409)
            receipt=dict(receipt,count=len(records))
        index={}
        blank=0
        for row in records:
            f=row['fields']
            identity=text(f.get(col)).strip()
            if identity.casefold() in ('', '-', '—', '/', '无', '未填写', '暂无', 'null', 'none', 'n/a'):
                blank+=1
            else:
                index.setdefault(identity,[]).append(format_cell(category,f.get(category)) if category else '')
        return item['name'],col,index,blank,receipt
    with ThreadPoolExecutor(max_workers=2) as pool:
        a,b=pool.map(collect,keys)
    left,right=a[2],b[2]
    common=left.keys() & right.keys()
    many={k for k in common if len(left[k])!=1 or len(right[k])!=1}
    unique=common-many
    compared=all(k.get('value') for k in keys)
    different=[k for k in sorted(unique) if left[k]!=right[k]] if compared else []
    def labels(items):
        return '、'.join(clean(k,50) for k in sorted(items)[:8] if not k.startswith(('rec','ou_','tbl')))
    lines=[f'{n} · 按{col}核对 {receipt["count"]} 条，空编号 {blank} 条，截至 {receipt["observed"]}'
           for n,col,_,blank,receipt in (a,b)]
    lines.append(f'一一匹配 {len(unique)} 项，多条对应 {len(many)} 项（不自动合并）。')
    if source_refs is not None:
        lines.append(f'来源中未匹配到目标的不同编号 {len(left.keys()-right.keys())} 项。')
        return dict(lines=lines,sources=[a[0],b[0]])
    for source,other in ((a,b),(b,a)):
        absent=source[2].keys()-other[2].keys()
        lines.append(f'仅在{source[0]}可见 {len(absent)} 项　'+labels(absent))
    if compared:
        lines.append('比对字段 '+'、'.join(k['value'] for k in keys)+f'，值不同 {len(different)} 项。')
        for k in different[:8]:
            if not k.startswith(('rec','ou_','tbl')):
                lines.append(f'{clean(k,50)}　{left[k][0] or "空"} / {right[k][0] or "空"}')
    return dict(lines=lines,sources=[a[0],b[0]])
