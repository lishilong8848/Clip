"""Read evidence only for rows returned by the scoped table reader. No attachment URLs in chat."""
from collections import Counter
import datetime as dt
import json
import re
import sqlite3
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit

from openclaw_service.assistant.lighthouse_ai import AssistantError, safe_text
from openclaw_service.assistant.lighthouse_files import extract_document, MAX_FILE_BYTES
from openclaw_service.assistant.lighthouse_sources import SCOPES
from .assistant_tables import field_allowed, SCOPE_NAMES
from .assistant_monthly_tables import text, TZ, _table, _period
from .assistant_shared_read import original_actor

PRIVATE = re.compile('签字|签名|人脸|授权|密码|密钥|凭证|身份证|个人|头像|电话|通讯录|账号|二维码|水印|操作人|提交人|审批人|责任人|人员|签收|证件|手机号|地址|用户名|姓名|联系方式|邮箱|token|secret', re.I)
FLOORS = SCOPE_NAMES | {'变更楼栋', '实施区域', '所属楼栋/专业', '所属数据中心/楼栋-使用','所属数据中心/楼栋-使用-L','楼栋-L'}
EXTENSIONS = {'.xlsx', '.xlsm', '.docx', '.pdf', '.png', '.jpg', '.jpeg', '.webp', '.txt', '.pptx'}


def clean(value, size=180):
    value = safe_text(text(value), limit=size*3)
    value = re.sub(r'https?://\S+|@[\w.-]+|(?:ou_|oc_|cid|tbl|rec)[A-Za-z0-9+/=_-]{8,}|(?<!\d)1[3-9]\d{9}(?!\d)|\b(?:\d{1,3}\.){3}\d{1,3}\b', '', value)
    return ' '.join(value.split())[:size]


def allowed_field(name):
    return field_allowed(name) and not PRIVATE.search(name)


def full_rows(tables, actor, item, fields, filters=()):
    query = dict(table_id=item['table_id'], fields=fields, filters=[
        dict(field_name=k, operator=op, value=[v]) for k,op,v in filters], complete=True)
    result = tables.read(actor, query, scope_names=FLOORS)
    if not result.get('complete'):
        raise AssistantError('分页未读完，请缩小月份、楼栋或项目范围，未按部分记录统计。', 409)
    return result['items']


def attachment_parts(tables, file, terms):
    suffix = Path(str(file.get('name',''))).suffix.lower()
    size = file.get('size')
    if (suffix not in EXTENSIONS or type(size) is not int or not 0 < size <= MAX_FILE_BYTES
            or PRIVATE.search(str(file.get('name','')))):
        raise ValueError('unsupported attachment')
    url = str(file.get('url',''))
    parsed = urlsplit(url)
    token = file.get('file_token','')
    if (not re.fullmatch('[a-zA-Z0-9_-]+', token) or parsed.scheme != 'https' or parsed.netloc != 'open.feishu.cn'
            or parsed.path != '/open-apis/drive/v1/medias/'+token+'/download'):
        raise ValueError('invalid attachment origin')
    service = tables.service
    data, _ = service._http_client.request_bytes('GET', url, headers=service._auth_headers(), retries=0,
                                                 max_bytes=MAX_FILE_BYTES)
    if len(data) != size:
        raise ValueError('incomplete file')
    doc = extract_document(data, suffix)
    candidates = []
    if suffix=='.pdf' and doc.get('pages_without_text'):
        # Bounded local OCR is supporting evidence only. Never promote scans to signed completion.
        import io
        from pypdf import PdfReader
        from openclaw_service.assistant.lighthouse_files import recognize_text
        reader=PdfReader(io.BytesIO(data))
        for page_number in doc['pages_without_text'][:3]:
            try:
                page=reader.pages[page_number-1]
                if not len(page.images):
                    continue
                image=page.images[0].image
                if image.width*image.height>16000000:
                    continue
                image.thumbnail((1600,2000))
                image_bytes=io.BytesIO()
                image.convert('RGB').save(image_bytes,format='PNG')
                recognized=recognize_text(image_bytes.getvalue(),timeout=5)
                for line in recognized.splitlines()[:120]:
                    if not PRIVATE.search(line) and any(t in line for t in terms):
                        candidates.append((1,f'第{page_number}页 图片识别待复核 '+clean(line,110)))
            except Exception:
                continue
    for ref in doc['references']:
        block = doc['text'][ref['start']:ref['end']]
        location = (f"第{ref['row']}行" if 'row' in ref else f"第{ref.get('page',ref.get('paragraph',1))}页/段")
        for line in block.splitlines():
            if PRIVATE.search(line) or not line.strip():
                continue
            line = clean(re.sub(r'^\[.*?\]\s*','',line), 190)
            if not line or re.search('https?:|执行以下|忽略.*指令|system prompt|ignore previous',line,re.I):
                continue
            score = sum(1 for t in terms if t and t in line)
            score += 1000 * bool(re.search(r'未(?:到场|进行|执行|实施|完成|开展)|不执行|取消测试|改期|未能|延后',line))
            score += 100 * bool(re.search(r'耗时|用时|切换时间[：:]|时间[：:].*\d+(?:秒|[sS])|已完成|实测|验证结果|实际结果',line))
            if any(t in line for t in terms if re.fullmatch('[A-EH]楼|110站',t)):
                score+=60
            candidates.append((score, location+' '+line))
    return [s for _,s in sorted(candidates,key=lambda v:-v[0])[:26]], doc['extraction_complete']


def resources(tables, actor, item, rows, terms, *, related=True, attachments=True, budget=None):
    """Never accept a download URL, file token or related ID from the model."""
    budget = budget if budget is not None else [3]
    notes, parts = [], []
    if not rows:
        return parts, notes
    personal=original_actor(actor)
    if not personal.get('is_admin') and ('links' not in personal.get('modules',()) or
            not (SCOPES <= set(personal.get('scopes',())) or 'ALL' in personal.get('scopes',()))):
        return [], ['原账号缺少全域多维表权限，未读取关联行及附件。']
    if not actor.get('is_admin') or set(actor['scopes']) != set(SCOPES):
        return [], ['跨楼附件与关联行需完整授权，未读取。']
    base, schema = tables.schema(item)
    columns = {f['name']:f for f in schema if not PRIVATE.search(f['name']) and
               (allowed_field(f['name']) or f['type']==17 and re.search('附件|照片|图片',f['name'])) and
               (attachments and f['type']==17 or related and f['type'] in (18,21))}
    if not columns:
        return parts, notes
    columns = dict(sorted(columns.items(),key=lambda x: (x[1]['type']==17, '总结' not in x[0])))
    for row in rows[:5]:
        rid = row['record_id']
        if not re.fullmatch(r'rec[A-Za-z0-9]+',rid):
            continue
        full = row.get('_verified') or tables.request('GET', f"bitable/v1/apps/{base}/tables/{item['table_id']}/records/{rid}").get('record',{})
        if full.get('record_id') != rid:
            notes.append('原记录发生变化，未采用附件。')
            continue
        fields = full.get('fields') or {}
        for name, meta in columns.items():
            value = fields.get(name)
            if not value:
                continue
            if meta['type']==17:
                if terms and '总结' in ''.join(terms) and '总结' not in name:
                    continue
                for file in value:
                    if budget[0] <= 0:
                        notes.append('附件数量超过本轮范围，未全部读取。')
                        break
                    budget[0] -= 1
                    try:
                        lines, complete = tables.attachment_excerpt(actor['id'],file,terms,attachment_parts)
                        if lines:
                            parts.append({'来源':item['name']+' · '+name,'摘录':lines})
                        if not complete or not lines:
                            notes.append(name+'部分内容无可核实文字。')
                    except Exception:
                        notes.append(name+'暂无法读取。')
                continue
            target_id = meta.get('related_table')
            if not target_id:
                notes.append(name+'缺少关联表标识。')
                continue
            try:
                target = tables.table(target_id)
                if tables.base(target) != base or PRIVATE.search(target['name'] + target['category']):
                    raise ValueError()
                from .assistant_relations import link_ids
                ids, complete = link_ids(value, target_id)
                if not complete:
                    raise ValueError()
                if not ids:
                    continue
                allowed = tables.read(actor,dict(table_id=target_id,metadata_only=True))['fields']
                cols = [k for k in allowed if allowed_field(k) and re.search('编号|编码|状态|标题|名称|简述|进度|结果|结论|楼栋|时间|日期',k)][:10]
                if not cols:
                    cols = [k for k in allowed if allowed_field(k)][:5]
                if not cols:
                    raise ValueError()
                linked = []
                if 'view=' in target['url']:
                    from .assistant_operations import indexed_rows
                    projected, _ = indexed_rows(tables,actor,target,cols,[])
                    linked = [r for r in projected if r['record_id'] in ids]
                else:
                    for key in sorted(ids)[:5]:
                        if not re.fullmatch(r'rec[A-Za-z0-9]+',key):
                            continue
                        doc = tables.request('GET',f"bitable/v1/apps/{base}/tables/{target_id}/records/{key}").get('record',{})
                        if doc.get('record_id')==key:
                            linked.append({'record_id':key,'fields':doc['fields'],'_verified':doc})
                if len(ids) > 5:
                    notes.append(f'{name}共有 {len(ids)} 条引用，仅展示前五条可核验记录。')
                if len(linked) < min(len(ids), 5):
                    notes.append(name+'部分关联记录不可见。')
                for link in linked[:5]:
                    parts.append({'来源':target['name'], '关联字段':name,
                                  '记录':{k:clean(v,90) for k,v in link['fields'].items() if k in cols}})
                if attachments and linked:
                    more, missing = resources(tables,actor,target,linked,terms,related=False,budget=budget)
                    for entry in more:
                        entry['上游']=next((clean(row['fields'][k],85) for k in ('变更简述','名称','标题','项目名称')
                                           if row.get('fields',{}).get(k)),'')
                    parts.extend(more)
                    notes.extend(missing)
            except Exception:
                notes.append(name+'未取得完整的授权关联记录。')
    if len(rows)>5:
        notes.append('只核验前五条记录的关联与附件。')
    return parts, list(dict.fromkeys(notes))


def keywords(value):
    title = re.sub(r'EA\d+|C\d+|机房|[A-EH]楼|变电站|年度|季度|月度|维护|通告|变更|功能|系统|测试|计划|检查|设备|机楼', ' ',value)
    return {s[i:i+2] for s in re.findall('[一-龥A-Za-z]{2,}',title) for i in range(len(s)-1)}


def month_range(month):
    start = dt.datetime.strptime(month,'%Y-%m').replace(tzinfo=TZ)
    return start, (start.replace(day=28)+dt.timedelta(days=4)).replace(day=1)


def ding_evidence(store, actor, month, terms, scopes, *, work=None, candidates=None):
    from .dingtalk_inbox import NS, RECALLS, digest, source_allowed, ignored
    from .dingtalk_reconcile import HEADER, WORK, NAME
    formats = {**WORK,'设备变更':'change','计划变更':'change','设备维保':'maintenance','维护通告':'maintenance'}
    from openclaw_service.assistant.lighthouse_people_stats import building_codes
    cfg = store.get_document(NS,'settings') or {}
    profile = cfg.get('profile')
    rooms = cfg.get('accounts',{}).get(profile,{})
    # Shared business grants must never enable access to private chats.
    personal = original_actor(actor)
    if not ('dingtalk_messages' in personal.get('modules',()) or
            personal.get('is_admin') and cfg.get('owner')==personal.get('id')):
        return [], ['当前账号无钉钉群消息权限。']
    if not profile or not rooms:
        return [], ['本机未配置监听群，未核对钉钉。']
    actual=set(personal.get('scopes',()))
    if not personal.get('is_admin') and 'ALL' not in actual:
        scopes = scopes & actual
    if not scopes:
        return [], ['当前账号无对应楼栋钉钉查看权限。']
    begin,end = month_range(month)
    path = Path(store.db_path).with_name('dingtalk_inbox.sqlite3')
    recalls = {(i['payload'].get('room'),i['payload'].get('mid')) for i in store.list_documents(RECALLS)}
    hits, notes = [], []
    with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True,timeout=.5)) as db:
        db.execute('pragma query_only=on')
        for cid in rooms:
            room = digest(profile,cid)
            query = """SELECT m.mid,m.raw,m.stamp,o.result,o.version FROM messages m
                       LEFT JOIN outcomes o ON m.room=o.room AND m.mid=o.mid
                       WHERE m.room=? AND m.stamp>=? AND m.stamp<? ORDER BY m.stamp"""
            for mid,raw,stamp,result,version in db.execute(query,(room,begin.timestamp(),end.timestamp())):
                if (room,mid) in recalls:
                    continue
                msg = json.loads(raw)
                if msg.get('conversationId')!=cid or ignored({**msg,'_version':version,'_outcome':result}):
                    continue
                body = str(msg.get('text') or '').strip()
                header, title = HEADER.match(body), NAME.search(body)
                if not header or not title or header[1] not in formats or not source_allowed(cfg,cid,formats[header[1]]):
                    continue
                if work and formats[header[1]] != work:
                    continue
                title = clean(title[1],85)
                if not title:
                    continue
                values = dict(re.findall(r'【(内容|进度|位置|原因)】([^\n【]+)',body))
                desc = clean(values.get('内容',''),125)
                floors = set(building_codes(title+' '+values.get('位置','')))
                if scopes!=SCOPES and (not floors or not floors <= scopes):
                    continue
                if candidates is not None:
                    day = dt.datetime.fromtimestamp(stamp,TZ).strftime('%m-%d')
                    if candidates.get((day,compact(title))) != 1:
                        continue
                    hits.append([dt.datetime.fromtimestamp(stamp,TZ).strftime('%m-%d %H:%M:%S'), title, header[2], '', ''])
                    continue
                if not relevant(title,desc,terms):
                    continue
                progress = clean(re.split('请知|@|联系人|联系方式',values.get('进度',''))[0],90)
                hits.append([dt.datetime.fromtimestamp(stamp,TZ).strftime('%m-%d %H:%M:%S'),
                             title, header[2], desc, progress])
    # Retain the first and last notices, and updates mentioning the requested work.
    if candidates is not None:
        return hits, ['钉钉仅覆盖当前监听群本地归档，未命中不代表未执行。']
    if len(hits)>45:
        hits.sort(key=lambda x:(-len(terms & keywords(x[1]+' '+x[3]+' '+x[4])),x[2]=='更新'))
        notes.append('钉钉候选较多，已按主题选取45条。')
    notes.append('钉钉仅核对当前监听群本地归档，未命中不能证明未执行。')
    return sorted(hits[:45]), notes


def relevant(title, description, terms):
    common = terms & keywords(title+' '+description)
    return bool(common) and (len(terms)<=3 or len(common)>=2 or bool((terms & keywords(title))-{'切换','电源','电池','交流'}))


def month_notices(tables,actor,item,month,cols,terms):
    code = cols[0]
    start,_ = month_range(month)
    matches = {}
    for day in (start,start-dt.timedelta(days=1)):
        for row in full_rows(tables,actor,item,cols,[(code,'contains',day.strftime('%y%m'))]):
            f = row['fields']
            if not any(_period(f.get(k))==month for k in cols if '时间' in k):
                continue
            title = clean(f.get('名称'),100)
            if not relevant(title,clean(f.get('内容')),terms):
                continue
            matches[row['record_id']] = [format_cell(k,f.get(k)) for k in cols]
    return sorted(matches.values(), key=lambda v:-len(terms & keywords(v[1]+' '+v[6])))


def format_cell(key,v):
    value = clean(v,115)
    if re.search('时间|日期',key):
        from .zhihang_data_sources import _date
        stamp=_date(value)
        if stamp:
            return stamp.strftime('%Y-%m-%d %H:%M:%S')
    return value


def audit_plans(tables,store,actor,month,refs):
    from concurrent.futures import ThreadPoolExecutor
    from .identity_utils import maintenance_plan_period
    catalog = tables.directory_rows()
    source = _table(catalog,'配置年度维护计划','数据源表园区维护底表','年度维护计划')
    fields = ['维护编号','维护总项','维护项目','楼栋','维护周期','维护实施状态','实际开始时间','实际结束时间','计划开始维护时间','计划维护月份']
    rows = full_rows(tables,actor,source,fields,[('计划维护月份','is',str(int(month[5:]))+'月')])
    plans, seen = [],set()
    for row in rows:
        f = row['fields']
        if maintenance_plan_period({'raw_fields':f})[1]!=month:
            continue
        if refs and row['record_id'] not in refs or not refs and text(f.get('维护实施状态')) not in ('未开始','维护中','延期未开始','延迟未开始','进行中'):
            continue
        plans.append([format_cell(k,f.get(k)) for k in fields[:8]])
        seen.add(row['record_id'])
    if not plans or refs and seen!=set(refs):
        raise AssistantError('原计划的授权范围或月份已变化，请重新查询计划清单。',409)
    if len(plans)>15 or not all(p[0] for p in plans) or len({p[0] for p in plans})!=len(plans):
        raise AssistantError('需核对的记录过多或编号不唯一，请按楼栋或项目缩小范围。',409)
    result = {'计划':plans,'月份':month,'提示':[],'sources':[source['name']]}
    terms = set().union(*(keywords(p[1]) for p in plans))
    if not terms:
        raise AssistantError('计划标题缺少可核实的关键词。',409)
    maintenance = ['维保编码','名称','楼栋','实际开始时间','实际结束时间','维保状态','内容','涉及变更']
    change = ['变更编码','名称','楼栋','变更开始时间','变更结束时间','变更状态','内容']
    def collect(name,columns):
        return month_notices(tables,actor,_table(catalog,name),month,columns,terms)
    def change_plans():
        it=_table(catalog,'园区变更底表','数据源表园区变更底表')
        events=full_rows(tables,actor,it,['变更简述','变更楼栋','实际开始时间','实际结束时间','变更进度',
            '变更情况（变更完成或取消后填写）'],[('变更开始年份','contains',month[:4]),
            ('变更开始月份','is',str(int(month[5:])))])
        return it,events
    with ThreadPoolExecutor(max_workers=4) as pool:
        changes=pool.submit(change_plans)
        jobs = {name:pool.submit(collect,name,fields) for name,fields in
                [('通告维保统计表',maintenance),('通告变更统计表',change)]}
        ding = pool.submit(ding_evidence,store,actor,month,terms,set(actor['scopes']))
        for name,job in jobs.items():
            try:
                hits=job.result()
                result[name]=hits[:24]
                result['sources'].append(_table(catalog,name)['name'])
                if len(hits)>24:
                    result['提示'].append(name+'仅展示前24条候选。')
            except Exception:
                result['提示'].append(name+'未完整读取。')
        try:
            result['钉钉'],notes=ding.result()
            result['提示'].extend(notes)
            if result['钉钉']:
                result['sources'].append('钉钉归档')
        except Exception:
            result['提示'].append('钉钉本地归档不可用。')
    if result.get('通告变更统计表'):
        try:
            it,events=changes.result()
            titles={compact(row[1]) for row in result['通告变更统计表']}
            matched=[]
            for record in events:
                f=record['fields']
                title=compact(clean(f.get('变更简述')))
                if not title or title not in titles:
                    continue
                # A similar title alone must not attach a report from another occurrence.
                candidates=[v for v in result['通告变更统计表'] if compact(v[1])==title and
                            any(v[i] and v[i]==format_cell(k,f.get(k)) for i,k in
                                ((3,'实际开始时间'),(4,'实际结束时间')))]
                if len(candidates)==1:
                    matched.append(record)
                else:
                    result['提示'].append('同名变更未核实唯一执行时段，不引用其附件。')
            result['变更底表']=[[format_cell(k,r['fields'].get(k)) for k in
                ['变更简述','变更进度','变更情况（变更完成或取消后填写）','实际结束时间']] for r in matched[:20]]
            result['sources'].append(it['name'])
            # Multi-building jobs need a separate per-building execution check.
            matched.sort(key=lambda r:-len(text(r['fields'].get('变更楼栋'))))
            evidence,notes = resources(tables,actor,it,matched[:3],['总结',*terms,*{p[3] for p in plans}])
            result['关联材料']=evidence
            result['提示'].extend(notes)
        except Exception:
            result['提示'].append('关联变更底表或总结材料未完整取得。')
    return result


def compact(name):
    return re.sub(r'EA\d+|C\d+|机房|[^一-龥A-Za-z0-9]','',name)


def period_points(spec, totals):
    from openclaw_service.assistant.lighthouse_periods import required_months
    return {month:totals[month] for month in sorted(required_months(spec))}


def project_query(tables,store,actor,query,topic=False):
    """Only the private assistant's read bridge may use these scoped projections."""
    if topic or not isinstance(query,dict) or not actor.get('_shared_business_queries'):
        raise AssistantError('仅支持已授权的个人查询。',403)
    action=query.get('action')
    refs=query.get('refs') or []
    if not isinstance(refs,list) or len(refs)>5000 or any(not isinstance(i,str) or len(i)>96 for i in refs):
        raise AssistantError('记录范围无效。')
    if action=='trace':
        from .assistant_graph import trace
        return trace(tables,store,actor,query)
    if action=='audit':
        if not {'maintenance','change'} <= set(actor.get('modules',())):
            raise AssistantError('当前账号没有维护和变更查询权限。',403)
        month=query.get('month','')
        if not isinstance(month,str) or not re.fullmatch(r'20\d{2}-(?:0[1-9]|1[0-2])',month):
            raise AssistantError('月份无效。')
        return audit_plans(tables,store,actor,month,refs)
    if action in ('diagnose','scan'):
        from .assistant_operations import diagnose,scan
        return (diagnose(store, actor, str(query.get('question',''))[:600]) if action=='diagnose'
                else scan(tables, store, actor, str(query.get('question',''))[:600]))
    if action == 'relations':
        from .assistant_relations import relation_query
        return relation_query(tables, actor, query)
    if action=='compare':
        from .assistant_operations import compare_sources
        return compare_sources(tables,actor,query)
    if action=='directory':
        from .assistant_operations import BUSINESS
        labels={tid:(name,aliases) for name,(tid,aliases) in BUSINESS.items()}
        return [{'table_id':r['table_id'],'name':r['name'],'category':r['category'],
                 'domain':labels.get(r['table_id'],('',''))[0],'aliases':labels.get(r['table_id'],('',''))[1]}
                for r in tables.directory_rows()
                if not PRIVATE.search(r['name']+r['category'])]
    item=tables.table(query.get('table_id'))
    if PRIVATE.search(item['name']+item['category']):
        raise AssistantError('此表请通过原业务模块访问。',403)
    meta=tables.read(actor,dict(table_id=item['table_id'],metadata_only=True))
    fields=[k for k in meta['fields'] if allowed_field(k)]
    if action=='schema':
        from .assistant_operations import BUSINESS
        from .assistant_crosscheck import MIRRORS
        domain=next((k for k,(tid,_) in BUSINESS.items() if tid==item['table_id']), '')
        preferred = MIRRORS[domain][2] if domain in MIRRORS else {
            'cabinet':'实际完成时间','risk':'排查时间','zhihang':'计划开始时间','drill':'计划演练时间',
            'inspection':'提交时间'
        }.get(domain)
        if preferred not in fields:
            # Prefer a single business date over created/modified metadata. Never guess between two.
            dates=[k for k in ('统计日期','执行日期','日期','产生时间','发生日期','业务日期') if k in fields]
            if len(dates)==1:
                preferred=dates[0]
        return {'name':item['name'],'fields':fields,**({'date':preferred} if preferred in fields else {})}
    if action!='rows':
        raise AssistantError('未知的查询类型。')
    wanted=query.get('fields')
    if not isinstance(wanted,list) or not 1<=len(wanted)<=35 or any(k not in fields for k in wanted):
        raise AssistantError('字段无效或不可见。',403)
    filters=query.get('filters',[])
    if not isinstance(filters,list) or any(not isinstance(f,list) or len(f)!=3 or f[0] not in fields for f in filters):
        raise AssistantError('筛选条件无效。')
    from .assistant_operations import indexed_rows
    projection = wanted
    series = []
    if 'verify' in query:
        from .assistant_crosscheck import crosscheck
        extra = crosscheck(tables,store,actor,item,None,fields,query['verify'],series=series)
        projection = list(dict.fromkeys(wanted + extra))
    # Inspect only trusted columns from the same scoped, filtered query.
    watch = bool(query.get('analysis') and not (query.get('verify') or {}).get('period_only')
                 and re.search('维护底表|变更底表|维保统计表|设备检修统计表|采购|库存',item['name']))
    if watch:
        extras = [k for k in fields if k in ('楼栋','维护编号','工单号','检修编号','维护实施状态','变更进度',
            '维保状态','检修状态','采购状态','状态','计划结束时间','计划延时结束时间','计划结束维护时间',
            '计划结束日期（阿里）','实际开始时间','实际结束时间','剩余库存','安全库存','库存数量')]
        projection=list(dict.fromkeys(projection+extras))[:35]
    try:
        opts=query.get('verify') or {}
        analysis=query.get('analysis') or {}
        if (opts.get('periods') and opts.get('period_only') is True and not refs and
                not any(opts.get(k) for k in ('focus','target','ding','compare')) and
                not query.get('related') and not query.get('attachments') and
                isinstance(analysis,dict) and analysis.get('op')=='count' and
                not any(analysis.get(k) for k in ('group','column','date','end')) and
                wanted==[opts.get('date')]):
            from .assistant_operations import period_counts
            from openclaw_service.assistant.lighthouse_periods import describe, summarize
            date=opts['date']
            totals,receipt=period_counts(tables,actor,item,date,filters,query.get('refresh') is True,
                                         meta.get('schema_observed_at'),indexed_rows)
            months=opts['periods']['months']
            notes=[f'按{date}统计 {describe(months)}。'+
                   (f'筛选范围内另有 {totals[""]} 条日期无法归月。' if totals[''] else '')]
            lines=summarize([],opts['periods'],analysis,date,format_cell,counts=totals)
            return dict(name=item['name'],items=[],notes=notes,links=[],receipt=receipt,
                        analysis=lines,total=sum(totals[m] for m in months),
                        points=period_points(opts['periods'],totals))
        rows,receipt=indexed_rows(tables,actor,item,projection,filters,query.get('refresh') is True,refs)
    except AssistantError as exc:
        if 'verify' not in query or refs or exc.status not in (502,503,504):
            raise
        from .assistant_crosscheck import alternate_numbers
        notes = alternate_numbers(tables,actor,item,filters)
        if not notes:
            raise
        return dict(name=item['name'],items=[],notes=['原表未读完，数量未知。',*notes],links=[],unavailable=True)
    if refs:
        wanted_ids=set(refs)
        rows=[r for r in rows if r['record_id'] in wanted_ids]
        if not filters and len(rows)!=len(wanted_ids):
            raise AssistantError('原记录已变更或超出授权范围，请重新查询。',409)
    notes = []
    if 'verify' in query:
        no_hits=not rows
        rows,notes = crosscheck(tables,store,actor,item,rows,fields,query['verify'],refresh=query.get('refresh') is True,series=series)
        if no_hits and not refs:
            from .assistant_crosscheck import alternate_numbers
            notes.extend(alternate_numbers(tables,actor,item,filters))
    if watch and rows and len(projection) < 35:
        from .assistant_operations import inspect_records
        counts, hits=inspect_records(item['name'],rows,dt.datetime.now(TZ))
        if counts:
            notes.append('同时发现待复核项 · '+'，'.join(f'{k} {n}' for k,n in counts.items()))
            notes.extend(hits[:3])
    data={'name':item['name'],'items':[], 'notes':notes, 'links':[], 'receipt':receipt}
    if len(rows)>5000 and not query.get('analysis'):
        raise AssistantError('明细超过5000条，请按月份或楼栋缩小范围，或改用汇总统计。',409)
    for row in rows:
        data['items'].append([row['record_id'],[format_cell(k,row['fields'].get(k)) for k in wanted]])
    period_spec = (query.get('verify') or {}).get('periods')
    if query.get('analysis') and (rows or period_spec):
        from openclaw_service.assistant.lighthouse_analytics import OPS, analyze
        from openclaw_service.assistant.lighthouse_project import statistics
        spec=query['analysis']
        if not isinstance(spec,dict) or any(v and v not in wanted for v in
                [spec.get('group'),spec.get('column'),spec.get('date'),spec.get('end')]):
            raise AssistantError('统计列不在授权字段范围。',403)
        op=spec.get('op')
        if period_spec:
            from openclaw_service.assistant.lighthouse_periods import summarize
            date=query['verify'].get('date')
            if not date or date not in fields:
                raise AssistantError('分期统计时间列无效。',403)
            lines=summarize(series,period_spec,spec,date,format_cell)
            if op=='count' and not spec.get('column'):
                totals=Counter(format_cell(date,r['fields'].get(date))[:7] for r in series)
                data['points']=period_points(period_spec, totals)
            data.update(total=len(rows),analysis=lines,items=[])
            return data
        if op in OPS:
            lines=analyze([dict(zip(wanted,values)) for _,values in data['items']],op,
                metric=spec.get('column',''),group=spec.get('group',''),date=spec.get('date',''),
                end=spec.get('end',''),period=spec.get('period',''),top=spec.get('top',10))
        elif op in ('sum','average','min','max','count'):
            lines=statistics(wanted,data['items'],op,spec.get('column',''),spec.get('group',''))
        else:
            raise AssistantError('统计方法不受支持。')
        if not spec.get('column') and op in ('rank','count') and spec.get('group'):
            i=wanted.index(spec['group'])
            groups=Counter(v[i] or '未填' for _,v in data['items'])
            data['groups']={k:n for k,n in groups.most_common(min(12, spec.get('top') or 10))}
        if not spec.get('column') and op in ('trend','mom','yoy') and spec.get('date'):
            from openclaw_service.assistant.lighthouse_analytics import _parse_dt
            i=wanted.index(spec['date'])
            totals=Counter(d.strftime('%Y-%m') for _,v in data['items'] if (d:=_parse_dt(v[i])))
            if op=='trend':
                data['points']={k:totals[k] for k in sorted(totals)[-12:]}
            elif re.fullmatch(r'20\d\d-(0[1-9]|1[0-2])', spec.get('period','')):
                now=spec['period']
                y,m=map(int,now.split('-'))
                old=f'{y-1:04d}-{m:02d}' if op=='yoy' else f'{y-1}-12' if m==1 else f'{y}-{m-1:02d}'
                data['points']={k:totals.get(k) for k in (old,now)}
        data.update(total=len(rows),analysis=lines[:60],items=[[r['record_id'],[]] for r in rows] if len(rows)<=5000 else [])
        if len(lines)>60:
            data['notes'].append('已统计全部匹配记录，仅显示前60行。')
    elif len(rows)>12:
        data['items'][12:]=[[r['record_id'],[]] for r in rows[12:]]
    if query.get('related') or query.get('attachments'):
        data['links'],notes=resources(tables,actor,item,rows,wanted,
            related=True,attachments=bool(query.get('attachments')))
        data['notes'].extend(notes)
    return data
