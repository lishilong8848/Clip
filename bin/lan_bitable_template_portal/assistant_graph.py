"""Follow verified directed edges only. All endpoints must survive the same visibility filter."""
import re
from concurrent.futures import ThreadPoolExecutor
from openclaw_service.assistant.lighthouse_ai import AssistantError
from openclaw_service.assistant.lighthouse_people_stats import building_codes
from .assistant_evidence import allowed_field, format_cell, clean, PRIVATE, FLOORS
from .assistant_monthly_tables import text
from .assistant_operations import BUSINESS, indexed_rows
from .assistant_shared_read import original_actor
from .module_access import profession_visible

COLS={
    'event':('事件发生时间','事件编号','事件状态','检修进度'),
    'repair':('关联事件单-L','关联事件单','维修单号','当前维修进度'),
    'repair_notice':('维修汇总记录ID-L','实际开始时间','实际结束时间','检修状态'),
    'follow':('维修汇总记录ID-L','维修进度','创建时间'),
}
LABEL={'event':'事件','repair':'维修项目','repair_notice':'检修通告','follow':'维修跟进'}
REF=re.compile(r'rec[a-zA-Z0-9_-]{1,125}')


def floor(row):
    return set().union(*(building_codes(text(v)) for k,v in row['fields'].items() if k in FLOORS))


def link(row,kind):
    # A text field can contain more than one reference. Do not pick the first one.
    values={text(row['fields'].get(k)).strip() for k in COLS[kind][:2 if kind=='repair' else 1]}-{''}
    if len(values)==1:
        v=values.pop()
        if REF.fullmatch(v):
            return v


def read_graph(tables,actor,refresh):
    def one(kind):
        try:
            item=tables.table(BUSINESS[kind][0])
            if PRIVATE.search(item['category']+item['name']):
                return
            meta=tables.read(actor,dict(table_id=item['table_id'],metadata_only=True))
            fields=[k for k in COLS[kind] if k in meta['fields'] and allowed_field(k)]
            if not set(fields).intersection(COLS[kind][:2 if kind=='repair' else 1]):
                return
            rows,receipt=indexed_rows(tables,actor,item,fields,[],refresh)
            return rows,item['name'],receipt.get('observed','')
        except (AssistantError,KeyError,ValueError,OSError,TimeoutError):
            return
    with ThreadPoolExecutor(max_workers=3) as pool:
        return dict(zip(COLS,pool.map(one,COLS)))


def trace(tables,store,actor,query):
    months=query.get('months') or []
    if not isinstance(months,list) or not 1<=len(months)<=120 or not all(
            isinstance(x,str) and re.fullmatch(r'20\d\d-(0[1-9]|1[0-2])',x) for x in months):
        raise AssistantError('请指定要核对的事件发生月份。',400)
    if 'links' not in actor.get('modules',()):
        raise AssistantError('当前账号没有多维表查询权限。',403)
    results=read_graph(tables,actor,query.get('refresh') is True)
    sources=[r[1] for r in results.values() if r]
    rows={k:r[0] if r else [] for k,r in results.items()}
    lines=['按事件发生月追溯 · '+'、'.join(months[:3])+('等'+str(len(months))+'个月' if len(months)>3 else '')+
           ' · '+'、'.join('110站' if x=='110' else x+'楼' for x in actor['scopes'])]
    for k,r in results.items():
        if r is None:
            lines.append(LABEL[k]+'的来源或关联字段未能完整读取，不能判断该环节。')
    if not results['event'] or not results['repair']:
        return dict(lines=lines,sources=sources)
    events={r['record_id']:r for r in rows['event']
            if format_cell('事件发生时间',r['fields'].get('事件发生时间'))[:7] in months}
    ref=query.get('reference','')
    if ref:
        if not isinstance(ref,str) or not re.fullmatch(r'SJ\d{6}-\d+|20\d{6}-\d+',ref):
            raise AssistantError('请提供完整的业务编号。',409)
        key='事件编号' if ref.startswith('SJ') else '维修单号'
        pool=events.values() if key=='事件编号' else rows['repair']
        hits=[row for row in pool if text(row['fields'].get(key)).upper()==ref]
        if len(hits)!=1:
            return dict(lines=lines+['所选范围内未唯一匹配该编号，请核对事件发生月份和楼栋。'],sources=sources)
        eid=hits[0]['record_id'] if key=='事件编号' else link(hits[0],'repair')
        if eid not in events:
            return dict(lines=lines+['指定维修单未关联到所选月份内的可见事件，请核对发生月份。'],sources=sources)
        events={eid:events[eid]}
        if key=='维修单号':
            rows['repair']=hits
        lines.append(key+' '+ref)
    repairs={r['record_id']:r for r in rows['repair'] if link(r,'repair') in events}
    parents={k:link(v,'repair') for k,v in repairs.items()}
    lines.append(f'事件 {len(events)} 条，按原记录编号关联到维修项目的事件 {len(set(parents.values()))} 条，涉及 {len(repairs)} 个项目。')
    children={}
    for kind in ('repair_notice','follow'):
        children[kind]={r['record_id']:link(r,kind) for r in rows[kind] if link(r,kind) in repairs}
        if results[kind]:
            ids=children[kind]
            lines.append(f'{LABEL[kind]} {len(ids)} 条，覆盖 {len(set(ids.values()))} 个关联项目。')
    uncovered=set()
    if results['repair_notice']:
        uncovered=set(repairs)-set(children['repair_notice'].values())
        if uncovered:
            lines.append(f'{len(uncovered)} 个项目未找到直接关联的检修通告，需核实是否应发。')
    original=original_actor(actor)
    scopes=set(original.get('scopes',())) & set(actor['scopes'])
    visible=('repair_management' in original.get('modules',()) and scopes and results['follow']
             and '_parts_professions' in actor and hasattr(store,'list_documents'))
    docs={k:set() for k in ('purchase','inbound','outbound')}
    seen=set()
    for rid in repairs if visible else ():
        building=floor(repairs[rid])
        if len(building)!=1 or not building<=scopes:
            continue
        for ns in ('repair_part_consumption','repair_part_links'):
            for d in store.list_documents(ns,key_prefix=rid+':'):
                p=d['payload']
                if (p.get('repairId')!=rid or p.get('scope') not in building
                        or not profession_visible(actor['_parts_professions'],p.get('specialty'))
                        or children['follow'].get(p.get('followupId'))!=rid):
                    continue
                seen.add(rid)
                for k,val in (p.get('documents') or {'outbound':p.get('outbound')}).items():
                    if k in docs and isinstance(val,str) and REF.fullmatch(val):
                        docs[k].add(val)
    if seen:
        sources.append('本地备件单据索引')
        lines.append('本地备件关联凭证（按单据去重） · '+'，'.join(label+(
            f' {len(docs[key])} 张' if docs[key] else '待核实')
            for label,key in [('采购','purchase'),('入库','inbound'),('出库','outbound')]))
        lines.append('单据关联仅代表已有凭证，不代表审批完成或实时库存余额。')
    else:
        lines.append('当前可核对范围没有匹配的备件凭证，采购、入库、出库和库存余额均待核实。')
    if query.get('details'):
        for rid in sorted(repairs,key=lambda k:(k not in uncovered,k))[:12]:
            event=events[parents[rid]]['fields']
            code=clean(event.get('事件编号'),40) or '未填编号'
            ticket=clean(repairs[rid]['fields'].get('维修单号'),40) or '未填单号'
            lines.append(f'事件 {code} → 维修 {ticket} · '+ '，'.join(LABEL[k]+(
                str(sum(v==rid for v in ids.values()))+' 条' if results[k] else '待核实') for k,ids in children.items()))
        if len(repairs)>12:
            lines.append('仅列前 12 个项目，未见通告的排在前面。')
    return dict(lines=lines,sources=sources)
