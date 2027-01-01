"""Resolve a read request without carrying old object IDs into a different business scope."""
import copy
import json
import datetime as dt
import hashlib
import re
import time

from .lighthouse_ai import AssistantError, safe_text
from .lighthouse_monthly import TZ, METRICS, metric_followup
from .lighthouse_queries import read_filter

DOMAINS = {
    'training':'培训|考核|签到|考试成绩', 'drill':'演练', 'risk':'风险排查|隐患排查|专项排查',
    'inspection':'巡检', 'maintenance':'维保|维护', 'change':'变更', 'repair':'检修|维修',
    'event':'事件|告警', 'cabinet':'上下电|机柜', 'stock':'库存|盘点|出库|入库|采购|备件',
    'learning':'学练|题库', 'handover':'交接班', 'watch':'值守|排班',
}
FLOOR=re.compile(r'(?<![A-Z0-9])(?:[A-EH][栋楼]|110站)|全园区|全部楼栋|各楼栋|所有楼栋',re.I)
PERIOD=re.compile(r'上个月|上月|本月|这个月|当月|(?:20\d\d年)?(?:1[0-2]|0?[1-9])月')
CONTINUE=re.compile(r'刚才|继续|上面|之前|这(?:[几两些项条个笔批]|[一二三四五六七八九十\d]+)|其中|对应|剩下|分别|再按|只看|换成|改看|再看|那.*呢|重查|重新核对|还有哪些|上个月|上月')
BREAK=re.compile('重新开始|重新查询全部|换个问题|另一个问题|清空筛选|重新查全部')
FLOOR_FIELDS={'楼栋','所属楼栋','机楼','机房楼','所属机楼','楼宇','实施区域','变更楼栋','建筑名称','所属数据中心/楼栋-使用'}
ANALYTIC=re.compile('同比|环比|趋势|逐月|按月|排名|排行|重复|平均耗时|平均时长|平均用时|平均维修时间|平均处理时间|最多的|前[一二三四五六七八九十0-9]+名')
FEEDBACK=re.compile(r'^(回答正确|回答不准确|数据遗漏|重新核对|补充依据|查看纠错|确认纠错|驳回纠错|继续上次查询|清除查询记忆)(?:[ ：:]+(.*))?[。！]?$')
def domains(text):
    return {key for key,pattern in DOMAINS.items() if re.search(pattern,text)}


def data_followup(question, previous):
    """Only reuse a successful read in the current authorized conversation."""
    from .lighthouse_queries import business_domains, query_refinement, read_only_question
    from .lighthouse_ai import is_business_query
    from .lighthouse_periods import TIME
    if (not previous or previous.get('status') != 'completed' or len(question) > 240
            or previous.get('submitted_file_ids',previous.get('file_ids'))
            or any(previous.get(k) for k in ('plan', 'commands', '_private_request', 'clarification'))
            or not (previous.get('_monthly_query') or previous.get('_project_query') or
                    previous.get('sources') and (business_domains(previous.get('question',''))
                                                 or is_business_query(previous.get('question',''))))
            or BREAK.search(question) or not read_only_question(question)
            or re.search('发布|提交|撤回|回退|写入|转发|推送|发群|发给|新建|新增|设置|提醒我|帮我完成', question)):
        return False
    return bool(query_refinement(question) or CONTINUE.search(question) or TIME.search(question)
                or PERIOD.search(question) or FLOOR.search(question) or ANALYTIC.search(question)
                or re.search(r'呢[?？。!！]*$|^(?:按|再按|分|各|分别|仅|那|改看|列出|展开|明细|详情|合计|总计|换成|去掉|不限)', question))


def reporting_month(question, default=''):
    at = dt.datetime.now(TZ).date().replace(day=1)
    matches = list(PERIOD.finditer(question))
    if not matches:
        return default or at.strftime('%Y-%m')
    explicit=[m for m in matches if m[0][0].isdigit()]
    name = (explicit[0] if explicit else matches[-1])[0]
    if name in ('上月','上个月'):
        return (at-dt.timedelta(days=1)).strftime('%Y-%m')
    values = re.findall(r'\d+',name)
    if values:
        return f'{values[0] if len(values)==2 else at.year}-{int(values[-1]):02d}'
    return at.strftime('%Y-%m')


def follow_month(question, previous):
    if not previous or previous.get('status')!='completed':
        return None
    short = metric_followup(question, previous)
    if short:
        return short
    old=previous.get('_monthly_query')
    if not old or re.search('通告|钉钉|台账|证据|漏同步|附件|关联|报告|明细表|多维表|原因|排名|同比|环比|趋势|巡检',question):
        return None
    topics=domains(question)
    if topics-set(METRICS) or not (CONTINUE.search(question) or read_filter(question) or FLOOR.search(question) or PERIOD.search(question)):
        return None
    if not topics and not re.search('上月|上个月|这|其中|按楼|哪些|完成|楼|站|栋',question):
        return None
    metrics=[k for k in METRICS if k in topics] or old['metrics']
    if '按班组' in question and metrics!=['drill']:
        return None
    if topics=={'maintenance'} and 'maintenance' in old['metrics'] and not PERIOD.search(question) and not FLOOR.search(question):
        return None
    return dict(month=reporting_month(question,old['month']),metrics=metrics,
                by_building=bool(re.search('按楼|各楼|每栋|分别',question)))


def merge_query(state, question, filters, scopes):
    """Replace changed dimensions. '其中' intersects the previously authorized result."""
    old=state.get('filters',[])
    old_scopes=state.get('scopes',[])
    moving=bool(FLOOR.search(question) or read_filter(question) and read_filter(question)['floor'])
    changed=bool(moving and (not old_scopes or set(scopes)!=set(old_scopes)))
    date=bool(PERIOD.search(question) or re.search('昨天|今天|上周|本周|上季度|去年|今年',question))
    replacements={f[0] for f in filters if len(f)==3}
    if moving:
        replacements.update(FLOOR_FIELDS)
    if date or re.search('同比|环比|趋势',question):
        replacements.update(f[0] for f in old if re.search('年|月|日期|时间',f[0]))
    retained=[f for f in old if f[0] not in replacements]
    combined=retained+[f for f in filters if f not in retained]
    if any(f not in combined for f in old) or date or changed or BREAK.search(question) or re.search('同比|环比|趋势',question):
        return combined,[]
    return combined,state.get('refs',[])


def memory_key(actor):
    identity=hashlib.sha256(actor['id'].encode()).hexdigest()
    return 'read-continuity:'+identity


def remember(store,actor,turn):
    state=turn.get('_project_query')
    if not state or state.get('kind') == 'inquiry' or turn.get('feishu_topic') or actor.get('_feishu_topic') or actor.get('_scheduled_task'):
        return
    if any(re.search(r'密钥|密码|地址|工号|账号|姓名|用户|电话|个人|提交人|员工|联系人|邮箱|责任人|手机号|人员|姓名|口令|接收人|[a-z]+_id',str(f[0]),re.I)
           for f in state.get('filters',[])):
        return
    # Shared across the same authenticated account only. No answers, raw rows, files or grants.
    allowed=('kind','table_id','month','months','details','reference','fields','filters','scopes','op','group','column','date','end','period','domain')
    data={k:state[k] for k in allowed if k in state}
    store.put_document('lighthouse_ai',memory_key(actor),{'time':time.time(),'state':data})


def resume(store,actor):
    data=store.get_document('lighthouse_ai',memory_key(actor)) or {}
    if not data.get('state') or not 0<=time.time()-data.get('time',0)<=86400:
        raise AssistantError('没有最近一天可继续的个人查询，请重新指定业务。',409)
    state=copy.deepcopy(data['state'])
    if set(state.get('scopes',()))-set(actor['scopes']):
        raise AssistantError('楼栋权限已变化，不能沿用原查询。',403)
    return state


def review_command(store,actor,turn,previous):
    """Corrections are never executed or promoted to facts based on user feedback."""
    m=FEEDBACK.fullmatch(turn['question'].strip())
    if not m:
        return None
    cmd,detail=m[1],(m[2] or '').strip()
    if cmd=='清除查询记忆':
        store.delete_document('lighthouse_ai',memory_key(actor))
        return '已清除跨端查询记忆。'
    admin=actor.get('_business_write_access',actor).get('is_admin')
    if cmd in ('查看纠错','确认纠错','驳回纠错'):
        if not admin:
            raise AssistantError('只有管理员可以审核纠错。',403)
        if cmd=='查看纠错':
            entries=store.list_documents('lighthouse_ai',key_prefix='answer-review:')
            return '\n'.join([f"{x['payload']['id']} · {x['payload']['label']} · {x['payload']['note'] or '未附说明'}"
                for x in entries if x['payload']['status']=='pending'][-20:]) or '暂时没有待审核的反馈。'
        if not re.fullmatch('[a-f0-9]{12}',detail):
            raise AssistantError('请提供要审核的反馈编号。')
        key='answer-review:'+detail
        entry=store.get_document('lighthouse_ai',key)
        if not entry or entry['status']!='pending':
            raise AssistantError('反馈不存在或已经处理。',409)
        entry['status']='approved' if cmd=='确认纠错' else 'rejected'
        if entry['status']=='approved' and entry.get('alias'):
            store.put_document('lighthouse_ai','source-alias:'+entry['alias'],{'table_id':entry['table_id']})
        store.put_document('lighthouse_ai',key,entry)
        return '已审核反馈 '+detail+('，别名将在后续授权查询中使用。' if entry.get('alias') and entry['status']=='approved' else '。')
    if not previous or previous.get('status')!='completed':
        return '请先在当前会话完成一次查询。'
    if cmd in ('重新核对','继续上次查询'):
        return None
    target=previous.get('_feedback_target') or {'operation_id':previous['operation_id'],
        'table_id':(previous.get('_project_query') or {}).get('table_id','')}
    identity=hashlib.sha256(json.dumps([actor['id'],target['operation_id'],turn['operation_id']],ensure_ascii=False).encode()).hexdigest()[:12]
    alias=re.fullmatch(r'别名[ ：:]+([一-龥A-Za-z0-9]{2,24})',detail)
    if alias and not target['table_id']:
        return '该回答没有唯一来源表，无法提交表别名。'
    key='answer-review:'+identity
    if not store.get_document('lighthouse_ai',key):
        store.put_document('lighthouse_ai',key,{'id':identity,'label':cmd,'time':time.time(),
            'note':safe_text(detail,limit=220),'alias':alias[1] if alias else '',**target,
            'status':'positive' if cmd=='回答正确' else 'pending'})
    return '反馈已记录，编号 '+identity+'。'+('需管理员审核后才可采用。' if cmd!='回答正确' else '')
