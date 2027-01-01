"""Validated rules used by both the simulator and the automatic first notice."""
import hashlib
import json
import math
import re
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from string import Formatter

from upload_event_module.config import SPECIALTY_OPTIONS, EVENT_SOURCE_OPTIONS, EVENT_LEVEL_OPTIONS

SCOPES = ('A', 'B', 'C', 'D', 'E', 'H', '110')
LEVELS = tuple(v for v in EVENT_LEVEL_OPTIONS if re.fullmatch('[IE][0-4]', v))
SOURCES = tuple(v for v in EVENT_SOURCE_OPTIONS if v != '/')
SPECIALTIES = tuple(v for v in SPECIALTY_OPTIONS if v != '/')
LOCAL = timezone(timedelta(hours=8))
LABELS = {1: '紧急', 2: '严重', 3: '重要', 4: '次要', 5: '预警'}
DEFAULT = {
    'id': 'initial_bms', 'name': '动环告警首报',
    'body': '【事件通告】状态：新增\n【标题】EA118机房{楼栋}楼{事件等级}级事件通报\n'
            '【来源】{来源}\n【时间】{时间}\n【概述】{监控对象} {告警内容}\n'
            '【影响】影响范围待现场核实\n【进展】1、已收到告警，待值班人员核查。'
}
FIELDS = {'楼栋','测点','监控对象','告警内容','告警等级','触发值','时间','专业','事件等级','来源'}


def digest(*parts):
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def code(value):
    if not isinstance(value, str) or not re.fullmatch(r'[a-zA-Z0-9_-]{8,64}', value):
        raise ValueError('配置编号无效。')
    return value


def plain(value, limit, required=True):
    if not isinstance(value, str) or len(value) > limit or (required and not value.strip()) or '\0' in value:
        raise ValueError('请核对必填文字和长度。')
    return value.strip()


def template(raw):
    if not isinstance(raw, dict):
        raise ValueError('模板格式无效。')
    body = plain(raw.get('body'), 4000)
    try:
        for _, field, fmt, conversion in Formatter().parse(body):
            if field is not None and (field not in FIELDS or fmt or conversion):
                raise ValueError
    except ValueError:
        raise ValueError('模板中有不支持的占位符。') from None
    labels = ['事件通告', '标题', '来源', '时间', '概述', '影响', '进展']
    if (re.findall(r'【([^】\r\n]+)】', body) != labels or
            not re.match(r'^【事件通告】\s*状态[：:]\s*新增\s*\n', body)):
        raise ValueError('请按新增事件首条格式填写标题、来源、时间、概述、影响和进展。')
    sections = re.split('【[^】]+】', body)
    if (any(not section.strip() for section in sections[1:]) or
            not all(item in sections[2] for item in ('{楼栋}', '{事件等级}')) or
            '{时间}' not in sections[4] or '{告警内容}' not in sections[5]):
        raise ValueError('标题需包含楼栋和事件等级，时间及概述需包含对应占位符。')
    result = {'id': code(raw.get('id')), 'name': plain(raw.get('name'), 80), 'body': body}
    scopes = raw.get('scopes', [])
    if not isinstance(scopes, list) or any(s not in SCOPES for s in scopes):
        raise ValueError('模板楼栋无效。')
    if scopes:
        result['scopes'] = sorted(set(scopes))
    return result


def check_template(r, tpl):
    if r['template_id'] != tpl['id'] or set(r['scopes']) - set(tpl.get('scopes', SCOPES)):
        raise ValueError(f'请为“{r["name"]}”选择适用于该楼栋的首报模板。')


def extract_first(body):
    """Keep the writing style of an issued first notice without inheriting its device or incident."""
    if not isinstance(body, str) or len(body) > 15000:
        return None
    parts = re.split(r'【([^】\r\n]+)】', body.strip())
    if parts[1::2] != ['事件通告','标题','来源','时间','概述','影响','进展']:
        return None
    status, title, source, _, summary, impact, progress = (' '.join(s.split()) for s in parts[2::2])
    if not re.fullmatch(r'状态\s*[：:]\s*(?:新增|开始)', status):
        return None
    buildings = re.findall(r'[ABCDEH]楼|110站', title)
    grade = r'[IE][0-4](?=\s*(?:级|事件|通报|$))'
    if len(buildings) != 1 or len(re.findall(grade, title)) != 1:
        return None
    scope = buildings[0][:-1]
    title_format = re.sub(grade, '{事件等级}', title.replace(buildings[0], '{楼栋}楼'))
    prefix = 'BMS报 ' if summary.upper().startswith('BMS报') else ''
    # Old impact/progress describe facts about one event, so reuse requires an explicit choice.
    text = '\n'.join(['【事件通告】状态：新增', '【标题】'+title_format, '【来源】{来源}', '【时间】{时间}',
                      '【概述】'+prefix+'{监控对象} {告警内容}', '【影响】影响范围待现场核实',
                      '【进展】1、已收到告警，待值班人员核查。'])
    try:
        template({'id':'from_sent', 'name':'历史首报', 'body':text})
    except ValueError:
        return None
    return dict(scope=scope, title=title[:160], source=source[:80], summary=summary[:140], body=text,
                impact=impact, progress=progress)


def condition(raw, name, mode):
    limit = 1024 if name == 'point' else 3000
    if mode in ('exact', 'contains'):
        return plain(raw.get(name, ''), limit, False)
    values = plain(raw.get(name, ''), 104000).splitlines()
    lines = list(dict.fromkeys(line.strip() for line in values if line.strip()))
    if mode == 'list':
        if len(lines) > 100 or any(len(line) > limit for line in lines):
            raise ValueError('每条规则最多选 100 个完整测点，每个不超过 1024 字。')
    elif len(lines) > 60 or any(len(line) > 160 for line in lines):
        raise ValueError('每项最多 60 个关键词，每个不超过 160 字。')
    return '\n'.join(lines)


def rule(raw):
    if not isinstance(raw, dict):
        raise ValueError('规则格式无效。')
    result = {'id': code(raw.get('id')), 'template_id': code(raw.get('template_id')),
              'name': plain(raw.get('name'), 80), 'recover_mode':raw.get('recover_mode','active')}
    if result['recover_mode'] not in ('active','recovered','all'):
        raise ValueError('告警恢复状态无效。')
    for key, choices in (('point_mode', ('exact', 'contains', 'any', 'all', 'list')),
                         ('content_mode', ('exact', 'contains', 'any', 'all')),
                         ('mode', ('trial','off','auto')), ('specialty', SPECIALTIES),
                         ('level', LEVELS), ('event_source', SOURCES)):
        if raw.get(key) not in choices:
            raise ValueError('请核对匹配方式、专业、等级、来源和启用状态。')
        result[key] = raw[key]
    for key, choices in (('scopes', SCOPES), ('alarm_levels', tuple(range(0, 6)))):
        values = raw.get(key)
        if not isinstance(values, list) or any(type(v) is not type(choices[0]) or v not in choices for v in values):
            raise ValueError('请选择支持的楼栋及告警等级。')
        result[key] = sorted(set(values))
    if not result['scopes']:
        raise ValueError('至少选择一栋楼。')
    if result['point_mode'] == 'list' and len(result['scopes']) != 1:
        raise ValueError('批量选择测点时请指定一个楼栋。')
    for name in ('point', 'content'):
        result[name] = condition(raw, name, result[name+'_mode'])
    if not (result['point'] or result['content']):
        raise ValueError('请指定测点或告警内容，防止整楼误发。')
    if not isinstance(raw.get('exclude'), list) or len(raw['exclude']) > 60:
        raise ValueError('请核对排除关键词。')
    result['exclude'] = [plain(item, 160) for item in raw['exclude']]
    priority = raw.get('priority')
    if type(priority) is not int or not 1 <= priority <= 999:
        raise ValueError('优先级须为 1 到 999 的整数。')
    return {**result, 'priority': priority}


def normalize(value):
    return ' '.join(value.split()).casefold()


@lru_cache(maxsize=256)
def _terms(value):
    return frozenset(normalize(s) for s in value.splitlines() if s.strip())


def _matches_field(mode, value, text):
    actual = normalize(text)
    if mode in ('contains', 'exact'):
        return normalize(value) in actual if mode == 'contains' else normalize(value) == actual
    terms = _terms(value)
    if mode == 'list':
        return actual in terms
    if mode == 'all':
        return bool(terms) and all(term in actual for term in terms)
    return mode == 'any' and any(term in actual for term in terms)


def mismatch(r, row):
    if row['scope'] not in r['scopes']:
        return '楼栋不符'
    if r['alarm_levels'] and row['level'] not in r['alarm_levels']:
        return '告警等级不符'
    if r.get('recover_mode','active') not in ('all', 'recovered' if row['is_recover'] else 'active'):
        return '恢复状态不符'
    for name, label in (('point','测点'), ('content','告警内容')):
        if r[name] and not _matches_field(r[name+'_mode'], r[name], row[name]):
            return label + '不符'
    if r['exclude']:
        text = normalize(row['point'] + ' ' + row['content'])
        if any(normalize(term) in text for term in r['exclude']):
            return '命中排除词'
    return ''


def matches(r, row):
    return not mismatch(r, row)


def winning_rule(hits, templates):
    best = min(hits, key=lambda rule: rule['priority'])
    def outcome(rule):
        return rule['specialty'], rule['level'], rule['event_source'], templates[rule['template_id']]['body']
    conflict = any(other['priority'] == best['priority'] and outcome(other) != outcome(best) for other in hits)
    return best, conflict


def render(r, tpl, row):
    values = {'楼栋': row['scope'], '测点': row['point'], '监控对象': row['point'].rstrip('/').split('/')[-1].strip(),
              '告警内容': row['content'], '告警等级': LABELS.get(row['level'], '无级别'),
              '时间': datetime.fromtimestamp(row['time'], LOCAL).strftime('%Y年%m月%d日 %H:%M'),
              '触发值': row['trigger_value'], '专业': r['specialty'], '事件等级': r['level'], '来源': r['event_source']}
    for _, name, _, _ in Formatter().parse(tpl['body']):
        if name and not values.get(name):
            raise ValueError('缺少模板所需的' + name + '，请核对。')
    body = tpl['body'].replace('{楼栋}楼', '110站' if row['scope'] == '110' else '{楼栋}楼')
    text = body.format_map(values)
    if len(text.encode('utf-8')) > 15000 or re.search(r'【|】|[\r\n]', row['point']+row['content']+row['trigger_value']):
        raise ValueError('告警原文含分段符或长度超限，请人工核对。')
    return text


def snapshot(payload, now):
    if not isinstance(payload, dict) or type(payload.get('version')) is not int:
        raise ValueError('告警数据版本无效。')
    historical = payload['version']==2 and payload.get('collection_issue')=='month_pending'
    if not historical and (payload['version'] != 1 or 'collection_issue' in payload):
        raise ValueError('告警数据版本无效。')
    scope, source = payload.get('scope'), payload.get('source')
    if scope not in SCOPES or not isinstance(source, str) or not re.fullmatch('[a-zA-Z0-9_-]{1,48}', source):
        raise ValueError('站点或楼栋无效。')
    stamp = payload.get('sampled_at')
    if type(stamp) not in (int,float) or not now - 60 <= stamp <= now + 10:
        raise ValueError('采集时间已过期或时钟不一致。')
    rows = payload.get('rows')
    if not isinstance(rows, list) or len(rows) > 10:
        raise ValueError('一次仅接受一个楼栋最近十条未屏蔽告警。')
    result = {}
    for raw in rows:
        if not isinstance(raw, dict) or raw.get('masked', 0) != 0:
            raise ValueError('告警已屏蔽或格式不完整。')
        identity, table = plain(raw.get('id'), 128), plain(raw.get('table'), 80)
        if not re.fullmatch('[a-zA-Z0-9_]+', table):
            raise ValueError('告警来源表无效。')
        when, level, recovered = raw.get('time'), raw.get('level'), raw.get('is_recover')
        if (type(when) not in (int,float) or not 0 < when <= stamp + 10 or not math.isfinite(when)
                or type(level) is not int or level not in range(6)
                or type(recovered) is not int or recovered not in (0,1)):
            raise ValueError('告警时间、等级或恢复状态异常。')
        key = digest(scope, table, identity)
        if key in result:
            raise ValueError('告警唯一编号重复，请核对来源。')
        result[key] = dict(key=key, id=identity, scope=scope, table=table, time=when, level=level,
                           is_recover=recovered, point=plain(raw.get('point'), 1024),
                           content=plain(raw.get('content'), 3000),
                           trigger_value=plain(raw.get('trigger_value',''), 120, False))
        if 'recover_time' in raw:
            recovery = raw['recover_time']
            if type(recovery) not in (int,float) or not when <= recovery <= stamp + 10:
                result[key]['recovery_mismatch'] = True
            else:
                result[key]['recover_time'] = recovery
                if not recovered:
                    result[key]['recovery_mismatch'] = True
    return source, scope, stamp, sorted(result.values(), key=lambda row: (row['time'],row['id']), reverse=True)
