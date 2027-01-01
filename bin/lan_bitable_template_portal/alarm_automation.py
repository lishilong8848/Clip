"""Process only the latest per-building samples. A deterministic source index survives restarts."""
import hmac
import json
import re
import threading
import time
from datetime import datetime

from . import alarm_auto_rules as rules
from .alarm_pairing import bridge_secret, pair_status
from .event_notice_delivery import EventNoticeDelivery, NS, alarm_feishu_destination
from .portal_service import MaintenancePortalService, PortalError, external_real_write_guard

AUTO = 'alarm_auto'
SOURCE_FIELD = '来源告警ID'
STATUS_FIELD = '自动首报投递状态'
MAX_AGE = 420


def verify_bridge(headers, body, now, key):
    stamp = headers.get('x-alarm-time', '')
    nonce = headers.get('x-alarm-nonce', '')
    signature = headers.get('x-alarm-signature', '')
    if (not key or not re.fullmatch('[0-9]{10}', stamp) or abs(int(stamp)-now) > 60
            or not re.fullmatch('[a-f0-9]{32}',nonce) or not re.fullmatch('[a-f0-9]{64}',signature)):
        raise PermissionError
    expected = hmac.digest(key, (stamp + '\n' + nonce + '\n').encode('ascii') + body, 'sha256').hex()
    if not hmac.compare_digest(expected,signature):
        raise PermissionError
    return nonce


def ensure_columns(service):
    """Invoked only when an administrator explicitly turns on automatic delivery."""
    if not external_real_write_guard().get('real_write_allowed'):
        raise PortalError('当前环境未启用正式写入，仅可试运行。')
    app, table, _ = service._event_source_config()

    def columns():
        rows = service._load_raw_table_fields(app_token=app, table_id=table, require_complete=True,
                                              http_client=service._event_http_client)
        return {item['field_name']:item['type'] for item in rows}

    current = columns()
    for name in (SOURCE_FIELD, STATUS_FIELD):
        if name not in current:
            service._request_payload(
                'POST', f'https://open.feishu.cn/open-apis/bitable/v1/apps/{app}/tables/{table}/fields',
                context='自动首报字段创建', headers={**service._auth_headers(),'Content-Type':'application/json'},
                json_payload={'field_name':name,'type':1}, http_client=service._write_http_client)
            current = columns()
        if current.get(name) != 1:
            raise PortalError(f'事件表“{name}”文本字段尚未核验，不能开启自动发送。')
    return rules.digest(app,table)


def find_source_record(service, source_key):
    """Reconcile a lost create response before reusing the original client token."""
    app, table, _ = service._event_source_config()
    response = service._request_payload(
        'POST', f'https://open.feishu.cn/open-apis/bitable/v1/apps/{app}/tables/{table}/records/search',
        context='自动首报核对', headers={**service._auth_headers(),'Content-Type':'application/json'},
        json_payload={'field_names':[SOURCE_FIELD], 'filter':{'conjunction':'and', 'conditions':[
            {'field_name':SOURCE_FIELD, 'operator':'is', 'value':[source_key]}]}},
        http_client=service._event_http_client)
    data = response.get('data') or {}
    items = data.get('items')
    if (response.get('code') != 0 or data.get('has_more') or not isinstance(items,list) or len(items)>1):
        raise PortalError('无法唯一确认原告警记录，待核对。')
    if not items:
        return ''
    from upload_event_module.services.handlers.base import notice_field_text
    item = items[0]
    if (not item.get('record_id') or notice_field_text(item['fields'].get(SOURCE_FIELD)) != source_key):
        raise PortalError('告警编号与目标记录不一致，请人工核对。')
    return item['record_id']


def delivery_label(op):
    states = [(op['receipts'].get(t['channel']+':'+t['id']) or {}).get('state') for t in op['targets']]
    if 'uncertain' in states or 'posting' in states:
        return '回执待核对'
    if 'failed' in states:
        return '部分发送失败' if 'sent' in states else '发送失败'
    if states and all(s == 'sent' for s in states):
        return '已发送'
    return '待投递'


def phenomenon(item):
    # Strip an explicit measurement only. Equipment numbers are significant.
    content = rules.normalize(item['content'])
    measured = rules.normalize(item.get('trigger_value') or '')
    if measured and re.fullmatch(r'-?\d+(?:\.\d+)?', measured):
        content = re.sub(r'(?<=[=：: ])'+re.escape(measured)+r'(?![\d.])', '{值}',content)
    return rules.digest(item['scope'], rules.normalize(item['point']),content)


def needs_match(store, text):
    if not re.search(r'【(?:时间|事件发生时间|发生时间)】',text):
        return False
    cfg = config(store)
    return cfg.get('enabled') or cfg.get('was_active', False)


def signature_for(scope, moment, description):
    description = re.sub(r'^bms报\s*','',rules.normalize(description))
    return rules.digest(scope,moment.strftime('%Y-%m-%d %H:%M'),description)


def signatures(item):
    """Also match the field tool's unmodified source tail when a custom template is in use."""
    moment = datetime.fromtimestamp(item['time'],rules.LOCAL)
    scope,point = item['scope'],item['point'].rstrip('/')
    keys = {signature_for(scope,moment,source+' '+item['content']) for source in (point,point.split('/')[-1])}
    if item.get('text'):
        keys.add(manual_digest(scope,item['text']))
    return keys - {''}


def manual_digest(scope,text):
    """Manual channels have no DB id. Require a building, an explicit minute and the full description."""
    from upload_event_module.services.handlers.event_notice import EventNoticeHandler
    from upload_event_module.time_parser import parse_single_datetime
    handler=EventNoticeHandler()
    summary=handler._extract_section(text,'概述') or handler._extract_section(text,'告警描述')
    stamp=(handler._extract_section(text,'时间') or handler._extract_section(text,'事件发生时间')
           or handler._extract_section(text,'发生时间'))
    if not summary or not re.search(r'\d{4}[-/.年]',stamp):
        return ''
    try:
        moment=parse_single_datetime(stamp)
    except (ValueError,TypeError):
        return ''
    if not moment:
        return ''
    return signature_for(scope,moment,summary)


def legacy_links(store,item,event_id):
    """Old codes have no id. Preserve ambiguity even after the recent UI samples roll off."""
    docs = {}
    for fingerprint in signatures(item):
        name='text:'+fingerprint
        ids=(store.get_document(AUTO,name) or {}).get('ids',[])
        docs[(AUTO,name)]={'ids':list(dict.fromkeys([*ids,event_id]))[:2]}
    return docs


def manual_start(runtime,text,scopes,documents,web_id=''):
    """Caller holds auto-settings until its outbox transaction commits."""
    scope_codes=MaintenancePortalService._building_codes_from_value(text.split('【来源】',1)[0])
    explicit=MaintenancePortalService._building_codes_from_value(scopes)
    selected=explicit if len(explicit)==1 else [s for s in scope_codes if not explicit or s in explicit]
    if len(selected)!=1:
        return
    scope=selected[0]
    fingerprint=manual_digest(scope,text)
    if not fingerprint:
        return
    match=AlarmAutomation(runtime).find_existing(scope,text)
    if match:
        raise PortalError(match['message'])
    documents[(AUTO,'manual:'+fingerprint)]={'web_id':web_id,'time':time.time()}


def config(store):
    saved = store.get_document(AUTO,'settings')
    if saved:
        return {'auto_send':True, 'auto_feishu':False, **saved}
    return {'revision':0, 'enabled':False, 'auto_send':False, 'auto_feishu':False,
            'routes':{}, 'rules':[], 'templates':[rules.DEFAULT]}


def rule_version(cfg, rule, scope):
    tpl = next(t for t in cfg['templates'] if t['id']==rule['template_id'])
    return rules.digest(cfg['enabled'] and cfg['auto_send'],rule,tpl,cfg['routes'].get(scope),cfg.get('activation',{}).get(rule['id']))


def approved_delivery(rule, template, routes):
    return rules.digest(rule, template, {scope:routes.get(scope) for scope in rule['scopes']})


def review_key(actor,rule,template):
    # The operator may switch from trial to live. Changing the match or message needs a new preview.
    return 'review:'+rules.digest(actor,{**rule,'mode':'trial'},template)


def pending_block_reason(store, row):
    auto = row['auto_alarm']
    cfg = config(store)
    r = next((r for r in cfg['rules'] if r['id']==auto['rule_id']),None)
    if not (cfg['enabled'] and cfg['auto_send']) or not r or r['mode']!='auto' or rule_version(cfg,r,auto['scope']) != auto['rule_version']:
        return '自动发送配置已停用或发生变化，请核对原单。'
    if not pair_status(store)['bridge_ready']:
        return '告警联动设备未核实，请核对原单。'
    if time.time() - auto['time'] > MAX_AGE:
        return '已超过七分钟，请人工核对。'
    current = store.get_document(AUTO, 'scope:'+auto['scope']) or {}
    if (current.get('collection_issue') or current.get('sampled_at',0) < time.time() - 60 or
            not any(s['key'] == auto['key'] and not s['is_recover'] and not s.get('recovery_mismatch')
                    for s in current.get('rows',[]))):
        return '该告警已恢复、已离开最新十条或采集超时，请人工核对。'
    return ''


class AlarmAutomation:
    # Routes construct a manager per request. Queue locally before competing
    # for the same cross-process settings lock, including simultaneous retries.
    _ingress_gate = threading.Lock()

    def __init__(self, runtime):
        self.runtime = runtime
        self.events = EventNoticeDelivery(runtime)
        self.store = self.events.store

    def set_enabled(self, payload, actor):
        switches = {key:payload[key] for key in ('enabled','auto_send','auto_feishu') if key in payload}
        if not switches or any(type(value) is not bool for value in switches.values()) or type(payload.get('revision')) is not int:
            raise ValueError('开关值或版本无效。')
        before = config(self.store)
        if payload['revision'] != before['revision']:
            raise PortalError('配置已被其他管理员修改，请刷新。')
        if all(before[key] == value for key,value in switches.items()):
            return self.status()
        return self.settings({**before, **switches, 'confirm_auto':payload.get('confirm_auto')}, actor)

    def settings(self, payload, actor):
        if (not isinstance(payload,dict) or type(payload.get('enabled')) is not bool or any(
                key in payload and type(payload[key]) is not bool for key in ('auto_send','auto_feishu'))):
            raise ValueError('开关值无效。')
        if not all(isinstance(payload.get(k),list) and len(payload[k]) <= 200 for k in ('templates','rules')):
            raise ValueError('请核对规则和模板列表。')
        templates = [rules.template(t) for t in payload['templates']]
        items = [rules.rule(r) for r in payload['rules']]
        ids = {t['id'] for t in templates}
        if len(ids)!=len(templates) or len({r['id'] for r in items})!=len(items) or any(r['template_id'] not in ids for r in items):
            raise ValueError('编号重复或规则引用的模板不存在。')
        by_id = {t['id']:t for t in templates}
        for item in items:
            rules.check_template(item, by_id[item['template_id']])
        routes = payload.get('routes')
        if not isinstance(routes,dict) or set(routes)-set(rules.SCOPES):
            raise ValueError('楼栋配置无效。')
        for scope, selected in routes.items():
            if not isinstance(selected,list) or len(selected)>20 or len(set(selected))!=len(selected) or not all(isinstance(s,str) and s for s in selected):
                raise ValueError('钉钉群选择无效。')
        with self.events.lock('auto-settings',120):
            before = config(self.store)
            if type(payload.get('revision')) is not int or before['revision']!=payload['revision']:
                raise PortalError('配置已被其他管理员修改，请刷新。')
            auto_send = payload.get('auto_send',before['auto_send'])
            auto_feishu = payload.get('auto_feishu',before['auto_feishu'])
            starting = payload['enabled'] and (not before['enabled'] or auto_send and not before['auto_send'])
            if starting and not pair_status(self.store)['bridge_ready']:
                raise ValueError('告警联动设备尚未核实，暂不能开启接收或自动发送。')
            active = [r for r in items if r['mode']=='auto'] if payload['enabled'] and auto_send else []
            version = before['revision']+1
            cfg = dict(revision=version, enabled=payload['enabled'], routes=routes,rules=items,templates=templates,
                       auto_send=auto_send,auto_feishu=auto_feishu,
                       updated_by=actor,updated_at=time.time(),activation={},
                       was_active=bool(active or before.get('was_active') or before.get('activation')))
            previous_templates = {t['id']:t for t in before['templates']}
            previous_approvals = dict(before.get('approved_delivery',{}))
            for old in before['rules']:
                if old['id'] in before.get('activation',{}) and old['template_id'] in previous_templates:
                    previous_approvals[old['id']] = approved_delivery(
                        old,previous_templates[old['template_id']],before['routes'])
            cfg['approved_delivery'] = {
                r['id']:previous_approvals[r['id']] for r in items
                if previous_approvals.get(r['id']) == approved_delivery(r,by_id[r['template_id']],routes)
            }
            for r in active:
                old = next((v for v in before['rules'] if v['id']==r['id']), None)
                changed = not (before['enabled'] and before['auto_send']) or r['id'] not in before.get('activation',{}) or old!=r or any(
                    before['routes'].get(s)!=routes.get(s) for s in r['scopes'])
                changed |= next((t for t in templates if t['id']==r['template_id']),None) not in before['templates']
                if changed and payload.get('confirm_auto') is not True:
                    raise ValueError('请明确确认本次自动发送规则及投递群。')
                template = next(t for t in templates if t['id']==r['template_id'])
                if auto_feishu:
                    alarm_feishu_destination(r['level'])
                if (changed and r['id'] not in cfg['approved_delivery']
                        and not self.store.get_document(AUTO,review_key(actor,r,template))):
                    raise ValueError(f'请先为“{r["name"]}”选择告警样本，模拟命中并核对首报，再开启自动发送。')
                cfg['activation'][r['id']] = version if changed else before['activation'][r['id']]
                cfg['approved_delivery'][r['id']] = approved_delivery(r,template,routes)
                for scope in r['scopes']:
                    selected = routes.get(scope)
                    if not selected:
                        raise ValueError(f'{scope} 尚未配置钉钉投递群。')
                    self.events.ding.snapshot('事件通告', {'buildings':[scope], 'dingtalk_robot_ids':selected})
            if active:
                cfg['table'] = (ensure_columns(self.runtime.service) if version in cfg['activation'].values()
                                else before.get('table') or ensure_columns(self.runtime.service))
            self.store.put_documents_atomic({(AUTO,'settings'):cfg, (AUTO,'revision:'+str(version)):cfg})
        return self.status()

    def preview(self,payload,actor):
        r, tpl = rules.rule(payload.get('rule')),rules.template(payload.get('template'))
        rules.check_template(r, tpl)
        key = payload.get('key')
        for scope in rules.SCOPES:
            data = self.store.get_document(AUTO,'scope:'+scope) or {}
            for item in data.get('rows',[]) + data.get('history',[]):
                if item['key']==key:
                    reason = '恢复标志不一致' if item.get('recovery_mismatch') else rules.mismatch(r,item)
                    hit = not reason
                    text = rules.render(r,tpl,item)
                    if hit and not item['is_recover']:
                        self.store.put_document(AUTO,review_key(actor,r,tpl),{'sample':key,'at':time.time()})
                    return {'matched':hit,'reason':reason or '符合规则',
                            'text':text}
        raise ValueError('请先选择一条有效告警。')

    def first_notices(self, scope):
        if scope and scope not in rules.SCOPES:
            raise ValueError('无效楼栋')
        items = []
        for entry in self.store.recent_sent_event_starts():
            item = rules.extract_first(entry['body'])
            if item and (not scope or scope == item['scope']):
                items.append(dict(item, channel=entry['channel'], time=entry['updated_at']))
                if len(items) == 80:
                    break
        return {'items':items}

    def replay(self, payload):
        """Compare a draft to retained observations. No review receipts, queues or remote reads."""
        rule, template = rules.rule(payload.get('rule')), rules.template(payload.get('template'))
        rules.check_template(rule, template)
        cfg = config(self.store)
        templates = {t['id']:t for t in cfg['templates']}
        templates[template['id']] = template
        others = [r for r in cfg['rules'] if r['mode']=='auto' and r['id']!=rule['id']]
        results = []
        for scope in rule['scopes']:
            data = self.store.get_document(AUTO, 'scope:'+scope) or {}
            seen = set()
            for row in data.get('rows', []) + data.get('history', []):
                if row['key'] in seen or row['scope'] != scope:
                    continue
                seen.add(row['key'])
                reason = rules.mismatch(rule, row)
                matched = not reason
                if row.get('recovery_mismatch'):
                    reason = '恢复标志不一致'
                elif matched:
                    try:
                        rules.render(rule, template, row)
                    except ValueError as exc:
                        reason = str(exc)
                    else:
                        hits = [r for r in others if rules.matches(r, row)]
                        best, conflict = rules.winning_rule([rule, *hits], templates)
                        if row['is_recover']:
                            reason = '告警已恢复'
                        elif best['priority'] < rule['priority']:
                            reason = '更高优先级 · ' + best['name']
                        elif conflict:
                            reason = '同优先级规则冲突'
                results.append({**{k:row[k] for k in ('key','scope','time','point','content')},
                                'matched':matched,'reason':reason})
        return {'rows':sorted(results, key=lambda r:r['time'], reverse=True), 'revision':cfg['revision']}

    def status(self):
        result = {k:v for k,v in config(self.store).items() if k in ('revision','enabled','auto_send','auto_feishu','routes','rules','templates')}
        result.update(**pair_status(self.store),scopes=list(rules.SCOPES),levels=list(rules.LEVELS),
                      specialties=list(rules.SPECIALTIES),sources=list(rules.SOURCES),samples=[], history=[],
                      robots=[{k:r.get(k) for k in ('id','name','scopes')} for r in self.events.ding.config()['robots']
                              if r['enabled'] and (not r['types'] or '事件通告' in r['types'])])
        records = []
        for scope in rules.SCOPES:
            data = self.store.get_document(AUTO,'scope:'+scope) or {}
            if not data:
                continue
            records.extend(row for row in data['rows'] + data['history'] if row.get('event_id'))
            result['samples'].append({k:data[k] for k in ('scope','sampled_at','rows','collection_issue') if k in data})
            result['history'].extend(data['history'])
        statuses = self.store.alarm_event_statuses(row['event_id'] for row in records)
        for row in records:
            row.update(statuses.get(row['event_id'],{}))
        result['history'].sort(key=lambda item:item['time'], reverse=True)
        return result

    def ingest(self, payload, nonce, now=None, *, admission=None):
        received_at = time.time() if now is None else now
        # A whole building snapshot shares one idle SQLite connection. Each index
        # and outbox update still commits independently before releasing admission.
        with self._ingress_gate, self.store.keep_wal_open(), self.events.lock('auto-settings'):
            if admission is not None and bridge_secret(self.store,admission[0])!=admission[1]:
                raise PermissionError
            cfg = config(self.store)
            if not cfg['enabled']:
                return {'paused':True,'duplicate':False,'created':0}
            if isinstance(payload,bytes):
                payload = json.loads(payload)
            source,scope,stamp,rows = rules.snapshot(payload,received_at)
            now = time.time() if now is None else now
            if stamp < now - 60:
                raise ValueError('等待接入期间告警快照已过期。')
            name = 'scope:'+scope
            previous = self.store.get_document(AUTO,name) or {}
            if previous and previous['source']!=source:
                raise PortalError('该楼栋已绑定其他采集源。')
            if previous.get('sampled_at',0) >= stamp or nonce in previous.get('nonces',[]):
                return {'duplicate':True,'created':0}
            revisions = {r['id']:rule_version(cfg,r,scope) for r in cfg['rules'] if scope in r['scopes']}
            state = dict(source=source,scope=scope,sampled_at=stamp,rows=[],versions=revisions,
                         nonces=[nonce,*previous.get('nonces',[])[:63]],history=previous.get('history',[]))
            if payload.get('collection_issue')=='month_pending':
                state.update(collection_issue='month_pending',versions=previous.get('versions',{}),
                             rows=[dict(item,state='仅供核对',reason='上月历史告警，不触发通报') for item in rows])
                self.store.put_document(AUTO,name,state)
                return {'duplicate':False,'created':0}
            known = {item['key']:item for item in previous.get('rows',[]) + state['history']}
            created = 0
            # Oldest first so that the first raised occurrence owns the incident.
            for item in reversed(rows):
                old = known.get(item['key'])
                if old and (old.get('event_id') or (
                        not previous.get('collection_issue') and previous.get('versions') == revisions
                        and all(old.get(k)==v for k,v in item.items()))):
                    item = {**old, **item}
                else:
                    created += self._process(item, cfg, previous, old, now)
                state['rows'].insert(0,item)
                if not old or old!=item:
                    state['history'] = [item, *(v for v in state['history'] if v['key']!=item['key'])][:100]
            self.store.put_document(AUTO,name,state)
        return {'duplicate':False,'created':created}

    def _process(self, item, cfg, previous, old, now):
        def mark(state,reason):
            item.update(state=state,reason=reason)
            return 0
        key, scope = item['key'], item['scope']
        if item.get('recovery_mismatch'):
            return mark('待核对','恢复时间与告警状态不一致')
        link = self.store.get_document(AUTO,'id:'+key)
        if link:
            item.update(event_id=link['event_id'])
            return mark('已关联','按来源告警编号保留原单')
        hits = [r for r in cfg['rules'] if r['mode']!='off' and rules.matches(r,item)]
        if not hits:
            if item['is_recover']:
                return mark('已恢复','告警已恢复')
            return mark('未命中','没有匹配的启用规则')
        # Trial rules cannot override a live rule.
        live = [r for r in hits if r['mode']=='auto']
        templates = {t['id']:t for t in cfg['templates']}
        r, conflict = rules.winning_rule(live or hits, templates)
        item['rule_id'] = r['id']
        if conflict:
            return mark('待核对','同优先级规则冲突')
        tpl = templates[r['template_id']]
        try:
            item['text'] = rules.render(r,tpl,item)
        except ValueError as exc:
            return mark('待核对',str(exc))
        if item['is_recover']:
            return mark('已恢复','告警已恢复')
        if not cfg['auto_send']:
            return mark('待手动发送','可核对首报后手动发送')
        if not live:
            return mark('试运行','仅预览，尚未开启自动发送')
        if previous.get('versions',{}).get(r['id']) != rule_version(cfg,r,scope) or old:
            return mark('基线','启用前或已查看过的告警')
        if not 0 <= now-item['time'] <= MAX_AGE:
            return mark('待核对','超过七分钟或发生时间异常')
        if not external_real_write_guard().get('real_write_allowed'):
            return mark('待核对','当前实例未启用正式写入')
        if cfg.get('table') != rules.digest(*self.runtime.service._event_source_config()[:2]):
            return mark('待核对','事件表配置已变化，请重新核验')
        previous_event = self._reuse_event(item, now)
        if previous_event:
            return mark(*previous_event)
        feishu = alarm_feishu_destination(r['level'], required=False) if cfg['auto_feishu'] else None
        self._accept_alarm(item, cfg, r, actor='alarm-automation', table=cfg['table'], feishu=feishu)
        item.update(state='已受理',reason='自动首条')
        return 1

    def manual_send(self, payload, actor):
        key, preview = payload.get('key'), payload.get('preview')
        if (not isinstance(key,str) or not re.fullmatch(r'[a-f0-9]{64}',key) or type(preview) is not bool
                or type(payload.get('send_feishu')) is not bool or type(payload.get('revision')) is not int):
            raise ValueError('请选择一条告警并核对发送选项。')
        with self.events.lock('auto-settings'):
            cfg = config(self.store)
            if not cfg['enabled'] or cfg['auto_send'] or not pair_status(self.store)['bridge_ready']:
                raise ValueError('请开启告警接收并关闭自动发送，再手动办理。')
            if payload['revision'] != cfg['revision']:
                raise ValueError('配置已更新，请刷新告警后重新核对首报。')
            if link := self.store.get_document(AUTO,'id:'+key):
                return {'status':'existing','event_id':link['event_id']}
            now = time.time()
            for scope in rules.SCOPES:
                name = 'scope:'+scope
                state = self.store.get_document(AUTO,name) or {}
                item = next((row for row in state.get('rows',[]) if row['key']==key),None)
                if item is not None:
                    break
            if state.get('collection_issue'):
                raise ValueError('本月采集尚未就绪，上月历史告警仅供核对。')
            if item is None or state['sampled_at'] < now-60 or item['time'] > now:
                raise ValueError('告警采样已过期，请刷新后选择最新告警。')
            if item['is_recover'] or item.get('recovery_mismatch'):
                raise ValueError('告警已恢复或状态待核对，无法发送新增通告。')
            if item.get('event_id'):
                return {'status':'existing','event_id':item['event_id']}

            templates = {t['id']:t for t in cfg['templates']}
            hits = [r for r in cfg['rules'] if r['mode']!='off' and rules.matches(r,item)]
            rule, conflict = rules.winning_rule([r for r in hits if r['mode']=='auto'] or hits, templates) if hits else ({},False)
            if conflict:
                rule = {}
            template = templates.get(rule.get('template_id'),rules.DEFAULT)
            details = payload.get('details',{})
            choices = {'level':rules.LEVELS,'specialty':rules.SPECIALTIES,'event_source':rules.SOURCES}
            if not isinstance(details,dict) or details.keys()-choices.keys():
                raise ValueError('事件资料格式无效。')
            rule = {**rule,**details}
            if any(rule.get(field) not in values for field,values in choices.items()):
                raise ValueError('请选择事件等级、专业和来源。')
            item['text'] = rules.render(rule,template,item)
            selected = cfg['routes'].get(scope)
            if not selected:
                raise ValueError(f'{scope} 尚未配置钉钉投递群。')
            targets = self.events.ding.snapshot('事件通告',{'buildings':[scope],'dingtalk_robot_ids':selected})
            feishu = alarm_feishu_destination(rule['level']) if payload['send_feishu'] else None
            confirmation = rules.digest(cfg['revision'],key,item['text'],[(target['id'],target['revision']) for target in targets],feishu)
            if preview:
                return {'status':'preview','text':item['text'],'dingtalk':[target['name'] for target in targets],
                        'feishu':feishu['name'] if feishu else '', 'confirmation':confirmation}
            if payload.get('confirmation') != confirmation:
                raise ValueError('首报内容或投递群已变化，请重新预览后发送。')
            if not external_real_write_guard().get('real_write_allowed'):
                raise ValueError('当前实例未启用正式写入。')

            reused = self._reuse_event(item,now)
            if reused:
                if not item.get('event_id'):
                    raise ValueError(reused[1])
                item.update(state=reused[0],reason=reused[1])
                self.store.put_document(AUTO,'id:'+key,{'event_id':item['event_id']})
            else:
                table = rules.digest(*self.runtime.service._event_source_config()[:2])
                if cfg.get('table') != table:
                    table = ensure_columns(self.runtime.service)
                self._accept_alarm(item,cfg,rule,actor=actor,table=table,feishu=feishu,manual=True)
                item.update(state='已受理',reason='手动首报')
            state['history'] = [item,*(row for row in state['history'] if row['key']!=key)][:100]
            self.store.put_document(AUTO,name,state)
            return {'status':'existing' if reused else 'accepted','event_id':item['event_id']}

    def _reuse_event(self, item, now):
        key = item['key']
        manual=[self.store.get_document(AUTO,'manual:'+signature) for signature in signatures(item)]
        manual=[m for m in manual if m and now - m['time'] < MAX_AGE]
        if manual:
            if len(manual)==1 and manual[0].get('web_id'):
                item['event_id']=manual[0]['web_id']
            return '待核对','已有相同的人工首报，请查看原单'
        fingerprint = phenomenon(item)
        pointer = self.store.get_document(AUTO, 'open:'+fingerprint) or {}
        identity = pointer.get('event_id','')
        if identity:
            with self.events.lock('event:'+identity):
                original = self.events.get(identity)
                if original and not self.events._closed_for_delivery(original):
                    original['auto_count'] = original.get('auto_count',1) + 1
                    original['auto_last_seen'] = item['time']
                    original['updated_at'] = time.time()
                    self.store.put_documents_atomic({(NS,identity):original,(AUTO,'id:'+key):pointer,
                        **legacy_links(self.store,item,identity)})
                    item['event_id'] = identity
                    return '已合并','原事件仍在办理'

    def _accept_alarm(self, item, cfg, rule, *, actor, table, feishu, manual=False):
        key, scope = item['key'], item['scope']
        identity = 'web_'+rules.digest('alarm',key)[:32]
        operation = rules.digest('alarm-start',key)[:32]
        auto = {**item,'event_id':identity,'table_key':table,'trigger':'manual' if manual else 'auto',
                'rule_version':'' if manual else rule_version(cfg,rule,scope)}
        metadata = dict(building=scope,level=rule['level'],specialty=rule['specialty'],event_source=rule['event_source'],
                        occurrence_time=datetime.fromtimestamp(item['time'], rules.LOCAL).strftime('%Y-%m-%d %H:%M'),
                        summary=item['text'].split('【概述】',1)[1].split('【影响】',1)[0].strip())
        self.events.accept(identity,operation,actor,[scope],'start',item['text'],
                           mention_buildings=[scope],automatic={'source':auto,'routes':cfg['routes'][scope],
                           'metadata':metadata,'fingerprint':phenomenon(item),'feishu':feishu})
        item['event_id'] = identity
        return identity

    def find_existing(self,scope,text,identity=None):
        def existing(event_id):
            return {'status':'existing','event_id':event_id,
                    'message':'此告警已关联灯塔事件，请打开原单核对发送状态，使用原单继续办理。'}
        if identity:
            key=rules.digest(scope,identity['table'],identity['id'])
            pointer=self.store.get_document(AUTO,'id:'+key)
            if pointer:
                return existing(pointer['event_id'])
        fingerprint=manual_digest(scope,text)
        state=self.store.get_document(AUTO,'scope:'+scope) or {}
        matches=set()
        if not identity and fingerprint:
            matches.update((self.store.get_document(AUTO,'text:'+fingerprint) or {}).get('ids',[]))
        for row in state.get('history',[]):
            if not row.get('event_id'):
                continue
            if identity:
                if identity['point']!=row['point']:
                    continue
                original=self.events.get(row['event_id'])
                if not original or self.events._closed_for_delivery(original):
                    continue
                # A fresh ID may be scanned before the next ten-second sample arrives.
                row={**row,'time':identity['time']}
            if text.strip()==row.get('text') or fingerprint and fingerprint in signatures(row):
                matches.add(row['event_id'])
        if len(matches)==1:
            return existing(matches.pop())
        if matches:
            return {'status':'review','message':'有多条相近的首报，请在灯塔核对后办理。'}
        return None

    def scan(self,building,text,identity=None):
        from .event_notice_delivery import register_scan, scan_event_id
        scope=building.strip().upper().removesuffix('楼').removesuffix('站')
        if scope not in rules.SCOPES:
            raise ValueError('楼栋无效')
        with self.events.lock('auto-settings'):
            match=self.find_existing(scope,text,identity)
            if match:
                return match
            # Do not race an enabled automatic rule when a new code is scanned before polling.
            cfg=config(self.store)
            if identity and cfg['enabled'] and cfg['auto_send'] and 0<=time.time()-identity['time']<=25:
                state=self.store.get_document(AUTO,'scope:'+scope) or {}
                if state.get('sampled_at',0)<identity['time'] and self._awaiting_sample(scope,identity,text,cfg):
                    return {'status':'review','message':'新告警正在等待灯塔核对自动规则，请稍后重新扫码查看原单。'}
            status=register_scan(self.runtime,scope,text)
            web_id=scan_event_id(scope,text)
            if identity:
                key=rules.digest(scope,identity['table'],identity['id'])
                self.store.put_document(AUTO,'id:'+key,{'event_id':web_id})
            signature=manual_digest(scope,text)
            if signature:
                self.store.put_document(AUTO,'manual:'+signature,{'web_id':web_id,'time':time.time()})
            return {'status':'registered','archive_status':status}

    @staticmethod
    def _awaiting_sample(scope,identity,text,cfg):
        from upload_event_module.services.handlers.event_notice import EventNoticeHandler
        summary=EventNoticeHandler()._extract_section(text,'概述')
        tail=identity['point'].rstrip('/').split('/')[-1]
        content=summary.partition(tail)[2].strip() if tail else ''
        if not content:
            return False
        # The old QR template does not state a database severity. Never send on this guess.
        candidate=dict(scope=scope,point=identity['point'],content=content,is_recover=0)
        return any(rule['mode']=='auto' and rules.matches(rule,dict(candidate,level=level))
                   for rule in cfg['rules'] for level in (rule['alarm_levels'] or [0]))
