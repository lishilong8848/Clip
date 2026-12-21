"""Private question-review cards on the existing learning worker and Feishu bridge."""
import asyncio
import hmac
import json
import logging
import re
import secrets
import unicodedata
from collections import defaultdict
from contextlib import closing
from urllib.parse import urlencode
from uuid import NAMESPACE_URL, uuid5

from . import learning as core
from .feishu_card_lifetime import EXPIRED_CARD_MESSAGE, expired, expired_card
from .learning_shift_storage import current_directory, person_open_id


REVIEWERS = ('陶必亮', '李世龙')
KIND = 'learning_question_issue'
MAX_INPUT = 1000
MAX_CARD_BYTES = 28_000
LOGGER = logging.getLogger(__name__)


def reviewer_open_id(directory, name, app_id):
    rows = [(rid, row) for rid, row in directory.items()
            if core.text(row.get('name')).strip() == name and not row.get('inactive')]
    if len(rows) != 1 or not rows[0][1].get('selectable'):
        return ''
    rid, row = rows[0]
    oid = (row.get('feishu_open_ids') or {}).get(app_id) or person_open_id({'id': 'directory:' + rid}, directory)
    if not isinstance(oid, str) or not re.fullmatch(r'ou_[A-Za-z0-9]+', oid):
        return ''
    matches = [key for key, other in directory.items() if oid in (other.get('login_ids') or [])
               or (other.get('feishu_open_ids') or {}).get(app_id) == oid]
    return oid if matches == [rid] else ''


def issue_version(issues):
    return core.digest(sorted((item['id'], item.get('version')) for item in issues))


def plain(content):
    return {'tag': 'plain_text', 'content': content}


def block(content):
    return {'tag': 'div', 'text': plain(content)}


def card(title, elements, theme='orange'):
    return {'schema': '2.0', 'config': {'update_multi': True, 'enable_forward': False},
            'header': {'title': plain(title), 'template': theme}, 'body': {'elements': elements}}


def reasons(issues):
    comments = [core.text(text).strip() for item in issues for text in
                [item.get('description'), *(c.get('text') for c in item.get('comments', []) if not c.get('is_admin'))]]
    return '；'.join(dict.fromkeys(filter(None, comments))) or '原因待补充'


def answer(question):
    if question.get('type') == 'interview':
        return question.get('answer_text') or ('见参考答案附件' if any(
            a.get('kind') == 'answer' for a in question.get('attachments', [])) else '未设置')
    selected = set(question.get('correct_option_ids', []))
    return '；'.join(f'{chr(65 + i)}. {option["text"]}' for i, option in enumerate(question.get('options', []))
                    if option['id'] in selected) or '未设置'


def web_button(service, ticket, issue_id):
    base = service.portal_url()
    if not base:
        raise core.LearningError('请配置学练门户地址后再打开题目。', 503)
    url = base + '/learning?' + urlencode({'tab': 'issues', 'issue_id': issue_id, 'review_ticket': ticket['id']})
    return {'tag': 'button', 'text': plain('在灯塔完整编辑'), 'type': 'default',
            'behaviors': [{'type': 'open_url', 'default_url': url}]}


def action_button(ticket, label, action, **values):
    return {'tag': 'button', 'text': plain(label),
            'type': 'primary' if action == 'save' else 'default',
            **({'name': 'save', 'form_action_type': 'submit'} if action == 'save' else {}),
            'behaviors': [{'type': 'callback', 'value': {'kind': KIND, 'action': action,
                'ticket': ticket['id'], 'token': ticket['token'], **values}}]}


def input_elements(label, name, value='', *, rows=1, placeholder='请填写', required=False):
    value = value or ''
    parts = [value[start:start + MAX_INPUT] for start in range(0, len(value), MAX_INPUT)] or ['']
    elements = []
    for index, part in enumerate(parts):
        split = len(parts) > 1
        heading = f'{label}（第 {index + 1}/{len(parts)} 段）' if split else label
        elements.extend([
            {'tag': 'markdown', 'content': f'**{heading}**'},
            {'tag': 'input', 'name': f'{name}_part_{index}' if split else name,
             'default_value': part, 'max_length': MAX_INPUT,
             'input_type': 'multiline_text' if rows > 1 else 'text',
             **({'rows': rows} if rows > 1 else {}), 'required': required and not split,
             'placeholder': plain(placeholder)},
        ])
    return elements


def correct_labels(question):
    selected = set(question.get('correct_option_ids', []))
    return '、'.join(chr(65 + i) for i, option in enumerate(question.get('options', []))
                    if option['id'] in selected)


def summary(service, ticket, question, issues, *, live=True):
    link = web_button(service, ticket, issues[0]['id'])
    reason = block('质疑原因：' + reasons(issues)[:1000])
    suggestions = list(dict.fromkeys(core.text(item.get('suggestion')).strip() for item in issues))
    suggestions = list(filter(None, suggestions))
    context = [reason]
    if suggestions:
        context.append(block('修改建议：' + '；'.join(suggestions)[:1000]))
    if live and question.get('version') and question.get('type') in {'single', 'multiple', 'interview'} and question.get('status') != 'deleted':
        form = input_elements('题干', 'stem', question.get('stem'), rows=3, required=True)
        if question['type'] == 'interview':
            has_attachment = any(a.get('kind') == 'answer' for a in question.get('attachments', []))
            form += input_elements('参考答案', 'answer_text', question.get('answer_text'), rows=4,
                                   required=not has_attachment)
            if has_attachment:
                form.append(block('已有参考答案附件，原附件保留。'))
        else:
            options = question.get('options') or []
            for i, option in enumerate(options):
                rows = 2 if len(option['text']) > 60 or '\n' in option['text'] else 1
                form += input_elements('选项 ' + chr(65 + i), f'option_{i}', option['text'], rows=rows)
            if options:
                form.extend([
                    {'tag': 'markdown', 'content': '**删除选项**'},
                    {'tag': 'multi_select_static', 'name': 'delete_options', 'required': False,
                     'placeholder': plain('不删除可留空'),
                     'options': [{'text': plain(f'{chr(65 + i)}. {option["text"][:36]}'), 'value': chr(65 + i)}
                                 for i, option in enumerate(options)]},
                ])
            form += input_elements('新增选项', 'new_options', rows=2,
                                   placeholder='每行一个，新增编号依次为 N1、N2…')
            form += input_elements('正确选项编号', 'correct', correct_labels(question),
                                   placeholder='单选填 A，多选填 A、C，新增可填 N1', required=True)
            form.append(block('保存前沿用原选项编号，新增选项按 N1、N2… 编号；删除正确选项后请修改答案。'))
        form += input_elements('解析', 'analysis', question.get('analysis'), rows=3)
        form += input_elements('处理说明', 'remark', rows=2, required=True, placeholder='填写修改原因或核对依据')
        form.append(action_button(ticket, '保存修改并处理质疑', 'save',
                                  version=question['version'], issues=issue_version(issues)))
        refresh = action_button(ticket, '重新读取最新题目', 'open')
        refresh['confirm'] = {'title': plain('重新读取题目'), 'text': plain('当前未保存的修改将被放弃，确认读取？')}
        label = {'single': '单选题', 'multiple': '多选题', 'interview': '问答题'}[question['type']]
        editable = card('学练题目质疑', [
            block(f'{label} · {len(issues)} 条待处理质疑'),
            *context,
            {'tag': 'form', 'name': 'question_revision', 'elements': form},
            refresh, link,
        ])
        if len(json.dumps(editable, ensure_ascii=False).encode('utf-8')) <= MAX_CARD_BYTES:
            return editable
    return card('学练题目质疑', [
        block('题目：' + (question.get('stem') or '题干待核对')[:1000]),
        block('当前答案：' + answer(question)[:1000]), *context,
        block('题目内容过长或题库状态待核对，请在灯塔完整编辑。'), link,
    ])


def changes(question, fields):
    if not isinstance(fields, dict) or len(fields) > 128:
        raise core.LearningError('提交的表单无效，请重新打开卡片。')

    def field(name, previous='', limit=MAX_INPUT):
        previous = previous or ''
        if name in fields:
            return core.clean(fields[name], MAX_INPUT)
        if len(previous) <= MAX_INPUT:
            return previous
        # Each chunk is bounded, but internal whitespace is part of the original text.
        parts = [previous[start:start + MAX_INPUT] for start in range(0, len(previous), MAX_INPUT)]
        for i, part in enumerate(parts):
            value = fields.get(f'{name}_part_{i}', part)
            if not isinstance(value, str) or len(value) > MAX_INPUT:
                raise core.LearningError('题目分段内容无效，请核对后重试。')
            parts[i] = value
        return core.clean(''.join(parts), limit)

    payload = {'stem': field('stem', question['stem'], 12000),
               'analysis': field('analysis', question.get('analysis', ''), 12000)}
    remark = field('remark')
    if not remark:
        raise core.LearningError('请填写处理说明。')
    if question['type'] == 'interview':
        payload['answer_text'] = field('answer_text', question.get('answer_text', ''), 12000)
    else:
        deleted = fields.get('delete_options') or []
        options = question.get('options', [])
        labels = [chr(65 + i) for i in range(len(options))]
        if not isinstance(deleted, list) or any(not isinstance(label, str) or label not in labels for label in deleted):
            raise core.LearningError('删除选项无效，请重新打开卡片。')
        correct_text = unicodedata.normalize('NFKC', field('correct', correct_labels(question))).upper()
        correct = list(correct_text) if re.fullmatch(r'[A-Z]+', correct_text) else re.split(r'[,，、;；\s]+', correct_text)
        by_label = {label: {**option, 'text': field(f'option_{index}', option['text'], 5000)}
                    for index, (label, option) in enumerate(zip(labels, options)) if label not in deleted}
        for index, line in enumerate(filter(None, (line.strip() for line in field('new_options').splitlines())), 1):
            by_label['N' + str(index)] = {'id': 'o_' + secrets.token_hex(16), 'text': line}
        if len(by_label) > 26:
            raise core.LearningError('选择题最多26个选项，请减少新增选项。')
        if not all(label in by_label for label in correct):
            raise core.LearningError('正确选项编号无效。请核对已删除及新增选项，重新填写答案。')
        payload.update(options=list(by_label.values()), correct_option_ids=[by_label[label]['id'] for label in correct])
    return payload, remark


def send_due(service, auth):
    """Send each pending question once per recipient and revision of its issues."""
    if not service.settings()['enabled'] or service._stop.is_set() or not service.portal_url():
        return
    from .portal_service import external_real_write_guard
    guard = external_real_write_guard()
    if guard.get('mock_external') or not guard.get('real_write_allowed'):
        return
    directory, ready, app_id = current_directory(service)
    if not ready or not app_id:
        return
    grouped = defaultdict(list)
    with closing(service._connect()) as conn:
        for issue in service.open_question_issues(conn):
            grouped[issue['question_id']].append(issue)
    attempted = 0
    targets = [(name, oid) for name in REVIEWERS if (oid := reviewer_open_id(directory, name, app_id))
               and authorized(auth, oid, app_id)]
    for qid, issues in grouped.items():
        for name, oid in targets:
            if service._stop.is_set():
                return
            if deliver(service, core.now(), name, oid, app_id, qid, issues):
                attempted += 1
                if attempted >= 4:
                    return


def authorized(auth, oid, app_id):
    if auth.current_feishu_app_id() != app_id:
        return False
    profile = auth.account_profile(oid)
    return profile.get('enabled') and 'learning' in profile.get('modules', [])

def workbench_review_scopes(service, auth, session, actor):
    user = auth.public_user(session)
    if (not actor.get('id') or actor.get('shared_account') or user.get('impersonation')
            or user.get('role') in {'guest', 'temporary'} or 'learning' not in user.get('modules', [])):
        return ()
    scopes = set(auth.session_scopes(session))
    allowed = core.SCOPES if 'ALL' in scopes else scopes.intersection(core.SCOPES)
    if not allowed:
        return ()
    if not actor.get('is_admin'):
        directory, ready, app_id = current_directory(service)
        if (not ready or not app_id or not authorized(auth, actor['id'], app_id)
                or not any(reviewer_open_id(directory, name, app_id) == actor['id'] for name in REVIEWERS)):
            return ()
    return tuple(sorted(allowed))


def deliver(service, current, name, oid, app_id, qid, issues):
    from .learning_reminders import send_reminder
    identity = 'issue-card:' + core.digest([app_id, name, oid, qid, issue_version(issues)])
    timestamp = current.timestamp()
    with service.transaction() as conn:
        ticket = service._get('local', identity, conn)
        if ticket and (ticket.get('status') in {'sent', 'needs_review'} or ticket.get('retry_at', 0) > timestamp):
            return False
        live = service.open_question_issues(conn, qid)
        if not live or issue_version(live) != issue_version(issues):
            return False
        question = service._get('question', qid, conn)
        if not ticket:
            ticket = {'id': identity, 'question_id': qid, 'target': oid, 'name': name, 'app_id': app_id,
                      'token': secrets.token_urlsafe(32), 'created_at': timestamp}
        if ticket.get('status') == 'sending':
            ticket.update(status='needs_review')
            service._put('local', identity, ticket, conn, False)
            return False
        ticket['issue_ids'] = [item['id'] for item in live]
        # The public sender binds a UUID to the exact card, even after a definite rejection.
        if not ticket.get('card'):
            ticket['card'] = summary(service, ticket, question or live[0].get('question') or {}, live,
                                     live=bool(question))
        ticket.update(status='sending', retry_at=timestamp + 300)
        service._put('local', identity, ticket, conn, False)
    receipts = []
    try:
        _, _, receipts = send_reminder(oid, ticket['card'], identity)
    except Exception:
        LOGGER.warning('学练质疑卡片发送结果待核对 id=%s', identity)
    receipt = receipts[0] if isinstance(receipts, list) and len(receipts) == 1 and isinstance(receipts[0], dict) else {}
    valid = receipt.get('open_id') == oid and receipt.get('message_uuid') == str(uuid5(NAMESPACE_URL, identity))
    if (valid and receipt.get('ok') is True and receipt.get('sender_app_id') == app_id
            and re.fullmatch(r'om_[A-Za-z0-9]+', str(receipt.get('message_id') or ''))
            and re.fullmatch(r'oc_[A-Za-z0-9]+', str(receipt.get('chat_id') or ''))):
        ticket.update(status='sent', sent_at=receipt.get('accepted_at') or core.now().timestamp(),
                      message_id=receipt['message_id'], chat_id=receipt['chat_id'])
        ticket.pop('card')
    elif valid and receipt.get('failure_kind') in {'not_sent', 'agent_required', 'bot_unavailable', 'blocked'}:
        ticket.update(status='pending')
    else:
        ticket.update(status='needs_review')
    with service.transaction() as conn:
        service._put('local', identity, ticket, conn, False)
    if ticket['status'] == 'needs_review':
        LOGGER.warning('学练质疑卡片回执待核对 id=%s', identity)
    return True


def require_revision(question, issues, version, issues_version):
    if version != question['version'] or issues_version != issue_version(issues):
        raise core.LearningError('题目或质疑已更新，请保留填写并读取最新版本核对。', 409)


def save_revision(service, conn, question, issues, actor, edits, version, issues_version, remark):
    require_revision(question, issues, version, issues_version)
    fields = {k: edits[k] for k in ('stem', 'options', 'correct_option_ids', 'answer_text', 'analysis') if k in edits}
    updated = service._save_question({**fields, 'id': question['id'], 'version': version, 'reason': remark},
                                     actor, conn, require_valid=True, correct_papers=False)
    for issue in issues:
        service._update_issue({'id': issue['id'], 'version': issue['version'], 'status': 'resolved', 'remark': remark},
                              {**actor, 'is_admin': True}, conn)
    return updated


def review_question(service, auth, actor, issue_id, ticket_id, edits=None, *, group=False, workbench_scopes=None):
    """Read/save the same bank revision from the web list or a private review link."""
    if workbench_scopes is not None:
        if not workbench_scopes or ticket_id:
            raise core.LearningError('当前账号无权从工作台修改此题。', 403)
        group = True
    if actor.get('shared_account') or not actor.get('id') or not (actor.get('is_admin') or ticket_id or workbench_scopes):
        raise core.LearningError('当前账号无权修改此题。', 403)
    if group and workbench_scopes is None and (ticket_id or not actor.get('is_admin')):
        raise core.LearningError('仅管理员可处理同题的全部反馈。', 403)
    if not service.settings()['enabled']:
        raise core.LearningError('画像学练暂未启用。', 503)
    if ticket_id:
        directory, ready, app_id = current_directory(service)
        if not ready or not app_id or not authorized(auth, actor['id'], app_id):
            raise core.LearningError('当前账号无权处理此质疑。', 403)
    with service.transaction() as conn:
        item = service._get('issue', issue_id, conn)
        if ticket_id:
            ticket = service._get('local', ticket_id, conn) if re.fullmatch(r'issue-card:[a-f0-9]{64}', ticket_id) else None
            if (not ticket or ticket.get('status') != 'sent' or ticket.get('app_id') != app_id
                    or ticket.get('target') != actor['id'] or ticket.get('name') not in REVIEWERS
                    or reviewer_open_id(directory, ticket['name'], app_id) != actor['id']
                    or not item or ticket.get('question_id') != item.get('question_id')
                    or issue_id not in ticket.get('issue_ids', [])):
                raise core.LearningError('只能打开本人收到的质疑题目。', 403)
            if expired(ticket.get('sent_at') or ticket.get('created_at')):
                raise core.LearningError(EXPIRED_CARD_MESSAGE, 403)
        elif workbench_scopes is not None and (not item or item.get('scope') not in workbench_scopes):
            raise core.LearningError('当前账号无权处理此楼栋质疑。', 403)
        elif not item:
            raise core.LearningError('质疑记录不存在。', 404)
        question = service._question(item['question_id'], conn)
        if question.get('status') == 'deleted':
            raise core.LearningError('题目已删除，请核对质疑记录。', 409)
        pending = service.open_question_issues(conn, question['id'])
        if ticket_id:
            pending = [i for i in pending if i['id'] in ticket['issue_ids']]
        elif workbench_scopes is not None:
            pending = [i for i in pending if i.get('scope') in workbench_scopes]
        elif not group:
            pending = [i for i in pending if i['id'] == issue_id]
        editable = bool(pending) or (actor.get('is_admin') and not ticket_id and not group)
        if edits is not None:
            identity = [issue_id, actor['id'], ticket_id]
            if workbench_scopes is not None:
                identity.extend(['workbench', workbench_scopes])
            elif group:
                identity.append('group')
            receipt_id = 'issue-revision:' + core.digest(identity)
            fingerprint = core.digest(edits)
            receipt = service._get('local', receipt_id, conn) or {}
            replay = receipt.get('request') == fingerprint and receipt.get('saved_version') == question['version']
            if not replay:
                if not editable:
                    raise core.LearningError('该题的质疑已处理，请读取最新版本。', 409)
                question = save_revision(service, conn, question, pending, actor, edits, edits.get('version'),
                                         edits.get('issues_version'), '已修订题目与答案')
                service._put('local', receipt_id, {'request':fingerprint, 'saved_version':question['version']}, conn, False)
                pending = []
        fields = {k:question.get(k) for k in ('id','version','bank','status','type','type_label','stem','options',
                                               'correct_option_ids','answer_text','analysis')}
        # An answer attachment can satisfy interview validation. Its URL or token is not needed here.
        fields['attachments'] = [{'kind':'answer'} for a in question.get('attachments', []) if a.get('kind') == 'answer']
        reports = {'feedback': [{key: i.get(key, '') for key in ('id', 'scope', 'description', 'suggestion', 'created_at')}
                                for i in pending]} if group else {}
        return {'question': fields, 'issues_version': issue_version(pending), 'reason': item.get('description',''),
                'editable': bool(pending) or bool(actor.get('is_admin') and not ticket_id and not group), 'resolved': not pending,
                **reports,
                'sync_pending': bool(question.get('sync_pending') or question.get('_dirty'))}


def apply(service, auth, payload, app_id):
    header, event = payload.get('header') or {}, payload.get('event') or {}
    action, context = event.get('action') or {}, event.get('context') or {}
    value = action.get('value') or {}
    oid = (event.get('operator') or {}).get('open_id', '')
    identity, token = value.get('ticket'), value.get('token')
    if (header.get('app_id') != app_id or header.get('event_type') != 'card.action.trigger'
            or value.get('kind') != KIND or not isinstance(identity, str)
            or not re.fullmatch(r'issue-card:[a-f0-9]{64}', identity) or not isinstance(token, str)
            or not isinstance(oid, str) or not re.fullmatch(r'ou_[A-Za-z0-9]+', oid)):
        raise core.LearningError('质疑卡片回调无效。', 403)
    directory, ready, current_app = current_directory(service)
    if not ready or current_app != app_id or not authorized(auth, oid, app_id):
        raise core.LearningError('当前账号无权处理此质疑。', 403)
    with service.transaction() as conn:
        if not service.settings()['enabled']:
            raise core.LearningError('画像学练暂未启用。', 503)
        ticket = service._get('local', identity, conn)
        if (not ticket or ticket.get('status') != 'sent' or ticket.get('app_id') != app_id
                or ticket.get('target') != oid or ticket.get('name') not in REVIEWERS
                or reviewer_open_id(directory, ticket['name'], app_id) != oid
                or not isinstance(ticket.get('token'), str) or not hmac.compare_digest(token, ticket['token'])
                or not ticket.get('message_id') or ticket['message_id'] != context.get('open_message_id')
                or not ticket.get('chat_id') or ticket['chat_id'] != context.get('open_chat_id')):
            raise core.LearningError('只能操作发送给本人的原质疑卡片。', 403)
        if expired(ticket.get('sent_at') or ticket.get('created_at')):
            return {'ok': True, 'toast': EXPIRED_CARD_MESSAGE, 'card': expired_card()}
        if value.get('action') not in {'open', 'save'}:
            raise core.LearningError('无效的质疑操作。')
        qid = ticket['question_id']
        question = service._get('question', qid, conn)
        issues = service.open_question_issues(conn, qid)
        if 'issue_ids' in ticket:
            issues = [i for i in issues if i['id'] in ticket['issue_ids']]
        if not issues:
            return {'ok': True, 'toast': '该题的质疑已处理。', 'card': card('质疑已关闭', [
                block((question or {}).get('stem', '')[:1000]), block('当前答案：' + answer(question or {})[:1000])], 'green')}
        if not question or question.get('status') == 'deleted':
            raise core.LearningError('原题已移除或题库暂未同步，请在灯塔核对质疑记录。', 409)
        if value['action'] == 'open':
            if 'issue_ids' not in ticket:
                ticket['issue_ids'] = [i['id'] for i in issues]
                service._put('local', identity, ticket, conn, False)
            return {'ok': True, 'card': summary(service, ticket, question, issues), 'toast': '已读取最新题目'}
        require_revision(question, issues, value.get('version'), value.get('issues'))
        edits, remark = changes(question, action.get('form_value'))
        updated = save_revision(service, conn, question, issues, {'id': oid, 'name': ticket['name']},
                                edits, value.get('version'), value.get('issues'), remark)
    return {'ok': True, 'toast': '题目已保存，质疑已处理。', 'card': card('质疑已处理', [
        block(updated['stem'][:1000]), block('修订后答案：' + answer(updated)[:1000]),
        *([block('已保存至灯塔，飞书题库将由后台同步。')] if updated.get('sync_pending') else [])], 'green')}


async def callback(runtime, payload, app_id):
    service = getattr(runtime, 'learning_service', None)
    if service is None:
        return {'ok': False, 'toast': '画像学练服务暂不可用，请稍后重试。'}
    try:
        return await asyncio.to_thread(apply, service, runtime.auth_manager, payload, app_id)
    except core.LearningError as exc:
        return {'ok': False, 'toast': str(exc)}
    except Exception:
        LOGGER.exception('学练质疑卡片操作失败')
        return {'ok': False, 'toast': '质疑操作未完成，请稍后重试。'}
