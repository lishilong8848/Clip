"""One morning card for the existing maintenance and learning group."""
import asyncio
import datetime as dt
import json
import logging
import secrets
from contextlib import closing
from uuid import NAMESPACE_URL, uuid5

from . import learning as core, learning_daily_report as daily
from .feishu_delivery import PublicFeishuSender, send_agent_message
from .learning_engagement import WEEKLY_CHAT_ID, rate
from .learning_sharing import SharingExercises, assigned_participants, published_in_week, sharing_weekly_group_card, weekly_report
from .learning_weekly_cards import key as weekly_ticket_key
from .planned_notice_deadlines import MAINTENANCE_GROUP_CHAT_ID, NS as MAINTENANCE_NS
from .planned_notice_deadlines import PlannedNoticeDeadlines, is_overdue_for_group, maintenance_deadline_card, notice_url
from .zhihang_data_digest import DAILY as ZHIHANG_DAILY


LOG = logging.getLogger(__name__)
RETRY_SECONDS = 300
RETRY_WINDOW = 3000
DIGEST_SECTIONS = ('maintenance', 'daily', 'weekly', 'sharing', 'zhihang', 'monthly_issues', 'event_overdue')


def digest_key(day):
    return 'group-digest:' + day


def send_digest_card(runtime, chat_id, card, message_uuid, app_id):
    sender = getattr(runtime, 'feishu_public_sender', None)
    loop = getattr(sender, 'loop', None)
    if not loop or not loop.is_running():
        raise RuntimeError('飞书智能体发送器尚未就绪')
    future = asyncio.run_coroutine_threadsafe(send_agent_message(runtime, chat_id, card,
        receive_id_type='chat_id', message_uuid=message_uuid, expected_app_id=app_id), loop)
    try:
        return future.result(timeout=15)
    finally:
        if not future.done():
            future.cancel()


def monthly_issue_report(current, conn):
    from .learning_completion import date_of
    end = (current.date().replace(day=1) - dt.timedelta(days=1))
    start, end = end.replace(day=1).isoformat(), end.isoformat()
    people, unidentified = {}, 0
    # Each document represents one submitted issue, including subsequent handling and supplements.
    rows = conn.execute("""
        SELECT COALESCE(NULLIF(i.person_id,''), json_extract(i.payload,'$.person.id')) AS pid,
               json_extract(p.payload,'$.name') AS current_name,
               json_extract(i.payload,'$.person.name') AS reported_name,
               json_extract(i.payload,'$.created_at') AS submitted_at, i.day
        FROM documents i LEFT JOIN documents p ON p.kind='person'
             AND p.key=COALESCE(NULLIF(i.person_id,''), json_extract(i.payload,'$.person.id'))
        WHERE i.kind='issue'
        ORDER BY submitted_at, i.key
    """)
    for row in rows:
        date = date_of(row['submitted_at']) or date_of(row['day'])
        if not start <= date <= end:
            continue
        if not row['pid']:
            unidentified += 1
            continue
        entry = people.setdefault(row['pid'], {'name': '', 'count': 0})
        name = (' '.join(core.text(row['current_name']).split()) or
                ' '.join(core.text(row['reported_name']).split()))
        if name:
            entry['name'] = name
        entry['count'] += 1
    items = [item for _, item in sorted(people.items(),
                                      key=lambda pair: (-pair[1]['count'], pair[1]['name'], pair[0]))]
    return {'date': start, 'end': end, 'items': items,
            'unidentified': unidentified, 'total': sum(item['count'] for item in items) + unidentified}


def render_digest(job, *, remaining=None, preview=False):
    url = job['url']

    def markdown(text):
        return {'tag': 'markdown', 'content': text}

    def muted(text):
        return f'<font color="grey">{text}</font>'

    elements = [markdown(muted(f"{job['date']}（北京时间）"))]
    if preview:
        elements.append(markdown(muted('以下为示例数据，仅用于查看卡片样式。')))

    def section(title, content):
        elements.extend([{'tag': 'hr'}, markdown(f'**{title}**'), *content])

    def links(*actions):
        return markdown(' · '.join(f'[{label}]({target})' for label, target in actions))

    if report := job.get('zhihang'):
        content = [markdown(muted(f"报告日期 {report['date']}"))]
        for item in report['sections']:
            lines = [f"**{item['title']}**"]
            if error := item.get('error'):
                lines.append(f'<font color="orange">**数据待核对**</font> · {error}')
            elif counts := item.get('counts'):
                lines.append(' · '.join(f'{label} <font color="{color}">**{count}**</font> {unit}'
                                        for label, count, unit, color in counts))
                lines.extend(f'• {detail}' for detail in item['details'])
            else:
                lines.append(item['text'])
            hidden = item.get('hidden', 0)
            overflow = muted(f'另有 {hidden} 项') + ' · ' if hidden else ''
            lines.append(f"{overflow}[查看原表]({item['url']})")
            content.append(markdown('\n'.join(lines)))
        section('智航数据同步', content)

    if report := job.get('event_overdue'):
        content = [markdown(f'<font color="orange">**{report["summary"]}**</font>')]
        # Keep user-supplied incident names out of Feishu markdown and mentions.
        content.extend({'tag': 'div', 'text': {'tag': 'plain_text', 'content': detail}}
                       for detail in report['details'])
        section('昨日事件通告超时', content)

    if maintenance := job.get('maintenance'):
        items = list(maintenance['snapshot'].values()) if remaining is None else remaining
        if items:
            captured = dt.datetime.fromtimestamp(maintenance['attempted_at'], core.TZ)
            card = maintenance_deadline_card(items, captured, preview=preview, token=maintenance['token'],
                                             links=maintenance['links'], limit=8)
            section(f'维保通告到期未发 · <font color="orange">{len(items)} 项</font>', [*card['elements'][1:],
                    links(('通告办理', url + '/workbench-lite?work_type=maintenance'))])
        elif remaining is not None:
            elements.append(markdown(muted('本卡维保提醒已处理。')))

    daily_offset = daily_length = 0
    if report := job.get('daily'):
        card = daily.render_card(report, url, compact=True)
        daily_offset = len(elements)
        section('昨日学练汇总', card['elements'][:-1])
        daily_length = len(elements) - daily_offset
        elements.append(links(*[(button['text']['content'], button['url']) for button in card['elements'][-1]['actions']]))

    if report := job.get('weekly'):
        items = report['items']
        answered = sum(item['answered'] for item in items)
        scores = [item['correct'] * 100 / item['choices'] for item in items if item['choices']]
        average = rate(round(sum(scores) / len(scores), 1) if scores else None)
        stats = f"参与 **{len(items)}** 人 · 首答 **{answered}** 题\n人均答题 **{answered / len(items):.1f}** 题 · 平均正确率 **{average}**"
        section('每周学练汇总', [markdown(muted(f"{report['date']} 至 {report['end']}")), markdown(stats),
                links(('查看周报明细', f"{url}/learning?view=overview&from={report['date']}&to={report['end']}"))])

    if report := job.get('monthly_issues'):
        items = report['items']
        participants = '已核对' if report['unidentified'] else '提出质疑'
        content = [markdown(muted(f"{report['date']} 至 {report['end']}")),
                   markdown(f"{participants} **{len(items)}** 人 · 共 **{report['total']}** 条")]
        if items:
            # Two columns fit narrow clients. Read the ranking left to right, then down.
            names = [f"{item['name'] or '姓名待核对'}  {item['count']} 次" for item in items]
            content.append({'tag': 'column_set', 'flex_mode': 'none', 'columns': [
                {'tag': 'column', 'width': 'weighted', 'weight': 1,
                 'elements': [{'tag': 'div', 'text': {'tag': 'plain_text', 'content': '\n'.join(names[index::2])}}]}
                for index in range(min(2, len(names)))]})
        if report['unidentified']:
            content.append(markdown(muted(f"另有 {report['unidentified']} 条提交人员待核对")))
        section('每月画像学练 · 题目质疑统计', content)

    if report := job.get('sharing'):
        card = sharing_weekly_group_card(report, url, limit=3)
        content = card['elements'][:-2]
        note = card['elements'][-2]['elements'][0]['content']
        button = card['elements'][-1]['actions'][0]
        section('分享会练习 · 每周汇总', [*content, markdown(muted(note)), links((button['text']['content'], button['url']))])

    if daily_length and len(json.dumps(elements, ensure_ascii=False).encode()) > 27000:
        report = job['daily']
        counts = f"排班日 {report['date']} · 未完成 {len(report['unfinished'])} 人次 · 未送达 {len(report['failed'])} 项 · 待核对 {len(report['unverified'])} 项"
        elements[daily_offset + 2:daily_offset + daily_length] = [markdown(counts)]
    return {'schema': '2.0', 'config': {'update_multi': True, 'wide_screen_mode': True},
            'header': {'title': {'tag': 'plain_text', 'content': '灯塔运维与学练汇总' + ('（样式预览）' if preview else '')},
                       'template': 'blue'},
            'body': {'elements': elements}}


class GroupDigest:
    def __init__(self, runtime, service, *, zhihang=None, inbox=None):
        self.runtime, self.service = runtime, service
        self.zhihang = zhihang
        self.inbox = inbox
        self.sharing_exercises = SharingExercises(service)

    def prior_share_attempt(self, job):
        if job.get('failures') or job.get('status') in {'sent', 'group_reserved', 'needs_review'}:
            return True
        status = self.delivery_status(str(uuid5(NAMESPACE_URL, job['id'])))
        return status in {'posting', 'pending', 'sending', 'uncertain', 'sent'}

    def delivery_status(self, identity):
        store = self.runtime.state_store
        key = PublicFeishuSender.route_key(WEEKLY_CHAT_ID, 'chat_id', identity)
        return (store.get_document('feishu_public_delivery', key) or {}).get('status')

    def sharing(self, start, end, conn):
        service = self.service
        identity = 'weekly:' + start + ':group'
        jobs = service._documents('sharing_delivery', start=start, end=start, conn=conn)
        attempted = [job for job in jobs if job['kind'] == 'weekly' and self.prior_share_attempt(job)]
        if any('reports' in job or not job.get('batch_id') for job in attempted):
            return None
        sent_batches = {job['batch_id'] for job in attempted}
        reports = []
        for batch in service._all('sharing_batch', conn):
            if batch['id'] in sent_batches or not published_in_week(batch, start, end):
                continue
            attempts = self.sharing_exercises.attempts(batch['id'], conn, summary=True)
            if len(attempts) != len(assigned_participants(batch)):
                raise ValueError('分享会题单恢复尚未齐全，等待重新核对。')
            reports.append(weekly_report(batch, attempts, end))
        if reports:
            reports.sort(key=lambda row: (row['title'], row['batch_id']))
            return {'id': identity, 'kind': 'weekly', 'date': start, 'end': end, 'reports': reports}
        return None

    def collect(self, job, current, settings, *, weekly_due):
        from .learning_shift_storage import current_directory
        service, runtime = self.service, self.runtime
        waiting = current.timestamp() - job['waiting_since'] < 600
        self.collect_zhihang(job, current)
        weekly_enabled = weekly_due and settings['weekly_report_enabled']
        monthly_enabled = current.day == 1 and settings['weekly_report_enabled']
        if not service._restored and waiting and (settings['enabled'] or weekly_enabled or monthly_enabled):
            raise RuntimeError('学练数据尚未恢复')
        store = runtime.state_store
        legacy = (store.get_document(MAINTENANCE_NS, job['date']) or {}).get('group_delivery') or {}
        if not (legacy.get('sent') or legacy.get('attempted_at')):
            try:
                deadlines = PlannedNoticeDeadlines(runtime.service, store, runtime.auth_manager, None, clock=core.now)
                items = deadlines.due(current, overdue_maintenance_only=True)
            except RuntimeError:
                if waiting:
                    raise
                LOG.warning('合并群提醒的维保来源尚未完整核验')
                items = {}
            if items:
                links = {k: notice_url(job['url'], item, item['scopes'][0]) for k, item in items.items()}
                job['maintenance'] = {'snapshot': items, 'token': secrets.token_urlsafe(32), 'links': links,
                                      'app_id': job['app_id'], 'attempted_at': current.timestamp()}

        yesterday = current.date() - dt.timedelta(days=1)
        daily_enabled = service._restored and settings['enabled']
        directory, ready, learning_app = current_directory(service) if daily_enabled else ({}, False, '')
        if daily_enabled and getattr(service, '_dated_roster', False):
            from .learning_reminders import roster_snapshot
            roster_snapshot(service, yesterday.isoformat(), current=current)
        with closing(service._connect()) as conn:
            conn.execute('BEGIN')
            if service._restored and monthly_enabled:
                report = monthly_issue_report(current, conn)
                if report['total']:
                    job['monthly_issues'] = report
            if daily_enabled:
                date = yesterday.isoformat()
                old = service._get('engagement', 'daily-report:' + date, conn) or {}
                if old.get('status') not in {'sent', 'needs_review'} and not old.get('attempted_at'):
                    trusted = ready and learning_app == job['app_id']
                    report = daily.collect(service, date, current, conn, directory if trusted else {}, learning_app if trusted else '')
                    if report.get('roster_unavailable') and waiting:
                        raise RuntimeError('昨日排班快照尚未核验')
                    if (any(report[k] for k in ('completed', 'unfinished', 'failed', 'question_issues', 'question_problem_count'))
                            or report['unverified'] and not report.get('roster_unavailable')):
                        job['daily'] = report
            if service._restored and weekly_enabled:
                last_monday = current.date() - dt.timedelta(days=7)
                start, end = last_monday.isoformat(), (last_monday + dt.timedelta(days=6)).isoformat()
                key = f'week:{start}:summary:group'
                weekly = service._get('engagement', key, conn) or {}
                ticket = service._get('engagement', 'weekly-card:' + weekly_ticket_key(key, WEEKLY_CHAT_ID), conn) or {}
                if waiting and not weekly and conn.execute("SELECT 1 FROM documents WHERE kind='person' LIMIT 1").fetchone():
                    raise RuntimeError('每周学练汇总尚未生成')
                if (weekly.get('status') == 'pending' and weekly.get('items') and not weekly.get('sent_to')
                        and not (ticket.get('message_id') or ticket.get('attempted_at'))):
                    job['weekly'] = {k: weekly[k] for k in ('id', 'date', 'end', 'items')}
                try:
                    report = self.sharing(start, end, conn)
                except ValueError:
                    if waiting:
                        raise
                    LOG.warning('合并群提醒的分享会题单尚未完整核验')
                else:
                    if report:
                        job['sharing'] = report

        if self.inbox:
            from .dingtalk_deadlines import daily_report
            try:
                if report := daily_report(self.inbox, current.timestamp(), WEEKLY_CHAT_ID):
                    job['event_overdue'] = report
            except Exception as exc:
                if waiting:
                    raise
                LOG.warning('昨日事件通告未完整核对，本次群卡略过该栏目 %s', type(exc).__name__)

    def collect_zhihang(self, job, current):
        job.pop('zhihang', None)
        job['zhihang_followup'] = None
        if self.zhihang and (report := self.zhihang.group_report(current)):
            if report.get('pending_members'):
                job['zhihang_followup'] = report
            else:
                job['zhihang'] = report

    def recover_legacy_zhihang_followup(self, job, current):
        if not self.zhihang or 'zhihang_followup' in job or job.get('zhihang'):
            return
        receipt = job.get('receipt') or {}
        if (receipt.get('chat_id') != WEEKLY_CHAT_ID or not job.get('message_id')
                or receipt.get('message_id') != job['message_id'] or receipt.get('sender_app_id') != job.get('app_id')
                or self.runtime.auth_manager.current_feishu_app_id() != job.get('app_id')):
            return
        if report := self.zhihang.group_report(current):
            members = report.get('pending_members') or [item['kind'] for item in report['sections']]
            self.zhihang.record_group_receipt(job['date'], job['message_id'],
                followup={'date': report['date'], 'pending_members': members}, app_id=job['app_id'])

    def persist(self, job, *, reserve=False):
        service = self.service
        with service.transaction() as conn:
            identity = job['id']
            if reserve and (service._get('local', identity, conn) or {}).get('card'):
                return False
            service._put('local', identity, job, conn, False)
            if reserve or job['status'] == 'sent':
                for name, kind, key in [('daily', 'engagement', 'daily-report:' + (job.get('daily') or {}).get('date', '')),
                                        ('weekly', 'engagement', (job.get('weekly') or {}).get('id')),
                                        ('sharing', 'sharing_delivery', (job.get('sharing') or {}).get('id'))]:
                    if name not in job:
                        continue
                    subjob = service._get(kind, key, conn) or {'id': key, 'date': job[name]['date'],
                        'kind': 'daily_report' if name == 'daily' else 'weekly', 'attempt': 0, 'failures': 0}
                    subjob['group_digest'] = identity
                    subjob['status'] = 'group_reserved' if reserve else 'sent'
                    if name == 'daily':
                        subjob['report'] = job[name]
                    elif name == 'sharing':
                        subjob.update(reports=job[name]['reports'], end=job[name]['end'])
                    if job['status'] == 'sent':
                        subjob.update(message_id=job['message_id'], sent_at=job['sent_at'], error='')
                        if name == 'weekly':
                            subjob['sent_to'] = [WEEKLY_CHAT_ID]
                        if name == 'daily':
                            subjob['delivery'] = [job['receipt']]
                    service._put(kind, key, subjob, conn)
        return True

    def deliver(self, job):
        return send_digest_card(self.runtime, WEEKLY_CHAT_ID, job['card'], job['uuid'], job['app_id'])

    def tick(self, current):
        from .portal_service import external_real_write_guard
        service = self.service
        current = current.astimezone(core.TZ) if current.tzinfo else current.replace(tzinfo=core.TZ)
        if current.time() < daily.REPORT_TIME or service._stop.is_set():
            return
        guard = external_real_write_guard()
        if guard.get('mock_external') or not guard.get('real_write_allowed') or WEEKLY_CHAT_ID != MAINTENANCE_GROUP_CHAT_ID:
            return
        day = current.date().isoformat()
        weekly_due = current.weekday() == 0
        identity = digest_key(day)
        checked = current.timestamp()
        job = service._get('local', identity) or {}
        if job.get('status') == 'sent':
            try:
                self.recover_legacy_zhihang_followup(job, current)
            except Exception as exc:
                LOG.warning('原群卡智航补报登记待重试: %s', type(exc).__name__)
            return
        if job.get('status') == 'needs_review' or job.get('due_at', 0) > checked:
            return
        waiting_since = job.get('waiting_since', checked)
        try:
            snapshot = (job.get('maintenance') or {}).get('snapshot') or {}
            overdue = {key: item for key, item in snapshot.items() if is_overdue_for_group(item, current.date())}
            remove_maintenance = len(overdue) != len(snapshot)
            remove_weekly = not weekly_due and ('weekly' in job or 'sharing' in job)
            remove_monthly = current.day != 1 and 'monthly_issues' in job
            stale_zhihang = any(item.get('error') for item in (job.get('zhihang') or {}).get('sections', []))
            remove_events = False
            if report := job.get('event_overdue'):
                from .dingtalk_deadlines import report_allowed
                remove_events = not report_allowed(self.inbox, report, WEEKLY_CHAT_ID)
            if job.get('card') and (remove_maintenance or remove_weekly or remove_monthly or stale_zhihang or remove_events):
                # The sender saves its route before posting, so only an unclaimed payload can change safely.
                if self.delivery_status(job['uuid']) is not None:
                    job.update(status='needs_review', error='旧群卡含不符合本次发送条件的内容，请核对原回执；已停止重试。')
                    self.persist(job)
                    return
                if remove_weekly:
                    job.pop('weekly', None)
                    job.pop('sharing', None)
                if remove_monthly:
                    job.pop('monthly_issues', None)
                if remove_events:
                    job.pop('event_overdue')
                if stale_zhihang:
                    self.collect_zhihang(job, current)
                if remove_maintenance:
                    if overdue:
                        maintenance = job['maintenance']
                        maintenance['snapshot'] = overdue
                        maintenance['links'] = {key: maintenance['links'][key] for key in overdue}
                    else:
                        job.pop('maintenance')
                if any(k in job for k in DIGEST_SECTIONS):
                    job['card'] = render_digest(job)
                else:
                    job.pop('card')
                self.persist(job)
            if not job.get('card'):
                app_id = self.runtime.auth_manager.current_feishu_app_id()
                url = (service.portal_url() or '').rstrip('/')
                if not app_id or not url:
                    return
                job = {'id': identity, 'date': day, 'app_id': app_id, 'url': url, 'status': 'pending', 'waiting_since': waiting_since,
                       'uuid': str(uuid5(NAMESPACE_URL, identity + ':' + WEEKLY_CHAT_ID))}
                self.collect(job, current, service.settings(), weekly_due=weekly_due)
                if not any(k in job for k in DIGEST_SECTIONS):
                    self.persist({**job, 'due_at': checked + RETRY_SECONDS})
                    return
                job.update(card=render_digest(job), attempted_at=checked, due_at=checked + RETRY_SECONDS)
                if not self.persist(job, reserve=True):
                    return
            settings = service.settings()
            disabled = ('daily' in job and not settings['enabled']) or (
                any(k in job for k in ('weekly', 'sharing', 'monthly_issues')) and not settings['weekly_report_enabled'])
            if report := job.get('event_overdue'):
                from .dingtalk_deadlines import report_allowed
                disabled = disabled or not report_allowed(self.inbox, report, WEEKLY_CHAT_ID)
            if report := job.get('zhihang'):
                disabled = disabled or not self.zhihang or not self.zhihang.joins_group() or (
                    {item['kind'] for item in report['sections']} - set(self.zhihang.members(ZHIHANG_DAILY)))
            expired_retry = (checked - job['attempted_at'] > RETRY_WINDOW
                             and self.delivery_status(job['uuid']) in {'posting', 'pending', 'sending', 'uncertain'})
            if self.runtime.auth_manager.current_feishu_app_id() != job['app_id'] or disabled or expired_retry:
                job.update(status='needs_review', error='原群卡回执待核对，已停止自动重试。')
                self.persist(job)
                return
            if service._stop.is_set() or core.now().astimezone(core.TZ).date().isoformat() != day:
                return
            receipt = self.deliver(job)
            if (not receipt.get('message_id') or receipt.get('chat_id') != WEEKLY_CHAT_ID
                    or receipt.get('sender_app_id') != job['app_id'] or receipt.get('message_uuid') != job['uuid']):
                raise ValueError('群卡回执与原任务不一致')
            if self.zhihang and (job.get('zhihang') or job.get('zhihang_followup')):
                self.zhihang.record_group_receipt(day, receipt['message_id'],
                    followup=job.get('zhihang_followup'), app_id=job['app_id'])
            job.update(status='sent', sent_at=current.isoformat(timespec='seconds'), error='',
                       message_id=receipt['message_id'], receipt=receipt)
            self.persist(job)
        except Exception as exc:
            LOG.warning('合并群提醒等待重试: %s', type(exc).__name__)
            if job.get('status') == 'sent':
                return
            if not job.get('card'):
                job = {'id': identity, 'date': day, 'status': 'pending', 'waiting_since': waiting_since}
            self.persist({**job, 'due_at': checked + RETRY_SECONDS})
