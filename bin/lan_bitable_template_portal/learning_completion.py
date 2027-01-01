"""Daily projections; reads never refresh directories, send, or enqueue cloud writes."""
import copy
import datetime as dt
import hashlib
import json
from collections import Counter, defaultdict
from contextlib import closing

from . import learning as core
from .learning_schedule import paper_shift, publish_at, roster_home, scheduled_paper, windows

KIND = 'daily_progress'
VERSION = 1
RULE_VERSION = 3
COUNTS = ('answered', 'correct', 'objective_answered', 'answer_viewed', 'answer_view_unknown')
STATES = ('未安排', '未到时', '待答', '答题中', '已完成', '逾期', '待核对')
ROLLOVER_INCIDENT = '2026-12-17'
DISPLAY_FIELDS = {'日期': 5, '人员标识': 1, '姓名': 1, '楼栋': 1, '班次': 1, '完成状态': 1,
                  '应答题数': 2, '已答题数': 2, '正确题数': 2, '首次客观正确率': 2,
                  '看答案后数': 2, '主动练习量': 2, '复习次数': 2, '更新时间': 5}


def day(value):
    try:
        result = dt.date.fromisoformat(str(value))
        if result.isoformat() != value:
            raise ValueError()
        return result.isoformat()
    except (TypeError, ValueError):
        raise core.LearningError('请选择有效统计日期。') from None


def date_of(value):
    try:
        parsed = dt.datetime.fromisoformat(value)
        return (parsed.astimezone(core.TZ) if parsed.tzinfo else parsed.replace(tzinfo=core.TZ)).date().isoformat()
    except (ValueError, TypeError):
        return ''


def key(date, pid):
    return 'daily:' + date + ':' + pid


def request_recompute(service, dates):
    if not getattr(service, '_completion_enabled', False):
        return
    with service.transaction() as conn:
        for date in set(dates):
            try:
                date = day(date)
            except core.LearningError:
                continue
            service._put('local', 'completion_pending:' + date, {'date': date}, conn, False)
    service._wake.set()


def _snapshot(service, date):
    from .learning_reminders import ROSTER_VERSION, snapshot_date_verified
    value = service._get('local', 'shift_roster:' + date) or service._get('local', 'shift_roster') or {}
    if (getattr(service, '_dated_roster', False) and not value.get('dated_source') and
            (date == ROLLOVER_INCIDENT or date >= (core.now().date() - dt.timedelta(days=1)).isoformat())):
        return None
    return value if (value.get('date') == date and value.get('version') == ROSTER_VERSION
        and isinstance(value.get('people'), list) and (not value.get('observed_at') or snapshot_date_verified(value, date))) else None


def _status(task, current):
    if task.get('cancelled'):
        return '未安排'
    if task.get('uncertain') or task.get('assigned') is None:
        return '待核对'
    assigned, answered = task.get('assigned', 0), task.get('answered', 0)
    if assigned and answered >= assigned:
        return '已完成'
    try:
        start = dt.datetime.fromisoformat(task['start_at'])
        start = start.astimezone(core.TZ) if start.tzinfo else start.replace(tzinfo=core.TZ)
        due = dt.datetime.fromisoformat(task['due_at']) if task.get('due_at') else None
        if due:
            due = due.astimezone(core.TZ) if due.tzinfo else due.replace(tzinfo=core.TZ)
    except (ValueError, TypeError, KeyError):
        return '待核对'
    if current < start:
        return '未到时'
    if due and current >= due:
        return '逾期'
    return '答题中' if answered or task.get('started') else '待答'


def _delivery(value):
    if value.get('status') == 'sent' or value.get('sent_at'):
        return '已发送'
    if value.get('status') == 'skipped_completed':
        return '无需发送'
    if value.get('error') or value.get('last_error') or value.get('status') in {'failed', 'expired'}:
        return '发送失败'
    return '待发送' if value else '未记录'


def _paper_task(paper, record, date, shift, current, notification=None):
    questions = [q for q in paper.get('questions', []) if not q.get('invalid')]
    counts = Counter()
    for question in questions:
        entry = record.get('entries', {}).get(question['id'], {})
        attempt = entry.get('attempt')
        if not attempt or entry.get('needs_review'):
            continue
        counts['answered'] += 1
        if question.get('type') != 'interview' and isinstance(attempt.get('correct'), bool):
            counts['objective_answered'] += 1
            counts['correct'] += int(attempt['correct'])
        evidence = attempt.get('answer_view_snapshot')
        if isinstance(evidence, dict) and evidence.get('version') == 1:
            counts['answer_viewed'] += int(bool(evidence.get('answer_before_submit')))
            counts['answer_view_unknown'] += int(bool(evidence.get('legacy_unknown')) and not evidence.get('answer_before_submit'))
        else:
            counts['answer_view_unknown'] += 1
    start, due = windows(date, shift) if shift in {'白', '夜'} else (
        dt.datetime.combine(dt.date.fromisoformat(date), dt.time.min, core.TZ),
        dt.datetime.combine(dt.date.fromisoformat(date) + dt.timedelta(days=1), dt.time.min, core.TZ))
    if paper.get('created_at'):
        try:
            issued = dt.datetime.fromisoformat(paper['created_at'])
            start = max(start, issued.astimezone(core.TZ) if issued.tzinfo else issued.replace(tzinfo=core.TZ))
        except ValueError:
            pass
    task = {'task_id': paper['id'], 'source': 'paper', 'shift': shift, 'scope': paper.get('scope', ''),
            'start_at': start.isoformat(), 'due_at': due.isoformat(), 'assigned': len(questions),
            **{field: counts[field] for field in ('answered', 'correct', 'objective_answered', 'answer_viewed', 'answer_view_unknown')},
            'started': bool(paper.get('started_at')),
            'uncertain': not questions or any(entry.get('needs_review') for entry in record.get('entries', {}).values()),
            'delivery_status': _delivery(notification or {})}
    task['status'] = _status(task, current)
    return task


def _data(service, conn=None):
    kinds = ('person', 'paper', 'record', KIND, 'notification',
             'sharing_batch', 'sharing_attempt', 'sharing_delivery')
    if conn is not None:
        return {kind: service._all(kind, conn) for kind in kinds}
    with closing(service._connect()) as conn:
        conn.execute('BEGIN')
        return {kind: service._all(kind, conn) for kind in kinds}


def add_practice(tasks, papers, records, date, current, duties=()):
    """Credit each autonomous first answer to one matching duty; never alter its paper."""
    sources = set()
    substitutes = {(d['scope'], d['shift']): roster_home(d) for d in duties if d.get('home_scope')}
    for task in tasks:
        previous = task.pop('practice_counts', {})
        for field in COUNTS:
            task[field] = max(0, (task.get(field) or 0) - previous.get(field, 0))
    for paper in papers:
        if paper.get('mode') != 'practice' or paper.get('deleted_at'):
            continue
        record = records.get(paper['id'], {})
        if record.get('person_id') not in (None, '', paper.get('person_id')):
            continue
        for question in paper.get('questions', []):
            entry = record.get('entries', {}).get(question['id'], {})
            attempt = entry.get('attempt')
            if question.get('invalid') or entry.get('needs_review') or not attempt:
                continue
            try:
                submitted = dt.datetime.fromisoformat(attempt['submitted_at'])
                submitted = submitted.astimezone(core.TZ) if submitted.tzinfo else submitted.replace(tzinfo=core.TZ)
            except (KeyError, ValueError, TypeError):
                continue
            if submitted > current:
                continue
            matches = []
            for task in tasks:
                if (task['source'] not in {'paper', 'roster'} or task.get('uncertain') or task.get('cancelled')
                        or not task.get('assigned') or task['shift'] not in {'白', '夜'}
                        or (task['scope'] != paper.get('scope') and
                            substitutes.get((task['scope'], task['shift'])) != paper.get('scope'))):
                    continue
                start, end = windows(date, task['shift'])
                if start <= submitted < end:
                    matches.append(task)
            if len(matches) != 1:
                continue
            task = matches[0]
            counts = task.setdefault('practice_counts', {field: 0 for field in COUNTS})
            counts['answered'] += 1
            if question.get('type') != 'interview' and isinstance(attempt.get('correct'), bool):
                counts['objective_answered'] += 1
                counts['correct'] += int(attempt['correct'])
            evidence = attempt.get('answer_view_snapshot')
            evidence = evidence if isinstance(evidence, dict) else {}
            viewed = evidence.get('version') == 1 and evidence.get('answer_before_submit')
            counts['answer_viewed'] += int(bool(viewed))
            counts['answer_view_unknown'] += int(evidence.get('version') != 1 or bool(evidence.get('legacy_unknown') and not viewed))
            sources.add(paper['id'])
    for task in tasks:
        for field, count in task.get('practice_counts', {}).items():
            task[field] = (task.get(field) or 0) + count
        task['status'] = _status(task, current)
    return sources


def daily_progress(service, date, current, conn=None, *, data=None):
    grouped = defaultdict(list)
    for row in project(service, date, current=current, data=data if data is not None else _data(service, conn)):
        for task in row['tasks']:
            if task['source'] in {'paper', 'roster'}:
                grouped[row['person_id'], task['scope'], task['shift']].append(task)
    return {key: values[0] for key, values in grouped.items() if len(values) == 1}


def _sharing_tasks(data, pid, date, current):
    batches = data['_sharing_batches']
    attempts = data['_sharing_by_person'].get(pid, [])
    pairs = Counter(a.get('batch_id') for a in attempts)
    seen = set()
    for attempt in attempts:
        batch = batches.get(attempt.get('batch_id'))
        # Classroom quizzes are tracked in their own roster, outside the shift requirement.
        if not batch or batch.get('exercise_kind') == 'quiz' or attempt.get('person_id') != pid or attempt.get('open_id') in batch.get('excluded_open_ids', []):
            continue
        business_date = batch.get('business_date') or date_of(batch.get('published_at')) or batch.get('date')
        if business_date != date:
            continue
        if batch['id'] in seen:
            continue
        seen.add(batch['id'])
        questions = {q['id']: q for q in batch.get('questions', [])}
        ids = attempt.get('question_ids', [])
        submitted = bool(attempt.get('submitted_at'))
        objective = sum(questions.get(qid, {}).get('type') in {'single', 'multiple'} for qid in ids)
        job = data['_paper_delivery'].get(attempt['id'], {})
        evidence = attempt.get('answer_view_snapshot', {})
        score = attempt.get('correct')
        conflict = (pairs[batch['id']] != 1 or len(ids) != len(set(ids)) or any(qid not in questions for qid in ids)
                    or submitted and (type(score) is not int or not 0 <= score <= objective))
        task = {'task_id': attempt['id'], 'source': 'sharing', 'scope': attempt.get('scope', ''),
                'batch_id': batch['id'],
                'shift': batch.get('shift', ''), 'start_at': batch.get('published_at', ''),
                'due_at': batch.get('due_at') or batch.get('closed_at', ''),
                'assigned': len(ids), 'answered': len(ids) if submitted else 0,
                'correct': score if submitted and not conflict else 0,
                'objective_answered': objective if submitted else 0,
                'answer_viewed': len(ids) if submitted and evidence.get('answer_before_submit') else 0,
                'answer_view_unknown': len(ids) if submitted and (evidence.get('version') != 1 or
                    evidence.get('legacy_unknown') and not evidence.get('answer_before_submit')) else 0,
                'started': bool(attempt.get('draft_answers')), 'uncertain': not ids or conflict or batch.get('status') == 'closed' and not batch.get('closed_at'),
                'delivery_status': _delivery(job or {'status': attempt.get('delivery_status')})}
        if conflict:
            task.update(assigned=None, answered=0, correct=0, objective_answered=0, answer_viewed=0, answer_view_unknown=0)
        task['status'] = _status(task, current)
        yield task


def project(service, date, *, current=None, data=None, scope='', entry_directory=None):
    from .learning_onboarding import daily_eligibility, directory_for_learning

    date = day(date)
    current = current or core.now()
    current = current.astimezone(core.TZ) if current.tzinfo else current.replace(tzinfo=core.TZ)
    data = data or _data(service)
    if entry_directory is None:
        entry_directory = directory_for_learning(service)
    by_person, sharing_by_person, deleted_by_person = defaultdict(list), defaultdict(list), defaultdict(list)
    for attempt in data['sharing_attempt']:
        if attempt.get('deleted_at'):
            continue
        sharing_by_person[attempt.get('person_id')].append(attempt)
    batches = {b['id']: b for b in data['sharing_batch'] if b.get('status') in {'published', 'closed'}}
    data = {**data, '_sharing_batches': batches, '_sharing_by_person': sharing_by_person,
            '_paper_delivery': {j.get('attempt_id'): j for j in data['sharing_delivery'] if j.get('kind') == 'paper'}}
    records = {item['id']: item for item in data['record']}
    saved = {item['person_id']: item for item in data[KIND] if item.get('date') == date and valid(item)}
    people = {p['id']: p for p in data['person'] if p.get('active') or p['id'] in saved}
    papers = [p for p in data['paper'] if p.get('person_id') and not p.get('deleted_at')]
    for paper in data['paper']:
        if paper.get('deleted_at') and paper.get('date') == date and paper.get('mode') != 'practice':
            deleted_by_person[paper.get('person_id')].append(paper)
    for paper in papers:
        by_person[paper['person_id']].append(paper)
        if paper.get('date') == date and paper.get('person'):
            people.setdefault(paper['person_id'], paper['person'])
    for attempt in data['sharing_attempt']:
        if attempt.get('deleted_at'):
            continue
        batch = batches.get(attempt.get('batch_id'), {})
        business_date = batch.get('business_date') or date_of(batch.get('published_at')) or batch.get('date')
        pid = attempt.get('person_id')
        if batch and business_date == date and isinstance(pid, str) and pid:
            scope_value = attempt.get('scope')
            people.setdefault(pid, {'id': pid, 'name': attempt.get('name') or '', 'active': False,
                                    'scopes': [scope_value] if scope_value in core.SCOPES else []})
    for pid, value in saved.items():
        people.setdefault(pid, value['person'])
    owners, aliases = defaultdict(set), defaultdict(set)
    for pid, person in people.items():
        for oid in person.get('login_ids') or []:
            owners[oid].add(pid)
        for alias in person.get('aliases') or []:
            aliases[alias].add(pid)
    roster = _snapshot(service, date)
    actual_roster_missing = (getattr(service, '_dated_roster', False) and not roster
                             and (date == ROLLOVER_INCIDENT or date >= (current.date() - dt.timedelta(days=1)).isoformat()))
    roster_read_failed = not roster and any(
        (service._get('local', name) or {}).get('date') == date
        for name in ('shift_roster_retry:' + date, 'shift_roster_retry'))
    planned, uncertain_scopes = defaultdict(list), set()
    if roster:
        for duty in roster['people']:
            if not isinstance(duty, dict) or duty.get('scope') not in core.SCOPES:
                uncertain_scopes.update(core.SCOPES)
                continue
            pid = duty.get('person_id')
            candidates = {pid} if pid in people else owners.get(duty.get('open_id'), set())
            if pid not in people and roster.get('dated_source') and duty.get('record_id'):
                candidates = aliases.get('directory:' + duty['record_id']) or candidates
            if len(candidates) != 1 or duty.get('shift') not in {'白', '夜'}:
                uncertain_scopes.add(duty.get('scope'))
                continue
            pid = next(iter(candidates))
            if roster_home(duty) not in people[pid].get('scopes', []):
                uncertain_scopes.add(duty.get('scope'))
                continue
            if not any(d['scope'] == duty['scope'] and d['shift'] == duty['shift'] for d in planned[pid]):
                planned[pid].append(duty)
    rows = []
    notifications = [n for n in data['notification'] if n.get('date') == date]
    for pid, person in people.items():
        old = saved.get(pid, {})
        duties = [d for d in planned.get(pid, []) if not scope or d['scope'] == scope]
        tasks = []
        person_papers = by_person[pid]
        exempt = daily_eligibility(person, date, entry_directory)[0] == 'exempt' or any(
            daily_eligibility(duty, date, entry_directory)[0] == 'exempt' for duty in duties)
        if exempt:
            duties = []
        dated = bool(roster and roster.get('dated_source'))
        daily = [p for p in person_papers if not actual_roster_missing and p.get('date') == date
                 and p.get('mode') != 'practice' and not exempt]
        deleted = deleted_by_person[pid]
        if dated:
            daily = [scheduled_paper(p, planned[pid]) for p in daily]
            deleted = [scheduled_paper(p, planned[pid]) for p in deleted]
        if scope:
            daily = [p for p in daily if p.get('scope') == scope]
        shifts = {duty['shift'] for duty in duties}
        explicit = {(p.get('scope'), p.get('shift')) for p in daily + deleted
                    if p.get('shift') in shifts}
        for paper in daily:
            shift = paper_shift(paper, duties) if dated else paper.get('shift') or (next(iter(shifts)) if len(shifts) == 1 else '')
            if dated and not shift:
                continue
            if dated and paper.get('shift') != shift and (paper.get('scope'), shift) in explicit:
                continue
            notice = next((n for n in notifications if
                           (n.get('paper_id') == paper['id'] or n.get('open_id') in (person.get('login_ids') or []) and n.get('shift') == shift)), {})
            task = _paper_task(paper, records.get(paper['id'], {}), date, shift, current, notice)
            if not shift and len(shifts) > 1:
                task.update(uncertain=True, assigned=None, answered=0, correct=0, objective_answered=0,
                            answer_viewed=0, answer_view_unknown=0, status='待核对')
            tasks.append(task)
        from .learning_reminders import shift_times
        for duty in duties:
            if any(task['shift'] == duty['shift'] and task['scope'] == duty['scope'] for task in tasks):
                continue
            if dated and any(p.get('scope') == duty['scope'] and paper_shift(p, duties) == duty['shift']
                             for p in deleted):
                continue
            start, due = windows(date, duty['shift'])
            published = publish_at(date, duty['shift'], shift_times(service.settings())[duty['shift']])
            task = {'task_id': 'roster:' + date + ':' + duty['scope'] + ':' + duty['shift'] + ':' + pid, 'source': 'roster',
                    'shift': duty['shift'], 'scope': duty['scope'], 'start_at': max(start, published).isoformat(),
                    'due_at': due.isoformat(), 'assigned': sum(core.QUOTAS.values()), 'answered': 0,
                    'correct': 0, 'objective_answered': 0, 'answer_viewed': 0, 'answer_view_unknown': 0,
                    'delivery_status': _delivery(next((n for n in notifications if
                        n.get('open_id') == duty.get('open_id') and n.get('shift') == duty['shift']), {}))}
            task['status'] = _status(task, current)
            tasks.append(task)
        # A restored frozen plan remains evidence when the local roster cache is absent.
        if not roster and not actual_roster_missing and not exempt:
            known = {task['task_id'] for task in tasks}
            for task in old.get('tasks', []):
                if (task.get('source') == 'roster' and (not scope or task.get('scope') == scope)
                        and task['task_id'] not in known and not any(t['shift'] == task['shift'] and t['scope'] == task['scope'] for t in tasks)):
                    task = copy.deepcopy(task)
                    if task.get('shift') in {'白', '夜'}:
                        task['due_at'] = windows(date, task['shift'])[1].isoformat()
                    task['status'] = _status(task, current)
                    tasks.append(task)
        practice_sources = add_practice(tasks, person_papers, records, date, current, duties)
        tasks.extend(t for t in _sharing_tasks(data, pid, date, current) if not scope or t['scope'] == scope)
        activity = Counter()
        practice_questions = set()
        source_papers = {task['task_id'] for task in tasks if task['source'] == 'paper'} | practice_sources
        for paper in person_papers:
            if scope and paper.get('scope') != scope:
                continue
            record = records.get(paper['id'], {})
            for question in paper.get('questions', []):
                if question.get('invalid'):
                    continue
                entry = record.get('entries', {}).get(question['id'], {})
                for index, attempt in enumerate([entry.get('attempt'), *entry.get('practice', [])]):
                    if not attempt or date_of(attempt.get('submitted_at')) != date:
                        continue
                    source_papers.add(paper['id'])
                    if paper.get('mode') == 'practice':
                        practice_questions.add((paper['id'], question['id']))
                        activity['practice_attempts'] += 1
                    if index:
                        activity['review_count'] += 1
        complete_roster = bool(roster or old.get('roster_verified')) and not roster_read_failed and not actual_roster_missing
        scopes = {d['scope'] for d in planned[pid]} if dated and planned[pid] else set(person.get('scopes') or [])
        scopes.update(t['scope'] for t in tasks if t.get('scope'))
        if scope and scope not in scopes:
            continue
        scopes = {scope} if scope else scopes
        unresolved = bool(scopes & uncertain_scopes)
        states = {task['status'] for task in tasks}
        status = next((state for state in ('待核对', '逾期', '答题中', '待答', '未到时') if state in states),
                      '已完成' if tasks else '未安排' if complete_roster else '待核对')
        if unresolved or not complete_roster:
            status = '待核对'
        totals = {field: sum(task.get(field) or 0 for task in tasks) for field in (
            'assigned', 'answered', 'correct', 'objective_answered', 'answer_viewed', 'answer_view_unknown')}
        value = {'schema_version': VERSION, 'id': key(date, pid), 'date': date, 'person_id': pid,
                 'person': {'id': pid, 'name': person.get('name', ''), 'scopes': sorted(scopes), 'active': bool(person.get('active'))},
                 'scopes': sorted(scopes),
                 'roster_verified': complete_roster and not unresolved, 'status': status, 'tasks': tasks,
                 'source_papers': sorted(source_papers),
                 **totals, 'practice_questions': len(practice_questions), 'practice_attempts': activity['practice_attempts'],
                 'review_count': activity['review_count'],
                 'accuracy': round(totals['correct'] * 100 / totals['objective_answered'], 1) if totals['objective_answered'] else None,
                 'delivery_failed': any(t.get('delivery_status') == '发送失败' for t in tasks)}
        value['source_revision'] = hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=True).encode()).hexdigest()
        value['updated_at'] = old.get('updated_at') if old.get('source_revision') == value['source_revision'] else current.isoformat(timespec='seconds')
        rows.append(value)
    return rows


def valid(value):
    try:
        return (isinstance(value, dict) and value.get('schema_version') == VERSION and
                value.get('id') == key(day(value['date']), value['person_id']) and
                isinstance(value['person_id'], str) and bool(value['person_id']) and
                isinstance(value.get('person'), dict) and value['person'].get('id') == value['person_id'] and
                isinstance(value['person'].get('name'), str) and value.get('status') in STATES and
                isinstance(value.get('scopes'), list) and all(s in core.SCOPES for s in value['scopes']) and
                all(type(value.get(k)) is int and value[k] >= 0 for k in (
                    'assigned', 'answered', 'correct', 'objective_answered', 'answer_viewed', 'answer_view_unknown',
                    'practice_questions', 'practice_attempts', 'review_count')) and
                isinstance(value.get('tasks'), list) and all(isinstance(t, dict) and isinstance(t.get('task_id'), str)
                    and t.get('source') in {'paper', 'roster', 'sharing'} and t.get('status') in STATES
                    and t.get('scope') in (*core.SCOPES, '') and t.get('shift') in {'', '白', '夜'}
                    and all(t.get(k) is None and k == 'assigned' or type(t.get(k)) is int and t[k] >= 0
                            for k in ('assigned', 'answered', 'correct', 'objective_answered', 'answer_viewed', 'answer_view_unknown'))
                    for t in value['tasks']) and bool(date_of(value.get('updated_at'))) and
                (value.get('accuracy') is None or type(value['accuracy']) in {int, float} and 0 <= value['accuracy'] <= 100))
    except (KeyError, TypeError, ValueError, core.LearningError):
        return False


def refresh(service, current=None):
    if not getattr(service, '_completion_enabled', False) or not service._restored:
        return
    current = current or core.now()
    current = current.astimezone(core.TZ) if current.tzinfo else current.replace(tzinfo=core.TZ)
    dates = {current.date().isoformat(), (current.date() - dt.timedelta(days=1)).isoformat()}
    # Existing verified paper dates can be backfilled; absent historical rosters stay unknown.
    previous_rules = (service._get('local', 'completion_initialized') or {}).get('rules_version')
    if previous_rules != RULE_VERSION and (previous_rules != 2 or not getattr(service, '_dated_roster', False)):
        dates.update(p['date'] for p in service._all('paper') if p.get('date') and p.get('person_id'))
        dates.update(b.get('business_date') or date_of(b.get('published_at')) for b in service._all('sharing_batch') if b.get('status') in {'published', 'closed'})
        for record in service._all('record'):
            for entry in record.get('entries', {}).values():
                dates.update(date_of(a.get('submitted_at')) for a in [entry.get('attempt') or {}, *entry.get('practice', [])])
    with closing(service._connect()) as conn:
        pending = {row[0]: row[1] for row in conn.execute("SELECT day,revision FROM documents WHERE kind='local' AND key LIKE 'completion_pending:%'")}
        dates.update(pending)
    dates = {value for value in dates if isinstance(value, str) and value and date_of(value + 'T00:00:00') == value}
    if getattr(service, '_shift_roster_reader', None):
        from .learning_reminders import roster_snapshot
        if getattr(service, '_dated_roster', False):
            # The recorded 17 December rollover incident must also be repaired
            # when a host installs the update after the next daily report.
            incident = ROLLOVER_INCIDENT
            old = service._get('local', 'shift_roster:' + incident) or {}
            retry = service._get('local', 'shift_roster_retry:' + incident) or {}
            incident_exists = old or retry or (previous_rules != RULE_VERSION and
                (service._documents('paper', start=incident, end=incident)
                 or service._documents('notification', start=incident, end=incident)))
            if incident_exists and not old.get('dated_source') and incident <= current.date().isoformat():
                dates.add(incident)
        for date in sorted(dates):
            if date >= (current.date() - dt.timedelta(days=1)).isoformat() or (
                    getattr(service, '_dated_roster', False) and date == ROLLOVER_INCIDENT
                    and not (service._get('local', 'shift_roster:' + date) or {}).get('dated_source')):
                roster_snapshot(service, date, current=current)
    data = _data(service)
    for date in sorted(dates):
        if date > current.date().isoformat():
            continue
        if (getattr(service, '_dated_roster', False)
                and (date == ROLLOVER_INCIDENT or date >= (current.date() - dt.timedelta(days=1)).isoformat())
                and not (service._get('local', 'shift_roster:' + date) or {}).get('dated_source')):
            continue
        for value in project(service, date, current=current, data=data):
            if date < current.date().isoformat() and not (value['tasks'] or value['practice_attempts'] or value['review_count'] or value['roster_verified']):
                continue
            previous = service._get(KIND, value['id']) or {}
            if previous.get('source_revision') != value['source_revision']:
                with service.transaction() as conn:
                    service._put(KIND, value['id'], value, conn)
        with service.transaction() as conn:
            conn.execute("DELETE FROM documents WHERE kind='local' AND key=? AND revision=?",
                         ('completion_pending:' + date, pending.get(date, -1)))
    with service.transaction() as conn:
        service._put('local', 'completion_initialized', {'version': VERSION, 'rules_version': RULE_VERSION}, conn, False)


def _report_dates(query, today):
    query = {key: value for key, value in query.items() if key not in {'date', 'from', 'to'} or value != ''}
    default = query.get('date', today)
    start, end = day(query.get('from', default)), day(query.get('to', default))
    span = (dt.date.fromisoformat(end) - dt.date.fromisoformat(start)).days
    if span < 0 or span > 30:
        raise core.LearningError('一次最多查询31天，开始日期不能晚于结束日期。')
    dates = [(dt.date.fromisoformat(start) + dt.timedelta(days=offset)).isoformat() for offset in range(span + 1)]
    return dates


def workbench_summary(service, scopes, query):
    """Count distinct person-days and optionally return their progress for the same period."""
    from .learning_onboarding import directory_for_learning

    current = core.now()
    dates = _report_dates(query, current.date().isoformat())
    include_detail = query.get('detail') == '1'
    include_people = query.get('people') == '1'
    data, directory = _data(service), directory_for_learning(service)
    filters = [''] if not include_detail and set(scopes) == set(core.SCOPES) else scopes
    priority = {state: rank for rank, state in enumerate(
        ('未安排', '已完成', '未到时', '待答', '答题中', '逾期', '待核对'))}
    counts = Counter()
    detail = defaultdict(list)
    progress = []
    for date in dates:
        people = {}
        rows_by_person = {}
        for scope in filters:
            rows = project(service, date, scope=scope, current=current, data=data, entry_directory=directory)
            if include_detail:
                daily = Counter(row['status'] for row in rows)
                detail[scope].append({'date': date, 'summary': {state: daily[state] for state in STATES}})
            for row in rows:
                person, status = row['person_id'], row['status']
                if priority[status] > priority.get(people.get(person), -1):
                    people[person] = status
                if include_people and status != '未安排':
                    item = rows_by_person.setdefault(person, {
                        'date': date, 'name': row['person']['name'], 'buildings': set(), 'shifts': set(),
                        'answered': 0, 'assigned': 0,
                    })
                    tasks = row['tasks']
                    buildings = {scope} if scope else {task['scope'] for task in tasks if task.get('scope')}
                    item['buildings'].update(set(scopes).intersection(buildings or row.get('scopes', [])))
                    item['shifts'].update(task['shift'] for task in tasks if task.get('shift'))
                    item['answered'] += row['answered']
                    item['assigned'] += row['assigned']
        for person, item in rows_by_person.items():
            buildings = sorted(item.pop('buildings'))
            shift = '、'.join(sorted(item.pop('shifts')))
            progress.append({**item, 'scope': buildings[0] if buildings else '', 'scopes': buildings,
                             'shift': shift, 'status': people[person]})
        counts.update(people.values())
    return {'summary': {state: counts[state] for state in STATES}, 'scopes': list(scopes),
            'from': dates[0], 'to': dates[-1], **({'by_scope': dict(detail)} if include_detail else {}),
            **({'people': progress} if include_people else {})}


def report(service, actor, query):
    access = service._access(actor, scope=query.get('scope'), person_id=query.get('person_id'))
    if access['scope'] and access['scope'] not in core.SCOPES:
        raise core.LearningError('楼栋范围无效。')
    dates = _report_dates(query, core.now().date().isoformat())
    data, items = _data(service), []
    for date in dates:
        for value in project(service, date, data=data, scope=access['scope']):
            if access['person_id'] and value['person_id'] != access['person_id']:
                continue
            if query.get('status') and query['status'] != value['status']:
                continue
            if query.get('shift') and not any(task.get('shift') == query['shift'] for task in value['tasks']):
                continue
            if query.get('q') and str(query['q']).strip().casefold() not in str(value['person'].get('name') or '').casefold():
                continue
            items.append(value)
    items.sort(key=lambda value: (value['date'], value['person'].get('name') or '', value['person_id']), reverse=True)
    try:
        page, size = max(1, int(query.get('page', 1))), min(100, max(1, int(query.get('page_size', 30))))
    except (ValueError, TypeError):
        raise core.LearningError('分页参数无效。') from None
    return {'items': items[(page - 1) * size:page * size], 'total': len(items), 'page': page, 'page_size': size,
            'from': dates[0], 'to': dates[-1], 'summary': dict(Counter(value['status'] for value in items)), 'states': list(STATES)}


def display_fields(value):
    if not valid(value):
        raise ValueError('Invalid daily progress entity')
    midnight = dt.datetime.combine(dt.date.fromisoformat(value['date']), dt.time.min, core.TZ)
    return {'日期': int(midnight.timestamp() * 1000), '人员标识': value['person_id'], '姓名': value['person'].get('name') or '',
            '楼栋': '、'.join(value['scopes']), '班次': '、'.join(sorted({task.get('shift') for task in value['tasks'] if task.get('shift')})),
            '完成状态': value['status'], '应答题数': value['assigned'], '已答题数': value['answered'], '正确题数': value['correct'],
            '首次客观正确率': value['accuracy'], '看答案后数': value['answer_viewed'] if not value['answer_view_unknown'] else None,
            '主动练习量': value['practice_questions'], '复习次数': value['review_count'],
            '更新时间': int(dt.datetime.fromisoformat(value['updated_at']).timestamp() * 1000)}
