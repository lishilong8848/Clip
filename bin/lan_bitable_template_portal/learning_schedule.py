"""Daily-learning deadlines; separate from the pre-shift checklist schedule."""
import datetime as dt

from .pre_shift_checks import windows as duty_windows


def windows(day, shift):
    start, end = duty_windows(day, shift)
    return start, end.replace(hour=9) if shift == '夜' else end


def publish_at(day, shift, clock):
    start, _ = windows(day, shift)
    moment = dt.datetime.combine(dt.date.fromisoformat(day), dt.time.fromisoformat(clock), start.tzinfo)
    if shift == '夜' and moment < start:
        moment += dt.timedelta(days=1)
    return max(start, moment)


def scheduled_paper(paper, duties):
    """Credit a previously claimed shift paper to the corrected roster without rewriting it."""
    if paper.get('mode') != 'practice' and paper.get('shift') in ('白', '夜'):
        matches = [d for d in duties if d['shift'] == paper['shift']]
        if len(matches) == 1 and matches[0].get('record_id') and matches[0]['scope'] != paper.get('scope'):
            return {**paper, 'scope': matches[0]['scope']}
    return paper


def paper_shift(paper, duties):
    """Recover a legacy daily paper's shift only when it matches one actual duty."""
    paper = scheduled_paper(paper, duties)
    shifts = {d['shift'] for d in duties if d['scope'] == paper.get('scope')}
    if paper.get('shift') in shifts:
        return paper['shift']
    if not paper.get('shift') and not paper.get('created_at') and len(shifts) == 1:
        return next(iter(shifts))
    try:
        created = dt.datetime.fromisoformat(paper.get('created_at', ''))
    except (ValueError, TypeError):
        return ''
    matches = []
    for shift in shifts:
        start, end = windows(paper['date'], shift)
        moment = created if created.tzinfo else created.replace(tzinfo=start.tzinfo)
        if start <= moment < end:
            matches.append(shift)
    return matches[0] if len(matches) == 1 else ''


def roster_home(duty):
    """Only dated roster rows anchored to an HR record can represent a substitute."""
    return duty.get('home_scope', duty['scope']) if duty.get('record_id') else duty['scope']


def person_duties(snapshot, person):
    if not person:
        return []
    logins = set(person.get('login_ids') or [])
    aliases = set(person.get('aliases') or [])
    return [d for d in snapshot.get('people', []) if d.get('shift') in {'白', '夜'}
            and d.get('scope') and roster_home(d) in person.get('scopes', [])
            and (d.get('person_id') == person['id'] or d.get('open_id') in logins
                 or 'directory:' + str(d.get('record_id') or '') in aliases)]


def current_daily_duty(service, person, current):
    from .learning_reminders import shift_learners

    if not person or not service._shift_roster_reader:
        return None
    today = current.date()
    active = []
    for day, shift in ((today - dt.timedelta(days=1), '夜'), (today, '白'), (today, '夜')):
        date = day.isoformat()
        start, end = windows(date, shift)
        if start <= current < end:
            for duty, learner in shift_learners(service, date, shift, current=current) or []:
                if learner['id'] == person['id']:
                    active.append({'date': date, 'shift': shift, 'scope': duty['scope'], 'end_at': end.isoformat()})
    if len(active) > 1 and getattr(service, '_dated_roster', False):
        from .learning_completion import daily_progress
        for duty in active:
            task = daily_progress(service, duty['date'], current).get((person['id'], duty['scope'], duty['shift']), {})
            if task.get('status') != '已完成':
                return duty
        return active[-1]
    return active[0] if active else None


def active_night_date(service, person, current):
    """Keep a verified previous-night assignment visible until its learning deadline."""
    day = (current.date() - dt.timedelta(days=1)).isoformat()
    if not person or not windows(day, '夜')[0] <= current < windows(day, '夜')[1]:
        return None
    pid = person['id']
    paper = service._get('paper', 'personal:' + day + ':' + pid) or {}
    if (not getattr(service, '_dated_roster', False) and paper.get('person_id') == pid
            and paper.get('shift') == '夜' and not paper.get('deleted_at')):
        return day
    from .learning_completion import _snapshot
    snapshot = _snapshot(service, day)
    if not snapshot:
        return None
    if getattr(service, '_dated_roster', False) and not snapshot.get('dated_source'):
        return None
    full = service._get('person', pid) or person
    return day if any(d['shift'] == '夜' for d in person_duties(snapshot, full)) else None
