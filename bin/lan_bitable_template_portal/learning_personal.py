"""Personal allocation and bounded local projections for the learning service."""
import copy
import datetime as dt
import json
import random
import sqlite3
import threading
import time
from collections import Counter, defaultdict
from contextlib import closing
from pathlib import Path

from . import learning as core
from .learning import BANKS, QUOTAS, SCOPES, LearningError, digest, stamp


_PARTICIPATION_CACHE_GUARD = threading.Lock()
_PARTICIPATION_CACHES = {}
_PARTICIPATION_CACHE_VERSION = '3'


def _participation_readonly(path):
    conn = sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    conn.execute('BEGIN')
    return conn


def _participation_schema(source):
    schema = ['CREATE TABLE IF NOT EXISTS documents(kind TEXT,key TEXT,payload TEXT,revision INTEGER DEFAULT 1,dirty INTEGER DEFAULT 0,PRIMARY KEY(kind,key))']
    for table in ('learning_usage', 'learning_results', 'learning_practice'):
        sql = source.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
        if not sql:
            raise LearningError('学练统计索引尚未就绪，不能确认统计。', 503)
        schema.append(sql[0].replace('CREATE TABLE ', 'CREATE TABLE IF NOT EXISTS ', 1))
    return schema


def _participation_entity(kind, key, value):
    """Allowlist statistics only; never persist questions, attachments or login fields."""
    if not isinstance(value, dict) or value.get('id', key) != key:
        raise ValueError('invalid learning entity')
    if kind == 'person':
        name, scopes = value.get('name') or '', value.get('scopes') or []
        if not isinstance(name, str) or not isinstance(scopes, list):
            raise ValueError('invalid person projection')
        return {'id': key, 'name': name,
                'scopes': [scope for scope in scopes if isinstance(scope, str) and scope in SCOPES]}
    if kind == 'paper':
        return {'id': key, 'person_id': value.get('person_id', ''), 'scope': value['scope'],
            'date': value['date'], 'deleted_at': bool(value.get('deleted_at')),
            'person': _participation_entity('person', value.get('person_id', ''),
                {**(value.get('person') or {}), 'id': value.get('person_id', '')}),
            'questions': [{'id': q['id'], 'family_id': q.get('family_id') or q['id'],
                'bank': q['bank'], 'type': q['type'], 'stem': '', 'invalid': bool(q.get('invalid'))}
                for q in value.get('questions', [])]}
    def attempt(item):
        submitted = dt.datetime.fromisoformat(item['submitted_at'])
        submitted = submitted.replace(tzinfo=core.TZ) if submitted.tzinfo is None else submitted.astimezone(core.TZ)
        if item.get('correct') not in (None, True, False):
            raise ValueError('invalid grade')
        return {'submitted_at': submitted.isoformat(), 'correct': item.get('correct'),
                **({'operation_id': item['operation_id']} if item.get('operation_id') else {})}
    return {'id': key, 'entries': {qid: {'attempt': attempt(entry['attempt']) if entry.get('attempt') else None,
        'needs_review': bool(entry.get('needs_review')), 'practice': [attempt(item) for item in entry.get('practice', [])]}
        for qid, entry in value.get('entries', {}).items() if entry.get('attempt')}}


def _participation_put(conn, kind, key, value):
    conn.execute('INSERT OR REPLACE INTO documents(kind,key,payload) VALUES(?,?,?)',
                 (kind, key, json.dumps(value, ensure_ascii=False)))


def _participation_name(service, conn, pid):
    name = str((service._get('person', pid, conn) or {}).get('name') or '').strip()
    if not name:
        for row in conn.execute("SELECT payload FROM documents WHERE kind='paper' AND json_extract(payload,'$.person_id')=? ORDER BY json_extract(payload,'$.date') DESC,key DESC", (pid,)):
            name = str((json.loads(row['payload']).get('person') or {}).get('name') or '').strip()
            if name:
                break
    return name


def _participation_cache(service, schema, *, missing_names, need_data, end):
    """Single-flight read-through cache, separate from the business database/outbox."""
    path = Path(service.root) / 'assistant-participation.sqlite3'
    with _PARTICIPATION_CACHE_GUARD:
        state = _PARTICIPATION_CACHES.setdefault(str(path.resolve()), {'lock': threading.Lock(), 'retry_at': 0})
    with state['lock']:
        if path.exists():
            with closing(_participation_readonly(path)) as cached:
                try:
                    fetched = cached.execute("SELECT value FROM metadata WHERE key='fetched_at'").fetchone()
                    version = cached.execute("SELECT value FROM metadata WHERE key='projection_version'").fetchone()
                    if fetched and version and version[0] == _PARTICIPATION_CACHE_VERSION:
                        age = (core.now() - dt.datetime.fromisoformat(fetched[0])).total_seconds()
                        if (0 <= age < 300 and fetched[0][:10] >= min(end, core.now().date().isoformat())
                                or not need_data and all(_participation_name(service, cached, pid) for pid in missing_names)):
                            return path
                except (sqlite3.Error, ValueError, TypeError):
                    pass
        if time.monotonic() < state['retry_at']:
            raise LearningError('学练只读补缺暂未完成，旧缓存已保留，请稍后重试；未按零人统计。', 503)
        try:
            entities = service.cloud.load_entities()
            if not isinstance(entities, list) or not entities:
                raise ValueError('incomplete learning snapshot')
            projected, seen = [], set()
            for item in entities:
                kind, key = item['kind'], item['key']
                if kind not in {'person', 'paper', 'record'}:
                    continue
                if not key or (kind, key) in seen:
                    raise ValueError('duplicate learning entity')
                seen.add((kind, key))
                projected.append((kind, key, _participation_entity(kind, key, item['payload'])))
            papers = {key: value for kind, key, value in projected if kind == 'paper'}
            records = {key: value for kind, key, value in projected if kind == 'record'}
            for key, record in records.items():
                if set(record['entries']) - {question['id'] for question in (papers.get(key) or {}).get('questions', [])}:
                    raise ValueError('answer snapshot lacks its paper or questions')
            for kind, key, value in projected:
                if kind == 'paper':
                    answered = (records.get(key) or {}).get('entries', {})
                    value['questions'] = [question for question in value['questions'] if question['id'] in answered]
            with closing(sqlite3.connect(path, timeout=5)) as cached:
                cached.row_factory = sqlite3.Row
                with cached:
                    for sql in schema:
                        cached.execute(sql)
                    cached.execute('CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT)')
                    for table in ('documents', 'learning_usage', 'learning_results', 'learning_practice'):
                        cached.execute('DELETE FROM ' + table)
                    for kind, key, value in projected:
                        _participation_put(cached, kind, key, value)
                    for kind, key, value in projected:
                        if kind == 'paper':
                            service._index_paper(value, cached)
                    cached.execute("INSERT OR REPLACE INTO metadata VALUES('fetched_at',?)", (core.now().isoformat(),))
                    cached.execute("INSERT OR REPLACE INTO metadata VALUES('projection_version',?)", (_PARTICIPATION_CACHE_VERSION,))
            state['retry_at'] = 0
            return path
        except Exception:
            state['retry_at'] = time.monotonic() + 60
            raise LearningError('学练只读补缺暂未完成，旧缓存已保留，请稍后重试；未按零人统计。', 503) from None


def _participation_projection(service, source, cached, start, end, access):
    """Overlay only relevant papers in RAM; local records/tombstones always win."""
    conn = sqlite3.connect(':memory:')
    conn.row_factory = sqlite3.Row
    try:
        for sql in _participation_schema(source):
            conn.execute(sql)
        papers = set()
        # Adjacent index days may move into this range after timezone normalization.
        bounds = ((dt.date.fromisoformat(start) - dt.timedelta(days=1)).isoformat(),
                  (dt.date.fromisoformat(end) + dt.timedelta(days=1)).isoformat())
        for db in ((source, cached) if cached is not None else (source,)):
            for table in ('learning_results', 'learning_practice'):
                papers.update(row[0] for row in db.execute('SELECT DISTINCT paper_id FROM ' + table + ' WHERE day BETWEEN ? AND ?', bounds))
        # An existing local answer index remains authoritative even if its paper document is absent.
        local_ids = set()
        for table in ('learning_results', 'learning_practice'):
            for row in source.execute('SELECT * FROM ' + table + ' WHERE day BETWEEN ? AND ?', (start, end)):
                local_ids.add(row['paper_id'])
                conn.execute('INSERT INTO ' + table + ' VALUES(' + ','.join('?' for _ in row) + ')', tuple(row))
        for identity in papers:
            paper = service._get('paper', identity, source)
            if paper is None and identity in local_ids:
                continue
            paper = paper if paper is not None or cached is None else service._get('paper', identity, cached)
            if not paper or access['scope'] and paper.get('scope') != access['scope'] or access['person_id'] and paper.get('person_id') != access['person_id']:
                continue
            record = service._get('record', identity, source)
            record = record if record is not None or cached is None else service._get('record', identity, cached)
            if record is None and identity in local_ids and not paper.get('deleted_at'):
                continue
            if record is not None:
                _participation_put(conn, 'record', identity, _participation_entity('record', identity, record))
            service._index_paper(_participation_entity('paper', identity, paper), conn)
        return conn
    except Exception:
        conn.close()
        raise


def participation(service, actor, query):
    """Complete local participation, by actual answer date, under native access."""
    from .learning_engagement import weekly_stats

    access = service._access(actor, scope=query.get('scope'), person_id=query.get('person_id'))
    if access['scope'] and access['scope'] not in SCOPES:
        raise LearningError('无效学练楼栋。')
    today = core.now().astimezone(core.TZ).date()
    monday = today - dt.timedelta(days=today.weekday())
    period = query.get('period') or 'last_week'
    if query.get('from') or query.get('to'):
        try:
            start, end = (dt.date.fromisoformat(str(query.get(key) or '')) for key in ('from', 'to'))
        except ValueError:
            raise LearningError('请同时提供有效的起止日期（YYYY-MM-DD）。') from None
    elif period in {'last_week', 'week'}:
        start = monday - dt.timedelta(days=7) if period == 'last_week' else monday
        end = monday - dt.timedelta(days=1) if period == 'last_week' else today
    else:
        raise LearningError('请选择上周、本周或明确的起止日期。')
    if end < start:
        raise LearningError('结束日期不能早于开始日期。')
    if (end - start).days > 366:
        raise LearningError('单次统计最多366天，请缩小日期范围。')
    def read(conn):
        refresh = service._get('local', 'refresh', conn) or {}
        ready = service._restored or bool(refresh.get('at'))
        with closing(_participation_projection(service, conn, None, start.isoformat(), end.isoformat(), access)) as projection:
            stats = weekly_stats(service, start.isoformat(), end.isoformat(), projection,
                                 access['scope'], person_id=access['person_id'])
        names = {pid: _participation_name(service, conn, pid) for pid in stats}
        return ready, refresh, stats, names
    with closing(_participation_readonly(service.db)) as conn:
        ready, refresh, stats, names = read(conn)
        path = None
        needs_cache = not ready or not all(names.values())
        schema = _participation_schema(conn) if needs_cache else None
    name_fill_failed = False
    if needs_cache:
        try:
            path = _participation_cache(service, schema, missing_names=[pid for pid, name in names.items() if not name],
                                        need_data=not ready, end=end.isoformat())
        except LearningError:
            if not ready:
                raise
            # Missing names must not discard a complete, authoritative local answer index.
            with closing(_participation_readonly(service.db)) as conn:
                ready, refresh, stats, names = read(conn)
            if not ready:
                raise
            name_fill_failed = True
    cached_at = ''
    if path is not None:
        # Re-read after I/O so newly submitted local answers take precedence over the cache.
        with closing(_participation_readonly(service.db)) as conn, closing(_participation_readonly(path)) as cached:
            ready, refresh, stats, names = read(conn)
            cached_at = cached.execute("SELECT value FROM metadata WHERE key='fetched_at'").fetchone()[0]
            if not ready:
                with closing(_participation_projection(service, conn, cached, start.isoformat(), end.isoformat(), access)) as projection:
                    stats = weekly_stats(service, start.isoformat(), end.isoformat(), projection,
                                         access['scope'], person_id=access['person_id'])
                    names = {pid: _participation_name(service, conn, pid) for pid in stats}
            names = {pid: name or _participation_name(service, cached, pid) for pid, name in names.items()}
    participants = [{key: item[key] for key in (
        'person_id', 'scopes', 'answered', 'practice', 'choices', 'correct', 'wrong', 'interviews', 'accuracy')}
        | {'name': names[pid], 'name_resolved': bool(names[pid]), 'answer_attempts': item['answered'] + item['practice']}
        for pid, item in stats.items()]
    participants.sort(key=lambda item: (item['scopes'], item['name'], item['person_id']))
    totals = {key: sum(item[key] for item in participants)
              for key in ('answered', 'practice', 'answer_attempts', 'choices', 'correct', 'wrong', 'interviews')}
    totals['participants'] = len(participants)
    totals['unresolved_names'] = sum(not item['name_resolved'] for item in participants)
    totals['accuracy'] = round(totals['correct'] * 100 / totals['choices'], 1) if totals['choices'] else None
    return {'kind': 'learning_participation', 'from': start.isoformat(), 'to': end.isoformat(),
            'timezone': 'Asia/Shanghai', 'complete': True, 'truncated': False,
            'names_complete': not totals['unresolved_names'],
            'name_fill_failed': name_fill_failed,
            'scope': access['scope'], 'self_only': not actor.get('is_admin') and not actor.get('shared_account'),
            'summary': totals, 'participants': participants, 'updated_at': refresh.get('at') or cached_at,
            'cache_updated_at': cached_at, 'data_source': 'local' if path is None else 'local_with_assistant_read_cache',
            'basis': '本地优先；缺失资料使用飞书只读补取的助手隔离缓存。首次作答与重复练习分列，待答题单不计入；按实际提交日期统计，不按题单发布日期。'}


def _directory_open_ids(directory):
    """Real Feishu open_id per staff/external record id (nothing fabricated)."""
    staff, external = {}, {}
    for source, bucket in (('staff', staff), ('external', external)):
        for row in directory.get(source) or []:
            rid = str(row.get('record_id') or '').strip()
            open_id = str(row.get('open_id') or '').strip()
            if rid and open_id:
                bucket.setdefault(rid, open_id)
    return staff, external


def _person_login_ids(row, staff_open_ids, external_open_ids):
    """Only real nonblank Feishu open ids may be private login login ids.

    The resolved person itself may be an external signature row without the
    original staff open id, so the explicit staff:record alias is followed
    back to the matching original staff row. Record ids are never login ids.
    """
    login_ids = set()
    own = str(row.get('open_id') or '').strip()
    if own:
        login_ids.add(own)
    for alias in row.get('record_aliases') or []:
        alias = str(alias or '').strip()
        source, _, rid = alias.partition(':')
        if not source or not rid:
            continue
        open_id = (staff_open_ids if source == 'staff' else
                   external_open_ids if source == 'external' else {}).get(rid)
        if open_id:
            login_ids.add(open_id)
    return sorted(login_ids)


def _login_directory(service):
    """Read ONLY the local runtime.state_store snapshot of the HR login directory.

    This never pulls from the cloud and never reads raw password or national-ID
    fields: the HR snapshot only carries {id,name,employee_no,scopes,inactive,
    selectable,needs_setup,password_revision,login_ids,entry_date}. Returns (people, valid).

    ``valid`` is True only when a real snapshot with a ``people`` mapping was
    actually presented.  A missing snapshot (reader absent / non-dict / no
    ``people`` key) yields ({}, False) so an empty login directory is never
    mistaken for a wiped export.
    """
    reader = getattr(service, '_login_people_reader', None)
    if not callable(reader):
        return {}, False
    snapshot = reader()
    valid = isinstance(snapshot, dict) and isinstance(snapshot.get('people'), dict)
    people = snapshot.get('people') if valid else {}
    result = {}
    for rid, row in people.items():
        if not isinstance(row, dict):
            continue
        rid = str(rid or '').strip()
        if not rid:
            continue
        result[rid] = row
    return result, valid


def _hr_active(row):
    """A personnel row is a live login candidate only while selectable and not inactive."""
    return bool(row.get('selectable')) and not bool(row.get('inactive'))


def _hr_learning_scopes(row):
    """Retain the single declared ABCDEH learning scope for a personnel row.

    Clear building is required for autonomous/daily learning.  Exactly ONE
    declared scope total must be present, and that single declared scope must lie
    inside the bounded ABCDEH learning boundary.  A row like [A,110] declares two
    buildings and therefore grants nothing -- it must never silently return A.
    0 declared scopes, more than one declared scope, or an unsupported building
    (e.g. 110) all return an empty list so no identity/learner is granted and no
    arbitrary first-floor pick is invented.
    """
    declared = [s for s in dict.fromkeys(row.get('scopes') or []) if s]
    if len(declared) != 1:
        return []
    return list(declared) if declared[0] in SCOPES else []


def _shared_openids(login_people):
    """Real Feishu open ids that appear in more than one HR row are ambiguous."""
    counts = Counter()
    for row in login_people.values():
        for oid in set(row.get('login_ids') or []):
            if oid:
                counts[oid] += 1
    return {oid for oid, count in counts.items() if count > 1}


def _unique_candidate_openids(login_people, rid, shared_openids=None):
    """Open ids of one HR row that are unique across the whole HR snapshot.

    Only these may be considered for linking a future Feishu login or for
    attaching a unique real login id to a freshly created directory person.
    ``shared_openids`` may be precomputed once per sync and reused here so a
    full 288-row refresh never rebuilds the whole Counter for every row.
    """
    if shared_openids is None:
        shared_openids = _shared_openids(login_people)
    row = login_people.get(rid) or {}
    return [oid for oid in (row.get('login_ids') or []) if oid and oid not in shared_openids]


def _directory_login_ids(login_people, rid, previous, exclude_id=None, shared_openids=None):
    """Attach at most one unique non-shared real open id to a new directory person.

    Shared or ambiguous open ids are never inserted, because that would later let
    one Feishu principal resolve to more than one learner. The future Feishu
    switch keeps working through a unique open id when one exists.
    """
    unique = _unique_candidate_openids(login_people, rid, shared_openids)
    if not unique:
        return []
    bound = set()
    for p in previous:
        if exclude_id is not None and p['id'] == exclude_id:
            continue
        bound.update(p.get('login_ids') or [])
    for oid in unique:
        if oid not in bound:
            return [oid]
    return []


def _directory_person_for(rid, row, scopes, login_ids, *, existing=None):
    alias = 'directory:' + rid
    if existing:
        # preserve any previously bound aliases (e.g. a Feishu-linked learner
        # already carrying this exact directory alias) and only add the new one.
        aliases = sorted(set(existing.get('aliases') or []) | {alias})
    else:
        aliases = [alias]
    return {'id': alias, 'person_id': alias, 'name': str(row.get('name') or ''),
            'employee_no': str(row.get('employee_no') or ''), 'scopes': scopes,
            'aliases': aliases, 'login_ids': login_ids, 'active': _hr_active(row),
            'source': 'directory'}


def _hr_field(existing, row, key):
    """HR-updated field value; an explicitly empty HR value keeps the existing one."""
    return str(row.get(key) or (existing or {}).get(key, ''))


def _person_needs_hr_update(person, row, scopes, active):
    return (person.get('active') != active or
            person.get('name') != _hr_field(person, row, 'name') or
            person.get('employee_no') != _hr_field(person, row, 'employee_no') or
            person.get('scopes') != scopes)


def _existing_person_hr_value(existing, row, scopes, active):
    """Refresh a bound person from HR without re-writing history or dropping aliases."""
    value = {k: v for k, v in existing.items() if not k.startswith('_')}
    value['name'] = _hr_field(existing, row, 'name')
    value['employee_no'] = _hr_field(existing, row, 'employee_no')
    value['scopes'] = scopes  # replace CURRENT scopes exactly; papers keep historical scope
    value['active'] = active
    return value


def _expected_directory_aliases(login_people, people, login_ids, exclude_id, shared_openids):
    """Directory aliases expected from HR rows whose unique open id belongs to this person.

    An alias is only returned when this person is the sole active owner of that
    real, non-shared open id, so two learners never share a directory alias and
    no merge by name/employee number ever happens.  ``shared_openids`` is a
    precomputed ambiguous-open-id set reused across the whole refresh.
    """
    ids = set(str(x or '') for x in (login_ids or []))
    result = set()
    for rid, row in login_people.items():
        hit = [oid for oid in (row.get('login_ids') or [])
               if oid and oid not in shared_openids and oid in ids]
        for oid in hit:
            others = [p for p in people.values()
                      if p.get('id') != exclude_id and p.get('active')
                      and oid in set(p.get('login_ids') or [])]
            if not others:
                result.add('directory:' + str(rid).strip())
    return result


def _hr_authority_for_login(login_people, shared_openids, login_ids):
    """The single HR row that uniquely owns a real non-shared open id of this staff row.

    Returns the HR record id only when exactly one HR row carries a unique
    non-shared open id inside ``login_ids``.  Shared/ambiguous open ids or zero
    matches yield None (never guess which HR row is authoritative).
    """
    oids = set(o for o in (login_ids or []) if o)
    matches = set()
    for rid, row in login_people.items():
        unique = set(_unique_candidate_openids(login_people, str(rid), shared_openids))
        if unique & oids:
            matches.add(str(rid).strip())
    return next(iter(matches)) if len(matches) == 1 else None


def _staff_expected_identity(login_people, people, login_ids, excluded_aliases, shared_openids):
    """Bind a staff/signature row to an existing active learner instead of duplicating it.

    Used only when the staff aliases have no exact match yet.  If exactly one
    existing ACTIVE person already uniquely owns this staff row's real, non-shared
    open id (and does not already carry the staff alias), that person is the same
    persona and should gain the staff alias -- never a second person.  A shared or
    ambiguous open id returns None so the caller falls back to a fresh staff
    person without guessing.
    """
    oids = set(o for o in (login_ids or []) if o)
    if not oids:
        return None
    excluded = set(excluded_aliases)
    candidates = set()
    for rid, row in login_people.items():
        unique = set(_unique_candidate_openids(login_people, str(rid), shared_openids))
        hit = unique & oids
        if not hit:
            continue
        for oid in hit:
            for p in people.values():
                if (p.get('active') and oid in set(p.get('login_ids') or [])
                        and not (excluded & set(p.get('aliases') or []))):
                    candidates.add(p['id'])
    return next(iter(candidates)) if len(candidates) == 1 else None


def _write_person(service, conn, value, people, aliases):
    service._put('person', value['id'], value, conn)
    people[value['id']] = value
    for alias in value.get('aliases') or []:
        aliases[alias].add(value['id'])


def _sync_directory_learner(service, conn, people, aliases, rid, row, login_people, shared_openids):
    """One shared transactional resolver/update for a single HR personnel row.

    Priority for the deterministic directory alias: (1) an exact ``directory:<rid>``
    match already bound to this HR row (active or otherwise, so reactivations keep
    history); (2) an existing unique ACTIVE learner matched only through a real,
    non-shared Feishu open id; (3) a fresh deterministic ``directory:<rid>`` learner
    (only while the HR metadata says active and inside ABCDEH).  Never merges by
    name/employee number and never inserts shared open ids.  Returns (id, state)
    where state is ``''`` or an issue key for the caller.
    """
    alias = 'directory:' + str(rid).strip()
    scopes = _hr_learning_scopes(row)
    active = _hr_active(row)
    matches = aliases.get(alias) or set()
    if len(matches) > 1:
        return None, '<ambiguous_alias>'
    identity = None
    if len(matches) == 1:
        identity = next(iter(matches))
    else:
        unique = _unique_candidate_openids(login_people, rid, shared_openids)
        if len(unique) == 1:
            oid = unique[0]
            candidates = [p for p in people.values()
                          if p.get('active') and oid in set(p.get('login_ids') or [])
                          and alias not in set(p.get('aliases') or [])]
            if len(candidates) == 1:
                identity = candidates[0]['id']
    if identity is None:
        if not active or not scopes:
            return None, ''
        identity = alias
    existing = people.get(identity)
    if existing is not None:
        value = _existing_person_hr_value(existing, row, scopes, active)
        new_aliases = sorted(set(value.get('aliases') or []) | {alias})
        value['aliases'] = new_aliases
        # Skip the write when every public business field AND the alias set are
        # identical: a repeated 288-row HR refresh must not bump SQLite revisions
        # or mark clean persons dirty for the cloud outbox.
        if not _person_needs_hr_update(existing, row, scopes, active) and existing.get('aliases') == new_aliases:
            return existing['id'], ''
    else:
        login_ids = _directory_login_ids(login_people, rid, list(people.values()), exclude_id=alias, shared_openids=shared_openids)
        value = _directory_person_for(rid, row, scopes, login_ids, existing=None)
    _write_person(service, conn, value, people, aliases)
    return value['id'], ''


def refresh_people(service):
    if service._people_reader is None and getattr(service, '_login_people_reader', None) is None:
        return
    directory = service._people_reader() if service._people_reader else None
    if directory is not None and (not isinstance(directory, dict) or not isinstance(directory.get('people'), list) or any(
            not source.get('ok') for source in directory.get('sources', {}).values())):
        raise LearningError('人员目录未完整读取，已保留上次名单。', 503)
    from .lighthouse_sources import codes
    staff_open_ids, external_open_ids = _directory_open_ids(directory) if directory else ({}, {})
    login_people, hr_valid = _login_directory(service)
    # Reuse the ambiguity check; never infer a merge between distinct staff rows.
    shared_openids = _shared_openids(login_people)
    if directory:
        staff_ids = Counter(oid for row in directory['people']
                            for oid in _person_login_ids(row, staff_open_ids, external_open_ids))
        shared_openids.update(oid for oid, count in staff_ids.items() if count > 1)
    with service.transaction() as conn:
        previous = service._all('person', conn)
        people = {p['id']: p for p in previous}
        aliases = defaultdict(set)
        for old in previous:
            for alias in old.get('aliases', []):
                aliases[alias].add(old['id'])
        seen, issues = set(), []
        # --- Legacy staff/external signature directory (preserve existing aliases) ---
        staff_flow = directory is not None
        if directory:
            for row in directory['people']:
                keys = sorted(set([row.get('person_key', ''), *row.get('record_aliases', [])]) - {''})
                staff = [key for key in keys if key.startswith('staff:')]
                login_ids = _person_login_ids(row, staff_open_ids, external_open_ids)
                matches = set().union(*(aliases[key] for key in keys))
                scopes = sorted(codes(row.get('building')) & set(SCOPES))
                if not keys or len(staff) > 1 or len(matches) > 1 or row.get('identity_warning') or not scopes:
                    issues.append({'name': row.get('name', ''), 'employee_no': row.get('employee_no', ''),
                                   'reason': '人员身份或楼栋需核对'})
                    continue
                identity = next(iter(matches)) if matches else \
                    (_staff_expected_identity(login_people, people, login_ids, keys, shared_openids)
                     or 'person_' + digest(staff[0] if staff else keys[0])[:32])
                old = people.get(identity)
                aliases_union = set(keys)
                if old:
                    # Never drop previously bound directory aliases; explicitly add any
                    # expected from the HR login directory for this same real open id.
                    aliases_union |= set(old.get('aliases') or [])
                aliases_union |= _expected_directory_aliases(login_people, people, login_ids, identity, shared_openids)
                person = {'id': identity, 'person_id': identity, 'name': row.get('name', ''),
                          'employee_no': row.get('employee_no', ''), 'scopes': scopes,
                          'aliases': sorted(aliases_union), 'login_ids': login_ids, 'active': True}
                # The HR personnel table is the authority for a staff row that maps
                # to exactly one HR record via a unique real open id: override the
                # legacy signature building/name with HR so floors never flap A/B.
                hr_rid = _hr_authority_for_login(login_people, shared_openids, login_ids)
                if hr_rid:
                    hr_row = login_people[hr_rid]
                    person['scopes'] = _hr_learning_scopes(hr_row)
                    person['name'] = str(hr_row.get('name') or '')
                    person['employee_no'] = str(hr_row.get('employee_no') or '')
                    person['active'] = _hr_active(hr_row)
                if not old or any(old.get(k) != v for k, v in person.items()):
                    _write_person(service, conn, person, people, aliases)
                seen.add(identity)
        # --- HR personnel login directory (shared bounded identity resolver) ---
        if hr_valid:
            for rid, row in sorted(login_people.items()):
                identity, state = _sync_directory_learner(service, conn, people, aliases, rid, row, login_people, shared_openids)
                if state == '<ambiguous_alias>':
                    issues.append({'name': row.get('name', ''), 'employee_no': row.get('employee_no', ''),
                                   'reason': '人员目录存在重复绑定，需核对'})
                    continue
                if identity:
                    seen.add(identity)
        # Deactivate ONLY people owned by flows that actually presented a source.
        # A missing staff directory or missing HR snapshot must not silently wipe
        # unrelated existing people, and a complete-empty snapshot still clears
        # the people of that flow.
        for old in previous:
            if old['id'] in seen or not old.get('active'):
                continue
            has_staff = any(a.startswith('staff:') or a.startswith('external:') for a in old.get('aliases') or [])
            has_dir = any(a.startswith('directory:') for a in old.get('aliases') or []) or old.get('source') == 'directory'
            if (has_staff and staff_flow) or (has_dir and hr_valid):
                _write_person(service, conn, {**old, 'active': False}, people, aliases)
        service._put('local', 'people_sync', {'at': stamp(), 'checked_at': time.time(), 'issues': issues}, conn, False)


def person(service, identity, *, scope='', active=False, conn=None):
    value = service._get('person', str(identity or ''), conn)
    if not value:
        raise LearningError('请选择人员；人员目录尚未同步时请稍后重试。', 404)
    if active and (not value.get('active') or scope not in value['scopes']):
        raise LearningError('人员已停用或不属于所选楼栋，请重新选择。', 409)
    return {k: value.get(k) for k in ('id', 'name', 'employee_no', 'scopes', 'active')}


def _request_login_refresh(service):
    """Cold-upgrade: existing people lack login_ids. Wake the existing worker
    (never start a new one) but throttle locally so each page read is cheap and
    never triggers a synchronous full directory fetch."""
    now = time.time()
    last = float(getattr(service, '_people_login_refresh_at', 0.0) or 0.0)
    if now - last < 300:
        return
    service._people_login_refresh_at = now
    request = getattr(service, 'request_refresh', None)
    if callable(request):
        try:
            request()
        except Exception:
            pass





def resolve_self(service, open_id):
    """Stable mapping from the session login to exactly one active local person.

    Feishu identities match private login_ids (unchanged). Password principals
    (`personnel_<HR record id>`) resolve through the persistent exact
    `directory:<rid>` alias: an existing exact alias wins; otherwise an existing
    unique active learner is linked ONLY through a unique non-shared real Feishu
    open id; unmatched/ambiguous cases get their own deterministic
    `directory:<rid>` learner. Reads are strictly local and never merge by
    name/employee number or touch password fields. A fast lock-free read returns
    immediately when the bound learner is already up to date; otherwise the shared
    transactional resolver atomically syncs metadata or creates/links the learner.
    """
    empty = {'person_id': '', 'person': None, 'identity_issue': ''}
    people_rows = service._all('person')
    login_sets = [p.get('login_ids') or [] for p in people_rows]
    if not str(open_id).startswith('personnel_'):
        matches = [p for p, login_ids in zip(people_rows, login_sets)
                   if p.get('active') and open_id in set(login_ids)]
        if not matches:
            if people_rows and any(not login_ids for login_ids in login_sets):
                _request_login_refresh(service)
            return {**empty, 'identity_issue': '登录账号与人员名单尚未关联，请管理员先同步人员目录。'}
        if len(matches) > 1:
            return {**empty, 'identity_issue': '登录账号关联到多个人员，请管理员核对后重试。'}
        person_row = matches[0]
        return {'person_id': person_row['id'], 'person': person(service, person_row['id']), 'identity_issue': ''}

    record_id = str(open_id).removeprefix('personnel_')
    login_people, _ = _login_directory(service)
    row = login_people.get(record_id)
    if not row or not _hr_active(row) or not _hr_learning_scopes(row):
        _request_login_refresh(service)
        return {**empty, 'identity_issue': '登录账号与人员名单尚未关联，请管理员先同步人员目录。'}
    alias = 'directory:' + record_id
    scopes = _hr_learning_scopes(row)
    active = True
    # Fast, lock-free read for the common already-resolved and already-synced case.
    exact = [p for p in people_rows if p.get('active') and alias in set(p.get('aliases') or [])]
    if len(exact) == 1 and not _person_needs_hr_update(exact[0], row, scopes, active):
        return {'person_id': exact[0]['id'], 'person': person(service, exact[0]['id']), 'identity_issue': ''}
    if len(exact) > 1:
        return {**empty, 'identity_issue': '登录账号关联到多个人员，请管理员核对后重试。'}
    if not service._restored:
        # Cold restore: NEVER create/bind a NEW learner before the cloud history is
        # fully restored -- doing so would split the cloud identity into two people.
        # Ask the existing restore worker and return an explicit restoring message;
        # no new person or outbox write happens until the restore finishes.
        service._restore_requested = True
        service._wake.set()
        return {**empty, 'identity_issue': '学习记录正在恢复，完成后即可继续；不会重复分配。'}

    # Slow path: linking/creation/metadata-sync must be atomic so parallel logins
    # never duplicate and a changed HR row is never half-applied.
    shared_openids = _shared_openids(login_people)
    with service.transaction() as conn:
        rows = service._all('person', conn)
        people = {p['id']: p for p in rows}
        aliases = defaultdict(set)
        for p in rows:
            for a in p.get('aliases', []):
                aliases[a].add(p['id'])
        identity, state = _sync_directory_learner(service, conn, people, aliases, record_id, row, login_people, shared_openids)
    if state == '<ambiguous_alias>':
        return {**empty, 'identity_issue': '登录账号关联到多个人员，请管理员核对后重试。'}
    if not identity:
        return {**empty, 'identity_issue': '登录账号与人员名单尚未关联，请管理员先同步人员目录。'}
    return {'person_id': identity, 'person': person(service, identity), 'identity_issue': ''}


def people(service, actor, query):
    scope = service._scope(actor, query.get('scope'))
    words = str(query.get('q') or '').casefold().split()
    self_pid = actor.get('person_id') or ''
    if not actor.get('is_admin') and not actor.get('shared_account'):
        # Ordinary personal accounts see only themselves; never enumerate peers.
        rows = [row for row in service._all('person') if row.get('active') and row['id'] == self_pid]
    else:
        rows = [row for row in service._all('person') if row.get('active')
                and (not scope or scope in row['scopes'])]
    rows = [{k: row.get(k) for k in ('id', 'name', 'employee_no', 'scopes', 'active')} for row in rows
            if all(word in (row['name'] + ' ' + row['employee_no']).casefold() for word in words)]
    rows.sort(key=lambda row: (row['name'], row['employee_no'], row['id']))
    synced = service._get('local', 'people_sync') or {}
    return {**service._page(rows, query), 'updated_at': synced.get('at', ''),
            'issues': synced.get('issues', []) if actor.get('is_admin') else [], 'ready': bool(synced.get('at'))}


def candidates(service, conn):
    return [q for q in service._all('question', conn) if q.get('status') == 'published' and not q.get('problems') and not q['_dirty']]


def choose(questions, seed, *, excluded=(), counts=None, last=None, prepared=None, original=()):
    used, selected = set(excluded), []
    counts, last, prepared = counts or {}, last or {}, prepared if prepared is not None else Counter()
    for bank, wanted in QUOTAS.items():
        # A reserve is a snapshot; check current availability before assigning it.
        available = {q['id']: q for q in questions if q['bank'] == bank}
        kept = [available[q['id']] for q in original if q['bank'] == bank and q['id'] in available
                and available[q['id']]['version'] == q['version']]
        ordered = sorted(available.values(), key=lambda q: (counts.get(q['family_id'], 0),
            prepared.get(q['family_id'], 0), last.get(q['family_id'], ''), digest([seed, q['family_id']])))
        found = 0
        for q in [*kept, *ordered]:
            if q['family_id'] in used:
                continue
            selected.append({k: copy.deepcopy(v) for k, v in q.items() if not k.startswith('_')})
            used.add(q['family_id']); prepared[q['family_id']] += 1; found += 1
            if found == wanted:
                break
    return selected, {bank: count - sum(q['bank'] == bank for q in selected) for bank, count in QUOTAS.items()}


def prepare_batch(service, scope, day, conn, *, prepared=None):
    batch = conn.execute("SELECT COALESCE(MAX(CAST(json_extract(payload,'$.batch') AS INTEGER)),0)+1 FROM documents WHERE kind='reserve' AND scope=? AND day=?", (scope, day)).fetchone()[0]
    last = dict(conn.execute('SELECT family_id,MAX(day) FROM learning_usage GROUP BY family_id'))
    available, result = candidates(service, conn), []
    prepared = prepared if prepared is not None else Counter(q['family_id'] for r in service._documents('reserve', scope=scope, start=day, end=day, conn=conn) for q in r['questions'])
    for slot in range(4):
        identity = f'reserve:{day}:{scope}:{batch}:{slot}'
        questions, shortage = choose(available, identity, last=last, prepared=prepared)
        value = {'id': identity, 'date': day, 'scope': scope, 'batch': batch, 'questions': questions,
                 'shortage': shortage, 'created_at': stamp(), 'person_id': ''}
        service._put('reserve', identity, value, conn)
        result.append(identity)
    return result


def publish(service, day):
    date = day.isoformat()
    with service.transaction() as conn:
        key = service._publication_key(date)
        previous = service._get('publication', key, conn)
        if previous:
            return previous
        notify = (service._get('local', 'manual_publish', conn) or {}).get('date') != date
        reserve_ids, prepared = [], Counter()
        for scope in SCOPES:
            reserve_ids.extend(prepare_batch(service, scope, date, conn, prepared=prepared))
            nid = f'publish:{date}_{scope}'
            if notify and not service._get('notification', nid, conn):
                service._put('notification', nid, {'id': nid, 'kind': 'publish', 'scope': scope,
                    'date': date, 'status': 'pending', 'personal_mode': True}, conn)
        result = {'date': date, 'created_at': stamp(), 'reserve_ids': reserve_ids, 'paper_ids': [], 'notify': notify, 'personal_mode': True}
        service._put('publication', key, result, conn)
    return result


def claim(service, actor, payload):
    mode = payload.get('mode', 'daily')
    if mode == 'practice':
        return claim_practice(service, actor, payload)
    if mode != 'daily':
        raise LearningError('学练类型无效。')
    # The client may request a duty building, but only a verified roster can select it.
    dated = getattr(service, '_dated_roster', False) and bool(service._shift_roster_reader)
    home, self_person = service._claim_context(actor, {**payload, 'scope': None} if dated else payload)
    scope = home
    current = core.now()
    day = current.date()
    date = day.isoformat()
    requested = payload.get('date', date)
    shift = payload.get('shift')
    if 'shift' in payload and shift not in ('白', '夜'):
        raise LearningError('排班日期或班次无效。')
    verified = None
    if not shift and service._shift_roster_reader:
        from .learning_schedule import current_daily_duty
        verified = current_daily_duty(service, self_person, current)
        if dated and verified:
            scope = verified['scope']
        if (not verified or verified['scope'] != scope
                or 'date' in payload and requested != verified['date']):
            raise LearningError('当前没有可领取的本人当班题单，请核对排班。', 403)
        requested, shift = verified['date'], verified['shift']
    elif 'date' not in payload and not shift:
        from .learning_schedule import active_night_date
        night_date = active_night_date(service, self_person, current)
        if night_date:
            requested, shift = night_date, '夜'
    if requested != date and not shift:
        raise LearningError('只能领取今日题单。')
    if not service._restored:
        service._restore_requested = True
        service._wake.set()
        raise LearningError('学习记录正在恢复，完成后即可领取；不会重复分配。', 503)
    if shift:
        from .learning_reminders import shift_learners
        from .learning_schedule import windows
        try:
            day = dt.date.fromisoformat(requested)
            if requested != day.isoformat():
                raise ValueError('invalid date')
            beginning, end = windows(day.isoformat(), shift)
        except (TypeError, ValueError):
            raise LearningError('排班日期或班次无效。') from None
        if not beginning <= current < end:
            raise LearningError('对应班次已结束或尚未开始，不能领取该排班日题单。', 409)
        date = day.isoformat()
    from .learning_onboarding import daily_eligibility, directory_for_learning
    eligibility, resume = daily_eligibility(self_person, date, directory_for_learning(service))
    if eligibility == 'exempt':
        raise LearningError(f'入职首月免做，{resume} 起按排班安排。', 409)
    if shift and not verified:
        learners = shift_learners(service, date, shift)
        if learners is None:
            raise LearningError('对应排班名单暂不可用，请稍后重试。', 503)
        own = [duty for duty, learner in learners if learner['id'] == self_person['id']]
        if len(own) != 1 or (not dated and own[0]['scope'] != home):
            raise LearningError('只能领取本人当前值班楼栋和排班日的题单。', 403)
        scope = own[0]['scope']
    if payload.get('scope') and payload['scope'] != scope:
        raise LearningError('只能领取本人当前值班楼栋和排班日的题单。', 403)
    with service.transaction() as conn:
        if shift and not beginning <= core.now() < end:
            raise LearningError('对应班次已结束或尚未开始，不能领取该排班日题单。', 409)
        learner = person(service, self_person['id'], scope=home, active=True, conn=conn)
        identity = 'personal:' + date + ':' + learner['id']
        existing = service._get('paper', identity, conn)
        if shift and getattr(service, '_dated_roster', False):
            from .learning_schedule import paper_shift, person_duties, scheduled_paper
            snapshot = service._get('local', 'shift_roster:' + date, conn) or {}
            if not snapshot.get('dated_source'):
                raise LearningError('实际排班尚未核验，请稍后重试。', 503)
            duties = person_duties(snapshot, service._get('person', learner['id'], conn))
            if not any(d['scope'] == scope and d['shift'] == shift for d in duties):
                raise LearningError('实际排班已变化，请重新打开当班学练。', 409)
            papers = [scheduled_paper(p, duties) for p in service._documents(
                'paper', person_id=learner['id'], start=date, end=date, conn=conn) if p.get('mode') != 'practice']
            matches = [p for p in papers if paper_shift(p, duties) == shift]
            matches = [p for p in matches if p.get('shift') == shift] or matches
            if len(matches) > 1:
                raise LearningError('该排班日的题单归属重复，请管理员核对。', 409)
            if matches:
                existing = matches[0]
            else:
                if any(not paper_shift(p, duties) and not p.get('deleted_at') for p in papers):
                    raise LearningError('历史题单班次待核对，已保留原题单及答题记录。', 409)
                if existing:
                    identity += ':' + shift
                existing = service._get('paper', identity, conn)
        if existing:
            if existing.get('deleted_at'):
                raise LearningError('该人员今日题单已由管理员删除，今日不重复分配。', 409)
            return service.public_paper(existing, actor) | ({'shift': shift} if shift else {})
        publication = service._get('publication', service._publication_key(date), conn)
        if not publication:
            raise LearningError('今日题单尚未发布。', 409)
        if any(not service._get('reserve', rid, conn) for rid in publication.get('reserve_ids', [])):
            raise LearningError('备用题单恢复尚不完整，请先同步学习记录。', 503)
        rows = conn.execute("SELECT payload FROM documents WHERE kind='reserve' AND scope=? AND day=? AND person_id='' ORDER BY key LIMIT 1", (scope, date)).fetchall()
        if not rows:
            prepare_batch(service, scope, date, conn)
            rows = conn.execute("SELECT payload FROM documents WHERE kind='reserve' AND scope=? AND day=? AND person_id='' ORDER BY key LIMIT 1", (scope, date)).fetchall()
        import json
        reserve = json.loads(rows[0]['payload'])
        recent = {row[0] for row in conn.execute('SELECT family_id FROM learning_usage WHERE person_id=? AND day BETWEEN ? AND ?',
            (learner['id'], (day - dt.timedelta(days=6)).isoformat(), date))}
        counts = dict(conn.execute('SELECT family_id,COUNT(*) FROM learning_usage WHERE person_id=? GROUP BY family_id', (learner['id'],)))
        last = dict(conn.execute('SELECT family_id,MAX(day) FROM learning_usage GROUP BY family_id'))
        questions, shortage = choose(candidates(service, conn), identity, excluded=recent, counts=counts, last=last, original=reserve['questions'])
        paper = {'id': identity, 'person_id': learner['id'], 'person': learner, 'date': date, 'scope': scope,
                 'created_at': stamp(), 'claimed_by': actor['id'], 'claimed_by_name': actor.get('name', ''),
                 'questions': questions, 'shortage': shortage, 'reserve_id': reserve['id'], 'notify': publication['notify']}
        if shift:
            paper['shift'] = shift
        service._put('paper', identity, paper, conn)
        service._put('reserve', reserve['id'], {**reserve, 'person_id': learner['id'], 'paper_id': identity,
                                               **({'shift': shift} if shift else {})}, conn)
    return service.public_paper(paper, actor)


def claim_practice(service, actor, payload):
    scope, self_person = service._claim_context(actor, payload)
    day = core.now().date()
    date = day.isoformat()
    if payload.get('date', date) != date:
        raise LearningError('只能开始今日自主练习。')
    operation = core.clean(payload.get('operation_id', ''), 150)
    if not operation:
        raise LearningError('缺少提交标识，请重新点击开始学练。')
    if not service._restored:
        service._restore_requested = True
        service._wake.set()
        raise LearningError('学习记录正在恢复，完成后即可开始学练。', 503)
    with service.transaction() as conn:
        learner = person(service, self_person['id'], scope=scope, active=True, conn=conn)
        identity = f'practice:{date}:{learner["id"]}:{digest(operation)[:32]}'
        existing = service._get('paper', identity, conn)
        if existing:
            if existing.get('deleted_at'):
                raise LearningError('这次练习已被删除，请重新开始学练。', 409)
            return service.public_paper(existing, actor)
        used = {row[0] for row in conn.execute('SELECT family_id FROM learning_usage WHERE person_id=? AND day BETWEEN ? AND ?',
            (learner['id'], (day - dt.timedelta(days=6)).isoformat(), date))}
        available = candidates(service, conn)
        questions, shortage = [], {}
        for bank, wanted in QUOTAS.items():
            pool = {q['family_id']: q for q in available if q['bank'] == bank and q['family_id'] not in used}
            picked = random.SystemRandom().sample(list(pool.values()), min(wanted, len(pool)))
            questions.extend({k: copy.deepcopy(v) for k, v in q.items() if not k.startswith('_')} for q in picked)
            used.update(q['family_id'] for q in picked)
            shortage[bank] = wanted - len(picked)
        if any(shortage.values()):
            missing = '；'.join(f'{BANKS[bank]}缺{count}题' for bank, count in shortage.items() if count)
            raise LearningError('近7天去重后可用题目不足15道：' + missing + '。请补充题库或稍后再练习。')
        paper = {'id': identity, 'mode': 'practice', 'person_id': learner['id'], 'person': learner, 'date': date, 'scope': scope,
                 'created_at': core.now().isoformat(timespec='microseconds'), 'claimed_by': actor['id'], 'claimed_by_name': actor.get('name', ''),
                 'questions': questions, 'shortage': shortage, 'notify': False}
        service._put('paper', identity, paper, conn)
        service._put('local', 'self_practice_sync', {'enabled': True}, conn, False)
        from .learning_engagement import mark_started
        mark_started(service, paper, conn)
    return service.public_paper(paper, actor)


def _today_learning(service, current, data, scope='', identity=''):
    """Keep duty completion separate from today's actual learning activity."""
    from . import learning_completion as completion
    today = current.date().isoformat()
    tasks = completion.daily_progress(service, today, current, data=data)
    # The answer entry retains the previous night until 09:00; portraits must too.
    if current.hour < 9:
        previous = (current.date() - dt.timedelta(days=1)).isoformat()
        for key, task in completion.daily_progress(service, previous, current, data=data).items():
            if key[2] == '夜' and dt.datetime.fromisoformat(task['due_at']) > current:
                if key not in tasks or dt.datetime.fromisoformat(tasks[key]['start_at']) > current:
                    tasks[key] = {**task, 'date': previous}
    tasks = {key: {**task, 'date': task.get('date', today)} for key, task in tasks.items()
             if (not identity or key[0] == identity) and (not scope or key[1] == scope)
             and task['status'] != '未安排'}
    people = defaultdict(lambda: {'date': today, 'total': 0, 'answered': 0, 'tasks': [],
        'practice_total': 0, 'practice_answered': 0, 'activity_answered': 0, 'review_count': 0,
        'sharing_total': 0, 'sharing_answered': 0, 'sharing_uncertain': False, 'last_answered_at': ''})
    for (pid, _, _), task in tasks.items():
        progress = people[pid]
        progress['tasks'].append(task)
        progress['total'] += task.get('assigned') or 0
        progress['answered'] += task['answered']
    records = {item['id']: item for item in data['record']}
    for paper in data['paper']:
        pid = paper.get('person_id')
        if (not pid or paper.get('deleted_at') or identity and pid != identity
                or scope and paper.get('scope') != scope):
            continue
        record = records.get(paper['id'], {})
        if record.get('person_id') not in (None, '', pid):
            continue
        practice_today = paper.get('mode') == 'practice' and paper.get('date') == today
        for question in paper.get('questions', []):
            if question.get('invalid'):
                continue
            entry = record.get('entries', {}).get(question['id'], {})
            attempt = entry.get('attempt')
            if practice_today:
                people[pid]['practice_total'] += 1
                people[pid]['practice_answered'] += int(bool(attempt) and not entry.get('needs_review'))
            if attempt and not entry.get('needs_review') and completion.date_of(attempt.get('submitted_at')) == today:
                people[pid]['activity_answered'] += 1
                people[pid]['last_answered_at'] = max(people[pid]['last_answered_at'], attempt['submitted_at'])
            people_reviews = sum(completion.date_of(a.get('submitted_at')) == today for a in entry.get('practice', []))
            if people_reviews:
                people[pid]['review_count'] += people_reviews
                people[pid]['last_answered_at'] = max(people[pid]['last_answered_at'],
                    *(a['submitted_at'] for a in entry.get('practice', []) if completion.date_of(a.get('submitted_at')) == today))
    batches = {b['id']: b for b in data['sharing_batch'] if b.get('status') in {'published', 'closed'}}
    sharing_by_person, sharing_dates = defaultdict(list), set()
    for attempt in data['sharing_attempt']:
        if attempt.get('deleted_at'):
            continue
        sharing_by_person[attempt.get('person_id')].append(attempt)
        pid, batch = attempt.get('person_id'), batches.get(attempt.get('batch_id'))
        if (not pid or not batch or identity and pid != identity or scope and attempt.get('scope') != scope
                or attempt.get('open_id') in batch.get('excluded_open_ids', [])):
            continue
        issued_date = batch.get('business_date') or completion.date_of(batch.get('published_at')) or batch.get('date')
        if issued_date == today or completion.date_of(attempt.get('submitted_at')) == today:
            sharing_dates.add((pid, issued_date))
    sharing_data = {'_sharing_batches': batches, '_sharing_by_person': sharing_by_person,
                    '_paper_delivery': {j.get('attempt_id'): j for j in data['sharing_delivery'] if j.get('kind') == 'paper'}}
    sharing_attempts = {a['id']: a for a in data['sharing_attempt']}
    for pid, issued_date in sharing_dates:
        for task in completion._sharing_tasks(sharing_data, pid, issued_date, current):
            if scope and task['scope'] != scope:
                continue
            progress = people[pid]
            progress['sharing_total'] += task.get('assigned') or 0
            progress['sharing_answered'] += task['answered']
            progress['sharing_uncertain'] |= task['status'] == '待核对'
            if task['answered']:
                progress['last_answered_at'] = max(progress['last_answered_at'], sharing_attempts[task['task_id']].get('submitted_at', ''))
    return tasks, dict(people)


def profile(service, actor, query, *, summary_only=False):
    access = service._access(actor, scope=query.get('scope'), person_id=str(query.get('person_id') or ''))
    scope, identity = access['scope'], access['person_id']
    ordinary = not actor.get('is_admin') and not actor.get('shared_account')
    learner = person(service, identity) if identity else None
    if identity and not actor.get('shared_account'):
        scope = ''  # Personal history follows the person, not a later building transfer.
    if not query.get('from') and not query.get('to') and not query.get('period'):
        query = {**query, 'from': (core.now().date() - dt.timedelta(days=6)).isoformat(), 'to': core.now().date().isoformat()}
    query = service._date_filters(query)
    start, end = query.get('from') or (core.now().date() - dt.timedelta(days=6)).isoformat(), query.get('to') or core.now().date().isoformat()
    if start and (dt.date.fromisoformat(end) - dt.date.fromisoformat(start)).days > 366:
        raise LearningError('单次统计最多366天，请缩小日期范围。')
    clauses, args = ["person_id<>''", 'invalid=0'], []
    for column, value, op in (('scope', scope, '='), ('person_id', identity, '='), ('day', start, '>='), ('day', end, '<=')):
        if value:
            clauses.append(column + op + '?'); args.append(value)
    current = core.now()
    today = current.date().isoformat()
    from . import learning_completion as completion
    ratio = lambda a, b: round(a * 100 / b, 1) if b else None
    def summarize(rows, assigned, *, pid='', building='', practice_rows=None):
        valid_rows = [r for r in rows if not r['needs_review']]
        choices = [r for r in valid_rows if r['type'] != 'interview']
        independent = [r for r in choices if not r['assisted']]
        completed = sum(service._completed(p, records[p['id']]) for p in assigned)
        task_answered = sum(bool(records[p['id']].get('entries', {}).get(q['id'], {}).get('attempt')) and not records[p['id']].get('entries', {}).get(q['id'], {}).get('needs_review') for p in assigned for q in p['questions'] if not q.get('invalid'))
        total = sum(sum(not q.get('invalid') for q in p['questions']) for p in assigned)
        if practice_rows is None:
            practice_rows = practices_by_person.get(pid, []) if pid else practices
        own_practices = [r for r in practice_rows if (not pid or r['person_id'] == pid) and (not building or r['scope'] == building)]
        activity = valid_rows + own_practices
        practice_count = len(own_practices)
        return {'answered': sum(not r['needs_review'] for r in rows), 'wrong': sum(r['correct'] == 0 for r in choices), 'correct': sum(r['correct'] == 1 for r in choices),
            'hinted': sum(bool(r['assisted']) for r in rows if not r['needs_review']),
            'independent_correct': sum(r['correct'] == 1 for r in independent), 'independent_answered': len(independent),
            'choice_answered': len(choices), 'accuracy': ratio(sum(r['correct'] == 1 for r in choices), len(choices)),
            'independent_accuracy': ratio(sum(r['correct'] == 1 for r in independent), len(independent)),
            'hint_rate': ratio(sum(bool(r['assisted']) for r in valid_rows), len(valid_rows)), 'learning_days': len({r['day'] for r in activity}),
            'interview_total': sum(r['type'] == 'interview' for r in valid_rows), 'practice_count': practice_count,
            'attempt_count': len(valid_rows) + practice_count,
            'interview_ratings': dict(Counter(r['self_rating'] for r in valid_rows if r['type'] == 'interview')),
            'review_total': sum(r['correct'] == 0 or r['type'] == 'interview' or r['needs_review'] for r in rows),
            'assigned': total, 'task_answered': task_answered, 'papers': len(assigned), 'completed': completed,
            'completion_rate': ratio(task_answered, total), 'received_people': len({p['person_id'] for p in assigned}),
            'answered_people': len({r['person_id'] for r in activity}),
            'completed_people': len({p['person_id'] for p in assigned if service._completed(p, records[p['id']])}),
            'not_started_people': len({p['person_id'] for p in assigned if not records[p['id']].get('entries') or not any(e.get('attempt') for e in records[p['id']]['entries'].values())})}

    with closing(service._connect()) as conn:
        conn.execute('BEGIN')
        results = [dict(row) for row in conn.execute('SELECT * FROM learning_results WHERE ' + ' AND '.join(clauses), args)]
        practices = [dict(row) for row in conn.execute('SELECT * FROM learning_practice WHERE ' + ' AND '.join(c for c in clauses if c != 'invalid=0'), args)]
        if summary_only:
            # Bootstrap consumes only summary. Do not project historical rosters,
            # sharing, notifications and per-question reports for a single number.
            papers = service._documents('paper', scope=scope, person_id=identity, start=start, end=end, conn=conn)
            papers = [p for p in papers if p.get('person_id') and not p.get('deleted_at')]
            records = {}
            ids = [p['id'] for p in papers]
            for offset in range(0, len(ids), 500):
                keys = ids[offset:offset+500]
                marks = ','.join('?' for _ in keys)
                for row in conn.execute(f"SELECT key,payload FROM documents WHERE kind='record' AND key IN ({marks})", keys):
                    records[row['key']] = json.loads(row['payload'])
            for key in ids:
                records.setdefault(key, {})
            return {"summary": summarize(results, papers, practice_rows=practices)}
        today_clauses, today_args = ["person_id<>''", 'invalid=0', 'day=?'], [today]
        for column, value in (('scope', scope), ('person_id', identity)):
            if value:
                today_clauses.append(column + '=?'); today_args.append(value)
        today_rows = [dict(row) for row in conn.execute('SELECT * FROM learning_results WHERE ' + ' AND '.join(today_clauses), today_args)]
        today_practices = [dict(row) for row in conn.execute('SELECT * FROM learning_practice WHERE ' + ' AND '.join(c for c in today_clauses if c != 'invalid=0'), today_args)]
        data = completion._data(service, conn)
        today_tasks, today_people = _today_learning(service, current, data, scope, identity)
    all_papers = [p for p in data['paper'] if p.get('person_id') and not p.get('deleted_at')
                  and (not scope or p.get('scope') == scope) and (not identity or p['person_id'] == identity)]
    papers = sorted((p for p in all_papers if start <= p.get('date', '') <= end), key=lambda p: (p['date'], p['id']))
    records = {item['id']: item for item in data['record']}
    for paper in all_papers:
        records.setdefault(paper['id'], {})
    # Older papers can have practice submissions inside the requested period.
    for paper_id in {r['paper_id'] for r in practices}:
        if paper_id not in records:
            records[paper_id] = service._get('record', paper_id) or {}
    practice_times = {}
    practices_by_person, practices_by_day = defaultdict(list), defaultdict(list)
    for row in practices:
        key = (row['paper_id'], row['question_id'])
        if key not in practice_times:
            entry = records[row['paper_id']].get('entries', {}).get(row['question_id'], {})
            practice_times[key] = {a.get('operation_id') or str(n): a['submitted_at'] for n, a in enumerate(entry.get('practice', []))}
        row['submitted_at'] = practice_times[key].get(row['operation_id'], row['day'])
        practices_by_person[row['person_id']].append(row)
        practices_by_day[row['day']].append(row)
    summary = summarize(results, papers)
    people_rows, buildings = [], []
    ids = {r['person_id'] for r in results + practices} | {p['person_id'] for p in papers}
    directory = {p['id']: p for p in data['person']}
    if actor.get('is_admin') and not scope and not identity and query.get('all_people') == '1':
        ids.update(p['id'] for p in directory.values() if p.get('active') and set(p.get('scopes') or []) & set(SCOPES))
    if start <= today <= end:
        ids.update(today_people)
    for pid in sorted(ids):
        own = [p for p in papers if p['person_id'] == pid]
        latest = own[-1] if own else {}
        p = directory.get(pid) or latest.get('person') or {'id': pid, 'name': '历史人员', 'employee_no': ''}
        rows = [r for r in results if r['person_id'] == pid]
        activity = rows + practices_by_person.get(pid, [])
        latest_activity = max(activity, key=lambda r: r['submitted_at'], default={})
        progress = today_people.get(pid)
        duty_scopes = sorted({t['scope'] for t in (progress or {}).get('tasks', []) if t.get('scope')})
        people_rows.append({'person_id': pid, 'name': p['name'], 'employee_no': p.get('employee_no', ''),
            'scope': '、'.join(duty_scopes) or latest.get('scope') or latest_activity.get('scope') or '、'.join(p.get('scopes') or []),
            'summary': summarize(rows, own, pid=pid), 'today': progress,
            'last_answered_at': max(latest_activity.get('submitted_at', ''),
                                    (progress or {}).get('last_answered_at', '') if start <= today <= end else '')})
    for code in SCOPES:
        if not scope or scope == code:
            buildings.append({'scope': code, **summarize([r for r in results if r['scope'] == code], [p for p in papers if p['scope'] == code], building=code)})
    topics = []
    for topic in sorted({r['topic'] for r in results}):
        rows = [r for r in results if r['topic'] == topic and r['type'] != 'interview' and not r['needs_review']]
        topics.append({'topic': topic, 'answered': len(rows), 'wrong': sum(r['correct'] == 0 for r in rows), 'accuracy': ratio(sum(r['correct'] == 1 for r in rows), len(rows))})
    bank_rows = []
    for bank, label in BANKS.items():
        rows = [r for r in results if r['bank'] == bank and r['type'] != 'interview' and not r['needs_review']]
        bank_rows.append({'bank': bank, 'label': label, 'answered': len(rows), 'wrong': sum(r['correct'] == 0 for r in rows)})
    first = dt.date.fromisoformat(start or min((r['day'] for r in results), default=today))
    last = dt.date.fromisoformat(end)
    trend = []
    for offset in range(min(367, max(0, (last - first).days + 1))):
        day = (first + dt.timedelta(days=offset)).isoformat()
        rows = [r for r in results if r['day'] == day and not r['needs_review']]
        practice_rows = practices_by_day.get(day, [])
        choices = [r for r in rows if r['type'] != 'interview']
        trend.append({'date': day, 'answered': len(rows), 'practice_count': len(practice_rows), 'attempt_count': len(rows) + len(practice_rows),
                      'people': len({r['person_id'] for r in rows + practice_rows}), 'accuracy': ratio(sum(r['correct'] == 1 for r in choices), len(choices))})
    distribution = [{'label': label, 'count': sum(low <= p['summary']['accuracy'] <= high for p in people_rows if p['summary']['accuracy'] is not None)}
                    for label, low, high in [('0-59%', 0, 59.9), ('60-79%', 60, 79.9), ('80-99%', 80, 99.9), ('100%', 100, 100)]]
    questions = []
    if actor.get('is_admin'):
        by_question = defaultdict(list)
        for row in results:
            if row['type'] != 'interview' and not row['needs_review']:
                by_question[row['question_id']].append(row)
        for qid, own in sorted(by_question.items()):
            if own:
                questions.append({'id': qid, 'stem': own[0]['stem'], 'answered': len(own), 'wrong': sum(r['correct'] == 0 for r in own)})
    available = candidates(service, None) if actor.get('is_admin') else []
    inventory = {bank: {'available': len({q['family_id'] for q in available if q['bank'] == bank})} for bank in BANKS}
    from .learning_onboarding import daily_eligibility, directory_for_learning
    entry_directory = directory_for_learning(service)
    learners = {p['id']: p for p in data['person']}
    today_papers = [p for p in all_papers if p.get('date') == today and p.get('mode') != 'practice'
                    and daily_eligibility(learners.get(p['person_id']) or {}, today, entry_directory)[0] != 'exempt']
    today_summary = summarize(today_rows, today_papers, practice_rows=today_practices)
    if today_tasks or getattr(service, '_dated_roster', False):
        assigned = sum(t.get('assigned') or 0 for t in today_tasks.values())
        answered = sum(t['answered'] for t in today_tasks.values())
        by_person = defaultdict(list)
        for (pid, _, _), task in today_tasks.items():
            by_person[pid].append(task)
        today_summary.update(assigned=assigned, task_answered=answered,
            completion_rate=min(100, ratio(answered, assigned)) if assigned else None,
            completed=sum(t['status'] == '已完成' for t in today_tasks.values()),
            completed_people=sum(all(t['status'] == '已完成' for t in tasks) for tasks in by_person.values()),
            received_people=len(by_person), not_started_people=sum(not any(t['answered'] or t.get('started') for t in tasks)
                                                                 for tasks in by_person.values()))
        today_summary['has_uncertain_tasks'] = any(t['status'] == '待核对' for t in today_tasks.values())
        if identity and today_tasks and all(t['date'] != today for t in today_tasks.values()):
            today_summary['task_label'] = '昨夜夜班学练'
    today_summary['learning_activity_people'] = sum(bool(p['activity_answered'] or p['review_count'] or p['sharing_answered']) for p in today_people.values())
    return {'person': learner, 'summary': summary, 'today_summary': today_summary,
            'daily_tasks': [{k: task[k] for k in ('date', 'scope', 'shift', 'assigned', 'answered', 'status')}
                            for task in today_tasks.values()] if identity and identity == actor.get('person_id') else [],
            'buildings': [] if ordinary else buildings, 'people': people_rows, 'trend': trend,
            'topics': topics, 'banks': bank_rows, 'distribution': [] if ordinary else distribution,
            'questions': questions, 'inventory': {} if ordinary else (inventory if actor.get('is_admin') else {}),
            'without_choice_answers': sum(p['summary']['accuracy'] is None for p in people_rows), 'from': first.isoformat(), 'to': end,
            'published': bool(service._get('publication', service._publication_key(today)))}
