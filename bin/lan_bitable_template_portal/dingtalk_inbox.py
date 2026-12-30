"""Account-scoped message history, revision tracking and one-minute polling."""
from contextlib import closing, contextmanager
import datetime as dt
import hashlib
import json
import logging
from pathlib import Path
import sqlite3
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed

from .dingtalk_connector import Connector, DingTalkError, ZONE, timestamp, formatted

NS = 'notice_ding_inbox'
PINS = 'ding_personal_pins'
RECALLS = 'ding_recall_v1'
AUTH_REMINDER_SECONDS = 30 * 60
POLL_SECONDS = 15
FULL_SCAN_SECONDS = 60
FAST_WINDOW = 120
LOG = logging.getLogger(__name__)


def digest(*parts):
    return hashlib.sha256(json.dumps(parts, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def source_since(cfg, work):
    return cfg.get('source_since', {}).get(digest(cfg['profile'],work), 0)


def source_allowed(cfg, cid, work, sent=None):
    routes = cfg.get('sources', {}).get(cfg['profile'], {})
    rule = cfg.get('accounts', {}).get(cfg['profile'], {}).get(cid, {})
    if work in routes:
        if routes[work] != cid:
            return False
    elif cid in routes.values() or rule.get('assignedOnly'):
        return False
    return sent is None or sent >= source_since(cfg, work)


def has_publishers(rule):
    return rule.get('allPublishers') is True or bool(rule.get('publishers'))


def is_publisher(rule, sender):
    # Only use senderId from the verified group message, never a nickname or quoted text.
    if not isinstance(sender, str) or not sender or sender != sender.strip():
        return False
    return rule.get('allPublishers') is True or sender in rule.get('publishers', ())


def allowed(runtime, owner):
    auth = runtime.auth_manager
    profile = auth.account_profile(owner) if owner else {}
    scopes = auth.scopes_for_open_id(owner) if owner else []
    return (profile.get('enabled') and profile.get('role') == 'admin'
            and 'dingtalk_settings' in (profile.get('modules') or [])
            and ('ALL' in scopes or auth._has_full_scope_access(list(scopes))))


def visible(msg):
    return {k: msg.get(k) for k in ('messageId', 'sender', 'senderId', 'text', 'createTime', 'messageType')}


def version(msg):
    q = msg.get('quotedMessage') or {}
    return {'text': msg.get('text', ''), 'type': msg.get('messageType'), 'quote': q.get('messageId'),
            'images': digest(Connector.images(msg))}


def ignored(msg):
    return msg.get('_outcome')=='ignored' and msg.get('_version')==digest(version(msg))


class Archive:
    def __init__(self, path):
        self.path = Path(path).with_name('dingtalk_inbox.sqlite3')
        self._schema_lock = threading.Lock()
        self._ready = False

    @contextmanager
    def db(self):
        with closing(sqlite3.connect(self.path, timeout=10)) as db, db:
            db.row_factory = sqlite3.Row
            if not self._ready or db.execute('PRAGMA schema_version').fetchone()[0] == 0:
                self._ensure_schema(db)
            yield db

    def _ensure_schema(self, db):
        with self._schema_lock:
            db.execute("""CREATE TABLE IF NOT EXISTS messages(
                room TEXT, mid TEXT, stamp INTEGER, observed INTEGER, raw TEXT, revisions TEXT,
                PRIMARY KEY(room,mid))""")
            db.execute("CREATE INDEX IF NOT EXISTS chat_time ON messages(room,stamp)")
            db.execute("""CREATE TABLE IF NOT EXISTS changed(
                room TEXT, mid TEXT, observed INTEGER, PRIMARY KEY(room,mid))""")
            db.execute("""CREATE TABLE IF NOT EXISTS outcomes(
                room TEXT, mid TEXT, version TEXT, result TEXT, PRIMARY KEY(room,mid))""")
            db.execute("""CREATE TABLE IF NOT EXISTS review_log(
                room TEXT, mid TEXT, version TEXT, actor TEXT, action TEXT, changed_at INTEGER)""")
            db.execute("""CREATE TABLE IF NOT EXISTS time_jobs(
                room TEXT, mid TEXT, fingerprint TEXT, due INTEGER, PRIMARY KEY(room,mid))""")
            db.execute("""CREATE TABLE IF NOT EXISTS closed_checks(
                room TEXT, mid TEXT, revision TEXT, due INTEGER, PRIMARY KEY(room,mid))""")
            db.execute("""CREATE TABLE IF NOT EXISTS media(
                room TEXT, mid TEXT, ref TEXT, mime TEXT, content BLOB, retry INTEGER DEFAULT 0,
                PRIMARY KEY(room,mid,ref))""")
            db.execute("""CREATE INDEX IF NOT EXISTS missing_media ON media(room,retry)
                          WHERE content IS NULL""")

            db.execute('CREATE INDEX IF NOT EXISTS changed_by_time ON changed(room,observed)')
            db.execute('CREATE INDEX IF NOT EXISTS time_jobs_due ON time_jobs(room,due)')
            self._ready = True

    def merge(self, room, messages, observed):
        if not messages:
            return []
        changed = []
        with self.db() as db:
            db.execute('BEGIN IMMEDIATE')
            for msg in messages:
                mid = msg['messageId']
                old = db.execute('SELECT * FROM messages WHERE room=? AND mid=?', (room, mid)).fetchone()
                if old and old['observed'] > observed:
                    continue
                refs = Connector.images(msg)
                if refs:
                    db.executemany('INSERT OR IGNORE INTO media(room,mid,ref) VALUES(?,?,?)',
                                   [(room,mid,digest(ref)) for ref in refs])
                revisions = []
                if old:
                    before = json.loads(old['raw'])
                    revisions = json.loads(old['revisions'])
                    if version(before) != version(msg):
                        db.execute("DELETE FROM outcomes WHERE room=? AND mid=? AND result='ignored'",(room,mid))
                        db.execute('INSERT OR REPLACE INTO changed VALUES(?,?,?)',(room,mid,observed))
                        revisions.append({'detected': formatted(observed // 1000000000),
                                          'author':digest(room,mid,before.get('senderId'),before.get('createTime')),
                                          'text': before.get('text'), 'type': before.get('messageType')})
                        changed.append(mid)
                    elif before == msg:
                        db.execute('UPDATE messages SET observed=? WHERE room=? AND mid=?',(observed,room,mid))
                        continue
                db.execute('INSERT OR REPLACE INTO messages VALUES (?,?,?,?,?,?)',
                           (room, mid, timestamp(msg['createTime']), observed, json.dumps(msg, ensure_ascii=False),
                            json.dumps(revisions, ensure_ascii=False)))
        return changed

    def cached_photo(self, room, mid, ref):
        with self.db() as db:
            row = db.execute('SELECT content,mime FROM media WHERE room=? AND mid=? AND ref=?',
                             (room, mid, digest(ref))).fetchone()
        return (row['content'], row['mime']) if row and row['content'] else None

    def store_photo(self, room, mid, ref, content, mime):
        with self.db() as db:
            db.execute('INSERT OR REPLACE INTO media(room,mid,ref,content,mime) VALUES(?,?,?,?,?)',
                       (room,mid,digest(ref),content,mime))

    def missing(self, room):
        with self.db() as db:
            return db.execute('''SELECT mid,ref FROM media WHERE room=? AND content IS NULL
                                 AND retry<=? ORDER BY retry LIMIT 32''',(room,int(time.time()))).fetchall()

    def defer_photo(self, room, mid, key):
        with self.db() as db:
            db.execute('UPDATE media SET retry=? WHERE room=? AND mid=? AND ref=?',
                       (int(time.time())+300,room,mid,key))

    def changed(self, room):
        with self.db() as db:
            return dict(db.execute('SELECT mid, observed FROM changed WHERE room=? ORDER BY observed LIMIT 100',(room,)))

    def checked(self, room, changes):
        if not changes:
            return
        with self.db() as db:
            db.executemany('DELETE FROM changed WHERE room=? AND mid=? AND observed=?',
                           [(room,mid,stamp) for mid,stamp in changes.items()])

    def results(self, room, updates):
        if not updates:
            return
        with self.db() as db:
            db.executemany('INSERT OR REPLACE INTO outcomes VALUES (?,?,?,?)',
                           [(room,mid,ver,state) for mid,(ver,state) in updates.items()])

    def set_review(self, room, actor, items, restore):
        before,after=('ignored','review') if restore else ('review','ignored')
        with self.db() as db:
            db.execute('BEGIN IMMEDIATE')
            for mid,proof in items:
                row=db.execute("""SELECT m.raw,o.version FROM messages m JOIN outcomes o USING(room,mid)
                    WHERE m.room=? AND m.mid=? AND o.result=? AND NOT EXISTS(
                        SELECT 1 FROM time_jobs j WHERE j.room=m.room AND j.mid=m.mid)""",(room,mid,before)).fetchone()
                if not row:
                    raise DingTalkError('所选消息的处理状态已变化，请刷新。',409)
                m=json.loads(row['raw'])
                if (digest(version(m))!=row['version'] or
                        digest(room,mid,row['version'],m.get('senderId'),m.get('createTime'))!=proof):
                    raise DingTalkError('原消息已变更，请刷新后核对。',409)
                db.execute('UPDATE outcomes SET result=? WHERE room=? AND mid=?',(after,room,mid))
                db.execute('INSERT INTO review_log VALUES (?,?,?,?,?,?)',
                           (room,mid,row['version'],actor,after,int(time.time())))
                db.execute('DELETE FROM closed_checks WHERE room=? AND mid=?',(room,mid))
        return {'outcome':after,'count':len(items)}

    def pending(self, room, now):
        with self.db() as db:
            return [row['mid'] for row in db.execute("""SELECT m.mid FROM messages AS m
                JOIN outcomes AS o USING(room,mid) WHERE m.room=? AND m.stamp BETWEEN ? AND ?
                AND o.result IN ('pending','edit_wait') ORDER BY m.stamp LIMIT 50""",
                (room, now-86400, now-3601))]

    def duplicate_window(self, room, since, now):
        # Follow known live duplicate IDs after they leave the normal polling hour.
        # Never feed other historical chat messages back into the dispatch pipeline.
        with self.db() as db:
            rows=db.execute("""SELECT m.mid,m.stamp FROM messages m JOIN outcomes o USING(room,mid)
                LEFT JOIN changed c USING(room,mid)
                WHERE m.room=? AND m.stamp>=? AND m.stamp<? AND (m.observed<? OR c.mid IS NOT NULL)
                AND (o.result IN ('duplicate','duplicate_wait','duplicate_check')
                    OR (o.result IN ('pending','review') AND m.revisions!='[]'))
                ORDER BY m.observed LIMIT 24""",(room,max(since,now-86400),now-3600,(now-300)*10**9)).fetchall()
        if not rows:
            return []
        return rows

    def unresolved_notices(self, room, since, until, now):
        # Older rows never go back to live ingestion. Rotate unsuccessful checks
        # so an ambiguous record cannot block the rest of the archive.
        with self.db() as db:
            return db.execute("""SELECT m.mid,m.stamp,m.raw,o.version,o.result FROM messages m
                JOIN outcomes o USING(room,mid) LEFT JOIN closed_checks c USING(room,mid)
                LEFT JOIN time_jobs t USING(room,mid)
                WHERE m.room=? AND m.stamp>=? AND m.stamp<? AND m.revisions='[]'
                  AND o.result IN ('review','pending') AND t.mid IS NULL
                  AND (c.mid IS NULL OR c.revision<>o.version OR c.due<=?)
                  AND json_extract(m.raw,'$.messageType') IN ('text','richText')
                  AND json_extract(m.raw,'$.text') LIKE '%【%】%'
                ORDER BY COALESCE(c.due,0),m.stamp DESC LIMIT 12""",
                (room,since,until,now)).fetchall()

    def finish_closed_check(self, room, row, result, now):
        with self.db() as db:
            db.execute('BEGIN IMMEDIATE')
            if result=='closed' or result=='review' and row['result']=='pending':
                db.execute("""UPDATE outcomes SET result=? WHERE room=? AND mid=? AND version=?
                    AND result=? AND EXISTS(SELECT 1 FROM messages WHERE room=? AND mid=? AND raw=?)
                    AND NOT EXISTS(SELECT 1 FROM time_jobs WHERE room=? AND mid=?)""",
                    (result,room,row['mid'],row['version'],row['result'],room,row['mid'],row['raw'],room,row['mid']))
            if result=='closed':
                db.execute('DELETE FROM closed_checks WHERE room=? AND mid=?',(room,row['mid']))
            else:
                delay = 300 if result=='pending' else 6*3600
                db.execute('INSERT OR REPLACE INTO closed_checks VALUES (?,?,?,?)',
                           (room,row['mid'],row['version'],now+delay))

    def queue_times(self, room, tasks):
        if not tasks:
            return
        with self.db() as db:
            db.executemany("""INSERT OR IGNORE INTO time_jobs SELECT ?,?,?,0 WHERE NOT EXISTS(
                SELECT 1 FROM outcomes WHERE room=? AND mid=? AND result='ignored')""",
                [(room,mid,fingerprint,room,mid) for mid,fingerprint in tasks])

    def backlog(self, room):
        with self.db() as db:
            return db.execute('SELECT count(*) FROM time_jobs WHERE room=?',(room,)).fetchone()[0]

    def due_times(self, room, now):
        with self.db() as db:
            return db.execute('''SELECT j.mid,j.fingerprint,m.stamp FROM time_jobs j
                JOIN messages m USING(room,mid) WHERE j.room=? AND j.due<=?
                ORDER BY j.due,m.stamp LIMIT 12''',(room,now)).fetchall()

    def finish_time(self, room, mid, revision, result, now):
        with self.db() as db:
            db.execute('INSERT OR REPLACE INTO outcomes VALUES (?,?,?,?)',(room,mid,revision,result))
            if result == 'pending':
                db.execute('UPDATE time_jobs SET due=? WHERE room=? AND mid=?',(now+300,room,mid))
            else:
                db.execute('DELETE FROM time_jobs WHERE room=? AND mid=?',(room,mid))

    def rows(self, room, start, end):
        with self.db() as db:
            entries = db.execute('''SELECT messages.*,o.version,o.result FROM messages LEFT JOIN outcomes AS o
                                   USING(room,mid) WHERE room=? AND stamp>=? AND stamp<? ORDER BY stamp, messages.rowid''',
                                 (room, start, end))
            return [{**json.loads(row['raw']), '_edits': json.loads(row['revisions']),
                     '_outcome': row['result'], '_version': row['version']} for row in entries]

    def get(self, room, mid):
        return self.by_ids(room, [mid]).get(mid)

    def by_ids(self, room, ids, *, edited_only=False):
        if not ids:
            return {}
        result = {}
        condition = "AND revisions!='[]'" if edited_only else ''
        with self.db() as db:
            for offset in range(0, len(ids), 500):
                batch = ids[offset:offset + 500]
                slots = ','.join('?' for _ in batch)
                for row in db.execute(f"SELECT mid,raw,revisions,o.result,o.version FROM messages LEFT JOIN outcomes o USING(room,mid) WHERE room=? {condition} "
                                      f"AND mid IN ({slots})", (room, *batch)):
                    result[row['mid']] = {**json.loads(row['raw']), '_edits':json.loads(row['revisions']),
                                          '_outcome':row['result'],'_version':row['version']}
        return result


class Inbox:
    def __init__(self, controller, runtime):
        self.runtime, self.store = runtime, runtime.state_store
        self.wake = threading.Event()
        self.connector = Connector(on_login=self.wake.set)
        self.controller = controller
        self.archive = Archive(self.store.db_path)
        self.stop = threading.Event()
        self.lock = threading.RLock()
        self.busy = threading.Lock()
        self.worker = None
        self.started_at = 0
        self.downloading = set()
        self.recall_streams = {}
        self.photo_locks = [threading.Lock() for _ in range(12)]

    def cutoff(self, cfg, profile, cid):
        recovery = self.store.get_document(NS, 'auth:' + digest(profile)) or {}
        return max(self.started_at, recovery.get('resume_at', 0),
                   cfg.get('enabled_at', {}).get(digest(profile,cid), 0))

    def remind_login(self, cfg, key, state, now):
        from .portal_service import BUILDING_OPEN_ID_MAP, LI_SHILONG_OPEN_ID, external_real_write_guard
        from upload_event_module.services.robot_webhook import send_interactive_to_open_ids

        recipients = dict.fromkeys((BUILDING_OPEN_ID_MAP.get('H'), LI_SHILONG_OPEN_ID))
        card = {'schema': '2.0', 'header': {'template': 'orange',
                'title': {'tag': 'plain_text', 'content': '钉钉授权失效 · 请重新扫码'}},
                'body': {'elements': [
                    {'tag': 'markdown', 'content': f"**群消息同步已暂停**　{formatted(state['since'])} 起"},
                    {'tag': 'markdown', 'content': '请联系灯塔管理员打开「钉钉群消息」，点击「扫码登录」，使用原监听账号授权。'},
                    {'tag': 'markdown', 'content': '恢复后自动补拉消息，按配置校正关联记录时间，不重发通告。未恢复前每 30 分钟提醒一次。'}]}}
        for oid in recipients:
            if not oid or not oid.startswith('ou_'):
                continue
            target = digest(oid)
            last = state['attempts'].get(target, {})
            if now < last.get('next', 0):
                continue
            guard = external_real_write_guard()
            if (self.stop.is_set() or self.wake.is_set() or self.config() != cfg or not allowed(self.runtime, cfg['owner'])
                    or guard.get('mock_external') or not guard.get('real_write_allowed')):
                return
            # Reserve before posting. Unknown receipts and restarts must not cause another alert.
            uid = last.get('retry') or str(uuid.uuid5(uuid.NAMESPACE_URL, digest(key,state['since'],target,now)))
            state['attempts'][target] = {'next': now + AUTH_REMINDER_SECONDS}
            self.store.put_document(NS, key, state)
            try:
                ok, _, results = send_interactive_to_open_ids(card, [oid], message_uuid=uid)
                if not ok and results and results[0].get('failure_kind') in ('blocked', 'not_sent', 'bot_unavailable'):
                    state['attempts'][target] = {'next': now + 300, 'retry': uid}
                    self.store.put_document(NS, key, state)
            except Exception as exc:
                LOG.warning('钉钉扫码提醒回执未核实 %s', type(exc).__name__)

    def check_login(self, cfg, status, now):
        profile = cfg['profile']
        key = 'auth:' + digest(profile)
        state = self.store.get_document(NS, key) or {}
        active = self.connector.authenticated(profile)
        if self.stop.is_set() or self.config() != cfg:
            return False
        if active is False:
            if not state.get('since'):
                state.update(since=now, attempts={})
                self.store.put_document(NS, key, state)
            for cid in cfg['accounts'][profile]:
                row = status.setdefault(cid, {})
                if not row.get('gap_from') and not row.get('at'):
                    row['gap_from'] = cfg.get('enabled_at', {}).get(digest(profile,cid)) or state['since']-3600
                row.update(error='钉钉授权已失效，请使用原账号重新扫码。', failed=now)
            self.store.put_document(NS, 'status:' + digest(profile), status)
            self.remind_login(cfg, key, state, now)
            return False
        if state.get('since'):
            if active is not True:
                # A fresh, identity-checked read also proves recovery if status is inconclusive.
                try:
                    if not self.connector.directory(profile, refresh=True).get('me'):
                        return False
                except DingTalkError:
                    return False
                if self.stop.is_set() or self.config() != cfg:
                    return False
            # Keep this boundary after restart and across every overlapping one-hour poll.
            self.store.put_document(NS, key, {'resume_at': now})
        return True

    def fill_gap(self, profile, cid, previous, until, *, worker=None, recent=()):
        # Read one missed day per cycle. These rows must never enter the live dispatch batch.
        start = previous.get('gap_from') or previous.get('at')
        if not start and self.started_at:
            start = timestamp(formatted(self.started_at)[:10] + ' 00:00:00')
        if not start or start >= until:
            return {}, {}
        window = previous.get('gap_window', 86400)
        end = min(start+window, until)
        observed = time.time_ns()
        try:
            if recent and start >= recent[0]:
                rows = recent[1]
            else:
                rows = self.connector.messages(profile,cid,start,end)
                self.archive.merge(digest(profile,cid),rows,observed)
            fresh = {m['messageId']:m for m in rows if start <= timestamp(m['createTime']) < end}
            if worker:
                worker.queue_times(fresh.values())
        except Exception:
            # Retry a shorter range if the connector cannot return a busy day in full.
            return {'gap_from': start, 'gap_error': True, 'gap_window': max(300, window//2)}, {}
        gap = {'gap_from': end, 'gap_window': min(86400, window*2)} if end < until else {}
        return gap, fresh

    def config(self):
        return self.store.get_document(NS, 'settings') or {'revision': 0, 'profile': '', 'accounts': {}}

    def check(self, owner, profile=None):
        cfg = self.config()
        if not allowed(self.runtime, owner) or cfg.get('owner', owner) != owner:
            raise DingTalkError('仅绑定该连接器的全域管理员本人可用。', 403)
        if profile is not None and (not profile or cfg['profile'] != profile):
            raise DingTalkError('钉钉账号已切换，请刷新。', 409)
        return cfg

    def view_access(self, owner, profile=None, cid=None):
        cfg = self.config()
        if owner == cfg.get('owner', owner) and allowed(self.runtime, owner):
            return self.check(owner, profile), True
        account = self.runtime.auth_manager.account_profile(owner)
        if not account.get('enabled') or 'dingtalk_messages' not in (account.get('modules') or []):
            raise DingTalkError('当前账号未获授钉钉群消息权限。', 403)
        if profile is not None and (not profile or profile != cfg['profile']):
            raise DingTalkError('钉钉账号已切换，请刷新。', 409)
        if cid is not None and cid not in cfg['accounts'].get(cfg['profile'], {}):
            raise DingTalkError('仅可查看已配置监听的群。', 403)
        return cfg, False

    def settings(self, owner, *, refresh=False):
        cfg, manage = self.view_access(owner)
        p = cfg['profile']
        if not manage:
            watched = cfg['accounts'].get(p, {})
            return {'canManage': False, 'profiles': [], 'profile': p, 'revision': cfg['revision'],
                    'rules': {cid: {} for cid in watched}, 'status': {}}
        try:
            accounts = self.connector.profiles(refresh=refresh)
        except DingTalkError as exc:
            if exc.status not in (502,503,504):
                raise
            self.check(owner)
            return {'canManage': True, 'profiles': [], 'profile': '', 'revision': cfg['revision'],
                    'rules': {}, 'status': {}, 'accountError': str(exc)}
        if self.check(owner) != cfg:
            raise DingTalkError('监听设置已变更，请刷新。',409)
        grants=self.runtime.auth_manager.account_profile(owner).get('modules') or []
        return {'canManage': True, 'canBind': all(k in grants for k in ('notice_timeline','notice_time_edit')),
                'profiles': accounts, 'profile': p, 'revision': cfg['revision'],
                'sources': cfg.get('sources', {}).get(p, {}),
                'rules': cfg['accounts'].get(p, {}), 'status': self.status(p)}

    def status(self, profile):
        return self.store.get_document(NS, 'status:' + digest(profile)) or {}

    def save(self, owner, body):
        profile, rules = body.get('profile'), body.get('rules')
        cfg = self.check(owner)
        if not isinstance(profile, str) or not profile:
            raise DingTalkError('请选择登录账号。')
        if cfg['revision'] != body.get('revision'):
            raise DingTalkError('配置已变化，请刷新后再保存。', 409)
        directory = self.connector.directory(profile, refresh=profile != cfg['profile'])
        joined = {g['id'] for g in directory['groups']}
        old_sources = cfg.get('sources', {}).get(profile, {})
        if 'sources' in body:
            from .dingtalk_reconcile import WORK
            sources = body['sources']
            if profile != cfg['profile'] or not isinstance(sources,dict):
                raise DingTalkError('请核对当前账号与通告来源。')
            previous = cfg.setdefault('sources', {}).get(profile, {})
            for work, cid in sources.items():
                if (work not in WORK.values() or not isinstance(cid,str) or not cid
                        or cid not in joined and previous.get(work) != cid):
                    raise DingTalkError('请选择有效的通告分类和当前账号已加入的群。')
            for work in previous.keys() | sources.keys():
                if previous.get(work) != sources.get(work):
                    cfg.setdefault('source_since', {})[digest(profile,work)] = int(time.time()) + 1
            cfg['sources'][profile] = sources
        if rules is not None:
            if profile != cfg['profile'] or not isinstance(rules, dict):
                raise DingTalkError('请先选定当前账号。')
            clean = {}
            for cid, rule in rules.items():
                if not isinstance(rule, dict) or cid not in joined:
                    raise DingTalkError('有群不属于当前账号，请重新选择。')
                row = {k: rule.get(k) is True for k in ('time', 'approval', 'photos', 'events', 'forward','notices')}
                if 'ea118Private' in rule:
                    from .dingtalk_ea118 import matches_group
                    if not matches_group(cid) or type(rule['ea118Private']) is not bool:
                        raise DingTalkError('请在已核验的 IDC 运维通告群设置机器人告警转发。')
                    if rule['ea118Private'] and 'event' not in self.runtime.auth_manager.account_profile(owner).get('modules',[]):
                        raise DingTalkError('当前账号缺少事件通告权限。',403)
                    row['ea118Private']=rule['ea118Private']
                if rule.get('allPublishers') is True:
                    row['allPublishers'] = True
                if rule.get('assignedOnly') is True:
                    row['assignedOnly'] = True
                if 'deadlines' in rule and (rule['deadlines'] is True)!=row['events']:
                    row['deadlines']=rule['deadlines'] is True
                if 'recalls' in rule and rule['recalls'] is False:
                    row['recalls']=False
                if row['forward'] and not row['events']:
                    raise DingTalkError('请先启用钉钉事件接入。')
                if (row['events'] or row.get('deadlines')) and 'event' not in self.runtime.auth_manager.account_profile(owner).get('modules', []):
                    raise DingTalkError('当前账号缺少事件通告权限。', 403)
                for name in ('publishers', 'approvers'):
                    ids = rule.get(name, [])
                    if not isinstance(ids, list) or any(not isinstance(x, str) or not x.strip() for x in ids):
                        raise DingTalkError('群成员选择无效。')
                    row[name] = sorted(set(ids))
                if not row['approval']:
                    row['approvers'] = []
                elif rule.get('allApprovers') is True:
                    row['allApprovers'] = True
                    row['approvers'] = []
                elif not row['approvers']:
                    raise DingTalkError('请选择阿里确认人，或明确选择全部群成员。')
                if row.get('allPublishers'):
                    row['publishers'] = []
                if any(row.get(k) for k in ('time','approval','photos','events','notices','deadlines')) and not has_publishers(row):
                    raise DingTalkError('请指定可信通告发布人。')
                if row != cfg['accounts'].get(profile, {}).get(cid) and (row['approvers'] or row['publishers']):
                    members = self.connector.members(profile, cid)
                    valid = {x['id'] for x in members}
                    if set(row['approvers']) & {x['id'] for x in members if x.get('bot')}:
                        raise DingTalkError('机器人不能作为许可确认人。')
                    if not set(row['approvers'] + row['publishers']) <= valid:
                        raise DingTalkError('部分成员已不在本群，请刷新成员列表。')
                clean[cid] = row
            starts = cfg.setdefault('enabled_at', {})
            previous = cfg['accounts'].get(profile,{})
            for group, settings in clean.items():
                if previous.get(group) != settings:
                    starts[digest(profile,group)] = int(time.time()) + 1
            cfg['accounts'][profile] = clean
        # Moving the last category away must not unexpectedly enable all other notice types.
        if 'sources' in body:
            for cid in set(old_sources.values()) - set(sources.values()):
                old = cfg['accounts'].get(profile, {}).get(cid)
                if old is not None and (rules or {}).get(cid, {}).get('assignedOnly') is not False:
                    old['assignedOnly'] = True
        if cfg.get('profile') != profile:
            # Messages sent while this account was inactive belong to history.
            for group in cfg['accounts'].get(profile, {}):
                cfg.setdefault('enabled_at', {})[digest(profile,group)] = int(time.time()) + 1
        with self.lock:
            if self.check(owner)['revision'] != body.get('revision') or cfg['revision'] != body.get('revision'):
                raise DingTalkError('配置已变化，请刷新后再保存。', 409)
            cfg.update(profile=profile, owner=owner, revision=cfg['revision'] + 1)
            self.store.put_document(NS, 'settings', cfg)
        return {'profile': profile, 'rules': cfg['accounts'].get(profile, {}), 'revision': cfg['revision'],
                'sources': cfg.get('sources', {}).get(profile, {}),
                'status': self.status(profile), **directory}

    def _visible_pins(self, owner, profile, groups):
        # Store one preference per group so independent devices cannot replace each other's list.
        prefix = digest(owner, profile) + ':'
        visible = {g['id'] for g in groups}
        pins = [row['payload'] for row in self.store.list_documents(PINS, key_prefix=prefix)
                if row['payload'].get('cid') in visible]
        return sorted(pins, key=lambda pin:pin['at'], reverse=True)

    def pinned_groups(self, owner, profile, groups):
        return [pin['cid'] for pin in self._visible_pins(owner,profile,groups)]

    def reorder_pins(self, owner, profile, previous, order):
        if (not isinstance(previous,list) or not isinstance(order,list) or len(order)<2
                or not all(isinstance(cid,str) and cid for cid in order)
                or len(set(order))!=len(order)):
            raise DingTalkError('请拖动已置顶的群调整顺序。')
        cfg, manage = self.view_access(owner,profile)
        groups = self.read_directory(cfg,profile)['groups']
        if not manage:
            groups = [g for g in groups if g['id'] in cfg['accounts'].get(profile,{})]
        with self.lock:
            if self.view_access(owner,profile)!=(cfg,manage):
                raise DingTalkError('账号或监听权限已变化，请刷新。',409)
            pins = self._visible_pins(owner,profile,groups)
            current = [pin['cid'] for pin in pins]
            if order == current:
                return {'pinned': current}
            if current != previous:
                raise DingTalkError('置顶列表已变更，请刷新后再排序。',409)
            if set(order) != set(current):
                raise DingTalkError('只能调整当前可见的置顶群顺序。',403)
            # Transfer the existing sort positions in one transaction. Hidden groups keep theirs.
            prefix = digest(owner,profile) + ':'
            self.store.put_documents(PINS,{
                prefix + digest(cid): {'cid':cid,'at':slot['at']}
                for cid,slot in zip(order,pins) if slot['cid']!=cid
            })
            return {'pinned':order}

    def set_pin(self, owner, profile, cid, pinned):
        if not isinstance(cid,str) or not cid or not isinstance(pinned,bool):
            raise DingTalkError('请选择要置顶或取消置顶的群。')
        cfg, manage = self.view_access(owner,profile,cid)
        groups = self.read_directory(cfg,profile)['groups']
        if not manage:
            groups = [g for g in groups if g['id'] in cfg['accounts'][profile]]
        if not any(g['id']==cid for g in groups):
            raise DingTalkError('该群当前不可见，请刷新群列表。',403)
        key = digest(owner, profile) + ':' + digest(cid)
        with self.lock:
            if self.view_access(owner,profile,cid) != (cfg,manage):
                raise DingTalkError('账号或监听权限已变化，请刷新。',409)
            if pinned:
                self.store.put_documents(PINS,{key:{'cid':cid,'at':time.time_ns()}},only_missing=True)
            else:
                self.store.delete_document(PINS,key)
            return {'pinned': self.pinned_groups(owner,profile,groups)}

    def read_directory(self, cfg, profile, cid=None, *, refresh=False):
        watched = cfg['accounts'].get(profile, {})
        # An outage must never expand the set of groups, permit writes or switch identity.
        def local():
            data = self.connector.local_directory(profile)
            if not isinstance(data,dict) or not data.get('me'):
                return
            groups = [g for g in data['groups'] if g['id'] in watched]
            if groups and (cid is None or any(g['id']==cid for g in groups)):
                return {'groups':groups,'me':data['me'],'localOnly':True}
        if not refresh and (cached := local()):
            return cached
        try:
            if cid is None:
                return self.connector.directory(profile,refresh=refresh)
            return {'me':self.connector.group(profile,cid)}
        except DingTalkError as exc:
            if exc.status in (503,504) and (cached := local()):
                return cached
            raise

    def history(self, owner, profile, cid, day, refresh, since=None, until=None):
        cfg, manage = self.view_access(owner, profile, cid)
        try:
            if since is not None or until is not None:
                start = timestamp(since)
                finish = timestamp(until)
                if not start or finish < start or finish-start >= 3*86400:
                    raise DingTalkError('时间区间无效，请检查起止时间。')
                finish += 1
            else:
                start = int(dt.datetime.strptime(day, '%Y-%m-%d').replace(tzinfo=ZONE).timestamp())
                finish = start + 86400
        except (ValueError, TypeError):
            raise DingTalkError('请选择日期。') from None
        end = min(finish, int(time.time()))
        if end < start:
            raise DingTalkError('不能查询未来日期。')
        room = digest(profile, cid)
        directory = self.read_directory(cfg,profile,cid)
        warning = '钉钉暂时不可用，仅显示本地记录。' if directory.get('localOnly') else ''
        if refresh and manage and not warning:
            observed = time.time_ns()
            try:
                messages = self.connector.messages(profile, cid, start, end)
            except DingTalkError as exc:
                if exc.status not in (502,503,504):
                    raise
                warning = str(exc)
            else:
                self.check(owner, profile)
                self.archive.merge(room, messages, observed)
                self.cache_images(owner,profile,cid)
                if cid in cfg['accounts'].get(profile,{}) and end >= time.time()-3600:
                    self.wake.set()
        rows = self.archive.rows(room, start, finish)
        if warning and not rows:
            raise DingTalkError(warning,502)
        historical_before = max(self.cutoff(cfg,profile,cid), int(time.time())-3600)
        watching = cid in cfg['accounts'].get(profile,{})
        recalls = {r['payload']['mid']:r['payload'] for r in self.store.list_documents(RECALLS)
                   if r['payload'].get('room')==room}
        from .dingtalk_reconcile import notice, field_name, HEADER, WORK, ACTIONS, body_text
        from .dingtalk_ea118 import reserved
        from .dingtalk_import import BIND
        rule = cfg['accounts'].get(profile,{}).get(cid,{})
        result = []
        for m in rows:
            msg = visible(m)
            if m['messageId'] in recalls:
                recalled=recalls[m['messageId']]
                msg['recall']=recalled['status']
                msg['rolledBack']=bool(recalled.get('rolled_back'))
            ordinary = not reserved(m) and m.get('messageType') in ('text','richText')
            parsed = notice(m.get('text')) if ordinary else None
            if parsed:
                msg.update(work=parsed[0],action=parsed[1],timeField=field_name(*parsed[:2]))
            if parsed and not source_allowed(cfg,cid,parsed[0]):
                msg['otherSource'] = True
            if parsed and (not watching or timestamp(m['createTime']) < historical_before):
                msg['archivedField'] = field_name(*parsed[:2]) or '发送时间'
            msg.update(mine=manage and m.get('senderId') == directory['me'], images=len(self.connector.images(m)),
                       outcome=m['_outcome'] if m['_version']==digest(version(m)) else '',
                       edits=[{k:v for k,v in edit.items() if k!='author'} for edit in m['_edits']],
                       quotedMessage=visible(m['quotedMessage']) if m.get('quotedMessage') else None)
            # Short / malformed notices are visible for review but cannot create a record.
            if not parsed and ordinary:
                header=HEADER.match(body_text(m.get('text')))
                if header and header[1] in WORK:
                    msg.update(work=WORK[header[1]],action=ACTIONS[header[2]],outcome='review',syncStage='parse')
                    if not source_allowed(cfg,cid,msg['work']):
                        msg['otherSource']=True
            if parsed and m['_edits'] and not msg['outcome']:
                msg.update(outcome='review',syncStage='edited')
            if parsed and parsed[0]!='event' and not msg.get('otherSource') and not msg.get('recall'):
                if msg['outcome']=='pending' and msg.get('archivedField'):
                    msg['syncStage']='history'
                elif not msg['outcome'] and manage and watching and not msg.get('archivedField'):
                    if not rule.get('notices'):
                        msg['intakeHint']='disabled'
                    elif not is_publisher(rule,m.get('senderId')):
                        msg['intakeHint']='publisher'
                    else:
                        msg['intakeHint']='new'
            if parsed and parsed[0]!='event' and msg['outcome'] in ('bound','synced'):
                link = self.store.get_document(BIND,digest(room,m['messageId'])) or {}
                if job_id := link.get('personal_job'):
                    job = self.runtime.service.get_job(job_id) or {}
                    msg['personalState'] = job.get('message_delivery_state') or 'unknown'
                elif link.get('closed'):
                    msg['outcome']='closed'
            if parsed and msg['outcome'] in ('pending','review') and not msg.get('syncStage'):
                receipt = self.store.get_document(NS,'action:'+digest(room,m['messageId'],rule)) or {}
                if receipt.get('version')==m['_version']:
                    msg['syncStage'] = receipt.get('stage','')
            if msg['outcome']=='review' and not msg.get('syncStage'):
                msg['syncStage']='edited' if m['_edits'] else ('quote' if m.get('quotedMessage') else
                    'photo' if msg['images'] else 'identity')
            if msg['outcome']=='pending' and timestamp(m['createTime'])<int(time.time())-86400:
                msg['syncStage']='expired'
            if (manage and parsed and msg['outcome'] in ('review','ignored') and not msg.get('otherSource')
                    and not msg.get('recall') and m['_version']==digest(version(m))):
                key=digest(room,m['messageId'])
                if not any(self.store.get_document(ns,key) for ns in (BIND,'ding_event_sources','ding_manual_binding','ding_notice_starts')):
                    msg['reviewProof']=digest(room,m['messageId'],m['_version'],m.get('senderId'),m.get('createTime'))
            result.append(msg)
        if self.view_access(owner, profile, cid) != (cfg,manage):
            raise DingTalkError('监听设置已变更，请刷新。', 409)
        return {'messages': result, 'status': self.status(profile) if manage else {}, 'day': day, 'localOnly': bool(warning)}

    def cache_images(self, owner, profile, cid):
        room = digest(profile, cid)
        pending = self.archive.missing(room)
        if not pending:
            return
        with self.lock:
            if room in self.downloading:
                return
            self.downloading.add(room)

        def download():
            batch = pending
            try:
                while batch:
                    for mid, key in batch:
                        if self.stop.is_set() or self.config()['profile'] != profile:
                            return
                        try:
                            m = self.archive.get(room,mid)
                            i = [digest(ref) for ref in Connector.images(m)].index(key)
                            self.image(owner,profile,cid,mid,i)
                        except Exception:
                            self.archive.defer_photo(room,mid,key)
                    batch = self.archive.missing(room)
            finally:
                with self.lock:
                    self.downloading.discard(room)
        threading.Thread(target=download, daemon=True, name='ding-local-images').start()

    def image(self, owner, profile, cid, mid, index):
        cfg, manage = self.view_access(owner, profile, cid)
        directory = self.read_directory(cfg,profile,cid)
        m = self.archive.get(digest(profile, cid), mid)
        if not m:
            raise DingTalkError('未找到原消息。', 404)
        room = digest(profile,cid)
        refs = self.connector.images(m)
        if not 0 <= index < len(refs):
            raise DingTalkError('图片引用已失效。',404)
        ref = refs[index]
        with self.photo_locks[hash((room,mid,ref)) % len(self.photo_locks)]:
            image = self.archive.cached_photo(room,mid,ref)
            if not image:
                if not manage or directory.get('localOnly'):
                    raise DingTalkError('图片尚未同步到本地。', 404)
                image = self.connector.photo(profile,m,index)
                self.archive.store_photo(room,mid,ref,*image)
        if self.view_access(owner, profile, cid) != (cfg,manage):
            raise DingTalkError('监听设置已变更，请刷新。',409)
        return image

    def start(self):
        if self.worker and self.worker.is_alive():
            return
        self.stop.clear()
        self.started_at = int(time.time()) + 1
        self.worker = threading.Thread(target=self.loop, daemon=True, name='ding-chat-poll')
        self.worker.start()

    def shutdown(self):
        self.stop.set()
        self.wake.set()
        from .dingtalk_recall import subscriptions
        subscriptions(self,{})

    def loop(self):
        while not self.stop.is_set():
            self.wake.clear()
            start = time.monotonic()
            try:
                # Keep only an idle connection across the many short permission and receipt reads.
                with self.store.keep_wal_open():
                    self.tick()
            except Exception:
                LOG.warning('钉钉群消息同步未完成，稍后核验。')
            if not self.stop.is_set():
                self.wake.wait(max(2, POLL_SECONDS - (time.monotonic() - start)))

    def tick(self):
        cfg = self.config()
        from .dingtalk_recall import subscriptions, drain
        if self.worker:
            subscriptions(self,cfg)
        p, owner = cfg['profile'], cfg.get('owner')
        rules = cfg['accounts'].get(p, {})
        if not rules or not self.busy.acquire(blocking=False):
            return
        lock = 'dingtalk:inbox:poll'
        lease = None
        try:
            if not allowed(self.runtime, owner):
                return
            acquired, token = self.store.acquire_notice_operation_lock(lock, action='chat-read', ttl_seconds=600)
            if not acquired:
                return
            lease = token
            now = int(time.time())
            status = self.status(p)
            drain(self,cfg,now)
            if not self.check_login(cfg, status, now):
                return
            resumed = (self.store.get_document(NS, 'auth:' + digest(p)) or {}).get('resume_at', 0)
            def pull(cid):
                from .dingtalk_duplicates import STARTS
                room = digest(p, cid)
                last=status.get(cid,{})
                # Only a completed full scan advances the hour sweep. Recover gaps
                # using a full window after a failure, restart or settings change.
                sweep=last.get('sweepAt',0)
                fast=(0 < now-last.get('at',0) < FULL_SCAN_SECONDS and 0 <= now-sweep < FULL_SCAN_SECONDS
                      and not last.get('failed') and last.get('revision')==cfg.get('revision',0)
                      and sweep>=max(self.started_at,resumed))
                start_at=now-(FAST_WINDOW if fast else 3600)
                observed = time.time_ns()
                rows = self.connector.messages(p, cid, start_at, now)
                withdrawn = {r['payload']['mid'] for r in self.store.list_documents(RECALLS)
                             if r['payload'].get('room')==room}
                # Retain a late original for exact recall verification, never for new delivery.
                late = [m for m in rows if m['messageId'] in withdrawn]
                if late:
                    saved = self.archive.by_ids(room,[m['messageId'] for m in late])
                    self.archive.merge(room,[m for m in late if m['messageId'] not in saved],observed)
                rows = [m for m in rows if m['messageId'] not in withdrawn]
                self.archive.merge(room, rows, observed)
                cutoff = self.cutoff(cfg,p,cid)
                # Never process a message missing from a fresh complete window (e.g. recalled).
                present = {m['messageId'] for m in rows}
                pending = self.archive.changed(room)
                current = [m for m in self.archive.rows(room, start_at, now+1) if m['messageId'] in present]
                if fast:
                    pending={mid:stamp for mid,stamp in pending.items() if mid in present}
                # A restart can occur in the one-minute grace period. Recover only
                # messages already held by this account and rule before the restart.
                since = max(resumed,cfg.get('enabled_at',{}).get(room,0))
                def held(mid):
                    item=self.store.get_document(STARTS,digest(room,mid))
                    return item and item.get('rule')==digest(owner,rules[cid]) and item['sent']>=since
                watched = [] if fast else [r for r in self.archive.duplicate_window(room,since,now)
                           if r['mid'] not in withdrawn and held(r['mid'])]
                if watched:
                    try:
                        start=watched[0]['stamp']
                        watched=[r for r in watched if start<=r['stamp']<start+3600]
                        end=max(r['stamp'] for r in watched)+1
                        ids={r['mid'] for r in watched}
                        batch=self.connector.messages(p,cid,start,end)
                        originals=[m for m in batch if m['messageId'] in ids and m.get('conversationId')==cid]
                        self.archive.merge(room,originals,observed)
                        present.update(m['messageId'] for m in originals)
                        saved=self.archive.by_ids(room,[m['messageId'] for m in originals])
                        current.extend(saved[m['messageId']] for m in originals
                                       if version(saved[m['messageId']])==version(m))
                    except Exception as exc:
                        LOG.warning('钉钉重复通告复查待重试 %s',type(exc).__name__)
                retries = set() if fast else (pending.keys() | set(self.archive.pending(room,now))) - present - withdrawn
                for mid, m in self.archive.by_ids(room,sorted(retries)).items():
                    # Only resume an old edit tied to an existing event, never publish stale new events.
                    if (m and timestamp(m['createTime']) < now-3600
                            and self.store.get_document('ding_event_sources',digest(room,mid))):
                        current.append(m)
                return sorted((m for m in current if m['messageId'] not in withdrawn and (
                    timestamp(m['createTime']) >= cutoff or m['messageId'] in present and held(m['messageId']))),
                              key=lambda m:m['createTime']), pending, rows, fast, start_at
            with ThreadPoolExecutor(max_workers=3) as pool:
                futures = {pool.submit(pull, cid):cid for cid in rules}
                for future in as_completed(futures):
                    cid = futures[future]
                    try:
                        rows, changes, received, fast, start_at = future.result()
                        if self.stop.is_set() or cfg != self.config():
                            return
                        rule = rules[cid]
                        counts = {}
                        alerts = {}
                        from . import dingtalk_ea118 as ea118
                        from .dingtalk_reconcile import Reconcile
                        if ea118.matches_group(cid) and ea118.enabled(rule):
                            try:
                                ea118.process(Reconcile(self,cfg,cid),received,now)
                            except Exception as exc:
                                LOG.warning('EA118 告警转发待核验 %s',type(exc).__name__)
                                counts['robot_error']=True
                        rows=[m for m in rows if not ea118.reserved(m)]
                        if rule.get('deadlines',rule.get('events')):
                            from .dingtalk_deadlines import check
                            try:
                                alerts=check(self,cfg,cid,received,now)
                            except Exception as exc:
                                LOG.warning('事件时限提醒待重试 %s',type(exc).__name__)
                                alerts={'deadline_error':True}
                        if rows and any(rule.get(key) for key in ('time','photos','approval','events','notices')):
                            worker=Reconcile(self,cfg,cid)
                            worker.window_start=start_at
                            counts.update(worker.process(rows))
                        if not counts.get('pending'):
                            self.archive.checked(digest(p, cid), changes)
                        # The last hour may also contain missed messages from a short outage.
                        worker = None
                        if not fast and rule.get('time') and has_publishers(rule):
                            worker = Reconcile(self, cfg, cid)
                        until = max(now-3600, resumed, min(self.started_at, now))
                        last=status.get(cid,{})
                        if fast:
                            gap={k:v for k,v in last.items() if k.startswith('gap') or k=='timeJobs'}
                        else:
                            gap, fresh = self.fill_gap(p,cid,last,until,worker=worker,recent=(start_at,received))
                        self.cache_images(owner,p,cid)
                        if worker:
                            for name, total in worker.backfill_times(fresh, now).items():
                                counts[name] = counts.get(name, 0) + total
                        if not fast and (rule.get('notices') or rule.get('time')) and has_publishers(rule):
                            verifier = worker or Reconcile(self,cfg,cid)
                            verifier.recheck_closed(now, max(now-3600,self.cutoff(cfg,p,cid)), received)
                        status[cid] = {'at':now,'count':len(received),'revision':cfg.get('revision',0),
                                       'sweepAt':last['sweepAt'] if fast else now,**counts,**gap,**alerts}
                        if gap.get('gap_from'):
                            status[cid]['gapHours']=max(1,(until-gap['gap_from']+3599)//3600)
                        if worker:
                            status[cid]['timeJobs']=self.archive.backlog(worker.room)
                        if cid in self.recall_streams:
                            status[cid]['recallReady']=bool(self.recall_streams[cid].get('ready'))
                    except Exception as exc:
                        status[cid] = {**status.get(cid, {}), 'failed': now,
                            'failures':status.get(cid,{}).get('failures',0)+1,'error':
                            str(exc) if isinstance(exc, DingTalkError) else '同步未完成，请检查账号、群权限或关联记录。'}
                    self.store.put_document(NS, 'status:' + digest(p), status)
        finally:
            if lease:
                self.store.release_notice_operation_lock(lock, lease)
            self.busy.release()
