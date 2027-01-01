"""Read-only DingTalk workspace CLI adapter. All data calls pin a verified profile."""
import datetime as dt
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import threading
import time

from .dingtalk_notices import DingTalkError
from .dingtalk_login import DeviceLogin
from . import dingtalk_runtime

ZONE = dt.timezone(dt.timedelta(hours=8))
DATE = '%Y-%m-%d %H:%M:%S'
MAX_IMAGE = 16 * 1024 * 1024


def timestamp(value):
    try:
        return int(dt.datetime.strptime(value, DATE).replace(tzinfo=ZONE).timestamp())
    except (TypeError, ValueError):
        return 0


def formatted(seconds):
    return dt.datetime.fromtimestamp(seconds, ZONE).strftime(DATE)


def event_group_text(text, sent):
    """Only the Feishu group copy gets the original DingTalk creation time."""
    if not sent:
        return text
    clock = dt.datetime.fromtimestamp(sent, ZONE).strftime('%H：%M')
    body = re.sub(r'(?:\n（钉钉发送时间：\d{2}[:：]\d{2}）)+$', '', text.rstrip())
    return f'{body}\n（钉钉发送时间：{clock}）'


def command():
    if os.name == 'nt':
        try:
            return [str(dingtalk_runtime.executable())]
        except ValueError as exc:
            raise DingTalkError(str(exc), 503) from None
        except OSError:
            raise DingTalkError('无法准备内置钉钉连接器，请检查服务账号的本地目录权限和磁盘空间。', 503) from None
    exe = shutil.which('dws')
    if exe:
        return [exe]
    raise DingTalkError('当前平台缺少钉钉连接器。', 503)


def call(*args, profile=None, cwd=None, timeout=45):
    cmd = command() + list(args) + ['--format', 'json']
    if profile:
        cmd += ['--profile', profile]
    for attempt in range(2):
        try:
            result = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, timeout=timeout,
                                    cwd=cwd, creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
            data = json.loads((result.stderr if result.returncode else result.stdout).decode('utf-8-sig'))
            if not isinstance(data, dict):
                raise ValueError()
        except subprocess.TimeoutExpired:
            raise DingTalkError('钉钉读取超时，本次未推进同步进度。', 504) from None
        except (OSError, ValueError):
            raise DingTalkError('无法读取钉钉连接器的结果，请检查 dws 版本与登录状态。', 502) from None
        err = data.get('error') or {}
        if not result.returncode and not err and data.get('success') is not False:
            return data
        if args == ('auth', 'status') and isinstance(err, dict) and not err.get('retryable'):
            if err.get('reason') == 'auth_refresh_failed' or (not err and data.get('authenticated') is False):
                return {'authenticated': False}
        if isinstance(err, dict) and err.get('retryable') is True and not attempt and not err.get('next_retry_at'):
            delay = err.get('retry_after_seconds', 1)
            if isinstance(delay, (float, int)) and 0 <= delay <= 5:
                time.sleep(delay)
                continue
        raise DingTalkError('钉钉读取失败，请检查所选账号的登录状态和群权限。', 502)


def complete(data):
    if (data.get('complete') is not True or data.get('hasMore') is not False or
            any(data.get(k) for k in ('partial', 'failures', 'failedCount', 'decryptFailedCount',
                                      'truncated', 'truncatedByPageLimit', 'truncatedByResultLimit'))):
        raise DingTalkError('钉钉返回的记录不完整，已保留上次进度，请稍后重试。', 502)
    return data


class Connector:
    def __init__(self, on_login=None):
        self._on_login = on_login
        self._cache = {}
        self._profiles = None
        self._lock = threading.Lock()
        self._directory_read = threading.Lock()
        self._directory_timeout = {}
        self._identity_revision = 0
        self._slots = threading.BoundedSemaphore(3)
        self._login = DeviceLogin()

    def login(self, session):
        def snapshot():
            return {x['profile']: x.get('lastLoginAt') for x in call('profile', 'list', timeout=10).get('profiles', [])
                    if x.get('profile')}

        try:
            before = snapshot()
        except DingTalkError as exc:
            # Some installations cannot list profiles before the first authorization.
            if exc.status != 502:
                raise
            before = {}

        def verify():
            after = snapshot()
            with self._lock:
                self._identity_revision += 1
                self._cache.clear()
                self._profiles = None
                self._directory_timeout.clear()
            changed = any(key not in before or after[key] != before[key] for key in after)
            if changed and self._on_login:
                self._on_login()
            return changed

        return self._login.start(session, command(), verify)

    def login_status(self, session, challenge, cancel=False):
        return self._login.status(session, challenge, cancel)

    def close(self):
        self._login.close()

    def authenticated(self, profile):
        """Only a confirmed loss of the selected credential should prompt a scan."""
        try:
            data = call('auth', 'status', profile=profile, timeout=12)
        except DingTalkError:
            return None
        identity = f"{data.get('corp_id')}:{data.get('user_id')}"
        if (data.get('corp_id') or data.get('user_id')) and identity != profile:
            return None
        if data.get('authenticated') is False or (
                data.get('token_valid') is False and data.get('refresh_token_valid') is False):
            with self._lock:
                self._identity_revision += 1
                self._cache.pop(profile, None)
                self._profiles = None
                self._directory_timeout.pop(profile, None)
            return False
        if identity == profile and data.get('authenticated') is True and data.get('token_valid') is True:
            return True
        return None

    def profiles(self, *, refresh=False):
        with self._lock:
            if not refresh and self._profiles and time.monotonic() - self._profiles[0] < 60:
                return self._profiles[1]
            revision = self._identity_revision
            self._profiles = None
        data = call('profile', 'list')
        rows = [{'id': x['profile'], 'name': x.get('userName') or '钉钉账号',
                 'org': x.get('corpName') or '', 'status': x.get('status'),
                 'current': x.get('isCurrent') is True and x.get('isOrgCurrent') is True}
                for x in data.get('profiles', []) if x.get('profile')]
        with self._lock:
            if revision != self._identity_revision:
                raise DingTalkError('账号授权已发生变化，请刷新。', 409)
            if rows:
                self._profiles = time.monotonic(), rows
        return rows

    def directory(self, profile, refresh=False):
        started = time.monotonic()
        with self._lock:
            cached = self._cache.get(profile)
            if cached and not refresh and started - cached[0] < 180:
                return cached[1]
        # A poll may start three rooms together. Share one fresh identity and group listing.
        with self._directory_read:
            with self._lock:
                cached = self._cache.get(profile)
                if cached and cached[0] >= started:
                    return cached[1]
                revision = self._identity_revision
            try:
                value = self._load_directory(profile)
            except DingTalkError as exc:
                with self._lock:
                    if self._identity_revision == revision:
                        if exc.status in (503,504):
                            self._directory_timeout[profile] = time.monotonic()
                        else:
                            self._cache.pop(profile,None)
                            self._directory_timeout.pop(profile,None)
                raise
            with self._lock:
                if self._identity_revision != revision:
                    raise DingTalkError('账号授权已发生变化，请刷新。', 409)
                self._cache[profile] = time.monotonic(), value
                self._directory_timeout.pop(profile,None)
            return value

    def local_directory(self, profile):
        """A short outage may reuse a recent membership proof for archived reads only."""
        with self._lock:
            cached = self._cache.get(profile)
            failed = self._directory_timeout.get(profile)
            now = time.monotonic()
            if cached and failed is not None and now-failed < 30 and now-cached[0] < 900:
                return cached[1]

    def _load_directory(self, profile):
        if not profile or not any(x['id'] == profile for x in self.profiles()):
            raise DingTalkError('所选账号不可用，请刷新账号。', 403)
        raw = call('contact', 'user', 'get-self', profile=profile).get('result')
        records = raw if isinstance(raw, list) else [raw]
        account = next((m for x in records if isinstance(x, dict)
                        and isinstance(m := x.get('orgEmployeeModel'), dict)
                        and f"{m.get('corpId')}:{m.get('userId')}" == profile), None)
        if not account or not account.get('openDingTalkId'):
            raise DingTalkError('当前钉钉身份无法核验，请重新登录。', 403)
        groups = complete(call('chat', '+my-groups', '--page-all', profile=profile)).get('groups')
        if not isinstance(groups, list) or any(not isinstance(g, dict) or not g.get('conversationId') for g in groups):
            raise DingTalkError('群列表不完整，请刷新重试。', 502)
        return {'me': account['openDingTalkId'], 'groups': [
            {'id': x['conversationId'], 'name': x.get('name') or x['conversationId'],
             'count': x.get('memberCount')} for x in groups]}

    def group(self, profile, cid, *, refresh=False):
        directory = self.directory(profile, refresh)
        if not any(g['id'] == cid for g in directory['groups']):
            raise DingTalkError('所选群不在该账号已加入的群列表中，请核对群 ID。', 403)
        return directory['me']

    def members(self, profile, cid):
        self.group(profile, cid)
        data = complete(call('chat', '+chat-members-list', '--group', cid, profile=profile))
        if data.get('conversationId') != cid:
            raise DingTalkError('未核实群成员所属会话。')
        return [{'id': x['openDingtalkId'], 'name': x.get('memberGroupNick') or x.get('nick')
                 or x.get('name') or '群成员', 'bot': bot}
                for bot, rows in ((False,data['users']), (True,data.get('bots') or []))
                for x in rows if x.get('openDingtalkId')]

    def messages(self, profile, cid, start, end):
        self.group(profile, cid)
        with self._slots:
            data = complete(call('chat', '+chat-messages', '--open-conversation-id', cid,
                '--start', formatted(start), '--end', formatted(end), '--page-all', '--no-reactions',
                profile=profile, timeout=70))
        messages = data.get('messages')
        if not isinstance(messages, list) or any(
                m.get('conversationId') != cid or not m.get('messageId') or not timestamp(m.get('createTime'))
                for m in messages):
            raise DingTalkError('群消息缺少可核对的群、时间或消息编号。', 502)
        return sorted({m['messageId']: m for m in messages}.values(), key=lambda m: m['createTime'])

    @staticmethod
    def images(m):
        if m.get('messageType') not in ('image', 'richText', 'reply'):
            return []
        refs = []
        for ref in m.get('resourceRefs') or []:
            dl = ref.get('download') or {}
            args = dl.get('arguments') or {}
            if (dl.get('ready') and args.get('message-id') == m.get('messageId')
                    and args.get('open-conversation-id') == m.get('conversationId')
                    and args.get('type') == ref.get('resourceIdType') == 'mediaId'
                    and args.get('resource-id') == ref.get('resourceId') and ref.get('resourceId')):
                refs.append(ref['resourceId'])
        # A standalone image may advertise both original and preview media IDs.
        return refs[:1] if m.get('messageType') == 'image' else list(dict.fromkeys(refs))

    def photo(self, profile, msg, index=0):
        from PIL import Image
        refs = self.images(msg)
        if not 0 <= index < len(refs):
            raise DingTalkError('图片引用已失效。', 404)
        cid = msg['conversationId']
        self.group(profile, cid)
        with self._slots, tempfile.TemporaryDirectory(prefix='lighthouse-ding-') as tmp:
            call('chat', '+messages-resource-download', '--type', 'mediaId', '--resource-id', refs[index],
                 '--message-id', msg['messageId'], '--open-conversation-id', cid,
                 '--output', './picture', profile=profile, cwd=tmp)
            files = [f for f in Path(tmp).rglob('*') if f.is_file() and not f.is_symlink()
                     and f.resolve().is_relative_to(Path(tmp).resolve()) and 0 < f.stat().st_size <= MAX_IMAGE]
            if len(files) == 1:
                content = files[0].read_bytes()
                try:
                    with Image.open(io.BytesIO(content)) as image:
                        if image.format in ('PNG', 'JPEG', 'WEBP', 'GIF') and image.width * image.height <= 24000000:
                            mime = Image.MIME[image.format]
                            image.verify()
                            return content, mime
                except (OSError, ValueError, Image.DecompressionBombError):
                    pass
        raise DingTalkError('图片不可用或超过预览大小。', 422)
