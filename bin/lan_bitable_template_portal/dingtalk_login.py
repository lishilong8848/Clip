"""Device authorization. The CLI owns credentials; only show the short-lived URL to its initiator."""
import os
import re
import secrets
import subprocess
import threading
import time
from urllib.parse import parse_qs, urlsplit

from .dingtalk_notices import DingTalkError


def verification_link(line):
    for link in re.findall(r'https://login\.dingtalk\.com/oauth2/device/verify\.htm\?[a-zA-Z0-9._%?&=+:~-]+', line):
        code = parse_qs(urlsplit(link).query).get('user_code', [])
        if len(code) == 1 and re.fullmatch(r'[a-zA-Z0-9_-]{3,64}', code[0]):
            return link
    return ''


class DeviceLogin:
    def __init__(self):
        self.lock = threading.Lock()
        self.process = None
        self.result = {}
        self.session = None
        self.deadline = 0

    def start(self, session, command, verify):
        with self.lock:
            if self.process is not None:
                if self.session == session:
                    return self.result.copy()
                raise DingTalkError('其他会话正在扫码，请稍后再试。', 409)
            try:
                proc = subprocess.Popen(command + ['auth', 'login', '--device', '--no-browser', '--format', 'json'],
                    creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0),
                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                    env=dict(os.environ, DWS_LANG='zh'))
            except OSError:
                raise DingTalkError('无法启动内置钉钉连接器，请检查服务账号的运行权限。', 503) from None
            self.process = proc
            self.session = session
            self.deadline = time.monotonic() + 900
            self.result = {'id': secrets.token_urlsafe(24), 'state': 'starting'}
            threading.Thread(target=self._wait, args=(proc, verify), daemon=True).start()
            return self.result.copy()

    def _read(self, proc):
        with proc.stderr:
            for raw in proc.stderr:
                link = verification_link(raw.decode('utf-8', 'replace'))
                if link:
                    with self.lock:
                        if self.process is proc and self.result['state'] == 'starting':
                            self.result.update(state='waiting', url=link)

    def _wait(self, proc, verify):
        reader = threading.Thread(target=self._read, args=(proc,), daemon=True)
        reader.start()
        try:
            try:
                proc.wait(timeout=35)
            except subprocess.TimeoutExpired:
                with self.lock:
                    if self.process is not proc:
                        return
                    if self.result['state'] == 'starting':
                        self._stop('failed')
                        return
                proc.wait(timeout=max(0, self.deadline-time.monotonic()))
            reader.join(2)
            with self.lock:
                if self.process is not proc:
                    return
                issued = bool(self.result.pop('url', ''))
                self.result.update(state='starting')
            ok = issued and proc.returncode == 0 and verify()
            state = 'done' if ok else 'failed'
        except subprocess.TimeoutExpired:
            state = 'expired'
        except Exception:
            state = 'failed'
        with self.lock:
            if self.process is proc:
                self._stop(state)

    def _stop(self, state):
        proc = self.process
        self.process = None
        self.result = {'id': self.result.get('id'), 'state': state}
        if proc and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=3)

    def status(self, session, challenge, cancel=False):
        with self.lock:
            if not challenge or session != self.session or challenge != self.result.get('id'):
                raise DingTalkError('本次授权已失效，请重新扫码。', 409)
            if cancel and self.process:
                self._stop('cancelled')
            return self.result.copy()

    def close(self):
        with self.lock:
            self._stop('cancelled')
