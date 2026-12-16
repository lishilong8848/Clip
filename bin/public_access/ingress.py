"""Public-only policy and streaming proxy. LAN requests never enter this policy."""
import asyncio
import hmac
import time
from urllib.parse import urlsplit

from starlette.requests import Request
from starlette.responses import JSONResponse
from lan_bitable_template_portal.module_access import PREFIXES
from lan_bitable_template_portal.inspection_visit import VISIT_ROUTES
from lan_bitable_template_portal.page_errors import page_error

MARKER = b'x-clipflow-public-ingress'
HOP = {b'connection', b'keep-alive', b'proxy-authenticate', b'proxy-authorization',
       b'te', b'trailer', b'transfer-encoding', b'upgrade'}
DENIED = ('/api/qt/', '/api/backend/', '/api/assistant/feishu-event', '/api/alarm-auto/ingest','/api/alarm-auto/peer',
          '/api/notice-cards/', '/docs', '/redoc', '/openapi.json')
API_ROOTS = frozenset(('auth assistant admin bootstrap scope-overview records workbench '
    'workbench-actions workbench-events maintenance-actions maintenance-refresh change-refresh repair-refresh '
    'refresh source-refresh-status history-summary engineer signatures events repair-management '
    'capacity cabinet-power critical-guard drills daily-tasks daily-inspection learning plan-convergence '
    'link-directory pre-shift-checks pre-shift notice-panel notice-alert-tags notice-memory '
    'notice-attachments notice-image-drafts notice-images notice-undo notice-target-candidates '
    'notice-identity notice-timeline ongoing-items polling-sops polling-work-orders change-confirmations '
    'change-target-candidates jobs qt-active-items handover-links handover-links-auth '
    'handover-password-reset generate send-generated message-delivery workspace-layouts').split())
# Business modules share LAN authorization; internal and anonymous guards stay separate.
API_ROOTS |= frozenset(prefix.split('/')[2] for prefix, _ in PREFIXES
                       if prefix.startswith('/api/') and not prefix.endswith('-'))
API_ROOTS |= {'alarm-scan'}
WORKBENCH_READS = {('GET', '/api/personal-calendar'), ('GET', '/api/personal-calendar/weather'),
                   ('GET', '/api/personal-todos/panorama')}
USAGE_VISIT = ('POST', '/api/usage/events')
USAGE_SUMMARY = ('GET', '/api/usage/summary')
TODO_PUBLIC_KEY = ('GET', '/api/personal-todos/peer-key')
EXACT_API_ROUTES = WORKBENCH_READS | {USAGE_VISIT, USAGE_SUMMARY, TODO_PUBLIC_KEY}
RESOURCE_SLOTS = 24
RESOURCE_WAITERS = 64
ENTRY_SLOTS = 6
READ_QUEUE_TIMEOUT = 1.0
PROBE_SLOTS = 4
PROBE_TIMEOUT = 4
# Only these two endpoints bypass portal login. Event submission validates the QR signature.
ALARM_SCAN_PUBLIC = {('GET', '/api/alarm-scan/health'), ('POST', '/api/alarm-scan/events')}
ANONYMOUS = {
    TODO_PUBLIC_KEY,  # Ephemeral public key only. Personal tasks still require a session.
    USAGE_VISIT,  # The collector itself restricts signed-out visits to named public pages.
    ('GET', '/api/auth/status'), ('GET', '/api/auth/login'), ('GET', '/api/auth/feishu/callback'),
    ('GET', '/api/auth/password/people'), ('POST', '/api/auth/password/login'),
    ('POST', '/api/auth/password/reset'), ('GET', '/api/auth/logout'), ('POST', '/api/auth/logout'),
    ('POST', '/api/auth/guest'),
    ('POST', '/api/auth/impersonation/stop'),
    ('GET', '/api/assistant/health'),
}
# These original endpoints verify their own scoped, expiring link tokens.
SIGNED = {
    ('GET', '/api/signatures/management/request'), ('POST', '/api/signatures/management/submit'),
    ('GET', '/api/signatures/people'),
    ('GET', '/api/signatures/usage-confirm'), ('POST', '/api/signatures/usage-confirm'),
    ('GET', '/api/signatures/temporary/session'), ('POST', '/api/signatures/temporary/save'),
    ('POST', '/api/signatures/save'), ('GET', '/api/polling-work-orders/session'),
    ('POST', '/api/polling-work-orders/photo'), ('POST', '/api/polling-work-orders/confirm'),
    ('POST', '/api/polling-work-orders/rollback'), ('POST', '/api/polling-work-orders/activate'),
    ('POST', '/api/polling-work-orders/release'),
}


async def reject(scope, receive, send, status, message):
    path = scope['path']
    headers = dict(scope['headers'])
    document = (scope['method'] in {'GET', 'HEAD'} and not path.startswith(('/api/', '/assets/'))
                and (b'text/html' in headers.get(b'accept', b'') or headers.get(b'sec-fetch-dest') == b'document'
                     or '.' not in path.rsplit('/', 1)[-1]))
    if document:
        response = page_error(status, message)
    else:
        response = JSONResponse(
            {'ok': False, 'error': message, **({'auth_required': True} if status == 401 else {})},
            status_code=status, media_type='application/json; charset=utf-8', headers={'Cache-Control': 'no-store'},
        )
    if status == 503:
        response.headers['Retry-After'] = '2'
    await response(scope, receive, send)


def clean_headers(headers):
    # The impersonation hint is not authentication; the backend matches it to both session cookies.
    nominated = {part.strip().lower() for key, value in headers if key.lower() == b'connection'
                 for part in value.split(b',')}
    return [(key.lower(), value) for key, value in headers if key.lower() not in HOP | nominated
            and (key.lower() == b'x-clipflow-impersonation' or not key.lower().startswith((b'x-forwarded-', b'x-clipflow-')))
            and key.lower() not in {b'forwarded', b'x-real-ip'}]


class PublicGuard:
    def __init__(self, app, token, settings, session_reader):
        self.app, self.token, self.settings, self.session_reader = app, token.encode(), settings, session_reader
        self.routes = [(route.path_regex, getattr(route, 'methods', set())) for route in app.routes
                       if hasattr(route, 'path_regex')]
        self.auth_times = []

    async def __call__(self, scope, receive, send):
        if scope['type'] != 'http':
            return await self.app(scope, receive, send)
        markers = [value for key, value in scope['headers'] if key.lower() == MARKER]
        if not markers:
            return await self.app(scope, receive, send)
        if len(markers) != 1 or not hmac.compare_digest(markers[0], self.token) \
                or (scope.get('client') or ('',))[0] not in {'127.0.0.1', '::1'}:
            return await reject(scope, receive, send, 403, '公网入口凭证无效。')
        path, method = scope['path'], scope['method']
        if '%' in path or '\\' in path or '//' in path or any(p in {'.', '..'} for p in path.split('/')) \
                or any(ord(ch) < 32 for ch in path) or path.startswith(DENIED):
            return await reject(scope, receive, send, 403, '该接口不对公网开放。')
        headers = dict(scope['headers'])
        if headers.get(b'host', b'').decode('latin1').lower() != urlsplit(self.settings.origin).netloc:
            return await reject(scope, receive, send, 400, '公网访问地址无效。')
        if path == '/api/health':
            # A public probe must never disclose internal queues, config or local URLs.
            return await JSONResponse({'ok': True, 'service': 'clipflow_backend'},
                                      headers={'Cache-Control': 'no-store'})(scope, receive, send)
        if not any(regex.fullmatch(path) and method in methods for regex, methods in self.routes):
            return await reject(scope, receive, send, 404, '公网入口不存在。')
        if (path.startswith('/api/') and path.split('/')[2] not in API_ROOTS
                and (method, path) not in EXACT_API_ROUTES):
            return await reject(scope, receive, send, 403, '此模块尚未开放公网访问。')
        if method not in {'GET', 'HEAD', 'OPTIONS'}:
            source = headers.get(b'origin') or headers.get(b'referer') or b''
            try:
                parsed = urlsplit(source.decode('latin1'))
                origin = f'{parsed.scheme}://{parsed.netloc}'.lower()
            except ValueError:
                origin = ''
            if origin != self.settings.origin or headers.get(b'sec-fetch-site') == b'cross-site':
                return await reject(scope, receive, send, 403, '不允许跨来源提交。')
        if path.startswith('/api/auth/') and method == 'POST':
            now = time.monotonic()
            self.auth_times = [value for value in self.auth_times if now - value < 60]
            if len(self.auth_times) >= 30:
                return await reject(scope, receive, send, 429, '公网登录请求较多，请稍后重试。')
            self.auth_times.append(now)
        scope = {**scope, 'client': ('192.0.2.1', 0), 'scheme': 'https',
                 'state': {**scope.get('state', {}), 'clipflow_public_ingress': True},
                 'headers': clean_headers(scope['headers']) + [(b'x-forwarded-proto', b'https')]}
        needs_session = path.startswith('/api/') and (method, path) not in ANONYMOUS | ALARM_SCAN_PUBLIC
        session = await asyncio.to_thread(self.session_reader, Request(scope)) if needs_session else None
        if isinstance(session, dict) and session.get('role') == 'guest' and path.startswith('/api/') \
                and (method, path) not in ANONYMOUS | ALARM_SCAN_PUBLIC:
            from lan_bitable_template_portal.cabinet_guest import cabinet_guest_api_allowed
            if not cabinet_guest_api_allowed(method, path):
                return await reject(scope, receive, send, 403, '访客仅可查看机柜数据和导出单楼文件。')
        signed_photo = method == 'GET' and path.startswith('/api/polling-work-orders/photos/')
        if path.startswith('/api/') and (method, path) not in ANONYMOUS | SIGNED | ALARM_SCAN_PUBLIC | VISIT_ROUTES and not signed_photo and not session:
            return await reject(scope, receive, send, 401, '请先登录灯塔。')

        async def secure_send(message):
            if message['type'] == 'http.response.start':
                safe = []
                for key, value in message.get('headers', []):
                    if key.lower() == b'set-cookie' and b'; secure' not in value.lower():
                        value += b'; Secure'
                    if key.lower() == b'content-type' and value.strip().lower() == b'application/json':
                        value = b'application/json; charset=utf-8'
                    safe.append((key, value))
                message = {**message, 'headers': safe + [(b'x-content-type-options', b'nosniff')]}
            await send(message)
        await self.app(scope, receive, secure_send)


class StreamingIngress:
    def __init__(self, upstream, token, settings, client=None):
        self.upstream, self.token, self.settings = upstream, token, settings
        self.client, self.active, self.uploads = client, 0, 0
        self.entries = asyncio.Semaphore(ENTRY_SLOTS)
        self.resources = asyncio.Semaphore(RESOURCE_SLOTS)
        self.business = asyncio.Semaphore(settings.max_requests)
        self.read_waiters = 0
        self.max_read_waiters = 2 * settings.max_requests
        self.entry_waiters = self.resource_waiters = self.probes = 0
        self.upstream_limit = settings.max_requests + RESOURCE_SLOTS + ENTRY_SLOTS + PROBE_SLOTS
        self.connection_limit = self.upstream_limit + RESOURCE_WAITERS + ENTRY_SLOTS * 2 + self.max_read_waiters + 8

    async def __call__(self, scope, receive, send):
        import httpx
        if scope['type'] == 'websocket':
            return await send({'type': 'websocket.close', 'code': 1008})
        if scope['type'] != 'http':
            return
        headers = list(scope['headers'])
        host = [value for key, value in headers if key.lower() == b'host']
        if len(host) != 1 or host[0].decode('latin1').lower() != urlsplit(self.settings.origin).netloc:
            return await reject(scope, receive, send, 400, '请使用配置的 HTTPS 公网域名访问。')
        try:
            length = int(dict(headers).get(b'content-length', b'0'))
            if length < 0 or length > 300 * 1024 ** 2:
                raise ValueError()
        except ValueError:
            return await reject(scope, receive, send, 413, '上传内容超过公网入口限制。')
        values = dict(headers)
        upload = length > 1024 ** 2 or b'multipart/' in values.get(b'content-type', b'')
        path = scope['path']
        reading = (scope['method'] in {'GET', 'HEAD'} and not length and not upload
                   and b'transfer-encoding' not in values)
        probe = reading and path == '/api/health'
        entry = reading and (path in {'/api/auth/status', '/assets/workspace-v2/index.html', '/assets/workspace-v2/entry.json'}
                             or not path.startswith(('/api/', '/assets/')) and b'text/html' in values.get(b'accept', b''))
        resource = reading and path.startswith('/assets/') and not entry
        busy_message = '公网访问繁忙，请稍后继续原任务。'
        if probe:
            if self.probes >= PROBE_SLOTS:
                return await reject(scope, receive, send, 503, busy_message)
            self.probes += 1
        elif entry:
            # Login and the page shell must still respond while eager module chunks occupy the asset lane.
            if self.entry_waiters >= ENTRY_SLOTS * 2:
                return await reject(scope, receive, send, 503, busy_message)
            self.entry_waiters += 1
            try:
                await asyncio.wait_for(self.entries.acquire(), timeout=4)
            except TimeoutError:
                return await reject(scope, receive, send, 503, busy_message)
            finally:
                self.entry_waiters -= 1
        elif resource:
            # A burst of page assets shares a bounded wait, separate from business calls.
            if self.resource_waiters >= RESOURCE_WAITERS:
                return await reject(scope, receive, send, 503, busy_message)
            self.resource_waiters += 1
            try:
                await asyncio.wait_for(self.resources.acquire(), timeout=4)
            except TimeoutError:
                return await reject(scope, receive, send, 503, busy_message)
            finally:
                self.resource_waiters -= 1
        else:
            if self.business.locked():
                if not reading or self.read_waiters >= self.max_read_waiters:
                    return await reject(scope, receive, send, 503, busy_message)
                self.read_waiters += 1
                try:
                    async with asyncio.timeout(READ_QUEUE_TIMEOUT):
                        await self.business.acquire()
                except TimeoutError:
                    return await reject(scope, receive, send, 503, busy_message)
                finally:
                    self.read_waiters -= 1
            else:
                if upload and self.uploads >= 2:
                    return await reject(scope, receive, send, 503, busy_message)
                await self.business.acquire()
            self.active += 1
            self.uploads += int(upload)
        response, started = None, False

        async def body():
            size = 0
            async for chunk in Request(scope, receive).stream():
                size += len(chunk)
                if size > 300 * 1024 ** 2:
                    raise ValueError('Public upload limit exceeded.')
                yield chunk
        try:
            if self.client is None:
                self.client = httpx.AsyncClient(trust_env=False, follow_redirects=False,
                    timeout=httpx.Timeout(300, connect=5, pool=5),
                    limits=httpx.Limits(max_connections=self.upstream_limit, max_keepalive_connections=16))
            raw_path = scope.get('raw_path') or scope['path'].encode('utf-8')
            raw_path += b'?' + scope['query_string'] if scope.get('query_string') else b''
            url = httpx.URL(self.upstream).copy_with(raw_path=raw_path)
            forwarded = clean_headers(headers) + [(MARKER, self.token.encode())]
            # Do not use build_request: a shared client's cookie jar must never mix users.
            asset = reading and path.startswith('/assets/')
            request = httpx.Request(scope['method'], url, headers=forwarded, content=None if reading else body())
            if probe:
                # Keep a stalled backend from holding every probe slot through the upload timeout.
                async with asyncio.timeout(PROBE_TIMEOUT):
                    response = await self.client.send(request, stream=True)
                    probe_body = b''.join([chunk async for chunk in response.aiter_raw()])
            else:
                try:
                    response = await self.client.send(request, stream=True)
                except (httpx.ReadError, httpx.RemoteProtocolError):
                    # A reused upstream connection may close before the first header.
                    # Only static files can be re-read without replaying an action.
                    if not asset:
                        raise
                    response = await self.client.send(httpx.Request(scope['method'], url, headers=forwarded), stream=True)
            await send({'type': 'http.response.start', 'status': response.status_code,
                        'headers': clean_headers(response.headers.raw)})
            started = True
            if probe:
                await send({'type': 'http.response.body', 'body': probe_body, 'more_body': False})
            else:
                async for chunk in response.aiter_raw():
                    await send({'type': 'http.response.body', 'body': chunk, 'more_body': True})
                await send({'type': 'http.response.body', 'body': b'', 'more_body': False})
        except (httpx.HTTPError, ValueError, OSError, TimeoutError):
            if not started:
                if probe:
                    message = '公网探测未及时返回。'
                elif reading:
                    message = '公网连接中断，请重新读取当前页面。'
                else:
                    message = '公网连接中断；提交结果可能尚未确认，请查询原任务，勿重复新增。'
                await reject(scope, receive, send, 502, message)
            else:
                raise
        finally:
            try:
                if response:
                    await response.aclose()
            finally:
                if probe:
                    self.probes -= 1
                elif entry:
                    self.entries.release()
                elif resource:
                    self.resources.release()
                else:
                    self.active -= 1
                    self.uploads -= int(upload)
                    self.business.release()

    async def close(self):
        if self.client:
            await self.client.aclose()
