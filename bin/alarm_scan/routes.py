"""Public QR endpoints with their own signature check, hosted on the portal's port."""
import asyncio
from contextlib import asynccontextmanager, closing
import hashlib
import hmac
import json
import logging
import math
import re
import secrets
import sqlite3
import time
from collections import deque
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from fastapi import Request
from fastapi.responses import HTMLResponse, JSONResponse

from . import configuration
from .receiver import Settings, create_app as create_receiver, qt_status

PUBLIC_PAGE = 'https://lishilong8848.github.io/NanTongJiFangDianChi/copy.html'
LEGACY_PAGE = 'https://lsldiyige-sys.github.io/ntsjhl/copy.html'
MAX_REQUEST_BYTES = 96 * 1024
ALARM_MATCH_TIMEOUT = 10


REASONS = {
    'ready': '扫码中转已就绪。',
    'module_not_installed': '灯塔未加载扫码中转模块。',
    'config_missing': '未找到灯塔的扫码中转配置。',
    'config_bootstrap_failed': '无法从更新包恢复扫码配置，请核对正式机公网部署凭据。',
    'config_disabled': '灯塔的扫码中转配置未启用。',
    'config_read_failed': '扫码中转配置无法读取或格式有误。',
    'config_decrypt_failed': '扫码中转配置无法用当前 Windows 账号解密。',
    'config_invalid_chat': '扫码中转配置中的飞书群标识无效。',
    'config_invalid_key': '扫码中转配置中的二维码签名密钥无效。',
    'receiver_db_unavailable': '扫码送达记录库无法初始化，请检查数据目录权限和文件状态。',
    'receiver_startup_failed': '飞书扫码接收端尚未就绪。',
    'qt_credentials_missing': '灯塔 Qt 的飞书 App ID 或 App Secret 未配置完整。',
    'qt_credentials_invalid': '灯塔 Qt 的飞书鉴权配置格式无效。',
    'qt_credentials_read_failed': '灯塔无法读取 Qt 的飞书鉴权设置。',
    'qt_migration_pending': '灯塔 Qt 的飞书应用鉴权尚未完成迁移。',
}


def _reason_code(state):
    if state.get('ready'):
        return qt_status(state['receiver'])
    return state.get('reason_code', 'module_not_installed')


def _read_receipts(path):
    try:
        path.stat()
        uri = path.resolve().as_uri() + '?mode=ro'
        with closing(sqlite3.connect(uri, uri=True, timeout=0.5)) as db:
            result = {'records_status': 'available', 'sent_total': 0, 'pending_total': 0,
                      'recent_sent': [], 'recent_pending': []}
            rows = db.execute('''
                SELECT 'sent', (SELECT COUNT(*) FROM delivered), sent_at
                FROM (SELECT sent_at FROM delivered ORDER BY sent_at DESC LIMIT 10)
                UNION ALL
                SELECT 'pending', (SELECT COUNT(*) FROM pending_delivery), created_at
                FROM (SELECT created_at FROM pending_delivery ORDER BY created_at DESC LIMIT 10)
                ORDER BY 3 DESC
            ''')
            for name, total, stamp in rows:
                result[f'{name}_total'] = total
                if isinstance(stamp, (int, float)) and math.isfinite(stamp):
                    result[f'recent_{name}'].append(stamp)
            return result
    except FileNotFoundError:
        return {'records_status': 'missing'}
    except (OSError, ValueError, sqlite3.Error):
        return {'records_status': 'unavailable'}


async def alarm_scan_status(app):
    """Return redacted scan readiness and receipt metadata for administrators."""
    state = getattr(app.state, 'alarm_scan', {})
    reason_code = _reason_code(state)
    ready = reason_code == 'ready'
    status = {
        'ready': ready, 'reason_code': reason_code, 'reason': REASONS[reason_code],
        'signing_key_configured': state.get('signing_key_configured'),
        'feishu_configured': ready if state.get('ready') else None,
        'feishu_send_enabled': state.get('feishu_send_enabled'),
        'records_status': 'unavailable', 'sent_total': None, 'pending_total': None,
        'recent_sent': [], 'recent_pending': [], 'dingtalk_managed': False,
    }
    if state.get('receipt_path') is not None:
        status.update(await asyncio.to_thread(_read_receipts, state['receipt_path']))
    return status


def _signed_alarm(payload, building, content):
    if 'version' not in payload and 'identity' not in payload:
        identity = None
        fields = [building, content]
    else:
        identity = payload.get('identity')
        if (type(payload.get('version')) is not int or payload['version'] != 2
                or not isinstance(identity, dict) or set(identity) != {'id', 'table', 'time', 'point'}
                or not all(isinstance(identity[k], str) and identity[k].strip() for k in ('id', 'table', 'point'))
                or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,63}', identity['table'])
                or len(identity['id']) > 128 or len(identity['point']) > 1024
                or '\0' in identity['id'] + identity['point']
                or type(identity['time']) not in (int, float) or not 0 < identity['time'] < 10**11):
            raise ValueError()
        fields = [2, building, content, identity]
    # The scan timestamp is per attempt. The original event time is part of the signed identity.
    signed = json.dumps(fields, ensure_ascii=False, separators=(',', ':'), sort_keys=True).encode('utf-8')
    return signed, identity


def install_alarm_scan_routes(app, config_path=None, transport=None, *, archive_event=None, alarm_match=None):
    use_release_bootstrap = config_path is None
    config_path = Path(config_path) if config_path is not None else configuration.data_dir() / 'config.json'
    receipt_path = config_path.parent / 'delivered.sqlite3'
    send_path = config_path.with_name('feishu-send.json')
    idle_state = {'ready': False, 'reason_code': 'receiver_startup_failed', 'receipt_path': receipt_path,
                  'feishu_send_path': send_path, 'config_path': config_path}
    state = idle_state.copy()
    attempts = deque()
    app.state.alarm_scan = state
    original_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def receiver_lifespan():
        state.clear()
        state.update(idle_state)
        state['feishu_send_enabled'] = configuration.read_feishu_send_enabled(send_path)
        try:
            try:
                config = configuration.read(config_path)
            except configuration.ConfigurationError as exc:
                if exc.code != 'config_missing' or not use_release_bootstrap:
                    raise
                from .bootstrap import restore_missing_config
                await asyncio.to_thread(restore_missing_config, config_path)
                config = configuration.read(config_path)
        except configuration.ConfigurationError as exc:
            state.update(reason_code=exc.code, signing_key_configured=exc.signing_key_configured)
            yield
            return
        except Exception:
            # Missing, disabled or undecryptable scan settings only disable this module.
            state['reason_code'] = 'config_read_failed'
            yield
            return
        state.update(signing_key_configured=True, signing_key=config['SCAN_RELAY_SIGNING_KEY'])
        settings = Settings(
            chat_id=config['FEISHU_CHAT_ID'], token=secrets.token_urlsafe(32),
            db_path=str(receipt_path), dedup_mode='scan',
            send_allowed=lambda: state.get('feishu_send_enabled') is True,
        )
        receiver = create_receiver(settings=settings, transport=transport)
        async with receiver.router.lifespan_context(receiver):
            if not receiver.state.receiver.get('ready'):
                state['reason_code'] = qt_status(receiver)
                yield
                return
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=receiver),
                                         base_url='http://internal.receiver', trust_env=False) as client:
                state.update(ready=True, receiver=receiver,
                             token=settings.token, client=client, semaphore=asyncio.Semaphore(8))
                try:
                    yield
                finally:
                    state.clear()
                    state.update(idle_state)

    @asynccontextmanager
    async def lifespan(application):
        async with original_lifespan(application), receiver_lifespan():
            yield

    app.router.lifespan_context = lifespan

    def reply(data, status=200):
        return JSONResponse(data, status_code=status,
                            headers={'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer'})

    @app.get('/alarm-scan/scan')
    async def scan_page(request: Request):
        if request.query_params.get('target', PUBLIC_PAGE) not in {PUBLIC_PAGE, LEGACY_PAGE}:
            return reply({'error': '钉钉网页地址不受支持'}, 400)
        return HTMLResponse(Path(__file__).with_name('scan.html').read_text(encoding='utf-8'),
                            headers={'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer'})

    @app.get('/api/alarm-scan/health')
    async def health():
        ready = _reason_code(state) == 'ready'
        return reply({'ok': ready, 'service': 'alarm_scan',
                      'feishu_configured': ready, 'dingtalk_managed': False},
                     200 if ready else 503)

    @app.post('/api/alarm-scan/events')
    async def receive(request: Request):
        if 'signing_key' not in state:
            return reply({'error': '告警扫码模块尚未配置'}, 503)
        now = time.monotonic()
        while attempts and now - attempts[0] >= 60:
            attempts.popleft()
        if len(attempts) >= 60:
            return reply({'error': '扫码请求较多，请一分钟后重试'}, 429)
        attempts.append(now)
        source = urlsplit(request.headers.get('origin') or request.headers.get('referer') or '')
        if (source.scheme, source.netloc) != (request.url.scheme, request.url.netloc) or request.headers.get('sec-fetch-site') == 'cross-site':
            return reply({'error': '不允许跨来源提交'}, 403)
        raw = bytearray()
        async for part in request.stream():
            raw.extend(part)
            if len(raw) > MAX_REQUEST_BYTES:
                return reply({'error': '告警内容过长'}, 413)
        try:
            payload = json.loads(raw)
            if not isinstance(payload, dict):
                raise ValueError()
            building, content = payload.get('louhao', ''), payload.get('content')
            stamp, signature = payload.get('ts'), payload.get('signature')
            if not isinstance(building, str) or len(building) > 64:
                raise ValueError()
            if not isinstance(content, str) or not content.strip() or len(content) > 12000:
                raise ValueError()
            if type(stamp) is not int or stamp <= 0:
                raise ValueError()
            if not isinstance(signature, str) or len(signature) != 64:
                return reply({'error': '二维码签名无效，请重新生成'}, 403)
            signed, identity = _signed_alarm(payload, building, content)
            expected = hmac.new(state['signing_key'].encode('utf-8'), signed, hashlib.sha256).hexdigest()
            if not hmac.compare_digest(expected.encode('ascii'), signature.encode('utf-8')):
                return reply({'error': '二维码签名无效，请重新生成'}, 403)
        except (ValueError, TypeError, UnicodeError, RecursionError):
            return reply({'error': '告警数据格式错误'}, 400)

        archive_status = None
        if alarm_match is None and identity is not None:
            return reply({'error': '灯塔尚未启用原告警核对，请联系管理员。'}, 503)
        if alarm_match is not None:
            try:
                match = await asyncio.wait_for(
                    asyncio.to_thread(alarm_match, building, content, identity), timeout=ALARM_MATCH_TIMEOUT)
                if match is not None:
                    if not isinstance(match, dict):
                        raise ValueError()
                    if match.get('status') in ('existing', 'review'):
                        message = match.get('message')
                        if not isinstance(message, str) or not message.strip():
                            raise ValueError()
                        body = {'status': match['status'], 'message': message}
                        event_id = match.get('event_id')
                        if (match['status'] == 'existing' and isinstance(event_id, str)
                                and re.fullmatch(r'web_[a-zA-Z0-9_-]+', event_id)):
                            body['event_id'] = event_id
                        return reply(body)
                    # The matcher can check and register under a single lock.
                    archive_status = match.get('archive_status')
                    if (match.get('status') != 'registered' or not isinstance(archive_status, str)
                            or not archive_status.strip()):
                        raise ValueError()
            except Exception as exc:
                logging.getLogger(__name__).warning('扫码告警核对未确认: %s', type(exc).__name__)
                return reply({'error': '灯塔告警核对未确认，请稍后重试。'}, 503)

        if archive_status is None and archive_event is not None:
            try:
                archive_status=await asyncio.to_thread(archive_event,building,content)
            except ValueError:
                return reply({'error': '扫码只登记楼栋明确的新增事件通告。'}, 400)
            except Exception as exc:
                logging.getLogger(__name__).warning('扫码事件登记待重试: %s',type(exc).__name__)
                return reply({'error': '灯塔事件暂未登记，请重试中转。'}, 503)

        def accepted(feishu):
            body={'status':'accepted','feishu':feishu,'dingtalk_managed':False}
            if archive_status is not None:body['archive']={'status':archive_status}
            return reply(body)

        def delivery_problem(status,message,code):
            if archive_status is not None:return accepted({'status':status,'reason':message})
            return reply({'status':status,'error':message,'dingtalk_managed':False},code)

        if state.get('feishu_send_enabled') is not True:
            return accepted({'status':'disabled'})
        if not state['ready']:
            if archive_status is not None:return delivery_problem('failed','飞书扫码中转尚未就绪。',503)
            return reply({'error': '告警扫码模块尚未配置'}, 503)
        if state['semaphore'].locked():
            if archive_status is not None:return delivery_problem('failed','飞书扫码投递暂忙，可稍后重试。',429)
            return reply({'error': '正在处理其他扫码，请稍后重试'}, 429)
        async with state['semaphore']:
            try:
                response = await state['client'].post('/api/alarms',
                    json={'louhao': building, 'content': content, 'ts': stamp},
                    headers={'Authorization': 'Bearer ' + state['token']})
                result = response.json()
                if response.status_code == 200 and result.get('status') in {'sent', 'duplicate', 'disabled'}:
                    return accepted(result)
                if result.get('code') == 'delivery_uncertain':
                    return delivery_problem('uncertain','上次发送结果待核对，未重复发送。',409)
                if result.get('code') == 'not_configured':
                    return delivery_problem('failed','Qt 主飞书应用凭据不可用或已变更，请重试。',503)
            except (httpx.HTTPError, ValueError):
                pass
        return delivery_problem('failed','飞书发送未确认，请核对原消息后重试。',503)


def install_alarm_scan_admin_routes(app, require_admin):
    from public_access.config import Settings as PublicAccessSettings

    def reply(data, status=200):
        return JSONResponse(data, status_code=status, headers={'Cache-Control': 'no-store'})

    def same_origin(request):
        try:
            source = urlsplit(request.headers.get('origin') or request.headers.get('referer') or '')
        except ValueError:
            return False
        return ((source.scheme, source.netloc.lower()) == (request.url.scheme, request.url.netloc.lower())
                and request.headers.get('sec-fetch-site') != 'cross-site')

    @app.get('/api/admin/alarm-scan/status')
    async def admin_alarm_scan_status(request: Request):
        denied, _ = require_admin(request)
        if denied is not None:
            return denied

        report = await alarm_scan_status(app)
        report['signing_key_editable'] = 'signing_key' in getattr(app.state, 'alarm_scan', {})
        try:
            settings = await asyncio.to_thread(PublicAccessSettings.read)
            origin = settings.origin if settings.enabled else ''
        except (OSError, ValueError):
            origin = ''
        report['public_scan_url'] = f'{origin}/alarm-scan/scan' if origin else None
        return reply(report)

    @app.put('/api/admin/alarm-scan/status')
    async def set_feishu_send_enabled(request: Request):
        denied, _ = require_admin(request)
        if denied is not None:
            return denied

        if not same_origin(request):
            return reply({'error': '不允许跨来源修改发送开关。'}, 403)

        try:
            body = await request.json()
        except ValueError:
            body = None
        if (not isinstance(body, dict) or set(body) != {'feishu_send_enabled'}
                or type(body['feishu_send_enabled']) is not bool):
            return reply({'error': '发送开关必须为布尔值。'}, 400)

        state = getattr(app.state, 'alarm_scan', {})
        path = state.get('feishu_send_path')
        if path is None:
            return reply({'error': '扫码中转模块尚未加载。'}, 503)
        enabled = body['feishu_send_enabled']
        try:
            # Keep the atomic replace and the in-memory update in the same event-loop turn.
            configuration.write_feishu_send_enabled(path, enabled)
        except OSError:
            return reply({'error': '无法保存飞书发送开关。'}, 503)
        state['feishu_send_enabled'] = enabled
        return reply({'feishu_send_enabled': enabled})

    @app.put('/api/admin/alarm-scan/status/signing-key')
    async def set_signing_key(request: Request):
        denied, _ = require_admin(request)
        if denied is not None:
            return denied
        if not same_origin(request):
            return reply({'error': '不允许跨来源更换签名密钥。'}, 403)
        if request.url.scheme != 'https' and request.url.hostname not in {'127.0.0.1', 'localhost', '::1'}:
            return reply({'error': '请通过 HTTPS 或在灯塔主机上更换签名密钥。'}, 403)

        raw = bytearray()
        async for part in request.stream():
            if len(raw) + len(part) > 4096:
                return reply({'error': '签名密钥请求过长。'}, 413)
            raw.extend(part)
        try:
            body = json.loads(raw)
        except (ValueError, RecursionError):
            body = None
        if not isinstance(body, dict) or set(body) != {'signing_key', 'confirm'} or body['confirm'] is not True:
            return reply({'error': '请确认更换二维码签名密钥。'}, 400)

        state = getattr(app.state, 'alarm_scan', {})
        if 'signing_key' not in state:
            return reply({'error': '请先恢复扫码中转配置，再更换签名密钥。'}, 409)
        try:
            configuration.replace_signing_key(state['config_path'], body['signing_key'])
        except configuration.ConfigurationError as exc:
            status = 400 if exc.code == 'config_invalid_key' else 409
            return reply({'error': str(exc)}, status)
        except (OSError, RuntimeError, ValueError):
            return reply({'error': '无法保存二维码签名密钥。'}, 503)
        state['signing_key'] = body['signing_key']
        return reply({'signing_key_configured': True})
