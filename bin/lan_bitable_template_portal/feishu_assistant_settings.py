"""Admin channel switch; Feishu credentials are owned by Qt settings."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import re
import secrets
from pathlib import Path
from urllib.parse import urlsplit

from fastapi import Request
from fastapi.responses import JSONResponse

from openclaw_service.assistant.lighthouse_ai import AssistantError, protect_key, unprotect_key
from openclaw_service.protocol import atomic_json


def qt_credentials():
    from upload_event_module.config import config as qt_config
    try:
        app, secret = qt_config.refresh_credentials()
        validate_app_id(app)
        if not isinstance(secret, str) or not secret.strip():
            raise ValueError()
        return app, secret
    except Exception:
        raise AssistantError('Qt 飞书鉴权暂时无法读取，未使用旧应用。', 503) from None


def _matches_credentials(config, pair):
    try:
        return config.get('app_id') == pair[0] and hmac.compare_digest(
            unprotect_key(config.get('secret_cipher') or '').encode(), pair[1].encode())
    except Exception:
        return False


def channel_credentials(config, path=None, revision=None):
    # Transport checks must never repair a mirror or take a SQLite writer lock.
    if path is not None:
        try:
            mirror, current = _read_mirror(path)
        except (OSError, ValueError, AssistantError):
            raise AssistantError('飞书消息配置暂时无法读取。', 503, category='feishu_config_changed') from None
        if current != revision or any(mirror.get(key) != config.get(key)
                                      for key in ('enabled', 'app_id', 'secret_cipher', 'bridge_cipher')):
            raise AssistantError('飞书鉴权配置已变化，等待通道切换。', 503, category='feishu_config_changed')
    pair = qt_credentials()
    if config.get('enabled') is not True or not _matches_credentials(config, pair):
        raise AssistantError('飞书鉴权配置已变化，等待 Qt 配置同步；未使用旧应用。', 503,
                             category='feishu_config_changed')
    return pair


def _read_mirror(path):
    raw = path.read_bytes() if path.exists() else b"{}"
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise AssistantError("飞书智能体配置文件格式不正确。", 503)
    return data, hashlib.sha256(raw).hexdigest()


def read_config(path):
    if path is None:
        raise AssistantError("当前运行环境无法保存飞书智能体配置。", 503)
    from upload_event_module.utils import DATA_DIR
    from upload_event_module.services.feishu_app_migration import qt_settings_transaction, read_credentials, sync_agent_config
    pair = qt_credentials()
    if Path(path).resolve() == (Path(DATA_DIR) / 'feishu_assistant.json').resolve():
        try:
            sync_agent_config(*pair)
        except Exception:
            raise AssistantError('Qt 飞书鉴权同步尚未完成，未使用旧应用。', 503) from None
        config, revision = _read_mirror(path)
        if not _matches_credentials(config, pair):
            raise AssistantError('飞书鉴权配置已变化，等待 Qt 配置同步；未使用旧应用。', 503)
        return config, revision

    # A separate portal root owns its channel switch and private bridge only.
    with qt_settings_transaction(DATA_DIR) as connection:
        current = read_credentials(connection)
        if pair != (current['feishu_app_id'], current['feishu_app_secret']):
            raise AssistantError('Qt 飞书鉴权正在切换，请重试。', 503)
        config, revision = _read_mirror(path)
        try:
            bridge_valid = bool(unprotect_key(config.get('bridge_cipher') or ''))
        except Exception:
            bridge_valid = False
        changed_app = config.get('app_id') != pair[0]
        same_credentials = _matches_credentials(config, pair)
        if not same_credentials or not bridge_valid or type(config.get('enabled')) is not bool:
            if changed_app and config.get('app_id'):
                config['isolated_inbox'] = True
            if changed_app or not bridge_valid:
                config['bridge_cipher'] = protect_key(secrets.token_urlsafe(32))
            if not same_credentials:
                config.update(app_id=pair[0], secret_cipher=protect_key(pair[1]))
            config['enabled'] = config.get('enabled') is True
            atomic_json(path, config)
            return _read_mirror(path)
        return config, revision


def validate_app_id(app_id):
    if not isinstance(app_id, str) or not re.fullmatch(r'cli_[A-Za-z0-9]{1,120}', app_id):
        raise AssistantError('飞书应用标识无效，请核对 Qt 设置中的飞书鉴权。')


def public_config(path, active):
    config, revision = read_config(path)
    return {"app_id": str(config.get("app_id") or ""), "enabled": config.get("enabled") is True,
            "has_secret": bool(config.get("secret_cipher")), "revision": revision,
            "restart_required": any(config.get(key) != active.get(key)
                for key in ("app_id", "enabled", "secret_cipher"))}


def save_config(path, payload, active):
    if not isinstance(payload, dict) or set(payload) - {"app_id", "app_secret", "enabled", "revision"}:
        raise AssistantError("配置内容无效。")
    from upload_event_module.utils import DATA_DIR
    from upload_event_module.services.feishu_app_migration import qt_settings_transaction, read_credentials
    if type(payload.get('enabled')) is not bool:
        raise AssistantError('启用状态必须为开关。')
    pair = qt_credentials()
    secret = payload.get('app_secret', '')
    if (payload.get('app_id') != pair[0] or not isinstance(secret, str)
            or secret and not hmac.compare_digest(secret.encode(), pair[1].encode())):
        raise AssistantError('飞书鉴权统一取自 Qt 设置，请重新读取。')
    with qt_settings_transaction(DATA_DIR) as connection:
        current = read_credentials(connection)
        config, revision = _read_mirror(path)
        if revision != payload.get('revision') or pair != (current['feishu_app_id'], current['feishu_app_secret']):
            raise AssistantError('配置已变化，请重新读取后保存。', 409)
        if not _matches_credentials(config, pair):
            raise AssistantError('Qt 飞书鉴权正在同步，请重新读取后保存。', 409)
        atomic_json(path, {**config, 'enabled': payload['enabled']})
    return public_config(path, active)


def install_feishu_assistant_settings(app, controller, runtime, channel):
    lock = asyncio.Lock()

    async def settings(request: Request):
        try:
            session = await asyncio.to_thread(controller._current_session, request)
            if not session:
                raise AssistantError("请先登录。", 401)
            if session.get("is_guest") or not runtime.auth_manager.is_admin(session):
                raise AssistantError("仅管理员可配置飞书智能体。", 403)
            async with lock:
                if request.method == "GET":
                    data = await asyncio.to_thread(public_config, channel.config_path, channel.config)
                else:
                    source = request.headers.get("origin") or request.headers.get("referer")
                    expected = urlsplit(controller._request_base_url(request))
                    actual = urlsplit(source) if source else None
                    if (not actual or (actual.scheme, actual.netloc) != (expected.scheme, expected.netloc)
                            or request.headers.get("sec-fetch-site", "").lower() == "cross-site"):
                        raise AssistantError("不允许跨来源提交。", 403)
                    body = bytearray()
                    async for chunk in request.stream():
                        body.extend(chunk)
                        if len(body) > 4096:
                            raise AssistantError("配置内容过大。", 413)
                    try:
                        payload = json.loads(body)
                    except (ValueError, UnicodeError, RecursionError):
                        raise AssistantError("配置格式无效。") from None
                    data = await asyncio.to_thread(save_config, channel.config_path, payload, channel.config)
            return JSONResponse({"ok": True, "data": data}, headers={"Cache-Control": "no-store"})
        except AssistantError as exc:
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=exc.status,
                                headers={"Cache-Control": "no-store"})
        except Exception:
            return JSONResponse({"ok": False, "error": "飞书智能体配置读取或保存失败，请检查配置文件及本机密钥保护。"},
                                status_code=503, headers={"Cache-Control": "no-store"})

    app.add_api_route("/api/assistant/feishu-settings", settings, methods=["GET", "POST"])
