"""Deliver signed portal scans through the current Qt Feishu app (single worker)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import secrets
import sqlite3
import time
from collections.abc import Callable
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from . import configuration


MAX_BODY_BYTES = 20 * 1024
TOKEN_URL = "https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal"
MESSAGE_URL = "https://open.feishu.cn/open-apis/im/v1/messages?receive_id_type=chat_id"
TOKEN_REFRESH_MARGIN = 60.0


@dataclass(repr=False)
class Settings:
    chat_id: str
    token: str
    db_path: str
    dedup_mode: str = "scan"
    timeout_seconds: float = 8.0
    send_allowed: Callable[[], bool] = lambda: True


@dataclass(repr=False, eq=False)
class CredentialSlot:
    credentials: tuple[str, str]
    token: str = ""
    expires: float = 0.0


def _current_slot(state):
    try:
        app_id, secret = configuration.qt_credentials()
    except Exception as exc:
        code = getattr(exc, "code", None)
        if code == "migration_pending":
            state["qt_reason_code"] = "qt_migration_pending"
        elif code in ("settings_credentials_invalid", "qt_app_invalid", "qt_secret_invalid"):
            state["qt_reason_code"] = "qt_credentials_invalid"
        else:
            state["qt_reason_code"] = "qt_credentials_read_failed"
        state["slot"] = None
        return None
    if not all(isinstance(part, str) and part.strip() for part in (app_id, secret)):
        state["qt_reason_code"] = "qt_credentials_missing"
        state["slot"] = None
        return None
    state["qt_reason_code"] = "ready"
    credentials = (app_id, secret)
    slot = state.get("slot")
    if slot is None or slot.credentials != credentials:
        slot = state["slot"] = CredentialSlot(credentials)
    return slot


def qt_status(app):
    state = getattr(app.state, "receiver", {})
    if not state.get("ready", False):
        return state.get("reason_code", "receiver_startup_failed")
    return "ready" if _current_slot(state) is not None else state["qt_reason_code"]


def qt_ready(app):
    return qt_status(app) == "ready"


def _error(status: int, code: str) -> JSONResponse:
    return JSONResponse({"status": "error", "code": code}, status_code=status)


def _sending_disabled():
    return JSONResponse({"status": "disabled"})


def _app_payload(chat_id: str, content: str, uuid: str) -> bytes:
    body = {
        "receive_id": chat_id,
        "msg_type": "text",
        "content": json.dumps({"text": content}, ensure_ascii=False, separators=(",", ":")),
        "uuid": uuid,
    }
    return json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _json_object(response: httpx.Response) -> dict | None:
    try:
        body = response.json()
    except ValueError:
        return None
    return body if isinstance(body, dict) else None


def _exact_code(body: dict | None) -> int | None:
    if body is None:
        return None
    code = body.get("code")
    return code if type(code) is int else None


def _upstream_rejected(response: httpx.Response) -> JSONResponse:
    """Expose only a nonzero integer diagnostic code, never upstream text."""
    body = _json_object(response)
    code = _exact_code(body)
    if code is None or code == 0:
        return _error(502, "upstream_rejected")
    return JSONResponse(
        {"status": "error", "code": "upstream_rejected", "upstream_code": code},
        status_code=502,
    )


async def _tenant_token(state: dict, slot: CredentialSlot):
    if slot.token and time.monotonic() < slot.expires:
        return slot.token, None
    app_id, secret = slot.credentials
    body = json.dumps({"app_id": app_id, "app_secret": secret},
                      ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    try:
        response = await state["client"].post(
            TOKEN_URL, content=body,
            headers={"Content-Type": "application/json; charset=utf-8"},
        )
    except httpx.TimeoutException:
        return None, _error(504, "upstream_timeout")
    except httpx.HTTPError:
        return None, _error(502, "upstream_error")
    data = _json_object(response)
    status = response.status_code
    if status < 200 or status >= 300:
        return None, _upstream_rejected(response)
    if _exact_code(data) != 0:
        return None, _upstream_rejected(response)
    token = data.get("tenant_access_token")
    expire_in = data.get("expire")
    if not isinstance(token, str) or not token.strip():
        return None, _error(502, "upstream_rejected")
    if type(expire_in) not in (int, float) or not math.isfinite(expire_in) or expire_in <= 0:
        return None, _error(502, "upstream_rejected")
    ttl = max(0.0, float(expire_in) - TOKEN_REFRESH_MARGIN)
    slot.token, slot.expires = token, time.monotonic() + ttl
    return token, None


def _app_message_ok(response: httpx.Response) -> str | None:
    """Return message_id only for HTTP 2xx + exact code 0 + nonempty message_id."""
    if not 200 <= response.status_code < 300:
        return None
    data = _json_object(response)
    if _exact_code(data) != 0:
        return None
    payload = data.get("data")
    message_id = payload.get("message_id") if isinstance(payload, dict) else None
    if not isinstance(message_id, str) or not message_id.strip():
        return None
    return message_id


async def _deliver(state, key, body, slot):
    db = state["db"]
    send_allowed = state["settings"].send_allowed
    token, failure = await _tenant_token(state, slot)
    if not send_allowed():
        return None, _sending_disabled()
    if failure is not None:
        return None, failure
    with db:
        claimed = db.execute("INSERT OR IGNORE INTO pending_delivery VALUES (?, ?)", (key, time.time()))
    if not claimed.rowcount:
        return None, _error(409, "delivery_uncertain")

    for attempt in range(2):
        # Token acquisition and the previous 401 can yield while Qt changes identity.
        if not send_allowed():
            failure = _sending_disabled()
            break
        if _current_slot(state) is not slot:
            failure = _error(503, "not_configured")
            break
        try:
            response = await state["client"].post(MESSAGE_URL, content=body, headers={
                "Authorization": f"Bearer {token}", "Content-Type": "application/json; charset=utf-8",
            })
        except httpx.TimeoutException:
            return None, _error(504, "upstream_timeout")
        except httpx.HTTPError:
            return None, _error(502, "upstream_error")
        if response.status_code == 401:
            slot.token = ""
            if not send_allowed():
                failure = _sending_disabled()
            elif _current_slot(state) is not slot:
                failure = _error(503, "not_configured")
            elif attempt == 0:
                token, failure = await _tenant_token(state, slot)
                if failure is None:
                    continue
            else:
                failure = _upstream_rejected(response)
            break
        message_id = _app_message_ok(response)
        if message_id is not None:
            return message_id, None
        failure = _upstream_rejected(response)
        if not _exact_code(_json_object(response)):
            return None, failure  # No definite rejection; retain the pending claim.
        break

    with db:
        db.execute("DELETE FROM pending_delivery WHERE event_key=?", (key,))
    return None, failure


def create_app(settings: Settings | None = None, transport=None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        state = {"ready": False, "reason_code": "receiver_startup_failed"}
        app.state.receiver = state
        async with AsyncExitStack() as stack:
            try:
                current = settings
                if current and current.token.strip() and current.chat_id.startswith("oc_") and current.db_path:
                    state["reason_code"] = "receiver_db_unavailable"
                    db_file = Path(current.db_path)
                    db_file.parent.mkdir(parents=True, exist_ok=True)
                    db = sqlite3.connect(str(db_file), timeout=5.0)
                    stack.callback(db.close)
                    db.execute("CREATE TABLE IF NOT EXISTS delivered "
                               "(event_key TEXT PRIMARY KEY, sent_at REAL NOT NULL)")
                    db.execute("CREATE TABLE IF NOT EXISTS pending_delivery (event_key TEXT PRIMARY KEY, created_at REAL NOT NULL)")
                    db.commit()
                    state["reason_code"] = "receiver_startup_failed"
                    client = await stack.enter_async_context(httpx.AsyncClient(
                        transport=transport, timeout=current.timeout_seconds,
                        follow_redirects=False, trust_env=False,
                    ))
                    state.update(settings=current, db=db, client=client,
                                 lock=asyncio.Lock(), ready=True,
                                 slot=None)
            except Exception:
                # Startup failures remain visible as sanitized, unready health.
                state["ready"] = False
            try:
                yield
            finally:
                state.update(ready=False, slot=None)

    app = FastAPI(title="Feishu Alarm Receiver", lifespan=lifespan)

    @app.get("/health")
    async def health(request: Request):
        ready = qt_ready(request.app)
        return {"status": "ok" if ready else "not_configured", "ready": ready}

    @app.post("/api/alarms")
    async def alarms(request: Request):
        state = getattr(request.app.state, "receiver", {})
        if not state.get("ready"):
            return _error(503, "not_configured")
        current = state["settings"]
        scheme, _, supplied = request.headers.get("authorization", "").partition(" ")
        if scheme.lower() != "bearer" or not secrets.compare_digest(
            supplied.strip().encode("utf-8"), current.token.encode("utf-8")
        ):
            return _error(401, "unauthorized")
        raw = await request.body()
        if len(raw) > 256 * 1024:
            return _error(413, "payload_too_large")
        try:
            body = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            return _error(400, "invalid_json")
        if not isinstance(body, dict):
            return _error(400, "invalid_payload")
        content, louhao, ts = body.get("content"), body.get("louhao", ""), body.get("ts", 0)
        if not isinstance(content, str) or not content.strip() or len(content) > 12000:
            return _error(400, "invalid_content")
        if not isinstance(louhao, str) or len(louhao) > 64:
            return _error(400, "invalid_louhao")
        if type(ts) is not int:
            return _error(400, "invalid_ts")
        if current.dedup_mode == "scan" and ts <= 0:
            return _error(400, "invalid_scan_timestamp")
        try:
            identity = [louhao, content, ts] if current.dedup_mode == "scan" else [louhao, content]
            canonical = json.dumps(identity, ensure_ascii=False, separators=(",", ":"))
            key = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            serialized = _app_payload(current.chat_id, content, key[:32])
        except (TypeError, ValueError, UnicodeEncodeError):
            return _error(400, "invalid_payload")
        if len(serialized) > MAX_BODY_BYTES:
            return _error(413, "payload_too_large")
        db = state["db"]
        try:
            async with state["lock"]:
                if not current.send_allowed():
                    return _sending_disabled()
                slot = _current_slot(state)
                if slot is None:
                    return _error(503, "not_configured")
                row = db.execute("SELECT sent_at FROM delivered WHERE event_key = ?", (key,)).fetchone()
                if row is not None:
                    return {"status": "duplicate", "duplicate": True}
                if db.execute('SELECT 1 FROM pending_delivery WHERE event_key=?', (key,)).fetchone():
                    return _error(409, 'delivery_uncertain')
                message_id, failure = await _deliver(state, key, serialized, slot)
                if failure is not None:
                    return failure
                with db:
                    sent_at = time.time()
                    db.execute("INSERT INTO delivered (event_key, sent_at) VALUES (?, ?) "
                               "ON CONFLICT(event_key) DO UPDATE SET sent_at=excluded.sent_at",
                               (key, sent_at))
                    db.execute('DELETE FROM pending_delivery WHERE event_key=?', (key,))
        except sqlite3.Error:
            return _error(500, "storage_error")
        return {"status": "sent", "duplicate": False, "message_id": message_id}

    return app


app = create_app()
