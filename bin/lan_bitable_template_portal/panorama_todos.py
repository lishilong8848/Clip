"""Read only the signed-in person's Panorama tasks, never a browser-selected identity."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import re
import secrets
import time
from datetime import datetime

import httpx
from fastapi import Request
from fastapi.responses import JSONResponse

from .cabinet_guest import is_cabinet_guest
from .personnel_source import TABLE_ID

from .panorama_peer import KEY_PATH, ORIGIN, PeerKey, automatic, panorama_tls_context, signing_key, transient_read_error

ENDPOINT = ORIGIN + "/api/lighthouse/personal-todos"
SCOPES = frozenset([*"ABCDEH", "110"])
PATHS = {
    "monthly_report": "/system-monthly-report",
    "meeting": "/meeting-management",
    "attendance": "/attendance-corrections",
    "purchase": "/purchase-inventory-management",
    "inbound": "/inventory-management",
}


CARD_KINDS = {"leave", "overtime", "outbound"}
PENDING = {
    "monthly_report": {"待提交", "待审核"}, "meeting": {"待跟进"}, "attendance": {"待审批"},
    "purchase": {"待审批", "待下单", "待签收"}, "inbound": {"待入库"},
    "leave": {"待审批"}, "overtime": {"待审批", "待确认"}, "outbound": {"待审批"},
}


def eligible(session, person, profile):
    return bool(session and not session.get("impersonation") and session.get("source") != "admin_impersonation"
                and not is_cabinet_guest(session) and profile.get("enabled") is not False
                and profile.get("category") != "duty" and person.get("selectable") is True
                and not person.get("inactive") and re.fullmatch(r"rec[A-Za-z0-9]+", str(person.get("id", ""))))


def viewer(controller, auth, request, scope):
    session = controller._current_session(request)
    if not session:
        return None
    user = session.get("user") or {}
    identity = user.get("open_id")
    if not identity or session.get("impersonation") or session.get("source") == "admin_impersonation":
        raise PermissionError
    person = auth.directory_person(identity) or {}
    profile = auth.account_profile(identity)
    if not eligible(session, person, profile):
        raise PermissionError
    rid = person["id"]
    if session.get("source") == "personnel_password" and user.get("personnel_record_id") != rid:
        raise PermissionError
    grants = set(auth.session_scopes(session))
    allowed = set(SCOPES if "ALL" in grants else SCOPES.intersection(grants))
    if profile.get("level") in {"L3", "L4"}:
        home = profile.get("home_scope")
        if home or len(allowed) != 1:
            allowed.intersection_update({home})
    if scope in SCOPES:
        allowed.intersection_update({scope})
    if not allowed:
        raise PermissionError
    return identity, rid, tuple(sorted(allowed))


def signed_request(key, rid, scopes):
    nonce, timestamp = secrets.token_hex(16), int(time.time())
    body = dict(tableId=TABLE_ID, recordId=rid, scopes=list(scopes), timestamp=timestamp, nonce=nonce)
    canonical = "\n".join(("v1", TABLE_ID, rid, ",".join(scopes), str(timestamp), nonce))
    signature = hmac.new(key, canonical.encode("utf-8"), hashlib.sha256).hexdigest()
    return body, {"X-Lighthouse-Signature": signature}


def project(data, nonce, scopes):
    if (not isinstance(data, dict) or data.get("nonce") != nonce
            or not isinstance(data.get("items"), list) or not isinstance(data.get("unavailable"), list)):
        raise ValueError
    items = {}
    for row in data["items"]:
        if not isinstance(row, dict) or row.get("scope") not in scopes:
            raise ValueError
        kind = row.get("kind")
        key = row.get("id")
        if (kind not in PENDING or not isinstance(key, str) or not key.strip() or len(key) > 256
                or not all(isinstance(row.get(field), str) and 0 < len(row[field].strip()) <= size
                           for field, size in (("title", 300), ("status", 48)))):
            raise ValueError
        if row["status"].strip() not in PENDING[kind]:
            raise ValueError
        due = row.get("dueAt")
        if due and (not isinstance(due, str) or not datetime.fromisoformat(due).tzinfo):
            raise ValueError
        # Build links from our allowlist. Never forward identity, tickets or a supplied URL.
        item_id = hashlib.sha256((kind + "\n" + key).encode("utf-8")).hexdigest()
        if kind in CARD_KINDS:
            app_id = data.get("botAppId")
            if not isinstance(app_id, str) or not re.fullmatch("cli_[a-zA-Z0-9]{6,64}", app_id):
                raise ValueError
            url = "https://applink.feishu.cn/client/bot/open?appId=" + app_id
        else:
            url = ORIGIN + PATHS[kind]
        item = dict(id=item_id, kind=kind, scope=row["scope"], title=row["title"].strip(),
                    status=row["status"].strip(), dueAt=due or None, url=url)
        if items.setdefault(item_id, item) != item:
            raise ValueError
    return {"items": list(items.values()), "partial": bool(data["unavailable"])}


async def fetch_tasks(key, rid, scopes):
    body, headers = signed_request(key, rid, scopes)
    async with httpx.AsyncClient(verify=await panorama_tls_context(), trust_env=False, follow_redirects=False, timeout=4) as client:
        headers["X-Lighthouse-Request"] = base64.urlsafe_b64encode(json.dumps(body).encode()).decode().rstrip("=")
        response = await client.get(ENDPOINT, headers=headers)
        response.raise_for_status()
        return project(response.json(), body["nonce"], scopes)


def recheck(controller, auth, request, scope):
    from .portal_auth import request_profile_read
    # Do not reuse the grant cached by GET middleware before the upstream call.
    with request_profile_read(auth):
        return viewer(controller, auth, request, scope)


def install_panorama_todos(app, controller, runtime):
    peer = PeerKey()
    # Both services must use the same ephemeral public key advertised below.
    from .repair_parts import install_repair_parts
    install_repair_parts(app,controller,runtime,peer)

    @app.get(KEY_PATH, include_in_schema=False)
    async def public_key():
        if not automatic(controller):
            return JSONResponse({}, status_code=404)
        return JSONResponse({"publicKey": peer.public.hex()}, headers={"Cache-Control": "no-store"})

    async def read(manual, rid, scopes):
        key = manual or await peer.get()
        try:
            return await fetch_tasks(key, rid, scopes)
        except httpx.HTTPError as exc:
            if transient_read_error(exc):
                await asyncio.sleep(.15)
            elif not manual and isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code == 403:
                new_key = await peer.get(old=key)
                if key == new_key:
                    raise
                key = new_key
            else:
                raise
            # Generate a new nonce, within the same five-second total budget.
            if manual != signing_key() or (not manual and not automatic(controller)):
                raise PermissionError
            return await fetch_tasks(key, rid, scopes)

    pending = {}

    async def read_once(key, owner):
        # Only simultaneous identical reads share the upstream call. Each
        # caller must independently recheck its own session after the await.
        token = (asyncio.get_running_loop(), owner, key)
        task = pending.get(token)
        if task is None or task.done():
            task = asyncio.create_task(asyncio.wait_for(read(key, owner[1], owner[2]), timeout=5))
            pending[token] = task

            def retire(done):
                if pending.get(token) is done:
                    del pending[token]
                if not done.cancelled():
                    done.exception()  # The last browser tab may already have closed.

            task.add_done_callback(retire)
        return await asyncio.shield(task)

    def respond(data, status=200):
        result = {"ok": True, "data": data} if status == 200 else {"ok": False, "error": data}
        return JSONResponse(result, status_code=status, headers={"Cache-Control": "private, no-store"})

    @app.get("/api/personal-todos/panorama", include_in_schema=False)
    async def personal_todos(request: Request):
        scope = request.query_params.get("scope", "")
        if len(request.query_params.multi_items()) != 1 or scope not in SCOPES | {"ALL", "CAMPUS"}:
            return respond("请选择工作台楼栋。", 400)
        started = time.monotonic()
        stage = "viewer"
        try:
            args = controller, runtime.auth_manager, request, scope
            owner = await asyncio.to_thread(viewer, *args)
            if not owner:
                return controller._auth_required_response()
            key = signing_key()
            if not key and not automatic(controller):
                return respond("全景待办未启用。", 403)
            stage = "upstream"
            data = await read_once(key, owner)
            stage = "recheck"
            if (signing_key() != key or (not key and not automatic(controller))
                    or await asyncio.to_thread(recheck, *args) != owner):
                raise PermissionError
            return respond(data)
        except PermissionError:
            return respond("当前账号不可读取此范围的全景待办。", 403)
        except (TimeoutError, httpx.HTTPError, TypeError, ValueError, OverflowError) as exc:
            logging.getLogger(__name__).warning(
                "全景待办读取失败 stage=%s error=%s status=%s ms=%d",
                stage, type(exc).__name__, getattr(getattr(exc, "response", None), "status_code", None),
                (time.monotonic() - started) * 1000)
            return respond("全景待办暂未核实，请稍后重试。", 503)
