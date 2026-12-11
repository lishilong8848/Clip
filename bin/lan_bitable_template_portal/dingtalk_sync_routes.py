"""Authenticated drill export, preview and confirmation endpoints."""
import asyncio
import logging
import sqlite3
from urllib.parse import urlencode, urlsplit

from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse

from . import dingtalk_drill as drill
from .account_impersonation import COOKIE
from .dingtalk_auto import DrillAutomation, can_automate
from .dingtalk_sync import Conflict, DrillSync, DrillTarget
from .portal_auth import topic_execution

MODULE = "dingtalk_sync"
API = "/api/dingtalk-sync"
PAGE = "/dingtalk-sync"
XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
FILTERS = {"create", "fill", "skip", "conflict", "written", "verified"}
LOG = logging.getLogger(__name__)


def page_of(preview, number, action="", query=""):
    if preview is None or number is None:
        return preview
    rows = preview["rows"]
    total = len(rows)
    if action:
        field = "outcome" if action in {"written", "verified"} else "action"
        rows = [row for row in rows if row.get(field) == action]
    if query:
        rows = [row for row in rows if any(query in str(row.get(field) or "").casefold()
                                         for field in ("key", "building", "row"))]
    pages = max(1, (len(rows) + 29) // 30)
    page = min(number, pages)
    return {**preview, "total_rows": total, "visible_rows": len(rows), "total_pages": pages, "page": page,
            "rows": rows[(page - 1) * 30:page * 30]}


def install_dingtalk_sync(app, controller, runtime):
    sync = DrillSync(runtime.state_store, lambda: DrillTarget(runtime.service))
    automation = DrillAutomation(sync, runtime)
    app.add_event_handler("startup", automation.start)
    app.add_event_handler("shutdown", automation.stop)

    def actor(request, session):
        user = session.get("user") or {}
        owner = user.get("open_id")
        if (not owner or session.get("is_guest") or session.get("impersonation")
                or request.cookies.get(COOKIE) or getattr(request.state, "admin_impersonation_session", None)
                or topic_execution(runtime.auth_manager, session) is not None):
            return None
        profile = runtime.auth_manager.account_profile(owner)
        if (not profile.get("enabled") or profile.get("role") not in {"admin", "building"}
                or MODULE not in (profile.get("modules") or [])):
            return None
        scopes = set(runtime.auth_manager.session_scopes(session))
        return owner, scopes, can_automate(runtime.auth_manager, profile, scopes)

    async def endpoint(request: Request):
        path = request.url.path
        session = await asyncio.to_thread(controller._current_session, request)
        if not session:
            if path == PAGE:
                return RedirectResponse("/api/auth/login?" + urlencode({"next": PAGE}), 302)
            return controller._auth_required_response()
        identity = await asyncio.to_thread(actor, request, session)
        if not identity:
            return JSONResponse({"ok": False, "error": "需要钉钉文档同步的独立授权。"}, 403)
        if path == PAGE:
            return RedirectResponse("/assets/workspace-v2/index.html?" + urlencode({"__page": PAGE}), 302)
        owner, scopes, can_automate = identity
        automatic = path.startswith(API + "/automation")
        if automatic and not can_automate:
            return JSONResponse({"ok": False, "error": "主机自动同步需要全域管理员身份和钉钉文档同步权限。"}, 403)
        try:
            number = request.query_params.get("page")
            if number is not None:
                if not number.isascii() or not number.isdecimal() or not 0 < len(number) <= 5 or int(number) < 1:
                    raise ValueError("页码应为正整数。")
                number = int(number)
            action = request.query_params.get("filter", "")
            query = request.query_params.get("q", "").strip().casefold()
            if (action and action not in FILTERS) or len(query) > 80:
                raise ValueError("预览筛选条件无效。")
            if request.method == "GET":
                if path == API + "/automation/preview":
                    preview = await asyncio.to_thread(automation.review, owner)
                    expected = request.query_params.get("id")
                    if expected and preview["id"] != expected:
                        raise Conflict("自动同步回执已更新，请重新打开最近回执。")
                    data = page_of(preview, number or 1, action, query)
                elif automatic:
                    data = await asyncio.to_thread(automation.status, owner)
                elif path.endswith("/preview"):
                    preview = await asyncio.to_thread(sync.current, owner, scopes)
                    if not preview or preview["id"] != request.query_params.get("id"):
                        raise Conflict("预览已变化或过期，请重新读取。")
                    data = page_of(preview, number or 1, action, query)
                else:
                    preview = await asyncio.to_thread(sync.current, owner, scopes)
                    data = {"source": drill.SOURCE, "target": drill.TARGET, "sheet": drill.SHEET,
                            "can_automate": can_automate, "preview": page_of(preview, number)}
                    if can_automate:
                        try:
                            data["automation"] = await asyncio.to_thread(automation.status, owner)
                        except (sqlite3.Error, ValueError):
                            data["automation_error"] = "主机状态暂不可读，请稍后重新读取。"
            else:
                source = urlsplit(request.headers.get("origin") or request.headers.get("referer") or "")
                expected = urlsplit(controller._request_base_url(request))
                if ((source.scheme, source.netloc) != (expected.scheme, expected.netloc)
                        or request.headers.get("sec-fetch-site") == "cross-site"):
                    return JSONResponse({"ok": False, "error": "不允许跨来源提交。"}, 403)
                if automatic:
                    body = await controller._read_json_request(request, max_bytes=512)
                    if request.method == "PUT":
                        if (set(body) != {"enabled", "interval_minutes"} or type(body["enabled"]) is not bool
                                or type(body["interval_minutes"]) is not int or not 15 <= body["interval_minutes"] <= 1440):
                            raise ValueError("请提供自动同步开关，周期须为 15 至 1440 的整数分钟。")
                        await asyncio.to_thread(automation.configure, owner, body["enabled"], body["interval_minutes"])
                    elif body:
                        raise ValueError("主机操作仅支持固定来源和目标。")
                    elif path.endswith("/authorize"):
                        await asyncio.to_thread(automation.authorize, owner)
                    else:
                        await asyncio.to_thread(automation.run_now, owner)
                    data = await asyncio.to_thread(automation.status, owner)
                elif path.endswith("/preview"):
                    if request.headers.get("content-type", "").split(";")[0] != XLSX:
                        raise ValueError("请选择钉钉导出的 .xlsx 文件。")
                    try:
                        content = await controller._read_bounded_body(request, drill.MAX_BYTES)
                    except ValueError as exc:
                        raise ValueError("Excel 文件接收失败，请确认文件大小不超过 16 MB。") from exc
                    data = page_of(await asyncio.to_thread(sync.preview, owner, scopes, content), number)
                else:
                    body = await controller._read_json_request(request, max_bytes=256)
                    if set(body) != {"preview_id", "confirm"} or body["confirm"] is not True or not isinstance(body["preview_id"], str):
                        raise ValueError("请明确确认当前预览。")
                    data = page_of(await asyncio.to_thread(sync.confirm, owner, scopes, body["preview_id"]), number)
            status = 202 if automatic and request.method == "POST" else 200
            return JSONResponse({"ok": True, "data": data}, status_code=status, headers={"Cache-Control": "private, no-store"})
        except PermissionError:
            return JSONResponse({"ok": False, "error": "主机自动同步授权已失效。"}, 403)
        except ValueError as exc:
            return JSONResponse({"ok": False, "error": str(exc)}, 409 if isinstance(exc, Conflict) else 400)
        except HTTPException as exc:
            if exc.status_code == 413:
                return JSONResponse({"ok": False, "error": "Excel 文件超过 16 MB，请重新导出。"}, 413)
            raise
        except Exception as exc:
            LOG.warning("钉钉同步接口失败 (%s %s, %s)", request.method, path, type(exc).__name__)
            return JSONResponse({"ok": False, "error": "请求未完成，请核对目标表权限和最近预览后重试。"}, 502)

    app.add_api_route(PAGE, endpoint, methods=["GET"])
    app.add_api_route(API, endpoint, methods=["GET"])
    app.add_api_route(API + "/preview", endpoint, methods=["GET"])
    app.add_api_route(API + "/automation/preview", endpoint, methods=["GET"])
    app.add_api_route(API + "/automation", endpoint, methods=["GET", "PUT"])
    for suffix in ("/preview", "/confirm", "/automation/authorize", "/automation/run"):
        app.add_api_route(API + suffix, endpoint, methods=["POST"])
    return sync
