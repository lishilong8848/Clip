"""Browser telemetry uses a bounded local write; the request never waits for Feishu."""
import asyncio
import logging
from threading import BoundedSemaphore
from urllib.parse import urlsplit

from fastapi import Request
from fastapi.responses import JSONResponse

from .usage_metrics import STAT_WINDOWS, read_usage_summary, record_usage_events


def install_usage_routes(app, controller, runtime):
    writes = BoundedSemaphore(2)
    reads = BoundedSemaphore(2)

    @app.get("/api/usage/summary")
    async def summary(request: Request):
        if not reads.acquire(blocking=False):
            return JSONResponse({"ok": False, "error": "使用统计查询繁忙，请稍后刷新。"}, status_code=503)
        try:
            denied, session = await asyncio.to_thread(controller._require_admin_response, request)
            if denied is not None:
                return denied
            if session.get("impersonation"):
                return JSONResponse({"ok": False, "error": "代操作期间无法查看使用统计。"}, status_code=403)
            days = request.query_params.get("days", "7")
            if days not in {str(value) for value in STAT_WINDOWS}:
                return JSONResponse({"ok": False, "error": "请选择今日、近 7 天或近 30 天。"}, status_code=400)
            data = await asyncio.to_thread(read_usage_summary, runtime.state_store.db_path.parent, int(days))
            return JSONResponse({"ok": True, "data": data}, headers={"Cache-Control": "no-store"})
        except Exception as exc:
            logging.warning("使用统计读取失败 (%s)", type(exc).__name__)
            return JSONResponse({"ok": False, "error": "使用统计暂不可用，请稍后刷新。"}, status_code=503)
        finally:
            reads.release()

    @app.post("/api/usage/events")
    async def receive(request: Request):
        if not writes.acquire(blocking=False):
            return JSONResponse({"ok": False, "error": "使用统计暂存繁忙。"}, status_code=503)
        try:
            origin = urlsplit(request.headers.get("origin") or request.headers.get("referer") or "")
            expected = urlsplit(controller._request_base_url(request))
            if ((origin.scheme, origin.netloc) != (expected.scheme, expected.netloc)
                    or request.headers.get("sec-fetch-site") == "cross-site"):
                return JSONResponse({"ok": False, "error": "不允许跨来源提交。"}, status_code=403)
            if request.headers.get("content-type","").split(";",1)[0].strip().lower() != "application/json":
                return JSONResponse({"ok": False, "error": "请使用 JSON。"}, status_code=415)
            body = await asyncio.wait_for(controller._read_json_request(request, max_bytes=16 * 1024), timeout=5)
            if not isinstance(body, dict) or body.keys() != {"events"}:
                raise ValueError("使用统计请求字段无效。")
            session = await asyncio.to_thread(controller._current_session, request)
            result = await asyncio.to_thread(record_usage_events, runtime.state_store.db_path.parent,
                                             body["events"], web_only=True, public_only=not session,
                                             guest=bool(session and session.get("role") == "guest"))
            return {"ok": True, "data": result}
        except PermissionError:
            return JSONResponse({"ok": False, "error": "请登录后上报该页面。"}, status_code=401)
        except (ValueError, UnicodeError):
            return JSONResponse({"ok": False, "error": "使用统计请求格式无效。"}, status_code=400)
        except OSError as exc:
            logging.warning("使用统计暂存失败 (%s)", type(exc).__name__)
        except Exception as exc:
            logging.warning("使用统计暂存失败 (%s)", type(exc).__name__)
        finally:
            writes.release()
        return JSONResponse({"ok": False, "error": "使用统计暂未保存，可稍后重试。"}, status_code=503)
