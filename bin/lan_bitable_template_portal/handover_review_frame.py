"""Display the original Panorama review UI with the authorized, read-only snapshot."""

import asyncio
from functools import lru_cache
from html import escape
import http.client
import json
import re
import secrets

from starlette.responses import HTMLResponse, Response


FRAME_PATH = "/handover/review/"
ASSET_PATH = "/assets/handover-review-embed/"
SOURCE_VERSION = re.compile(r"\d{8,20}")
ASSET_TYPES = {
    **dict.fromkeys((
        "vue.global.prod.js", "api_client.js", "config_api_utils.js", "config_common_utils.js",
        "config_compat_cleanup.js", "config_date_utils.js", "config_helpers.js", "config_runtime_convert.js",
        "config_runtime_defaults.js", "config_runtime_shape.js", "config_sheet_rules.js",
        "handover_maintenance_recurring_helpers.js", "handover_review_action_helpers.js", "handover_review_app.js",
        "handover_review_display_ui_helpers.js", "handover_review_document_edit_helpers.js",
        "handover_review_template.js", "handover_training_helpers.js",
    ), "text/javascript"),
    "style.css": "text/css",
    "vnet-logo.png": "image/png",
}


def _sections(tables):
    result = []
    for table in tables:
        columns = [{"key": f"COL_{index}", "label": label} for index, label in enumerate(table["columns"])]
        rows = [{"row_id": f"row_{index}", "cells": dict(zip((c["key"] for c in columns), row))}
                for index, row in enumerate(table["rows"])]
        result.append({"name": table["title"], "columns": columns, "rows": rows})
    return result


def snapshot(scope, data):
    from .handover_review_read import H_OPERATING, H_TRAINING, LABELS, STATION_READINGS, TRANSFORMER_READINGS

    batch = data["batch"]
    duty = {"duty_date": batch["date"], "duty_shift": batch["shift"],
            "batch_key": f'{batch["date"]}_{batch["shift"]}'}
    result = {"ok": True, "building": LABELS[scope], "batch": duty}
    tables = {table["title"]: table["rows"] for table in data["tables"]}
    if scope == "110":
        result["upload"] = {
            "status": "parsed",
            "parsed_110kv_rows": [dict(zip((key for key, _ in STATION_READINGS), row))
                                  for row in tables.get("110 kV 运行数据", [])],
            "parsed_main_transformer_rows": [dict(zip((key for key, _ in TRANSFORMER_READINGS), row))
                                            for row in tables.get("主变运行数据", [])],
        }
    elif scope == "H":
        people = dict(tables.get("交接人员", []))
        readings = dict(tables.get("运行数据", []))
        sections = _sections([table for table in data["tables"]
                              if table["title"] not in {"交接人员", "运行数据", "培训管理"}])
        result.update(
            selection={"current_people_text": people.get("交班人员", ""),
                       "next_people_text": people.get("接班人员", ""),
                       "long_day_people_text": people.get("长白班人员", "")},
            operating_readings={"values": {key: readings.get(label, "") for key, label in H_OPERATING}},
            section_schema=sections,
            sections={section["name"]: section["rows"] for section in sections},
            training_rows=[{"cells": dict(zip((key for key, _ in H_TRAINING), row))}
                           for row in tables.get("培训管理", [])],
        )
    else:
        session = {**duty, "building": LABELS[scope], "session_id": "embedded-review"}
        result.update(session=session, review_context={**duty, "status": "ready", "ready": True},
                      document={"title": data["title"], "sections": _sections(data["tables"])},
                      document_state={"should_reload_document": False})
    return result


def source_version(scope):
    from .handover_review_read import read_resource

    body = read_resource(FRAME_PATH + scope.lower(), {"text/html"}, limit=512 * 1024)
    match = re.search(rb'["\']/(?:assets-src/(\d{8,20})|assets)/vue\.global\.prod\.js["\']', body)
    if not match:
        raise ValueError("missing Panorama review assets")
    return match[1].decode() if match[1] else "dist"


@lru_cache(maxsize=64)
def _versioned_asset(version, asset):
    return _read_asset(version, asset)


def _read_asset(version, asset):
    from .handover_review_read import read_resource

    prefix = "/assets/" if version == "dist" else f"/assets-src/{version}/"
    mime = ASSET_TYPES[asset]
    allowed = {"text/javascript", "application/javascript"} if asset.endswith(".js") else {mime}
    return read_resource(prefix + asset, allowed, limit=4 * 1024 * 1024)


def install_frame_assets(app):
    @app.get(ASSET_PATH + "{version}/{asset}")
    async def frame_asset(version: str, asset: str):
        if (version != "dist" and not SOURCE_VERSION.fullmatch(version)) or asset not in ASSET_TYPES:
            return Response(status_code=404)
        try:
            reader = _read_asset if version == "dist" else _versioned_asset
            body = await asyncio.wait_for(asyncio.to_thread(reader, version, asset), timeout=6)
        except (TimeoutError, OSError, ValueError, http.client.HTTPException):
            return Response(status_code=502, headers={"Cache-Control": "no-store"})
        return Response(body, media_type=ASSET_TYPES[asset], headers={
            "Access-Control-Allow-Origin": "null",
            "X-Content-Type-Options": "nosniff",
            "Cache-Control": "no-cache" if version == "dist" else "public, max-age=31536000, immutable",
        })


def render_frame(scope, data, version=None, *, status_code=200):
    from .handover_review_read import API_PREFIX, LABELS, NO_STORE, READ_PATHS

    nonce = secrets.token_urlsafe(18)
    security = {
        **NO_STORE,
        "Referrer-Policy": "no-referrer",
        "X-Content-Type-Options": "nosniff",
        "Content-Security-Policy": (
            f"default-src 'none'; script-src 'self' 'nonce-{nonce}' 'unsafe-eval'; "
            "style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'none'; "
            "base-uri 'none'; form-action 'none'; frame-ancestors 'self'; sandbox allow-scripts"
        ),
    }
    title = LABELS.get(scope, "交接班") + "审核"
    code = scope.lower()
    if version is None:
        messages = {
            "forbidden": "当前账号无法查看该楼栋的审核表。", "unconfigured": "该楼栋尚未接入审核页。",
            "pending": "当前班次尚未生成审核表。", "unavailable": "审核页暂时无法读取，请稍后重新加载。",
            "empty": "当前班次暂无审核记录。",
        }
        message = messages.get(data["status"], messages["unavailable"])
        content = f'<main role="status"><h1>{escape(title)}</h1><p>{escape(message)}</p></main>'
    else:
        prefix = f"{ASSET_PATH}{version}/"
        routes = [API_PREFIX + READ_PATHS[scope]]
        auxiliary = {}
        if scope in "ABCDE":
            base = API_PREFIX + code
            routes.extend([base, f"{base}/snapshot", f"{base}/status"])
            auxiliary = {f"{base}/history": {"ok": True, "history": data.get("native", {}).get("history", {})},
                         f"{base}/inspection-access": {"ok": True, "allowed": False}}
        view_json = json.dumps(
            {"paths": routes, "data": data.get("native") or snapshot(scope, data), "auxiliary": auxiliary}, ensure_ascii=False,
        ).replace("<", "\\u003c")
        content = f'''
<link rel="stylesheet" href="{prefix}style.css">
<div id="app"><p>正在读取审核页…</p></div>
<script nonce="{nonce}" src="{prefix}vue.global.prod.js" crossorigin="anonymous"></script>
<script nonce="{nonce}" type="module">
const snapshot = {view_json};
for (const storage of ["sessionStorage", "localStorage"]) {{
  Object.defineProperty(window, storage, {{ value: null }});
}}
history.replaceState = () => {{}};
const jsonResponse = (payload, status = 200) => new Response(JSON.stringify(payload), {{
  status, headers: {{ "Content-Type": "application/json" }}
}});
window.fetch = async (path, options) => {{
  const route = new URL(path, location.href);
  if (route.origin === location.origin && (options?.method || "GET") === "GET") {{
    if (snapshot.paths.includes(route.pathname)) return jsonResponse(snapshot.data);
    const auxiliary = snapshot.auxiliary[route.pathname];
    if (auxiliary) return jsonResponse(auxiliary);
  }}
  return jsonResponse({{error: "内嵌审核页只读"}}, 403);
}};
document.addEventListener("beforeinput", event => event.preventDefault(), true);
document.addEventListener("submit", event => event.preventDefault(), true);
const root = document.getElementById("app");
new MutationObserver(() => {{
  for (const field of root.querySelectorAll("textarea:not([readonly]), input:not([readonly])")) {{
    field.readOnly = true;
  }}
  for (const field of root.querySelectorAll("select:not([disabled])")) field.disabled = true;
}}).observe(root, {{childList: true, subtree: true}});
document.addEventListener("click", event => {{
  if (event.target.closest("a[href], button")) {{
    event.preventDefault();
    event.stopImmediatePropagation();
  }}
}}, true);
// Measure the original document instead of assigning the iframe its own
// scrolling viewport. ResizeObserver also covers asynchronous Vue rendering.
let lastHeight = 0;
const reportHeight = () => {{
  const shell = root.querySelector(".review-shell") || root;
  const height = Math.ceil(shell.getBoundingClientRect().bottom + window.scrollY + 12);
  if (height !== lastHeight) {{
    lastHeight = height;
    window.parent.postMessage({{type: "lighthouse-handover-height", height}}, "*");
  }}
}};
new ResizeObserver(reportHeight).observe(root);
window.addEventListener("load", reportHeight);
try {{
  const {{mountHandoverReviewApp}} = await import("{prefix}handover_review_app.js");
  mountHandoverReviewApp(window.Vue);
}} catch {{
  root.textContent = "审核页资源未加载，请重新加载。";
}}
reportHeight();
</script>'''
    return HTMLResponse(f'''<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>{escape(title)}</title>
<style>
html,body{{margin:0;min-height:0!important}} main[role=status]{{padding:24px;font-family:system-ui,sans-serif}}
#app{{min-height:0!important}}
.review-shell{{max-width:none!important;margin:0!important}}
#app .review-header-sticky{{position:static}}
#app button,#app a[href],#app input[type=file]{{cursor:default}}
#app textarea{{field-sizing:content;min-height:2em}}
</style></head><body>{content}</body></html>''', status_code=status_code, headers=security)
