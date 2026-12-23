"""Read-only projection of the registered Panorama handover service."""

import asyncio
import http.client
import json
import re
import time
from datetime import date
from urllib.parse import urlencode, urlsplit

from fastapi import Request
from starlette.responses import JSONResponse

from .handover_review_frame import FRAME_PATH, install_frame_assets, render_frame, source_version

from .module_access import allowed_modules
from .portal_auth import request_profile_read


# Panorama config_segments/handover/common.json: handover review public_base_url.
ORIGIN = "http://192.168.224.157:18765"
REGISTERED_ORIGINS = {ORIGIN, "http://192.168.224.122:18765"}
LABELS = {**{scope: f"{scope}楼" for scope in "ABCDEH"}, "110": "110站"}
READ_PATHS = {**{scope: f"{scope.lower()}/bootstrap" for scope in "ABCDE"},
              "H": "station-h/status", "110": "110-station/status"}
API_PREFIX = "/api/handover/review/"
NO_STORE = {"Cache-Control": "private, no-store"}
MAX_BYTES = 8 * 1024 * 1024
TIMEOUT = 6
LINK_OR_PATH = re.compile(r"""(?i)(?:\b[a-z][a-z0-9+.-]*://|\b[a-z]:[\\/]|\\\\|/(?:api|assets|srv|tmp|var|home)/)[^\s，；。<>]+""")
PRIVATE_COLUMN = re.compile(r"密码|凭证|签名图|签字图|(?:^|\b)(?:token|secret|password|signature_url)(?:\b|$)", re.I)

H_TRAINING = (("B", "培训项目"), ("D", "培训时间段"), ("E", "培训方式"), ("F", "培训讲师"), ("G", "培训参与人"))
H_OPERATING = (
    ("B6", "室外干球温度（℃）"), ("G6", "室外湿球温度（℃）"), ("B7", "UPS-1 负载率（%）"),
    ("B8", "UPS-2 负载率（%）"), ("B9", "蓄电池最短后备时间（min）"),
    ("G8", "配电室 CRAC-01 回风温度（℃）"), ("G9", "配电室 CRAC-01 回风湿度（%）"),
    ("H8", "电池室 CRAC-01 回风温度（℃）"), ("H9", "电池室 CRAC-01 回风湿度（%）"),
)
STATION_READINGS = (
    ("label", "回路"), ("line_voltage", "线电压"), ("current", "电流"), ("power_kw", "有功功率（kW）"),
    ("power_factor", "功率因数"), ("load_rate", "负载率"),
)
TRANSFORMER_READINGS = (
    ("transformer_name", "主变"), ("line_name", "进线"), ("current_a", "电流（A）"), ("load_kw", "负荷（kW）"),
    ("load_rate", "负载率"), ("oil_temp", "油温"), ("tap_position", "档位"), ("gis_status", "GIS 状态"),
)
ROOM_READINGS = (
    ("label", "包间"), ("total_cabinets", "机柜总数"), ("powered_cabinets", "已上电"), ("aircon_started", "空调开启台数"),
)
PUMP_READINGS = (("zone_label", "区域"), ("unit_label", "设备"),
                 ("inlet_pressure", "进口压力"), ("outlet_pressure", "出口压力"))


def original_url(scope, configured):
    """A stored link registers the building for this service, never an upstream path."""
    if scope not in LABELS or not isinstance(configured, str):
        return ""
    try:
        url = urlsplit(configured)
    except ValueError:
        return ""
    if f"{url.scheme}://{url.netloc}" not in REGISTERED_ORIGINS or not re.fullmatch(
        r"/handover/review/(?:[a-eh]|110)/?", url.path,
    ):
        return ""
    return f"{ORIGIN}/handover/review/{scope.lower()}"


def links_for_request(auth, service, session, *, config_view=False):
    modules = allowed_modules(auth, session)
    if session.get("impersonation") or session.get("role") == "guest":
        return None
    if config_view:
        if "handover_settings" not in modules or not auth.is_admin(session):
            return None
    elif "handover" not in modules:
        return None
    payload = auth.filter_handover_links(service.get_handover_links(), session)
    if config_view:
        return payload
    return {**payload, "links": {scope: original_url(scope, url)
                                for scope, url in payload["links"].items() if scope in LABELS}}


def _mapping(value):
    return value if isinstance(value, dict) else {}


def _list(value):
    return value if isinstance(value, list) else []


def _text(value):
    if type(value) not in (str, int, float):
        return ""
    return LINK_OR_PATH.sub("〔链接已略〕", str(value)).strip()


def _batch(value):
    value = _mapping(value)
    duty_date, shift = value.get("duty_date"), value.get("duty_shift")
    if not isinstance(duty_date, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", duty_date) or shift not in ("day", "night"):
        return {}
    try:
        date.fromisoformat(duty_date)
    except ValueError:
        return {}
    return {"date": duty_date, "shift": shift}


def _matches_building(value, scope):
    value = _mapping(value)
    return (value.get("building") in (None, "", scope, LABELS[scope])
            and value.get("building_code") in (None, "", scope, scope.lower()))


def _table(title, columns, rows, *, nested=True, leading_labels=0):
    columns = [(key, _text(label)) for key, label in columns if not PRIVATE_COLUMN.search(key + " " + str(label))]
    if not columns:
        return None
    values = []
    for row in _list(rows):
        row = _mapping(row)
        if row.get("is_placeholder_row"):
            continue
        cells = _mapping(row.get("cells")) if nested else row
        cells = [_text(cells.get(key)) for key, _ in columns]
        if any(cell not in ("", "/") for cell in cells[leading_labels:]):
            values.append(cells)
    return {"title": _text(title), "columns": [label for _, label in columns], "rows": values} if values else None


def _section_table(section, rows=None):
    section = _mapping(section)
    columns = [(c["key"], c.get("label") or c["key"]) for c in _list(section.get("columns"))
               if isinstance(c, dict) and isinstance(c.get("key"), str)]
    return _table(section.get("title") or section.get("name"), columns,
                  section.get("rows") if rows is None else rows)


def _footer_table(block):
    block = _mapping(block)
    if block.get("type") != "readonly_grid":
        return _section_table(block)
    rows = []
    for row in _list(block.get("rows")):
        values = [
            _text(_mapping(cell).get("value")) for cell in _list(_mapping(row).get("cells"))
        ]
        values = [value for value in values if value and value != "/" and not PRIVATE_COLUMN.search(value)]
        if values:
            rows.append(["　".join(values)])
    return {"title": _text(block.get("title")), "columns": ["签字信息"], "rows": rows} if rows else None


def _field_table(title, fields):
    rows = [[_text(label), _text(value)] for label, value in fields
            if _text(value) and not PRIVATE_COLUMN.search(_text(label))]
    return {"title": _text(title), "columns": ["项目", "内容"], "rows": rows} if rows else None


def _operating_tables(document, payload, batch):
    rooms = _mapping(document.get("capacity_room_inputs"))
    pumps = _mapping(document.get("cooling_pump_pressures"))
    tanks = _mapping(pumps.get("tanks"))
    tables = [
        _table("包间机柜与空调", ROOM_READINGS, rooms.get("rows"), nested=False, leading_labels=1),
        _table("冷却泵与冷却塔", PUMP_READINGS + (("mode_text", "运行模式"), ("cooling_tower_level", "冷却塔液位")),
               pumps.get("rows"), nested=False, leading_labels=2),
        _table("一次泵压力", PUMP_READINGS + (("frequency", "频率"), ("mode_text", "运行模式")),
               pumps.get("primary_rows"), nested=False, leading_labels=2),
        _table("二次泵压力", PUMP_READINGS + (("frequency", "频率"),),
               pumps.get("secondary_rows"), nested=False, leading_labels=2),
        _table("蓄冷罐", (("label", "区域"), ("temperature", "温度"), ("level", "液位")),
               [{**_mapping(tanks.get(zone)), "label": label} for zone, label in (("west", "西区"), ("east", "东区"))],
               nested=False, leading_labels=1),
    ]
    shared = _mapping(_mapping(payload.get("shared_blocks")).get("substation_110kv"))
    if shared.get("batch_key") == f'{batch["date"]}|{batch["shift"]}':
        tables.append(_table("本班共享 110 kV 数据", STATION_READINGS, shared.get("rows"),
                             nested=False, leading_labels=1))
    return tables


def project_review(scope, payload):
    """Only return printable fields for the selected building and batch."""
    if not isinstance(payload, dict) or payload.get("ok") is not True or not _matches_building(payload, scope):
        raise ValueError("unexpected review payload")
    if scope != "110" and payload.get("building") != LABELS[scope]:
        raise ValueError("missing building")
    tables = []
    review_stage = ""
    title = f"{LABELS[scope]}交接班审核"
    if scope in "ABCDE":
        context, session = _mapping(payload.get("review_context")), _mapping(payload.get("session"))
        if not _matches_building(session, scope) or not _matches_building(context, scope):
            raise ValueError("unexpected review building")
        batch = _batch(session) or _batch(context)
        if _batch(context) and batch != _batch(context):
            raise ValueError("unexpected review batch")
        document = _mapping(payload.get("document"))
        if not session or not batch or payload.get("document_omitted") or not document:
            return {"scope": scope, "status": "pending", "batch": batch}
        title = _text(document.get("title")) or title
        for block in _list(document.get("fixed_blocks")):
            block = _mapping(block)
            fields = [(field.get("label"), field.get("value")) for field in _list(block.get("fields"))
                      if isinstance(field, dict)]
            tables.append(_field_table(block.get("title"), fields))
        tables.extend(_section_table(section) for section in _list(document.get("sections")))
        tables.extend(_operating_tables(document, payload, batch))
        tables.extend(_footer_table(block) for block in _list(document.get("footer_blocks")))
        if session.get("confirmed") is True:
            review_stage = "已确认"
    elif scope == "H":
        batch = _batch(payload.get("batch"))
        sections = _mapping(payload.get("sections"))
        selection = _mapping(payload.get("selection"))
        if _batch(selection) and batch != _batch(selection):
            raise ValueError("unexpected roster batch")
        tables.append(_field_table("交接人员", [(label, selection.get(key)) for key, label in (
            ("current_people_text", "交班人员"), ("next_people_text", "接班人员"), ("long_day_people_text", "长白班人员"),
        )]))
        readings = _mapping(_mapping(payload.get("operating_readings")).get("values"))
        tables.append(_field_table("运行数据", [(label, readings.get(key)) for key, label in H_OPERATING]))
        for section in _list(payload.get("section_schema")):
            section = _mapping(section)
            name = section.get("name")
            if isinstance(name, str):
                tables.append(_section_table(section, _list(sections.get(name))))
        tables.append(_table("培训管理", H_TRAINING, payload.get("training_rows")))
        focus = _mapping(payload.get("duty_focus"))
        if focus.get("date_text") == batch.get("date") and focus.get("shift") == batch.get("shift"):
            checks = _mapping(focus.get("checks"))
            tables.append(_field_table("值班关注点", [
                (item.get("label"), checks.get(str(item.get("row"))))
                for item in _list(focus.get("check_items")) if isinstance(item, dict)
            ]))
    else:
        batch = _batch(payload.get("batch"))
        upload = _mapping(payload.get("upload"))
        if not isinstance(payload.get("upload"), dict) or not _matches_building(upload, scope):
            raise ValueError("unexpected station payload")
        if _batch(upload) and batch != _batch(upload):
            raise ValueError("unexpected upload batch")
        upload_status = {"success": "已上传", "parsed": "已解析", "failed": "解析失败", "pending": "待同步"}
        sync_status = {"success": "已同步", "failed": "同步失败", "pending": "待同步", "skipped": "已跳过"}
        parse_state = upload_status.get(_text(upload.get("status")))
        sync_state = sync_status.get(_text(_mapping(upload.get("cloud_sync")).get("status")))
        tables.append(_field_table("文件和同步状态", [("审核数据", parse_state), ("班次附件", sync_state)]))
        tables.append(_table("110 kV 运行数据", STATION_READINGS, upload.get("parsed_110kv_rows"),
                             nested=False, leading_labels=1))
        tables.append(_table("主变运行数据", TRANSFORMER_READINGS, upload.get("parsed_main_transformer_rows"),
                             nested=False, leading_labels=2))
    if not batch:
        raise ValueError("missing valid duty batch")
    tables = [table for table in tables if table]
    return {"scope": scope, "status": "ready" if tables else "empty", "batch": batch,
            "title": title, "tables": tables, **({"review_stage": review_stage} if review_stage else {})}


def read_resource(path, content_types, *, limit=MAX_BYTES, timeout=TIMEOUT):
    target = urlsplit(ORIGIN)
    deadline = time.monotonic() + timeout
    connection = http.client.HTTPConnection(target.hostname, target.port, timeout=timeout)
    try:
        connection.request("GET", path, headers={"Accept": ", ".join(sorted(content_types))})
        with connection.getresponse() as response:
            if response.status != 200 or response.headers.get_content_type() not in content_types:
                raise ValueError("unexpected upstream response")
            body = bytearray()
            while len(body) <= limit and time.monotonic() < deadline:
                chunk = response.read1(min(65536, limit + 1 - len(body)))
                if not chunk:
                    return bytes(body)
                body.extend(chunk)
            raise ValueError("upstream response exceeded limit")
    finally:
        connection.close()


def read_upstream(scope):
    body = read_resource(API_PREFIX + READ_PATHS[scope], {"application/json"})
    return project_review(scope, json.loads(body))


def _review_display_data(value):
    """Keep review layout metadata and visible values, stripping private material."""
    if isinstance(value, list):
        return [_review_display_data(item) for item in value]
    if not isinstance(value, dict):
        return _text(value) if isinstance(value, str) else value
    if PRIVATE_COLUMN.search(str(value.get("label") or "")):
        return {key: item for key, item in value.items() if key in {"id", "key", "label", "column", "colspan", "rowspan"}}
    result = {key: _review_display_data(item) for key, item in value.items()
              if not PRIVATE_COLUMN.search(key)
              and not re.search(r"(?:^|_)(?:token|secret|password|open_id|file_path|stored_path|url|href|options|people_options)(?:_|$)", key, re.I)}
    columns = _list(result.get("columns"))
    if columns:
        keys = {column.get("key") for column in columns if isinstance(column, dict)
                and not PRIVATE_COLUMN.search(str(column.get("label") or ""))}
        result["columns"] = [column for column in columns if isinstance(column, dict) and column.get("key") in keys]
        for row in _list(result.get("rows")):
            if isinstance(row, dict) and isinstance(row.get("cells"), dict):
                row["cells"] = {key: val for key, val in row["cells"].items() if key in keys}
    return result


def read_native_review(scope):
    raw = json.loads(read_resource(API_PREFIX + READ_PATHS[scope], {"application/json"}))
    projected = project_review(scope, raw)
    from .handover_review_frame import snapshot

    if scope in "ABCDE":
        session = _mapping(raw.get("session"))
        context = _mapping(raw.get("review_context"))
        document = _mapping(raw.get("document"))
        native = {"ok": True, "building": LABELS[scope],
                  "session": {key: session[key] for key in ("session_id", "building", "duty_date", "duty_shift",
                              "batch_key", "confirmed", "revision", "document_revision", "updated_at", "created_at",
                              "has_output_file", "has_capacity_output_file") if key in session} if session else None,
                  "review_context": _review_display_data(context),
                  "document": _review_display_data({key: document[key] for key in
                      ("title", "fixed_blocks", "sections", "footer_blocks", "cooling_pump_pressures",
                       "capacity_room_inputs") if key in document}),
                  "document_omitted": bool(raw.get("document_omitted")),
                  "history": {"sessions": []}}
        if isinstance(raw.get("review_ui"), dict):
            native["review_ui"] = _review_display_data(raw["review_ui"])
        history = _mapping(raw.get("history"))
        batch = projected.get("batch") or {}
        if batch:
            params = urlencode({"duty_date": batch["date"], "duty_shift": batch["shift"], "history_date": batch["date"]})
            try:
                history_payload = json.loads(read_resource(
                    f"{API_PREFIX}{scope.lower()}/history?{params}", {"application/json"}, timeout=2))
                if (isinstance(history_payload, dict) and history_payload.get("ok") is True and _matches_building(history_payload, scope)
                        and history_payload.get("building") == LABELS[scope]):
                    history = _mapping(history_payload.get("history")) or history
            except (TimeoutError, OSError, ValueError, http.client.HTTPException):
                pass
        native["history"] = _review_display_data({
            key: history[key] for key in ("latest_session_id", "selected_session_id", "selected_is_latest",
                "selected_in_history_list", "selected_history_excluded_reason", "history_limit", "history_rule")
            if key in history
        })
        native["history"]["sessions"] = [_review_display_data({
            key: item[key] for key in ("session_id", "building", "duty_date", "duty_shift", "revision",
                "confirmed", "updated_at", "has_output_file", "has_capacity_output_file", "is_latest", "label")
            if key in item
        }) for item in _list(history.get("sessions")) if isinstance(item, dict) and _matches_building(item, scope)]
        native["shared_blocks"] = {}
        for key in ("substation_110kv", "outdoor_temperature"):
            shared = _mapping(_mapping(raw.get("shared_blocks")).get(key))
            if shared.get("batch_key") == f'{batch.get("date")}|{batch.get("shift")}':
                native["shared_blocks"][key] = _review_display_data(shared)
        if projected["status"] == "pending":
            native["document"] = {}
            if not projected.get("batch"):
                native["session"] = None
    else:
        native = snapshot(scope, projected)
        # Use native schema for the station cards while retaining the existing
        # scope boundary on H's cross-building duty-focus and personnel list.
        if scope == "H":
            schemas = _list(raw.get("section_schema"))
            original_sections = _mapping(raw.get("sections"))
            native["section_schema"] = _review_display_data(schemas)
            native["sections"] = {
                section["name"]: _review_display_data({**section, "rows": _list(original_sections.get(section["name"]))}).get("rows", [])
                for section in schemas if isinstance(section, dict) and isinstance(section.get("name"), str)
            }
            focus = _mapping(raw.get("duty_focus"))
            if focus.get("date_text") == projected["batch"]["date"] and focus.get("shift") == projected["batch"]["shift"]:
                native["duty_focus"] = _review_display_data({
                    key: focus[key] for key in ("date_text", "shift", "check_items", "checks") if key in focus
                })
        if scope == "110":
            upload = _mapping(raw.get("upload"))
            native["upload"] = _review_display_data({key: upload[key] for key in
                ("status", "parsed_110kv_rows", "parsed_main_transformer_rows", "cloud_sync") if key in upload})
    if isinstance(raw.get("display_state"), dict):
        display_fields = ("mode", "header_badges", "confirm_badge", "lock_state", "history_hint",
                          "save_state", "download_state", "capacity_download_state", "confirm_state",
                          "cloud_sheet", "excel_sync", "capacity_sync", "document_state", "defaults_sync",
                          "status_banners", "actions")
        native["display_state"] = _review_display_data({
            key: raw["display_state"][key] for key in display_fields
            if key in raw["display_state"]})
    return {**projected, "native": native}


def install_handover_review(app, controller, runtime):
    def can_review(session, scope):
        auth = runtime.auth_manager
        return (session and not session.get("impersonation") and session.get("role") != "guest"
                and "handover" in allowed_modules(auth, session) and auth.scope_allowed(session, scope))

    async def review_for_request(scope, request, *, frame=False):
        session = controller._current_session(request)
        if session is None:
            return (render_frame(scope, {"status": "forbidden"}, status_code=401) if frame else
                    controller._auth_required_response())
        if scope not in LABELS:
            return (render_frame(scope, {"status": "unconfigured"}, status_code=404) if frame else
                    JSONResponse({"ok": False, "error": "未知的审核楼栋。"}, status_code=404, headers=NO_STORE))

        def denied():
            if frame:
                return render_frame(scope, {"status": "forbidden"}, status_code=403)
            return JSONResponse({"ok": False, "error": "当前账号没有该楼栋的审核查看权限。"},
                                status_code=403, headers=NO_STORE)

        if not can_review(session, scope):
            return denied()
        configured = runtime.service.get_handover_links()["links"].get(scope)
        version = None
        if not original_url(scope, configured):
            data = {"scope": scope, "status": "unconfigured"}
        else:
            try:
                if frame:
                    data, version = await asyncio.wait_for(asyncio.gather(
                        asyncio.to_thread(read_native_review, scope),
                        asyncio.to_thread(source_version, scope)), timeout=TIMEOUT)
                else:
                    data = await asyncio.wait_for(asyncio.to_thread(read_upstream, scope), timeout=TIMEOUT)
            except (TimeoutError, OSError, ValueError, RecursionError, http.client.HTTPException):
                data = {"scope": scope, "status": "unavailable"}
            with request_profile_read(None):
                current = controller._current_session(request)
                if current is None:
                    return (render_frame(scope, {"status": "forbidden"}, status_code=401) if frame else
                            controller._auth_required_response())
                if ((current.get("user") or {}).get("open_id") != (session.get("user") or {}).get("open_id")
                        or not can_review(current, scope)):
                    return denied()
            if not original_url(scope, runtime.service.get_handover_links()["links"].get(scope)):
                data = {"scope": scope, "status": "unconfigured"}
                version = None
        if frame:
            return render_frame(scope, data, version)
        return JSONResponse({"ok": True, "data": data}, headers=NO_STORE)

    @app.get(API_PREFIX + "{scope}")
    async def handover_review(scope: str, request: Request):
        return await review_for_request(scope, request)

    @app.get(FRAME_PATH + "{code}")
    async def handover_review_frame(code: str, request: Request):
        return await review_for_request(code.upper(), request, frame=True)

    install_frame_assets(app)
