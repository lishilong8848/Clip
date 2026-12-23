import json
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.responses import JSONResponse

from lan_bitable_template_portal import handover_review_read as review
from lan_bitable_template_portal import handover_review_frame as frame
from public_access.ingress import MARKER, PublicGuard


BATCH = {"duty_date": "2026-12-02", "duty_shift": "night"}
REGISTERED = "http://192.168.224.122:18765/handover/review/b"


@pytest.mark.parametrize("scope", list("ABCDE"))
def test_template_document(scope):
    payload = {
        "ok": True, "building": scope + "楼", "session": {**BATCH, "building": scope + "楼", "output_file": "private.xlsx"},
        "review_context": BATCH, "shared_blocks": {"other": "FORBIDDEN"}, "document": {
            "title": "交接班记录",
            "fixed_blocks": [{"title": "班次", "fields": [{"label": "交班", "value": "李值班"},
                                                          {"label": "密码", "value": "FORBIDDEN"}]}],
            "sections": [{"name": "事件", "columns": [{"key": "A", "label": "记录"}, {"key": "B", "label": "次数"}],
                          "rows": [{"cells": {"A": "记录 [含地址] https://internal.invalid/token", "B": 0, "I": "FORBIDDEN"}},
                                   {"is_placeholder_row": True, "cells": {"A": "FORBIDDEN"}}]}],
            "footer_blocks": [{"title": "交接确认", "columns": [{"key": "A", "label": "工具"}],
                               "rows": [{"cells": {"A": "对讲机"}}]}],
        },
    }
    view = review.project_review(scope, payload)
    assert view["status"] == "ready" and view["batch"] == {"date": BATCH["duty_date"], "shift": "night"}
    assert [table["rows"] for table in view["tables"]] == [
        [["交班", "李值班"]], [["记录 [含地址] 〔链接已略〕", "0"]], [["对讲机"]],
    ]
    assert all(term not in str(view) for term in ["FORBIDDEN", "private.xlsx", "internal.invalid"])
    payload["document_omitted"] = True
    assert review.project_review(scope, payload)["status"] == "pending"
    payload["session"]["building"] = "H楼"
    with pytest.raises(ValueError):
        review.project_review(scope, payload)


def test_h_payload_excludes_campus_and_directories():
    payload = {
        "ok": True, "building": "H楼", "batch": BATCH,
        "selection": {**BATCH, "current_people_text": "甲", "options": ["DIRECTORY_ONLY"]},
        "duty_focus": {"date_text": BATCH["duty_date"], "shift": BATCH["duty_shift"],
                       "rows": [{"building": "A楼", "text": "OTHER_BUILDING"}],
                       "check_items": [{"row": 19, "label": "室外温度"}], "checks": {"19": "0"}},
        "operating_readings": {"values": {"B7": "0", "Z9": "OTHER_DATA"}},
        "sections": {"事件": [{"cells": {"A": "H楼记录"}}]},
        "section_schema": [{"name": "事件", "columns": [{"key": "A", "label": "描述"}]}],
        "training_rows": [{"cells": {"B": "巡检培训", "D": "20:00"}}],
    }
    view = review.project_review("H", payload)
    assert [table["title"] for table in view["tables"]] == ["交接人员", "运行数据", "事件", "培训管理", "值班关注点"]
    assert view["tables"][1]["rows"] == [["UPS-1 负载率（%）", "0"]]
    assert all(term not in str(view) for term in ["OTHER_BUILDING", "OTHER_DATA", "DIRECTORY_ONLY"])
    assert view["tables"][-1]["rows"] == [["室外温度", "0"]]


def test_current_batch_keeps_operating_tables_and_merged_signoff():
    document = {
        "capacity_room_inputs": {"rows": [{"label": "M1包间", "total_cabinets": 100, "aircon_started": 0}]},
        "cooling_pump_pressures": {
            "rows": [{"unit_label": "1#冷却泵", "outlet_pressure": 1.8, "mode_text": "制冷"}],
            "primary_rows": [{"unit_label": "1#一次泵", "frequency": 50}],
            "secondary_rows": [{"unit_label": "1#二次泵", "inlet_pressure": 0}],
            "tanks": {"east": {"temperature": 10}},
        },
        "footer_blocks": [{"type": "readonly_grid", "title": "交接确认签字区", "rows": [
            {"cells": [{"column": "A", "value": "审核人", "colspan": 3}, {"column": "D", "value": "李值班"},
                       {"column": "F", "value": "签名图 https://private.example/image"}]},
        ]}],
    }
    payload = {"ok": True, "building": "A楼", "session": {**BATCH, "confirmed": True}, "document": document,
               "shared_blocks": {"substation_110kv": {"batch_key": "2026-12-02|night",
                                                     "rows": [{"label": "主进线", "current": 0}]}}}
    view = review.project_review("A", payload)
    assert view["review_stage"] == "已确认"
    tables = {table["title"]: table["rows"] for table in view["tables"]}
    assert tables == {
        "包间机柜与空调": [["M1包间", "100", "", "0"]],
        "冷却泵与冷却塔": [["", "1#冷却泵", "", "1.8", "制冷", ""]],
        "一次泵压力": [["", "1#一次泵", "", "", "50", ""]],
        "二次泵压力": [["", "1#二次泵", "0", "", ""]],
        "蓄冷罐": [["东区", "10", ""]],
        "本班共享 110 kV 数据": [["主进线", "", "0", "", "", ""]],
        "交接确认签字区": [["审核人　李值班"]],
    }
    payload["shared_blocks"]["substation_110kv"]["batch_key"] = "2026-12-02|day"
    assert all(table["title"] != "本班共享 110 kV 数据" for table in review.project_review("A", payload)["tables"])


def test_station_has_own_upload_rows_and_validates_duty():
    upload = {**BATCH, "stored_path": "private.xlsx",
              "parsed_110kv_rows": [{"label": "进线", "current": 0}, {"label": "仅有回路名"}],
              "parsed_main_transformer_rows": [{"transformer_name": "1# 主变", "oil_temp": 55}]}
    payload = {"ok": True, "batch": BATCH, "upload": upload, "cloud_batch": {"token": "FORBIDDEN"}}
    view = review.project_review("110", payload)
    assert len(view["tables"]) == 2
    assert view["tables"][0]["rows"] == [["进线", "", "0", "", "", ""]]
    assert view["tables"][1]["rows"][0][5] == "55"
    assert "private.xlsx" not in str(view) and "FORBIDDEN" not in str(view)
    upload["duty_shift"] = "day"
    with pytest.raises(ValueError):
        review.project_review("110", payload)
    payload["upload"] = {**BATCH, "parsed_110kv_rows": [], "parsed_main_transformer_rows": []}
    assert review.project_review("110", payload)["status"] == "empty"
    payload["upload"].update(status="parsed", cloud_sync={"status": "failed", "error": "PRIVATE"})
    assert review.project_review("110", payload)["tables"] == [
        {"title": "文件和同步状态", "columns": ["项目", "内容"], "rows": [["审核数据", "已解析"], ["班次附件", "同步失败"]]},
    ]


@pytest.fixture
def auth(monkeypatch):
    def scope_allowed(session, scope):
        return scope in session.get("scopes", ())

    def filter_links(payload, session):
        return {"links": {scope: value for scope, value in payload["links"].items() if scope_allowed(session, scope)}}

    monkeypatch.setattr(review, "allowed_modules", lambda _, session: session.get("modules", ()))
    return SimpleNamespace(scope_allowed=scope_allowed, filter_handover_links=filter_links,
                           is_admin=lambda session: session.get("role") == "admin")


def test_links_separate_config_from_review(auth):
    service = SimpleNamespace(get_handover_links=lambda: {"links": {"A": REGISTERED, "B": review.ORIGIN + "/other"}})
    reviewer = {"scopes": ["A", "B"], "modules": ["handover"]}
    config = {"scopes": ["A", "B"], "modules": ["handover_settings"], "role": "admin"}
    assert review.links_for_request(auth, service, reviewer)["links"] == {"A": review.ORIGIN + "/handover/review/a", "B": ""}
    assert review.links_for_request(auth, service, reviewer, config_view=True) is None
    assert review.links_for_request(auth, service, config) is None
    assert review.links_for_request(auth, service, config, config_view=True)["links"]["A"] == REGISTERED
    assert not review.original_url("A", "http://user:pass@192.168.224.157:18765/handover/review/a")


def test_public_route_authorizes_before_upstream_and_never_writes(auth, monkeypatch):
    sessions = {
        "review": {"user": {"open_id": "fixture"}, "modules": ["handover"], "scopes": ["A", "H", "110"]},
        "config": {"modules": ["handover_settings"], "scopes": ["A"], "role": "admin"},
        "impersonated": {"modules": ["handover"], "scopes": ["A"], "impersonation": {"active": True}},
        "removed": {"user": {"open_id": "fixture"}, "modules": ["handover"], "scopes": ["A"]},
    }
    calls = []

    def upstream(scope):
        calls.append(scope)
        if scope == "H":
            raise OSError("PRIVATE_FAILURE_MESSAGE")
        if scope == "110":
            sessions["review"] = sessions["removed"]
        return {"scope": scope, "status": "pending"}

    monkeypatch.setattr(review, "read_upstream", upstream)
    app = FastAPI()
    controller = SimpleNamespace(_current_session=lambda req: sessions.get(req.cookies.get("session")),
                                 _auth_required_response=lambda: JSONResponse({"ok": False}, status_code=401))
    service = SimpleNamespace(get_handover_links=lambda: {"links": {"A": REGISTERED, "H": REGISTERED, "110": REGISTERED}})
    review.install_handover_review(app, controller, SimpleNamespace(auth_manager=auth, service=service))
    guard = PublicGuard(app, "fixture", SimpleNamespace(origin="https://portal.test"), controller._current_session)
    client = TestClient(guard, base_url="https://portal.test", client=("127.0.0.1", 12345),
                        headers={MARKER.decode(): "fixture"})
    api = "/api/handover/review/"

    def get(scope, session="review"):
        return client.get(api + scope, headers={"Cookie": f"session={session}"})

    assert get("A", "").status_code == 401
    assert get("A", "config").status_code == 403
    assert get("A", "impersonated").status_code == 403
    assert get("B").status_code == 403
    assert get("ALL").status_code == 404
    assert client.post(api + "A", headers={"Cookie": "session=review"}).status_code == 404
    assert calls == []
    result = get("A?url=https://outside.invalid/&scope=B&client_id=spoof")
    assert result.status_code == 200
    assert result.headers["cache-control"] == "private, no-store"
    assert result.json()["data"] == {"scope": "A", "status": "pending"}
    assert get("H").json()["data"] == {"scope": "H", "status": "unavailable"}
    assert get("110").status_code == 403
    assert calls == ["A", "H", "110"]


def test_embedded_review_keeps_public_and_local_building_permissions(auth, monkeypatch):
    requests = []
    session = {"user": {"open_id": "fixture"}, "modules": ["handover"], "scopes": ["A"]}

    def upstream(scope):
        requests.append(scope)
        return {"scope": scope, "status": "ready", "title": "交接记录",
                "batch": {"date": "2026-12-03", "shift": "day"},
                "tables": [{"title": "工作交接", "columns": ["备注"], "rows": [["</script>本楼内容"]]}]}

    monkeypatch.setattr(review, "read_upstream", upstream)
    monkeypatch.setattr(review, "read_native_review", upstream)
    monkeypatch.setattr(review, "source_version", lambda _: "20261203091500")
    monkeypatch.setattr(frame, "_versioned_asset", lambda *args: b"export const fixture = true;")
    app = FastAPI()
    controller = SimpleNamespace(_current_session=lambda request: session if request.cookies.get("session") else None)
    service = SimpleNamespace(get_handover_links=lambda: {"links": {"A": REGISTERED, "B": REGISTERED}})
    review.install_handover_review(app, controller, SimpleNamespace(auth_manager=auth, service=service))
    guard = PublicGuard(app, "fixture", SimpleNamespace(origin="https://portal.test"), controller._current_session)

    for headers in ({}, {MARKER.decode(): "fixture"}):
        client = TestClient(guard, base_url="https://portal.test", client=("127.0.0.1", 12345), headers=headers)
        assert client.get("/handover/review/a").status_code == 401
        cookie = {"Cookie": "session=fixture"}
        assert client.get("/handover/review/b", headers=cookie).status_code == 403
        assert client.post("/handover/review/a", headers=cookie).status_code in (404, 405)
        result = client.get("/handover/review/a?scope=B&duty_date=2020-01-01", headers=cookie)
        assert result.status_code == 200
        assert result.headers["cache-control"] == "private, no-store"
        csp = result.headers["content-security-policy"]
        assert "sandbox allow-scripts" in csp and "allow-same-origin" not in csp and "connect-src 'none'" in csp
        assert r"\u003c/script>本楼内容" in result.text and "</script>本楼内容" not in result.text
        assert "#app .review-header-sticky{position:static}" in result.text
        assert "2026-12-03" in result.text and "2020-01-01" not in result.text
        asset_base = "/assets/handover-review-embed/20261203091500/"
        assert client.get(asset_base + "handover_review_app.js").headers["access-control-allow-origin"] == "null"
        assert client.get(asset_base + "app.js").status_code == 404
    assert requests == ["A", "A"]


def test_fixed_transport_does_not_follow_redirect(monkeypatch):
    calls = []

    class Response:
        status = 302

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

    class Connection:
        def __init__(self, host, port, *, timeout):
            calls.append((host, port, timeout))

        def request(self, method, path, *, headers):
            calls.append((method, path, headers))

        def getresponse(self):
            return Response()

        def close(self):
            calls.append("closed")

    monkeypatch.setattr(review.http.client, "HTTPConnection", Connection)
    with pytest.raises(ValueError):
        review.read_upstream("H")
    assert calls == [("192.168.224.157", 18765, 6),
                     ("GET", "/api/handover/review/station-h/status", {"Accept": "application/json"}), "closed"]


def test_native_frame_preserves_layout_and_waiting_generation(monkeypatch):
    payload = {"ok": True, "building": "A楼", "session": {**BATCH, "session_id": "fixture"},
               "review_context": {**BATCH, "ready": True, "status": "ready"},
               "document": {"title": "审核页", "fixed_blocks": [{"title": "交班", "fields": [
                   {"cell": "B2", "label": "交班人员", "value": "甲"},
                   {"cell": "C2", "label": "密码", "value": "PRIVATE"}]}],
                   "sections": [{"name": "维修跟进", "columns": [{"key": "A", "label": "说明"}],
                                 "rows": [{"cells": {"A": "跟进中", "B": "PRIVATE"}}]}],
                   "footer_blocks": [{"title": "签字", "type": "readonly_grid",
                                      "rows": [{"cells": [{"column": "A", "value": "签字", "colspan": 4}]}]}]}}
    history = {"ok": True, "building": "A楼", "history": {"sessions": [
        {"session_id": "original", "building": "A楼", **BATCH, "has_output_file": True, "output_file": "PRIVATE"},
        {"session_id": "other", "building": "B楼", **BATCH}
    ]}}
    monkeypatch.setattr(review, "read_resource", lambda path, *args, **kwargs: json.dumps(
        history if "/history?" in path else payload).encode())
    result = review.read_native_review("A")
    original = result["native"]["document"]
    assert original["fixed_blocks"][0]["fields"][0]["cell"] == "B2"
    assert original["sections"][0]["rows"][0]["cells"] == {"A": "跟进中"}
    assert original["footer_blocks"][0]["rows"][0]["cells"][0]["colspan"] == 4
    assert [item["session_id"] for item in result["native"]["history"]["sessions"]] == ["original"]
    assert "PRIVATE" not in str(result["native"])
    payload.update(session=None, document={}, review_context={**BATCH, "ready": False,
                   "status": "waiting_generation", "message": "交接班数据尚未生成"})
    pending = review.read_native_review("A")
    assert pending["status"] == "pending"
    assert pending["native"]["session"] is None
    assert pending["native"]["review_context"]["message"] == "交接班数据尚未生成"
    html = frame.render_frame("A", pending, "20261203091500").body.decode()
    assert "handover_review_app.js" in html and "waiting_generation" in html
    assert "lighthouse-handover-height" in html
