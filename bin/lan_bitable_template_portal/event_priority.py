"""Event notices take priority; waiting is a persisted state, not an upload."""
import copy
from datetime import datetime, timedelta, timezone
import hmac
import json
import re
import secrets
import threading
import time

from upload_event_module.core.parser import extract_event_info, is_notice_confirmed_ended
from .identity_utils import canonical_target_record_id, is_local_record_id

NAMESPACE = "notice_event_priority"
WAITING = "event_waiting"
STATE_LOCK = threading.RLock()
CONFIRMATION_KEY = secrets.token_bytes(32)


def is_event(payload):
    return (payload.get("notice_type") == "事件通告"
            or (payload.get("work_type") or payload.get("lan_work_type")) == "event")


def event_key(payload):
    return canonical_target_record_id(payload) or str(payload.get("active_item_id") or "")


def summary(payload):
    info = extract_event_info(str(payload.get("text") or "")) or {}
    sections = dict(re.findall(r"【([^】]+)】\s*([^【]*)", str(payload.get("text") or "")))
    buildings = payload.get("building_codes") or payload.get("buildings") or info.get("buildings") or []
    if isinstance(buildings, str):
        buildings = [buildings]
    scopes = [str(value).replace("楼", "").replace("站", "").strip().upper() for value in buildings]
    return {
        "building_codes": scopes,
        "building": "、".join(f"{value}站" if value == "110" else f"{value}楼" for value in scopes) or "相关楼栋",
        "title": str(payload.get("title") or info.get("title") or "事件通告"),
        "occurrence_time": str(payload.get("time_str") or payload.get("occurrence_time") or info.get("time_str") or sections.get("事件发生时间") or "待核对").strip(),
        "source": str(payload.get("event_source") or payload.get("source") or info.get("source") or "待核对"),
        "level": str(payload.get("level") or info.get("level") or "待核对"),
        "progress": str(payload.get("progress") or sections.get("当前进度") or sections.get("进展") or sections.get("进度") or "待核对").strip(),
    }


def record_result(store, payload, action, target=""):
    with STATE_LOCK:
        _record_result(store, payload, action, target)


def _record_result(store, payload, action, target):
    if not is_event(payload):
        return
    payload = {**payload, **({"target_record_id": target} if target else {})}
    key = event_key(payload)
    if not key or is_local_record_id(key):
        return
    previous = store.get_document(NAMESPACE, key) or {}
    store.put_document(NAMESPACE, key, {
        "state": "ended" if action in {"end", "delete", "remove"} else "active",
        "active_item_id": str(payload.get("active_item_id") or previous.get("active_item_id") or ""),
        "target_record_id": key,
        "first_uploaded_at": previous.get("first_uploaded_at") or payload.get("last_remote_write_at") or time.time(),
        "first_delivered_at": previous.get("first_delivered_at"),
        "summary": summary(payload),
        "updated_at": time.time(),
    })


def blockers(store, *, uploaded_only=False):
    with STATE_LOCK:
        return _blockers(store, uploaded_only=uploaded_only)


def _blockers(store, *, uploaded_only=False):
    # A real ID alone is not proof of an upload (the user can bind one manually).
    rows = [row for row in store.list_qt_active_items(include_deleted=False)
            if is_event(row.get("payload") or row)]
    documents = {row["key"]: row["payload"] for row in store.list_documents(NAMESPACE)}
    qt_delivered = {doc["active_item_id"]: key for key, doc in documents.items()
                    if doc.get("qt_event_id") and doc.get("active_item_id") and doc.get("state") != "linked"}
    live = {}
    for row in rows:
        payload = row.get("payload") or row
        if is_notice_confirmed_ended(payload):
            continue
        key = event_key(payload)
        delivered_key = qt_delivered.get(str(payload.get("active_item_id") or row.get("active_item_id") or ""))
        if delivered_key and key not in documents:
            continue
        if not key or is_local_record_id(key):
            continue
        live[key] = payload
        if key not in documents:
            stamp = _verified_upload_at(store, key, payload)
            if stamp:
                record_result(store, {**payload, "last_remote_write_at": stamp}, "update", key)
                documents[key] = store.get_document(NAMESPACE, key)
    active = []
    for key, doc in documents.items():
        target = doc.get("target_record_id")
        if doc.get("state") != "active":
            continue
        if not uploaded_only:
            if key in live and not doc.get("qt_event_id"):
                active.append(summary(live[key]))
            else:
                active.append(copy.deepcopy(doc["summary"]))
            continue
        if not target or is_local_record_id(target):
            continue
        uploaded = doc.get("first_uploaded_at")
        delivered = doc.get("first_delivered_at")
        if not uploaded and doc.get("web_event_id"):
            from .event_notice_delivery import NS
            web = store.get_document(NS, doc["web_event_id"]) or {}
            if web.get("target_record_id") == target and web.get("sync_revision", 0) > 0:
                uploaded = web.get("first_uploaded_at") or web.get("last_sync_attempt") or web.get("updated_at")
                delivered = web.get("first_sent_at") or web.get("first_delivery_at") or delivered
        if not uploaded and doc.get("qt_event_id"):
            from .qt_event_delivery import EVENTS, OPERATIONS
            qt = store.get_document(EVENTS, doc["qt_event_id"]) or {}
            operation = store.get_document(OPERATIONS, qt.get("last_archive_operation") or "") or {}
            if qt.get("target_record_id") == target and operation.get("archive_state") == "synced":
                uploaded = operation.get("updated_at")
                delivered = qt.get("first_delivered_at") or delivered
        if not uploaded:
            uploaded = _verified_upload_at(store, target, live.get(key) or {})
        if uploaded:
            # The live Qt row can already contain the next unsent draft.
            active.append({**copy.deepcopy(doc["summary"]), "target_record_id": target,
                           "sent_at": delivered, "uploaded_at": uploaded})
    return active


def _verified_upload_at(store, target, payload):
    if payload.get("last_remote_write_at"):
        return payload["last_remote_write_at"]
    for operation in store.list_notice_remote_operations_for_target(target):
        result = operation.get("result") or {}
        if (operation.get("operation_type") in {"start", "update", "upload"}
                and result.get("remote_verified") and result.get("local_projection_completed")):
            return operation.get("updated_at") or operation.get("created_at") or time.time()
    return None


def _time_text(value):
    try:
        return datetime.fromtimestamp(float(value), timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M:%S")
    except (OSError, OverflowError, TypeError, ValueError):
        return "待核对"


def wait_message(events, hidden=False):
    lines = [f"当前 {event['building']}事件：{event['title']}\n发生时间：{event['occurrence_time']}；"
             f"事件来源：{event['source']}；级别：{event['level']}；当前进度：{event['progress']}。"
             for event in events]
    if hidden:
        lines.append("另有无权查看详情的事件正在处理中。")
    lines.append("当前通告已排队，将在所有已上传事件结束或删除后自动发送。")
    buildings = "、".join(dict.fromkeys(event["building"] for event in events)) or "相关楼栋"
    lines.append(f"提醒：{buildings}发生事件，钉钉群中不要发送其它非事件通告，保证事件通告可读性。")
    return "\n\n".join(lines)


def public_job(job, auth, session):
    result = copy.deepcopy(job)
    wait = result.get("event_wait")
    if not isinstance(wait, dict):
        return result
    events = wait.get("events") or []
    visible = visible_events(events, auth, session)
    wait["events"] = visible
    wait["message"] = wait_message(visible, len(visible) != len(events))
    return result


def visible_events(events, auth, session):
    from .module_access import allowed_modules
    admin = auth.is_admin(session)
    can_read = admin or "event" in allowed_modules(auth, session)
    return [event for event in events if admin or (can_read and event.get("building_codes")
        and all(auth.scope_allowed(session, scope) for scope in event["building_codes"]))]


def send_confirmation(store, auth, session, request, provided):
    events = blockers(store, uploaded_only=True)
    if not events:
        return None
    confirmed_events = sorted(
        (event["target_record_id"], event["building"], event["title"], event["occurrence_time"],
         _time_text(event["sent_at"] or event["uploaded_at"]), bool(event["sent_at"]))
        for event in events
    )
    marker = json.dumps([request.get("operation_id"), request.get("action"), request.get("scope"),
                         request.get("_auth_open_id"), confirmed_events], ensure_ascii=False)
    confirmation = hmac.digest(CONFIRMATION_KEY, marker.encode(), "sha256").hex()
    if provided == confirmation:
        return None
    visible = visible_events(events, auth, session) if session is not None else events
    details = [
        f"{event['building']} · {event['title']}｜发送时间：{_time_text(event['sent_at'])}"
        if event["sent_at"] else
        f"{event['building']} · {event['title']}｜发送时间待核对，上传时间：{_time_text(event['uploaded_at'])}"
        for event in visible
    ]
    if len(visible) < len(events):
        details.append(f"另有 {len(events) - len(visible)} 起事件正在处理中。")
    return {"kind": "active_events", "confirmation": confirmation, "events": details}


def delivery_waits_for_event(store, operation_id):
    if operation_id.startswith("notice_action:"):
        from .portal_service import STATE_NS_ACTION_JOB
        job = store.get_document(STATE_NS_ACTION_JOB, operation_id.removeprefix("notice_action:")) or {}
        if (job.get("request") or {}).get("_event_send_choice_checked"):
            return False
    return bool(blockers(store))


def plan_wait_message(plan):
    if plan.get("status") not in {"running", "submitted"}:
        return ""
    for result in reversed(plan.get("results") or []):
        job = result.get("job_result") or result
        job = job.get("_raw", job.get("data")) or {}
        if (job.get("phase") or job.get("initial_phase")) == WAITING:
            return str((job.get("event_wait") or {}).get("message") or "已排队，等待事件结束后自动发送。")
    return ""
