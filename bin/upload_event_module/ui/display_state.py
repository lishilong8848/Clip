import re

from ..config import (
    ALI_LEVEL_HIGH,
    ALI_LEVEL_LOW,
    ALI_LEVEL_MEDIUM,
    ALI_LEVEL_ULTRA_LOW,
    EVENT_LEVEL_OPTIONS,
    EVENT_LEVEL_UPGRADE_I3_TO_I1,
    EVENT_LEVEL_UPGRADE_I3_TO_I2,
    LEVEL_E0,
    LEVEL_I1,
    LEVEL_I2,
    LEVEL_I3,
    OPTION_SLASH,
)
from ..core.parser import extract_event_info
from ..core.notice_titles import canonical_notice_title, record_notice_buildings
from lan_bitable_template_portal.identity_utils import canonical_target_record_id


_TITLE_PATTERNS = (
    re.compile(r"【标题】(.*?)(?=【|$)", re.DOTALL),
    re.compile(r"【名称】(.*?)(?=【|$)", re.DOTALL),
)
_SECTION_PATTERN_TEMPLATE = r"【{label}】(.*?)(?=【|$)"
_LEVEL_LOCK_NOTICE_TYPES = {"变更通告", "事件通告"}
_TRANSIENT_UPLOAD_FIELDS = {
    "_upload_in_progress",
    "_upload_pending_dialog",
    "_upload_started_monotonic",
    "_last_upload_error",
    "_pending_upload_hash",
    "_upload_operation_id",
    "_queued_after_upload",
    "_queued_action",
    "_queued_upload_requested",
    "_upload_verification_pending",
    "_event_inflight_retry_snapshot",
}


def _clean_text(value) -> str:
    return str(value or "").replace("\r\n", "\n").replace("\r", "\n").strip()


def _recover_notice_text_from_log_preview(text: str) -> str:
    clean_text = _clean_text(text)
    if not clean_text:
        return ""
    if extract_event_info(clean_text):
        return clean_text
    for line in clean_text.splitlines():
        candidate_line = str(line or "").strip()
        if "text=【" not in candidate_line:
            continue
        candidate = candidate_line.split("text=", 1)[-1].strip()
        if extract_event_info(candidate):
            return candidate
    return clean_text


def _extract_section(text: str, label: str) -> str:
    clean_text = _clean_text(text)
    if not clean_text:
        return ""
    pattern = re.compile(
        _SECTION_PATTERN_TEMPLATE.format(label=re.escape(label)),
        re.DOTALL,
    )
    match = pattern.search(clean_text)
    if not match:
        return ""
    return str(match.group(1) or "").strip()


def _fallback_title_from_text(text: str) -> str:
    clean_text = _clean_text(text)
    for pattern in _TITLE_PATTERNS:
        match = pattern.search(clean_text)
        if match:
            title = re.sub(r"\s+", " ", str(match.group(1) or "")).strip()
            if title:
                return title
    first_line = next((line.strip() for line in clean_text.splitlines() if line.strip()), "")
    return first_line


def _build_preview_text(text: str, limit: int = 40) -> str:
    preview = re.sub(r"\s+", " ", _clean_text(text))
    if len(preview) <= limit:
        return preview
    return preview[:limit] + "..."


def _event_text_from_structured_data(data: dict) -> str:
    if str(data.get("notice_type") or "").strip() != "事件通告":
        return ""
    title = _clean_text(
        data.get("title")
        or data.get("content")
        or data.get("alarm_desc")
    )
    if not title:
        return ""
    status = _clean_text(data.get("status"))
    if canonical_target_record_id(data) and not data.get("_is_placeholder_record"):
        status = "更新"
    elif status in {"", "开始", "发起"}:
        status = "新增"
    time_str = _clean_text(data.get("time_str") or data.get("start_time"))
    if "T" in time_str:
        time_str = time_str.replace("T", " ", 1)
    source = _clean_text(data.get("event_source") or data.get("source"))
    summary = _clean_text(
        data.get("content")
        or data.get("alarm_desc")
        or title
    )
    return "\n".join(
        (
            f"【事件通告】状态：{status}",
            f"【标题】{title}",
            f"【来源】{source}",
            f"【时间】{time_str}",
            f"【概述】{summary}",
            f"【影响】{_clean_text(data.get('impact'))}",
            f"【进展】{_clean_text(data.get('progress'))}",
        )
    )


def notice_supports_level_lock(notice_type: str) -> bool:
    return str(notice_type or "").strip() in _LEVEL_LOCK_NOTICE_TYPES


def detect_level_from_notice_text(notice_type: str, text: str) -> str:
    notice_type = str(notice_type or "").strip()
    raw_text = _clean_text(text)
    if not raw_text or not notice_supports_level_lock(notice_type):
        return ""

    if notice_type == "变更通告":
        raw = _extract_section(raw_text, "等级")
        if ALI_LEVEL_ULTRA_LOW in raw:
            return LEVEL_I3
        if ALI_LEVEL_LOW in raw:
            return LEVEL_I3
        if ALI_LEVEL_MEDIUM in raw:
            return LEVEL_I2
        if ALI_LEVEL_HIGH in raw:
            return LEVEL_I1
        return ""

    title = _extract_section(raw_text, "标题") or raw_text
    title_upper = title.upper()
    if re.search(rf"{LEVEL_I3}\s*[→>\\-]\s*{LEVEL_I2}", title_upper):
        return EVENT_LEVEL_UPGRADE_I3_TO_I2
    if re.search(rf"{LEVEL_I3}\s*[→>\\-]\s*{LEVEL_I1}", title_upper):
        return EVENT_LEVEL_UPGRADE_I3_TO_I1
    for option in EVENT_LEVEL_OPTIONS:
        if option == OPTION_SLASH:
            continue
        if option in title_upper:
            return option
    return ""


def normalize_active_item_data(data_dict: dict | None) -> dict:
    if not isinstance(data_dict, dict):
        return {}

    normalized = dict(data_dict)
    normalized.pop("need_upload_first", None)
    raw_text = _recover_notice_text_from_log_preview(normalized.get("text"))
    if not raw_text:
        raw_text = _event_text_from_structured_data(normalized)
    normalized["text"] = raw_text
    normalized.pop("title", None)

    if not raw_text:
        return normalized

    info = extract_event_info(raw_text) or {}
    cleaned_text = _clean_text(info.get("content") or raw_text)
    normalized["text"] = cleaned_text

    notice_type = str(info.get("notice_type") or "").strip()
    if notice_type:
        normalized["notice_type"] = notice_type
    status = str(info.get("status") or "").strip()
    if status:
        normalized["status"] = status

    level_locked = bool(normalized.get("level_locked"))
    if level_locked:
        normalized["level_locked"] = True
        locked_level = str(normalized.get("level") or "").strip()
        if locked_level:
            normalized["level"] = locked_level
        else:
            normalized.pop("level", None)
    else:
        normalized.pop("level_locked", None)
        level = info.get("level")
        if level:
            normalized["level"] = level

    source = str(info.get("source") or "").strip()
    if source:
        normalized["source"] = source
    else:
        normalized.pop("source", None)

    time_str = str(info.get("time_str") or "").strip()
    if time_str:
        normalized["time_str"] = time_str
    else:
        normalized.pop("time_str", None)

    binding_state = str(normalized.get("record_binding_state") or "").strip().lower()
    if normalized.get("_is_placeholder_record"):
        normalized["record_binding_state"] = "placeholder"
        normalized.pop("record_binding_error", None)
    elif binding_state == "conflicted":
        normalized["record_binding_state"] = "conflicted"
        binding_error = str(normalized.get("record_binding_error") or "").strip()
        normalized["record_binding_error"] = binding_error or "Record ID 冲突"
    elif str(normalized.get("record_id") or "").strip():
        normalized["record_binding_state"] = "bound"
        normalized.pop("record_binding_error", None)
    else:
        normalized["record_binding_state"] = "placeholder"
        normalized.pop("record_binding_error", None)

    return normalized


def persistent_active_item_data(data_dict: dict | None) -> dict:
    """Return an active-item snapshot that is safe to persist.

    Upload progress and transient errors only describe the current Qt process.
    Event operation IDs are retained as idempotency keys so a restart cannot
    turn an uncertain result into a second remote write.
    """
    normalized = normalize_active_item_data(data_dict)
    inflight_snapshot = normalized.get("_event_inflight_retry_snapshot")
    if (
        bool(normalized.get("_queued_after_upload"))
        and isinstance(inflight_snapshot, dict)
        and str(normalized.get("notice_type") or "").strip() == "事件通告"
    ):
        inflight = normalize_active_item_data(inflight_snapshot)
        if normalized.get("_event_delivery_pending"):
            for key in ("_event_delivery_pending", "_event_wait_job_id", "_upload_operation_id"):
                if normalized.get(key):
                    inflight[key] = normalized[key]
        normalized = inflight
    if (
        normalized.get("notice_type") == "事件通告"
        and normalized.get("_upload_pending_dialog")
        and not normalized.get("_remote_written_pending_verification")
        and not normalized.get("_event_wait_job_id")
    ):
        # A confirmation dialog reserves a local ID before any command is sent.
        normalized.pop("_upload_operation_id", None)
        normalized["_has_unuploaded_changes"] = True
    event_operation_id = str(normalized.get("_upload_operation_id") or "").strip()
    preserve_event_operation = bool(
        event_operation_id
        and str(normalized.get("notice_type") or "").strip() == "事件通告"
    )
    if preserve_event_operation and not normalized.get("_event_delivery_pending"):
        normalized["_remote_written_pending_verification"] = True
        retry_action = str(
            normalized.get("_remote_written_retry_action") or ""
        ).strip().lower()
        if retry_action not in {"upload", "update", "end"}:
            info = extract_event_info(normalized.get("text", "")) or {}
            if str(info.get("status") or "").strip() == "结束":
                retry_action = "end"
            elif bool(normalized.get("_is_placeholder_record", True)):
                retry_action = "upload"
            else:
                retry_action = "update"
        normalized["_remote_written_retry_action"] = retry_action
        normalized["_has_unuploaded_changes"] = True
    for field in _TRANSIENT_UPLOAD_FIELDS:
        if field == "_upload_operation_id" and preserve_event_operation:
            continue
        normalized.pop(field, None)
    return normalized


def _build_record_binding_subtitle(normalized: dict) -> str:
    binding_error = str(normalized.get("record_binding_error") or "").strip()
    if not binding_error:
        return "Record ID 冲突"
    if "多维记录不存在" in binding_error or "已失效" in binding_error:
        return "多维中记录不存在"
    return "Record ID 冲突"


def build_notice_display_snapshot(data_dict: dict | None) -> dict:
    normalized = normalize_active_item_data(data_dict)
    text = normalized.get("text", "")
    info = extract_event_info(text) or {}

    title = str(info.get("title") or "").strip()
    if not title:
        title = _fallback_title_from_text(text)
    title = re.sub(r"\s+", " ", title).strip()

    notice_type = str(info.get("notice_type") or normalized.get("notice_type") or "").strip()
    if notice_type and notice_type != "事件通告" and canonical_target_record_id(normalized):
        title = canonical_notice_title(title, record_notice_buildings(normalized))
    source = str(info.get("source") or normalized.get("source") or "").strip()
    time_str = str(info.get("time_str") or normalized.get("time_str") or "").strip()

    if notice_type == "事件通告":
        subtitle_parts = [part for part in (source, time_str) if part]
        subtitle = " | ".join(subtitle_parts) if subtitle_parts else _build_preview_text(text, 40)
    else:
        subtitle = _build_preview_text(text, 40)

    if normalized.get("record_binding_state") == "conflicted":
        conflict_subtitle = _build_record_binding_subtitle(normalized)
        subtitle = f"{subtitle} | {conflict_subtitle}" if subtitle else conflict_subtitle

    if str(normalized.get("routing_state") or "").strip().lower() == "conflicted":
        subtitle = f"{subtitle} | 条目路由冲突" if subtitle else "条目路由冲突"

    if normalized.get("auto_alarm"):
        count = normalized.get('auto_count', 1)
        repeat = f" · 累计{count}次" if isinstance(count, int) and count > 1 else ""
        subtitle = f"自动首报 · 钉钉{normalized.get('auto_delivery') or '待核对'}{repeat} | {subtitle}"
    elif normalized.get("lan_created_from_portal"):
        subtitle = f"{subtitle} | 网页工作台" if subtitle else "网页工作台"

    return {
        "title": title,
        "subtitle": subtitle,
        "text": text,
        "notice_type": notice_type,
        "source": source,
        "time_str": time_str,
    }

