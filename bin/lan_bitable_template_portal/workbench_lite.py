# -*- coding: utf-8 -*-
from __future__ import annotations

import datetime as dt
import hashlib
import html
import json
import re
import uuid
from contextlib import suppress
from typing import Any
from urllib.parse import quote, urlencode

from lan_bitable_template_portal.identity_utils import is_local_record_id
from lan_bitable_template_portal.notice_undo_time import undo_time_text
from upload_event_module.services.ali_confirmation import (
    published_maintenance_requires_ali_confirmation,
    requires_ali_confirmation,
)
from upload_event_module.building_normalizer import extract_building_codes
from upload_event_module.core.notice_titles import (
    SCOPED_NOTICE_SITE_PATTERN, NOTICE_SITE_PREFIX, TITLE_BUILDING_PATTERN, TITLE_SCOPE_CONTINUATION,
    canonical_notice_title, notice_title_prefix, record_notice_buildings, validated_notice_title,
)
from upload_event_module.services.handlers.base import notice_field_text
from upload_event_module.services.notice_cycle_warnings import maintenance_cycle_rules, MAINTENANCE_CYCLE_DURATION_PATTERN, MAINTENANCE_CYCLE_DATE_PATTERN


WORK_TYPE_LABELS: dict[str, str] = {
    "maintenance": "维保",
    "change": "变更",
    "repair": "检修",
    "power": "上/下电",
    "polling": "轮巡",
    "adjust": "调整",
}

ALL_WORK_TYPE = "all"
WORK_TYPE_FILTER_LABELS: dict[str, str] = {"event": "事件通告", ALL_WORK_TYPE: "全部", **WORK_TYPE_LABELS}

NOTICE_TYPE_BY_WORK_TYPE: dict[str, str] = {
    "maintenance": "维保通告",
    "change": "变更通告",
    "repair": "设备检修",
    "power": "上电通告",
    "polling": "设备轮巡",
    "adjust": "设备调整",
}

WORK_TYPE_BY_NOTICE_TYPE: dict[str, str] = {
    "维保通告": "maintenance",
    "维护通告": "maintenance",
    "变更通告": "change",
    "设备检修": "repair",
    "检修通告": "repair",
    "上下电通告": "power",
    "上电通告": "power",
    "下电通告": "power",
    "设备轮巡": "polling",
    "轮巡通告": "polling",
    "设备调整": "adjust",
    "调整通告": "adjust",
    "事件通告": "event",
}

ITEM_WORK_TYPE_LABELS: dict[str, str] = {**WORK_TYPE_LABELS, "event": "事件"}

POWER_NOTICE_TYPES = ("上电通告", "下电通告")
SPECIALTY_OPTIONS = ("电气", "暖通", "消防", "弱电")
MAINTENANCE_CYCLE_OPTIONS = ("/", "每月", "每季", "每年", "半年", "每两年", "每三年", "每五年", "冬季保温每日", "非计划性")
EXECUTION_PARTY_OPTIONS = ("", "厂维", "自维")
SITE_PHOTO_REQUIRED_WORK_TYPES = {"maintenance", "change", "repair"}
BINDABLE_TARGET_WORK_TYPES = {"maintenance", "change", "repair", "power", "polling", "adjust"}
BUILDING_SCOPE_CODES = ("110", "A", "B", "C", "D", "E", "H")
BUILDING_FORM_OPTIONS = (
    ("110", "110站"),
    ("A", "A楼"),
    ("B", "B楼"),
    ("C", "C楼"),
    ("D", "D楼"),
    ("E", "E楼"),
    ("H", "H楼"),
)
PENDING_PAGE_SIZE = 24
ONGOING_PAGE_SIZE = 18
LITE_FRAGMENT_NAMES = (
    "subtitle",
    "summary",
    "toolbar",
    "workspace",
    "detail",
)


def extract_workbench_lite_fragments(html_text: str) -> dict[str, str]:
    source = str(html_text or "")
    fragments: dict[str, str] = {}
    for name in LITE_FRAGMENT_NAMES:
        start = f"<!--LITE_FRAGMENT:{name}:START-->"
        end = f"<!--LITE_FRAGMENT:{name}:END-->"
        start_index = source.find(start)
        if start_index < 0:
            continue
        content_start = start_index + len(start)
        end_index = source.find(end, content_start)
        if end_index < 0:
            continue
        fragments[name] = source[content_start:end_index].strip()
    return fragments
REQUIRED_UPLOAD_FIELDS_BY_WORK_TYPE: dict[str, set[str]] = {
    "maintenance": {"title", "start_time", "end_time", "location", "content", "reason", "impact", "progress", "specialty", "maintenance_cycle", "execution_party"},
    "change": {"title", "level", "start_time", "end_time", "location", "content", "reason", "impact", "progress", "specialty", "execution_party"},
    "repair": {
        "title",
        "location",
        "level",
        "specialty",
        "end_time",
        "start_time",
        "repair_device",
        "repair_fault",
        "fault_type",
        "repair_mode",
        "impact",
        "discovery",
        "symptom",
        "reason",
        "solution",
        "progress",
    },
    "power": {"title", "start_time", "end_time", "cabinet", "quantity", "progress", "specialty"},
    "polling": {"title", "start_time", "end_time", "device", "content", "impact", "progress", "specialty"},
    "adjust": {"title", "start_time", "end_time", "location", "content", "reason", "impact", "progress", "specialty"},
}


def _e(value: Any) -> str:
    return html.escape(str(value if value is not None else ""), quote=True)


def _json_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False)


_DRAFT_DOM_KEYS = {
    "action",
    "operation_id",
    "active_item_id",
    "source_record_id",
    "target_record_id",
    "record_id",
    "repair_management_record_id",
    "manual_id",
    "scope",
    "work_type",
    "notice_type",
    "title",
    "building",
    "buildings",
    "specialty",
    "maintenance_cycle",
    "execution_party",
    "level",
    "start_time",
    "end_time",
    "status",
    "site_photo_count",
    "mop_status",
    "name",
    "location",
    "content",
    "reason",
    "impact",
    "progress",
    "repair_device",
    "repair_fault",
    "fault_type",
    "repair_mode",
    "discovery",
    "symptom",
    "solution",
    "spare_parts",
    "fault_time",
    "expected_time",
    "device",
    "cabinet",
    "quantity",
}


def _safe_draft_snapshot(draft: dict[str, Any] | None) -> dict[str, str]:
    if not isinstance(draft, dict):
        return {}
    snapshot: dict[str, str] = {}
    for key in _DRAFT_DOM_KEYS:
        value = draft.get(key)
        if value in (None, ""):
            continue
        if isinstance(value, (list, tuple)):
            text = "、".join(str(item or "") for item in value if str(item or "").strip())
        elif isinstance(value, dict):
            continue
        else:
            text = str(value)
        text = text.strip()
        if text:
            snapshot[key] = text[:800]
    return snapshot


def _safe_draft_json_attr(draft: dict[str, Any] | None) -> str:
    return _json_dumps(_safe_draft_snapshot(draft))


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _page_number(value: Any) -> int:
    return max(1, _to_int(value, 1))


def _page_count(total: int, page_size: int) -> int:
    total = max(0, int(total or 0))
    page_size = max(1, int(page_size or 1))
    return max(1, (total + page_size - 1) // page_size)


def _page_slice(items: list[dict[str, Any]], page: int, page_size: int) -> tuple[list[dict[str, Any]], int, int]:
    total_pages = _page_count(len(items), page_size)
    page = min(max(1, int(page or 1)), total_pages)
    start = (page - 1) * page_size
    return items[start : start + page_size], page, total_pages


def _pagination_controls(
    *,
    label: str,
    page_param: str,
    page: int,
    total_pages: int,
    total: int,
    page_size: int,
    base_params: dict[str, Any],
) -> str:
    if total <= page_size or total_pages <= 1:
        return ""
    page = min(max(1, page), total_pages)
    start = max(1, page - 2)
    end = min(total_pages, page + 2)

    def page_link(target_page: int, text: str, class_name: str = "") -> str:
        params = dict(base_params)
        params[page_param] = target_page
        disabled = target_page == page
        if disabled:
            return f"<span class=\"page-btn current {class_name}\" aria-current=\"page\">{_e(text)}</span>"
        return f"<a class=\"page-btn {class_name}\" href=\"{_e(_query_url('/workbench-lite', **params))}\">{_e(text)}</a>"

    parts = [
        f"<nav class=\"list-pagination\" aria-label=\"{_e(label)}分页\">",
        f"<span class=\"page-summary\">{_e(label)} {total} 条 · 每页 {page_size} 条</span>",
        "<span class=\"page-links\">",
        page_link(max(1, page - 1), "上一页", "prev") if page > 1 else "<span class=\"page-btn disabled\">上一页</span>",
    ]
    if start > 1:
        parts.append(page_link(1, "1"))
        if start > 2:
            parts.append("<span class=\"page-ellipsis\">...</span>")
    for item_page in range(start, end + 1):
        parts.append(page_link(item_page, str(item_page)))
    if end < total_pages:
        if end < total_pages - 1:
            parts.append("<span class=\"page-ellipsis\">...</span>")
        parts.append(page_link(total_pages, str(total_pages)))
    parts.append(
        page_link(min(total_pages, page + 1), "下一页", "next")
        if page < total_pages
        else "<span class=\"page-btn disabled\">下一页</span>"
    )
    parts.extend(["</span>", "</nav>"])
    return "".join(parts)


def _field(record: dict[str, Any], *names: str) -> str:
    fields = record.get("display_fields") if isinstance(record.get("display_fields"), dict) else {}
    for name in names:
        value = fields.get(name)
        text = notice_field_text(value).strip()
        if text:
            return text
    return ""


def _relation_record_ids(record: dict[str, Any], *names: str) -> list[str]:
    raw_fields = (
        record.get("raw_fields")
        if isinstance(record.get("raw_fields"), dict)
        else {}
    )
    display_fields = (
        record.get("display_fields")
        if isinstance(record.get("display_fields"), dict)
        else {}
    )
    result: list[str] = []

    def collect(value: Any) -> None:
        if isinstance(value, dict):
            nested = value.get("record_ids")
            if not isinstance(nested, list):
                nested = value.get("link_record_ids")
            if isinstance(nested, list):
                for item in nested:
                    collect(item)
                return
            collect(
                value.get("record_id")
                or value.get("id")
                or value.get("text")
                or ""
            )
            return
        if isinstance(value, list):
            for item in value:
                collect(item)
            return
        text = str(value or "").strip()
        if not text:
            return
        if text.startswith(("[", "{")):
            try:
                collect(json.loads(text))
                return
            except (TypeError, ValueError, json.JSONDecodeError):
                pass
        for record_id in re.findall(r"\brec[A-Za-z0-9_-]+", text):
            if record_id not in result:
                result.append(record_id)

    for name in names:
        collect(raw_fields.get(name))
        collect(display_fields.get(name))
    return result


def _first(*values: Any) -> str:
    for value in values:
        text = notice_field_text(value).strip()
        if text:
            return text
    return ""


def _work_type(value: Any) -> str:
    text = str(value or "maintenance").strip()
    return text if text in WORK_TYPE_LABELS else "maintenance"


def _view_work_type(value: Any) -> str:
    text = str(value or "maintenance").strip()
    if text == ALL_WORK_TYPE:
        return ALL_WORK_TYPE
    return _work_type(text)


def _item_work_type(item: dict[str, Any] | None) -> str:
    item = item if isinstance(item, dict) else {}
    notice_type = str(item.get("notice_type") or "").strip()
    mapped = WORK_TYPE_BY_NOTICE_TYPE.get(notice_type)
    if mapped:
        return mapped
    raw_work = str(
        item.get("work_type") or item.get("lan_work_type") or ""
    ).strip()
    if raw_work in ITEM_WORK_TYPE_LABELS:
        return raw_work
    text = "\n".join(
        str(item.get(key) or "").strip()
        for key in ("text", "content", "title", "name")
        if str(item.get(key) or "").strip()
    )
    if re.search(r"上电通告|下电通告|上下电通告", text):
        return "power"
    if re.search(r"设备轮巡|轮巡通告", text):
        return "polling"
    if re.search(r"设备调整|调整通告", text):
        return "adjust"
    if re.search(r"设备检修|检修通告", text):
        return "repair"
    if re.search(r"变更通告", text):
        return "change"
    if re.search(r"事件通告", text):
        return "event"
    return "maintenance"


def _remote_target_record_id(item: dict[str, Any] | None) -> str:
    item = item if isinstance(item, dict) else {}
    source_record_id = str(item.get("source_record_id") or "").strip()
    candidate = str(item.get("target_record_id") or "").strip()
    if candidate and not is_local_record_id(candidate):
        return candidate
    candidate = str(item.get("record_id") or "").strip()
    if (
        candidate
        and candidate != source_record_id
        and not is_local_record_id(candidate)
    ):
        return candidate
    return ""


def _record_key(record: dict[str, Any]) -> str:
    return f"{_item_work_type(record)}:{record.get('record_id') or record.get('source_record_id') or ''}"


def _source_id(record: dict[str, Any] | None) -> str:
    if not isinstance(record, dict):
        return ""
    return str(record.get("source_record_id") or record.get("record_id") or "").strip()


def _explicit_source_id(record: dict[str, Any] | None) -> str:
    if not isinstance(record, dict):
        return ""
    return str(record.get("source_record_id") or "").strip()


def _repair_title_candidate(value: Any) -> str:
    if isinstance(value, dict):
        for key in ("text", "name", "value", "title"):
            text = _repair_title_candidate(value.get(key))
            if text:
                return text
        return ""
    if isinstance(value, (list, tuple, set)):
        parts = [_repair_title_candidate(item) for item in value]
        return "、".join(part for part in parts if part)
    text = str(value or "").strip()
    if not text or text in {"-", "--", "—", "暂无", "未填写", "None", "null"}:
        return ""
    if re.fullmatch(r"opt[A-Za-z0-9]{6,}", text):
        return ""
    if re.fullmatch(
        r"EA118[_-]?C01机房(?:110站|[ABCDEH]楼)?检修(?:通告)?",
        text,
        flags=re.I,
    ):
        return ""
    return text


def _record_title(record: dict[str, Any]) -> str:
    work_type = _item_work_type(record)
    text = str(record.get("text") or "").strip()
    text_title = ""
    if text:
        match = re.search(r"【(?:名称|标题)】\s*([^\n\r；;]+)", text)
        if match:
            text_title = match.group(1).strip()
    if work_type == "change":
        title = _first(
            record.get("title"),
            _field(record, "变更简述", "名称", "标题"),
            text_title,
            record.get("record_id"),
        )
        return canonical_notice_title(title, record_notice_buildings(record) or _record_building(record) or ())
    if work_type == "repair":
        fields = (
            record.get("display_fields")
            if isinstance(record.get("display_fields"), dict)
            else {}
        )
        for value in (
            record.get("title"),
            fields.get("检修通告名称"),
            fields.get("名称（标题）"),
            fields.get("检修概述"),
            text_title,
            fields.get("事件描述"),
            fields.get("故障维修原因"),
            fields.get("故障发生现象描述"),
            fields.get("维修名称"),
            fields.get("标题"),
        ):
            candidate = _repair_title_candidate(value)
            if candidate:
                return candidate
        return str(record.get("record_id") or "").strip()
    title = _first(
        record.get("title"),
        _field(record, "维护总项", "名称", "标题", "手动标题"),
        text_title,
        record.get("record_id"),
    )
    return title if work_type == "event" else canonical_notice_title(title)


def _record_display_title(record: dict[str, Any]) -> str:
    """Return a business label without exposing internal identity values."""
    title = str(_record_title(record) or "").strip()
    technical_ids = {
        str(record.get(key) or "").strip()
        for key in (
            "active_item_id",
            "source_record_id",
            "target_record_id",
            "record_id",
        )
        if str(record.get(key) or "").strip()
    }
    title_exposes_identity = any(
        title == technical_id or title.endswith(technical_id)
        for technical_id in technical_ids
    )
    if title and not title_exposes_identity:
        return title if _item_work_type(record) == "event" else canonical_notice_title(
            title, record_notice_buildings(record) or _record_building(record)
        )
    work_type = _item_work_type(record)
    raw_notice_type = str(record.get("notice_type") or "").strip()
    notice_label = (
        raw_notice_type
        if WORK_TYPE_BY_NOTICE_TYPE.get(raw_notice_type) == work_type
        else NOTICE_TYPE_BY_WORK_TYPE.get(work_type, "通告")
    )
    return f"未命名{notice_label}"


def _record_building(record: dict[str, Any]) -> str:
    return _first(
        record.get("building"),
        _field(record, "楼栋", "变更楼栋", "所属数据中心/楼栋-使用"),
    )


def _record_specialty(record: dict[str, Any]) -> str:
    return _first(record.get("specialty"), _field(record, "专业类别", "专业", "所属专业"))


def _record_progress(record: dict[str, Any]) -> str:
    if "source_progress" in record or "source_status" in record:
        return _first(record.get("source_progress"), record.get("source_status"), "状态未取得")
    if _item_work_type(record) == "repair":
        if _field(record, "维修结束时间", "维修结束时间（2026）"):
            return "已结束"
        return "进行中" if _field(record, "维修开始时间") else "未开始"
    return _first(
        _field(record, "维护实施状态", "变更进度"),
        "状态未取得",
    )


def _meta_chip(value: Any, *, tone: str = "") -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    tone_class = f" {tone}" if tone else ""
    return f"<small class=\"meta-chip{tone_class}\">{_e(text)}</small>"


def _row_meta(*values: Any, progress: Any = "", extra_chips: list[str] | None = None) -> str:
    chips = []
    progress_text = str(progress or "").strip()
    if progress_text:
        tone = "ready" if any(flag in progress_text for flag in ("未开始", "延期未开始", "进行中")) else "muted"
        chips.append(_meta_chip(progress_text, tone=tone))
    chips.extend(extra_chips or [])
    for value in values:
        chips.append(_meta_chip(value))
    chips = [item for item in chips if item]
    return f"<span class=\"row-meta\">{''.join(chips)}</span>"


def _progress_tone(progress: Any) -> str:
    text = str(progress or "").strip()
    if any(flag in text for flag in ("失败", "异常", "不可")):
        return "danger"
    if "未结束" not in text and any(flag in text for flag in ("已结束", "正常结束", "延期结束", "结束", "闭环", "已完成")):
        return "done"
    if "进行中" in text:
        return "working"
    if any(flag in text for flag in ("延期未开始", "未开始")):
        return "ready"
    return "muted"


def _progress_badge(progress: Any) -> str:
    text = str(progress or "").strip() or "状态未取得"
    return f"<span class=\"row-status {_e(_progress_tone(text))}\">{_e(text)}</span>"


def _ongoing_display_status(record: dict[str, Any]) -> str:
    status_text = " ".join(
        str(record.get(key) or "").strip()
        for key in ("status", "phase", "error", "last_error", "failure_reason")
        if str(record.get(key) or "").strip()
    )
    if any(flag in status_text for flag in ("失败", "错误", "异常")):
        return "发送失败"
    if any(flag in status_text for flag in ("待处理", "需处理", "重试")):
        return "需处理"
    return "进行中"


def _record_disabled_reason(
    progress: Any,
    *,
    linked_ongoing: bool = False,
) -> str:
    text = str(progress or "").strip()
    if not text or text == "状态未取得":
        return "源表状态未取得，请重新读取后办理。"
    if "未结束" not in text and any(flag in text for flag in ("已结束", "正常结束", "延期结束", "结束", "闭环", "已完成")):
        return "该事项已结束，只保留查看状态，不可再次发起。"
    if linked_ongoing and ("进行中" in text or "未结束" in text):
        return "该事项已在“未结束通告”中，请从通告处理列表继续办理。"
    return ""


def _record_sort_key(record: dict[str, Any]) -> tuple[int, int, int, str, str]:
    progress = _record_progress(record)
    title = _record_title(record)
    finished_priority = 1 if _record_disabled_reason(progress) else 0
    if "延期未开始" in progress:
        priority = 0
    elif "未开始" in progress:
        priority = 1
    elif "进行中" in progress or "未结束" in progress:
        priority = 2
    elif any(flag in progress for flag in ("失败", "异常", "待处理")):
        priority = 3
    elif _record_disabled_reason(progress):
        priority = 9
    else:
        priority = 5
    plan_window_priority = 0 if _truthy_display(record.get("plan_window_active")) else 1
    return (
        finished_priority,
        plan_window_priority,
        priority,
        title,
        str(record.get("record_id") or record.get("source_record_id") or ""),
    )


def _record_cycle(record: dict[str, Any]) -> str:
    return _first(
        record.get("maintenance_cycle"),
        _field(record, "维保周期", "维护周期"),
    )


def _maintenance_cycle_chip(record: dict[str, Any], work_type: str) -> str:
    if (_work_type(work_type) if work_type else _item_work_type(record)) != "maintenance":
        return ""
    cycle = _record_cycle(record)
    if not cycle:
        return _meta_chip("周期未填", tone="warn")
    if cycle == "/":
        return _meta_chip("周期 /", tone="ready")
    return _meta_chip(f"周期 {cycle}", tone="ready")


def _truthy_display(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    text = str(value or "").strip().lower()
    return text in {"1", "true", "yes", "y", "已上传", "上传成功", "success", "done", "ok"}


def _attachment_count(value: Any) -> int:
    if isinstance(value, list):
        return sum(1 for item in value if item)
    if isinstance(value, tuple):
        return sum(1 for item in value if item)
    if isinstance(value, dict):
        if isinstance(value.get("files"), list):
            return _attachment_count(value.get("files"))
        if isinstance(value.get("attachments"), list):
            return _attachment_count(value.get("attachments"))
        return 1 if any(str(value.get(key) or "").strip() for key in ("file_token", "token", "upload_id", "name", "url")) else 0
    return 1 if str(value or "").strip() else 0


def _attachment_items(record: dict[str, Any], *keys: str) -> list[dict[str, Any]]:
    fields = record.get("display_fields") if isinstance(record.get("display_fields"), dict) else {}
    target_record_id = _remote_target_record_id(record)
    use_change_confirmation_preview = any(
        key in {"ali_confirmation_images", "阿里确认截图"} for key in keys
    )
    result: list[dict[str, Any]] = []
    seen: set[str] = set()
    for key in keys:
        value = record.get(key)
        if value in (None, "", [], {}):
            value = fields.get(key)
        items = value if isinstance(value, (list, tuple)) else [value] if value else []
        for raw in items:
            item = raw if isinstance(raw, dict) else {"name": str(raw or "")}
            normalized = {
                "local_image_id": str(item.get("local_image_id") or "").strip(),
                "file_token": str(item.get("file_token") or item.get("token") or "").strip(),
                "upload_id": str(item.get("upload_id") or "").strip(),
                "file_name": str(item.get("file_name") or item.get("name") or "图片").strip(),
                "mime_type": str(item.get("mime_type") or item.get("content_type") or "image/png").strip(),
                "size": _to_int(item.get("size"), 0),
                "preview_url": str(item.get("preview_url") or item.get("url") or item.get("tmp_url") or "").strip(),
                "sha256": str(item.get("sha256") or "").strip(),
                "target_written": bool(item.get("target_written")),
            }
            if use_change_confirmation_preview and target_record_id and normalized["file_token"]:
                normalized["preview_url"] = (
                    f"/api/change-confirmations/{quote(target_record_id, safe='')}/screenshot/preview"
                    f"?file_token={quote(normalized['file_token'], safe='')}"
                )
            identity = normalized["local_image_id"] or normalized["file_token"] or normalized["upload_id"] or normalized["preview_url"] or normalized["file_name"]
            if not identity or identity in seen:
                continue
            seen.add(identity)
            result.append(normalized)
    return result


def _site_photo_count(record: dict[str, Any]) -> int:
    cached_count = max(_to_int(record.get(key), 0)
                       for key in ("site_photo_count", "site_photos_count", "extra_image_count"))
    fields = record.get("display_fields") if isinstance(record.get("display_fields"), dict) else {}
    count = 0
    for key in ("extra_images", "site_photos", "process_site_images"):
        count += _attachment_count(record.get(key))
    for key in ("过程现场图片", "现场图片"):
        count += _attachment_count(fields.get(key))
    return max(cached_count, count, len(_attachment_items(record, "local_site_images")))


def _site_photo_chip(record: dict[str, Any], work_type: str) -> str:
    if (_work_type(work_type) if work_type else _item_work_type(record)) not in SITE_PHOTO_REQUIRED_WORK_TYPES:
        return ""
    count = _site_photo_count(record)
    if count > 0:
        return _meta_chip(f"现场图{count}张", tone="success")
    return _meta_chip("现场图未传", tone="warn")


def _site_photo_uploader(
    work_type: str,
    existing_count: int,
    existing_images: list[dict[str, Any]] | None = None,
) -> str:
    work = _work_type(work_type)
    if work not in SITE_PHOTO_REQUIRED_WORK_TYPES:
        return ""
    count = max(0, _to_int(existing_count, 0))
    return f"""
        <section class="site-photo-panel" data-site-photo-panel data-existing-count="{_e(count)}"
          data-existing-images="{_e(_json_dumps(existing_images or []))}">
          <input type="hidden" name="site_photos_json" value="[]">
          <header class="site-photo-head">
            <strong>现场照片</strong>
          </header>
          <div class="site-photo-upload">
            <label class="site-photo-drop" for="lite-site-photo-input" tabindex="0" aria-label="添加现场照片">
              <input id="lite-site-photo-input" type="file" accept="image/*" multiple>
              <span class="site-photo-add-icon" aria-hidden="true">＋</span>
            </label>
            <div class="site-photo-side">
              <div id="lite-site-photo-list" class="site-photo-list" aria-live="polite"></div>
            </div>
          </div>
        </section>
    """


def _change_confirmation_uploader(
    work_type: str,
    *,
    target_record_id: str,
    existing_count: int,
    confirmed: bool,
    fresh_for_today: bool,
    existing_images: list[dict[str, Any]] | None = None,
    required: bool = False,
) -> str:
    work_type = _work_type(work_type)
    if work_type not in {"maintenance", "change", "repair", "adjust", "polling"}:
        return ""
    hidden = " hidden" if work_type == "maintenance" and not required else ""
    count = max(0, _to_int(existing_count, 0))
    upload_now = '<button class="btn primary compact-upload" id="lite-ali-confirmation-upload-now" type="button" disabled>上传</button>'
    return f"""
        <section class="site-photo-panel ali-confirmation-panel" data-ali-confirmation-panel{hidden}
          data-work-type="{_e(work_type)}" data-required="{'1' if required else '0'}"
          data-target-record-id="{_e(target_record_id)}" data-existing-count="{_e(count)}"
          data-confirmed="{_e('1' if confirmed else '0')}"
          data-fresh-for-today="{_e('1' if fresh_for_today else '0')}"
          data-existing-images="{_e(_json_dumps(existing_images or []))}">
          <input type="hidden" name="ali_confirmation_images_json" value="[]">
          <header class="site-photo-head">
            <strong>阿里确认截图</strong>
          </header>
          <div class="site-photo-upload">
            <label class="site-photo-drop" for="lite-ali-confirmation-input" tabindex="0" aria-label="添加阿里确认截图">
              <input id="lite-ali-confirmation-input" type="file" accept="image/*">
              <span class="site-photo-add-icon" aria-hidden="true">＋</span>
            </label>
            <div class="site-photo-side">
              <div id="lite-ali-confirmation-file" class="site-photo-list" aria-live="polite"></div>
              {upload_now}
            </div>
          </div>
          <div class="ali-upload-result" data-ali-upload-result role="status" aria-live="assertive" hidden></div>
        </section>
    """


def _polling_work_order_selector(work_type: str) -> str:
    work = _work_type(work_type)
    if work not in {"maintenance", "polling", "adjust"}:
        return ""
    title = {"maintenance": "维保工单", "adjust": "设备调整工单", "polling": "轮巡工单"}[work]
    exempt = (
        "本次维保不使用工单"
        if work == "maintenance"
        else "本次调整不使用工单" if work == "adjust" else "非制冷单元/二次泵轮巡"
    )
    return f"""
      <section class="form-section polling-work-order-select" data-polling-work-order-select>
        <header><strong>{_e(title)}</strong><span id="lite-polling-selection-summary">未选择 SOP</span></header>
        <div class="polling-work-order-actions">
          <button class="btn ghost" id="lite-polling-select-open" type="button">选择操作步骤</button>
          <label class="polling-work-order-exempt"><input id="lite-polling-work-order-exempt" name="polling_work_order_exempt" type="checkbox" value="1"><span>{_e(exempt)}</span></label>
        </div>
      </section>
    """


def _polling_work_order_status(source: dict[str, Any], work_type: str) -> str:
    work = _work_type(work_type)
    if work not in {"maintenance", "polling", "adjust"}:
        return ""
    group_id = str(source.get("polling_work_order_group_id") or "").strip()
    if not group_id and work == "polling":
        candidate = _remote_target_record_id(source)
        if candidate:
            try:
                from .server import PortalRuntime
                if PortalRuntime.polling_work_orders().get_group(candidate).get("work_type") == work:
                    group_id = candidate
            except Exception:
                pass
    if not group_id:
        return ""
    # Link delivery now runs asynchronously. Read the local group projection so
    # reopening a notice does not keep showing the initial registration state.
    try:
        from .server import PortalRuntime
        manager = PortalRuntime.polling_work_orders()
        group = manager.group_with_links(manager.get_group(group_id), PortalRuntime._polling_work_order_public_base_url())
        relay = group.get("relay") or {}
        notifications = group.get("notifications") or {}
        pending = not all((notifications.get(role) or {}).get("sent") for role in ("operator", "reviewer"))
        source = {**source,
            "polling_work_order_state": group.get("state", "active"),
            "polling_work_order_mode": relay.get("mode", "local"),
            "polling_work_order_operator_link": group.get("operator_link", ""),
            "polling_work_order_reviewer_link": group.get("reviewer_link", ""),
            "polling_work_order_last_error": relay.get("last_error") or group.get("last_error") or ("工单已创建，角色链接正在后台发送；失败将自动重试。" if pending else ""),
        }
    except Exception:
        pass  # retain the existing local notice projection if its group is unavailable
    state = str(source.get("polling_work_order_state") or "active").strip()
    mode = str(source.get("polling_work_order_mode") or "local").strip()
    mode_label = {
        "public_service": "公网工单",
        "public_relay": "公网工单",
        "local_fallback": "公网不可用，已自动切换局域网",
        "local": "局域网工单",
    }.get(mode, "局域网工单")
    relay_error = str(
        source.get("polling_work_order_last_error")
        or source.get("polling_work_order_fallback_reason")
        or ""
    ).strip()
    relay_error_html = (
        f'<p class="form-hint">{_e(relay_error)}</p>' if relay_error else ""
    )
    operator_link = str(source.get("polling_work_order_operator_link") or "").strip()
    reviewer_link = str(source.get("polling_work_order_reviewer_link") or "").strip()
    link_buttons = "".join(
        f'<button class="btn ghost" type="button" data-polling-copy-link="{_e(link)}">复制{_e(label)}链接</button>'
        for label, link in (("操作人", operator_link), ("审核人", reviewer_link))
        if link
    )
    return f"""
      <section class="form-section polling-work-order-status" data-polling-group-id="{_e(group_id)}">
        <header><strong>{_e('维保工单' if work == 'maintenance' else '轮巡工单')}</strong><span>{_e(state)} · {_e(mode_label)}</span></header>
        {relay_error_html}
        <div class="polling-sop-inline">{link_buttons}
          <button class="btn ghost" type="button" data-polling-resend-links="{_e(group_id)}">重发链接</button>
          <button class="btn ghost" type="button" data-polling-retry-upload="{_e(group_id)}">重试附件上传</button>
        </div>
      </section>
    """


def _mop_status_info(record: dict[str, Any], work_type: str) -> tuple[str, str]:
    if (_work_type(work_type) if work_type else _item_work_type(record)) != "maintenance":
        return "", ""
    fields = record.get("display_fields") if isinstance(record.get("display_fields"), dict) else {}
    engineer_confirmed = _truthy_display(record.get("mop_engineer_confirmed")) or _truthy_display(fields.get("工程师确认"))
    supervisor_confirmed = _truthy_display(record.get("mop_supervisor_confirmed")) or _truthy_display(fields.get("主管确认"))
    uploaded_keys = (
        "mop_uploaded",
        "mop_uploaded_at",
        "mop_upload_status",
        "mop_attachment_count",
        "mop_file_token",
        "maintenance_sheet_uploaded",
    )
    if any(key in record for key in uploaded_keys) or fields.get("维护保养单"):
        uploaded = (
            _truthy_display(record.get("mop_uploaded"))
            or bool(str(record.get("mop_uploaded_at") or "").strip())
            or "成功" in str(record.get("mop_upload_status") or "")
            or _to_int(record.get("mop_attachment_count"), 0) > 0
            or bool(str(record.get("mop_file_token") or "").strip())
            or bool(fields.get("维护保养单"))
        )
        if uploaded and engineer_confirmed and supervisor_confirmed:
            return "MOP源表已确认", "success"
        if uploaded:
            return "MOP已上传", "success"
        return "MOP未上传", "warn"
    if _truthy_display(record.get("mop_filled")) or str(record.get("mop_filled_at") or "").strip():
        return "MOP已填写未上传", "warn"
    if _first(
        record.get("mop_title"),
        record.get("mop_attachment_name"),
        record.get("mop_record_id"),
        record.get("mop_binding"),
    ):
        return "MOP已绑定未填写", "ready"
    return "MOP未绑定", "muted"


def _mop_status_text(record: dict[str, Any], work_type: str) -> str:
    text, _tone = _mop_status_info(record, work_type)
    return text


def _mop_status_chip(record: dict[str, Any], work_type: str) -> str:
    text, tone = _mop_status_info(record, work_type)
    return _meta_chip(text, tone=tone)


HISTORY_MEMORY_DRAFT_FIELDS = (
    "location",
    "content",
    "reason",
    "impact",
    "progress",
    "maintenance_cycle",
    "execution_party",
    "specialty",
    "level",
    "repair_device",
    "repair_fault",
    "fault_type",
    "repair_mode",
    "discovery",
    "symptom",
    "solution",
)


def _record_history_memory(record: dict[str, Any]) -> dict[str, Any]:
    memory = record.get("memory")
    return memory if isinstance(memory, dict) else {}


def _history_memory_has_meaningful_fields(memory: dict[str, Any]) -> bool:
    return any(
        str(memory.get(key) or "").strip()
        for key in HISTORY_MEMORY_DRAFT_FIELDS
    )


def _memory_status_chip(record: dict[str, Any]) -> str:
    memory = _record_history_memory(record)
    if (
        _truthy_display(record.get("memory_applied"))
        or _truthy_display(record.get("notice_memory_applied"))
        or _history_memory_has_meaningful_fields(memory)
    ):
        return _meta_chip("已用历史记忆", tone="success")
    if str(record.get("memory_status") or "").strip() in {"missing", "none", "未匹配"}:
        return _meta_chip("无历史记忆", tone="muted")
    return ""


def _source_mode_chip(record: dict[str, Any], *, ongoing: bool = False) -> str:
    if _explicit_source_id(record):
        return _meta_chip("源表事项", tone="source")
    if ongoing or record.get("active_item_id") or record.get("manual"):
        return _meta_chip("纯手填/复制", tone="manual")
    return ""


def _repair_event_link_chip(record: dict[str, Any], work_type: str) -> str:
    if work_type != "repair":
        return ""
    event_ids = _relation_record_ids(record, "关联事件单")
    source_event_id = str(
        record.get("source_event_id")
        or record.get("related_event_record_id")
        or ""
    ).strip()
    event_label = _field(record, "关联事件单")
    if event_ids or source_event_id or event_label:
        return _meta_chip("事件已关联", tone="success")
    return ""


def _record_extra_chips(record: dict[str, Any], work_type: str, *, ongoing: bool = False) -> list[str]:
    chips = [
        _maintenance_cycle_chip(record, work_type),
        _site_photo_chip(record, work_type),
        _mop_status_chip(record, work_type),
        _repair_event_link_chip(record, work_type),
        _memory_status_chip(record),
        _source_mode_chip(record, ongoing=ongoing),
    ]
    return [chip for chip in chips if chip]


def _action_for_record(record: dict[str, Any]) -> str:
    if (
        _item_work_type(record) == "change"
        and str(record.get("source_work_type") or record.get("converted_from_work_type") or "").strip()
        == "maintenance"
    ):
        return "start"
    progress = _record_progress(record)
    return (
        "start"
        if not progress
        or any(flag in progress for flag in ("未开始", "进行中", "未结束"))
        else "update"
    )


def _query_url(path: str, **params: Any) -> str:
    clean = {
        key: str(value)
        for key, value in params.items()
        if value is not None and str(value) != ""
    }
    return f"{path}?{urlencode(clean)}" if clean else path


def _manual_url(scope: str, work_type: str, month: str = "") -> str:
    return _query_url(
        "/workbench-lite",
        scope=scope,
        work_type=work_type,
        month=month,
        manual="1",
    )


def _datetime_local(value: Any) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    text = text.replace("T", " ")
    try:
        parsed = dt.datetime.fromisoformat(text[:16])
        return parsed.strftime("%Y-%m-%dT%H:%M")
    except Exception:
        return text[:16].replace(" ", "T")


def _datetime_local_on_date(value: Any, target_date: dt.date) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    normalized = (
        text.replace("T", " ")
        .replace("：", ":")
        .replace("．", ".")
        .replace("。", ".")
    )
    hour = minute = None
    with suppress(Exception):
        parsed = dt.datetime.fromisoformat(normalized[:19])
        hour, minute = parsed.hour, parsed.minute
    if hour is None or minute is None:
        match = re.search(
            r"(?:[日号T\s]|^)(\d{1,2})\s*(?:[:.]|时)\s*(\d{1,2})",
            normalized,
        )
        if match:
            hour, minute = int(match.group(1)), int(match.group(2))
    if hour is None or minute is None or not (0 <= hour <= 23 and 0 <= minute <= 59):
        return _datetime_local(value)
    return f"{target_date.isoformat()}T{hour:02d}:{minute:02d}"


def _normalize_notice_label(label: str) -> str:
    return str(label or "").replace(" ", "").replace("\t", "").replace("：", "").replace(":", "")


def _parse_notice_sections(text: str) -> dict[str, str]:
    sections: dict[str, str] = {}
    pattern = re.compile(r"【([^】]+)】([\s\S]*?)(?=(?:\n\s*)*【[^】]+】|$)")
    for match in pattern.finditer(str(text or "")):
        sections[_normalize_notice_label(match.group(1))] = str(match.group(2) or "").strip()
    return sections


def _section_value(sections: dict[str, str], *names: str) -> str:
    for name in names:
        value = sections.get(_normalize_notice_label(name), "")
        if str(value or "").strip():
            return str(value).strip()
    return ""


def _to_datetime_local(text: str) -> str:
    value = str(text or "").strip()
    if not value:
        return ""
    value = value.replace("T", " ")
    patterns = [
        r"(\d{4})[年/-](\d{1,2})[月/-](\d{1,2})日?\D+(\d{1,2})[：:点时.](\d{1,2})?",
        r"(\d{4})-(\d{1,2})-(\d{1,2})\s+(\d{1,2}):(\d{1,2})",
    ]
    for pattern in patterns:
        match = re.search(pattern, value)
        if not match:
            continue
        return (
            f"{match.group(1)}-{match.group(2).zfill(2)}-{match.group(3).zfill(2)}"
            f"T{match.group(4).zfill(2)}:{(match.group(5) or '00').zfill(2)}"
        )
    return ""


def _split_notice_time_range(text: str) -> tuple[str, str]:
    value = str(text or "").strip()
    if not value:
        return "", ""
    matches = re.findall(r"\d{4}[年/-]\d{1,2}[月/-]\d{1,2}日?\s*\d{1,2}[：:点时.]\d{1,2}", value)
    if len(matches) >= 2:
        return _to_datetime_local(matches[0]), _to_datetime_local(matches[1])
    same_day = re.search(
        r"(\d{4}[年/-]\d{1,2}[月/-]\d{1,2}日?)\s*(\d{1,2}[：:点时.]\d{1,2})\s*(?:-|至|~|～|—|--)\s*(\d{1,2}[：:点时.]\d{1,2})",
        value,
    )
    if same_day:
        prefix = same_day.group(1)
        return _to_datetime_local(f"{prefix} {same_day.group(2)}"), _to_datetime_local(f"{prefix} {same_day.group(3)}")
    parts = [item.strip() for item in re.split(r"\s*(?:至|~|～|—|--)\s*", value, maxsplit=1) if item.strip()]
    if len(parts) >= 2:
        start = _to_datetime_local(parts[0])
        end = _to_datetime_local(parts[1])
        if not end and start:
            date_prefix = re.search(r"(\d{4}[年/-]\d{1,2}[月/-]\d{1,2}日?)", parts[0])
            clock = re.search(r"(\d{1,2}[：:点时.]\d{1,2})", parts[1])
            if date_prefix and clock:
                end = _to_datetime_local(f"{date_prefix.group(1)} {clock.group(1)}")
        return start, end
    return _to_datetime_local(value), ""


def _pasted_work_type(
    text: str,
    sections: dict[str, str],
    *,
    fallback_work_type: str = "",
) -> str:
    notice_type = _pasted_notice_type(text)
    mapped_work_type = WORK_TYPE_BY_NOTICE_TYPE.get(notice_type, "")
    if mapped_work_type in WORK_TYPE_LABELS:
        return mapped_work_type

    title_text = "\n".join(
        item for item in [
            _section_value(sections, "名称", "标题", "通告名称", "维修名称"),
            _section_value(sections, "内容"),
        ] if item
    )
    raw = str(text or "")
    head_match = re.match(r"^【[^】]+】", raw)
    head_text = f"{head_match.group(0) if head_match else ''}\n{title_text}"
    raw_head = "\n".join(raw.splitlines()[:5])
    for source in (head_text, raw_head):
        if re.search(r"设备检修|检修通告", source):
            return "repair"
        if re.search(r"上电通告|上下电通告|下电通告", source):
            return "power"
        if re.search(r"设备轮巡|轮巡通告", source):
            return "polling"
        if re.search(r"设备调整|调整通告", source):
            return "adjust"
        if "变更通告" in source:
            return "change"
    normalized_fallback = str(fallback_work_type or "").strip()
    if normalized_fallback in WORK_TYPE_LABELS:
        return normalized_fallback
    return "maintenance"


def _pasted_action(text: str) -> str:
    match = re.search(r"状态\s*[：:]\s*(开始|更新|结束)", str(text or ""))
    status = match.group(1) if match else "开始"
    if status == "更新":
        return "update"
    if status == "结束":
        return "end"
    return "start"


def parse_pasted_notice_to_draft(
    text: str,
    *,
    fallback_work_type: str = "",
    selected_scope: str = "",
) -> tuple[str, str, dict[str, Any]]:
    sections = _parse_notice_sections(text)
    work = _pasted_work_type(
        text,
        sections,
        fallback_work_type=fallback_work_type,
    )
    action = _pasted_action(text)
    notice_type = _pasted_notice_type(text)
    time_value = _section_value(sections, "时间")
    start_time, end_time = _split_notice_time_range(time_value)
    if work == "repair":
        start_time = _to_datetime_local(_section_value(sections, "期望完成时间"))
        end_time = _to_datetime_local(_section_value(sections, "发现故障时间"))
    explicit_building = _section_value(
        sections,
        "楼栋/范围",
        "楼栋范围",
        "楼栋",
        "机楼",
        "范围",
    )
    draft = {
        "work_type": work,
        "title": _section_value(sections, "名称", "标题", "通告名称", "维修名称"),
        "building": explicit_building,
        "level": _section_value(sections, "等级", "紧急程度"),
        "start_time": start_time,
        "end_time": end_time,
        "location": _section_value(sections, "位置", "地点"),
        "content": _section_value(sections, "内容"),
        "reason": _section_value(
            sections, "原因", "故障原因（事件发生原因）", "故障原因"
        ),
        "impact": _section_value(sections, "影响", "影响范围"),
        "progress": _section_value(sections, "进度", "完成情况"),
        "specialty": _section_value(sections, "专业"),
        "repair_device": _section_value(sections, "维修设备"),
        "repair_fault": _section_value(sections, "维修故障"),
        "fault_type": _section_value(sections, "故障类型"),
        "repair_mode": _section_value(sections, "维修方式"),
        "discovery": _section_value(sections, "故障发现方式"),
        "symptom": _section_value(sections, "故障现象"),
        "solution": _section_value(
            sections, "解决方案（事件解决措施）", "解决方案"
        ),
        "spare_parts": _section_value(sections, "备件更换情况"),
        "device": _section_value(sections, "设备"),
        "cabinet": _section_value(sections, "柜号"),
        "quantity": _section_value(sections, "数量"),
    }
    if notice_type:
        draft["notice_type"] = notice_type
    stated_scope = extract_building_codes(explicit_building)
    if not stated_scope and explicit_building.strip().upper() in {"园区", "全园区", "CAMPUS"}:
        stated_scope = list("ABCDE")
    stated_scope = stated_scope or extract_building_codes(draft.get("location"))
    building_codes = stated_scope or extract_building_codes(draft.get("title"))
    if not building_codes:
        # Some pasted notices use a non-standard section label or only mention the
        # scope in the content. Keep this as a fallback so explicit form fields stay
        # authoritative when they are available.
        building_codes = extract_building_codes(text)
    if selected_scope and work != "event" and draft["title"]:
        if not stated_scope and selected_scope in BUILDING_SCOPE_CODES and len(building_codes) <= 1:
            building_codes = [selected_scope]
        validated_notice_title(draft["title"], building_codes)
    if building_codes:
        draft["building_codes"] = building_codes
        draft["building"] = "、".join(
            dict(BUILDING_FORM_OPTIONS).get(code, code)
            for code in building_codes
        )
    return work, action, {key: value for key, value in draft.items() if str(value or "").strip()}


def _pasted_notice_type(text: str) -> str:
    match = re.search(r"【([^】]+)】", str(text or ""))
    if not match:
        return ""
    notice_type = match.group(1).strip()
    return notice_type if notice_type in WORK_TYPE_BY_NOTICE_TYPE else ""


def _draft_from_record(record: dict[str, Any], *, manual: bool = False, work_type: str = "") -> dict[str, Any]:
    work = _work_type(work_type) if work_type else _item_work_type(record)
    if work != "event" and record.get("active_item_id") and record.get("text"):
        parsed_work, _, parsed = parse_pasted_notice_to_draft(str(record["text"]), fallback_work_type=work)
        if parsed_work == work:
            record = {**record, **{key: value for key, value in parsed.items() if record.get(key) in (None, "", [])}}
    title = _record_title(record)
    if manual:
        title = ""
    elif work == "maintenance" and not record.get("active_item_id") and not record.get("target_record_id"):
        # Keep the source business name so the editor can track a generated building on a new plan.
        original = _field(record, "维护总项")
        if original and title == canonical_notice_title(original, record_notice_buildings(record) or _record_building(record)):
            title = canonical_notice_title(original)
    location = _first(record.get("location"), _field(record, "位置", "地点"))
    draft = {
        "title": title,
        "notice_type": str(record.get("notice_type") or "").strip(),
        "building": _record_building(record),
        "building_codes": (extract_building_codes(record_notice_buildings(record))
                           or extract_building_codes(_record_building(record))
                           or extract_building_codes([location, title])),
        "specialty": _record_specialty(record),
        "maintenance_cycle": _first(record.get("maintenance_cycle"), _field(record, "维护周期")),
        "execution_party": _first(record.get("execution_party"), _field(record, "执行方")),
        "level": _first(record.get("level"), _field(record, "变更等级（阿里）", "紧急程度")),
        "start_time": _datetime_local(_first(record.get("start_time"), _field(record, "计划开始时间", "计划开始", "变更开始日期（阿里）"))),
        "end_time": _datetime_local(_first(record.get("end_time"), _field(record, "计划结束时间", "计划结束", "变更结束日期（阿里）"))),
        "location": location,
        "content": _first(record.get("content"), _field(record, "内容", "标题/补充内容", "标题补充内容")),
        "reason": _first(record.get("reason"), _field(record, "原因", "故障原因", "故障维修原因")),
        "impact": _first(record.get("impact"), _field(record, "影响", "影响范围")),
        "progress": _first(record.get("progress"), _field(record, "进度", "维修进展描述", "当前维修进度")),
        "repair_device": _first(record.get("repair_device"), _field(record, "维修设备")),
        "repair_fault": _first(record.get("repair_fault"), _field(record, "维修故障", "故障维修原因")),
        "fault_type": _first(record.get("fault_type"), _field(record, "故障类型")),
        "repair_mode": _first(record.get("repair_mode"), _field(record, "维修方式", "维修方", "供应商名称")),
        "discovery": _first(record.get("discovery"), _field(record, "故障发现方式", "对应来源")),
        "symptom": _first(record.get("symptom"), _field(record, "故障现象", "故障发生现象描述")),
        "solution": _first(record.get("solution"), _field(record, "解决方案", "维修方案", "后续整改措施")),
        "spare_parts": _first(record.get("spare_parts"), _field(record, "备件更换情况", "备件使用情况")),
        "device": _first(record.get("device"), _field(record, "设备")),
        "cabinet": _first(record.get("cabinet"), _field(record, "柜号")),
        "quantity": _first(record.get("quantity"), _field(record, "数量")),
        "repair_management_record_id": str(
            record.get("repair_management_record_id") or ""
        ).strip(),
    }
    if work == "change" and not draft["content"]:
        draft["content"] = _field(record, "变更内容", "工作内容")
    memory = _record_history_memory(record)
    memory_applied = _history_memory_has_meaningful_fields(memory)
    if memory_applied:
        for key in HISTORY_MEMORY_DRAFT_FIELDS:
            value = str(memory.get(key) or "").strip()
            if value and not str(draft.get(key) or "").strip():
                draft[key] = value
        if not str(record.get("active_item_id") or "").strip():
            today = dt.date.today()
            draft["start_time"] = _datetime_local_on_date(
                draft.get("start_time"),
                today,
            )
            draft["end_time"] = _datetime_local_on_date(
                draft.get("end_time"),
                today,
            )
    if not draft["progress"]:
        draft["progress"] = "准备工作已完成，人员已就位，是否可以操作？"
    if work == "change" and not draft["level"]:
        draft["level"] = "I3"
    if work == "repair" and not draft["fault_type"]:
        draft["fault_type"] = "设备故障"
    source_work_type = str(record.get("source_work_type") or "").strip()
    converted_from = str(record.get("converted_from_work_type") or "").strip()
    converted_to = str(record.get("converted_to_work_type") or "").strip()
    if work == "change" and (source_work_type == "maintenance" or converted_from == "maintenance"):
        converted_title = str(memory.get("converted_title") or "").strip()
        if converted_title:
            draft["title"] = converted_title
        draft.update(
            {
                "source_work_type": "maintenance",
                "converted_from_work_type": "maintenance",
                "converted_to_work_type": "change",
                "sync_maintenance_target": "1",
                "paired_maintenance_original_title": title,
            }
        )
    elif source_work_type:
        draft["source_work_type"] = source_work_type
    if converted_to:
        draft["converted_to_work_type"] = converted_to
    submitted = record.get("submitted_draft")
    if work == "maintenance" and not manual and not record.get("active_item_id") and (record.get("record_id") or record.get("source_record_id")):
        start, end = _planned_maintenance_times()
        draft.update(start_time=start, end_time=end)
        if not isinstance(submitted, dict) or not (submitted.get("start_time") or submitted.get("end_time")):
            draft["_auto_plan_times"] = "1"
    if work != "event" and isinstance(submitted, dict):
        draft.update({key: value for key, value in submitted.items() if key in draft})
    if work == "change" and draft.get("title"):
        selected = draft.get("building_codes") or ()
        original = notice_field_text((submitted or {}).get("title") if isinstance(submitted, dict) else "").strip()
        original = original or _field(record, "变更简述", "名称", "标题") or _first(record.get("title"), draft["title"])
        draft["title"] = canonical_notice_title(notice_field_text(draft["title"]), selected)
        prefix = notice_title_prefix(selected)
        body = canonical_notice_title(original, ()).removeprefix(NOTICE_SITE_PREFIX)
        if prefix != NOTICE_SITE_PREFIX and draft["title"] == prefix + body:
            draft["_auto_title_prefix"] = prefix
    return draft


def _planned_maintenance_times(current=None):
    current = current or dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))
    start = current.replace(second=0, microsecond=0)
    minutes = (-start.minute) % 30
    if not minutes and (current.second or current.microsecond):
        minutes = 30
    start += dt.timedelta(minutes=minutes)
    if current.hour > 18 or (current.hour == 18 and (current.minute or current.second or current.microsecond)):
        end = current.replace(hour=0, minute=0, second=0, microsecond=0) + dt.timedelta(days=1, hours=9)
    else:
        end = start.replace(hour=18, minute=30)
        if end <= start:
            end += dt.timedelta(days=1)
    return start.strftime("%Y-%m-%dT%H:%M"), end.strftime("%Y-%m-%dT%H:%M")


def _input(
    name: str,
    label: str,
    value: Any = "",
    *,
    textarea: bool = False,
    input_type: str = "text",
    datalist: str = "",
    required: bool = False,
    hint: str = "",
    auto_title_prefix: str = "",
) -> str:
    label_class = " class=\"required\"" if required else ""
    required_attr = " required aria-required=\"true\"" if required else ""
    hint_html = f'<small class="field-hint">{_e(hint)}</small>' if hint else ""
    if textarea:
        return (
            f"<label{label_class}><span>{_e(label)}{hint_html}</span>"
            f"<textarea name=\"{_e(name)}\" rows=\"1\"{required_attr}>{_e(value)}</textarea></label>"
        )
    list_attr = f" list=\"{_e(datalist)}\"" if datalist else ""
    auto_attr = f' data-auto-prefix="{_e(auto_title_prefix)}"' if auto_title_prefix else ""
    return (
        f"<label{label_class}><span>{_e(label)}{hint_html}</span>"
        f"<input name=\"{_e(name)}\" type=\"{_e(input_type)}\" value=\"{_e(value)}\"{auto_attr}{list_attr}{required_attr}></label>"
    )


def _select(
    name: str,
    label: str,
    value: Any,
    options: tuple[str, ...],
    *,
    required: bool = False,
) -> str:
    selected_value = str(value or "").strip()
    if selected_value not in options:
        selected_value = options[0] if options else ""
    label_class = " class=\"required\"" if required else ""
    required_attr = " required aria-required=\"true\"" if required else ""
    option_html = "".join(
        f"<option value=\"{_e(option)}\"{' selected' if option == selected_value else ''}>{_e(option)}</option>"
        for option in options
    )
    return (
        f"<label{label_class}><span>{_e(label)}</span>"
        f"<select name=\"{_e(name)}\"{required_attr}>{option_html}</select></label>"
    )


def _building_scope_field(draft: dict[str, Any], *, scope: str) -> str:
    selected_codes = (extract_building_codes(draft.get("building_codes"))
                      or extract_building_codes(draft.get("building"))
                      or extract_building_codes([draft.get("location"), draft.get("title")]))
    normalized_scope = str(scope or "").strip().upper()
    if not selected_codes and normalized_scope in BUILDING_SCOPE_CODES:
        selected_codes = [normalized_scope]
    elif not selected_codes and normalized_scope == "CAMPUS":
        selected_codes = ["A", "B", "C", "D", "E"]
    labels = dict(BUILDING_FORM_OPTIONS)
    building_text = "、".join(labels.get(code, code) for code in selected_codes)
    options = "".join(
        (
            f'<label class="building-scope-option">'
            f'<input type="checkbox" name="building_codes" value="{_e(code)}"'
            f'{" checked" if code in selected_codes else ""}>'
            f'<span>{_e(label)}</span></label>'
        )
        for code, label in BUILDING_FORM_OPTIONS
    )
    summary = building_text or "未选择"
    return (
        '<fieldset class="building-scope-field required" data-building-picker>'
        '<legend>楼栋/范围</legend>'
        f'<div class="building-scope-options">{options}</div>'
        f'<input type="hidden" name="building" value="{_e(building_text)}">'
        f'<output data-building-summary>{_e(summary)}</output>'
        '</fieldset>'
    )


def _is_required_upload_field(work_type: str, name: str) -> bool:
    return name in REQUIRED_UPLOAD_FIELDS_BY_WORK_TYPE.get(_work_type(work_type), set())


def _field_group(title: str, description: str, fields: list[str]) -> str:
    if not fields:
        return ""
    description_html = (
        f"<span>{_e(description)}</span>" if str(description or "").strip() else ""
    )
    return (
        "<section class=\"form-section\">"
        f"<header><strong>{_e(title)}</strong>{description_html}</header>"
        f"<div class=\"form-grid\">{''.join(fields)}</div>"
        "</section>"
    )


def _form_fields(work_type: str, draft: dict[str, Any], *, scope: str) -> str:
    def field(name: str, label: str, value: Any = "", **kwargs: Any) -> str:
        return _input(name, label, value, required=_is_required_upload_field(work_type, name), **kwargs)

    primary_fields: list[str] = [
        field(
            "title",
            "名称" if work_type not in {"repair", "polling"} else "标题",
            draft.get("title"),
            auto_title_prefix=draft.get("_auto_title_prefix", ""),
            hint=f"通告名称以 {NOTICE_SITE_PREFIX} 开头。单选 A/B/C/D/E/H 时紧接所选楼栋。" if work_type != "event" else "",
        ),
        _building_scope_field(draft, scope=scope),
        field("start_time", "开始时间" if work_type != "repair" else "期望完成时间", draft.get("start_time"), input_type="datetime-local"),
        field("end_time", "结束时间" if work_type != "repair" else "发现故障时间", draft.get("end_time"), input_type="datetime-local"),
        _select(
            "specialty",
            "专业",
            draft.get("specialty"),
            SPECIALTY_OPTIONS,
            required=_is_required_upload_field(work_type, "specialty"),
        ),
    ]
    if work_type == "power":
        primary_fields.insert(0, _select("notice_type", "通告类型", draft.get("notice_type"), POWER_NOTICE_TYPES))
    if work_type == "maintenance":
        primary_fields.append(field("maintenance_cycle", "维保周期", draft.get("maintenance_cycle"), datalist="maintenance-cycle-options"))
    if work_type in {"maintenance", "change"}:
        primary_fields.append(
            _select(
                "execution_party",
                "执行方",
                draft.get("execution_party"),
                EXECUTION_PARTY_OPTIONS,
                required=True,
            )
        )
    if work_type == "change":
        primary_fields.append(field("level", "等级", draft.get("level")))
    if work_type == "repair":
        primary_fields.append(_select("level", "紧急程度", draft.get("level"), ("", "低", "中", "高"), required=True))
    notice_fields: list[str] = []
    if work_type in {"maintenance", "change", "adjust", "repair"}:
        notice_fields.extend([
            field("location", "位置" if work_type != "repair" else "地点", draft.get("location")),
            field("content", "内容", draft.get("content"), textarea=True),
            field("reason", "原因" if work_type != "repair" else "故障原因（事件发生原因）", draft.get("reason"), textarea=True),
            field("impact", "影响" if work_type != "repair" else "影响范围", draft.get("impact"), textarea=True),
        ])
    if work_type == "repair":
        notice_fields.extend([
            field("repair_device", "维修设备", draft.get("repair_device")),
            field("repair_fault", "维修故障", draft.get("repair_fault")),
            field("fault_type", "故障类型", draft.get("fault_type")),
            field("repair_mode", "维修方式", draft.get("repair_mode")),
            field("discovery", "故障发现方式", draft.get("discovery")),
            field("symptom", "故障现象", draft.get("symptom")),
            field("solution", "解决方案（事件解决措施）", draft.get("solution"), textarea=True),
            field("spare_parts", "备件更换情况", draft.get("spare_parts") or "无", textarea=True),
        ])
    if work_type == "power":
        notice_fields.extend([
            field("cabinet", "柜号", draft.get("cabinet")),
            field("quantity", "数量", draft.get("quantity")),
        ])
    if work_type == "polling":
        notice_fields.extend([
            field("device", "设备", draft.get("device")),
            field("content", "内容", draft.get("content"), textarea=True),
            field("impact", "影响", draft.get("impact"), textarea=True),
        ])
    notice_fields.append(field("progress", "进度" if work_type != "repair" else "完成情况", draft.get("progress"), textarea=True))
    return "\n".join([
        _field_group("基础必填", "", primary_fields),
        _field_group("通告内容字段", "", notice_fields),
    ])


def _record_rows(
    records: list[dict[str, Any]],
    *,
    ongoing_items: list[dict[str, Any]] | None,
    scope: str,
    work_type: str,
    month: str = "",
    search: str,
    specialty: str,
    selected_id: str,
    pending_page: int = 1,
    ongoing_page: int = 1,
) -> str:
    if not records:
        return "<div class=\"empty\">没有计划通告</div>"
    rows: list[str] = []
    for record in sorted(records, key=_record_sort_key):
        linked_ongoing = _linked_ongoing_for_source(record, ongoing_items)
        row_source = linked_ongoing or record
        record_id = str(record.get("record_id") or record.get("source_record_id") or "")
        row_work_type = _item_work_type(row_source)
        url = _query_url(
            "/workbench-lite",
            scope=scope,
            work_type=work_type,
            month=month,
            search=search,
            specialty=specialty,
            record_id=record_id,
            pending_page=pending_page,
            ongoing_page=ongoing_page,
        )
        active = " active" if record_id == selected_id else ""
        title = _record_display_title(row_source)
        progress = _record_progress(row_source)
        draft = _draft_from_record(row_source, work_type=row_work_type)
        source_record_id = _source_id(record)
        action = "update" if linked_ongoing else _action_for_record(record)
        disabled_reason = _record_disabled_reason(
            progress,
            linked_ongoing=bool(linked_ongoing),
        )
        site_photo_count = _site_photo_count(row_source)
        site_photo_images = _attachment_items(row_source, "local_site_images")
        ali_confirmation_images = _attachment_items(row_source, "local_ali_confirmation_images")
        ali_confirmation_count = max(
            _to_int(row_source.get("ali_confirmation_screenshot_count"), 0),
            len(ali_confirmation_images),
        )
        mop_status = _mop_status_text(row_source, row_work_type)
        extra_chips = _record_extra_chips(
            row_source,
            row_work_type,
            ongoing=bool(linked_ongoing),
        )
        source_event_chip = _repair_event_link_chip(record, row_work_type)
        if source_event_chip and source_event_chip not in extra_chips:
            extra_chips.append(source_event_chip)
        linked_active_item_id = str((linked_ongoing or {}).get("active_item_id") or "")
        source_event_ids = _relation_record_ids(record, "关联事件单")
        source_event_id = str(
            record.get("source_event_id")
            or (source_event_ids[0] if source_event_ids else "")
        ).strip()
        source_event_title = _first(
            record.get("event_title"),
            _field(record, "事件描述", "故障维修原因", "故障发生现象描述"),
        )
        linked_target_record_id = str(
            (linked_ongoing or {}).get("target_record_id")
            or (linked_ongoing or {}).get("record_id")
            or ""
        )
        disabled_class = " is-disabled" if disabled_reason else ""
        aria_disabled = "true" if disabled_reason else "false"
        bind_action = ""
        if source_record_id and not linked_ongoing and not disabled_reason:
            candidate = {
                "source_record_id": source_record_id,
                "title": title,
                "building": _record_building(row_source),
                "specialty": _record_specialty(row_source),
                "progress": progress,
            }
            bind_action = (
                '<button class="notice-bind-action" type="button" data-bind-current-manual hidden '
                f'data-candidate="{_e(_json_dumps(candidate))}" aria-label="绑定{_e(title)}到当前手填">绑定当前手填</button>'
            )
        rows.append(
        f"<div class=\"notice-row-wrap\"><a class=\"notice-row{active}{disabled_class}\" href=\"{_e(url)}\" title=\"{_e(disabled_reason or title)}\""
        f" aria-current=\"{'true' if active else 'false'}\""
        f" aria-disabled=\"{aria_disabled}\""
        f" data-row-kind=\"source\""
        f" data-work-type=\"{_e(row_work_type)}\""
        f" data-record-id=\"{_e(record_id)}\""
        f" data-source-record-id=\"{_e(source_record_id)}\""
        f" data-source-event-id=\"{_e(source_event_id)}\""
        f" data-source-event-title=\"{_e(source_event_title)}\""
        f" data-linked-ongoing=\"{'1' if linked_ongoing else '0'}\""
        f" data-active-item-id=\"{_e(linked_active_item_id)}\""
        f" data-target-record-id=\"{_e(linked_target_record_id)}\""
        f" data-site-photo-count=\"{_e(site_photo_count)}\""
        f" data-site-photo-images=\"{_e(_json_dumps(site_photo_images))}\""
        f" data-ali-confirmation-count=\"{_e(ali_confirmation_count)}\""
        f" data-ali-confirmation-images=\"{_e(_json_dumps(ali_confirmation_images))}\""
        f" data-ali-confirmation-confirmed=\"{'1' if _truthy_display(row_source.get('h_building_confirmed')) else '0'}\""
        f" data-ali-confirmation-fresh=\"{'1' if _truthy_display(row_source.get('ali_confirmation_fresh_for_today')) else '0'}\""
        f" data-mop-status=\"{_e(mop_status)}\""
        f" data-action=\"{_e(action)}\""
        f" data-disabled-reason=\"{_e(disabled_reason)}\""
            f" data-title=\"{_e(title)}\""
        f" data-draft=\"{_e(_safe_draft_json_attr(draft))}\">"
            f"<span class=\"row-main\"><strong>{_e(title)}</strong>{_progress_badge(progress)}</span>"
            f"{_row_meta(_record_building(row_source), _record_specialty(row_source), progress=progress, extra_chips=extra_chips)}"
            f"</a>{bind_action}</div>"
        )
    return "\n".join(rows)


def _ongoing_rows(
    items: list[dict[str, Any]],
    *,
    scope: str,
    work_type: str,
    month: str = "",
    selected_id: str,
    pending_page: int = 1,
    ongoing_page: int = 1,
) -> str:
    filter_work_type = "" if work_type == ALL_WORK_TYPE else work_type
    filtered = [
        item
        for item in items
        if _item_work_type(item) != "event"
        and (not filter_work_type or _item_work_type(item) == filter_work_type)
    ]
    if not filtered:
        return "<div class=\"empty\">当前没有未结束通告</div>"
    rows: list[str] = []
    for item in filtered:
        active_id = str(item.get("active_item_id") or item.get("target_record_id") or item.get("record_id") or "")
        row_work_type = _item_work_type(item)
        remote_target_record_id = _remote_target_record_id(item)
        url = _query_url(
            "/workbench-lite",
            scope=scope,
            work_type=work_type,
            month=month,
            active_item_id=active_id,
            pending_page=pending_page,
            ongoing_page=ongoing_page,
        )
        active = " active" if active_id == selected_id else ""
        title = _record_display_title(item)
        draft = _draft_from_record(item, work_type=row_work_type)
        target_record_id = remote_target_record_id
        source_record_id = _explicit_source_id(item)
        source_event_id = _first(
            item.get("source_event_id"),
            item.get("related_event_record_id"),
        )
        source_event_title = _first(
            item.get("event_title"),
            item.get("source_event_title"),
            _field(item, "事件描述", "故障维修原因", "故障发生现象描述"),
        )
        status = _ongoing_display_status(item)
        site_photo_count = _site_photo_count(item)
        site_photo_images = _attachment_items(item, "local_site_images")
        ali_confirmation_images = _attachment_items(item, "local_ali_confirmation_images")
        ali_confirmation_count = max(
            _to_int(item.get("ali_confirmation_screenshot_count"), 0),
            len(ali_confirmation_images),
        )
        mop_status = _mop_status_text(item, row_work_type)
        needs_site_class = " needs-site-photo" if row_work_type in SITE_PHOTO_REQUIRED_WORK_TYPES and site_photo_count <= 0 else ""
        needs_mop_class = " needs-mop" if row_work_type == "maintenance" and ("未" in mop_status or not mop_status) else ""
        rows.append(
        f"<a class=\"ongoing-row{active}{needs_site_class}{needs_mop_class}\" href=\"{_e(url)}\" title=\"{_e(title)}\""
        f" aria-current=\"{'true' if active else 'false'}\""
        f" data-row-kind=\"ongoing\""
        f" data-polling-group-id=\"{_e(str(item.get('polling_work_order_group_id') or ''))}\""
        f" data-direct-navigation=\"\""
        f" data-local-only=\"0\""
        f" data-work-type=\"{_e(row_work_type)}\""
        f" data-active-item-id=\"{_e(active_id)}\""
        f" data-record-id=\"{_e(str(item.get('record_id') or target_record_id or ''))}\""
        f" data-target-record-id=\"{_e(target_record_id)}\""
        f" data-source-record-id=\"{_e(source_record_id)}\""
        f" data-source-event-id=\"{_e(source_event_id)}\""
        f" data-source-event-title=\"{_e(source_event_title)}\""
        f" data-site-photo-count=\"{_e(site_photo_count)}\""
        f" data-site-photo-images=\"{_e(_json_dumps(site_photo_images))}\""
        f" data-ali-confirmation-count=\"{_e(ali_confirmation_count)}\""
        f" data-ali-confirmation-images=\"{_e(_json_dumps(ali_confirmation_images))}\""
        f" data-ali-confirmation-confirmed=\"{'1' if _truthy_display(item.get('h_building_confirmed')) else '0'}\""
        f" data-ali-confirmation-fresh=\"{'1' if _truthy_display(item.get('ali_confirmation_fresh_for_today')) else '0'}\""
        f" data-mop-status=\"{_e(mop_status)}\""
        f" data-action=\"{'update' if target_record_id else 'start'}\""
            f" data-title=\"{_e(title)}\""
        f" data-draft=\"{_e(_safe_draft_json_attr(draft))}\">"
            f"<span class=\"row-main\"><strong>{_e(title)}</strong>{_progress_badge(status)}</span>"
            f"{_row_meta(_record_building(item), _record_specialty(item), extra_chips=_record_extra_chips(item, row_work_type, ongoing=True))}"
            "</a>"
        )
    return "\n".join(rows)


def _attention_rows(
    items: list[dict[str, Any]],
    *,
    work_type: str,
    scope: str,
    month: str = "",
    pending_page: int | str = 1,
    ongoing_page: int | str = 1,
) -> str:
    rows: list[str] = []
    filter_work_type = "" if work_type == ALL_WORK_TYPE else work_type
    for item in items or []:
        if filter_work_type and _item_work_type(item) != filter_work_type:
            continue
        status_text = " ".join(
            str(value or "")
            for value in [
                item.get("status"),
                item.get("phase"),
                item.get("error"),
                item.get("last_error"),
                item.get("failure_reason"),
            ]
        )
        if not any(flag in status_text for flag in ("失败", "错误", "异常", "重试", "缺失", "不存在", "待处理")):
            continue
        title = _record_title(item)
        reason = str(item.get("error") or item.get("last_error") or item.get("failure_reason") or item.get("status") or "需要处理").strip()
        active_id = str(item.get("active_item_id") or item.get("target_record_id") or item.get("record_id") or "").strip()
        detail_url = _query_url(
            "/workbench-lite",
            scope=scope,
            work_type=work_type,
            month=month,
            active_item_id=active_id,
            pending_page=pending_page,
            ongoing_page=ongoing_page,
        )
        action_label = "重新绑定目标记录" if any(
            flag in reason for flag in ("目标多维记录不存在", "RecordIdNotFound", "record_id不存在", "缺少目标")
        ) else "打开处理"
        rows.append(
            "<article class=\"attention-row\">"
            f"<strong>{_e(title or '待处理通告')}</strong>"
            f"<span>{_e(reason[:120])}</span>"
            "<div class=\"attention-actions\">"
            f"<a class=\"btn ghost\" href=\"{_e(detail_url)}\">{_e(action_label)}</a>"
            "</div>"
            "</article>"
        )
    return "\n".join(rows) or "<div class=\"empty compact\">当前没有需要处理的问题</div>"


def _selected_source(
    records: list[dict[str, Any]],
    record_id: str,
    *,
    fallback_to_first: bool = True,
) -> dict[str, Any] | None:
    if not records:
        return None
    if record_id:
        for record in records:
            if str(record.get("record_id") or record.get("source_record_id") or "") == record_id:
                return record
    return records[0] if fallback_to_first else None


def _selected_ongoing(items: list[dict[str, Any]], active_item_id: str) -> dict[str, Any] | None:
    if not active_item_id:
        return None
    for item in items or []:
        candidates = {
            str(item.get("active_item_id") or ""),
            str(item.get("target_record_id") or ""),
            str(item.get("record_id") or ""),
        }
        if active_item_id in candidates:
            return item
    return None


def _linked_ongoing_for_source(
    record: dict[str, Any] | None,
    ongoing_items: list[dict[str, Any]] | None,
) -> dict[str, Any] | None:
    if not isinstance(record, dict):
        return None
    source_record_id = _source_id(record)
    work_type = _item_work_type(record)
    if not source_record_id:
        return None

    embedded = record.get("linked_ongoing")
    if isinstance(embedded, dict):
        candidates = [embedded]
    else:
        candidates = [
            item
            for item in ongoing_items or []
            if isinstance(item, dict)
            and _item_work_type(item) == work_type
            and _explicit_source_id(item) == source_record_id
        ]
    if len(candidates) != 1:
        return None

    candidate = candidates[0]
    if _item_work_type(candidate) != work_type:
        return None
    candidate_source_id = _explicit_source_id(candidate) or source_record_id
    if candidate_source_id != source_record_id:
        return None
    active_item_id = str(candidate.get("active_item_id") or "").strip()
    target_record_id = str(candidate.get("target_record_id") or "").strip()
    candidate_record_id = str(candidate.get("record_id") or "").strip()
    if not target_record_id and candidate_record_id != source_record_id:
        target_record_id = candidate_record_id
    if not target_record_id:
        return None

    linked = dict(record)
    linked.update(candidate)
    linked["work_type"] = work_type
    linked["source_record_id"] = source_record_id
    if active_item_id:
        linked["active_item_id"] = active_item_id
    if target_record_id:
        linked["target_record_id"] = target_record_id
        linked["record_id"] = target_record_id
    linked["source_progress"] = _record_progress(record)
    linked["source_status"] = linked["source_progress"]
    return linked


def _source_link_options(
    records: list[dict[str, Any]],
    ongoing_items: list[dict[str, Any]],
    *,
    work_type: str,
) -> list[dict[str, str]]:
    used_source_ids = {
        str(item.get("source_record_id") or "").strip()
        for item in ongoing_items or []
        if _item_work_type(item) == work_type and str(item.get("source_record_id") or "").strip()
    }
    options: list[dict[str, str]] = []
    for record in records or []:
        if _item_work_type(record) != work_type:
            continue
        source_id = _source_id(record)
        if not source_id or source_id in used_source_ids:
            continue
        progress = _record_progress(record)
        if _record_disabled_reason(progress) or not any(
            flag in progress
            for flag in ("未开始", "进行中", "未结束")
        ):
            continue
        options.append(
            {
                "source_record_id": source_id,
                "title": _record_title(record),
                "building": _record_building(record),
                "specialty": _record_specialty(record),
                "progress": progress,
            }
        )
    return options


def _manual_source_binding_panel(
    options: list[dict[str, str]] | None = None,
    *,
    required: bool = True,
) -> str:
    recommendations: list[str] = []
    for item in (options or [])[:3]:
        candidate = {
            key: str(item.get(key) or "")
            for key in ("source_record_id", "title", "building", "specialty", "progress")
        }
        meta = " · ".join(
            value for value in (candidate["progress"], candidate["building"], candidate["specialty"]) if value
        )
        recommendations.append(
            '<button class="manual-source-recommendation" type="button" data-manual-quick-source '
            f'data-candidate="{_e(_json_dumps(candidate))}">'
            f'<strong>{_e(candidate["title"] or "未命名计划通告")}</strong>'
            f'<small>{_e(meta or "可绑定")}</small></button>'
        )
    recommendation_html = (
        '<div class="manual-source-recommendation-list">'
        + "".join(recommendations)
        + '</div><button class="btn ghost" type="button" data-manual-binding-mode="bind">查看全部计划通告</button>'
        if recommendations
        else (
            '<p class="manual-source-empty">当前筛选范围没有可绑定记录，可选择不绑定。</p>'
            if required
            else '<p class="manual-source-empty">当前筛选范围没有可绑定的源表事项。</p>'
        )
    )
    heading = "计划通告关联（必须选择一种）" if required else "源表事项关联（更新前可选）"
    status = "请选择绑定方式" if required else "尚未绑定源表事项"
    bind_label = "绑定已有计划通告（推荐）" if required else "绑定源表事项"
    unbound_button = (
        '<button class="btn ghost" type="button" data-manual-binding-mode="unbound" '
        'aria-pressed="false">不绑定，作为独立通告</button>'
        if required
        else ""
    )
    return f"""
        <section class="manual-source-binding" data-manual-source-binding>
          <input type="hidden" name="manual_binding_required" value="1">
          <input type="hidden" name="manual_binding_choice" value="">
          <input type="hidden" name="source_record_id" value="">
          <div class="manual-source-binding-head">
            <strong>{_e(heading)}</strong>
            <span id="lite-manual-binding-status">{_e(status)}</span>
          </div>
          <div data-plan-match role="status" hidden></div>
          <div class="manual-source-binding-actions">
            <button class="btn ghost" type="button" data-manual-binding-mode="bind" aria-pressed="false">{_e(bind_label)}</button>
            {unbound_button}
          </div>
          <p class="manual-binding-hint" role="status" hidden>先选择办理方式，再填写通告。已有计划可直接关联，系统会带入计划内容。</p>
          <div class="manual-source-recommendations"><span>同楼栋、同类型的可绑定记录</span>{recommendation_html}</div>
        </section>
    """


def _source_link_select(
    *,
    ongoing_item: dict[str, Any] | None,
    current_source_id: str,
    options: list[dict[str, str]],
) -> str:
    if current_source_id:
        rebind_button = (
            '<button class="btn ghost" type="button" '
            'data-manual-binding-mode="bind">重新绑定</button>'
            if ongoing_item and _item_work_type(ongoing_item) in BINDABLE_TARGET_WORK_TYPES
            else ""
        )
        return (
            "<section class=\"source-link-field readonly\"><span>源表</span>"
            "<div class=\"source-link-title\">已关联</div>"
            f"{rebind_button}"
            f"<input type=\"hidden\" name=\"source_record_id\" value=\"{_e(current_source_id)}\">"
            "</section>"
        )
    if ongoing_item and _item_work_type(ongoing_item) in BINDABLE_TARGET_WORK_TYPES:
        return _manual_source_binding_panel(options, required=False)
    if not options:
        return (
            "<label class=\"source-link-field readonly\"><span>源表</span>"
            "<div class=\"source-link-title\">未关联</div>"
            "</label>"
        )
    option_html = [
        "<option value=\"\">不关联源表记录</option>"
    ]
    for item in options:
        label = " · ".join(
            part for part in [
                item.get("progress") or "",
                item.get("building") or "",
                item.get("specialty") or "",
                item.get("title") or "",
            ] if part
        )
        option_html.append(
            f"<option value=\"{_e(item.get('source_record_id'))}\">{_e(label)}</option>"
        )
    return (
        "<label class=\"source-link-field\"><span>源表</span>"
        "<div class=\"source-link-title\">可关联</div>"
        f"<select name=\"source_record_id\">{''.join(option_html)}</select>"
        "</label>"
    )


def _target_link_panel(work_type: str, target_record_id: str) -> str:
    work = _work_type(work_type)
    if work not in BINDABLE_TARGET_WORK_TYPES:
        return ""
    normalized_target_id = str(target_record_id or "").strip()
    linked = bool(normalized_target_id) and not is_local_record_id(
        normalized_target_id
    )
    status_text = "已绑定" if linked else "未绑定"
    return f"""
        <section class="target-link-panel">
          <div>
            <strong>目标多维</strong>
            <span id="lite-target-link-status">{_e(status_text)}</span>
          </div>
          <button class="btn ghost" id="lite-target-search" type="button">{_e('更换' if linked else '查找')}</button>
        </section>
    """


def _repair_event_link_panel(
    source: dict[str, Any],
    *,
    visible: bool,
    repair_management_record_id: str = "",
) -> str:
    event_record_ids = _relation_record_ids(source, "关联事件单")
    event_record_id = str(
        source.get("source_event_id")
        or (event_record_ids[0] if event_record_ids else "")
    ).strip()
    event_title = _first(
        source.get("event_title"),
        _field(source, "事件描述", "故障维修原因", "故障发生现象描述"),
    )
    status = event_title or ("已关联事件" if event_record_id else "未选择")
    repair_management_record_id = str(
        repair_management_record_id
        or source.get("repair_management_record_id")
        or ""
    ).strip()
    hidden_attr = "" if visible else " hidden"
    return f"""
        <section class="repair-event-link-panel" data-repair-event-link{hidden_attr}>
          <input type="hidden" name="related_event_record_id" value="{_e(event_record_id)}">
          <input type="hidden" name="repair_management_record_id" value="{_e(repair_management_record_id)}">
          <div>
            <strong>对应事件</strong>
            <span id="lite-repair-event-link-status">{_e(status)}</span>
          </div>
          <button class="btn ghost" id="lite-repair-event-open" type="button">对应事件关联</button>
        </section>
    """


def _mop_next_action_panel(
    *,
    scope: str,
    work_type: str,
    source_record_id: str,
    mop_status: str,
) -> str:
    if _work_type(work_type) != "maintenance":
        return ""
    params: dict[str, Any] = {"scope": scope}
    if source_record_id:
        params["source_record_id"] = source_record_id
    mop_url = _query_url("/engineer/mop", **params)
    status = mop_status or "MOP未绑定"
    if "已上传" in status or "已确认" in status:
        title = "维护单"
        detail = ""
        action = "查看MOP"
        tone = "ok"
    elif "未绑定" in status:
        title = "维护单"
        detail = ""
        action = "绑定MOP"
        tone = "warn"
    else:
        title = "维护单"
        detail = ""
        action = "处理MOP"
        tone = "ready"
    detail_html = f"<span>{_e(detail)}</span>" if detail else ""
    return (
        f"<section class=\"mop-action-panel {tone}\">"
        "<div>"
        f"<strong>{_e(title)}</strong>"
        f"{detail_html}"
        f"<em>{_e(status)}</em>"
        "</div>"
        f"<a class=\"btn ghost\" href=\"{_e(mop_url)}\">{_e(action)}</a>"
        "</section>"
    )


def _completion_hint(work_type: str) -> str:
    if work_type in {"maintenance", "change", "repair"}:
        return "整条通告任意一次上传过现场图片后即可结束，后端按累计现场图片校验。"
    return "当前类型结束不强制上传现场图片。"


def _detail_mode_note(
    *,
    ongoing_item: dict[str, Any] | None,
    manual: bool,
    parsed_draft: dict[str, str] | None,
    source_record_id: str,
    target_record_id: str,
) -> str:
    if ongoing_item:
        if source_record_id and target_record_id:
            return ""
        if target_record_id:
            return ""
    if manual or parsed_draft:
        return "纯手填"
    if ongoing_item:
        return "需绑定目标"
    if source_record_id:
        return ""
    return "待选择"


def _local_event_ongoing_detail(
    item: dict[str, Any],
    *,
    scope: str,
    source_month: str,
    is_admin: bool,
    can_delete: bool = False,
) -> str:
    title = _record_display_title(item)
    active_item_id = str(item.get("active_item_id") or "").strip()
    record_id = str(item.get("record_id") or active_item_id).strip()
    source_record_id = _explicit_source_id(item)
    notice_text = str(item.get("text") or item.get("content") or "").strip()
    delete_action = (
        '<button class="btn danger-ghost" type="button" '
        'data-ongoing-delete-mode="remote">删除通告</button>'
    ) if can_delete else ""
    notice_text_html = (
        f'<pre class="local-event-text">{_e(notice_text)}</pre>'
        if notice_text
        else ""
    )
    return f"""
      <form id="lite-notice-form" class="detail-form local-event-detail"
            data-action="" data-detail-mode="ongoing" data-work-type="event"
            data-local-only="1">
        <input type="hidden" name="scope" value="{_e(scope)}">
        <input type="hidden" name="source_month" value="{_e(source_month)}">
        <input type="hidden" name="work_type" value="event">
        <input type="hidden" name="notice_type" value="事件通告">
        <input type="hidden" name="manual" value="">
        <input type="hidden" name="manual_id" value="">
        <input type="hidden" name="record_id" value="{_e(record_id)}">
        <input type="hidden" name="source_record_id" value="{_e(source_record_id)}">
        <input type="hidden" name="target_record_id" value="">
        <input type="hidden" name="active_item_id" value="{_e(active_item_id)}">
        <input type="hidden" name="title" value="{_e(title)}">
        <header class="detail-head">
          <span>事件</span>
          <strong>{_e(title)}</strong>
          <small class="detail-mode-note">未上传</small>
        </header>
        {notice_text_html}
        <div class="form-actions">
          <span id="lite-job-status" class="job-status" aria-live="polite">仅本地显示</span>
          {delete_action}
        </div>
      </form>
    """


def _detail_form(
    *,
    record: dict[str, Any] | None,
    ongoing_item: dict[str, Any] | None,
    scope: str,
    work_type: str,
    manual: bool,
    source_month: str = "",
    parsed_draft: dict[str, Any] | None = None,
    parsed_action: str = "",
    source_link_options: list[dict[str, str]] | None = None,
    is_admin: bool = False,
    can_delete: bool = False,
    prefill_draft: dict[str, str] | None = None,
    prefill_source_record_id: str = "",
    prefill_target_record_id: str = "",
    prefill_action: str = "",
    prefill_context_id: str = "",
    draft_key: dict[str, str] | None = None,
) -> str:
    source = ongoing_item or record or {}
    if (
        ongoing_item
        and _item_work_type(source) == "event"
        and not _remote_target_record_id(source)
    ):
        return _local_event_ongoing_detail(
            source,
            scope=scope,
            source_month=source_month,
            is_admin=is_admin,
            can_delete=can_delete,
        )
    work = _work_type(work_type) if work_type else _item_work_type(source)
    explicit_prefill_source_id = str(prefill_source_record_id or "").strip()
    source_id_hint = str(source.get("source_record_id") or "").strip()
    record_id_hint = str(source.get("record_id") or "").strip()
    local_ongoing = bool(
        ongoing_item
        and not _remote_target_record_id(source)
        and (not source_id_hint or is_local_record_id(source_id_hint))
        and (
            source.get("_is_placeholder_record")
            or (record_id_hint and is_local_record_id(record_id_hint))
            or (source_id_hint and is_local_record_id(source_id_hint))
            or (not record_id_hint and not source_id_hint)
        )
    )
    effective_manual = bool(
        (not ongoing_item and (manual or parsed_draft))
        or local_ongoing
        or (
            not ongoing_item
            and not record
            and not explicit_prefill_source_id
        )
    )
    draft = _draft_from_record(
        source,
        manual=effective_manual and not ongoing_item,
        work_type=work,
    )
    if parsed_draft:
        if "title" in parsed_draft:
            draft.pop("_auto_title_prefix", None)
        draft.update(parsed_draft)
    if prefill_draft:
        if "title" in prefill_draft and prefill_draft["title"] != draft.get("title"):
            draft.pop("_auto_title_prefix", None)
        draft.update(prefill_draft)
        draft["start_time"] = _datetime_local(draft.get("start_time"))
        draft["end_time"] = _datetime_local(draft.get("end_time"))
    action = "start" if effective_manual or not ongoing_item else "update"
    if record and not ongoing_item:
        action = _action_for_record(record)
    if parsed_action in {"start", "update", "end"}:
        action = parsed_action
    if prefill_draft and prefill_action in {"start", "update", "end"}:
        action = prefill_action
    record_id = (
        explicit_prefill_source_id
        if prefill_draft
        else (
            ""
            if effective_manual
            else str(
                (record or {}).get("record_id")
                or (record or {}).get("source_record_id")
                or ""
            )
        )
    )
    source_record_id = (
        explicit_prefill_source_id
        if prefill_draft
        else ("" if effective_manual else str(source.get("source_record_id") or record_id))
    )
    target_record_id = (
        str(prefill_target_record_id or "").strip()
        if prefill_draft
        else (_remote_target_record_id(source) if ongoing_item else "")
    )
    if ongoing_item and not target_record_id:
        action = "start"
    elif ongoing_item and target_record_id and action == "start":
        # An independent notice keeps its lifecycle after a plan is linked.
        action = "update"
    if draft_key is not None and target_record_id:
        draft_key.update(scope=scope, work_type=work, target_record_id=target_record_id)
    active_item_id = (
        str(source.get("active_item_id") or target_record_id or source_record_id or "")
        if ongoing_item
        else ""
    )
    site_photo_count = _site_photo_count(source)
    site_photo_images = _attachment_items(source, "local_site_images")
    ali_confirmation_images = _attachment_items(
        source,
        "local_ali_confirmation_images",
    )
    ali_confirmation_count = max(
        _to_int(source.get("ali_confirmation_screenshot_count"), 0),
        len(ali_confirmation_images),
    )
    ali_required = bool(ongoing_item and (
        published_maintenance_requires_ali_confirmation(source) if work == "maintenance"
        else requires_ali_confirmation(NOTICE_TYPE_BY_WORK_TYPE.get(work), source)
    ))
    h_building_confirmed = bool(source.get("h_building_confirmed"))
    ali_confirmation_fresh_for_today = _truthy_display(
        source.get("ali_confirmation_fresh_for_today")
    )
    mop_status = _mop_status_text(source, work)
    require_manual_binding = bool(
        not source_record_id
        and (not prefill_draft or (action == "start" and not active_item_id and not target_record_id and not prefill_context_id))
        and (
            effective_manual
            or ongoing_item and work in BINDABLE_TARGET_WORK_TYPES
        )
    )
    source_link_html = (
        _manual_source_binding_panel(source_link_options, required=action == "start")
        if require_manual_binding
        else _source_link_select(
            ongoing_item=ongoing_item,
            current_source_id=source_record_id,
            options=source_link_options or [],
        )
    )
    hidden_source_input = "" if source_link_html else f'<input type="hidden" name="source_record_id" value="{_e(source_record_id)}">'
    title = (
        "维修单生成检修通告"
        if prefill_draft
        else (
            "解析粘贴通告"
            if parsed_draft
            else (
                "纯手填通告"
                if effective_manual
                else (_record_title(source) or "选择左侧事项")
            )
        )
    )
    disabled = "" if source or effective_manual or prefill_draft else " disabled"
    detail_mode = "ongoing" if ongoing_item else ("manual" if effective_manual else "source")
    mode_note = _detail_mode_note(
        ongoing_item=ongoing_item,
        manual=effective_manual,
        parsed_draft=parsed_draft,
        source_record_id=source_record_id,
        target_record_id=target_record_id,
    )
    mode_note_html = (
        f"<small class=\"detail-mode-note\">{_e(mode_note)}</small>"
        if mode_note
        else "<small class=\"detail-mode-note\" hidden></small>"
    )
    mop_action_panel = _mop_next_action_panel(
        scope=scope,
        work_type=work,
        source_record_id=source_record_id,
        mop_status=mop_status,
    )
    repair_event_link_panel = (
        _repair_event_link_panel(
            source,
            visible=bool(source_record_id) or bool(ongoing_item),
            repair_management_record_id=str(
                source.get("repair_management_record_id")
                or prefill_context_id
                or (
                    source_record_id
                    if source_record_id and not effective_manual
                    else ""
                )
            ).strip(),
        )
        if work == "repair"
        else ""
    )
    if ongoing_item and target_record_id:
        action_buttons = (
            "<button class=\"btn primary\" type=\"submit\" name=\"submit_action\" value=\"update\">发送更新</button>"
            "<button class=\"btn danger\" type=\"submit\" name=\"submit_action\" value=\"end\">发送结束</button>"
        )
    elif ongoing_item:
        action_buttons = (
            '<button class="btn primary" type="submit" '
            'name="submit_action" value="start">发送开始</button>'
        )
    else:
        submit_label = {"start": "开始", "update": "更新", "end": "结束"}.get(action, "更新")
        action_buttons = (
            f"<button class=\"btn primary\" type=\"submit\" name=\"submit_action\" value=\"{_e(action)}\"{disabled}>发送{_e(submit_label)}</button>"
        )
    if ongoing_item and can_delete:
        action_buttons += '<button class="btn danger-ghost" type="button" data-ongoing-delete-mode="remote">删除通告</button>'
    datalists = (
        f"<datalist id=\"specialty-options\">{''.join(f'<option value=\"{_e(item)}\"></option>' for item in SPECIALTY_OPTIONS)}</datalist>"
        f"<datalist id=\"maintenance-cycle-options\">{''.join(f'<option value=\"{_e(item)}\"></option>' for item in MAINTENANCE_CYCLE_OPTIONS)}</datalist>"
    )
    notice_type_value = str(draft.get("notice_type") or NOTICE_TYPE_BY_WORK_TYPE.get(work, "维保通告")).strip()
    if work == "power" and notice_type_value not in POWER_NOTICE_TYPES:
        notice_type_value = NOTICE_TYPE_BY_WORK_TYPE.get(work, "上电通告")
    notice_type_input = (
        ""
        if work == "power"
        else f"<input type=\"hidden\" name=\"notice_type\" value=\"{_e(notice_type_value)}\">"
    )
    converted_hidden_inputs = "".join(
        f"<input type=\"hidden\" name=\"{_e(key)}\" value=\"{_e(draft.get(key) or '')}\">"
        for key in [
            "source_work_type",
            "converted_from_work_type",
            "converted_to_work_type",
            "sync_maintenance_target",
            "paired_maintenance_target_record_id",
            "paired_maintenance_original_title",
            "paired_maintenance_actual_start_time",
        ]
    )
    manual_id = ""
    if effective_manual:
        context_id = str(prefill_context_id or "").strip()
        manual_id = (
            f"manual:repair-management:{context_id}"
            if context_id
            else (
                f"manual:lite:{scope}:{work}:{active_item_id}"
                if active_item_id
                else f"manual:lite:{scope}:{work}:{uuid.uuid4().hex}"
            )
        )
    parsed_keys_attr = (
        f' data-parsed-keys="{_e(_json_dumps(list(parsed_draft)))}"'
        if work != "event" and parsed_draft else ""
    )
    draft_context = hashlib.sha256(_json_dumps({
        "scope": scope, "work_type": work, "notice_type": notice_type_value,
        "source_record_id": source_record_id, "target_record_id": target_record_id,
        "active_item_id": active_item_id, "month": source_month,
        "title": _record_title(source), "building": _record_building(source),
        "cycle": _first(source.get("maintenance_cycle"), _field(source, "维护周期", "维保周期")),
    }).encode("utf-8")).hexdigest()
    cycle_rules_attr = (f' data-maintenance-cycle-rules="{_e(_json_dumps(maintenance_cycle_rules()))}"'
        if work == 'maintenance' and notice_type_value == '维保通告' else '')
    cycle_warning_html = '<div id="lite-cycle-warning" class="notice-cycle-warning" role="status" hidden></div>' if cycle_rules_attr else ''
    return f"""
      <form id="lite-notice-form" class="detail-form" data-action="{_e(action)}" data-detail-mode="{_e(detail_mode)}" data-work-type="{_e(work)}" data-draft-context="{draft_context}"{parsed_keys_attr}{cycle_rules_attr}>
        {datalists}
        <input type="hidden" name="scope" value="{_e(scope)}">
        <input type="hidden" name="source_month" value="{_e(source_month)}">
        <input type="hidden" name="work_type" value="{_e(work)}">
        {notice_type_input}
        {converted_hidden_inputs}
        <input type="hidden" name="manual" value="{_e('1' if effective_manual else '')}">
        <input type="hidden" name="manual_id" value="{_e(manual_id)}">
        <input type="hidden" name="record_id" value="{_e(record_id)}">
        {hidden_source_input}
        <input type="hidden" name="target_record_id" value="{_e(target_record_id)}">
        <input type="hidden" name="active_item_id" value="{_e(active_item_id)}">
        <input type="hidden" name="site_photo_count" value="{_e(site_photo_count)}">
        <input type="hidden" name="mop_status" value="{_e(mop_status)}">
        <header class="detail-head">
          <span>{_e(WORK_TYPE_LABELS.get(work, '通告'))}</span>
          <strong>{_e(title)}</strong>
          {mode_note_html}
        </header>
        {mop_action_panel}
        {source_link_html}
        {repair_event_link_panel}
        {_target_link_panel(work, target_record_id)}
        {_form_fields(work, draft, scope=scope)}
        <fieldset data-dingtalk-picker><legend>钉钉群推送（必选，至少一个；后续更新/结束沿用）</legend><input type="hidden" name="dingtalk_robot_ids_json" value="[]"><div data-dingtalk-options style="display:flex;flex-wrap:wrap;gap:8px 18px"></div></fieldset>
        {cycle_warning_html}
        {_polling_work_order_selector(work)}
        {_polling_work_order_status({**source, "target_record_id": target_record_id}, work)}
        {_site_photo_uploader(work, site_photo_count, site_photo_images)}
        {_change_confirmation_uploader(work, target_record_id=target_record_id, existing_count=ali_confirmation_count, confirmed=h_building_confirmed, fresh_for_today=ali_confirmation_fresh_for_today, existing_images=ali_confirmation_images, required=ali_required)}
        <section class="notice-preview" aria-live="polite">
          <div class="preview-head">
            <div class="preview-heading"><span>发送预览</span><span id="lite-preview-action" class="preview-action"></span></div>
            <button class="preview-toggle" type="button" data-preview-toggle aria-expanded="false" aria-controls="lite-notice-preview">展开全文</button>
          </div>
          <pre id="lite-notice-preview" tabindex="0" aria-label="待发送的通告全文"></pre>
          <p id="lite-completion-hint" class="preview-note">{_e(_completion_hint(work))}</p>
        </section>
        <div class="form-actions notice-submit-bar">
          <div class="notice-submit-context">
            <input type="hidden" name="actual_action_time" data-auto-actual-time="1">
            <span id="lite-action-reason" class="action-reason" aria-live="polite">请先确认标题和进度。</span>
          </div>
          <div class="notice-submit-toolbar">
            <span id="lite-job-status" class="job-status" aria-live="polite">等待操作</span>
            <div class="form-action-buttons">{action_buttons}</div>
          </div>
        </div>
      </form>
    """


def render_workbench_lite(
    *,
    payload: dict[str, Any],
    session: dict[str, Any],
    scope: str,
    work_type: str,
    month: str = "",
    search: str = "",
    specialty: str = "",
    record_id: str = "",
    active_item_id: str = "",
    pending_page: int | str = 1,
    ongoing_page: int | str = 1,
    manual: bool = False,
    scope_options: list[dict[str, Any]] | None = None,
    parsed_draft: dict[str, str] | None = None,
    parsed_action: str = "",
    paste_text: str = "",
    notice_undos: list[dict[str, Any]] | None = None,
    prefill_draft: dict[str, str] | None = None,
    prefill_source_record_id: str = "",
    prefill_target_record_id: str = "",
    prefill_action: str = "",
    prefill_context_id: str = "",
    detail_only: bool = False,
    detail_draft_key: dict[str, str] | None = None,
) -> str:
    from .module_access import MODULE_IDS, NOTICE_MODULES, filter_workbench
    module_grants = set(session.get("allowed_modules", MODULE_IDS))
    payload = filter_workbench(payload, module_grants)
    notice_undos = [item for item in (notice_undos or []) if _item_work_type(item) in module_grants]
    records = payload.get("records") if isinstance(payload.get("records"), list) else []
    ongoing = (
        [
            item
            for item in payload.get("ongoing", [])
            if isinstance(item, dict) and _item_work_type(item) != "event"
        ]
        if isinstance(payload.get("ongoing"), list)
        else []
    )
    payload_filters = (
        payload.get("filters")
        if isinstance(payload.get("filters"), dict)
        else {}
    )
    selected_month = str(
        month
        or payload_filters.get("default_month")
        or f"{dt.datetime.now().month}月"
    ).strip()
    month_options = [
        str(item or "").strip()
        for item in (payload_filters.get("months") or [])
        if str(item or "").strip()
    ]
    if not month_options:
        current_start = dt.datetime(dt.datetime.now().year, dt.datetime.now().month, 1)
        previous_day = current_start - dt.timedelta(days=1)
        month_options = [
            f"{current_start.month}月",
            f"{previous_day.month}月",
        ]
    if selected_month and selected_month not in month_options:
        month_options.insert(0, selected_month)
    daily = payload.get("daily_summary") if isinstance(payload.get("daily_summary"), dict) else {}
    stats = daily.get("stats") if isinstance(daily.get("stats"), dict) else {}
    view_work = _view_work_type(work_type)
    work_filter = "" if view_work == ALL_WORK_TYPE else view_work
    back_url = "/?" + urlencode({"entry": view_work}) if view_work in WORK_TYPE_LABELS else "/"
    payload_record_counts = payload.get("record_type_counts") if isinstance(payload.get("record_type_counts"), dict) else {}
    payload_ongoing_counts = payload.get("ongoing_type_counts") if isinstance(payload.get("ongoing_type_counts"), dict) else {}
    fallback_record_counts = {key: 0 for key in WORK_TYPE_LABELS}
    fallback_ongoing_counts = {key: 0 for key in WORK_TYPE_LABELS}
    for record in records:
        record_work = _item_work_type(record)
        fallback_record_counts[record_work] = fallback_record_counts.get(record_work, 0) + 1
    for item in ongoing:
        item_work = _item_work_type(item)
        fallback_ongoing_counts[item_work] = fallback_ongoing_counts.get(item_work, 0) + 1
    record_counts = {
        key: _to_int(payload_record_counts.get(key), fallback_record_counts.get(key, 0))
        for key in WORK_TYPE_LABELS
    }
    ongoing_counts = {
        key: _to_int(payload_ongoing_counts.get(key), fallback_ongoing_counts.get(key, 0))
        for key in WORK_TYPE_LABELS
    }
    record_counts[ALL_WORK_TYPE] = sum(record_counts.get(key, 0) for key in WORK_TYPE_LABELS)
    ongoing_counts[ALL_WORK_TYPE] = sum(
        ongoing_counts.get(key, 0) for key in WORK_TYPE_LABELS
    )
    records_pagination = (
        payload.get("records_pagination")
        if isinstance(payload.get("records_pagination"), dict)
        else {}
    )
    ongoing_pagination = (
        payload.get("ongoing_pagination")
        if isinstance(payload.get("ongoing_pagination"), dict)
        else {}
    )
    sorted_records = sorted(records, key=_record_sort_key)
    filtered_ongoing = [
        item for item in ongoing if not work_filter or _item_work_type(item) == work_filter
    ]
    if records_pagination:
        visible_records = sorted_records
        pending_page_num = _page_number(records_pagination.get("page"))
        pending_pages = max(1, _to_int(records_pagination.get("total_pages"), 1))
        current_pending_count = _to_int(records_pagination.get("total"), len(sorted_records))
        pending_page_size = max(1, _to_int(records_pagination.get("page_size"), PENDING_PAGE_SIZE))
    else:
        pending_page_num = _page_number(pending_page)
        visible_records, pending_page_num, pending_pages = _page_slice(
            sorted_records,
            pending_page_num,
            PENDING_PAGE_SIZE,
        )
        current_pending_count = len(sorted_records)
        pending_page_size = PENDING_PAGE_SIZE
    if ongoing_pagination:
        visible_ongoing = filtered_ongoing
        ongoing_page_num = _page_number(ongoing_pagination.get("page"))
        ongoing_pages = max(1, _to_int(ongoing_pagination.get("total_pages"), 1))
        current_ongoing_count = _to_int(ongoing_pagination.get("total"), len(filtered_ongoing))
        ongoing_page_size = max(1, _to_int(ongoing_pagination.get("page_size"), ONGOING_PAGE_SIZE))
    else:
        ongoing_page_num = _page_number(ongoing_page)
        visible_ongoing, ongoing_page_num, ongoing_pages = _page_slice(
            filtered_ongoing,
            ongoing_page_num,
            ONGOING_PAGE_SIZE,
        )
        current_ongoing_count = len(filtered_ongoing)
        ongoing_page_size = ONGOING_PAGE_SIZE
    effective_record_id = str(prefill_source_record_id or record_id or "").strip()
    detail_requested = bool(
        effective_record_id
        or active_item_id
        or manual
        or parsed_draft
        or prefill_draft
        or prefill_source_record_id
        or prefill_context_id
    )
    pager_base = {
        "scope": scope,
        "work_type": view_work,
        "month": selected_month,
        "search": search,
        "specialty": specialty,
        "record_id": effective_record_id,
        "active_item_id": active_item_id,
        "manual": "1" if manual else "",
        "repair_management_record_id": prefill_context_id,
    }
    pending_pager = _pagination_controls(
        label="计划通告列表",
        page_param="pending_page",
        page=pending_page_num,
        total_pages=pending_pages,
        total=current_pending_count,
        page_size=pending_page_size,
        base_params={**pager_base, "ongoing_page": ongoing_page_num},
    )
    ongoing_pager = _pagination_controls(
        label="未结束通告",
        page_param="ongoing_page",
        page=ongoing_page_num,
        total_pages=ongoing_pages,
        total=current_ongoing_count,
        page_size=ongoing_page_size,
        base_params={**pager_base, "pending_page": pending_page_num},
    )
    selected_ongoing = _selected_ongoing(ongoing, active_item_id)
    selected_record = (
        None
        if selected_ongoing or manual or parsed_draft
        else _selected_source(
            records,
            effective_record_id,
            fallback_to_first=not bool(active_item_id or effective_record_id or prefill_source_record_id or prefill_draft),
        )
    )
    if selected_record and not selected_ongoing:
        selected_ongoing = _linked_ongoing_for_source(selected_record, ongoing)
    selected_record_id = (
        str((selected_record or {}).get("record_id") or "")
        if detail_requested
        else ""
    )
    detail_source = selected_ongoing or selected_record or {}
    detail_work = _item_work_type(detail_source) if detail_source else (work_filter or "maintenance")
    if parsed_draft:
        parsed_work = str(parsed_draft.get("work_type") or "").strip()
        parsed_notice_type = str(parsed_draft.get("notice_type") or "").strip()
        detail_work = _work_type(
            parsed_work
            if parsed_work in WORK_TYPE_LABELS
            else (WORK_TYPE_BY_NOTICE_TYPE.get(parsed_notice_type) or detail_work)
        )
    elif prefill_draft:
        detail_work = _work_type(prefill_draft.get("work_type") or work_filter or "repair")
    elif manual and work_filter:
        detail_work = work_filter
    source_options = _source_link_options(records, ongoing, work_type=detail_work)
    detail_drawer_open = detail_requested
    drawer_title = str(
        (parsed_draft or {}).get("title")
        or (prefill_draft or {}).get("title")
        or (_record_title(detail_source) if detail_source else "")
        or f"{WORK_TYPE_LABELS.get(detail_work, '通告')}通告"
    ).strip()
    user = session.get("user") if isinstance(session.get("user"), dict) else {}
    is_admin_session = bool(session.get("is_admin")) or str(session.get("role") or "").strip().lower() == "admin"
    can_delete_business = bool(session.get("can_delete_business", is_admin_session))
    can_delete_notice = detail_work in NOTICE_MODULES & module_grants
    detail_form = _detail_form(
        record=selected_record, ongoing_item=selected_ongoing, scope=scope, work_type=detail_work,
        manual=manual or bool(parsed_draft), source_month=selected_month, parsed_draft=parsed_draft,
        parsed_action=parsed_action, source_link_options=source_options, is_admin=is_admin_session,
        can_delete=can_delete_notice, prefill_draft=prefill_draft,
        prefill_source_record_id=prefill_source_record_id, prefill_target_record_id=prefill_target_record_id,
        prefill_action=prefill_action, prefill_context_id=prefill_context_id, draft_key=detail_draft_key,
    )
    if detail_only:
        return detail_form
    can_manage_change_confirmations = bool(
        session.get("can_manage_change_confirmations")
    ) and bool({"change", "repair", "polling", "adjust"}.intersection(module_grants))
    engineer_link = f'<a class="top-link" href="/engineer/mop?scope={_e(scope)}" aria-label="打开维护单管理">维护单</a>' if "engineer_mop" in module_grants else ""
    change_confirmation_button = (
        '<button class="top-link" id="lite-change-confirmation-open" type="button" '
        'aria-haspopup="dialog" aria-controls="lite-change-confirmations">阿里截图确认</button>'
        if can_manage_change_confirmations
        else ""
    )
    polling_sop_button = (
        '<button class="btn ghost" id="lite-polling-sop-open" type="button" '
        'aria-haspopup="dialog" aria-controls="lite-polling-sop-modal">SOP步骤填写</button>'
        if view_work in {"maintenance", "polling", "adjust"}
        else ""
    )
    scope_options = scope_options or []
    scope_select = "".join(
        f"<option value=\"{_e(option.get('value'))}\"{' selected' if str(option.get('value')) == scope else ''}>{_e(option.get('label') or option.get('value'))}</option>"
        for option in scope_options
    )
    type_tabs = "".join(
        f"<a class=\"type-tab{' active' if key == view_work else ''}\" href=\"{_e(_query_url('/workbench-lite', scope=scope, work_type=key, month=selected_month))}\" title=\"待发起 {record_counts.get(key, 0)}，进行中 {ongoing_counts.get(key, 0)}\""
        f" aria-current=\"{'page' if key == view_work else 'false'}\">"
        f"<span>{_e(label)}</span><span class=\"type-counts\" aria-label=\"待发起 {record_counts.get(key, 0)}，进行中 {ongoing_counts.get(key, 0)}\"><b class=\"type-count pending\">{_e(record_counts.get(key, 0))}</b><i>/</i><b class=\"type-count ongoing\">{_e(ongoing_counts.get(key, 0))}</b></span>"
        "</a>"
        for key, label in WORK_TYPE_FILTER_LABELS.items()
        if key == ALL_WORK_TYPE or key in module_grants
    )
    manual_url = _query_url(
        "/workbench-lite",
        scope=scope,
        work_type=(work_filter or "maintenance"),
        month=selected_month,
        manual="1",
    )
    undo_items = [item for item in notice_undos or [] if can_delete_business or item.get("undo_action_type") != "start"]
    source_loaded_at = str(payload.get("last_loaded_at") or "").strip()
    source_loaded_text = source_loaded_at or "暂无成功同步时间"
    undo_html = "".join(
        f"<button class=\"undo-row\" type=\"button\" data-undo-id=\"{_e(item.get('undo_id'))}\""
        f" data-undo-title=\"{_e(item.get('title') or item.get('undo_label') or '可回退通告')}\""
        f" data-undo-action=\"{_e(item.get('undo_label') or item.get('undo_action_type') or '回退')}\""
        f" data-undo-time=\"{_e(created)}\" data-undo-expires=\"{_e(item.get('undo_expires_at_text') or '')}\">"
        f"<strong>{_e(item.get('title') or item.get('undo_label') or '可回退通告')}</strong>"
        f"<span>{_e(item.get('undo_label') or item.get('undo_action_type') or '回退')} · 操作时间（北京时间）{_e(created or '未记录')}</span>"
        "</button>"
        for item in undo_items
        for created in [item.get('undo_created_at_text') or undo_time_text(item.get('undo_created_at'))]
    ) or "<div class=\"empty compact\">近三天暂无可回退通告</div>"
    attention_html = _attention_rows(
        ongoing,
        work_type=view_work,
        scope=scope,
        month=selected_month,
        pending_page=pending_page_num,
        ongoing_page=ongoing_page_num,
    )
    attention_count = 0 if "当前没有需要处理的问题" in attention_html else attention_html.count("attention-row")
    undo_count = len(undo_items)
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <link rel="stylesheet" href="/assets/page-navigation.css">
  <script src="/assets/connection-guard.js?v=10" defer></script>
  <title>南通基地-运维灯塔工作台</title>
  <style>
    .notice-alert-tags {{ border-top:1px solid #dce5ef; margin-top:14px; padding-top:12px; font-size:13px; line-height:1.6; overflow-wrap:anywhere; }}
    .notice-alert-tags header {{ display:flex; align-items:center; gap:8px; }}
    .notice-alert-tags p {{ margin:5px 0 10px; white-space:pre-wrap; color:#425269; }}
    .notice-alert-tags .tag-loading {{ width:13px; height:13px; border:2px solid #cfdae8; border-top-color:#2364b4; border-radius:50%; animation:notice-tag-spin 1s linear infinite; }}
    @keyframes notice-tag-spin {{ to {{ transform:rotate(360deg); }} }}
    * {{ box-sizing: border-box; }}
    body {{ margin:0; min-height:100vh; font-family:"Microsoft YaHei", Arial, sans-serif; color:#08204a; background:linear-gradient(180deg,#eaf3ff 0,#f6f9ff 42%,#eef5ff 100%); }}
    .visually-hidden {{ position:absolute !important; width:1px; height:1px; padding:0; margin:-1px; overflow:hidden; clip:rect(0,0,0,0); white-space:nowrap; border:0; }}
    .topbar {{ min-height:96px; padding:18px 34px 28px; display:flex; justify-content:space-between; align-items:center; color:#fff; background:linear-gradient(120deg,#0c57d8,#07348d); background-image:linear-gradient(rgba(255,255,255,.07) 1px,transparent 1px),linear-gradient(90deg,rgba(255,255,255,.07) 1px,transparent 1px),linear-gradient(120deg,#0c57d8,#07348d); background-size:64px 64px,64px 64px,auto; border-bottom:1px solid rgba(255,255,255,.16); box-shadow:0 18px 42px rgba(7,52,141,.22); }}
    .brand {{ min-width:0; display:flex; gap:20px; align-items:center; }}
    .brand-logo {{ width:clamp(108px,9vw,128px); height:48px; flex:0 0 auto; object-fit:contain; padding-right:20px; border-right:1px solid rgba(255,255,255,.38); filter:brightness(0) invert(1); }}
    .brand h1 {{ margin:0; font-size:27px; letter-spacing:0; line-height:1.16; }}
    .brand p {{ margin:5px 0 0; color:#dbeafe; line-height:1.45; font-size:13px; font-weight:700; }}
    .top-actions {{ display:flex; gap:10px; align-items:center; flex-wrap:wrap; justify-content:flex-end; }}
    .top-actions a,.top-actions button,.scope-switch {{ min-height:44px; border:1px solid rgba(255,255,255,.34); border-radius:18px; padding:0 16px; color:#fff; background:rgba(255,255,255,.14); text-decoration:none; font-weight:900; box-shadow:inset 0 1px 0 rgba(255,255,255,.16); transition:background .16s ease, border-color .16s ease, box-shadow .16s ease; cursor:pointer; }}
    .top-actions a,.top-actions button,.scope-switch {{ display:inline-flex; align-items:center; justify-content:center; gap:8px; }}
    .top-actions a:hover,.top-actions button:hover,.scope-switch:hover {{ background:rgba(255,255,255,.22); border-color:rgba(255,255,255,.5); box-shadow:0 10px 24px rgba(0,0,0,.12), inset 0 1px 0 rgba(255,255,255,.18); }}
    .top-actions a:focus-visible,.top-actions button:focus-visible,.scope-switch:focus-within,.scope-select:focus-visible,.btn:focus-visible,.type-tab:focus-visible,.notice-row:focus-visible,.ongoing-row:focus-visible,input:focus-visible,select:focus-visible,textarea:focus-visible {{ outline:3px solid rgba(75,153,255,.38); outline-offset:2px; }}
    .scope-switch {{ min-width:188px; gap:10px; padding:6px 8px 6px 10px; border-color:rgba(255,255,255,.78); background:linear-gradient(135deg,#ffffff,#eff6ff); color:#0c3f99; box-shadow:0 12px 26px rgba(4,46,145,.16), inset 0 1px 0 rgba(255,255,255,.72); }}
    .scope-icon {{ flex:0 0 auto; width:32px; height:32px; border-radius:13px; display:grid; place-items:center; color:#fff; background:linear-gradient(180deg,#1f63ff,#00aeda); font-size:13px; font-weight:950; box-shadow:0 8px 18px rgba(31,99,255,.24); }}
    .scope-switch span {{ margin:0; color:#5873a3; font-size:11px; font-weight:950; line-height:1; white-space:nowrap; }}
    .scope-select {{ min-width:88px; min-height:34px; border:1px solid #cfe0ff; border-radius:14px; padding:0 30px 0 12px; color:#073f9d; background:#f7fbff; cursor:pointer; font-weight:950; box-shadow:inset 0 0 0 1px rgba(255,255,255,.7); }}
    .top-actions .top-link {{ min-width:92px; }}
    .top-actions .exit {{ color:#c03943; background:#fff; border-color:#fff; min-width:76px; }}
    .shell {{ max-width:1840px; margin:-18px auto 0; padding:0 22px 28px; }}
    .status {{ position:relative; max-width:1180px; min-height:38px; display:flex; align-items:center; gap:10px; margin:0 auto 12px; border:1px solid #d6e4f7; border-radius:999px; padding:8px 16px 8px 44px; background:linear-gradient(135deg,rgba(255,255,255,.96),rgba(244,249,255,.94)); color:#506783; box-shadow:0 10px 22px rgba(15,73,153,.08); font-size:12px; font-weight:850; }}
    .status::before {{ content:""; position:absolute; left:12px; top:50%; width:21px; height:21px; margin-top:-10px; border-radius:9px; background:linear-gradient(180deg,#1f63ff,#00aeda); box-shadow:0 6px 14px rgba(31,99,255,.18); }}
    .status::after {{ content:""; position:absolute; left:20px; top:50%; width:6px; height:10px; margin-top:-7px; border:solid #fff; border-width:0 2px 2px 0; transform:rotate(45deg); }}
    body.has-dirty-lite-form .status {{ border-color:#ffd599; color:#8a4b00; background:linear-gradient(135deg,#fff8eb,#fff); }}
    body.has-dirty-lite-form .status::before {{ background:linear-gradient(180deg,#f59e0b,#f97316); }}
    .summary {{ display:grid; grid-template-columns:repeat(4,minmax(0,1fr)); gap:10px; margin-bottom:10px; }}
    .summary article {{ position:relative; overflow:hidden; min-height:58px; border:1px solid #d8e5f7; border-radius:18px; padding:9px 16px 9px 42px; background:rgba(255,255,255,.94); box-shadow:0 10px 22px rgba(15,73,153,.08); }}
    .summary article::before {{ content:""; position:absolute; left:16px; top:18px; width:15px; height:15px; border-radius:7px; background:linear-gradient(180deg,#1f63ff,#00aeda); box-shadow:0 6px 14px rgba(31,99,255,.2); }}
    .summary article:nth-child(2)::before {{ background:linear-gradient(180deg,#16b6d6,#10b981); }}
    .summary article:nth-child(3)::before {{ background:linear-gradient(180deg,#12b886,#26c281); }}
    .summary article:nth-child(4)::before {{ background:linear-gradient(180deg,#315fbd,#5b8cff); }}
    .summary strong {{ display:block; font-size:12px; color:#53677f; }}
    .summary b {{ display:block; margin-top:1px; font-size:23px; color:#0a4fc4; line-height:1.05; }}
    .workbench-guide {{ display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:8px; margin-bottom:10px; }}
    .guide-step {{ position:relative; min-height:42px; border:1px solid #d8e5f7; border-radius:16px; padding:8px 10px 8px 42px; background:rgba(255,255,255,.92); box-shadow:0 8px 18px rgba(15,73,153,.05); }}
    .guide-step::before {{ content:attr(data-step); position:absolute; left:10px; top:9px; width:24px; height:24px; border-radius:10px; display:grid; place-items:center; color:#fff; background:linear-gradient(180deg,#1f63ff,#00aeda); font-size:12px; font-weight:900; box-shadow:0 6px 14px rgba(31,99,255,.14); }}
    .guide-step strong {{ display:block; color:#0c244d; font-size:13px; line-height:1.25; }}
    .guide-step span {{ display:block; margin-top:1px; color:#64748b; font-size:11px; line-height:1.25; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }}
    .toolbar {{ display:flex; flex-wrap:wrap; gap:8px; align-items:center; border:1px solid #d8e5f7; border-radius:18px; padding:8px; background:rgba(255,255,255,.95); box-shadow:0 10px 24px rgba(15,73,153,.08); position:relative; }}
    .type-tabs {{ display:flex; gap:6px; flex-wrap:wrap; }}
    .type-tab {{ min-height:36px; padding:6px 8px 6px 11px; border-radius:14px; color:#12345f; text-decoration:none; font-size:13px; font-weight:900; background:#f4f8ff; display:inline-flex; align-items:center; gap:7px; border:1px solid transparent; transition:background .16s ease, border-color .16s ease, box-shadow .16s ease; }}
    .type-tab:hover {{ border-color:#b9d7ff; background:#eaf3ff; }}
    .type-tab.active,.type-tab.is-loading {{ color:#fff; background:linear-gradient(180deg,#1e63ff,#00aeda); }}
    .type-counts {{ min-height:21px; border-radius:999px; padding:2px 5px; display:inline-flex; align-items:center; justify-content:center; gap:3px; color:#0a57d8; background:#fff; box-shadow:inset 0 0 0 1px rgba(31,99,255,.12); }}
    .type-counts i {{ color:#8aa3c7; font-style:normal; font-size:10px; }}
    .type-count {{ min-width:18px; height:17px; border-radius:999px; padding:0 4px; display:inline-flex; align-items:center; justify-content:center; font-size:10px; line-height:1; }}
    .type-count.pending {{ color:#0a57d8; background:#eef6ff; }}
    .type-count.ongoing {{ color:#087f5b; background:#e8fff5; }}
    .type-tab.active .type-counts,.type-tab.is-loading .type-counts {{ color:#0a57d8; background:#fff; }}
    .toolbar form {{ margin-left:auto; min-width:min(100%, 360px); flex:1 1 420px; display:flex; flex-wrap:wrap; gap:8px; align-items:center; justify-content:flex-end; }}
    input,select,textarea {{ width:100%; min-height:34px; border:1px solid #d5e2f2; border-radius:10px; padding:7px 10px; font:inherit; font-size:13px; line-height:1.35; background:#fff; }}
    select {{ appearance:none; -webkit-appearance:none; padding-right:28px; color:#073f9d; font-weight:900; background:linear-gradient(45deg,transparent 50%,#0a57d8 50%) calc(100% - 15px) 50%/6px 6px no-repeat,linear-gradient(135deg,#0a57d8 50%,transparent 50%) calc(100% - 10px) 50%/6px 6px no-repeat,linear-gradient(180deg,#ffffff,#f4f8ff); box-shadow:inset 0 0 0 1px rgba(255,255,255,.66); cursor:pointer; }}
    select:hover {{ border-color:#9cc7ff; background:linear-gradient(45deg,transparent 50%,#075bd8 50%) calc(100% - 15px) 50%/6px 6px no-repeat,linear-gradient(135deg,#075bd8 50%,transparent 50%) calc(100% - 10px) 50%/6px 6px no-repeat,linear-gradient(180deg,#ffffff,#eaf3ff); }}
    #lite-notice-form textarea {{ height:34px; min-height:34px; overflow:auto; resize:vertical; }}
    .toolbar input {{ min-width:220px; flex:1 1 240px; }}
    .toolbar select {{ min-width:90px; max-width:112px; flex:0 0 104px; border-radius:999px; padding-left:12px; font-size:12px; text-align:left; }}
    .btn {{ min-height:38px; border:0; border-radius:12px; padding:8px 14px; font-size:13px; font-weight:900; cursor:pointer; text-decoration:none; display:inline-flex; align-items:center; justify-content:center; transition:background .16s ease, border-color .16s ease, box-shadow .16s ease; }}
    .btn:hover {{ box-shadow:0 10px 22px rgba(21,99,255,.14); }}
    .btn.primary {{ color:#fff; background:linear-gradient(180deg,#1f63ff,#0097d7); box-shadow:0 10px 18px rgba(21,99,255,.2); }}
    .btn.ghost {{ color:#0a4fc4; background:#eef6ff; }}
    .btn.danger {{ color:#fff; background:#e04d5f; }}
    .btn.danger-ghost {{ color:#b42318; border:1px solid #ffc7bf; background:#fff1f0; }}
    .btn.danger-ghost:hover {{ border-color:#f58b88; background:#ffe9e7; }}
    [hidden] {{ display:none !important; }}
    .detail-form[data-start-stage] > :where(:not(.detail-head,input,datalist)) {{ display:none !important; }}
    .detail-form[data-start-stage="choice"] > .manual-source-binding,
    .detail-form:is([data-start-stage="scope"],[data-start-stage="choice"]) > .form-section:has([data-building-picker]) {{ display:grid !important; }}
    .detail-form[data-start-stage] .form-section > header,
    .detail-form[data-start-stage] .form-grid > :not([data-building-picker]):not(:has([name="notice_type"])),
    .detail-form[data-start-stage] .manual-source-recommendations,
    .workspace:has(.detail-form[data-start-stage]) [data-bind-current-manual],
    .notice-drawer-body:has(.detail-form[data-start-stage]) > .paste-drawer {{ display:none; }}
    .btn.is-busy,.btn[aria-busy="true"] {{ position:relative; color:transparent !important; pointer-events:none; }}
    .btn.is-busy::after,.btn[aria-busy="true"]::after {{ content:""; width:16px; height:16px; border-radius:999px; border:2px solid rgba(255,255,255,.55); border-top-color:#fff; animation:liteSpin .8s linear infinite; position:absolute; inset:auto; }}
    .btn.ghost.is-busy::after,.btn.ghost[aria-busy="true"]::after {{ border-color:rgba(10,79,196,.25); border-top-color:#0a4fc4; }}
    .btn.danger-ghost.is-busy::after,.btn.danger-ghost[aria-busy="true"]::after {{ border-color:rgba(180,35,24,.22); border-top-color:#b42318; }}
    button:disabled,.btn[disabled] {{ cursor:not-allowed; opacity:.58; box-shadow:none; transform:none; }}
    .manual-picker {{ position:relative; display:inline-flex; }}
    .manual-menu {{ position:absolute; z-index:20; top:50px; left:0; width:310px; display:none; grid-template-columns:repeat(2,minmax(0,1fr)); gap:8px; padding:10px; border:1px solid #c9def8; border-radius:18px; background:#fff; box-shadow:0 18px 42px rgba(15,73,153,.18); }}
    .manual-picker.open .manual-menu {{ display:grid; }}
    .manual-menu a {{ border:1px solid #dce8f8; border-radius:14px; padding:10px 12px; color:#12345f; background:#f7fbff; text-decoration:none; font-weight:900; text-align:center; }}
    .manual-menu a:hover {{ border-color:#1f63ff; background:#eaf3ff; }}
    .refresh-picker {{ position:relative; display:inline-flex; }}
    .refresh-menu {{ position:absolute; z-index:20; top:50px; left:0; width:230px; display:none; gap:6px; padding:8px; border:1px solid #c9def8; border-radius:18px; background:#fff; box-shadow:0 18px 42px rgba(15,73,153,.18); }}
    .refresh-picker.open .refresh-menu {{ display:grid; }}
    .refresh-menu-head {{ display:flex; align-items:center; justify-content:space-between; gap:8px; border:1px solid #dce8f8; border-radius:14px; padding:8px 10px; background:linear-gradient(135deg,#f8fbff,#eef6ff); color:#12345f; }}
    .refresh-menu-head strong {{ font-size:12px; font-weight:950; white-space:nowrap; }}
    .refresh-menu-head span {{ min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; color:#64748b; font-size:11px; font-weight:800; line-height:1.2; }}
    .refresh-menu button {{ width:100%; min-height:36px; border:1px solid #dce8f8; border-radius:13px; padding:7px 10px; color:#12345f; background:#f7fbff; font-weight:900; text-align:left; cursor:pointer; }}
    .refresh-menu button:hover {{ border-color:#1f63ff; background:#eaf3ff; }}
    .refresh-menu button[aria-busy="true"] {{ position:relative; color:transparent; pointer-events:none; }}
    .refresh-menu button[aria-busy="true"]::after {{ content:""; width:16px; height:16px; border-radius:999px; border:2px solid rgba(10,79,196,.25); border-top-color:#0a4fc4; animation:liteSpin .8s linear infinite; position:absolute; left:18px; top:50%; margin-top:-8px; }}
    .refresh-menu small {{ display:none; }}
    .lite-tools {{ display:grid; grid-template-columns:1fr 1fr; gap:16px; margin-top:16px; }}
    .paste-box,.undo-box {{ border:1px solid #d8e5f7; border-radius:22px; padding:14px; background:rgba(255,255,255,.94); box-shadow:0 12px 30px rgba(15,73,153,.07); }}
    .paste-box h2,.undo-box h2 {{ margin:0 0 10px; font-size:16px; }}
    .paste-box form {{ display:grid; gap:10px; }}
    .paste-box textarea {{ min-height:92px; resize:vertical; }}
    .undo-list {{ display:grid; gap:8px; max-height:180px; overflow:auto; }}
    .undo-row {{ text-align:left; border:1px solid #dce8f8; border-radius:14px; background:#fff; padding:10px; cursor:pointer; }}
    .undo-row strong {{ display:block; color:#0c244d; }}
    .undo-row span {{ color:#0a57d8; font-weight:900; font-size:12px; }}
    .empty.compact {{ padding:10px; }}
    .workspace {{ display:grid; grid-template-columns:minmax(0,1fr); gap:12px; margin-top:10px; align-items:start; }}
    .workspace.is-switching {{ position:relative; min-height:420px; }}
    .workspace.is-switching > * {{ opacity:0; pointer-events:none; }}
    .workspace.is-switching::before {{ content:""; position:absolute; inset:0; z-index:3; border:1px solid #d8e5f7; border-radius:20px; background:linear-gradient(135deg,rgba(255,255,255,.96),rgba(238,246,255,.94)); box-shadow:0 14px 32px rgba(15,73,153,.08); }}
    .workspace-loading-state {{ display:none; }}
    .workspace.is-switching > .workspace-loading-state {{ display:grid; place-items:center; position:absolute; inset:0; z-index:4; opacity:1; min-width:0; padding:16px; box-sizing:border-box; }}
    .workspace-loading-status {{ display:inline-flex; align-items:center; gap:12px; max-width:100%; min-width:0; padding:16px 20px; box-sizing:border-box; border-radius:14px; color:#20334e; background:#fff; border:1px solid #dce5f1; box-shadow:0 6px 24px #1e447511; font-size:14px; font-weight:600; }}
    .workspace-loading-status > span:last-child {{ min-width:0; overflow-wrap:anywhere; }}
    .workspace-loading-spinner {{ flex:0 0 18px; width:18px; height:18px; box-sizing:border-box; border:2px solid #cfe0ff; border-top-color:#0a57d8; border-radius:50%; animation:liteSpin 1s linear infinite; }}
    .lite-loading-state::before {{ content:""; display:inline-block; width:14px; height:14px; margin-right:8px; vertical-align:middle; border:2px solid #cfe0ff; border-top-color:#0a57d8; border-radius:50%; animation:liteSpin 1s linear infinite; }}
    .panel.loading::before {{ width:14px; height:14px; top:20px; left:auto; right:98px; z-index:6; background:none; border:2px solid #cfe0ff; border-top-color:#0a57d8; border-radius:50%; animation:liteSpin 1s linear infinite; }}
    .panel.notice-detail-drawer.loading::before {{ display:block; top:90px; right:106px; }}
    .task-inbox {{ position:relative; display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:10px; overflow:visible; align-self:start; }}
    .task-inbox.panel {{ padding:10px; }}
    .inbox-head {{ grid-column:1 / -1; display:grid; grid-template-columns:minmax(0,1fr) minmax(240px,360px); gap:12px; align-items:center; }}
    .inbox-title {{ margin:0; display:flex; align-items:center; justify-content:space-between; gap:10px; font-size:16px; }}
    .inbox-summary {{ display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:7px; }}
    .inbox-summary span {{ min-width:0; display:flex; align-items:center; justify-content:space-between; gap:6px; border:1px solid #dce8f8; border-radius:13px; padding:7px 9px; color:#53677f; background:#f8fbff; font-size:11px; font-weight:950; }}
    .inbox-summary b {{ color:#0a57d8; font-size:14px; }}
    .inbox-section {{ border:1px solid #d8e5f7; border-radius:16px; padding:8px; background:linear-gradient(180deg,#fff,#f8fbff); box-shadow:0 6px 16px rgba(15,73,153,.04); }}
    .inbox-section h3 {{ margin:0 0 8px; display:flex; align-items:center; justify-content:space-between; gap:10px; color:#0c244d; font-size:14px; line-height:1.2; }}
    .inbox-section h3 b {{ min-width:28px; height:22px; border-radius:999px; display:inline-flex; align-items:center; justify-content:center; color:#0a57d8; background:#eaf3ff; font-size:12px; font-weight:950; }}
    .inbox-section .list {{ max-height:54vh; }}
    .inbox-section.ongoing-inbox-panel h3 b {{ color:#087443; background:#e8fff3; }}
    body.notice-drawer-open {{ overflow:hidden; }}
    .notice-detail-overlay {{ position:fixed; z-index:180; inset:0; display:none; justify-content:flex-end; background:rgba(8,25,52,.5); backdrop-filter:blur(3px); }}
    .notice-detail-overlay.open {{ display:flex; }}
    @media (min-width:1181px) {{
      .notice-detail-overlay[data-work-type]:not([data-work-type="event"]) {{ pointer-events:none; background:transparent; backdrop-filter:none; }}
      .notice-detail-overlay[data-work-type]:not([data-work-type="event"]) .notice-detail-drawer {{ width:min(860px,52vw); pointer-events:auto; }}
    }}
    .panel.notice-detail-drawer {{ width:min(1180px,calc(100vw - 72px)); height:100%; min-width:0; overflow:hidden; display:grid; grid-template-rows:auto minmax(0,1fr); border-radius:16px 0 0 16px; border-right:0; padding:0; background:#fff; box-shadow:-18px 0 56px rgba(8,37,82,.22); isolation:isolate; }}
    .panel.notice-detail-drawer::before {{ display:none; }}
    .notice-detail-drawer.loading::after {{ top:82px; right:22px; }}
    .notice-drawer-head {{ position:relative; z-index:2; min-height:72px; display:flex; align-items:center; justify-content:space-between; gap:16px; padding:12px 18px; border-bottom:1px solid #d8e5f7; background:linear-gradient(135deg,#f8fbff,#eef6ff); }}
    .notice-drawer-title {{ min-width:0; display:grid; gap:3px; }}
    .notice-drawer-title span {{ width:max-content; border-radius:999px; padding:4px 9px; color:#0a57d8; background:#eaf3ff; font-size:11px; font-weight:950; }}
    .notice-drawer-title h2 {{ min-width:0; margin:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; color:#0c244d; font-size:18px; line-height:1.25; }}
    .notice-drawer-close {{ flex:0 0 auto; width:38px; height:38px; display:grid; place-items:center; border:1px solid #cfe0f5; border-radius:13px; color:#0a57d8; background:#fff; cursor:pointer; font-size:25px; line-height:1; box-shadow:0 8px 18px rgba(15,73,153,.08); }}
    .notice-drawer-close:hover {{ border-color:#1f63ff; background:#eef6ff; }}
    .notice-drawer-close:focus-visible {{ outline:3px solid rgba(31,99,255,.22); outline-offset:2px; }}
    .notice-drawer-body {{ position:relative; z-index:1; min-height:0; overflow:auto; display:flex; flex-direction:column; align-items:stretch; gap:9px; padding:12px 16px 20px; }}
    .notice-drawer-body > .paste-drawer,.notice-drawer-body > .detail-form {{ flex:0 0 auto; }}
    .detail-panel {{ min-width:0; }}
    .panel {{ position:relative; border:1px solid #d8e5f7; border-radius:18px; padding:10px; background:rgba(255,255,255,.95); box-shadow:0 10px 24px rgba(15,73,153,.08); }}
    .panel::before {{ content:""; position:absolute; left:14px; right:14px; top:0; height:3px; border-radius:0 0 999px 999px; background:linear-gradient(90deg,#1f63ff,#00aeda); opacity:.72; }}
    .panel.loading {{ position:relative; opacity:.7; pointer-events:none; }}
    .panel.loading::after {{ content:"正在加载"; position:absolute; right:14px; top:14px; border-radius:8px; padding:5px 10px; color:#1859d6; background:#eaf3ff; font-size:12px; font-weight:550; }}
    .panel h2 {{ margin:0 0 9px; font-size:16px; }}
    .panel-title {{ display:flex; align-items:center; justify-content:space-between; gap:10px; }}
    .panel-title .panel-count {{ min-width:30px; height:24px; border-radius:999px; display:inline-flex; align-items:center; justify-content:center; color:#0a57d8; background:#eaf3ff; font-size:12px; font-weight:900; }}
    .list {{ display:grid; gap:6px; max-height:70vh; overflow:auto; padding-right:3px; }}
    .list-pagination {{ display:flex; align-items:center; justify-content:space-between; gap:8px; margin-top:8px; border:1px solid #dce8f8; border-radius:14px; padding:7px 8px; background:linear-gradient(135deg,#fbfdff,#f1f7ff); }}
    .page-summary {{ color:#64748b; font-size:11px; font-weight:900; white-space:nowrap; }}
    .page-links {{ display:flex; align-items:center; justify-content:flex-end; gap:4px; flex-wrap:wrap; }}
    .page-btn {{ min-width:28px; min-height:26px; border:1px solid #cfe0f5; border-radius:10px; padding:4px 8px; display:inline-flex; align-items:center; justify-content:center; color:#0a57d8; background:#fff; text-decoration:none; font-size:11px; font-weight:950; line-height:1; }}
    .page-btn:hover {{ border-color:#1f63ff; background:#eaf3ff; }}
    .page-btn.current {{ color:#fff; border-color:#1f63ff; background:linear-gradient(180deg,#1f63ff,#00aeda); box-shadow:0 6px 14px rgba(31,99,255,.16); }}
    .page-btn.disabled {{ color:#94a3b8; background:#f3f7fd; cursor:not-allowed; }}
    .page-ellipsis {{ min-width:16px; color:#94a3b8; text-align:center; font-size:11px; font-weight:950; }}
    .rail-panel {{ position:relative; border:1px solid #d8e5f7; border-radius:18px; padding:12px; background:rgba(255,255,255,.95); box-shadow:0 10px 24px rgba(15,73,153,.07); overflow:hidden; }}
    .rail-panel::before {{ content:""; position:absolute; left:14px; right:14px; top:0; height:3px; border-radius:0 0 999px 999px; background:linear-gradient(90deg,#1f63ff,#00aeda); opacity:.62; }}
    .rail-panel h2 {{ margin:0 0 9px; font-size:16px; }}
    .rail-panel.undo::before {{ background:linear-gradient(90deg,#f59e0b,#22c55e); }}
    .rail-panel.attention::before {{ background:linear-gradient(90deg,#ef4444,#f59e0b); }}
    .rail-panel .list {{ max-height:42vh; }}
    .rail-fold {{ border:1px solid #d8e5f7; border-radius:16px; background:rgba(255,255,255,.95); box-shadow:0 8px 18px rgba(15,73,153,.06); overflow:hidden; }}
    .rail-fold summary {{ min-height:38px; display:flex; align-items:center; justify-content:space-between; gap:10px; padding:8px 12px; cursor:pointer; color:#0c244d; font-size:14px; font-weight:950; list-style:none; }}
    .rail-fold summary::-webkit-details-marker {{ display:none; }}
    .rail-fold summary::after {{ content:"展开"; border-radius:999px; padding:3px 8px; color:#0a57d8; background:#eaf3ff; font-size:11px; font-weight:900; }}
    .rail-fold[open] summary::after {{ content:"收起"; }}
    .rail-fold .rail-panel {{ border:0; border-radius:0; box-shadow:none; padding:0 12px 12px; background:transparent; }}
    .rail-fold .rail-panel::before,.rail-fold .rail-panel h2 {{ display:none; }}
    .undo-panel-list {{ display:grid; gap:6px; max-height:180px; overflow:auto; padding-right:3px; }}
    .attention-list {{ display:grid; gap:6px; max-height:160px; overflow:auto; padding-right:3px; }}
    .attention-row {{ border:1px solid #ffd3b0; border-radius:14px; padding:10px; background:#fff8ed; }}
    .attention-row strong {{ display:block; color:#7c2d12; font-size:13px; line-height:1.35; }}
    .attention-row span {{ display:block; margin-top:4px; color:#9a3412; font-size:12px; line-height:1.45; overflow-wrap:anywhere; }}
    .attention-actions {{ display:flex; justify-content:flex-end; gap:8px; margin-top:8px; }}
    .attention-actions .btn {{ min-height:30px; padding:5px 10px; border-radius:10px; font-size:12px; }}
    .notice-row-wrap {{ position:relative; min-width:0; }}
    .notice-row,.ongoing-row {{ position:relative; min-width:0; display:grid; gap:5px; border:1px solid #dce8f8; border-radius:13px; padding:8px 10px 8px 13px; color:#0c244d; text-decoration:none; background:#fff; transition:border-color .12s ease, box-shadow .12s ease, transform .12s ease, background .12s ease; overflow:hidden; }}
    .notice-row-wrap.can-bind-manual .notice-row {{ padding-bottom:38px; }}
    .notice-bind-action {{ position:absolute; right:8px; bottom:7px; min-height:25px; border:1px solid #a8cdfa; border-radius:8px; padding:3px 8px; color:#0a57d8; background:#eef6ff; font-size:10px; font-weight:900; cursor:pointer; }}
    .notice-bind-action:disabled {{ color:#087443; border-color:#b7e2cc; background:#eaf9f2; }}
    .notice-row::before,.ongoing-row::before {{ content:""; position:absolute; left:0; top:10px; bottom:10px; width:4px; border-radius:999px; background:#cfe0f5; }}
    .notice-row.active::before,.ongoing-row.active::before {{ background:#1f63ff; }}
    .notice-row:hover,.ongoing-row:hover {{ border-color:#9cc7ff; box-shadow:0 8px 18px rgba(31,99,255,.08); transform:translateY(-1px); }}
    .notice-row.active,.ongoing-row.active {{ border-color:#1f63ff; box-shadow:0 0 0 3px rgba(31,99,255,.12), 0 10px 22px rgba(31,99,255,.09); background:linear-gradient(180deg,#fff,#f4f9ff); }}
    .notice-row.needs-site-photo:not(.active),.ongoing-row.needs-site-photo:not(.active) {{ border-color:#ffd899; background:linear-gradient(180deg,#fff,#fffaf0); }}
    .notice-row.needs-site-photo::before,.ongoing-row.needs-site-photo::before {{ background:#f59e0b; }}
    .notice-row.needs-mop:not(.active),.ongoing-row.needs-mop:not(.active) {{ box-shadow:inset 0 -2px 0 rgba(245,158,11,.18); }}
    .notice-row.is-disabled {{ cursor:not-allowed; background:#f7f9fc; opacity:.76; }}
    .notice-row.is-disabled:hover {{ transform:none; box-shadow:none; border-color:#dce8f8; }}
    .notice-row.is-loading,.ongoing-row.is-loading {{ border-color:#1f63ff; background:#eef6ff; box-shadow:0 0 0 3px rgba(31,99,255,.14); }}
    .notice-row.is-loading::after,.ongoing-row.is-loading::after {{ content:"正在打开"; width:max-content; justify-self:end; border-radius:999px; padding:3px 8px; color:#0a57d8; background:#fff; font-size:11px; font-weight:900; }}
    .ongoing-row.optimistic {{ border-color:#6aa8ff; background:linear-gradient(180deg,#f7fbff,#eef6ff); }}
    .ongoing-row.optimistic::after {{ content:"同步中"; width:max-content; justify-self:end; border-radius:999px; padding:3px 8px; color:#0a57d8; background:#fff; font-size:11px; font-weight:900; }}
    .ongoing-row.failed {{ border-color:#f5a3aa; background:linear-gradient(180deg,#fffafa,#fff1f0); }}
    .ongoing-row.failed::before {{ background:#e04d5f; }}
    .notice-row strong,.ongoing-row strong {{ min-width:0; display:-webkit-box; -webkit-line-clamp:2; -webkit-box-orient:vertical; overflow:hidden; overflow-wrap:anywhere; font-size:12px; line-height:1.32; }}
    .row-main {{ min-width:0; display:grid; grid-template-columns:minmax(0,1fr) auto; gap:8px; align-items:start; }}
    .row-status {{ white-space:nowrap; border-radius:999px; padding:3px 7px; font-size:10px; font-weight:900; }}
    .row-status.ready {{ color:#075fb8; background:#e7f2ff; }}
    .row-status.working {{ color:#8a4b00; background:#fff4d6; }}
    .row-status.done {{ color:#475569; background:#eef2f7; }}
    .row-status.danger {{ color:#b42318; background:#fff1f0; }}
    .row-status.muted {{ color:#64748b; background:#f1f5f9; }}
    .row-meta {{ display:flex; flex-wrap:wrap; gap:4px; align-items:center; }}
    .meta-chip {{ max-width:100%; min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; border-radius:999px; padding:2px 6px; color:#53677f; background:#f1f6fd; font-size:10px; font-weight:900; }}
    .meta-chip.ready {{ color:#075fb8; background:#e7f2ff; }}
    .meta-chip.muted {{ color:#64748b; background:#eef2f7; }}
    .meta-chip.warn {{ color:#8a4b00; background:#fff4d6; }}
    .meta-chip.success {{ color:#087443; background:#e8fff3; }}
    .meta-chip.source {{ color:#0a57d8; background:#eaf3ff; }}
    .meta-chip.manual {{ color:#7c3aed; background:#f3e8ff; }}
    .detail-head {{ display:grid; grid-template-columns:auto minmax(0,1fr) auto; align-items:center; gap:6px; margin-bottom:5px; border:1px solid #e3edf9; border-radius:13px; padding:6px 8px; background:linear-gradient(135deg,#f8fbff,#eef6ff); }}
    .detail-head span {{ width:max-content; border-radius:999px; padding:3px 7px; color:#0a57d8; background:#eaf3ff; font-size:11px; font-weight:900; }}
    .detail-head strong {{ min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; font-size:14px; line-height:1.22; }}
    .detail-head em {{ color:#64748b; font-style:normal; }}
    .detail-head small {{ color:#c2410c; font-size:11px; font-weight:900; }}
    .detail-mode-note {{ width:max-content; max-width:100%; border-radius:999px; padding:3px 7px; color:#0a57d8; background:#fff; box-shadow:inset 0 0 0 1px rgba(31,99,255,.12); font-size:10px; font-weight:900; line-height:1.25; }}
    .detail-form {{ display:grid; gap:6px; }}
    .local-event-text {{ margin:0; max-height:360px; overflow:auto; white-space:pre-wrap; overflow-wrap:anywhere; border:1px solid #d8e5f7; border-radius:10px; padding:10px 12px; color:#18345f; background:#fff; font:12px/1.65 "Microsoft YaHei",Arial,sans-serif; }}
    .current-notice-empty {{ min-height:180px; }}
    .site-photo-panel {{ border:1px solid #cfe0f5; border-radius:16px; padding:10px; background:linear-gradient(135deg,#f8fbff,#eef6ff); display:grid; gap:9px; }}
    .ali-upload-result {{ border-radius:12px; padding:9px 11px; font-size:12px; font-weight:900; line-height:1.45; }}
    .ali-upload-result[hidden] {{ display:none; }}
    .ali-upload-result.working {{ color:#075bd8; background:#eaf3ff; }}
    .ali-upload-result.success {{ color:#087443; background:#e8fff3; }}
    .ali-upload-result.warn {{ color:#8a4b00; background:#fff4d6; }}
    .ali-upload-result.failed {{ color:#b42318; background:#fff1f0; }}
    .site-photo-head {{ display:flex; justify-content:space-between; gap:10px; align-items:flex-start; }}
    .site-photo-head strong {{ display:block; color:#0c244d; font-size:14px; line-height:1.25; }}
    .site-photo-head span {{ display:block; margin-top:2px; color:#64748b; font-size:11px; line-height:1.35; }}
    .site-photo-head b {{ white-space:nowrap; border-radius:999px; padding:4px 9px; color:#0a57d8; background:#fff; box-shadow:inset 0 0 0 1px rgba(31,99,255,.14); font-size:11px; }}
    .site-photo-upload {{ display:grid; grid-template-columns:64px minmax(0,1fr); gap:10px; align-items:stretch; }}
    .site-photo-drop {{ min-height:62px; border:1px dashed #93c5fd; border-radius:14px; display:grid; place-items:center; gap:2px; padding:10px; color:#0a57d8; background:#fff; cursor:pointer; font-weight:950; text-align:center; transition:border-color .16s ease, background .16s ease, box-shadow .16s ease; }}
    .site-photo-drop:hover,.site-photo-drop.dragover {{ border-color:#1f63ff; background:#eef6ff; box-shadow:0 10px 22px rgba(31,99,255,.1); }}
    .site-photo-drop input {{ display:none; }}
    .site-photo-add-icon {{ margin:0; color:#0a57d8; font-size:25px; font-weight:500; line-height:1; }}
    .site-photo-side {{ min-width:0; display:grid; gap:7px; align-content:start; }}
    .compact-upload {{ width:auto; min-width:64px; min-height:32px; justify-self:start; padding:6px 12px; }}
    .site-photo-list {{ display:flex; flex-wrap:wrap; gap:6px; min-height:24px; }}
    .site-photo-item {{ max-width:180px; min-width:0; display:inline-flex; align-items:center; gap:6px; border:1px solid #d8e5f7; border-radius:999px; padding:4px 8px; color:#0c244d; background:#fff; font-size:11px; font-weight:900; }}
    .site-photo-item span {{ min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }}
    .site-photo-thumb {{ width:58px; height:44px; flex:0 0 auto; border:1px solid #d8e5f7; border-radius:9px; object-fit:cover; background:#eef4ff; }}
    .site-photo-preview {{ flex:0 0 auto; border:0; border-radius:9px; padding:0; background:transparent; cursor:zoom-in; }}
    .site-photo-preview:focus-visible {{ outline:2px solid #1f63ff; outline-offset:2px; }}
    .site-photo-item.has-preview {{ max-width:220px; border-radius:12px; padding:5px; }}
    .site-photo-remove {{ border:0; border-radius:999px; width:18px; height:18px; display:grid; place-items:center; color:#64748b; background:#eef2f7; cursor:pointer; font-size:12px; line-height:1; }}
    .site-photo-remove:hover {{ color:#b42318; background:#fff1f0; }}
    .site-photo-panel.uploading .site-photo-drop {{ pointer-events:none; opacity:.68; }}
    .paste-drawer {{ position:relative; z-index:1; border:1px solid #cfe0f5; border-radius:18px; background:linear-gradient(135deg,#f8fbff,#eef6ff); overflow:hidden; }}
    .paste-drawer-toggle {{ width:100%; min-height:38px; display:flex; align-items:center; justify-content:space-between; gap:12px; border:0; padding:8px 11px; cursor:pointer; color:#0a57d8; background:transparent; font:900 13px/1.4 "Microsoft YaHei",Arial,sans-serif; text-align:left; }}
    .paste-drawer-toggle::after {{ content:"展开"; flex:0 0 auto; border-radius:999px; padding:4px 9px; color:#0a57d8; background:#fff; font-size:12px; box-shadow:inset 0 0 0 1px rgba(31,99,255,.14); }}
    .paste-drawer.open .paste-drawer-toggle::after {{ content:"收起"; }}
    .paste-drawer-content[hidden] {{ display:none; }}
    .paste-drawer form {{ display:grid; gap:10px; padding:0 13px 13px; }}
    .paste-drawer textarea {{ min-height:96px; resize:vertical; }}
    .form-grid {{ display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:8px; }}
    .form-section {{ border:1px solid #d8e5f7; border-radius:14px; padding:9px; background:#fff; }}
    .form-section + .form-section {{ margin-top:2px; }}
    .form-section header {{ display:flex; justify-content:space-between; gap:10px; align-items:center; margin-bottom:8px; }}
    .form-section header strong {{ color:#0c244d; font-size:13px; }}
    .form-section header span {{ margin:0; color:#64748b; font-size:11px; line-height:1.25; text-align:right; }}
    label span {{ display:block; margin:0 0 4px; color:#51677f; font-size:11px; font-weight:900; }}
    .field-hint {{ display:inline; margin-left:8px; color:#64748b; font-size:10px; font-weight:650; }}
    label.required > span::after {{ content:"必填"; display:inline-flex; margin-left:6px; border-radius:999px; padding:1px 6px; color:#b42318; background:#fff1f0; font-size:10px; font-weight:950; vertical-align:middle; }}
    input:required:invalid,textarea:required:invalid {{ border-color:#ffc7bf; background:#fffafa; }}
    #lite-notice-form textarea.cycle-mismatch {{ border-color:#dc2626; box-shadow:0 0 0 2px rgba(220,38,38,.16); }}
    .notice-cycle-warning {{ color:#b91c1c; border-left:3px solid #dc2626; padding:8px 12px; font-size:13px; white-space:pre-wrap; overflow-wrap:anywhere; }}
    .notice-cycle-warning[hidden] {{ display:none; }}
    .form-grid > label {{ min-width:0; }}
    .building-scope-field {{ min-width:0; margin:0; border:1px solid #d5e3f4; border-radius:10px; padding:6px 8px; background:#fbfdff; }}
    .building-scope-field legend {{ padding:0 3px; color:#51677f; font-size:11px; font-weight:900; }}
    .building-scope-field.required legend::after {{ content:"必填"; display:inline-flex; margin-left:6px; border-radius:999px; padding:1px 6px; color:#b42318; background:#fff1f0; font-size:10px; font-weight:950; vertical-align:middle; }}
    .building-scope-options {{ display:flex; flex-wrap:wrap; gap:5px; }}
    .building-scope-option {{ min-width:0; cursor:pointer; }}
    .building-scope-option input {{ position:absolute; width:1px; height:1px; opacity:0; pointer-events:none; }}
    .building-scope-option span {{ display:inline-flex; align-items:center; justify-content:center; min-height:27px; margin:0; border:1px solid #cbdcf0; border-radius:999px; padding:4px 9px; color:#48627f; background:#fff; font-size:11px; font-weight:900; transition:border-color .14s ease,background .14s ease,color .14s ease,box-shadow .14s ease; }}
    .building-scope-option:hover span {{ border-color:#79aef6; color:#0a57d8; }}
    .building-scope-option input:focus-visible + span {{ outline:2px solid rgba(31,99,255,.28); outline-offset:2px; }}
    .building-scope-option input:checked + span {{ border-color:#1f63ff; color:#fff; background:#1f63ff; box-shadow:0 5px 12px rgba(31,99,255,.2); }}
    .building-scope-field output {{ display:block; margin-top:5px; overflow:hidden; color:#60758d; font-size:10px; font-weight:850; text-overflow:ellipsis; white-space:nowrap; }}
    .source-link-field {{ display:flex; flex-wrap:wrap; align-items:center; gap:6px; width:max-content; max-width:100%; margin:0 0 5px; border:1px solid #a8cdfa; border-radius:999px; padding:4px 6px; background:linear-gradient(135deg,#f5fbff,#eef6ff); }}
    .source-link-field span {{ margin:0; border-radius:999px; padding:3px 7px; color:#0a57d8; background:#fff; font-size:10px; font-weight:950; }}
    .source-link-title {{ color:#0c244d; font-size:11px; font-weight:950; line-height:1.2; }}
    .source-link-field select {{ flex:1 1 220px; min-width:160px; min-height:28px; border-radius:999px; padding:3px 9px; font-size:12px; }}
    .source-link-field.readonly {{ padding-right:9px; }}
    .source-link-field .btn {{ min-height:26px; padding:3px 9px; border-radius:999px; font-size:11px; }}
    .manual-source-binding {{ display:grid; gap:8px; border:1px solid #bfdbfe; border-radius:14px; padding:9px 10px; background:linear-gradient(135deg,#f8fbff,#eef6ff); }}
    .manual-source-binding-head {{ display:flex; align-items:center; justify-content:space-between; gap:10px; }}
    .manual-source-binding-head strong {{ color:#0c244d; font-size:12px; }}
    .manual-source-binding-head span {{ color:#b15d00; font-size:11px; font-weight:900; }}
    .manual-source-binding-head span.ready {{ color:#087443; }}
    .manual-source-binding-actions {{ display:flex; flex-wrap:wrap; gap:7px; }}
    .manual-binding-hint {{ margin:0; font-size:12px; line-height:1.6; color:#385770; }}
    .manual-source-binding-actions .btn {{ min-height:30px; padding:5px 10px; border-radius:999px; }}
    .manual-source-binding-actions .btn.active {{ color:#fff; border-color:#1f63ff; background:#1f63ff; box-shadow:0 8px 18px rgba(31,99,255,.18); }}
    .manual-source-recommendations {{ display:grid; gap:7px; border-top:1px solid #d7e6f8; padding-top:8px; }}
    .manual-source-recommendations > span {{ color:#536a82; font-size:11px; font-weight:900; }}
    .manual-source-recommendation-list {{ display:grid; gap:6px; }}
    .manual-source-recommendation {{ display:grid; gap:3px; width:100%; border:1px solid #d7e6f8; border-radius:10px; padding:8px 10px; color:#0c244d; background:#fff; text-align:left; cursor:pointer; }}
    .manual-source-recommendation:hover,.manual-source-recommendation.active {{ border-color:#1f63ff; background:#f2f7ff; }}
    .manual-source-recommendation strong {{ overflow-wrap:anywhere; font-size:12px; }}
    .manual-source-recommendation small,.manual-source-empty {{ margin:0; color:#64748b; font-size:11px; }}
    .mop-action-panel {{ display:flex; flex-wrap:wrap; align-items:center; justify-content:space-between; gap:6px; width:max-content; max-width:100%; margin:0 0 5px; border:1px solid #bfdbfe; border-radius:999px; padding:4px 6px 4px 9px; background:linear-gradient(135deg,#f5fbff,#ffffff); }}
    .mop-action-panel.warn {{ border-color:#fbd38d; background:linear-gradient(135deg,#fff8ed,#ffffff); }}
    .mop-action-panel.ok {{ border-color:#bbf7d0; background:linear-gradient(135deg,#f0fdf4,#ffffff); }}
    .mop-action-panel > div {{ min-width:0; display:flex; align-items:center; gap:6px; }}
    .mop-action-panel strong {{ color:#0c244d; font-size:11px; line-height:1.2; white-space:nowrap; }}
    .mop-action-panel span,.mop-action-panel em {{ color:#64748b; font-size:11px; font-style:normal; line-height:1.2; }}
    .mop-action-panel em {{ color:#0a57d8; font-weight:900; }}
    .mop-action-panel .btn {{ flex:0 0 auto; min-height:28px; padding:5px 9px; border-radius:999px; }}
    .target-link-panel {{ display:flex; flex-wrap:wrap; align-items:center; justify-content:space-between; gap:6px; width:max-content; max-width:100%; border:1px solid #a8cdfa; border-radius:999px; padding:4px 6px 4px 9px; background:linear-gradient(135deg,#f5fbff,#ffffff); }}
    .target-link-panel > div {{ min-width:0; display:flex; align-items:center; gap:6px; }}
    .target-link-panel strong {{ display:block; color:#0c244d; font-size:11px; line-height:1.2; white-space:nowrap; }}
    .target-link-panel span {{ display:block; margin:0; color:#64748b; font-size:11px; font-weight:900; line-height:1.2; }}
    .target-link-panel .btn {{ flex:0 0 auto; min-height:28px; padding:5px 9px; border-radius:999px; }}
    .repair-event-link-panel {{ display:flex; flex-wrap:wrap; align-items:center; justify-content:space-between; gap:6px; width:max-content; max-width:100%; border:1px solid #c4b5fd; border-radius:999px; padding:4px 6px 4px 9px; background:linear-gradient(135deg,#f8f7ff,#ffffff); }}
    .repair-event-link-panel > div {{ min-width:0; display:flex; align-items:center; gap:6px; }}
    .repair-event-link-panel strong {{ color:#4338ca; font-size:11px; line-height:1.2; white-space:nowrap; }}
    .repair-event-link-panel span {{ max-width:360px; overflow:hidden; color:#64748b; font-size:11px; font-weight:900; line-height:1.2; text-overflow:ellipsis; white-space:nowrap; }}
    .repair-event-link-panel .btn {{ flex:0 0 auto; min-height:28px; padding:5px 9px; border-radius:999px; }}
    .notice-preview {{ border:1px solid #d8e5f7; border-radius:8px; background:#fff; overflow:hidden; margin:8px 0; }}
    .preview-head {{ display:flex; align-items:center; justify-content:space-between; flex-wrap:wrap; gap:8px 12px; padding:10px 16px; border-bottom:1px solid #e5edf8; background:#f5f9ff; }}
    .preview-heading {{ display:flex; align-items:center; flex-wrap:wrap; gap:8px; color:#17365d; font-size:14px; font-weight:700; }}
    .preview-action {{ border-radius:4px; padding:2px 7px; color:#1d5dc0; background:#e8f0ff; font-size:11px; font-weight:600; }}
    .preview-action[data-action="end"] {{ color:#086c43; background:#e4f3eb; }}
    .preview-action:empty {{ display:none; }}
    .preview-toggle {{ flex:0 0 auto; display:inline-flex; align-items:center; gap:8px; min-height:36px; border:1px solid transparent; border-radius:6px; padding:6px 9px; color:#155bd6; background:transparent; font:600 12px/1.4 "Microsoft YaHei",Arial,sans-serif; cursor:pointer; transition:background .16s,border-color .16s; }}
    .preview-toggle::after {{ content:""; width:6px; height:6px; border-right:1.5px solid currentColor; border-bottom:1.5px solid currentColor; transform:rotate(45deg) translateY(-2px); transition:transform .16s; }}
    .preview-toggle[aria-expanded="true"]::after {{ transform:rotate(225deg) translateY(-2px); }}
    .preview-toggle:hover {{ background:#e8f0ff; border-color:#c9dcf5; }}
    .preview-toggle:focus-visible,.notice-preview pre:focus-visible {{ outline:2px solid #2563eb; outline-offset:-2px; }}
    .notice-preview pre {{ margin:0; min-height:110px; max-height:248px; overflow:auto; scrollbar-gutter:stable; white-space:pre-wrap; overflow-wrap:anywhere; padding:14px 16px; color:#334b63; background:#fff; font:14px/1.85 "Microsoft YaHei", Arial, sans-serif; }}
    .preview-line:first-child,.preview-line.preview-title {{ color:#17365d; font-weight:700; }}
    .preview-label {{ color:#233c56; font-weight:600; }}
    .preview-note {{ margin:0; border-top:1px solid #edf1f6; padding:9px 16px; color:#65768b; background:#fafcff; font-size:11px; line-height:1.6; overflow-wrap:anywhere; }}
    .preview-note:empty {{ display:none; }}
    .notice-preview.expanded pre {{ max-height:none; }}
    .form-actions {{ position:sticky; bottom:8px; z-index:8; display:flex; justify-content:flex-end; gap:7px; align-items:center; margin-top:0; border:1px solid #d8e5f7; border-radius:15px; padding:7px; background:linear-gradient(135deg,rgba(255,255,255,.98),rgba(247,251,255,.96)); box-shadow:0 12px 26px rgba(15,73,153,.12); backdrop-filter:blur(8px); }}
    .actual-action-time {{ flex:0 1 190px; min-width:168px; display:grid; gap:2px; border:1px solid #d8e5f7; border-radius:12px; padding:4px 7px; background:#fff; }}
    .actual-action-time span {{ margin:0; color:#0a57d8; font-size:10px; font-weight:950; line-height:1.1; }}
    .actual-action-time input {{ min-height:26px; border:0; border-radius:8px; padding:0; color:#0c244d; background:transparent; font-size:12px; font-weight:900; box-shadow:none; }}
    .actual-action-time input:focus {{ outline:2px solid rgba(31,99,255,.16); outline-offset:2px; }}
    .job-status {{ color:#64748b; font-size:12px; font-weight:800; }}
    .job-status.success {{ border-radius:999px; padding:5px 9px; color:#087443; background:#e8fff3; }}
    .job-status.failed {{ border-radius:999px; padding:5px 9px; color:#b42318; background:#fff1f0; }}
    .form-actions .job-status {{ margin-right:auto; }}
    .action-reason {{ max-width:190px; border-radius:999px; padding:4px 7px; color:#64748b; background:#f1f6fd; font-size:11px; font-weight:900; line-height:1.25; }}
    .action-reason.warn {{ color:#8a4b00; background:#fff4d6; }}
    .action-reason.ready {{ color:#087443; background:#e8fff3; }}
    .action-reason.blocked {{ color:#b42318; background:#fff1f0; }}
    .form-actions .btn.primary,.form-actions .btn.danger,.form-actions .btn.danger-ghost {{ min-width:104px; box-shadow:0 12px 24px rgba(21,99,255,.14); }}
    .notice-submit-bar {{ display:grid; grid-template-columns:minmax(0,1fr); justify-content:stretch; gap:10px; bottom:0; padding:12px; border-radius:8px; background:#fff; box-shadow:0 -3px 12px rgba(26,64,111,.07); backdrop-filter:none; }}
    .notice-submit-context,.notice-submit-toolbar {{ display:flex; align-items:center; justify-content:space-between; gap:10px 16px; min-width:0; }}
    .notice-submit-context {{ padding-bottom:9px; border-bottom:1px solid #e7edf5; }}
    .notice-submit-bar .actual-action-time {{ flex:0 1 auto; min-width:0; display:flex; align-items:center; gap:8px; padding:0; border:0; border-radius:0; }}
    .notice-submit-bar .actual-action-time span {{ color:#52677f; font-size:11px; font-weight:600; white-space:nowrap; }}
    .notice-submit-bar .actual-action-time input {{ width:184px; min-height:34px; border:1px solid #d2dfee; border-radius:6px; padding:4px 7px; color:#17365d; font-size:12px; font-weight:500; }}
    .notice-submit-bar .action-reason {{ flex:0 1 auto; max-width:52%; border-radius:6px; padding:5px 8px; font-weight:500; line-height:1.5; overflow-wrap:anywhere; }}
    .notice-submit-bar .job-status {{ flex:1 1 150px; min-width:0; margin:0; font-size:11px; font-weight:500; line-height:1.5; overflow-wrap:anywhere; }}
    .form-action-buttons {{ display:flex; flex:0 0 auto; align-items:center; gap:10px; }}
    .form-action-buttons .btn.primary,.form-action-buttons .btn.danger,.form-action-buttons .btn.danger-ghost {{ min-width:96px; min-height:40px; padding:8px 14px; border:1px solid transparent; border-radius:7px; box-shadow:none; font-size:13px; font-weight:650; white-space:nowrap; }}
    .form-action-buttons .btn.primary {{ background:#1d63e9; border-color:#1d63e9; color:#fff; }}
    .form-action-buttons .btn.danger {{ background:#edf8f2; border-color:#a4cfb9; color:#086c43; }}
    .form-action-buttons .btn.danger-ghost {{ background:transparent; border-color:transparent; color:#b42335; margin-left:12px; }}
    .form-action-buttons .btn.primary:hover:not(:disabled) {{ background:#1752c4; }}
    .form-action-buttons .btn.danger:hover:not(:disabled) {{ background:#def3e7; }}
    .form-action-buttons .btn.danger-ghost:hover:not(:disabled) {{ background:#fff1f2; }}
    .form-action-buttons .btn.danger.is-busy::after,.form-action-buttons .btn.danger[aria-busy="true"]::after {{ border-color:rgba(8,108,67,.22); border-top-color:#086c43; }}
    @media(max-width:620px) {{
      .preview-toggle {{ min-height:44px; }}
      .notice-submit-context,.notice-submit-toolbar {{ flex-wrap:wrap; }}
      .notice-submit-bar .action-reason {{ max-width:100%; }}
      .form-action-buttons {{ flex:1 1 100%; flex-wrap:wrap; }}
      .form-action-buttons .btn.danger-ghost {{ margin-left:0; }}
      .notice-submit-bar .form-action-buttons .btn {{ flex:1 1 92px; }}
    }}
    .end-check-backdrop {{ position:fixed; inset:0; z-index:240; display:grid; place-items:center; padding:24px; background:rgba(8,32,74,.36); backdrop-filter:blur(8px); }}
    .end-check-backdrop[hidden] {{ display:none; }}
    @view-transition {{ navigation:auto; }}
    ::view-transition-old(root),::view-transition-new(root) {{ animation-duration:180ms; }}
    .end-check-backdrop,.notice-detail-overlay,.manual-menu,.refresh-menu,.polling-person-results,.paste-drawer-content {{ opacity:1; transition:opacity 180ms ease,display 180ms allow-discrete; }}
    .end-check-backdrop[hidden],.notice-detail-overlay:not(.open),.manual-picker:not(.open) .manual-menu,.refresh-picker:not(.open) .refresh-menu,.polling-person-results[hidden],.paste-drawer-content[hidden] {{ opacity:0; pointer-events:none; }}
    .end-check-backdrop > section,.notice-detail-drawer {{ transition:translate 180ms ease; }}
    .end-check-backdrop[hidden] > section {{ translate:0 8px; }}
    .notice-detail-overlay:not(.open) .notice-detail-drawer {{ translate:20px 0; }}
    @starting-style {{
      .end-check-backdrop:not([hidden]),.notice-detail-overlay.open,.manual-picker.open .manual-menu,.refresh-picker.open .refresh-menu,.polling-person-results:not([hidden]),.paste-drawer-content:not([hidden]) {{ opacity:0; }}
      .end-check-backdrop:not([hidden]) > section {{ translate:0 8px; }}
      .notice-detail-overlay.open .notice-detail-drawer {{ translate:20px 0; }}
    }}
    .end-check-dialog {{ width:min(560px,100%); border:1px solid #d8e5f7; border-radius:24px; background:#fff; box-shadow:0 28px 70px rgba(8,32,74,.24); overflow:hidden; }}
    .convergence-dialog {{ padding:0; width:min(560px,calc(100vw - 24px)); max-height:calc(100dvh - 24px); color:#08204a; }}
    .convergence-dialog[open] {{ display:flex; flex-direction:column; }}
    .convergence-dialog::backdrop {{ background:rgba(8,32,74,.36); backdrop-filter:blur(8px); }}
    .convergence-dialog .end-check-list {{ overflow:auto; min-height:0; overflow-wrap:anywhere; }}
    .convergence-dialog .end-check-head,.convergence-dialog .end-check-actions {{ flex-shrink:0; }}
    .convergence-dialog .btn {{ min-height:44px; }}
    .end-check-head {{ position:relative; padding:15px 62px 15px 18px; background:linear-gradient(135deg,#f8fbff,#eef6ff); border-bottom:1px solid #e5edf8; }}
    .end-check-head span {{ display:inline-flex; width:max-content; border-radius:999px; padding:5px 10px; color:#0a57d8; background:#eaf3ff; font-weight:900; font-size:12px; }}
    .end-check-head strong {{ display:block; margin-top:7px; color:#0c244d; font-size:18px; line-height:1.25; }}
    .end-check-head p {{ display:none; }}
    .end-check-close {{ position:absolute; top:9px; right:12px; width:40px; height:40px; display:grid; place-items:center; border:1px solid #cfe0f5; border-radius:10px; padding:0; color:#0a57d8; background:#fff; font-size:23px; line-height:1; cursor:pointer; }}
    .end-check-close:hover {{ border-color:#1f63ff; background:#eef6ff; }}
    .end-check-close:focus-visible {{ outline:3px solid rgba(31,99,255,.22); outline-offset:2px; }}
    .end-check-list {{ display:grid; gap:7px; margin:0; padding:14px 18px; list-style:none; }}
    .end-check-list li {{ display:grid; grid-template-columns:20px minmax(0,1fr); gap:9px; align-items:start; border:1px solid #dce8f8; border-radius:15px; padding:9px 10px; background:#fbfdff; }}
    .end-check-list li::before {{ content:""; width:14px; height:14px; margin-top:2px; border-radius:999px; background:#94a3b8; box-shadow:0 0 0 4px #f1f5f9; }}
    .end-check-list li.ok::before {{ background:#12b886; box-shadow:0 0 0 4px #e8fff3; }}
    .end-check-list li.warn::before {{ background:#f59e0b; box-shadow:0 0 0 4px #fff4d6; }}
    .end-check-list li.blocked::before {{ background:#e04d5f; box-shadow:0 0 0 4px #fff1f0; }}
    .end-check-list b {{ display:block; color:#0c244d; font-size:14px; }}
    .end-check-list small {{ display:block; margin-top:3px; color:#64748b; line-height:1.45; }}
    .end-check-actions {{ display:flex; justify-content:flex-end; gap:10px; padding:12px 18px 15px; border-top:1px solid #e5edf8; background:#fbfdff; }}
    .end-check-actions .job-status {{ align-self:center; margin-right:auto; }}
    .change-confirmation-dialog {{ width:min(1040px,100%); max-height:min(820px,90vh); display:grid; grid-template-rows:auto auto minmax(0,1fr) auto; }}
    .change-confirmation-summary {{ display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:8px; padding:12px 18px; border-bottom:1px solid #e5edf8; background:#fbfdff; }}
    .change-confirmation-summary button {{ min-height:48px; border:1px solid #d8e5f7; border-radius:14px; padding:7px 10px; color:#53677f; background:#fff; cursor:pointer; text-align:left; font-weight:900; }}
    .change-confirmation-summary button.active {{ color:#0a57d8; border-color:#8bbcff; background:#eef6ff; box-shadow:0 0 0 2px rgba(31,99,255,.1); }}
    .change-confirmation-summary b {{ display:block; margin-top:2px; color:#0a57d8; font-size:19px; }}
    .change-confirmation-list {{ display:grid; gap:9px; overflow:auto; padding:14px 18px; background:#f7faff; }}
    .change-confirmation-row {{ display:grid; grid-template-columns:minmax(0,1fr) minmax(210px,auto); gap:12px; align-items:center; border:1px solid #d8e5f7; border-radius:16px; padding:11px 12px; background:#fff; box-shadow:0 6px 16px rgba(15,73,153,.05); }}
    .change-confirmation-row strong {{ display:block; color:#0c244d; font-size:14px; line-height:1.35; }}
    .change-confirmation-meta {{ display:flex; flex-wrap:wrap; gap:6px; margin-top:6px; }}
    .change-confirmation-meta span {{ border-radius:999px; padding:3px 8px; color:#53677f; background:#f1f5fa; font-size:11px; font-weight:850; }}
    .change-confirmation-meta .warn {{ color:#9a5b00; background:#fff5db; }}
    .change-confirmation-meta .success {{ color:#087443; background:#e8fff3; }}
    .change-confirmation-error {{ margin-top:6px; color:#b42318; font-size:11px; font-weight:800; }}
    .change-confirmation-gallery {{ display:flex; flex-wrap:wrap; gap:8px; margin-top:9px; }}
    .change-confirmation-thumb {{ width:84px; height:64px; overflow:hidden; border:1px solid #c9daf1; border-radius:10px; padding:0; background:#eef5ff; cursor:zoom-in; }}
    .change-confirmation-thumb img {{ display:block; width:100%; height:100%; object-fit:cover; }}
    .change-confirmation-preview-dialog {{ width:min(1120px,96vw); max-height:94vh; display:grid; grid-template-rows:auto minmax(0,1fr) auto; }}
    .change-confirmation-preview-body {{ display:grid; place-items:center; min-height:240px; overflow:auto; padding:14px; background:#071426; }}
    .change-confirmation-preview-body img {{ display:block; max-width:100%; max-height:76vh; object-fit:contain; }}
    .change-confirmation-actions {{ display:flex; flex-wrap:wrap; justify-content:flex-end; gap:7px; }}
    .change-confirmation-upload-zone {{ min-width:190px; display:grid; grid-template-columns:48px minmax(0,1fr); gap:8px; align-items:center; border:1px dashed #93c5fd; border-radius:12px; padding:6px; color:#53677f; background:#f8fbff; cursor:pointer; }}
    .change-confirmation-upload-zone.active,.change-confirmation-upload-zone:focus-within {{ border-color:#1f63ff; background:#eef6ff; box-shadow:0 0 0 2px rgba(31,99,255,.1); outline:0; }}
    .change-confirmation-upload-zone input {{ display:none; }}
    .change-confirmation-upload-zone .site-photo-add-icon {{ display:grid; place-items:center; width:44px; height:44px; border-radius:9px; background:#fff; }}
    .change-confirmation-upload-copy {{ min-width:0; font-size:11px; font-weight:850; line-height:1.35; }}
    .change-confirmation-upload-copy b,.change-confirmation-upload-copy span {{ display:block; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }}
    .change-confirmation-upload-copy b {{ color:#0a57d8; }}
    .change-confirmation-upload-copy span {{ color:#64748b; }}
    .change-confirmation-local-missing {{ margin-top:8px; color:#8a4b00; font-size:11px; font-weight:850; }}
    .polling-sop-dialog {{ width:min(1120px,100%); max-height:min(880px,94vh); display:grid; grid-template-rows:auto minmax(0,1fr) auto; }}
    .polling-sop-body {{ min-height:0; display:grid; grid-template-columns:minmax(210px,.36fr) minmax(0,1fr); gap:10px; padding:12px; overflow:hidden; background:#f7faff; }}
    .polling-sop-list,.polling-sop-editor {{ min-height:0; overflow:auto; border:1px solid #d8e5f7; border-radius:16px; padding:10px; background:#fff; }}
    .polling-sop-list {{ display:grid; align-content:start; gap:7px; }}
    .polling-sop-row {{ width:100%; border:1px solid #d8e5f7; border-radius:12px; padding:9px; color:#0c244d; background:#f8fbff; text-align:left; cursor:pointer; }}
    .polling-sop-row.active {{ border-color:#75adff; background:#eef6ff; }}
    .polling-sop-row:disabled {{ cursor:not-allowed; opacity:.58; }}
    .polling-sop-row strong,.polling-sop-row small {{ display:block; }}
    .polling-sop-row small {{ margin-top:3px; color:#64748b; }}
    .polling-sop-editor {{ display:grid; align-content:start; gap:10px; }}
    .polling-sop-type-switch {{ min-width:0; margin:0; border:0; padding:0; }}
    .polling-sop-type-switch legend {{ margin:0 0 4px; color:#51677f; font-size:11px; font-weight:900; }}
    .polling-sop-type-options {{ display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:3px; border:1px solid #d5e2f2; border-radius:10px; padding:3px; background:#f4f8ff; }}
    .polling-sop-type-option {{ min-height:40px; border:0; border-radius:7px; color:#51677f; background:transparent; font-size:12px; font-weight:900; cursor:pointer; }}
    .polling-sop-type-option[aria-pressed="true"] {{ color:#fff; background:#1f63ff; box-shadow:0 5px 12px rgba(31,99,255,.2); }}
    .polling-sop-type-option:focus-visible {{ outline:2px solid rgba(31,99,255,.32); outline-offset:2px; }}
    .polling-sop-steps {{ display:grid; gap:8px; }}
    .polling-step-edit {{ min-width:0; border:1px solid #d8e5f7; border-radius:8px; padding:12px; background:#fff; }}
    .polling-step-edit header {{ display:flex; align-items:center; flex-wrap:wrap; gap:8px; margin-bottom:9px; }}
    .polling-step-edit header > strong {{ color:#0c244d; font-size:14px; }}
    .polling-step-edit textarea {{ min-height:76px; resize:vertical; }}
    .polling-step-time {{ margin-left:auto; display:flex; align-items:center; gap:6px; color:#53677f; font-size:11px; font-weight:850; }}
    .polling-step-time span {{ margin:0; white-space:nowrap; }}
    .polling-step-time input {{ width:88px; min-height:32px; padding:4px 7px; }}
    .polling-step-remove {{ min-height:32px; padding:5px 9px; font-size:11px; }}
    .polling-step-settings {{ display:grid; gap:0; margin-top:10px; border-top:1px solid #e2eaf6; }}
    .polling-delay-control {{ min-height:52px; display:flex; align-items:center; justify-content:space-between; flex-wrap:wrap; gap:8px; padding:9px 2px; }}
    .polling-delay-control label {{ margin:0; }}
    .polling-delay-toggle {{ display:inline-flex; align-items:center; gap:8px; color:#334c69; font-size:12px; font-weight:850; cursor:pointer; }}
    .polling-delay-toggle input {{ width:17px; min-height:17px; margin:0; accent-color:#b7791f; }}
    .polling-delay-control.active .polling-delay-toggle {{ color:#935314; }}
    .polling-delay-minutes {{ display:inline-flex; align-items:center; gap:6px; color:#64748b; font-size:11px; font-weight:800; }}
    .polling-delay-minutes input {{ width:72px; min-height:32px; padding:4px 7px; color:#8a4b00; border-color:#edcf9a; background:#fffbf1; }}
    .polling-delay-minutes[hidden] {{ display:none; }}
    .polling-loop-control {{ display:grid; gap:7px; border-top:1px solid #e2eaf6; padding-top:10px; }}
    .polling-loop-head {{ display:flex; align-items:center; justify-content:space-between; flex-wrap:wrap; gap:8px; min-height:32px; }}
    .polling-loop-head strong {{ color:#334c69; font-size:12px; }}
    .polling-loop-head small {{ margin-left:5px; color:#64748b; font-size:11px; font-weight:750; }}
    .polling-loop-add {{ min-height:32px; border:1px solid #c8ddf8; border-radius:7px; padding:5px 10px; color:#0a57d8; background:#f6faff; font-size:11px; font-weight:850; cursor:pointer; }}
    .polling-loop-add:hover,.polling-loop-add:focus-visible {{ border-color:#7aaff7; background:#eaf3ff; outline:0; }}
    .polling-repeat-rules {{ display:grid; gap:0; }}
    .polling-repeat-rule {{ display:flex; align-items:end; flex-wrap:wrap; gap:8px; border-top:1px solid #edf2f8; padding:9px 0; }}
    .polling-repeat-index {{ align-self:center; min-width:44px; color:#416184; font-size:11px; font-weight:850; }}
    .polling-repeat-field {{ min-width:110px; flex:1 1 130px; display:grid; gap:4px; margin:0; }}
    .polling-repeat-field span {{ margin:0; color:#64748b; font-size:11px; font-weight:800; }}
    .polling-repeat-field select {{ min-height:34px; }}
    .polling-repeat-count {{ min-width:76px; flex:0 0 88px; }}
    .polling-repeat-count input {{ min-height:34px; }}
    .polling-repeat-remove {{ flex:0 0 34px; width:34px; min-height:34px; border:1px solid #f3c5c5; border-radius:7px; padding:0; color:#b42318; background:#fff7f7; font-size:18px; line-height:1; cursor:pointer; }}
    .polling-repeat-remove:hover,.polling-repeat-remove:focus-visible {{ border-color:#e99292; background:#ffeded; outline:0; }}
    .polling-step-preview {{ display:grid; gap:7px; overflow-wrap:anywhere; }}
    .polling-step-preview-main {{ color:#0c244d; font-size:12px; line-height:1.5; }}
    .polling-step-preview-meta {{ display:flex; flex-wrap:wrap; gap:6px 12px; color:#53677f; font-size:11px; font-weight:800; }}
    .polling-step-preview-meta .delay {{ color:#935314; }}
    .polling-step-preview-meta .loop {{ color:#0a57d8; }}
    .polling-sop-sync-note {{ border-left:3px solid #e6ac51; padding:7px 10px; color:#875018; background:#fff9ed; font-size:12px; line-height:1.45; }}
    .polling-sop-sync-note.conflict {{ border-left-color:#e58a86; color:#a12c25; background:#fff5f4; }}
    .polling-cooling-mode {{ display:grid; grid-template-columns:repeat(3,minmax(160px,1fr)); gap:8px; margin:7px 0; padding:9px; border:1px solid #cfe0ff; border-radius:12px; background:#f2f7ff; }}
    .polling-cooling-mode[hidden] {{ display:none; }}
    .polling-cooling-mode label {{ display:grid; gap:5px; }}
    .polling-step-flags,.polling-sop-inline {{ display:flex; flex-wrap:wrap; align-items:center; gap:8px; }}
    .polling-step-flags label {{ display:inline-flex; align-items:center; gap:5px; }}
    .polling-step-flags input {{ width:16px; min-height:16px; }}
    .polling-sop-attachments {{ display:grid; gap:6px; }}
    .polling-sop-attachment {{ display:flex; align-items:center; justify-content:space-between; gap:8px; border:1px solid #d8e5f7; border-radius:12px; padding:7px 9px; }}
    .polling-sop-drop {{ display:grid; place-items:center; min-height:76px; border:1px dashed #8db5ea; border-radius:14px; background:#f5f9ff; color:#235a9f; font-weight:850; cursor:pointer; }}
    .polling-sop-drop.dragover {{ border-color:#1678ff; background:#eaf3ff; box-shadow:0 0 0 3px #1678ff20; }}
    .polling-run-row {{ display:grid; grid-template-columns:48px 1fr auto 1fr; gap:7px; align-items:center; }}
    .polling-people-grid {{ display:grid; grid-template-columns:1fr 1fr; gap:8px; }}
    .polling-person-picker {{ display:grid; align-content:start; gap:5px; min-width:0; }}
    .polling-person-results {{ display:grid; gap:4px; max-height:220px; overflow:auto; border:1px solid #cdddf2; border-radius:12px; padding:5px; background:#fff; box-shadow:0 10px 24px #1c4f8b18; }}
    .polling-person-results[hidden] {{ display:none; }}
    .polling-person-result {{ display:grid; gap:2px; width:100%; border:0; border-radius:9px; padding:7px 8px; background:#f7faff; color:#17365d; text-align:left; cursor:pointer; }}
    .polling-person-result:hover,.polling-person-result:focus {{ background:#e9f3ff; outline:2px solid #8dbdff; }}
    .polling-person-result small {{ color:#64748b; }}
    .polling-work-order-actions {{ display:flex; flex-wrap:wrap; align-items:center; gap:8px; }}
    .polling-work-order-exempt {{ min-height:38px; display:inline-flex; align-items:center; gap:7px; border:1px solid #cfe0ff; border-radius:12px; padding:7px 11px; color:#0a4fc4; background:#f4f8ff; font-size:12px; font-weight:900; cursor:pointer; }}
    .polling-work-order-exempt input {{ width:17px; min-height:17px; margin:0; accent-color:#1f63ff; }}
    .polling-work-order-exempt span {{ display:inline; margin:0; color:inherit; font-size:inherit; }}
    .polling-work-order-exempt.active {{ border-color:#1f63ff; background:#eaf3ff; box-shadow:0 0 0 2px rgba(31,99,255,.1); }}
    .polling-work-order-select[hidden] {{ display:none; }}
    @media (max-width:760px) {{ .change-confirmation-summary {{ grid-template-columns:1fr; }} .change-confirmation-row {{ grid-template-columns:1fr; }} .change-confirmation-actions {{ justify-content:flex-start; }} }}
    @media (max-width:760px) {{ .polling-sop-body {{ grid-template-columns:1fr; overflow:auto; }} .polling-sop-list,.polling-sop-editor {{ overflow:visible; }} .polling-people-grid {{ grid-template-columns:1fr; }} }}
    .target-candidate-dialog {{ width:min(760px,100%); height:clamp(360px,70vh,760px); max-height:min(760px,88vh); display:grid; grid-template-rows:auto minmax(0,1fr) auto; }}
    #lite-manual-source-candidates .target-candidate-dialog {{ grid-template-rows:auto auto auto minmax(0,1fr) auto; }}
    #lite-manual-source-candidates .end-check-head {{ grid-row:1; }}
    #lite-manual-source-candidates .manual-source-tools {{ grid-row:2; }}
    #lite-manual-source-candidates .manual-source-warning {{ grid-row:3; }}
    #lite-manual-source-candidates .target-candidate-list {{ grid-row:4; }}
    #lite-manual-source-candidates .end-check-actions {{ grid-row:5; }}
    .repair-event-candidate-dialog {{ width:min(980px,100%); grid-template-rows:auto auto minmax(0,1fr) auto; }}
    .target-candidate-list {{ min-height:0; display:grid; align-content:start; gap:9px; overflow:auto; padding:16px 20px; }}
    .target-candidate-dialog > .end-check-actions {{ min-height:66px; align-items:center; }}
    .target-candidate-row {{ border:1px solid #dce8f8; border-radius:16px; padding:12px; background:#fff; text-align:left; cursor:pointer; display:grid; gap:7px; color:#0c244d; }}
    .target-candidate-row:hover,.target-candidate-row.active {{ border-color:#1f63ff; box-shadow:0 0 0 3px rgba(31,99,255,.12); background:#f7fbff; }}
    .target-candidate-row strong {{ font-size:14px; line-height:1.35; }}
    .target-candidate-row span {{ color:#64748b; font-size:12px; line-height:1.45; }}
    .target-candidate-row small {{ width:max-content; max-width:100%; border-radius:999px; padding:3px 8px; color:#0a57d8; background:#eaf3ff; font-size:11px; font-weight:900; }}
    .target-candidate-empty {{ border:1px dashed #cbdaf0; border-radius:16px; padding:18px; color:#64748b; text-align:center; background:#f8fbff; }}
    .manual-source-tools {{ display:flex; gap:8px; padding:12px 20px 0; }}
    .manual-source-tools input {{ flex:1 1 auto; min-width:0; }}
    .manual-source-warning {{ margin:10px 20px 0; border:1px solid #f3cf8f; border-radius:12px; padding:10px 12px; color:#8a4b00; background:#fff8e8; font-size:12px; line-height:1.5; }}
    .undo-confirm-copy {{ display:grid; gap:8px; padding:16px 18px; }}
    .undo-confirm-copy strong {{ color:#0c244d; font-size:15px; line-height:1.45; overflow-wrap:anywhere; }}
    .undo-confirm-copy span {{ color:#64748b; font-size:12px; line-height:1.5; }}
    #lite-undo-confirm-status {{ max-width:none; border-radius:6px; padding:8px 10px; font-weight:500; overflow-wrap:anywhere; white-space:pre-wrap; }}
    body.has-dirty-lite-form .job-status {{ color:#b15d00; }}
    body.has-dirty-lite-form .job-status.success {{ color:#087443; }}
    body.has-dirty-lite-form .job-status.failed {{ color:#b42318; }}
    .empty {{ border:1px dashed #cbdaf0; border-radius:16px; padding:18px; color:#64748b; text-align:center; background:#f8fbff; }}
    @keyframes liteSpin {{ to {{ transform:rotate(360deg); }} }}
    @media (prefers-reduced-motion: reduce) {{ *, *::before, *::after {{ transition:none !important; animation:none !important; scroll-behavior:auto !important; }} .btn.is-busy::after,.btn[aria-busy="true"]::after,.refresh-menu button[aria-busy="true"]::after,.workspace-loading-spinner,.lite-loading-state::before,.panel.loading::before {{ animation:liteSpin 1.2s linear infinite !important; }} }}
    @media (max-width: 1180px) {{ .workspace,.summary,.lite-tools,.workbench-guide {{ grid-template-columns:1fr; }} .task-inbox {{ position:relative; top:auto; max-height:none; grid-template-columns:1fr; overflow:visible; }} .inbox-head {{ grid-column:auto; grid-template-columns:1fr; }} .inbox-section .list {{ max-height:42vh; }} .toolbar {{ flex-wrap:wrap; }} .notice-detail-drawer {{ width:min(1000px,calc(100vw - 28px)); }} .notice-bind-action {{ display:none !important; }} .notice-row-wrap.can-bind-manual .notice-row {{ padding-bottom:8px; }} }}
    @media (max-width: 900px) {{
      .topbar {{ min-height:auto; padding:18px 20px; flex-direction:column; align-items:stretch; gap:16px; }}
      .brand {{ gap:14px; align-items:flex-start; }}
      .brand h1 {{ font-size:24px; line-height:1.2; }}
      .brand-logo {{ width:108px; height:42px; padding-right:16px; }}
      .top-actions {{ justify-content:flex-start; }}
      .scope-switch {{ flex:1 1 180px; justify-content:space-between; }}
      .top-actions .top-link,.top-actions .exit {{ flex:1 1 120px; }}
      .shell {{ padding:14px 14px 28px; }}
      .status {{ border-radius:18px; }}
      .summary {{ grid-template-columns:repeat(2,minmax(0,1fr)); }}
      .toolbar form {{ width:100%; margin-left:0; flex-wrap:wrap; }}
      .toolbar input,.toolbar select {{ min-width:0; flex:1 1 180px; }}
      .manual-picker,.refresh-picker {{ flex:1 1 150px; }}
      .manual-picker > .btn,.refresh-picker > .btn {{ width:100%; }}
      .manual-menu,.refresh-menu {{ left:0; right:auto; max-width:calc(100vw - 32px); }}
      .form-grid {{ grid-template-columns:1fr; }}
      .site-photo-upload {{ grid-template-columns:64px minmax(0,1fr); }}
      .detail-head {{ grid-template-columns:1fr; }}
      label:has(textarea), label:nth-last-child(1) {{ grid-column:auto; }}
      .form-actions {{ flex-wrap:wrap; }}
      .form-actions .btn {{ flex:1 1 140px; }}
      .notice-detail-drawer {{ width:100%; border-radius:0; }}
      .notice-drawer-head {{ min-height:64px; padding:10px 14px; }}
      .notice-drawer-title h2 {{ font-size:16px; }}
      .notice-drawer-body {{ padding:10px 12px 18px; }}
    }}
    @media (max-width: 820px) {{
      .polling-loop-add,.polling-repeat-remove {{ min-height:44px; }}
      .polling-repeat-remove {{ min-width:44px; flex-basis:44px; }}
      .polling-sop-attachment > a {{ min-height:44px; display:flex; align-items:center; min-width:0; overflow-wrap:anywhere; }}
      .type-tab,.btn,.toolbar select,.toolbar input,.refresh-menu button,.scope-select {{ min-height:44px !important; }}
      input:not([type="checkbox"]):not([type="radio"]):not([type="file"]),select {{ min-height:44px !important; }}
    }}
    @media (max-width: 640px) {{
      .topbar {{ gap:12px; padding:14px; }}
      .brand {{ align-items:center; gap:11px; }}
      .brand-logo {{ width:92px; height:38px; padding-right:12px; }}
      .brand h1 {{ font-size:20px; }}
      .brand p {{ margin-top:3px; font-size:12px; }}
      .top-actions {{ display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:8px; }}
      .scope-switch {{ grid-column:1/-1; min-width:0; min-height:44px; }}
      .scope-select {{ min-height:44px; }}
      .top-actions .top-link,.top-actions .exit {{ min-height:44px; }}
      .shell {{ padding:10px 10px 24px; }}
      .summary {{ grid-template-columns:repeat(4,minmax(0,1fr)); gap:6px; }}
      .summary article {{ min-width:0; padding:7px 8px; border-radius:12px; }}
      .summary article::before {{ left:8px; top:11px; width:7px; height:7px; border-radius:3px; }}
      .summary strong {{ padding-left:11px; white-space:nowrap; }}
      .summary b {{ margin-top:4px; font-size:22px; overflow-wrap:anywhere; }}
      .toolbar {{ gap:6px; padding:6px; }}
      .type-tabs {{ width:100%; display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:6px; }}
      .type-tab {{ min-width:0; padding:6px 4px; gap:4px; flex-wrap:wrap; justify-content:center; font-size:12px; }}
      .type-tab > span:first-child {{ white-space:nowrap; }}
      .type-counts {{ max-width:100%; gap:2px; padding-inline:3px; flex-wrap:wrap; }}
      .type-count {{ min-width:14px; height:auto; min-height:17px; padding-inline:2px; overflow-wrap:anywhere; }}
      .toolbar form {{ min-width:0; display:grid; grid-template-columns:minmax(0,1fr) minmax(0,1fr) auto; gap:6px; }}
      .toolbar form #lite-search-input {{ grid-column:1/-1; grid-row:1; }}
      .toolbar form #lite-month-select {{ grid-column:1; grid-row:2; }}
      .toolbar form #lite-specialty-select {{ grid-column:2; grid-row:2; }}
      .toolbar form select {{ width:100%; max-width:none; padding-left:10px; }}
      .toolbar form > .btn {{ grid-column:3; grid-row:2; padding-inline:12px; white-space:nowrap; }}
      .manual-menu,.refresh-menu {{ top:auto; bottom:calc(100% + 6px); }}
      .refresh-menu {{ right:0; left:auto; }}
      .polling-sop-dialog {{ width:100%; max-height:calc(100dvh - 12px); }}
      .end-check-backdrop {{ padding:6px; }}
      .target-candidate-dialog {{ width:100%; height:calc(100dvh - 12px); max-height:calc(100dvh - 12px); border-radius:16px; }}
      .target-candidate-list {{ padding:12px; }}
      .target-candidate-row strong,.target-candidate-row span,.target-candidate-row small {{ min-width:0; overflow-wrap:anywhere; }}
      .manual-source-tools {{ padding:10px 12px 0; }}
      .end-check-actions {{ flex-wrap:wrap; }}
      .end-check-actions .btn {{ flex:1 1 120px; }}
    }}
  </style>
</head>
<body data-usage-module="notices" data-usage-access="member" data-usage-page="{work_type if work_type in ('maintenance', 'change', 'repair', 'polling', 'adjust', 'power', 'event') else 'main'}">
  <script type="module" referrerpolicy="no-referrer" src="/assets/usage-pages.js"></script>
  <header id="page-navigation" class="topbar">
    <div class="page-header-fade" aria-hidden="true"></div>
    <div id="page-back-slot"><a class="vnet-back-button" id="lite-back-link" href="{_e(back_url)}" aria-label="返回" title="返回"><span aria-hidden="true">&#8592;</span>返回</a></div>
    <div class="brand">
      <img class="brand-logo" src="/assets/vnet-logo.png" alt="世纪互联官方标识">
      <div><h1>南通基地-运维灯塔工作台</h1><!--LITE_FRAGMENT:subtitle:START--><p id="lite-workbench-subtitle">{_e(WORK_TYPE_FILTER_LABELS.get(view_work, '通告'))} · 工作台</p><!--LITE_FRAGMENT:subtitle:END--></div>
    </div>
    <nav class="top-actions">
      <label class="scope-switch"><b class="scope-icon" aria-hidden="true">楼</b><span>当前楼栋</span><select class="scope-select" id="lite-scope-select" aria-label="切换楼栋">{scope_select}</select></label>
      {engineer_link}
      {change_confirmation_button}
      <a class="exit" href="/api/auth/logout" aria-label="退出登录">退出</a>
    </nav>
  </header>
  <main class="shell">
    <!--LITE_FRAGMENT:summary:START--><section class="summary">
      <article><strong>已发起</strong><b>{_e(stats.get('started') or 0)}</b></article>
      <article><strong>有更新</strong><b>{_e(stats.get('updated') or 0)}</b></article>
      <article><strong>已结束</strong><b>{_e(stats.get('ended') or 0)}</b></article>
      <article><strong>进行中</strong><b>{_e(len(ongoing))}</b></article>
    </section><!--LITE_FRAGMENT:summary:END-->
    <!--LITE_FRAGMENT:toolbar:START--><section class="toolbar">
      <div class="type-tabs">{type_tabs}</div>
      <a class="btn primary" data-notice-history href="{_e(_query_url('/', view='notice_history', scope=scope, work_type=view_work, frontend='legacy'))}" aria-haspopup="dialog">历史通告</a>
      <div class="manual-picker" id="manual-picker">
        <button class="btn ghost" id="manual-open" type="button" aria-expanded="false" aria-controls="manual-menu">纯手填</button>
        <div class="manual-menu" id="manual-menu">
          {''.join(f'<a href="{_e(_manual_url(scope, key, selected_month))}">{_e(label)}</a>' for key, label in WORK_TYPE_LABELS.items() if key in module_grants)}
        </div>
      </div>
      <div class="refresh-picker" id="refresh-picker">
        <button class="btn ghost" id="refresh-open" type="button" aria-expanded="false" aria-controls="refresh-menu">刷新数据</button>
        <div class="refresh-menu" id="refresh-menu">
          <div class="refresh-menu-head"><strong>刷新数据</strong><span>{_e(source_loaded_text)}</span></div>
          <button id="lite-refresh-page" type="button">刷新本页</button>
          <button id="lite-refresh-maintenance" type="button">刷新维保</button>
          <button id="lite-refresh-repair" type="button">刷新检修</button>
          <button id="lite-refresh-change" type="button">刷新变更</button>
        </div>
      </div>
      <form method="get" action="/workbench-lite">
        <input type="hidden" name="scope" value="{_e(scope)}">
        <input type="hidden" name="work_type" value="{_e(view_work)}">
        <label class="visually-hidden" for="lite-month-select">筛选月份</label>
        <select id="lite-month-select" name="month" aria-label="筛选月份">
          {''.join(f'<option value="{_e(item)}"{" selected" if item == selected_month else ""}>{_e(item)}</option>' for item in month_options)}
        </select>
        <label class="visually-hidden" for="lite-search-input">搜索标题、楼栋、专业</label>
        <input id="lite-search-input" name="search" value="{_e(search)}" placeholder="搜索标题、楼栋、专业">
        <label class="visually-hidden" for="lite-specialty-select">筛选专业</label>
        <select id="lite-specialty-select" name="specialty" aria-label="筛选专业">
          <option value="">全部专业</option>
          {''.join(f'<option value="{_e(item)}"{" selected" if item == specialty else ""}>{_e(item)}</option>' for item in SPECIALTY_OPTIONS)}
        </select>
        <button class="btn primary" type="submit">筛选</button>
      </form>
    </section><!--LITE_FRAGMENT:toolbar:END-->
    <section class="workbench-guide" aria-label="通告办理步骤" hidden></section>
    <!--LITE_FRAGMENT:workspace:START--><section class="workspace">
      <aside class="task-inbox panel" aria-label="通告处理">
        <div class="inbox-head">
          <h2 class="inbox-title"><span>通告处理</span>{polling_sop_button}</h2>
          <div class="inbox-summary" aria-label="任务数量">
            <span>计划通告 <b>{_e(current_pending_count)}</b></span>
            <span>未结束 <b data-inbox-ongoing-count>{_e(current_ongoing_count)}</b></span>
          </div>
        </div>
        <section class="inbox-section pending-inbox-panel">
          <h3><span>计划通告列表</span><b>{_e(current_pending_count)}</b></h3>
          <div class="list">{_record_rows(visible_records, ongoing_items=ongoing, scope=scope, work_type=view_work, month=selected_month, search=search, specialty=specialty, selected_id=selected_record_id, pending_page=pending_page_num, ongoing_page=ongoing_page_num)}</div>
          {pending_pager}
        </section>
        <section class="inbox-section ongoing-inbox-panel" data-ongoing-panel>
          <h3><span>未结束通告</span><b class="panel-count">{_e(current_ongoing_count)}</b></h3>
          <div class="list">{_ongoing_rows(visible_ongoing, scope=scope, work_type=view_work, month=selected_month, selected_id=active_item_id, pending_page=pending_page_num, ongoing_page=ongoing_page_num)}</div>
          {ongoing_pager}
        </section>
        <details class="rail-fold attention"{' open' if attention_count else ''}><summary>待处理问题 <b class="panel-count">{_e(attention_count)}</b></summary><section class="rail-panel attention"><h2>待处理问题</h2><div class="attention-list">{attention_html}</div></section></details>
        <details class="rail-fold undo" id="lite-undo-fold" data-loaded="{'1' if undo_items else '0'}"><summary>近三天可回退 <b class="panel-count">{_e(undo_count)}</b></summary><section class="rail-panel undo"><h2>近三天可回退</h2><div class="undo-panel-list">{undo_html}</div></section></details>
      </aside>
      <!--LITE_FRAGMENT:detail:START--><div class="notice-detail-overlay{' open' if detail_drawer_open else ''}" id="lite-notice-detail-overlay" data-work-type="{_e(detail_work)}" data-open-on-load="{'1' if detail_drawer_open else '0'}" aria-hidden="{'false' if detail_drawer_open else 'true'}">
        <section class="panel detail-panel notice-detail-drawer" id="detail-panel" role="dialog" aria-modal="{'true' if detail_work == 'event' else 'false'}" aria-labelledby="lite-notice-drawer-title" tabindex="-1">
          <header class="notice-drawer-head">
            <div class="notice-drawer-title">
              <span>当前通告</span>
              <h2 id="lite-notice-drawer-title">{_e(drawer_title)}</h2>
            </div>
            <button class="notice-drawer-close" id="lite-notice-drawer-close" type="button" aria-label="关闭当前通告">×</button>
          </header>
          <div class="notice-drawer-body">
            <section class="paste-drawer{' open' if parsed_draft else ''}">
              <button class="paste-drawer-toggle" id="lite-paste-toggle" type="button" aria-expanded="{'true' if parsed_draft else 'false'}" aria-controls="lite-paste-content">解析粘贴通告</button>
              <div class="paste-drawer-content" id="lite-paste-content"{'' if parsed_draft else ' hidden'}>
                <form method="post" action="/workbench-lite/parse">
                  <input type="hidden" name="scope" value="{_e(scope)}">
                  <input type="hidden" name="work_type" value="{_e(view_work)}">
                  <input type="hidden" name="month" value="{_e(selected_month)}">
                  <textarea name="paste_text" placeholder="粘贴完整通告文本">{_e(paste_text)}</textarea>
                  <button class="btn primary" type="submit">解析到当前通告</button>
                </form>
              </div>
            </section>
            {detail_form}
            <section id="lite-alert-tags" class="notice-alert-tags" aria-live="polite" hidden></section>
          </div>
        </section>
      </div><!--LITE_FRAGMENT:detail:END-->
    </section><!--LITE_FRAGMENT:workspace:END-->
  </main>
  <div class="end-check-backdrop" id="lite-polling-sop-modal" hidden>
    <section class="end-check-dialog polling-sop-dialog" role="dialog" aria-modal="true" aria-labelledby="lite-polling-sop-title">
      <header class="end-check-head"><span>工单 SOP</span><strong id="lite-polling-sop-title">SOP 管理</strong><button class="end-check-close" type="button" data-dialog-dismiss="#lite-polling-sop-close" aria-label="关闭 SOP 管理" title="关闭">×</button></header>
      <div class="polling-sop-body"><aside class="polling-sop-list" id="lite-polling-sop-list"></aside><section class="polling-sop-editor" id="lite-polling-sop-editor"></section></div>
      <footer class="end-check-actions"><span class="job-status" id="lite-polling-sop-feedback" aria-live="polite" hidden></span><button class="btn ghost" type="button" id="lite-polling-sop-refresh" title="补传本地独有 SOP，并从多维表同步最新内容">同步多维</button><button class="btn ghost" type="button" id="lite-polling-sop-new">新增 SOP</button><button class="btn primary" type="button" id="lite-polling-sop-close">关闭</button></footer>
    </section>
  </div>
  <div class="end-check-backdrop" id="lite-polling-sop-delete-confirm" hidden>
    <section class="end-check-dialog" role="alertdialog" aria-modal="true" aria-labelledby="lite-polling-sop-delete-title">
      <header class="end-check-head"><span>删除工单 SOP</span><strong id="lite-polling-sop-delete-title">确认删除这份 SOP</strong><button class="end-check-close" type="button" data-dialog-dismiss="#lite-polling-sop-delete-cancel" aria-label="关闭删除确认" title="关闭">×</button></header>
      <div class="undo-confirm-copy"><strong id="lite-polling-sop-delete-name"></strong><span>将同时删除本机保存的步骤和附件。已经生成的工单不受影响，此操作不可撤销。</span><span id="lite-polling-sop-delete-error" class="action-reason blocked" hidden></span></div>
      <footer class="end-check-actions"><button class="btn ghost" type="button" id="lite-polling-sop-delete-cancel">取消</button><button class="btn danger" type="button" id="lite-polling-sop-delete-apply">确认删除 SOP</button></footer>
    </section>
  </div>
  <div class="end-check-backdrop" id="lite-polling-sop-type-confirm" hidden inert>
    <section class="end-check-dialog" role="alertdialog" aria-modal="true" aria-labelledby="lite-polling-sop-type-title" aria-describedby="lite-polling-sop-type-copy">
      <header class="end-check-head"><span>转换工单 SOP</span><strong id="lite-polling-sop-type-title">确认转换适用类型</strong><button class="end-check-close" type="button" data-dialog-dismiss="#lite-polling-sop-type-cancel" aria-label="关闭转换确认" title="关闭">×</button></header>
      <div class="undo-confirm-copy" id="lite-polling-sop-type-copy"><strong id="lite-polling-sop-type-summary"></strong><span>当前步骤修改将一起保存，已上传附件保持不变；已经生成的工单继续使用原快照。</span><span id="lite-polling-sop-type-error" class="action-reason blocked" hidden></span></div>
      <footer class="end-check-actions"><button class="btn ghost" type="button" id="lite-polling-sop-type-cancel">取消</button><button class="btn primary" type="button" id="lite-polling-sop-type-apply">转换并保存</button></footer>
    </section>
  </div>
  <div class="end-check-backdrop" id="lite-change-confirmations" hidden>
    <section class="end-check-dialog change-confirmation-dialog" role="dialog" aria-modal="true" aria-labelledby="lite-change-confirmation-title">
      <header class="end-check-head">
        <span>阿里截图确认</span>
        <strong id="lite-change-confirmation-title">阿里截图与H楼确认</strong>
        <button class="end-check-close" type="button" data-dialog-dismiss="#lite-change-confirmation-close" aria-label="关闭阿里截图确认" title="关闭">×</button>
      </header>
      <div class="change-confirmation-summary">
        <button type="button" data-change-confirmation-filter="missing_screenshot"><span>待上传截图</span><b id="lite-change-missing-count">-</b></button>
        <button type="button" data-change-confirmation-filter="awaiting_confirmation"><span>待H楼确认</span><b id="lite-change-awaiting-count">-</b></button>
        <button type="button" data-change-confirmation-filter="all"><span>全部未结束</span><b id="lite-change-all-count">-</b></button>
      </div>
      <div class="change-confirmation-list" id="lite-change-confirmation-list" aria-live="polite"><div class="empty compact">正在加载...</div></div>
      <footer class="end-check-actions">
        <button class="btn ghost" type="button" id="lite-change-confirmation-refresh">刷新</button>
        <button class="btn primary" type="button" id="lite-change-confirmation-close">关闭</button>
      </footer>
    </section>
  </div>
  <div class="end-check-backdrop" id="lite-change-screenshot-preview" hidden>
    <section class="end-check-dialog change-confirmation-preview-dialog" role="dialog" aria-modal="true" aria-labelledby="lite-change-screenshot-preview-title">
      <header class="end-check-head"><span>图片预览</span><strong id="lite-change-screenshot-preview-title">查看原图</strong><button class="end-check-close" type="button" data-dialog-dismiss="#lite-change-screenshot-preview-close" aria-label="关闭图片预览" title="关闭">×</button></header>
      <div class="change-confirmation-preview-body"><img id="lite-change-screenshot-preview-image" alt="阿里确认截图原图"></div>
      <footer class="end-check-actions"><button class="btn primary" type="button" id="lite-change-screenshot-preview-close">关闭</button></footer>
    </section>
  </div>
  <dialog class="end-check-dialog convergence-dialog" id="lite-convergence-confirm" role="alertdialog" aria-labelledby="lite-convergence-title" aria-describedby="lite-convergence-list">
    <header class="end-check-head"><span>发送前核对 · 当前尚未发送</span><strong id="lite-convergence-title">计划收敛核对待确认</strong></header>
    <ul class="end-check-list" id="lite-convergence-list"></ul>
    <footer class="end-check-actions"><button class="btn ghost" type="button" id="lite-convergence-cancel">返回核对</button><button class="btn primary" type="button" id="lite-convergence-send">仍然发送</button></footer>
  </dialog>
  <div class="end-check-backdrop" id="lite-end-check" hidden>
    <section class="end-check-dialog" role="dialog" aria-modal="true" aria-labelledby="lite-end-check-title">
      <header class="end-check-head">
        <span>结束前检查</span>
        <strong id="lite-end-check-title">确认发送结束通告</strong>
        <button class="end-check-close" type="button" data-dialog-dismiss="#lite-end-check-cancel" aria-label="关闭结束确认" title="关闭">×</button>
      </header>
      <ul class="end-check-list" id="lite-end-check-list"></ul>
      <footer class="end-check-actions">
        <button class="btn ghost" type="button" id="lite-end-check-cancel">返回修改</button>
        <button class="btn danger" type="button" id="lite-end-check-confirm">确认发送结束</button>
      </footer>
    </section>
  </div>
  <div class="end-check-backdrop" id="lite-target-candidates" hidden>
    <section class="end-check-dialog target-candidate-dialog" role="dialog" aria-modal="true" aria-labelledby="lite-target-candidates-title">
      <header class="end-check-head">
        <span>目标多维关系</span>
        <strong id="lite-target-candidates-title">选择对应目标记录</strong>
        <button class="end-check-close" type="button" data-dialog-dismiss="#lite-target-candidates-cancel" aria-label="关闭目标记录选择" title="关闭">×</button>
      </header>
      <div class="target-candidate-list" id="lite-target-candidate-list"></div>
      <footer class="end-check-actions">
        <button class="btn ghost" type="button" id="lite-target-candidates-cancel">取消</button>
        <button class="btn primary" type="button" id="lite-target-candidates-confirm" disabled>确认绑定</button>
      </footer>
    </section>
  </div>
  <div class="end-check-backdrop" id="lite-manual-source-candidates" hidden>
    <section class="end-check-dialog target-candidate-dialog" role="dialog" aria-modal="true" aria-labelledby="lite-manual-source-title">
      <header class="end-check-head">
        <span>计划通告关联</span>
        <strong id="lite-manual-source-title">选择要绑定的计划通告</strong>
        <button class="end-check-close" type="button" data-dialog-dismiss="#lite-manual-source-cancel" aria-label="关闭计划通告关联" title="关闭">×</button>
      </header>
      <div class="manual-source-tools">
        <input id="lite-manual-source-search" type="search" placeholder="搜索名称、楼栋或专业" autocomplete="off">
      </div>
      <p class="manual-source-warning" id="lite-manual-source-warning" hidden></p>
      <div class="target-candidate-list" id="lite-manual-source-list"></div>
      <footer class="end-check-actions">
        <button class="btn ghost" type="button" id="lite-manual-source-cancel">取消</button>
        <button class="btn danger-ghost" type="button" id="lite-manual-source-unbound-confirm" hidden>确认不绑定并发送</button>
        <button class="btn primary" type="button" id="lite-manual-source-confirm" disabled>确认绑定</button>
      </footer>
    </section>
  </div>
  <div class="end-check-backdrop" id="lite-repair-event-candidates" hidden>
    <section class="end-check-dialog target-candidate-dialog repair-event-candidate-dialog" role="dialog" aria-modal="true" aria-labelledby="lite-repair-event-title">
      <header class="end-check-head">
        <span>事件转检修</span>
        <strong id="lite-repair-event-title">选择对应事件</strong>
        <button class="end-check-close" type="button" data-dialog-dismiss="#lite-repair-event-cancel" aria-label="关闭事件选择" title="关闭">×</button>
      </header>
      <div class="manual-source-tools">
        <input id="lite-repair-event-search" type="search" placeholder="搜索事件、维修项目、楼栋或专业" autocomplete="off">
      </div>
      <div class="target-candidate-list" id="lite-repair-event-list"></div>
      <footer class="end-check-actions">
        <button class="btn ghost" type="button" id="lite-repair-event-cancel">取消</button>
        <button class="btn primary" type="button" id="lite-repair-event-confirm" disabled>保存关联并填入</button>
      </footer>
    </section>
  </div>
  <div class="end-check-backdrop" id="lite-undo-confirm" hidden>
    <section class="end-check-dialog" role="dialog" aria-modal="true" aria-labelledby="lite-undo-confirm-title">
      <header class="end-check-head">
        <span>回退确认</span>
        <strong id="lite-undo-confirm-title">确认回退这条通告</strong>
        <button class="end-check-close" type="button" data-dialog-dismiss="#lite-undo-confirm-cancel" aria-label="关闭回退确认" title="关闭">×</button>
      </header>
      <div class="undo-confirm-copy">
        <strong id="lite-undo-confirm-name"></strong>
        <span id="lite-undo-confirm-meta"></span>
        <span id="lite-undo-confirm-status" class="action-reason" role="status" aria-live="polite" hidden></span>
      </div>
      <footer class="end-check-actions">
        <button class="btn ghost" type="button" id="lite-undo-confirm-cancel">取消</button>
        <button class="btn danger" type="button" id="lite-undo-confirm-apply">确认回退</button>
      </footer>
    </section>
  </div>
  <div class="end-check-backdrop" id="lite-event-wait-dialog" hidden>
    <section class="end-check-dialog" role="dialog" aria-modal="true" aria-labelledby="lite-event-wait-title">
      <header class="end-check-head"><strong id="lite-event-wait-title">事件优先：通告已排队</strong></header>
      <div class="undo-confirm-copy" id="lite-event-wait-copy" style="white-space:pre-line;max-height:60vh;overflow:auto"></div>
      <footer class="end-check-actions"><button class="btn primary" type="button" id="lite-event-wait-close">知道了，保留排队</button></footer>
    </section>
  </div>
  <script>
    const initialScope = {_json_dumps(scope)};
    const liteIsAdmin = {_json_dumps(bool(is_admin_session))};
    const liteAssistantFrame = window.parent !== window && new URLSearchParams(location.search).get('_assistant_frame') === '1';
    function setLiteLocation(value, replace = false) {{
      const url = new URL(value, location.origin);
      if (liteAssistantFrame) url.searchParams.set('_assistant_frame', '1');
      history[replace || liteAssistantFrame ? 'replaceState' : 'pushState']({{ lite: true }}, '', url.pathname + url.search + url.hash);
      if (liteAssistantFrame) {{
        url.searchParams.delete('_assistant_frame'); url.searchParams.delete('_frame_retry');
        window.parent.postMessage({{ type: 'clipflow:workbench-location', url: url.pathname + url.search + url.hash, replace }}, location.origin);
      }}
    }}
    function litePageNavigate(value) {{
      const url = new URL(value, location.origin);
      if (liteAssistantFrame && url.origin === location.origin) {{
        if (url.pathname.startsWith('/api/auth/')) {{ window.top.location.assign(url.href); return; }}
        if (url.pathname.replace(/\\/$/, '') === '/workbench-lite') {{
          url.searchParams.set('_assistant_frame', '1');
          location.replace(url.href); return;
        }} else {{
          window.parent.postMessage({{ type: 'clipflow:workbench-navigate', url: url.pathname + url.search + url.hash }}, location.origin);
          return;
        }}
      }}
      location.assign(url.href);
    }}
    document.addEventListener('click', async event => {{
      const link = event.target instanceof Element ? event.target.closest('a[data-notice-history]') : null;
      if (!link || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey || event.button !== 0 || link.target === '_blank') return;
      const url = new URL(link.href, location.origin);
      if (url.origin !== location.origin || url.pathname !== '/' || url.searchParams.get('view') !== 'notice_history') return;
      event.preventDefault(); event.stopImmediatePropagation();
      if (liteAssistantFrame) {{
        window.parent.postMessage({{ type: 'clipflow:notice-history', url: url.pathname + url.search }}, location.origin);
      }} else if (await prepareLiteNavigation()) litePageNavigate(url.href);
    }}, true);
    if (liteAssistantFrame) {{
      let pointerFrame = 0, latestPointer = null;
      document.addEventListener('pointermove', event => {{
        if (event.pointerType === 'touch') return;
        latestPointer = {{ x: event.clientX, y: event.clientY }};
        if (!pointerFrame) pointerFrame = requestAnimationFrame(() => {{
          pointerFrame = 0;
          window.parent.postMessage({{ type: 'clipflow:workbench-pointer', ...latestPointer }}, location.origin);
        }});
      }}, {{ passive: true }});
      document.addEventListener('click', async event => {{
        const link = event.target instanceof Element ? event.target.closest('a[href]') : null;
        if (!link || event.ctrlKey || event.metaKey || event.shiftKey || event.button !== 0 || link.target === '_blank' || link.hasAttribute('download')) return;
        const url = new URL(link.href, location.origin);
        if (url.origin !== location.origin || url.pathname.replace(/\\/$/, '') === '/workbench-lite' || url.pathname.startsWith('/api/') || url.pathname.startsWith('/polling-work-order')) return;
        event.preventDefault(); event.stopImmediatePropagation();
        if (await prepareLiteNavigation()) litePageNavigate(url.href);
      }}, true);
    }}
    let liteFormDirty = false;
    let liteDraftRestoring = false;
    let liteDraftContextKey = '';
    let liteDraftRevision = 0;
    let liteDraftSavedRevision = 0;
    let liteDraftServerVersion = 0;
    let liteDraftSavePromise = null;
    let litePollingSops = [];
    const litePollingSopCache = new Map();
    let litePollingPeopleLoadedAt = 0;
    let litePollingPeopleLoadPromise = null;
    let litePollingSopOpenSequence = 0;
    let litePollingSopRefreshing = false;
    let litePollingSopMode = 'manage';
    let litePollingEditingSop = null;
    let litePollingSelectedSop = null;
    let litePollingPeople = [];
    let litePollingSelection = null;
    let litePollingPendingSopFiles = [];
    let litePollingSopDeleteTarget = null;
    let litePollingSopDeleteReturnFocus = null;
    let litePollingSopTypeChange = null;
    let litePollingSopTypeReturnFocus = null;
    const litePollingUnits = ['1#','2#','3#','4#','5#','6#'];
    const liteAdjustCoolingModes = Object.freeze([['1#','停机状态'],['2#','板换模式'],['3#','预冷模式'],['4#','制冷模式']]);
    const litePollingSopTypeLabels = Object.freeze({{maintenance:'维保',polling:'轮巡',adjust:'调整'}});
    const litePollingSopScopes = new Set(['110','A','B','C','D','E','H']);
    function pollingSopScope() {{ const scope=String(getCurrentScope()||'').toUpperCase();return litePollingSopScopes.has(scope)?scope:''; }}
    function pollingCurrentSopWorkType() {{ return ['maintenance','adjust'].includes(currentViewWorkType())?currentViewWorkType():'polling'; }}
    function pollingSopWorkType() {{const editing=String(litePollingEditingSop?.work_type||'');return litePollingSopMode==='manage'&&['maintenance','adjust','polling'].includes(editing)?editing:pollingCurrentSopWorkType();}}
    function pollingSopLabel() {{ return ({{maintenance:'维保',adjust:'设备调整',polling:'轮巡'}})[pollingSopWorkType()]; }}
    function pollingSopRunLabel() {{ return pollingSopLabel()+'作业'; }}
    async function copyPollingWorkOrderLink(button) {{
      const link=String(button.getAttribute('data-polling-copy-link')||'').trim();
      if(!link)throw new Error('工单链接尚未生成，请刷新后重试');
      let copied=false;
      try{{if(navigator.clipboard?.writeText){{await navigator.clipboard.writeText(link);copied=true}}}}catch{{}}
      if(!copied){{
        const active=document.activeElement,input=document.createElement('textarea');
        input.value=link;input.readOnly=true;input.setAttribute('aria-label','待复制工单链接');
        input.style.cssText='position:fixed;left:0;top:0;width:1px;height:1px;opacity:0;pointer-events:none';
        document.body.append(input);
        try{{input.focus({{preventScroll:true}});input.select();copied=document.execCommand('copy')}}catch{{}}
        finally{{input.remove();active?.focus?.({{preventScroll:true}})}}
      }}
      const container=button.closest('.polling-work-order-status')||button.parentElement;
      let manual=container.querySelector('[data-polling-manual-copy]');
      if(copied){{manual?.remove();setLiteStatus('工单链接已复制');return}}
      if(!manual){{
        manual=document.createElement('input');manual.type='text';manual.readOnly=true;
        manual.setAttribute('data-polling-manual-copy','');manual.setAttribute('aria-label','工单链接，按 Ctrl+C 复制');
        manual.style.cssText='display:block;width:100%;margin-top:8px';container.append(manual);
      }}
      manual.value=link;manual.focus({{preventScroll:true}});manual.select();
      setLiteStatus('链接已选中，请按 Ctrl+C 复制');
    }}
    async function pollingApi(url, options = {{}}) {{
      const response = await fetch(url, {{ credentials:'same-origin', ...options }});
      const data = await response.json().catch(() => ({{}}));
      if (handleLiteAuthRequired(response, data)) throw new Error('登录已过期');
      if (!response.ok || data.ok === false) throw new Error(data.error || 'SOP 操作失败');
      if(String(options.method||'GET').toUpperCase()!=='GET'&&String(url).startsWith('/api/polling-sops'))litePollingSopCache.clear();
      return data.data || data;
    }}
    async function loadPollingSops(force=false) {{
      const scope=pollingSopScope();
      if(!scope)throw new Error('请先切换到具体楼栋，再填写或选择 SOP 步骤');
      const workType=pollingSopWorkType(),key=`${{scope}}:${{workType}}`,cached=litePollingSopCache.get(key);
      if(!force&&cached?.items&&Date.now()-cached.loadedAt<60000&&!cached.items.some(item=>item.cloud_sync_required&&item.cloud_sync_status==='pending')){{litePollingSops=cached.items;return litePollingSops}}
      if(!force&&cached?.promise){{const items=await cached.promise;if(`${{pollingSopScope()}}:${{pollingSopWorkType()}}`===key)litePollingSops=items;return items}}
      const promise=pollingApi(`/api/polling-sops?scope=${{encodeURIComponent(scope)}}&work_type=${{encodeURIComponent(workType)}}`).then(data=>Array.isArray(data.items)?data.items:[]);
      litePollingSopCache.set(key,{{items:cached?.items||null,loadedAt:cached?.loadedAt||0,promise}});
      try{{const items=await promise;if(litePollingSopCache.get(key)?.promise!==promise)return litePollingSopCache.get(key)?.items||items;litePollingSopCache.set(key,{{items,loadedAt:Date.now(),promise:null}});if(`${{pollingSopScope()}}:${{pollingSopWorkType()}}`===key)litePollingSops=items;return items}}
      catch(error){{if(litePollingSopCache.get(key)?.promise===promise)litePollingSopCache.delete(key);throw error}}
    }}
    function pollingSopModal() {{ return document.getElementById('lite-polling-sop-modal'); }}
    function closePollingSopModal() {{ litePollingSopOpenSequence+=1;closePollingSopTypeConfirm();const modal=pollingSopModal(); if(modal) modal.hidden=true; }}
    function setPollingSopFeedback(message,failed=false) {{const node=document.getElementById('lite-polling-sop-feedback');if(!node)return;node.textContent=String(message||'');node.hidden=!node.textContent;node.classList.toggle('failed',Boolean(failed))}}
    async function refreshPollingSopsFromCloud() {{
      if(litePollingSopRefreshing)return;
      const modal=pollingSopModal(),body=modal.querySelector('.polling-sop-body'),button=document.getElementById('lite-polling-sop-refresh'),newButton=document.getElementById('lite-polling-sop-new');
      if(body.querySelector('[aria-busy="true"]')){{setPollingSopFeedback('请等待当前 SOP 保存完成后再同步。',true);return}}
      const scope=pollingSopScope(),workType=pollingSopWorkType(),key=`${{scope}}:${{workType}}`,sequence=litePollingSopOpenSequence;
      const editing=litePollingEditingSop,original=litePollingSops.find(item=>item.sop_id===editing?.sop_id);
      const signature=sop=>JSON.stringify([sop?.name,sop?.work_type,sop?.steps,sop?.attachments]);
      const preserveDraft=Boolean(litePollingPendingSopFiles.length||!editing?.sop_id||!original||signature(editing)!==signature(original));
      litePollingSopRefreshing=true;setButtonBusy(button,true);button.textContent='同步中…';body.inert=true;newButton.disabled=true;
      setPollingSopFeedback(`正在同步本地与多维中的 ${{scope}}楼${{pollingSopLabel()}} SOP…`);
      const controller=new AbortController(),timer=window.setTimeout(()=>controller.abort(),120000);
      try{{
        const data=await pollingApi('/api/polling-sops/refresh',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{scope,work_type:workType}}),signal:controller.signal}});
        if(!Array.isArray(data.items))throw new Error('同步响应格式异常，请重试');
        litePollingSopCache.set(key,{{items:data.items,loadedAt:Date.now(),promise:null}});
        if(sequence!==litePollingSopOpenSequence||modal.hidden||key!==`${{pollingSopScope()}}:${{pollingSopWorkType()}}`)return;
        litePollingSops=data.items;
        if(litePollingSopMode==='manage'&&!preserveDraft){{litePollingEditingSop=structuredClone(data.items.find(item=>item.sop_id===editing.sop_id)||editing);renderPollingSopEditor()}}
        renderPollingSopList();
        const kept=litePollingSopMode==='manage'?preserveDraft:Boolean(litePollingSelectedSop);
        const uploaded=Number(data.uploaded_count||0),pending=Number(data.pending_upload_count||0);setPollingSopFeedback(`已从多维同步 ${{data.synced_count||0}} 份 SOP。${{uploaded?`已补传本地 ${{uploaded}} 份。`:''}}${{pending?`另有 ${{pending}} 份补传待重试。`:''}}${{kept?'当前输入已保留，重新选择 SOP 可载入最新步骤。':''}}`,pending>0);
      }}catch(error){{
        if(sequence===litePollingSopOpenSequence&&!modal.hidden)setPollingSopFeedback(controller.signal.aborted?'同步等待超时，当前输入已保留，可稍后重试。':`同步失败：${{error.message}}。当前输入已保留。`,true);
      }}finally{{window.clearTimeout(timer);litePollingSopRefreshing=false;setButtonBusy(button,false);button.textContent='同步多维';body.inert=false;newButton.disabled=false}}
    }}
    function openPollingSopDeleteConfirm(sop,trigger) {{litePollingSopDeleteTarget={{sop_id:String(sop?.sop_id||''),version:Number(sop?.version||0),name:String(sop?.name||'未命名 SOP')}};litePollingSopDeleteReturnFocus=trigger instanceof HTMLElement?trigger:null;const modal=document.getElementById('lite-polling-sop-delete-confirm'),name=document.getElementById('lite-polling-sop-delete-name'),error=document.getElementById('lite-polling-sop-delete-error'),apply=document.getElementById('lite-polling-sop-delete-apply');if(name)name.textContent=litePollingSopDeleteTarget.name;if(error){{error.textContent='';error.hidden=true}}if(modal)modal.hidden=false;if(apply)apply.focus()}}
    function closePollingSopDeleteConfirm() {{const modal=document.getElementById('lite-polling-sop-delete-confirm'),returnFocus=litePollingSopDeleteReturnFocus;if(modal)modal.hidden=true;litePollingSopDeleteTarget=null;litePollingSopDeleteReturnFocus=null;if(returnFocus?.isConnected)requestAnimationFrame(()=>returnFocus.focus())}}
    async function confirmPollingSopDelete(button) {{const target=litePollingSopDeleteTarget;if(!target)return;const error=document.getElementById('lite-polling-sop-delete-error');setButtonBusy(button,true);try{{await pollingApi(`/api/polling-sops/${{encodeURIComponent(target.sop_id)}}?expected_version=${{target.version}}`,{{method:'DELETE'}})}}catch(exc){{if(error){{error.textContent=exc.message||'删除 SOP 失败';error.hidden=false}}showLiteError(exc.message);setButtonBusy(button,false);return}}closePollingSopDeleteConfirm();litePollingPendingSopFiles=[];litePollingEditingSop=pollingNewDraft();litePollingSelectedSop=null;try{{await loadPollingSops();renderPollingSopList();renderPollingSopEditor();setPollingSopFeedback(`已删除：${{target.name}}`)}}catch(exc){{setPollingSopFeedback(`SOP 已删除，列表刷新失败：${{exc.message}}`,true)}}finally{{setButtonBusy(button,false)}}}}
    function pollingSopTypeIssue(sop,target) {{const tokens=pollingSopPlaceholderTokens(sop);if(target==='maintenance'&&tokens.size)return '维保 SOP 不能使用设备指向占位符，请先修改相关步骤。';if(target==='adjust'&&tokens.size&&!(tokens.size===1&&tokens.has('{{{{from}}}}')))return '调整 SOP 只能是不含占位符的普通调整，或仅使用 {{{{from}}}} 的制冷单元调整。';return ''}}
    async function browsePollingSopType(target) {{if(!Object.hasOwn(litePollingSopTypeLabels,target)||pollingSopWorkType()===target)return;const modal=pollingSopModal(),list=document.getElementById('lite-polling-sop-list'),sequence=++litePollingSopOpenSequence,loading=document.createElement('div');litePollingPendingSopFiles=[];litePollingEditingSop=pollingNewDraft(target);loading.className='empty lite-loading-state';loading.textContent=`正在读取${{litePollingSopTypeLabels[target]}} SOP…`;list.replaceChildren(loading);setPollingSopFeedback('');document.getElementById('lite-polling-sop-title').textContent=`${{pollingSopLabel()}} SOP步骤填写`;renderPollingSopEditor();requestAnimationFrame(()=>document.querySelector('#lite-polling-sop-editor .polling-sop-type-option[aria-pressed="true"]')?.focus());try{{await loadPollingSops();if(sequence!==litePollingSopOpenSequence||modal.hidden)return;renderPollingSopList()}}catch(error){{if(sequence!==litePollingSopOpenSequence||modal.hidden)return;setPollingSopFeedback(`SOP 列表加载失败：${{error.message}}`,true);const failed=document.createElement('div');failed.className='empty compact';failed.textContent='SOP 列表加载失败，请重试';list.replaceChildren(failed)}}}}
    function openPollingSopTypeConfirm(sop,target,trigger) {{if(!sop?.sop_id)return;if(litePollingPendingSopFiles.length){{setPollingSopFeedback('请先保存或移除待上传附件，再转换适用类型。',true);return}}const from=String(sop.work_type||'polling');if(from===target||!Object.hasOwn(litePollingSopTypeLabels,target))return;litePollingSopTypeChange={{sop_id:String(sop.sop_id),version:Number(sop.version||0),from,to:target,name:String(sop.name||'未命名 SOP')}};litePollingSopTypeReturnFocus=trigger instanceof HTMLElement?trigger:null;const parent=pollingSopModal(),modal=document.getElementById('lite-polling-sop-type-confirm'),summary=document.getElementById('lite-polling-sop-type-summary'),error=document.getElementById('lite-polling-sop-type-error'),apply=document.getElementById('lite-polling-sop-type-apply'),issue=pollingSopTypeIssue(sop,target);if(summary)summary.textContent=`${{litePollingSopTypeChange.name}}：${{litePollingSopTypeLabels[from]}} → ${{litePollingSopTypeLabels[target]}}`;if(error){{error.textContent=issue;error.hidden=!issue}}if(apply)apply.disabled=Boolean(issue);if(parent)parent.inert=true;if(modal){{modal.inert=false;modal.hidden=false}};(issue?document.getElementById('lite-polling-sop-type-cancel'):apply)?.focus()}}
    function closePollingSopTypeConfirm(restoreFocus=true) {{const parent=pollingSopModal(),modal=document.getElementById('lite-polling-sop-type-confirm'),returnFocus=litePollingSopTypeReturnFocus;if(modal?.contains(document.activeElement))document.activeElement.blur();if(modal){{modal.hidden=true;modal.inert=true}}if(parent)parent.inert=false;litePollingSopTypeChange=null;litePollingSopTypeReturnFocus=null;if(restoreFocus&&returnFocus?.isConnected)returnFocus.focus({{preventScroll:true}})}}
    async function confirmPollingSopTypeChange(button) {{const change=litePollingSopTypeChange,sop=litePollingEditingSop,error=document.getElementById('lite-polling-sop-type-error');if(!change||!sop||String(sop.sop_id)!==change.sop_id||Number(sop.version||0)!==change.version){{if(error){{error.textContent='SOP 已变化，请关闭后重新选择。';error.hidden=false}}return}}const issue=pollingSopTypeIssue(sop,change.to);if(issue){{if(error){{error.textContent=issue;error.hidden=false}}button.disabled=true;return}}setButtonBusy(button,true);try{{const body={{sop_id:sop.sop_id,work_type:change.to,...(change.to==='adjust'?{{adjust_sop_type:pollingAdjustSopType(sop)}}:{{}}),scope:pollingSopScope(),name:sop.name||'',expected_version:Number(sop.version||0),steps:sop.steps||[]}},saved=await pollingApi(`/api/polling-sops/${{encodeURIComponent(sop.sop_id)}}`,{{method:'PUT',headers:{{'Content-Type':'application/json'}},body:JSON.stringify(body)}});litePollingEditingSop=saved;document.getElementById('lite-polling-sop-title').textContent=`${{pollingSopLabel()}} SOP步骤填写`;closePollingSopTypeConfirm(false);let refreshError='';try{{await loadPollingSops()}}catch(exc){{refreshError=exc.message||'列表刷新失败';litePollingSops=[saved]}}renderPollingSopList();renderPollingSopEditor();requestAnimationFrame(()=>document.querySelector('#lite-polling-sop-editor .polling-sop-type-option[aria-pressed="true"]')?.focus());setPollingSopFeedback(`已将 ${{saved.name}} 从${{litePollingSopTypeLabels[change.from]}}转换为${{litePollingSopTypeLabels[change.to]}}。${{refreshError?`列表刷新失败：${{refreshError}}`:''}}`,Boolean(refreshError));setLiteStatus('SOP 适用类型已转换')}}catch(exc){{if(error){{error.textContent=exc.message||'SOP 类型转换失败';error.hidden=false}}setPollingSopFeedback(`转换失败：${{exc.message}}`,true)}}finally{{if(button.isConnected)setButtonBusy(button,false)}}}}
    function pollingPersonDisplay(person) {{
      return [person?.name,person?.position,person?.building,person?.shift,person?.employee_no].map(value=>String(value||'').trim()).filter(Boolean).join(' · ');
    }}
    function pollingSortedPeople(people) {{
      return [...(people||[])].sort((a,b)=>String(a.employee_no||'').localeCompare(String(b.employee_no||''),'zh-CN')||String(a.name||'').localeCompare(String(b.name||''),'zh-CN'));
    }}
    function pollingCurrentBuildingLabel() {{
      const scope=String(getCurrentScope()||'').toUpperCase();
      return ['A','B','C','D','E','H'].includes(scope)?`${{scope}}楼`:scope==='110'?'110站':'';
    }}
    function pollingShiftFromHour(hour) {{
      return Number(hour)>=9&&Number(hour)<18?'白':'夜';
    }}
    function pollingCurrentShift() {{
      let hour=new Date().getHours();try{{hour=Number(new Intl.DateTimeFormat('en-GB',{{timeZone:'Asia/Shanghai',hour:'2-digit',hourCycle:'h23'}}).format(new Date()))}}catch{{}}return pollingShiftFromHour(hour);
    }}
    async function loadPollingPeople() {{
      if(litePollingPeople.length&&Date.now()-litePollingPeopleLoadedAt<60000)return litePollingPeople;
      if(litePollingPeopleLoadPromise)return litePollingPeopleLoadPromise;
      litePollingPeopleLoadPromise=pollingApi('/api/signatures/people?limit=200').then(data=>{{const people=Array.isArray(data.people)?data.people:[];litePollingPeople=pollingSortedPeople([{{record_id:'h_duty_account',name:'H楼值班账号',employee_no:'',building:'H楼',position:'值班账号',shift:''}},...people.filter(person=>String(person.record_id||'')!=='h_duty_account')]);litePollingPeopleLoadedAt=Date.now();return litePollingPeople}});
      try{{return await litePollingPeopleLoadPromise}}finally{{litePollingPeopleLoadPromise=null}}
    }}
    function pollingDraftStepId() {{return 'step_'+Date.now().toString(36)+Math.random().toString(36).slice(2)}}
    function pollingNewDraft(workType=pollingSopWorkType()) {{ return {{sop_id:'',work_type:workType,scope:pollingSopScope(),name:'',version:0,steps:[{{step_id:pollingDraftStepId(),content:'',operator_required:true,reviewer_required:true,photo_required:true,time_limit_seconds:0,delay_reminder_minutes:0,repeat_rules:[]}}],attachments:[]}}; }}
    function pollingSopPlaceholderTokens(sop) {{const content=(sop?.steps||[]).map(step=>String(step.content||'')).join('\\n');return new Set(['{{{{other}}}}','{{{{from}}}}','{{{{to}}}}'].filter(token=>content.includes(token)))}}
    function pollingSopIsAdjustCooling(sop) {{if(['normal','cooling'].includes(sop?.adjust_sop_type))return sop.adjust_sop_type==='cooling';const tokens=pollingSopPlaceholderTokens(sop);return tokens.size===1&&tokens.has('{{{{from}}}}')}}
    function pollingAdjustSopType(sop) {{return sop?.adjust_sop_type||(pollingSopIsAdjustCooling(sop)?'cooling':'normal')}}
    function pollingAdjustModeLabel(code) {{return liteAdjustCoolingModes.find(item=>item[0]===String(code))?.[1]||''}}
    function pollingMergeSopAttachmentResult(draft,remote) {{
      const merged={{...(remote||{{}})}};
      merged.name=draft?.name??merged.name??'';
      merged.steps=draft?.steps??merged.steps??[];
      merged.adjust_sop_type=draft?.adjust_sop_type??remote?.adjust_sop_type;
      return merged;
    }}
    function pollingStepEditor(step,index) {{
      const node=document.createElement('article');node.className='polling-step-edit';
      const restoreStep=(focusSelector='')=>{{const editor=document.getElementById('lite-polling-sop-editor'),scroll=editor?.scrollTop||0;renderPollingSopEditor();if(editor)editor.scrollTop=scroll;if(focusSelector)editor?.querySelectorAll('.polling-step-edit')[index]?.querySelector(focusSelector)?.focus()}};
      const head=document.createElement('header'),title=document.createElement('strong'),limitLabel=document.createElement('label'),limitText=document.createElement('span'),limit=document.createElement('input'),remove=document.createElement('button');title.textContent=`步骤 ${{index+1}}`;limitLabel.className='polling-step-time';limitText.textContent='时间限制（秒）';limit.type='number';limit.min='0';limit.max='86400';limit.step='1';limit.value=String(Math.max(0,Number(step.time_limit_seconds||0)));limit.oninput=()=>step.time_limit_seconds=Math.max(0,Math.trunc(Number(limit.value||0)));limitLabel.append(limitText,limit);remove.type='button';remove.className='btn danger-ghost polling-step-remove';remove.textContent='删除步骤';remove.onclick=()=>{{const removedId=String(step.step_id||'');litePollingEditingSop.steps.splice(index,1);for(const item of litePollingEditingSop.steps)item.repeat_rules=(item.repeat_rules||[]).filter(rule=>rule.from_step_id!==removedId&&rule.to_step_id!==removedId);renderPollingSopEditor()}};head.append(title,limitLabel,remove);
      const textarea=document.createElement('textarea');textarea.value=String(step.content||'');textarea.placeholder=pollingSopWorkType()!=='polling'?'输入通用操作内容':'输入操作内容，可插入起点/终点';textarea.oninput=()=>step.content=textarea.value;
      const tools=document.createElement('div');tools.className='polling-sop-inline';
      if(pollingSopWorkType()==='polling')for(const [label,token] of [['插入起点','{{{{from}}}}'],['插入终点','{{{{to}}}}'],['插入其他点','{{{{other}}}}']]){{const button=document.createElement('button');button.type='button';button.className='btn ghost';button.textContent=label;button.onclick=()=>{{const start=textarea.selectionStart??textarea.value.length,end=textarea.selectionEnd??start;textarea.value=textarea.value.slice(0,start)+token+textarea.value.slice(end);step.content=textarea.value;textarea.focus();textarea.setSelectionRange(start+token.length,start+token.length)}};tools.append(button)}}
      if(pollingSopWorkType()==='adjust'&&pollingAdjustSopType(litePollingEditingSop)==='cooling'){{const button=document.createElement('button'),token='{{{{from}}}}';button.type='button';button.className='btn ghost';button.textContent='插入制冷单元';button.onclick=()=>{{const start=textarea.selectionStart??textarea.value.length,end=textarea.selectionEnd??start;textarea.value=textarea.value.slice(0,start)+token+textarea.value.slice(end);step.content=textarea.value;textarea.focus();textarea.setSelectionRange(start+token.length,start+token.length)}};tools.append(button)}}
      const flags=document.createElement('div');flags.className='polling-step-flags';
      for(const [key,label] of [['operator_required','操作人是否需要'],['reviewer_required','现场审核人是否需要'],['photo_required','是否需要拍照']]){{const labelNode=document.createElement('label'),input=document.createElement('input');input.type='checkbox';input.checked=key==='photo_required'?step[key]!==false:Boolean(step[key]);input.onchange=()=>step[key]=input.checked;labelNode.append(input,document.createTextNode(label));flags.append(labelNode)}}
      const settings=document.createElement('div');settings.className='polling-step-settings';
      const reminderRow=document.createElement('div'),reminderLabel=document.createElement('label'),reminderCheck=document.createElement('input'),minutesLabel=document.createElement('label'),minutes=document.createElement('input');reminderRow.className='polling-delay-control';reminderLabel.className='polling-delay-toggle';reminderCheck.type='checkbox';reminderCheck.checked=Number(step.delay_reminder_minutes||0)>0;reminderLabel.append(reminderCheck,document.createTextNode('完成后延时提醒'));minutesLabel.className='polling-delay-minutes';minutes.type='number';minutes.min='1';minutes.max='1440';minutes.step='1';minutes.value=String(Number(step.delay_reminder_minutes||0)||5);minutes.setAttribute('aria-label','延时提醒分钟数');minutesLabel.append(document.createTextNode('延时'),minutes,document.createTextNode('分钟'));const syncReminder=()=>{{minutesLabel.hidden=!reminderCheck.checked;minutes.disabled=!reminderCheck.checked;minutes.required=reminderCheck.checked;reminderRow.classList.toggle('active',reminderCheck.checked);step.delay_reminder_minutes=reminderCheck.checked?Number(minutes.value||0):0}};reminderCheck.onchange=syncReminder;minutes.oninput=()=>step.delay_reminder_minutes=reminderCheck.checked?Number(minutes.value||0):0;syncReminder();reminderRow.append(reminderLabel,minutesLabel);
      const loopSection=document.createElement('div'),loopHead=document.createElement('div'),loopTitle=document.createElement('strong'),loopCount=document.createElement('small'),addLoop=document.createElement('button'),repeatBox=document.createElement('div');loopSection.className='polling-loop-control';loopHead.className='polling-loop-head';loopTitle.textContent='本步后循环';loopCount.textContent=(step.repeat_rules||[]).length?`${{step.repeat_rules.length}} 条规则`:'';loopTitle.append(loopCount);addLoop.type='button';addLoop.className='polling-loop-add';addLoop.textContent='+ 添加循环';addLoop.onclick=()=>{{step.repeat_rules=Array.isArray(step.repeat_rules)?step.repeat_rules:[];if(step.repeat_rules.length>=10){{showLiteError('每步最多配置 10 条循环');return}}step.repeat_rules.push({{rule_id:pollingDraftStepId(),from_step_id:step.step_id,to_step_id:step.step_id,count:1}});restoreStep('.polling-repeat-rule:last-child select')}};loopHead.append(loopTitle,addLoop);repeatBox.className='polling-repeat-rules';
      for(const [ruleIndex,rule] of (step.repeat_rules||[]).entries()){{
        const globalRuleIndex=litePollingEditingSop.steps.slice(0,index).reduce((total,item)=>total+(item.repeat_rules||[]).length,0)+ruleIndex+1;
        const row=document.createElement('div'),ruleLabel=document.createElement('span'),fromLabel=document.createElement('label'),fromText=document.createElement('span'),from=document.createElement('select'),toLabel=document.createElement('label'),toText=document.createElement('span'),to=document.createElement('select'),countLabel=document.createElement('label'),countText=document.createElement('span'),count=document.createElement('input'),drop=document.createElement('button');row.className='polling-repeat-rule';ruleLabel.className='polling-repeat-index';ruleLabel.textContent=`循环 ${{globalRuleIndex}}`;fromLabel.className=toLabel.className='polling-repeat-field';countLabel.className='polling-repeat-field polling-repeat-count';fromText.textContent='起始步骤';toText.textContent='结束步骤';countText.textContent='总执行遍数';for(let i=0;i<=index;i++){{for(const select of [from,to]){{const option=document.createElement('option');option.value=String(litePollingEditingSop.steps[i].step_id||'');option.textContent=`第 ${{i+1}} 步`;select.append(option)}}}}from.value=String(rule.from_step_id||step.step_id||'');to.value=String(rule.to_step_id||step.step_id||'');from.setAttribute('aria-label',`第 ${{index+1}} 步循环 ${{globalRuleIndex}} 起始步骤`);to.setAttribute('aria-label',`第 ${{index+1}} 步循环 ${{globalRuleIndex}} 结束步骤`);from.onchange=()=>rule.from_step_id=from.value;to.onchange=()=>rule.to_step_id=to.value;count.type='number';count.min='1';count.max='10';count.step='1';count.required=true;count.value=String(Number(rule.count||0)||1);count.setAttribute('aria-label','共执行遍数');count.oninput=()=>rule.count=Number(count.value||0);drop.type='button';drop.className='polling-repeat-remove';drop.textContent='×';drop.title=`移除循环 ${{globalRuleIndex}}`;drop.setAttribute('aria-label',drop.title);drop.onclick=()=>{{step.repeat_rules.splice(ruleIndex,1);restoreStep('.polling-loop-add')}};fromLabel.append(fromText,from);toLabel.append(toText,to);countLabel.append(countText,count);row.append(ruleLabel,fromLabel,toLabel,countLabel,drop);repeatBox.append(row);
      }}
      loopSection.append(loopHead,repeatBox);settings.append(reminderRow,loopSection);node.append(head,textarea,tools,flags,settings);return node;
    }}
    function pollingSopHasDevicePlaceholders(sop) {{return (sop?.steps||[]).some(step=>['{{{{from}}}}','{{{{to}}}}','{{{{other}}}}'].some(token=>String(step.content||'').includes(token)))}}
    function pollingSopHasUnsupportedDevicePlaceholders(sop) {{const work=pollingSopWorkType(),tokens=pollingSopPlaceholderTokens(sop);if(work==='polling'||!tokens.size)return false;return work!=='adjust'||!pollingSopIsAdjustCooling(sop)||tokens.has('{{{{to}}}}')||tokens.has('{{{{other}}}}')}}
    function renderPollingSopList() {{
      const list=document.getElementById('lite-polling-sop-list');if(!list)return;const items=litePollingSops;
      const nodes=items.map(item=>{{const button=document.createElement('button'),blocked=litePollingSopMode==='select'&&pollingSopHasUnsupportedDevicePlaceholders(item),syncLabel=item.cloud_sync_status==='conflict'?' · 同步冲突':item.cloud_sync_status==='pending'?' · 待同步':'';button.type='button';button.disabled=blocked;button.title=item.cloud_sync_error|| (blocked?'步骤包含当前工单不支持的设备指向占位符':'');button.className='polling-sop-row '+((litePollingSopMode==='select'?litePollingSelectedSop?.sop_id:litePollingEditingSop?.sop_id)===item.sop_id?'active':'');const strong=document.createElement('strong'),small=document.createElement('small');strong.textContent=item.name;small.textContent=`${{item.steps?.length||0}} 步 · ${{item.attachments?.length||0}} 附件${{syncLabel}}${{blocked?' · 含设备指向，通用工单不可选':item.ready?'':' · 缺少步骤或附件，暂不可确认'}}`;button.append(strong,small);button.onclick=()=>{{setPollingSopFeedback('');if(litePollingSopMode==='select'){{litePollingSelectedSop=item;renderPollingSopList();renderPollingSelectionEditor()}}else{{litePollingPendingSopFiles=[];litePollingEditingSop=structuredClone(item);renderPollingSopList();renderPollingSopEditor()}}}};return button}});
      if(!nodes.length){{const empty=document.createElement('div');empty.className='empty compact';empty.textContent='当前楼栋还没有 SOP';nodes.push(empty)}}list.replaceChildren(...nodes);
    }}
    function pollingAttachmentRows(sop) {{
      const box=document.createElement('div');box.className='polling-sop-attachments';
      for(const item of sop.attachments||[]){{const row=document.createElement('div');row.className='polling-sop-attachment';const link=document.createElement('a');link.href=item.download_url||'#';link.textContent=`${{item.name}} · ${{Math.ceil(Number(item.size||0)/1024)}}KB`;const remove=document.createElement('button');remove.type='button';remove.className='btn danger-ghost';remove.textContent='删除';remove.onclick=async()=>{{try{{const draft=litePollingEditingSop,remote=await pollingApi(`/api/polling-sops/${{encodeURIComponent(sop.sop_id)}}/attachments/${{encodeURIComponent(item.attachment_id)}}?expected_version=${{sop.version}}`,{{method:'DELETE'}});litePollingEditingSop=pollingMergeSopAttachmentResult(draft,remote);await loadPollingSops();renderPollingSopList();renderPollingSopEditor()}}catch(error){{showLiteError(error.message)}}}};row.append(link,remove);box.append(row)}}return box;
    }}
    function pollingPendingAttachmentRows() {{const box=document.createElement('div');box.className='polling-sop-attachments';litePollingPendingSopFiles.forEach((file,index)=>{{const row=document.createElement('div');row.className='polling-sop-attachment';const name=document.createElement('span');name.textContent=`待保存：${{file.name}} · ${{Math.ceil(file.size/1024)}}KB`;const remove=document.createElement('button');remove.type='button';remove.className='btn danger-ghost';remove.textContent='移除';remove.onclick=()=>{{litePollingPendingSopFiles.splice(index,1);renderPollingSopEditor()}};row.append(name,remove);box.append(row)}});return box}}
    async function handlePollingSopAttachmentFiles(files,sop) {{
      const selected=Array.from(files||[]).filter(Boolean),maxBytes=200*1024*1024;
      if(!selected.length)return;
      if(selected.some(file=>!file.size||file.size>maxBytes))throw new Error('SOP单个附件须非空且不超过200MB。');
      const all=[...(sop.attachments||[]),...(!sop.sop_id?litePollingPendingSopFiles:[]),...selected];
      if(all.length>10)throw new Error('每个SOP最多上传10个附件。');
      if(all.reduce((sum,file)=>sum+Number(file.size||0),0)>maxBytes)throw new Error('SOP附件总大小不能超过200MB。');
      if(!sop.sop_id){{litePollingPendingSopFiles=litePollingPendingSopFiles.concat(selected);renderPollingSopEditor();return}}
      for(const file of selected){{const form=new FormData();form.append('file',file);form.append('expected_version',String(litePollingEditingSop.version||0));try{{const draft=litePollingEditingSop,remote=await pollingApi(`/api/polling-sops/${{encodeURIComponent(sop.sop_id)}}/attachments`,{{method:'POST',body:form}});litePollingEditingSop=pollingMergeSopAttachmentResult(draft,remote)}}catch(error){{showLiteError(error.message);break}}}}
      await loadPollingSops();renderPollingSopList();renderPollingSopEditor();
    }}
    function renderPollingSopEditor() {{
      const editor=document.getElementById('lite-polling-sop-editor');if(!editor)return;const sop=litePollingEditingSop||pollingNewDraft();litePollingEditingSop=sop;for(const step of sop.steps||[])if(!step.step_id)step.step_id=pollingDraftStepId();editor.replaceChildren();
      const workTypeField=document.createElement('fieldset'),workTypeLegend=document.createElement('legend'),workTypeOptions=document.createElement('div');workTypeField.className='polling-sop-type-switch';workTypeLegend.textContent='查看 SOP 列表';workTypeOptions.className='polling-sop-type-options';for(const [value,text] of [['maintenance','维保'],['polling','轮巡'],['adjust','调整']]){{const option=document.createElement('button');option.type='button';option.className='polling-sop-type-option';option.textContent=text;option.setAttribute('aria-pressed',String(pollingSopWorkType()===value));option.title=`查看${{text}} SOP`;option.onclick=()=>browsePollingSopType(value);workTypeOptions.append(option)}}workTypeField.append(workTypeLegend,workTypeOptions);
      const label=document.createElement('label'),span=document.createElement('span'),name=document.createElement('input');span.textContent='SOP 名称';name.value=sop.name||'';name.oninput=()=>sop.name=name.value;label.append(span,name);
      let typeLabel=null,typeHint=null;if(pollingSopWorkType()==='adjust'){{const typeText=document.createElement('span'),type=document.createElement('select');typeLabel=document.createElement('label');typeHint=document.createElement('div');typeText.textContent='SOP 类型';for(const [value,text] of [['normal','普通设备调整 SOP'],['cooling','制冷单元模式切换 SOP']]){{const option=document.createElement('option');option.value=value;option.textContent=text;type.append(option)}}type.value=pollingAdjustSopType(sop);sop.adjust_sop_type=type.value;type.onchange=()=>{{sop.adjust_sop_type=type.value;renderPollingSopEditor()}};typeLabel.append(typeText,type);typeHint.className='job-status';typeHint.textContent=type.value==='cooling'?'步骤保持原填写方式；使用 {{{{from}}}} 的位置会在创建工单时替换为所选制冷单元。':'普通设备调整 SOP 不使用设备占位符。'}}
      const steps=document.createElement('div');steps.className='polling-sop-steps';steps.replaceChildren(...(sop.steps||[]).map(pollingStepEditor));
      const add=document.createElement('button');add.type='button';add.className='btn ghost';add.textContent='添加步骤';add.onclick=()=>{{sop.steps.push({{step_id:pollingDraftStepId(),content:'',operator_required:true,reviewer_required:true,photo_required:true,time_limit_seconds:0,delay_reminder_minutes:0,repeat_rules:[]}});renderPollingSopEditor()}};
      const save=document.createElement('button');save.type='button';save.className='btn primary';save.textContent='保存 SOP';save.onclick=async()=>{{let saved=null;const creating=!sop.sop_id,originalText=save.textContent;setButtonBusy(save,true);save.textContent='保存中…';setPollingSopFeedback('正在保存 SOP…');try{{const invalid=editor.querySelector('.polling-delay-control input[type="number"]:invalid');if(invalid){{invalid.focus();throw new Error('延时提醒请填写 1–1440 的整数分钟')}}if(pollingSopWorkType()==='adjust'){{const tokens=pollingSopPlaceholderTokens(sop),cooling=pollingAdjustSopType(sop)==='cooling';if(cooling&&(tokens.has('{{{{to}}}}')||tokens.has('{{{{other}}}}')))throw new Error('制冷单元模式切换 SOP 只允许使用 {{{{from}}}}，也可以不使用占位符');if(!cooling&&tokens.size)throw new Error('普通设备调整 SOP 不能使用设备占位符')}}if(!(sop.attachments?.length||litePollingPendingSopFiles.length))throw new Error('SOP 必须至少包含一个附件');const body={{sop_id:sop.sop_id||'',work_type:pollingSopWorkType(),...(pollingSopWorkType()==='adjust'?{{adjust_sop_type:pollingAdjustSopType(sop)}}:{{}}),scope:pollingSopScope(),name:sop.name||'',expected_version:Number(sop.version||0),steps:sop.steps||[]}},url=sop.sop_id?`/api/polling-sops/${{encodeURIComponent(sop.sop_id)}}`:'/api/polling-sops';saved=await pollingApi(url,{{method:sop.sop_id?'PUT':'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify(body)}});for(const file of litePollingPendingSopFiles){{const form=new FormData();form.append('file',file);form.append('expected_version',String(saved.version||0));saved=await pollingApi(`/api/polling-sops/${{encodeURIComponent(saved.sop_id)}}/attachments`,{{method:'POST',body:form}})}}litePollingPendingSopFiles=[];litePollingEditingSop=saved;await loadPollingSops();renderPollingSopList();renderPollingSopEditor();setPollingSopFeedback(`已保存：${{saved.name}}`);setLiteStatus('SOP 已保存')}}catch(error){{if(creating&&saved?.sop_id)await pollingApi(`/api/polling-sops/${{encodeURIComponent(saved.sop_id)}}?expected_version=${{saved.version}}`,{{method:'DELETE'}}).catch(()=>null);setPollingSopFeedback(`保存失败：${{error.message}}`,true);showLiteError(error.message)}}finally{{if(save.isConnected){{setButtonBusy(save,false);save.textContent=originalText}}}}}};
      const actions=document.createElement('div');actions.className='polling-sop-inline';actions.append(add,save);
      if(sop.sop_id){{const target=document.createElement('select'),convert=document.createElement('button'),del=document.createElement('button');target.setAttribute('aria-label','转换目标类型');for(const [value,text] of Object.entries(litePollingSopTypeLabels))if(value!==sop.work_type){{const option=document.createElement('option');option.value=value;option.textContent=`转为${{text}}`;target.append(option)}}convert.type='button';convert.className='btn ghost';convert.textContent='转换适用类型';convert.onclick=()=>openPollingSopTypeConfirm(sop,target.value,convert);del.type='button';del.className='btn danger';del.textContent='删除 SOP';del.onclick=()=>openPollingSopDeleteConfirm(sop,del);actions.append(target,convert,del)}}
      editor.append(workTypeField);if(sop.cloud_sync_required&&sop.cloud_sync_status!=='synced'){{const syncNote=document.createElement('div');syncNote.className='polling-sop-sync-note'+(sop.cloud_sync_status==='conflict'?' conflict':'');syncNote.textContent=sop.cloud_sync_error||'此 SOP 仍保存在本机，尚未同步到多维。';editor.append(syncNote)}}editor.append(label);if(typeLabel)editor.append(typeLabel,typeHint);editor.append(steps,actions);
      const attachmentTitle=document.createElement('strong');attachmentTitle.textContent='本地附件（必填，单个及累计200MB以内）';const files=pollingAttachmentRows(sop),pendingFiles=pollingPendingAttachmentRows(),input=document.createElement('input'),drop=document.createElement('div'),addFiles=chosen=>handlePollingSopAttachmentFiles(chosen,sop).catch(error=>showLiteError(error.message));input.type='file';input.multiple=true;input.hidden=true;input.onchange=()=>addFiles(input.files);drop.className='polling-sop-drop';drop.tabIndex=0;drop.textContent='点击选择或将附件拖到这里';drop.onclick=()=>input.click();drop.onkeydown=event=>{{if(event.key==='Enter'||event.key===' '){{event.preventDefault();input.click()}}}};drop.ondragover=event=>{{event.preventDefault();drop.classList.add('dragover')}};drop.ondragleave=()=>drop.classList.remove('dragover');drop.ondrop=event=>{{event.preventDefault();drop.classList.remove('dragover');addFiles(event.dataTransfer?.files)}};editor.append(attachmentTitle,files,pendingFiles,input,drop);
    }}
    function pollingUnitGroup(unit) {{return litePollingUnits.slice(Number.parseInt(unit,10)<=3?0:3,Number.parseInt(unit,10)<=3?3:6)}}
    function pollingUnitNumbersFromContent(content) {{
      return Array.from(String(content||'').match(/[1-6]/g)||[],value=>`${{value}}#`).slice(0,12);
    }}
    function pollingRunsFromContent(content) {{
      const values=pollingUnitNumbersFromContent(content),runs=[],seen=new Set(),used=new Set(),add=(fromUnit,toUnit)=>{{const key=`${{fromUnit}}>${{toUnit}}`;if(fromUnit!==toUnit&&pollingUnitGroup(fromUnit).includes(toUnit)&&!seen.has(key)&&!used.has(fromUnit)&&!used.has(toUnit)){{seen.add(key);used.add(fromUnit);used.add(toUnit);runs.push({{from_unit:fromUnit,to_unit:toUnit}})}}}};if(values.length<2)return runs;if(pollingUnitGroup(values[0]).includes(values[1])){{for(let index=0;index+1<values.length&&runs.length<2;index+=2)add(values[index],values[index+1]);return runs}}const starts=values.slice(0,2),ends=[null,null];for(const value of values.slice(2)){{for(let index=0;index<starts.length;index++){{if(!ends[index]&&value!==starts[index]&&pollingUnitGroup(starts[index]).includes(value)){{ends[index]=value;break}}}}}}for(let index=0;index<starts.length;index++)if(ends[index])add(starts[index],ends[index]);return runs;
    }}
    function pollingRunRows(container,count,runs) {{
      const nodes=[],used=new Set();for(let index=0;index<count;index++){{
        const row=document.createElement('div');row.className='polling-run-row';const label=document.createElement('b');label.textContent=`第${{index+1}}次`;const from=document.createElement('select'),arrow=document.createElement('span'),to=document.createElement('select');from.setAttribute('aria-label',`第${{index+1}}次起点`);to.setAttribute('aria-label',`第${{index+1}}次终点`);arrow.textContent='→';
        const availableStarts=litePollingUnits.filter(unit=>!used.has(unit)&&pollingUnitGroup(unit).filter(candidate=>!used.has(candidate)).length>=2);for(const unit of availableStarts){{const option=document.createElement('option');option.value=unit;option.textContent=unit;from.append(option)}}
        const value=runs[index]||{{from_unit:'',to_unit:''}};runs[index]=value;from.value=availableStarts.includes(value.from_unit)?value.from_unit:(availableStarts[0]||'');const availableEnds=pollingUnitGroup(from.value).filter(unit=>unit!==from.value&&!used.has(unit));to.replaceChildren(...availableEnds.map(unit=>{{const option=document.createElement('option');option.value=unit;option.textContent=unit;return option}}));to.value=availableEnds.includes(value.to_unit)?value.to_unit:(availableEnds[0]||'');value.from_unit=from.value;value.to_unit=to.value;from.onchange=()=>{{value.from_unit=from.value;value.to_unit='';pollingRunRows(container,count,runs)}};to.onchange=()=>{{value.to_unit=to.value;pollingRunRows(container,count,runs)}};if(value.from_unit)used.add(value.from_unit);if(value.to_unit)used.add(value.to_unit);row.append(label,from,arrow,to);nodes.push(row);
      }}container.replaceChildren(...nodes);
    }}
    function pollingChoosePerson(input,recordId) {{const person=litePollingPeople.find(item=>String(item.record_id||'')===String(recordId||''));input.value=person?pollingPersonDisplay(person):'';input.dataset.recordId=person?.record_id||'';return person}}
    function pollingSyncPersonInput(input,people=litePollingPeople) {{const value=String(input.value||'').trim(),matches=people.filter(person=>pollingPersonDisplay(person)===value||String(person.name||'').trim()===value);input.dataset.recordId=matches.length===1?String(matches[0].record_id||''):''}}
    function pollingBindPersonSearch(input,results,excludedRecordIds=()=>[],onSelect=null) {{
      const matching=(people=litePollingPeople)=>{{const query=String(input.value||'').replace(/\\s+/g,'').toLowerCase(),building=pollingCurrentBuildingLabel(),currentShift=pollingCurrentShift(),excluded=new Set(excludedRecordIds().filter(Boolean).map(String));return [...people].filter(person=>!excluded.has(String(person.record_id||''))&&(!query||[person.name,person.employee_no,person.position,person.building,person.shift].join('').replace(/\\s+/g,'').toLowerCase().includes(query))).sort((a,b)=>(String(a.building||'').includes(building)?0:1)-(String(b.building||'').includes(building)?0:1)||(String(b.shift||'').includes(currentShift)?1:0)-(String(a.shift||'').includes(currentShift)?1:0)||String(a.employee_no||'').localeCompare(String(b.employee_no||''),'zh-CN')||String(a.name||'').localeCompare(String(b.name||''),'zh-CN')).slice(0,30)}};
      const render=(people=litePollingPeople)=>{{const matches=matching(people);results.hidden=false;if(!matches.length){{const empty=document.createElement('div');empty.className='empty compact';empty.textContent='没有匹配人员';results.replaceChildren(empty);return}}results.replaceChildren(...matches.map(person=>{{const button=document.createElement('button'),strong=document.createElement('strong'),small=document.createElement('small');button.type='button';button.className='polling-person-result';strong.textContent=person.name||'未命名人员';small.textContent=[person.employee_no,person.position,person.building,person.shift].filter(Boolean).join(' · ');button.append(strong,small);button.onclick=()=>{{pollingChoosePerson(input,person.record_id);results.hidden=true;if(onSelect)onSelect(person)}};return button}}))}};
      input.onfocus=()=>render();input.oninput=()=>{{input.dataset.recordId='';render()}};input.onkeydown=event=>{{if(event.key==='Escape')results.hidden=true}};input.onblur=()=>window.setTimeout(()=>results.hidden=true,160);return {{render}};
    }}
    function renderPollingSelectionEditor() {{
      const editor=document.getElementById('lite-polling-sop-editor');if(!editor)return;editor.replaceChildren();const sop=litePollingSelectedSop;if(!sop){{const empty=document.createElement('div');empty.className='empty';empty.textContent='请先选择一个 SOP';editor.append(empty);return}}
      const work=pollingSopWorkType(),maintenance=work!=='polling',hasCoolingStep=work==='adjust'&&pollingSopIsAdjustCooling(sop),compatible=!pollingSopHasUnsupportedDevicePlaceholders(sop),syncBlocked=Boolean(sop.cloud_sync_required&&sop.cloud_sync_status!=='synced');const availability=document.createElement('div');availability.className='job-status';availability.textContent=syncBlocked?(sop.cloud_sync_error||'此 SOP 尚未同步到多维，请先点击下方“同步多维”。'):!compatible?'该 SOP 含当前工单不支持的设备指向占位符，不可用于维保或设备调整工单。':sop.ready?(hasCoolingStep?'SOP 已就绪，请选择制冷单元、当前模式、切换后模式和人员。':maintenance?'SOP 已就绪，请选择人员。':'SOP 已就绪，请配置设备指向和人员。'):(maintenance?'该 SOP 缺少步骤或附件，补充完整前不能确认。':'该 SOP 缺少步骤或附件，可先配置设备指向，但补充完整前不能确认。');
      if(!sop.ready||!compatible||(syncBlocked&&sop.cloud_sync_status==='conflict')){{const manage=document.createElement('button');manage.type='button';manage.className='btn ghost';manage.textContent=compatible&&sop.ready?'去修改 SOP':compatible?'去补充 SOP':'去修改 SOP';manage.onclick=()=>{{litePollingSopMode='manage';litePollingPendingSopFiles=[];litePollingEditingSop=structuredClone(sop);document.getElementById('lite-polling-sop-title').textContent='SOP步骤填写';document.getElementById('lite-polling-sop-new').hidden=false;renderPollingSopList();renderPollingSopEditor()}};availability.append(document.createTextNode(' '),manage)}}
      const preview=document.createElement('div'),previewRows=[];preview.className='polling-sop-steps';for(const step of sop.steps||[]){{const row=document.createElement('div');row.className='polling-step-edit polling-step-preview';previewRows.push([row,step]);preview.append(row)}}
      const detectedRuns=maintenance?[]:pollingRunsFromContent(previewValue(document.getElementById('lite-notice-form'),'content')),hasSavedSelection=litePollingSelection?.sop_id===sop.sop_id&&litePollingSelection?.work_type===pollingSopWorkType(),initial=hasSavedSelection?litePollingSelection:(detectedRuns.length?{{run_count:detectedRuns.length,runs:detectedRuns}}:{{run_count:1,runs:maintenance?[{{label:pollingSopRunLabel()}}]:[{{from_unit:'1#',to_unit:'2#'}}]}});const countLabel=document.createElement('label'),countText=document.createElement('span'),count=document.createElement('select');countText.textContent='需要轮巡几次';for(let i=1;i<=2;i++){{const option=document.createElement('option');option.value=String(i);option.textContent=`${{i}} 次`;count.append(option)}}count.value=String(Math.min(2,Number(initial.run_count||1)));countLabel.append(countText,count);countLabel.hidden=maintenance;
      const directionTitle=document.createElement('strong');directionTitle.textContent='设备指向（1#–3# / 4#–6# 组内选择）'+(!hasSavedSelection&&detectedRuns.length?` · 已从内容识别 ${{detectedRuns.map(run=>`${{run.from_unit}}→${{run.to_unit}}`).join('、')}}`:'');directionTitle.hidden=maintenance;const runs=document.createElement('div');runs.className='polling-sop-steps';runs.hidden=maintenance;const runValues=maintenance?[hasCoolingStep?{{from_unit:String(initial.runs?.[0]?.from_unit||''),to_unit:String(initial.runs?.[0]?.to_unit||''),other_unit:String(initial.runs?.[0]?.other_unit||'')}}:{{label:pollingSopRunLabel()}}]:Array.from({{length:Number(count.value)}},(_,i)=>({{from_unit:initial.runs?.[i]?.from_unit||'1#',to_unit:initial.runs?.[i]?.to_unit||'2#'}}));if(!maintenance)pollingRunRows(runs,Number(count.value),runValues);count.onchange=()=>{{const value=Number(count.value);while(runValues.length<value)runValues.push({{from_unit:'1#',to_unit:'2#'}});runValues.length=value;pollingRunRows(runs,value,runValues)}};
      let apply=null;const coolingFields=document.createElement('div'),coolingUnitLabel=document.createElement('label'),coolingUnitText=document.createElement('span'),coolingUnit=document.createElement('select'),fromModeLabel=document.createElement('label'),fromModeText=document.createElement('span'),fromMode=document.createElement('select'),toModeLabel=document.createElement('label'),toModeText=document.createElement('span'),toMode=document.createElement('select'),coolingIssue=document.createElement('small');coolingFields.className='polling-cooling-mode';coolingUnitText.textContent='制冷单元';fromModeText.textContent='当前运行模式';toModeText.textContent='切换后运行模式';for(const [select,prompt] of [[coolingUnit,'请选择制冷单元'],[fromMode,'请选择当前模式'],[toMode,'请选择切换后模式']]){{select.required=true;const option=document.createElement('option');option.value='';option.textContent=prompt;select.append(option)}}for(const unit of litePollingUnits){{const option=document.createElement('option');option.value=unit;option.textContent=`${{unit}}制冷单元`;coolingUnit.append(option)}}for(const [code,label] of liteAdjustCoolingModes){{for(const select of [fromMode,toMode]){{const option=document.createElement('option');option.value=code;option.textContent=label;select.append(option)}}}}coolingUnit.value=litePollingUnits.includes(runValues[0]?.other_unit)?runValues[0].other_unit:'';fromMode.value=pollingAdjustModeLabel(runValues[0]?.from_unit)?runValues[0].from_unit:'';toMode.value=pollingAdjustModeLabel(runValues[0]?.to_unit)?runValues[0].to_unit:'';coolingUnit.setAttribute('aria-label','调整制冷单元');fromMode.setAttribute('aria-label','制冷单元当前运行模式');toMode.setAttribute('aria-label','制冷单元切换后运行模式');const syncCoolingSelection=()=>{{runValues[0].other_unit=coolingUnit.value;runValues[0].from_unit=fromMode.value;runValues[0].to_unit=toMode.value;const same=Boolean(fromMode.value&&fromMode.value===toMode.value);coolingIssue.textContent=same?'当前运行模式和切换后运行模式不能相同':'';coolingIssue.hidden=!same;renderCoolingPreview();if(apply)apply.disabled=syncBlocked||!sop.ready||!compatible||!coolingUnit.value||!fromMode.value||!toMode.value||same}};coolingUnit.onchange=fromMode.onchange=toMode.onchange=syncCoolingSelection;coolingUnitLabel.append(coolingUnitText,coolingUnit);fromModeLabel.append(fromModeText,fromMode);toModeLabel.append(toModeText,toMode);coolingFields.append(coolingUnitLabel,fromModeLabel,toModeLabel,coolingIssue);coolingFields.hidden=!hasCoolingStep;
      function renderCoolingPreview() {{for(const [row,step] of previewRows){{const content=String(step.content||''),unit=runValues[0]?.other_unit,main=document.createElement('div'),meta=document.createElement('div');main.className='polling-step-preview-main';meta.className='polling-step-preview-meta';main.textContent=`${{step.order}}. ${{hasCoolingStep?content.replace('{{{{from}}}}',unit?`${{unit}}制冷单元`:'待选择制冷单元'):content}}`;if(Number(step.delay_reminder_minutes||0)>0){{const delay=document.createElement('span');delay.className='delay';delay.textContent=`完成后延时 ${{step.delay_reminder_minutes}} 分钟`;meta.append(delay)}}for(const rule of step.repeat_rules||[]){{const from=(sop.steps||[]).findIndex(item=>item.step_id===rule.from_step_id)+1,to=(sop.steps||[]).findIndex(item=>item.step_id===rule.to_step_id)+1;if(from&&to){{const loop=document.createElement('span');loop.className='loop';loop.textContent=`本步后第 ${{from}}–${{to}} 步共执行 ${{rule.count}} 遍`;meta.append(loop)}}}}row.replaceChildren(main,...(meta.childElementCount?[meta]:[]))}}}}
      renderCoolingPreview();
      const selectedOperators=[],operatorChips=document.createElement('div');operatorChips.className='polling-operator-chips';const renderOperators=()=>{{operatorChips.replaceChildren(...selectedOperators.map(rid=>{{const button=document.createElement('button');button.type='button';button.className='btn ghost';button.textContent=(litePollingPeople.find(p=>p.record_id===rid)?.name||'已选操作人')+' ×';button.onclick=()=>{{selectedOperators.splice(selectedOperators.indexOf(rid),1);renderOperators()}};return button}}))}};const addOperator=person=>{{if(person&&!selectedOperators.includes(person.record_id))selectedOperators.push(person.record_id);operator.value='';operator.dataset.recordId='';renderOperators()}};const peopleGrid=document.createElement('div');peopleGrid.className='polling-people-grid';const operatorLabel=document.createElement('div'),reviewerLabel=document.createElement('div'),operatorText=document.createElement('span'),reviewerText=document.createElement('span'),operator=document.createElement('input'),reviewer=document.createElement('input'),operatorResults=document.createElement('div'),reviewerResults=document.createElement('div'),currentShift=pollingCurrentShift();operatorLabel.className=reviewerLabel.className='polling-person-picker';operatorText.textContent=`操作人（可多选，当前${{currentShift}}班）`;reviewerText.textContent='现场审核人';operator.type=reviewer.type='search';operator.autocomplete=reviewer.autocomplete='off';operator.placeholder='搜索姓名、工号、岗位或楼栋';reviewer.placeholder='搜索姓名、工号、岗位或楼栋';operator.setAttribute('aria-label','搜索并选择操作人');reviewer.setAttribute('aria-label','搜索并选择现场审核人');operatorResults.className=reviewerResults.className='polling-person-results';operatorResults.hidden=reviewerResults.hidden=true;pollingBindPersonSearch(operator,operatorResults,()=>[reviewer.dataset.recordId,'h_duty_account',...selectedOperators],addOperator);pollingBindPersonSearch(reviewer,reviewerResults,()=>selectedOperators);
      const building=pollingCurrentBuildingLabel(),inBuilding=litePollingPeople.filter(person=>String(person.building||'').includes(building));const defaultOperator=inBuilding.find(person=>String(person.shift||'').includes(currentShift)&&/(值班长|楼长|H楼值班主管|110站站长)/.test(String(person.position||'')));const defaultReviewer=inBuilding.find(person=>String(person.record_id||'')!==String(defaultOperator?.record_id||'')&&String(person.position||'').includes('暖通工程师'));for(const rid of (initial.operator_record_ids||[initial.operator_record_id||defaultOperator?.record_id]).filter(Boolean))addOperator(litePollingPeople.find(p=>p.record_id===rid));pollingChoosePerson(reviewer,initial.reviewer_record_id||defaultReviewer?.record_id);
      const hQuick=document.createElement('button');hQuick.type='button';hQuick.className='btn ghost';hQuick.textContent='快捷选择H楼值班账号';hQuick.onclick=()=>{{pollingChoosePerson(reviewer,'h_duty_account');reviewerResults.hidden=true}};operatorLabel.append(operatorText,operator,operatorChips,operatorResults);reviewerLabel.append(reviewerText,reviewer,hQuick,reviewerResults);peopleGrid.append(operatorLabel,reviewerLabel);
      apply=document.createElement('button');apply.type='button';apply.className='btn primary';apply.textContent='确认选择';apply.onclick=()=>{{pollingSyncPersonInput(operator);pollingSyncPersonInput(reviewer);if(operator.dataset.recordId)addOperator(litePollingPeople.find(p=>p.record_id===operator.dataset.recordId));const operatorIds=[...selectedOperators],operatorId=operatorIds[0]||'',reviewerId=String(reviewer.dataset.recordId||'');if(hasCoolingStep&&(!litePollingUnits.includes(runValues[0]?.other_unit)||!pollingAdjustModeLabel(runValues[0]?.from_unit)||!pollingAdjustModeLabel(runValues[0]?.to_unit))){{showLiteError('请选择制冷单元、当前运行模式和切换后运行模式');return}}if(hasCoolingStep&&runValues[0].from_unit===runValues[0].to_unit){{showLiteError('当前运行模式和切换后运行模式不能相同');return}}if(!operatorId||!reviewerId){{showLiteError('请选择操作人和现场审核人');return}}if(operatorIds.includes(reviewerId)){{showLiteError('操作人和现场审核人不能是同一人');return}}if(!maintenance){{const pairs=new Set(),usedUnits=new Set();for(const run of runValues){{if(run.from_unit===run.to_unit){{showLiteError('起点和终点不能相同');return}}if(!pollingUnitGroup(run.from_unit).includes(run.to_unit)){{showLiteError('起点和终点不能跨越 1#–3# 与 4#–6# 分组');return}}if(usedUnits.has(run.from_unit)||usedUnits.has(run.to_unit)){{showLiteError('后续工单不能再选择前面已使用的设备编号');return}}const key=`${{run.from_unit}}>${{run.to_unit}}`;if(pairs.has(key)){{showLiteError('轮巡组合不能重复');return}}pairs.add(key);usedUnits.add(run.from_unit);usedUnits.add(run.to_unit)}}}}litePollingSelection={{identity:sitePhotoSignature(document.getElementById('lite-notice-form')),work_type:pollingSopWorkType(),sop_id:sop.sop_id,sop_version:sop.version,sop_name:sop.name,run_count:maintenance?1:Number(count.value),runs:runValues.map(item=>({{...item}})),operator_record_id:operatorId,operator_record_ids:operatorIds,reviewer_record_id:reviewerId,operator_name:operatorIds.map(rid=>litePollingPeople.find(person=>person.record_id===rid)?.name||'').join('、'),reviewer_name:litePollingPeople.find(person=>person.record_id===reviewerId)?.name||''}};updatePollingSelectionSummary(document.getElementById('lite-notice-form'));closePollingSopModal();setLiteFormDirty(true);updateActionAvailability(document.getElementById('lite-notice-form'))}};
      if(hasCoolingStep)syncCoolingSelection();apply.disabled=syncBlocked||!sop.ready||!compatible||(hasCoolingStep&&(!coolingUnit.value||!fromMode.value||!toMode.value||fromMode.value===toMode.value));apply.title=syncBlocked?'请先同步多维并处理冲突':!compatible?'该 SOP 含当前工单不支持的设备指向':!sop.ready?'请先补充 SOP 步骤和附件':hasCoolingStep&&apply.disabled?'请完成制冷单元模式切换配置':'确认当前选择';editor.append(availability,coolingFields,preview,countLabel,directionTitle,runs,peopleGrid,apply);
    }}
    function pollingWorkOrderExempt(form) {{return Boolean(form?.querySelector('[name="polling_work_order_exempt"]:checked'));}}
    function updatePollingSelectionSummary(form) {{const section=form?.querySelector('[data-polling-work-order-select]');if(!section)return;const start=String(form.dataset.action||'start')==='start',work=pollingSopWorkType(),maintenance=work!=='polling',exempt=pollingWorkOrderExempt(form),valid=litePollingSelection&&litePollingSelection.work_type===work&&litePollingSelection.identity===sitePhotoSignature(form),select=document.getElementById('lite-polling-select-open'),summary=document.getElementById('lite-polling-selection-summary'),toggle=form?.querySelector('.polling-work-order-exempt');section.hidden=!start;if(toggle)toggle.classList.toggle('active',exempt);if(select){{select.disabled=exempt;select.title=exempt?`当前${{pollingSopLabel()}}不启用工单流程`:''}}if(summary){{const run=litePollingSelection?.runs?.[0],coolingUnit=work==='adjust'&&litePollingUnits.includes(run?.other_unit)?`${{run.other_unit}}制冷单元由${{pollingAdjustModeLabel(run.from_unit)}}指向${{pollingAdjustModeLabel(run.to_unit)}}`:'';const detail=coolingUnit|| (maintenance?pollingSopRunLabel():litePollingSelection?.runs?.map(run=>`${{run.from_unit}}→${{run.to_unit}}`).join('、'));summary.textContent=exempt?'已忽略工单流程':valid?`${{litePollingSelection.sop_name}} · ${{detail}} · ${{litePollingSelection.operator_name}}/${{litePollingSelection.reviewer_name}}`:'未选择 SOP'}}}}
    async function openPollingSopModal(mode='manage') {{
      litePollingSopMode=mode;const modal=pollingSopModal();if(!modal)return;
      if(!pollingSopScope()){{showLiteError('请先切换到具体楼栋，再填写或选择 SOP 步骤');return}}
      const requestedWorkType=pollingCurrentSopWorkType();if(mode==='manage'&&(!litePollingEditingSop||litePollingEditingSop.scope!==pollingSopScope()||litePollingEditingSop.work_type!==requestedWorkType)){{litePollingPendingSopFiles=[];litePollingEditingSop=pollingNewDraft(requestedWorkType)}}
      const sequence=++litePollingSopOpenSequence;
      setPollingSopFeedback('');
      const list=document.getElementById('lite-polling-sop-list'),editor=document.getElementById('lite-polling-sop-editor'),loading=document.createElement('div');loading.className='empty lite-loading-state';loading.textContent='正在读取 SOP…';list.replaceChildren(loading);const editorLoading=document.createElement('div');editorLoading.className='empty lite-loading-state';editorLoading.textContent=mode==='select'?'正在读取 SOP 和人员…':'正在读取 SOP…';editor.replaceChildren(editorLoading);modal.hidden=false;requestAnimationFrame(()=>document.getElementById('lite-polling-sop-close')?.focus());
      document.getElementById('lite-polling-sop-title').textContent=mode==='select'?'选择操作步骤':`${{pollingSopLabel()}} SOP步骤填写`;document.getElementById('lite-polling-sop-new').hidden=mode==='select';
      const peoplePromise=mode==='select'?loadPollingPeople().then(()=>null,error=>error):Promise.resolve(null);
      try{{
        await loadPollingSops();if(sequence!==litePollingSopOpenSequence||modal.hidden)return;if(mode==='manage'&&!litePollingEditingSop)litePollingEditingSop=pollingNewDraft(requestedWorkType);litePollingSelectedSop=mode==='select'?(litePollingSops.find(item=>item.sop_id===litePollingSelection?.sop_id)||null):litePollingSelectedSop;renderPollingSopList();
        if(mode==='manage'){{renderPollingSopEditor();return}}
        const peopleError=await peoplePromise;if(sequence!==litePollingSopOpenSequence||modal.hidden)return;
        try{{if(peopleError)throw peopleError;renderPollingSelectionEditor()}}
        catch(error){{showLiteError(error.message);const failed=document.createElement('div'),message=document.createElement('div'),retry=document.createElement('button');failed.className='empty';message.textContent=`人员加载失败：${{error.message}}`;retry.type='button';retry.className='btn primary';retry.textContent='重试';retry.onclick=()=>openPollingSopModal(mode);failed.append(message,retry);editor.replaceChildren(failed)}}
      }}catch(error){{if(sequence!==litePollingSopOpenSequence||modal.hidden)return;showLiteError(error.message);const failed=document.createElement('div'),message=document.createElement('div'),retry=document.createElement('button');failed.className='empty';message.textContent=`SOP 加载失败：${{error.message}}`;retry.type='button';retry.className='btn primary';retry.textContent='重试';retry.onclick=()=>openPollingSopModal(mode);failed.append(message,retry);list.replaceChildren();editor.replaceChildren(failed)}}
    }}
    function currentUrlScope() {{
      return new URLSearchParams(location.search).get('scope') || initialScope;
    }}
    function currentViewWorkType() {{
      return new URLSearchParams(location.search).get('work_type') || '{_e(view_work)}';
    }}
    function getCurrentScope() {{
      return document.getElementById('lite-scope-select')?.value || currentUrlScope();
    }}
    function statusBox() {{
      return document.getElementById('lite-job-status');
    }}
    function setLiteStatus(text) {{
      const box = statusBox();
      if (box) box.textContent = text;
      const pageStatus = document.getElementById('lite-page-status');
      if (pageStatus) pageStatus.textContent = text;
    }}
    function showLiteSuccess(message) {{
      setLiteStatus(message);
      const box = statusBox();
      if (!box) return;
      box.classList.remove('failed');
      box.classList.add('success');
      window.setTimeout(() => box.classList.remove('success'), 4200);
    }}
    function friendlyLiteMessage(message) {{
      const raw = String(message || '').trim();
      if (!raw) return '操作失败';
      if (/failed to fetch|networkerror|load failed|failed to load resource/i.test(raw)) {{
        return '连接中断，暂未取得服务器回执，请检查网络后核对办理结果。';
      }}
      if (/HTTPSConnectionPool|Read timed out|read timeout/i.test(raw)) {{
        return '飞书接口等待超时，通告结果暂不能确认。请刷新核验本条通告，不要重新新增或反复发送。';
      }}
      if (raw.includes('目标多维记录不存在') || raw.includes('RecordIdNotFound') || (raw.includes('record_id') && raw.includes('不存在'))) {{
        return '引用的多维记录不存在，请核对原任务的记录关联后继续；不要重复新增通告。';
      }}
      if (raw.includes('字段') && raw.includes('不存在')) {{
        return '多维表字段配置不一致，请联系管理员检查字段。';
      }}
      if (raw.includes('请求过于频繁')) {{
        return '操作太快了，请稍等几秒后再试。';
      }}
      return raw;
    }}
    function showLiteError(message) {{
      const text = friendlyLiteMessage(message);
      setLiteStatus(text);
      const box = statusBox();
      if (box) {{
        box.classList.remove('success');
        box.classList.add('failed');
        window.setTimeout(() => box.classList.remove('failed'), 3200);
      }}
    }}
    function liteAuthLoginUrl() {{
      const next = new URL(location.href);
      next.searchParams.delete('_assistant_frame'); next.searchParams.delete('_frame_retry');
      return '/api/auth/login?next=' + encodeURIComponent(next.pathname + next.search + next.hash || '/');
    }}
    function isLiteAuthRequired(response, data, text) {{
      const message = String(text || (data && data.error) || '');
      if (response && response.ok && !data) return false;
      return Boolean(
        (response && response.status === 401) ||
        (data && data.auth_required) ||
        message.includes('请先使用飞书扫码登录') ||
        message.includes('登录状态已失效') ||
        message.includes('登录状态已过期')
      );
    }}
    function redirectLiteAuthRequired() {{
      setLiteFormDirty(false);
      setLiteStatus('登录已过期，正在跳转飞书扫码登录...');
      litePageNavigate(liteAuthLoginUrl());
    }}
    function handleLiteAuthRequired(response, data, text) {{
      if (!isLiteAuthRequired(response, data, text)) return false;
      redirectLiteAuthRequired();
      return true;
    }}
    const liteAuthHeartbeatMs = 60 * 1000;
    let liteAuthHeartbeatTimer = null;
    let liteAuthHeartbeatInFlight = false;
    let liteAuthRedirecting = false;
    function redirectLiteAuthRequiredOnce() {{
      if (liteAuthRedirecting) return;
      liteAuthRedirecting = true;
      redirectLiteAuthRequired();
    }}
    function scheduleLiteAuthHeartbeat(delayMs = liteAuthHeartbeatMs) {{
      if (liteAuthHeartbeatTimer !== null) window.clearTimeout(liteAuthHeartbeatTimer);
      liteAuthHeartbeatTimer = window.setTimeout(() => {{
        liteAuthHeartbeatTimer = null;
        checkLiteAuthStatus();
      }}, delayMs);
    }}
    async function checkLiteAuthStatus() {{
      if (liteAuthHeartbeatInFlight || liteAuthRedirecting) return;
      liteAuthHeartbeatInFlight = true;
      try {{
        const next = location.pathname + location.search + location.hash;
        const response = await fetch('/api/auth/status?next=' + encodeURIComponent(next || '/'), {{
          credentials: 'same-origin',
          cache: 'no-store',
        }});
        const payload = await response.json().catch(() => ({{}}));
        if (isLiteAuthRequired(response, payload)) {{
          redirectLiteAuthRequiredOnce();
          return;
        }}
        const status = payload && typeof payload.data === 'object' ? payload.data : payload;
        if (response.ok && status && status.logged_in === false) {{
          redirectLiteAuthRequiredOnce();
          return;
        }}
      }} catch {{
        // 网络短暂中断不等于登录过期，保留当前页面并在下一轮重试。
      }} finally {{
        liteAuthHeartbeatInFlight = false;
        if (!liteAuthRedirecting) scheduleLiteAuthHeartbeat();
      }}
    }}
    document.addEventListener('visibilitychange', () => {{
      if (!document.hidden) checkLiteAuthStatus();
    }});
    window.addEventListener('focus', checkLiteAuthStatus);
    scheduleLiteAuthHeartbeat();
    function liteDraftContext(form) {{
      if (!form || String(form.dataset.action || 'start') === 'start') return null;
      const targetRecordId = String(previewValue(form, 'target_record_id') || '').trim();
      if (!targetRecordId || isMissingTargetRecordId(targetRecordId)) return null;
      const scope = String(previewValue(form, 'scope') || getCurrentScope() || '').trim();
      const workType = String(previewValue(form, 'work_type') || form.dataset.workType || '').trim();
      if (!scope || !workType) return null;
      return {{ scope, work_type: workType, target_record_id: targetRecordId, action: 'update' }};
    }}
    function liteDraftKey(context) {{
      return context ? `${{context.scope}}:${{context.work_type}}:${{context.target_record_id}}` : '';
    }}
    function resetLiteDraftTracking(form) {{
      const key = liteDraftKey(liteDraftContext(form));
      if (key === liteDraftContextKey) return;
      liteDraftContextKey = key;
      liteDraftRevision = 0;
      liteDraftSavedRevision = 0;
      liteDraftServerVersion = 0;
      liteFormDirty = false;
      document.body.classList.remove('has-dirty-lite-form');
    }}
    function liteDraftFields(form) {{
      const values = captureNoticeFormValues(form);
      for (const name of ['source_record_id', 'related_event_record_id', 'repair_management_record_id']) {{
        values[name] = String(previewValue(form, name) || '');
      }}
      const actualTime = form?.querySelector('[name="actual_action_time"]');
      if (actualTime?.dataset.autoActualTime === '1') delete values.actual_action_time;
      values.building_codes = selectedBuildingCodes(form);
      return values;
    }}
    function setLiteFormDirty(enabled) {{
      if (liteDraftRestoring) return;
      liteFormDirty = Boolean(enabled);
      document.body.classList.toggle('has-dirty-lite-form', liteFormDirty);
      if (!liteFormDirty) return;
      const form = document.getElementById('lite-notice-form');
      const context = liteDraftContext(form);
      if (!context) {{
        setLiteStatus('首条通告修改仅保留在当前页面');
        return;
      }}
      resetLiteDraftTracking(form);
      liteFormDirty = true;
      document.body.classList.add('has-dirty-lite-form');
      liteDraftRevision += 1;
      setLiteStatus('修改将在关闭或切换时自动保存');
    }}
    async function saveLiteDraftNow(form = document.getElementById('lite-notice-form')) {{
      const context = liteDraftContext(form);
      if (!context) return true;
      resetLiteDraftTracking(form);
      if (liteDraftSavePromise) {{
        const previousOk = await liteDraftSavePromise;
        if (!previousOk) return false;
        if (liteDraftSavedRevision >= liteDraftRevision) return true;
      }}
      const key = liteDraftKey(context);
      const revision = Math.max(1, liteDraftRevision);
      const body = {{ ...context, fields: liteDraftFields(form), client_revision: revision }};
      setLiteStatus('正在保存修改...');
      const request = (async () => {{
        try {{
          const response = await fetch('/api/workbench/draft', {{
            method: 'PUT',
            credentials: 'same-origin',
            headers: {{ 'Content-Type': 'application/json' }},
            body: JSON.stringify(body),
          }});
          const data = await response.json().catch(() => ({{}}));
          if (handleLiteAuthRequired(response, data)) return false;
          if (!response.ok || data.ok === false) throw new Error(data.error || '自动保存失败');
          const draft = data?.data?.draft || {{}};
          if (liteDraftContextKey !== key) return true;
          if (Number(draft.client_revision) !== revision) throw new Error('草稿已有其它窗口修改，请重新读取后核对；本次填写仍保留。');
          liteDraftServerVersion = Number(draft.version || liteDraftServerVersion || 0);
          liteDraftSavedRevision = Math.max(liteDraftSavedRevision, revision);
          if (liteDraftSavedRevision >= liteDraftRevision) {{
            liteFormDirty = false;
            document.body.classList.remove('has-dirty-lite-form');
            setLiteStatus(`已保存 ${{new Date().toLocaleTimeString('zh-CN', {{hour:'2-digit',minute:'2-digit'}})}}`);
          }}
          return true;
        }} catch (error) {{
          if (liteDraftContextKey === key) {{
            liteFormDirty = true;
            document.body.classList.add('has-dirty-lite-form');
            setLiteStatus('自动保存失败：' + friendlyLiteMessage(error?.message || '请重试'));
          }}
          return false;
        }}
      }})();
      liteDraftSavePromise = request;
      const ok = await request;
      if (liteDraftSavePromise === request) liteDraftSavePromise = null;
      if (ok && liteDraftContextKey === key && liteDraftSavedRevision < liteDraftRevision) {{
        return saveLiteDraftNow(form);
      }}
      return ok;
    }}
    async function restoreLiteDraft(form = document.getElementById('lite-notice-form')) {{
      resetLiteDraftTracking(form);
      const context = liteDraftContext(form);
      if (!context) return;
      const key = liteDraftKey(context);
      const initialRevision = liteDraftRevision;
      try {{
        const query = new URLSearchParams({{ ...context }});
        const response = await fetch('/api/workbench/draft?' + query.toString(), {{ credentials:'same-origin' }});
        const data = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, data) || !response.ok || data.ok === false) return;
        if (liteDraftKey(liteDraftContext(form)) !== key) return;
        const base = data?.data?.draft_base;
        if (!data?.data?.exists && base) {{
          const edits = Math.max(1, liteDraftRevision - initialRevision);
          liteDraftServerVersion = Number(base.version || 0);
          liteDraftSavedRevision = Number(base.client_revision || 0);
          liteDraftRevision = liteDraftSavedRevision + edits;
          setLiteStatus(data?.data?.warning || '旧草稿已保留，可继续办理当前通告');
          return;
        }}
        if (liteDraftRevision !== initialRevision) return;
        const draft = data?.data?.draft;
        if (!draft || !data?.data?.exists) return;
        const fields = draft.fields && typeof draft.fields === 'object' ? draft.fields : {{}};
        liteDraftRestoring = true;
        try {{
          for (const [name, value] of Object.entries(fields)) {{
            if (name === 'building_codes' || name === 'dingtalk_robot_ids_json') continue;
            const control = form.elements.namedItem(name);
            if (control?.readOnly || (control?.required && !String(value ?? '').trim())) continue;
            setFormValue(form, name, value == null ? '' : String(value));
          }}
          if (Array.isArray(fields.building_codes)) {{
            const selected = new Set(fields.building_codes.map(value => String(value || '').toUpperCase()));
            form.querySelectorAll('[name="building_codes"]').forEach(input => {{
              input.checked = selected.has(String(input.value || '').toUpperCase());
            }});
            syncBuildingSelection(form);
            if (form.isConnected) checkStartGate(form);
          }}
          if (fields.title) delete form.elements.namedItem('title').dataset.autoPrefix;
          fillTitle(form);
          const actualTime = form.querySelector('[name="actual_action_time"]');
          if (actualTime && Object.prototype.hasOwnProperty.call(fields, 'actual_action_time')) {{
            actualTime.dataset.autoActualTime = '0';
          }}
          syncManualSourceBindingControls(form);
          updateNoticePreview(form);
          updateActionAvailability(form);
        }} finally {{
          liteDraftRestoring = false;
        }}
        liteDraftServerVersion = Number(draft.version || 0);
        liteDraftRevision = Number(draft.client_revision || 0);
        liteDraftSavedRevision = liteDraftRevision;
        setLiteStatus(`已恢复自动保存的修改（${{new Date(Number(draft.updated_at || 0) * 1000).toLocaleTimeString('zh-CN', {{hour:'2-digit',minute:'2-digit'}})}}）`);
      }} catch {{
        setLiteStatus('自动保存的修改暂未恢复，可继续编辑');
      }}
    }}
    function deletePendingNoticeImage(item, keepalive = false) {{
      const localImageId = String(item?.local_image_id || '');
      const uploadId = String(item?.upload_id || '');
      const options = {{ method:'DELETE', credentials:'same-origin', keepalive:Boolean(keepalive) }};
      if (localImageId) fetch(`/api/notice-images/${{encodeURIComponent(localImageId)}}`, options).catch(() => null);
      if (uploadId) fetch(`/api/notice-attachments/${{encodeURIComponent(uploadId)}}`, options).catch(() => null);
    }}
    function discardStartNoticeImages(form) {{
      if (!form || liteDraftContext(form)) return;
      invalidateLocalNoticeImageLoad();
      const pending = [...liteSitePhotos, ...(liteAliConfirmationImage ? [liteAliConfirmationImage] : [])];
      for (const item of pending) {{
        deletePendingNoticeImage(item, true);
        if (String(item?.preview_url || '').startsWith('blob:')) URL.revokeObjectURL(item.preview_url);
      }}
      liteSitePhotos = [];
      liteAliConfirmationImage = null;
    }}
    function isLiteNavigationDirty() {{ return liteFormDirty; }}
    async function prepareLiteNavigation() {{
      const form = document.getElementById('lite-notice-form');
      if (!form) return true;
      if (!liteDraftContext(form)) {{
        discardStartNoticeImages(form);
        setLiteFormDirty(false);
        return true;
      }}
      if (!liteFormDirty) return true;
      return saveLiteDraftNow(form);
    }}
    async function deleteSubmittedLiteDraft(payload) {{
      if (!payload || !['update', 'end'].includes(String(payload.action || ''))) return {{}};
      const targetRecordId = String(payload.target_record_id || '').trim();
      if (!targetRecordId) return {{}};
      if (payload.action === 'update' && Number(payload.draft_version || 0) <= 0) return {{}};
      const response = await fetch('/api/workbench/draft', {{
        method: 'DELETE',
        credentials: 'same-origin',
        headers: {{ 'Content-Type': 'application/json' }},
        body: JSON.stringify({{
          scope: payload.scope,
          work_type: payload.work_type,
          target_record_id: targetRecordId,
          expected_version: payload.action === 'end' ? 0 : Number(payload.draft_version || 0),
        }}),
      }});
      const data = await response.json().catch(() => ({{}}));
      const result = response.ok && data.ok !== false ? (data.data || {{}}) : {{}};
      if (
        result.deleted
        && liteDraftKey(liteDraftContext(document.getElementById('lite-notice-form')))
          === liteDraftKey({{scope:payload.scope,work_type:payload.work_type,target_record_id:targetRecordId}})
        && Number(liteDraftServerVersion || 0) === Number(payload.draft_version || 0)
      ) {{
        liteDraftServerVersion = 0;
        liteDraftRevision = 0;
        liteDraftSavedRevision = 0;
      }}
      return result;
    }}
    function persistLiteDraftOnPageHide() {{
      const form = document.getElementById('lite-notice-form');
      const context = liteDraftContext(form);
      if (!context) {{
        discardStartNoticeImages(form);
        return;
      }}
      if (!liteFormDirty) return;
      liteDraftRevision += 1;
      fetch('/api/workbench/draft', {{
        method:'PUT',
        credentials:'same-origin',
        keepalive:true,
        headers:{{'Content-Type':'application/json'}},
        body:JSON.stringify({{...context, fields:liteDraftFields(form), client_revision:liteDraftRevision}}),
      }}).catch(() => null);
    }}
    window.addEventListener('pagehide', persistLiteDraftOnPageHide);
    function setPanelLoading(enabled) {{
      const panel = document.getElementById('detail-panel');
      if (panel) panel.classList.toggle('loading', Boolean(enabled));
    }}
    function noticeDrawerOverlay() {{
      return document.getElementById('lite-notice-detail-overlay');
    }}
    let lastNoticeDrawerTrigger = null;
    function updateNoticeDrawerTitle(title) {{
      const heading = document.getElementById('lite-notice-drawer-title');
      if (heading && String(title || '').trim()) heading.textContent = String(title).trim();
    }}
    const sealDay = () => new Date(Date.now() + 8*3600000).toISOString().slice(0,10);
    function noticeSealCodes(form) {{
      const selected = selectedBuildingCodes(form).sort();
      return selected.length ? selected : [previewValue(form,'scope') || getCurrentScope()];
    }}
    async function confirmNoticeSeal(form, trigger) {{
      const codes = noticeSealCodes(form), day = sealDay();
      const query = new URLSearchParams({{scope:codes.length === 1 ? codes[0] : 'ALL', month:day.slice(0,7), view:'seals'}});
      const controller = new AbortController();
      const timeout = setTimeout(() => controller.abort(), 6500);
      let uncertain = false, rows = [];
      try {{
        const response = await fetch('/api/personal-calendar?' + query, {{credentials:'same-origin',cache:'no-store',signal:controller.signal}});
        const payload = await response.json();
        if (handleLiteAuthRequired(response,payload)) return false;
        const data = payload.data;
        if (!response.ok || !payload.ok || data?.day !== day || !Array.isArray(data.seal_windows)) throw Error();
        uncertain = data.seal_status !== 'ready' || day !== sealDay();
        rows = data.seal_windows;
      }} catch {{ uncertain = true; }}
      finally {{ clearTimeout(timeout); }}
      if (!form.isConnected || noticeSealCodes(form).join(',') !== codes.join(',')) return false;
      const now = Date.now(), entries = [];
      const time = value => new Date(value).toLocaleString('sv-SE',{{timeZone:'Asia/Shanghai',hourCycle:'h23'}});
      for (const row of rows) {{
        const start = Date.parse(row?.start), end = Date.parse(row?.end);
        if (!row?.title || !Array.isArray(row.scopes) || !(start < end)) {{ uncertain = true; continue; }}
        const buildings = row.scopes.filter(code => codes.includes(code) || codes.includes('ALL') || (codes.includes('CAMPUS') && 'ABCDE'.split('').includes(code)));
        if (start <= now && now < end && (!row.scopes.length || buildings.length)) {{
          const scope = buildings.length ? buildings.map(buildingLabelFromCode).join('、') : '全园区';
          entries.push([row.title, scope + ' · ' + time(start) + ' 至 ' + time(end)]);
        }}
      }}
      if (!entries.length && !uncertain) return true;
      if (uncertain) entries.unshift(['封网信息暂未核实','请人工核对，确认后再发送。']);
      const approved = await confirmLiteNotice('封网发送确认',entries,'确认发送','取消发送',trigger);
      return approved && form.isConnected && noticeSealCodes(form).join(',') === codes.join(',');
    }}
    function showStartChoice(form) {{
      if (!form) return;
      const manual = form.dataset.action === 'start' && form.dataset.detailMode === 'manual' && form.querySelector('[data-manual-source-binding]');
      if (manual && !selectedBuildingCodes(form).length) form.dataset.startStage = 'scope';
      else if (manual && !form.dataset.choiceEntered && !previewValue(form,'source_record_id') && previewValue(form,'manual_binding_choice') !== 'unbound') form.dataset.startStage = 'choice';
      else {{
        form.dataset.choiceEntered = '1';
        delete form.dataset.startStage;
      }}
    }}
    function checkStartGate(form) {{
      const open = noticeDrawerOverlay()?.classList.contains('open');
      if (open && form) showStartChoice(form);
    }}
    function syncNoticeDrawerState() {{
      const overlay = noticeDrawerOverlay();
      if (!overlay) {{
        document.body.classList.remove('notice-drawer-open');
        return;
      }}
      const shouldOpen = overlay.dataset.openOnLoad === '1' || overlay.classList.contains('open');
      overlay.classList.toggle('open', shouldOpen);
      overlay.setAttribute('aria-hidden', shouldOpen ? 'false' : 'true');
      document.body.classList.toggle('notice-drawer-open', shouldOpen);
    }}
    function openNoticeDrawer(title, trigger) {{
      const overlay = noticeDrawerOverlay();
      if (!overlay) return;
      const wasOpen = overlay.classList.contains('open');
      if (trigger instanceof HTMLElement) lastNoticeDrawerTrigger = trigger;
      overlay.dataset.openOnLoad = '1';
      delete overlay.dataset.detailNeedsReload;
      overlay.classList.add('open');
      overlay.setAttribute('aria-hidden', 'false');
      document.body.classList.add('notice-drawer-open');
      updateNoticeDrawerTitle(title);
      syncManualSourceBindingControls(document.getElementById('lite-notice-form'));
      checkStartGate(document.getElementById('lite-notice-form'));
      if (!wasOpen) {{
        requestAnimationFrame(() => {{
          const body = overlay.querySelector('.notice-drawer-body');
          if (body) body.scrollTop = 0;
          document.getElementById('lite-notice-drawer-close')?.focus();
        }});
      }}
    }}
    function closeNoticeDrawer({{ resetUrl = true }} = {{}}) {{
      stopNoticeTags();
      const overlay = noticeDrawerOverlay();
      if (!overlay) return;
      if (liteNavigateController) {{
        liteNavigationGeneration++;
        liteNavigateController.abort(); liteNavigateController = null;
        setPanelLoading(false);
      }}
      overlay.dataset.openOnLoad = '0';
      overlay.classList.remove('open');
      overlay.setAttribute('aria-hidden', 'true');
      document.body.classList.remove('notice-drawer-open');
      checkStartGate(null);
      syncManualSourceBindingControls(null);
      if (liteQtActiveRefreshPending) scheduleLiteQtActiveRefresh();
      document.querySelectorAll('.notice-row.active,.ongoing-row.active').forEach(row => {{
        row.classList.remove('active');
        row.setAttribute('aria-current', 'false');
      }});
      if (!resetUrl) return;
      const url = new URL(location.href);
      for (const key of ['active_item_id', 'record_id', 'manual', 'repair_management_record_id']) {{
        url.searchParams.delete(key);
      }}
      setLiteLocation(url.href, true);
      const returnFocus = lastNoticeDrawerTrigger;
      lastNoticeDrawerTrigger = null;
      if (returnFocus?.isConnected) {{
        requestAnimationFrame(() => returnFocus.focus());
      }}
    }}
    async function requestCloseNoticeDrawer() {{
      const overlay = noticeDrawerOverlay();
      if (!overlay || !overlay.classList.contains('open')) return true;
      if (!(await prepareLiteNavigation())) return false;
      setLiteFormDirty(false);
      closeNoticeDrawer();
      return true;
    }}
    function setWorkspaceSwitching(enabled, label) {{
      const workspace = document.querySelector('.workspace');
      if (!workspace) return;
      workspace.classList.toggle('is-switching', Boolean(enabled));
      workspace.setAttribute('aria-busy', enabled ? 'true' : 'false');
      let loading = workspace.querySelector(':scope > .workspace-loading-state');
      if (enabled && !loading) {{
        loading = document.createElement('div');
        loading.className = 'workspace-loading-state';
        const status = document.createElement('div');
        status.className = 'workspace-loading-status';
        status.setAttribute('role', 'status');
        status.setAttribute('aria-live', 'polite');
        const spinner = document.createElement('span');
        spinner.className = 'workspace-loading-spinner';
        spinner.setAttribute('aria-hidden', 'true');
        status.append(spinner, document.createElement('span'));
        loading.append(status);
        workspace.append(loading);
      }}
      if (enabled) loading.lastElementChild.lastElementChild.textContent = label || '正在加载通告';
    }}
    function setButtonBusy(button, enabled) {{
      if (!button) return;
      button.disabled = Boolean(enabled);
      button.classList.toggle('is-busy', Boolean(enabled));
      if (enabled) button.setAttribute('aria-busy', 'true');
      else button.removeAttribute('aria-busy');
    }}
    function setFormSubmitBusy(form, enabled, eventWaiting = false) {{
      if (!form) return;
      if (!enabled && form.dataset.pendingActionJobId && !eventWaiting) return;
      form.classList.toggle('is-submitting', Boolean(enabled));
      form.querySelectorAll('button[name="submit_action"],button[data-ongoing-delete-mode]').forEach(button => {{
        setButtonBusy(button, enabled);
        if (eventWaiting) button.disabled = true;
      }});
    }}
    function setPickerOpen(pickerId, openerId, open) {{
      document.getElementById(pickerId)?.classList.toggle('open', Boolean(open));
      document.getElementById(openerId)?.setAttribute('aria-expanded', open ? 'true' : 'false');
    }}
    function closePickers() {{
      setPickerOpen('manual-picker', 'manual-open', false);
      setPickerOpen('refresh-picker', 'refresh-open', false);
    }}
    let pendingEndSubmitter = null;
    function isMissingTargetRecordId(value) {{
      const text = String(value || '').trim();
      return !text || text.startsWith('local') || text.startsWith('manual:') || text.startsWith('active:');
    }}
    function endCheckItem(title, detail, tone) {{
      const item = document.createElement('li');
      item.className = tone || 'warn';
      const body = document.createElement('div');
      const heading = document.createElement('b');
      heading.textContent = title;
      const desc = document.createElement('small');
      desc.textContent = detail;
      body.append(heading, desc);
      item.append(body);
      return item;
    }}
    function openEndCheck(form, submitter) {{
      const modal = document.getElementById('lite-end-check');
      const list = document.getElementById('lite-end-check-list');
      const confirmButton = document.getElementById('lite-end-check-confirm');
      if (!modal || !list || !confirmButton) return false;
      const workType = previewValue(form, 'work_type') || form.dataset.workType || 'maintenance';
      const targetRecordId = previewValue(form, 'target_record_id');
      const sitePhotoCount = Number(previewValue(form, 'site_photo_count') || 0);
      const mopStatus = previewValue(form, 'mop_status');
      const checks = [];
      if (['maintenance', 'change', 'repair'].includes(workType)) {{
        checks.push(sitePhotoCount > 0
          ? ['现场图片', `已累计上传${{sitePhotoCount}}张，满足结束条件。`, 'ok']
          : ['现场图片', '还没有现场照片。请先在当前通告里上传至少 1 张现场照片，再发送结束。', 'blocked']);
      }} else {{
        checks.push(['现场图片', '无要求', 'ok']);
      }}
      checks.push(isMissingTargetRecordId(targetRecordId)
        ? ['目标多维', '缺少目标多维记录 ID，不能直接结束，请先绑定或重新选择目标记录。', 'blocked']
        : ['目标多维', '已绑定目标多维记录，结束会更新同一条记录。', 'ok']);
      if (workType === 'maintenance') {{
        checks.push(mopStatus
          ? ['MOP状态', mopStatus, mopStatus.includes('未') ? 'warn' : 'ok']
          : ['MOP状态', '未读取到MOP状态，不阻塞结束通告。', 'warn']);
      }} else {{
        checks.push(['MOP状态', '当前通告类型不要求MOP。', 'ok']);
      }}
      checks.push(['飞书消息', '确认后发送结束通告；如个人消息失败，可复制文本。', 'ok']);
      list.replaceChildren(...checks.map(([title, detail, tone]) => endCheckItem(title, detail, tone)));
      confirmButton.disabled = checks.some(([, , tone]) => tone === 'blocked');
      pendingEndSubmitter = submitter || null;
      modal.hidden = false;
      confirmButton.focus();
      return true;
    }}
    function closeEndCheck() {{
      const modal = document.getElementById('lite-end-check');
      if (modal) modal.hidden = true;
      pendingEndSubmitter = null;
    }}
    function confirmLiteNotice(title, entries, sendLabel, cancelLabel, trigger) {{
      const modal=document.getElementById('lite-convergence-confirm'),list=document.getElementById('lite-convergence-list'),cancel=document.getElementById('lite-convergence-cancel'),send=document.getElementById('lite-convergence-send');
      if(!modal||!list||!cancel||!send)throw new Error('发送确认暂不可用，当前尚未发送，请重试。');
      document.getElementById('lite-convergence-title').textContent=title;
      list.replaceChildren(...entries.map(([heading,description])=>endCheckItem(heading,description,'warn')));
      send.textContent=sendLabel;cancel.textContent=cancelLabel;
      return new Promise(resolve=>{{
        let settled=false;
        const finish=approved=>{{if(settled)return;settled=true;modal.removeEventListener('cancel',onCancel);modal.removeEventListener('close',onClose);send.onclick=cancel.onclick=null;modal.close();resolve(approved);requestAnimationFrame(()=>{{if(trigger?.isConnected)trigger.focus({{preventScroll:true}})}});}};
        const onCancel=event=>{{event.preventDefault();finish(false);}},onClose=()=>{{if(!modal.open)finish(false);}};
        send.onclick=()=>finish(true);cancel.onclick=()=>finish(false);modal.addEventListener('cancel',onCancel);modal.addEventListener('close',onClose);modal.showModal();cancel.focus();
      }});
    }}
    function confirmPlanConvergence(data, action, trigger) {{
      if(!data.details?.confirmation)throw new Error('发送确认暂不可用，当前尚未发送，请重试。');
      const label=({{start:'开始',update:'更新',end:'结束'}})[action]||'当前';
      return confirmLiteNotice('计划收敛核对待确认', [
        ['核对结果',data.details.reason||data.error||'尚未取得有效匹配结果。'],
        ['本次通告',data.details.notice_name||'当前通告'],
        ['发送说明',`确认后将继续发送${{label}}通告；返回核对会保留本次填写。`],
      ], `仍然发送${{label}}`, '返回核对', trigger);
    }}
    function replaceFromDocument(nextDoc, selector) {{
      const current = document.querySelector(selector);
      const next = nextDoc.querySelector(selector);
      if (current && next) current.replaceWith(next);
    }}
    function captureWorkspaceScroll() {{
      return Array.from(document.querySelectorAll('.workspace .list,.undo-panel-list')).map(node => node.scrollTop || 0);
    }}
    function restoreWorkspaceScroll(positions) {{
      if (!Array.isArray(positions)) return;
      requestAnimationFrame(() => {{
        document.querySelectorAll('.workspace .list,.undo-panel-list').forEach((node, index) => {{
          if (typeof positions[index] === 'number') node.scrollTop = positions[index];
        }});
      }});
    }}
    let litePageSuspended = false;
    let liteQtActiveStream = null;
    let liteQtActiveStreamKey = '';
    let liteRepairStream = null;
    let liteRepairStreamKey = '';
    let liteQtActiveScopeSignature = '';
    let liteQtActiveScopeSignatureKey = '';
    let liteQtActiveRefreshTimer = null;
    let liteQtActiveRefreshPending = false;
    function closeLiteQtActiveStream() {{
      if (liteQtActiveStream) {{
        try {{ liteQtActiveStream.close(); }} catch {{}}
      }}
      liteQtActiveStream = null;
      liteQtActiveStreamKey = '';
    }}
    function closeLiteRepairStream() {{
      if (liteRepairStream) {{
        try {{ liteRepairStream.close(); }} catch {{}}
      }}
      liteRepairStream = null;
      liteRepairStreamKey = '';
    }}
    function liteQtActiveIdentitySets(items) {{
      const sets = {{
        active: new Set(),
        target: new Set(),
        record: new Set(),
        source: new Set(),
      }};
      for (const item of Array.isArray(items) ? items : []) {{
        if (!item || typeof item !== 'object') continue;
        const values = {{
          active: item.active_item_id,
          target: item.target_record_id,
          record: item.record_id,
          source: item.source_record_id,
        }};
        for (const [key, value] of Object.entries(values)) {{
          const normalized = String(value || '').trim();
          if (normalized) sets[key].add(normalized);
        }}
      }}
      return sets;
    }}
    function liteOngoingRowIsLive(row, identities) {{
      const values = {{
        active: row.getAttribute('data-active-item-id'),
        target: row.getAttribute('data-target-record-id'),
        record: row.getAttribute('data-record-id'),
        source: row.getAttribute('data-source-record-id'),
      }};
      let hasIdentity = false;
      for (const [key, value] of Object.entries(values)) {{
        const normalized = String(value || '').trim();
        if (!normalized) continue;
        hasIdentity = true;
        if (identities[key].has(normalized)) return true;
      }}
      return !hasIdentity;
    }}
    function scheduleLiteQtActiveRefresh() {{
      if (
        (document.hidden || litePageSuspended)
        || liteFormDirty
        || noticeDrawerOverlay()?.classList.contains('open')
        || document.getElementById('detail-panel')?.classList.contains('loading')
      ) {{
        liteQtActiveRefreshPending = true;
        return;
      }}
      liteQtActiveRefreshPending = false;
      if (liteQtActiveRefreshTimer !== null) window.clearTimeout(liteQtActiveRefreshTimer);
      liteQtActiveRefreshTimer = window.setTimeout(async () => {{
        liteQtActiveRefreshTimer = null;
        try {{
          await navigateLite(location.href, {{
            push: false,
            preserveWorkspaceScroll: true,
            silent: true,
          }});
        }} catch {{
          setLiteStatus('未结束通告同步失败，请点击刷新本页');
        }}
      }}, 120);
    }}
    function applyQtActiveIdentitySnapshot(payload) {{
      const signature = String(payload?.display_signature || payload?.qt_scope_signature || '').trim();
      if (signature) {{
        if (liteQtActiveScopeSignature && signature !== liteQtActiveScopeSignature) {{
          scheduleLiteQtActiveRefresh();
        }}
        liteQtActiveScopeSignature = signature;
      }}
      const items = payload && Array.isArray(payload.active_identities)
        ? payload.active_identities
        : null;
      if (!items) return;
      const identities = liteQtActiveIdentitySets(items);
      let removedCount = 0;
      let selectedRemoved = false;
      document.querySelectorAll(
        '.ongoing-row[data-local-only="1"]:not(.optimistic)'
      ).forEach(row => {{
        if (liteOngoingRowIsLive(row, identities)) return;
        selectedRemoved = selectedRemoved || row.classList.contains('active');
        removeOngoingRow(row);
        removedCount += 1;
      }});
      if (!removedCount) return;
      if (selectedRemoved) {{
        setLiteFormDirty(false);
        closeNoticeDrawer();
      }}
      setLiteStatus(
        removedCount > 1
          ? `Qt 已移除 ${{removedCount}} 条未上传通告，网页已同步。`
          : '该未上传通告已从 Qt 和网页同步移除。'
      );
    }}
    function ensureLiteQtActiveStream() {{
      if (typeof EventSource === 'undefined') return;
      if (document.hidden || litePageSuspended) {{
        closeLiteQtActiveStream();
        return;
      }}
      const params = new URLSearchParams(location.search);
      const scope = getCurrentScope();
      const month = params.get('month') || '';
      const key = `${{scope}}|${{month}}`;
      if (
        liteQtActiveStream
        && liteQtActiveStreamKey === key
        && liteQtActiveStream.readyState !== EventSource.CLOSED
      ) {{
        return;
      }}
      closeLiteQtActiveStream();
      if (liteQtActiveScopeSignatureKey !== key) {{
        liteQtActiveScopeSignatureKey = key;
        liteQtActiveScopeSignature = '';
      }}
      const streamUrl = new URL('/api/qt-active-items/stream', location.origin);
      streamUrl.searchParams.set('scope', scope);
      if (month) streamUrl.searchParams.set('month', month);
      const stream = new EventSource(streamUrl.pathname + streamUrl.search);
      liteQtActiveStream = stream;
      liteQtActiveStreamKey = key;
      stream.addEventListener('qt_active_items', event => {{
        if (stream !== liteQtActiveStream) return;
        try {{
          applyQtActiveIdentitySnapshot(JSON.parse(String(event.data || '{{}}')));
          window.dispatchEvent(new Event('clipflow-api-reachable'));
        }} catch {{
          // Ignore one malformed stream event; EventSource keeps the next update.
        }}
      }});
      stream.addEventListener('error', event => {{
        if (stream !== liteQtActiveStream) return;
        window.dispatchEvent(new Event('clipflow-api-offline'));
        const raw = typeof event.data === 'string' ? event.data : '';
        if (!raw) return;
        try {{
          const data = JSON.parse(raw);
          if (data && data.auth_required) {{
            closeLiteQtActiveStream();
            redirectLiteAuthRequiredOnce();
          }}
        }} catch {{
          // Native EventSource handles reconnects after transient failures.
        }}
      }});
    }}
    function ensureLiteRepairStream() {{
      const workType = document.querySelector('#lite-notice-form [name="work_type"]')?.value
        || new URLSearchParams(location.search).get('work_type')
        || '';
      if (typeof EventSource === 'undefined' || document.hidden || litePageSuspended || workType !== 'repair') {{
        closeLiteRepairStream();
        return;
      }}
      const scope = getCurrentScope();
      if (
        liteRepairStream
        && liteRepairStreamKey === scope
        && liteRepairStream.readyState !== EventSource.CLOSED
      ) return;
      closeLiteRepairStream();
      const streamUrl = new URL('/api/repair-management/stream', location.origin);
      streamUrl.searchParams.set('scope', scope);
      const stream = new EventSource(streamUrl.pathname + streamUrl.search);
      liteRepairStream = stream;
      liteRepairStreamKey = scope;
      stream.addEventListener('repair_change', event => {{
        if (stream !== liteRepairStream) return;
        try {{
          const payload = JSON.parse(String(event.data || '{{}}'));
          if (Array.isArray(payload.changes) && payload.changes.length) {{
            scheduleLiteQtActiveRefresh();
          }}
        }} catch {{}}
      }});
    }}
    document.addEventListener('visibilitychange', () => {{
      if (document.hidden || litePageSuspended) stopNoticeTags(); else refreshNoticeTags();
      if (document.hidden || litePageSuspended) {{
        closeLiteQtActiveStream();
        closeLiteRepairStream();
      }}
      else {{
        ensureLiteQtActiveStream();
        ensureLiteRepairStream();
        if (liteQtActiveRefreshPending) scheduleLiteQtActiveRefresh();
      }}
    }});
    window.addEventListener('clipflow:workbench-visibility', event => {{
      litePageSuspended = event.detail?.active === false;
      if (litePageSuspended) stopNoticeTags(); else refreshNoticeTags();
      if (litePageSuspended) {{
        closeLiteQtActiveStream(); closeLiteRepairStream();
        if (liteQtActiveRefreshTimer !== null) window.clearTimeout(liteQtActiveRefreshTimer);
        liteQtActiveRefreshTimer = null;
      }} else {{
        ensureLiteQtActiveStream(); ensureLiteRepairStream();
        if (liteQtActiveRefreshPending) scheduleLiteQtActiveRefresh();
      }}
    }});
    function applyLiteDocument(nextDoc, url, push, selectors) {{
      const replaceSelectors = selectors || ['#lite-workbench-subtitle', '.status', '.summary', '.toolbar', '.workbench-guide', '.workspace'];
      for (const selector of replaceSelectors) {{
        replaceFromDocument(nextDoc, selector);
      }}
      if (push && url) setLiteLocation(url);
      requestAnimationFrame(() => {{
        hydrateLitePreview();
        ensureLiteQtActiveStream();
        ensureLiteRepairStream();
      }});
    }}
    function applyLiteHtml(html, url, push, selectors) {{
      const nextDoc = new DOMParser().parseFromString(html, 'text/html');
      applyLiteDocument(nextDoc, url, push, selectors);
    }}
    function canonicalLiteUrlFromDocument(nextDoc, fallbackUrl) {{
      const form = nextDoc.querySelector('#lite-notice-form');
      const nextScope = form?.querySelector('input[name="scope"]')?.value || getCurrentScope();
      const nextWorkType = form?.querySelector('input[name="work_type"]')?.value || new URLSearchParams(location.search).get('work_type') || 'maintenance';
      const nextMonth = form?.querySelector('input[name="source_month"]')?.value || new URLSearchParams(location.search).get('month') || '';
      const isManual = form?.querySelector('input[name="manual"]')?.value === '1';
      const url = new URL('/workbench-lite', location.origin);
      url.searchParams.set('scope', nextScope);
      url.searchParams.set('work_type', nextWorkType);
      if (nextMonth) url.searchParams.set('month', nextMonth);
      if (isManual) url.searchParams.set('manual', '1');
      return url.pathname + url.search;
    }}
    let liteNavigateController = null;
    let liteNavigationGeneration = 0;
    function liteTargetUrl(url) {{
      try {{
        return new URL(url, location.origin);
      }} catch {{
        return new URL('/workbench-lite', location.origin);
      }}
    }}
    function liteFragmentUrl(url, detailOnly) {{
      const targetUrl = liteTargetUrl(url);
      const apiUrl = new URL(
        detailOnly ? '/api/workbench/lite-detail' : '/api/workbench/lite-fragment',
        location.origin,
      );
      targetUrl.searchParams.forEach((value, key) => apiUrl.searchParams.append(key, value));
      return apiUrl.pathname + apiUrl.search;
    }}
    function fragmentElement(htmlText) {{
      const template = document.createElement('template');
      template.innerHTML = String(htmlText || '').trim();
      return template.content.firstElementChild;
    }}
    function syncLiteTopbar(url) {{
      const targetUrl = liteTargetUrl(url);
      const nextScope = targetUrl.searchParams.get('scope') || '';
      const scopeSelect = document.getElementById('lite-scope-select');
      if (scopeSelect && nextScope && Array.from(scopeSelect.options).some(option => option.value === nextScope)) {{
        scopeSelect.value = nextScope;
      }}
      const mopLink = document.querySelector('.top-actions a[href^="/engineer/mop"]');
      if (mopLink && nextScope) mopLink.href = '/engineer/mop?scope=' + encodeURIComponent(nextScope);
    }}
    function applyLiteFragments(data, fallbackUrl, push, detailOnly) {{
      const fragments = data && typeof data.fragments === 'object' ? data.fragments : {{}};
      const replacements = detailOnly
        ? [['#lite-notice-detail-overlay', fragments.detail]]
        : [
          ['#lite-workbench-subtitle', fragments.subtitle],
          ['.summary', fragments.summary],
          ['.toolbar', fragments.toolbar],
          ['.workspace', fragments.workspace],
        ];
      const prepared = replacements.map(([selector, htmlText]) => ({{
        selector,
        current: document.querySelector(selector),
        next: fragmentElement(htmlText),
      }}));
      if (prepared.some(item => !item.current || !item.next)) {{
        throw new Error(detailOnly ? '通告详情返回不完整' : '工作台局部页面返回不完整');
      }}
      for (const item of prepared) {{
        if (detailOnly) {{
          const body = item.current.querySelector('.notice-drawer-body'), nextBody = item.next.querySelector('.notice-drawer-body');
          const title = item.current.querySelector('#lite-notice-drawer-title'), nextTitle = item.next.querySelector('#lite-notice-drawer-title');
          if (!body || !nextBody || !title || !nextTitle) throw new Error('通告详情返回不完整');
          // Keep the drawer shell: replacing it restarts its opening animation.
          body.replaceWith(nextBody); title.textContent = nextTitle.textContent;
          item.current.dataset.workType = item.next.dataset.workType;
          item.current.dataset.openOnLoad = item.next.dataset.openOnLoad;
        }} else item.current.replaceWith(item.next);
      }}
      const canonicalUrl = String(data?.canonical_url || fallbackUrl || '');
      if (push && canonicalUrl) setLiteLocation(canonicalUrl);
      syncLiteTopbar(canonicalUrl || fallbackUrl);
      requestAnimationFrame(() => {{
        hydrateLitePreview();
        ensureLiteQtActiveStream();
      }});
    }}
    function clearLiteHtmlCache() {{
      // Workbench navigation intentionally avoids visible stale HTML caches.
    }}
    function parseJsonAttr(node, attrName) {{
      try {{ return JSON.parse(node.getAttribute(attrName) || '{{}}'); }}
      catch {{ return {{}}; }}
    }}
    const liteDraftCache = window.__clipflowLiteDraftCache || (window.__clipflowLiteDraftCache = new Map());
    const liteDraftCacheMaxEntries = 240;
    const liteDraftDomKeys = [
      '_auto_plan_times',
      'action', 'operation_id', 'active_item_id', 'source_record_id', 'target_record_id', 'record_id',
      'repair_management_record_id',
      'manual_id', 'scope', 'source_month', 'work_type', 'notice_type', 'title', 'building', 'buildings', 'specialty',
      'maintenance_cycle', 'execution_party', 'level', 'start_time', 'end_time', 'status', 'site_photo_count', 'mop_status',
      'source_work_type', 'converted_from_work_type', 'converted_to_work_type', 'sync_maintenance_target',
      'paired_maintenance_target_record_id', 'paired_maintenance_original_title', 'paired_maintenance_actual_start_time',
      'actual_action_time',
      'name', 'location', 'content', 'reason', 'impact', 'progress',
      'repair_device', 'repair_fault', 'fault_type', 'repair_mode', 'discovery',
      'symptom', 'solution', 'spare_parts', 'fault_time', 'expected_time',
      'device', 'cabinet', 'quantity'
    ];
    function draftCacheKey(draft) {{
      return String(
        draft.operation_id || draft.active_item_id || draft.target_record_id ||
        draft.record_id || draft.source_record_id || draft.manual_id || ''
      ).trim();
    }}
    function safeDraftSnapshot(draft) {{
      const snapshot = {{}};
      for (const key of liteDraftDomKeys) {{
        const value = draft ? draft[key] : null;
        if (value == null || value === '') continue;
        if (Array.isArray(value)) {{
          snapshot[key] = value.map(item => String(item || '')).join('、').slice(0, 300);
        }} else if (typeof value !== 'object') {{
          snapshot[key] = String(value).slice(0, 800);
        }}
      }}
      return snapshot;
    }}
    function rememberLiteDraft(draft) {{
      const key = draftCacheKey(draft || {{}});
      if (key) {{
        liteDraftCache.delete(key);
        liteDraftCache.set(key, Object.assign({{}}, draft || {{}}));
        while (liteDraftCache.size > liteDraftCacheMaxEntries) {{
          const oldestKey = liteDraftCache.keys().next().value;
          if (!oldestKey) break;
          liteDraftCache.delete(oldestKey);
        }}
      }}
      return key;
    }}
    function setSafeDraftAttr(row, draft) {{
      const key = rememberLiteDraft(draft || {{}});
      if (key) row.setAttribute('data-draft-key', key);
      row.setAttribute('data-draft', JSON.stringify(safeDraftSnapshot(draft || {{}})));
    }}
    function draftFromRow(row) {{
      const key = row ? String(row.getAttribute('data-draft-key') || '').trim() : '';
      if (key && liteDraftCache.has(key)) return Object.assign({{}}, liteDraftCache.get(key) || {{}});
      return parseJsonAttr(row, 'data-draft');
    }}
    function compactOptimisticDraft(draft) {{
      const compact = Object.assign({{}}, draft || {{}});
      delete compact.site_photos;
      delete compact.extra_images;
      delete compact.process_site_images;
      delete compact.attachments;
      delete compact.site_photos_json;
      delete compact.process_images_json;
      return compact;
    }}
    const commandPatchKeys = new Set([
      'dingtalk_robot_ids',
      'manual', 'manual_id', 'scope', 'source_month', 'action', 'work_type', 'notice_type', 'operation_id',
      'manual_binding_choice', 'manual_binding_required',
      'active_item_id', 'source_record_id', 'target_record_id', 'record_id',
      'repair_management_record_id',
      'source_work_type', 'converted_from_work_type', 'converted_to_work_type', 'sync_maintenance_target',
      'paired_maintenance_target_record_id', 'paired_maintenance_original_title',
      'paired_maintenance_actual_start_time',
      'building', 'buildings', 'building_code', 'building_codes', 'title', 'name',
      'specialty', 'maintenance_cycle', 'execution_party', 'level', 'start_time', 'end_time',
      'actual_action_time', 'response_time',
      'location', 'content', 'reason', 'impact', 'progress',
      'repair_device', 'repair_fault', 'fault_type', 'repair_mode', 'discovery',
      'symptom', 'solution', 'spare_parts', 'fault_time', 'expected_time',
      'cabinet', 'quantity', 'device',
      'status', 'site_photo_count', 'site_photos', 'extra_images',
      'ali_confirmation_images',
      'polling_work_order_exempt',
      'polling_sop_id', 'polling_sop_version', 'polling_run_count', 'polling_runs',
      'polling_operator_record_id', 'polling_operator_record_ids', 'polling_reviewer_record_id',
      'mop_status', 'zhihang_record_id', 'lan_zhihang_record_id', 'zhihang_involved'
    ]);
    const noticeFormValueKeys = [
      'notice_type', 'title', 'building', 'specialty', 'maintenance_cycle', 'execution_party', 'level',
      'start_time', 'end_time', 'location', 'content', 'reason', 'impact', 'progress',
      'repair_device', 'repair_fault', 'fault_type', 'repair_mode', 'discovery',
      'symptom', 'solution', 'spare_parts', 'cabinet', 'quantity', 'device',
      'actual_action_time'
    ];
    function captureNoticeFormValues(form) {{
      const values = {{}};
      if (!form) return values;
      for (const name of noticeFormValueKeys) {{
        const field = form.elements.namedItem(name);
        if (!field || typeof field.value === 'undefined') continue;
        values[name] = String(field.value == null ? '' : field.value);
      }}
      values.building_codes = selectedBuildingCodes(form).join(',');
      return values;
    }}
    function compactCommandPatch(patch) {{
      const compact = {{}};
      const source = patch || {{}};
      for (const key of commandPatchKeys) {{
        if (!Object.prototype.hasOwnProperty.call(source, key)) continue;
        const value = source[key];
        if (value == null || value === '') continue;
        if (Array.isArray(value)) {{
          compact[key] = value.map(item => {{
            if (item && typeof item === 'object') {{
              const safe = {{}};
              for (const field of ['upload_id', 'file_token', 'token', 'local_image_id', 'file_name', 'url', 'mime_type', 'content_type', 'size', 'from_unit', 'to_unit', 'other_unit']) {{
                if (item[field] != null && item[field] !== '') safe[field] = String(item[field]).slice(0, 500);
              }}
              return safe;
            }}
            return String(item || '').slice(0, 500);
          }});
        }} else if (typeof value === 'object') {{
          continue;
        }} else {{
          compact[key] = String(value).slice(0, 2000);
        }}
      }}
      return compact;
    }}
    function ongoingDeletePayload(form, operationId = '') {{
      const fd = new FormData(form);
      const patch = Object.fromEntries(fd.entries());
      const targetRecordId = String(patch.target_record_id || '').trim();
      const sourceRecordId = String(patch.source_record_id || '').trim();
      const rawRecordId = String(patch.record_id || '').trim();
      const recordId = targetRecordId || rawRecordId;
      return {{
        scope: patch.scope || getCurrentScope(),
        work_type: patch.work_type || '',
        notice_type: patch.notice_type || '',
        active_item_id: patch.active_item_id || '',
        source_record_id: sourceRecordId,
        target_record_id: targetRecordId,
        record_id: recordId,
        title: String(patch.title || patch.name || '').trim(),
        name: String(patch.name || patch.title || '').trim(),
        text: String(patch.text || '').trim(),
        building: String(patch.building || '').trim(),
        operation_id: String(operationId || '').trim(),
        record_version: String(patch.record_version || '').trim(),
        expected_record_version: String(
          patch.record_version || patch.expected_record_version || ''
        ).trim(),
      }};
    }}
    function workbenchBaseUrl(scope, workType) {{
      const url = new URL('/workbench-lite', location.origin);
      url.searchParams.set('scope', scope || getCurrentScope());
      url.searchParams.set('work_type', workType || currentViewWorkType() || 'maintenance');
      const month = new URLSearchParams(location.search).get('month') || '';
      if (month) url.searchParams.set('month', month);
      return url.pathname + url.search;
    }}
    async function deleteOngoingFromForm(button) {{
      const form = button.closest('#lite-notice-form') || document.getElementById('lite-notice-form');
      if (!form) return;
      const confirmText = '确认删除';
      const originalText = button.getAttribute('data-original-text') || button.textContent || '删除通告';
      button.setAttribute('data-original-text', originalText);
      if (button.getAttribute('data-confirmed') !== '1') {{
        button.setAttribute('data-confirmed', '1');
        button.textContent = confirmText;
        setLiteStatus('再次点击确认删除通告；有目标多维时会同步删除目标记录。');
        window.setTimeout(() => {{
          if (button && button.getAttribute('data-confirmed') === '1') {{
            button.removeAttribute('data-confirmed');
            button.textContent = originalText;
          }}
        }}, 4200);
        return;
      }}
      const operationId = String(
            button.getAttribute('data-delete-operation-id')
            || `delete:${{Date.now()}}:${{
              (globalThis.crypto && typeof globalThis.crypto.randomUUID === 'function')
                ? globalThis.crypto.randomUUID()
                : Math.random().toString(36).slice(2)
            }}`
          );
      button.setAttribute('data-delete-operation-id', operationId);
      const payload = ongoingDeletePayload(form, operationId);
      const endpoint = '/api/ongoing-items/delete';
      clearLiteHtmlCache();
      setLiteFormDirty(false);
      setFormSubmitBusy(form, true);
      setLiteStatus('正在删除通告和对应多维记录...');
      try {{
        const response = await fetch(endpoint, {{
          method: 'POST',
          headers: {{ 'Content-Type': 'application/json' }},
          credentials: 'same-origin',
          body: JSON.stringify(payload),
        }});
        const data = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, data)) return;
        if (!response.ok || data.ok === false) {{
          throw new Error(data.error || (data.data && data.data.error) || '删除失败');
        }}
        await deleteSubmittedLiteDraft({{ ...payload, action:'end' }}).catch(() => ({{}}));
        const row = findOngoingRowByDraft(payload);
        if (row) removeOngoingRow(row);
        const result = data.data || {{}};
        const message = result.remote_deleted
          ? (result.source_plan_reset
              ? '已删除通告并清理本地关联，计划状态以重新读取的源表为准。'
              : '已删除通告，并同步删除对应多维记录。')
          : (result.source_plan_reset
              ? '已删除本地通告并清理关联，计划状态以重新读取的源表为准。'
              : '已删除本地通告。');
        button.removeAttribute('data-delete-operation-id');
        setLiteStatus(message);
        await navigateLite(workbenchBaseUrl(payload.scope, currentViewWorkType() || payload.work_type), {{
          push: true,
          label: message,
          selectors: ['.status', '.summary', '.workbench-guide', '.workspace'],
        }});
      }} catch (error) {{
        const message = error && error.message ? error.message : '删除失败';
        showLiteError(message);
        setLiteStatus('删除未完成：' + friendlyLiteMessage(message));
      }} finally {{
        button.removeAttribute('data-confirmed');
        button.textContent = originalText;
        setFormSubmitBusy(form, false);
      }}
    }}
    function setFormValue(form, name, value) {{
      if (name === 'building_codes') {{
        const selected = new Set(
          (Array.isArray(value) ? value : String(value || '').split(/[,，、;；\\s]+/))
            .map(item => String(item || '').trim().toUpperCase())
            .filter(Boolean)
        );
        form.querySelectorAll('[name="building_codes"]').forEach(field => {{
          field.checked = selected.has(String(field.value || '').trim().toUpperCase());
        }});
        syncBuildingSelection(form);
        return;
      }}
      const field = form.querySelector(`[name="${{CSS.escape(name)}}"]`);
      if (!field) return;
      field.value = value == null ? '' : String(value);
      if (name === 'target_record_id') {{
        syncTargetLinkDisplay(form, field.value);
      }}
    }}
    function syncTargetLinkDisplay(form, targetRecordId, statusText = '') {{
      if (!form) return;
      const panel = form.querySelector('.target-link-panel');
      if (!panel) return;
      const linked = !isMissingTargetRecordId(targetRecordId);
      const status = panel.querySelector('#lite-target-link-status');
      const searchButton = panel.querySelector('#lite-target-search');
      if (status) status.textContent = statusText || (linked ? '已绑定' : '未绑定');
      if (searchButton) searchButton.textContent = linked ? '更换' : '查找';
      panel.dataset.linked = linked ? '1' : '0';
    }}
    const TARGET_FORM_PROTECTED_FIELDS = new Set([
      'scope', 'source_month', 'work_type', 'manual', 'manual_id',
      'record_id', 'source_record_id', 'target_record_id', 'active_item_id',
      'site_photo_count', 'mop_status', 'actual_action_time',
    ]);
    function applyTargetRecordFormFields(form, values) {{
      if (!form || !values || typeof values !== 'object') return 0;
      let changed = 0;
      for (const [name, rawValue] of Object.entries(values)) {{
        if (TARGET_FORM_PROTECTED_FIELDS.has(name)) continue;
        if (name === 'building_codes') {{
          setFormValue(form, name, rawValue);
          changed += 1;
          continue;
        }}
        const field = form.querySelector(`[name="${{CSS.escape(name)}}"]`);
        if (!field) continue;
        const value = rawValue == null ? '' : String(rawValue);
        if (field instanceof HTMLSelectElement && value) {{
          const optionExists = Array.from(field.options).some(option => option.value === value);
          if (!optionExists) field.append(new Option(value, value));
        }}
        if (field.value === value) continue;
        field.value = value;
        changed += 1;
      }}
      const title = String(values.title || '').trim();
      if (title) {{
        delete form.elements.namedItem('title').dataset.autoPrefix;
        fillTitle(form);
      }}
      const heading = form.querySelector('.detail-head strong');
      if (heading && title) heading.textContent = title;
      updateNoticePreview(form);
      updateActionAvailability(form);
      return changed;
    }}
    function setSourceLinkDisplay(form, sourceId, titleText) {{
      if (!form) return;
      const sourceField = form.querySelector('.source-link-field');
      if (!sourceField) return;
      const normalized = String(sourceId || '').trim();
      const title = sourceField.querySelector('.source-link-title');
      const select = sourceField.querySelector('select');
      if (title) {{
        title.textContent = normalized
          ? (titleText || '已关联')
          : '未关联';
      }}
      if (!select) return;
      if (select.disabled) {{
        select.replaceChildren(new Option(normalized || '暂无源表记录', normalized));
      }} else {{
        select.value = normalized;
      }}
    }}
    function applyIdentityBindingToInbox(form, result, fallbackTargetRecordId) {{
      if (!form) return;
      const sourceRecordId = String(
        result?.source_record_id || previewValue(form, 'source_record_id') || ''
      ).trim();
      const targetRecordId = String(
        result?.target_record_id || fallbackTargetRecordId || ''
      ).trim();
      const activeItemId = String(
        result?.active_item_id || previewValue(form, 'active_item_id') || ''
      ).trim();
      const eventRecordId = String(
        result?.event_record_id
        || result?.source_event_id
        || previewValue(form, 'related_event_record_id')
        || ''
      ).trim();
      const eventTitle = String(
        result?.event_title
        || result?.event?.title
        || ''
      ).trim();
      const targetEnded = result?.target_ended === true || isEndedCandidate({{
        status: result?.target_status
          || result?.validation?.target_status
          || result?.status
          || '',
      }});
      const hasOngoingBinding = Boolean(activeItemId || targetRecordId) && !targetEnded;
      if (targetRecordId) {{
        setFormValue(form, 'target_record_id', targetRecordId);
        setFormValue(form, 'record_id', targetRecordId);
      }}
      if (activeItemId) setFormValue(form, 'active_item_id', activeItemId);
      if (hasOngoingBinding) {{
        form.dataset.action = 'update';
        form.dataset.detailMode = 'ongoing';
        form.dataset.localOnly = '';
      }}
      if (sourceRecordId) {{
        const sourceRow = Array.from(document.querySelectorAll('.notice-row')).find(row =>
          [row.getAttribute('data-source-record-id'), row.getAttribute('data-record-id')]
            .map(value => String(value || '').trim())
            .includes(sourceRecordId)
        );
        if (sourceRow) {{
          if (eventRecordId) {{
            sourceRow.setAttribute('data-source-event-id', eventRecordId);
            sourceRow.setAttribute('data-source-event-title', eventTitle || '已关联事件');
          }}
          if (targetEnded) {{
            sourceRow.classList.add('is-disabled');
            sourceRow.setAttribute('aria-disabled', 'true');
            sourceRow.setAttribute(
              'data-disabled-reason',
              '关联目标通告已结束，请刷新核验源表状态。'
            );
            sourceRow.setAttribute('data-linked-ongoing', '0');
            sourceRow.setAttribute('data-target-record-id', targetRecordId);
          }} else if (hasOngoingBinding) {{
            sourceRow.classList.add('is-disabled');
            sourceRow.setAttribute('aria-disabled', 'true');
            sourceRow.setAttribute(
              'data-disabled-reason',
              '该事项已在“未结束通告”中，请从通告处理列表继续办理。'
            );
            sourceRow.setAttribute('data-linked-ongoing', '1');
            sourceRow.setAttribute('data-action', 'update');
            sourceRow.setAttribute('data-active-item-id', activeItemId);
            sourceRow.setAttribute('data-target-record-id', targetRecordId);
          }}
        }}
      }}
      const ongoingRow = Array.from(document.querySelectorAll('.ongoing-row')).find(row => {{
        const identities = [
          row.getAttribute('data-active-item-id'),
          row.getAttribute('data-target-record-id'),
          row.getAttribute('data-record-id'),
        ].map(value => String(value || '').trim()).filter(Boolean);
        return (activeItemId && identities.includes(activeItemId))
          || (targetRecordId && identities.includes(targetRecordId));
      }});
      if (ongoingRow) {{
        ongoingRow.setAttribute('data-source-record-id', sourceRecordId);
        if (eventRecordId) {{
          ongoingRow.setAttribute('data-source-event-id', eventRecordId);
          ongoingRow.setAttribute('data-source-event-title', eventTitle || '已关联事件');
        }}
        if (targetRecordId) {{
          ongoingRow.setAttribute('data-target-record-id', targetRecordId);
          ongoingRow.setAttribute('data-record-id', targetRecordId);
        }}
      }}
    }}
    async function refreshTaskInboxAfterIdentityBinding() {{
      clearLiteHtmlCache();
      const scrollPositions = captureWorkspaceScroll();
      await navigateLite(location.pathname + location.search, {{
        push: false,
        label: '正在更新关联状态...',
        workspaceSwitch: true,
      }});
      restoreWorkspaceScroll(scrollPositions);
    }}
    let liteSitePhotos = [];
    let liteExistingSitePhotos = [];
    let liteSitePhotoSignature = '';
    let liteActiveImagePanel = 'site';
    function parsePanelImages(panel) {{
      try {{
        const parsed = JSON.parse(panel?.dataset.existingImages || '[]');
        return Array.isArray(parsed) ? parsed.filter(item => {{
          const preview = String(item?.preview_url || '');
          return item && typeof item === 'object' && (preview.startsWith('/api/notice-images/') || preview.startsWith('blob:'));
        }}) : [];
      }} catch {{
        return [];
      }}
    }}
    function syncImagePanelsFromRow(form, row) {{
      if (!form || !row) return;
      const sitePanel = form.querySelector('[data-site-photo-panel]');
      if (sitePanel) sitePanel.dataset.existingImages = row.getAttribute('data-site-photo-images') || '[]';
      const aliPanel = form.querySelector('[data-ali-confirmation-panel]');
      if (aliPanel) {{
        aliPanel.dataset.existingCount = row.getAttribute('data-ali-confirmation-count') || '0';
        aliPanel.dataset.existingImages = row.getAttribute('data-ali-confirmation-images') || '[]';
        aliPanel.dataset.confirmed = row.getAttribute('data-ali-confirmation-confirmed') || '0';
        aliPanel.dataset.freshForToday = row.getAttribute('data-ali-confirmation-fresh') || '0';
        aliPanel.dataset.targetRecordId = row.getAttribute('data-target-record-id') || '';
      }}
    }}
    function appendImagePreview(chip, item, alt) {{
      const previewUrl = String(item?.preview_url || '');
      if (!(previewUrl.startsWith('/api/notice-images/') || previewUrl.startsWith('blob:'))) return;
      const preview = document.createElement('button');
      preview.type = 'button';
      preview.className = 'site-photo-preview';
      preview.title = `点击放大：${{alt}}`;
      preview.setAttribute('aria-label', preview.title);
      const image = document.createElement('img');
      image.className = 'site-photo-thumb';
      image.src = previewUrl;
      image.alt = alt;
      image.loading = 'lazy';
      preview.append(image);
      preview.onclick = () => openChangeScreenshotPreview(previewUrl, alt);
      chip.classList.add('has-preview');
      chip.append(preview);
    }}
    function imageItemsWithLocalPreviews(_items, localItems) {{
      return (localItems || []).filter(item => String(item?.preview_url || '').startsWith('/api/notice-images/') || String(item?.preview_url || '').startsWith('blob:'));
    }}
    function persistAliImageOnRows(targetRecordId, items, freshForToday) {{
      if (!targetRecordId) return;
      const normalized = Array.isArray(items) ? items.filter(Boolean) : (items ? [items] : []);
      const serialized = JSON.stringify(normalized);
      document.querySelectorAll('.ongoing-row,.notice-row').forEach(row => {{
        if (String(row.getAttribute('data-target-record-id') || '') !== targetRecordId) return;
        row.setAttribute('data-ali-confirmation-count', String(normalized.length));
        row.setAttribute('data-ali-confirmation-images', serialized);
        row.setAttribute('data-ali-confirmation-confirmed', '0');
        row.setAttribute('data-ali-confirmation-fresh', freshForToday ? '1' : '0');
      }});
    }}
    function sitePhotoSignature(form) {{
      if (!form) return '';
      return [
        previewValue(form, 'scope'),
        previewValue(form, 'work_type'),
        previewValue(form, 'active_item_id'),
        previewValue(form, 'target_record_id'),
        previewValue(form, 'source_record_id'),
        previewValue(form, 'record_id'),
        previewValue(form, 'manual_id'),
      ].join('|');
    }}
    function localNoticeImageIdentity(form) {{
      if (!form) return '';
      const workType = previewValue(form, 'work_type') || form.dataset.workType || '';
      const identity = previewValue(form, 'source_record_id')
        || previewValue(form, 'manual_id')
        || previewValue(form, 'active_item_id')
        || previewValue(form, 'target_record_id')
        || previewValue(form, 'record_id');
      return identity ? `${{workType}}:${{identity}}` : '';
    }}
    let liteLocalImageLoadSequence = 0;
    function invalidateLocalNoticeImageLoad() {{ liteLocalImageLoadSequence += 1; }}
    function mergeNoticeImageItems(existing, local) {{
      const merged = [], tokenIndexes = new Map(), localIndexes = new Map(), hashIndexes = new Map();
      for (const item of [...(existing||[]),...(local||[])]) {{
        const token = String(item?.file_token || item?.token || '');
        const localId = String(item?.local_image_id || '');
        const hash = String(item?.sha256 || '');
        let index = token && tokenIndexes.has(token) ? tokenIndexes.get(token) : (localId && localIndexes.has(localId) ? localIndexes.get(localId) : (hash && hashIndexes.has(hash) ? hashIndexes.get(hash) : -1));
        if (index < 0) {{ index = merged.length; merged.push(item); }}
        else merged[index] = {{...merged[index],...item}};
        if (token) tokenIndexes.set(token,index);
        if (localId) localIndexes.set(localId,index);
        if (hash) hashIndexes.set(hash,index);
      }}
      return merged;
    }}
    async function loadLocalNoticeImages(form) {{
      const identity = localNoticeImageIdentity(form);
      if (!identity) return;
      const signature = sitePhotoSignature(form);
      const sequence = ++liteLocalImageLoadSequence;
      const response = await fetch(`/api/notice-image-drafts?identity=${{encodeURIComponent(identity)}}&scope=${{encodeURIComponent(previewValue(form,'scope')||getCurrentScope())}}`, {{ credentials:'same-origin' }});
      const data = await response.json().catch(() => ({{}}));
      if (!response.ok || data.ok === false || sequence !== liteLocalImageLoadSequence) return;
      if (!form.isConnected || signature !== sitePhotoSignature(form) || identity !== localNoticeImageIdentity(form)) return;
      const items = Array.isArray(data?.data?.items) ? data.data.items : [];
      const targetId = previewValue(form,'target_record_id');
      const siteItems = items.filter(item => item.kind === 'site' && (!item.target_record_id || item.target_record_id === targetId));
      const sitePending = siteItems.filter(item => !item.target_written);
      const siteWritten = siteItems.filter(item => item.target_written);
      const sitePanel = form.querySelector('[data-site-photo-panel]');
      if (sitePanel) {{
        if (siteWritten.length) liteExistingSitePhotos = mergeNoticeImageItems(liteExistingSitePhotos,siteWritten);
        const pendingById = new Map(liteSitePhotos.map(item => [item.local_image_id,item]));
        liteSitePhotos = sitePending.map(item => ({{...pendingById.get(item.local_image_id), ...item}}));
        sitePanel.dataset.existingCount = String(Math.max(Number(sitePanel.dataset.existingCount || 0), liteExistingSitePhotos.length));
        updateSitePhotoUi(form);
      }}
      const aliItems = items.filter(item => item.kind === 'ali');
      const aliWritten = aliItems.filter(item => item.target_written);
      const aliPending = aliItems.filter(item => !item.target_written);
      const aliPanel = form.querySelector('[data-ali-confirmation-panel]');
      if (aliPanel) {{
        if (aliWritten.length) {{
          const mergedAli = mergeNoticeImageItems(parsePanelImages(aliPanel),aliWritten);
          aliPanel.dataset.existingImages = JSON.stringify(mergedAli);
          aliPanel.dataset.existingCount = String(Math.max(Number(aliPanel.dataset.existingCount || 0), mergedAli.length));
        }}
        liteAliConfirmationImage = aliPending.length ? aliPending[aliPending.length - 1] : null;
        updateAliConfirmationUi(form);
      }}
    }}
    function parseSitePhotosFromForm(form) {{
      const hidden = form?.querySelector('[name="site_photos_json"]');
      if (!hidden) return [];
      try {{
        const parsed = JSON.parse(hidden.value || '[]');
        return Array.isArray(parsed)
          ? parsed.filter(item => item && typeof item === 'object' && (item.upload_id || item.local_image_id || item.file_token))
          : [];
      }} catch {{
        return [];
      }}
    }}
    function resetSitePhotoState(form, existingCount) {{
      if (!form) return;
      const panel = form.querySelector('[data-site-photo-panel]');
      const hiddenJson = form.querySelector('[name="site_photos_json"]');
      if (!panel || !hiddenJson) {{
        liteSitePhotos = [];
        liteExistingSitePhotos = [];
        liteSitePhotoSignature = '';
        return;
      }}
      const countField = form.querySelector('[name="site_photo_count"]');
      const count = Math.max(0, Number(existingCount ?? countField?.value ?? panel.dataset.existingCount ?? 0) || 0);
      panel.dataset.existingCount = String(count);
      liteExistingSitePhotos = parsePanelImages(panel);
      liteSitePhotos = parseSitePhotosFromForm(form);
      liteSitePhotoSignature = sitePhotoSignature(form);
      updateSitePhotoUi(form);
      loadLocalNoticeImages(form).catch(() => null);
    }}
    function ensureSitePhotoState(form) {{
      if (!form) return;
      if (sitePhotoSignature(form) !== liteSitePhotoSignature) resetSitePhotoState(form);
    }}
    function updateSitePhotoUi(form) {{
      if (!form) return;
      const panel = form.querySelector('[data-site-photo-panel]');
      const hiddenJson = form.querySelector('[name="site_photos_json"]');
      const countField = form.querySelector('[name="site_photo_count"]');
      if (!panel || !hiddenJson || !countField) return;
      const existing = Math.max(0, Number(panel.dataset.existingCount || countField.value || 0) || 0);
      const uploaded = liteSitePhotos.length;
      const total = existing + uploaded;
      hiddenJson.value = JSON.stringify(liteSitePhotos);
      countField.value = String(total);
      const badge = document.getElementById('lite-site-photo-badge');
      if (badge) badge.textContent = total > 0 ? `已累计 ${{total}} 张` : '待添加';
      const status = document.getElementById('lite-site-photo-status');
      if (status) {{
        status.textContent = existing > 0 && !liteExistingSitePhotos.length
          ? `已有 ${{existing}} 张现场照片，本机无图片副本。`
          : total > 0
          ? `已累计 ${{total}} 张现场照片，可用于结束校验。`
          : '开始、更新、结束任意一次上传 1 张现场照片后，即可满足结束要求。';
      }}
      const list = document.getElementById('lite-site-photo-list');
      if (list) {{
        const existingItems = liteExistingSitePhotos.map((item, index) => {{
          const chip = document.createElement('span');
          chip.className = 'site-photo-item';
          appendImagePreview(chip, item, `已上传现场照片${{index + 1}}`);
          const label = document.createElement('span');
          label.textContent = item.file_name || `已上传现场照片${{index + 1}}`;
          chip.append(label);
          return chip;
        }});
        const items = liteSitePhotos.map((item, index) => {{
          const chip = document.createElement('span');
          chip.className = 'site-photo-item';
          appendImagePreview(chip, item, `现场照片${{index + 1}}`);
          const label = document.createElement('span');
          label.textContent = item.file_name || `现场照片${{index + 1}}`;
          const remove = document.createElement('button');
          remove.className = 'site-photo-remove';
          remove.type = 'button';
          remove.setAttribute('data-site-photo-remove', String(index));
          remove.setAttribute('aria-label', '移除现场照片');
          remove.textContent = '×';
          chip.append(label, remove);
          return chip;
        }});
        list.replaceChildren(...existingItems, ...items);
      }}
      updateActionAvailability(form);
    }}
    function sitePhotoPayload(form) {{
      ensureSitePhotoState(form);
      return liteSitePhotos.map(item => ({{
        upload_id: String(item.upload_id || ''),
        local_image_id: String(item.local_image_id || ''),
        file_token: String(item.file_token || ''),
        file_name: String(item.file_name || 'site_photo.png'),
        mime_type: String(item.mime_type || item.content_type || 'image/png'),
        size: Number(item.size || 0),
      }})).filter(item => item.upload_id || item.local_image_id || item.file_token);
    }}
    async function uploadSitePhotoFile(file, form, kind = 'site', options = {{}}) {{
      if (!file || !form) return null;
      const imageLabel = kind === 'ali' ? '阿里确认截图' : '现场照片';
      if (!String(file.type || '').startsWith('image/')) throw new Error(`只能上传图片作为${{imageLabel}}。`);
      if (file.size > 8 * 1024 * 1024) throw new Error(`${{imageLabel}}不能超过 8MB。`);
      const identity = String(options.identity || localNoticeImageIdentity(form));
      const scope = String(options.scope || previewValue(form,'scope') || getCurrentScope());
      const targetRecordId = String(options.targetRecordId || '');
      const url = '/api/notice-attachments?file_name=' + encodeURIComponent(file.name || 'site_photo.png')
        + '&identity=' + encodeURIComponent(identity) + '&kind=' + encodeURIComponent(kind)
        + '&scope=' + encodeURIComponent(scope)
        + (targetRecordId ? '&target_record_id=' + encodeURIComponent(targetRecordId) : '');
      const response = await fetch(url, {{
        method: 'POST',
        headers: {{ 'Content-Type': file.type || 'image/png' }},
        body: file,
        credentials: 'same-origin',
      }});
      const data = await response.json().catch(() => ({{}}));
      if (handleLiteAuthRequired(response, data)) return null;
      if (!response.ok || data.ok === false) throw new Error(data.error || data.message || `${{imageLabel}}上传失败`);
      const item = data.data || data;
      if (!item.upload_id) throw new Error(`${{imageLabel}}上传返回缺少 upload_id`);
      return {{
        ...item,
        upload_id: item.upload_id,
        file_name: item.file_name || file.name || 'site_photo.png',
        mime_type: item.mime_type || file.type || 'image/png',
        size: item.size || file.size || 0,
      }};
    }}
    async function handleSitePhotoFiles(files, form) {{
      const panel = form?.querySelector('[data-site-photo-panel]');
      if (!panel) return;
      ensureSitePhotoState(form);
      const fileItems = Array.from(files || []).filter(Boolean);
      if (!fileItems.length) return;
      invalidateLocalNoticeImageLoad();
      const signature = sitePhotoSignature(form);
      const status = document.getElementById('lite-site-photo-status');
      panel.classList.add('uploading');
      if (status) status.textContent = '现场照片上传中...';
      const uploaded = [];
      try {{
        for (const file of fileItems) {{
          const item = await uploadSitePhotoFile(file, form, 'site');
          if (!form.isConnected || signature !== sitePhotoSignature(form)) return;
          if (item) uploaded.push({{ ...item, preview_url: item.preview_url || URL.createObjectURL(file) }});
        }}
        liteSitePhotos = mergeNoticeImageItems(liteSitePhotos, uploaded);
        setLiteFormDirty(true);
        updateSitePhotoUi(form);
        setLiteStatus(`已添加现场照片 ${{uploaded.length}} 张`);
      }} catch (error) {{
        if (status) status.textContent = error && error.message ? error.message : '现场照片上传失败';
        showLiteError(error && error.message ? error.message : '现场照片上传失败');
      }} finally {{
        panel.classList.remove('uploading');
        const input = form.querySelector('#lite-site-photo-input');
        if (input) input.value = '';
      }}
    }}
    let liteAliConfirmationImage = null;
    function resetAliConfirmationState(form) {{
      const panel = form?.querySelector('[data-ali-confirmation-panel]');
      const hidden = form?.querySelector('[name="ali_confirmation_images_json"]');
      if (String(liteAliConfirmationImage?.preview_url || '').startsWith('blob:')) {{
        URL.revokeObjectURL(liteAliConfirmationImage.preview_url);
      }}
      if (!panel || !hidden) {{
        liteAliConfirmationImage = null;
        return;
      }}
      try {{
        const parsed = JSON.parse(hidden.value || '[]');
        liteAliConfirmationImage = Array.isArray(parsed) && parsed[0] ? parsed[0] : null;
      }} catch {{
        liteAliConfirmationImage = null;
      }}
      updateAliConfirmationUi(form);
    }}
    function requiresAliConfirmation(form, panel) {{
      if (!panel) return false;
      if (panel.dataset.workType !== 'maintenance' || panel.dataset.required === '1') return true;
      const fields = ['title', 'content', 'reason', 'impact', 'progress', 'location'];
      const values = fields.map(key => previewValue(form, key));
      return String(previewValue(form, 'content') || '').includes('水质循环')
        && ['水质维护', '非计划性'].every(word => values.some(value => String(value || '').includes(word)));
    }}
    function aliConfirmationPayload(form) {{
      const panel = form?.querySelector('[data-ali-confirmation-panel]');
      if (!requiresAliConfirmation(form, panel) || !liteAliConfirmationImage || liteAliConfirmationImage.remote_uploaded) return [];
      return [{{
        upload_id: String(liteAliConfirmationImage.upload_id || ''),
        local_image_id: String(liteAliConfirmationImage.local_image_id || ''),
        file_token: String(liteAliConfirmationImage.file_token || ''),
        file_name: String(liteAliConfirmationImage.file_name || 'ali_confirmation.png'),
        mime_type: String(liteAliConfirmationImage.mime_type || 'image/png'),
        size: Number(liteAliConfirmationImage.size || 0),
      }}].filter(item => item.upload_id || item.local_image_id || item.file_token);
    }}
    function showAliConfirmationResult(form, message = '', tone = 'success') {{
      const box = form?.querySelector('[data-ali-upload-result]');
      if (!box) return;
      box.textContent = String(message || '');
      box.className = `ali-upload-result ${{tone || 'success'}}`;
      box.hidden = !message;
    }}
    function updateAliConfirmationUi(form) {{
      const panel = form?.querySelector('[data-ali-confirmation-panel]');
      const hidden = form?.querySelector('[name="ali_confirmation_images_json"]');
      if (!panel || !hidden) return;
      panel.hidden = !requiresAliConfirmation(form, panel);
      hidden.value = JSON.stringify(aliConfirmationPayload(form));
      const existing = Number(panel.dataset.existingCount || 0) || 0;
      const existingImages = parsePanelImages(panel);
      const confirmed = panel.dataset.confirmed === '1';
      const selected = Boolean(liteAliConfirmationImage);
      const badge = document.getElementById('lite-ali-confirmation-badge');
      if (badge) badge.textContent = confirmed && !selected ? 'H楼已确认' : (existing || liteAliConfirmationImage?.remote_uploaded ? '待H楼确认' : '待上传');
      const status = document.getElementById('lite-ali-confirmation-status');
      if (status) status.textContent = liteAliConfirmationImage?.remote_uploaded
        ? '截图已上传，等待H楼确认'
        : liteAliConfirmationImage?.staged
        ? '已暂存，将随开始通告上传'
        : selected
        ? `已选择：${{liteAliConfirmationImage.file_name || '阿里确认截图'}}，点击“上传”继续`
        : (confirmed
          ? 'H楼已确认'
          : (existing
            ? (existingImages.length ? '截图已上传，等待H楼确认' : '截图已写入目标表，本机无图片副本，可重新上传')
            : '尚未上传'));
      const list = document.getElementById('lite-ali-confirmation-file');
      if (list) {{
        const visibleImages = liteAliConfirmationImage
          ? existingImages.concat([liteAliConfirmationImage])
          : existingImages;
        if (!visibleImages.length) list.replaceChildren();
        else list.replaceChildren(...visibleImages.map(visibleImage => {{
          const chip = document.createElement('span');
          chip.className = 'site-photo-item';
          appendImagePreview(chip, visibleImage, '阿里确认截图');
          const label = document.createElement('span');
          label.textContent = visibleImage.file_name || '阿里确认截图';
          const remove = document.createElement('button');
          remove.className = 'site-photo-remove';
          remove.type = 'button';
          remove.setAttribute('data-ali-confirmation-remove', '1');
          remove.setAttribute(
            'data-file-token',
            String(visibleImage.file_token || visibleImage.token || '')
          );
          remove.setAttribute(
            'data-local-image-id',
            String(visibleImage.local_image_id || '')
          );
          remove.setAttribute('aria-label', '删除阿里确认截图');
          remove.textContent = '×';
          remove.disabled = panel.classList.contains('uploading');
          chip.append(label, remove);
          return chip;
        }}));
      }}
      const uploadNow = document.getElementById('lite-ali-confirmation-upload-now');
      if (uploadNow) uploadNow.disabled = panel.classList.contains('uploading') || !selected || Boolean(liteAliConfirmationImage?.staged || liteAliConfirmationImage?.remote_uploaded);
    }}
    async function handleAliConfirmationFile(file, form) {{
      if (!file || !form) return;
      const panel = form.querySelector('[data-ali-confirmation-panel]');
      if (!panel) return;
      const status = document.getElementById('lite-ali-confirmation-status');
      try {{
        invalidateLocalNoticeImageLoad();
        if (!String(file.type || '').startsWith('image/')) throw new Error('只能上传图片作为阿里确认截图。');
        if (file.size > 8 * 1024 * 1024) throw new Error('阿里确认截图不能超过 8MB。');
        if (String(liteAliConfirmationImage?.preview_url || '').startsWith('blob:')) {{
          URL.revokeObjectURL(liteAliConfirmationImage.preview_url);
        }}
        liteAliConfirmationImage = {{
          file,
          file_name: file.name || 'ali_confirmation.png',
          mime_type: file.type || 'image/png',
          size: file.size || 0,
          preview_url: URL.createObjectURL(file),
          upload_id: '',
          staged: false,
          remote_uploaded: false,
        }};
        if (liteDraftContext(form)) {{
          if (status) status.textContent = '正在本机暂存截图...';
          const uploaded = await uploadSitePhotoFile(file, form, 'ali');
          if (!uploaded?.upload_id) throw new Error('阿里确认截图本机暂存失败');
          liteAliConfirmationImage = {{ ...liteAliConfirmationImage, ...uploaded }};
        }}
        showAliConfirmationResult(form, '');
        updateAliConfirmationUi(form);
        setLiteFormDirty(true);
      }} catch (error) {{
        const message = error && error.message ? error.message : '阿里确认截图上传失败';
        if (status) status.textContent = message;
        showLiteError(message);
      }} finally {{
        const input = form.querySelector('#lite-ali-confirmation-input');
        if (input) input.value = '';
      }}
    }}
    async function uploadAliConfirmationNow(button) {{
      const form = button?.closest('#lite-notice-form') || document.getElementById('lite-notice-form');
      const panel = form?.querySelector('[data-ali-confirmation-panel]');
      const targetRecordId = String(panel?.dataset.targetRecordId || '').trim();
      if (!liteAliConfirmationImage) {{
        showLiteError('请先选择阿里确认截图。');
        return;
      }}
      invalidateLocalNoticeImageLoad();
      setButtonBusy(button, true);
      panel.classList.add('uploading');
      showAliConfirmationResult(form, '正在上传并校验阿里确认截图...', 'working');
      updateAliConfirmationUi(form);
      try {{
        if (!liteAliConfirmationImage.upload_id && !liteAliConfirmationImage.local_image_id) {{
          const uploaded = await uploadSitePhotoFile(liteAliConfirmationImage.file, form, 'ali');
          if (!uploaded?.upload_id) throw new Error('阿里确认截图上传失败');
          liteAliConfirmationImage = {{ ...liteAliConfirmationImage, ...uploaded }};
        }}
        if (!targetRecordId || (panel.dataset.workType === 'maintenance' && panel.dataset.required !== '1')) {{
          liteAliConfirmationImage.staged = true;
          updateAliConfirmationUi(form);
          showAliConfirmationResult(form, '截图已在本机暂存，发送通告时将一并上传。', 'success');
          showLiteSuccess('阿里确认截图已暂存');
          return;
        }}
        const item = aliConfirmationPayload(form)[0];
        if (!item?.upload_id && !item?.local_image_id) throw new Error('阿里确认截图缺少本地图片记录');
        const response = await fetch(`/api/change-confirmations/${{encodeURIComponent(targetRecordId)}}/screenshot`, {{
          method: 'POST',
          credentials: 'same-origin',
          headers: {{ 'Content-Type': 'application/json' }},
          body: JSON.stringify({{ upload_id: item.upload_id, local_image_id: item.local_image_id || '', work_type: panel.dataset.workType || '' }}),
        }});
        const data = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, data)) return;
        if (!response.ok || data.ok === false) throw new Error(data.error || '阿里确认截图写入失败');
        const result = data.data || data;
        const localPreview = String(liteAliConfirmationImage?.preview_url || '');
        const localImageId = String(liteAliConfirmationImage?.local_image_id || '');
        const resultImages = (Array.isArray(result.local_screenshot_items)
          ? result.local_screenshot_items
          : []).filter(entry => entry?.target_written && String(entry?.preview_url || '').startsWith('/api/notice-images/'));
        const screenshotItems = resultImages.length
          ? resultImages
          : mergeNoticeImageItems(
              parsePanelImages(panel),
              [{{
                ...liteAliConfirmationImage,
                preview_url: localPreview,
                local_image_id: localImageId,
                remote_uploaded: true,
              }}],
            );
        if (String(liteAliConfirmationImage?.preview_url || '').startsWith('blob:')) {{
          URL.revokeObjectURL(liteAliConfirmationImage.preview_url);
        }}
        liteAliConfirmationImage = null;
        panel.dataset.existingCount = String(Math.max(Number(result.screenshot_count || 0), screenshotItems.length));
        panel.dataset.confirmed = '0';
        const freshForToday = result.screenshot_fresh_for_today === true;
        panel.dataset.freshForToday = freshForToday ? '1' : '0';
        panel.dataset.existingImages = JSON.stringify(screenshotItems);
        persistAliImageOnRows(targetRecordId, screenshotItems, freshForToday);
        updateAliConfirmationUi(form);
        const successMessage = result.last_error
          ? `上传成功：截图已保存；H楼通知暂未发出，后台将重试。${{result.last_error}}`
          : '上传成功：截图已保存，关闭页面不影响，当前等待H楼确认。';
        showAliConfirmationResult(form, successMessage, result.last_error ? 'warn' : 'success');
        showLiteSuccess(successMessage);
      }} catch (error) {{
        const message = error && error.message ? error.message : '阿里确认截图写入失败';
        showAliConfirmationResult(form, message, 'failed');
        showLiteError(message);
      }} finally {{
        panel.classList.remove('uploading');
        setButtonBusy(button, false);
        updateAliConfirmationUi(form);
      }}
    }}
    async function removeAliConfirmationImage(button) {{
      const form = button?.closest('#lite-notice-form') || document.getElementById('lite-notice-form');
      const panel = form?.querySelector('[data-ali-confirmation-panel]');
      if (!panel) return;
      invalidateLocalNoticeImageLoad();
      const targetRecordId = String(panel.dataset.targetRecordId || '').trim();
      const fileToken = String(button?.getAttribute('data-file-token') || '').trim();
      const buttonLocalImageId = String(button?.getAttribute('data-local-image-id') || '').trim();
      const existing = Number(panel.dataset.existingCount || 0) > 0;
      if (liteAliConfirmationImage && !fileToken) {{
        deletePendingNoticeImage(liteAliConfirmationImage);
        if (String(liteAliConfirmationImage.preview_url || '').startsWith('blob:')) {{
          URL.revokeObjectURL(liteAliConfirmationImage.preview_url);
        }}
        liteAliConfirmationImage = null;
        updateAliConfirmationUi(form);
        setLiteStatus(existing ? '已取消更换，保留原阿里确认截图' : '已移除阿里确认截图');
        return;
      }}
      const remoteImage = existing || Boolean(liteAliConfirmationImage?.remote_uploaded);
      if (!remoteImage || !targetRecordId) {{
        if (String(liteAliConfirmationImage?.preview_url || '').startsWith('blob:')) {{
          URL.revokeObjectURL(liteAliConfirmationImage.preview_url);
        }}
        liteAliConfirmationImage = null;
        updateAliConfirmationUi(form);
        setLiteStatus('已移除阿里确认截图');
        return;
      }}
      setButtonBusy(button, true);
      panel.classList.add('uploading');
      updateAliConfirmationUi(form);
      try {{
        const query = buttonLocalImageId
          ? `?local_image_id=${{encodeURIComponent(buttonLocalImageId)}}`
          : (fileToken ? `?file_token=${{encodeURIComponent(fileToken)}}` : '');
        const response = await fetch(`/api/change-confirmations/${{encodeURIComponent(targetRecordId)}}/screenshot${{query}}`, {{
          method: 'DELETE',
          credentials: 'same-origin',
        }});
        const data = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, data)) return;
        if (!response.ok || data.ok === false) throw new Error(data.error || '阿里确认截图删除失败');
        if (!fileToken) liteAliConfirmationImage = null;
        const result = data.data || data;
        const screenshotItems = parsePanelImages(panel).filter(item =>
          String(item.local_image_id || '') !== buttonLocalImageId
          && String(item.file_token || item.token || '') !== fileToken
        );
        panel.dataset.existingCount = String(Math.max(Number(result.screenshot_count || 0), screenshotItems.length));
        panel.dataset.existingImages = JSON.stringify(screenshotItems);
        panel.dataset.confirmed = '0';
        panel.dataset.freshForToday = '0';
        persistAliImageOnRows(targetRecordId, screenshotItems, false);
        if (buttonLocalImageId) await fetch(`/api/notice-images/${{encodeURIComponent(buttonLocalImageId)}}`, {{ method:'DELETE', credentials:'same-origin' }}).catch(() => null);
        updateAliConfirmationUi(form);
        setLiteStatus('阿里确认截图已删除，H楼确认已重置');
      }} catch (error) {{
        showLiteError(error && error.message ? error.message : '阿里确认截图删除失败');
      }} finally {{
        panel.classList.remove('uploading');
        setButtonBusy(button, false);
        updateAliConfirmationUi(form);
      }}
    }}
    function isTextEditingTarget(target) {{
      if (!(target instanceof Element)) return false;
      if (target.closest('[data-site-photo-panel], [data-ali-confirmation-panel]')) return false;
      return Boolean(target.closest('input, textarea, select, [contenteditable="true"]'));
    }}
    function clipboardImageFiles(event) {{
      const data = event.clipboardData;
      if (!data) return [];
      const files = [];
      Array.from(data.files || []).forEach(file => {{
        if (file && String(file.type || '').startsWith('image/')) files.push(file);
      }});
      Array.from(data.items || []).forEach((item, index) => {{
        if (!item || item.kind !== 'file' || !String(item.type || '').startsWith('image/')) return;
        const file = item.getAsFile && item.getAsFile();
        if (!file) return;
        const named = file.name ? file : new File(
          [file],
          `粘贴现场照片${{Date.now()}}_${{index + 1}}.${{String(file.type || 'image/png').split('/')[1] || 'png'}}`,
          {{ type: file.type || 'image/png' }}
        );
        if (!files.some(existing => existing === named || (existing.size === named.size && existing.type === named.type && existing.name === named.name))) {{
          files.push(named);
        }}
      }});
      return files;
    }}
    function sitePhotoPanelFromTarget(target) {{
      const element = target instanceof Element ? target : null;
      return element?.closest('[data-site-photo-panel]') || document.querySelector('#lite-notice-form [data-site-photo-panel]');
    }}
    function sitePhotoDropFromTarget(target) {{
      const panel = sitePhotoPanelFromTarget(target);
      return panel?.querySelector('.site-photo-drop') || null;
    }}
    async function handleSitePhotoPaste(event) {{
      const target = event.target instanceof Element ? event.target : null;
      const confirmationModal = changeConfirmationModal();
      if (confirmationModal && !confirmationModal.hidden) {{
        const files = clipboardImageFiles(event);
        if (!files.length) {{
          setLiteStatus('剪贴板里没有可用图片');
          return;
        }}
        const focusedRecordId = String(
          target?.closest('[data-change-confirmation-upload-zone]')?.getAttribute('data-change-confirmation-upload-zone')
          || liteActiveChangeConfirmationRecordId
          || ''
        ).trim();
        event.preventDefault();
        if (!focusedRecordId) {{
          setLiteStatus('请先点击需要上传截图的变更通告');
          return;
        }}
        await stageChangeConfirmationFile(focusedRecordId, files[0]);
        return;
      }}
      if (isTextEditingTarget(target)) return;
      const aliPanel = target?.closest('[data-ali-confirmation-panel]')
        || (liteActiveImagePanel === 'ali' ? document.querySelector('#lite-notice-form [data-ali-confirmation-panel]') : null);
      if (aliPanel) {{
        const files = clipboardImageFiles(event);
        if (!files.length) {{
          const status = document.getElementById('lite-ali-confirmation-status');
          if (status) status.textContent = '剪贴板里没有图片。请复制截图/图片文件后再粘贴。';
          return;
        }}
        event.preventDefault();
        const form = aliPanel.closest('#lite-notice-form') || document.getElementById('lite-notice-form');
        await handleAliConfirmationFile(files[0], form);
        return;
      }}
      const panel = sitePhotoPanelFromTarget(target);
      if (!panel) return;
      const files = clipboardImageFiles(event);
      if (!files.length) {{
        if (target?.closest('[data-site-photo-panel]')) {{
          const status = document.getElementById('lite-site-photo-status');
          if (status) status.textContent = '剪贴板里没有图片。请复制截图/图片文件后再粘贴。';
          setLiteStatus('剪贴板里没有可上传的现场照片');
        }}
        return;
      }}
      event.preventDefault();
      const form = panel.closest('#lite-notice-form') || document.getElementById('lite-notice-form');
      const drop = panel.querySelector('.site-photo-drop');
      if (drop) drop.classList.add('dragover');
      try {{
        await handleSitePhotoFiles(files, form);
      }} finally {{
        if (drop) drop.classList.remove('dragover');
      }}
    }}
    function setDetailModeNote(text) {{
      const note = document.querySelector('.detail-mode-note');
      if (!note) return;
      note.textContent = text || '';
      note.hidden = !text;
    }}
    const previewTemplates = {{
      maintenance: {{
        heading: '维保通告',
        fields: [
          ['名称', 'title'], ['时间', '__range'], ['位置', 'location'],
          ['内容', 'content'], ['原因', 'reason'], ['影响', 'impact'], ['进度', 'progress']
        ]
      }},
      change: {{
        heading: '变更通告',
        fields: [
          ['名称', 'title'], ['等级', 'level'], ['时间', '__range'], ['位置', 'location'],
          ['内容', 'content'], ['原因', 'reason'], ['影响', 'impact'], ['进度', 'progress']
        ]
      }},
      repair: {{
        heading: '设备检修',
        fields: [
          ['标题', 'title'], ['地点', 'location'], ['紧急程度', 'level'], ['专业', 'specialty'],
          ['发现故障时间', 'end_time'], ['期望完成时间', 'start_time'],
          ['维修设备', 'repair_device'], ['维修故障', 'repair_fault'], ['故障类型', 'fault_type'],
          ['维修方式', 'repair_mode'], ['影响范围', 'impact'], ['故障发现方式', 'discovery'],
          ['故障现象', 'symptom'], ['故障原因（事件发生原因）', 'reason'], ['解决方案（事件解决措施）', 'solution'],
          ['备件更换情况', 'spare_parts'], ['完成情况', 'progress']
        ]
      }},
      power: {{
        heading: '上电通告',
        fields: [['名称', 'title'], ['时间', '__range'], ['柜号', 'cabinet'], ['数量', 'quantity'], ['进度', 'progress']]
      }},
      polling: {{
        heading: '设备轮巡',
        fields: [['标题', 'title'], ['时间', '__range'], ['设备', 'device'], ['内容', 'content'], ['影响', 'impact'], ['进度', 'progress']]
      }},
      adjust: {{
        heading: '设备调整',
        fields: [['名称', 'title'], ['时间', '__range'], ['位置', 'location'], ['内容', 'content'], ['原因', 'reason'], ['影响', 'impact'], ['进度', 'progress']]
      }}
    }};
    function previewValue(form, name) {{
      const field = form.querySelector(`[name="${{CSS.escape(name)}}"]`);
      return field ? String(field.value || '').trim() : '';
    }}
    function selectedBuildingCodes(form) {{
      if (!form) return [];
      return Array.from(form.querySelectorAll('[name="building_codes"]:checked'))
        .map(field => String(field.value || '').trim().toUpperCase())
        .filter((code, index, values) => ['110', 'A', 'B', 'C', 'D', 'E', 'H'].includes(code) && values.indexOf(code) === index);
    }}
    const noticeTitlePrefix = {json.dumps(NOTICE_SITE_PREFIX, ensure_ascii=False)};
    const legacyTitlePrefix = new RegExp({json.dumps(SCOPED_NOTICE_SITE_PATTERN, ensure_ascii=False)}, 'i');
    const statedTitleBuilding = new RegExp({json.dumps(TITLE_BUILDING_PATTERN, ensure_ascii=False)}, 'i');
    const titleScopeContinuation = new RegExp({json.dumps(TITLE_SCOPE_CONTINUATION, ensure_ascii=False)}, 'i');
    function requiredTitlePrefix(form) {{
      const codes = selectedBuildingCodes(form);
      return noticeTitlePrefix + (codes.length === 1 && codes[0] !== '110' ? codes[0] + '楼' : '');
    }}
    function noticeTitle(form) {{
      const workType = previewValue(form, 'work_type') || form?.dataset.workType || '';
      const title = previewValue(form, 'title');
      if (workType === 'event') return title;
      const prefix = requiredTitlePrefix(form);
      let body = title.replace(legacyTitlePrefix, '');
      if (prefix !== noticeTitlePrefix) {{
        body = body.trimStart();
        const stated = body.match(statedTitleBuilding);
        if (!stated) return prefix + body;
        if (stated[1].toUpperCase().replace('栋','楼') === prefix.slice(-2)) return prefix + body.slice(stated[0].length);
      }}
      return noticeTitlePrefix + body;
    }}
    function fillTitle(form, selectionChanged = false) {{
      const field = form?.elements.namedItem('title');
      if (!field || previewValue(form, 'work_type') === 'event') return;
      const previous = field.dataset.autoPrefix;
      const keep = previous && field.value.startsWith(previous);
      if (selectionChanged && keep) field.value = field.value.slice(previous.length);
      const automatic = !statedTitleBuilding.test(field.value.trim().replace(legacyTitlePrefix,'').trimStart());
      field.value = noticeTitle(form);
      field.dataset.autoPrefix = automatic ? requiredTitlePrefix(form) : !selectionChanged && keep ? previous : '';
    }}
    function titleIssue(form) {{
      if (previewValue(form,'work_type') === 'event') return '';
      const title = noticeTitle(form), prefix = requiredTitlePrefix(form);
      if (title === prefix) return '请在通告名称前缀后填写具体事项。';
      if (prefix !== noticeTitlePrefix && title.startsWith(prefix)) {{
        let suffix = title.slice(prefix.length), extra;
        while ((extra = suffix.match(titleScopeContinuation))) {{
          if (extra[1].toUpperCase().replace('栋','楼') !== prefix.slice(-2)) return '通告名称列出了多个楼栋，当前仅选择「' + prefix.slice(-2) + '」。';
          suffix = suffix.slice(extra[0].length);
        }}
      }}
      return title.startsWith(prefix) ? '' : '通告名称与所选楼栋不符，应以「' + prefix + '」开头。';
    }}
    function buildingLabelFromCode(code) {{
      return code === '110' ? '110站' : `${{code}}楼`;
    }}
    function syncBuildingSelection(form) {{
      const codes = selectedBuildingCodes(form);
      const buildingText = codes.map(buildingLabelFromCode).join('、');
      const hidden = form?.querySelector('[name="building"]');
      if (hidden) hidden.value = buildingText;
      const summary = form?.querySelector('[data-building-summary]');
      if (summary) summary.textContent = buildingText || '未选择';
      return codes;
    }}
    function previewDate(value) {{
      return String(value || '').trim().replace('T', ' ');
    }}
    const previewDateFieldKeys = new Set(['start_time', 'end_time', 'fault_time', 'expected_time', 'response_time']);
    function isPreviewDateField(key) {{
      return previewDateFieldKeys.has(String(key || ''));
    }}
    function previewActionLabel(action) {{
      return action === 'end' ? '结束' : (action === 'update' ? '更新' : '开始');
    }}
    const requiredUploadFields = {{
      maintenance: [
        ['title', '名称'], ['start_time', '开始时间'], ['end_time', '结束时间'],
        ['location', '位置'], ['content', '内容'], ['reason', '原因'], ['impact', '影响'],
        ['progress', '进度'], ['specialty', '专业'], ['maintenance_cycle', '维保周期'], ['execution_party', '执行方']
      ],
      change: [
        ['title', '名称'], ['level', '等级'], ['start_time', '开始时间'], ['end_time', '结束时间'],
        ['location', '位置'], ['content', '内容'], ['reason', '原因'], ['impact', '影响'],
        ['progress', '进度'], ['specialty', '专业'], ['execution_party', '执行方']
      ],
      repair: [
        ['title', '标题'], ['location', '地点'], ['level', '紧急程度'], ['specialty', '专业'],
        ['end_time', '发现故障时间'], ['start_time', '期望完成时间'],
        ['repair_device', '维修设备'], ['repair_fault', '维修故障'], ['fault_type', '故障类型'],
        ['repair_mode', '维修方式'], ['impact', '影响范围'], ['discovery', '故障发现方式'],
        ['symptom', '故障现象'], ['reason', '故障原因（事件发生原因）'], ['solution', '解决方案（事件解决措施）'], ['progress', '完成情况']
      ],
      power: [
        ['title', '名称'], ['start_time', '开始时间'], ['end_time', '结束时间'],
        ['cabinet', '柜号'], ['quantity', '数量'], ['progress', '进度'], ['specialty', '专业']
      ],
      polling: [
        ['title', '标题'], ['start_time', '开始时间'], ['end_time', '结束时间'],
        ['device', '设备'], ['content', '内容'], ['impact', '影响'], ['progress', '进度'], ['specialty', '专业']
      ],
      adjust: [
        ['title', '名称'], ['start_time', '开始时间'], ['end_time', '结束时间'],
        ['location', '位置'], ['content', '内容'], ['reason', '原因'], ['impact', '影响'],
        ['progress', '进度'], ['specialty', '专业']
      ]
    }};
    function requiredFieldsFor(workType) {{
      return requiredUploadFields[workType] || requiredUploadFields.maintenance;
    }}
    function missingRequiredFields(form) {{
      const workType = form?.querySelector('[name="work_type"]')?.value || form?.dataset.workType || 'maintenance';
      const missing = requiredFieldsFor(workType)
        .filter(([name]) => !previewValue(form, name))
        .map(([, label]) => label);
      if (!selectedBuildingCodes(form).length) missing.unshift('楼栋/范围');
      const robotField=form?.querySelector('[name="dingtalk_robot_ids_json"]');
      if(robotField){{try{{const ids=JSON.parse(robotField.value||'[]');if(!Array.isArray(ids)||!ids.length)missing.unshift('钉钉机器人（必选）');}}catch{{missing.unshift('钉钉机器人（必选）');}}}}
      if (
        ['maintenance', 'polling', 'adjust'].includes(workType)
        && String(form?.dataset.action || 'start') === 'start'
        && !pollingWorkOrderExempt(form)
        && !(litePollingSelection && litePollingSelection.work_type === workType && litePollingSelection.identity === sitePhotoSignature(form))
      ) missing.push(`${{pollingSopLabel()}} SOP/人员`);
      return missing;
    }}
    function manualBindingIssue(form) {{
      if (!form || previewValue(form, 'manual_binding_required') !== '1' || String(form.dataset.action || '') !== 'start') return '';
      const choice = previewValue(form, 'manual_binding_choice');
      if (form.dataset.requiredPlan && (choice !== 'bind' || !previewValue(form,'source_record_id'))) return '此通告须先确认绑定本期计划';
      if (!choice) return '请选择绑定计划通告或不绑定';
      if (choice === 'bind' && !previewValue(form, 'source_record_id')) return '请选择要绑定的计划通告';
      if (!['bind', 'unbound'].includes(choice)) return '计划通告绑定方式无效';
      return '';
    }}
    function parseLiteDateTime(value) {{
      const raw = String(value || '').trim();
      if (!raw) return null;
      const normalized = raw.replace('T', ' ');
      const match = normalized.match(/^(\\d{{4}})-(\\d{{1,2}})-(\\d{{1,2}})\\s+(\\d{{1,2}}):(\\d{{1,2}})/);
      if (!match) return null;
      const [, year, month, day, hour, minute] = match;
      const parsed = new Date(
        Number(year),
        Number(month) - 1,
        Number(day),
        Number(hour),
        Number(minute),
        0,
        0
      );
      return Number.isNaN(parsed.getTime()) ? null : parsed;
    }}
    function noticeDurationIssue(form) {{
      const workType = form?.querySelector('[name="work_type"]')?.value || form?.dataset.workType || 'maintenance';
      const startName = workType === 'repair' ? 'end_time' : 'start_time';
      const endName = workType === 'repair' ? 'start_time' : 'end_time';
      const startLabel = workType === 'repair' ? '发现故障时间' : '开始时间';
      const endLabel = workType === 'repair' ? '期望完成时间' : '结束时间';
      const start = parseLiteDateTime(previewValue(form, startName));
      const end = parseLiteDateTime(previewValue(form, endName));
      if (!start || !end) return '';
      if (end.getTime() - start.getTime() < 60 * 60 * 1000) {{
        return `${{startLabel}}和${{endLabel}}之间不能少于1小时。`;
      }}
      return '';
    }}
    function buildPreviewLine(form, label, key) {{
      let value = '';
      if (key === '__range') {{
        const start = previewDate(previewValue(form, 'start_time'));
        const end = previewDate(previewValue(form, 'end_time'));
        value = start && end ? `${{start}}~${{end}}` : (start || end);
      }} else {{
        const rawValue = key==='title' ? noticeTitle(form) : previewValue(form, key);
        value = isPreviewDateField(key) ? previewDate(rawValue) : rawValue;
      }}
      return `【${{label}}】${{value}}`;
    }}
    function updateMaintenanceCycleWarnings(form) {{
      const panel = form?.querySelector('#lite-cycle-warning');
      if (!panel) return [];
      let rules = [];
      try {{ rules = JSON.parse(form.dataset.maintenanceCycleRules || '[]'); }} catch {{}}
      if (!Array.isArray(rules)) rules = [];
      const owner = new Map();
      for (const rule of rules) for (const alias of rule.aliases || []) if (typeof alias === 'string' && alias) owner.set(alias, rule);
      const aliases = [...owner.keys()].sort((a,b)=>b.length-a.length);
      const durationPattern = {_json_dumps(MAINTENANCE_CYCLE_DURATION_PATTERN)};
      function interval(term) {{
        if (owner.has(term)) return owner.get(term).interval.join(':');
        const match = new RegExp('^(?:'+durationPattern+')$').exec(term);
        if (!match) return '';
        const [,quantity,unit] = match;
        if(unit==='月'&&!term.includes('个')&&!/^(每|按|隔)/.test(term)&&!/(一次|1次|\\/次)$/.test(term))return '';
        let count = quantity === '半' ? 0.5 : Number(quantity);
        if (Number.isNaN(count)) {{
          count=0;let digit=0;
          const digits={{零:0,〇:0,一:1,二:2,两:2,三:3,四:4,五:5,六:6,七:7,八:8,九:9}};
          for (const char of quantity) if (char in digits) digit=digits[char]; else {{ count+=(digit||1)*({{十:10,百:100,千:1000}}[char]);digit=0; }}
          count+=digit;
        }}
        if(count<=0||['年','年度'].includes(unit)&&count>=1000)return '';
        return (['星期','周','天','日'].includes(unit)?'day':'month')+':'+count*({{季度:3,季:3,年:12,年度:12,星期:7,周:7}}[unit]||1);
      }}
      const pattern=aliases.map(term=>term.replace(/[.*+?^${{}}()|[\\]\\\\]/g,'\\\\$&')).join('|')+'|'+durationPattern;
      const enabled = previewValue(form, 'work_type') === 'maintenance' && previewValue(form, 'notice_type') === '维保通告';
      const selected=previewValue(form,'maintenance_cycle').trim(),cycle=enabled?interval(selected):'';
      const warnings = [];
      for (const [field,label] of [['content','内容'],['reason','原因']]) {{
        const control = form.querySelector(`[name="${{field}}"]`), value = previewValue(form, field), terms = new Set();
        if (cycle) for (const match of value.replace(new RegExp({_json_dumps(MAINTENANCE_CYCLE_DATE_PATTERN)},'g'),' ').matchAll(new RegExp(pattern,'g'))) {{
          const term=match[0].trim(),found=interval(term);
          if(found&&found!==cycle)terms.add(term);
        }}
        if (control) {{
          control.classList.toggle('cycle-mismatch',terms.size>0);
          control.setCustomValidity(terms.size?'内容或原因与所选维保周期不一致，请修改后再发送。':'');
          const described = (control.getAttribute('aria-describedby')||'').split(' ').filter(id=>id&&id!=='lite-cycle-warning');
          if (terms.size) described.push('lite-cycle-warning');
          if (described.length) control.setAttribute('aria-describedby',described.join(' ')); else control.removeAttribute('aria-describedby');
        }}
        if (terms.size) warnings.push(`已选维保周期“${{owner.get(selected)?.value||selected}}”，【${{label}}】含不一致的周期“${{[...terms].join('、')}}”，请修改一致后再发送开始、更新或结束。`);
      }}
      panel.textContent = warnings.join('\\n'); panel.hidden = !warnings.length;
      return warnings;
    }}
    function updateNoticePreview(form) {{
      const targetForm = form || document.getElementById('lite-notice-form');
      const preview = document.getElementById('lite-notice-preview');
      if (!targetForm || !preview) return;
      updateMaintenanceCycleWarnings(targetForm);
      const workType = targetForm.querySelector('[name="work_type"]')?.value || targetForm.dataset.workType || 'maintenance';
      const template = previewTemplates[workType] || previewTemplates.maintenance;
      const noticeType = previewValue(targetForm, 'notice_type');
      const heading = workType === 'power' && ['上电通告', '下电通告'].includes(noticeType)
        ? noticeType
        : template.heading;
      const action = targetForm.dataset.action || 'start';
      const lines = [`【${{heading}}】状态：${{previewActionLabel(action)}}`];
      for (const [label, key] of template.fields) {{
        lines.push(buildPreviewLine(targetForm, label, key));
      }}
      const fragments = document.createDocumentFragment();
      lines.forEach((line, index) => {{
        if (index) fragments.append(document.createTextNode('\\n'));
        const row = document.createElement('span');
        row.className = 'preview-line' + (index === 1 ? ' preview-title' : '');
        const labelEnd = line.indexOf('】') + 1;
        const label = document.createElement('span');
        label.className = 'preview-label';
        label.textContent = line.slice(0, labelEnd);
        row.append(label, document.createTextNode(line.slice(labelEnd)));
        fragments.append(row);
      }});
      preview.replaceChildren(fragments);
      const actionBadge = document.getElementById('lite-preview-action');
      if (actionBadge) {{ actionBadge.textContent = previewActionLabel(action); actionBadge.dataset.action = action; }}
      updateActionAvailability(targetForm);
    }}
    function setActionReason(text, tone) {{
      const reason = document.getElementById('lite-action-reason');
      if (!reason) return;
      reason.textContent = text;
      reason.className = 'action-reason ' + (tone || '');
    }}
    const litePollingDelayCache = new Map();
    function refreshPollingDelayStatus(groupId, form) {{
      const cached=litePollingDelayCache.get(groupId),now=Date.now();
      if(cached?.loading||now-(cached?.loadedAt||0)<5000)return;
      litePollingDelayCache.set(groupId,{{...cached,loading:true}});
      pollingApi(`/api/workbench/polling-delay-status?group_id=${{encodeURIComponent(groupId)}}`).then(data=>{{litePollingDelayCache.set(groupId,{{data,loadedAt:Date.now(),loading:false}});if(form.isConnected)updateActionAvailability(form)}}).catch(error=>{{litePollingDelayCache.set(groupId,{{error:error.message||'状态读取失败',loadedAt:Date.now(),loading:false}});if(form.isConnected)updateActionAvailability(form)}});
    }}
    function updateActionAvailability(form) {{
      const targetForm = form || document.getElementById('lite-notice-form');
      if (!targetForm) return;
      if (targetForm.classList.contains('is-submitting') || targetForm.dataset.pendingActionJobId) {{
        targetForm.querySelectorAll('button[name="submit_action"]').forEach(button => button.disabled = true);
        setActionReason('通告正在处理，请等待结果', 'blocked');
        return;
      }}
      schedulePlanMatch(targetForm);
      const title = previewValue(targetForm, 'title');
      const aliPanel = targetForm.querySelector('[data-ali-confirmation-panel]');
      if (aliPanel && aliPanel.hidden === requiresAliConfirmation(targetForm, aliPanel)) {{
        updateAliConfirmationUi(targetForm);
      }}
      const action = targetForm.dataset.action || 'start';
      const workType = targetForm.querySelector('[name="work_type"]')?.value || targetForm.dataset.workType || 'maintenance';
      if (workType === 'polling') updatePollingSelectionSummary(targetForm);
      const sitePhotoCount = Number(previewValue(targetForm, 'site_photo_count') || 0);
      const buttons = targetForm.querySelectorAll('button[name="submit_action"]');
      const titleError = titleIssue(targetForm);
      if (titleError) {{
        buttons.forEach(button => button.disabled = true);
        setActionReason(titleError, 'blocked');
        return;
      }}
      const cycleIssues=updateMaintenanceCycleWarnings(targetForm);
      if(cycleIssues.length) {{
        buttons.forEach(button=>button.disabled=true);
        setActionReason(cycleIssues.join('\\n'),'blocked');
        return;
      }}
      const bindingIssue = manualBindingIssue(targetForm);
      if (bindingIssue) {{
        buttons.forEach(button => button.disabled = true);
        setActionReason(bindingIssue, 'blocked');
        return;
      }}
      const missing = missingRequiredFields(targetForm);
      if (missing.length) {{
        buttons.forEach(button => button.disabled = true);
        setActionReason('缺少' + missing.join('、') + '，暂不能发送', 'blocked');
        return;
      }}
      const durationIssue = noticeDurationIssue(targetForm);
      if (durationIssue) {{
        buttons.forEach(button => button.disabled = true);
        setActionReason(durationIssue, 'blocked');
        return;
      }}
      if (targetForm.dataset.targetEnded === '1') {{
        buttons.forEach(button => button.disabled = true);
        setActionReason('已关联已结束目标记录，不需要再次发送', 'blocked');
        return;
      }}
      const groupId=targetForm.querySelector('[data-polling-group-id]')?.getAttribute('data-polling-group-id')||'';
      if(action==='end'&&groupId&&['maintenance','polling','adjust'].includes(workType)){{
        refreshPollingDelayStatus(groupId,targetForm);
        const status=litePollingDelayCache.get(groupId),delay=status?.data;
        if(!delay){{buttons.forEach(button=>button.disabled=true);setActionReason(status?.error?`工单状态读取失败：${{status.error}}`:'正在核验工单与延时提醒','blocked');return}}
        if(!['upload_pending','completed'].includes(delay.state)){{buttons.forEach(button=>button.disabled=true);setActionReason('工单尚未全部完成','blocked');return}}
        const remaining=Math.max(0,Math.ceil(Number(delay.due_at_ts||0)-Date.now()/1000));
        if(delay.missing_completion||remaining>0){{buttons.forEach(button=>button.disabled=true);const hours=Math.floor(remaining/3600),minutes=String(Math.floor(remaining%3600/60)).padStart(2,'0'),seconds=String(remaining%60).padStart(2,'0');setActionReason(delay.missing_completion?'延时提醒步骤尚未完成':`延时提醒剩余 ${{hours}}:${{minutes}}:${{seconds}}`,'blocked');return}}
      }}
      buttons.forEach(button => button.disabled = false);
      if (action === 'end' && ['maintenance', 'change', 'repair'].includes(workType)) {{
        if (sitePhotoCount > 0) {{
          setActionReason(`已累计现场图片${{sitePhotoCount}}张，可结束`, 'ready');
        }} else {{
          setActionReason('尚未看到现场图片，结束时后端按累计记录校验', 'warn');
        }}
        return;
      }}
      setActionReason('字段可发送', 'ready');
    }}
    window.setInterval(()=>{{const form=document.getElementById('lite-notice-form');if(form?.dataset.action==='end'&&form.querySelector('[data-polling-group-id]'))updateActionAvailability(form)}},1000);
    let liteTargetCandidates = [];
    let liteSelectedTargetIndex = -1;
    let liteTargetBindSequence = 0;
    let liteTargetBindInFlight = false;
    function closeTargetCandidates() {{
      const modal = document.getElementById('lite-target-candidates');
      if (modal) modal.hidden = true;
      liteTargetCandidates = [];
      liteSelectedTargetIndex = -1;
    }}
    let liteManualSourceCandidates = [];
    let liteSelectedManualSourceIndex = -1;
    let liteManualSourceSearchTimer = 0;
    let liteManualSourceMode = 'bind';
    let litePendingManualSubmitAction = '';
    let liteManualSourceDialogSequence = 0;
    let liteManualSourceRequestSequence = 0;
    function manualSourceModal() {{
      return document.getElementById('lite-manual-source-candidates');
    }}
    function manualStartPlanParams(form) {{
      if (!form.querySelector('[data-manual-source-binding]') || form.dataset.action !== 'start' || previewValue(form,'target_record_id')) return null;
      const params = new URLSearchParams();
      for (const field of ['title','scope','work_type','notice_type','specialty','maintenance_cycle']) {{
        params.set(field,previewValue(form,field) || '');
      }}
      params.set('building_codes', selectedBuildingCodes(form).join(','));
      return params;
    }}
    function schedulePlanMatch(form) {{
      const panel = form.querySelector('[data-plan-match]');
      const params = manualStartPlanParams(form);
      if (!panel || !params) return;
      const bound = previewValue(form,'manual_binding_choice') === 'bind' && previewValue(form,'source_record_id');
      params.set(bound ? 'manual_plan_options' : 'binding_match','1');
      if (bound) params.set('q',bound);
      const key = params.toString();
      if (panel.dataset.query === key) return;
      panel.dataset.query = key;
      window.clearTimeout(panel.matchTimer);
      panel.matchRequest?.abort();
      panel.replaceChildren();
      panel.hidden = true;
      delete form.dataset.requiredPlan;
      const independent = form.querySelector('[data-manual-binding-mode="unbound"]');
      if (independent) independent.disabled = false;
      if (!bound && !params.get('title').trim()) return;
      const request = panel.matchRequest = new AbortController();
      panel.matchTimer = window.setTimeout(async () => {{
        try {{
          const response = await fetch('/api/workbench/source-options?'+params,{{credentials:'same-origin',cache:'no-store',signal:request.signal}});
          const body = await response.json();
          if (request.signal.aborted || !form.isConnected) return;
          if (!response.ok || !body.ok) throw new Error(body.error || '计划核对失败');
          const match = body.data;
          if (bound && !(match.items || []).some(row => row.source_record_id === bound)) {{
            setManualBindingChoice(form,'',null);
            setLiteStatus('已选计划与当前条件不符或状态已变化，请重新选择。');
            return;
          }}
          if (match.required) {{
            form.dataset.requiredPlan = '1';
            if (independent) independent.disabled = true;
            if (previewValue(form,'manual_binding_choice')==='unbound') setManualBindingChoice(form,'',null);
          }}
          panel.hidden = !match.reason || Boolean(previewValue(form,'source_record_id'));
          panel.textContent = match.reason ? match.reason+' ' : '';
          for (const row of match.items || []) {{
            const button = document.createElement('button');
            button.type = 'button';
            button.className = 'btn ghost';
            button.textContent = '确认绑定 '+[row.title,row.building,row.maintenance_cycle].filter(Boolean).join(' · ');
            button.onclick = () => bindManualSourceCandidate(row,button);
            panel.append(button);
          }}
          updateActionAvailability(form);
        }} catch (error) {{
          if (request.signal.aborted || !form.isConnected) return;
          panel.hidden = false;
          panel.textContent = (error.message || '计划核对失败')+' ';
          const retry = document.createElement('button');
          retry.type = 'button'; retry.className = 'btn ghost'; retry.textContent = '重新核对';
          retry.onclick = () => {{ delete panel.dataset.query; schedulePlanMatch(form); }};
          panel.append(retry);
        }}
      }},300);
    }}
    function syncManualSourceBindingControls(form, boundTitle = '') {{
      const activeForm = form || document.getElementById('lite-notice-form');
      const drawerOpen = document.getElementById('lite-notice-detail-overlay')?.classList.contains('open');
      const panel = drawerOpen ? activeForm?.querySelector('[data-manual-source-binding]') : null;
      const overlay = document.getElementById('lite-notice-detail-overlay');
      const workType = previewValue(activeForm, 'work_type') || activeForm?.dataset.workType || '';
      const selectedSourceId = previewValue(activeForm, 'source_record_id');
      const choice = previewValue(activeForm, 'manual_binding_choice');
      const optionalUpdate = String(activeForm?.dataset.action || '') === 'update';
      const bindingOpen = Boolean(panel && !selectedSourceId);
      if (overlay && workType) overlay.dataset.workType = workType;
      overlay?.querySelector('.notice-detail-drawer')?.setAttribute('aria-modal', workType === 'event' ? 'true' : 'false');
      const heading = panel?.querySelector('.manual-source-binding-head strong');
      const hint = panel?.querySelector('.manual-binding-hint');
      if (hint) hint.hidden = optionalUpdate || Boolean(selectedSourceId || choice);
      if (heading) heading.textContent = selectedSourceId ? '源表' : optionalUpdate ? '源表事项关联（更新前可选）' : '计划通告关联（必须选择一种）';
      const recommendations = panel?.querySelector('.manual-source-recommendations');
      if (recommendations) recommendations.hidden = Boolean(selectedSourceId);
      const suggestion = panel?.querySelector('[data-plan-match]');
      if (suggestion) suggestion.hidden = Boolean(selectedSourceId) || !suggestion.hasChildNodes();
      const empty = panel?.querySelector('.manual-source-empty');
      if (empty) empty.textContent = optionalUpdate ? '当前筛选范围没有可绑定的源表事项。' : '当前筛选范围没有可绑定记录，可选择不绑定。';
      const bindButton = panel?.querySelector('.manual-source-binding-actions [data-manual-binding-mode="bind"]');
      if (bindButton) bindButton.textContent = selectedSourceId ? '重新绑定' : optionalUpdate ? '绑定源表事项' : '绑定已有计划通告（推荐）';
      const unboundButton = panel?.querySelector('.manual-source-binding-actions [data-manual-binding-mode="unbound"]');
      if (unboundButton) unboundButton.hidden = optionalUpdate || Boolean(selectedSourceId);
      panel?.querySelectorAll('.manual-source-binding-actions [data-manual-binding-mode]').forEach(button => {{
        const active = button.getAttribute('data-manual-binding-mode') === choice;
        button.classList.toggle('active', active);
        button.setAttribute('aria-pressed', active ? 'true' : 'false');
      }});
      const status = panel?.querySelector('#lite-manual-binding-status');
      if (status) {{
        const bindingReady = choice === 'unbound' || (choice === 'bind' && Boolean(selectedSourceId));
        status.textContent = choice === 'bind'
          ? (selectedSourceId ? (boundTitle || '已绑定计划通告') : '请选择要绑定的计划通告')
          : (choice === 'unbound' ? '不绑定计划通告' : (optionalUpdate ? '尚未绑定源表事项' : '请选择绑定方式'));
        status.classList.toggle('ready', bindingReady);
      }}
      document.querySelectorAll('[data-bind-current-manual]').forEach(button => {{
        const wrapper = button.closest('.notice-row-wrap');
        const row = wrapper?.querySelector('.notice-row');
        const sourceId = String(parseJsonAttr(button, 'data-candidate').source_record_id || '').trim();
        const available = Boolean(bindingOpen && row && row.dataset.workType === workType && !row.classList.contains('is-disabled'));
        wrapper?.classList.toggle('can-bind-manual', available);
        button.hidden = !available;
        if (available) {{
          const bound = Boolean(selectedSourceId && selectedSourceId === sourceId);
          button.disabled = bound;
          button.textContent = bound ? '已绑定当前手填' : '绑定当前手填';
        }}
      }});
      panel?.querySelectorAll('[data-manual-quick-source]').forEach(button => {{
        const sourceId = String(parseJsonAttr(button, 'data-candidate').source_record_id || '').trim();
        button.classList.toggle('active', Boolean(selectedSourceId && selectedSourceId === sourceId));
      }});
    }}
    function closeManualSourceCandidates() {{
      const modal = manualSourceModal();
      if (modal) modal.hidden = true;
      window.clearTimeout(liteManualSourceSearchTimer);
      liteManualSourceSearchTimer = 0;
      liteManualSourceDialogSequence += 1;
      liteManualSourceRequestSequence += 1;
      liteManualSourceCandidates = [];
      liteSelectedManualSourceIndex = -1;
      liteManualSourceMode = 'bind';
      litePendingManualSubmitAction = '';
    }}
    function setManualBindingChoice(form, choice, candidate) {{
      if (!form) return;
      const normalized = ['bind', 'unbound'].includes(choice) ? choice : '';
      setFormValue(form, 'manual_binding_choice', normalized);
      const sourceId = normalized === 'bind' ? String(candidate?.source_record_id || '').trim() : '';
      setFormValue(form, 'source_record_id', sourceId);
      const targetId = previewValue(form, 'target_record_id');
      if (targetId) setFormValue(form, 'record_id', targetId);
      else if (normalized === 'bind') setFormValue(form, 'record_id', sourceId);
      else if (form.dataset.detailMode !== 'ongoing') setFormValue(form, 'record_id', '');
      const workType = previewValue(form, 'work_type') || form.dataset.workType || '';
      setFormValue(
        form,
        'repair_management_record_id',
        normalized === 'bind' && workType === 'repair' ? sourceId : ''
      );
      if (workType === 'repair' && !(targetId && form.dataset.detailMode === 'ongoing')) {{
        resetRepairEventSelection(
          form,
          normalized === 'bind' && Boolean(sourceId),
          sourceId
        );
      }}
      delete form.dataset.unboundSubmitApproved;
      syncManualSourceBindingControls(form, candidate?.title || '');
      showStartChoice(form);
      setLiteFormDirty(true);
      updateNoticePreview(form);
    }}
    function renderManualSourceCandidates(items) {{
      const list = document.getElementById('lite-manual-source-list');
      const confirmButton = document.getElementById('lite-manual-source-confirm');
      if (!list || !confirmButton) return;
      liteManualSourceCandidates = Array.isArray(items) ? items : [];
      liteSelectedManualSourceIndex = -1;
      confirmButton.disabled = true;
      const warning = document.getElementById('lite-manual-source-warning');
      if (warning && liteManualSourceMode === 'unbound-warning') {{
        warning.textContent = `发现 ${{liteManualSourceCandidates.length}} 条同楼栋、同类型的可绑定计划通告。请先核对，或明确确认不绑定。`;
        const unboundConfirm = document.getElementById('lite-manual-source-unbound-confirm');
        if (unboundConfirm) unboundConfirm.disabled = false;
      }}
      if (!liteManualSourceCandidates.length) {{
        const empty = document.createElement('div');
        empty.className = 'target-candidate-empty';
        empty.textContent = '没有可绑定的计划通告。这里只显示未开始或进行中的可绑定事项。';
        list.replaceChildren(empty);
        return;
      }}
      const rows = liteManualSourceCandidates.map((candidate, index) => {{
        const row = document.createElement('button');
        row.className = 'target-candidate-row';
        row.type = 'button';
        row.setAttribute('data-manual-source-index', String(index));
        const title = document.createElement('strong');
        title.textContent = candidate.title || '未命名计划通告';
        const meta = document.createElement('span');
        meta.textContent = [
          candidate.progress || '状态未取得',
          candidate.building || '',
          candidate.specialty || '',
        ].filter(Boolean).join(' · ');
        row.append(title, meta);
        return row;
      }});
      list.replaceChildren(...rows);
    }}
    async function loadManualSourceCandidates(search, dialogSequence = liteManualSourceDialogSequence) {{
      const form = document.getElementById('lite-notice-form');
      const list = document.getElementById('lite-manual-source-list');
      if (!form || !list) return null;
      const requestSequence = ++liteManualSourceRequestSequence;
      const unboundConfirm = document.getElementById('lite-manual-source-unbound-confirm');
      if (liteManualSourceMode === 'unbound-warning' && unboundConfirm) unboundConfirm.disabled = true;
      const loading = document.createElement('div');
      loading.className = 'target-candidate-empty lite-loading-state';
      loading.textContent = '正在读取计划通告...';
      list.replaceChildren(loading);
      const url = new URL('/api/workbench/source-options', location.origin);
      url.searchParams.set('scope', previewValue(form, 'scope') || getCurrentScope());
      url.searchParams.set('work_type', previewValue(form, 'work_type') || form.dataset.workType || 'maintenance');
      const plan = manualStartPlanParams(form);
      if (plan) {{
        url.search = plan.toString();
        url.searchParams.set('manual_plan_options', '1');
      }} else {{
        const sourceMonth = previewValue(form, 'source_month') || new URLSearchParams(location.search).get('month') || '';
        if (sourceMonth) url.searchParams.set('month', sourceMonth);
      }}
      if (String(search || '').trim()) url.searchParams.set('q', String(search || '').trim());
      const response = await fetch(url.pathname + url.search, {{ credentials: 'same-origin', cache: 'no-store' }});
      const data = await response.json().catch(() => ({{}}));
      if (handleLiteAuthRequired(response, data)) return null;
      if (dialogSequence !== liteManualSourceDialogSequence || requestSequence !== liteManualSourceRequestSequence) return null;
      if (!response.ok || data.ok === false) throw new Error(data.error || '读取计划通告失败');
      renderManualSourceCandidates((data.data && data.data.items) || data.items || []);
      return liteManualSourceCandidates;
    }}
    async function openManualSourceCandidates(mode = 'bind', pendingAction = '') {{
      const modal = manualSourceModal();
      const search = document.getElementById('lite-manual-source-search');
      if (!modal) return mode === 'unbound-warning';
      if (mode === 'unbound-warning' && !modal.hidden && liteManualSourceMode === mode) return true;
      const dialogSequence = ++liteManualSourceDialogSequence;
      liteManualSourceMode = mode;
      litePendingManualSubmitAction = pendingAction;
      liteManualSourceCandidates = [];
      liteSelectedManualSourceIndex = -1;
      const warning = document.getElementById('lite-manual-source-warning');
      const unboundConfirm = document.getElementById('lite-manual-source-unbound-confirm');
      const title = document.getElementById('lite-manual-source-title');
      if (warning) warning.hidden = mode !== 'unbound-warning';
      if (unboundConfirm) unboundConfirm.hidden = mode !== 'unbound-warning';
      if (unboundConfirm) unboundConfirm.disabled = mode === 'unbound-warning';
      if (title) title.textContent = mode === 'unbound-warning' ? '发现可能对应的计划通告' : '选择要绑定的计划通告';
      modal.hidden = false;
      if (search) search.value = '';
      try {{
        const items = await loadManualSourceCandidates('', dialogSequence);
        if (dialogSequence !== liteManualSourceDialogSequence || !Array.isArray(items)) return true;
        if (mode === 'unbound-warning' && !liteManualSourceCandidates.length) {{
          closeManualSourceCandidates();
          return false;
        }}
        search?.focus();
        return true;
      }} catch (error) {{
        if (dialogSequence !== liteManualSourceDialogSequence) return true;
        closeManualSourceCandidates();
        showLiteError(error && error.message ? error.message : '读取计划通告失败');
        return mode === 'unbound-warning';
      }}
    }}
    function selectManualSourceCandidate(index) {{
      liteSelectedManualSourceIndex = Number.isInteger(index) ? index : -1;
      document.querySelectorAll('[data-manual-source-index]').forEach(row => {{
        row.classList.toggle('active', Number(row.getAttribute('data-manual-source-index')) === liteSelectedManualSourceIndex);
      }});
      const confirmButton = document.getElementById('lite-manual-source-confirm');
      if (confirmButton) confirmButton.disabled = liteSelectedManualSourceIndex < 0;
    }}
    const liteRepairNoticeDraftFields = [
      'title', 'location', 'level', 'specialty', 'start_time', 'end_time',
      'content', 'repair_device', 'repair_fault', 'fault_type', 'repair_mode',
      'impact', 'discovery', 'symptom', 'reason', 'solution', 'spare_parts',
      'progress'
    ];
    function applyRepairNoticeDraft(form, draft, fillEmptyOnly = false) {{
      if (!form || !draft || typeof draft !== 'object') return 0;
      let filledCount = 0;
      for (const key of liteRepairNoticeDraftFields) {{
        const value = normalizeRepairEventPrefillValue(key, draft[key]);
        const field = form.querySelector(`[name="${{CSS.escape(key)}}"]`);
        if (!field || String(field.value || '') === value || (fillEmptyOnly && String(field.value || '').trim())) continue;
        field.value = value;
        filledCount += 1;
      }}
      return filledCount;
    }}
    async function bindExistingOngoingSource(form, candidate) {{
      const sourceRecordId = String(candidate?.source_record_id || '').trim();
      const targetRecordId = previewValue(form, 'target_record_id');
      if (!sourceRecordId || !targetRecordId) return false;
      const wasDirtyAtStart = liteFormDirty;
      const formValuesAtStart = JSON.stringify(captureNoticeFormValues(form));
      const response = await fetch('/api/notice-identity/bind', {{
        method: 'POST',
        headers: {{ 'Content-Type': 'application/json' }},
        credentials: 'same-origin',
        body: JSON.stringify({{
          scope: previewValue(form, 'scope') || getCurrentScope(),
          binding_context: 'ongoing',
          work_type: previewValue(form, 'work_type') || form.dataset.workType || 'maintenance',
          notice_type: previewValue(form, 'notice_type'),
          active_item_id: previewValue(form, 'active_item_id'),
          source_record_id: sourceRecordId,
          source_month: previewValue(form, 'source_month'),
          source_binding_only: true,
          target_record_id: targetRecordId,
          title: previewValue(form, 'title'),
          reason: previewValue(form, 'reason'),
          start_time: previewValue(form, 'start_time'),
          end_time: previewValue(form, 'end_time'),
        }}),
      }});
      const data = await response.json().catch(() => ({{}}));
      if (handleLiteAuthRequired(response, data)) return false;
      if (!response.ok || data.ok === false) throw new Error(data.error || '源表绑定失败');
      const result = data.data || data;
      if (result.binding_pending) {{
        closeManualSourceCandidates();
        setLiteStatus(result.message || '关联状态待核验，后台将继续核对。');
        return false;
      }}
      const formChangedWhileSaving = (
        JSON.stringify(captureNoticeFormValues(form)) !== formValuesAtStart
      );
      setManualBindingChoice(form, 'bind', candidate);
      applyIdentityBindingToInbox(form, result, targetRecordId);
      setSourceLinkDisplay(form, sourceRecordId, candidate?.title || '已关联');
      // Binding is persisted independently; only genuine form edits stay dirty.
      setLiteFormDirty(formChangedWhileSaving ? true : wasDirtyAtStart);
      closeManualSourceCandidates();
      await refreshTaskInboxAfterIdentityBinding();
      return true;
    }}
    async function confirmManualSourceCandidate() {{
      const candidate = liteManualSourceCandidates[liteSelectedManualSourceIndex];
      const form = document.getElementById('lite-notice-form');
      if (!candidate || !form) return;
      const workType = previewValue(form, 'work_type') || form.dataset.workType || '';
      if (form.dataset.detailMode === 'ongoing' && previewValue(form, 'target_record_id')) {{
        const confirmButton = document.getElementById('lite-manual-source-confirm');
        setButtonBusy(confirmButton, true);
        try {{
          if (await bindExistingOngoingSource(form, candidate)) setLiteStatus('已绑定计划通告');
        }} catch (error) {{
          showLiteError(error && error.message ? error.message : '源表绑定失败');
        }} finally {{
          setButtonBusy(confirmButton, false);
        }}
        return;
      }}
      if (workType !== 'repair') {{
        setManualBindingChoice(form, 'bind', candidate);
        closeManualSourceCandidates();
        setLiteStatus('已绑定计划通告');
        return;
      }}
      const sourceRecordId = String(candidate.source_record_id || '').trim();
      if (!sourceRecordId) {{
        showLiteError('所选维修单缺少源记录 ID。');
        return;
      }}
      const manualIdAtStart = previewValue(form, 'manual_id');
      const confirmButton = document.getElementById('lite-manual-source-confirm');
      setButtonBusy(confirmButton, true);
      try {{
        const url = new URL('/api/workbench/repair-event-prefill', location.origin);
        url.searchParams.set(
          'scope',
          previewValue(form, 'scope') || getCurrentScope()
        );
        url.searchParams.set('repair_management_record_id', sourceRecordId);
        const response = await fetch(url.pathname + url.search, {{
          credentials: 'same-origin',
          cache: 'no-store',
        }});
        const data = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, data)) return;
        if (!response.ok || data.ok === false) {{
          throw new Error(data.error || '读取维修单字段失败');
        }}
        const activeForm = document.getElementById('lite-notice-form');
        if (
          activeForm !== form
          || previewValue(form, 'manual_id') !== manualIdAtStart
        ) {{
          closeManualSourceCandidates();
          setLiteStatus('当前通告已切换，未改写当前表单');
          return;
        }}
        const result = data.data || data;
        if (String(result.target_record_id || '').trim()) {{
          throw new Error('所选维修单已关联检修通告，请从未结束通告中处理');
        }}
        const draft = result.draft && typeof result.draft === 'object'
          ? result.draft
          : {{}};
        setManualBindingChoice(form, 'bind', candidate);
        const filledCount = applyRepairNoticeDraft(form, draft, true);
        setFormValue(
          form,
          'repair_management_record_id',
          result.repair_management_record_id || sourceRecordId
        );
        setLiteFormDirty(true);
        updateNoticePreview(form);
        closeManualSourceCandidates();
        setLiteStatus(
          filledCount
            ? `已绑定维修单并填入 ${{filledCount}} 项字段`
            : '已绑定维修单'
        );
      }} catch (error) {{
        showLiteError(error && error.message ? error.message : '绑定维修单失败');
      }} finally {{
        setButtonBusy(confirmButton, false);
      }}
    }}
    async function bindManualSourceCandidate(candidate, trigger) {{
      if (!candidate || !String(candidate.source_record_id || '').trim()) return;
      liteManualSourceCandidates = [candidate];
      liteSelectedManualSourceIndex = 0;
      setButtonBusy(trigger, true);
      try {{
        await confirmManualSourceCandidate();
      }} finally {{
        setButtonBusy(trigger, false);
        syncManualSourceBindingControls(document.getElementById('lite-notice-form'));
      }}
    }}
    let liteRepairEventCandidates = [];
    let liteSelectedRepairEventIndex = -1;
    let liteRepairEventSearchTimer = 0;
    let liteRepairEventRequestController = null;
    let liteRepairEventRequestSequence = 0;
    let liteRepairEventPrefillController = null;
    let liteRepairEventPrefillSequence = 0;
    function repairEventModal() {{
      return document.getElementById('lite-repair-event-candidates');
    }}
    function closeRepairEventCandidates(force = false) {{
      if (liteRepairEventPrefillController && !force) {{
        setLiteStatus('正在保存事件关联，请稍候...');
        return false;
      }}
      window.clearTimeout(liteRepairEventSearchTimer);
      liteRepairEventSearchTimer = 0;
      liteRepairEventRequestSequence += 1;
      if (liteRepairEventRequestController) liteRepairEventRequestController.abort();
      liteRepairEventRequestController = null;
      const modal = repairEventModal();
      if (modal) modal.hidden = true;
      liteRepairEventCandidates = [];
      liteSelectedRepairEventIndex = -1;
      return true;
    }}
    function repairEventSourceRecordId(form) {{
      return String(
        previewValue(form, 'repair_management_record_id')
        || previewValue(form, 'source_record_id')
        || ''
      ).trim();
    }}
    function resetRepairEventSelection(form, visible, sourceRecordId = '') {{
      const panel = form?.querySelector('[data-repair-event-link]');
      if (!panel) return;
      panel.hidden = !visible;
      setFormValue(form, 'related_event_record_id', '');
      setFormValue(
        form,
        'repair_management_record_id',
        visible
          ? String(sourceRecordId || previewValue(form, 'source_record_id') || '').trim()
          : ''
      );
      const status = panel.querySelector('#lite-repair-event-link-status');
      if (status) status.textContent = '未选择';
    }}
    function renderRepairEventCandidates(items) {{
      const list = document.getElementById('lite-repair-event-list');
      const confirmButton = document.getElementById('lite-repair-event-confirm');
      if (!list || !confirmButton) return;
      liteRepairEventCandidates = Array.isArray(items) ? items : [];
      liteSelectedRepairEventIndex = -1;
      confirmButton.disabled = true;
      if (!liteRepairEventCandidates.length) {{
        const empty = document.createElement('div');
        empty.className = 'target-candidate-empty';
        empty.textContent = '没有检修进展不足 100% 的事件转检修记录。';
        list.replaceChildren(empty);
        return;
      }}
      const rows = liteRepairEventCandidates.map((candidate, index) => {{
        const row = document.createElement('button');
        row.className = 'target-candidate-row';
        row.type = 'button';
        row.setAttribute('data-repair-event-index', String(index));
        const title = document.createElement('strong');
        title.textContent = candidate.title || candidate.project_title || '未命名事件';
        const project = document.createElement('span');
        project.textContent = [
          candidate.project_title && candidate.project_title !== candidate.title
            ? '维修项目 ' + candidate.project_title
            : '',
          candidate.building || '',
          candidate.specialty || '',
          candidate.source || '',
          candidate.occurrence_time ? '事件时间 ' + candidate.occurrence_time : '',
        ].filter(Boolean).join(' · ');
        const progress = document.createElement('small');
        progress.textContent = '检修进展 ' + (candidate.progress_label || `${{Number(candidate.progress_percent || 0)}}%`);
        row.append(title, project, progress);
        return row;
      }});
      list.replaceChildren(...rows);
    }}
    async function loadRepairEventCandidates(search) {{
      const form = document.getElementById('lite-notice-form');
      const list = document.getElementById('lite-repair-event-list');
      if (!form || !list) return false;
      const requestSequence = ++liteRepairEventRequestSequence;
      if (liteRepairEventRequestController) liteRepairEventRequestController.abort();
      const controller = new AbortController();
      liteRepairEventRequestController = controller;
      const loading = document.createElement('div');
      loading.className = 'target-candidate-empty lite-loading-state';
      loading.textContent = '正在读取事件转检修记录...';
      list.replaceChildren(loading);
      const url = new URL('/api/workbench/repair-event-candidates', location.origin);
      url.searchParams.set('scope', previewValue(form, 'scope') || getCurrentScope());
      url.searchParams.set('limit', '100');
      if (String(search || '').trim()) url.searchParams.set('q', String(search || '').trim());
      try {{
        const response = await fetch(url.pathname + url.search, {{
          credentials: 'same-origin',
          cache: 'no-store',
          signal: controller.signal,
        }});
        const data = await response.json().catch(() => ({{}}));
        if (controller.signal.aborted || requestSequence !== liteRepairEventRequestSequence) {{
          return false;
        }}
        if (handleLiteAuthRequired(response, data)) return false;
        if (!response.ok || data.ok === false) {{
          throw new Error(data.error || '读取事件转检修记录失败');
        }}
        const result = data.data || data;
        renderRepairEventCandidates(result.records || []);
        const warnings = Array.isArray(result.warnings) ? result.warnings.filter(Boolean) : [];
        setLiteStatus(
          warnings.length
            ? warnings.join('；')
            : `找到 ${{Number(result.total || (result.records || []).length)}} 条可选记录`
        );
        return true;
      }} catch (error) {{
        if (controller.signal.aborted || requestSequence !== liteRepairEventRequestSequence) {{
          return false;
        }}
        throw error;
      }} finally {{
        if (liteRepairEventRequestController === controller) {{
          liteRepairEventRequestController = null;
        }}
      }}
    }}
    async function openRepairEventCandidates(opener) {{
      const form = document.getElementById('lite-notice-form');
      const panel = form?.querySelector('[data-repair-event-link]');
      if (!form) {{
        showLiteError('当前通告尚未加载完成，请重新打开后再试。');
        return;
      }}
      const workType = previewValue(form, 'work_type') || form.dataset.workType || '';
      if (workType !== 'repair') {{
        showLiteError('只有检修通告可以关联对应事件。');
        return;
      }}
      const sourceRecordId = repairEventSourceRecordId(form);
      const activeItemId = previewValue(form, 'active_item_id');
      const targetRecordId = previewValue(form, 'target_record_id');
      if (!sourceRecordId && !activeItemId && !targetRecordId) {{
        showLiteError('请先选择计划检修事项，或打开一条未结束检修通告。');
        setLiteStatus('对应事件关联失败：当前没有可保存关系的检修通告');
        return;
      }}
      if (!panel) {{
        showLiteError('对应事件关联组件未加载，请重新打开当前通告。');
        return;
      }}
      panel.hidden = false;
      if (sourceRecordId) {{
        setFormValue(form, 'repair_management_record_id', sourceRecordId);
      }}
      const modal = repairEventModal();
      const search = document.getElementById('lite-repair-event-search');
      if (!modal) {{
        showLiteError('事件选择窗口未加载，请刷新本页后重试。');
        return;
      }}
      modal.hidden = false;
      if (search) search.value = '';
      setButtonBusy(opener, true);
      setLiteStatus('正在读取可关联事件...');
      try {{
        const loaded = await loadRepairEventCandidates('');
        if (loaded) search?.focus();
      }} catch (error) {{
        closeRepairEventCandidates();
        showLiteError(error && error.message ? error.message : '读取事件转检修记录失败');
      }} finally {{
        setButtonBusy(opener, false);
      }}
    }}
    function selectRepairEventCandidate(index) {{
      liteSelectedRepairEventIndex = Number.isInteger(index) ? index : -1;
      document.querySelectorAll('[data-repair-event-index]').forEach(row => {{
        row.classList.toggle(
          'active',
          Number(row.getAttribute('data-repair-event-index')) === liteSelectedRepairEventIndex
        );
      }});
      const confirmButton = document.getElementById('lite-repair-event-confirm');
      if (confirmButton) confirmButton.disabled = liteSelectedRepairEventIndex < 0;
    }}
    function normalizeRepairEventPrefillValue(name, value) {{
      const normalized = String(value == null ? '' : value).trim();
      if (!normalized || !['start_time', 'end_time'].includes(name)) return normalized;
      const dateTime = normalized.replace(' ', 'T');
      return /^\\d{{4}}-\\d{{2}}-\\d{{2}}T\\d{{2}}:\\d{{2}}/.test(dateTime)
        ? dateTime.slice(0, 16)
        : normalized;
    }}
    async function confirmRepairEventCandidate() {{
      const candidate = liteRepairEventCandidates[liteSelectedRepairEventIndex];
      const form = document.getElementById('lite-notice-form');
      const repairManagementRecordId = String(candidate?.repair_management_record_id || '').trim();
      if (!candidate || !form) {{
        showLiteError('请先选择一条对应事件。');
        return;
      }}
      if (!repairManagementRecordId) {{
        showLiteError('所选事件缺少维修项目记录，请刷新列表后重试。');
        return;
      }}
      const sourceRecordIdAtStart = repairEventSourceRecordId(form);
      const activeItemIdAtStart = previewValue(form, 'active_item_id');
      const targetRecordIdAtStart = previewValue(form, 'target_record_id');
      const workTypeAtStart = previewValue(form, 'work_type') || form.dataset.workType || '';
      const wasDirtyAtStart = liteFormDirty;
      const formValuesAtStart = JSON.stringify(captureNoticeFormValues(form));
      if (
        workTypeAtStart !== 'repair'
        || (!sourceRecordIdAtStart && !activeItemIdAtStart && !targetRecordIdAtStart)
      ) {{
        showLiteError('当前检修通告缺少可保存的计划事项或未结束通告。');
        return;
      }}
      const requestSequence = ++liteRepairEventPrefillSequence;
      if (liteRepairEventPrefillController) liteRepairEventPrefillController.abort();
      const controller = new AbortController();
      liteRepairEventPrefillController = controller;
      const confirmButton = document.getElementById('lite-repair-event-confirm');
      setButtonBusy(confirmButton, true);
      try {{
        const response = await fetch('/api/workbench/repair-event-bind', {{
          method: 'POST',
          headers: {{ 'Content-Type': 'application/json' }},
          credentials: 'same-origin',
          cache: 'no-store',
          signal: controller.signal,
          body: JSON.stringify({{
            scope: previewValue(form, 'scope') || getCurrentScope(),
            source_record_id: sourceRecordIdAtStart,
            event_record_id: String(candidate.event_record_id || '').trim(),
            candidate_project_record_id: repairManagementRecordId,
            active_item_id: activeItemIdAtStart,
            target_record_id: targetRecordIdAtStart,
          }}),
        }});
        const data = await response.json().catch(() => ({{}}));
        if (controller.signal.aborted || requestSequence !== liteRepairEventPrefillSequence) {{
          return;
        }}
        if (handleLiteAuthRequired(response, data)) return;
        if (!response.ok || data.ok === false) {{
          throw new Error(data.error || '保存事件关联失败');
        }}
        const activeForm = document.getElementById('lite-notice-form');
        if (
          activeForm !== form
          || (
            Boolean(sourceRecordIdAtStart)
            && repairEventSourceRecordId(form) !== sourceRecordIdAtStart
          )
          || previewValue(form, 'active_item_id') !== activeItemIdAtStart
          || previewValue(form, 'target_record_id') !== targetRecordIdAtStart
          || (previewValue(form, 'work_type') || form.dataset.workType || '')
            !== workTypeAtStart
        ) {{
          closeRepairEventCandidates(true);
          setLiteStatus('事件关联已保存；当前通告已切换，未改写当前表单');
          return;
        }}
        const result = data.data || data;
        const draft = result.draft && typeof result.draft === 'object' ? result.draft : {{}};
        const draftComplete = result.draft_complete === true;
        const formChangedWhileSaving = (
          JSON.stringify(captureNoticeFormValues(form)) !== formValuesAtStart
        );
        const filledCount = draftComplete && !formChangedWhileSaving
          ? applyRepairNoticeDraft(form, draft)
          : 0;
        const boundSourceRecordId = String(
          result.source_record_id
          || result.repair_management_record_id
          || sourceRecordIdAtStart
          || repairManagementRecordId
          || ''
        ).trim();
        const boundTargetRecordId = String(
          result.target_record_id || targetRecordIdAtStart || ''
        ).trim();
        const boundEventRecordId = String(
          result.event_record_id || candidate.event_record_id || ''
        ).trim();
        setFormValue(form, 'source_record_id', boundSourceRecordId);
        setFormValue(form, 'related_event_record_id', boundEventRecordId);
        setFormValue(form, 'repair_management_record_id', boundSourceRecordId);
        if (boundTargetRecordId) {{
          setFormValue(form, 'target_record_id', boundTargetRecordId);
        }}
        setSourceLinkDisplay(form, boundSourceRecordId, '已关联');
        const status = document.getElementById('lite-repair-event-link-status');
        if (status) status.textContent = candidate.title || candidate.project_title || '已选择事件';
        applyIdentityBindingToInbox(
          form,
          Object.assign({{}}, result, {{
            source_record_id: boundSourceRecordId,
            target_record_id: boundTargetRecordId,
            active_item_id: activeItemIdAtStart,
            event_record_id: boundEventRecordId,
            event_title: candidate.title || candidate.project_title || '已关联事件',
          }}),
          boundTargetRecordId
        );
        const sourceRow = Array.from(document.querySelectorAll('.notice-row')).find(row =>
          [row.getAttribute('data-source-record-id'), row.getAttribute('data-record-id')]
            .map(value => String(value || '').trim())
            .includes(boundSourceRecordId)
        );
        if (sourceRow) {{
          if (draftComplete && !formChangedWhileSaving) {{
            setSafeDraftAttr(sourceRow, Object.assign({{}}, draftFromRow(sourceRow), draft));
          }}
          sourceRow.setAttribute('data-source-event-id', boundEventRecordId);
          sourceRow.setAttribute(
            'data-source-event-title',
            candidate.title || candidate.project_title || '已关联事件'
          );
        }}
        setLiteFormDirty(formChangedWhileSaving ? true : wasDirtyAtStart);
        updateNoticePreview(form);
        closeRepairEventCandidates(true);
        const warnings = Array.isArray(result.warnings) ? result.warnings.filter(Boolean) : [];
        setLiteStatus(
          formChangedWhileSaving
            ? '事件关联已保存；检测到你继续编辑，未覆盖当前输入'
            : !draftComplete
            ? (warnings.join('；') || '事件关联已保存，页面字段暂未刷新')
            : (
              warnings.length
                ? `事件关联已保存，已更新 ${{filledCount}} 个字段；${{warnings.join('；')}}`
                : `事件关联已保存，已更新 ${{filledCount}} 个字段`
            )
        );
        refreshTaskInboxAfterIdentityBinding().catch(() => {{
          const overlay = noticeDrawerOverlay();
          if (overlay) overlay.dataset.detailNeedsReload = '1';
        }});
      }} catch (error) {{
        if (controller.signal.aborted || requestSequence !== liteRepairEventPrefillSequence) {{
          return;
        }}
        closeRepairEventCandidates(true);
        showLiteError(error && error.message ? error.message : '保存事件关联失败');
      }} finally {{
        if (liteRepairEventPrefillController === controller) {{
          liteRepairEventPrefillController = null;
        }}
        setButtonBusy(confirmButton, false);
      }}
    }}
    let pendingUndoButton = null;
    function undoCreatedTime(value) {{
      const stamp = Number(value);
      if (!Number.isFinite(stamp) || stamp <= 0) return '';
      const date = new Date(stamp >= 1e11 ? stamp : stamp * 1000);
      return Number.isFinite(date.getTime()) ? date.toLocaleString('sv-SE', {{timeZone:'Asia/Shanghai',hourCycle:'h23'}}) : '';
    }}
    function undoRowFromItem(item) {{
      const button = document.createElement('button');
      button.className = 'undo-row';
      button.type = 'button';
      button.setAttribute('data-undo-id', String(item.undo_id || ''));
      button.setAttribute('data-undo-title', String(item.title || item.undo_label || '可回退通告'));
      button.setAttribute('data-undo-action', String(item.undo_label || item.undo_action_type || '回退'));
      const created = item.undo_created_at_text || undoCreatedTime(item.undo_created_at);
      button.setAttribute('data-undo-time', created);
      button.setAttribute('data-undo-expires', item.undo_expires_at_text || '');
      const title = document.createElement('strong');
      title.textContent = String(item.title || item.undo_label || '可回退通告');
      const action = document.createElement('span');
      action.textContent = (item.undo_label || item.undo_action_type || '回退') + ' · 操作时间（北京时间）' + (created || '未记录');
      button.append(title, action);
      return button;
    }}
    async function loadUndoItems(fold) {{
      if (!fold || fold.dataset.loaded === '1' || fold.dataset.loading === '1') return;
      fold.dataset.loading = '1';
      const list = fold.querySelector('.undo-panel-list');
      if (list) list.innerHTML = '<div class="empty compact lite-loading-state">正在读取...</div>';
      try {{
        const params = new URLSearchParams({{
          scope: getCurrentScope(),
          since_seconds: String(3 * 24 * 60 * 60),
        }});
        const response = await fetch('/api/notice-undo/available?' + params.toString(), {{
          credentials: 'same-origin',
          headers: {{ 'Accept': 'application/json' }},
        }});
        const payload = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, payload)) return;
        if (!response.ok || payload.ok === false) {{
          throw new Error(payload.error || '读取可回退通告失败');
        }}
        const data = payload.data && typeof payload.data === 'object' ? payload.data : payload;
        const items = Array.isArray(data.items) ? data.items : [];
        if (list) {{
          list.replaceChildren(
            ...(items.length
              ? items.map(undoRowFromItem)
              : [Object.assign(document.createElement('div'), {{
                  className: 'empty compact',
                  textContent: '近三天暂无可回退通告',
                }})])
          );
        }}
        const count = fold.querySelector('summary .panel-count');
        if (count) count.textContent = String(items.length);
        fold.dataset.loaded = '1';
      }} catch (error) {{
        if (list) {{
          const failure = document.createElement('div');
          failure.className = 'empty compact';
          failure.textContent = error && error.message ? error.message : '读取失败，请重新展开';
          list.replaceChildren(failure);
        }}
      }} finally {{
        delete fold.dataset.loading;
      }}
    }}
    function closeUndoConfirm() {{
      const modal = document.getElementById('lite-undo-confirm');
      if (modal) modal.hidden = true;
      pendingUndoButton = null;
    }}
    function openUndoConfirm(button) {{
      const modal = document.getElementById('lite-undo-confirm');
      if (!modal || !button) return;
      pendingUndoButton = button;
      const title = button.getAttribute('data-undo-title') || '可回退通告';
      const action = button.getAttribute('data-undo-action') || '回退上一步';
      const createdAt = button.getAttribute('data-undo-time') || '';
      const expiresAt = button.getAttribute('data-undo-expires') || '';
      const nameNode = document.getElementById('lite-undo-confirm-name');
      const metaNode = document.getElementById('lite-undo-confirm-meta');
      if (nameNode) nameNode.textContent = title;
      if (metaNode) metaNode.textContent = [action, '操作时间（北京时间）' + (createdAt || '未记录'), expiresAt && '到期时间（北京时间）' + expiresAt].filter(Boolean).join(' · ');
      const status = document.getElementById('lite-undo-confirm-status');
      if (status) {{ status.hidden = true; status.textContent = ''; status.classList.remove('blocked'); }}
      modal.hidden = false;
      document.getElementById('lite-undo-confirm-apply')?.focus();
    }}
    async function pollUndoJob(jobId) {{
      const startedAt = Date.now();
      let delay = 320;
      while (Date.now() - startedAt < 90000) {{
        await sleep(delay);
        const response = await fetch(`/api/jobs/${{encodeURIComponent(jobId)}}`, {{
          credentials: 'same-origin',
          cache: 'no-store',
        }});
        const data = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, data)) return false;
        if (!response.ok || data.ok === false) throw new Error(data.error || '读取回退状态失败');
        const job = data.data || {{}};
        const phase = String(job.phase || '');
        if (phase === 'success') return true;
        if (phase === 'failed') throw new Error(job.error || job.upload_message || '回退失败');
        setLiteStatus('回退中：' + jobPhaseText(phase));
        delay = Math.min(1200, Math.round(delay * 1.35));
      }}
      throw new Error('回退仍在处理中，请稍后刷新本页');
    }}
    async function applyPendingUndo() {{
      const undoButton = pendingUndoButton;
      const undoId = undoButton?.getAttribute('data-undo-id') || '';
      if (!undoButton || !undoId) return;
      const applyButton = document.getElementById('lite-undo-confirm-apply');
      if (applyButton?.disabled) return;
      setButtonBusy(applyButton, true);
      undoButton.disabled = true;
      const status = document.getElementById('lite-undo-confirm-status');
      if (status) {{ status.hidden = false; status.textContent = '正在回退，请稍候...'; status.classList.remove('blocked'); }}
      clearLiteHtmlCache();
      try {{
        const response = await fetch('/api/notice-undo/' + encodeURIComponent(undoId) + '/apply', {{
          method: 'POST',
          headers: {{ 'Content-Type': 'application/json' }},
          credentials: 'same-origin',
          body: JSON.stringify({{ scope: getCurrentScope() }}),
        }});
        const data = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, data)) return;
        if (!response.ok || data.ok === false) throw new Error(data.error || '回退失败');
        const jobId = (data.data && data.data.job_id) || data.job_id || '';
        if (!jobId) throw new Error('回退任务未返回编号，请刷新核对后重试。');
        setLiteStatus('回退已受理，正在恢复通告...');
        if (!(await pollUndoJob(jobId))) return;
        if (pendingUndoButton === undoButton) closeUndoConfirm();
        clearLiteHtmlCache();
        await refreshCurrentLite('回退成功，正在更新列表...', ['.status', '.summary', '.workspace']);
        setLiteStatus('回退成功，通告已恢复');
      }} catch (error) {{
        const message = friendlyLiteMessage(error && error.message ? error.message : '回退失败');
        showLiteError(message);
        if (status && pendingUndoButton === undoButton) {{ status.hidden = false; status.textContent = message; status.classList.add('blocked'); }}
        undoButton.disabled = false;
      }} finally {{
        setButtonBusy(applyButton, false);
      }}
    }}
    function targetCandidateRecordId(candidate) {{
      return String(candidate?.target_record_id || candidate?.record_id || '').trim();
    }}
    function isEndedCandidate(candidate) {{
      return Boolean(candidate?.target_finished) || String(candidate?.status || '').includes('结束');
    }}
    function needsOriginalNotice(form) {{
      return form?.dataset.detailMode === 'manual' && ['update', 'end'].includes(form.dataset.action)
        && !previewValue(form, 'target_record_id') && !previewValue(form, 'source_record_id');
    }}
    function targetLookupPayload(form) {{
      return {{
        scope: previewValue(form, 'scope') || getCurrentScope(),
        lookup_context: needsOriginalNotice(form) ? 'scoped_active_target_table' : form?.dataset.detailMode === 'ongoing'
          ? 'target_table'
          : 'planned_target_table',
        work_type: previewValue(form, 'work_type') || form?.dataset.workType || 'maintenance',
        title: previewValue(form, 'title'),
        start_time: previewValue(form, 'start_time'),
        end_time: previewValue(form, 'end_time'),
        action: form?.dataset.action || 'update',
        content: previewValue(form, 'content'),
        reason: previewValue(form, 'reason'),
        impact: previewValue(form, 'impact'),
        progress: previewValue(form, 'progress'),
        text: document.getElementById('lite-notice-preview')?.textContent || '',
      }};
    }}
    function renderTargetCandidates(candidates, restoringOriginal = false) {{
      const list = document.getElementById('lite-target-candidate-list');
      const confirmButton = document.getElementById('lite-target-candidates-confirm');
      if (!list || !confirmButton) return;
      liteTargetCandidates = Array.isArray(candidates) ? candidates : [];
      liteSelectedTargetIndex = -1;
      confirmButton.disabled = true;
      if (!liteTargetCandidates.length) {{
        const empty = document.createElement('div');
        empty.className = 'target-candidate-empty';
        empty.textContent = restoringOriginal
          ? '未找到可核验的未结束原通告，请在办理记录中核对首条同步状态。'
          : '未找到可关联的未结束或本月已结束目标记录。';
        list.replaceChildren(empty);
        return;
      }}
      const rows = liteTargetCandidates.map((candidate, index) => {{
        const row = document.createElement('button');
        row.className = 'target-candidate-row';
        row.type = 'button';
        row.setAttribute('data-target-candidate-index', String(index));
        const title = document.createElement('strong');
        title.textContent = candidate.title || '未命名目标记录';
        const meta = document.createElement('span');
        meta.textContent = [
          candidate.building || '',
          candidate.status ? '状态 ' + candidate.status : '',
          candidate.start_time || candidate.end_time ? `时间 ${{candidate.start_time || '-'}} ~ ${{candidate.end_time || '-'}}` : '',
        ].filter(Boolean).join(' · ');
        const reason = document.createElement('small');
        reason.textContent = candidate.match_reason || (candidate.date_matched ? '时间匹配' : '相似记录');
        row.append(title, meta, reason);
        return row;
      }});
      list.replaceChildren(...rows);
    }}
    async function openTargetCandidates(form, opener) {{
      if (!form) {{
        showLiteError('当前通告尚未加载完成，请重新打开后再试。');
        return;
      }}
      const payload = targetLookupPayload(form);
      const activeTargetTypes = ['maintenance', 'change', 'repair'];
      if (!payload.title && !activeTargetTypes.includes(payload.work_type)) {{
        showLiteError('请先填写标题或名称，再查找目标记录。');
        return;
      }}
      setButtonBusy(opener, true);
      setLiteStatus('正在查找目标多维记录...');
      try {{
        const response = await fetch('/api/notice-target-candidates', {{
          method: 'POST',
          headers: {{ 'Content-Type': 'application/json' }},
          credentials: 'same-origin',
          body: JSON.stringify(payload),
        }});
        const data = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, data)) return;
        if (!response.ok || data.ok === false) throw new Error(data.error || '查询目标记录失败');
        const result = data.data || data;
        renderTargetCandidates(result.candidates || [], needsOriginalNotice(form));
        const modal = document.getElementById('lite-target-candidates');
        if (modal) modal.hidden = false;
        setLiteStatus(`找到 ${{(result.candidates || []).length}} 条候选目标记录`);
        const sourceId = previewValue(form, 'source_record_id');
        if (sourceId && ['maintenance', 'change'].includes(payload.work_type)) {{
          try {{
            const params = new URLSearchParams({{scope: payload.scope || getCurrentScope(),
              work_type: payload.work_type, source_record_id: sourceId}});
            const pendingResponse = await fetch('/api/notice-identity/bind-wait?' + params, {{credentials:'same-origin'}});
            const pendingData = await pendingResponse.json().catch(() => ({{}}));
            const pending = pendingData.data || pendingData;
            if (pendingResponse.ok && pending.state && document.getElementById('lite-notice-form') === form
                && previewValue(form, 'source_record_id') === sourceId) setLiteStatus(pending.message || '');
          }} catch (_) {{ /* Keep the candidate picker usable. */ }}
        }}
      }} catch (error) {{
        showLiteError(error && error.message ? error.message : '查询目标记录失败');
        setLiteStatus(error && error.message ? error.message : '查询目标记录失败');
      }} finally {{
        setButtonBusy(opener, false);
      }}
    }}
    function selectTargetCandidate(index) {{
      liteSelectedTargetIndex = index;
      document.querySelectorAll('.target-candidate-row').forEach((node, nodeIndex) => {{
        node.classList.toggle('active', nodeIndex === index);
      }});
      const confirmButton = document.getElementById('lite-target-candidates-confirm');
      if (confirmButton) confirmButton.disabled = index < 0;
    }}
    async function confirmTargetCandidateBinding() {{
      const candidate = liteTargetCandidates[liteSelectedTargetIndex];
      const form = document.getElementById('lite-notice-form');
      const targetRecordId = targetCandidateRecordId(candidate);
      if (!form || !candidate || !targetRecordId) {{
        showLiteError('请先选择一条目标多维记录。');
        return;
      }}
      if (liteTargetBindInFlight) {{
        setLiteStatus('正在保存目标关系，请稍候...');
        return;
      }}
      const sourceRecordIdAtStart = previewValue(form, 'source_record_id');
      const activeItemIdAtStart = previewValue(form, 'active_item_id');
      const currentTargetIdAtStart = previewValue(form, 'target_record_id');
      const restoringOriginal = needsOriginalNotice(form);
      const originalAction = form.dataset.action;
      const workTypeAtStart = (
        previewValue(form, 'work_type') || form.dataset.workType || 'maintenance'
      );
      const formValuesAtStart = JSON.stringify(captureNoticeFormValues(form));
      const wasDirtyAtStart = liteFormDirty;
      const bindSequence = ++liteTargetBindSequence;
      liteTargetBindInFlight = true;
      const confirmButton = document.getElementById('lite-target-candidates-confirm');
      setButtonBusy(confirmButton, true);
      setLiteStatus('正在绑定并核验目标多维关系...');
      try {{
        const payload = {{
          scope: previewValue(form, 'scope') || getCurrentScope(),
          binding_context: restoringOriginal || form.dataset.detailMode === 'ongoing' ? 'ongoing' : 'planned',
          work_type: previewValue(form, 'work_type') || form.dataset.workType || 'maintenance',
          notice_type: previewValue(form, 'notice_type'),
          active_item_id: String(
            previewValue(form, 'active_item_id') || candidate.active_item_id || ''
          ).trim(),
          source_record_id: previewValue(form, 'source_record_id'),
          target_record_id: targetRecordId,
          record_id: targetRecordId,
          title: previewValue(form, 'title') || candidate.title || '',
          reason: previewValue(form, 'reason'),
          start_time: previewValue(form, 'start_time'),
          end_time: previewValue(form, 'end_time'),
          status: candidate.status || '',
        }};
        const response = await fetch('/api/notice-identity/bind', {{
          method: 'POST',
          headers: {{ 'Content-Type': 'application/json' }},
          credentials: 'same-origin',
          body: JSON.stringify(payload),
        }});
        const data = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, data)) return;
        if (!response.ok || data.ok === false) throw new Error(data.error || '绑定目标记录失败');
        const bindingResult = data.data || data;
        if (bindingResult.binding_pending) {{
          closeTargetCandidates();
          setLiteStatus(bindingResult.message || '关联请求已保存，等待飞书同步后自动核验绑定。');
          return;
        }}
        if (
          bindSequence !== liteTargetBindSequence
          || document.getElementById('lite-notice-form') !== form
          || previewValue(form, 'source_record_id') !== sourceRecordIdAtStart
          || previewValue(form, 'active_item_id') !== activeItemIdAtStart
          || previewValue(form, 'target_record_id') !== currentTargetIdAtStart
          || (previewValue(form, 'work_type') || form.dataset.workType || 'maintenance')
            !== workTypeAtStart
        ) {{
          closeTargetCandidates();
          setLiteStatus('目标关系已保存；当前通告已切换，未改写当前表单');
          refreshTaskInboxAfterIdentityBinding().catch(() => null);
          return;
        }}
        const result = data.data || data;
        const targetEnded = result.target_finished ?? isEndedCandidate(candidate);
        const targetFormFields = result.target_form_fields
          || result.validation?.target_form_fields
          || candidate.form_fields
          || {{}};
        setFormValue(form, 'target_record_id', targetRecordId);
        const formChangedWhileSaving = (
          JSON.stringify(captureNoticeFormValues(form)) !== formValuesAtStart
        );
        const appliedFieldCount = formChangedWhileSaving || restoringOriginal
          ? 0
          : applyTargetRecordFormFields(form, targetFormFields);
        applyIdentityBindingToInbox(
          form,
          Object.assign({{}}, result, {{
            target_ended: targetEnded,
            target_status: result.target_status || candidate.status || '',
          }}),
          targetRecordId
        );
        form.dataset.targetEnded = targetEnded ? '1' : '';
        const status = document.getElementById('lite-target-link-status');
        if (status) status.textContent = targetEnded
          ? '已闭环'
          : '已绑定';
        if (targetEnded) {{
          updateNoticePreview(form);
        }} else {{
          setOngoingSubmitButtons(form);
          if (restoringOriginal) {{
            form.dataset.action = originalAction;
            updateNoticePreview(form);
          }}
        }}
        // The backend has already persisted the relation and returned fields.
        // Only preserve edits that existed before binding so the drawer can close
        // without requiring the user to send a notice.
        setLiteFormDirty(formChangedWhileSaving ? true : wasDirtyAtStart);
        closeTargetCandidates();
        setLiteStatus(
          formChangedWhileSaving
            ? '目标关系已保存；检测到你继续编辑，未覆盖当前输入'
            : (appliedFieldCount > 0 ? '已绑定目标记录并填入字段' : '目标多维关系已保存')
        );
        refreshTaskInboxAfterIdentityBinding().catch(() => {{
          const overlay = noticeDrawerOverlay();
          if (overlay) overlay.dataset.detailNeedsReload = '1';
        }});
      }} catch (error) {{
        showLiteError(error && error.message ? error.message : '绑定目标记录失败');
      }} finally {{
        if (bindSequence === liteTargetBindSequence) {{
          liteTargetBindInFlight = false;
        }}
        setButtonBusy(confirmButton, false);
      }}
    }}
    function manualImageIdentityKey(form) {{
      if (!form || previewValue(form, 'manual') !== '1') return '';
      return `clipflow:manual-image:${{previewValue(form, 'scope') || getCurrentScope()}}:${{previewValue(form, 'work_type') || form.dataset.workType || ''}}`;
    }}
    function restoreManualImageIdentity(form) {{
      const key = manualImageIdentityKey(form);
      if (!key || previewValue(form, 'source_record_id') || previewValue(form, 'target_record_id')) return;
      try {{
        const stored = String(sessionStorage.getItem(key) || '').trim();
        const current = previewValue(form, 'manual_id');
        if (stored) setFormValue(form, 'manual_id', stored);
        else if (current) sessionStorage.setItem(key, current);
      }} catch {{}}
    }}
    function clearManualImageIdentityForLink(link) {{
      try {{
        const url = new URL(link.href, location.href);
        const scope = url.searchParams.get('scope') || getCurrentScope();
        const workType = url.searchParams.get('work_type') || '';
        sessionStorage.removeItem(`clipflow:manual-image:${{scope}}:${{workType}}`);
      }} catch {{}}
    }}
    function hydrateLitePreview() {{
      const form = document.getElementById('lite-notice-form');
      fillTitle(form);
      restoreManualImageIdentity(form);
      resetSitePhotoState(form);
      resetAliConfirmationState(form);
      resetActualActionTime(form);
      updateNoticePreview(form);
      syncNoticeDrawerState();
      checkStartGate(form);
      syncManualSourceBindingControls(form);
      resetLiteDraftTracking(form);
      restoreLiteDraft(form).catch(() => null).finally(()=>hydrateDingTalkPicker(form));
      refreshNoticeTags();
    }}
    async function hydrateDingTalkPicker(form) {{
      const panel=form?.querySelector('[data-dingtalk-options]');
      if(!panel)return;
      const work=form.elements.namedItem('work_type')?.value||'maintenance';
      panel.textContent='正在读取机器人…';
      try {{
        const response=await fetch('/api/workbench/dingtalk-options?work_type='+encodeURIComponent(work)+'&target_record_id='+encodeURIComponent(form.elements.namedItem('target_record_id')?.value||''),{{credentials:'same-origin'}});
        const result=await response.json();if(!response.ok||!result.ok)throw new Error(result.error||'机器人读取失败');
        if(!form.isConnected)return;
        const restored=form.elements.namedItem('dingtalk_robot_ids_json');
        if(restored&&(!restored.value||restored.value==='[]')&&result.data?.selected_robot_ids?.length)restored.value=JSON.stringify(result.data.selected_robot_ids);
        const render=()=>{{
          if(!form.isConnected)return;
          const field=form.elements.namedItem('dingtalk_robot_ids_json');
          let selected=[];try{{selected=JSON.parse(field.value||'[]');}}catch{{}}
          if(!Array.isArray(selected))selected=[];
          const buildings=syncBuildingSelection(form),rawType=form.elements.namedItem('notice_type')?.value||'';
          const type=['上电通告','下电通告'].includes(rawType)?'上下电通告':rawType;
          const robots=(result.data?.robots||[]).filter(r=>(!r.types.length||r.types.includes(type))&&(!r.scopes.length||buildings.some(s=>r.scopes.includes(s))));
          form.querySelector('[data-dingtalk-picker]').hidden=false;
          panel.replaceChildren();
          for(const robot of robots){{
            const label=document.createElement('label'),input=document.createElement('input');input.type='checkbox';input.checked=selected.includes(robot.id);input.style.width='18px';input.style.minHeight='18px';label.style.cssText='display:flex;align-items:center;gap:6px;min-height:36px';label.title=robot.remark||'';
            input.addEventListener('change',()=>{{let ids=[];try{{ids=JSON.parse(field.value||'[]');}}catch{{}}field.value=JSON.stringify(input.checked?[...new Set([...ids,robot.id])]:ids.filter(id=>id!==robot.id));field.dispatchEvent(new Event('input',{{bubbles:true}}));}});
            label.append(input,document.createTextNode(robot.name+(robot.remark?' · '+robot.remark:'')));panel.append(label);
          }}
          if(!robots.length)panel.textContent='当前没有适用的已启用机器人';
          if(selected.some(id=>!robots.some(r=>r.id===id))){{const clear=document.createElement('button');clear.type='button';clear.textContent='移除已失效的机器人选择';clear.onclick=()=>{{field.value=JSON.stringify(selected.filter(id=>robots.some(r=>r.id===id)));field.dispatchEvent(new Event('input',{{bubbles:true}}));render();}};panel.append(clear);}}
        }};
        render();
        updateActionAvailability(form);
        form.addEventListener('change',event=>{{if(['building_codes','notice_type'].includes(event.target.name))render();}});
      }}catch(error){{if(form.isConnected){{panel.textContent='机器人读取失败，可重试；原通告内容保留。';const retry=document.createElement('button');retry.type='button';retry.textContent='重新读取';retry.onclick=()=>hydrateDingTalkPicker(form);panel.append(retry);}}}}
    }}
    let noticeTagsTimer = 0, noticeTagsRequest = null, noticeTagsSequence = 0;
    function stopNoticeTags() {{
      noticeTagsSequence++;
      window.clearTimeout(noticeTagsTimer);
      noticeTagsRequest?.abort(); noticeTagsRequest = null;
    }}
    async function refreshNoticeTags() {{
      stopNoticeTags();
      const form = document.getElementById('lite-notice-form'), panel = document.getElementById('lite-alert-tags');
      if (!form || !panel || document.hidden || litePageSuspended || !noticeDrawerOverlay()?.classList.contains('open')) return;
      const target = String(previewValue(form, 'target_record_id') || '').trim();
      const workType = String(previewValue(form, 'work_type') || '');
      panel.replaceChildren(); panel.hidden = true;
      if (isMissingTargetRecordId(target)) {{ panel.hidden = true; return; }}
      const sequence = noticeTagsSequence, controller = new AbortController();
      const stillCurrent = () => sequence === noticeTagsSequence && panel.isConnected
        && target === String(previewValue(form, 'target_record_id') || '').trim()
        && workType === String(previewValue(form, 'work_type') || '');
      noticeTagsRequest = controller;
      const timeout = window.setTimeout(() => controller.abort(), 8000);
      const line = (tag, text) => {{ const node = document.createElement(tag); node.textContent = text; panel.appendChild(node); return node; }};
      let pending = false, retryDelay = 0;
      try {{
        const query = new URLSearchParams({{target_record_id:target,work_type:workType}});
        const response = await fetch('/api/notice-alert-tags?' + query, {{credentials:'same-origin',signal:controller.signal}});
        const value = await response.json();
        if (!stillCurrent()) return;
        if (!response.ok || value.ok === false) throw new Error('推荐标签暂不可用，通告业务不受影响。');
        const data = value.data;
        panel.replaceChildren(); panel.hidden = !data;
        if (!data) return;
        const heading = line('header', '通告推荐标签（仅供现场核对，不代表已给告警打标）');
        pending = data.status === 'pending';
        retryDelay = pending ? 5000 : data.status === 'failed' ? Math.max(10000, Math.min(60000, Number(data.retry_after || 0) * 1000 - Date.now())) : 0;
        if (pending) {{ const spinner = document.createElement('span'); spinner.className = 'tag-loading'; heading.prepend(spinner); line('p','正在后台生成推荐标签…'); }}
        else if (data.status === 'ready') {{
          line('p', (data.title ? data.title + ' · ' : '') + (data.action === 'start' ? '开始' : '更新'));
          for (const tag of data.tags || []) line('strong','【' + tag.label + '】' + tag.content);
        }} else line('p', data.error || '推荐标签获取失败，通告业务不受影响。');
        if (data.message_warning) line('p', data.message_warning);
      }} catch (error) {{
        if (!stillCurrent()) return;
        panel.replaceChildren(); panel.hidden = false;
        line('p','推荐标签暂不可用，通告发送不受影响。');
      }} finally {{
        window.clearTimeout(timeout);
        if (stillCurrent()) {{ noticeTagsRequest = null; if (retryDelay) noticeTagsTimer = window.setTimeout(refreshNoticeTags,retryDelay); }}
      }}
    }}
    function setSubmitButtons(form, action) {{
      const actions = form.querySelector('.form-action-buttons') || form.querySelector('.form-actions');
      if (!actions) return;
      actions.querySelectorAll('button[name="submit_action"],button[data-ongoing-delete-mode]').forEach(node => node.remove());
      const button = document.createElement('button');
      button.className = 'btn primary';
      button.type = 'submit';
      button.name = 'submit_action';
      button.value = action === 'update' ? 'update' : 'start';
      button.textContent = action === 'update' ? '发送更新' : '发送开始';
      actions.appendChild(button);
      resetActualActionTime(form);
      updateNoticePreview(form);
    }}
    function setOngoingSubmitButtons(form) {{
      const actions = form.querySelector('.form-action-buttons') || form.querySelector('.form-actions');
      if (!actions) return;
      actions.querySelectorAll('button[name="submit_action"],button[data-ongoing-delete-mode]').forEach(node => node.remove());
      if (form.dataset.localOnly === '1') {{
        const deleteButton = document.createElement('button');
        deleteButton.className = 'btn danger-ghost';
        deleteButton.type = 'button';
        deleteButton.setAttribute('data-ongoing-delete-mode', 'remote');
        deleteButton.textContent = '删除通告';
        actions.appendChild(deleteButton);
        setLiteStatus('该事件尚未上传，可直接删除本地记录');
        return;
      }}
      const updateButton = document.createElement('button');
      updateButton.className = 'btn primary';
      updateButton.type = 'submit';
      updateButton.name = 'submit_action';
      updateButton.value = 'update';
      updateButton.textContent = '发送更新';
      const endButton = document.createElement('button');
      endButton.className = 'btn danger';
      endButton.type = 'submit';
      endButton.name = 'submit_action';
      endButton.value = 'end';
      endButton.textContent = '发送结束';
      const deleteButton = document.createElement('button');
      deleteButton.className = 'btn danger-ghost';
      deleteButton.type = 'button';
      deleteButton.setAttribute('data-ongoing-delete-mode', 'remote');
      deleteButton.textContent = '删除通告';
      actions.appendChild(updateButton);
      actions.appendChild(endButton);
      actions.appendChild(deleteButton);
      resetActualActionTime(form);
      updateNoticePreview(form);
    }}
    function setUnuploadedSubmitButtons(form) {{
      form.dataset.action = 'start';
      setSubmitButtons(form, 'start');
      const actions = form.querySelector('.form-action-buttons') || form.querySelector('.form-actions');
      if (!actions) return;
      const deleteButton = document.createElement('button');
      deleteButton.className = 'btn danger-ghost';
      deleteButton.type = 'button';
      deleteButton.setAttribute('data-ongoing-delete-mode', 'remote');
      deleteButton.textContent = '删除通告';
      actions.append(deleteButton);
    }}
    function resetSourceTypeFields(form) {{
      for (const name of [
        'source_work_type', 'converted_from_work_type', 'converted_to_work_type',
        'sync_maintenance_target', 'paired_maintenance_target_record_id',
        'paired_maintenance_original_title', 'paired_maintenance_actual_start_time'
      ]) setFormValue(form, name, '');
    }}
    function applySourceRowToDetail(link) {{
      const form = document.getElementById('lite-notice-form');
      if (!form || !link || !link.matches('.notice-row,.ongoing-row')) return false;
      const isOngoing = link.matches('.ongoing-row');
      const workType = link.getAttribute('data-work-type') || '';
      if (workType && form.dataset.workType && workType !== form.dataset.workType) return false;
      const draft = draftFromRow(link);
      const linkedOngoing = isOngoing || link.getAttribute('data-linked-ongoing') === '1';
      // A selected source needs the source-bound form, not the previous manual choice controls.
      if (form.querySelector('[data-manual-source-binding]') && link.dataset.sourceRecordId) return false;
      const action = linkedOngoing && link.getAttribute('data-target-record-id') ? 'update' : (link.getAttribute('data-action') || 'start');
      if (workType === 'maintenance' && !linkedOngoing && action === 'start' && draft._auto_plan_times === '1') {{
        const base = Date.now() + 8 * 3600000;
        const now = new Date(base);
        const start = new Date(Math.ceil(base / 1800000) * 1800000);
        let end;
        if (now.getUTCHours() > 18 || (now.getUTCHours() === 18 && (now.getUTCMinutes() || now.getUTCSeconds() || now.getUTCMilliseconds()))) {{
          end = new Date(now); end.setUTCHours(0, 0, 0, 0); end.setUTCDate(end.getUTCDate() + 1); end.setUTCHours(9, 0, 0, 0);
        }} else {{
          end = new Date(start); end.setUTCHours(18, 30, 0, 0);
          if (end <= start) end.setUTCDate(end.getUTCDate() + 1);
        }}
        draft.start_time = start.toISOString().slice(0, 16);
        draft.end_time = end.toISOString().slice(0, 16);
      }}
      const title = link.getAttribute('data-title') || draft.title || '选择左侧事项';
      form.dataset.action = action;
      form.dataset.detailMode = linkedOngoing ? 'ongoing' : 'source';
      form.dataset.localOnly = '';
      form.dataset.targetEnded = '';
      delete form.dataset.submitOperationId;
      delete form.dataset.pendingActionJobId;
      setFormSubmitBusy(form, false);
      setFormValue(form, 'manual', '');
      setFormValue(form, 'manual_id', '');
      resetSourceTypeFields(form);
      setFormValue(form, 'execution_party', draft.execution_party || '');
      for (const [key, value] of Object.entries(draft)) {{
        setFormValue(form, key, value);
      }}
      form.elements.namedItem('title').dataset.autoPrefix = draft._auto_title_prefix || '';
      fillTitle(form);
      const sourceRecordId = link.getAttribute('data-source-record-id') || (!isOngoing ? link.getAttribute('data-record-id') : '') || '';
      const sourceEventId = link.getAttribute('data-source-event-id') || '';
      const sourceEventTitle = link.getAttribute('data-source-event-title') || '';
      const targetRecordId = linkedOngoing ? (link.getAttribute('data-target-record-id') || '') : '';
      setFormValue(form, 'record_id', targetRecordId || sourceRecordId);
      setFormValue(form, 'source_record_id', sourceRecordId);
      resetRepairEventSelection(
        form,
        workType === 'repair',
        sourceRecordId
      );
      setFormValue(form, 'related_event_record_id', sourceEventId);
      setFormValue(form, 'repair_management_record_id', sourceRecordId);
      const repairEventStatus = form.querySelector('#lite-repair-event-link-status');
      if (repairEventStatus && workType === 'repair') {{
        repairEventStatus.textContent = sourceEventTitle || (sourceEventId ? '已关联事件' : '未选择');
      }}
      setSourceLinkDisplay(form, sourceRecordId, sourceRecordId ? '已关联' : '未关联');
      setFormValue(form, 'target_record_id', targetRecordId);
      setFormValue(
        form,
        'active_item_id',
        linkedOngoing
          ? (link.getAttribute('data-active-item-id') || targetRecordId || sourceRecordId)
          : ''
      );
      setFormValue(form, 'site_photo_count', link.getAttribute('data-site-photo-count') || '0');
      setFormValue(form, 'mop_status', link.getAttribute('data-mop-status') || '');
      if (isOngoing) {{
        litePollingSelection = null;
        const selector = form.querySelector('[data-polling-work-order-select]');
        if (selector) selector.hidden = action !== 'start';
        form.querySelectorAll('[data-polling-group-id]').forEach(node => node.remove());
        const groupId = link.getAttribute('data-polling-group-id');
        if (groupId) {{
          const panel = document.createElement('section'); panel.className = 'form-section polling-work-order-status';
          panel.setAttribute('data-polling-group-id', groupId); panel.textContent = '正在读取本条工单状态…';
          form.querySelector('.form-actions')?.before(panel);
        }}
        setFormValue(form, 'manual', !targetRecordId && !sourceRecordId ? '1' : '');
        setFormValue(form, 'manual_id', !targetRecordId && !sourceRecordId ? link.getAttribute('data-active-item-id') || '' : '');
        setFormValue(form, 'manual_binding_choice', sourceRecordId ? 'bind' : '');
      }} else {{
        const selector = form.querySelector('[data-polling-work-order-select]');
        if (selector) selector.hidden = linkedOngoing && action !== 'start';
        form.querySelectorAll('[data-polling-group-id]').forEach(node => node.remove());
        litePollingSelection = null;
      }}
      form.querySelector('.detail-head strong')?.replaceChildren(document.createTextNode(title));
      setDetailModeNote('');
      syncImagePanelsFromRow(form, link);
      resetSitePhotoState(form, Number(link.getAttribute('data-site-photo-count') || 0));
      resetAliConfirmationState(form);
      if (isOngoing && !targetRecordId) setUnuploadedSubmitButtons(form);
      else if (linkedOngoing) setOngoingSubmitButtons(form);
      else setSubmitButtons(form, action);
      updateNoticePreview(form);
      setLiteStatus(isOngoing && !targetRecordId
        ? '该通告尚未上传首条，可继续编辑后发送'
        : linkedOngoing
        ? '该事项已在进行中，可发送更新、结束或删除'
        : '已选择计划通告，可继续编辑后发送');
      openNoticeDrawer(title, link);
      resetLiteDraftTracking(form);
      syncManualSourceBindingControls(form);
      restoreLiteDraft(form).catch(() => null);
      return true;
    }}
    async function navigateLite(url, options = {{}}) {{
      if (options.reuseWorkspace) {{
        const current = liteTargetUrl(location.href), next = liteTargetUrl(url);
        const month = new Intl.DateTimeFormat('en-GB', {{timeZone:'Asia/Shanghai', month:'numeric'}}).format(new Date()) + '月';
        const defaults = {{scope:initialScope, work_type:'all', month, search:'', specialty:'', pending_page:'1', ongoing_page:'1'}};
        const sameWorkspace = Object.entries(defaults).every(([key, fallback]) => (current.searchParams.get(key) || fallback) === (next.searchParams.get(key) || fallback));
        const selectionKeys = ['active_item_id', 'record_id', 'manual', 'repair_management_record_id'];
        const knownKeys = new Set([...Object.keys(defaults), ...selectionKeys, '_assistant_frame', '_frame_retry']);
        if (sameWorkspace && Array.from(next.searchParams.keys()).every(key => knownKeys.has(key)) && !selectionKeys.some(key => next.searchParams.has(key))) {{
          if (noticeDrawerOverlay()?.classList.contains('open')) {{
            if (!(await prepareLiteNavigation())) return;
            closeNoticeDrawer({{resetUrl:false}});
          }}
          setLiteLocation(url, true);
          return;
        }}
      }}
      const useWorkspaceSwitch = Boolean(options.workspaceSwitch);
      const silent = Boolean(options.silent);
      const selectors = Array.isArray(options.selectors) ? options.selectors : [];
      const detailOnly = Boolean(options.detailOnly) || selectors.includes('#detail-panel');
      const generation = ++liteNavigationGeneration;
      const initialForm = document.getElementById('lite-notice-form');
      const initialRevision = liteDraftRevision;
      setPanelLoading(!silent);
      setWorkspaceSwitching(useWorkspaceSwitch, options.loadingText || options.label || '正在加载通告');
      if (!silent) setLiteStatus(options.label || '正在切换...');
      const scrollPositions = options.preserveWorkspaceScroll ? captureWorkspaceScroll() : null;
      let timeout = 0, timedOut = false;
      let controller;
      try {{
        if (liteNavigateController) liteNavigateController.abort();
        controller = liteNavigateController = new AbortController();
        timeout = window.setTimeout(() => {{ timedOut = true; controller.abort(); }}, 15000);
        const response = await fetch(liteFragmentUrl(url, detailOnly), {{
          credentials: 'same-origin',
          signal: controller.signal,
          headers: {{ 'Accept': 'application/json' }},
        }});
        const payload = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, payload)) return;
        if (!response.ok || payload.ok === false) {{
          throw new Error(payload.error || '页面加载失败');
        }}
        if (generation !== liteNavigationGeneration) return;
        const data = payload.data && typeof payload.data === 'object'
          ? payload.data
          : payload;
        if (options.protectDraft && (liteFormDirty || liteDraftRevision !== initialRevision || initialForm !== document.getElementById('lite-notice-form') || initialForm?.dataset.pendingActionJobId)) {{
          const next = fragmentElement(data.fragments?.detail || '');
          const nextStatus = next?.querySelector('[data-polling-group-id]');
          const oldStatus = initialForm?.querySelector('[data-polling-group-id]');
          if (nextStatus && oldStatus && nextStatus.getAttribute('data-polling-group-id') === oldStatus.getAttribute('data-polling-group-id')) oldStatus.replaceWith(nextStatus);
          return;
        }}
        applyLiteFragments(data, url, options.push !== false, detailOnly);
        if (options.preserveWorkspaceScroll) restoreWorkspaceScroll(scrollPositions);
      }} catch (error) {{
        if (timedOut) throw new Error('通告读取超时，当前列表和填写已保留，请稍后重试。');
        if (error && error.name === 'AbortError') return;
        throw error;
      }} finally {{
        window.clearTimeout(timeout);
        if (liteNavigateController === controller) liteNavigateController = null;
        if (generation === liteNavigationGeneration) {{
          setPanelLoading(false);
          setWorkspaceSwitching(false);
          if (!silent && liteQtActiveRefreshPending) scheduleLiteQtActiveRefresh();
        }}
      }}
    }}
    async function refreshCurrentLite(label, selectors) {{
      await navigateLite(location.href, {{ push: false, label: label || '正在刷新...', selectors, preserveWorkspaceScroll: true }});
    }}
    function waitLiteRefresh(delayMs) {{
      return new Promise((resolve) => window.setTimeout(resolve, delayMs));
    }}
    async function fetchLiteRefreshJson(url, timeoutMs) {{
      const controller = new AbortController();
      const timer = window.setTimeout(() => controller.abort(), timeoutMs || 15000);
      try {{
        const response = await fetch(url, {{
          credentials: 'same-origin',
          signal: controller.signal,
        }});
        const payload = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, payload)) return null;
        if (!response.ok || payload.ok === false) {{
          throw new Error(payload.error || '刷新请求失败');
        }}
        return payload.data && typeof payload.data === 'object'
          ? payload.data
          : payload;
      }} catch (error) {{
        if (error && error.name === 'AbortError') {{
          throw new Error('刷新请求超时，后台可能仍在处理，请稍后再试。');
        }}
        throw error;
      }} finally {{
        window.clearTimeout(timer);
      }}
    }}
    async function liteFetchThenRefresh(url, label, kind) {{
      clearLiteHtmlCache();
      setLiteStatus(label + '中...');
      const startData = await fetchLiteRefreshJson(url, 15000);
      if (!startData) return;
      const inflightKey = kind + '_refresh_inflight';
      const reusedKey = kind + '_refresh_reused';
      const refreshedAtKey = kind + '_refreshed_at';
      const alreadyComplete = startData.mock_external === true || (
        startData[inflightKey] === false
        && (startData[reusedKey] === true || startData[refreshedAtKey])
      );
      let refreshComplete = alreadyComplete;
      if (!alreadyComplete) {{
        const deadline = Date.now() + 180000;
        let delayMs = 650;
        while (Date.now() < deadline) {{
          await waitLiteRefresh(delayMs);
          const statusParams = new URLSearchParams({{
            kind: kind,
            scope: getCurrentScope(),
          }});
          const statusData = await fetchLiteRefreshJson(
            '/api/source-refresh-status?' + statusParams.toString(),
            15000,
          );
          if (!statusData) return;
          if (statusData.status === 'success') {{
            refreshComplete = true;
            break;
          }}
          if (statusData.status === 'failed') {{
            throw new Error(statusData.error || label + '失败');
          }}
          delayMs = Math.min(2500, Math.round(delayMs * 1.25));
          if (Date.now() >= deadline) {{
            throw new Error('后台刷新等待超时，当前仍显示上次成功数据；可稍后再试。');
          }}
        }}
      }}
      if (!refreshComplete) {{
        throw new Error('后台刷新等待超时，当前仍显示上次成功数据；可稍后再试。');
      }}
      await refreshCurrentLite(label + '完成，正在更新页面...');
    }}
    let liteChangeConfirmationItems = [];
    let liteChangeConfirmationFilter = 'pending';
    const liteChangeConfirmationDrafts = new Map();
    let liteActiveChangeConfirmationRecordId = '';
    function changeConfirmationModal() {{ return document.getElementById('lite-change-confirmations'); }}
    function closeChangeConfirmations() {{
      const modal = changeConfirmationModal();
      if (modal) modal.hidden = true;
      liteActiveChangeConfirmationRecordId = '';
    }}
    function closeChangeScreenshotPreview() {{const modal=document.getElementById('lite-change-screenshot-preview'),image=document.getElementById('lite-change-screenshot-preview-image');if(modal)modal.hidden=true;if(image)image.removeAttribute('src')}}
    function openChangeScreenshotPreview(url,title) {{const modal=document.getElementById('lite-change-screenshot-preview'),image=document.getElementById('lite-change-screenshot-preview-image'),heading=document.getElementById('lite-change-screenshot-preview-title');if(!modal||!image||!url)return;image.src=url;image.alt=title||'阿里确认截图原图';if(heading)heading.textContent=title||'查看原图';modal.hidden=false;document.getElementById('lite-change-screenshot-preview-close')?.focus()}}
    function changeConfirmationStateLabel(state) {{
      if (state === 'missing_screenshot') return '待上传截图';
      if (state === 'awaiting_confirmation') return '待H楼确认';
      if (state === 'confirmed') return '已确认';
      return state || '待处理';
    }}
    function renderChangeConfirmations() {{
      const list = document.getElementById('lite-change-confirmation-list');
      if (!list) return;
      const visible = liteChangeConfirmationItems.filter(item => {{
        if (liteChangeConfirmationFilter === 'all') return true;
        if (liteChangeConfirmationFilter === 'pending') return item.state !== 'confirmed';
        return item.state === liteChangeConfirmationFilter;
      }});
      if (!visible.length) {{
        const empty = document.createElement('div');
        empty.className = 'empty compact';
        empty.textContent = liteChangeConfirmationFilter === 'all' ? '当前没有通告截图任务' : '当前没有待处理通告';
        list.replaceChildren(empty);
        return;
      }}
      const rows = visible.map(item => {{
        const row = document.createElement('article');
        row.className = 'change-confirmation-row';
        row.dataset.changeConfirmationRecordId = String(item.target_record_id || '');
        const body = document.createElement('div');
        const title = document.createElement('strong');
        title.textContent = item.title || item.target_record_id || '未命名通告';
        const meta = document.createElement('div');
        meta.className = 'change-confirmation-meta';
        for (const [text, tone] of [
          [item.notice_type || '变更通告', ''],
          [item.building || '楼栋未识别', ''],
          [item.target_status || '进行中', ''],
          [changeConfirmationStateLabel(item.state), item.state === 'confirmed' ? 'success' : 'warn'],
          [item.last_reminder_at ? `已提醒 ${{item.reminder_count || 1}} 次` : '尚未提醒', ''],
        ]) {{
          const chip = document.createElement('span');
          chip.className = tone;
          chip.textContent = text;
          meta.append(chip);
        }}
        body.append(title, meta);
        if (item.ai_review?.reason) {{
          const note = document.createElement('small');
          note.textContent = 'AI 初审 · ' + item.ai_review.reason;
          body.append(note);
        }}
        const localScreenshots = Array.isArray(item.local_screenshot_items)
          ? item.local_screenshot_items.filter(entry => entry?.target_written && String(entry?.preview_url || '').startsWith('/api/notice-images/'))
          : [];
        if (localScreenshots.length) {{
          const gallery = document.createElement('div');
          gallery.className = 'change-confirmation-gallery';
          localScreenshots.forEach((attachment, index) => {{
            const label = String(attachment.file_name || `阿里确认截图${{index + 1}}`);
            const url = String(attachment.preview_url || '');
            const button = document.createElement('button');
            const image = document.createElement('img');
            button.type = 'button';
            button.className = 'change-confirmation-thumb';
            button.title = `点击放大：${{label}}`;
            button.setAttribute('aria-label', button.title);
            image.src = url;
            image.alt = label;
            image.loading = 'lazy';
            button.append(image);
            button.onclick = () => openChangeScreenshotPreview(url, label);
            gallery.append(button);
          }});
          body.append(gallery);
        }} else if (Number(item.screenshot_count || 0) > 0) {{
          const missingLocal = document.createElement('div');
          missingLocal.className = 'change-confirmation-local-missing';
          missingLocal.textContent = '本机无图片副本，可重新上传。';
          body.append(missingLocal);
        }}
        if (item.last_error) {{
          const error = document.createElement('div');
          error.className = 'change-confirmation-error';
          error.textContent = item.last_error;
          body.append(error);
        }}
        const actions = document.createElement('div');
        actions.className = 'change-confirmation-actions';
        const recordId = String(item.target_record_id || '');
        const pendingLocal = (Array.isArray(item.local_screenshot_items) ? item.local_screenshot_items : [])
          .filter(entry => !entry?.target_written)
          .slice(-1)[0] || null;
        if (!liteChangeConfirmationDrafts.has(recordId) && pendingLocal) {{
          liteChangeConfirmationDrafts.set(recordId, pendingLocal);
        }}
        const staged = liteChangeConfirmationDrafts.get(recordId) || null;
        const uploadZone = document.createElement('label');
        uploadZone.className = 'change-confirmation-upload-zone';
        uploadZone.tabIndex = 0;
        uploadZone.setAttribute('data-change-confirmation-upload-zone', recordId);
        uploadZone.classList.toggle('active', liteActiveChangeConfirmationRecordId === recordId);
        const input = document.createElement('input');
        input.type = 'file';
        input.accept = 'image/*';
        input.setAttribute('data-change-confirmation-file', recordId);
        const lead = document.createElement('span');
        lead.className = 'site-photo-add-icon';
        lead.textContent = '＋';
        const copy = document.createElement('span');
        copy.className = 'change-confirmation-upload-copy';
        const copyTitle = document.createElement('b');
        copyTitle.textContent = staged ? '已暂存' : '添加截图';
        const copyText = document.createElement('span');
        copyText.textContent = staged?.file_name || '点击或聚焦后 Ctrl+V';
        copy.append(copyTitle, copyText);
        uploadZone.append(input, lead, copy);
        uploadZone.onfocus = () => {{
          liteActiveChangeConfirmationRecordId = recordId;
          document.querySelectorAll('[data-change-confirmation-upload-zone]').forEach(zone =>
            zone.classList.toggle('active', zone === uploadZone)
          );
        }};
        actions.append(uploadZone);
        if (staged) {{
          const stagedChip = document.createElement('span');
          stagedChip.className = 'site-photo-item';
          appendImagePreview(stagedChip, staged, staged.file_name || '待上传阿里确认截图');
          const stagedLabel = document.createElement('span');
          stagedLabel.textContent = staged.file_name || '待上传阿里确认截图';
          stagedChip.append(stagedLabel);
          actions.append(stagedChip);
          const upload = document.createElement('button');
          upload.type = 'button';
          upload.className = 'btn primary compact-upload';
          upload.textContent = '上传';
          upload.setAttribute('data-change-confirmation-upload', recordId);
          const remove = document.createElement('button');
          remove.type = 'button';
          remove.className = 'btn ghost compact-upload';
          remove.textContent = '移除';
          remove.setAttribute('data-change-confirmation-draft-remove', recordId);
          actions.append(upload, remove);
        }}
        const confirm = document.createElement('button');
        confirm.className = item.state === 'confirmed' ? 'btn ghost' : 'btn primary';
        confirm.type = 'button';
        confirm.textContent = item.state === 'confirmed' ? '已确认' : '点击确认';
        confirm.disabled = item.state !== 'awaiting_confirmation';
        confirm.setAttribute('data-change-confirmation-confirm', String(item.target_record_id || ''));
        actions.append(confirm);
        row.append(body, actions);
        return row;
      }});
      list.replaceChildren(...rows);
      const focusId = new URLSearchParams(location.search).get('change_confirmation');
      if (focusId) list.querySelector(`[data-change-confirmation-record-id="${{CSS.escape(focusId)}}"]`)?.scrollIntoView({{ block: 'nearest' }});
    }}
    async function loadChangeConfirmations() {{
      const list = document.getElementById('lite-change-confirmation-list');
      if (list) {{
        const loading = document.createElement('div');
        loading.className = 'empty compact lite-loading-state';
        loading.textContent = '正在加载...';
        list.replaceChildren(loading);
      }}
      try {{
        const response = await fetch('/api/change-confirmations', {{ credentials: 'same-origin' }});
        const data = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, data)) return;
        if (!response.ok || data.ok === false) throw new Error(data.error || '阿里截图确认列表加载失败');
        const payload = data.data || data;
        const counts = payload.counts || {{}};
        liteChangeConfirmationItems = Array.isArray(payload.items) ? payload.items : [];
        for (const item of liteChangeConfirmationItems) {{
          const recordId = String(item?.target_record_id || '');
          const staged = liteChangeConfirmationDrafts.get(recordId);
          if (
            staged?.local_image_id
            && (item.local_screenshot_items || []).some(entry =>
              entry?.target_written
              && String(entry.local_image_id || '') === String(staged.local_image_id)
            )
          ) liteChangeConfirmationDrafts.delete(recordId);
        }}
        const missing = document.getElementById('lite-change-missing-count');
        const awaiting = document.getElementById('lite-change-awaiting-count');
        const all = document.getElementById('lite-change-all-count');
        if (missing) missing.textContent = String(counts.missing_screenshot || 0);
        if (awaiting) awaiting.textContent = String(counts.awaiting_confirmation || 0);
        if (all) all.textContent = String(liteChangeConfirmationItems.length);
        renderChangeConfirmations();
        if (payload.warning) setLiteStatus(`阿里截图确认列表使用本地状态：${{payload.warning}}`);
      }} catch (error) {{
        if (list) {{
          const failure = document.createElement('div');
          failure.className = 'change-confirmation-error';
          failure.textContent = error && error.message ? error.message : '阿里截图确认列表加载失败';
          list.replaceChildren(failure);
        }}
      }}
    }}
    async function openChangeConfirmations() {{
      const modal = changeConfirmationModal();
      if (!modal) return;
      liteActiveChangeConfirmationRecordId = '';
      modal.hidden = false;
      liteChangeConfirmationFilter = new URLSearchParams(location.search).get('change_confirmation') ? 'all' : 'pending';
      document.querySelectorAll('[data-change-confirmation-filter]').forEach(button => button.classList.remove('active'));
      await loadChangeConfirmations();
    }}
    async function stageChangeConfirmationFile(recordId, file) {{
      recordId = String(recordId || '').trim();
      if (!recordId || !file) return;
      const previous = liteChangeConfirmationDrafts.get(recordId);
      const uploaded = await uploadSitePhotoFile(file, document.body, 'ali', {{
        identity: `change:${{recordId}}`,
        targetRecordId: recordId,
        scope: getCurrentScope(),
      }});
      if (!uploaded?.local_image_id) throw new Error('本地截图保存失败');
      if (uploaded.target_written) {{
        liteChangeConfirmationDrafts.delete(recordId);
        await loadChangeConfirmations();
        setLiteStatus('该截图已经上传，无需重复提交');
        return;
      }}
      liteChangeConfirmationDrafts.set(recordId, uploaded);
      liteActiveChangeConfirmationRecordId = recordId;
      if (
        previous?.local_image_id
        && previous.local_image_id !== uploaded.local_image_id
        && !previous.target_written
      ) {{
        fetch(`/api/notice-images/${{encodeURIComponent(previous.local_image_id)}}`, {{
          method: 'DELETE', credentials: 'same-origin'
        }}).catch(() => null);
      }}
      renderChangeConfirmations();
      setLiteStatus('截图已在本机暂存，请确认后点击上传');
    }}
    async function uploadChangeConfirmationFromDashboard(input) {{
      const recordId = String(input?.getAttribute('data-change-confirmation-file') || '').trim();
      const file = input?.files && input.files[0];
      if (!recordId || !file) return;
      input.disabled = true;
      try {{
        await stageChangeConfirmationFile(recordId, file);
      }} catch (error) {{
        showLiteError(error && error.message ? error.message : '阿里确认截图暂存失败');
      }} finally {{
        input.disabled = false;
        input.value = '';
      }}
    }}
    function applyChangeConfirmationLocalImages(item) {{
      const recordId = String(item?.target_record_id || '').trim();
      if (!recordId) return;
      const images = (Array.isArray(item?.local_screenshot_items) ? item.local_screenshot_items : [])
        .filter(entry => entry?.target_written && String(entry?.preview_url || '').startsWith('/api/notice-images/'));
      persistAliImageOnRows(recordId, images, item?.screenshot_fresh_for_today === true);
      const form = document.getElementById('lite-notice-form');
      const panel = form?.querySelector('[data-ali-confirmation-panel]');
      if (!panel || String(panel.dataset.targetRecordId || '') !== recordId) return;
      panel.dataset.existingImages = JSON.stringify(images);
      panel.dataset.existingCount = String(Math.max(Number(item?.screenshot_count || 0), images.length));
      panel.dataset.confirmed = item?.h_confirmed ? '1' : '0';
      panel.dataset.freshForToday = item?.screenshot_fresh_for_today ? '1' : '0';
      updateAliConfirmationUi(form);
    }}
    async function uploadChangeConfirmationStaged(button) {{
      const recordId = String(button?.getAttribute('data-change-confirmation-upload') || '').trim();
      const staged = liteChangeConfirmationDrafts.get(recordId);
      if (!recordId || !staged?.local_image_id) return;
      setButtonBusy(button, true);
      try {{
        const response = await fetch(`/api/change-confirmations/${{encodeURIComponent(recordId)}}/screenshot`, {{
          method: 'POST', credentials: 'same-origin', headers: {{ 'Content-Type': 'application/json' }},
          body: JSON.stringify({{
            upload_id: String(staged.upload_id || ''),
            local_image_id: String(staged.local_image_id || ''),
          }}),
        }});
        const data = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, data)) return;
        if (!response.ok || data.ok === false) throw new Error(data.error || '阿里确认截图写入失败');
        const result = data.data || data;
        liteChangeConfirmationDrafts.delete(recordId);
        applyChangeConfirmationLocalImages(result);
        showLiteSuccess(result.last_error
          ? `阿里确认截图已上传，H楼通知等待重试：${{result.last_error}}`
          : '阿里确认截图已上传，已通知H楼确认');
        await loadChangeConfirmations();
      }} catch (error) {{
        showLiteError(error && error.message ? error.message : '阿里确认截图写入失败');
      }} finally {{
        setButtonBusy(button, false);
      }}
    }}
    async function removeChangeConfirmationDraft(button) {{
      const recordId = String(button?.getAttribute('data-change-confirmation-draft-remove') || '').trim();
      const staged = liteChangeConfirmationDrafts.get(recordId);
      if (!recordId || !staged) return;
      setButtonBusy(button, true);
      try {{
        if (staged.local_image_id) {{
          const response = await fetch(`/api/notice-images/${{encodeURIComponent(staged.local_image_id)}}`, {{
            method: 'DELETE', credentials: 'same-origin'
          }});
          const data = await response.json().catch(() => ({{}}));
          if (!response.ok || data.ok === false) throw new Error(data.error || '本地截图删除失败');
        }}
        liteChangeConfirmationDrafts.delete(recordId);
        renderChangeConfirmations();
        setLiteStatus('已移除待上传截图');
      }} catch (error) {{
        showLiteError(error && error.message ? error.message : '本地截图删除失败');
      }} finally {{
        setButtonBusy(button, false);
      }}
    }}
    async function confirmChangeConfirmation(button) {{
      const recordId = String(button?.getAttribute('data-change-confirmation-confirm') || '').trim();
      if (!recordId) return;
      setButtonBusy(button, true);
      try {{
        const response = await fetch(`/api/change-confirmations/${{encodeURIComponent(recordId)}}/confirm`, {{
          method: 'POST', credentials: 'same-origin', headers: {{ 'Content-Type': 'application/json' }}, body: JSON.stringify({{ expected_fingerprint: liteChangeConfirmationItems.find(item => item.target_record_id === recordId)?.screenshot_fingerprint }}),
        }});
        const data = await response.json().catch(() => ({{}}));
        if (handleLiteAuthRequired(response, data)) return;
        if (!response.ok || data.ok === false) throw new Error(data.error || 'H楼确认失败');
        setLiteStatus('通告截图已确认');
        await loadChangeConfirmations();
      }} catch (error) {{
        showLiteError(error && error.message ? error.message : 'H楼确认失败');
      }} finally {{
        setButtonBusy(button, false);
      }}
    }}
    document.addEventListener('click', async (event) => {{
      const target = event.target instanceof Element ? event.target : null;
      if (!target) return;
      const eventLink=target.closest('a[href]');
      if(eventLink){{
        const url=new URL(eventLink.href,location.origin);
        if(url.origin===location.origin&&url.pathname==='/workbench-lite'&&url.searchParams.get('work_type')==='event'){{
          event.preventDefault();
          if(window.parent!==window)window.parent.postMessage({{type:'clipflow:workbench-navigate',url:url.pathname+url.search}},location.origin);
          else location.href=url.pathname+url.search;
          return;
        }}
      }}
      const dialogDismiss = target.closest('[data-dialog-dismiss]');
      if (dialogDismiss) {{
        event.preventDefault();
        const dismissSelector = dialogDismiss.getAttribute('data-dialog-dismiss');
        if (dismissSelector) document.querySelector(dismissSelector)?.click();
        return;
      }}
      const backLink = target.closest('#lite-back-link');
      if (backLink) {{
        event.preventDefault();
        if (!(await prepareLiteNavigation())) return;
        litePageNavigate(backLink.href);
        return;
      }}
      const nativePickerInput = target.matches('input[type="date"],input[type="time"],input[type="month"],input[type="datetime-local"]') ? target : null;
      if (nativePickerInput && !nativePickerInput.disabled && !nativePickerInput.readOnly) {{
        try {{ nativePickerInput.showPicker?.(); }} catch {{ /* Keep native focus/typing fallback. */ }}
      }}
      if (target.closest('[data-ali-confirmation-panel]')) liteActiveImagePanel = 'ali';
      else if (target.closest('[data-site-photo-panel]')) liteActiveImagePanel = 'site';
      const pollingSopOpen = target.closest('#lite-polling-sop-open');
      if (pollingSopOpen) {{ event.preventDefault(); await openPollingSopModal('manage'); return; }}
      const pollingSelectOpen = target.closest('#lite-polling-select-open');
      if (pollingSelectOpen) {{ event.preventDefault(); await openPollingSopModal('select'); return; }}
      const pollingSopClose = target.closest('#lite-polling-sop-close');
      if (pollingSopClose) {{ event.preventDefault(); closePollingSopModal(); return; }}
      const pollingSopRefresh = target.closest('#lite-polling-sop-refresh');
      if (pollingSopRefresh) {{ event.preventDefault(); await refreshPollingSopsFromCloud(); return; }}
      const pollingSopNew = target.closest('#lite-polling-sop-new');
      if (pollingSopNew) {{ event.preventDefault(); setPollingSopFeedback(''); litePollingPendingSopFiles=[]; litePollingEditingSop=pollingNewDraft(); renderPollingSopList(); renderPollingSopEditor(); return; }}
      const pollingSopTypeCancel = target.closest('#lite-polling-sop-type-cancel');
      if (pollingSopTypeCancel) {{ event.preventDefault(); closePollingSopTypeConfirm(); return; }}
      const pollingSopTypeApply = target.closest('#lite-polling-sop-type-apply');
      if (pollingSopTypeApply) {{ event.preventDefault(); await confirmPollingSopTypeChange(pollingSopTypeApply); return; }}
      const pollingSopTypeBackdrop = target.closest('#lite-polling-sop-type-confirm');
      if (pollingSopTypeBackdrop && target === pollingSopTypeBackdrop) {{ event.preventDefault(); closePollingSopTypeConfirm(); return; }}
      const pollingSopDeleteCancel = target.closest('#lite-polling-sop-delete-cancel');
      if (pollingSopDeleteCancel) {{ event.preventDefault(); closePollingSopDeleteConfirm(); return; }}
      const pollingSopDeleteApply = target.closest('#lite-polling-sop-delete-apply');
      if (pollingSopDeleteApply) {{ event.preventDefault(); await confirmPollingSopDelete(pollingSopDeleteApply); return; }}
      const pollingSopDeleteBackdrop = target.closest('#lite-polling-sop-delete-confirm');
      if (pollingSopDeleteBackdrop && target === pollingSopDeleteBackdrop) {{ event.preventDefault(); closePollingSopDeleteConfirm(); return; }}
      const pollingBackdrop = target.closest('#lite-polling-sop-modal');
      if (pollingBackdrop && target === pollingBackdrop) {{ event.preventDefault(); closePollingSopModal(); return; }}
      const changeScreenshotPreviewClose=target.closest('#lite-change-screenshot-preview-close');
      if(changeScreenshotPreviewClose){{event.preventDefault();closeChangeScreenshotPreview();return}}
      const changeScreenshotPreviewBackdrop=target.closest('#lite-change-screenshot-preview');
      if(changeScreenshotPreviewBackdrop&&target===changeScreenshotPreviewBackdrop){{event.preventDefault();closeChangeScreenshotPreview();return}}
      const pollingCopyLink = target.closest('[data-polling-copy-link]');
      const previewToggle = target.closest('[data-preview-toggle]');
      if (previewToggle) {{
        event.preventDefault();
        const expanded=previewToggle.closest('.notice-preview').classList.toggle('expanded');
        previewToggle.setAttribute('aria-expanded',String(expanded));
        previewToggle.textContent=expanded?'收起全文':'展开全文';
        return;
      }}
      if (pollingCopyLink) {{
        event.preventDefault();
        try {{ await copyPollingWorkOrderLink(pollingCopyLink); }}
        catch(error) {{ showLiteError(error.message || '工单链接复制失败'); }}
        return;
      }}
      const pollingRetryUpload = target.closest('[data-polling-retry-upload]');
      if (pollingRetryUpload) {{
        event.preventDefault(); setButtonBusy(pollingRetryUpload,true);
        try {{ const data=await pollingApi(`/api/polling-work-orders/${{encodeURIComponent(pollingRetryUpload.getAttribute('data-polling-retry-upload')||'')}}/retry-upload`,{{method:'POST'}}); setLiteStatus(data.ok?'工单附件已上传':(data.error||'工单附件仍在等待上传')); }}
        catch(error) {{ showLiteError(error.message); }} finally {{ setButtonBusy(pollingRetryUpload,false); }}
        return;
      }}
      const pollingResendLinks = target.closest('[data-polling-resend-links]');
      if (pollingResendLinks) {{
        event.preventDefault(); setButtonBusy(pollingResendLinks,true);
        try {{ await pollingApi(`/api/polling-work-orders/${{encodeURIComponent(pollingResendLinks.getAttribute('data-polling-resend-links')||'')}}/resend-links`,{{method:'POST'}}); setLiteStatus('工单链接已重新发送'); }}
        catch(error) {{ showLiteError(error.message); }} finally {{ setButtonBusy(pollingResendLinks,false); }}
        return;
      }}
      const changeConfirmationOpen = target.closest('#lite-change-confirmation-open');
      if (changeConfirmationOpen) {{ event.preventDefault(); await openChangeConfirmations(); return; }}
      const changeConfirmationClose = target.closest('#lite-change-confirmation-close');
      if (changeConfirmationClose) {{ event.preventDefault(); closeChangeConfirmations(); return; }}
      const changeConfirmationBackdrop = target.closest('#lite-change-confirmations');
      if (changeConfirmationBackdrop && target === changeConfirmationBackdrop) {{ event.preventDefault(); closeChangeConfirmations(); return; }}
      const changeConfirmationRefresh = target.closest('#lite-change-confirmation-refresh');
      if (changeConfirmationRefresh) {{ event.preventDefault(); await loadChangeConfirmations(); return; }}
      const changeConfirmationFilter = target.closest('[data-change-confirmation-filter]');
      if (changeConfirmationFilter) {{
        event.preventDefault();
        liteChangeConfirmationFilter = String(changeConfirmationFilter.getAttribute('data-change-confirmation-filter') || 'pending');
        document.querySelectorAll('[data-change-confirmation-filter]').forEach(button => button.classList.toggle('active', button === changeConfirmationFilter));
        renderChangeConfirmations();
        return;
      }}
      const changeConfirmationUploadZone = target.closest('[data-change-confirmation-upload-zone]');
      if (changeConfirmationUploadZone) {{
        liteActiveChangeConfirmationRecordId = String(changeConfirmationUploadZone.getAttribute('data-change-confirmation-upload-zone') || '');
        document.querySelectorAll('[data-change-confirmation-upload-zone]').forEach(zone =>
          zone.classList.toggle('active', zone === changeConfirmationUploadZone)
        );
      }}
      const changeConfirmationUpload = target.closest('[data-change-confirmation-upload]');
      if (changeConfirmationUpload) {{ event.preventDefault(); await uploadChangeConfirmationStaged(changeConfirmationUpload); return; }}
      const changeConfirmationDraftRemove = target.closest('[data-change-confirmation-draft-remove]');
      if (changeConfirmationDraftRemove) {{ event.preventDefault(); await removeChangeConfirmationDraft(changeConfirmationDraftRemove); return; }}
      const changeConfirmationConfirm = target.closest('[data-change-confirmation-confirm]');
      if (changeConfirmationConfirm) {{ event.preventDefault(); await confirmChangeConfirmation(changeConfirmationConfirm); return; }}
      const noticeDrawerClose = target.closest('#lite-notice-drawer-close');
      if (noticeDrawerClose) {{
        event.preventDefault();
        await requestCloseNoticeDrawer();
        return;
      }}
      const noticeDrawerBackdrop = target.closest('#lite-notice-detail-overlay');
      if (noticeDrawerBackdrop && target === noticeDrawerBackdrop) {{
        event.preventDefault();
        await requestCloseNoticeDrawer();
        return;
      }}
      const pasteDrawerToggle = target.closest('#lite-paste-toggle');
      if (pasteDrawerToggle) {{
        event.preventDefault();
        const pasteDrawer = pasteDrawerToggle.closest('.paste-drawer');
        const content = document.getElementById('lite-paste-content');
        const shouldOpen = !pasteDrawer?.classList.contains('open');
        pasteDrawer?.classList.toggle('open', shouldOpen);
        pasteDrawerToggle.setAttribute('aria-expanded', shouldOpen ? 'true' : 'false');
        if (content) content.hidden = !shouldOpen;
        return;
      }}
      const photoRemove = target.closest('[data-site-photo-remove]');
      if (photoRemove) {{
        event.preventDefault();
        invalidateLocalNoticeImageLoad();
        const form = photoRemove.closest('#lite-notice-form') || document.getElementById('lite-notice-form');
        ensureSitePhotoState(form);
        const index = Number(photoRemove.getAttribute('data-site-photo-remove'));
        if (Number.isInteger(index) && index >= 0) {{
          const removed = liteSitePhotos[index];
          if (String(removed?.preview_url || '').startsWith('blob:')) URL.revokeObjectURL(removed.preview_url);
          deletePendingNoticeImage(removed);
          liteSitePhotos.splice(index, 1);
          setLiteFormDirty(true);
          updateSitePhotoUi(form);
        }}
        return;
      }}
      const aliUploadNow = target.closest('#lite-ali-confirmation-upload-now');
      if (aliUploadNow) {{
        event.preventDefault();
        await uploadAliConfirmationNow(aliUploadNow);
        return;
      }}
      const aliRemove = target.closest('[data-ali-confirmation-remove]');
      if (aliRemove) {{
        event.preventDefault();
        await removeAliConfirmationImage(aliRemove);
        return;
      }}
      const targetSearch = target.closest('#lite-target-search');
      if (targetSearch) {{
        event.preventDefault();
        await openTargetCandidates(document.getElementById('lite-notice-form'), targetSearch);
        return;
      }}
      const targetCandidateRow = target.closest('[data-target-candidate-index]');
      if (targetCandidateRow) {{
        event.preventDefault();
        selectTargetCandidate(Number(targetCandidateRow.getAttribute('data-target-candidate-index')));
        return;
      }}
      const targetCancel = target.closest('#lite-target-candidates-cancel');
      if (targetCancel) {{
        event.preventDefault();
        closeTargetCandidates();
        return;
      }}
      const targetConfirm = target.closest('#lite-target-candidates-confirm');
      if (targetConfirm) {{
        event.preventDefault();
        await confirmTargetCandidateBinding();
        return;
      }}
      const repairEventOpen = target.closest('#lite-repair-event-open');
      if (repairEventOpen) {{
        event.preventDefault();
        await openRepairEventCandidates(repairEventOpen);
        return;
      }}
      const repairEventRow = target.closest('[data-repair-event-index]');
      if (repairEventRow) {{
        event.preventDefault();
        selectRepairEventCandidate(Number(repairEventRow.getAttribute('data-repair-event-index')));
        return;
      }}
      const repairEventCancel = target.closest('#lite-repair-event-cancel');
      if (repairEventCancel) {{
        event.preventDefault();
        closeRepairEventCandidates();
        return;
      }}
      const repairEventConfirm = target.closest('#lite-repair-event-confirm');
      if (repairEventConfirm) {{
        event.preventDefault();
        await confirmRepairEventCandidate();
        return;
      }}
      const directManualSource = target.closest('[data-manual-quick-source],[data-bind-current-manual]');
      if (directManualSource) {{
        event.preventDefault();
        const form = document.getElementById('lite-notice-form');
        const candidate = parseJsonAttr(directManualSource, 'data-candidate');
        const sourceRow = directManualSource.closest('.notice-row-wrap')?.querySelector('.notice-row');
        if (!form?.querySelector('[data-manual-source-binding]')) {{
          showLiteError('当前不是纯手填绑定状态。');
          return;
        }}
        if (sourceRow && sourceRow.dataset.workType !== (previewValue(form, 'work_type') || form.dataset.workType || '')) {{
          showLiteError('该计划通告类型与当前纯手填通告不一致。');
          return;
        }}
        await bindManualSourceCandidate(candidate, directManualSource);
        return;
      }}
      const manualBindingButton = target.closest('[data-manual-binding-mode]');
      if (manualBindingButton) {{
        event.preventDefault();
        const form = manualBindingButton.closest('#lite-notice-form') || document.getElementById('lite-notice-form');
        const mode = manualBindingButton.getAttribute('data-manual-binding-mode') || '';
        if (mode === 'bind') await openManualSourceCandidates();
        else if (mode === 'unbound') {{
          setManualBindingChoice(form, 'unbound', null);
          setLiteStatus('已选择不绑定计划通告');
        }}
        return;
      }}
      const manualSourceRow = target.closest('[data-manual-source-index]');
      if (manualSourceRow) {{
        event.preventDefault();
        selectManualSourceCandidate(Number(manualSourceRow.getAttribute('data-manual-source-index')));
        return;
      }}
      const manualSourceCancel = target.closest('#lite-manual-source-cancel');
      if (manualSourceCancel) {{
        event.preventDefault();
        closeManualSourceCandidates();
        return;
      }}
      const manualSourceUnboundConfirm = target.closest('#lite-manual-source-unbound-confirm');
      if (manualSourceUnboundConfirm) {{
        event.preventDefault();
        const form = document.getElementById('lite-notice-form');
        const pendingAction = litePendingManualSubmitAction || 'start';
        closeManualSourceCandidates();
        if (form) {{
          form.dataset.unboundSubmitApproved = '1';
          form.dataset.pendingSubmitAction = pendingAction;
          form.requestSubmit();
        }}
        return;
      }}
      const manualSourceConfirm = target.closest('#lite-manual-source-confirm');
      if (manualSourceConfirm) {{
        event.preventDefault();
        await confirmManualSourceCandidate();
        return;
      }}
      const undoCancel = target.closest('#lite-undo-confirm-cancel');
      if (undoCancel) {{
        event.preventDefault();
        closeUndoConfirm();
        return;
      }}
      const undoApply = target.closest('#lite-undo-confirm-apply');
      if (undoApply) {{
        event.preventDefault();
        await applyPendingUndo();
        return;
      }}
      const manualOpen = target.closest('#manual-open');
      if (manualOpen) {{
        event.preventDefault();
        const willOpen = !document.getElementById('manual-picker')?.classList.contains('open');
        setPickerOpen('manual-picker', 'manual-open', willOpen);
        setPickerOpen('refresh-picker', 'refresh-open', false);
        return;
      }}
      const refreshOpen = target.closest('#refresh-open');
      if (refreshOpen) {{
        event.preventDefault();
        const willOpen = !document.getElementById('refresh-picker')?.classList.contains('open');
        setPickerOpen('refresh-picker', 'refresh-open', willOpen);
        setPickerOpen('manual-picker', 'manual-open', false);
        return;
      }}
      const navLink = target.closest('.notice-row,.ongoing-row,.type-tab,.manual-menu a,.page-btn[href]');
      if (navLink) {{
        event.preventDefault();
        if (navLink.matches('.manual-menu a')) clearManualImageIdentityForLink(navLink);
        if (navLink.getAttribute('data-direct-navigation') === '1') {{
          if (!(await prepareLiteNavigation())) return;
          setLiteFormDirty(false);
          litePageNavigate(navLink.href);
          return;
        }}
        if (navLink.matches('.ongoing-row.optimistic')) {{
          setLiteStatus('该通告正在同步，完成后可继续处理');
          return;
        }}
        if (navLink.matches('.notice-row.is-disabled')) {{
          setLiteStatus(navLink.getAttribute('data-disabled-reason') || '该事项不可操作');
          return;
        }}
        if (!(await prepareLiteNavigation())) return;
        setLiteFormDirty(false);
        closePickers();
        navLink.classList.add('is-loading');
        const isRow = navLink.matches('.notice-row,.ongoing-row');
        const isTypeTab = navLink.matches('.type-tab');
        if (isTypeTab) {{
          document.querySelectorAll('.type-tab').forEach(node => {{
            node.classList.toggle('active', node === navLink);
            node.setAttribute('aria-current', node === navLink ? 'page' : 'false');
          }});
        }}
        const detailNeedsReload = noticeDrawerOverlay()?.dataset.detailNeedsReload === '1';
        const appliedLocally = isRow && !detailNeedsReload && applySourceRowToDetail(navLink);
        if (appliedLocally) {{
          const selectingOngoing = navLink.matches('.ongoing-row');
          document.querySelectorAll('.notice-row').forEach(node => {{
            node.classList.toggle('active', !selectingOngoing && node === navLink);
            node.setAttribute('aria-current', !selectingOngoing && node === navLink ? 'true' : 'false');
          }});
          document.querySelectorAll('.ongoing-row').forEach(node => {{
            node.classList.toggle('active', selectingOngoing && node === navLink);
            node.setAttribute('aria-current', selectingOngoing && node === navLink ? 'true' : 'false');
          }});
          navLink.classList.remove('is-loading');
          setLiteLocation(navLink.href, true);
          if (selectingOngoing) void navigateLite(navLink.href, {{ push:false, silent:true, detailOnly:true, protectDraft:true }}).catch(() => {{ setLiteStatus('当前显示本地填写，最新状态暂未核对，请稍后刷新'); }});
          return;
        }}
        const selectors = isRow ? ['.status', '#detail-panel'] : (isTypeTab ? ['#lite-workbench-subtitle', '.status', '.summary', '.toolbar', '.workbench-guide', '.workspace'] : undefined);
        const rowGroupSelector = navLink.matches('.notice-row') ? '.notice-row' : '.ongoing-row';
        try {{
          await navigateLite(navLink.href, {{
            label: isTypeTab ? '正在切换分类...' : '正在打开通告...',
            loadingText: isTypeTab ? '正在加载通告' : '正在打开通告',
            selectors,
            preserveWorkspaceScroll: isRow,
            workspaceSwitch: !isRow,
            detailOnly: isRow
          }});
          if (isRow) {{
            document.querySelectorAll(rowGroupSelector).forEach(node => {{
              node.classList.toggle('active', node === navLink);
              node.setAttribute('aria-current', node === navLink ? 'true' : 'false');
            }});
            navLink.classList.remove('is-loading');
            openNoticeDrawer(navLink.getAttribute('data-title') || '', navLink);
          }}
        }}
        catch (error) {{
          navLink.classList.remove('is-loading');
          showLiteError(error && error.message ? error.message : '打开失败');
        }}
        if (isTypeTab) navLink.classList.remove('is-loading');
        return;
      }}
      const pageRefreshButton = target.closest('#lite-refresh-page');
      if (pageRefreshButton) {{
        if (!(await prepareLiteNavigation())) return;
        setLiteFormDirty(false);
        setButtonBusy(pageRefreshButton, true);
        setPickerOpen('refresh-picker', 'refresh-open', false);
        try {{ await refreshCurrentLite('正在刷新本页...', ['.status', '.summary', '.workbench-guide', '.workspace']); }}
        catch (error) {{ showLiteError(error && error.message ? error.message : '刷新本页失败'); }}
        finally {{ setButtonBusy(pageRefreshButton, false); }}
        return;
      }}
      const maintenanceButton = target.closest('#lite-refresh-maintenance');
      if (maintenanceButton) {{
        if (!(await prepareLiteNavigation())) return;
        setLiteFormDirty(false);
        setButtonBusy(maintenanceButton, true);
        setPickerOpen('refresh-picker', 'refresh-open', false);
        try {{ await liteFetchThenRefresh('/api/maintenance-refresh?scope=' + encodeURIComponent(getCurrentScope()), '刷新维保', 'maintenance'); }}
        catch (error) {{ showLiteError(error && error.message ? error.message : '刷新维保失败'); }}
        finally {{ setButtonBusy(maintenanceButton, false); }}
        return;
      }}
      const repairButton = target.closest('#lite-refresh-repair');
      if (repairButton) {{
        if (!(await prepareLiteNavigation())) return;
        setLiteFormDirty(false);
        setButtonBusy(repairButton, true);
        setPickerOpen('refresh-picker', 'refresh-open', false);
        try {{ await liteFetchThenRefresh('/api/repair-refresh?scope=' + encodeURIComponent(getCurrentScope()), '刷新检修', 'repair'); }}
        catch (error) {{ showLiteError(error && error.message ? error.message : '刷新检修失败'); }}
        finally {{ setButtonBusy(repairButton, false); }}
        return;
      }}
      const changeButton = target.closest('#lite-refresh-change');
      if (changeButton) {{
        if (!(await prepareLiteNavigation())) return;
        setLiteFormDirty(false);
        setButtonBusy(changeButton, true);
        setPickerOpen('refresh-picker', 'refresh-open', false);
        try {{ await liteFetchThenRefresh('/api/change-refresh?scope=' + encodeURIComponent(getCurrentScope()), '刷新变更', 'change'); }}
        catch (error) {{ showLiteError(error && error.message ? error.message : '刷新变更失败'); }}
        finally {{ setButtonBusy(changeButton, false); }}
        return;
      }}
      const undoButton = target.closest('.undo-row[data-undo-id]');
      if (undoButton) {{
        event.preventDefault();
        openUndoConfirm(undoButton);
        return;
      }}
      const ongoingDeleteButton = target.closest('button[data-ongoing-delete-mode]');
      if (ongoingDeleteButton) {{
        event.preventDefault();
        await deleteOngoingFromForm(ongoingDeleteButton);
        return;
      }}
      const endCancel = target.closest('#lite-end-check-cancel');
      if (endCancel) {{
        event.preventDefault();
        closeEndCheck();
        return;
      }}
      const endConfirm = target.closest('#lite-end-check-confirm');
      if (endConfirm) {{
        event.preventDefault();
        const form = document.getElementById('lite-notice-form');
        if (!form) return;
        form.dataset.endCheckApproved = '1';
        const submitter = pendingEndSubmitter;
        form.dataset.pendingSubmitAction = (submitter && submitter.value) ? submitter.value : 'end';
        closeEndCheck();
        if (submitter && typeof form.requestSubmit === 'function') form.requestSubmit(submitter);
        else form.requestSubmit();
        return;
      }}
      if (!target.closest('#manual-picker')) {{
        setPickerOpen('manual-picker', 'manual-open', false);
      }}
      if (!target.closest('#refresh-picker')) {{
        setPickerOpen('refresh-picker', 'refresh-open', false);
      }}
    }});
    function padLiteNumber(value) {{
      return String(value).padStart(2, '0');
    }}
    function currentLiteDatetimeLocal() {{
      const now = new Date();
      return [
        now.getFullYear(),
        padLiteNumber(now.getMonth() + 1),
        padLiteNumber(now.getDate()),
      ].join('-') + 'T' + [
        padLiteNumber(now.getHours()),
        padLiteNumber(now.getMinutes()),
      ].join(':');
    }}
    function resetActualActionTime(form) {{
      const field = form?.querySelector('[name="actual_action_time"]');
      if (!field) return;
      field.dataset.autoActualTime = '1';
      field.value = currentLiteDatetimeLocal();
    }}
    function ensureActualActionTime(form) {{
      const field = form?.querySelector('[name="actual_action_time"]');
      if (!field) return '';
      if (field.dataset.autoActualTime !== '0' || !field.value) {{
        field.value = currentLiteDatetimeLocal();
        field.dataset.autoActualTime = '1';
      }}
      return field.value;
    }}
    document.addEventListener('toggle', (event) => {{
      const fold = event.target instanceof Element
        ? event.target.closest('#lite-undo-fold')
        : null;
      if (fold && fold.open) loadUndoItems(fold);
    }}, true);
    document.addEventListener('change', async (event) => {{
      if (event.target && event.target.id === 'lite-month-select') {{
        if (!(await prepareLiteNavigation())) {{
          event.target.value = new URLSearchParams(location.search).get('month') || '{_e(selected_month)}';
          return;
        }}
        setLiteFormDirty(false);
        const filterForm = event.target.closest('form');
        const params = new URLSearchParams();
        if (filterForm) {{
          new FormData(filterForm).forEach((value, key) => {{
            if (String(value || '').trim()) params.set(key, String(value));
          }});
        }}
        params.set('month', event.target.value);
        params.delete('record_id');
        params.delete('active_item_id');
        params.delete('manual');
        params.delete('pending_page');
        const url = '/workbench-lite?' + params.toString();
        try {{
          await navigateLite(url, {{
            label: '正在切换月份...',
            selectors: ['.status', '.summary', '.toolbar', '.workbench-guide', '.workspace'],
            workspaceSwitch: true,
          }});
        }} catch (error) {{
          litePageNavigate(url);
        }}
        return;
      }}
      if (event.target && event.target.id === 'lite-scope-select') {{
        if (!(await prepareLiteNavigation())) {{
          event.target.value = currentUrlScope();
          checkStartGate(document.getElementById('lite-notice-form'));
          return;
        }}
        setLiteFormDirty(false);
        const params = new URLSearchParams(location.search);
        params.set('scope', event.target.value);
        params.set('work_type', params.get('work_type') || '{_e(view_work)}');
        params.delete('record_id');
        params.delete('active_item_id');
        params.delete('manual');
        const url = '/workbench-lite?' + params.toString();
        try {{ await navigateLite(url, {{ label: '正在切换楼栋...', selectors: ['.status', '.summary', '.toolbar', '.workbench-guide', '.workspace'], workspaceSwitch: true }}); }}
        catch (error) {{ litePageNavigate(url); }}
        return;
      }}
      if (event.target && event.target.id === 'lite-polling-work-order-exempt') {{
        const form = event.target.closest('#lite-notice-form') || document.getElementById('lite-notice-form');
        if (event.target.checked) litePollingSelection = null;
        updatePollingSelectionSummary(form);
        setLiteFormDirty(true);
        updateNoticePreview(form);
        updateActionAvailability(form);
        return;
      }}
      if (event.target && event.target.id === 'lite-site-photo-input') {{
        event.preventDefault();
        const form = event.target.closest('#lite-notice-form') || document.getElementById('lite-notice-form');
        await handleSitePhotoFiles(event.target.files, form);
        return;
      }}
      if (event.target && event.target.id === 'lite-ali-confirmation-input') {{
        event.preventDefault();
        const form = event.target.closest('#lite-notice-form') || document.getElementById('lite-notice-form');
        await handleAliConfirmationFile(event.target.files && event.target.files[0], form);
        return;
      }}
      if (event.target && event.target.matches('[data-change-confirmation-file]')) {{
        await uploadChangeConfirmationFromDashboard(event.target);
        return;
      }}
      if (event.target && event.target.name === 'source_record_id' && event.target.closest('#lite-notice-form')) {{
        const form = event.target.closest('#lite-notice-form');
        const sourceId = event.target.value || '';
        setFormValue(form, 'record_id', sourceId);
        setFormValue(form, 'target_record_id', '');
        setSourceLinkDisplay(form, sourceId, sourceId ? '已选择' : '未关联');
        form.dataset.targetEnded = '';
        const status = document.getElementById('lite-target-link-status');
        if (status) status.textContent = '需确认';
      }}
      if (event.target && event.target.name === 'actual_action_time' && event.target.closest('#lite-notice-form')) {{
        event.target.dataset.autoActualTime = event.target.value ? '0' : '1';
      }}
      if (event.target && event.target.closest('#lite-notice-form')) {{
        setLiteFormDirty(true);
        updateNoticePreview(event.target.closest('#lite-notice-form'));
      }}
    }});
    document.addEventListener('focusin', (event) => {{
      const target = event.target instanceof Element ? event.target : null;
      if (target?.closest('[data-ali-confirmation-panel]')) liteActiveImagePanel = 'ali';
      else if (target?.closest('[data-site-photo-panel]')) liteActiveImagePanel = 'site';
    }});
    document.addEventListener('dragover', (event) => {{
      const target = event.target instanceof Element ? event.target : null;
      const drop = sitePhotoDropFromTarget(target);
      if (!drop) return;
      event.preventDefault();
      drop.classList.add('dragover');
    }});
    document.addEventListener('dragleave', (event) => {{
      const target = event.target instanceof Element ? event.target : null;
      const drop = sitePhotoDropFromTarget(target);
      if (drop) drop.classList.remove('dragover');
    }});
    document.addEventListener('drop', async (event) => {{
      const target = event.target instanceof Element ? event.target : null;
      const drop = sitePhotoDropFromTarget(target);
      if (!drop) return;
      event.preventDefault();
      drop.classList.remove('dragover');
      const form = drop.closest('#lite-notice-form') || sitePhotoPanelFromTarget(target)?.closest('#lite-notice-form') || document.getElementById('lite-notice-form');
      await handleSitePhotoFiles(event.dataTransfer?.files, form);
    }});
    document.addEventListener('paste', (event) => {{
      handleSitePhotoPaste(event).catch(error => {{
        const message = error && error.message ? error.message : '粘贴现场照片失败';
        const status = document.getElementById('lite-site-photo-status');
        if (status) status.textContent = message;
        setLiteStatus(message);
      }});
    }});
    document.addEventListener('keydown', (event) => {{
      if (event.key === 'Escape') {{
        if(document.getElementById('lite-convergence-confirm')?.open)return;
        const changeScreenshotPreview=document.getElementById('lite-change-screenshot-preview');
        if(changeScreenshotPreview&&!changeScreenshotPreview.hidden){{closeChangeScreenshotPreview();return}}
        const pollingTypeModal=document.getElementById('lite-polling-sop-type-confirm');
        if(pollingTypeModal&&!pollingTypeModal.hidden){{closePollingSopTypeConfirm();return}}
        const pollingDeleteModal=document.getElementById('lite-polling-sop-delete-confirm');
        if(pollingDeleteModal&&!pollingDeleteModal.hidden){{closePollingSopDeleteConfirm();return}}
        const hadOpenDialog = Array.from(document.querySelectorAll('.end-check-backdrop')).some(node => !node.hidden);
        closePickers();
        closeEndCheck();
        closeTargetCandidates();
        closeManualSourceCandidates();
        closeRepairEventCandidates();
        closeUndoConfirm();
        closeChangeConfirmations();
        closePollingSopModal();
        if (!hadOpenDialog) requestCloseNoticeDrawer().catch(() => null);
      }}
    }});
    window.addEventListener('popstate', async () => {{
      if (!(await prepareLiteNavigation())) return;
      navigateLite(location.href, {{
        push: false,
        label: '正在恢复页面...',
        workspaceSwitch: true,
      }}).catch(() => {{
        setLiteStatus('页面状态恢复失败，请点击刷新本页');
      }});
    }});
    function formPayload(form, submitter, actionOverride) {{
      const actualActionTime = ensureActualActionTime(form);
      const formValues = captureNoticeFormValues(form);
      const buildingCodes = syncBuildingSelection(form);
      const fd = new FormData(form);
      const action = actionOverride || (submitter && submitter.value ? submitter.value : (form.dataset.action || 'start'));
      const patch = Object.assign(Object.fromEntries(fd.entries()), formValues);
      patch.dingtalk_robot_ids=JSON.parse(String(fd.get('dingtalk_robot_ids_json')||'[]'));
      patch.building_codes = buildingCodes;
      patch.building = buildingCodes.map(buildingLabelFromCode).join('、');
      const photos = sitePhotoPayload(form);
      const aliConfirmationImages = aliConfirmationPayload(form);
      const sourceRecordId = String(patch.source_record_id || '').trim();
      const repairManagementRecordId = String(
        patch.repair_management_record_id
        || (
          patch.work_type === 'repair' && sourceRecordId.startsWith('rec')
            ? sourceRecordId
            : ''
        )
      ).trim();
      const rawRecordId = String(patch.record_id || '').trim();
      const explicitTargetRecordId = String(patch.target_record_id || '').trim();
      let targetRecordId = explicitTargetRecordId;
      if (
        action !== 'start' &&
        !targetRecordId &&
        !isMissingTargetRecordId(rawRecordId) &&
        rawRecordId !== sourceRecordId
      ) {{
        targetRecordId = rawRecordId;
      }}
      const submitRecordId = action === 'start'
        ? (sourceRecordId || patch.manual_id || rawRecordId || '')
        : (targetRecordId || rawRecordId || '');
      const operationIdentity = action === 'start'
        ? (sourceRecordId || patch.manual_id || rawRecordId || patch.active_item_id || '')
        : (targetRecordId || patch.active_item_id || rawRecordId || '');
      patch.action = action;
      patch.manual = ['1', 'true', 'yes', 'on'].includes(String(patch.manual || '').trim().toLowerCase());
      patch.actual_action_time = actualActionTime || patch.actual_action_time || '';
      patch.response_time = patch.actual_action_time || patch.response_time || '';
      patch.source_record_id = sourceRecordId;
      patch.repair_management_record_id = repairManagementRecordId;
      patch.target_record_id = targetRecordId;
      patch.record_id = submitRecordId;
      patch.operation_id = `${{patch.scope}}:${{patch.work_type}}:${{operationIdentity}}:${{action}}:${{Date.now()}}`;
      if (patch.work_type === 'repair') {{
        patch.fault_time = patch.end_time || patch.fault_time || '';
        patch.expected_time = patch.start_time || patch.expected_time || '';
      }}
      delete patch.site_photos_json;
      if (photos.length) {{
        patch.site_photos = photos;
        patch.extra_images = photos;
      }}
      if (
        ['change','repair','polling','adjust'].includes(patch.work_type)
        && aliConfirmationImages.length
      ) {{
        patch.ali_confirmation_images = aliConfirmationImages;
      }}
      if (['maintenance', 'polling', 'adjust'].includes(patch.work_type) && action === 'start') {{
        patch.polling_work_order_exempt = pollingWorkOrderExempt(form);
        if (!patch.polling_work_order_exempt && litePollingSelection && litePollingSelection.work_type === patch.work_type && litePollingSelection.identity === sitePhotoSignature(form)) {{
          patch.polling_sop_id = litePollingSelection.sop_id;
          patch.polling_sop_version = litePollingSelection.sop_version;
          patch.polling_run_count = litePollingSelection.run_count;
          patch.polling_runs = litePollingSelection.runs;
          patch.polling_operator_record_id = litePollingSelection.operator_record_id;
          patch.polling_operator_record_ids = litePollingSelection.operator_record_ids || [litePollingSelection.operator_record_id];
          patch.polling_reviewer_record_id = litePollingSelection.reviewer_record_id;
        }}
      }}
      const commandPatch = compactCommandPatch(patch);
      const draftContext = liteDraftContext(form);
      return {{
        command_format: 'notice_command',
        dingtalk_robot_ids: patch.dingtalk_robot_ids,
        action,
        scope: patch.scope,
        work_type: patch.work_type,
        notice_type: patch.notice_type,
        active_item_id: patch.active_item_id || '',
        source_record_id: sourceRecordId,
        target_record_id: targetRecordId,
        repair_management_record_id: repairManagementRecordId,
        record_id: submitRecordId,
        actual_action_time: patch.actual_action_time || '',
        operation_id: patch.operation_id,
        draft_version: draftContext ? Number(liteDraftServerVersion || 0) : 0,
        patch: commandPatch
      }};
    }}
    function rowIdentityCandidates(draft) {{
      return [
        draft.active_item_id,
        draft.target_record_id,
        draft.record_id,
        draft.source_record_id,
        draft.manual_id,
        draft.operation_id,
      ].map(value => String(value || '').trim()).filter(Boolean);
    }}
    function currentNoticeMatchesDraft(form, draft) {{
      if (!form || !draft) return false;
      if (draft.work_type && previewValue(form, 'work_type') && draft.work_type !== previewValue(form, 'work_type')) return false;
      for (const name of ['target_record_id', 'active_item_id']) {{
        const current = String(previewValue(form, name) || '').trim();
        const submitted = String(draft[name] || '').trim();
        if (current && submitted) return current === submitted;
      }}
      const draftIds = new Set(rowIdentityCandidates(draft));
      if (!draftIds.size) return false;
      const formIds = [
        'active_item_id',
        'target_record_id',
        'record_id',
        'source_record_id',
        'manual_id',
      ].map(name => String(previewValue(form, name) || '').trim()).filter(Boolean);
      return formIds.some(value => draftIds.has(value));
    }}
    function clearCompletedCurrentNotice(draft) {{
      const form = document.getElementById('lite-notice-form');
      const operationId = String(draft?.operation_id || '').trim();
      const submittedFromCurrentForm = Boolean(
        operationId && form?.dataset.submitOperationId === operationId
      );
      if (!submittedFromCurrentForm) {{
        if (!currentNoticeMatchesDraft(form, draft)) return false;
      }}
      setLiteFormDirty(false);
      liteSitePhotos = [];
      liteSitePhotoSignature = '';
      document.querySelectorAll('.notice-row.active,.ongoing-row.active').forEach(row => {{
        row.classList.remove('active');
        row.setAttribute('aria-current', 'false');
      }});
      const empty = document.createElement('div');
      empty.id = 'lite-current-notice-empty';
      empty.className = 'current-notice-empty';
      empty.setAttribute('aria-label', '当前通告已结束');
      form.replaceWith(empty);
      const url = new URL(location.href);
      for (const key of ['active_item_id', 'record_id', 'manual', 'repair_management_record_id']) {{
        url.searchParams.delete(key);
      }}
      setLiteLocation(url.href, true);
      closeEndCheck();
      closeNoticeDrawer({{ resetUrl: false }});
      return true;
    }}
    function findOngoingRowByDraft(draft) {{
      const candidates = rowIdentityCandidates(draft);
      const rows = Array.from(document.querySelectorAll('.ongoing-row'));
      const identityMatch = rows.find(row => {{
        const rowValues = [
          row.getAttribute('data-active-item-id'),
          row.getAttribute('data-target-record-id'),
          row.getAttribute('data-record-id'),
          row.getAttribute('data-source-record-id'),
        ].map(value => String(value || '').trim()).filter(Boolean);
        return candidates.some(value => rowValues.includes(value));
      }}) || null;
      if (identityMatch) return identityMatch;
      const title = String(draft?.title || '').trim();
      const workType = String(draft?.work_type || '').trim();
      if (!title) return null;
      const titleMatches = rows.filter(row =>
        String(row.getAttribute('data-title') || '').trim() === title
        && (!workType || String(row.getAttribute('data-work-type') || '').trim() === workType)
      );
      return titleMatches.length === 1 ? titleMatches[0] : null;
    }}
    function ongoingListElements() {{
      const panel = document.querySelector('[data-ongoing-panel]');
      return {{
        panel,
        list: panel ? panel.querySelector('.list') : null,
        count: panel ? panel.querySelector('.panel-count') : null,
      }};
    }}
    function setPanelCountValue(countNode, value) {{
      if (!countNode) return;
      countNode.textContent = String(Math.max(0, Number(value) || 0));
    }}
    function adjustOngoingCount(delta) {{
      const {{ count }} = ongoingListElements();
      const current = Number(count?.textContent || 0);
      setPanelCountValue(count, current + delta);
      const inboxOngoingCount = document.querySelector('[data-inbox-ongoing-count]');
      setPanelCountValue(inboxOngoingCount, Number(inboxOngoingCount?.textContent || 0) + delta);
      document.querySelectorAll('.summary article').forEach(card => {{
        const label = card.querySelector('strong')?.textContent?.trim();
        if (label !== '进行中') return;
        const value = card.querySelector('b');
        setPanelCountValue(value, Number(value?.textContent || 0) + delta);
      }});
    }}
    function setMetaChip(parent, text, tone) {{
      if (!text) return;
      const chip = document.createElement('small');
      chip.className = 'meta-chip' + (tone ? ' ' + tone : '');
      chip.textContent = text;
      parent.appendChild(chip);
    }}
    function setOngoingRowStatus(row, text, tone) {{
      const status = row?.querySelector('.row-status');
      if (!status) return;
      status.className = 'row-status ' + (tone || 'working');
      status.textContent = text || '进行中';
    }}
    function ongoingDisplayTitle(draft) {{
      const rawTitle = String(draft?.title || '').trim();
      const technicalIds = [
        draft?.active_item_id,
        draft?.source_record_id,
        draft?.target_record_id,
        draft?.record_id,
      ].map(value => String(value || '').trim()).filter(Boolean);
      const exposesIdentity = technicalIds.some(value => rawTitle === value || rawTitle.endsWith(value));
      if (rawTitle && !exposesIdentity) return rawTitle;
      const labels = {{
        maintenance: '维保通告',
        change: '变更通告',
        repair: '设备检修',
        power: String(draft?.notice_type || '') === '下电通告' ? '下电通告' : '上电通告',
        polling: '设备轮巡',
        adjust: '设备调整',
      }};
      return '未命名' + (labels[String(draft?.work_type || '')] || '通告');
    }}
    function renderOngoingRow(row, draft, action) {{
      const title = ongoingDisplayTitle(draft);
      const isEnding = action === 'end';
      const status = isEnding ? '结束发送中' : '发送中';
      row.className = 'ongoing-row active optimistic';
      row.href = '#';
      row.title = title;
      row.setAttribute('aria-current', 'true');
      row.setAttribute('data-row-kind', 'ongoing');
      row.setAttribute('data-work-type', draft.work_type || '');
      row.setAttribute('data-active-item-id', draft.active_item_id || draft.operation_id || '');
      const optimisticTargetId = draft.target_record_id || (action === 'start' ? '' : draft.record_id || '');
      row.setAttribute('data-record-id', optimisticTargetId);
      row.setAttribute('data-target-record-id', optimisticTargetId);
      row.setAttribute('data-source-record-id', draft.source_record_id || '');
      row.setAttribute('data-site-photo-count', draft.site_photo_count || '0');
      const siteImages = liteExistingSitePhotos.concat(imageItemsWithLocalPreviews(
        Array.isArray(draft.site_photos) ? draft.site_photos : draft.extra_images,
        liteSitePhotos,
      ));
      const aliImages = imageItemsWithLocalPreviews(
        draft.ali_confirmation_images,
        liteAliConfirmationImage ? [liteAliConfirmationImage] : [],
      );
      row.setAttribute('data-site-photo-images', JSON.stringify(siteImages));
      row.setAttribute('data-ali-confirmation-count', aliImages.length ? '1' : '0');
      row.setAttribute('data-ali-confirmation-images', JSON.stringify(aliImages));
      row.setAttribute('data-ali-confirmation-confirmed', '0');
      row.setAttribute('data-ali-confirmation-fresh', '0');
      row.setAttribute('data-mop-status', draft.mop_status || '');
      row.setAttribute('data-action', 'update');
      row.setAttribute('data-title', title);
      row.setAttribute('data-operation-id', draft.operation_id || '');
      setSafeDraftAttr(row, draft);
      const rowMain = document.createElement('span');
      rowMain.className = 'row-main';
      const strong = document.createElement('strong');
      strong.textContent = title;
      const badge = document.createElement('span');
      badge.className = 'row-status working';
      badge.textContent = status;
      rowMain.append(strong, badge);
      const meta = document.createElement('span');
      meta.className = 'row-meta';
      setMetaChip(meta, draft.building || draft.buildings || getCurrentScope());
      setMetaChip(meta, draft.specialty || '');
      if (draft.maintenance_cycle) setMetaChip(meta, '周期 ' + draft.maintenance_cycle, 'ready');
      const sitePhotoCount = Number(draft.site_photo_count || 0);
      if (['maintenance', 'change', 'repair'].includes(draft.work_type || '')) {{
        setMetaChip(meta, sitePhotoCount > 0 ? `现场图${{sitePhotoCount}}张` : '现场图未传', sitePhotoCount > 0 ? 'success' : 'warn');
      }}
      row.replaceChildren(rowMain, meta);
      return row;
    }}
    function removeSourceRowForDraft(draft) {{
      const sourceId = String(draft.source_record_id || draft.record_id || '').trim();
      if (!sourceId) return;
      const row = Array.from(document.querySelectorAll('.notice-row')).find(node =>
        [node.getAttribute('data-source-record-id'), node.getAttribute('data-record-id')]
          .map(value => String(value || '').trim())
          .includes(sourceId)
      );
      if (!row) return;
      row.classList.add('is-disabled');
      row.setAttribute('aria-disabled', 'true');
      row.setAttribute('data-disabled-reason', '已提交');
    }}
    function lockSourceRowUntilRefresh(draft) {{
      const sourceId = String(draft?.source_record_id || '').trim();
      if (!sourceId) return;
      const row = Array.from(document.querySelectorAll('.notice-row')).find(node =>
        [node.getAttribute('data-source-record-id'), node.getAttribute('data-record-id')]
          .map(value => String(value || '').trim())
          .includes(sourceId)
      );
      if (!row) return;
      row.classList.add('is-disabled');
      row.setAttribute('aria-disabled', 'true');
      row.setAttribute('data-disabled-reason', '正在读取源表状态，请勿重复提交。');
      row.setAttribute('title', '正在读取源表状态，请勿重复提交。');
    }}
    function applyOptimisticSubmission(form, action, payload) {{
      const draft = compactOptimisticDraft(Object.assign({{}}, payload.patch || {{}}));
      draft.action = action;
      draft.operation_id = payload.operation_id || draft.operation_id || '';
      draft.active_item_id = payload.active_item_id || draft.active_item_id || '';
      draft.source_record_id = payload.source_record_id || draft.source_record_id || '';
      draft.target_record_id = payload.target_record_id || draft.target_record_id || '';
      draft.record_id = payload.record_id || draft.record_id || '';
      const row = findOngoingRowByDraft(draft);
      if (row) {{
        row.classList.add('optimistic');
        const siteImages = liteExistingSitePhotos.concat(imageItemsWithLocalPreviews(
          Array.isArray(draft.site_photos) ? draft.site_photos : draft.extra_images,
          liteSitePhotos,
        ));
        if (siteImages.length) {{
          row.setAttribute('data-site-photo-count', draft.site_photo_count || String(siteImages.length));
          row.setAttribute('data-site-photo-images', JSON.stringify(siteImages));
        }}
        setOngoingRowStatus(row, action === 'end' ? '结束发送中' : '发送中', 'working');
      }} else if (action === 'start') {{
        const {{ list }} = ongoingListElements();
        if (list) {{
          const newRow = renderOngoingRow(document.createElement('a'), draft, action);
          const onlyEmpty = list.children.length === 1 && list.firstElementChild?.classList.contains('empty');
          if (onlyEmpty) list.replaceChildren(newRow);
          else list.prepend(newRow);
          adjustOngoingCount(1);
        }}
      }}
      if (action === 'start') {{
        removeSourceRowForDraft(draft);
        setLiteStatus('开始已提交，发送中');
      }} else if (action === 'end') {{
        setLiteStatus('结束已提交，发送中');
      }} else {{
        setLiteStatus('更新已提交，发送中');
      }}
      return true;
    }}
    function removeOptimisticSubmission(payload) {{
      const operationId = String(payload?.operation_id || '').trim();
      if (!operationId) return;
      document.querySelectorAll(`.ongoing-row.optimistic[data-operation-id="${{CSS.escape(operationId)}}"]`).forEach(row => {{
        const list = row.parentElement;
        row.remove();
        adjustOngoingCount(-1);
        if (list && !list.querySelector('.ongoing-row')) {{
          const empty = document.createElement('div');
          empty.className = 'empty';
          empty.textContent = '当前没有未结束通告';
          list.replaceChildren(empty);
        }}
      }});
    }}
    function markSubmissionResult(payload, ok, message) {{
      const draft = compactOptimisticDraft(Object.assign({{}}, payload?.patch || {{}}));
      draft.action = payload?.action || draft.action || '';
      draft.operation_id = payload?.operation_id || draft.operation_id || '';
      draft.active_item_id = payload?.active_item_id || draft.active_item_id || '';
      draft.source_record_id = payload?.source_record_id || draft.source_record_id || '';
      draft.target_record_id = payload?.target_record_id || draft.target_record_id || '';
      draft.record_id = payload?.record_id || draft.record_id || '';
      const row = findOngoingRowByDraft(draft);
      if (ok && draft.action === 'end') {{
        lockSourceRowUntilRefresh(draft);
        removeOngoingRow(row);
        clearCompletedCurrentNotice(draft);
        return;
      }}
      if (!row) return;
      row.classList.remove('optimistic');
      row.classList.toggle('failed', !ok);
      setOngoingRowStatus(row, ok ? '进行中' : '发送失败', ok ? 'working' : 'danger');
    }}
    function removeOngoingRow(row) {{
      if (!row) return;
      const list = row.parentElement;
      row.remove();
      adjustOngoingCount(-1);
      if (list && !list.querySelector('.ongoing-row')) {{
        const empty = document.createElement('div');
        empty.className = 'empty';
        empty.textContent = '当前没有未结束通告';
        list.replaceChildren(empty);
      }}
    }}
    function removeSupersededSourceOngoingRows(draft, keepRow) {{
      const sourceRecordId = String(draft?.source_record_id || '').trim();
      const targetRecordId = String(
        draft?.target_record_id || draft?.record_id || ''
      ).trim();
      if (!sourceRecordId || isMissingTargetRecordId(targetRecordId)) return;
      document.querySelectorAll('.ongoing-row').forEach(candidate => {{
        if (
          candidate === keepRow
          || String(candidate.getAttribute('data-source-record-id') || '').trim()
            !== sourceRecordId
          || String(candidate.getAttribute('data-target-record-id') || '').trim()
        ) return;
        removeOngoingRow(candidate);
      }});
    }}
    function promoteSubmittedStartToOngoing(draft) {{
      if (!draft || draft.action !== 'start') return;
      const form = document.getElementById('lite-notice-form');
      if (!form) return;
      if (!(draft.operation_id && form.dataset.submitOperationId === draft.operation_id)
          && !currentNoticeMatchesDraft(form, draft)) return;
      const currentSourceId = String(previewValue(form, 'source_record_id') || '').trim();
      const draftSourceId = String(draft.source_record_id || '').trim();
      if (currentSourceId && draftSourceId && currentSourceId !== draftSourceId) return;
      const targetRecordId = String(draft.target_record_id || draft.record_id || '').trim();
      if (isMissingTargetRecordId(targetRecordId)) return;
      form.dataset.action = 'update';
      form.dataset.detailMode = 'ongoing';
      form.dataset.targetEnded = '';
      setFormValue(form, 'record_id', targetRecordId);
      setFormValue(form, 'target_record_id', targetRecordId);
      setFormValue(form, 'active_item_id', draft.active_item_id || targetRecordId);
      const aliPanel = form.querySelector('[data-ali-confirmation-panel]');
      if (aliPanel) aliPanel.dataset.targetRecordId = targetRecordId;
      if (liteAliConfirmationImage?.staged) liteAliConfirmationImage = null;
      if (draftSourceId) {{
        setFormValue(form, 'source_record_id', draftSourceId);
        setSourceLinkDisplay(form, draftSourceId, '已关联');
      }}
      setOngoingSubmitButtons(form);
      setLiteFormDirty(false);
      loadLocalNoticeImages(form).catch(() => null);
    }}
    function keepUpdatedCurrentNoticeActive(draft, row) {{
      if (!draft || draft.action !== 'update') return false;
      const form = document.getElementById('lite-notice-form');
      if (!form) return false;
      const operationId = String(draft.operation_id || '').trim();
      const submittedFromCurrentForm = Boolean(
        operationId && form.dataset.submitOperationId === operationId
      );
      if (!submittedFromCurrentForm && !currentNoticeMatchesDraft(form, draft)) return false;
      const targetRecordId = String(draft.target_record_id || draft.record_id || '').trim();
      const activeItemId = String(draft.active_item_id || targetRecordId || '').trim();
      const sourceRecordId = String(draft.source_record_id || '').trim();
      if (targetRecordId) {{
        setFormValue(form, 'record_id', targetRecordId);
        setFormValue(form, 'target_record_id', targetRecordId);
      }}
      if (activeItemId) setFormValue(form, 'active_item_id', activeItemId);
      if (sourceRecordId) {{
        setFormValue(form, 'source_record_id', sourceRecordId);
        setSourceLinkDisplay(form, sourceRecordId, '已关联');
      }}
      form.dataset.action = 'update';
      form.dataset.detailMode = 'ongoing';
      form.dataset.localOnly = '';
      form.dataset.targetEnded = '';
      delete form.dataset.submitOperationId;
      const wasDirty = liteFormDirty;
      const preserveCurrentInput = wasDirty || liteDraftServerVersion > 0;
      const actualTime = previewValue(form, 'actual_action_time');
      setOngoingSubmitButtons(form);
      if (preserveCurrentInput && actualTime) {{
        setFormValue(form, 'actual_action_time', actualTime);
        const actualField = form.querySelector('[name="actual_action_time"]');
        if (actualField) actualField.dataset.autoActualTime = '0';
      }}
      setLiteFormDirty(wasDirty);
      if (row) {{
        row.classList.add('active');
        row.setAttribute('aria-current', 'true');
      }}
      return true;
    }}
    function applyJobPatch(jobPatch, payload, ok, message) {{
      if (ok && window.parent !== window) window.parent.postMessage({{type:'clipflow:business-changed'}}, location.origin);
      const patch = jobPatch && typeof jobPatch === 'object' ? jobPatch : null;
      if (!patch || patch.kind !== 'notice_action_result') {{
        if (ok && payload?.action === 'start' && currentNoticeMatchesDraft(document.getElementById('lite-notice-form'), payload)) {{
          applyOptimisticSubmission(document.getElementById('lite-notice-form'), 'start', payload);
        }}
        markSubmissionResult(payload, ok, message);
        return;
      }}
      const draft = compactOptimisticDraft(Object.assign({{}}, payload?.patch || {{}}, patch));
      draft.action = patch.action || payload?.action || draft.action || '';
      draft.operation_id = payload?.operation_id || draft.operation_id || '';
      draft.active_item_id = patch.active_item_id || payload?.active_item_id || draft.active_item_id || '';
      draft.source_record_id = patch.source_record_id || payload?.source_record_id || draft.source_record_id || '';
      draft.target_record_id = patch.target_record_id || payload?.target_record_id || draft.target_record_id || '';
      draft.record_id = patch.record_id || draft.target_record_id || payload?.record_id || draft.record_id || '';
      const terminalProjectionSkipped = Boolean(patch.terminal_projection_skipped);
      const projectionSupersededByTerminal = Boolean(patch.projection_superseded_by_terminal);
      if (ok && projectionSupersededByTerminal && !patch.source_fallback_active) {{
        lockSourceRowUntilRefresh(draft);
        removeOngoingRow(findOngoingRowByDraft(draft));
        clearCompletedCurrentNotice(draft);
        return;
      }}
      if (ok && draft.action === 'end' && !terminalProjectionSkipped) {{
        lockSourceRowUntilRefresh(draft);
        removeOngoingRow(findOngoingRowByDraft(draft));
        clearCompletedCurrentNotice(draft);
        return;
      }}
      if (terminalProjectionSkipped) draft.action = 'update';
      let row = findOngoingRowByDraft(draft);
      if (!ok) {{
        if (!row) {{
          markSubmissionResult(payload, false, patch.target_selection_message || message || '发送失败');
          return;
        }}
        row.classList.remove('optimistic');
        row.classList.add('failed');
        setOngoingRowStatus(row, '发送失败', 'danger');
        return;
      }}
      if (!row && (draft.action === 'start' || terminalProjectionSkipped)) {{
        const {{ list }} = ongoingListElements();
        if (list) {{
          row = renderOngoingRow(document.createElement('a'), draft, 'update');
          const onlyEmpty = list.children.length === 1 && list.firstElementChild?.classList.contains('empty');
          if (onlyEmpty) list.replaceChildren(row);
          else list.prepend(row);
          adjustOngoingCount(1);
        }}
      }}
      if (draft.action === 'update') keepUpdatedCurrentNoticeActive(draft, row);
      if (!row) return;
      row.classList.remove('optimistic', 'failed');
      row.setAttribute('data-active-item-id', draft.active_item_id || '');
      row.setAttribute('data-record-id', draft.record_id || draft.target_record_id || '');
      row.setAttribute('data-target-record-id', draft.target_record_id || draft.record_id || '');
      row.setAttribute('data-source-record-id', draft.source_record_id || '');
      row.setAttribute('data-site-photo-count', draft.site_photo_count || row.getAttribute('data-site-photo-count') || '0');
      row.setAttribute('data-operation-id', draft.operation_id || row.getAttribute('data-operation-id') || '');
      removeSupersededSourceOngoingRows(draft, row);
      if (draft.title) {{
        const displayTitle = ongoingDisplayTitle(draft);
        row.setAttribute('data-title', displayTitle);
        row.title = displayTitle;
        const strong = row.querySelector('.row-main strong');
        if (strong) strong.textContent = displayTitle;
      }}
      setOngoingRowStatus(row, '进行中', 'working');
      setSafeDraftAttr(row, Object.assign({{}}, draftFromRow(row), draft));
      if (draft.action === 'start') {{
        promoteSubmittedStartToOngoing(draft);
        removeSourceRowForDraft(draft);
      }}
    }}
    function sleep(ms) {{
      return new Promise(resolve => setTimeout(resolve, ms));
    }}
    function nextBrowserTurn() {{
      return new Promise(resolve => requestAnimationFrame(() => setTimeout(resolve, 0)));
    }}
    function jobPhaseText(phase) {{
      const map = {{
        event_waiting: '已排队，等待事件结束',
        accepted: '已受理',
        queued: '排队中',
        sending_message: '正在发送个人消息',
        message_sent: '个人消息已发送',
        qt_queued: '等待执行',
        upload_waiting: '等待上传多维',
        remote_intent: '正在写入多维',
        uploading: '正在上传多维',
        archive_pending: '消息独立投递，多维同步等待后台核验重试',
        remote_written: '多维已写入，正在同步页面',
        undo_queued: '回退已排队',
        undoing_remote: '正在恢复多维记录',
        undoing_local: '正在恢复本地状态',
        success: '发送成功',
        failed: '发送失败'
      }};
      return map[String(phase || '')] || String(phase || '发送中');
    }}
    function successfulNoticeActionText(action, terminalProjectionSkipped, sourceFallbackActive, projectionSupersededByTerminal) {{
      if (sourceFallbackActive) return '目标已结束，源表仍未结束，通告继续保留';
      if (projectionSupersededByTerminal) return '目标已被后续操作结束，本次旧投影未恢复';
      if (terminalProjectionSkipped) return '结束已被后续更新覆盖，通告仍在进行中';
      if (action === 'end') return '结束成功，已从进行中移除';
      if (action === 'update') return '更新成功，通告仍在进行中';
      return '发送成功，通告已进入进行中';
    }}
    let latestSubmittedJobId = '';
    const shownEventWaitJobs = new Set();
    function showEventWait(job) {{
      const modal = document.getElementById('lite-event-wait-dialog');
      if (!modal || job.phase !== 'event_waiting' || shownEventWaitJobs.has(job.job_id)) return;
      shownEventWaitJobs.add(job.job_id);
      const previous = document.activeElement;
      document.getElementById('lite-event-wait-copy').textContent = job.event_wait?.message || '事件结束或删除后自动发送。';
      modal.hidden = false;
      const close = document.getElementById('lite-event-wait-close');
      const dismiss = () => {{ modal.hidden = true; if (previous?.isConnected) previous.focus(); }};
      close.onclick = dismiss;
      modal.onkeydown = event => {{ if (event.key === 'Escape') {{ event.preventDefault(); dismiss(); }} }};
      close.focus();
    }}
    const uncertainNotices = new Map();
    function noticeReceiptKey(payload) {{
      return JSON.stringify([payload.scope, payload.work_type, payload.action,
        payload.source_record_id, payload.target_record_id, payload.active_item_id, payload.record_id]);
    }}
    async function lookupNoticeReceipt(payload) {{
      const params = new URLSearchParams({{operation_id:payload.operation_id, work_type:payload.work_type}});
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 4500);
      try {{
        const response = await fetch('/api/workbench-actions/receipt?' + params, {{
          cache:'no-store', credentials:'same-origin', signal:controller.signal,
        }});
        const data = await response.json();
        if (response.ok && data.ok === true && typeof data.data?.job_id === 'string') return data.data.job_id;
      }} catch (error) {{
        // An unreadable response is different from an authenticated empty lookup.
      }} finally {{
        clearTimeout(timer);
      }}
      return null;
    }}
    async function submitLiteNotice(payload, form) {{
      const key = noticeReceiptKey(payload);
      const previous = uncertainNotices.get(key);
      const recovered = jobId => {{
        uncertainNotices.delete(key);
        return {{response:{{ok:true}},data:{{ok:true,job_id:jobId}}}};
      }};
      const unknown = '提交结果待核对，填写已保留。连接恢复后再次点击发送，会先核对原任务。';
      if (previous) {{
        const jobId = await lookupNoticeReceipt(previous);
        if (jobId === null) throw new Error(unknown);
        payload.operation_id = previous.operation_id;
        payload.patch.operation_id = previous.operation_id;
        form.dataset.submitOperationId = previous.operation_id;
        if (jobId) {{
          const changes = patch => JSON.stringify(patch, (field, value) =>
            ['actual_action_time','response_time','operation_id'].includes(field) ? undefined : value);
          if (changes(payload.patch) !== changes(previous.patch)) {{
            throw new Error('已查到原任务 ' + jobId + '，本次修改未发送。请先核对原通告办理结果。');
          }}
          Object.assign(payload, previous);
          return recovered(jobId);
        }}
      }}
      const body = JSON.stringify(payload);
      for (let attempt = 0; attempt < 2; attempt++) {{
        if (!form.isConnected) throw new Error('通告页面已切换，请核对原任务。');
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), 20000);
        try {{
          const response = await fetch('/api/workbench-actions', {{
            method:'POST', headers:{{'Content-Type':'application/json'}}, body, signal:controller.signal,
          }});
          const data = await response.json().catch(() => null);
          if (data?.ok === false || (response.status < 500 && response.status !== 408 &&
              (!response.ok || data?.job_id || data?.data?.job_id))) {{
            uncertainNotices.delete(key);
            return {{response,data:data || {{}}}};
          }}
        }} catch (error) {{
          if (!(error instanceof TypeError) && error?.name !== 'AbortError') throw error;
        }} finally {{
          clearTimeout(timer);
        }}
        uncertainNotices.set(key, payload);
        setLiteStatus('连接中断，正在核对原任务，请勿重复发送…');
        let found = null;
        for (const delay of [0, 400, 1000]) {{
          if (delay) await sleep(delay);
          found = await lookupNoticeReceipt(payload);
          if (found) return recovered(found);
        }}
        if (found === null || attempt || !form.isConnected) throw new Error(unknown);
        setLiteStatus('未查到受理记录，正在按原操作号重试…');
      }}
    }}
    async function pollSubmittedJob(jobId, label, payload) {{
      if (!jobId) return false;
      const startedAt = Date.now();
      let delay = 800;
      let readFailures = 0;
      let waitingMs = 0, lastReadAt = Date.now(), wasEventWaiting = false;
      const isCurrent = () => latestSubmittedJobId === jobId
        && currentNoticeMatchesDraft(document.getElementById('lite-notice-form'), payload);
      const updateStatus = text => {{ if (isCurrent()) setLiteStatus(text); }};
      while (Date.now() - startedAt - waitingMs < 600000) {{
        await sleep(delay);
        if (wasEventWaiting) waitingMs += Date.now() - lastReadAt;
        lastReadAt = Date.now();
        if (document.hidden) {{ delay = 15000; continue; }}
        const controller = new AbortController();
        const readTimeout = setTimeout(() => controller.abort(), 15000);
        try {{
          const response = await fetch(`/api/jobs/${{encodeURIComponent(jobId)}}`, {{ credentials: 'same-origin', signal: controller.signal }});
          const data = await response.json().catch(() => ({{}}));
          if (handleLiteAuthRequired(response, data)) return false;
          if (response.status === 404) {{
            updateStatus('任务记录不存在，请刷新并核对通告结果，勿重复发送。');
            return false;
          }}
          if (!response.ok || data.ok === false) throw new Error(data.error || '读取任务状态失败');
          readFailures = 0;
          const job = data.data || {{}};
          const phase = String(job.phase || '');
          wasEventWaiting = phase === 'event_waiting';
          if (wasEventWaiting) {{
            if (isCurrent()) {{
              showEventWait(job);
              updateStatus('已排队，等待事件结束；已保存本次内容，可继续办理其它通告。');
              const form = document.getElementById('lite-notice-form');
              if (form?.dataset.pendingActionJobId === jobId) setFormSubmitBusy(form, false, true);
            }}
            delay = 15000;
            continue;
          }}
          if (phase === 'success') {{
            await deleteSubmittedLiteDraft(payload).catch(() => ({{}}));
            const wasCurrent = isCurrent();
            try {{
              applyJobPatch(job.frontend_patch, payload, true, job.upload_message || '已完成');
            }} catch (error) {{
              updateStatus('通告已发送成功，但页面展示更新失败，请刷新查看，勿重复发送。');
              return true;
            }}
            if (wasCurrent) setLiteStatus(successfulNoticeActionText(
              payload?.action,
              Boolean(job.frontend_patch?.terminal_projection_skipped),
              Boolean(job.frontend_patch?.source_fallback_active),
              Boolean(job.frontend_patch?.projection_superseded_by_terminal)
            ));
            refreshNoticeTags();
            return true;
          }}
          if (phase === 'failed') {{
            const message = job.error || job.upload_message || job.message_error || '发送失败';
            try {{ applyJobPatch(job.frontend_patch, payload, false, message); }} catch (error) {{}}
            if (isCurrent()) showLiteError(message);
            const delivered = job.message_first && [job.feishu_group_state, job.message_delivery_state, job.dingtalk_state].every(value => ['sent','done','skipped'].includes(value));
            updateStatus((delivered ? '消息已送达，多维同步待处理：' : job.remote_written ? '多维已写入，后续处理失败：' : '发送失败：') + friendlyLiteMessage(message));
            return true;
          }}
          const slow = Date.now() - startedAt >= 90000 ? `（后台仍在执行，任务号 ${{jobId}}，请勿重复提交）` : '';
          const stage = job.qt_phase === 'preparing' && ['accepted', 'queued', 'qt_queued'].includes(phase)
            ? '正在准备通告' : phase === 'qt_queued' && job.depends_on_phase
              ? '等待同一通告上一条操作完成' : phase === 'remote_written' && job.paired_upload_status === 'failed'
                ? '主通告已写入，正在重试关联维保同步' : jobPhaseText(phase);
          const deliveryLabel = value => ['sent','done'].includes(value) ? '已送达' : value === 'skipped' ? '无需发送' : ['failed','blocked'].includes(value) ? '待处理' : ['uncertain','verification_required'].includes(value) ? '回执待核验' : '投递中';
          const delivery = job.message_first ? `飞书群 ${{deliveryLabel(job.feishu_group_state)}} · 飞书个人 ${{deliveryLabel(job.message_delivery_state)}} · 钉钉 ${{deliveryLabel(job.dingtalk_state)}} · 多维 ${{stage}}` : '发送中：' + stage;
          updateStatus(delivery + (job.projection_pending && job.message_warning ? '（' + job.message_warning + '）' : slow));
        }} catch (error) {{
          readFailures += 1;
          updateStatus(readFailures >= 3
            ? '任务状态连续读取失败，结果暂未确认，请检查连接后刷新，勿重复发送。'
            : '任务状态读取失败，正在重新连接...');
        }} finally {{
          clearTimeout(readTimeout);
        }}
        delay = Math.min(2600, Math.round(delay * 1.25));
      }}
      updateStatus('等待结果已超过10分钟，当前结果尚未确认，请刷新核对，勿重复发送。');
      return false;
    }}
    function schedulePostSubmitRefresh(label, jobId, payload, form) {{
      if (jobId) {{
        latestSubmittedJobId = jobId;
        pollSubmittedJob(jobId, label || '任务已完成，正在更新列表...', payload)
          .then(completed => {{
            if (!completed || form.dataset.pendingActionJobId !== jobId) return;
            delete form.dataset.pendingActionJobId;
            setFormSubmitBusy(form, false);
            if (form.isConnected) updateActionAvailability(form);
          }})
          .catch(() => {{ if (form.dataset.pendingActionJobId === jobId) setLiteStatus('任务结果暂未确认，请刷新核对，勿重复发送。'); }});
        return;
      }}
      setTimeout(() => {{
        if (liteFormDirty) {{
          setLiteStatus('有新状态，当前正在编辑，暂不刷新列表');
          return;
        }}
        refreshCurrentLite('后台状态校准中...', ['.status', '.summary']).catch(() => null);
      }}, 8000);
    }}
    document.addEventListener('submit', async (event) => {{
      const pasteForm = event.target.closest('.paste-drawer form,.paste-box form');
      if (pasteForm) {{
        event.preventDefault();
        const previousForm = document.getElementById('lite-notice-form');
        const previousWork = previousForm ? previewValue(previousForm, 'work_type') : '';
        const keepManual = previousForm?.dataset.detailMode === 'manual' && previousWork !== 'event';
        const previousValues = keepManual ? captureNoticeFormValues(previousForm) : null;
        const previousBinding = keepManual ? {{
          choice: previewValue(previousForm, 'manual_binding_choice'),
          source_record_id: previewValue(previousForm, 'source_record_id'),
          title: previousForm.querySelector('#lite-manual-binding-status')?.textContent || '',
          manual_id: previewValue(previousForm, 'manual_id'),
        }} : null;
        if (!keepManual) {{
          if (!(await prepareLiteNavigation())) return;
          setLiteFormDirty(false);
        }}
        const submitter = event.submitter;
        if (submitter) submitter.disabled = true;
        try {{
          const response = await fetch(pasteForm.action, {{
            method: 'POST',
            body: new FormData(pasteForm),
            credentials: 'same-origin',
          }});
          const html = await response.text();
          if (handleLiteAuthRequired(response, null, html)) return;
          if (!response.ok) throw new Error(html || '解析失败');
          const nextDoc = new DOMParser().parseFromString(html, 'text/html');
          const nextForm = nextDoc.querySelector('#lite-notice-form');
          const sameManualWork = previousValues && nextForm?.dataset.detailMode === 'manual'
              && previewValue(nextForm, 'work_type') === previousWork
              && previewValue(nextForm, 'scope') === previewValue(previousForm, 'scope');
          if (sameManualWork) {{
            const parsedKeys = new Set(JSON.parse(nextForm.dataset.parsedKeys || '[]'));
            for (const [name, value] of Object.entries(previousValues)) {{
              if (!parsedKeys.has(name) && value) setFormValue(nextForm, name, value);
            }}
            if (previousBinding?.manual_id) setFormValue(nextForm, 'manual_id', previousBinding.manual_id);
          }}
          const previousBuildings = String(previousValues?.building_codes || '').split(',').filter(Boolean).sort();
          const nextBuildings = nextForm ? selectedBuildingCodes(nextForm).sort() : [];
          const bindingBuildingsMatch = !previousBuildings.length || !nextBuildings.length
            || previousBuildings.join(',') === nextBuildings.join(',');
          applyLiteDocument(nextDoc, canonicalLiteUrlFromDocument(nextDoc, location.href), true);
          const activeForm = document.getElementById('lite-notice-form');
          if (sameManualWork && previousBinding && activeForm === nextForm && activeForm.querySelector('[data-manual-source-binding]')) {{
            if (previousBinding.choice === 'unbound') setManualBindingChoice(activeForm, 'unbound');
            else if (previousBinding.choice === 'bind' && previousBinding.source_record_id && bindingBuildingsMatch) {{
              setManualBindingChoice(activeForm, 'bind', {{
                source_record_id: previousBinding.source_record_id,
                title: previousBinding.title,
              }});
            }}
          }}
          if (keepManual) setLiteFormDirty(false);
        }} catch (error) {{
          showLiteError(error && error.message ? error.message : '解析失败');
          if (submitter) submitter.disabled = false;
        }}
        return;
      }}
      const filterForm = event.target.closest('.toolbar form');
      if (filterForm) {{
        event.preventDefault();
        if (!(await prepareLiteNavigation())) return;
        setLiteFormDirty(false);
        const url = filterForm.action + '?' + new URLSearchParams(new FormData(filterForm)).toString();
        try {{ await navigateLite(url, {{ label: '正在筛选...', workspaceSwitch: true }}); }}
        catch (error) {{ litePageNavigate(url); }}
        return;
      }}
      const form = event.target.closest('#lite-notice-form');
      if (!form) return;
      event.preventDefault();
      if (form.classList.contains('is-submitting') || form.dataset.pendingActionJobId) return;
      checkStartGate(form);
      if (form.dataset.startStage) return;
      const cycleIssues=updateMaintenanceCycleWarnings(form);
      if(cycleIssues.length) {{ showLiteError(cycleIssues.join('\\n')); updateActionAvailability(form); return; }}
      const submitter = event.submitter;
      const submitAction = form.dataset.pendingSubmitAction || (submitter && submitter.value ? submitter.value : (form.dataset.action || 'start'));
      delete form.dataset.pendingSubmitAction;
      if (needsOriginalNotice(form)) {{
        showLiteError('请先核验原通告的楼栋、名称和时间，再发送更新或结束。');
        await openTargetCandidates(form, form.querySelector('#lite-target-search') || submitter);
        return;
      }}
      if (submitAction === 'end' && form.dataset.endCheckApproved !== '1') {{
        openEndCheck(form, submitter);
        return;
      }}
      delete form.dataset.endCheckApproved;
      const bindingIssue = manualBindingIssue(form);
      if (bindingIssue) {{
        showLiteError(bindingIssue);
        setLiteStatus('提交失败：' + bindingIssue);
        updateActionAvailability(form);
        return;
      }}
      const missing = missingRequiredFields(form);
      if (missing.length) {{
        const message = '缺少' + missing.join('、') + '，暂不能发送';
        showLiteError(message);
        setLiteStatus('提交失败：' + message);
        updateActionAvailability(form);
        return;
      }}
      const titleField = form.querySelector('[name="title"]');
      if (titleField) titleField.value = noticeTitle(form);
      const durationIssue = titleIssue(form) || noticeDurationIssue(form);
      if (durationIssue) {{
        showLiteError(durationIssue);
        setLiteStatus('提交失败：' + durationIssue);
        updateActionAvailability(form);
        return;
      }}
      delete form.dataset.unboundSubmitApproved;
      let payload = null;
      let accepted = false;
      setFormSubmitBusy(form, true);
      setLiteStatus('正在提交');
      try {{
        if (!await confirmNoticeSeal(form, submitter) || !form.isConnected) {{
          setLiteStatus('已取消发送，填写已保留'); return;
        }}
        if (liteDraftContext(form) && liteFormDirty && !(await saveLiteDraftNow(form))) {{
          showLiteError('自动保存失败，已保留当前页面，请重试后再发送。');
          return;
        }}
        // Capture the exact visible values before yielding; a background patch may
        // replace the drawer while the browser processes the next frame.
        payload = formPayload(form, submitter, submitAction);
        form.dataset.submitOperationId = payload.operation_id || '';
        setLiteFormDirty(false);
        clearLiteHtmlCache();
        await nextBrowserTurn();
        let {{response, data}} = await submitLiteNotice(payload, form);
        while (data.error_code === 'confirmation_required' && ['active_events','plan_convergence_unmatched'].includes(data.details?.kind)) {{
          const activeEvents = data.details.kind === 'active_events';
          const key = activeEvents ? 'active_event_confirmation' : 'plan_convergence_confirmation';
          const mark = data.details.confirmation;
          if (!mark || payload[key] === mark) break;
          const approved = activeEvents
            ? await confirmLiteNotice('有已上传的事件正在处理中', [...(data.details.events || []), '可能是演练，具体请到钉钉群查看。是否继续发送当前通告？'], '继续发送', '暂等', submitter)
            : await confirmPlanConvergence(data, submitAction, submitter);
          if (!approved || !form.isConnected) {{
            setLiteFormDirty(true); setLiteStatus('已取消发送，填写已保留'); return;
          }}
          payload[key] = mark;
          ({{response, data}} = await submitLiteNotice(payload, form));
        }}
        if (handleLiteAuthRequired(response, data)) return;
        if (!response.ok || data.ok === false) throw new Error(data.error || '提交失败');
        const jobId = (data && data.job_id) || (data && data.data && data.data.job_id) || '';
        accepted = true;
        form.dataset.pendingActionJobId = jobId || 'unknown';
        setLiteStatus(`后端已受理，正在处理。任务号 ${{jobId}}`);
        schedulePostSubmitRefresh('任务已受理，正在更新列表...', jobId, payload, form);
      }} catch (error) {{
        delete form.dataset.submitOperationId;
        setLiteFormDirty(true);
        if (payload) removeOptimisticSubmission(payload);
        const message = error && error.message ? error.message : '提交失败';
        showLiteError(message);
        setLiteStatus(uncertainNotices.has(noticeReceiptKey(payload || {{}}))
          ? message : '提交失败：' + friendlyLiteMessage(message));
      }} finally {{
        if (!accepted) setFormSubmitBusy(form, false);
      }}
    }});
    document.addEventListener('focusout', (event) => {{
      if (event.target.matches?.('#lite-notice-form [name="title"]')) fillTitle(event.target.form);
    }});
    document.addEventListener('paste', (event) => {{
      const field = event.target;
      if (!field.matches?.('#lite-notice-form [name="title"]') || !field.dataset.autoPrefix) return;
      if (field.value === field.dataset.autoPrefix) field.select();
      const pasted = event.clipboardData?.getData('text/plain')?.trim() || '';
      if (field.selectionStart === field.dataset.autoPrefix.length &&
          (legacyTitlePrefix.test(pasted) || statedTitleBuilding.test(pasted))) field.setSelectionRange(0, field.selectionEnd);
      if (field.selectionStart < field.dataset.autoPrefix.length) delete field.dataset.autoPrefix;
    }}, true);
    document.addEventListener('input', (event) => {{
      if (event.target && event.target.id === 'lite-manual-source-search') {{
        window.clearTimeout(liteManualSourceSearchTimer);
        const dialogSequence = liteManualSourceDialogSequence;
        liteManualSourceSearchTimer = window.setTimeout(() => {{
          loadManualSourceCandidates(event.target.value, dialogSequence).catch(error => {{
            if (dialogSequence !== liteManualSourceDialogSequence) return;
            showLiteError(error && error.message ? error.message : '搜索计划通告失败');
          }});
        }}, 260);
        return;
      }}
      if (event.target && event.target.id === 'lite-repair-event-search') {{
        window.clearTimeout(liteRepairEventSearchTimer);
        liteRepairEventRequestSequence += 1;
        if (liteRepairEventRequestController) liteRepairEventRequestController.abort();
        liteRepairEventRequestController = null;
        liteRepairEventSearchTimer = window.setTimeout(() => {{
          loadRepairEventCandidates(event.target.value).catch(error => {{
            showLiteError(error && error.message ? error.message : '搜索事件转检修记录失败');
          }});
        }}, 260);
        return;
      }}
      if (event.target && event.target.closest('[data-ali-confirmation-panel]')) return;
      if (event.target && event.target.closest('#lite-notice-form')) {{
        if (event.target.name === 'building_codes') {{
          const form = event.target.closest('#lite-notice-form');
          fillTitle(form, true);
          syncBuildingSelection(form);
          checkStartGate(form);
        }}
        if (event.target.name === 'actual_action_time') {{
          event.target.dataset.autoActualTime = event.target.value ? '0' : '1';
        }}
        setLiteFormDirty(true);
        updateNoticePreview(event.target.closest('#lite-notice-form'));
      }}
    }});
    hydrateLitePreview();
    ensureLiteQtActiveStream();
    ensureLiteRepairStream();
    if (new URLSearchParams(location.search).get('change_confirmation') && document.getElementById('lite-change-confirmation-open')) {{
      openChangeConfirmations().catch(() => null);
    }}
  </script>
</body>
</html>"""


_POLLING_WORK_ORDER_STYLE = r"""*{box-sizing:border-box}html{background:#eef4ff}body{margin:0;min-height:100vh;overflow-x:hidden;background:linear-gradient(145deg,#eef4ff,#f8fbff 46%,#eef5ff);color:#0f274d;font-family:"Microsoft YaHei",system-ui,sans-serif}.shell{width:min(760px,100%);margin:auto;padding:18px 14px 34px}.head{position:sticky;top:0;z-index:5;margin-bottom:12px;padding:14px 16px;border:1px solid #cfe0f7;border-radius:20px;background:#fffffff2;box-shadow:0 14px 32px #174f9417;backdrop-filter:blur(12px)}.head span{color:#1663d8;font-size:12px;font-weight:900}.head h1{margin:4px 0;font-size:20px}.head p{margin:0;color:#526780;font-size:12px}.status{margin:10px 0;padding:10px 12px;border-radius:13px;background:#fff;color:#52657f;font-size:12px;font-weight:800}.status.error{background:#fff1f0;color:#b42318}.status.success{background:#e9fff3;color:#087443}.work-orders,.steps{display:grid;gap:10px}.work-order{width:100%;min-height:76px;padding:15px;border:1px solid #cfe0f7;border-radius:17px;background:#fff;text-align:left;color:#0c244d;cursor:pointer;transition:border-color .2s,box-shadow .2s}.work-order strong,.work-order small,.work-order span{display:block}.work-order strong{font-size:16px}.work-order small{margin:5px 0;color:#1663d8;font-weight:900}.work-order span{color:#536a84;font-size:12px}.work-order.active{border:2px solid #1678ff;box-shadow:0 12px 28px #1467e220}.work-order.completed{background:#effbf4;border-color:#b9e4ca}.work-order:disabled{cursor:not-allowed;opacity:.67}.toolbar{display:flex;gap:9px;margin:10px 0}.back,.secondary{min-height:44px;padding:9px 12px;border:1px solid #b9ccea;border-radius:12px;background:#fff;color:#0757d7;font-weight:900;cursor:pointer}.secondary.danger{border-color:#f2b8b5;color:#b42318}.rollback{width:100%;margin-top:10px}.step{min-width:0;border:1px solid #d7e4f6;border-radius:18px;padding:13px;background:#ffffffcf;opacity:.66}.step.current{border:2px solid #1678ff;padding:16px;background:#fff;opacity:1;box-shadow:0 18px 40px #1467e22b;transform:scale(1.01)}.step header{display:flex;justify-content:space-between;gap:8px;align-items:center}.step header b{color:#0757d7}.step header span{border-radius:999px;padding:4px 8px;background:#eef5ff;color:#4d6582;font-size:11px;font-weight:900}.step small{display:block;margin-top:7px;color:#0757d7;font-weight:900}.step p{margin:10px 0;line-height:1.7;white-space:pre-wrap;overflow-wrap:anywhere}.checks{display:flex;flex-wrap:wrap;gap:6px}.checks em{border-radius:999px;padding:4px 8px;background:#f0f4f8;color:#526780;font-size:11px;font-style:normal;font-weight:850}.checks em.done{background:#e8fff3;color:#087443}.checks em.waiting{background:#fff4d6;color:#8a4b00}.photos{display:flex;flex-wrap:wrap;gap:7px;margin-top:10px}.photo-thumb{display:block;width:84px;height:64px;border:1px solid #c9daf1;border-radius:10px;object-fit:cover;background:#eef5ff}.photo-upload{display:flex;align-items:center;justify-content:center;min-height:44px;margin-top:10px;border:1px dashed #8db5ea;border-radius:12px;color:#0757d7;background:#f5f9ff;font-size:12px;font-weight:900;cursor:pointer}.photo-upload input{display:none}.action{width:100%;min-height:48px;margin-top:13px;border:0;border-radius:16px;background:linear-gradient(135deg,#1f63ff,#0757d7);color:#fff;font-size:15px;font-weight:950;cursor:pointer}.action:disabled{opacity:.55;cursor:not-allowed}button:focus-visible,a:focus-visible,.photo-upload:focus-within{outline:3px solid #005bff55;outline-offset:2px}.links{margin-top:12px;color:#526780;font-size:11px}@media(max-width:520px){.shell{padding:10px 9px 26px}.head{border-radius:16px}.step.current{transform:none}.step p{font-size:16px}}@media(prefers-reduced-motion:reduce){*{scroll-behavior:auto!important;transition:none!important}}"""


_POLLING_WORK_ORDER_STYLE += r"""
.status.loading::before{content:"";display:inline-block;width:14px;height:14px;vertical-align:middle;margin-right:8px;border:2px solid #cfe0ff;border-top-color:#075bd8;border-radius:50%;animation:work-order-loading 1s linear infinite}
.work-confirm{width:min(420px,calc(100% - 24px));max-height:calc(100% - 24px);padding:18px;border:1px solid #cfe0f7;border-radius:14px;color:#0f274d;box-shadow:0 16px 48px #174f9433}
.work-confirm::backdrop{background:#17314f73}.work-confirm h2{margin:0;font-size:18px}.work-confirm p{color:#526780;line-height:1.6}
.work-confirm footer{display:flex;justify-content:flex-end;flex-wrap:wrap;gap:8px}.work-confirm footer button:focus-visible{outline:3px solid #8ab7fa;outline-offset:2px}
@keyframes work-order-loading{to{transform:rotate(360deg)}}
@view-transition{navigation:auto}::view-transition-old(root),::view-transition-new(root){animation-duration:180ms}
@media(prefers-reduced-motion:reduce){::view-transition-old(root),::view-transition-new(root){animation-duration:.01ms!important}}
"""

_WORK_ORDER_DOM_HELPERS = r"""function appendChildrenSafe(target,nodes){for(const node of nodes)target.appendChild(node)}function replaceChildrenSafe(target,nodes){if(!target)return;if(typeof target.replaceChildren==='function'){target.replaceChildren(...nodes);return}while(target.firstChild)target.removeChild(target.firstChild);for(const node of nodes)target.appendChild(node)}"""


def render_polling_work_order_page() -> str:
    return r"""<!doctype html>
<html lang="zh-CN"><head><script src="/assets/connection-guard.js?v=10" defer></script><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover"><title>轮巡工单总览</title><link rel="stylesheet" href="/assets/page-navigation.css"><style>""" + _POLLING_WORK_ORDER_STYLE + r"""</style></head>
<body data-usage-module="work_order"><script type="module" referrerpolicy="no-referrer" src="/assets/usage-pages.js"></script><main class="shell"><section class="head"><span id="role">轮巡工单总览</span><h1 id="title">正在加载...</h1><p id="summary"></p></section><div id="status" class="status loading" role="status" aria-live="polite">正在读取工单状态...</div><button id="retry" class="action" type="button" hidden>重试上传工单附件</button><div class="toolbar"><button id="cancel-selection" class="secondary danger" type="button" hidden>取消当前选择</button></div><section id="overview" class="work-orders" aria-label="轮巡工单列表"></section><p class="links">选择一个未完成工单后，将进入独立步骤页面。</p></main>
<script>
const token=new URLSearchParams(location.search).get('token')||'';let current=null,timer=0,busy=false,loading=false;const q=id=>document.getElementById(id);const status=(text,type='')=>{q('status').textContent=text;q('status').className='status '+type+(!type&&/正在(?:读取|加载|进入|退出|取消|上传|处理)/.test(text)?' loading':'')};const stepsUrl=run=>`/polling-work-order/steps?token=${encodeURIComponent(token)}&run_index=${Number(run)}`;""" + _WORK_ORDER_DOM_HELPERS + r"""
function workOrderCard(order){const button=document.createElement('button'),strong=document.createElement('strong'),label=document.createElement('small'),progress=document.createElement('span');button.type='button';button.className=`work-order ${order.state}`;button.disabled=!order.selectable||busy;strong.textContent=`工单 ${order.run_index}`;label.textContent=order.label;progress.textContent=`已完成 ${order.completed_steps}/${order.step_count} 步 · ${order.state==='completed'?'已完成':order.state==='active'?'已选择，进入步骤':order.state==='available'?'可选择':'另一工单执行中'}`;appendChildrenSafe(button,[strong,label,progress]);button.onclick=()=>openWorkOrder(order);return button}
function render(data){current=data;if(document.body?.dataset && !document.body.dataset.usagePage){document.body.dataset.usagePage='overview';document.dispatchEvent(new Event('portal-usage-page'))}const typeLabel=data.work_type==='adjust'?'设备调整':data.work_type==='maintenance'?'维保':'轮巡';document.title=`${typeLabel}工单总览`;q('role').textContent=`${data.role_label}：${data.assigned_person?.name||'未命名'}`;q('title').textContent=data.title||`${typeLabel}工单`;q('summary').textContent=`${data.sop_name||''} · ${data.work_orders?.length||0} 个工单`;replaceChildrenSafe(q('overview'),(data.work_orders||[]).map(workOrderCard));q('retry').hidden=data.state!=='upload_pending';q('cancel-selection').hidden=!data.can_release_selection;const completed=data.state==='completed',stopped=['cancelled','stopped'].includes(data.state),active=(data.work_orders||[]).find(order=>order.state==='active'),available=(data.work_orders||[]).some(order=>order.state==='available');status(completed?'全部工单已完成，工单表格已上传。':data.state==='upload_pending'?(data.last_error?`全部工单已完成，表格上传待重试：${data.last_error}`:'全部工单已完成，表格正在后台上传。'):data.last_error||(active?`工单 ${active.run_index} 已被选择，请进入同一工单`:available?'请选择一个未完成工单':'暂无可执行工单'),completed?'success':data.last_error?'error':'');if(completed||stopped)clearInterval(timer)}
async function openWorkOrder(order){if(!current||busy||!order.selectable)return;busy=true;let message='',refresh=false;render(current);status(`正在进入工单 ${order.run_index}...`);try{const r=await fetch('/api/polling-work-orders/activate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({token,run_index:Number(order.run_index),expected_version:current.version})}),body=await r.json();if(!r.ok||body.ok===false){refresh=r.status===409;throw new Error(body.error||'工单进入失败')}location.assign(stepsUrl(body.data.current_run_index||order.run_index));return}catch(error){message=error.message||'工单进入失败'}finally{busy=false;if(refresh)await load();else if(current)render(current);if(message)status(message,'error')}}
async function cancelSelection(){if(!current||busy||!current.can_release_selection)return;busy=true;let message='',tone='';render(current);status('正在取消当前选择...');try{const r=await fetch('/api/polling-work-orders/release',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({token,run_index:Number(current.current_run_index),expected_version:current.version})}),body=await r.json();if(!r.ok||body.ok===false)throw new Error(body.error||'取消选择失败');current=body.data;message='已取消，未完成工单可以重新选择';tone='success'}catch(error){message=error.message||'取消选择失败';tone='error'}finally{busy=false;if(current)render(current);status(message,tone)}}
async function load(){if(busy||loading)return;loading=true;try{const r=await fetch(`/api/polling-work-orders/session?token=${encodeURIComponent(token)}`,{credentials:'same-origin'}),body=await r.json();if(busy)return;if(!r.ok||body.ok===false){const error=new Error(body.error||'工单读取失败');error.terminal=[403,404].includes(r.status);throw error}window.ClipFlowConnectionGuard?.reachable(r.headers.get('X-ClipFlow-Instance'));render(body.data)}catch(error){status(error.message||'工单读取失败','error');if(error.terminal)clearInterval(timer)}finally{loading=false}}
async function retryUpload(){if(!current||busy)return;busy=true;q('retry').disabled=true;try{const r=await fetch(`/api/polling-work-orders/${encodeURIComponent(current.group_id)}/retry-upload?token=${encodeURIComponent(token)}`,{method:'POST'}),body=await r.json();if(!r.ok||body.ok===false)throw new Error(body.error||'附件上传失败');if(body.data?.ok){status('全部工单已完成，工单表格已上传。','success');q('retry').hidden=true;clearInterval(timer)}else status(body.data?.error||'附件仍在等待上传','error')}catch(error){status(error.message||'附件上传失败','error')}finally{busy=false;q('retry').disabled=false}}
q('retry').onclick=retryUpload;q('cancel-selection').onclick=cancelSelection;if(!token)status('工单链接缺少令牌。','error');else{load();timer=setInterval(load,3000)}
</script></body></html>"""


def render_polling_work_order_steps_page() -> str:
    return r"""<!doctype html>
<html lang="zh-CN"><head><script src="/assets/connection-guard.js?v=10" defer></script><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover"><title>轮巡工单步骤</title><link rel="stylesheet" href="/assets/page-navigation.css"><style>""" + _POLLING_WORK_ORDER_STYLE + r"""</style></head>
<body data-usage-module="work_order"><script type="module" referrerpolicy="no-referrer" src="/assets/usage-pages.js"></script><main class="shell"><section id="page-navigation" class="head"><div id="page-back-slot"><button id="back" class="vnet-back-button" type="button" aria-label="返回" title="返回工单总览"><span aria-hidden="true">&#8592;</span>返回</button></div><span id="role">轮巡工单步骤</span><h1 id="title">正在加载...</h1><p id="summary"></p></section><div id="status" class="status loading" role="status" aria-live="polite">正在读取工单状态...</div><section id="steps" class="steps" aria-label="当前工单步骤"></section><p class="links">页面会自动刷新；浏览器返回不会取消当前选择。</p></main>
<dialog id="rollback-confirmation" class="work-confirm" aria-labelledby="rollback-title" aria-describedby="rollback-description">
  <form method="dialog">
    <h2 id="rollback-title">回退至上一步？</h2>
    <p id="rollback-description">回退会清空上一步和当前步骤的确认记录及操作照片，相关步骤需重新执行、确认。</p>
    <footer><button class="secondary" value="cancel" autofocus>取消</button><button class="secondary danger" value="rollback">确认回退</button></footer>
  </form>
</dialog>
<script>
const params=new URLSearchParams(location.search),token=params.get('token')||'',runIndex=Number.parseInt(params.get('run_index')||'',10),overviewUrl=`/polling-work-order?token=${encodeURIComponent(token)}`;let current=null,timer=0,clock=0,busy=false,loading=false,navigating=false,receivedAt=Date.now();const q=id=>document.getElementById(id);const status=(text,type='')=>{q('status').textContent=text;q('status').className='status '+type+(!type&&/正在(?:读取|加载|进入|退出|取消|上传|处理)/.test(text)?' loading':'')};const remaining=step=>Math.max(0,Math.ceil(Number(step.remaining_seconds||0)-(Date.now()-receivedAt)/1000));const goOverview=()=>{if(!navigating){navigating=true;location.replace(overviewUrl)}};const goSelected=run=>{if(!navigating){navigating=true;location.replace(`/polling-work-order/steps?token=${encodeURIComponent(token)}&run_index=${Number(run)}`)}};""" + _WORK_ORDER_DOM_HELPERS + r"""
function card(step){const article=document.createElement('article');article.className='step '+step.position;const head=document.createElement('header'),title=document.createElement('b'),badge=document.createElement('span');title.textContent=`第 ${Number(step.step_index||0)} 步`;badge.textContent=step.position==='current'?'当前步骤':step.position==='previous'?'上一步':'下一步';appendChildrenSafe(head,[title,badge]);const run=document.createElement('small');run.textContent=step.run_label;const content=document.createElement('p');content.textContent=step.content;const checks=document.createElement('div');checks.className='checks';for(const [needed,done,label] of [[step.operator_required,step.operator_confirmed,'操作人'],[step.reviewer_required,step.reviewer_confirmed,'现场审核人']]){const mark=document.createElement('em');mark.className=done?'done':'';mark.textContent=!needed?`${label}不需要`:done?`${label}已确认`:`${label}待确认`;appendChildrenSafe(checks,[mark])}const photoRequired=step.photo_required!==false,photoCount=(step.photos||[]).length,hasPhoto=photoCount>0,photoMark=document.createElement('em');photoMark.className=hasPhoto||!photoRequired?'done':'waiting';photoMark.textContent=hasPhoto?`操作凭据 ${photoCount} 项`:photoRequired?'操作照片待拍':'无需拍照';appendChildrenSafe(checks,[photoMark]);const wait=remaining(step);if(step.position==='current'&&wait>0){const mark=document.createElement('em');mark.className='waiting';mark.dataset.countdown='1';mark.textContent=`倒计时 ${wait} 秒`;appendChildrenSafe(checks,[mark])}appendChildrenSafe(article,[head,run,content,checks]);if(hasPhoto){const gallery=document.createElement('div');gallery.className='photos';for(const photo of step.photos){const link=document.createElement('a');link.href=photo.preview_url;link.target='_blank';link.rel='noopener';if(photo.mime_type==='application/octet-stream'){link.textContent='附件 · '+(photo.name||'下载文件');link.download=photo.name||'操作附件';link.style.overflowWrap='anywhere';appendChildrenSafe(gallery,[link]);continue}const image=document.createElement('img');image.className='photo-thumb';image.src=photo.preview_url;image.alt=photo.name||'操作照片';image.loading='eager';image.decoding='async';image.onerror=()=>status('操作照片已保存，但缩略图加载失败，请刷新页面重试','error');appendChildrenSafe(link,[image]);appendChildrenSafe(gallery,[link])}appendChildrenSafe(article,[gallery])}if(step.position==='current'&&current&&!step.reviewer_confirmed&&(current.role==='reviewer'||!step.operator_confirmed)){const upload=document.createElement('label'),input=document.createElement('input');upload.className='photo-upload';upload.textContent=hasPhoto?'继续添加照片':'拍照/上传操作照片';input.type='file';input.accept='image/*,.heic,.heif,.avif';input.setAttribute('capture','environment');input.disabled=busy;input.onchange=()=>uploadStepPhoto(step,input.files&&input.files[0]);appendChildrenSafe(upload,[input]);appendChildrenSafe(article,[upload])}if(step.position==='current'&&current){const required=current.role==='operator'?step.operator_required:step.reviewer_required,done=current.role==='operator'?step.operator_confirmed:step.reviewer_confirmed,waiting=current.role==='reviewer'&&step.operator_required&&!step.operator_confirmed;const button=document.createElement('button');button.className='action';button.dataset.confirmAction='1';button.textContent=busy?'处理中...':done?'已确认':waiting?'等待操作人确认':photoRequired&&!hasPhoto?'请先拍照':wait>0?`等待 ${wait} 秒`:`确认当前步骤（${current.role_label}）`;button.disabled=busy||!required||done||waiting||(photoRequired&&!hasPhoto)||wait>0;button.onclick=()=>confirmStep(step.step_key);appendChildrenSafe(article,[button]);if(current.role==='reviewer'&&current.can_rollback_previous){const rollback=document.createElement('button');rollback.type='button';rollback.className='secondary danger rollback';rollback.textContent='回退上一步';rollback.disabled=busy;rollback.onclick=()=>rollbackPrevious(step.step_key);appendChildrenSafe(article,[rollback])}}return article}
function render(data){current=data;const selected=Number(data.current_run_index||0);if(!selected){goOverview();return}if(selected!==runIndex){goSelected(selected);return}if(document.body?.dataset && !document.body.dataset.usagePage){document.body.dataset.usagePage='steps';document.dispatchEvent(new Event('portal-usage-page'))}const typeLabel=data.work_type==='adjust'?'设备调整':data.work_type==='maintenance'?'维保':'轮巡';document.title=`${typeLabel}工单步骤`;q('role').textContent=`${data.role_label}：${data.assigned_person?.name||'未命名'}`;q('title').textContent=data.title||`${typeLabel}工单`;const order=(data.work_orders||[]).find(item=>Number(item.run_index)===runIndex);q('summary').textContent=`${data.sop_name||''} · 工单 ${runIndex} · ${order?.label||''}`;q('back').title=data.can_release_selection?'退出当前工单并重新选择':'返回工单总览';replaceChildrenSafe(q('steps'),(data.steps||[]).filter(step=>Number(step.run_index)===runIndex).map(card));status(data.last_error||`工单 ${runIndex} · ${order?.label||''}`,data.last_error?'error':'')}
function refreshCountdown(){if(!current||busy)return;const step=(current.steps||[]).find(item=>item.position==='current'&&Number(item.run_index)===runIndex);if(!step)return;const wait=remaining(step),mark=document.querySelector('[data-countdown]'),button=document.querySelector('[data-confirm-action]');if(mark){if(wait>0)mark.textContent=`倒计时 ${wait} 秒`;else mark.remove()}if(!button)return;const required=current.role==='operator'?step.operator_required:step.reviewer_required,done=current.role==='operator'?step.operator_confirmed:step.reviewer_confirmed,waiting=current.role==='reviewer'&&step.operator_required&&!step.operator_confirmed,photoRequired=step.photo_required!==false,hasPhoto=(step.photos||[]).length>0;button.textContent=done?'已确认':waiting?'等待操作人确认':photoRequired&&!hasPhoto?'请先拍照':wait>0?`等待 ${wait} 秒`:`确认当前步骤（${current.role_label}）`;button.disabled=!required||done||waiting||(photoRequired&&!hasPhoto)||wait>0}
async function leaveWorkOrder(){if(!current||busy)return;if(!current.can_release_selection){goOverview();return}busy=true;let message='';render(current);status('正在退出当前工单...');try{const r=await fetch('/api/polling-work-orders/release',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({token,run_index:runIndex,expected_version:current.version})}),body=await r.json();if(!r.ok||body.ok===false)throw new Error(body.error||'退出工单失败');goOverview()}catch(error){message=error.message||'退出工单失败'}finally{busy=false;if(message){if(current)render(current);status(message,'error')}}}
async function load(){if(busy||loading||navigating)return;loading=true;try{const r=await fetch(`/api/polling-work-orders/session?token=${encodeURIComponent(token)}`,{credentials:'same-origin'}),body=await r.json();if(busy)return;if(!r.ok||body.ok===false){const error=new Error(body.error||'工单读取失败');error.terminal=[403,404].includes(r.status);throw error}window.ClipFlowConnectionGuard?.reachable(r.headers.get('X-ClipFlow-Instance'));const next=body.data,sameView=current&&Number(current.version)===Number(next.version)&&Number(current.current_run_index)===Number(next.current_run_index)&&Number(current.current_index)===Number(next.current_index);current=next;receivedAt=Date.now();if(sameView)refreshCountdown();else render(current)}catch(error){status(error.message||'工单读取失败','error');if(error.terminal){clearInterval(timer);clearInterval(clock)}}finally{loading=false}}
async function uploadStepPhoto(step,file){if(!current||busy||!file)return;if(file.size>20*1024*1024){status('单个照片或附件不能超过 20MB。','error');return}busy=true;let message='',tone='';render(current);try{const url=`/api/polling-work-orders/photo?token=${encodeURIComponent(token)}&step_key=${encodeURIComponent(step.step_key)}&expected_version=${current.version}&file_name=${encodeURIComponent(file.name||'step_photo.png')}`,r=await fetch(url,{method:'POST',headers:{'Content-Type':file.type||'image/png'},body:file}),body=await r.json();if(!r.ok||body.ok===false)throw new Error(body.error||'操作照片上传失败');current=body.data;receivedAt=Date.now();message=`操作凭据已保存，共 ${(current.steps||[]).find(item=>item.step_key===step.step_key)?.photos?.length||0} 项`;tone='success'}catch(error){message=error.message||'操作照片上传失败';tone='error'}finally{busy=false;if(current&&!navigating)render(current);if(!navigating)status(message,tone)}}
async function confirmStep(stepKey){if(!current||busy)return;busy=true;let message='';render(current);try{const r=await fetch('/api/polling-work-orders/confirm',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({token,step_key:stepKey,expected_version:current.version})}),body=await r.json();if(!r.ok||body.ok===false)throw new Error(body.error||'确认失败');receivedAt=Date.now();const session=body.data.session;if(Number(session?.current_run_index||0)!==runIndex){goOverview();return}current=session;render(current)}catch(error){message=error.message||'确认失败'}finally{busy=false;if(message&&!navigating){if(current)render(current);status(message,'error')}}}
let rollbackPending=false;
async function rollbackPrevious(stepKey){
  if(!current||busy||rollbackPending||current.role!=='reviewer'||!current.can_rollback_previous)return;
  const version=current.version,modal=q('rollback-confirmation');
  if(typeof modal.showModal!=='function'){status('暂时无法打开回退确认，请重新加载后重试。','error');return;}
  rollbackPending=true;modal.returnValue='cancel';
  const approved=await new Promise(resolve=>{
    modal.addEventListener('close',()=>resolve(modal.returnValue==='rollback'),{once:true});
    modal.showModal();
  });
  rollbackPending=false;
  if(!approved||navigating)return;
  if(!current||busy||current.version!==version||current.role!=='reviewer'||!current.can_rollback_previous){
    status('工单状态已更新，请重新核对当前步骤。','error');return;
  }
  busy=true;let message='',tone='';render(current);
  try{
    const r=await fetch('/api/polling-work-orders/rollback',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({token,step_key:stepKey,expected_version:version})}),body=await r.json();
    if(!r.ok||body.ok===false)throw new Error(body.error||'回退失败');
    current=body.data;receivedAt=Date.now();message='已回退至上一步，请按步骤要求重新执行并确认。';tone='success';
  }catch(error){message=error.message||'回退失败';tone='error';}
  finally{busy=false;if(current&&!navigating)render(current);if(message&&!navigating)status(message,tone);}
}
q('back').onclick=leaveWorkOrder;if(!token)status('工单链接缺少令牌。','error');else if(!Number.isInteger(runIndex)||runIndex<1||runIndex>6)goOverview();else{load();timer=setInterval(load,3000);clock=setInterval(refreshCountdown,1000)}
</script></body></html>"""
