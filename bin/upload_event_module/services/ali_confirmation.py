"""Determine which notices use the Ali confirmation screenshot workflow."""

import re

from ..config import ALI_CONFIRMATION_TYPES
from ..core.parser import NOTICE_TYPE_WEIBAO
from .handlers.base import notice_field_text


MAINTENANCE_ALI_SCOPE_ERROR = "维保通告同时包含「水质维护」和「非计划性」时，才需上传阿里确认截图。"
_MAINTENANCE_TEXT_FIELDS = {
    "title": "名称",
    "content": "内容",
    "reason": "原因",
    "impact": "影响",
    "progress": "进度",
    "location": "位置",
}
_SECTIONS = re.compile(r"【(名称|标题|内容|原因|影响|进度|位置)】([^【]*)")
_SECTION_KEYS = {label: key for key, label in _MAINTENANCE_TEXT_FIELDS.items()}
_SECTION_KEYS["标题"] = "title"


def _maintenance_text_fields(fields):
    if not fields:
        return {}
    result = {}
    for key, label in _MAINTENANCE_TEXT_FIELDS.items():
        aliases = (label, key, "name") if key == "title" else (label, key)
        for alias in aliases:
            if alias in fields:
                result[key] = notice_field_text(fields[alias])
                break
    # Qt submits the clipboard notice as text. Use the same named sections
    # that are stored in the target record.
    sections = {}
    for label, text in _SECTIONS.findall(str(fields.get("text") or "")):
        sections.setdefault(_SECTION_KEYS[label], text.strip())
    return {key: value for key, value in {**result, **sections}.items() if value.strip()}


def requires_ali_confirmation(notice_type, fields=None, *, previous_fields=None):
    if notice_type not in ALI_CONFIRMATION_TYPES.values():
        return False
    if notice_type != NOTICE_TYPE_WEIBAO:
        return True
    previous = _maintenance_text_fields(previous_fields)
    current = {**previous, **_maintenance_text_fields(fields)}

    def matches(values):
        text = "\n".join(values.values())
        return "水质维护" in text and "非计划性" in text

    return matches(previous) or matches(current)


def ali_confirmation_end_error(notice_type):
    return f"结束{notice_type}前必须上传至少一张阿里确认截图，现场照片不能代替。"
