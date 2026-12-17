# -*- coding: utf-8 -*-
from dataclasses import dataclass
from datetime import datetime
import re
from typing import List, Optional, Sequence, Union

from ...core.parser import extract_event_info
from ...config import ALI_CONFIRMATION_FIELDS, STATUS_END
from ...time_parser import parse_single_datetime, parse_time_only


def notice_field_text(value) -> str:
    """Keep rich-text runs contiguous; ordinary strings are never parsed."""
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        for key in ("text", "name", "value"):
            if key in value:
                return notice_field_text(value[key])
        return ""
    if isinstance(value, (list, tuple)):
        rich_text = all(item is None or isinstance(item, dict) and "text" in item for item in value)
        return ("" if rich_text else "、").join(
            part for item in value if (part := notice_field_text(item))
        )
    return str(value)


@dataclass
class NoticePayload:
    """封装通告处理所需字段，便于在各处理器之间传递。"""

    text: str
    level: Optional[str] = None
    buildings: Optional[List[str]] = None
    specialty: Optional[str] = None
    event_source: Optional[str] = None
    file_tokens: Optional[List[str]] = None
    extra_file_tokens: Optional[List[str]] = None
    ali_confirmation_file_tokens: Optional[List[str]] = None
    existing_ali_confirmation_file_tokens: Optional[List[str]] = None
    response_time: Optional[str] = None
    occurrence_date: Optional[str] = None
    existing_file_tokens: Optional[List[str]] = None
    existing_extra_file_tokens: Optional[List[str]] = None
    existing_response_time: Optional[Union[str, List[dict], dict]] = None
    transfer_to_overhaul: Optional[bool] = None
    recover: Optional[bool] = None
    robot_group_choice: Optional[str] = None
    maintenance_cycle: Optional[str] = None
    execution_party: Optional[str] = None
    involves_change: Optional[bool] = None
    polling_work_order_required: Optional[bool] = None
    polling_operator_name: Optional[str] = None
    polling_reviewer_name: Optional[str] = None
    operation_id: Optional[str] = None
    dingtalk_robot_ids: Optional[List[str]] = None


class BaseNoticeHandler:
    """各通告类型处理器的基类，负责构建创建/更新所需字段。"""

    # 子类通过 notice_types 声明可处理的通告类型
    notice_types: Sequence[str] = tuple()
    # 对应 config 中的表格 ID 属性名
    table_id_attr: str = ""

    def __init__(self, notice_type: Optional[str] = None):
        self.notice_type = notice_type or (
            self.notice_types[0] if self.notice_types else ""
        )

    @classmethod
    def matches(cls, notice_type: str) -> bool:
        return notice_type in cls.notice_types

    def get_table_id(self, cfg) -> str:
        if self.table_id_attr and hasattr(cfg, self.table_id_attr):
            return getattr(cfg, self.table_id_attr) or ""
        return cfg.get_table_id(self.notice_type)

    def build_create_fields(self, payload: NoticePayload) -> dict:
        raise NotImplementedError

    def build_update_fields(self, payload: NoticePayload) -> dict:
        raise NotImplementedError

    def is_end_state(self, payload: NoticePayload) -> bool:
        text = payload.text or ""
        info = extract_event_info(text) or {}
        if str(info.get("status") or "").strip() == STATUS_END:
            return True
        first_line = (text.splitlines() or [""])[0]
        match = re.search(r"状态\s*[:：]\s*([^；;，,\s]+)", first_line)
        return bool(match and match.group(1).strip() == STATUS_END)

    def merge_tokens(
        self,
        existing_tokens: Optional[List[str]],
        new_tokens: Optional[List[str]],
    ) -> List[str]:
        tokens: List[str] = []
        if existing_tokens:
            tokens.extend(existing_tokens)
        if new_tokens:
            tokens.extend(new_tokens)
        return tokens

    def add_ali_confirmation(self, fields: dict, payload: NoticePayload) -> None:
        if not payload.ali_confirmation_file_tokens:
            return
        tokens = self.merge_tokens(
            payload.existing_ali_confirmation_file_tokens, payload.ali_confirmation_file_tokens
        )
        fields[ALI_CONFIRMATION_FIELDS["ali_confirmation_snapshot"]] = [
            {"file_token": token} for token in dict.fromkeys(tokens)
        ]
        fields[ALI_CONFIRMATION_FIELDS["h_confirmation"]] = False

    def send_group_robot_message(
        self,
        title: str,
        content: str,
        notice_type: str,
        level: str,
        *,
        message_uuid: str = "",
    ):
        from ..robot_webhook import send_robot_title_and_content

        return send_robot_title_and_content(
            title,
            content,
            notice_type,
            level,
            message_uuid=message_uuid,
        )

    def build_robot_message(self, payload: NoticePayload):
        info = extract_event_info(payload.text or "")
        status = info.get("status", "") if info else ""
        notice_type = info.get("notice_type", self.notice_type) if info else self.notice_type
        level = self._detect_i_level(payload.text or "")
        payload_level = (payload.level or "").upper()
        if re.fullmatch(r"I[123]", payload_level):
            level = payload_level

        buildings = payload.buildings or []
        if isinstance(buildings, (list, tuple)):
            building_text = "、".join([str(item) for item in buildings if item])
        else:
            building_text = str(buildings) if buildings else ""

        title_parts = [part for part in [building_text, status] if part]
        title = " ".join(title_parts) if title_parts else ""
        content = (payload.text or "").strip()
        return title, content, notice_type, level

    def _detect_i_level(self, text: str) -> str:
        match = re.search(r"I[23]", text, re.IGNORECASE)
        if not match:
            return ""
        return match.group(0).upper()

    def _strip_status_line(self, text: str) -> str:
        lines = text.splitlines()
        cleaned = []
        removed = False
        status_pattern = re.compile(r"状态\s*[:：]")
        for line in lines:
            if not removed and status_pattern.search(line):
                removed = True
                continue
            cleaned.append(line)
        return "\n".join(cleaned).strip()

    def normalize_buildings(self, buildings: Optional[List[str]], allow_multi: bool = False):
        """
        楼栋字段兼容单选/多选：
        - 默认返回单个字符串（即使传入多个值也取第一个）
        - allow_multi=True 时：1 个值用字符串，多值用列表
        """
        if not buildings:
            return None
        if not allow_multi:
            return buildings[0]
        if len(buildings) == 1:
            return buildings[0]
        return buildings

    def _normalize_response_text(self, response_time: Union[str, List[dict], dict, None]) -> str:
        if isinstance(response_time, list):
            return "".join(notice_field_text(seg) for seg in response_time)
        if isinstance(response_time, (dict, str)):
            return notice_field_text(response_time)
        return ""

    def _parse_response_datetime(
        self, response_time: str, base_dt: datetime | None = None
    ) -> datetime | None:
        if not response_time:
            return None
        parsed_dt = parse_single_datetime(response_time)
        if parsed_dt:
            return parsed_dt
        time_parts = parse_time_only(response_time)
        if not time_parts:
            return None
        hour, minute, sec = time_parts
        base_date = base_dt.date() if base_dt else datetime.now().date()
        try:
            return datetime(
                base_date.year,
                base_date.month,
                base_date.day,
                hour,
                minute,
                sec,
            )
        except ValueError:
            return None
