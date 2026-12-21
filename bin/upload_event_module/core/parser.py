import re
from ..utils import WHITESPACE_TRANSLATOR

# 通告类型常量

NOTICE_TYPE_WEIBAO = "维保通告"  # 维保通告
NOTICE_TYPE_BIANGENG = "变更通告"  # 变更通告
NOTICE_TYPE_TIAOZHENG = "设备调整"  # 设备调整
NOTICE_TYPE_SHIJIAN = "事件通告"  # 事件通告
NOTICE_TYPE_POWER = "上下电通告"  # 上下电通告
NOTICE_TYPE_POWER_UP = "上电通告"  # 上电通告
NOTICE_TYPE_POWER_DOWN = "下电通告"  # 下电通告
NOTICE_TYPE_POLLING_ALT = "设备轮巡"  # 设备轮巡
NOTICE_TYPE_OVERHAUL = "设备检修"  # 设备检修

# 支持的通告类型列表
SUPPORTED_NOTICE_TYPES = [
    NOTICE_TYPE_WEIBAO,
    NOTICE_TYPE_BIANGENG,
    NOTICE_TYPE_TIAOZHENG,
    NOTICE_TYPE_SHIJIAN,
    NOTICE_TYPE_POWER,
    NOTICE_TYPE_POWER_UP,
    NOTICE_TYPE_POWER_DOWN,
    NOTICE_TYPE_POLLING_ALT,
    NOTICE_TYPE_OVERHAUL,
]

SUPPORTED_NOTICE_MARKERS = tuple(f"【{notice_type}】" for notice_type in SUPPORTED_NOTICE_TYPES)

# 预编译正则表达式
PATTERN_STATUS = re.compile(r"状态[：:]\s*(.*?)(?:\s*[\n【]|$)", re.DOTALL)
PATTERN_TITLE = re.compile(r"【名称】(.*?)(?:【|$)", re.DOTALL)
PATTERN_TITLE_ALT = re.compile(r"【标题】(.*?)(?:【|$)", re.DOTALL)  # 事件通告使用【标题】
PATTERN_EVENT_TITLE = re.compile(r"【(?:告警描述|概述)】(.*?)(?:【|$)", re.DOTALL)
PATTERN_TIME = re.compile(r"【(?:时间|事件发生时间|发生时间)】(.*?)(?:【|$)", re.DOTALL)
PATTERN_LOCATION = re.compile(r"【位置】(.*?)(?:【|$)", re.DOTALL)
PATTERN_LEVEL = re.compile(r"【等级】(.*?)(?:【|$)", re.DOTALL)  # 变更通告特有
PATTERN_REASON = re.compile(
    r"【(?:原因|故障原因(?:（事件发生原因）)?|故障维修原因)】(.*?)(?:【|$)",
    re.DOTALL,
)


def _clean_section_value(value: str, *, single_line: bool = False) -> str:
    text = str(value or "").strip()
    if single_line:
        text = re.sub(r"\s+", " ", text)
    return re.sub(r"[;；]+$", "", text).strip()


def _extract_event_building_key(text: str, title: str) -> str:
    def _codes_from_text(value: str) -> list[str]:
        normalized = str(value or "").upper().replace("栋", "楼")
        matches: list[str] = []
        for item in re.findall(r"([A-EH])\s*楼", normalized):
            code = item.strip().upper()
            if code and code not in matches:
                matches.append(code)
        if "110" in normalized and "110" not in matches:
            matches.insert(0, "110")
        return matches

    matches = _codes_from_text(title)
    if matches:
        return ",".join(matches)
    matches = _codes_from_text(text)
    return ",".join(matches)


def strip_mentions_from_tail(content: str) -> str:
    """
    删除最后一行中第一个 @ 之后的内容（常用于去除 @人 提醒）。
    """
    if "@" not in content:
        return content
    lines = content.rstrip().splitlines()
    if not lines:
        return content
    last_line = lines[-1]
    at_index = last_line.find("@")
    if at_index == -1:
        return content
    trimmed_last = last_line[:at_index].rstrip()
    if trimmed_last:
        lines[-1] = trimmed_last
    else:
        lines = lines[:-1]
    return "\n".join(lines).strip()


def _prepare_notice_text(content: str) -> str:
    raw_content = str(content or "")
    if not raw_content:
        return ""
    cleaned = raw_content.lstrip("\ufeff \t\r\n")
    if not cleaned:
        return ""
    for marker in SUPPORTED_NOTICE_MARKERS:
        if cleaned.startswith(marker):
            return cleaned
    return ""


def extract_notice_info(content):
    """
    从文本中提取通告信息（支持维保通告、变更通告、设备调整）
    :param content: 文本内容
    :return: dict (notice_type, status, unique_key, title, content) or None
    """
    raw_content = _prepare_notice_text(content)
    if not raw_content:
        return None
    # 检测通告类型
    notice_type = None
    for nt in SUPPORTED_NOTICE_TYPES:
        marker = f"【{nt}】"
        if marker in raw_content:
            notice_type = nt
            break

    if not notice_type:
        return None

    # 提取状态
    status_match = PATTERN_STATUS.search(raw_content)
    status = status_match.group(1).strip() if status_match else ""
    if notice_type == NOTICE_TYPE_SHIJIAN:
        # Chat clients can leave formatting marks inside the copied status.
        header = re.sub(r"[\s\u200b-\u200f\u2060\ufeff]", "", status).rstrip("；;。")
        if header in {"更新", "结束"}:
            status = header

    # 提取名称/标题作为唯一标识（事件通告使用【标题】，其他使用【名称】）
    title_match = PATTERN_TITLE.search(raw_content)
    if not title_match:
        title_match = PATTERN_TITLE_ALT.search(raw_content)  # 尝试【标题】
    if not title_match and notice_type == NOTICE_TYPE_SHIJIAN:
        title_match = PATTERN_EVENT_TITLE.search(raw_content)
    if not title_match:
        return None
    title = _clean_section_value(title_match.group(1), single_line=True)

    # 提取时间构建唯一键
    time_match = PATTERN_TIME.search(raw_content)
    time_str = _clean_section_value(time_match.group(1)) if time_match else ""

    reason = ""
    reason_match = PATTERN_REASON.search(raw_content)
    if reason_match:
        reason = reason_match.group(1).replace("\n", " ").strip()

    # 提取来源（仅事件通告）
    source = ""
    if notice_type == NOTICE_TYPE_SHIJIAN:
        pattern_source = re.compile(r"【(?:来源|事件发现来源)】(.*?)(?:【|$)", re.DOTALL)
        source_match = pattern_source.search(raw_content)
        if source_match:
            source = _clean_section_value(source_match.group(1), single_line=True)

    # 提取等级。事件也需要等级参与身份匹配，避免同标题同时间的事件串绑。
    level = None
    if notice_type in {NOTICE_TYPE_BIANGENG, NOTICE_TYPE_SHIJIAN}:
        level_match = (
            re.search(r"【(?:等级|事件等级)】(.*?)(?:【|$)", raw_content, re.DOTALL)
            if notice_type == NOTICE_TYPE_SHIJIAN
            else PATTERN_LEVEL.search(raw_content)
        )
        raw_level = _clean_section_value(level_match.group(1), single_line=True) if level_match else ""
        if notice_type == NOTICE_TYPE_SHIJIAN and not raw_level:
            raw_level = title
        level_pattern = (
            r"(I3\s*[→>\-]\s*I2|I3\s*[→>\-]\s*I1|I3|I2|I1|E4|E3|E2|E1|E0)"
            if notice_type == NOTICE_TYPE_SHIJIAN
            else r"(E4|E3|E2|E1|E0|超低|极低|低|中|高)"
        )
        valid_level_match = re.search(
            level_pattern,
            raw_level.upper() if notice_type == NOTICE_TYPE_SHIJIAN else raw_level,
        )
        if valid_level_match:
            level = valid_level_match.group(1).strip()

    # 维保可能同名称同时间但原因不同，原因必须参与身份匹配。
    if notice_type == NOTICE_TYPE_SHIJIAN:
        building_key = _extract_event_building_key(raw_content, title)
        unique_key = f"{title}|{time_str}|{building_key}|{source}|{level or ''}"
    elif notice_type == NOTICE_TYPE_WEIBAO and reason:
        unique_key = f"{title}|{time_str}|{reason}"
    else:
        unique_key = f"{title}|{time_str}"

    cleaned_content = strip_mentions_from_tail(raw_content)

    return {
        "notice_type": notice_type,
        "status": status,
        "unique_key": unique_key,
        "title": title,
        "content": cleaned_content,
        "level": level,  # 新增：等级字段
        "source": source,  # 新增：来源字段
        "time_str": time_str,  # 新增：原始时间字符串
        "reason": reason,
    }


def clean_key(key):
    """清除 Key 中的空白字符，用于模糊匹配"""
    return key.translate(WHITESPACE_TRANSLATOR)


# 保留旧函数名作为别名，便于渐进式迁移
def extract_event_info(content):
    """兼容旧接口，内部调用新函数"""
    return extract_notice_info(content)


def is_notice_confirmed_ended(payload: dict) -> bool:
    """An unsent end draft is still an active notice on both clients."""
    if payload.get("_has_unuploaded_changes"):
        return False
    info = extract_notice_info(str(payload.get("text") or payload.get("content") or "")) or {}
    return str(payload.get("status") or "").strip() in {"结束", "已结束"} or info.get("status") == "结束"
