"""Canonical title prefix shared by the web portal and clipboard assistant."""

import re

from ..building_normalizer import extract_building_codes
from .parser import NOTICE_TYPE_SHIJIAN, PATTERN_TITLE, PATTERN_TITLE_ALT


NOTICE_SITE_PREFIX = "EA118_C01机房"
NOTICE_BUILDING_FIELDS = ("楼栋", "机楼", "所属楼栋", "楼栋-L", "机楼-L",
    "所属数据中心/楼栋-使用", "所属数据中心/楼栋-使用-L", "涉及楼栋", "涉及楼栋-L")
LEGACY_NOTICE_SITE_PATTERN = (
    r"^EA118\s*(?:[_\-－—]?\s*C01\s*)?(?:机房|数据中心)"
    r"|^EA118(?=[-－—]?110(?:KV|站|楼)|[A-EH]{1,6}(?:楼|栋)|园区)[-－—]?"
)
_LEGACY_NOTICE_SITE = re.compile(LEGACY_NOTICE_SITE_PATTERN, re.I)
_SITE_TOKEN = (
    r"EA118(?:\s*(?:[_\-－—]?\s*C01\s*)?[_\-－—]?\s*(?:南通机房|机房|数据中心)"
    r"|[-－—]?(?=110(?:KV|站|楼)|[A-EH]{1,6}(?:楼|栋)|园区))"
)
# Some saved titles already have a canonical prefix before the original site name.
SCOPED_NOTICE_SITE_PATTERN = rf"^{_SITE_TOKEN}(?:\s*{_SITE_TOKEN})*"
_SCOPED_SITE = re.compile(SCOPED_NOTICE_SITE_PATTERN, re.I)
_SITE = re.compile(r"^EA118\s*(?:[_\-－—]?\s*C01\s*)?(?:机房|数据中心|园区)?\s*[-－—]?\s*", re.I)
_BUILDING = r"(?:110(?:KV阿里中天变|站|楼)|[A-EH]{1,6}(?:楼|栋))"
_BUILDINGS = re.compile(rf"^({_BUILDING}(?:\s*[,、，/及和与+]\s*{_BUILDING})*)", re.I)


def split_notice_title(value: object) -> tuple[str, list[str]]:
    """Read known legacy spellings without changing the business name."""
    title = str(value or "").strip()
    scoped = _SCOPED_SITE.match(title)
    legacy = _SITE.match(title)
    if scoped and (not legacy or scoped.end() > legacy.end()):
        title = title[scoped.end():].lstrip(" \t　-－—")
    elif legacy:
        title = title[legacy.end():]
    match = _BUILDINGS.match(title)
    if not match:
        return title, []
    return title[match.end():].lstrip(" \t　:：-－—"), extract_building_codes(match.group(1))


def notice_title_prefix(buildings: object = None) -> str:
    """Use only the selected scope. A campus or station is never a letter building."""
    values = buildings if isinstance(buildings, (list, tuple, set)) else [buildings]
    codes = extract_building_codes(values)
    campus = any("园区" in str(value) or str(value).upper() in {"ALL", "CAMPUS"} for value in values)
    if not campus and len(codes) == 1 and codes[0] != "110":
        return NOTICE_SITE_PREFIX + codes[0] + "楼"
    return NOTICE_SITE_PREFIX


_SCOPE_JOIN = r"\s*(?:以及|[,，、/／+＋&＆和及与至到~～\-－—→])\s*"
_SCOPE_TOKEN = rf"(?:(?:[A-Z]|[A-EH]{{2,6}}|[A-EH](?:{_SCOPE_JOIN}[A-EH])+)(?:楼|栋)|110(?:KV|站|楼)|园区)"
TITLE_BUILDING_PATTERN = rf"^[\s:：\-－—]*({_SCOPE_TOKEN})"
_TITLE_BUILDING = re.compile(TITLE_BUILDING_PATTERN, re.I)
TITLE_SCOPE_CONTINUATION = rf"^{_SCOPE_JOIN}({_SCOPE_TOKEN})"
_TITLE_SCOPE_CONTINUATION = re.compile(TITLE_SCOPE_CONTINUATION, re.I)


def record_notice_buildings(record: dict) -> object:
    return (record.get("building_codes") or record.get("buildings")
            or record.get("building") or record.get("building_code"))


def canonical_notice_title(value: object, buildings: object = None) -> str:
    title = str(value or "").strip()
    if not title:
        return ""
    # Keep the unscoped Qt clipboard identity compatible with existing records.
    site = _LEGACY_NOTICE_SITE if buildings is None else _SCOPED_SITE
    body = site.sub("", title, count=1)
    prefix = notice_title_prefix(buildings)
    if prefix != NOTICE_SITE_PREFIX:
        body = body.lstrip()
        stated = _TITLE_BUILDING.match(body)
        if not stated:
            return prefix + body
        if stated[1].upper() in {prefix[-2:], prefix[-2] + "栋"}:
            return prefix + body[stated.end():]
    return NOTICE_SITE_PREFIX + body


def validated_notice_title(value: object, buildings: object) -> str:
    prefix = notice_title_prefix(buildings)
    title = canonical_notice_title(value, buildings)
    if not title or title == prefix:
        raise ValueError("请在通告名称前缀后填写具体事项。")
    if not title.startswith(prefix):
        raise ValueError(f"通告名称与所选楼栋不符，应以「{prefix}」开头。")
    if prefix != NOTICE_SITE_PREFIX:
        suffix = title[len(prefix):]
        while extra := _TITLE_SCOPE_CONTINUATION.match(suffix):
            if extra[1].upper().replace("栋", "楼") != prefix[-2:]:
                raise ValueError(f"通告名称列出了多个楼栋，当前仅选择「{prefix[-2:]}」。")
            suffix = suffix[extra.end():]
    return title


def canonical_notice_text(text: str, notice_type: str, buildings: object = None) -> str:
    if notice_type == NOTICE_TYPE_SHIJIAN:
        return text
    match = PATTERN_TITLE.search(text or "") or PATTERN_TITLE_ALT.search(text or "")
    if not match or not match.group(1).strip():
        raise ValueError("通告缺少名称或标题。")
    original = match.group(1).strip()
    canonical = validated_notice_title(original, () if notice_type == "变更通告" and buildings is None else buildings)
    start, end = match.span(1)
    section = text[start:end]
    leading = len(section) - len(section.lstrip())
    return text[:start+leading] + canonical + text[start+leading+len(original):]
