"""Canonical title prefix shared by the web portal and clipboard assistant."""

import re

from ..building_normalizer import extract_building_codes
from .parser import NOTICE_TYPE_SHIJIAN, PATTERN_TITLE, PATTERN_TITLE_ALT


NOTICE_SITE_PREFIX = "EA118_C01机房"
LEGACY_NOTICE_SITE_PATTERN = (
    r"^EA118\s*(?:[_\-－—]?\s*C01\s*)?(?:机房|数据中心)"
    r"|^EA118(?=[-－—]?110(?:KV|站|楼)|[A-EH]{1,6}(?:楼|栋)|园区)[-－—]?"
)
_LEGACY_NOTICE_SITE = re.compile(LEGACY_NOTICE_SITE_PATTERN, re.I)
_SITE = re.compile(r"^EA118\s*(?:[_\-－—]?\s*C01\s*)?(?:机房|数据中心|园区)?\s*[-－—]?\s*", re.I)
_BUILDING = r"(?:110(?:KV阿里中天变|站|楼)|[A-EH]{1,6}(?:楼|栋))"
_BUILDINGS = re.compile(rf"^({_BUILDING}(?:\s*[,、，/及和与+]\s*{_BUILDING})*)", re.I)


def split_notice_title(value: object) -> tuple[str, list[str]]:
    """Read known legacy spellings without changing the business name."""
    title = str(value or "").strip()
    title = _SITE.sub("", title, count=1)
    match = _BUILDINGS.match(title)
    if not match:
        return title, []
    return title[match.end():].lstrip(" \t　:：-－—"), extract_building_codes(match.group(1))


def canonical_notice_title(value: object) -> str:
    title = str(value or "").strip()
    if not title or title.startswith(NOTICE_SITE_PREFIX):
        return title
    return NOTICE_SITE_PREFIX + _LEGACY_NOTICE_SITE.sub("", title, count=1)


def canonical_notice_text(text: str, notice_type: str) -> str:
    if not text or notice_type == NOTICE_TYPE_SHIJIAN:
        return text
    match = PATTERN_TITLE.search(text) or PATTERN_TITLE_ALT.search(text)
    if not match or not match.group(1).strip():
        return text
    original = match.group(1).strip()
    canonical = canonical_notice_title(original)
    start, end = match.span(1)
    section = text[start:end]
    leading = len(section) - len(section.lstrip())
    return text[:start+leading] + canonical + text[start+leading+len(original):]
