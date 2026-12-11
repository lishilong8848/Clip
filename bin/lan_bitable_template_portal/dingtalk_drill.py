"""The drill-only contract from the DingTalk migration package."""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from io import BytesIO
import math
import re
from zipfile import ZipFile

from openpyxl import load_workbook

SOURCE = "https://alidocs.dingtalk.com/i/nodes/Obva6QBXJwxNZoMOC6PoBlga8n4qY5Pr?iframeQuery=utm_source%3Dportal%26utm_medium%3Dportal_recent"
WIKI = "ZCpbwOiP7iuBKlkBk66cBcCAnpe"
TABLE = "tblbifM2EJF6M8AO"
TARGET = f"https://vnet.feishu.cn/wiki/{WIKI}?table={TABLE}&view=vewrFN1DIR"
SHEET = "演练问题"
KEY = "问题编码"
MAPPING = {"楼栋": "演练机楼", "专业": "专业", "演练时间": "演练日期",
           "演练&问题内容描述": "风险&问题内容描述（阿里侧）", "演练得分": "阿里打分"}
MAX_BYTES = 16 * 1024 * 1024
CHINA = timezone(timedelta(hours=8))


def read_export(content):
    if not content or len(content) > MAX_BYTES:
        raise ValueError("请选择 16 MiB 以内的 Excel 导出文件。")
    try:
        with ZipFile(BytesIO(content)) as archive:
            entries = archive.infolist()
            if len(entries) > 4096 or sum(i.file_size for i in entries) > 64 * 1024 * 1024:
                raise ValueError("Excel 解压内容过大。")
        book = load_workbook(BytesIO(content), read_only=True, keep_links=False)
    except Exception:
        raise ValueError("无法读取 Excel，请从指定钉钉文档导出 .xlsx（不含附件）。") from None
    try:
        if SHEET not in book.sheetnames:
            raise ValueError("缺少工作表「演练问题」。")
        sheet = book[SHEET]
        sheet.reset_dimensions()
        rows = sheet.iter_rows()
        headers = [str(c.value or "").strip() for c in next(rows, ())]
        if len(headers) > 256:
            raise ValueError("演练问题表头超过 256 列。")
        columns = {}
        for name in MAPPING:
            if name == "演练得分" and name not in headers:
                continue
            if headers.count(name) != 1:
                raise ValueError(f"第一行缺少或重复出现表头「{name}」。")
            columns[name] = headers.index(name)
        result = []
        for number, cells in enumerate(rows, 2):
            if number > 5001:
                raise ValueError("单次预览最多支持 5000 行。")
            row = {}
            for name, index in columns.items():
                if index >= len(cells):
                    continue
                cell = cells[index]
                if cell.data_type in {"f", "e"}:
                    raise ValueError(f"第 {number} 行「{name}」为公式或错误值，请核对导出文件。")
                if cell.value is not None and cell.value != "":
                    row[name] = cell.value
            if row:
                result.append((number, row))
        if not result:
            raise ValueError("工作表没有可预览的数据行。")
        return result
    finally:
        book.close()


def building(value):
    value = str(value if value is not None else "").strip()
    if re.fullmatch("[a-zA-Z]", value):
        return value.upper() + "楼"
    return {"园区级": "园区", "110": "110站"}.get(value, value)


def in_scope(label, scopes):
    code = {"园区": "CAMPUS", "110站": "110"}.get(label, label.removesuffix("楼"))
    return "ALL" in scopes or code in scopes


def drill_date(value):
    if isinstance(value, datetime):
        return value.astimezone(CHINA) if value.tzinfo else value.replace(tzinfo=CHINA)
    if isinstance(value, date):
        return datetime.combine(value, time(), CHINA)
    if type(value) in (int, float):
        return datetime.fromtimestamp(value / 1000 if value > 10_000_000_000 else value, CHINA)
    try:
        text = re.sub(
            r"^(\d{4})[/.](\d{1,2})(?:[/.](\d{1,2}))?(?=$|[ T])",
            lambda match: f"{int(match[1]):04d}-{int(match[2]):02d}-{int(match[3] or 1):02d}",
            str(value).strip(),
        )
        if re.fullmatch(r"\d{4}-\d{2}", text):
            text += "-01"
        return drill_date(datetime.fromisoformat(text))
    except ValueError:
        raise ValueError("演练时间缺失或无效") from None


def key_text(value):
    if isinstance(value, list):
        return "".join(key_text(part) for part in value)
    if isinstance(value, dict):
        return key_text(value.get("text", value.get("value")))
    return "" if value is None else str(value)


def empty(value):
    return value is None or value == "" or value == [] or value == {}


def validate_schema(fields):
    expected = {KEY: 20, "演练机楼": 3, "专业": 3, "风险等级": 3,
                "演练日期": 5, "风险&问题内容描述（阿里侧）": 1, "阿里打分": 2}
    result = {}
    for name, kind in expected.items():
        matches = [f for f in fields if f.get("field_name") == name]
        if len(matches) != 1 or matches[0].get("type") != kind:
            raise ValueError(f"飞书字段「{name}」缺失或类型不兼容。请核对目标表。")
        result[name] = matches[0]
    return result


def typed(value, field):
    kind = field["type"]
    if kind == 5:
        return int(drill_date(value).timestamp() * 1000)
    if kind == 2:
        try:
            number = float(str(value).replace(",", ""))
            if not math.isfinite(number) or isinstance(value, bool):
                raise ValueError
        except (ValueError, TypeError):
            raise ValueError(f"「{field['field_name']}」需要有效数字") from None
        return int(number) if number.is_integer() else number
    text = str(value).strip()
    if kind == 3:
        options = {o["name"] for o in (field.get("property") or {}).get("options", [])}
        if text not in options:
            raise ValueError(f"「{field['field_name']}」未匹配到已有选项")
        return text
    return str(value)


def target_index(records):
    index = defaultdict(list)
    for record in records:
        if not re.fullmatch(r"rec[A-Za-z0-9]+", str(record.get("record_id", ""))) or not isinstance(record.get("fields"), dict):
            raise ValueError("飞书记录不完整，无法核对问题编码。")
        key = key_text(record["fields"].get(KEY)).strip()
        if key:
            index[key].append(record)
    return index


def plan(source, schema, index, scopes):
    grouped = defaultdict(list)
    output = []
    for number, row in source:
        label = building(row.get("楼栋"))
        if not in_scope(label, scopes):
            continue
        item = {"row": number, "key": "", "building": label, "fields": {}}
        try:
            major = str(row.get("专业") or "").strip()
            if not label or not major:
                raise ValueError("楼栋或专业为空")
            day = drill_date(row.get("演练时间"))
            item["key"] = f"WT-{label}-{major}-{day:%Y/%m/%d}"
            raw = {target: row[name] for name, target in MAPPING.items() if name in row}
            raw.update({"风险等级": "低", "演练机楼": label, "专业": major})
            item["fields"] = {name: typed(value, schema[name]) for name, value in raw.items()}
        except (ValueError, OverflowError, OSError) as exc:
            item.update(action="conflict", reason=str(exc))
        if item["key"]:
            grouped[item["key"]].append(item)
        output.append(item)
    for key, items in grouped.items():
        targets = index.get(key, [])
        differing = any(i.get("reason") or i["fields"] != items[0]["fields"] for i in items)
        for pos, item in enumerate(items):
            if len(items) > 1 and differing:
                item.update(action="conflict", reason="源表同一问题编码对应不同数据")
            elif len(targets) > 1:
                item.update(action="conflict", reason="飞书有多条相同问题编码")
            elif item.get("reason"):
                continue
            elif pos:
                item.update(action="skip", reason="相同源行已合并")
            elif not targets:
                item["action"] = "create"
            else:
                record = targets[0]
                fields = record["fields"]
                item["record"] = record["record_id"]
                item["preserved"] = [n for n in item["fields"] if not empty(fields.get(n))]
                item["fields"] = {n: v for n, v in item["fields"].items() if empty(fields.get(n))}
                item["action"] = "fill" if item["fields"] else "skip"
                item["reason"] = "仅补空字段" if item["fields"] else "已有记录无需补空"
    return output
