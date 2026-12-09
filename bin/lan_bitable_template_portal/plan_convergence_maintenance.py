# -*- coding: utf-8 -*-
"""Match local ongoing notices against alarm blocks without reading Feishu."""
import re
import time
import datetime as dt
import unicodedata
from difflib import SequenceMatcher
from upload_event_module.building_normalizer import extract_building_codes
from upload_event_module.core.notice_titles import split_notice_title
from upload_event_module.core.parser import is_notice_confirmed_ended
from .workbench_calendar import timestamp

# 房间号: A-120 / C-241 / A178 / B-077 等。
# lookbehind 排除 EA118 中误提取的 A118(E 为字母前缀);lookahead 排除 A-1201 四位数截断
ROOM_RE = re.compile(r"(?<![A-Za-z0-9])[ABCDEH]-?\d{3}(?![0-9])", re.IGNORECASE)
# 楼栋: 「A楼」/「南通A楼」/「C楼」等（字母+楼）
BUILDING_RE = re.compile(r"([A-Z])\s*楼", re.IGNORECASE)
STATION_RE = re.compile(r"(?<!\d)110\s*(?:站|KV)", re.IGNORECASE)
# 设备关键词: 英文字母开头的词段(HUM-01 / EA118 / ADD-001 等)
DEV_WORD_RE = re.compile(r"[A-Za-z][A-Za-z0-9_-]{1,}")
NUMBERED_DEVICE = re.compile(r"(?:[A-EH]-?\d{3}-)?[A-Z][A-Z0-9]+(?:[-_][A-Z0-9]+)*[-_]\d{1,4}[A-Z]?", re.I)
ABBREVIATED_DEVICE_RANGE = re.compile(r"[A-Z][A-Z0-9_-]*[-_]\d{1,4}\s*[/~～至]\s*\d{1,4}(?![A-Z0-9-])", re.I)
GENERIC_OPERATION_WORDS = re.compile(r"日常|例行|定期|周期性?|日度|月度|季度|年度|设备|系统|维保|维护|保养|巡检|检查|告警|屏蔽|计划")
NOTICE_TYPES = {
    'repair': {'设备检修', '检修通告'}, 'change': {'变更通告'}, 'maintenance': {'维保通告', '维护通告'},
}
NOTICE_LABELS = {'repair': '检修通告', 'change': '变更通告', 'maintenance': '维保通告'}

def _as_text(v):
    """Text 字段[{text:..}]/SingleSelect 字符串/MultiSelect 列表 → 纯文本。"""
    if v is None:
        return ""
    if isinstance(v, str):
        return v
    if isinstance(v, list):
        return "".join(
            seg.get("text", "") if isinstance(seg, dict) else str(seg) for seg in v
        )
    if isinstance(v, dict):
        return v.get("text") or v.get("name") or str(v)
    return str(v)


def _as_time(v):
    """毫秒(或秒)时间戳 → 'YYYY-MM-DD HH:MM'。"""
    if not v:
        return ""
    try:
        n = float(v)
        sec = n / 1000.0 if n > 10 ** 12 else n
        return dt.datetime.fromtimestamp(sec, dt.timezone(dt.timedelta(hours=8))).strftime('%Y-%m-%d %H:%M')
    except Exception:
        return str(v)


def maintenance_notice_draft(item):
    raw = item.get('text') or item.get('content')
    if not isinstance(raw, str) or not re.match(r'\s*【(?:维保|维护)通告】', raw):
        return item
    from .workbench_lite import parse_pasted_notice_to_draft
    _, _, draft = parse_pasted_notice_to_draft(raw, fallback_work_type='maintenance')
    return {**draft, **{key: value for key, value in item.items()
                         if value not in (None, '', []) and (key != 'content' or value != raw)}}


def ongoing_records(items, work_type='repair'):
    """Normalize the portal's shared local projection without querying remote records.

    ``work_type='repair'`` keeps the original 检修 normalization.
    Change and maintenance notices use the same output shape and local source.
    """
    out = []
    for item in items:
        if item.get('work_type') != work_type and item.get('notice_type') not in NOTICE_TYPES[work_type]:
            continue
        if is_notice_confirmed_ended(item):
            continue
        if work_type == 'maintenance':
            item = maintenance_notice_draft(item)
        fields = {}
        for key in ('raw_fields', 'fields', 'display_fields'):
            if isinstance(item.get(key), dict):
                fields.update(item[key])

        def value(key, *names):
            direct = _as_text(item.get(key)).strip()
            return direct or next((_as_text(fields[name]).strip() for name in names if fields.get(name)), '')

        record_id = value('target_record_id') or value('record_id') or value('active_item_id') or value('source_record_id')
        if work_type == 'maintenance' and item.get('_is_placeholder_record') and not value('target_record_id'):
            continue
        if not record_id:
            raise ValueError('本地%s缺少记录标识，请刷新当前程序的通告列表' % NOTICE_LABELS[work_type])
        if work_type == 'change':
            rec = {
                'record_id': record_id,
                'name': value('title', '名称（标题）', '名称', '标题'),
                'status': value('status', '当前状态', '变更状态'),
                'location': value('location', '位置', '地点'),
                'device': value('device') or value('change_device', '变更设备', '设备'),
                'fault': value('content') or value('change_content', '变更内容', '内容', '变更范围'),
                'building': value('building', '楼栋') or '、'.join(
                    f'{code}楼' if code in {'A', 'B', 'C', 'D', 'E', 'H'} else str(code)
                    for code in item.get('building_codes') or []),
                'major': value('specialty', '专业'),
                'fault_time': _as_time(value('change_time', '变更时间', '变更发生时间')),
                'start_time': _as_time(value('started_at', '实际开始时间') or value('actual_start_time')),
                'end_time': _as_time(value('actual_end_time', '实际结束时间')),
            }
        elif work_type == 'maintenance':
            rec = {
                'record_id': record_id,
                'name': value('title', '名称（标题）', '名称', '标题', '维护总项'),
                'status': value('status', '当前状态', '进度'),
                'location': value('location', '位置', '地点'),
                'device': value('device', '设备编号', '维护设备', '维保设备'),
                'fault': value('content', '内容', '维护内容', '维保内容'),
                'building': '、'.join(f'{code}楼' if code != '110' else '110站'
                                     for code in extract_building_codes(item.get('building_codes')))
                or value('building', '楼栋'),
                'major': value('specialty', '专业', '专业类别'),
                'fault_time': '',
                'start_time': value('start_time', '计划开始维护时间', '计划开始时间')
                or value('started_at', '实际开始时间') or value('actual_start_time'),
                'end_time': value('end_time', '计划结束维护时间', '计划结束时间'),
            }
            if not rec['device']:
                rec['device'] = '、'.join(sorted(_numbered_devices(rec['name'], rec['fault'])))
        else:
            rec = {
                'record_id': record_id,
                'name': value('title', '名称（标题）', '名称', '标题'),
                'status': value('status', '检修状态'),
                'location': value('location', '位置', '地点'),
                'device': value('repair_device', '维修设备'),
                'fault': value('repair_fault', '维修故障') or value('symptom', '故障现象'),
                'building': value('building', '楼栋') or '、'.join(
                    f'{code}楼' if code in {'A', 'B', 'C', 'D', 'E', 'H'} else str(code)
                    for code in item.get('building_codes') or []),
                'major': value('specialty', '专业'),
                'fault_time': _as_time(value('fault_time', '发生故障时间', '发现故障时间')),
                'start_time': _as_time(value('started_at', '实际开始时间') or value('actual_start_time')),
                'end_time': _as_time(value('actual_end_time', '实际结束时间')),
            }
        hay = " ".join([rec["location"], rec["name"], rec["device"]])
        rec["rooms"] = sorted(set(x.upper() for x in ROOM_RE.findall(hay)))
        out.append(rec)
    return out


def _time_window(start, end):
    def read(value):
        text = str(value or '').strip()
        if text.isdecimal():
            return timestamp(int(text))
        return timestamp(text.replace('/', '-')) if ':' in text else None

    first, last = read(start), read(end)
    return (first, last) if first and last and first < last else None


def maintenance_scope_and_window(record):
    buildings = set(extract_building_codes(record['building']))
    window = _time_window(record['start_time'], record['end_time'])
    return (buildings, window) if len(buildings) == 1 and window else None


def _numbered_devices(*values):
    return {word.upper() for text in values for word in DEV_WORD_RE.findall(text)
            if NUMBERED_DEVICE.fullmatch(word) and word.upper() not in {'EA118_C01', 'EA118'}}


def _instance_names(detail_rows):
    names = []
    for row in detail_rows:
        raw = row.get('instances') or row.get('instanceNames')
        if isinstance(raw, list):
            names.extend(_as_text(value.get('instanceName') or value.get('name') or value.get('text'))
                         if isinstance(value, dict) else _as_text(value) for value in raw)
        else:
            names.append(_as_text(raw))
    return names


def _operation_key(text):
    name, _ = split_notice_title(unicodedata.normalize('NFKC', text).strip().removeprefix('南通'))
    key = ''.join(char for char in name.casefold() if char.isalnum())
    return key.removesuffix('通告').removesuffix('告警屏蔽').removesuffix('屏蔽')


def _confirmed_operation_name(name, reason):
    """A short screening name needs independent support from its recorded reason."""
    key = _operation_key(name)
    if len(GENERIC_OPERATION_WORDS.sub('', key)) >= 4 and key == _operation_key(reason):
        return key
    return ''


def match_maintenance_notices(records, blocks, details):
    """Match configured devices, or suggest a named record for manual review."""
    candidates = []
    for block in blocks:
        block_id = str(block.get('blockId') or block.get('id') or '')
        if not block_id:
            continue
        detail = details.get(block_id) or {}
        detail_rows = [row for row in detail.get('alarmBlockDetailResultList') or [] if isinstance(row, dict)]
        name = _as_text(block.get('blockName'))
        spaces = [_as_text(row.get('spaceModel') or row.get('spaceModelName')) for row in detail_rows]
        instances = _instance_names(detail_rows)
        resource_buildings = _extract_building_letters(*spaces) | (set(extract_building_codes(spaces)) - {'110'})
        if STATION_RE.search(' '.join(spaces)):
            resource_buildings.add('110')
        buildings = _extract_building_letters(name, *instances) | resource_buildings
        buildings.update(extract_building_codes(block.get('building') or block.get('buildingCode')))
        if STATION_RE.search(name):
            buildings.add('110')
        start = block.get('startTime') or block.get('start_time') or block.get('beginTime') or detail.get('startTime')
        end = block.get('endTime') or block.get('end_time') or detail.get('endTime')
        window = _time_window(start, end)
        if len(buildings) != 1 or not window:
            continue
        hit = {'blockId': block_id, 'blockName': name, 'startTime': _as_time(start), 'endTime': _as_time(end)}
        reason = _as_text(detail.get('blockReason') or block.get('blockReason'))
        operation = _confirmed_operation_name(name, reason) if resource_buildings == buildings else ''
        candidates.append((buildings, window, _numbered_devices(*instances), operation, hit))

    results, inspected = [], set()
    for record in records:
        if excluded_buildings(record):
            results.append(dict(record, hits=[], check_status='skipped', check_error='D/E楼不参与计划收敛匹配'))
            continue
        context = maintenance_scope_and_window(record)
        if context is None:
            results.append(dict(record, hits=[], check_status='needs_review',
                                check_error='缺少可核验的单一楼栋或维护时段，请按屏蔽 ID 人工核对。'))
            continue
        buildings, window = context
        notice_texts = (record['device'], record['name'], record['fault'])
        requested = _numbered_devices(*notice_texts)
        abbreviated = any(ABBREVIATED_DEVICE_RANGE.search(text) for text in notice_texts)
        title_key = _operation_key(record['name'])
        hits, manual, recommended = [], [], []
        for block_buildings, (start, end), covered, operation, hit in candidates:
            if block_buildings != buildings or start >= window[1] or end <= window[0]:
                continue
            inspected.add(hit['blockId'])
            if requested and requested <= covered:
                hits.append(dict(hit, reason='同楼栋 · 时段重叠 · 设备编号 ' + '、'.join(sorted(requested))))
            else:
                candidate = dict(hit, reason='同楼栋 · 时段重叠')
                manual.append(candidate)
                if (not requested and operation and title_key.endswith(operation)
                        and start <= window[0] and end >= window[1]):
                    recommended.append(candidate)
        if abbreviated:
            results.append(dict(record, hits=[], check_status='needs_review',
                                check_error='设备编号含简写或区间，请核对全部设备。',
                                review_candidates=hits + manual))
        elif len(hits) == 1:
            results.append(dict(record, hits=hits))
        elif hits:
            results.append(dict(record, hits=[], check_status='needs_review',
                                check_error='有多条屏蔽覆盖同一设备，请确认实际使用的屏蔽记录。',
                                review_candidates=hits))
        elif not requested or manual:
            error = '未提取到完整设备编号。' if not requested else '候选屏蔽未覆盖通告中的全部设备编号。'
            if len(recommended) == 1:
                candidate = recommended[0]
                candidate.update(recommended=True, reason='同楼栋 · 覆盖维护时段 · 作业名称与屏蔽原因一致')
                manual = [candidate] + [row for row in manual if row is not candidate]
                error = '已定位最吻合的屏蔽，请核对设备和规则范围。'
            results.append(dict(record, hits=[], check_status='needs_review', check_error=error, review_candidates=manual))
        else:
            results.append(dict(record, hits=[]))
    return results, len(inspected)


# Normalized business fields that identify a record's source state. Hits and
# auto/manual metadata intentionally excluded so a cache overlay can detect
# title/device/location/content/status changes without speculating on matches.
BUSINESS_FIELDS = ('record_id', 'name', 'status', 'location', 'device', 'fault',
                   'building', 'major', 'fault_time', 'start_time', 'end_time', 'rooms')


def business_fingerprint(record):
    """Stable snapshot of the normalized business fields used as a cache key."""
    return {key: list(record[key]) if isinstance(record.get(key), list) else record.get(key)
            for key in BUSINESS_FIELDS}


def excluded_buildings(record):
    buildings = _extract_building_letters(record.get('building', ''), record.get('name', ''), record.get('location', ''))
    return bool(buildings and buildings <= {'D', 'E'})


def configured_points(detail):
    """Keep the actual configured ranges; never invent individual points for 'all'."""
    return [{'device': _as_text(row.get('instances') or row.get('instanceNames')),
             'space': _as_text(row.get('spaceModel') or row.get('spaceModelName')),
             'point': _as_text(row.get('pointName') or row.get('alarmName') or row.get('relateConfig')) or '全部规则（未提供逐点清单）',
             'config_id': _as_text(row.get('pointId') or row.get('alarmConfigId')),
             'device_type': _as_text(row.get('classifyModel'))}
            for row in detail.get('alarmBlockDetailResultList', []) if isinstance(row, dict)]


def _device_keywords(text):
    """从设备描述提取英文词段(HUM-01/EA118/ADD-001),大写归一。"""
    return sorted({w.upper() for w in DEV_WORD_RE.findall(text or "")
                   if w.upper() not in {'EA118', 'EA118_C01', 'C01', 'BMS', 'I1', 'I2', 'I3', 'I4'}})


def _longest_common_substring(a, b, min_len=6):
    """最长公共子串(楼栋级匹配展示用),短于 min_len 返回空。
    min_len=6 可滤掉「EA118」「A楼A-1」这类巧合片段。"""
    if not a or not b:
        return ""
    prefix = r'^(?:南通)?(?:EA118(?:[_-]C01)?|C01)?(?:数据中心|机房|园区)?[ABCDEH]楼'
    a, b = (re.sub(prefix, '', value, flags=re.I) for value in (a, b))
    match = SequenceMatcher(None, a, b, autojunk=False).find_longest_match()
    return a[match.a:match.a + match.size] if match.size >= min_len else ""


def _block_time(b):
    for k in ("startTime", "start_time", "beginTime", "createTime"):
        v = b.get(k)
        if v:
            return _as_time(v)
    return ""


def _extract_building_letters(*texts):
    """从文本中提取楼栋字母集合(「A楼」/「南通A楼」→A;房间号 A-120 →A)。

    仅返回 已知楼栋字母;提取不到返回空集合(表示无法确定楼栋)。
    屏蔽记录名称无楼栋但详情含楼栋时也可传入 multiple 文本。
    """
    letters = set()
    for t in texts:
        s = str(t or "")
        letters.update(m.group(1).upper() for m in BUILDING_RE.finditer(s))
        # 房间号 A-120 / B-077 首字母也是楼栋线索(与 ROOM_RE 同款防误提取)
        letters.update(r[0].upper() for r in ROOM_RE.findall(s))
    return letters


def match_records(records, blocks, detail_of):
    """核心匹配。

    records: ongoing_records 输出;
    blocks: 屏蔽中记录列表(status==1,字段 blockId/blockName/status 等);
    detail_of: blockId → getAlarmBlockDetail 的 data(alarmBlockDetailResultList)。

    匹配两级(先名称、后空间位置),并在最前按「楼栋」预筛候选(减少匹配量):
      0) 楼栋预筛: 检修记录 building → 只对同楼栋屏蔽做匹配;
         屏蔽无确定楼栋(名称/空间/房间号都提取不到)时保留为候选(避免误杀)。
      A) 按屏蔽记录「名称」匹配(名称未命中才走 B):
         A1) 房间号交集: 检修(位置/名称/设备)提取的房间号 ∩ 屏蔽名称中的房间号
         A2) 设备关键词: 检修的英文设备词出现在屏蔽 blockName 或实例名中
         A3) 语义兜底: 屏蔽名 vs 检修名/设备/故障 LCS ≥6(不含空间串,防巧合)
      B) 按屏蔽「空间位置」兜底(仅当名称一级完全未命中):
         检修房间号 ∩ 屏蔽详情 spaceModel 中的房间号
         reason 标注「空间位置」以便人工复核。

    返回 (results, orphan_block_ids):
      results: 每条检修记录 + hits(命中屏蔽列表,含 reason)
      orphan_block_ids: 未命中任何检修的屏蔽 blockId(可能漏登记或多屏蔽)
    """
    block_info = {}
    for b in blocks:
        bid = str(b.get("blockId") or b.get("id") or "")
        if not bid:
            continue
        name = str(b.get("blockName") or "")
        if excluded_buildings({'name': name}):
            continue
        detail = detail_of.get(bid) or {}
        spaces, insts = [], []
        for d in detail.get("alarmBlockDetailResultList") or []:
            sm = str(d.get("spaceModel") or "")
            if sm:
                spaces.append(sm)
            for i in (d.get("instances") or []):
                if isinstance(i, dict):
                    insts.append(str(i.get("instanceName") or i.get("name") or ""))
                else:
                    insts.append(str(i))
        name_rooms = set(x.upper() for x in ROOM_RE.findall(name))
        space_rooms = set()
        for sm in spaces:
            space_rooms.update(x.upper() for x in ROOM_RE.findall(sm))
        # 楼栋线索: 名称 + 空间位置 + 名称/空间里的房间号首字母
        block_bld = _extract_building_letters(name, "；".join(spaces))
        # 信息完整度: 名称/房间号/开始时间/空间/实例 是否齐全(打分用)
        start_t = _block_time(b)
        block_info[bid] = {
            "block": b, "name": name, "spaces": spaces, "insts": insts,
            "name_rooms": name_rooms, "space_rooms": space_rooms,
            "name_upper": name.upper(),
            "insts_upper": [i.upper() for i in insts],
            "building": block_bld,   # 空集合=无法确定楼栋(保留候选)
            "has_name": bool(name.strip()),
            "has_name_room": bool(name_rooms),
            "has_space": bool(spaces),
            "has_space_room": bool(space_rooms),
            "has_start": bool(start_t),
            "has_inst": bool(insts),
        }

    results, hit_ids = [], set()
    for rec in records:
        if excluded_buildings(rec):
            results.append(dict(rec, hits=[], check_status='skipped', check_error='D/E楼不参与计划收敛匹配'))
            continue
        rec_rooms = {room for room in rec['rooms'] if room[0] not in {'D', 'E'}}
        dev_words = _device_keywords(rec["device"] + " " + rec["name"])
        # 0) 楼栋预筛: 检修端楼栋字母
        rec_bld = _extract_building_letters(rec.get("building", "")) - {'D', 'E'}
        hits = []
        for bid, bi in block_info.items():
            if rec_bld and bi["building"] and not (rec_bld & bi["building"]):
                continue  # 楼栋不相符 → 跳过该屏蔽(减少匹配量)
            name_reason = []
            score = 0
            # ---- A) 名称级匹配 ----
            common = sorted(rec_rooms & bi["name_rooms"])
            if common:
                name_reason.append("房间号 " + "、".join(common))
                score += 12 * len(common)
            else:
                dev_hit = ""
                for w in dev_words:
                    if w in bi["name_upper"] or any(w in i for i in bi["insts_upper"]):
                        dev_hit = w
                        break
                if dev_hit:
                    name_reason.append(f"设备关键词「{dev_hit}」")
                    score += 8
                else:
                    # 语义兜底:仅对比「屏蔽名 vs 检修名/设备/故障描述」,
                    # 不含 spaceModel(EA118 等空间编号会大量巧合命中)。
                    best_seg = ""
                    for rn in [rec["name"], rec["device"], rec["fault"]]:
                        seg = _longest_common_substring(rn, bi["name"])
                        if len(seg) > len(best_seg):
                            best_seg = seg
                    if best_seg:
                        name_reason.append(f"名称含「{best_seg}」")
                        # LCS 长度编码: ≥6 → 5 分,每多 2 字符 +1,封顶 10
                        score += min(5 + max(0, (len(best_seg) - 6) // 2), 10)
            if name_reason:
                # 完整度加分: 屏蔽记录信息越全越可信(名称/房间号/空间/时间/实例)
                score += (2 if bi["has_name"] else 0)
                score += (3 if bi["has_name_room"] else 0)
                score += (2 if bi["has_space"] else 0)
                score += (3 if bi["has_space_room"] else 0)
                score += (2 if bi["has_start"] else 0)
                score += (1 if bi["has_inst"] else 0)
                hits.append({
                    "blockId": bid,
                    "blockName": bi["name"],
                    "startTime": _block_time(bi["block"]),
                    "endTime": bi['block'].get('endTime') or bi['block'].get('end_time') or (detail_of.get(bid) or {}).get('endTime'),
                    "point_rows": configured_points(detail_of.get(bid) or {}),
                    "spaces": bi["spaces"][:8],
                    "instances": bi["insts"][:8],
                    "reason": "；".join(name_reason),
                    "score": score,
                })
                hit_ids.add(bid)
                continue
            # ---- B) 空间位置兜底(名称未命中才看) ----
            space_common = sorted(rec_rooms & bi["space_rooms"])
            if space_common:
                hits.append({
                    "blockId": bid,
                    "blockName": bi["name"],
                    "startTime": _block_time(bi["block"]),
                    "endTime": bi['block'].get('endTime') or bi['block'].get('end_time') or (detail_of.get(bid) or {}).get('endTime'),
                    "point_rows": configured_points(detail_of.get(bid) or {}),
                    "spaces": bi["spaces"][:8],
                    "instances": bi["insts"][:8],
                    "reason": "空间位置 " + "、".join(space_common),
                    "score": 3 * len(space_common)
                             + (2 if bi["has_name"] else 0)
                             + (3 if bi["has_space_room"] else 0)
                             + (2 if bi["has_start"] else 0)
                             + (1 if bi["has_inst"] else 0),
                })
                hit_ids.add(bid)
        # 按分数降序(最高分最前/最左侧);同分按 blockId 稳定
        hits.sort(key=lambda h: (-h.get("score", 0), h["blockId"]))
        results.append(dict(rec, hits=hits))

    orphans = [bid for bid in block_info if bid not in hit_ids]
    return results, orphans
