"""Frozen D/E inspection sheets and their Feishu archive."""

import asyncio
import base64
import copy
import datetime as dt
import gzip
import hashlib
import io
import json
import logging
import re
import threading
import time
import unicodedata
import uuid
from collections import Counter
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from urllib.parse import parse_qs, quote, urlsplit
from functools import lru_cache

import httpx
from openpyxl.utils.cell import coordinate_from_string, column_index_from_string, range_boundaries

from fastapi import Request
from fastapi.responses import JSONResponse, Response

from upload_event_module.services.feishu_service import _stable_uuid4_client_token
from upload_event_module.services.http_client import FeishuHTTPError
from .daily_inspection_form_fields import CHILLER_SHEET, form_header, remark_positions
from .daily_inspection_hvac_mapping import hvac_switch_map
from .daily_inspection_history import (MAX_ARCHIVE, MAX_ROWS, REVIEW_COLUMNS, REVIEW_SHEET, archived_devices,
                                       archived_workbook, edit_archived_devices, valid_cell_text)
from .daily_inspection_operating import (AUXILIARY_STATE_CELLS, OPERATING_SOURCE, apply_operating_marks, auxiliary_levels,
                                         collect_operating_marks, compressor_running_marks, remember_pump_pressures,
                                         unbound_operating_cells, unit_pump_marks)
from .daily_inspection_original import (ORIGINAL_INDEX_COLUMNS, ORIGINAL_INDEX_SHEET, ORIGINAL_MAPPING_COLUMNS, ORIGINAL_MAPPING_SHEET, catalog_locations,
                                        original_cells, original_templates, original_views, round_rows, same_reading, template_version, cell_excluded, all_cells_excluded,
                                        cell_exemption_selection, form_sheet_key, with_cell_exemptions,
                                        refresh_archived_original, write_original_sheet, display_templates)
from .daily_inspection_sheet_edit import apply_cells, form_extras, overlay_views, frozen_readings, json_cell_value
from .daily_inspection_template_art import preserve_artwork, read_artwork
from .eop_scenario_editor import plain
from .inspection_visit import VISIT_COOKIE, VISIT_PATH, VISIT_ROUTES, visit_identity, visit_state, sheet_positions
from .module_access import allowed_modules, engineer_professions, profession_visible
from .inspection_collection import InspectionCollection, minimum_source_time, FRESH_SECONDS
from .risk_inspection import RiskError, digest
from .risk_inspection_cloud import API, RiskCloud

BASE = 'ASLxbfESPahdTKs0A9NccgbrnXc'
SOURCES = {
    'D': (('tblDG0Z3fyKCpZbg', 'vewHD8zqkU'), ('tblU0q6LvNjpMIN1', 'vew6cgYCH7')),
    'E': (('tblbkTs8tfW869ry', 'vewFB8Eusk'), ('tblrUhk1NAmTg1a2', 'vewhLn8sLf')),
}
TEMPLATES = ('tblSWp4UE1ie08YA', 'vewDWZorNW')
ARCHIVE = 'tblppBlXXrGcyLkc'
ARCHIVE_VIEW = 'vewtwaJ8My'
ARCHIVE_FIELDS = {
    '文本': 1, '巡检范围': 1, '排班日期': 1, '班次': 1, '班组': 1, '巡检轮次': 2,
    '开始人员': 1, '巡检人员': 1, '开始时间': 5, '完成时间': 5,
    '源数据批次': 1, '设备数': 2, '源表记录数': 2, '巡检快照': 17,
    '现场已核对设备数': 2, '异常设备数': 2,
}
EDIT_FIELDS = {'最后修改人': 1, '最后修改时间': 5, '上版巡检快照': 17}
NS = 'daily_de_inspection'
CN = dt.timezone(dt.timedelta(hours=8))
DAY_START = dt.time(9)
NIGHT_START = dt.time(18)
ROUNDS_PER_SHIFT = 2
SYSTEM_INSPECTION_ACTOR = '系统自动巡检'
SYSTEM_ROLLOVER_ACTOR = '系统自动收尾（未人工确认）'
LOCATION_FIELDS = ('目标巡检表', '目标工作表', '目标单元格')
ROUND_LOCATION_FIELDS = {'白1':'白1目标单元格', '白2':'白2目标单元格',
                         '夜1':'夜1目标单元格', '夜2':'夜2目标单元格'}
LOCAL_POINT_ID = re.compile(r'local_[0-9a-f]{32}')
LOCAL_POINT_SOURCES = frozenset({'manual_status', 'fixed_status', 'fixed_value'})
HUMIDIFIER_SHEET = '恒湿机巡检表'
# The producer verified and switched these ten devices. Other units keep their original point IDs.
E_212_FAN_IDS = {
    f'E-212-CRAH-{number:02d}': f'55_0_{controller}_1_608_0'
    for number, controller in enumerate(range(439, 449), 1)
}
AUX_FAN_SHEETS = {'D': '辅助区空调巡检表 (2)', 'E': '辅助区空调巡检表 (3)'}
HANDOVER_MODE = 'inspection_handover_mode'
HANDOVER_PRESSURE = 'inspection_handover_pressure'
HANDOVER_POINT_SOURCES = frozenset({HANDOVER_MODE, HANDOVER_PRESSURE})


def sampled_source_times(rows):
    for row in rows:
        fields = row.get('fields') if isinstance(row, dict) else None
        if not isinstance(fields, dict):
            yield None
        elif (plain(fields.get('记录类型')) != '测点明细'
                or not LOCAL_POINT_ID.fullmatch(plain(fields.get('测点ID')).strip())
                or plain(fields.get('测点来源')).strip() not in
                LOCAL_POINT_SOURCES | HANDOVER_POINT_SOURCES | {OPERATING_SOURCE}):
            yield fields.get('源文件时间')
STATE_VALUES = {'normal': '√', 'abnormal': '×', 'not_running': '△'}
INSPECTION_BATCH_PREFIX = 'INSPECTION_BATCH_V1:'
DEVICE_METADATA = {
    '文本', '设备编号', '楼栋', '专业', '位置', '巡检表单', '上传日期', '源文件时间', '源文件',
    '数据完整性', '缺少源数据', '备注', '记录类型', *LOCATION_FIELDS, *ROUND_LOCATION_FIELDS.values(),
}


def formatted_time(value):
    return dt.datetime.fromtimestamp(value / 1000, CN).strftime('%Y-%m-%d %H:%M:%S') if value else '—'


def source_query_time(batch):
    return max((stamp for row in batch['rows'] if type(stamp := row['fields'].get('源文件时间')) is int), default=0)


def duty_period(current):
    date, clock = current.date(), current.time()
    if DAY_START <= clock < NIGHT_START:
        return date.isoformat(), '白'
    if clock < DAY_START:
        date -= dt.timedelta(days=1)
    return date.isoformat(), '夜'


def duty_key(duty):
    return {key: duty[key] for key in ('scope', 'date', 'shift')}


def add_duty_roster_details(duty, people):
    from .portal_service import BUILDING_OPEN_ID_MAP

    building_accounts = set(BUILDING_OPEN_ID_MAP.values())
    assigned = [person for person in people
                if person.get('scope') == duty['scope'] and person.get('duty_kind') != '长白']
    groups = sorted({person['group'] for person in assigned
                     if person.get('shift') == duty['shift'] and person.get('group')})
    if groups:
        duty['group'] = '、'.join(groups)
    names = {shift: list(dict.fromkeys(person['name'] for person in assigned
                                      if person.get('shift') == shift and person.get('name')
                                      and person.get('open_id') not in building_accounts))
             for shift in ('白', '夜')}
    if any(names.values()):
        duty['shift_names'] = names
    return duty


def inspection_history_scopes(auth, session):
    from .cabinet_guest import is_cabinet_guest

    if not isinstance(session, dict) or is_cabinet_guest(session):
        return []
    owner = (session.get('user') or {}).get('open_id')
    if not owner:
        return []
    profile = auth.account_profile(owner)
    home = profile.get('home_scope')
    allowed = auth.session_scopes(session)
    return [home] if (profile.get('enabled') and home in SOURCES and
                      (home in allowed or 'ALL' in allowed)) else []


def resolve_duty(roster, user, scopes, current=None):
    from .portal_service import BUILDING_OPEN_ID_MAP

    date, shift = duty_period(current or dt.datetime.now(CN))
    try:
        snapshot = roster(date)
    except Exception as error:
        raise RiskError('本班排班快照暂不可用，请稍后刷新。', 503) from error
    if snapshot.get('date') != date or snapshot.get('complete') is not True:
        raise RiskError('本班排班快照不完整，请稍后刷新。', 503)
    people = snapshot['people']
    owner = user['open_id']
    fixed = next((scope for scope, identity in BUILDING_OPEN_ID_MAP.items() if identity == owner), '')
    if fixed:
        assignment = [person for person in people if person['scope'] == fixed
                      and person['shift'] == shift and person.get('duty_kind') != '长白']
        scope = fixed if assignment else ''
    else:
        record_id = user.get('personnel_record_id')
        assignment = [person for person in people if person.get('open_id') == owner or
                      (record_id and owner == 'person:' + record_id and person.get('record_id') == record_id
                       and not person.get('open_id'))]
        person = assignment[0] if len(assignment) == 1 else {}
        scope = person.get('scope') if person.get('shift') == shift and person.get('duty_kind') != '长白' else ''
    if scope not in scopes:
        return None
    return add_duty_roster_details({'scope': scope, 'date': date, 'shift': shift}, people)


def building_duty(roster, scope, current=None):
    date, shift = duty_period(current or dt.datetime.now(CN))
    duty = {'scope': scope, 'date': date, 'shift': shift}
    try:
        snapshot = roster(date)
        if snapshot.get('date') == date and snapshot.get('complete') is True:
            add_duty_roster_details(duty, snapshot.get('people', []))
    except Exception:
        pass  # The shift clock is authoritative; do not guess an unavailable roster group.
    return duty


def key_name(scope, value):
    value = unicodedata.normalize('NFKC', value).upper()
    value = re.sub(r'\s+', '', value)
    return value.removeprefix(scope + '-')


def validate_source_batch(scope, rows):
    """A single timestamp is insufficient: verify the uploader's completion receipt."""
    if scope not in SOURCES or not isinstance(rows, list) or not rows:
        return None
    ids, counts, markers, batches = set(), Counter(), [], set()
    try:
        for row in rows:
            identity, fields = row.get('record_id'), row.get('fields')
            if not isinstance(identity, str) or not identity or identity in ids or not isinstance(fields, dict):
                return None
            ids.add(identity)
            kind, building, stamp = plain(fields.get('记录类型')), plain(fields.get('楼栋')), fields.get('上传日期')
            if kind not in ('设备巡检', '测点明细') or building != scope + '楼' or type(stamp) is not int or stamp <= 0:
                return None
            counts[kind] += 1
            batches.add(stamp)
            remark = plain(fields.get('备注'))
            if remark.startswith(INSPECTION_BATCH_PREFIX):
                if kind != '设备巡检':
                    return None
                markers.append(json.loads(remark[len(INSPECTION_BATCH_PREFIX):]))
        if len(batches) != 1 or len(markers) != 1 or not isinstance(markers[0], dict):
            return None
        stamp, marker = next(iter(batches)), markers[0]
        digest = hashlib.sha256(json.dumps(sorted(ids), ensure_ascii=False, separators=(',', ':')).encode('utf-8')).hexdigest()
        if (set(marker) != {'status', 'building', 'upload_time', 'device_count', 'point_count', 'record_ids_sha256'}
                or marker['status'] != 'completed' or marker['building'] != scope + '楼'
                or type(marker['upload_time']) is not int or marker['upload_time'] != stamp
                or type(marker['device_count']) is not int or marker['device_count'] != counts['设备巡检']
                or type(marker['point_count']) is not int or marker['point_count'] != counts['测点明细']
                or counts['设备巡检'] < 1 or marker['record_ids_sha256'] != digest):
            return None
        return marker
    except (TypeError, ValueError, KeyError, AttributeError):
        return None


@lru_cache(maxsize=1)
def confirmed_hvdc_cells():
    path = Path(__file__).resolve().parents[1] / 'resources' / 'daily_inspection_hvdc_mapping.json'
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
        if payload.get('version') != 1 or not isinstance(payload.get('items'), list):
            raise ValueError('映射格式无效')
        result, cells_seen = {}, set()
        for item in payload['items']:
            key = (item['scope'], item['profession'], item['point_id'])
            cells = item['cells']
            source, target = item['source_device'], item['target_device']
            if (key in result or key[:2] != ('D', '电气') or not re.fullmatch(r'\d{3}-HVDC-\d{2}2', source)
                    or target != source[:-1] + '1' or item['source_name'] not in ('直流电压_V', '负载总电流_A')
                    or not isinstance(cells, dict) or set(cells) != {'白1', '白2', '夜1', '夜2'}
                    or any(not isinstance(value, str) or not re.fullmatch(r'[A-Z]{1,3}[1-9]\d{0,5}', value) for value in cells.values())
                    or not item.get('template') or not item.get('sheet')):
                raise ValueError('映射记录无效')
            destinations = {(item['template'], item['sheet'], cell) for cell in cells.values()}
            if len(destinations) != 4 or cells_seen.intersection(destinations):
                raise ValueError('巡检表目标单元格重复')
            cells_seen.update(destinations)
            result[key] = item
        return result
    except (OSError, TypeError, KeyError, ValueError, AttributeError):
        logging.exception('确认的 HVDC 原表映射未就绪；原始测点仍可查看和填写')
        return {}


@lru_cache(maxsize=1)
def confirmed_humidity_cells():
    return load_climate_cells('daily_inspection_humidity_mapping.json', 'humidity')


@lru_cache(maxsize=1)
def confirmed_return_air_cells():
    return load_climate_cells('daily_inspection_return_air_mapping.json', 'return_air')


@lru_cache(maxsize=1)
def confirmed_electrical_environment_cells():
    """Rooms identified by original form labels and source location names."""
    path = Path(__file__).resolve().parents[1] / 'resources' / 'daily_inspection_electrical_environment_mapping.json'
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
        if payload.get('version') != 1 or not isinstance(payload.get('items'), list):
            raise ValueError('映射格式无效')
        e_rooms = {
            '245': (1, 'J'), '246': (1, 'F'), '221': (1, 'H'),
            '218': (2, 'J'), '217': (2, 'F'), '251': (2, 'H'),
            '345': (3, 'J'), '346': (3, 'F'), '320': (3, 'H'),
            '317': (4, 'J'), '316': (4, 'F'), '350': (4, 'H'),
            '445': (5, 'J'), '446': (5, 'F'), '420': (5, 'H'),
            '417': (6, 'J'), '416': (6, 'F'), '450': (6, 'H'),
        }
        d_rooms = {'245':(1,'H'), '246':(1,'F'), '218':(2,'H'), '217':(2,'F'),
                   '345':(3,'L'), '346':(3,'J'), '317':(4,'L'), '316':(4,'J'),
                   '445':(5,'H'), '446':(5,'F'), '417':(6,'H'), '416':(6,'F')}
        result, destinations = {}, set()
        for item in payload['items']:
            room, name, cells = item['source_room'], item['source_name'], item['cells']
            key = (item['scope'], item['profession'], item['point_id'])
            rooms = d_rooms if key[0] == 'D' else e_rooms if key[0] == 'E' else {}
            expected_template = ('21V-JSNTFOC-RM-422 南通数据中心D栋电气巡检表单(2024.11.30）.xlsx' if key[0] == 'D'
                                 else '21V-JSNTFOC-RM-428 南通数据中心E栋电气巡检表单.xlsx')
            if (key in result or key[1] != '电气' or not key[2] or room not in rooms
                    or item['source_device'] != room + '-TH' or name not in ('温度', '湿度')
                    or item['template'] != expected_template
                    or item['sheet'].strip() != f'M{rooms[room][0]}HVDC巡检表'):
                raise ValueError('电气环境映射记录无效')
            column = chr(ord(rooms[room][1]) + (name == '湿度'))
            expected = {slot: f'{column}{row}' for slot, row in
                        zip(('白1', '白2', '夜1', '夜2'), range(20, 24))}
            locations = {(key[0], item['template'], item['sheet'], cell) for cell in expected.values()}
            if cells != expected or destinations.intersection(locations):
                raise ValueError('电气环境映射目标不一致或重复')
            destinations.update(locations)
            result[key] = item
        return result
    except (OSError, TypeError, KeyError, ValueError, AttributeError):
        logging.exception('确认的电气环境原表映射未就绪；原始测点仍可查看和填写')
        return {}


@lru_cache(maxsize=1)
def confirmed_chiller_cells():
    path = Path(__file__).resolve().parents[1] / 'resources' / 'daily_inspection_chiller_mapping.json'
    rows = {'M4031冷凝器饱和温度':12, 'M4033排气温度':7, 'M4061油箱温度':5,
            'M4075油压差':6, 'M4093实际导叶开度':8, 'M4007电机电流百分比':4,
            'M4015冷冻水进水温度':10, 'M4017冷冻水出水温度':11,
            'M4019冷却水进水温度':14, 'M4021冷却水出水温度':15, 'M4023蒸发器饱和温度':9}
    plate_rows = {'冷却水进水温度': 14, '冷冻水出水温度': 15}
    d_rows = {'电流百分比':4, '油箱温度':5, '压缩机供油温度':5, '压缩机排气温度':7,
              '压缩机导叶运行开度':8, '饱和蒸发温度':9, '冷冻水进水温度':10,
              '冷冻水出水温度':11, '饱和冷凝温度':12, '冷却水进水温度':14, '冷却水出水温度':15}
    d_pressures = {'冷机冷却水进口压力':10, '冷机冷却水出口压力':11,
                   '板换冷冻水进口压力':12, '板换冷冻水出口压力':13}
    e_pressures = {'冷凝器进口压力':10, '冷凝器出口压力':11,
                   '冷冻水侧板换进口压力':12, '冷冻水侧板换出口压力':13}
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
        if data.get('version') != 1 or not isinstance(data.get('items'), list):
            raise ValueError('冷机映射格式无效')
        result, destinations = {}, set()
        for item in data['items']:
            key = (item['scope'], item['profession'], item['point_id'])
            match = re.fullmatch(r'(\d{3})-(\d{3})-MOXA_(\d{3})-CH([1-6])', item['source_device_full'])
            e_ddc = re.fullmatch(r'(124|150)-DDC-(10[1-3])', item['source_device_full'])
            d_name = re.fullmatch(r'([1-6])#冷机(.+)', item['source_name'])
            pressure = re.fullmatch(r'([1-6])#(.+)', item['source_name'])
            if key[:2] == ('E','暖通') and match and match.group(1) == match.group(3) and item['source_name'] in rows:
                valid_source = item['source_device'] == f'{match.group(1)}-{match.group(2)}-MOXA'
                valid_template = item['template'] == '21V-JSNTFOC-RM-423 南通数据中心E栋暖通巡检表单(2024年最新版) (2).xlsx'
                cell = chr(ord('A') + int(match.group(4))) + str(rows[item['source_name']])
            elif key[:2] == ('E','暖通') and e_ddc and item['source_name'].startswith('E-' + item['source_device_full'] + '_'):
                metric = item['source_name'][len('E-' + item['source_device_full'] + '_'):]
                if metric not in e_pressures:
                    raise ValueError('板换压力字段无效')
                valid_source = item['source_device'] == item['source_device_full']
                valid_template = item['template'] == '21V-JSNTFOC-RM-423 南通数据中心E栋暖通巡检表单(2024年最新版) (2).xlsx'
                number = int(e_ddc.group(2)) - 100 + (3 if e_ddc.group(1) == '124' else 0)
                cell = chr(ord('J') + number) + str(e_pressures[metric])
            elif key[:2] == ('D','暖通') and d_name and d_name.group(2) in d_rows:
                valid_source = item['source_device'] == item['source_device_full'].split('_', 1)[0]
                valid_template = item['template'] == '21V-JSNTFOC-RM-423 南通数据中心D栋暖通巡检表单(2024.11.30）.xlsx'
                cell = chr(ord('A') + int(d_name.group(1))) + str(d_rows[d_name.group(2)])
            elif key[:2] == ('D','暖通') and pressure and pressure.group(2) in d_pressures:
                valid_source = item['source_device'] == item['source_device_full'].split('_', 1)[0]
                valid_template = item['template'] == '21V-JSNTFOC-RM-423 南通数据中心D栋暖通巡检表单(2024.11.30）.xlsx'
                cell = chr(ord('J') + int(pressure.group(1))) + str(d_pressures[pressure.group(2)])
            else:
                raise ValueError('冷机来源或原表无效')
            if (key in result or not key[2] or not valid_source or not valid_template
                    or item['sheet'].strip() != '暖通冷机系统巡检表'):
                raise ValueError('冷机来源或原表无效')
            if item['cells'] != {slot:cell for slot in ('白1','白2','夜1','夜2')} or (key[0],cell) in destinations:
                raise ValueError('冷机目标位置无效或重复')
            destinations.add((key[0],cell))
            if shared_cell := item.get('shared_plate_cell'):
                if key[:2] == ('E', '暖通') and match:
                    unit, metric = int(match.group(4)), item['source_name'][5:]
                elif key[:2] == ('D', '暖通') and d_name:
                    unit, metric = int(d_name.group(1)), d_name.group(2)
                else:
                    raise ValueError('共用的板换温度来源无效')
                shared_row = plate_rows.get(metric)
                if (not shared_row or shared_cell != chr(ord('J') + unit) + str(shared_row)
                        or (key[0], shared_cell) in destinations):
                    raise ValueError('共用的板换温度格无效或重复')
                destinations.add((key[0], shared_cell))
            result[key] = item
        return result
    except (OSError, TypeError, KeyError, ValueError, AttributeError):
        logging.exception('确认的冷机原表映射未就绪；原始测点仍可查看和填写')
        return {}


@lru_cache(maxsize=1)
def confirmed_svg_cells():
    path = Path(__file__).resolve().parents[1] / 'resources' / 'daily_inspection_svg_mapping.json'
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
        if data.get('version') != 1 or not isinstance(data.get('items'), list):
            raise ValueError('SVG映射格式无效')
        starts = {'144-SVG-101':'B', '144-SVG-201':'E', '120-SVG-101':'K', '120-SVG-201':'N'}
        result, destinations = {}, set()
        for item in data['items']:
            key = (item['scope'], item['profession'], item['point_id'])
            device = item['source_device']
            if (key in result or key[0] not in ('D','E') or key[1] != '电气' or not key[2]
                    or device not in starts or not item['source_device_full'].startswith(device + '_')
                    or item['sheet'].strip() != 'SVG巡检表'):
                raise ValueError('SVG来源无效')
            if key[0] == 'D' and item['source_name'] in ('装置温度','装置温度_℃'):
                expected_template = '21V-JSNTFOC-RM-422 南通数据中心D栋电气巡检表单(2024.11.30）.xlsx'
                column = chr(ord(starts[device]) + 1)
            elif key[0] == 'E' and item['source_name'] == 'A_功率因数(R)':
                expected_template = '21V-JSNTFOC-RM-428 南通数据中心E栋电气巡检表单.xlsx'
                column = chr(ord(starts[device]) + 2)
            else:
                raise ValueError('SVG参数无效')
            cells = {slot:f'{column}{row}' for slot,row in zip(('白1','白2','夜1','夜2'),range(7,11))}
            targets = {(key[0],item['template'],item['sheet'],cell) for cell in cells.values()}
            if item['template'] != expected_template or item['cells'] != cells or destinations.intersection(targets):
                raise ValueError('SVG目标无效或重复')
            destinations.update(targets)
            result[key] = item
        return result
    except (OSError, TypeError, KeyError, ValueError, AttributeError):
        logging.exception('确认的 SVG 原表映射未就绪；原始测点仍可查看和填写')
        return {}


@lru_cache(maxsize=1)
def confirmed_dc_screen_cells():
    path = Path(__file__).resolve().parents[1] / 'resources' / 'daily_inspection_dc_mapping.json'
    fields = {'主路输入 UV 线电压':'B', '合母电压':'C', '控母电压':'D'}
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
        if data.get('version') != 1 or not isinstance(data.get('items'), list):
            raise ValueError('直流屏映射格式无效')
        result, used = {}, set()
        for item in data['items']:
            key = (item['scope'], item['profession'], item['point_id'])
            column = fields.get(item['source_name'])
            cells = {slot:f'{column}{row}' for slot,row in zip(('白1','白2','夜1','夜2'),range(23,27))}
            if (key in result or key[:2] != ('D','电气') or not key[2] or not column
                    or item['source_device'] != '178-AD001' or item['source_device_full'] != '178-AD001_直流屏'
                    or item['template'] != '21V-JSNTFOC-RM-422 南通数据中心D栋电气巡检表单(2024.11.30）.xlsx'
                    or item['sheet'].strip() != '柴发巡检表' or item['cells'] != cells
                    or used.intersection(cells.values())):
                raise ValueError('直流屏目标映射无效或重复')
            used.update(cells.values())
            result[key] = item
        return result
    except (OSError, TypeError, KeyError, ValueError, AttributeError):
        logging.exception('直流屏原表映射未就绪；原始测点仍可查看和填写')
        return {}


def validate_round_locations(scope, profession, template, sheet_name, cells):
    """Validate explicit four-round targets against the actual original layout."""
    if not template or not sheet_name or not isinstance(cells, dict) or set(cells) - set(ROUND_LOCATION_FIELDS):
        raise ValueError('请填写原表及四轮目标位置')
    matching = [item for item in original_templates() if item['scope']==scope and
                item['profession']==profession and item['name']==template]
    if len(matching)!=1:
        raise ValueError('目标巡检表与楼栋或专业不匹配')
    sheets = matching[0]['sheets']
    exact = [item for item in sheets if item['name']==sheet_name]
    choices = exact or [item for item in sheets if item['name'].strip()==sheet_name.strip()]
    if len(choices)!=1:
        raise ValueError('目标工作表不存在或名称不唯一')
    sheet = choices[0]
    normalized = {slot:str(value).strip().upper() for slot,value in cells.items() if value and str(value).strip()}
    addresses = list(normalized.values())
    is_chiller = sheet['name'].strip()=='暖通冷机系统巡检表'
    if is_chiller and len(set(addresses))>1:
        raise ValueError('冷机表每轮必须使用同一固定位置')
    if not is_chiller and len(addresses)!=len(set(addresses)):
        raise ValueError('普通巡检表各轮必须使用不同位置')
    for address in addresses:
        if not re.fullmatch(r'[A-Z]{1,3}[1-9]\d{0,5}',address):
            raise ValueError('目标单元格格式无效')
        column,row = coordinate_from_string(address)
        col=column_index_from_string(column)
        if row>len(sheet['rows']) or col>len(sheet['rows'][row-1]) or sheet['rows'][row-1][col-1] not in ('',None):
            raise ValueError('目标位置不是原表空白数据格')
        for ref in sheet['merges']:
            c1,r1,c2,r2=range_boundaries(ref)
            if r1<=row<=r2 and c1<=col<=c2 and (row,col)!=(r1,c1):
                raise ValueError('目标位置不是合并单元格的主格')
    return normalized


def deferred_original_location(scope, sheet, cells):
    """Temporarily omitted original-form positions, pending user point setup."""
    sheet = str(sheet or '').strip()
    address = str((cells or {}).get('白1') or '')
    match = re.fullmatch(r'([A-Z]+)(\d+)', address)
    if not match:
        return False
    col, row = column_index_from_string(match.group(1)), int(match.group(2))
    if scope == 'D' and sheet == '辅助区空调巡检表 (2)':
        return (row in (27, 33) and 3 <= col <= 12 or
                row == 39 and 3 <= col <= 11 or row == 45 and 3 <= col <= 6)
    if scope == 'E' and sheet == '辅助区空调巡检表 (3)':
        return row == 26 and 3 <= col <= 16 or row == 32 and 3 <= col <= 13
    if scope in ('D', 'E') and sheet == '辅助区空调巡检表':
        return row in (15, 16, 25, 26) and 3 <= col <= 4
    if scope in ('D', 'E') and sheet == 'SVG巡检表':
        return (row == 7 and 8 <= col <= 10 or row == 7 and 17 <= col <= 19 or
                row == 14 and 2 <= col <= 19 or
                row == 21 and (2 <= col <= 7 or 11 <= col <= 16))
    return False


def deferred_catalog_section(device, section):
    scope, name = device.get('scope'), str(device.get('name') or '').strip()
    form = str(section.get('form') or '').strip()
    location = str(section.get('location') or '').strip()
    if scope not in ('D', 'E'):
        return False
    svg = re.fullmatch(r'(?:[DE]-)?(245|218|345|317|445|417)-SVG-(101|201)', name, re.I)
    if form == 'SVG巡检表' and svg:
        return True
    if form == '辅助区空调巡检表' and re.fullmatch(r'(?:248|215)-CRAH-0[12]', name, re.I):
        return True
    vrv_locations = {
        'D': {'生产线、VMI库房', '货运入口大厅', '电气值班室', 'VMI、运维库房',
              '1F柴发并机控制室', '2F柴发测试控制室', '运维值班室', '1F运维库房',
              '2F运维库房', '3F运维库房', '4F运维库房', '大堂', '运维库房'},
        'E': {'E-178发电机并机室', 'E-142测试区', 'E-119备品备件库房', 'E楼大厅',
              '货运入口大厅', 'E-111值班室', 'E-123', 'E-279并机室', 'E-278库房', 'E-347库房'},
    }
    return (form == ('辅助区空调巡检表 (2)' if scope == 'D' else '辅助区空调巡检表 (3)')
            and bool(re.fullmatch(r'空调\d+号', name)) and location in vrv_locations[scope])


def deferred_point(device, point):
    # User-created non-baseline points are explicitly configured and may be
    # used even where the template's original placeholder is deferred.
    if point.get('enabled') is True and (point.get('baseline') is False or point.get('user_enabled') is True):
        return False
    if all_cells_excluded(point.get('template'),point.get('sheet'),point.get('round_cells')):
        return True
    if deferred_original_location(device.get('scope'), point.get('sheet'), point.get('round_cells')):
        return True
    sections = device.get('sections') or []
    if not sections and device.get('scope') in ('D', 'E'):
        name = str(device.get('name') or '').strip()
        if (re.fullmatch(r'(?:248|215)-CRAH-0[12]', name, re.I)
                or re.fullmatch(r'(?:[DE]-)?(?:245|218|345|317|445|417)-SVG-(?:101|201)', name, re.I)):
            return True
    if sections and all(deferred_catalog_section(device, section) for section in sections):
        return True
    return False


def omit_occupied_form_cells(form_devices, devices):
    occupied = {(point['template'], point['sheet'].strip(), slot, address)
                for device in devices for point in device['points']
                for slot,address in (point.get('round_cells') or {}).items()}
    result = []
    for device in form_devices:
        points = []
        for point in device['points']:
            if (deferred_original_location(device['scope'], point.get('sheet'), point.get('round_cells'))
                    and not (point.get('configured_point_id') and point.get('enabled') is True)):
                continue
            remaining = {slot:address for slot,address in point['round_cells'].items()
                         if (point['template'], point['sheet'].strip(), slot, address) not in occupied}
            if remaining:
                if (point['sheet'].strip() == CHILLER_SHEET and point.get('value_type') != '状态'
                        and not point.get('configured_point_id')):
                    # Open rounds can still carry the prior template's point metadata.
                    # Refresh the editor type on the exact saved binding, without fetching a later batch.
                    candidates = supplemental_chiller_status_bindings(device['scope'])
                    if all((device['id'], point['id'], point['template'], point['sheet'], slot, address) in candidates
                           for slot, address in remaining.items()):
                        point = {**point, 'value_type': '状态'}
                points.append({**point,'round_cells':remaining,'cell':next(iter(remaining.values()))})
        if points:
            result.append({**device,'points':points})
    return result


@lru_cache(maxsize=2)
def supplemental_form_devices(scope):
    """Writable original-form cells with no automatic source mapping."""
    path = Path(__file__).resolve().parents[1] / 'resources' / 'daily_inspection_manual_mapping.json'
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
        if data.get('version') != 1 or not isinstance(data.get('items'), list):
            raise ValueError('原表补填目录格式无效')
        layouts = {(item['scope'], item['profession'], item['name'], sheet['name']):sheet
                   for item in original_templates() for sheet in item['sheets']}
        groups, occupied, ids = {}, set(), set()
        for item in data['items']:
            if item['scope'] != scope:
                continue
            key = (scope,item['profession'],item['template'],item['sheet'])
            layout = layouts.get(key)
            cells = item['cells']
            identity = item['point_id']
            if (not layout or identity in ids or not re.fullmatch(r'original-[0-9a-f]{24}',identity)
                    or not isinstance(cells,dict) or set(cells)!={'白1','白2','夜1','夜2'}):
                raise ValueError('原表补填目录存在无效项目')
            ids.add(identity)
            # Display bounds come from the supplied workbook. Old blank padding
            # may have supplemental targets; keep their configuration/history,
            # but do not let one out-of-range padding cell disable the whole form.
            outside = False
            for address in cells.values():
                try:
                    col, row = coordinate_from_string(address)
                    col = column_index_from_string(col)
                    outside = outside or row > len(layout['rows']) or col > len(layout['rows'][row-1])
                except (ValueError,TypeError,IndexError):
                    raise ValueError('原表补填坐标无效') from None
            if outside or all(cell_excluded(layout,address) for address in cells.values()):
                continue
            for slot,address in cells.items():
                match = re.fullmatch(r'([A-Z]{1,3})([1-9]\d{0,5})', address or '')
                if not match:
                    raise ValueError('原表补填单元格无效')
                col = 0
                for char in match.group(1):
                    col = col*26 + ord(char)-64
                row = int(match.group(2))
                if (row>len(layout['rows']) or col>len(layout['rows'][row-1])
                        or layout['rows'][row-1][col-1] not in ('',None)):
                    raise ValueError('原表补填位置不是空白格')
                destination = (key,slot,address)
                if destination in occupied:
                    raise ValueError('原表补填位置重复')
                occupied.add(destination)
            device = groups.setdefault(key, {'id':f'{scope}:{item["profession"]}:original-'+hashlib.sha256(
                (item['template']+'|'+item['sheet']).encode()).hexdigest()[:16],
                'name':'原表补填 · '+item['sheet'].strip(), 'scope':scope,'profession':item['profession'],
                'form_only':True,'sections':[],'points':[]})
            header_is_state = original_cell_is_status(layout, cells['白1'])
            device['points'].append({'id':identity,'point_id':identity,'name':item['name'],'location':'',
                'path':'','value':'','sampled':None,'integrity':'','enabled':True,'baseline':False,'note':'',
                'template':item['template'],'sheet':item['sheet'],'cell':cells['白1'],'round_cells':dict(cells),
                'template_known':True,'value_type':'状态' if header_is_state else ''})
        return list(groups.values())
    except (OSError, TypeError, KeyError, ValueError, AttributeError):
        logging.exception('原表补填目录未就绪')
        return []


@lru_cache(maxsize=2)
def supplemental_chiller_status_bindings(scope):
    return frozenset((device['id'], point['id'], point['template'], point['sheet'], slot, address)
                     for device in supplemental_form_devices(scope) for point in device['points']
                     if point['sheet'].strip() == CHILLER_SHEET and point.get('value_type') == '状态'
                     for slot, address in point['round_cells'].items())


def original_cell_is_status(layout, address):
    """Recognize a status header only when it explicitly covers this column."""
    column, row = coordinate_from_string(address)
    if (layout['name'].strip() == CHILLER_SHEET and column in ('K', 'L')
            and 17 <= row <= 21 and len(layout['rows']) >= row):
        label = str(layout['rows'][row - 1][9] or '').strip()
        if label in ('运行状态', '远程控制', '自动运行', '自动补水'):
            return True
    column = column_index_from_string(column)
    headers = []
    for previous in range(max(1, row - 5), row):
        cells = layout['rows'][previous - 1]
        if column <= len(cells) and cells[column - 1] not in ('', None):
            headers.append((previous, str(cells[column - 1])))
    for merged in layout.get('merges', []):
        left, top, right, bottom = range_boundaries(merged)
        if left <= column <= right and max(1, row - 5) <= top < row and bottom < row:
            cells = layout['rows'][top - 1]
            if left <= len(cells) and cells[left - 1] not in ('', None):
                headers.append((top, str(cells[left - 1])))
    if not headers:
        return False
    nearest = max(position for position, _ in headers)
    return any(state_parameter(label) for position, label in headers if position == nearest)


def load_climate_cells(filename, kind):
    path = Path(__file__).resolve().parents[1] / 'resources' / filename
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
        if payload.get('version') != 1 or not isinstance(payload.get('items'), list):
            raise ValueError('映射格式无效')
        result, cells_seen = {}, set()
        for item in payload['items']:
            key = (item['scope'], item['profession'], item['point_id'])
            cells, source = item['cells'], item['source_device']
            correct_kind = (kind == 'humidity' and key[0] in ('D', 'E')
                            and re.fullmatch(r'\d{3}-HUM-\d{2}', source)
                            and item['source_name'] == '湿度显示' and item['sheet'] == '恒湿机巡检表') or (
                            kind == 'return_air' and key[0] == 'D' and re.fullmatch(r'\d{3}-CRAC-\d{2}', source)
                            and item['source_name'] in ('1#回风温度', '1#回风湿度') and item['sheet'] == '辅助区空调巡检表 (2)')
            if (key in result or key[1] != '暖通' or not correct_kind or item['target_device'] != source
                    or not item.get('template') or not isinstance(cells, dict)
                    or set(cells) != {'白1', '白2', '夜1', '夜2'}
                    or any(not isinstance(value, str) or not re.fullmatch(r'[A-Z]{1,3}[1-9]\d{0,5}', value) for value in cells.values())):
                raise ValueError('湿度映射记录无效')
            destinations = {(key[0], item['template'], item['sheet'], cell) for cell in cells.values()}
            if len(destinations) != 4 or cells_seen.intersection(destinations):
                raise ValueError('湿度目标单元格重复')
            cells_seen.update(destinations)
            result[key] = item
        return result
    except (OSError, TypeError, KeyError, ValueError, AttributeError):
        logging.exception('确认的暖通原表映射未就绪；原始测点仍可查看和填写')
        return {}


E144_VOLTAGE_ID = '1_0_164_1_604_0'


def _e144_voltage_target(fields, raw, points, configs):
    """Only use the operator-identified E west incomer. Never infer an adjacent meter ID."""
    device = key_name('E', plain(fields.get('设备编号')))
    metric = re.sub(r'[\s_()]', '', unicodedata.normalize('NFKC', plain(fields.get('测点名称')))).lower()
    line_voltage = r'(?:(?:平均|u?(?:ab|bc|ca))?线电压|线电压u?(?:ab|bc|ca)|电压)kv'
    if (device not in {'144-AH-202', '144-AH-202_2#市电进线_电量仪'}
            or plain(fields.get('楼栋')).strip() not in ('', 'E', 'E楼')
            or re.search(r'[ABCD](?:楼|-\d{3})', plain(fields.get('位置')), flags=re.I)
            or not re.fullmatch(line_voltage, metric)):
        return None, '西区 144-AH-202 的设备或电压单位不符'
    try:
        valid = Decimal(raw).is_finite()
    except InvalidOperation:
        valid = False
    if not valid or plain(fields.get('数据完整性')).strip() not in ('', '完整'):
        return None, '西区 144-AH-202 缺少电压实测值'
    target = catalog_locations().get(('E楼', '144-AH-202', '电气', '电气系统西区', '电气系统西区', '电压(kV)'))
    if not target:
        return None, '西区 144-AH-202 电压位置不唯一'
    slots = set(target['cells'].values())
    seen = False
    for collection in (configs, points):
        for row in collection:
            f = row['fields']
            if plain(f.get('测点ID')).strip() == E144_VOLTAGE_ID:
                if collection is points and plain(f.get('专业')).strip() == '电气':
                    if seen:
                        return None, '西区 144-AH-202 电压测点重复'
                    seen = True
                continue
            if (plain(f.get('目标工作表')).strip() != target['sheet']
                    or plain(f.get('目标巡检表')).strip() != target['template']):
                continue
            if any(plain(f.get(name)).strip().upper() in slots
                   for name in ('目标单元格', *ROUND_LOCATION_FIELDS.values())):
                return None, '西区 144-AH-202 电压位置已分配给其他测点'
    return target, ''


def devices_for(scope, rows, point_configs, templates):
    devices, point_rows, configurations = {}, [], {}
    for row in point_configs:
        fields = row['fields']
        key = (plain(fields.get('专业')).strip(), plain(fields.get('测点ID')).strip())
        if key[1]:
            configurations[key] = fields if key not in configurations else {}
    for row in rows:
        fields = row['fields']
        record_type = plain(fields.get('记录类型'))
        if record_type == '测点明细':
            point_rows.append(row)
        elif record_type == '设备巡检':
            name = plain(fields.get('设备编号')).strip()
            profession = plain(fields.get('专业')).strip()
            if not name:
                raise RiskError('设备巡检记录缺少设备编号。', 503)
            key = (profession, key_name(scope, name))
            device = devices.setdefault(key, {'id': f'{scope}:{key[0]}:{key[1]}', 'name': name, 'scope': scope,
                                               'profession': profession, 'sections': [], 'points': []})
            values = {name: value if isinstance(value, (int, float)) else plain(value)
                      for name, value in fields.items() if name not in DEVICE_METADATA}
            # Feishu omits empty cells from a record.  The source explicitly lists
            # missing fields, so retain those parameters as editable blanks.
            for missing in re.split(r'[、,，;；\n]+', plain(fields.get('缺少源数据'))):
                missing = missing.strip()
                if missing and missing not in DEVICE_METADATA:
                    values.setdefault(missing, '')
            note = plain(fields.get('备注'))
            if note.startswith(INSPECTION_BATCH_PREFIX):
                note = ''
            device['sections'].append({
                'location': plain(fields.get('位置')),
                'form': plain(fields.get('巡检表单')),
                'integrity': plain(fields.get('数据完整性')),
                'missing': plain(fields.get('缺少源数据')),
                'note': note,
                'values': values,
            })
        else:
            raise RiskError('源表出现无法识别的巡检记录类型，请核对后重试。', 503)
    primary = set(devices)
    for row in point_rows:
        fields = row['fields']
        profession = plain(fields.get('专业')).strip()
        name = plain(fields.get('设备编号')).strip()
        location = plain(fields.get('位置'))
        point_id = plain(fields.get('测点ID')).strip()
        e144_voltage = (scope, profession, point_id) == ('E', '电气', E144_VOLTAGE_ID)
        if e144_voltage and not name and plain(fields.get('数据完整性')).strip() == '缺少源数据':
            # Missing-row placeholders from the collector carry no device identity.
            continue
        if not name or not point_id:
            raise RiskError('测点记录缺少设备编号或测点 ID。', 503)
        if LOCAL_POINT_ID.fullmatch(point_id):
            # Configuration is authoritative for values with no collection source.
            continue
        exact = (profession, key_name(scope, name))
        aliases = {key_name(scope, value) for value in (name.split('_', 1)[0], location.rsplit('/', 1)[-1])}
        candidates = {(profession, value) for value in aliases} & primary
        key = exact if exact in primary or len(candidates) != 1 else next(iter(candidates))
        # The user confirmed HVDC source suffix 2 corresponds to form suffix 1
        # in D and E. An exact source device always wins; never create a target.
        normalized = key_name(scope, name.split('_', 1)[0])
        confirmed = re.fullmatch(r'(\d{3}-HVDC-\d{2})2', normalized) if scope in ('D', 'E') and profession == '电气' else None
        target = (profession, confirmed.group(1) + '1') if confirmed else None
        if exact not in primary and (profession, normalized) not in primary and target in primary:
            key = target
        device = devices.setdefault(key, {'id': f'{scope}:{key[0]}:{key[1]}', 'name': name, 'scope': scope,
                                           'profession': profession, 'sections': [], 'points': []})
        config_key = (profession, point_id)
        config = configurations.get(config_key, {})
        ambiguous_config = config_key in configurations and not config
        target_source = config if config else fields
        template, sheet, cell = [plain(target_source.get(k)).strip() for k in LOCATION_FIELDS]
        explicit_cells = {slot:plain(target_source.get(field)).strip() for slot,field in ROUND_LOCATION_FIELDS.items()}
        point_name = plain(config.get('测点名称')) or plain(fields.get('测点名称')) or point_id
        lookup = ({**confirmed_hvdc_cells(), **confirmed_electrical_environment_cells(), **confirmed_svg_cells(), **confirmed_dc_screen_cells()} if profession == '电气' else
                  {**confirmed_humidity_cells(), **confirmed_return_air_cells(), **confirmed_chiller_cells()} if profession == '暖通' else {})
        mapped = lookup.get((scope, profession, point_id))
        verified_mapping = (mapped and normalized == mapped['source_device']
                            and (not mapped.get('source_device_full') or key_name(scope, name) == mapped['source_device_full'])
                            and point_name == mapped['source_name'])
        round_cells, mapping_issue = {}, ''
        if any(explicit_cells.values()):
            try:
                round_cells = validate_round_locations(scope, profession, template, sheet, explicit_cells)
                cell = next(iter(round_cells.values()), '')
            except (OSError, ValueError, TypeError, KeyError, AttributeError) as error:
                mapping_issue = str(error) or '四轮目标位置无法核验'
        elif (verified_mapping and template == mapped['template'] and sheet.strip() == mapped['sheet'].strip()
              and cell == mapped['cells'].get('白1')):
            # Use the separately verified four-round mapping, not a guessed offset
            # from the old single location. Mismatched configuration stays blocked.
            round_cells = dict(mapped['cells'])
        elif template or sheet or cell:
            mapping_issue = '尚未配置四轮目标位置'
        elif verified_mapping:
            template, sheet = mapped['template'], mapped['sheet']
            round_cells = dict(mapped['cells'])
            cell = round_cells['白1']
        reading = fields.get('测点值')
        raw_value = plain(fields.get('测点原始值')) if '测点原始值' in fields else None
        if e144_voltage and not ambiguous_config and (not config or config.get('启用') is True):
            raw = fields.get('测点原始值', reading)
            raw_value = str(raw) if type(raw) in (int, float) else plain(raw).strip()
            target, issue = _e144_voltage_target(fields, raw_value, point_rows, point_configs)
            if issue:
                round_cells, cell, mapping_issue = {}, '', issue
            elif round_cells and (template != target['template'] or sheet != target['sheet']
                                  or any(target['cells'].get(slot) != address for slot, address in round_cells.items())):
                round_cells, cell, mapping_issue = {}, '', '西区 144-AH-202 的电压位置与原表不一致'
            elif not any(explicit_cells.values()) and (not (template or sheet or cell) or
                    (template == target['template'] and sheet == target['sheet'] and cell in target['cells'].values())):
                # Old configurations have one anchor (usually L6). Use the
                # template's four verified addresses, not offsets from the anchor.
                template, sheet = target['template'], target['sheet']
                round_cells = dict(target['cells'])
                cell, mapping_issue = round_cells['白1'], ''
        if ambiguous_config:
            mapping_issue = '测点配置重复，请核对配置后再使用自动值'
        corrected_value = plain(fields.get('测点修正值')) or None
        value_type = plain(config.get('测点类型') or fields.get('测点类型'))
        if value_type == '直接填充':
            reading = corrected_value if corrected_value is not None else raw_value if raw_value is not None else reading
        if ambiguous_config or (e144_voltage and mapping_issue):
            reading = ''
        point = {
            'id': row['record_id'], 'point_id': point_id,
            'name': point_name,
            'location': location, 'path': plain(config.get('测点路径')) or plain(fields.get('测点路径')),
            'value': reading if isinstance(reading, (int, float)) else plain(reading),
            'raw_value': raw_value,
            'corrected_value': corrected_value,
            'sampled': fields.get('采样时间'), 'integrity': plain(fields.get('数据完整性')),
            # Feishu omits unchecked checkboxes. For an identified config row,
            # omission means False; absence of the whole row remains unknown.
            'enabled': (config.get('启用') is True) if config else None,
            'baseline': (config.get('基线测点') is True) if config else None,
            'user_enabled': config.get('用户主动启用') is True,
            'note': plain(config.get('测点备注')) or plain(fields.get('测点备注')),
            'value_type': value_type,
            'status_normal': '' if ambiguous_config else plain(target_source.get('状态正常值')),
            'status_abnormal': '' if ambiguous_config else plain(target_source.get('状态异常值')),
            'status_stopped': '' if ambiguous_config else plain(target_source.get('状态未运行值')),
            'status_intervals': '' if ambiguous_config else plain(
                target_source.get('状态区间规则')),
            'template': template, 'sheet': sheet, 'cell': cell,
            'round_cells': round_cells, 'mapping_issue': mapping_issue,
            'template_known': template in templates.get((scope, profession), []),
        }
        if verified_mapping and mapped.get('shared_plate_cell') and template == mapped['template'] and sheet.strip() == CHILLER_SHEET:
            point['shared_plate_cell'] = mapped['shared_plate_cell']
        device['points'].append(point)
    # A raw point and a catalog field can represent the same verified form cell.
    # Fill only a missing frozen reference from an unambiguous nonempty point;
    # never rewrite the source table or replace an existing device value.
    try:
        catalog = catalog_locations()
        targets = {}
        for device in devices.values():
            for section in device['sections']:
                for field in section['values']:
                    item = catalog.get((scope + '楼', device['name'], device['profession'], section['location'],
                                        section['form'].strip(), field))
                    if item:
                        target = (item['template'], item['sheet'].strip(), item['cells'].get('白1'))
                        targets.setdefault(target, []).append((device, section, field))
        point_values, shared_plate_values = {}, {}
        for device in devices.values():
            for point in device['points']:
                cells = point.get('round_cells') or {}
                value = source_text(point['value']).strip()
                try:
                    numeric = bool(value) and Decimal(value).is_finite()
                except InvalidOperation:
                    numeric = False
                if cells and point.get('enabled') is not False and numeric:
                    target = (point['template'], point['sheet'].strip(), cells.get('白1'))
                    point_values.setdefault(target, []).append((device, point))
                    if shared_cell := point.get('shared_plate_cell'):
                        shared_target = (*target[:2], shared_cell)
                        shared_plate_values.setdefault(shared_target, []).append((device, point))
        for target, sections in targets.items():
            if len(sections) != 1:
                continue
            device, section, field = sections[0]
            if source_text(section['values'][field]).strip():
                continue
            readings = []
            direct = point_values.get(target, [])
            shared = shared_plate_values.get(target, [])
            candidates = direct or (shared if len(shared) == 1 else [])
            for source_device, point in candidates:
                raw = point['value']
                oil = re.fullmatch(r'([1-9]\d*)#油箱体积', point['name'])
                if oil and field == '柴油液位(cm)':
                    if (device['name'] != oil.group(1) + '#柴发'
                            or key_name(scope, source_device['name']) not in ('燃油自控系统','178-燃油自控系统')):
                        continue
                    raw = str((Decimal(source_text(raw)) / 10).quantize(Decimal('0.01'),rounding=ROUND_HALF_UP))
                readings.append(raw)
            if readings and all(same_reading(readings[0], value) for value in readings[1:]):
                section['values'][field] = readings[0]
                if not direct:
                    section.setdefault('shared_temperature_points', {})[field] = candidates[0][1]['point_id']
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        logging.exception('巡检原表交叉匹配未就绪，保留来源原值')
    return list(devices.values())


def configured_form_devices(scope, devices, configs):
    """Adopt source-less configuration without duplicating existing workbook cells."""
    form_devices = omit_occupied_form_cells(copy.deepcopy(supplemental_form_devices(scope)), devices)
    catalogue = catalog_locations()
    owners = {}

    def key(item, cells):
        return item['template'], item['sheet'].strip(), tuple(sorted(cells.items()))

    occupied = {(point['template'], point['sheet'].strip(), address)
                for device in devices for point in device['points']
                for address in (point.get('round_cells') or {}).values()}
    for device in devices:
        for section in device['sections']:
            if deferred_catalog_section(device, section):
                continue
            for name, value in section['values'].items():
                target = catalogue.get((scope + '楼', device['name'], device['profession'], section['location'],
                                        section['form'].strip(), name))
                if target is None:
                    continue
                identity = key(target, target['cells'])
                if identity not in owners and value in ('', None):
                    owners[identity] = (section, name)
                else:
                    owners[identity] = None
    for device in form_devices:
        for point in device['points']:
            identity = key(point, point['round_cells'])
            owners[identity] = (point, None) if identity not in owners else None
    seen = Counter(plain(row['fields'].get('测点ID')).strip() for row in configs)
    pending = {}
    conflicts = set()
    for row in configs:
        fields = row['fields']
        point_id = plain(fields.get('测点ID')).strip()
        if not LOCAL_POINT_ID.fullmatch(point_id) or seen[point_id] != 1:
            continue
        building = plain(fields.get('楼栋')).strip()
        if building and building not in (scope, scope + '楼'):
            continue
        profession = plain(fields.get('专业')).strip()
        template, sheet, _ = [plain(fields.get(name)).strip() for name in LOCATION_FIELDS]
        cells = {slot: plain(fields.get(field)) for slot, field in ROUND_LOCATION_FIELDS.items()}
        source = plain(fields.get('测点来源'))
        if source not in LOCAL_POINT_SOURCES:
            continue
        try:
            verified = validate_round_locations(scope, profession, template, sheet, cells)
            if sheet == '暖通冷机系统巡检表' and verified:
                verified = dict.fromkeys(ROUND_LOCATION_FIELDS, next(iter(verified.values())))
            if set(verified) != set(ROUND_LOCATION_FIELDS):
                continue
        except (ValueError, TypeError, KeyError):
            continue
        target = {'template': template, 'sheet': sheet}
        identity = key(target, verified)
        coords = {(template, sheet, address) for address in verified.values()}
        if identity in pending:
            conflicts.add(identity)
        pending[identity] = (row, point_id, profession, source, target, verified, coords)
    unique_locations = Counter(cell for identity, entry in pending.items() if identity not in conflicts
                               for cell in entry[-1])
    owner_locations = Counter((template, sheet, address) for template, sheet, cells in owners
                              for address in {address for _, address in cells})
    for identity, (row, point_id, profession, source, target, cells, coords) in pending.items():
        if (identity in conflicts or any(unique_locations[cell] > 1 for cell in coords)
                or any(owner_locations[cell] > int(identity in owners) for cell in coords)
                or coords & occupied or identity in owners and owners[identity] is None):
            continue
        fields = row['fields']
        enabled = fields.get('启用') is True
        fixed = plain(fields.get('固定值'))
        if source == 'fixed_value':
            try:
                if not fixed or not Decimal(fixed).is_finite():
                    continue
            except InvalidOperation:
                continue
        if source == 'fixed_status' and fixed not in STATE_VALUES.values():
            continue
        settings = {'source_kind': source, 'fixed_value': fixed, 'value_type': '数值' if source == 'fixed_value' else '状态',
                    'enabled': enabled, 'configured_point_id': point_id}
        if identity in owners:
            record, parameter = owners[identity]
            if parameter is None:
                record.update(settings, value=fixed if source == 'fixed_value' else '')
            else:
                record.setdefault('form_point_settings', {})[parameter] = settings
            continue
        if not enabled:
            continue
        name = plain(fields.get('测点名称') or fields.get('测点备注')).strip()
        if not name:
            continue
        point = {**settings, **target, 'id': point_id, 'point_id': point_id, 'name': name, 'location': '',
                 'path': '', 'value': fixed if source == 'fixed_value' else '', 'sampled': None, 'integrity': '',
                 'baseline': False, 'user_enabled': fields.get('用户主动启用') is True, 'note': '',
                 'cell': cells['白1'], 'round_cells': cells, 'template_known': True}
        form_devices.append({'id': f'{scope}:{profession}:{point_id}', 'name': name, 'scope': scope,
                             'profession': profession, 'form_only': True, 'sections': [], 'points': [point]})
    return form_devices


def apply_handover_readings(scope, batch, rows, start, slot, end, sealed, *, saved_pressures=None, include_modes=True):
    """Fill existing original-form points with verified, time-bounded supplementary data."""
    candidates = {}
    duplicate = set()
    for row in rows:
        fields = row['fields']
        source = plain(fields.get('测点来源')).strip()
        if (source not in HANDOVER_POINT_SOURCES or plain(fields.get('楼栋')) != scope + '楼'
                or plain(fields.get('专业')) != '暖通' or plain(fields.get('记录类型')) != '测点明细'
                or not LOCAL_POINT_ID.fullmatch(plain(fields.get('测点ID')).strip())):
            continue
        timestamp = fields.get('采样时间')
        if type(timestamp) is not int or not (slot if source == HANDOVER_PRESSURE else start) <= timestamp < end or timestamp > sealed:
            continue
        template, sheet, cell = (plain(fields.get(name)).strip() for name in LOCATION_FIELDS)
        if sheet != CHILLER_SHEET or any(plain(fields.get(field)).strip() != cell for field in ROUND_LOCATION_FIELDS.values()):
            continue
        value = plain(fields.get('测点值')).strip()
        if source == HANDOVER_MODE:
            if not include_modes or not re.fullmatch(r'[K-P][789]', cell) or value not in ('√', '△', '/'):
                continue
        else:
            if not re.fullmatch(r'(?:[B-G](?:17|19|24|25)|[K-P](?:24|25))', cell):
                continue
            try:
                if len(value) > 24 or not re.fullmatch(r'[+-]?\d+(?:\.\d+)?', value) or not Decimal(value).is_finite():
                    continue
            except InvalidOperation:
                continue
        key = (template, cell)
        if key in candidates:
            duplicate.add(key)
        candidates[key] = (source, timestamp, value, plain(fields.get('测点备注')).strip())
    for key in duplicate:
        candidates.pop(key, None)
    # A unit mode is one observation. Never show a partial set of mode marks.
    towers = {}
    for (template, cell), (source, stamp, _, _) in list(candidates.items()):
        if source != HANDOVER_MODE:
            continue
        keys = [(template, cell[0] + row) for row in '789']
        group = [candidates.get(key) for key in keys]
        if (any(item is None or item[:2] != (source, stamp) for item in group)
                or sorted(item[2] for item in group) not in (['/', '/', '√'], ['/', '/', '/'], ['△', '△', '△'])):
            for key in keys:
                candidates.pop(key, None)
        elif all(item[2] == '△' for item in group):
            for key, item in zip(keys, group):
                candidates[key] = (item[0], item[1], '/', item[3])
            towers[(template, cell[0] + '4')] = (stamp, '△')
        else:
            towers[(template, cell[0] + '4')] = (stamp, '√' if any(item[2] == '√' for item in group) else '△')
    if not candidates:
        return False
    owners = {}
    occupied = {(point.get('template'), point.get('cell'))
                for device in batch.get('devices', []) for point in device['points']
                if str(point.get('sheet', '')).strip() == CHILLER_SHEET and point.get('round_cells')}
    locations = catalog_locations()
    for device in batch.get('devices', []):
        if device.get('scope') != scope or device.get('profession') != '暖通':
            continue
        for section in device['sections']:
            for name, value in section['values'].items():
                target = locations.get((scope + '楼', device['name'], '暖通', section['location'],
                                        section['form'].strip(), name))
                if not target or target['sheet'].strip() != CHILLER_SHEET:
                    continue
                key = (target['template'], target['cells'].get('白1'))
                settings = section.get('form_point_settings', {}).get(name, {})
                eligible = (value in ('', None) and settings.get('enabled') is not False
                            and settings.get('source_kind') not in ('fixed_value', 'fixed_status'))
                owners.setdefault(key, []).append((section, name) if eligible else None)
    changed = False
    for key, match in candidates.items():
        owner = owners.get(key, [])
        if key in occupied or len(owner) != 1 or not owner[0]:
            continue
        section, name = owner[0]
        source, timestamp, value, note = match
        readings = section.setdefault('handover_readings', {})
        if (readings.get(name, {}).get('sampled') or 0) >= timestamp:
            continue
        readings[name] = {'source': source, 'sampled': timestamp, 'value': value, 'note': note}
        changed = True
    for device in batch.get('form_devices', []):
        if device.get('scope') != scope or device.get('profession') != '暖通':
            continue
        for point in device['points']:
            if (str(point.get('sheet', '')).strip() != CHILLER_SHEET or point.get('enabled') is False
                    or point.get('source_kind') in ('fixed_value', 'fixed_status') or point.get('value') not in ('', None)):
                continue
            key = (point.get('template'), point.get('cell'))
            match = candidates.get(key) if key not in owners and key not in occupied else None
            if not match:
                continue
            source, timestamp, value, note = match
            if (source == HANDOVER_MODE) != (point.get('value_type') == '状态'):
                continue
            if (point.get('sampled') or 0) >= timestamp:
                continue
            point.update(handover_source=source, handover_value=value, sampled=timestamp, note=note)
            changed = True
    if towers:
        template = next((item['name'] for item in original_templates()
                         if item['scope'] == scope and item['profession'] == '暖通'), '')
        marks = dict(batch.get('operating_marks') or {})
        samples = dict(batch.get('handover_tower_samples') or {})
        updated = False
        for (book, cell), (stamp, value) in towers.items():
            if (template and book == template and stamp > samples.get(cell, 0)
                    and (cell in samples or not marks.get(cell))):
                samples[cell] = stamp
                marks[cell] = value
                # Temperature is valid in all three running modes. Mask it only
                # when the same unit is confirmed stopped.
                for row in (14, 15):
                    temperature = cell[0] + str(row)
                    if value == '△':
                        marks[temperature] = '/'
                    else:
                        marks.pop(temperature, None)
                updated = True
        if updated:
            batch['handover_tower_samples'] = samples
            apply_operating_marks(scope, batch, marks, template=template, saved_pressures=saved_pressures)
            changed = True
    return changed


def state_parameter(name, value_type=''):
    if value_type in ('数值', '直接填充'):
        return False
    return value_type == '状态' or bool(re.search(
        r'运行状态|启停状态|开关状态|设备状态|工作状态|报警状态|告警状态|有无(?:滴漏|异常|存油)', name))


def state_reference(value, point=None):
    raw = source_text(value).strip()
    if point is None:
        if raw in ('√', '×', '△'):
            return raw
        if raw == 'Δ':
            return '△'
    if point is not None:
        if point.get('handover_source') == HANDOVER_MODE:
            return point.get('handover_value', '')
        if point.get('source_kind') in ('fixed_status', 'manual_status'):
            fixed = point.get('fixed_value')
            return fixed if point['source_kind'] == 'fixed_status' and fixed in STATE_VALUES.values() else ''
        # Formatted measurements are not a reliable substitute for the exact
        # raw value used by a configured state rule.
        original = point.get('corrected_value')
        if original is None:
            original = point.get('raw_value')
        if original is None:
            return ''
        raw = original
    matches = []
    for key, symbol in (('status_normal', '√'), ('status_abnormal', '×'), ('status_stopped', '△')):
        try:
            values = json.loads((point or {}).get(key) or '[]')
            if isinstance(values, list) and all(isinstance(item, str) for item in values) and raw and raw in values:
                matches.append(symbol)
        except (TypeError, ValueError):
            pass
    try:
        intervals = json.loads((point or {}).get('status_intervals') or '[]')
        number_text = raw.strip()
        if re.fullmatch(r'[+-]?\d{1,3}(?:,\d{3})+(?:\.\d+)?', number_text):
            number_text = number_text.replace(',', '')
        if intervals and len(number_text) <= 48 and re.fullmatch(
                r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]{1,3})?', number_text):
            number = Decimal(number_text)
            parsed = [(Decimal(item['min']), Decimal(item['max']), STATE_VALUES[item['status']]) for item in intervals]
            parsed.sort()
            if (all(lo.is_finite() and hi.is_finite() and lo <= hi for lo, hi, _ in parsed)
                    and all(a[1] < b[0] for a, b in zip(parsed, parsed[1:]))):
                matches.extend(symbol for lo, hi, symbol in parsed if lo <= number <= hi)
    except (AttributeError, KeyError, TypeError, ValueError, InvalidOperation):
        return ''
    matches = set(matches)
    return next(iter(matches)) if len(matches) == 1 else ''


def parameters(device):
    rows = []
    for index, section in enumerate(device['sections']):
        if deferred_catalog_section(device, section):
            continue
        values = dict(section['values'])
        # An active round created before this fix may lack omitted fields in its
        # frozen snapshot; add only fields the source explicitly marked missing.
        for name in re.split(r'[、,，;；\n]+', section.get('missing') or ''):
            name = name.strip()
            if name and name not in DEVICE_METADATA:
                values.setdefault(name, '')
        for name, value in values.items():
            mapping=catalog_locations().get((device.get('scope','')+'楼',device['name'],device['profession'],section['location'],section['form'].strip(),name))
            if mapping and all_cells_excluded(mapping['template'],mapping['sheet'],mapping['cells']):
                continue
            settings = section.get('form_point_settings', {}).get(name)
            if settings and not settings.get('enabled'):
                continue
            is_state = state_parameter(name, (settings or {}).get('value_type', ''))
            mode_cell = bool(mapping and mapping['sheet'].strip() == CHILLER_SHEET
                             and re.fullmatch(r'[K-P][789]', mapping['cells'].get('白1') or ''))
            is_state = is_state or mode_cell
            handover = section.get('handover_readings', {}).get(name)
            operating = section.get('operating_values', {})
            reference = handover['value'] if handover else state_reference(value, settings) if is_state else (
                settings['fixed_value'] if settings else value)
            if is_state and not reference and not settings:
                # A device field and a configured point may refer to the same
                # original cells. Only reuse a uniquely verified state mapping.
                try:
                    key = (device['scope'] + '楼', device['name'], device['profession'], section['location'],
                           section['form'].strip(), name)
                    target = catalog_locations().get(key)
                    matches = [point for point in device['points'] if target and point.get('enabled') is not False
                               and point.get('template') == target['template']
                               and str(point.get('sheet') or '').strip() == target['sheet'].strip()
                               and point.get('round_cells') == target['cells']]
                    if len(matches) == 1:
                        reference = state_reference(matches[0]['value'], matches[0])
                except (OSError, TypeError, KeyError, ValueError, AttributeError):
                    pass
            row = {'id': f's:{index}:{name}', 'name': name,
                   'reference': operating.get(name, reference), 'operating': name in operating,
                   'source_reference': value if is_state else None, 'value_type': '状态' if is_state else '数值',
                   'section': index, 'mode_cell': mode_cell, 'handover': handover}
            if mapping and settings and settings.get('enabled') is True and settings.get('configured_point_id'):
                row['configured_target'] = {
                    'template': mapping['template'], 'sheet': mapping['sheet'].strip(),
                    'round_cells': mapping['cells'],
                }
            rows.append(row)
    for point in device['points']:
        if deferred_point(device, point):
            continue
        is_state = state_parameter(point['name'], point.get('value_type', ''))
        mode_cell = (str(point.get('sheet', '')).strip() == CHILLER_SHEET
                     and bool(re.fullmatch(r'[K-P][789]', point.get('cell') or '')))
        reference = state_reference(point['value'], point) if is_state else point.get('handover_value', point['value'])
        row = {'id': 'p:' + point['id'], 'name': point['name'],
               'reference': point.get('operating_value', reference), 'operating': 'operating_value' in point,
               'source_reference': (point.get('raw_value') if point.get('raw_value') is not None else point['value']) if is_state else None,
               'value_type': '状态' if is_state else '数值',
               'point': point['id'], 'read_only': point.get('enabled') is False, 'mode_cell': mode_cell}
        if (device.get('form_only') and is_state and point.get('enabled') is True and point.get('round_cells')
                and not point.get('mapping_issue')
                and str(point.get('sheet') or '').strip() == CHILLER_SHEET and point.get('cell') in AUXILIARY_STATE_CELLS):
            row['configured_target'] = {key: point[key] for key in ('template', 'sheet', 'round_cells')}
        rows.append(row)
    for parameter in rows:
        if manual_state_binding(device, parameter):
            parameter.update(reference='√', default_state=True)
    return rows


def review_parameter_identities(device):
    """Stable identities of review rows, independent of source record ids.

    Point rows key on the configured point id only: renaming a point in the
    configuration must not orphan saved human values.
    """
    identities = {}
    for row in parameters(device):
        if 'point' in row:
            point = next((item for item in device['points'] if item['id'] == row['point']), {})
            identities[row['id']] = ('point', point.get('point_id'))
        else:
            section = device['sections'][row['section']]
            identities[row['id']] = ('section', section.get('location'), section.get('form'), row['name'])
    return identities


def remap_review_values(old_devices, new_devices, reviews, orphan_identities=None):
    """Carry human review values across a live batch replacement.

    Values whose parameter disappeared (point removed from configuration) are
    kept under their original key together with a recorded identity, so they
    stay invisible while removed and revive unchanged when the point returns
    -- even when the producer assigned a fresh source record id on re-add.
    Returns ``(remapped_reviews, orphan_identities)``.
    """
    ledger = {device_id: dict(rows) for device_id, rows in (orphan_identities or {}).items()}
    if not reviews:
        return reviews, ledger
    old_ids = {device['id']: review_parameter_identities(device) for device in old_devices}
    new_ids = {}
    for device in new_devices:
        new_ids[device['id']] = {identity: row_id
                                 for row_id, identity in review_parameter_identities(device).items()}
    remapped = {}
    for device_id, review in reviews.items():
        source = dict(old_ids.get(device_id, {}))
        source.update({row_id: tuple(identity) for row_id, identity in
                       (ledger.get(device_id) or {}).items()})
        targets = new_ids.get(device_id, {})
        carried = dict(review.get('values') or {})
        inherited = dict(review.get('inherited_states') or {})
        device_orphans = dict(ledger.get(device_id) or {})
        for row_id, value in list(carried.items()):
            target = targets.get(source.get(row_id))
            if target == row_id:
                device_orphans.pop(row_id, None)
                continue
            if target:
                carried.pop(row_id, None)
                carried[target] = value
                if row_id in inherited:
                    inherited[target] = inherited.pop(row_id)
                device_orphans.pop(row_id, None)
                continue
            identity = source.get(row_id)
            if identity:
                device_orphans[row_id] = list(identity)
        if device_orphans:
            ledger[device_id] = device_orphans
        else:
            ledger.pop(device_id, None)
        remapped[device_id] = {**review, 'values': carried}
        if 'inherited_states' in review:
            remapped[device_id]['inherited_states'] = inherited
    return remapped, ledger


def display_device(device):
    return {**device, 'parameters': parameters(device),
            'deferred_sections': [index for index, section in enumerate(device['sections'])
                                  if deferred_catalog_section(device, section)]}


def manual_state_binding(device, parameter):
    """A manual state belongs to one device/parameter and its complete four-round mapping."""
    if (parameter.get('value_type') != '状态' or parameter.get('read_only')
            or parameter.get('mode_cell') or parameter.get('operating')):
        return None
    if parameter.get('reference') not in ('',None) and not parameter.get('default_state'):
        return None
    if 'point' in parameter:
        point=next((p for p in device['points'] if p['id']==parameter['point']),None)
        if not point or point.get('enabled') is False:return None
        if state_has_automatic_input(point):
            return None
        identity=['point',point.get('point_id'),point.get('name')]
        target=[point.get('template'),str(point.get('sheet') or '').strip(),point.get('round_cells')]
    else:
        section=device['sections'][parameter['section']]
        item=catalog_locations().get((device['scope']+'楼',device['name'],device['profession'],section['location'],section['form'].strip(),parameter['name']))
        if not item:return None
        if state_has_automatic_input(section.get('form_point_settings', {}).get(parameter['name'], {})):
            return None
        # A catalogue field backed by a real state rule keeps its live source.
        for point in device['points']:
            if (point.get('enabled') is not False and point.get('template') == item['template']
                    and str(point.get('sheet') or '').strip() == item['sheet'].strip()
                    and point.get('round_cells') == item['cells'] and state_has_automatic_input(point)):
                return None
        identity=['section',section['location'],section['form'],parameter['name']]
        target=[item['template'],item['sheet'].strip(),item['cells']]
    if not all(target):return None
    if target[1] == CHILLER_SHEET and any(re.fullmatch(r'[K-P]4', str(cell or '')) for cell in target[2].values()):
        return None
    key = hashlib.sha256(json.dumps([device['scope'],device['id'],identity,target],
                                    ensure_ascii=False,sort_keys=True).encode()).hexdigest()
    return key, target


def manual_state_key(device, parameter):
    binding = manual_state_binding(device, parameter)
    return binding[0] if binding else None


def state_has_automatic_input(point):
    if point.get('source_kind') == 'fixed_status' or point.get('handover_source') == HANDOVER_MODE:
        return True
    for field in ('status_normal', 'status_abnormal', 'status_stopped', 'status_intervals'):
        try:
            rule = json.loads(point.get(field) or '[]')
            if not isinstance(rule, list) or rule:
                return True
        except (TypeError, ValueError):
            return True
    return False


def inherit_manual_states(state, active, scope):
    saved=state.get('manual_states',{})
    if not saved:return
    reviews=copy.deepcopy(active.get('reviews') or {})
    for device in review_devices(active,scope):
        prior = reviews.get(device['id'], {})
        values = dict(prior.get('values') or {})
        inherited = dict(prior.get('inherited_states') or {})
        for param in parameters(device):
            key=manual_state_key(device,param)
            remembered=saved.get(key,{}) if key else {}
            pid = param['id']
            previous = inherited.get(pid)
            if previous and (not key or not remembered or previous.get('state_key', key) != key):
                inherited.pop(pid)
                values.pop(pid, None)
            if pid in values or remembered.get('value') not in STATE_VALUES.values():
                continue
            values[pid]=remembered['value'];inherited[pid]={**remembered, 'state_key': key}
        if values or prior:
            latest_note=max((item for item in inherited.values() if item['value']=='×' and item.get('note')),
                            key=lambda item:item.get('at',0),default={}).get('note','')
            review={'revision':0,'actor':'', **prior, 'values':values,'inherited_states':inherited}
            if not review['actor']:
                review.update(result='异常' if '×' in values.values() else '', note=latest_note)
            reviews[device['id']]=review
    if reviews:active['reviews']=reviews


def adopt_manual_state_overrides(state, active, scope):
    """Promote an active round's direct edits when its cells acquire a manual point."""
    if not active.get('sheet_overrides'):
        return
    slot = active['duty']['shift'] + str(active['round'])
    overrides = {(item['template'], item['sheet'].strip(), item['cell']): item
                 for item in active['sheet_overrides']}
    candidates = {}
    for device in review_devices(active, scope):
        for param in parameters(device):
            binding = manual_state_binding(device, param)
            if not binding:
                continue
            key, (template, sheet, cells) = binding
            coordinate = (template, sheet, cells.get(slot))
            if coordinate in overrides:
                candidates.setdefault(coordinate, []).append((device['id'], param['id'], key))
    for coordinate, owners in candidates.items():
        if len(owners) != 1:
            continue
        item = overrides[coordinate]
        value = item.get('value')
        if value not in ('', *STATE_VALUES.values()):
            continue
        device_id, parameter_id, key = owners[0]
        reviews = active.setdefault('reviews', {})
        review = reviews.setdefault(device_id, {'values': {}, 'revision': 0, 'result': '', 'note': '', 'actor': ''})
        if parameter_id in review['values']:
            continue
        actor = item.get('actor', '')
        note = item.get('note', '') if value == '×' else ''
        if not valid_cell_text(note, 1000):
            note = ''
        review['values'][parameter_id] = value
        review['actor'] = actor
        review['revision'] += 1
        if value == '×':
            review.update(result='异常', note=note)
        saved = state.setdefault('manual_states', {})
        if value:
            saved[key] = {'value': value, 'actor': actor, 'at': item.get('at', 0),
                          'round_id': active['id'], 'note': note}
        else:
            saved.pop(key, None)
        overrides.pop(coordinate)
    active['sheet_overrides'] = list(overrides.values())


def remember_manual_states(state, active, devices, before, reviews, submitted, actor):
    saved=dict(state.get('manual_states',{}))
    for device in devices:
        update=submitted.get(device['id'])
        if not isinstance(update,dict):continue
        previous=before.get(device['id'],{}).get('values',{})
        current=reviews.get(device['id'],{})
        for param in parameters(device):
            pid=param['id']
            if pid not in update.get('values',{}):continue
            value=current.get('values',{}).get(pid)
            if value==previous.get(pid) and (value!='×' or current.get('note','')==before.get(device['id'],{}).get('note','')):continue
            key=manual_state_key(device,param)
            if not key:continue
            if value in ('√','×','△'):
                saved[key]={'value':value,'actor':actor,'at':int(time.time()*1000),'round_id':active['id'],
                            'note':current.get('note','') if value=='×' else ''}
            elif value=='':saved.pop(key,None)
    state['manual_states']=saved


def device_profession(device):
    return str(device.get('profession') or '').strip() or '未分类'


def selected_devices(active, scope):
    devices = active['batches'][scope]['devices']
    selected = active.get('professions')
    return [device for device in devices if device_profession(device) in selected] if isinstance(selected, list) else devices


def selected_form_devices(active, scope):
    # Reapply the current omission to persisted snapshots without modifying
    # their original data, including snapshots created before this change.
    devices = omit_occupied_form_cells(active['batches'][scope].get('form_devices', []), [])
    selected = active.get('professions')
    return [device for device in devices if device_profession(device) in selected] if isinstance(selected, list) else devices


def review_devices(active, scope):
    if active.get('worksheet_mode'):
        # A sheet can move between professions without changing its source devices.
        batch = active['batches'][scope]
        return [*batch['devices'], *omit_occupied_form_cells(batch.get('form_devices', []), [])]
    return [*selected_devices(active, scope), *selected_form_devices(active, scope)]


SHEET_PROFESSIONS = ('电气', '暖通')


def sheet_group_key(duty):
    return f'sheet-groups:{duty["scope"]}:{duty["date"]}:{duty["shift"]}'


def default_sheet_groups(scope):
    return {form_sheet_key(item['name'], sheet['name']): item['profession']
            for item in original_templates() if item['scope'] == scope
            for sheet in item['sheets'] if sheet['name'].strip() != '封面'}


def allowed_inspection_sheets(scope, professions, groups=None):
    from .module_access import profession_visible

    groups = groups or {}
    return {key for key, default in default_sheet_groups(scope).items()
            if profession_visible(professions, groups.get(key, default))}


def inspection_templates_for_sheets(templates, allowed):
    result = []
    for template in templates:
        sheets = [sheet for sheet in template['sheets'] if form_sheet_key(template['name'], sheet['name']) in allowed]
        if sheets:
            result.append({**template, 'sheets': sheets})
    return result


def inspection_layout_version(scope, professions, allowed=None):
    if professions is None:
        return template_version()
    # A shift may reassign individual sheets. A cached default layout must
    # never stand in for a different set of visible sheets (or vice versa).
    if allowed is None:
        allowed = allowed_inspection_sheets(scope, professions)
    return digest([template_version(), scope, professions, sorted(allowed)])


@lru_cache(maxsize=12)
def _template_body(scope, professions, version, compressed):
    """Cache only the packaged layout bytes, never a response, a session or a reading."""
    templates = display_templates(scope)
    if professions is not None:
        templates = inspection_templates_for_sheets(templates, allowed_inspection_sheets(scope, professions))
    data = {'version': version, 'scope': scope, 'templates': templates}
    body = JSONResponse({'ok': True, 'data': data}).body
    return gzip.compress(body, compresslevel=5, mtime=0) if compressed else body


def narrow_inspection_progress(data, allowed):
    data['visited_sheets'] = [key for key in data.get('visited_sheets', []) if key in allowed]
    data['presence'] = [value for value in data.get('presence', []) if value.get('sheet') in allowed]


def inspection_history_metadata(row, professions):
    if professions is None:
        return row
    # Archive links and counters refer to the full building workbook.
    return {key: value for key, value in row.items() if key not in {'url', 'confirmed', 'devices', 'abnormal'}}


def narrow_inspection_state(data, scope, professions):
    data['template_version'] = inspection_layout_version(scope, professions)
    data['visible_professions'] = list(professions)
    data['history'] = [inspection_history_metadata(row, professions) for row in data.get('history', [])]
    active = data.get('active')
    if not active:
        return
    allowed = allowed_inspection_sheets(scope, professions, active.get('sheet_groups'))
    narrow_inspection_progress(active, allowed)
    active['other_professions_pending'] = any(not profession_visible(professions, key) and key not in active.get('profession_confirmations', {})
                                              for key in (active.get('professions') or []))
    if isinstance(active.get('manual_sheet_cells'), list):
        active['manual_sheet_cells'] = [cell for cell in active['manual_sheet_cells']
                                       if form_sheet_key(cell['template'], cell['sheet']) in allowed]
    for field in ('available_professions', 'professions'):
        if isinstance(active.get(field), list):
            active[field] = [value for value in active[field] if profession_visible(professions, value)]
    for field in ('profession_confirmations', 'confirmation_invalidations', 'profession_versions'):
        active[field] = {key: value for key, value in active.get(field, {}).items() if profession_visible(professions, key)}
    devices = active['batch']
    for field in ('devices', 'form_devices'):
        devices[field] = [row for row in devices.get(field, []) if profession_visible(professions, row.get('profession'))]
    ids = {row['id'] for field in ('devices', 'form_devices') for row in devices[field]}
    devices['count'] = len(ids)
    active['reviews'] = {key: value for key, value in active.get('reviews', {}).items() if key in ids}
    active['orders'] = {key: [identity for identity in values if identity in ids]
                        for key, values in active.get('orders', {}).items() if key == 'ALL' or profession_visible(professions, key)}


def required_sheets(active, scope, professions=None):
    defaults = default_sheet_groups(scope)
    overrides = active.get('sheet_groups', {})
    return {key for key, default in defaults.items()
            if professions is None or overrides.get(key, default) in professions}


def invalidate_professions(active, reason, scope=None):
    confirmations = active.get('profession_confirmations', {})
    for name, receipt in list(confirmations.items()):
        if scope is None or receipt.get('version') != profession_version(active, scope, name):
            confirmations.pop(name)
            active.setdefault('confirmation_invalidations', {})[name] = reason


def worksheet_parameters(active, scope, sheets):
    targets = {(template, sheet.strip()): sheet for template, sheet in map(json.loads, sheets)}
    layouts = active_form_layouts(active, scope)
    slot = active['duty']['shift'] + str(active['round'])
    catalogue = catalog_locations()
    for device in review_devices(active, scope):
        points = {point['id']: point for point in device['points']}
        for row in parameters(device):
            if row.get('read_only'):
                continue
            if 'section' in row:
                section = device['sections'][row['section']]
                point = catalogue.get((scope + '楼', device['name'], device['profession'], section['location'],
                                       section['form'].strip(), row['name']), {})
                location = point.get('cells', {}).get(slot)
            else:
                point = points.get(row.get('point'), {})
                location = (point.get('round_cells') or {}).get(slot)
            key = (point.get('template'), str(point.get('sheet') or '').strip())
            if not location or key not in targets or cell_excluded(layouts.get((key[0], targets[key]), {}), location):
                continue
            yield device['id'], row, key[0], targets[key], location


def worksheet_review_versions(active, scope, profession):
    sheets = required_sheets(active, scope, [profession])
    targets = {(template, sheet) for template, sheet in map(json.loads, sheets)}
    reviews = active.get('reviews', {})
    payload = []
    for identity, row, template, sheet, location in worksheet_parameters(active, scope, sheets):
        review = reviews.get(identity, {})
        value = review.get('values', {}).get(row['id'], source_text(row['reference']))
        payload.append([template, sheet, location, identity, row['name'],
                        value, review.get('note', '') if value == '×' else ''])
    overrides = [entry for entry in visible_sheet_overrides(active, active_form_layouts(active, scope))
                 if (entry['template'], entry['sheet']) in targets]
    version = [sorted(sheets), sorted(payload), overrides]
    humidifiers = [entry for entry in active.get('manual_sheet_cells', [])
                   if entry.get('humidifier_state') and (entry['template'], entry['sheet']) in targets]
    if humidifiers:
        version.append(humidifiers)
    policy = {key: cells for key, cells in active.get('cell_exemptions', {}).items() if key in sheets}
    if policy:
        version.append(policy)
    batch = active['batches'][scope]
    levels = batch.get('auxiliary_levels')
    if levels and any(template == batch.get('operating_template') and sheet.strip() == CHILLER_SHEET
                      for template, sheet in targets):
        version.append(levels)
    return version


def profession_version(active, scope, profession):
    # Confirmations attest to the readings a profession saw, so live-updated
    # automatic values must invalidate an earlier confirmation.
    if active.get('worksheet_mode'):
        payload = worksheet_review_versions(active, scope, profession)
        return hashlib.sha256(json.dumps(payload, ensure_ascii=False, separators=(',', ':'), sort_keys=True).encode()).hexdigest()
    reviews = active.get('reviews', {})
    devices = [*selected_devices(active, scope),
               *(device for device in selected_form_devices(active, scope) if device['id'] in reviews)]
    payload = []
    for device in devices:
        if device_profession(device) != profession:
            continue
        readings = sorted((row['id'], source_text(row['reference'])) for row in parameters(device))
        payload.append([device['id'], reviews.get(device['id'], {}).get('revision', 0), readings])
    payload.sort(key=lambda item: item[0])
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()


def all_professions_confirmed(active, scope, confirmations):
    return all(confirmations.get(item, {}).get('version') == profession_version(active, scope, item)
               for item in active.get('professions', []))


def review_content(review):
    return {key: review.get(key, default) for key, default in
            (('values', {}), ('result', ''), ('note', ''))}


def source_text(value):
    if value is None:
        return ''
    if isinstance(value, bool):
        return '是' if value else '否'
    return str(value)


def hvac_switch_state(fields):
    """Only explicit, mutually consistent measurements can prove a switch is off."""
    states = set()
    for key in ('测点原始值', '测点修正值', '测点值'):
        value = fields.get(key)
        if isinstance(value, (list, dict)):
            value = plain(value)
        if value is None or value == '':
            continue
        text = str(value).strip()
        if text in ('关闭', '关', '△') or re.fullmatch(r'0(?:\.0+)?', text):
            states.add('off')
        elif text in ('开启', '开', '运行', '√') or re.fullmatch(r'1(?:\.0+)?', text):
            states.add('on')
        else:
            return None
    return states.pop() if len(states) == 1 else None


@lru_cache(maxsize=2)
def aux_fan_targets(scope):
    """Join verified indoor fans to the two readings on the same unit and worksheet."""
    path = Path(__file__).resolve().parents[1] / 'resources' / 'daily_inspection_aux_fans.json'
    targets, occupied = {}, set()
    sheet = AUX_FAN_SHEETS[scope]
    try:
        points = json.loads(path.read_text(encoding='utf-8'))
        catalog = catalog_locations()
        for key, temp in catalog.items():
            building, device, profession, _, form, field = key
            if (building, profession, form, field) != (scope + '楼', '暖通', sheet, '回风温度(℃)'):
                continue
            name = scope + '-' + device
            point_id = points.get(name)
            if not point_id:
                continue
            humidity = catalog.get((*key[:-1], '回风湿度(%)'))
            if (not temp or not humidity or temp['template'] != humidity['template']
                    or point_id in targets or point_id in hvac_switch_map(scope)):
                raise ValueError(f'{name} 的风机或回风位置不唯一')
            slots = {s: (temp['cells'][s], humidity['cells'][s]) for s in ROUND_LOCATION_FIELDS}
            cells = {cell for pair in slots.values() for cell in pair}
            if len(cells) != 8 or occupied.intersection(cells):
                raise ValueError(f'{name} 的回风温湿度位置重复')
            occupied.update(cells)
            targets[point_id] = dict(device=name, template=temp['template'], sheet=sheet, slots=slots)
        return targets
    except (OSError, TypeError, KeyError, ValueError, AttributeError):
        logging.exception('%s楼辅助区风机映射不可用，保留原始读数', scope)
        return {}


def stopped_hvac_cells(scope, batch, slot, start, end, *, manual_humidifiers=False):
    """Freeze this slot's display coordinates from one complete result-table upload."""
    rows = batch['rows']
    sealed = batch['batch']
    marker = validate_source_batch(scope, rows)
    if not marker or marker['upload_time'] != sealed or not start <= sealed < end:
        return []
    mapping = hvac_switch_map(scope)
    fans = E_212_FAN_IDS if scope == 'E' and manual_humidifiers else {}
    if manual_humidifiers:
        mapping = {fans.get(item['device'], point): item for point, item in mapping.items()
                   if item['sheet'] != HUMIDIFIER_SHEET}
    auxiliary = aux_fan_targets(scope)
    mapping = {**mapping, **auxiliary}
    fans = set(fans) | {target['device'] for target in auxiliary.values()}
    states = {}
    device_samples = {}
    devices = {key_name(scope, target['device']) for target in mapping.values()}
    fan_devices = {key_name(scope, name) for name in fans}
    for row in rows:
        fields = row['fields']
        point_id = plain(fields.get('测点ID')).strip()
        if plain(fields.get('记录类型')) != '测点明细':
            continue
        device = key_name(scope, plain(fields.get('设备编号')))
        metric = re.split(r'[（(%％]', plain(fields.get('测点名称')).strip(), maxsplit=1)[0].strip()
        sampled = fields.get('采样时间')
        source_time = fields.get('源文件时间')
        if (device in devices and plain(fields.get('专业')) == '暖通' and not LOCAL_POINT_ID.fullmatch(point_id)):
            # The two collection groups share one sampling instant. A later source file
            # timestamp is normal; a different sampling instant on this device is not.
            if device not in fan_devices or type(sampled) is int and metric not in ('开关机状态', '运行状态'):
                device_samples.setdefault(device, set()).add(sampled if type(sampled) is int else None)
        if point_id not in mapping:
            continue
        target = mapping[point_id]
        fan_speed = target['device'] in fans
        valid = (fields.get('上传日期') == sealed and plain(fields.get('楼栋')) == scope + '楼'
                 and plain(fields.get('专业')) == '暖通'
                 and device == key_name(scope, target['device'])
                 and type(sampled) is int and start <= sampled <= sealed
                 and type(source_time) is int and start <= source_time <= sealed
                 and plain(fields.get('测点来源')).strip() not in LOCAL_POINT_SOURCES | HANDOVER_POINT_SOURCES | {OPERATING_SOURCE}
                 and not plain(fields.get('缺少源数据')).strip()
                 and plain(fields.get('数据完整性')).strip() in ('', '完整'))
        state = None
        if valid and fan_speed:
            source = fields.get('测点原始值')
            raw = (str(source) if type(source) in (float, int) else plain(source)).strip().removesuffix('%').removesuffix('％').strip()
            try:
                speed = Decimal(raw)
                if point_id in auxiliary:
                    label = unicodedata.normalize('NFKC', plain(fields.get('测点名称'))).strip()
                    if (speed.is_finite() and 0 <= speed <= 100
                            and plain(fields.get('单位')).strip() in ('', '%', '％')
                            and re.fullmatch(r'(?:室内)?风机转速(?:[ _]*%|\s*\(%\))?', label)):
                        measured = 'on' if speed > 20 else 'off'
                        verdict = plain(fields.get('状态判定')).strip()
                        if not verdict or verdict == ('√' if measured == 'on' else '△'):
                            state = measured
                elif metric == '室内风机转速' and speed.is_finite() and speed != 5:
                    measured = 'off' if speed < 5 else 'on'
                    configured = {'△': 'off', '√': 'on'}.get(plain(fields.get('状态判定')).strip())
                    if configured == measured:
                        state = configured
            except InvalidOperation:
                pass
        elif valid and not fan_speed:
            state = hvac_switch_state(fields)
        states.setdefault(point_id, set()).add(state)
    groups = {}
    for point_id, observed in states.items():
        target = mapping[point_id]
        if observed == {'off'} and len(device_samples.get(key_name(scope, target['device']), ())) == 1:
            groups.setdefault((target['template'], target['sheet']), []).extend(target['slots'][slot])
    return [{'template': template, 'sheet': sheet, 'cells': cells} for (template, sheet), cells in groups.items()]


def hvac_form_marks(active, layouts):
    """Apply only to this round's blank data anchors in its effective form layout."""
    marks = {}
    if not active.get('hvac_stopped_cells'):
        return marks
    slot = active['duty']['shift'] + str(active['round'])
    for group in active.get('hvac_stopped_cells', ()):
        template, title = group['template'], group['sheet']
        key = (template, title)
        if key not in layouts:
            matches = [k for k in layouts if k[0] == template and k[1].strip() == title.strip()]
            if len(matches) != 1:
                continue
            key = matches[0]
        layout = layouts[key]
        slots = round_rows(layout)
        cells = set()
        for address in group['cells']:
            col, row = coordinate_from_string(address)
            column = column_index_from_string(col)
            if (slots.get(row) == slot and column <= len(layout['rows'][row - 1])
                    and layout['rows'][row - 1][column - 1] in ('', None) and not cell_excluded(layout, address)):
                cells.add(address)
        marks[key] = cells
    return marks


def archive_integer(value):
    if value is None or value == '':
        return None
    try:
        if isinstance(value, bool) or not isinstance(value, (str, int, float)):
            raise ValueError('不是数字')
        number = Decimal(str(value))
        if not number.is_finite() or number != number.to_integral_value() or number < 0:
            raise ValueError('不是非负整数')
        return int(number)
    except (InvalidOperation, ValueError, OverflowError):
        raise RiskError('巡检归档中的数字字段无法核验，请检查原记录。', 422) from None


def merge_reviews(active, devices, submitted, actor):
    if not isinstance(submitted, dict):
        raise RiskError('巡检填写资料格式无效。', 400)
    known = {device['id']: device for device in devices}
    reviews = dict(active.get('reviews', {}))
    changed = False
    for identity, review in submitted.items():
        device = known.get(identity)
        if not device or not isinstance(review, dict) or type(review.get('revision')) is not int:
            raise RiskError('设备清单或填写版本已变化，请刷新后重试。', 409)
        values, result, note = (review.get(key) for key in ('values', 'result', 'note'))
        fields = {item['id']: item for item in parameters(device) if not item.get('read_only')}
        previous = reviews.get(identity, {})
        old_values = previous.get('values') if isinstance(previous.get('values'), dict) else {}
        # Existing values for newly hidden fields are preserved, but clients
        # cannot create or change those hidden fields through an old page.
        hidden_changed = (isinstance(values, dict) and any(
            key not in fields and (key not in old_values or value != old_values[key])
            for key, value in values.items()))
        if (not isinstance(values, dict) or hidden_changed
                or any(not valid_cell_text(value, 160) for value in values.values())
                or any(not valid_review_state(fields[key], value) for key, value in values.items() if key in fields)
                or result not in ('', '正常', '异常') or not valid_cell_text(note, 1000)):
            raise RiskError(f'「{device["name"]}」的现场填写无效，请核对后重试。', 400)
        preserved = {key: value for key, value in old_values.items() if key not in fields}
        normalized = {'values': {**preserved, **{key: value.strip() for key, value in values.items()}},
                      'result': result, 'note': note.strip()}
        if review_content(previous) == normalized:
            continue
        revision = previous.get('revision', 0)
        if revision != review['revision']:
            raise RiskError(f'「{device["name"]}」已被其他页面更新，请刷新并核对。', 409)
        inherited = {key: item for key, item in (previous.get('inherited_states') or {}).items()
                     if normalized['values'].get(key) == old_values.get(key)}
        reviews[identity] = {**normalized, 'revision': revision + 1, 'actor': actor, 'inherited_states': inherited}
        changed = True
    return reviews, active.get('review_version', 0) + int(changed)


def valid_review_state(parameter, value):
    return (parameter.get('value_type') != '状态' or value.strip() in ('', '√', '×', '△')
            or parameter.get('mode_cell') and value.strip() == '/')


def finalize_reviews(devices, reviews, actor, confirmations=None, worksheet_scope=None):
    if not devices:
        raise RiskError('没有可归档的巡检设备。', 409)
    finalized = {}
    for device in devices:
        previous = reviews.get(device['id'], {})
        review = review_content(previous)
        if (any(not valid_cell_text(value, 160) for value in review['values'].values())
                or not valid_cell_text(review['note'], 1000)):
            raise RiskError(f'「{device["name"]}」的读数或备注含无效字符，请重新填写。', 400)
        rows = [item for item in parameters(device) if not item.get('read_only')]
        values = dict(review['values'])
        default_states = []
        for item in rows:
            if item['id'] not in values:
                value = source_text(item['reference'])
                if not valid_cell_text(value, 32767):
                    raise RiskError(f'「{device["name"]}」的源数据含无效字符，请先核对。', 409)
                values[item['id']] = value
                if item.get('default_state'):
                    default_states.append(item['id'])
        complete = bool(rows) and all(values.get(item['id'], '').strip() for item in rows)
        applicable = rows if worksheet_scope is None else [item for item in rows
                     if (device['id'], item['id']) in worksheet_scope]
        states = [values.get(item['id'], '').strip() for item in applicable if item.get('value_type') == '状态']
        if any(not valid_review_state(item, values.get(item['id'], '')) for item in applicable):
            raise RiskError(f'「{device["name"]}」的运行状态需选择 √、× 或 △。', 400)
        if '×' in states and not review['note'].strip():
            raise RiskError(f'「{device["name"]}」有异常状态，请填写备注。', 400)
        signed_by = ({worksheet_scope[device['id'], item['id']] for item in applicable} if worksheet_scope is not None
                     else {device_profession(device)})
        confirmed_by = next(iter(signed_by)) if worksheet_scope is not None and len(signed_by) == 1 else ''
        if worksheet_scope is None:
            confirmed_by = (confirmations or {}).get(device_profession(device), {}).get('actor') or actor
        finalized[device['id']] = {**previous, 'values': values,
            'result': '异常' if '×' in states else review['result'] or ('正常' if complete and len(applicable) == len(rows) else ''),
            'note': review['note'],
            'actor': previous.get('actor') or confirmed_by}
        if default_states:
            finalized[device['id']]['default_states'] = default_states
    return finalized


def active_form_layouts(active, scope):
    return {(template['name'], sheet['name']): sheet
            for template in with_cell_exemptions(original_templates(), active.get('cell_exemptions'))
            if template['scope'] == scope for sheet in template['sheets']}


def visible_sheet_overrides(active, layouts):
    remarks = remark_positions(active['duty']['scope'])
    return [entry for entry in active.get('sheet_overrides', [])
            if (entry['template'], entry['sheet'], entry['cell']) in remarks
            or not cell_excluded(layouts.get((entry['template'], entry['sheet']), {}), entry['cell'])]


def humidifier_positions(active, scope):
    if not active.get('manual_humidifiers'):
        return {}
    duty = active['duty']
    slot = duty['shift'] + str(active['round'])
    layouts = active_form_layouts(active, scope)
    result = {}
    for item in confirmed_humidity_cells().values():
        if item['scope'] != scope:
            continue
        template, sheet, cell = item['template'], item['sheet'], item['cells'][slot]
        if (template, sheet) in layouts and not cell_excluded(layouts[template, sheet], cell):
            result[template, sheet, cell] = item
    return result


def humidifier_readings(active, scope, positions):
    if not positions:
        return {}
    from .daily_inspection_reminders import slot_time, shift_bounds

    duty, number = active['duty'], active['round']
    when = slot_time(duty['date'], duty['shift'], number)
    start = when.replace(hour=when.hour - when.hour % 2, minute=0).timestamp() * 1000
    end = min(DailyInspection.round_cutoff(duty, number).timestamp(), shift_bounds(duty['date'], duty['shift'])[1]) * 1000
    batch = active['batches'][scope]
    rows, sealed = batch.get('rows', []), batch.get('batch')
    if not validate_source_batch(scope, rows) or type(sealed) is not int or not start <= sealed < end:
        return {}
    expected = {item['point_id']: item for item in positions.values()}
    observed = {}
    for row in rows:
        fields = row['fields']
        point = plain(fields.get('测点ID')).strip()
        item = expected.get(point)
        if not item or plain(fields.get('记录类型')) != '测点明细':
            continue
        sampled = fields.get('采样时间')
        valid = (fields.get('上传日期') == sealed and plain(fields.get('楼栋')) == scope + '楼'
                 and plain(fields.get('专业')) == '暖通' and type(sampled) is int and start <= sampled <= sealed
                 and key_name(scope, plain(fields.get('设备编号'))) == key_name(scope, item['source_device'])
                 and not plain(fields.get('缺少源数据')).strip()
                 and plain(fields.get('数据完整性')).strip() in ('', '完整'))
        source = fields.get('测点原始值')
        value = (str(source) if type(source) in (float, int) else plain(source)).strip() if valid else ''
        if value:
            try:
                if not Decimal(value.removesuffix('%').removesuffix('％').strip()).is_finite():
                    value = ''
            except InvalidOperation:
                value = ''
        observed.setdefault(point, set()).add(value)
    return {point: next(iter(values)) for point, values in observed.items() if len(values) == 1 and '' not in values}


def validate_humidifier_edit(edit, position, positions, readings):
    mode = edit.get('humidifier_state')
    if position not in positions:
        if mode is not None:
            raise RiskError('该单元格不属于本轮可填写的恒湿机。', 409)
        return {}
    if mode not in ('on', 'off'):
        raise RiskError('请选择恒湿机开启或关闭。', 400)
    return {'humidifier_state': mode, 'value': '△' if mode == 'off' else readings.get(positions[position]['point_id'], '')}


def require_humidifiers(active, scope, professions):
    if not active.get('worksheet_mode'):
        return
    positions = humidifier_positions(active, scope)
    sheets = required_sheets(active, scope, professions)
    saved = {(item['template'], item['sheet'], item['cell']): item for item in active.get('manual_sheet_cells', [])}
    missing, unsampled = [], []
    for position, item in positions.items():
        template, sheet, cell = position
        if form_sheet_key(template, sheet) not in sheets:
            continue
        edit = saved.get(position, {})
        mode = edit.get('humidifier_state')
        label = f'{item["target_device"]} {cell}'
        if mode not in ('on', 'off'):
            missing.append(label)
        elif mode == 'on' and not edit.get('value'):
            unsampled.append(label)
    if missing:
        raise RiskError(f'恒湿机巡检表还有 {len(missing)} 格未选启停：{"、".join(missing[:4])}。', 409)
    if unsampled:
        raise RiskError(f'有 {len(unsampled)} 台开启的恒湿机缺少本轮湿度实测：{"、".join(unsampled[:4])}。', 409)


class DailyInspection:
    PROBE_INTERVAL = 5
    CACHE_HARD_TTL = 900
    ARCHIVE_PROBE_INTERVAL = 15

    def __init__(self, store, cloud, source_clouds=None, *, scheduled=False):
        self.store, self.cloud = store, cloud
        self.collection = InspectionCollection(store)
        self.source_clouds = source_clouds or {}
        self.scheduled = scheduled
        self.locks = {scope: threading.RLock() for scope in SOURCES}
        self.rollover_locks = {scope: threading.Lock() for scope in SOURCES}
        self.source_locks = {scope: threading.Lock() for scope in SOURCES}
        self.source_cache_lock = threading.RLock()
        self.source_cache = {}
        self.schema_lock = threading.Lock()
        self.report_locks = {scope: threading.Lock() for scope in SOURCES}
        self.active_reports = {scope: {} for scope in SOURCES}
        self.visit_projections = {}
        self.day_archive_locks = {scope: threading.Lock() for scope in SOURCES}
        self.day_exports = {}
        self.export_locks = {scope: threading.Lock() for scope in SOURCES}

    def active_report_content(self, active, scope, *, live_form=False):
        live_form = live_form and not active.get('completed') and active.get('worksheet_mode') is True
        key = (live_form, active['id'], active.get('review_version', 0), bool(active.get('completed')), template_version())
        with self.report_locks[scope]:
            cache = self.active_reports[scope]
            cached = cache.pop(key, None)
            if cached is not None:
                cache[key] = cached
                return cached
            if live_form:
                data = live_form_content(active, scope)
            else:
                content = workbook(active, {scope: []}, strict_original=False, presentation=False)
                data = archived_report_content.__wrapped__(content, scope, active['id'], active['duty']['shift'],
                    active['round'], bool(active.get('completed')), active.get('cell_exemptions'))
            cache[key] = data
            if len(cache) > 6:
                del cache[next(iter(cache))]
            return data

    def export_report(self, report):
        if 'visible_professions' in report or any(item['local_draft'] for item in report['rounds']):
            return inspection_report_workbook(report)
        scope = report['scope']
        key = (report['date'], report['template_version'], tuple(
            (item['round_id'], item['version'], item['status']) for item in report['rounds']))
        with self.export_locks[scope]:
            cached = self.day_exports.get(scope)
            if cached and cached[0] == key and not report['archive_incomplete']:
                return cached[1]
            content = inspection_report_workbook(report)
            if not report['archive_incomplete']:
                self.day_exports[scope] = (key, content)
            return content

    def path(self, table):
        return self.cloud.table_path(BASE, table)

    def records(self, table, query, page_size=500, cloud=None):
        cloud = cloud or self.cloud
        rows, ids, cursors = [], set(), set()
        cursor, total = None, None
        for _ in range(50):
            params = {'page_size': page_size}
            if cursor:
                params['page_token'] = cursor
            result = cloud.request('POST', self.path(table) + '/records/search', params=params, json=query)
            items, count = result.get('items'), result.get('total')
            if (not isinstance(items, list) or type(count) is not int or type(result.get('has_more')) is not bool
                    or (total is not None and total != count)):
                break
            total = count
            for row in items:
                rid = row.get('record_id')
                if not rid or rid in ids or not isinstance(row.get('fields'), dict):
                    raise RiskError('飞书巡检记录不完整，请重试。', 503)
                rows.append({'record_id': rid, 'fields': row['fields']})
                ids.add(rid)
            if not result['has_more']:
                if len(rows) == total:
                    return rows
                break
            cursor = result.get('page_token')
            if not cursor or cursor in cursors:
                break
            cursors.add(cursor)
        raise RiskError('巡检表正在更新或分页未读完，请稍后重试。', 503)

    def capture_fresh(self, scopes):
        batches = {}
        for scope in scopes:
            cloud = self.source_clouds.get(scope, self.cloud)
            template_rows = self.records(TEMPLATES[0], {'view_id': TEMPLATES[1]}, cloud=cloud)
            templates = {}
            for row in template_rows:
                fields = row['fields']
                if plain(fields.get('楼栋')).removesuffix('楼') == scope:
                    names = [item['name'] for item in (fields.get('附件') or []) if isinstance(item, dict) and item.get('name')]
                    templates.setdefault((scope, plain(fields.get('专业'))), []).extend(names)
            (table, _view), (point_table, _point_view) = SOURCES[scope]
            points = self.records(point_table, {}, cloud=cloud)
            # The producer seals the *whole table*, not a potentially filtered view.
            rows = self.records(table, {}, cloud=cloud)
            marker = validate_source_batch(scope, rows)
            if marker is None:
                raise RiskError(f'{scope}楼源表尚无可核验的完整批次，请等待上传完成后重试。', 409)
            check = self.records(table, {}, cloud=cloud)
            if (validate_source_batch(scope, check) != marker
                    or json.dumps(sorted(rows, key=lambda item: item['record_id']), ensure_ascii=False, sort_keys=True)
                    != json.dumps(sorted(check, key=lambda item: item['record_id']), ensure_ascii=False, sort_keys=True)):
                raise RiskError(f'{scope}楼读取期间数据发生变化，请稍后重试。', 409)
            point_check = self.records(point_table, {}, cloud=cloud)
            if (json.dumps(sorted(points, key=lambda item: item['record_id']), ensure_ascii=False, sort_keys=True)
                    != json.dumps(sorted(point_check, key=lambda item: item['record_id']), ensure_ascii=False, sort_keys=True)):
                raise RiskError(f'{scope}楼测点配置在读取期间发生变化，请稍后重试。', 409)
            batch = marker['upload_time']
            devices = devices_for(scope, rows, points, templates)
            batches[scope] = {'batch': batch, 'rows': rows, 'devices': devices,
                              'config_fp': self.config_fingerprint(scope, points),
                              'form_devices': configured_form_devices(scope, devices, points)}
        return batches

    def config_fingerprint(self, scope, rows=None):
        """Detect both deployed form changes and changes in the point configuration."""
        if rows is None:
            table, _view = SOURCES[scope][1]
            rows = self.records(table, {}, cloud=self.source_clouds.get(scope, self.cloud))
        dump = json.dumps(sorted(rows, key=lambda item: item['record_id']), ensure_ascii=False, sort_keys=True)
        shared = sorted((item['point_id'], item['shared_plate_cell']) for item in confirmed_chiller_cells().values()
                        if item['scope'] == scope and item.get('shared_plate_cell'))
        if shared:
            dump += json.dumps(shared)
        return hashlib.sha256(f'{template_version()}:{dump}'.encode('utf-8')).hexdigest()

    def source_batch_probe(self, scope):
        """Cheap single-row probe of the sealed source batch marker.

        One bounded request only: records() would paginate the whole table,
        which is exactly the cost the probe exists to avoid. The completion
        marker lives on device rows, so the probe filters on record type
        instead of gambling on the first row of an unordered table.
        """
        table = SOURCES[scope][0][0]
        cloud = self.source_clouds.get(scope, self.cloud)
        # Feishu expects conditions nested under "filter"; the marker lives on
        # exactly one device row, so filter on record type and the marker
        # prefix instead of gambling on the first row of an unordered table.
        query = {'filter': {'conjunction': 'and', 'conditions': [
            {'field_name': '记录类型', 'operator': 'is', 'value': ['设备巡检']},
            {'field_name': '备注', 'operator': 'contains', 'value': [INSPECTION_BATCH_PREFIX]}]}}
        try:
            result = cloud.request('POST', self.path(table) + '/records/search',
                                   params={'page_size': 1}, json=query)
        except Exception:
            return None
        rows = result.get('items') if isinstance(result, dict) else None
        if not isinstance(rows, list):
            return None
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get('fields'), dict):
                continue
            note = plain(row['fields'].get('备注'))
            if note.startswith(INSPECTION_BATCH_PREFIX):
                try:
                    return int(json.loads(note[len(INSPECTION_BATCH_PREFIX):]).get('upload_time'))
                except (ValueError, TypeError, AttributeError):
                    return None
        return None

    def cached_source(self, scope):
        with self.source_cache_lock:
            value = self.source_cache.get(scope)
            if value is None and self.store:
                value = self.store.get_document(NS, 'source-cache:' + scope)
                if isinstance(value, dict) and value.get('version') == 2:
                    batch = value.get('batch') or {}
                    marker = validate_source_batch(scope, batch.get('rows'))
                    if marker and marker.get('upload_time') == batch.get('batch') and isinstance(batch.get('devices'), list):
                        self.source_cache[scope] = value
                    else:
                        value = None
                else:
                    value = None
            return value

    def refresh_source(self, scope, *, force_probe=False):
        with self.source_locks[scope]:
            cached = self.cached_source(scope)
            now = time.time()
            if (not force_probe and cached and now - cached.get('probed_at', 0) < self.PROBE_INTERVAL
                    and now - cached.get('refreshed_at', 0) < self.CACHE_HARD_TTL):
                return cached
            if cached:
                config_fp = self.config_fingerprint(scope)
                batch_marker = self.source_batch_probe(scope)
                age = now - cached.get('refreshed_at', 0)
                if (config_fp == cached.get('config_fp')
                        and batch_marker is not None
                        and batch_marker == cached['batch'].get('batch')
                        and age < self.CACHE_HARD_TTL):
                    cached['probed_at'] = now
                    with self.source_cache_lock:
                        self.source_cache[scope] = cached
                    return cached
            batch = self.capture_fresh([scope])[scope]
            value = {'version': 2, 'refreshed_at': time.time(), 'probed_at': time.time(),
                     'config_fp': batch.get('config_fp'), 'batch': batch}
            with self.source_cache_lock:
                self.source_cache[scope] = value
            if self.store:
                try:
                    self.store.put_document(NS, 'source-cache:' + scope, value)
                except Exception:
                    logging.exception('%s楼巡检数据本地缓存未持久化', scope)
            return value

    def capture(self, scopes, allow_stale=False, *, force_probe=False):
        result = {}
        for scope in scopes:
            if scope not in SOURCES:
                raise RiskError('巡检楼栋无效。', 400)
            cached = self.cached_source(scope)
            try:
                value = self.refresh_source(scope, force_probe=force_probe)
                stale = False
            except RiskError:
                if not (allow_stale and cached):
                    raise
                value, stale = cached, True
            result[scope] = copy.deepcopy(value['batch'])
            result[scope]['cache_refreshed_at'] = value['refreshed_at']
            result[scope]['cache_stale'] = stale and bool(allow_stale)
        return result

    @staticmethod
    def source_locked(active):
        if 'source_locked' in active:
            return active['source_locked']
        actor = active.get('started_by') or active.get('actor')
        return bool((actor and actor != SYSTEM_INSPECTION_ACTOR) or active.get('manual_sheet_cells')
                    or active.get('profession_confirmations')
                    or any(item.get('actor') and item.get('revision', 0) > 0
                           for item in active.get('reviews', {}).values()))

    def sync_active_live(self, scope, *, cached_only=False):
        """Refresh the system's provisional round before an operator starts it."""
        with self.locks[scope]:
            return self._sync_live_locked(scope, self.load(scope), cached_only=cached_only)

    def current_state(self, scope):
        """Check the slot and sync its local readings under one building lock."""
        with self.locks[scope]:
            state = self.rollover_due(scope)
            return self._sync_live_locked(scope, state, cached_only=True)

    def _sync_live_locked(self, scope, state, *, cached_only):
        active = state.get('active')
        if not active or 'completed' in active:
            return state
        if self.source_locked(active):
            return state
        old_batch = active['batches'].get(scope) or {}
        old_marks = old_batch.get('operating_marks', {})
        marks = unit_pump_marks(old_marks)
        if marks != old_marks and old_batch.get('operating_template'):
            apply_operating_marks(scope, old_batch, marks, template=old_batch['operating_template'],
                                  saved_pressures=state.get('pump_pressures'))
            active['review_version'] = active.get('review_version', 0) + 1
            invalidate_professions(active, '本轮水泵运行状态已补齐，请重新核对。', scope)
            self.store.put_document(NS, 'building:' + scope, state)
        stored = active.get('live_fp') or {}
        try:
            if cached_only:
                cached = self.cached_source(scope)
                if not cached:
                    return state
                live = cached['batch']
            else:
                live = self.capture([scope])[scope]
        except RiskError:
            return state
        fp = {'batch': live.get('batch'), 'config_fp': live.get('config_fp')}
        if stored.get('batch') == fp['batch'] and stored.get('config_fp') == fp['config_fp']:
            return state
        # A poll of an unchanged batch never edits the shared source. Isolate
        # new readings before handover processing or applying operator marks.
        if cached_only:
            live = copy.deepcopy(live)
        if not self.live_batch_belongs_to_round(active, live):
            if old_batch and fp['batch'] and fp != active.get('handover_checked_source'):
                active['handover_checked_source'] = fp
                if self.fill_handover_points(scope, active, old_batch, live):
                    inherit_manual_states(state, active, scope)
                    active['review_version'] = active.get('review_version', 0) + 1
                    invalidate_professions(active, '本轮暖通补充读数已更新，请重新核对。', scope)
                self.store.put_document(NS, 'building:' + scope, state)
            return state
        if (old_batch.get('batch') == fp['batch']
                and old_batch.get('config_fp') == fp['config_fp']):
            active['live_fp'] = fp
            self.store.put_document(NS, 'building:' + scope, state)
            return state
        active['reviews'], orphan_ledger = remap_review_values(
            [*(old_batch.get('devices') or []), *(old_batch.get('form_devices') or [])],
            [*(live.get('devices') or []), *(live.get('form_devices') or [])],
            active.get('reviews') or {}, active.get('review_orphan_identities'))
        if orphan_ledger:
            active['review_orphan_identities'] = orphan_ledger
        else:
            active.pop('review_orphan_identities', None)
        active['batches'][scope] = {key: live[key] for key in
                                    ('batch', 'rows', 'devices', 'config_fp', 'form_devices') if key in live}
        active['manual_humidifiers'] = True
        self.freeze_hvac_switches(active, dt.datetime.now(CN))
        self.fill_handover_points(scope, active, active['batches'][scope], live, state.get('pump_pressures'))
        adopt_manual_state_overrides(state, active, scope)
        inherit_manual_states(state, active, scope)
        active['live_fp'] = fp
        active['review_version'] = active.get('review_version', 0) + 1
        active['live_synced_at'] = int(time.time() * 1000)
        invalidate_professions(active, '源数据或测点配置已更新，请重新核对。', scope)
        self.store.put_document(NS, 'building:' + scope, state)
        return state

    def live_batch_belongs_to_round(self, active, live):
        """Never pull another slot's or another shift's batch into an open round.

        Scheduled rounds only accept the batch sealed from their own slot's
        two-hour source bucket (a configuration retransmit of the same bucket
        keeps the same source stamps and stays acceptable); manual rounds
        accept batches sealed no later than the round cutoff. Without this,
        rollover would archive the next round's readings into this round.
        """
        duty = active.get('duty') or {}
        round_number = active.get('round') or 1
        now_ms = dt.datetime.now(CN).timestamp() * 1000
        upload = live.get('batch') or 0
        if not upload or upload > now_ms:
            return False
        if self.scheduled:
            if self.collection.config().get('enabled'):
                return self.matches_scheduled_batch(live, duty, round_number, dt.datetime.now(CN))
            from .daily_inspection_reminders import slot_time
            slot = slot_time(duty.get('date'), duty.get('shift'), round_number)
            start = slot.replace(hour=slot.hour - slot.hour % 2, minute=0, second=0, microsecond=0)
            start_ms, end_ms = start.timestamp() * 1000, (start + dt.timedelta(hours=2)).timestamp() * 1000
            stamps = list(sampled_source_times(live.get('rows') or []))
            return bool(stamps) and all(type(stamp) is int and start_ms <= stamp < end_ms for stamp in stamps) \
                and upload >= start_ms
        from .daily_inspection_reminders import shift_bounds
        shift_end_ms = shift_bounds(duty.get('date'), duty.get('shift'))[1] * 1000
        cutoff_ms = self.round_cutoff(duty, round_number).timestamp() * 1000
        # A batch sealed after this round's rollover cutoff belongs to the next
        # round even when the shift itself has not ended yet.
        return upload <= min(cutoff_ms, shift_end_ms)

    def load(self, scope):
        return self.store.get_document(NS, 'building:' + scope) or {'active': None, 'history': []}

    def change_cell_exemptions(self, scope, payload):
        template, sheet, operation = (payload.get(key) for key in ('template', 'sheet', 'operation'))
        if not isinstance(template, str) or not isinstance(sheet, str) or operation not in ('add', 'remove'):
            raise RiskError('请选择工作表和免填操作。', 400)
        layout = active_form_layouts({}, scope).get((template, sheet))
        if not layout or sheet.strip() == '封面':
            raise RiskError('没有可设置的工作表。', 404)
        raw = payload.get('ranges')
        if not isinstance(raw, str) or len(raw) > 4096:
            raise RiskError('免填范围格式无效。', 400)
        spans = re.findall(r'[^\s,，;；、]+', raw.upper())
        try:
            selection = cell_exemption_selection(layout, spans)
            defaults = cell_exemption_selection(layout, layout.get('excluded_ranges', []))
        except ValueError as error:
            raise RiskError(str(error), 400) from error
        if not selection:
            raise RiskError('范围内没有可设置免填的数据格，固定填斜杠的格子由模板管理。', 400)
        key = form_sheet_key(template, sheet)
        with self.locks[scope]:
            state = self.load(scope)
            policy = state.get('exemptions', {'revision': 0, 'sheets': {}})
            if type(payload.get('revision')) is not int or payload['revision'] != policy['revision']:
                raise RiskError('免填范围已有更新，请刷新后重试。', 409)
            sheets = dict(policy['sheets'])
            before = set(sheets[key]) if key in sheets else defaults
            after = before | selection if operation == 'add' else before - selection
            if after == before:
                return policy
            if after == defaults:
                sheets.pop(key, None)
            else:
                sheets[key] = sorted(after)
            policy = {'revision': policy['revision'] + 1, 'sheets': sheets}
            state['exemptions'] = policy
            active = state.get('active')
            if active and 'completed' not in active and not self.source_locked(active):
                active['cell_exemptions'] = sheets
                active['review_version'] = active.get('review_version', 0) + 1
                invalidate_professions(active, '免填范围已调整，请重新核对。', scope)
            self.store.put_document(NS, 'building:' + scope, state)
            return policy

    def order(self, owner, scope, view='ALL'):
        if view != 'ALL':
            key = hashlib.sha256(view.encode()).hexdigest()
            order = self.store.get_document(NS, f'order-profession:{scope}:{owner}:{key}')
            if order is not None:
                return order['ids']
            return self.order(owner, scope)
        order = self.store.get_document(NS, f'order:{scope}:{owner}')
        if order is not None:
            return order['ids']
        legacy = self.store.get_document(NS, owner) or {}
        return legacy.get('orders', {}).get(scope, [])

    @staticmethod
    def current(state, inspection_id):
        active = state.get('active')
        if not active or active['id'] != inspection_id:
            raise RiskError('当前巡检已变化，请重新打开页面。', 409)
        return active

    @staticmethod
    def ordered(batch, order):
        positions = {identity: i for i, identity in enumerate(order)}
        return sorted(batch['devices'], key=lambda device: positions.get(device['id'], len(order)))

    @staticmethod
    def saved_rounds(state, duty):
        return {row['round'] for row in [*state['history'], *state.get('rollovers', {}).values()]
                if duty_key(row['duty']) == duty_key(duty)}

    @staticmethod
    def completed_rounds(state, duty):
        return len(DailyInspection.saved_rounds(state, duty))

    @staticmethod
    def archive_revision(state):
        keys = ([row['id'] for row in state['history']], sorted(state.get('rollovers', {})))
        return hashlib.sha256(json.dumps(keys).encode()).hexdigest()[:16]

    def next_round(self, state, duty, now=None):
        next_number = max(self.saved_rounds(state, duty), default=0) + 1
        if self.scheduled:
            from .daily_inspection_reminders import due_slots
            for day, shift, number in due_slots(now or dt.datetime.now(CN)):
                if (day, shift) == (duty['date'], duty['shift']):
                    next_number = max(next_number, number)
        return next_number

    def note_target(self, duty, can_edit, *, include_progress=False):
        state = self.load(duty['scope'])
        active = state.get('active') or {}
        current = active and duty_key(active['duty']) == duty_key(duty) and 'completed' not in active
        number = active['round'] if current else self.next_round(state, duty)
        entry = {'duty': duty_key(duty), 'round': number, 'round_limit': ROUNDS_PER_SHIFT, 'can_edit': bool(can_edit)}
        if include_progress:
            entry['in_progress'] = bool(current and self.source_locked(active))
        return entry

    @staticmethod
    def history_with_keys(history, owner):
        return [{**row, 'draft_key': hashlib.sha256(f'{owner}:{row["id"]}'.encode()).hexdigest()}
                for row in history]

    def recent_history(self, scopes, owner):
        rows = [row for scope in scopes for row in self.load(scope)['history']]
        return self.history_with_keys(sorted(rows, key=lambda row: row.get('completed') or 0, reverse=True)[:80], owner)

    def visit_projection(self, active, scope):
        # Revision-dependent values only. Viewing progress and draft keys are per visitor.
        batch = active['batches'][scope]
        key = (active['id'], active.get('review_version', 0), template_version(),
               tuple(active.get('professions') or ()), batch.get('batch'), self.source_locked(active))
        with self.report_locks[scope]:
            cached = self.visit_projections.get(scope)
            if cached and cached[0] == key:
                return cached[1]
            forms = omit_occupied_form_cells(batch.get('form_devices', []), [])
            view_batch = {'devices': [display_device(d) for d in batch['devices']],
                          'form_devices': [display_device(d) for d in forms]}
            projection = {
                'sheet_positions': sheet_positions({**active, 'batch': view_batch}),
                'profession_versions': {name: profession_version(active, scope, name)
                                        for name in active.get('professions', [])},
            }
            self.visit_projections[scope] = key, projection
            return projection

    def view(self, state, owner, duty, *, visit=False):
        from .daily_inspection_reminders import slot_time
        active = state.get('active')
        scope = duty['scope']
        history = [] if visit else self.history_with_keys(state['history'], owner)
        number = self.next_round(state, duty)
        opens_at = slot_time(duty['date'], duty['shift'], number) if self.scheduled and number <= ROUNDS_PER_SHIFT else None
        archived = self.completed_rounds({'history': state['history']}, duty)
        result = {'template_version':template_version(), 'duty': duty, 'history': history, 'completed_rounds': self.completed_rounds(state, duty),
                  'archived_rounds': archived, 'next_round': number, 'round_limit': ROUNDS_PER_SHIFT, 'active': None,
                  'scheduled': self.scheduled, 'opens_at': int(opens_at.timestamp() * 1000) if opens_at else None,
                  'archive_revision': self.archive_revision(state)}
        result['planned_sheet_groups'] = (self.store.get_document(NS, sheet_group_key(duty)) or {}).get('groups', {})
        if active:
            batch = active['batches'][scope]
            compact = visit and active.get('worksheet_mode')
            if not compact:
                devices = batch['devices'] if active.get('worksheet_mode') else selected_devices(active, scope)
                selected = {device['id'] for device in devices}
                forms = (omit_occupied_form_cells(batch.get('form_devices', []), []) if active.get('worksheet_mode')
                         else selected_form_devices(active, scope))
                professions = list(dict.fromkeys(device_profession(device) for device in selected_devices(active, scope)))
            result['active'] = {'id': active['id'], 'duty': active['duty'], 'round': active['round'],
                                'started': active['started'], 'pending': 'completed' in active,
                                'source_locked': self.source_locked(active),
                                'cell_exemptions': active.get('cell_exemptions', {}),
                                'draft_key': hashlib.sha256(f'{owner}:{active["id"]}'.encode()).hexdigest(),
                                'reviews': active.get('reviews', {}), 'review_version': active.get('review_version', 0),
                                'manual_sheet_cells': active.get('manual_sheet_cells'),
                                'manual_sheet_cells_legacy': bool(active.get('manual_sheet_cells_legacy')),
                                'professions': active.get('professions'),
                                'started_by': active.get('started_by') or active.get('actor'),
                                'worksheet_mode': bool(active.get('worksheet_mode')),
                                'available_professions': list(SHEET_PROFESSIONS),
                                'sheet_groups': active.get('sheet_groups', {}),
                                **self.collaboration(active, owner),
                                'profession_confirmations': active.get('profession_confirmations', {}),
                                'confirmation_invalidations': active.get('confirmation_invalidations', {}),
                                'profession_versions': {} if compact else {profession: profession_version(active, scope, profession)
                                    for profession in active.get('professions', [])},
                                'orders': {} if visit else {view: self.order(owner, scope, view) for view in ['ALL', *professions]},
                                'batch': {'batch': batch['batch'], 'count': len(batch['rows']),
                                          'source_time': minimum_source_time(batch),
                                          'devices': [] if compact else [display_device(device)
                                                      for device in self.ordered(batch, self.order(owner, scope))
                                                      if device['id'] in selected],
                                          'form_devices': [] if compact else [display_device(device) for device in forms]}}
            if compact:
                result['active'].update(self.visit_projection(active, scope))
        return result

    def collaboration(self, active, owner, progress=None):
        if progress is None:
            progress = self.store.get_document(NS, 'sheet-progress:' + active['id']) or {}
        cutoff = int(time.time() * 1000) - 30000
        return {'visited_sheets': progress.get('visited_sheets', {}).get(owner, []),
                'presence': [entry for identity, entry in progress.get('presence', {}).items()
                             if identity != owner and entry['seen_at'] >= cutoff]}

    def view_sheet_progress(self, owner, actor, duty, data):
        scope = duty['scope']
        with self.locks[scope]:
            state = self.load(scope)
            active = self.current(state, data.get('id'))
            if 'completed' in active or duty_key(active['duty']) != duty_key(duty):
                raise RiskError('本轮巡检已结束，请刷新状态。', 409)
            known = default_sheet_groups(scope)
            sheet = data.get('sheet')
            if not isinstance(sheet, str) or sheet not in known:
                raise RiskError('工作表无效。', 400)
            pages = data.get('visited_sheets', [])
            if (not isinstance(pages, list) or len(pages) > len(known)
                    or any(not isinstance(page, str) or page not in known for page in pages)):
                raise RiskError('查看进度包含无效工作表。', 400)
            key = 'sheet-progress:' + active['id']
            progress = self.store.get_document(NS, key) or {}
            visited = progress.setdefault('visited_sheets', {})
            visited[owner] = sorted(set(visited.get(owner, [])) | {sheet} | set(pages))
            now = int(time.time() * 1000)
            progress['presence'] = {identity: entry for identity, entry in progress.get('presence', {}).items()
                                  if entry['seen_at'] >= now - 30000}
            progress['presence'][owner] = {'actor': actor, 'sheet': sheet, 'seen_at': now}
            self.store.put_document(NS, key, progress)
            return self.collaboration(active, owner, progress)

    def save_sheet_groups(self, state, duty, data):
        scope = duty['scope']
        key = sheet_group_key(duty)
        known = default_sheet_groups(scope)
        active = state.get('active')
        if active:
            if (data.get('id') != active['id'] or 'completed' in active or duty_key(active['duty']) != duty_key(duty)
                    or data.get('review_version') != active.get('review_version', 0)):
                raise RiskError('本班次巡检状态已变化，请刷新后调整。', 409)
            previous = active.get('sheet_groups', {})
        else:
            if data.get('id') or data.get('duty') != duty_key(duty):
                raise RiskError('当前班次已变化，请刷新后调整。', 409)
            previous = (self.store.get_document(NS, key) or {}).get('groups', {})
        changes = data.get('groups', {data['sheet']: data.get('profession')} if isinstance(data.get('sheet'), str) else {})
        if (not isinstance(changes, dict) or not changes
                or any(sheet not in known or value not in (*SHEET_PROFESSIONS, None) for sheet, value in changes.items())):
            raise RiskError('工作表或专业无效。', 400)
        groups = {sheet: value for sheet, value in {**previous, **changes}.items()
                  if sheet in known and value is not None and value != known[sheet]}
        if groups == previous:
            return
        if active:
            active['sheet_groups'] = groups
            active['review_version'] = active.get('review_version', 0) + 1
            invalidate_professions(active, '工作表专业归属已调整，请重新核对。')
        self.store.put_documents(NS, {'building:' + scope: state, key: {'groups': groups}})

    @staticmethod
    def round_cutoff(duty, number):
        from .daily_inspection_reminders import slot_time
        day, shift = duty['date'], duty['shift']
        if number == 1:
            return slot_time(day, shift, 2)
        if shift == '白':
            return slot_time(day, '夜', 1)
        return slot_time((dt.date.fromisoformat(day) + dt.timedelta(days=1)).isoformat(), '白', 1)

    def fill_handover_points(self, scope, active, destination, source, saved_pressures=None):
        from .daily_inspection_reminders import shift_bounds, slot_time

        if not source.get('rows') or not source.get('batch'):
            return False
        duty, number = active['duty'], active['round']
        when = slot_time(duty['date'], duty['shift'], number)
        start = when.replace(hour=when.hour - when.hour % 2, minute=0, second=0, microsecond=0)
        live_collection = self.collection.config().get('enabled')
        if live_collection:
            start = when - dt.timedelta(seconds=FRESH_SECONDS)
        end = min(self.round_cutoff(duty, number).timestamp(), shift_bounds(duty['date'], duty['shift'])[1])
        sealed = source.get('batch') or 0
        if not int(start.timestamp() * 1000) <= sealed <= int(dt.datetime.now(CN).timestamp() * 1000):
            return False
        start_ms, slot_ms, end_ms = int(start.timestamp() * 1000), int(when.timestamp() * 1000), int(end * 1000)
        marks = {}
        template = next((item['name'] for item in original_templates()
                         if item['scope'] == scope and item['profession'] == '暖通'), '')
        operating_start = start_ms
        same_batch = sealed == destination.get('batch')
        if same_batch:
            # Legacy reports can begin with an earlier 15-minute sample. Live
            # prefetch already has its explicit freshness window above.
            if not live_collection and self.matches_scheduled_batch(source, duty, number, dt.datetime.now(CN)):
                operating_start = start_ms - 15 * 60 * 1000
            marks = collect_operating_marks(scope, source, template, operating_start, end_ms, sealed, plain)
        changed = apply_handover_readings(scope, destination, source['rows'], start_ms, slot_ms, end_ms, sealed,
                                          saved_pressures=saved_pressures, include_modes=not marks)
        if not same_batch:
            # A completed batch from within the provisional round may add a missing
            # level without replacing its original chiller or electrical snapshot.
            if template and sealed < end_ms:
                levels = auxiliary_levels(scope, source, template, slot_ms, end_ms, sealed)
                existing = destination.get('auxiliary_levels', {})
                if levels != existing:
                    destination['auxiliary_levels'] = levels
                    changed = True
            return changed
        if not template:
            return changed
        if marks:
            destination.pop('handover_tower_samples', None)
        else:
            marks = {**{f'{column}5': '√' for column in 'KLMNOP'}, **destination.get('operating_marks', {})}
        marks = unit_pump_marks(compressor_running_marks(scope, source, template, operating_start, end_ms, sealed, marks))
        if changed or destination.get('operating_marks') != marks or destination.get('operating_template') != template:
            apply_operating_marks(scope, destination, marks, template=template, saved_pressures=saved_pressures)
            return True
        return False

    def freeze_hvac_switches(self, active, accepted_at):
        from .daily_inspection_reminders import shift_bounds

        duty, number = active['duty'], active['round']
        scope = duty['scope']
        start = self.round_source_start(duty, number)
        _, shift_end = shift_bounds(duty['date'], duty['shift'])
        end = min(self.round_cutoff(duty, number).timestamp(), shift_end)
        batch = active['batches'][scope]
        active.pop('hvac_stopped_cells', None)
        if batch.get('rows') and type(batch.get('batch')) is int and batch['batch'] <= accepted_at.timestamp() * 1000:
            if self.scheduled and not self.matches_scheduled_batch(batch, duty, number, accepted_at):
                return
            stopped = stopped_hvac_cells(scope, batch, duty['shift'] + str(number), start, int(end * 1000),
                                         manual_humidifiers=bool(active.get('manual_humidifiers')))
            if stopped:
                active['hvac_stopped_cells'] = stopped

    def new_round(self, state, duty, number, batches, actor, started, professions=None):
        scope, day, shift = duty['scope'], duty['date'], duty['shift']
        active = {'id': uuid.uuid4().hex, 'actor': actor, 'started_by': actor,
                  'started': int(started.timestamp() * 1000), 'duty': duty, 'round': number,
                  'source_locked': actor != SYSTEM_INSPECTION_ACTOR,
                  'batches': batches, 'manual_sheet_cells': [], 'manual_humidifiers': True,
                  'cell_exemptions': state.get('exemptions', {}).get('sheets', {})}
        if state.get('form_remarks'):
            active['sheet_overrides'] = copy.deepcopy(list(state['form_remarks'].values()))
        active['sheet_groups'] = (self.store.get_document(NS, sheet_group_key(duty)) or {}).get('groups', {})
        if professions is not None:
            active.update(professions=professions, profession_confirmations={})
        if scope in batches:
            self.freeze_hvac_switches(active, started)
            self.fill_handover_points(scope, active, batches[scope], batches[scope], state.get('pump_pressures'))
        inherit_manual_states(state, active, scope)
        return active

    def round_source_start(self, duty, number):
        from .daily_inspection_reminders import slot_time

        scheduled_at = slot_time(duty['date'], duty['shift'], number)
        if self.collection.config().get('enabled'):
            return int((scheduled_at.timestamp() - FRESH_SECONDS) * 1000)
        # The producer refreshes in two-hour buckets. In particular, 09:30
        # uses the 08:00 bucket and 00:00 waits for a batch from the new day.
        return int(scheduled_at.replace(hour=scheduled_at.hour - scheduled_at.hour % 2, minute=0).timestamp() * 1000)

    def matches_scheduled_batch(self, batch, duty, number, now):
        from .daily_inspection_reminders import shift_bounds

        day, shift = duty['date'], duty['shift']
        source_start = self.round_source_start(duty, number)
        shift_end = shift_bounds(day, shift)[1]
        cutoff = self.round_cutoff(duty, number).timestamp()
        source_end = min(shift_end, cutoff) * 1000
        upload_time = batch['batch']
        if self.collection.config().get('enabled'):
            if upload_time >= source_end:
                return False
            # Samples in the next slot's prefetch window belong to the next round.
            source_end = min(shift_end, cutoff - FRESH_SECONDS) * 1000
        if not source_start <= upload_time <= now.timestamp() * 1000:
            return False
        source_times = list(sampled_source_times(batch['rows']))
        return bool(source_times) and all(type(stamp) is int and source_start <= stamp < source_end and stamp <= upload_time
                                          for stamp in source_times)

    def open_scheduled_round(self, scope, roster, now=None):
        """Keep one local snapshot for the latest due slot, even with no visitors."""
        from .daily_inspection_reminders import slots_between
        current = now or dt.datetime.now(CN)
        slots, _ = slots_between((current - dt.timedelta(days=1)).timestamp(), current.timestamp())
        day, shift, number, scheduled_at = slots[-1]
        duty = {'scope': scope, 'date': day, 'shift': shift}
        with self.locks[scope]:
            state = self.load(scope)
            active = state['active']
            if active and ('completed' in active or active['duty'].get('shift_names')
                           or duty_key(active['duty']) != duty):
                return
            if not active:
                if self.next_round(state, duty, current) > number:
                    return
                key = f'scheduled-attempt:{scope}:{day}'
                attempts = self.store.get_document(NS, key) or {}
                if shift + str(number) not in attempts:
                    attempts[shift + str(number)] = int(current.timestamp() * 1000)
                    self.store.put_document(NS, key, attempts)
        if active:
            names = building_duty(roster, scope, scheduled_at).get('shift_names')
            if names:
                with self.locks[scope]:
                    state = self.load(scope)
                    saved = state['active']
                    if saved and saved['id'] == active['id'] and 'completed' not in saved and not saved['duty'].get('shift_names'):
                        if self.source_locked(saved):
                            return
                        saved['duty']['shift_names'] = names
                        saved['review_version'] = saved.get('review_version', 0) + 1
                        self.store.put_document(NS, 'building:' + scope, state)
            return
        batches = self.capture([scope])
        if not self.matches_scheduled_batch(batches[scope], duty, number, now or dt.datetime.now(CN)):
            return
        duty = building_duty(roster, scope, scheduled_at)
        with self.locks[scope]:
            current = now or dt.datetime.now(CN)
            state = self.load(scope)
            if (current >= self.round_cutoff(duty, number) or state['active']
                    or self.next_round(state, duty, current) > number):
                return
            professions = list(SHEET_PROFESSIONS)
            state['active'] = self.new_round(state, duty, number, batches, SYSTEM_INSPECTION_ACTOR, current, professions)
            state['active']['worksheet_mode'] = True
            self.store.put_document(NS, 'building:' + scope, state)

    def rollover_due(self, scope, now=None):
        """Freeze due work locally and return the resulting building state."""
        now = now or dt.datetime.now(CN)
        with self.locks[scope]:
            state = self.load(scope)
            active = state.get('active')
            if not active:
                return state
            cutoff = self.round_cutoff(active['duty'], active['round'])
            if now < cutoff:
                return state
            frozen = self._sync_live_locked(scope, state, cached_only=True)['active']
            if 'completed' not in frozen:
                # A provisional round saved before an upgrade may lack its stop marks.
                if 'hvac_stopped_cells' not in frozen and not self.source_locked(frozen):
                    self.freeze_hvac_switches(frozen, cutoff)
                frozen.update(auto_closed=True, actor=SYSTEM_ROLLOVER_ACTOR, completed=int(cutoff.timestamp()*1000), archive_order=[])
            pending = {'active': frozen, 'history': []}
            state.setdefault('rollovers', {})[frozen['id']] = {'id':frozen['id'], 'duty':frozen['duty'], 'round':frozen['round']}
            state['active'] = None
            self.store.put_documents(NS, {'building:'+scope:state, 'rollover:'+frozen['id']:pending,
                                         'submitted:'+frozen['id']:frozen})
            return state

    def retry_rollovers(self, scope):
        # Remote retries must not hold the current round's editing lock.
        worker_lock = self.rollover_locks[scope]
        if not worker_lock.acquire(blocking=False):
            return
        try:
            with self.locks[scope]:
                identities = list(self.load(scope).get('rollovers', {}))
            for identity in identities:
                key = 'rollover:'+identity
                pending = self.store.get_document(NS,key)
                if not pending:
                    logging.error('%s楼巡检自动收尾快照缺失，保留任务 %s',scope,identity)
                    continue
                try:
                    if pending.get('active'):
                        active = pending['active']
                        self.finish(key,pending,active,active['actor'],active.get('archive_order', []))
                        self.store.put_document(NS,key,pending)
                    history = pending.get('history', [])
                    if not any(row['id']==identity for row in history):
                        continue
                    with self.locks[scope]:
                        # Reload after remote I/O so concurrent edits/new rounds survive.
                        state = self.load(scope)
                        combined = {row['id']:row for row in [*state['history'],*history]}
                        state['history'] = sorted(combined.values(),key=lambda row:row.get('completed',0),reverse=True)[:40]
                        state.get('rollovers',{}).pop(identity,None)
                        self.store.put_document(NS,'building:'+scope,state)
                except Exception:
                    logging.exception('%s楼自动收尾巡检上传待重试，原快照保留',scope)
        finally:
            worker_lock.release()

    def change(self, owner, actor, duty, action, data, *, current_shift_only=False):
        if action == 'view-sheet':
            return self.view_sheet_progress(owner, actor, duty, data)
        scope = duty['scope']
        state_key = 'building:' + scope
        with self.locks[scope]:
            state = self.load(scope)
            if current_shift_only:
                current = state.get('active')
                if ((duty['date'], duty['shift']) != duty_period(dt.datetime.now(CN))
                        or current and duty_key(current['duty']) != duty_key(duty)):
                    raise RiskError('当班轮次已变化，请重新打开巡检表。', 409)
            if action == 'start':
                submitted_duty = data.get('duty')
                if not isinstance(submitted_duty, dict) or any(submitted_duty.get(key) != value
                                                               for key, value in duty_key(duty).items()):
                    raise RiskError('当班安排已变化，请刷新后开始巡检。', 409)
                collecting = self.prepare_start_collection(state, duty)
                if collecting and collecting['state'] != 'ready':
                    return {**self.view(state, owner, duty), 'collection': collecting}
                if state['active']:
                    active = state['active']
                    if ('completed' not in active and duty_key(active['duty']) == duty_key(duty)
                            and (active.get('started_by') == SYSTEM_INSPECTION_ACTOR
                                 or active.get('source_lock_owner') == owner)):
                        if not self.source_locked(active):
                            state = self.sync_active_live(scope, cached_only=True)
                            active = state['active']
                            if not active.get('manual_humidifiers'):
                                active['manual_humidifiers'] = True
                                self.freeze_hvac_switches(active, dt.datetime.now(CN))
                            active.update(source_locked=True, started_by=actor, source_lock_owner=owner)
                            if duty.get('shift_names') and not active['duty'].get('shift_names'):
                                active['duty']['shift_names'] = duty['shift_names']
                            active['review_version'] = active.get('review_version', 0) + 1
                            self.store.put_document(NS, state_key, state)
                            self.collection.remember_start(owner, duty, active['round'], active['id'])
                        return self.view(state, owner, duty)
                    raise RiskError('本楼已有一次巡检，请刷新后继续。', 409)
                now = dt.datetime.now(CN)
                number = self.next_round(state, duty, now)
                if number > ROUNDS_PER_SHIFT:
                    raise RiskError('本楼本班已无可开始的巡检轮次。', 409)
                if self.scheduled:
                    from .daily_inspection_reminders import slot_time
                    if now < slot_time(duty['date'], duty['shift'], number):
                        raise RiskError('尚未到本轮取数时点，可先预览。', 409)
                cached = self.cached_source(scope)
                if self.scheduled and cached and self.matches_scheduled_batch(cached['batch'], duty, number, now):
                    batches = {scope: copy.deepcopy(cached['batch'])}
                else:
                    batches = self.capture([scope], force_probe=not self.scheduled)
                if self.scheduled:
                    current = dt.datetime.now(CN)
                    if current >= self.round_cutoff(duty, number) or not self.matches_scheduled_batch(batches[scope], duty, number, current):
                        raise RiskError('本轮设备数据尚未同步完整，请刷新巡检状态。', 409)
                worksheet_mode = data.get('worksheet_mode') is True
                available = list(SHEET_PROFESSIONS) if worksheet_mode else list(dict.fromkeys(
                    device_profession(device) for device in batches[scope]['devices']))
                requested = data.get('professions')
                if worksheet_mode and requested is None:
                    requested = available
                if requested is not None and (not isinstance(requested, list) or not requested
                        or any(not isinstance(item, str) for item in requested)
                        or len(requested) != len(set(requested)) or set(requested) - set(available)):
                    raise RiskError('可巡检专业已变化，请刷新后重新选择。', 409)
                professions = None if requested is None else [item for item in available if item in requested]
                state['active'] = self.new_round(state, duty, number, batches, actor, now, professions)
                if worksheet_mode:
                    state['active']['worksheet_mode'] = True
            elif action == 'sheet-group':
                self.save_sheet_groups(state, duty, data)
                return self.view(state, owner, duty)
            elif action == 'cancel':
                raise RiskError('取消本轮功能已移除，请继续完成并归档当前巡检。', 409)
            else:
                if action == 'finish' and any(row['id'] == data.get('id') for row in state['history']):
                    return self.view(state, owner, duty)
                active = self.current(state, data.get('id'))
                if action in {'draft', 'finish', 'confirm-profession'} and not self.source_locked(active):
                    raise RiskError('请先开始巡检，锁定本轮数据。', 409)
                devices = review_devices(active, scope)
                if action == 'order':
                    ids = data.get('order')
                    order_view = data.get('view', 'ALL')
                    if 'completed' in active:
                        raise RiskError('当前楼栋无法调整顺序。', 409)
                    if not isinstance(order_view, str) or (order_view != 'ALL' and
                            order_view not in {device_profession(row) for row in devices}):
                        raise RiskError('排序专业已变化，请重新打开排序。', 409)
                    known = {row['id'] for row in devices if not row.get('form_only') and
                             (order_view == 'ALL' or device_profession(row) == order_view)}
                    if (not isinstance(ids, list) or any(not isinstance(value, str) for value in ids)
                            or len(ids) != len(known) or set(ids) != known):
                        raise RiskError('设备列表已变化，请重新打开再排序。', 409)
                    original = self.order(owner, scope, order_view)
                    relevant = (device['id'] for device in active['batches'][scope]['devices']
                                if order_view == 'ALL' or device_profession(device) == order_view)
                    combined = list(dict.fromkeys([*original, *relevant]))
                    selected_ids, reordered = set(ids), iter(ids)
                    key = (f'order:{scope}:{owner}' if order_view == 'ALL' else
                           f'order-profession:{scope}:{owner}:{hashlib.sha256(order_view.encode()).hexdigest()}')
                    self.store.put_document(NS, key,
                                            {'ids': [next(reordered) if item in selected_ids else item for item in combined]})
                    return self.view(state, owner, duty)
                elif action == 'append-profession':
                    name = data.get('profession')
                    if ('completed' in active or duty_key(active['duty']) != duty_key(duty)
                            or data.get('review_version') != active.get('review_version', 0)):
                        raise RiskError('本轮状态已变化，请刷新后加入。', 409)
                    if name not in SHEET_PROFESSIONS:
                        raise RiskError('巡检专业无效。', 400)
                    chosen = active.get('professions') or list(SHEET_PROFESSIONS)
                    if name in chosen:
                        return self.view(state, owner, duty)
                    if any(row.get('version') == profession_version(active, scope, key)
                           for key, row in active.get('profession_confirmations', {}).items()):
                        raise RiskError('本轮已有专业确认，无法追加专业。', 409)
                    active['professions'] = [*chosen, name]
                    active['review_version'] = active.get('review_version', 0) + 1
                else:
                    if 'completed' not in active:
                        if active.get('worksheet_mode') and action in {'finish', 'confirm-profession'} and (
                                data.get('reviews') or data.get('sheet_cells')):
                            raise RiskError('请先保存修改，再确认本轮巡检。', 409)
                        if data.get('sheet_cells'):
                            fingerprint = hashlib.sha256(json.dumps([data.get('review_version'), data['sheet_cells']], sort_keys=True).encode()).hexdigest()
                            if active.get('last_sheet_edit') == fingerprint:
                                return self.view(state, owner, duty)
                            if data.get('review_version') != active.get('review_version', 0):
                                raise RiskError('巡检表已有其他修改，请刷新核对后重试，您的填写仍保留。', 409)
                            if active.get('worksheet_mode') and isinstance(data['sheet_cells'], list):
                                allowed = required_sheets(active, scope, active.get('professions'))
                                if any(isinstance(cell, dict) and json.dumps([cell.get('template'), cell.get('sheet')],
                                       ensure_ascii=False, separators=(',', ':')) not in allowed for cell in data['sheet_cells']):
                                    raise RiskError('请先把该工作表的专业加入本轮巡检。', 409)
                            humidifier_edits = {}
                            if isinstance(data['sheet_cells'], list) and any(isinstance(cell, dict) and (
                                    cell.get('sheet') == HUMIDIFIER_SHEET or 'humidifier_state' in cell)
                                    for cell in data['sheet_cells']):
                                positions = humidifier_positions(active, scope)
                                readings = humidifier_readings(active, scope, positions)
                                edits = []
                                for item in data['sheet_cells']:
                                    if isinstance(item, dict):
                                        key = tuple(item.get(name) for name in ('template', 'sheet', 'cell'))
                                        if all(isinstance(value, str) for value in key):
                                            selection = validate_humidifier_edit(item, key, positions, readings)
                                            if selection:
                                                humidifier_edits[key] = selection
                                                item = {**item, **selection}
                                    edits.append(item)
                                data = {**data, 'sheet_cells': edits}
                            with archived_workbook(workbook(active, {scope: []}, strict_original=False, presentation=False), active['id'], scope) as book:
                                edits = apply_cells(book, scope, data['sheet_cells'], actor, enforce_exclusions=True,
                                                    slot=active['duty']['shift'] + str(active['round']),
                                                    exemptions=active.get('cell_exemptions'), readings_only=current_shift_only)
                                submitted = {}
                                for device in devices:
                                    change = edits.get(device['id'])
                                    if not change:
                                        continue
                                    previous = copy.deepcopy(active.get('reviews', {}).get(device['id']) or
                                        {'values': {}, 'result': '', 'note': '', 'revision': 0})
                                    for row_id, value in change['values'].items():
                                        row = list(book[REVIEW_SHEET].iter_rows(min_row=int(row_id), max_row=int(row_id), values_only=True))[0]
                                        matches = []
                                        for param in parameters(device):
                                            if param['name'] != row[7]:
                                                continue
                                            if 'section' in param:
                                                section = device['sections'][param['section']]
                                                matched = section['location'] == row[5] and section['form'] == row[6]
                                            else:
                                                matched = any(pt['id'] == param.get('point') and pt['point_id'] == row[6] for pt in device['points'])
                                            if matched:
                                                matches.append(param['id'])
                                        if len(matches) != 1:
                                            raise RiskError('测点对应不唯一，本次修改未保存。', 409)
                                        previous['values'][matches[0]] = value
                                    previous.update(result=change['result'], note=change['note'])
                                    submitted[device['id']] = previous
                                data = {**data, 'reviews': submitted}
                            overrides = {(item['template'], item['sheet'], item['cell']): item for item in active.get('sheet_overrides', [])}
                            mapped_cells = {(row[0], row[1]) for row in book[ORIGINAL_MAPPING_SHEET].iter_rows(min_row=2, values_only=True)}
                            form_names = {(row[1], row[2]): row[0] for row in book[ORIGINAL_INDEX_SHEET].iter_rows(min_row=2, values_only=True)}
                            overrides.update({(item['template'], item['sheet'], item['cell']):
                                {**item, 'actor': actor, 'at': int(time.time()*1000)} for item in data['sheet_cells']
                                if (form_names.get((item['template'], item['sheet'])), item['cell']) not in mapped_cells})
                            active['sheet_overrides'] = [item for item in overrides.values()
                                if (form_names.get((item['template'], item['sheet'])), item['cell']) not in mapped_cells]
                            remarks = remark_positions(scope)
                            for item in data['sheet_cells']:
                                position = (item['template'], item['sheet'], item['cell'])
                                if position in remarks:
                                    state.setdefault('form_remarks', {})[json.dumps(position, ensure_ascii=False)] = (
                                        overrides[position].copy())
                                elif item['sheet'].strip() == CHILLER_SHEET:
                                    active['chiller_editor'] = {'actor': actor, 'at': int(time.time() * 1000)}
                            # Track explicit sheet edits separately from source values that
                            # finalize_reviews may populate when the round is submitted.
                            if 'manual_sheet_cells' not in active:
                                active['manual_sheet_cells_legacy'] = True
                            manual = {(item['template'], item['sheet'], item['cell']): item
                                      for item in active.get('manual_sheet_cells', [])}
                            for item in data['sheet_cells']:
                                key = (item['template'], item['sheet'], item['cell'])
                                manual[key] = {'template': key[0], 'sheet': key[1], 'cell': key[2],
                                               **humidifier_edits.get(key, {})}
                            active['manual_sheet_cells'] = list(manual.values())
                            active['last_sheet_edit'] = fingerprint
                            active['review_version'] = active.get('review_version', 0) + 1
                            if not active.get('worksheet_mode'):
                                invalidate_professions(active, '工作表数据已修改，请重新核对。')
                        if action == 'finish' and data.get('sheet_workflow'):
                            if data.get('reviews'):
                                raise RiskError('请先保存单元格修改后再确认提交。', 409)
                            if not active.get('worksheet_mode') and not (
                                    active.get('professions') and all_professions_confirmed(
                                        active, scope, active.get('profession_confirmations', {}))):
                                required = required_sheets(active, scope, active.get('professions'))
                                visited = data.get('visited_sheets')
                                if not isinstance(visited, list) or any(not isinstance(item, str) for item in visited) or not required.issubset(visited):
                                    raise RiskError('请先逐页查看本轮所选专业的工作表后再确认提交。', 409)
                                active['profession_confirmations'] = {name: {'actor': actor, 'confirmed': int(time.time()*1000),
                                    'version': profession_version(active, scope, name)} for name in active.get('professions', [])}
                        profession = data.get('profession') if action == 'confirm-profession' else None
                        chosen = active.get('professions')
                        if action == 'confirm-profession':
                            if (not isinstance(chosen, list) or profession not in chosen
                                    or data.get('profession_version') != profession_version(active, scope, profession)):
                                raise RiskError('该专业资料已变化，请刷新核对后再确认。', 409)
                            if active.get('worksheet_mode') and not required_sheets(active, scope, [profession]).issubset(
                                    self.collaboration(active, owner)['visited_sheets']):
                                raise RiskError('请先逐页查看该专业的工作表后再确认。', 409)
                            allowed = {device['id'] for device in devices if device_profession(device) == profession}
                            if not isinstance(data.get('reviews', {}), dict) or data.get('reviews', {}).keys() - allowed:
                                raise RiskError('只能确认当前专业的设备。', 400)
                        if action == 'finish' and isinstance(chosen, list) and not all_professions_confirmed(
                                active, scope, active.get('profession_confirmations', {})):
                            raise RiskError('还有已选专业尚未确认，请先逐个确认。', 409)
                        if action == 'finish' and (type(data.get('review_version')) is not int or
                                                   data['review_version'] != active.get('review_version', 0)):
                            raise RiskError('本轮核对资料已变化，请刷新并核对后再归档。', 409)
                        if action in {'confirm-profession', 'finish'}:
                            require_humidifiers(active, scope, [profession] if profession else chosen)
                        before = active.get('reviews', {})
                        reviews, version = merge_reviews(active, devices, data.get('reviews', {}), actor)
                        confirmations = dict(active.get('profession_confirmations', {}))
                        if not active.get('worksheet_mode'):
                            for device in devices:
                                if review_content(before.get(device['id'], {})) != review_content(reviews.get(device['id'], {})):
                                    confirmations.pop(device_profession(device), None)
                        if action == 'finish' and isinstance(chosen, list) and not all(item in confirmations for item in chosen):
                            raise RiskError('已确认的专业数据发生变化，请重新确认。', 409)
                        active.update(reviews=reviews, review_version=version)
                        if data.get('sheet_cells'):
                            remember_pump_pressures(state, active, data['sheet_cells'])
                        remember_manual_states(state,active,devices,before,reviews,data.get('reviews',{}),actor)
                        if action == 'confirm-profession':
                            confirmed_version = profession_version(active, scope, profession)
                            if confirmations.get(profession, {}).get('version') != confirmed_version:
                                confirmations[profession] = {'actor': actor, 'confirmed': int(time.time() * 1000),
                                    'version': confirmed_version}
                                active['review_version'] += 1
                            active['profession_confirmations'] = confirmations
                            active.get('confirmation_invalidations', {}).pop(profession, None)
                        elif isinstance(chosen, list):
                            active['profession_confirmations'] = confirmations
                            if active.get('worksheet_mode'):
                                invalidate_professions(active, '工作表数据已修改，请重新核对。', scope)
                        if action == 'finish':
                            worksheet_scope = None
                            if active.get('worksheet_mode'):
                                worksheet_scope = {(identity, row['id']): receipt['actor']
                                    for name, receipt in confirmations.items()
                                    for identity, row, *_ in worksheet_parameters(active, scope, required_sheets(active, scope, [name]))}
                            active['reviews'] = finalize_reviews(devices, reviews, actor, confirmations, worksheet_scope)
                    elif action != 'finish':
                        raise RiskError('本轮已进入归档，现场数据已锁定。', 409)
                    if action == 'finish':
                        self.finish(state_key, state, active, actor, self.order(owner, scope))
            self.store.put_document(NS, state_key, state)
            if action == 'start':
                active = state['active']
                self.collection.remember_start(owner, duty, active['round'], active['id'])
            return self.view(state, owner, duty)

    def prepare_start_collection(self, state, duty):
        active = state.get('active')
        if active and ('completed' in active or duty_key(active['duty']) != duty_key(duty)
                       or self.source_locked(active)):
            return None
        now = dt.datetime.now(CN)
        number = active['round'] if active else self.next_round(state, duty, now)
        if number > ROUNDS_PER_SHIFT:
            return None
        if self.scheduled:
            from .daily_inspection_reminders import slot_time
            if not slot_time(duty['date'], duty['shift'], number) <= now < self.round_cutoff(duty, number):
                return None
        cached = self.cached_source(duty['scope'])
        batch = (cached or {}).get('batch') or {}
        cached_sample = minimum_source_time(batch)
        if self.scheduled and cached_sample and not self.matches_scheduled_batch(batch, duty, number, now):
            cached_sample = 0
        pending = self.collection.ensure(duty, number, source_time=cached_sample)
        if not pending or pending['state'] != 'ready' or not pending.get('uploaded_at'):
            return pending

        waiting = {**pending, 'state': 'waiting_bitable', 'error': '新采集已上传，正在核验本楼完整批次。'}
        try:
            latest = self.capture([duty['scope']], force_probe=True)[duty['scope']]
        except RiskError as error:
            if error.status in (409, 503):
                return waiting
            raise
        except httpx.TransportError:
            return waiting
        except httpx.HTTPStatusError as error:
            if error.response.status_code >= 500:
                return waiting
            raise
        current = dt.datetime.now(CN)
        if self.scheduled and current >= self.round_cutoff(duty, number):
            raise RiskError('本轮巡检时段已结束，请刷新后开始下一轮。', 409)
        freshness_floor = max(pending['source_time'], (current.timestamp() - FRESH_SECONDS) * 1000)
        if (minimum_source_time(latest) < freshness_floor or
                self.scheduled and not self.matches_scheduled_batch(latest, duty, number, current)):
            return waiting
        return pending

    def ensure_archive_fields(self, specs=ARCHIVE_FIELDS):
        with self.schema_lock:
            path = self.path(ARCHIVE) + '/fields'
            existing = {row['field_name']: row['type'] for row in self.cloud.all(path)}
            for name, kind in specs.items():
                if name in existing and existing[name] != kind:
                    raise RiskError(f'巡检记录表的「{name}」字段类型不匹配。', 409)
            for name, kind in specs.items():
                if name not in existing:
                    self.cloud.request('POST', path, json={'field_name': name, 'type': kind})

    def upload_archive(self, content, filename):
        uploaded = self.cloud.request('POST', 'drive/v1/medias/upload_all',
            data={'file_name': filename, 'parent_type': 'bitable_file', 'parent_node': BASE, 'size': str(len(content))},
            files={'file': (filename, content, 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')})
        token = uploaded.get('file_token')
        if not isinstance(token, str) or not re.fullmatch(r'[A-Za-z0-9_-]+', token):
            raise RiskError('飞书未确认巡检附件上传，请重试。', 503)
        self.cache_archive_content(token, content)
        return token

    @staticmethod
    def archive_summary(row, scope):
        fields = row['fields']
        key = plain(fields.get('文本'))
        if not re.fullmatch(r'DE巡检 [a-f0-9]{32}', key) or plain(fields.get('巡检范围')) != scope + '楼':
            return None
        rid = row['record_id']
        return {'id': rid, 'round_id': key.split(' ', 1)[1], 'scope': scope,
                'date': plain(fields.get('排班日期')), 'shift': plain(fields.get('班次')),
                'group': plain(fields.get('班组')), 'round': archive_integer(fields.get('巡检轮次')),
                'completed': archive_integer(fields.get('完成时间')), 'actor': plain(fields.get('巡检人员')),
                'modified': archive_integer(fields.get('最后修改时间')), 'editor': plain(fields.get('最后修改人')),
                'confirmed': archive_integer(fields.get('现场已核对设备数')), 'devices': archive_integer(fields.get('设备数')),
                'abnormal': archive_integer(fields.get('异常设备数')),
                'url': f'https://vnet.feishu.cn/base/{BASE}?table={ARCHIVE}&view={ARCHIVE_VIEW}&record={rid}'}

    def archive_rows(self, scope, day):
        conditions = [{'field_name': '巡检范围', 'operator': 'is', 'value': [scope + '楼']}]
        if day:
            conditions.append({'field_name': '排班日期', 'operator': 'is', 'value': [day]})
        return self.records(ARCHIVE, {'filter': {'conjunction': 'and', 'conditions': conditions}})

    def archive_history(self, scope, day):
        if day:
            try:
                day = dt.date.fromisoformat(day).isoformat()
            except (ValueError, TypeError):
                raise RiskError('请选择有效巡检日期。', 400) from None
        rows = self.archive_rows(scope, day)
        summaries = [self.archive_summary(row, scope) for row in rows]
        return sorted((row for row in summaries if row and (not day or row['date'] == day)),
                      key=lambda row: row['completed'] or 0, reverse=True)

    def archive_record(self, scope, rid):
        if not isinstance(rid, str) or not re.fullmatch(r'rec[A-Za-z0-9]{1,80}', rid):
            raise RiskError('巡检记录编号无效。', 400)
        path = self.path(ARCHIVE) + '/records/' + rid
        row = self.cloud.request('GET', path).get('record') or {}
        summary = self.archive_summary(row, scope) if row.get('record_id') == rid and row.get('fields') else None
        if not summary:
            raise RiskError('找不到本楼的巡检归档。', 404)
        return path, summary, self.archive_attachment(row['fields']), row['fields']

    @staticmethod
    def archive_attachment(fields):
        attachments = fields.get('巡检快照')
        if not isinstance(attachments, list) or len(attachments) != 1 or not isinstance(attachments[0], dict):
            raise RiskError('归档缺少唯一的巡检附件，请在飞书核对。', 409)
        attachment = attachments[0]
        token = attachment.get('file_token')
        if not isinstance(token, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,180}', token):
            raise RiskError('归档附件标识无效。', 409)
        return attachment

    def day_archive_snapshot(self, scope, day, *, refresh):
        key = f'day-archive:{scope}:{day}'
        cached = self.store.get_document(NS, key) or {}
        if not refresh:
            return cached
        with self.day_archive_locks[scope]:
            cached = self.store.get_document(NS, key) or {}
            if time.time() - cached.get('checked_at', 0) < self.ARCHIVE_PROBE_INTERVAL:
                return cached
            entries, slots, rounds = {}, set(), set()
            for row in self.archive_rows(scope, day):
                summary = self.archive_summary(row, scope)
                if not summary or summary['date'] != day:
                    continue
                slot = (summary['shift'], summary['round'])
                if (slot in slots or summary['round_id'] in rounds
                        or not re.fullmatch(r'rec[A-Za-z0-9]{1,80}', summary['id'])
                        or slot[0] not in ('白班', '夜班') or slot[1] not in (1, 2)):
                    raise RiskError('当日巡检归档的轮次不唯一或无效，请核对原记录。', 409)
                slots.add(slot)
                rounds.add(summary['round_id'])
                entries[summary['id']] = [summary, self.archive_attachment(row['fields'])]
            snapshot = {'checked_at': time.time(), 'complete': True, 'entries': entries}
            self.store.put_document(NS, key, snapshot)
            return snapshot

    def remember_day_archive(self, summary, attachment):
        scope, day = summary['scope'], summary['date']
        key = f'day-archive:{scope}:{day}'
        try:
            with self.day_archive_locks[scope]:
                snapshot = self.store.get_document(NS, key) or {}
                snapshot.setdefault('entries', {})[summary['id']] = [summary, attachment]
                snapshot['checked_at'] = 0
                self.store.put_document(NS, key, snapshot)
        except Exception:
            logging.exception('%s楼巡检归档索引暂未写入缓存', scope)

    def warm_shift_forms(self, scope):
        """Prime the existing immutable workbook cache from verified local attachments only."""
        day, shift = duty_period(dt.datetime.now(CN))
        active = self.load(scope).get('active')
        if (active and active.get('worksheet_mode') and not active.get('completed')
                and (active['duty']['date'], active['duty']['shift']) == (day, shift)):
            self.visit_projection(active, scope)
            self.active_report_content(active, scope, live_form=True)
        snapshot = self.day_archive_snapshot(scope, day, refresh=False)
        for summary, attachment in snapshot.get('entries', {}).values():
            if (summary.get('scope'), summary.get('date'), summary.get('shift')) != (scope, day, shift + '班'):
                continue
            content = self.download_archive(attachment, local_only=True)
            if content and len(content) <= 2 * 1024 * 1024:
                archived_report_content(content, scope, summary['round_id'], shift, summary['round'], True)

    def cache_archive_content(self, token, content):
        try:
            self.store.put_document(NS, 'archive-file:' + token, {'content': base64.b64encode(content).decode('ascii')})
        except Exception:
            logging.exception('巡检归档附件暂未写入本地缓存')

    def download_archive(self, attachment, *, local_only=False):
        cached = self.store.get_document(NS, 'archive-file:' + attachment['file_token']) or {}
        if cached.get('content'):
            try:
                return base64.b64decode(cached['content'], validate=True)
            except (ValueError, TypeError):
                pass  # Re-fetch a damaged cache from the verified attachment.
        if local_only:
            return None
        extra = parse_qs(urlsplit(attachment.get('url') or '').query).get('extra', [''])[0]
        with self.cloud.lock:
            headers = self.cloud.headers()
        try:
            content, _ = self.cloud.http.request_bytes('GET',
                API + 'drive/v1/medias/' + attachment['file_token'] + '/download',
                headers=headers, params={'extra': extra} if extra else None, max_bytes=MAX_ARCHIVE)
        except FeishuHTTPError:
            raise RiskError('未能下载飞书巡检附件，请核对附件权限或稍后重试。', 503) from None
        self.cache_archive_content(attachment['file_token'], content)
        return content

    @staticmethod
    def archive_version(attachment):
        return hashlib.sha256(attachment['file_token'].encode()).hexdigest()

    def archive_detail(self, scope, rid):
        _, summary, attachment, _ = self.archive_record(scope, rid)
        return self.read_archive_detail(summary, attachment)

    def read_archive_detail(self, summary, attachment):
        with archived_workbook(self.download_archive(attachment), summary['round_id'], summary['scope']) as book:
            devices = archived_devices(book, summary['scope'])
        return {**summary, 'version': self.archive_version(attachment), 'devices_data': devices}

    @staticmethod
    def verify_archive_fields(fields, expected, error_message='飞书尚未完整确认修改，请重试保存。'):
        for name, value in expected.items():
            actual = fields.get(name)
            if name in ('巡检快照', '上版巡检快照'):
                matches = (isinstance(actual, list) and len(actual) == 1 and isinstance(actual[0], dict)
                           and actual[0].get('file_token') == value[0]['file_token'])
            elif isinstance(value, (int, float)) and not isinstance(value, bool):
                try:
                    number = Decimal(str(actual)) if isinstance(actual, (int, float, str)) and not isinstance(actual, bool) else None
                    matches = number is not None and number.is_finite() and number == Decimal(str(value))
                except InvalidOperation:
                    matches = False
            else:
                matches = (plain(actual) if isinstance(value, str) else actual) == value
            if not matches:
                raise RiskError(error_message, 503)

    def apply_archive_edit(self, scope, rid, path, current_version, expected):
        _, _, latest, _ = self.archive_record(scope, rid)
        if self.archive_version(latest) != current_version:
            raise RiskError('这条巡检已被修改，请重新打开后核对最新数据。', 409)
        self.cloud.request('PUT', path, json={'fields': expected})
        _, summary, attachment, fields = self.archive_record(scope, rid)
        self.verify_archive_fields(fields, expected)
        self.remember_day_archive(summary, attachment)
        return summary, attachment

    def edit_archive(self, scope, rid, payload, actor):
        version, changes = payload.get('version'), payload.get('changes')
        fingerprint = hashlib.sha256(json.dumps([version, changes, payload.get('cells')], sort_keys=True).encode()).hexdigest()
        key = 'history-edit:' + rid
        with self.locks[scope]:
            path, summary, attachment, fields = self.archive_record(scope, rid)
            state = self.load(scope)
            active = state.get('active')
            if summary['round_id'] in state.get('rollovers', {}) or (active and active['id'] == summary['round_id']):
                raise RiskError('本轮归档尚未确认，请先在本班页面完成归档重试。', 409)
            current_version = self.archive_version(attachment)
            pending = self.store.get_document(NS, key) or {}
            pending_is_current = pending.get('token') == attachment['file_token']
            same_edit = pending.get('fingerprint') == fingerprint and (pending_is_current or not pending.get('confirmed'))
            if pending_is_current and (same_edit or not pending.get('confirmed')):
                self.verify_archive_fields(fields, pending['fields'])
                if not pending.get('confirmed'):
                    pending['confirmed'] = True
                    self.store.put_document(NS, key, pending)
                if same_edit:
                    return self.read_archive_detail(summary, attachment)
            if version != current_version:
                raise RiskError('这条巡检已被修改，请重新打开后核对最新数据。', 409)
            if not same_edit:
                if (pending and not pending.get('confirmed')
                        and pending['fields']['上版巡检快照'][0]['file_token'] == attachment['file_token']):
                    self.apply_archive_edit(scope, rid, path, current_version, pending['fields'])
                    self.store.put_document(NS, key, {**pending, 'confirmed': True})
                    raise RiskError('上一份修改已确认，请重新打开记录后再修改。', 409)
                previous_content=self.download_archive(attachment)
                with archived_workbook(previous_content, summary['round_id'], scope) as book:
                    devices = archived_devices(book, scope)
                    if payload.get('cells'):
                        slot = summary['shift'].removesuffix('班') + str(summary['round'])
                        changes = apply_cells(book, scope, payload['cells'], actor, slot=slot)
                    else:
                        edit_archived_devices(book, devices, changes, actor)
                    try:
                        refresh_archived_original(book, changes, actor)
                    except (KeyError, ValueError, TypeError, IndexError) as error:
                        raise RiskError('历史原表映射无法核验，本次修改尚未保存。', 409) from error
                    devices = archived_devices(book, scope)
                    confirmed = sum(any(not row['read_only'] for row in device['rows'])
                                    and all(row['read_only'] or row['value'].strip() for row in device['rows'])
                                    for device in devices)
                    abnormal = sum(device['result'] == '异常' for device in devices)
                    output = io.BytesIO()
                    book.save(output)
                self.ensure_archive_fields({**ARCHIVE_FIELDS, **EDIT_FIELDS})
                updated_content=preserve_artwork(output.getvalue(),read_artwork(io.BytesIO(previous_content)))
                token = self.upload_archive(updated_content, 'DE巡检修订-' + summary['round_id'][:10] + '.xlsx')
                pending = {'fingerprint': fingerprint, 'token': token, 'fields': {
                    '巡检快照': [{'file_token': token}],
                    '上版巡检快照': [{'file_token': attachment['file_token']}],
                    '最后修改人': actor, '最后修改时间': int(time.time() * 1000),
                    '现场已核对设备数': confirmed, '异常设备数': abnormal}}
                self.store.put_document(NS, key, pending)
            updated, saved = self.apply_archive_edit(scope, rid, path, current_version, pending['fields'])
            self.store.put_document(NS, key, {**pending, 'confirmed': True})
            return self.read_archive_detail(updated, saved)

    def finish(self, state_key, state, active, actor, order):
        content = None
        if 'completed' not in active:
            active['completed'] = int(time.time() * 1000)
            active['actor'] = actor
            active['archive_order'] = order
            content = workbook(active, {active['duty']['scope']: order})
            self.store.put_document(NS, 'submitted:' + active['id'], copy.deepcopy(active))
            self.store.put_document(NS, state_key, state)
        self.ensure_archive_fields()
        path = self.path(ARCHIVE) + '/records'
        archive_key = 'DE巡检 ' + active['id']
        existing = self.records(ARCHIVE, {'filter': {'conjunction': 'and', 'conditions': [
            {'field_name': '文本', 'operator': 'is', 'value': [archive_key]}]}}, page_size=20)
        if len(existing) > 1:
            raise RiskError('巡检编号对应多条存档，请管理员核对。', 409)
        scopes = list(active['batches'])
        reviews = active.get('reviews')
        counts = {} if reviews is None else {
            '现场已核对设备数': sum(
                bool(parameters(device)) and not any(section.get('missing') for section in device['sections'])
                and review.get('result') in ('正常', '异常')
                and all(item.get('read_only') or review.get('values', {}).get(item['id'], '').strip()
                        for item in parameters(device))
                for scope in active['batches'] for device in selected_devices(active, scope)
                for review in [reviews.get(device['id'], {})]),
            '异常设备数': sum(review['result'] == '异常' for review in reviews.values()),
        }
        expected = {
            '文本': archive_key,
            '巡检范围': '、'.join(scope + '楼' for scope in scopes),
            '排班日期': active['duty']['date'],
            '班次': active['duty']['shift'] + '班',
            '巡检轮次': active['round'],
            **counts,
        }
        if active['duty'].get('group'):
            expected['班组'] = active['duty']['group']
        if existing:
            rid = existing[0]['record_id']
        else:
            if not active.get('file_token'):
                if content is None:
                    content = workbook(active, {active['duty']['scope']: active['archive_order']})
                filename = 'DE巡检表-' + active['id'][:10] + '.xlsx'
                active['file_token'] = self.upload_archive(content, filename)
                self.store.put_document(NS, state_key, state)
            fields = {
                **expected,
                '开始人员': active.get('started_by') or active['actor'],
                '巡检人员': active['actor'],
                '开始时间': active['started'],
                '完成时间': active['completed'],
                '源数据批次': '；'.join(scope + '楼 ' + formatted_time(batch['batch'])
                                    for scope, batch in active['batches'].items()),
                '设备数': sum(len(selected_devices(active, scope)) for scope in active['batches']),
                '源表记录数': sum(len(batch['rows']) for batch in active['batches'].values()),
                '巡检快照': [{'file_token': active['file_token']}],
            }
            response = self.cloud.request('POST', path, params={'client_token': _stable_uuid4_client_token(archive_key)},
                                          json={'fields': fields})
            rid = (response.get('record') or {}).get('record_id')
        if not isinstance(rid, str) or not re.fullmatch(r'rec[A-Za-z0-9]+', rid):
            raise RiskError('飞书未确认巡检记录，请重试本次归档。', 503)
        error_message = '巡检存档回读未确认，请重试核对原记录。'
        record = self.cloud.request('GET', path + '/' + rid).get('record') or {}
        if record.get('record_id') != rid or not active.get('file_token'):
            raise RiskError(error_message, 503)
        self.verify_archive_fields(record.get('fields') or {},
                                   {**expected, '巡检快照': [{'file_token': active['file_token']}]}, error_message)
        summary = self.archive_summary(record, scopes[0])
        if summary:
            self.remember_day_archive(summary, self.archive_attachment(record['fields']))
        state['history'] = ([{'id': active['id'], 'duty': active['duty'], 'round': active['round'],
                              'actor': active['actor'], 'completed': active['completed'],
                              'url': f'https://vnet.feishu.cn/base/{BASE}?table={ARCHIVE}&view={ARCHIVE_VIEW}&record={rid}'}] + state['history'])[:40]
        state['active'] = None


def chiller_inspection_details(active, template, sheet):
    """Use the assigned profession's confirmation or a recorded sheet edit."""
    key = json.dumps([template, sheet], ensure_ascii=False, separators=(',', ':'))
    profession = active.get('sheet_groups', {}).get(key, '暖通')
    confirmed = active.get('profession_confirmations', {}).get(profession) or {}
    edited = active.get('chiller_editor') or {}
    recorded_at = active.get('started')
    for name, timestamp in ((confirmed.get('actor'), confirmed.get('confirmed')),
                            (edited.get('actor'), edited.get('at')),
                            (active.get('started_by') if active.get('professions') == [profession] else '', recorded_at)):
        if (name and name not in (SYSTEM_INSPECTION_ACTOR, SYSTEM_ROLLOVER_ACTOR)
                and not name.startswith(('ou_', 'person:', '南通基地-'))):
            return name, timestamp or recorded_at
    return '', recorded_at


def _workbook_rows(active, orders):
    summary, readings, reviews = [], [], []
    for scope, batch in active['batches'].items():
        selected = {device['id'] for device in (batch['devices'] if active.get('worksheet_mode') else selected_devices(active, scope))}
        ordered = [item for item in DailyInspection.ordered(batch, orders.get(scope, [])) if item['id'] in selected]
        form_devices = (omit_occupied_form_cells(batch.get('form_devices', []), []) if active.get('worksheet_mode')
                        else selected_form_devices(active, scope))
        for order, device in enumerate([*ordered, *form_devices], 1):
            for section in device['sections']:
                prefix = (scope + '楼', order, device['name'], device['profession'], section['location'], section['form'])
                for label, value in section['values'].items():
                    summary.append((*prefix, label, value, section['integrity'], section['missing'], section['note']))
            for point in device['points']:
                cells = point.get('round_cells') or {}
                readings.append((scope + '楼', order, device['name'], device['profession'], point['point_id'],
                                 point['name'], point.get('handover_value', point['value']), formatted_time(point['sampled']), point['path'],
                                 point['template'], point['sheet'], point['cell'], point['integrity'], point['note'],
                                 *(cells.get(slot, '') for slot in ('白1', '白2', '夜1', '夜2'))))
            review = active.get('reviews', {}).get(device['id']) or {'values': {}, 'result': '', 'note': ''}
            rows = parameters(device)
            points = {point['id']: point for point in device['points']}
            prefix = (scope + '楼', order, device['id'], device['name'], device['profession'])
            outcome = (review['result'], review['note'], review.get('actor'))
            for item in rows:
                section = device['sections'][item['section']] if 'section' in item else None
                point = points.get(item.get('point'), {})
                location = section['location'] if section is not None else point.get('location')
                source = section['form'] if section is not None else point.get('point_id')
                current_value = review['values'].get(item['id'], source_text(item['reference']))
                status = ('配置停用' if item.get('read_only') else
                          '源数据不完整：' + section['missing'] if section and section.get('missing')
                          and not str(current_value or '').strip() else '')
                if item.get('value_type') == '状态' and not item.get('read_only'):
                    status = '状态测点' + ('；' + status if status else '')
                    if item.get('mode_cell'):
                        status += '；制冷模式'
                if item.get('default_state') and (item['id'] not in review['values']
                                                 or item['id'] in review.get('default_states', ())):
                    status = '；'.join(filter(None, (status, '系统默认√')))
                if section and (shared_point := section.get('shared_temperature_points', {}).get(item['name'])):
                    status = '；'.join(filter(None, (status, f'共用冷机测点 {shared_point}')))
                if item.get('handover'):
                    sample = item['handover']
                    status = '；'.join(filter(None, (status, '容量运行模式' if sample['source'] == HANDOVER_MODE
                                                    else '交接审核实测', formatted_time(sample['sampled']), sample['note'])))
                reviews.append((*prefix, location, source, item['name'], item['reference'],
                                review['values'].get(item['id'], source_text(item['reference'])) or None, status, *outcome))
            if not rows:
                reviews.append((*prefix, '', '', '', '', '', '无可填参数', *outcome))
    duty = active.get('duty', {})
    try:
        catalogue = with_cell_exemptions(original_templates(), active.get('cell_exemptions'))
    except (OSError, ValueError, TypeError, KeyError, IndexError) as error:
        raise RiskError('巡检原表布局无法读取，本轮未归档。', 409) from error
    point_columns = ('楼栋','顺序','设备','专业','测点ID','测点名称','读数','采样时间','测点路径','模板','页签','单元格','数据完整性','备注','白班1单元格','白班2单元格','夜班1单元格','夜班2单元格')
    return summary, readings, reviews, catalogue, point_columns


def _render_round_forms(active, scope, templates, readings, reviews, point_columns, strict_original):
    duty = active['duty']
    report_sheets = [{'name':'测点读数','rows':[point_columns, *readings]},
                     {'name':REVIEW_SHEET,'rows':[REVIEW_COLUMNS, *reviews]}]
    humidifiers = humidifier_positions(active, scope)
    all_entries = original_cells(report_sheets, templates, duty.get('shift'), active.get('round'))
    entries = [entry for entry in all_entries
               if (entry['template'], entry['sheet'], entry['cell']) not in humidifiers]
    if not strict_original:
        entries = [entry for entry in entries if not entry.get('conflict')]
    views = original_views(templates, [{'shift':duty.get('shift'), 'round':active.get('round'),
                                        'original_cells':entries}])
    layouts = {(item['name'], sheet['name']): sheet for item in templates for sheet in item['sheets']}
    batch = active['batches'][scope]
    marks = {**batch.get('operating_marks', {}), **batch.get('carried_pump_pressures', {})}
    for view in views:
        inspector, inspected = '', None
        if view['sheet'].strip() == CHILLER_SHEET:
            occupied = {entry['cell'] for entry in entries
                        if (entry['template'], entry['sheet']) == (view['template'], view['sheet'])}
            layout = layouts[view['template'], view['sheet']]
            operating_cells = list(unbound_operating_cells(marks, view['template'], layout, occupied))
            # The original snapshot keeps its existing level readings. A
            # verified supplementary value can only fill an empty cell.
            if levels := batch.get('auxiliary_levels'):
                level_occupied = {entry['cell'] for entry in entries
                                  if (entry['template'], entry['sheet']) == (view['template'], view['sheet'])
                                  and (entry['value'] not in ('', None) or entry.get('read_only'))}
                operating_cells.extend(unbound_operating_cells(levels, view['template'], layout, level_occupied))
            overlay_views([view], operating_cells)
            view['filled'].update(item['cell'] for item in operating_cells)
            inspector, stamp = chiller_inspection_details(active, view['template'], view['sheet'])
            if stamp:
                inspected = dt.datetime.fromtimestamp(stamp / 1000, CN)
        header = form_header(layouts[view['template'], view['sheet']], duty,
                             inspector=inspector, started=inspected)
        view['filled'].update(header)
        for address, value in header.items():
            col, row = coordinate_from_string(address)
            view['rows'][row - 1][column_index_from_string(col) - 1] = value
    overrides = visible_sheet_overrides(active, layouts)
    overlay_views(views, overrides)
    if humidifiers:
        manual = {(item['template'], item['sheet'], item['cell']): item['value']
                  for item in active.get('manual_sheet_cells', []) if item.get('humidifier_state')}
        for view in views:
            for template, sheet_name, address in humidifiers:
                if (template, sheet_name) != (view['template'], view['sheet']):
                    continue
                col, row = coordinate_from_string(address)
                value = manual.get((template, sheet_name, address))
                view['rows'][row - 1][column_index_from_string(col) - 1] = value or None
                if value:
                    view['filled'].add(address)
                else:
                    view['filled'].discard(address)
    # Freeze the display projection in the original forms only. The review,
    # sensor, source snapshot and manual values above retain their actual data.
    stopped = hvac_form_marks(active, layouts)
    for view in views:
        for address in stopped.get((view['template'], view['sheet']), ()):
            col, row = coordinate_from_string(address)
            view['rows'][row - 1][column_index_from_string(col) - 1] = '△'
            view['filled'].add(address)
    filled_by_sheet = {(view['template'], view['sheet']): view['filled'] for view in views}
    for edit in overrides:
        filled = filled_by_sheet.get((edit['template'], edit['sheet']))
        if filled is not None:
            filled.add(edit['cell'])
    return views, entries, all_entries


def live_form_content(active, scope):
    """Use the exporter's exact mappings and overlays without an XLSX round trip."""
    _, readings, reviews, catalogue, point_columns = _workbook_rows(active, {scope: []})
    templates = [t for t in catalogue if t['scope'] == scope]
    views, _, entries = _render_round_forms(active, scope, templates, readings, reviews, point_columns, False)
    devices = {row[2]: (row[3], row[12]) for row in reviews}
    mapped = {(c['template'], c['sheet'], c['cell']):c for c in entries}
    mapped_cells = {}
    for template, sheet, cell in mapped:
        mapped_cells.setdefault((template, sheet), set()).add(cell)
    fixed = {(t['name'], s['name']):set(s.get('slash_cells', ())) for t in templates for s in t['sheets']}
    extras = []
    for view in views:
        page = view['template'], view['sheet']
        # A blank can be intentional, e.g. a humidifier without an operating choice.
        for address in (view['filled'] | mapped_cells.get(page, set())) - fixed[page]:
            col, row = coordinate_from_string(address)
            index = column_index_from_string(col)-1
            value = json_cell_value(view['rows'][row-1][index])
            original = view['template_rows'][row-1][index]
            key = (view['template'], view['sheet'], address)
            if key in mapped:
                mapped[key]['value'] = value
            elif ('' if value is None else str(value)) != ('' if original is None else str(original)):
                extras.append(dict(template=key[0], sheet=key[1], cell=address, value=value))
    for entry in entries:
        label, note = devices.get(entry['device'], (None, None))
        if label:
            entry['device_name'] = label
        if str(entry.get('value') or '').strip() == '×' and note:
            entry['note'] = note
    return len(entries)+len(extras), dict(sheets=[], original_cells=entries, extra_cells=extras,
        source_time=source_query_time(active['batches'][scope]), sheet_groups=active.get('sheet_groups', {}),
        auto_closed=bool(active.get('auto_closed')))


def workbook(active, orders, *, strict_original=True, presentation=True):
    from openpyxl import Workbook
    from openpyxl.cell import WriteOnlyCell
    from openpyxl.styles import Font, PatternFill

    book = Workbook(write_only=True)

    def sheet(name, columns, rows):
        target = book.create_sheet(name)
        target.freeze_panes = 'A2'
        def cell(value):
            if isinstance(value, (dict, list)):
                value = plain(value)
            result = WriteOnlyCell(target, value=value)
            if isinstance(value, str):
                result.data_type = 's'
            return result
        headers = [cell(label) for label in columns]
        for header in headers:
            header.fill = PatternFill('solid', fgColor='174785')
            header.font = Font(color='FFFFFF', bold=True)
        target.append(headers)
        for row in rows:
            target.append([cell(value) for value in row])

    duty = active.get('duty', {})
    summary, readings, reviews, catalogue, point_columns = _workbook_rows(active, orders)
    if strict_original:
        try:
            for scope in active['batches']:
                selected_professions = active.get('professions')
                required = required_sheets(active, scope, selected_professions)
                templates = [{**item, 'sheets': [sheet for sheet in item['sheets']
                             if form_sheet_key(item['name'], sheet['name']) in required]}
                             for item in catalogue if item.get('scope') == scope]
                source_sheets = [{'name':'测点读数','rows':[point_columns, *readings]},
                                 {'name':REVIEW_SHEET,'rows':[REVIEW_COLUMNS, *reviews]}]
                conflicts = [entry for entry in original_cells(source_sheets, templates, duty.get('shift'), active.get('round'))
                             if entry.get('conflict')]
                if conflicts:
                    first = conflicts[0]
                    raise RiskError(f'有 {len(conflicts)} 处原表对应的设备数据与测点读数不一致；'
                                    f'请在原表核对「{first["sheet"].strip()} · {first["cell"]}」后再归档。', 409)
        except (OSError, ValueError, TypeError, KeyError, IndexError) as error:
            raise RiskError('巡检原表或测点映射无法核验，本轮未归档。', 409) from error
    sheet('巡检信息', ('巡检编号', '开始人员', '完成人员', '排班日期', '班次', '巡检轮次',
                      '开始时间', '完成时间', '楼栋', '源表批次', '源表行数', '班组', '巡检专业', '源查询时间'),
          [(active['id'], active.get('started_by') or active['actor'], active['actor'] if active.get('completed') else '',
            duty.get('date'), duty.get('shift'), active.get('round'),
            formatted_time(active['started']), formatted_time(active.get('completed')),
            scope + '楼', formatted_time(batch['batch']), len(batch['rows']), duty.get('group', ''),
             '、'.join(active.get('professions') or sorted({device_profession(device) for device in batch['devices']})),
             source_query_time(batch) or None)
           for scope, batch in active['batches'].items()])
    if isinstance(active.get('professions'), list):
        confirmations = active.get('profession_confirmations', {})
        sheet('专业确认', ('专业', '确认人员', '确认时间', '资料版本'),
              [(profession, confirmations.get(profession, {}).get('actor', ''),
                formatted_time(confirmations.get(profession, {}).get('confirmed')),
                confirmations.get(profession, {}).get('version', '')) for profession in active['professions']])
    sheet('确认方式', ('方式','说明'), [('自动收尾' if active.get('auto_closed') else '人工确认', '保留采集值和已保存修改，未进行人工核对' if active.get('auto_closed') else '')])
    sheet('工作表分组', ('原表标识', '本班专业'), [(key, value) for key, value in active.get('sheet_groups', {}).items()])
    sheet('DE巡检表', ('楼栋','顺序','设备','专业','位置','巡检表单','参数','读数','数据完整性','缺少源数据','备注'), summary)
    sheet('测点读数', point_columns, readings)
    sheet(REVIEW_SHEET, REVIEW_COLUMNS, reviews)
    for scope, batch in active['batches'].items():
        rows = batch['rows']
        columns = list(dict.fromkeys(key for row in rows for key in row['fields']))
        sheet(scope + '楼源表快照', ['源记录ID', *columns],
              ([row['record_id'], *(row['fields'].get(key) for key in columns)] for row in rows))
    # Freeze the rendered form and its mapping together with the review data.
    # History edits update only these exact saved coordinates, not today's catalogue.
    mappings, form_index, titles = [], [], set(book.sheetnames)
    artworks={}
    try:
        for scope in active['batches']:
            professions = active.get('professions')
            templates = [item for item in catalogue if item.get('scope') == scope and
                         (active.get('worksheet_mode') or not isinstance(professions, list)
                          or item.get('profession') in professions)]
            views, entries, _ = _render_round_forms(active, scope, templates, readings, reviews, point_columns, strict_original)
            names = {}
            for source in views:
                base = re.sub(r'[\\/*?:\[\]]', '_', source['name'])[:27]
                title, suffix = base, 1
                while title in titles:
                    suffix += 1
                    title = base[:27] + f'-{suffix}'
                titles.add(title)
                names[(source['template'], source['sheet'])] = title
                form_index.append((title, source['template'], source['sheet']))
                target = book.create_sheet(title)
                write_original_sheet(target, source if presentation else {**source,'excel_styles':[],'excel_settings':{}})
                if presentation and source.get('artwork'):artworks[title]=source['artwork']
            for entry in entries:
                name = names.get((entry['template'], entry['sheet']))
                if not name:
                    raise ValueError('原表不存在')
                for member in entry.get('members', [entry]):
                    mappings.append((name, entry['cell'], member['device'], member['kind'], member['point_id'],
                                     member['parameter'], member.get('location'), member.get('form')))
    except (OSError, ValueError, TypeError, KeyError, IndexError) as error:
        raise RiskError('巡检原表或测点映射无法核验，本轮未归档。', 409) from error
    sheet(ORIGINAL_MAPPING_SHEET, ORIGINAL_MAPPING_COLUMNS, mappings)
    book[ORIGINAL_MAPPING_SHEET].sheet_state = 'hidden'
    sheet(ORIGINAL_INDEX_SHEET, ORIGINAL_INDEX_COLUMNS, form_index)
    book[ORIGINAL_INDEX_SHEET].sheet_state = 'hidden'
    stream = io.BytesIO()
    book.save(stream)
    return preserve_artwork(stream.getvalue(),artworks)


@lru_cache(maxsize=8)
def archived_report_content(content, scope, identity, shift, number, frozen, exemptions=None):
    """Reuse parsed immutable attachments across sheet changes and status refreshes."""
    templates = [item for item in original_templates() if item.get('scope') == scope]
    with archived_workbook(content, identity, scope) as book:
        sheets, cells = [], 0
        original_names = ({row[0] for row in book[ORIGINAL_INDEX_SHEET].iter_rows(min_row=2, values_only=True) if row[0]}
                          if ORIGINAL_INDEX_SHEET in book else set())
        for sheet in book.worksheets:
            if sheet.title in {ORIGINAL_MAPPING_SHEET, ORIGINAL_INDEX_SHEET} or sheet.title in original_names:
                continue
            if sheet.max_row > MAX_ROWS or sheet.max_column > 200:
                raise RiskError('巡检附件数据过大，请核对原记录后重试。', 413)
            cells += sheet.max_row * sheet.max_column
            if cells > 1000000:
                raise RiskError('当日巡检数据过大，请分开查看原记录。', 413)
            rows = [[value.isoformat(sep=' ') if isinstance(value, dt.datetime) else value.isoformat() if isinstance(value, (dt.date, dt.time)) else value
                     if isinstance(value, (str, int, float, bool)) or value is None else str(value)
                     for value in row] for row in sheet.iter_rows(values_only=True)]
            sheets.append({'name': sheet.title, 'rows': rows})
        if frozen and ORIGINAL_MAPPING_SHEET in book and ORIGINAL_INDEX_SHEET in book:
            entries = frozen_readings(book, scope, templates)
        else:
            entries = original_cells(sheets, with_cell_exemptions(templates, exemptions), shift, number)
        extras = form_extras(book, templates, entries) if ORIGINAL_INDEX_SHEET in book else []
        devices = {row[2]: (row[3], row[12]) for row in book[REVIEW_SHEET].iter_rows(
                   min_row=2, max_col=len(REVIEW_COLUMNS), values_only=True) if row[2]}
        for entry in entries:
            label, note = devices.get(entry.get('device'), (None, None))
            if label:
                entry['device_name'] = label
            if str(entry.get('value') or '').strip() == '×' and note:
                entry['note'] = note
        groups = {row[0]:row[1] for row in book['工作表分组'].iter_rows(min_row=2, values_only=True) if row[0]} if '工作表分组' in book else {}
        automatic = '确认方式' in book and book['确认方式']['A2'].value == '自动收尾'
        info = book['巡检信息']
        source_time = info['N2'].value if info['N1'].value == '源查询时间' else None
    return cells, {'auto_closed': automatic, 'source_time': source_time, 'sheets': sheets,
                   'original_cells': entries, 'extra_cells': extras, 'sheet_groups': groups}


def inspection_report(service, scope, day, owner, actor, *, include_active=False, drafts=None, active_id=None, only_shift=None,
                      summary_only=False, view_sheet=None, lookup=None, lookup_round=None, archive_mode=None, professions=None, form_only=False):
    """Read one duty date's archived sheets and, when authorized, the current snapshot."""
    try:
        day = dt.date.fromisoformat(day).isoformat()
    except (ValueError, TypeError):
        raise RiskError('请选择有效巡检日期。', 400) from None
    if scope not in SOURCES:
        raise RiskError('请选择有效的巡检楼栋。', 400)
    if not isinstance(drafts, dict):
        raise RiskError('本机填写资料格式无效。', 400)
    with service.locks[scope]:
        state = service.load(scope)
        pending_rounds = [service.store.get_document(NS, 'rollover:' + identity) or {}
                          for identity, item in state.get('rollovers', {}).items() if item['duty']['date'] == day
                          and (not only_shift or item['duty']['shift'] == only_shift)]
        tracked_active = state.get('active')
        if tracked_active and (tracked_active['duty']['date'] != day
                               or only_shift and tracked_active['duty']['shift'] != only_shift):
            tracked_active = None
        if drafts:
            tracked_active = copy.deepcopy(tracked_active)
        active = tracked_active if include_active else None
        order = service.order(owner, scope) if active and drafts else []
    if drafts:
        if (not active or active.get('id') != active_id or active.get('duty', {}).get('date') != day
                or 'completed' in active):
            raise RiskError('本机填写对应的巡检已变化，请刷新并核对后再查看或导出。', 409)
        before = active.get('reviews', {})
        reviews, version = merge_reviews(active, review_devices(active, scope), drafts,
                                         actor + '（本机未共享）')
        if isinstance(active.get('professions'), list):
            confirmations = dict(active.get('profession_confirmations', {}))
            for device in review_devices(active, scope):
                if review_content(before.get(device['id'], {})) != review_content(reviews.get(device['id'], {})):
                    confirmations.pop(device_profession(device), None)
            active['profession_confirmations'] = confirmations
        active.update(reviews=reviews, review_version=version)

    archive_warning = ''
    snapshot = {}
    try:
        if archive_mode:
            snapshot = service.day_archive_snapshot(scope, day, refresh=archive_mode == 'refresh')
            archives = [entry[0] for entry in snapshot.get('entries', {}).values()]
        else:
            archives = service.archive_history(scope, day)
    except (RiskError, FeishuHTTPError):
        if archive_mode:
            snapshot = service.day_archive_snapshot(scope, day, refresh=False)
            archives = [entry[0] for entry in snapshot.get('entries', {}).values()]
        elif not pending_rounds and not active:
            raise
        else:
            archives = []
        archive_warning = '云端历史暂未读取，当前展示本地已保存的巡检；恢复连接后可刷新。'
    archive_incomplete = bool(archive_mode and not snapshot.get('complete'))
    if archive_incomplete and not archive_warning:
        archive_warning = '已显示本地数据，正在核对云端归档。'
    try:
        templates = [item for item in original_templates() if item.get('scope') == scope]
    except (OSError, ValueError, TypeError, KeyError):
        logging.exception('巡检原表布局不可用')
        templates = []
    result = {'scope': scope, 'date': day, 'captured': int(time.time() * 1000), 'rounds': [],
              'original_templates': templates, 'archive_warning':archive_warning,
              'sheet_filter': list(view_sheet) if view_sheet else None, 'summary_only': summary_only,
              'exemptions': state.get('exemptions', {'revision': 0, 'sheets': {}})}
    cells = 0
    visible_sheets = allowed_inspection_sheets(scope, professions) if professions is not None else set()

    def collect(summary, content=None, parsed=None, exemptions=None):
        nonlocal cells
        summary = inspection_history_metadata(summary, professions)
        if summary_only:
            result['rounds'].append({**summary, 'original_cells': [], 'extra_cells': []})
            return
        frozen = summary['status'] in ('已归档', '待归档核验')
        if parsed is None:
            reader = archived_report_content if frozen and len(content) <= 2 * 1024 * 1024 else archived_report_content.__wrapped__
            args = (content, scope, summary['round_id'], summary['shift'], summary['round'], frozen)
            parsed = reader(*args, exemptions) if exemptions else reader(*args)
        count, data = parsed
        if professions is not None:
            allowed = allowed_inspection_sheets(scope, professions, data.get('sheet_groups'))
            visible_sheets.update(allowed)
            data = {**data, 'sheets': [],
                    **{key: [cell for cell in data[key] if form_sheet_key(cell['template'], cell['sheet']) in allowed]
                       for key in ('original_cells', 'extra_cells')}}
        if active and summary['round_id'] == active['id']:
            batch = active['batches'][scope]
            if not active.get('completed') and (not view_sheet or view_sheet[1] == HUMIDIFIER_SHEET):
                saved = {(item['template'], item['sheet'], item['cell']): item.get('humidifier_state')
                         for item in active.get('manual_sheet_cells', [])}
                positions = humidifier_positions(active, scope)
                readings = humidifier_readings(active, scope, positions)
                summary['humidifier_cells'] = [
                    {'template': template, 'sheet': sheet, 'cell': cell, 'device': item['target_device'],
                     'mode': saved.get((template, sheet, cell)), 'reading': readings.get(item['point_id'], '')}
                    for (template, sheet, cell), item in positions.items()
                    if (not view_sheet or view_sheet == (template, sheet)) and (professions is None or
                        form_sheet_key(template, sheet) in allowed)
                ]
            template = batch.get('operating_template')
            known = {**batch.get('operating_marks', {}), **batch.get('carried_pump_pressures', {}),
                     **batch.get('auxiliary_levels', {})}
            if active.get('hvac_stopped_cells'):
                stopped = hvac_form_marks(active, active_form_layouts(active, scope))
                data = {**data, 'original_cells': [
                    {**entry, 'verified_operating': True}
                    if entry['value'] == '△' and entry['cell'] in stopped.get((entry['template'], entry['sheet']), ())
                    else entry for entry in data['original_cells']
                ]}
            if template and known:
                # Configured sensor readings and verified operating marks are
                # both eligible for display. Catalogue placeholders alone are not.
                data = {**data, 'original_cells': [
                    {**entry, 'verified_operating': True}
                    if (entry['template'] == template and entry['sheet'].strip() == CHILLER_SHEET
                        and known.get(entry['cell']) not in (None, '')
                        and str(entry['value']) == known[entry['cell']])
                    else entry for entry in data['original_cells']
                ]}
        cells += count
        if cells > 1000000:
            raise RiskError('当日巡检数据过大，请分开查看原记录。', 413)
        if view_sheet:
            summary['abnormal_cells'] = [
                {key: entry.get(key) for key in ('template', 'sheet', 'cell', 'device_name', 'parameter', 'note')}
                for entry in data['original_cells'] + data['extra_cells'] if str(entry.get('value') or '').strip() == '×'
            ]
            data = {**data, **{key: [cell for cell in data[key] if (cell['template'], cell['sheet']) == view_sheet]
                              for key in ('original_cells', 'extra_cells')}}
        if lookup and (not lookup_round or lookup_round == summary['round_id']):
            summary['lookup_cells'] = [
                {key: entry.get(key) for key in ('template', 'sheet', 'cell', 'device_name', 'parameter')}
                for entry in data['original_cells']
                if lookup in ' '.join(str(entry.get(key) or '') for key in ('device_name', 'parameter')).casefold()
            ][:100]
        if lookup:
            result['rounds'].append(summary)
            return
        result['rounds'].append({**summary, **data})

    archived_ids = set()
    for summary in archives:
        if only_shift and (summary.get('shift') or '').removesuffix('班') != only_shift:
            continue
        confirmed, attachment = summary, None
        if lookup and lookup_round and summary['round_id'] != lookup_round:
            continue
        if not summary_only:
            if archive_mode:
                attachment = snapshot['entries'][summary['id']][1]
            else:
                _, confirmed, attachment, _ = service.archive_record(scope, summary['id'])
            if any(confirmed.get(key) != summary.get(key) for key in ('round_id', 'date', 'scope', 'shift', 'round')):
                raise RiskError('巡检归档在读取时发生变化，请刷新后重试。', 409)
        if confirmed['round_id'] in archived_ids:
            raise RiskError('发现重复巡检归档，请先核对原记录。', 409)
        archived_ids.add(confirmed['round_id'])
        pending_active = next((item.get('active') for item in pending_rounds if (item.get('active') or {}).get('id') == confirmed['round_id']),None)
        if tracked_active and 'completed' in tracked_active and tracked_active['id'] == confirmed['round_id']:
            pending_active = tracked_active
        is_pending = bool(pending_active)
        if is_pending and attachment and pending_active.get('file_token') != attachment.get('file_token'):
            raise RiskError('本轮巡检归档附件尚未核验，请稍后重试。', 409)
        content = None
        if attachment:
            if archive_mode == 'local':
                content = service.download_archive(attachment, local_only=True)
                if content is None:
                    archive_incomplete = True
                    if is_pending:
                        archived_ids.discard(confirmed['round_id'])
                    continue
            else:
                content = service.download_archive(attachment)
        collect({**confirmed, 'shift': (confirmed.get('shift') or '').removesuffix('班'),
                 'status': '待归档核验' if is_pending else '已归档',
                 'version': service.archive_version(attachment) if attachment else '', 'local_draft': False,
                 'auto_closed': confirmed.get('actor') == SYSTEM_ROLLOVER_ACTOR},
                content)
    for pending in pending_rounds:
        saved = pending.get('active')
        if (saved and saved['duty']['scope']==scope and saved['duty']['date']==day and saved['id'] not in archived_ids
                and (not only_shift or saved['duty']['shift'] == only_shift)
                and (not lookup or not lookup_round or saved['id'] == lookup_round)):
            collect({'round_id':saved['id'],'scope':scope,'date':day,'shift':saved['duty']['shift'],
                     'round':saved['round'],'version':saved.get('review_version',0),'status':'自动确认·待上传',
                     'auto_closed':bool(saved.get('auto_closed')),'local_draft':False,
                     'source_time': source_query_time(saved['batches'][scope])},
                    parsed=None if summary_only else service.active_report_content(saved, scope))
    if (active and active.get('duty', {}).get('date') == day
            and (not lookup or not lookup_round or active['id'] == lookup_round)):
        if active['id'] in archived_ids:
            if drafts:
                raise RiskError('本轮已归档，本机修改尚未保存，请刷新核对。', 409)
        else:
            summary = {'round_id': active['id'], 'scope': scope, 'date': day,
                       'shift': active['duty']['shift'], 'round': active['round'],
                       'actor': active.get('actor', ''), 'version': active.get('review_version', 0), 'status': '待归档' if 'completed' in active else '进行中',
                       'source_locked': service.source_locked(active),
                       'local_draft': bool(drafts), 'source_time': source_query_time(active['batches'][scope]),
                       'sheet_groups': active.get('sheet_groups', {})}
            if not summary_only:
                if not drafts:
                    collect(summary, parsed=service.active_report_content(active, scope, live_form=form_only))
                else:
                    collect(summary, workbook(active, {scope: order}, strict_original=False, presentation=False),
                            exemptions=active.get('cell_exemptions'))
            else:
                collect(summary, None if summary_only else workbook(
                    active, {scope: active.get('archive_order', order)}, strict_original=False, presentation=False),
                    exemptions=active.get('cell_exemptions'))
    result['rounds'].sort(key=lambda item: (0 if item.get('shift') == '白' else 1,
                                            item.get('round') or 0, item['round_id']))
    from .daily_inspection_reminders import slot_time
    by_slot = {item['shift'] + str(item['round']): item for item in result['rounds']}
    if len(by_slot) != len(result['rounds']):
        raise RiskError('同一巡检轮次存在多条记录，请核对归档后重试。', 409)
    attempts = service.store.get_document(NS, f'scheduled-attempt:{scope}:{day}') or {}
    now = dt.datetime.now(CN)
    result['slot_states'] = []
    for shift in (only_shift,) if only_shift else ('白', '夜'):
        for number in (1, 2):
            slot = shift + str(number)
            scheduled_at = slot_time(day, shift, number)
            record = by_slot.get(slot)
            if record:
                status = record['status']
            elif now < scheduled_at:
                status = '未到时点'
            elif now < service.round_cutoff({'date': day, 'shift': shift}, number):
                status = '等待取数'
            elif archive_warning:
                status = '归档状态待核对'
            elif slot in attempts:
                status = '缺少源数据'
            else:
                status = '无归档'
            result['slot_states'].append({'slot': slot, 'status': status, 'scheduled_at': int(scheduled_at.timestamp() * 1000),
                                          'source_time': record.get('source_time') if record else None,
                                          'auto_closed': bool(record and record.get('auto_closed'))})
    group_shift = active['duty']['shift'] if active and active['duty']['date'] == day else (result['rounds'][-1]['shift'] if result['rounds'] else duty_period(dt.datetime.now(CN))[1])
    result['sheet_groups'] = (service.store.get_document(NS, 'sheet-groups:' + scope + ':' + day + ':' + group_shift) or {}).get('groups', {})
    if professions is not None:
        visible_sheets.update(allowed_inspection_sheets(scope, professions, result['sheet_groups']))
        result['original_templates'] = inspection_templates_for_sheets(templates, visible_sheets)
        result['visible_professions'] = list(professions)
    result['archive_incomplete'] = archive_incomplete
    if archive_incomplete and not result['archive_warning']:
        result['archive_warning'] = '部分云端归档正在读取，已显示本地可用数据。'
    return result


def inspection_report_workbook(report):
    from openpyxl import Workbook
    from openpyxl.cell import WriteOnlyCell
    book = Workbook(write_only=True)
    titles = set()
    artworks={}
    try:
        original = original_views(report.get('original_templates', []), report['rounds'], include_empty_rounds=True)
    except (ValueError, IndexError, TypeError, KeyError) as error:
        raise RiskError('原表测点位置存在冲突，请核对后重试导出。', 409) from error
    if not original:
        raise RiskError('未找到该楼栋的巡检表模板，无法导出。', 409)
    for source in original:
        base = re.sub(r'[\\/*?:\[\]]', '_', source['name'])[:27]
        title, suffix = base, 1
        while title in titles:
            suffix += 1
            title = base[:27] + f'-{suffix}'
        titles.add(title)
        target = book.create_sheet(title)
        write_original_sheet(target, source)
        if source.get('artwork'):artworks[title]=source['artwork']
    stream = io.BytesIO()
    book.save(stream)
    return preserve_artwork(stream.getvalue(),artworks)


def install_daily_inspection(app, controller, runtime):
    service = None
    lock = threading.Lock()
    stopped = threading.Event()
    source_wake = {scope: threading.Event() for scope in SOURCES}
    workers = []

    def manager():
        nonlocal service
        with lock:
            if service is None:
                from .portal_service import external_real_write_guard
                store = runtime.state_store
                config = Path(store.db_path).parent / 'feishu_assistant.json'
                scheduled = (getattr(controller, '_public_access', None) is not None
                             and external_real_write_guard()['real_write_allowed'])
                service = DailyInspection(store, RiskCloud(None, config, None, None),
                                          {scope: RiskCloud(None, config, None, None) for scope in SOURCES},
                                          scheduled=scheduled)
            return service

    def prefetch(scope):
        last_refresh = 0
        wake = source_wake[scope]
        while not stopped.is_set():
            requested = wake.is_set()
            wake.clear()
            try:
                svc = manager()
                svc.rollover_due(scope)
                if svc.collection.config().get('enabled'):
                    from .personnel_source import daily_roster
                    roster_cache = {}
                    def eligible(owner, duty):
                        profile = runtime.auth_manager.account_profile(owner)
                        if not profile.get('enabled'):
                            return False
                        actor_session = {'user': {'open_id': owner}}
                        if not runtime.auth_manager.scope_allowed(actor_session, scope):
                            return False
                        if scope in inspection_history_scopes(runtime.auth_manager, actor_session):
                            return True
                        from .portal_service import LI_SHILONG_OPEN_ID
                        if owner == LI_SHILONG_OPEN_ID:
                            return True
                        def roster(day):
                            if day not in roster_cache:
                                roster_cache[day] = daily_roster(runtime.service, day)
                            return roster_cache[day]
                        resolved = resolve_duty(roster, {**profile, 'open_id': owner}, [scope])
                        return bool(resolved and duty_key(resolved) == duty_key(duty))
                    cached = svc.cached_source(scope)
                    svc.collection.prefetch(scope, eligible, minimum_source_time((cached or {}).get('batch')))
                if svc.scheduled:
                    from .personnel_source import daily_roster
                    svc.open_scheduled_round(scope, lambda day: daily_roster(runtime.service, day))
                if requested or time.monotonic()-last_refresh >= 300:
                    svc.refresh_source(scope)
                    last_refresh = time.monotonic()
                    svc.sync_active_live(scope, cached_only=True)
            except Exception:
                logging.exception('%s楼巡检参考数据预取失败，保留上次完整批次', scope)
            wake.wait(60)

    def archive_worker(scope):
        while not stopped.is_set():
            try:
                manager().retry_rollovers(scope)
            except Exception:
                logging.exception('%s楼巡检归档重试暂未完成', scope)
            try:
                manager().warm_shift_forms(scope)
            except Exception:
                logging.exception('%s楼当班巡检本地归档暂未预读', scope)
            stopped.wait(30)

    def startup():
        for scope in SOURCES:
            for worker, name in ((prefetch, 'prefetch'), (archive_worker, 'archive')):
                thread = threading.Thread(target=worker, args=(scope,), name=f'daily-inspection-{name}-{scope}', daemon=True)
                workers.append(thread)
                thread.start()

    app.add_event_handler('startup', startup)
    def shutdown():
        stopped.set()
        for wake in source_wake.values():
            wake.set()
        deadline = time.monotonic() + 1
        for thread in workers:
            thread.join(timeout=max(0, deadline - time.monotonic()))

    app.add_event_handler('shutdown', shutdown)

    async def endpoint(request: Request):
        try:
            session = await asyncio.to_thread(controller._current_session, request)
            auth = runtime.auth_manager
            action = request.path_params.get('action', '')
            selected_scope = request.query_params.get('view_scope', '')
            visit = (request.method, request.url.path) in VISIT_ROUTES
            if request.url.path.startswith(VISIT_PATH) and not visit:
                raise RiskError('免登录入口不支持该操作。', 403)
            if visit:
                if session is not None:
                    raise RiskError('当前已登录，请刷新后按账号权限办理巡检。', 403)
                if (action not in ('templates', 'day-sheet') and selected_scope not in SOURCES
                        or 'note_target' in request.query_params):
                    raise RiskError('请先选择 D 楼或 E 楼的当班巡检。', 400)
                key, owner, actor = visit_identity(request)
                if action and request.cookies.get(VISIT_COOKIE) != key:
                    raise RiskError('请从免登录巡检入口重新选择楼栋。', 403)
                user, session = {'name': actor}, {}
                scopes = home_scopes = list(SOURCES)
                professions, can_manage = None, False
            else:
                if not session:
                    return controller._auth_required_response()
                user = session.get('user') or {}
                granted, scopes = await asyncio.gather(asyncio.to_thread(allowed_modules, auth, session),
                                                        asyncio.to_thread(auth.session_scopes, session))
                owner = user.get('open_id')
                scopes = [scope for scope in SOURCES if scope in scopes or 'ALL' in scopes]
                if not owner or not scopes:
                    raise RiskError('需要日常巡检权限及 D 楼或 E 楼范围。', 403)
                if 'daily_inspection' not in granted:
                    raise RiskError('需要日常巡检权限。', 403)
                profile = await asyncio.to_thread(auth.account_profile, owner)
                professions = engineer_professions(profile)
                can_manage = not profile.get('inspection_home_only')
                home_scopes = await asyncio.to_thread(inspection_history_scopes, auth, session)
            from .portal_service import LI_SHILONG_OPEN_ID
            viewer = owner == LI_SHILONG_OPEN_ID and not session.get('impersonation') and session.get('source') != 'admin_impersonation'
            history_scopes = scopes if can_manage or viewer else home_scopes
            if not can_manage and not history_scopes:
                raise RiskError('没有可查看的巡检记录。', 403)
            local_write = bool(home_scopes and not session.get('impersonation') and session.get('source') != 'admin_impersonation')
            impersonating = session.get('impersonation') or session.get('source') == 'admin_impersonation'
            if selected_scope and not ((viewer and selected_scope in scopes) or selected_scope in home_scopes
                                       or (can_manage and selected_scope in scopes)):
                raise RiskError('没有该楼栋的当前巡检查看权限。', 403)
            svc = await asyncio.to_thread(manager)
            if not visit and request.method == 'GET' and action == 'status' and request.query_params.get('task') == '1':
                # The workbench needs the active slot, not the full meter snapshot.
                from .daily_inspection_reminders import slot_time
                from .personnel_source import daily_roster
                if profile.get('category') == 'duty':
                    scope = profile.get('home_scope')
                    date, shift = duty_period(dt.datetime.now(CN))
                    duty = {'scope': scope, 'date': date, 'shift': shift} if scope in scopes else None
                else:
                    duty = await asyncio.to_thread(resolve_duty, lambda date: daily_roster(runtime.service, date), user, scopes)
                if not duty or duty['scope'] != selected_scope:
                    data = {'viewer_on_duty': False, 'duty': None}
                else:
                    scope = duty['scope']
                    entry = await asyncio.to_thread(svc.note_target, duty, not impersonating, include_progress=True)
                    number = entry['round']
                    started = entry.pop('in_progress')
                    data = {**entry, 'view_scope': scope, 'viewer_on_duty': True, 'next_round': number,
                            'active': {'duty': entry['duty'], 'round': number, 'pending': False} if started else None}
                    if svc.scheduled and number <= ROUNDS_PER_SHIFT:
                        data['opens_at'] = int(slot_time(duty['date'], duty['shift'], number).timestamp() * 1000)
                return JSONResponse({'ok': True, 'data': data}, headers={'Cache-Control': 'private, no-store'})
            if request.method == 'GET' and action == 'collection-settings':
                if impersonating or not can_manage or not await asyncio.to_thread(auth.is_admin, session):
                    raise RiskError('需要管理员权限才能配置巡检采集联动。', 403)
                return JSONResponse({'ok': True, 'data': svc.collection.public_config()},
                                    headers={'Cache-Control': 'private, no-store'})
            if request.method == 'GET' and action == 'templates':
                template_scope = request.query_params.get('scope')
                if template_scope not in history_scopes:
                    raise RiskError('没有该楼栋的巡检权限。',403)
                from clipflow_backend.http_compression import encoding_qualities
                compressed = encoding_qualities(request.headers.get('accept-encoding', '')).get('gzip', 0) > 0
                version = inspection_layout_version(template_scope, professions)
                body = await asyncio.to_thread(_template_body, template_scope, professions, version, compressed)
                headers = {'Cache-Control': 'private, max-age=3600', 'Vary': 'Accept-Encoding'}
                if compressed:
                    headers['Content-Encoding'] = 'gzip'
                return Response(body, media_type='application/json', headers=headers)
            if request.method == 'GET' and action in ('','status') and (viewer or home_scopes and (not selected_scope or selected_scope in home_scopes)):
                scope = selected_scope or (scopes[0] if viewer else home_scopes[0])
                if not viewer and scope not in home_scopes:
                    raise RiskError('没有该楼栋的巡检权限。',403)
                if request.query_params.get('note_target') == '1':
                    date, shift = duty_period(dt.datetime.now(CN))
                    data = await asyncio.to_thread(svc.note_target, {'scope': scope, 'date': date, 'shift': shift},
                                                   (viewer or local_write) and not impersonating)
                    return JSONResponse({'ok': True, 'data': data}, headers={'Cache-Control': 'no-store'})
                state = await asyncio.to_thread(svc.current_state, scope)
                date,shift = duty_period(dt.datetime.now(CN))
                duty = {'scope':scope,'date':date,'shift':shift}
                if state.get('active') and duty_key(state['active']['duty'])==duty_key(duty):
                    duty=state['active']['duty']
                if action=='status' and state.get('active') and request.query_params.get('id')==state['active']['id'] and request.query_params.get('version')==str(state['active'].get('review_version',0)) and request.query_params.get('pending')==str(int('completed' in state['active'])) and request.query_params.get('date')==date and request.query_params.get('shift')==shift and request.query_params.get('archive_revision', svc.archive_revision(state)) == svc.archive_revision(state):
                    data={'unchanged':True,'history_scopes':history_scopes, **svc.collaboration(state['active'], owner)}
                    if professions is not None:
                        narrow_inspection_progress(data, allowed_inspection_sheets(scope, professions, state['active'].get('sheet_groups')))
                else:
                    data=await asyncio.to_thread(svc.view,state,owner,duty,visit=visit)
                    data.update(history_scopes=history_scopes,view_scope=scope,view_scopes=scopes if viewer else home_scopes,can_edit=not session.get('impersonation') and session.get('source')!='admin_impersonation')
                    if professions is not None:
                        narrow_inspection_state(data, scope, professions)
                if visit:
                    visit_state(data)
                response = JSONResponse({'ok':True,'data':data},headers={'Cache-Control':'private, no-store'})
                if visit and not action:
                    response.set_cookie(VISIT_COOKIE, key, path=VISIT_PATH, httponly=True,
                                        secure=request.url.scheme == 'https', samesite='strict')
                return response
            report_action = action in {'day-sheet', 'day-export'}
            if request.method == 'POST':
                local_actions = {'start', 'order', 'draft', 'cancel', 'finish', 'confirm-profession', 'history-edit',
                                 'sheet-group', 'append-profession', 'view-sheet'}
                if not can_manage and not report_action and not ((local_write or viewer) and action in local_actions):
                    raise RiskError('当前账号仅可查看本楼历史巡检。', 403)
                source = urlsplit(request.headers.get('origin') or request.headers.get('referer') or '')
                expected = urlsplit(controller._request_base_url(request))
                if (source.scheme, source.netloc) != (expected.scheme, expected.netloc) or request.headers.get('sec-fetch-site') == 'cross-site':
                    raise RiskError('请从当前站点办理巡检。', 403)
                try:
                    payload = await controller._read_json_request(
                        request, max_bytes=4 * 1024 * 1024 if action in {'draft', 'finish', 'history-edit', 'day-sheet', 'day-export'} else 128 * 1024)
                except ValueError as error:
                    raise RiskError('巡检资料格式无效或超过提交大小限制。', 400) from error
                if not isinstance(payload, dict) or (action not in {'start', 'exemptions', 'collection-settings'} and
                        not report_action and not isinstance(payload.get('id'), str)):
                    raise RiskError('巡检请求格式无效。', 400)
                if visit and (payload.get('reviews') or (action != 'draft' and payload.get('sheet_cells'))
                              or action == 'draft' and (not isinstance(payload.get('sheet_cells'), list) or not payload['sheet_cells'])
                              or action == 'start' and (payload.get('worksheet_mode') is not True or not payload.get('professions'))
                              or action == 'finish' and payload.get('sheet_workflow') is not True):
                    raise RiskError('免登录仅可通过当班巡检表办理。', 403)
                if action == 'collection-settings':
                    if impersonating or not can_manage or not await asyncio.to_thread(auth.is_admin, session):
                        raise RiskError('需要管理员权限才能配置巡检采集联动。', 403)
                    result = await asyncio.to_thread(svc.collection.save_config, payload)
                    for wake in source_wake.values():
                        wake.set()
                    return JSONResponse({'ok': True, 'data': result}, headers={'Cache-Control': 'private, no-store'})
                if action in {'sheet-group', 'view-sheet', 'append-profession', 'confirm-profession'} and (
                        session.get('impersonation') or session.get('source') == 'admin_impersonation'):
                    raise RiskError('代登录仅可查看巡检。', 403)
                if professions is not None:
                    selected = payload.get('professions') if action == 'start' else [payload.get('profession')] if action in {'append-profession', 'confirm-profession'} else None
                    if action == 'start' and selected is None:
                        selected = [name for name in SHEET_PROFESSIONS if profession_visible(professions, name)]
                        payload['professions'] = selected
                    if isinstance(selected, list) and any(not profession_visible(professions, name) for name in selected):
                        raise RiskError('请在当前专业范围内办理巡检。', 403)
                if action == 'exemptions':
                    scope = payload.get('scope')
                    if scope not in scopes or impersonating or not await asyncio.to_thread(auth.is_admin, session):
                        raise RiskError('需要该楼栋的管理员权限才能设置免填范围。', 403)
                    policy = await asyncio.to_thread(svc.change_cell_exemptions, scope, payload)
                    return JSONResponse({'ok': True, 'data': policy}, headers={'Cache-Control': 'private, no-store'})
            if report_action:
                if request.method != 'POST':
                    raise RiskError('巡检操作不存在。', 404)
                scope = payload.get('scope')
                if scope not in history_scopes:
                    raise RiskError('没有该楼栋的巡检权限。', 403)
                submitted = payload.get('drafts', {})
                if visit:
                    current_date, current_shift = duty_period(dt.datetime.now(CN))
                    if (payload.get('date') != current_date or payload.get('form_only') is not True
                            or submitted or (selected_scope and selected_scope != scope)):
                        raise RiskError('免登录仅可查看当班巡检表。', 403)
                duty = None
                if can_manage and not (viewer or local_write and scope in home_scopes):
                    from .personnel_source import daily_roster
                    try:
                        duty = await asyncio.to_thread(resolve_duty, lambda date: daily_roster(runtime.service, date), user, scopes)
                    except RiskError:
                        pass  # Archived records remain readable even when the roster is temporarily unavailable.
                can_write_scope = bool(not session.get('impersonation') and session.get('source') != 'admin_impersonation'
                    and (viewer or (duty and duty['scope'] == scope) or (local_write and scope in home_scopes)))
                if submitted and not can_write_scope:
                    raise RiskError('只有本楼有权限的人员可以带入本机填写。', 403)
                form_only = action == 'day-sheet' and payload.get('form_only') is True
                browse_professions = form_only and payload.get('browse_professions') is True and not submitted
                report_professions = None if browse_professions else professions
                summary_only = form_only and payload.get('summary_only') is True
                lookup = payload.get('lookup') if form_only and not summary_only else None
                lookup_round = payload.get('lookup_round') if lookup else None
                if lookup is not None and (not isinstance(lookup, str) or not lookup.strip() or len(lookup) > 100
                        or not isinstance(lookup_round, str) or not re.fullmatch(r'[a-f0-9]{32}', lookup_round)):
                    raise RiskError('巡检搜索条件无效。', 400)
                sheet_filter = payload.get('view_sheet') if form_only else None
                if sheet_filter is not None:
                    if (not isinstance(sheet_filter, list) or len(sheet_filter) != 2
                            or any(not isinstance(value, str) or not value or len(value) > 250 for value in sheet_filter)):
                        raise RiskError('巡检工作表筛选无效。', 400)
                    sheet_filter = tuple(sheet_filter)
                    if not any(template['scope'] == scope and template['name'] == sheet_filter[0]
                               and any(sheet['name'] == sheet_filter[1] for sheet in template['sheets'])
                               for template in original_templates()):
                        raise RiskError('该楼栋没有所选巡检工作表。', 404)
                archive_mode = 'local' if action == 'day-export' or payload.get('archive_mode') == 'local' else 'refresh'
                report_args = dict(
                    include_active=viewer or can_write_scope or scope in home_scopes,
                    drafts=submitted, active_id=payload.get('active_id'), form_only=form_only, summary_only=summary_only, view_sheet=sheet_filter,
                    lookup=lookup.strip().casefold() if lookup else None, lookup_round=lookup_round)
                if visit:
                    report_args['only_shift'] = current_shift
                if report_professions is not None:
                    report_args['professions'] = report_professions
                report = await asyncio.to_thread(inspection_report, svc, scope, payload.get('date'), owner,
                    user.get('name') or owner, archive_mode=archive_mode, **report_args)
                if action == 'day-export' and report['archive_incomplete']:
                    report = await asyncio.to_thread(inspection_report, svc, scope, report['date'], owner,
                        user.get('name') or owner, archive_mode='refresh', **report_args)
                if action == 'day-sheet' and archive_mode == 'refresh' and not lookup and not browse_professions:
                    current_day, _ = duty_period(dt.datetime.now(CN))
                    if report['date'] == current_day and not any(item.get('source_locked') for item in report['rounds']):
                        source_wake[scope].set()
                if lookup:
                    matches = [cell for item in report['rounds'] for cell in item.get('lookup_cells', [])]
                    return JSONResponse({'ok': True, 'data': {'matches': matches}}, headers={'Cache-Control': 'private, no-store'})
                if form_only:
                    for item in report['rounds']:
                        item.pop('sheets', None)
                        if visit:
                            for field in ('url', 'id', 'actor', 'editor', 'shift_names', 'file_token', 'attachment'):
                                item.pop(field, None)
                            # Keep date and shift fields but never expose named day/night rosters.
                            item['extra_cells'] = [cell for cell in item.get('extra_cells', [])
                                                   if not re.fullmatch(r'[A-Z]+2', cell.get('cell', ''))
                                                   or re.fullmatch(r'\d{4}年|\d{1,2}[月日]|日期：\d{4}-\d{2}-\d{2}|[白夜]班',
                                                                   str(cell.get('value') or ''))]
                allowed = None
                if report_professions is not None:
                    allowed = {form_sheet_key(template['name'], sheet['name']) for template in report['original_templates']
                               for sheet in template['sheets']}
                version = inspection_layout_version(scope, report_professions, allowed)
                if action == 'day-sheet':
                    if payload.get('template_version') == version:
                        report.pop('original_templates', None)
                    else:
                        templates = display_templates(scope)
                        report['original_templates'] = (templates if allowed is None else
                                                        inspection_templates_for_sheets(templates, allowed))
                report['template_version'] = version
                report['can_edit_history'] = bool(not visit and not browse_professions and (viewer or can_manage or (local_write and scope in home_scopes)) and not impersonating)
                if action == 'day-sheet':
                    report['can_edit_exemptions'] = bool(not browse_professions and can_manage and not impersonating
                        and await asyncio.to_thread(auth.is_admin, session))
                report['draft_key'] = hashlib.sha256(f'{owner}:{scope}:{report["date"]}'.encode()).hexdigest()
                if action == 'day-export':
                    if report['archive_incomplete']:
                        raise RiskError('当日云端归档尚未核对完整，请稍后重试导出。', 503)
                    if not report['rounds']:
                        raise RiskError('该日期没有可导出的巡检记录。', 404)
                    content = await asyncio.to_thread(svc.export_report, report)
                    filename = quote(f'{scope}楼-{report["date"]}-白夜班巡检.xlsx')
                    return Response(content, media_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                        headers={'Content-Disposition': f"attachment; filename*=UTF-8''{filename}",
                                 'Cache-Control': 'private, no-store'})
                return await asyncio.to_thread(JSONResponse, {'ok': True, 'data': report},
                                               headers={'Cache-Control': 'private, no-store'})
            if action in {'history', 'history-record', 'history-edit'}:
                scope = request.query_params.get('scope')
                if scope not in history_scopes:
                    raise RiskError('没有该楼栋的巡检权限。', 403)
                can_edit_history = bool((viewer or can_manage or (local_write and scope in home_scopes))
                                        and not session.get('impersonation')
                                        and session.get('source') != 'admin_impersonation')
                if request.method == 'GET' and action == 'history':
                    data = await asyncio.to_thread(svc.archive_history, scope, request.query_params.get('date'))
                elif request.method == 'GET' and action == 'history-record':
                    data = await asyncio.to_thread(svc.archive_detail, scope, request.query_params.get('id'))
                elif request.method == 'POST' and action == 'history-edit':
                    if not can_edit_history:
                        raise RiskError('当前账号不能修改该楼栋的历史巡检。', 403)
                    data = await asyncio.to_thread(svc.edit_archive, scope, payload['id'], payload, user.get('name') or owner)
                else:
                    raise RiskError('巡检操作不存在。', 404)
                if action == 'history':
                    data = [inspection_history_metadata(row, professions) for row in data]
                else:
                    data = inspection_history_metadata(data, professions)
                    data['draft_key'] = hashlib.sha256(f'{owner}:{scope}:{data["id"]}'.encode()).hexdigest()
                    data['can_edit'] = can_edit_history
                    if professions is not None:
                        data['devices_data'] = [row for row in data.get('devices_data', [])
                                                if profession_visible(professions, row.get('profession'))]
                return JSONResponse({'ok': True, 'data': {'history': data} if action == 'history' else data},
                                    headers={'Cache-Control': 'private, no-store'})
            if not can_manage and not local_write and not viewer and (request.method != 'GET' or action not in ('', 'status', 'source', 'xlsx')):
                raise RiskError('当前账号仅可查看本楼巡检。', 403)
            from .personnel_source import daily_roster
            duty = None
            try:
                if can_manage:
                    duty = await asyncio.to_thread(resolve_duty, lambda date: daily_roster(runtime.service, date), user, scopes)
            except RiskError as error:
                if (viewer or local_write) and (request.method == 'GET' or local_write):
                    duty = None
                elif request.method != 'GET' or action or error.status != 503:
                    raise
                else:
                    recent = await asyncio.to_thread(svc.recent_history, history_scopes, owner)
                    recent = [inspection_history_metadata(row, professions) for row in recent]
                    return JSONResponse({'ok': True, 'data': {'duty': None, 'active': None, 'history': recent,
                        'history_scopes': history_scopes, 'completed_rounds': 0, 'round_limit': ROUNDS_PER_SHIFT,
                        'duty_warning': str(error)}}, headers={'Cache-Control': 'private, no-store'})
            roster_scope = duty['scope'] if duty else ''
            if selected_scope and not viewer and selected_scope not in home_scopes and selected_scope != roster_scope:
                raise RiskError('没有该楼栋的当前巡检查看权限。', 403)
            if viewer and selected_scope and selected_scope in scopes:
                duty = await asyncio.to_thread(building_duty, lambda date: daily_roster(runtime.service, date), selected_scope)
            elif viewer and not duty:
                duty = await asyncio.to_thread(building_duty, lambda date: daily_roster(runtime.service, date), scopes[0])
            elif local_write and selected_scope in home_scopes and selected_scope != roster_scope:
                duty = await asyncio.to_thread(building_duty, lambda date: daily_roster(runtime.service, date), selected_scope)
            elif not duty and local_write:
                duty = await asyncio.to_thread(building_duty, lambda date: daily_roster(runtime.service, date), home_scopes[0])
            can_edit = True
            if (viewer or home_scopes) and request.method == 'GET':
                scope = selected_scope or (duty['scope'] if duty else (scopes[0] if viewer else home_scopes[0]))
                can_edit = bool(viewer or duty and duty['scope'] == scope)
                if not duty or duty['scope'] != scope:
                    date, shift = duty_period(dt.datetime.now(CN))
                    duty = {'scope': scope, 'date': date, 'shift': shift}
            if not duty:
                if request.method == 'GET' and action in ('', 'status'):
                    recent = await asyncio.to_thread(svc.recent_history, history_scopes, owner)
                    recent = [inspection_history_metadata(row, professions) for row in recent]
                    return JSONResponse({'ok': True, 'data': {'duty': None, 'active': None, 'history': recent,
                        'history_scopes': history_scopes, 'completed_rounds': 0, 'round_limit': ROUNDS_PER_SHIFT}},
                        headers={'Cache-Control': 'private, no-store'})
                raise RiskError('没有可办理的 D 楼或 E 楼当班排班。', 403)
            scope = duty['scope']
            if request.method == 'GET' and action == 'status' and request.query_params.get('note_target') == '1':
                data = await asyncio.to_thread(svc.note_target, duty, can_edit and not impersonating)
                return JSONResponse({'ok': True, 'data': data}, headers={'Cache-Control': 'no-store'})
            if request.method == 'POST' and action != 'view-sheet':
                await asyncio.to_thread(svc.rollover_due, scope)
            if request.method == 'POST' and selected_scope and selected_scope != scope:
                raise RiskError('只能办理本人当班楼栋的巡检。', 403)
            if request.method == 'GET':
                state = await asyncio.to_thread(svc.current_state, scope)
                if action == 'source':
                    if not viewer and scope not in home_scopes and not can_manage:
                        raise RiskError('没有当前参考数据的查看权限。', 403)
                    batches = await asyncio.to_thread(svc.capture, [scope], True)
                    batch = batches[scope]
                    order = await asyncio.to_thread(svc.order, owner, scope)
                    devices = svc.ordered(batch, order)
                    if professions is not None:
                        devices = [device for device in devices if profession_visible(professions, device.get('profession'))]
                        ids = {device['id'] for device in devices}
                        order = [identity for identity in order if identity in ids]
                    device_professions = list(dict.fromkeys(device_profession(device) for device in devices))
                    profession_orders = await asyncio.gather(*(asyncio.to_thread(svc.order, owner, scope, name)
                                                               for name in device_professions))
                    if professions is not None:
                        profession_orders = [[identity for identity in values if identity in ids] for values in profession_orders]
                    return JSONResponse({'ok': True, 'data': {'scope': scope, 'batch': batch['batch'],
                        'cache_refreshed_at': batch.get('cache_refreshed_at'), 'cache_stale': batch.get('cache_stale', False),
                        'count': len(batch['rows']) if professions is None else len(devices),
                        'orders': {'ALL': order, **dict(zip(device_professions, profession_orders))},
                        'devices': [display_device(device) for device in devices]}}, headers={'Cache-Control': 'private, no-store'})
                if action == 'xlsx':
                    active = svc.current(state, request.query_params.get('id'))
                    if professions is not None:
                        report = await asyncio.to_thread(inspection_report, svc, scope, active['duty']['date'], owner,
                            user.get('name') or owner, include_active=True, drafts={}, professions=professions, archive_mode='local')
                        report['rounds'] = [row for row in report['rounds'] if row['round_id'] == active['id']]
                        content = await asyncio.to_thread(inspection_report_workbook, report)
                    else:
                        order = active.get('archive_order')
                        if order is None:
                            order = await asyncio.to_thread(svc.order, owner, scope)
                        content = await asyncio.to_thread(workbook, active, {scope: order})
                    return Response(content, media_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                        headers={'Content-Disposition': f'attachment; filename="DE-inspection-{active["id"][:10]}.xlsx"',
                                 'Cache-Control': 'private, no-store'})
                if action == 'status':
                    active = state.get('active')
                    if (not viewer and active and request.query_params.get('id') == active['id']
                            and request.query_params.get('version') == str(active.get('review_version', 0))
                            and request.query_params.get('pending') == str(int('completed' in active))
                            and request.query_params.get('date') == duty['date']
                            and request.query_params.get('shift') == duty['shift']
                            and request.query_params.get('archive_revision', svc.archive_revision(state)) == svc.archive_revision(state)):
                        data = {'unchanged': True, 'history_scopes': scopes, **svc.collaboration(active, owner)}
                        if professions is not None:
                            narrow_inspection_progress(data, allowed_inspection_sheets(scope, professions, active.get('sheet_groups')))
                        return JSONResponse({'ok': True, 'data': data},
                                            headers={'Cache-Control': 'private, no-store'})
                elif action:
                    raise RiskError('巡检操作不存在。', 404)
                data = await asyncio.to_thread(svc.view, state, owner, duty)
            else:
                if action not in local_actions - {'history-edit'}:
                    raise RiskError('巡检操作不存在。', 404)
                data = await asyncio.to_thread(svc.change, owner, user.get('name') or owner, duty, action, payload,
                                               **({'current_shift_only': True} if visit else {}))
                if action == 'view-sheet':
                    if professions is not None:
                        active = svc.load(scope).get('active') or {}
                        narrow_inspection_progress(data, allowed_inspection_sheets(scope, professions, active.get('sheet_groups')))
                    return JSONResponse({'ok': True, 'data': data}, headers={'Cache-Control': 'private, no-store'})
            data['history_scopes'] = history_scopes
            if visit:
                visit_state(data)
            if action == 'status' and request.method == 'GET':
                data['viewer_on_duty'] = roster_scope == scope
            if professions is not None:
                narrow_inspection_state(data, scope, professions)
            if viewer or home_scopes:
                local_views = list(dict.fromkeys(value for value in (roster_scope, *home_scopes) if value))
                data.update(view_scopes=scopes if viewer else local_views if len(local_views)>1 else [], view_scope=scope, can_edit=can_edit)
            return JSONResponse({'ok': True, 'data': data}, headers={'Cache-Control': 'private, no-store'})
        except RiskError as error:
            return JSONResponse({'ok': False, 'error': str(error)}, status_code=error.status)
        except Exception:
            logging.exception('Daily inspection request failed')
            return JSONResponse({'ok': False, 'error': '巡检操作暂未确认，请保留本次巡检并重试。'}, status_code=503)

    app.add_api_route('/api/daily-inspection', endpoint, methods=['GET'])
    app.add_api_route(VISIT_PATH, endpoint, methods=['GET'])
    app.add_api_route(VISIT_PATH + '/{action}', endpoint, methods=['GET', 'POST'])
    app.add_api_route('/api/daily-inspection/{action}', endpoint, methods=['GET', 'POST'])
