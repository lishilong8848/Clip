"""Edit one EOP scenario in the designated Bitable view."""

import asyncio
import base64
import hashlib
import hmac
import io
import json
import logging
import os
import re
import secrets
import threading
import time
import uuid
from collections import Counter
from functools import lru_cache
from pathlib import Path
from urllib.parse import parse_qs, quote, urlsplit
from weakref import WeakValueDictionary

from fastapi import Request
from fastapi.responses import JSONResponse, Response

from .module_access import allowed_modules
from .risk_inspection import RiskError, digest, text
from .risk_inspection_cloud import API, RiskCloud

BASE = 'MliKbC3fXa8PXrsndKscmxjdn1g'
TABLE = 'tblKXuy3V1CWK4Q8'
VIEW = 'vewOjTVH4H'
MAIN = ('场景名称', '专业', '系统/设备', '原优先级')
LONG = ('处置正文（原文）', '原通告模板', '原演练场景', '原EOP精炼（参考）')
SCENARIO_CODE = '场景编号'
DETAIL_FIELDS = (*MAIN, SCENARIO_CODE, *LONG)
STEPS, IMAGES, LINK = '原通告重点项', '图片', '步骤图片关联'
SELECTS = MAIN[1:]
MAX_UPLOAD = 18 * 1024 * 1024
MAX_DOWNLOAD = 36 * 1024 * 1024
SCHEMA_TTL = 120
PREVIEW_WINDOW = 900
UPLOAD_RECEIPTS = 'eop_upload_receipts'
UPLOAD_RECOVERY_SECONDS = 24 * 3600
MIME = {'PNG': 'image/png', 'JPEG': 'image/jpeg', 'GIF': 'image/gif', 'WEBP': 'image/webp'}
NUMBER = re.compile(r'^\s*(?:第\s*\d+\s*步[：:]?|\d+[、.．）)])\s*')
STEP_SIDES = {'field', 'ecc', 'unassigned'}
STEP_ACTOR = re.compile(r'^\s*(?:执行方\s*[:：]\s*)?[【\[（(]*\s*(现场|H\s*楼|ECC(?![A-Za-z]))', re.IGNORECASE)
STEP_ACTOR_TAG = re.compile(r'[【\[（(]\s*(现场|H\s*楼|ECC)\s*[】\]）)]', re.IGNORECASE)
CARD_ROLES = {'field': ('现场', 'green'), 'ecc': ('ECC', 'blue'), 'unassigned': ('待分配', 'grey')}
CARD_IMAGE_KEY = re.compile(r'img_[A-Za-z0-9_-]{1,500}')
CARD_RECIPIENT_SETTINGS = 'eop_card_recipient_settings'
CARD_REQUEST_BYTES = 512 * 1024


def plain(value):
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return ''.join(map(plain, value))
    if isinstance(value, dict):
        return plain(value.get('text', value.get('value')))
    return ''


def split_steps(value):
    lines = value.replace('\r\n', '\n').replace('\r', '\n').split('\n')
    if not any(NUMBER.match(line) for line in lines):
        return [line.strip() for line in lines if line.strip()]
    steps = []
    for line in lines:
        match = NUMBER.match(line)
        if match or not steps:
            if line.strip():
                steps.append(line[match.end():] if match else line.strip())
        else:
            steps[-1] += '\n' + line
    return [step.strip() for step in steps if step.strip()]


def step_metadata(fields, raw):
    try:
        saved = json.loads(plain(fields.get(LINK)) or '{}')
        if isinstance(saved, dict) and saved.get('text_hash') == digest(raw):
            return saved
    except ValueError:
        pass
    return {}


def record_steps(fields, raw):
    # Explicit boundaries preserve numbered substeps without changing the readable Bitable text.
    counts = step_metadata(fields, raw).get('step_lines')
    if isinstance(counts, list) and counts and all(type(count) is int and count > 0 for count in counts):
        lines = raw.split('\n')
        if sum(counts) == len(lines):
            steps, start = [], 0
            for index, count in enumerate(counts, 1):
                prefix = f'{index}、'
                if not lines[start].startswith(prefix):
                    break
                steps.append('\n'.join([lines[start][len(prefix):], *lines[start+1:start+count]]))
                start += count
            if start == len(lines) and all(step.strip() for step in steps):
                return steps
    return split_steps(raw)


def attachment_rows(fields):
    photos = fields.get(IMAGES) or []
    if not isinstance(photos, list) or any(not isinstance(item, dict) or not isinstance(item.get('file_token'), str)
                                          or not re.fullmatch(r'[A-Za-z0-9_-]{1,180}', item['file_token']) for item in photos):
        raise RiskError('图片字段返回不完整，请刷新记录。', 503)
    return {item['file_token']: item for item in photos}


def linked_groups(fields, raw, count):
    groups = step_metadata(fields, raw).get('groups')
    if (not isinstance(groups, list) or len(groups) != count
            or any(not isinstance(group, list) or any(not isinstance(token, str) for token in group) for group in groups)):
        return [[] for _ in range(count)]
    return groups


def inferred_step_side(text):
    if match := STEP_ACTOR.match(text):
        return 'field' if match[1] == '现场' else 'ecc'
    tagged = {'field' if actor == '现场' else 'ecc' for actor in STEP_ACTOR_TAG.findall(text)}
    return tagged.pop() if len(tagged) == 1 else 'unassigned'


def step_sides(fields, raw, steps):
    saved = step_metadata(fields, raw).get('step_sides')
    if not isinstance(saved, list) or len(saved) != len(steps):
        saved = [''] * len(steps)
    return [side if isinstance(side, str) and side in STEP_SIDES else inferred_step_side(text)
            for text, side in zip(steps, saved, strict=True)]


def disposition_steps(fields, photos):
    raw = plain(fields.get(STEPS))
    steps = record_steps(fields, raw)
    assigned, result = set(), []
    for step, group, side in zip(steps, linked_groups(fields, raw, len(steps)), step_sides(fields, raw, steps), strict=True):
        current = [token for token in dict.fromkeys(group) if token in photos and token not in assigned]
        assigned.update(current)
        result.append({'text': step, 'images': current, 'side': side})
    return result


def disposition_cards(fields, steps, image_keys):
    if not steps:
        raise RiskError('请先保存至少一条处置步骤。')
    title = plain(fields.get(MAIN[0])).strip()
    context = ' · '.join(filter(None, (plain(fields.get(name)).strip() for name in (SCENARIO_CODE, MAIN[1], MAIN[2]))))
    summary = f'{title}\n{context}' if context else title
    introduction = {'tag': 'div', 'text': {'tag': 'plain_text', 'content': summary}}

    def card(panels):
        return {'schema': '2.0', 'config': {'enable_forward': False},
                'header': {'template': 'blue', 'title': {'tag': 'plain_text', 'content': 'EOP 处置步骤'}},
                'body': {'elements': [introduction, *panels]}}

    cards, panels, components = [], [], 4
    for index, row in enumerate(steps, 1):
        step = row['text']
        label, color = CARD_ROLES[row['side']]
        prefix = f'<font color="{color}">**{label}**</font> · 第 {index} 步'
        first_line = step.partition('\n')[0].strip()
        preview = first_line[:36] + ('…' if len(first_line) > 36 else '')
        preview = re.sub(r'[\\`*_{}\[\]()<>!&~|]', r'\\\g<0>', preview)
        parts = [[{'tag': 'div', 'text': {'tag': 'plain_text', 'content': step[offset:offset+3200]}}]
                 for offset in range(0, len(step), 3200)]
        images = [{'tag': 'img', 'img_key': image_keys[token],
                   'alt': {'tag': 'plain_text', 'content': f'第 {index} 步 · 照片 {photo_no}'},
                   'size': 'large', 'scale_type': 'crop_center', 'preview': True}
                  for photo_no, token in enumerate(row['images'], 1)]
        parts[-1].extend(images[:12])
        parts.extend(images[offset:offset+12] for offset in range(12, len(images), 12))
        for part, elements in enumerate(parts):
            heading = prefix + ('（续）' if part else f' · {preview}')
            panel = {'tag': 'collapsible_panel', 'expanded': index == 1 and part == 0,
                     'header': {'title': {'tag': 'markdown', 'content': heading}}, 'elements': elements}
            # Include the title and each child, including its text or alt object.
            count = 2 + 2 * len(elements)
            candidate = json.dumps({'content': json.dumps(card([*panels, panel]), ensure_ascii=False)}, ensure_ascii=False)
            if panels and (components + count > 185 or len(candidate.encode('utf-8')) > 26 * 1024):
                cards.append(card(panels))
                panels, components = [], 4
            panels.append(panel)
            components += count
    cards.append(card(panels))
    if len(cards) > 1:
        for index, item in enumerate(cards, 1):
            item['header']['title']['content'] += f'（{index}/{len(cards)}）'
    return cards


def card_recipient_directory(runtime):
    from .portal_service import BUILDING_OPEN_ID_MAP, LI_SHILONG_OPEN_ID

    def person(open_id, name, detail=''):
        return {'id': digest(open_id), 'open_id': open_id, 'name': name, 'detail': detail}

    defaults = [person(BUILDING_OPEN_ID_MAP['H'], 'H楼值班账号'), person(LI_SHILONG_OPEN_ID, '李世龙')]
    directory = {entry['id']: entry for entry in defaults}
    for row in runtime.service.get_permission_directory_people().get('items', []):
        open_id = str(row.get('open_id') or '').strip()
        name = str(row.get('name') or '').strip()
        if not row.get('selectable') or not open_id.startswith('ou_') or not name:
            continue
        detail = ' · '.join(part for part in (row.get('employee_no'), '、'.join(row.get('scope_labels') or []), row.get('position')) if part)
        entry = person(open_id, name, detail)
        directory.setdefault(entry['id'], entry)
    return directory, [entry['id'] for entry in defaults]


def resolve_card_recipients(payload, directory):
    ids = payload.get('recipient_ids') if isinstance(payload, dict) else None
    if not isinstance(ids, list) or not ids:
        raise RiskError('请至少选择一位飞书接收人。')
    if any(not isinstance(key, str) or key not in directory for key in ids) or len(set(ids)) != len(ids):
        raise RiskError('接收人名单无效或已变化，请重新选择。')
    return [directory[key] for key in ids]


async def send_disposition_cards(runtime, cards, user, rid, revision, delivery_id, recipients, app_id=None):
    from .feishu_delivery import FeishuDeliveryError, send_agent_message

    slots = asyncio.Semaphore(8)

    async def deliver(person):
        recipient = person['open_id']
        receipt = {'id': person['id'], 'name': person['name']}
        for index, card in enumerate(cards, 1):
            message_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL,
                'lighthouse:eop:' + digest([user, rid, revision, delivery_id, recipient, index])))
            try:
                async with slots:
                    await send_agent_message(runtime, recipient, card, message_uuid=message_uuid,
                                             **({'expected_app_id': app_id} if app_id else {}))
            except FeishuDeliveryError as exc:
                prefix = f'第 {index}/{len(cards)} 张：' if len(cards) > 1 else ''
                return {**receipt, 'sent': False, 'error': prefix + str(exc), **({'uncertain': True} if exc.uncertain else {})}
        return {**receipt, 'sent': True}

    return await asyncio.gather(*(deliver(person) for person in recipients))


class UnverifiedImages(RiskError):
    def __init__(self, indexes):
        super().__init__('部分新增图片未能核验，已保留编辑内容，请重新选择对应图片。', 403)
        self.indexes = indexes


class EopEditor:
    def __init__(self, cloud, store=None):
        self.cloud = cloud
        self.store = store
        self.path = cloud.table_path(BASE, TABLE)
        self.key = secrets.token_bytes(32)
        self.lock = threading.RLock()
        self.schema_lock = threading.Lock()
        self.detail_schema = None
        self.download_slots = threading.BoundedSemaphore(3)
        self.card_image_slots = asyncio.Semaphore(3)
        self.card_image_locks = WeakValueDictionary()
        self.cache_lock = threading.RLock()
        self.cached = None
        self.list_summaries = {}
        self.cache_generation = 0
        self.image_dir = Path(store.db_path).parent / 'eop_scenario_images' if store else None

    def list(self):
        cursor, seen, rows = '', set(), []
        with self.schema_lock:
            schema = self.schema()
            self.detail_schema = (getattr(self.cloud, 'config_hash', None), time.monotonic() + SCHEMA_TTL, schema)
        selected_fields = [name for name in (*DETAIL_FIELDS, STEPS, IMAGES, LINK) if name in schema]
        for _ in range(50):
            params = {'page_size': 250} | ({'page_token': cursor} if cursor else {})
            data = self.cloud.request('POST', self.path + '/records/search', params=params,
                                      json={'field_names': selected_fields})
            if not isinstance(data.get('items'), list) or type(data.get('has_more')) is not bool:
                raise RiskError('场景列表未完整返回。', 503)
            for row in data['items']:
                rid, fields = row.get('record_id'), row.get('fields')
                if not isinstance(rid, str) or not isinstance(fields, dict):
                    raise RiskError('场景列表存在不完整记录。', 503)
                rows.append({'id': rid, 'fields': fields})
            if not data['has_more']:
                return rows
            cursor = data.get('page_token')
            if not cursor or cursor in seen:
                break
            seen.add(cursor)
        raise RiskError('场景列表分页未完整返回。', 503)

    def refresh_cache(self):
        with self.cache_lock:
            generation = self.cache_generation
        rows = self.list()
        with self.cache_lock:
            if generation != self.cache_generation:
                return None
            value = {'version':2, 'updated_at': time.time(), 'records': {row['id']: row['fields'] for row in rows},
                     'schema': self.detail_schema[2] if self.detail_schema else {}}
            if len(value['records']) != len(rows):
                raise RiskError('场景列表存在重复记录。', 503)
            if self.store:
                self.store.put_document('eop_scenario_cache', 'snapshot', value)
            self.cached = value
            self.list_summaries.clear()
            self.cache_generation += 1
            return value

    def snapshot(self):
        with self.cache_lock:
            if self.cached is None and self.store:
                saved = self.store.get_document('eop_scenario_cache', 'snapshot')
                if isinstance(saved, dict) and saved.get('version') == 2 and isinstance(saved.get('records'), dict):
                    self.cached = saved
            return self.cached

    def cache(self):
        return self.snapshot() or self.refresh_cache() or self.snapshot()

    def cached_list(self, priority_scope='p0', *, snapshot=None):
        if priority_scope not in ('p0','other'):
            raise RiskError('场景范围无效。',400)
        value = self.cache() if snapshot is None else snapshot
        with self.cache_lock:
            rows = self.list_summaries.get(priority_scope) if value is self.cached else None
        if rows is None:
            rows = [{'id': rid, 'fields': {name: plain(fields.get(name)) for name in (*MAIN, SCENARIO_CODE)},
                           'has_steps': bool(split_steps(plain(fields.get(STEPS)))),
                           'has_template': bool(plain(fields.get('原通告模板')).strip()),
                           'has_images': bool(attachment_rows(fields))}
                          for rid, fields in value['records'].items()
                          if (plain(fields.get('原优先级')).strip() == 'P0-高') == (priority_scope == 'p0')]
            with self.cache_lock:
                if value is self.cached:
                    self.list_summaries[priority_scope] = rows
        return {'items': [{**row, 'fields': row['fields'].copy()} for row in rows], 'updated_at': value.get('updated_at')}

    def cached_detail(self, rid, user, editable, *, snapshot=None):
        snapshot = self.cache() if snapshot is None else snapshot
        fields = snapshot['records'].get(rid)
        if fields is None:
            raise RiskError('该场景不在当前缓存中，请刷新后查看。', 404)
        schema = snapshot.get('schema', {})
        if isinstance(schema, dict) and all(name in schema for name in (*SELECTS, IMAGES)):
            return self.record_detail(rid, user, editable, fields, schema)
        return self.record_detail(rid, user, editable, fields, self.cached_schema())

    def cache_record(self, rid, fields, schema):
        with self.cache_lock:
            value = self.snapshot()
            self.cache_generation += 1
            if value is None:
                return
            value = {**value, 'records': {**value['records'], rid: fields}, 'schema': schema}
            self.cached = value
            self.list_summaries.clear()
            if self.store:
                try:
                    self.store.put_document('eop_scenario_cache', 'snapshot', value)
                except Exception:
                    logging.exception('EOP 单条场景本地缓存未能持久化')

    def read(self, rid):
        if not re.fullmatch(r'rec[A-Za-z0-9]{1,100}', rid):
            raise RiskError('场景编号无效。', 404)
        record = self.cloud.request('GET', self.path + '/records/' + rid).get('record') or {}
        if record.get('record_id') != rid or not isinstance(record.get('fields'), dict):
            raise RiskError('场景记录未完整返回。', 503)
        return record['fields']

    def schema(self):
        fields = {row['field_name']: row for row in self.cloud.all(self.path + '/fields')}
        expected = dict.fromkeys((*LONG, MAIN[0], STEPS), 1) | dict.fromkeys(SELECTS, 3) | {IMAGES: 17}
        if any((fields.get(name) or {}).get('type') != kind for name, kind in expected.items()):
            raise RiskError('飞书场景表字段已变化，请核对字段名称和类型。', 503)
        return fields

    def ticket(self, rid, user, token, purpose, extra=''):
        now = int(time.time())
        expiry = now + 7200
        if purpose == 'preview':
            expiry -= now % PREVIEW_WINDOW
        value = base64.urlsafe_b64encode(json.dumps([rid, user, token, purpose, expiry, extra]).encode()).decode()
        return value + '.' + hmac.new(self.key, value.encode(), 'sha256').hexdigest()

    def check_ticket(self, ticket, rid, user, purpose):
        try:
            value, signature = ticket.split('.', 1)
            if not hmac.compare_digest(signature, hmac.new(self.key, value.encode(), 'sha256').hexdigest()):
                raise ValueError
            rec, owner, token, use, expiry, extra = json.loads(base64.urlsafe_b64decode(value))
            if (rec, owner, use) != (rid, user, purpose) or expiry < time.time():
                raise ValueError
            return token, extra
        except (AttributeError, TypeError, ValueError):
            raise RiskError('图片凭据已失效，请重新打开记录或选择图片。', 403) from None

    def uploaded_here(self, rid, user, token, ticket):
        if not isinstance(ticket, str) or not ticket or len(ticket) > 4096:
            return False
        try:
            return self.check_ticket(ticket, rid, user, 'upload')[0] == token
        except RiskError:
            # After restart the old signing key is gone. Trust only a receipt
            # from a successful upload, bound to this exact submission.
            if self.store is None:
                return False
            receipt = self.store.get_document(UPLOAD_RECEIPTS, digest([rid, user, token, ticket]))
            return bool(receipt and receipt.get('expires', 0) > time.time())

    def prune_upload_receipts(self):
        if self.store is not None:
            cutoff = time.time() - UPLOAD_RECOVERY_SECONDS
            for row in self.store.list_document_meta(UPLOAD_RECEIPTS):
                if row['updated_at'] < cutoff:
                    self.store.delete_document(UPLOAD_RECEIPTS, row['key'])

    @staticmethod
    def revision(fields):
        values = {name: plain(fields.get(name)) for name in (*MAIN, *LONG, STEPS, LINK)}
        if code := plain(fields.get(SCENARIO_CODE)):
            values[SCENARIO_CODE] = code
        return digest([values, list(attachment_rows(fields))])

    def cached_schema(self):
        with self.schema_lock:
            identity = getattr(self.cloud, 'config_hash', None)
            cached = self.detail_schema
            if cached and cached[0] == identity and time.monotonic() < cached[1]:
                schema = cached[2]
            else:
                schema = self.schema()
                self.detail_schema = (identity, time.monotonic() + SCHEMA_TTL, schema)
        return schema

    def detail(self, rid, user, editable, *, update_snapshot=False):
        generation = self.cache_generation
        fields = self.read(rid)
        schema = self.cached_schema()
        if update_snapshot:
            with self.cache_lock:
                if (self.cached is not None and generation == self.cache_generation
                        and self.cached['records'].get(rid) != fields):
                    self.cache_record(rid, fields, schema)
        return self.record_detail(rid, user, editable, fields, schema)

    def record_detail(self, rid, user, editable, fields, schema):
        photos = attachment_rows(fields)
        try:
            names = json.loads(plain(fields.get(LINK)) or '{}').get('names', {})
            if not isinstance(names, dict): names = {}
        except (ValueError, AttributeError, TypeError):
            names = {}
        return {'id': rid, 'revision': self.revision(fields), 'editable': editable,
                'fields': {name: plain(fields.get(name)) for name in DETAIL_FIELDS}, 'steps': disposition_steps(fields, photos),
                'readonly_fields': [SCENARIO_CODE] if schema.get(SCENARIO_CODE, {}).get('type', 1) != 1 else [],
                'options': {name: [item['name'] for item in (schema[name].get('property') or {}).get('options', [])]
                            for name in SELECTS},
                'images': [{'token': token, 'name': names.get(token) or item.get('name') or '场景图片',
                            'url': '/api/eop-scenarios/' + rid + '/image/' + self.ticket(
                                rid, user, token, 'preview', self.attachment_extra(rid, schema[IMAGES]['field_id'], token, item))}
                           for token, item in photos.items()]}

    @staticmethod
    def attachment_extra(rid, field, token, item):
        reported = parse_qs(urlsplit(item.get('url') or '').query).get('extra', [''])[0]
        return reported or json.dumps({'bitablePerm': {'tableId': TABLE, 'attachments': {field: {rid: [token]}}}},
                                      separators=(',', ':'))

    def save(self, rid, user, body):
        with self.lock:
            current = self.read(rid)
            if body.get('revision') != self.revision(current):
                raise RiskError('该记录已变化。请保留当前草稿，重新打开并核对飞书记录。', 409)
            schema = self.schema()
            values, steps, images = body.get('fields'), body.get('steps'), body.get('images')
            if not isinstance(values, dict) or not set((*MAIN, *LONG)) <= values.keys() <= set(DETAIL_FIELDS):
                raise RiskError('场景字段不完整。')
            if not isinstance(steps, list) or len(steps) > 200 or not isinstance(images, list) or len(images) > 100:
                raise RiskError('每条记录最多编辑 200 个步骤及 100 张图片。')
            original = attachment_rows(current)
            try:
                previous_names = json.loads(plain(current.get(LINK)) or '{}').get('names', {})
                if not isinstance(previous_names, dict): previous_names = {}
            except (ValueError, AttributeError, TypeError):
                previous_names = {}
            files, used, groups, labels, sides, names = [], set(), [], [], [], {}
            unverified = []
            for index, item in enumerate(images):
                if not isinstance(item, dict) or not isinstance(item.get('token'), str) or item['token'] in files:
                    raise RiskError('图片列表无效或存在重复项。')
                token = item['token']
                if token not in original and not self.uploaded_here(rid, user, token, item.get('ticket')):
                    unverified.append(index)
                files.append(token)
                name = item.get('name', previous_names.get(token, ''))
                if not isinstance(name, str) or len(name) > 180 or '\x00' in name:
                    raise RiskError('图片名称无效或过长。')
                if name.strip(): names[token] = name.strip()
            removed = body.get('removed_images', [])
            if not isinstance(removed, list) or any(not isinstance(token, str) for token in removed):
                raise RiskError('移除图片的清单无效。')
            if set(original).difference(files) != set(removed):
                raise RiskError('图片清单与主动移除的图片不一致，请刷新核对。', 409)
            if unverified:
                raise UnverifiedImages(unverified)
            for index, step in enumerate(steps, 1):
                if not isinstance(step, dict) or not isinstance(step.get('images'), list):
                    raise RiskError('步骤内容不完整。')
                value = step.get('text')
                if isinstance(value, str):
                    value = value.replace('\r\n', '\n').replace('\r', '\n')
                    if len(value) > 16000:
                        raise RiskError(f'第 {index} 步超过 16000 字，请缩短文字后保存。')
                labels.append(text(value, 16000, True))
                side = step.get('side')
                if side is not None and (not isinstance(side, str) or side not in STEP_SIDES):
                    raise RiskError(f'第 {index} 步的执行方无效。')
                sides.append(side)
                group = []
                for token in step['images']:
                    if not isinstance(token, str) or token not in files or token in used:
                        raise RiskError('每张图片只能关联到一个步骤。')
                    used.add(token)
                    group.append(token)
                groups.append(group)
            changes = {}
            for name, value in values.items():
                if not isinstance(value, str) or len(value) > (100000 if name in LONG else 200) or '\x00' in value:
                    raise RiskError(f'「{name}」内容无效或过长。')
                if name == MAIN[0] and not value.strip():
                    raise RiskError('请填写场景名称。')
                if value == plain(current.get(name)):
                    continue
                if name == SCENARIO_CODE and schema.get(name, {}).get('type', 1) != 1:
                    raise RiskError('飞书场景编号字段不是可编辑的文本字段。')
                if name in SELECTS and value and value not in {
                        option['name'] for option in (schema[name].get('property') or {}).get('options', [])}:
                    raise RiskError(f'「{name}」请从原表选项中选择。')
                changes[name] = value or (None if name in SELECTS else '')
            original_text = raw = plain(current.get(STEPS))
            original_steps = record_steps(current, raw)
            original_sides = step_sides(current, raw, original_steps)
            same_steps = labels == original_steps
            sides = [side or (original_sides[i] if same_steps else inferred_step_side(label))
                     for i, (side, label) in enumerate(zip(sides, labels, strict=True))]
            if not same_steps:
                raw = '\n'.join(f'{index}、{label}' for index, label in enumerate(labels, 1))
                if len(raw) > 100000:
                    raise RiskError('处置步骤合计超过 100000 字，请缩短文字后保存。')
                changes[STEPS] = raw
            original_order = [item['file_token'] for item in current.get(IMAGES) or []]
            removed_tokens = set(removed)
            expected_files = [token for token in original_order if token not in removed_tokens]
            expected_files.extend(token for token in files if token not in original)
            if expected_files != original_order:
                changes[IMAGES] = [{'file_token': token} for token in expected_files]
            if (groups != linked_groups(current, original_text, len(original_steps)) or STEPS in changes
                    or names != previous_names or sides != original_sides):
                counts = [label.count('\n') + 1 for label in labels] if split_steps(raw) != labels else []
                side_overrides = [side if side != inferred_step_side(label) else ''
                                  for side, label in zip(sides, labels, strict=True)]
                if used or names or counts or any(side_overrides):
                    if LINK not in schema:
                        self.cloud.request('POST', self.path + '/fields', json={'field_name': LINK, 'type': 1})
                    elif schema[LINK]['type'] != 1:
                        raise RiskError('「步骤图片关联」应为文本字段。', 503)
                    metadata = {'text_hash': digest(raw), 'groups': groups, 'names': names}
                    if counts:
                        metadata['step_lines'] = counts
                    if any(side_overrides):
                        metadata['step_sides'] = side_overrides
                    changes[LINK] = json.dumps(metadata, ensure_ascii=False)
                elif LINK in schema and plain(current.get(LINK)):
                    changes[LINK] = ''
            observed = current
            if changes:
                if SCENARIO_CODE in changes and SCENARIO_CODE not in schema:
                    self.cloud.request('POST', self.path + '/fields', json={'field_name': SCENARIO_CODE, 'type': 1})
                    schema = self.schema()
                    if schema.get(SCENARIO_CODE, {}).get('type') != 1:
                        raise RiskError('飞书未确认场景编号文本字段，请刷新后重试。', 503)
                data = self.cloud.request('PUT', self.path + '/records/' + rid, json={'fields': changes})
                if (data.get('record') or {}).get('record_id') != rid:
                    raise RiskError('保存结果未确认，请重新打开核对。', 503)
                observed = self.read(rid)
                attachment_rows(observed)
                observed_files = [item['file_token'] for item in observed.get(IMAGES) or []]
                expected_link = changes.get(LINK, plain(current.get(LINK)))
                if (Counter(observed_files) != Counter(expected_files)
                        or plain(observed.get(STEPS)) != raw or plain(observed.get(LINK)) != expected_link):
                    raise RiskError('飞书回读的步骤或图片与提交内容不一致，请重新打开核对。', 503)
                if any(plain(observed.get(name)) != plain(value) for name, value in changes.items() if name in values):
                    raise RiskError('飞书回读的场景字段与提交内容不一致，请重新打开核对。', 503)
            self.cache_record(rid, observed, schema)
            return {'saved': True, 'record': self.record_detail(rid, user, True, observed, schema)}

    def upload(self, rid, user, name, content):
        self.read(rid)
        name = re.sub(r'[\\/:*?"<>|]', '_', text(name, 180, True))
        mime, _ = self.check_image(content)
        result = self.cloud.request('POST', 'drive/v1/medias/upload_all',
            data={'file_name': name, 'parent_type': 'bitable_file', 'parent_node': BASE, 'size': str(len(content))},
            files={'file': (name, content, mime)})
        token = result.get('file_token', '')
        if not isinstance(token, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,180}', token):
            raise RiskError('飞书未确认图片上传。', 503)
        ticket = self.ticket(rid, user, token, 'upload')
        if self.store is not None:
            try:
                self.store.put_document(UPLOAD_RECEIPTS, digest([rid, user, token, ticket]),
                                        {'expires': time.time() + UPLOAD_RECOVERY_SECONDS})
            except Exception:
                # The upload already succeeded. Its normal short-lived ticket still works.
                logging.warning('EOP 图片回执暂未持久化，本次上传仍可用原凭据保存。')
        return {'token': token, 'ticket': ticket, 'name': name}

    @staticmethod
    def check_image(content, thumb=False):
        from PIL import Image, ImageOps, UnidentifiedImageError
        try:
            with Image.open(io.BytesIO(content)) as photo:
                if photo.format not in MIME or photo.width * photo.height > 45_000_000:
                    raise RiskError('仅支持 PNG、JPG、GIF、WebP 图片，且单张不超过 4500 万像素。', 422)
                if thumb:
                    photo.thumbnail((520, 520))
                    output = io.BytesIO()
                    ImageOps.exif_transpose(photo).convert('RGB').save(output, 'JPEG', quality=82)
                    return 'image/jpeg', output.getvalue()
                mime = MIME[photo.format]
                photo.verify()
                return mime, content
        except (UnidentifiedImageError, OSError, ValueError, Image.DecompressionBombError):
            raise RiskError('图片内容无效或无法预览。', 422) from None

    def media(self, token, extra, thumb):
        with self.download_slots:
            path = self.image_dir / (hashlib.sha256((token + extra + str(bool(thumb))).encode()).hexdigest() + '.bin') if self.image_dir else None
            if path and path.is_file():
                try:
                    return self.check_image(path.read_bytes(), False)
                except (OSError, RiskError):
                    pass
            with self.cloud.lock:
                headers = self.cloud.headers()
            content, _ = self.cloud.http.request_bytes('GET', API + 'drive/v1/medias/' + quote(token, safe='') + '/download',
                                                        headers=headers, params={'extra': extra}, max_bytes=MAX_DOWNLOAD)
            mime, content = self.check_image(content, thumb)
            if path:
                try:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    tmp = path.with_name(path.name + '.' + secrets.token_hex(6) + '.tmp')
                    tmp.write_bytes(content)
                    os.replace(tmp, path)
                except OSError:
                    logging.warning('EOP 图片本地缓存写入失败')
            return mime, content

    @lru_cache(maxsize=48)
    def thumbnail(self, token, extra):
        return self.media(token, extra, True)

    def card_photo(self, token, extra):
        from PIL import Image, ImageOps

        _, content = self.media(token, extra, False)
        with Image.open(io.BytesIO(content)) as original:
            photo = ImageOps.exif_transpose(original).convert('RGB')
            photo.thumbnail((3000, 1500) if photo.width > photo.height else (1500, 3000))
            result = io.BytesIO()
            photo.save(result, 'JPEG', quality=88)
            return result.getvalue()

    async def prepare_card_images(self, runtime, rid, steps, photos):
        from upload_event_module.services.robot_webhook import active_bot_matches, current_app_credentials
        from .portal_service import external_real_write_guard

        tokens = [token for step in steps for token in step['images']]
        if not tokens:
            return {}, None
        if not external_real_write_guard().get('real_write_allowed'):
            raise RiskError('当前运行模式不允许发送真实飞书卡片。', 403)
        bot = getattr(runtime, 'feishu_assistant_channel', None)
        messenger = getattr(bot, 'messenger', None)
        credentials = await asyncio.to_thread(current_app_credentials)
        if not messenger or not active_bot_matches(bot, credentials, messenger):
            raise RiskError('灯塔飞书应用尚未连接，未发送卡片。', 503)
        app_id = credentials[0]
        field = (await asyncio.to_thread(self.cached_schema))[IMAGES]['field_id']

        async def image_key(token):
            cache_id = digest([app_id, token])
            lock = self.card_image_locks.setdefault(cache_id, asyncio.Lock())
            async with lock:
                cached = await asyncio.to_thread(self.store.get_document, 'eop_card_image', cache_id) or {}
                key = cached.get('key', '')
                if isinstance(key, str) and CARD_IMAGE_KEY.fullmatch(key):
                    return key
                async with self.card_image_slots:
                    extra = self.attachment_extra(rid, field, token, photos[token])
                    content = await asyncio.to_thread(self.card_photo, token, extra)
                    key = await messenger.upload_file('eop-photo.jpg', content, image=True)
                    if not isinstance(key, str) or not CARD_IMAGE_KEY.fullmatch(key):
                        raise ValueError('Missing Feishu image key')
                    await asyncio.to_thread(self.store.put_document, 'eop_card_image', cache_id, {'key': key})
                    return key

        try:
            keys = await asyncio.wait_for(asyncio.gather(*(image_key(token) for token in tokens), return_exceptions=True), 60)
        except TimeoutError:
            raise RiskError('飞书照片准备超时，卡片未发送。请重试。', 503) from None
        failed = [key for key in keys if not isinstance(key, str)]
        if failed:
            logging.warning('EOP 卡片有 %d 张照片准备失败，错误类型 %s', len(failed), type(failed[0]).__name__)
            raise RiskError(f'{len(failed)} 张步骤照片准备失败，卡片未发送。请核对照片和飞书应用图片上传权限后重试。', 503)
        return dict(zip(tokens, keys, strict=True)), app_id


def install_eop_scenario_routes(app, controller, runtime):
    service = None
    lock = threading.Lock()
    stopped = threading.Event()
    wake = threading.Event()
    sync_lock = threading.Lock()
    sync_status = 'idle'

    def manager():
        nonlocal service
        with lock:
            if service is None:
                service = EopEditor(RiskCloud(None, runtime.state_store.db_path.parent / 'feishu_assistant.json', None, None), runtime.state_store)
            return service

    def request_sync():
        nonlocal sync_status
        with sync_lock:
            if sync_status != 'syncing':
                sync_status = 'syncing'
                wake.set()

    def refresh_loop():
        nonlocal sync_status
        while not stopped.is_set():
            wake.wait(300)
            if stopped.is_set():
                return
            with sync_lock:
                wake.clear()
                sync_status = 'syncing'
            try:
                if manager().refresh_cache() is None:
                    # A save changed the snapshot during pagination. Fetch again before publishing.
                    wake.set()
                    continue
            except Exception:
                logging.exception('EOP 场景定时同步失败，保留上次完整缓存')
                with sync_lock:
                    sync_status = 'failed'
            else:
                with sync_lock:
                    sync_status = 'idle'
            try:
                manager().prune_upload_receipts()
            except Exception:
                logging.warning('暂未清理过期 EOP 图片回执。')

    def startup():
        request_sync()
        threading.Thread(target=refresh_loop, name='eop-scenario-refresh', daemon=True).start()

    def shutdown():
        stopped.set()
        wake.set()

    app.add_event_handler('startup', startup)
    app.add_event_handler('shutdown', shutdown)

    async def endpoint(request: Request):
        from .module_access import professional_record_visible, profession_query

        try:
            session = await asyncio.to_thread(controller._current_session, request)
            if not session:
                return controller._auth_required_response()
            user = (session.get('user') or {}).get('open_id') or session.get('open_id')
            granted = await asyncio.to_thread(allowed_modules, runtime.auth_manager, session)
            if not user or 'eop_scenarios' not in granted:
                raise RiskError('需要 EOP 场景维护权限。', 403)
            editor = await asyncio.to_thread(runtime.auth_manager.is_admin, session)
            if request.url.path.endswith('/card-recipients'):
                if not editor or session.get('impersonation') or session.get('source') == 'admin_impersonation':
                    raise RiskError('请使用管理员账号设置飞书卡片接收人。', 403)
                if request.method == 'PUT':
                    source = urlsplit(request.headers.get('origin') or request.headers.get('referer') or '')
                    expected = urlsplit(controller._request_base_url(request))
                    if (source.scheme, source.netloc) != (expected.scheme, expected.netloc) or request.headers.get('sec-fetch-site') == 'cross-site':
                        raise RiskError('请在当前站点保存飞书接收人。', 403)
                directory, default_ids = await asyncio.to_thread(card_recipient_directory, runtime)
                if request.method == 'PUT':
                    body = await controller._read_json_request(request, max_bytes=CARD_REQUEST_BYTES)
                    selected = [person['id'] for person in resolve_card_recipients(body, directory)]
                    await asyncio.to_thread(runtime.state_store.put_document, CARD_RECIPIENT_SETTINGS, user, {'recipient_ids': selected})
                else:
                    setting = await asyncio.to_thread(runtime.state_store.get_document, CARD_RECIPIENT_SETTINGS, user)
                    selected = setting['recipient_ids'] if setting else default_ids
                data = {'options': [{'id': p['id'], 'name': p['name'], 'detail': p['detail']} for p in directory.values()],
                        'recipient_ids': [key for key in selected if key in directory],
                        'unavailable_count': sum(key not in directory for key in selected)}
                return JSONResponse({'ok': True, 'data': data}, headers={'Cache-Control': 'private, no-store'})
            svc = await asyncio.to_thread(manager)
            rid, ticket = (request.path_params.get(key, '') for key in ('rid', 'ticket'))
            if request.method == 'GET' and ticket:
                token, extra = svc.check_ticket(ticket, rid, user, 'preview')
                if request.query_params.get('original') == '1':
                    mime, content = await asyncio.to_thread(svc.media, token, extra, False)
                else:
                    mime, content = await asyncio.to_thread(svc.thumbnail, token, extra)
                return Response(content, media_type=mime, headers={'Cache-Control': 'private, max-age=180',
                    'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'no-referrer'})
            view = request.query_params.get('profession_view') if request.method == 'GET' else None
            professional_scope = await asyncio.to_thread(profession_query, runtime.auth_manager, session, view=view)
            professions = professional_scope.get('professions')
            if request.method == 'GET':
                force = request.query_params.get('refresh') == '1'
                if rid:
                    snapshot = await asyncio.to_thread(svc.snapshot)
                    if force or snapshot is None:
                        data = await asyncio.to_thread(svc.detail, rid, user, editor, update_snapshot=force)
                    else:
                        data = await asyncio.to_thread(svc.cached_detail, rid, user, editor, snapshot=snapshot)
                    if not professional_record_visible(professions, data):
                        raise RiskError('该场景不存在或不在当前专业范围。', 404)
                else:
                    if force:
                        request_sync()
                    with sync_lock:
                        status = sync_status
                    snapshot = await asyncio.to_thread(svc.snapshot)
                    data = await asyncio.to_thread(svc.cached_list, request.query_params.get('priority_scope', 'p0'),
                                                   snapshot=snapshot if snapshot is not None else {'records': {}})
                    if professions is not None:
                        data['items'] = [item for item in data['items'] if professional_record_visible(professions, item)]
                    data['sync_status'] = status
            else:
                source = urlsplit(request.headers.get('origin') or request.headers.get('referer') or '')
                expected = urlsplit(controller._request_base_url(request))
                if not editor or (source.scheme, source.netloc) != (expected.scheme, expected.netloc) or request.headers.get('sec-fetch-site') == 'cross-site':
                    raise RiskError('仅管理员可在当前站点修改场景。', 403)
                if request.method == 'POST' and request.url.path.endswith('/send-card'):
                    if session.get('impersonation') or session.get('source') == 'admin_impersonation':
                        raise RiskError('请退出代登录后发送处置步骤卡片。', 403)
                    payload = await controller._read_json_request(request, max_bytes=CARD_REQUEST_BYTES)
                    delivery_id = payload.get('delivery_id') if isinstance(payload, dict) else None
                    if not isinstance(delivery_id, str) or not re.fullmatch(r'[0-9a-f]{32}', delivery_id):
                        raise RiskError('发送请求无效，请重新打开场景。')
                    fields = await asyncio.to_thread(svc.read, rid)
                    if professions is not None and not professional_record_visible(professions, fields):
                        raise RiskError('该场景不存在或不在当前专业范围。', 404)
                    revision = svc.revision(fields)
                    if payload.get('revision') != revision:
                        raise RiskError('场景已更新，请刷新并确认最新步骤后再发送。', 409)
                    directory, _ = await asyncio.to_thread(card_recipient_directory, runtime)
                    recipients = resolve_card_recipients(payload, directory)
                    photos = attachment_rows(fields)
                    steps = disposition_steps(fields, photos)
                    image_keys, app_id = await svc.prepare_card_images(runtime, rid, steps, photos)
                    cards = disposition_cards(fields, steps, image_keys)
                    data = {'recipients': await send_disposition_cards(runtime, cards, user, rid, revision, delivery_id, recipients, app_id)}
                else:
                    if rid and professions is not None:
                        snapshot = await asyncio.to_thread(svc.snapshot)
                        fields = snapshot['records'].get(rid) if snapshot else await asyncio.to_thread(svc.read, rid)
                        if not professional_record_visible(professions, fields):
                            raise RiskError('该场景不存在或不在当前专业范围。', 404)
                    if request.method == 'POST':
                        content = bytearray()
                        async for part in request.stream():
                            if len(content) + len(part) > MAX_UPLOAD:
                                raise RiskError('单张图片最大 18 MB。', 413)
                            content.extend(part)
                        data = await asyncio.to_thread(svc.upload, rid, user, request.query_params.get('name', ''), bytes(content))
                    else:
                        body = await controller._read_json_request(request, max_bytes=2 * 1024 * 1024)
                        if not isinstance(body, dict):
                            raise RiskError('提交格式无效。')
                        data = await asyncio.to_thread(svc.save, rid, user, body)
            return JSONResponse({'ok': True, 'data': data}, headers={'Cache-Control': 'private, no-store'})
        except UnverifiedImages as exc:
            return JSONResponse({'ok':False, 'error':str(exc), 'code':'eop_upload_unverified',
                                 'image_indexes':exc.indexes}, status_code=exc.status,
                                headers={'Cache-Control':'private, no-store'})
        except RiskError as exc:
            return JSONResponse({'ok': False, 'error': str(exc)}, status_code=exc.status)
        except Exception:
            logging.exception('EOP scenario editor operation failed')
            return JSONResponse({'ok': False, 'error': '飞书请求未确认，请刷新核对原记录。'}, status_code=503)

    for suffix, methods in (('', ['GET']), ('/card-recipients', ['GET', 'PUT']), ('/{rid}', ['GET', 'PUT']), ('/{rid}/send-card', ['POST']), ('/{rid}/image', ['POST']),
                            ('/{rid}/image/{ticket}', ['GET'])):
        app.add_api_route('/api/eop-scenarios' + suffix, endpoint, methods=methods)
