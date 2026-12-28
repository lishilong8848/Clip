"""Time-only view and corrections for the notice and repair ledgers."""
import datetime as dt
import re
import time
from collections import defaultdict
from contextlib import closing

from openclaw_service.assistant.lighthouse_ai import AssistantError
from upload_event_module.config import EVENT_NOTICE_FIELDS
from upload_event_module.services.handlers.base import notice_field_text

from . import portal_service as portal
from .module_access import allowed_modules, engineer_professions, profession_codes, profession_visible, record_profession
from .notice_history import BUILDING_FIELDS, FULL_DAY, NoticeHistory, SCOPES, ZONE, _record_with_schema, digest, ledger_timestamp, normalize_edit
from .notice_history_relations import _Relations
from .identity_utils import is_local_record_id
from .workbench_lite import NOTICE_TYPE_BY_WORK_TYPE, WORK_TYPE_LABELS

VIEW = 'notice_timeline'
EDIT = 'notice_time_edit'
LABELS = {'event': '事件', **WORK_TYPE_LABELS, 'repair_project': '维修项目', 'repair_followup': '维修跟进'}
REPAIR_TYPES = {'repair_project', 'repair_followup'}
REPAIR_END = portal.REPAIR_EVENT_STATUS_FIELDS[portal.EVENT_REPAIR_COMPLETION_FIELD_NAME][0]
EVENT_END = portal.EVENT_REPAIR_COMPLETION_FIELD_NAME
EVENT_LINK = '关联事件单'
REPAIR_CHAIN = {'repair', 'repair_project', 'repair_followup', 'event'}
TIME_NAME = re.compile(r'时间|日期|耗时|用时|时长|截止|有效期')
STAMP_NAME = re.compile(r'时间|日期|截止')
DURATION_NAME = re.compile(r'耗时|用时|时长')


def time_field(field):
    return field['type'] in {5, 1001, 1002} or bool(TIME_NAME.search(field['field_name']))


def datetime_text(value, *, seconds=False):
    if value is None:
        return ''
    return dt.datetime.fromtimestamp(value / 1000, ZONE).strftime('%Y-%m-%d %H:%M:%S' if seconds else '%Y-%m-%d %H:%M')


def readonly(field):
    return any(part.get(flag) is True for part in (field, field.get('property') or {})
               for flag in ('is_computed', 'is_readonly', 'is_read_only', 'read_only'))


class NoticeTimeline(NoticeHistory):
    operation_kind = 'timeline'

    @staticmethod
    def _module(work):
        return 'repair_management' if work in REPAIR_TYPES else work

    def _user(self, session, work='all'):
        from .cabinet_guest import is_cabinet_guest
        user = (session or {}).get('user') or {}
        if not user.get('open_id') or is_cabinet_guest(session) or session.get('is_guest') or session.get('temporary'):
            raise AssistantError('请使用正式账号登录。', 401)
        modules = set(allowed_modules(self.auth, session))
        if VIEW not in modules:
            raise AssistantError('当前账号没有通告时间台账权限。', 403)
        types = [kind for kind in LABELS if self._module(kind) in modules]
        if work != 'all':
            if work not in types:
                raise AssistantError('当前账号没有该类型的查看权限。', 403)
            types = [work]
        return str(user['open_id']), types, {scope for scope in SCOPES if self.auth.scope_allowed(session, scope)}

    def _write_access(self, session):
        self._user(session)
        if EDIT not in allowed_modules(self.auth, session) or session.get('impersonation'):
            raise AssistantError('当前账号没有通告时间更正权限。', 403)

    def _config_identity(self):
        event = getattr(portal.config, 'table_id_shijian', '')
        return digest([super()._config_identity(), event, portal.REPAIR_SOURCE_APP_TOKEN,
                       portal.REPAIR_MANAGEMENT_TABLE_ID, portal.REPAIR_FOLLOWUP_TABLE_ID])

    def _target(self, work):
        if work == 'event':
            try:
                base, table, _ = self.service._event_source_config()
            except portal.PortalError as exc:
                raise AssistantError(str(exc), 503) from exc
            source = portal.REPAIR_SNAPSHOT_SOURCE_EVENTS
        elif work in REPAIR_TYPES:
            base = portal.REPAIR_SOURCE_APP_TOKEN
            table, source = (portal.REPAIR_MANAGEMENT_TABLE_ID, portal.REPAIR_SNAPSHOT_SOURCE_PROJECTS) if work == 'repair_project' else (
                portal.REPAIR_FOLLOWUP_TABLE_ID, portal.REPAIR_SNAPSHOT_SOURCE_FOLLOWUPS)
        else:
            return super()._target(work)
        return {'key': 'target', 'label': LABELS[work], 'base_token': base, 'table_id': table,
                'notice_type': LABELS[work], 'work_type': work, 'record_kind': work, 'snapshot_key': source}

    def _work_mapping(self, work):
        if work == 'event':
            return {'start_time': EVENT_NOTICE_FIELDS['occurrence_time'], 'end_time': EVENT_NOTICE_FIELDS['end_time'],
                    'status': EVENT_NOTICE_FIELDS.get('status'), 'building': EVENT_NOTICE_FIELDS['building']}
        if work in REPAIR_TYPES:
            table = self._target(work)['table_id']
            physical = lambda name: self.service._repair_physical_field_name(table, name)
            return {'actual_start': physical('维修开始时间'),
                    'actual_end': REPAIR_END if work == 'repair_project' else physical('维修结束时间'),
                    'status': physical('当前维修进度' if work == 'repair_project' else '状态')}
        return super()._work_mapping(work)

    def _normalized(self, group, raw, fields):
        if group['work_type'] in {'event', *REPAIR_TYPES}:
            return {'record_id': raw['record_id'], 'raw_fields': raw['fields']}
        return super()._normalized(group, raw, fields)

    def _codes(self, fields, work):
        if work not in {'event', *REPAIR_TYPES}:
            codes = super()._codes(fields, work)
            if work == 'change':
                codes.update(set(self.service._building_codes_from_value(fields.get('变更楼栋'))) & set(SCOPES))
            return codes
        return {code for name in (*BUILDING_FIELDS, EVENT_NOTICE_FIELDS['building'])
                for code in self.service._building_codes_from_value(fields.get(name))} & set(SCOPES)

    @staticmethod
    def _profession(fields):
        return record_profession({key.removesuffix('-L'): value for key, value in fields.items()})

    def _profile_professions(self, session):
        return engineer_professions(self.auth.account_profile(session['user']['open_id']))

    def _authorize_group(self, session, work, group, fields, *, inherited=None, snapshot=False):
        kind = group.get('record_kind', work)
        self._user(session, kind)
        if kind == 'change' and fields.get('变更楼栋') and not self.service._building_codes_from_value(fields['变更楼栋']):
            raise AssistantError('源计划的楼栋尚未准确识别。', 403)
        if kind == 'repair_followup' and not self._codes(fields, kind):
            parent = self._parent_id(fields)
            if not parent:
                raise AssistantError('维修跟进的所属楼栋尚未核对。', 403)
            if snapshot:
                rows = self._snapshots('repair_project', record_id=parent).get('records', [])
                if not rows:
                    raise AssistantError('维修跟进的所属楼栋尚未核对。', 409)
                project = {'fields': rows[0].get('raw_fields') or rows[0].get('display_fields') or {}}
            else:
                _, project = self._read('repair_project', parent)
            inherited = self._authorize_group(session, work, {'record_kind': 'repair_project'}, project['fields'])
        codes = self._authorize_record(session, kind, fields, inherited=inherited)
        if not profession_visible(self._profile_professions(session), self._profession(fields)):
            raise AssistantError('当前账号没有该专业记录的查看权限。', 403)
        return codes

    def _parent_id(self, fields):
        name = self.service._repair_physical_field_name(portal.REPAIR_FOLLOWUP_TABLE_ID,
                                                        portal.REPAIR_FOLLOWUP_PARENT_ID_FIELD_NAME)
        try:
            ids = _Relations.ids(fields.get(name) or fields.get(portal.REPAIR_FOLLOWUP_PARENT_ID_FIELD_NAME))
        except ValueError:
            return ''
        return ids[0] if len(ids) == 1 else ''

    def _read(self, work, record_id):
        with self._remote(self._target(work)) as remote:
            fields, row = _record_with_schema(remote, record_id)
        if not row or row.get('record_id') != record_id:
            raise AssistantError('关联记录已不存在，请核对原关联。', 409)
        return fields, row

    def _summary(self, work, record):
        fields = record.get('raw_fields') or record.get('display_fields') or {}
        def stamp(name):
            return ledger_timestamp(self.service, self._value(fields, name))
        mapping = self._work_mapping(work)
        start = stamp(mapping.get('actual_start') or mapping.get('start_time'))
        end = stamp(mapping.get('actual_end') or mapping.get('end_time'))
        if work == 'repair_followup' and end is None:
            end = stamp('结束时间')
        if work in WORK_TYPE_LABELS:
            summary = super()._summary(work, record)
        else:
            names = ('告警描述', '事件名称', '名称', '维修名称', '维修项目名称', '故障描述', '维修概况', '本次维修内容')
            text = self.service._repair_management_plain_text
            title = next((text(value) for name in names if (value := self._value(fields, name))), '')
            scopes = self._codes(fields, work) or set(record.get('_timeline_scopes') or ())
            status = text(self._value(fields, mapping.get('status'))) or ('已结束' if end is not None else '待核对')
            summary = {'record_id': record['record_id'], 'work_type': work, 'notice_type': LABELS[work],
                       'title': title or record['record_id'], 'building': '、'.join(self.auth.scope_label(s) for s in sorted(scopes)),
                       'status': status}
        summary['start_time'], summary['end_time'] = datetime_text(start), datetime_text(end)
        summary['profession'] = '、'.join(sorted(profession_codes(self._profession(fields))))
        summary['sent_at'] = record.get('_timeline_sent_at', '')
        summary['photo_count'] = sum(1 for value in fields.values() if isinstance(value, list)
                                     for item in value if isinstance(item, dict) and item.get('file_token'))
        return summary

    def _snapshots(self, work, *, record_id=''):
        target = self._target(work)
        key = target.get('snapshot_key') or self.service._notice_target_snapshot_source_key(work)
        snapshot = self.store.get_repair_snapshot(key, record_ids=[record_id] if record_id else None)
        same_source = (snapshot.get('app_token'), snapshot.get('table_id')) == (target['base_token'], target['table_id'])
        refreshing = False
        if not record_id and work in REPAIR_TYPES and self.service._repair_snapshots_enabled:
            age = time.time() - float(snapshot.get('refreshed_at') or 0)
            backoff = (snapshot.get('status') == 'failed'
                       and time.time() - float(snapshot.get('updated_at') or 0) < portal.REPAIR_SNAPSHOT_FAILURE_BACKOFF_SECONDS)
            if not backoff and (not same_source or snapshot.get('status') != 'active' or age > portal.REPAIR_SNAPSHOT_TTL_SECONDS[key]):
                followup = work == 'repair_followup'
                started = self.service._schedule_repair_snapshot_refresh(
                    source_key=key, app_token=target['base_token'], table_id=target['table_id'],
                    loader=self.service._load_repair_followup_records_remote if followup else self.service._load_repair_management_project_records_remote,
                    parent_field_name=portal.REPAIR_FOLLOWUP_PARENT_ID_FIELD_NAME if followup else '',
                    force_refresh=not same_source or snapshot.get('status') != 'active',
                )
                with self.service._repair_snapshot_locks_guard:
                    refreshing = bool(started or key in self.service._repair_snapshot_refreshing)
        return {**(snapshot if same_source else {}), 'refreshing': refreshing}

    def _event_receipts(self, record_ids):
        from .event_notice_delivery import NS, OPS
        targets = {}
        for document in self.store.list_documents(NS):
            row = document.get('payload') or {}
            target = row.get('target_record_id')
            if target in record_ids:
                targets[row.get('event_id')] = target
        if not targets:
            return {}
        receipts = defaultdict(dict)
        actions = {'start': '开始', 'update': '更新', 'end': '结束'}
        for document in self.store.list_documents(OPS):
            op = document.get('payload') or {}
            intent = op.get('intent') or {}
            record_id = targets.get(intent.get('event_id'))
            action = intent.get('action')
            if not record_id or action not in actions:
                continue
            for key, receipt in (op.get('receipts') or {}).items():
                channel = {'feishu': '飞书', 'dingtalk': '钉钉'}.get(key.split(':', 1)[0])
                value = receipt.get('sent_at') if receipt.get('state') == 'sent' else None
                if channel and isinstance(value, (float, int)) and 0 < value <= 4133980800:
                    group = receipts[record_id]
                    label = channel + actions[action]
                    group[label] = max(value, group.get(label, 0)) if action == 'update' else min(value, group.get(label, value))
        return {key: [{'label': label, 'at': datetime_text(int(value*1000), seconds=True)}
                      for label, value in values.items()] for key, values in receipts.items()}

    def list(self, session, *, scope='ALL', work_type='all', q='', page=1, page_size=20, **filters):
        _, kinds, allowed = self._user(session, work_type)
        if scope not in allowed | {'ALL', 'CAMPUS'}:
            raise AssistantError('无权查看所选楼栋。', 403)
        permitted = allowed & set('ABCDE') if scope == 'CAMPUS' else allowed if scope == 'ALL' else {scope}
        start, end = (filters.get(key) or '' for key in ('date_from', 'date_to'))
        try:
            for value in (start, end):
                if value:
                    dt.date.fromisoformat(value)
            if start and end and end < start:
                raise ValueError()
        except ValueError:
            raise AssistantError('请选择有效的日期范围。') from None
        rows, warnings, options = [], [], set()
        if not kinds:
            warnings.append('当前账号尚未获授具体业务类型的查看权限。')
        role = self._profile_professions(session)
        page, page_size = max(1, page), min(50, max(1, page_size))
        snapshots = {}
        for kind in set(kinds) | ({'repair_project'} if 'repair_followup' in kinds else set()):
            try:
                snapshots[kind] = self._snapshots(kind)
            except Exception:
                snapshots[kind] = {}
        parent_scopes = {}
        if 'repair_followup' in kinds:
            parent_snapshot = snapshots['repair_project']
            if not parent_snapshot.get('exists') and 'repair_project' not in kinds:
                warnings.append('维修跟进的关联项目数据待更新')
            for record in parent_snapshot.get('records', []):
                fields = record.get('raw_fields') or record.get('display_fields') or {}
                parent_scopes[record['record_id']] = self._codes(fields, 'repair_project'), self._profession(fields)
        for work in kinds:
            snapshot = snapshots[work]
            if snapshot.get('status') != 'active':
                label = LABELS[work]
                if snapshot.get('records'):
                    warnings.append(f'{label}同步待更新，当前显示上次同步结果。')
                else:
                    warnings.append(f'{label}暂未取得同步数据，请稍后刷新。')
            for record in snapshot.get('records', []):
                fields = record.get('raw_fields') or record.get('display_fields') or {}
                codes, profession = self._codes(fields, work), self._profession(fields)
                if work == 'repair_followup' and not codes:
                    codes, inherited = parent_scopes.get(self._parent_id(fields), (set(), ''))
                    if not profession_visible(role, inherited):
                        continue
                    profession = profession or inherited
                if not codes or codes - allowed or not codes & permitted or not profession_visible(role, profession):
                    continue
                professions = profession_codes(profession)
                options.update(professions)
                if filters.get('profession') and filters['profession'] not in professions:
                    continue
                row = self._summary(work, {**record, '_timeline_scopes': sorted(codes)})
                row['profession'] = '、'.join(sorted(professions))
                if q:
                    number = self.service._repair_management_plain_text
                    search = [row['title'], row['building'], row['record_id'], row['profession']]
                    search.extend(number(value) for key, value in fields.items() if '编号' in key or '工单号' in key)
                    if q.casefold() not in ' '.join(search).casefold():
                        continue
                if filters.get('missing') and row['start_time'] and row['end_time']:
                    continue
                date = (row['start_time'] or row['end_time'])[:10]
                if (start or end) and (not date or start and date < start or end and date > end):
                    continue
                rows.append((row, fields))
        rows.sort(key=lambda pair: (pair[0]['start_time'] or pair[0]['end_time'], pair[0]['record_id']), reverse=True)
        selected = rows[(page-1)*page_size:page*page_size]
        items = [row for row, _ in selected]
        ids = {row['record_id'] for row in items if row['work_type'] == 'event'}
        receipts = self._event_receipts(ids) if ids else {}
        notice_receipts = self._notice_receipts_by_target(
            row['record_id'] for row in items if row['work_type'] != 'event' and row['work_type'] in WORK_TYPE_LABELS)
        for row, fields in selected:
            work = row['work_type']
            sent = (receipts.get(row['record_id'], []) if work == 'event' else
                    notice_receipts.get(row['record_id'], []) if work in WORK_TYPE_LABELS else [])
            sent, verified = self._verified_receipts(work, row['record_id'], sent)
            row['sent_at'] = verified or min((item['at'] for item in sent if item['label'].endswith('开始')), default='')
            row['receipts'] = sent
            row['time_fields'] = self._preview_times(fields, snapshots[work].get('fields') or [])
        _, all_types, _ = self._user(session)
        return {'items': items, 'total': len(rows), 'page': page, 'page_size': page_size, 'warnings': warnings,
                'refreshing': any(snapshot.get('refreshing') for snapshot in snapshots.values()),
                'types': [{'label': '全部类型', 'value': 'all'}, *({'label': LABELS[k], 'value': k} for k in all_types)],
                'scope_options': [{'label': '全部有权楼栋', 'value': 'ALL'},
                                  *([{'label': '园区', 'value': 'CAMPUS'}] if allowed & set('ABCDE') else []),
                                  *({'label': self.auth.scope_label(s), 'value': s} for s in SCOPES if s in allowed)],
                'profession_options': [{'label': s, 'value': s} for s in sorted(options)]}

    def _time_display(self, name, kind, value):
        text = self.service._repair_management_plain_text(value)
        if kind in {5, 1001, 1002} or (STAMP_NAME.search(name) and not DURATION_NAME.search(name)):
            stamp = ledger_timestamp(self.service, value)
            if stamp is not None:
                display = datetime_text(stamp, seconds=bool(stamp % 60_000))
                return display[:10] if FULL_DAY.fullmatch(text) else display
        return notice_field_text(value)

    def _field_display(self, field, value):
        return self._time_display(field['field_name'], field['type'], value) if field['type'] != 17 else ''

    def _preview_times(self, values, schema):
        # Use the same authorized snapshot as the list. The live detail supplies
        # linked groups, current attachments, and the revision for editing.
        times = []
        for field in schema:
            name = field.get('field_name')
            if not name:
                continue
            kind = field.get('field_type', field.get('type', 0))
            if kind == 17 or not time_field({'type': kind, 'field_name': name}):
                continue
            times.append({'name': name, 'display': self._time_display(name, kind, values.get(name))})
        return times

    def detail(self, session, *, work_type, record_id, scope='ALL', snapshot=False):
        if snapshot:
            self._user(session, work_type)
            if not re.fullmatch(r'rec[A-Za-z0-9]+', str(record_id)):
                raise AssistantError('通告记录标识无效。')
            saved = self._snapshots(work_type, record_id=record_id)
            records = saved.get('records') or []
            if not records or not saved.get('fields'):
                return None
            values = records[0].get('raw_fields') or records[0].get('display_fields') or {}
            group = {**self._target(work_type), 'record_id': record_id}
            codes = self._authorize_group(session, work_type, group, values, snapshot=True)
            group.update(raw={'record_id': record_id, 'fields': values}, schema=[
                {**field, 'type': field.get('field_type', field.get('type'))} for field in saved['fields']
                if field.get('field_id') and field.get('field_name')])
            groups, normalized, revision, warnings = [group], records[0], '', []
        else:
            groups, normalized, revision, warnings, codes = self._snapshot(session, work_type, record_id, reuse_related=True)
        if scope and scope != 'ALL' and not codes.intersection(set('ABCDE') if scope == 'CAMPUS' else {scope}):
            raise AssistantError('该记录已不在所选楼栋，请重新读取列表。', 403)
        return self._public(session, work_type, groups, {**normalized, '_timeline_scopes': sorted(codes)}, revision, warnings)

    def _linked_ids(self, kind, field, value, *, limit=None, schemas=None):
        target = self._target(kind)
        address = target['base_token'], target['table_id']
        if schemas is None:
            schemas = {}
        if address not in schemas:
            _, schemas[address] = self.service._load_table_fields(app_token=address[0], table_id=address[1])
        schema = schemas[address]
        meta = schema.get(field)
        if meta is None or meta.field_type != 1:
            raise AssistantError(f'{LABELS[kind]}的关联字段“{field}”尚未核对。', 409)
        records = self.service._search_table_records(
            app_token=target['base_token'], table_id=target['table_id'],
            meta_by_name=schema, work_type='repair', notice_type=NOTICE_TYPE_BY_WORK_TYPE['repair'],
            field_names=[field], limit=limit, require_complete=True, filter_payload={'conjunction': 'and', 'conditions': [
                {'field_name': field, 'operator': 'is', 'value': [value]}]})
        return _Relations.ids([row['record_id'] for row in records])

    def _add_related(self, session, work, resolver, kind, record_id, mappings=(), constraints=(), target_constraints=(), *, loaded=None, key=None):
        target = self._target(kind)
        schema, raw = loaded if loaded is not None else self._read(kind, record_id)
        inherited = self._codes(resolver.target['fields'], work)
        related_scope = self._authorize_group(session, work, {**target, 'record_kind': kind}, raw['fields'], inherited=inherited)
        if inherited and related_scope and not inherited.intersection(related_scope):
            raise AssistantError('关联维修记录的楼栋不一致，请核对。', 409)
        descriptor = resolver.add(key or kind, LABELS[kind], target['base_token'], target['table_id'], raw, schema,
                                  dict(mappings), constraints, target_constraints=target_constraints,
                                  snapshot_key=target.get('snapshot_key') or self.service._notice_target_snapshot_source_key(kind))
        descriptor['record_kind'] = kind
        return descriptor

    @staticmethod
    def _field_name(fields, name):
        return next((key for key in (name, name.removesuffix('-L'), name + '-L') if key in fields), name)

    @classmethod
    def _value(cls, fields, name):
        return fields.get(cls._field_name(fields, name)) if name else None

    def _milestones(self, kind):
        if kind == 'event':
            return {'fault': (EVENT_NOTICE_FIELDS['occurrence_time'],), 'end': (EVENT_END,)}
        if kind == 'repair':
            return {'fault': ('发生故障时间',), 'start': ('实际开始时间',), 'end': ('实际结束时间',)}
        table = self._target(kind)['table_id']
        physical = lambda name: self.service._repair_physical_field_name(table, name)
        if kind == 'repair_project':
            return {'fault': (physical('故障发生时间'),), 'start': (physical('维修开始时间'),), 'end': (REPAIR_END,)}
        return {'start': (physical('维修开始时间'),), 'end': (physical('维修结束时间'), physical('结束时间'))}

    def _repair_relations(self, session, work, resolver):
        root = resolver.target
        root_id = resolver.target_id
        loaded = {(work, root_id): (list(resolver.fields.values()), root)}
        constraints = defaultdict(list)
        schemas, lookups = {}, {}

        def find(kind, field, value, *, limit=None):
            key = (kind, field, value, limit)
            if key not in lookups:
                lookups[key] = self._linked_ids(kind, field, value, limit=limit, schemas=schemas)
            return lookups[key]

        def read(kind, record_id):
            address = kind, record_id
            if address not in loaded:
                self._user(session, kind)
                loaded[address] = self._read(kind, record_id)
            schema, row = loaded[address]
            return row['fields'], {field['field_name']: field for field in schema}

        def reference(kind, record_id, name, *, multiple=False):
            values, schema = read(kind, record_id)
            field = schema.get(name)
            if not field or field['type'] not in ({1, 18, 21} if multiple else {1}):
                raise AssistantError(f'{LABELS[kind]}缺少可核验的记录ID字段“{name}”。', 409)
            value = values.get(name)
            ids = resolver.ids(value)
            if not multiple and len(ids) > 1:
                raise AssistantError(f'{LABELS[kind]}的关联记录不唯一。', 409)
            constraints[kind, record_id].append(dict(field=name, value=value, allow_desired=False))
            return ids

        def unique(ids, label):
            ids = list(dict.fromkeys(ids))
            if len(ids) > 1:
                raise AssistantError(f'{label}的关联不唯一，请核对原记录ID。', 409)
            return ids[0] if ids else ''

        project_table = self._target('repair_project')['table_id']
        project_event = self.service._repair_physical_field_name(project_table, EVENT_LINK)
        project_notice = portal.REPAIR_MANAGEMENT_REPAIR_LINK_STORAGE_FIELD_NAME
        notice_project = portal.REPAIR_TARGET_SUMMARY_ID_FIELD_NAME
        followup_parent = self.service._repair_physical_field_name(portal.REPAIR_FOLLOWUP_TABLE_ID,
                                                                   portal.REPAIR_FOLLOWUP_PARENT_ID_FIELD_NAME)
        root_milestones = self._milestones(work)
        editable_names = {name for names in root_milestones.values() for name in names if name in resolver.fields}
        try:
            if work == 'event':
                project_id = unique(find('repair_project', EVENT_LINK, root_id, limit=2), '事件与维修项目')
            elif work == 'repair_project':
                project_id = root_id
            elif work == 'repair_followup':
                project_id = unique(reference(work, root_id, followup_parent), '维修跟进与项目')
            else:
                direct = reference(work, root_id, notice_project)
                reverse = find('repair_project', portal.REPAIR_MANAGEMENT_REPAIR_LINK_FIELD_NAME, root_id, limit=2)
                project_id = unique(direct + reverse, '检修通告与维修项目')
                identity = resolver.identity or {}
                source = str(identity.get('source_record_id') or '')
                if source and source != root_id and not is_local_record_id(source) and (source != project_id or
                        (identity.get('source_app_token'), identity.get('source_table_id')) !=
                        (portal.REPAIR_SOURCE_APP_TOKEN, project_table)):
                    raise AssistantError('检修通告的原源表绑定尚未核对。', 409)
            if not project_id:
                if work == 'event' and EVENT_END in resolver.fields:
                    return [{**self._target(work), 'record_id': root_id,
                             'blocked_mappings': {EVENT_END: '未找到唯一关联维修项目，请先核对。'}}], []
                if constraints[work, root_id]:
                    return [{**self._target(work), 'record_id': root_id, 'constraints': constraints[work, root_id]}], []
                return [], []

            event_id = unique(reference('repair_project', project_id, project_event), '维修项目与事件')
            if event_id:
                if (work == 'event' and event_id != root_id or
                        find('repair_project', EVENT_LINK, event_id, limit=2) != [project_id]):
                    raise AssistantError('事件与维修项目的唯一关联已变化。', 409)
                read('event', event_id)
            elif work == 'event':
                raise AssistantError('维修项目未反向关联本事件。', 409)

            declared = reference('repair_project', project_id, project_notice)
            reverse = find('repair', notice_project, project_id, limit=2)
            notice_id = unique(declared + reverse + ([root_id] if work == 'repair' else []), '维修项目与检修通告')
            if notice_id:
                owners = reference('repair', notice_id, notice_project)
                projects = find('repair_project', portal.REPAIR_MANAGEMENT_REPAIR_LINK_FIELD_NAME, notice_id, limit=2)
                if unique(owners + projects, '检修通告与维修项目') != project_id:
                    raise AssistantError('检修通告的反向维修项目关联已变化。', 409)

            followup_ids = find('repair_followup', portal.REPAIR_FOLLOWUP_PARENT_ID_FIELD_NAME, project_id)
            project_values, project_schema = read('repair_project', project_id)
            followup_link = self.service._repair_physical_field_name(project_table, portal.REPAIR_MANAGEMENT_FOLLOWUP_LINK_FIELD_NAME)
            if followup_link in project_schema:
                explicit = reference('repair_project', project_id, followup_link, multiple=True)
                if not set(explicit) <= set(followup_ids):
                    raise AssistantError('维修项目的跟进记录与原汇总ID不一致。', 409)
            if work == 'repair_followup' and root_id not in followup_ids:
                raise AssistantError('维修跟进与汇总的关系尚未核对。', 409)
            for followup_id in followup_ids:
                if reference('repair_followup', followup_id, followup_parent) != [project_id]:
                    raise AssistantError('维修跟进的原汇总ID已变化。', 409)

            # Each group receives only its corresponding business milestone. The event's
            # response, recovery and close times are independent of the repair interval.
            root_constraints = constraints[work, root_id]
            for (kind, record_id), (schema, row) in loaded.items():
                if (kind, record_id) == (work, root_id):
                    continue
                fields = {field['field_name']: field for field in schema}
                mappings = {}
                for role, names in self._milestones(kind).items():
                    destinations = [name for name in names if name in fields] or [names[0]]
                    for source in root_milestones.get(role, ()):
                        if source in resolver.fields:
                            mappings[source] = destinations
                derived = {}
                if kind == 'event' and fields.get(EVENT_END, {}).get('type') == 20:
                    formula = str((fields[EVENT_END].get('property') or {}).get('formula_expression') or '')
                    project_end_id = (project_schema.get(REPAIR_END) or {}).get('field_id')
                    project_link_id = (project_schema.get(project_event) or {}).get('field_id')
                    if project_end_id and project_link_id and all(value in formula for value in (project_table, project_end_id, project_link_id)):
                        for source, destinations in list(mappings.items()):
                            if destinations == [EVENT_END]:
                                derived[source] = EVENT_END
                                del mappings[source]
                descriptor = self._add_related(session, work, resolver, kind, record_id, mappings,
                    constraints[kind, record_id], root_constraints, loaded=(schema, row),
                    key=f'repair_followup:{record_id}' if kind == 'repair_followup' else kind)
                if derived:
                    descriptor['derived_mappings'] = derived
            if not resolver.descriptors and root_constraints:
                resolver.descriptors.append({**self._target(work), 'record_id': root_id, 'constraints': root_constraints})
            if work == 'event' and ledger_timestamp(self.service, project_values.get(REPAIR_END)) is None:
                resolver.descriptors.append({**self._target(work), 'record_id': root_id,
                    'blocked_mappings': {EVENT_END: '关联维修项目尚未记录实际结束时间，请先通过原办理流程结束。'}})
            return resolver.descriptors, []
        except (AssistantError, ValueError, portal.PortalError) as exc:
            reason = str(exc) if isinstance(exc, AssistantError) else '关联记录的原ID或字段尚未核对。'
            return [{**self._target(work), 'record_id': root_id,
                     'blocked_mappings': {name: reason for name in editable_names}}], []

    def _relations(self, session, work, raw, fields, identity):
        resolver = _Relations(self.service, self.store, work, raw, fields, identity)
        if work in REPAIR_CHAIN:
            return self._repair_relations(session, work, resolver)
        if work == 'maintenance' and self.service._is_paired_maintenance_identity(identity):
            return self._paired_maintenance_relations(session, resolver)
        snapshot = raw['fields']
        related, warnings = super()._relations(session, work, raw, fields, identity)
        for item in related:
            key = item['key']
            kind = 'maintenance' if key == 'paired_maintenance' else work
            if key == 'source_plan':
                kind = 'change' if item['table_id'] == portal.CHANGE_SOURCE_TABLE_ID else 'maintenance'
            try:
                codes = self._codes(snapshot, work)
                related_codes = self._authorize_group(session, work, {'record_kind': kind}, item['raw_record']['fields'], inherited=codes)
                if codes and related_codes and codes.isdisjoint(related_codes):
                    raise AssistantError('关联记录楼栋不一致。', 403)
            except AssistantError:
                if item.get('mappings'):
                    warnings.append('存在需由有权限人员核对的关联记录。')
                continue
            item['record_kind'] = kind
            if key == 'paired_maintenance':
                item['related_identity_revision'] = self._identity_revision(kind, item['record_id'])
            resolver.descriptors.append(item)
        resolver.warnings.extend(warnings)
        return resolver.descriptors, resolver.warnings

    def _paired_maintenance_relations(self, session, resolver):
        identity = resolver.identity
        root_id = resolver.target_id
        source_id = identity.get('source_record_id') or ''
        main = self.store.resolve_notice_identity(work_type='change', source_record_id=source_id) if source_id else None
        if not main and identity.get('active_item_id'):
            main = self.store.resolve_notice_identity(work_type='change', active_item_id=identity['active_item_id'])
        main = main or {}
        payload = main.get('payload') or {}
        change_id = main.get('target_record_id')
        blocked = {'计划开始时间': '配对变更的原记录ID尚未核对。', '实际结束时间': '配对变更的原记录ID尚未核对。'}
        try:
            if not change_id or payload.get('paired_maintenance_target_record_id') != root_id or (main.get('source_record_id') or '') != source_id:
                raise AssistantError('配对变更的原记录ID尚未核对。', 409)
            self._user(session, 'change')
            schema, row = self._read('change', change_id)
            related, warnings = super()._relations(session, 'change', row, schema, main)
            pair = next((item for item in related if item['key'] == 'paired_maintenance' and item['record_id'] == root_id), None)
            if pair is None or warnings:
                raise AssistantError('配对通告与源计划的原关系尚未完整核对。', 409)
            reverse = {source: destination for source, destination in (('计划开始时间', '变更开始时间'), ('实际结束时间', '变更结束时间'))
                       if pair['mappings'].get(destination) == source}
            blocked = {source: pair['blocked_mappings'].get(destination, blocked[source]) for source, destination in
                       (('计划开始时间', '变更开始时间'), ('实际结束时间', '变更结束时间')) if source not in reverse}
            plan = next((item for item in related if item['key'] == 'source_plan'), None)
            descriptor = self._add_related(session, 'maintenance', resolver, 'change', change_id, reverse,
                [*pair.get('target_constraints', []), *(plan or {}).get('target_constraints', [])],
                pair.get('constraints', []), loaded=(schema, row))
            descriptor['related_identity_revision'] = self._identity_revision('change', change_id)
            descriptor['blocked_mappings'].update(blocked)
            if plan:
                plan['mappings'] = {source: plan['mappings'][destination] for source, destination in reverse.items()
                                    if destination in plan['mappings']}
                plan['blocked_mappings'] = {source: plan['blocked_mappings'][destination] for source, destination in reverse.items()
                                           if destination in plan['blocked_mappings']}
                plan['target_constraints'] = []
                plan['record_kind'] = 'change' if plan['table_id'] == portal.CHANGE_SOURCE_TABLE_ID else 'maintenance'
                plan['source_binding'] = {'work_type': 'change', 'source_record_id': plan['record_id'], 'target_record_id': change_id}
                codes = self._codes(resolver.target['fields'], 'maintenance')
                related_codes = self._authorize_group(session, 'maintenance', plan, plan['raw_record']['fields'], inherited=codes)
                if codes and related_codes and codes.isdisjoint(related_codes):
                    raise AssistantError('关联源计划楼栋不一致。', 403)
                resolver.descriptors.append(plan)
            return resolver.descriptors, []
        except (AssistantError, ValueError, portal.PortalError):
            return [{**self._target('maintenance'), 'record_id': root_id, 'blocked_mappings': blocked}], []

    def _editable(self, field, work):
        name = field['field_name']
        if not time_field(field) or readonly(field) or not (field['type'] == 5 or field['type'] == 1 and STAMP_NAME.search(name)):
            return False, '系统时间或计算字段'
        if work in REPAIR_TYPES and self.service._repair_physical_field_name(self._target(work)['table_id'], name) != name:
            return False, '历史显示字段，沿用现行可写时间字段。'
        return super()._editable(field, work)

    def _normalize_edit(self, field, value):
        if value is None:
            return None
        if type(value) is int and 0 <= value <= 4133980800000:
            return datetime_text(value, seconds=True) if field['type'] == 1 and STAMP_NAME.search(field['field_name']) else normalize_edit(field, value)
        if (field['type'] in {1, 5} and isinstance(value, str)
                and re.fullmatch(r'\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,3})?)?', value)):
            try:
                parsed = dt.datetime.fromisoformat(value).replace(tzinfo=ZONE)
            except ValueError:
                parsed = None
            if parsed is not None and 0 <= (stamp := int(parsed.timestamp()*1000)) <= 4133980800000:
                return stamp if field['type'] == 5 else parsed.isoformat(sep=' ').split('+')[0]
        raise AssistantError(f'“{field["field_name"]}”的时间格式无效，请使用北京时间。')

    def _validate_times(self, work, raw, patch):
        if work == 'repair_followup':
            canonical, alias = self._milestones(work)['end']
            if not raw.get(canonical) and raw.get(alias):
                raw = raw | {canonical: raw[alias]}
        super()._validate_times(work, raw, patch)
        self._validate_time_order(work, raw, patch)

    def _expand_target_patch(self, work, group, patch):
        if work != 'repair_followup':
            return patch
        names = self._milestones(work)['end']
        changed = [name for name in names if name in patch]
        if not changed:
            return patch
        times = {ledger_timestamp(self.service, patch[name]) for name in changed}
        if len(times) != 1 or None in times:
            raise AssistantError('维修结束时间与结束时间必须一致，回退请使用原办理流程。')
        schema = {field['field_name']: field for field in group['schema']}
        for name in names:
            if name in schema and name not in patch:
                if not self._editable(schema[name], work)[0]:
                    raise AssistantError(f'“{name}”不可同步，请先核对原字段。', 409)
                patch[name] = self._normalize_edit(schema[name], next(iter(times)))
        return patch

    def _validate_time_order(self, work, raw, patch, *, source=False):
        fields = raw | patch
        if source:
            pairs = [('实际开始时间', '实际结束时间'), ('计划开始维护时间', '计划结束维护时间')]
        elif work in REPAIR_CHAIN:
            milestones = self._milestones(work)
            pairs = [(left, right) for first, second in (('fault', 'start'), ('fault', 'end'), ('start', 'end'))
                     for left in milestones.get(first, ()) for right in milestones.get(second, ())]
        else:
            mapping = self._work_mapping(work)
            pairs = [(mapping.get('plan_start'), mapping.get('plan_end')),
                     (mapping.get('actual_start') or mapping.get('start_time'), mapping.get('actual_end') or mapping.get('end_time'))]
        if work == 'event':
            occurrence = EVENT_NOTICE_FIELDS['occurrence_time']
            recovered = EVENT_NOTICE_FIELDS['recover_time']
            closed = EVENT_NOTICE_FIELDS['end_time']
            if occurrence in patch and patch[occurrence] is None:
                raise AssistantError('事件发生时间不能为空。')
            if EVENT_END in patch and patch[EVENT_END] is None:
                raise AssistantError('请通过维修项目的回退流程清空检修完成时间。')
            response = EVENT_NOTICE_FIELDS['response_time']
            pairs.extend(((occurrence, response), (occurrence, recovered), (occurrence, closed), (recovered, closed)))
        for first, second in pairs:
            if not first or not second or {first, second}.isdisjoint(patch):
                continue
            left, right = (ledger_timestamp(self.service, fields.get(name)) for name in (first, second))
            if left is not None and right is not None and right < left:
                raise AssistantError(f'“{second}”不能早于“{first}”。')

    def _verify_sync_destinations(self, operation):
        steps = operation['steps']
        primary = steps[0]
        work = operation['work_type']
        if work not in REPAIR_CHAIN:
            return
        milestones = {name for names in self._milestones(work).values() for name in names}
        if primary['fields'].keys().isdisjoint(milestones):
            return
        project = next((step for step in steps if step['record_kind'] == 'repair_project'), None)
        if not project:
            if work in {'event', 'repair'}:
                field = EVENT_LINK if work == 'event' else portal.REPAIR_MANAGEMENT_REPAIR_LINK_FIELD_NAME
                if self._linked_ids('repair_project', field, primary['record_id'], limit=2):
                    raise AssistantError('原记录已新增维修关联，请重新核对。', 409)
            return
        event = next((step for step in steps if step['record_kind'] == 'event'), None)
        if event and self._linked_ids('repair_project', EVENT_LINK, event['record_id'], limit=2) != [project['record_id']]:
            raise AssistantError('事件与维修项目的唯一关联已变化，已暂停同步。', 409)
        notice = next((step for step in steps if step['record_kind'] == 'repair'), None)
        actual = set(self._linked_ids('repair', portal.REPAIR_TARGET_SUMMARY_ID_FIELD_NAME, project['record_id'], limit=2))
        if notice:
            owners = self._linked_ids('repair_project', portal.REPAIR_MANAGEMENT_REPAIR_LINK_FIELD_NAME, notice['record_id'], limit=2)
            if actual - {notice['record_id']} or set(owners) - {project['record_id']} or not (actual or owners):
                raise AssistantError('检修通告与维修项目的唯一关联已变化，已暂停同步。', 409)
        elif actual:
            raise AssistantError('维修项目已关联检修通告，请重新核对。', 409)
        followups = {step['record_id'] for step in steps if step['record_kind'] == 'repair_followup'}
        if set(self._linked_ids('repair_followup', portal.REPAIR_FOLLOWUP_PARENT_ID_FIELD_NAME, project['record_id'])) != followups:
            raise AssistantError('维修跟进记录集合已变化，请核对原同步任务。', 409)

    def _validate_linked_changes(self, groups, steps):
        for group, step in zip(groups[1:], steps[1:]):
            patch = step['fields'] | step.get('derived_times', {})
            if patch:
                self._validate_time_order(step['record_kind'], group['raw']['fields'], patch, source=step['snapshot_kind'] == 'source')

    def _check_step(self, session, operation, step, remote):
        row = super()._check_step(session, operation, step, remote)
        patch = step['fields'] | step.get('derived_times', {})
        if patch:
            try:
                self._validate_time_order(step['record_kind'], row['fields'], patch, source=step['snapshot_kind'] == 'source')
            except AssistantError as exc:
                raise AssistantError(str(exc), 409) from exc
        return row

    def _refresh_local(self, operation, step, fields):
        if step['record_kind'] in REPAIR_TYPES:
            fields = fields | self.service._repair_logical_record_fields(step['table_id'], fields)
        super()._refresh_local(operation, step, fields)

    def _after_sync(self, operation):
        # Keep source-date ownership receipts aligned with verified corrections so a
        # later delete/start undo can still recognize the dates owned by this notice.
        for step in operation['steps']:
            if step['key'] != 'source_plan':
                continue
            binding = next((item for item in operation['source_bindings'] if item['source_record_id'] == step['record_id']), None)
            if not binding:
                continue
            key = f"{binding['work_type']}:{binding['target_record_id']}:{step['record_id']}"
            for name, namespace, stamp_key in (('实际开始时间', portal.STATE_NS_NOTICE_SOURCE_START, 'started_at_ms'),
                    ('实际结束时间', portal.STATE_NS_NOTICE_SOURCE_END, 'ended_at_ms')):
                if name not in step['fields']:
                    continue
                receipt = self.store.get_document(namespace, key) or {}
                before = ledger_timestamp(self.service, step['before'].get(name))
                after = ledger_timestamp(self.service, step['fields'][name])
                if (not receipt or before is None or after is None or receipt.get(stamp_key) != before
                        or (receipt.get('period') or {}).get('source_record_id') not in (None, step['record_id'])):
                    continue
                if name == '实际结束时间' and ((receipt.get('app_token'), receipt.get('table_id')) !=
                        (step['base_token'], step['table_id']) or ledger_timestamp(self.service, (receipt.get('after') or {}).get(name)) != before):
                    continue
                receipt[stamp_key] = after
                if name == '实际结束时间' and name in (receipt.get('after') or {}):
                    receipt.setdefault('original_ended_at_ms', before)
                    receipt['after'][name] = after
                self.store.put_document(namespace, key, receipt)

    def _verified_receipts(self, work, target, receipts):
        values = self.store.get_document('dingtalk_message_receipts', 'record:' + work + ':' + target) or {}
        if not values:
            return receipts, ''
        labels = {'start': '钉钉开始', 'update': '钉钉更新', 'end': '钉钉结束'}
        verified = {labels[k]: datetime_text(v * 1000, seconds=True) for k, v in values.items() if k in labels}
        return ([r for r in receipts if r['label'] not in verified]
                + [{'label': label, 'at': at, 'verified': True} for label, at in verified.items()],
                verified.get('钉钉开始', ''))

    def _notice_receipts(self, record_id):
        record_id = str(record_id or '').strip()
        return self._notice_receipts_by_target([record_id]).get(record_id, [])

    def _notice_receipts_by_target(self, targets):
        ids = sorted({str(value or '').strip() for value in targets} - {''})
        if not ids or not self.store.db_path.exists():
            return {}
        marks = ','.join('?' for _ in ids)
        actions = {'start': '开始', 'update': '更新', 'end': '结束'}
        grouped = {}
        # The general operation listing is capped. A long-running notice still needs its last update/end.
        with self.store._lock, closing(self.store._connect()) as db:
            self.store._ensure_schema_locked(db)
            rows = db.execute(f"""SELECT target_record_id, operation_type,
                CASE WHEN json_valid(request_json) THEN json_extract(request_json, '$.action') END AS action,
                CASE WHEN json_valid(result_json) AND json_type(result_json, '$.dingtalk_first_sent_at') IN ('integer','real')
                     THEN json_extract(result_json, '$.dingtalk_first_sent_at') END AS ding,
                CASE WHEN json_valid(result_json) AND json_type(result_json, '$.robot_sent_at') IN ('integer','real')
                     THEN json_extract(result_json, '$.robot_sent_at') END AS feishu
                FROM notice_remote_operations WHERE target_record_id IN ({marks}) ORDER BY created_at, updated_at""",
                ids).fetchall()
        for row in rows:
            times = grouped.setdefault(row['target_record_id'], {})
            action = row['action'] or row['operation_type']
            if action not in actions:
                continue
            for channel, stamp in (('钉钉', row['ding']), ('飞书', row['feishu'])):
                if isinstance(stamp, (float, int)) and 0 < stamp <= 4133980800:
                    label = channel + actions[action]
                    times[label] = max(stamp, times.get(label, 0)) if action == 'update' else min(stamp, times.get(label, stamp))
        return {target: [{'label': label, 'at': datetime_text(int(stamp*1000), seconds=True)}
                         for label, stamp in times.items()] for target, times in grouped.items()}

    def _public(self, session, work, groups, normalized, revision, warnings):
        visible_groups = [{**group, 'schema': [field for field in group['schema'] if time_field(field) or field['type'] == 17]}
                          for group in groups]
        data = super()._public(session, work, visible_groups, normalized, revision, warnings)
        try:
            self._write_access(session)
        except AssistantError:
            data.update(editable=False, pending_operation=None)
        if not revision:
            data['editable'] = False
        blocked = {name: reason for group in groups for name, reason in group.get('blocked_mappings', {}).items()}
        for group, raw_group in zip(data['groups'], groups):
            for field in group['fields']:
                field['editable'] = data['editable'] and field['editable']
                name = field['name']
                if field['editable'] and field['type'] in {1, 5}:
                    field['value'] = ledger_timestamp(self.service, raw_group['raw']['fields'].get(name))
                    field['type'] = 5
                field['affects'] = [f"{item['label']} · {destination}" for item in groups[1:]
                                    for mapped in [item.get('mappings', {}).get(name, [])]
                                    for destination in ([mapped] if isinstance(mapped, str) else mapped)] if group['key'] == 'target' else []
                if group['key'] == 'target':
                    field['linked_times'] = [
                        {'label':item['label'], 'field':destination,'record_id':item['record_id'],
                         'value':ledger_timestamp(self.service,item['raw']['fields'].get(destination))}
                        for item in groups[1:] for mapped in [item.get('mappings',{}).get(name,[])]
                        for destination in ([mapped] if isinstance(mapped,str) else mapped)
                        if '计划' not in destination]
                    field['affects'].extend(f"{item['label']} · {item['derived_mappings'][name]}（自动计算）" for item in groups[1:]
                        if name in item.get('derived_mappings', {}))
                if group['key'] == 'target' and name in blocked:
                    field['relation_blocked'] = True
                if group['key'] == 'target' and work == 'repair_followup' and name in self._milestones(work)['end']:
                    field['affects'].extend(other for other in self._milestones(work)['end'] if other != name
                                            and any(f['field_name'] == other for f in raw_group['schema']))
                for attachment in field['attachments']:
                    attachment['url'] = attachment['url'].replace('/api/notice-history/', '/api/notice-timeline/', 1)
                    if re.search(r'\.(?:png|jpe?g|webp|gif|bmp|heic|heif|tiff?)$', attachment['name'], re.I):
                        attachment['preview_url'] = attachment['url'] + '&preview=1'
        record_id = normalized['record_id']
        data['deliveries'] = self._event_receipts({record_id}).get(record_id, []) if work == 'event' else self._notice_receipts(record_id) if work in WORK_TYPE_LABELS else []
        data['deliveries'], _ = self._verified_receipts(work, record_id, data['deliveries'])
        return data
