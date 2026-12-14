"""Shared send-time guard: no write occurs before an explicit unmatched override."""
import hashlib
import json
import secrets
import threading
import time

from .plan_convergence_maintenance import ongoing_records, business_fingerprint, maintenance_notice_draft
from .portal_service import PortalConfirmationRequiredError

NS = 'plan_convergence_send'
CHECKED_NOTICE_TYPES = {'repair', 'change', 'maintenance'}
NOTICE_TYPE_ALIASES = {'设备检修': 'repair', '检修通告': 'repair', '变更通告': 'change',
                       '维保通告': 'maintenance', '维护通告': 'maintenance'}
NOTICE_CONTENT_FIELDS = (
    'notice_type', 'building', 'building_codes', 'specialty', 'title', 'name', 'location',
    'content', 'reason', 'impact', 'progress', 'start_time', 'end_time', 'expected_time',
    'fault_time', 'execution_party', 'level', 'device', 'repair_device', 'repair_fault', 'fault_type', 'repair_mode',
    'discovery', 'symptom', 'solution', 'spare_parts', 'repair_management_record_id',
    'site_photos', 'extra_images', 'ali_confirmation_images', 'manual_binding_choice', 'source_month',
)


class NoticeConvergenceGuard:
    def __init__(self, service, store, get_convergence):
        self.service, self.store, self.get_convergence = service, store, get_convergence
        self.slots = threading.BoundedSemaphore(2)

    def check(self, payload, *, preview=False):
        kind = payload.get('work_type') or NOTICE_TYPE_ALIASES.get(payload.get('notice_type'))
        action = {'upload': 'start', 'upload_replace': 'update'}.get(payload.get('action'), payload.get('action'))
        if kind not in CHECKED_NOTICE_TYPES or action not in {'start', 'update', 'end'}:
            return {'state': 'not_required'} if preview else None
        source = dict(payload)
        if kind == 'maintenance':
            source = maintenance_notice_draft(source)
            # A new Qt draft has no remote ID yet. Only the preflight copy belongs
            # in this check; keep the original out of the ongoing-notice list.
            source.pop('_is_placeholder_record', None)
        elif source.get('text'):
            from .workbench_lite import parse_pasted_notice_to_draft
            _, _, draft = parse_pasted_notice_to_draft(source['text'], fallback_work_type=kind)
            source = {**draft, **{k: v for k, v in source.items() if v not in (None, '')}}
        building = (source.get('building_codes') if kind == 'maintenance' else None) or source.get('building') or source.get('scope')
        original_scopes = set(self.service._building_codes_from_value(building))
        eligible_scopes = original_scopes - {'D', 'E'}
        if original_scopes and not eligible_scopes:
            return {'state': 'not_required'} if preview else None
        scopes = sorted(original_scopes if kind == 'maintenance' else eligible_scopes)
        if kind == 'maintenance':
            source.update(building_codes=scopes)
        source.update(work_type=kind, building='、'.join(code + '楼' if code != '110' else '110站' for code in scopes),
                      record_id=source.get('target_record_id') or source.get('record_id') or 'preview',
                      title=source.get('title') or source.get('name') or '', status='开始' if action == 'start' else '更新')
        # Even an end notice is still an unsent draft at this guard.
        source['_has_unuploaded_changes'] = True
        record = ongoing_records([source], work_type=kind)[0]
        owner = str(payload.get('_auth_open_id') or 'qt-local')
        fingerprint = [owner, action, business_fingerprint(record), source.get('text', ''),
                       source.get('source_record_id', ''), source.get('target_record_id', ''),
                       {key: payload.get(key) for key in NOTICE_CONTENT_FIELDS}]
        digest = hashlib.sha256(json.dumps(fingerprint, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        ticket = str(payload.get('plan_convergence_confirmation') or '')
        approved = self.store.get_document(NS, 'ticket:' + ticket) if len(ticket) == 48 else None
        if not preview and approved and approved.get('fingerprint') == digest and approved.get('expires', 0) > time.time():
            return
        cached = self.store.get_document(NS, digest)
        if cached and time.time() - cached['at'] < 120 and cached.get('matched'):
            return {'state': 'matched'} if preview else None
        if not preview and cached and cached.get('preview_reason') and time.time() - cached['at'] < 30:
            self._require_confirmation(digest, record, scopes, cached['preview_reason'])
        matched, reason = False, ''
        cache_preview_failure = preview
        if not scopes:
            reason = '楼栋无法确定，尚未完成计划收敛匹配。'
        elif not self.slots.acquire(timeout=.1):
            reason = '计划收敛核对繁忙，尚未取得匹配结果。'
            cache_preview_failure = False
        else:
            try:
                stat_key = 'maintenance_notices' if kind == 'maintenance' else kind
                result = self.get_convergence()._check_records([record], stat_key, seconds=8, refresh=False)['records'][0]
                matched = bool(result['hits']) and not result.get('check_error') and result.get('check_status') in (None, 'ready')
                reason = '' if matched else result.get('check_error') or '未匹配到有效的计划收敛。'
            except Exception:
                reason = '计划收敛核对未完成，请检查 VPN 和智航登录；不能判断为已匹配。'
            finally:
                self.slots.release()
        if matched or not preview or cache_preview_failure:
            result = {'at': time.time(), 'matched': matched}
            if cache_preview_failure and reason:
                result['preview_reason'] = reason
            self.store.put_document(NS, digest, result)
        if preview:
            return {'state': 'matched' if matched else 'unmatched', 'reason': reason}
        if matched:
            return
        self._require_confirmation(digest, record, scopes, reason)

    def _require_confirmation(self, digest, record, scopes, reason):
        ticket = secrets.token_hex(24)
        self.store.put_document(NS, 'ticket:' + ticket, {'fingerprint': digest, 'expires': time.time() + 900})
        raise PortalConfirmationRequiredError(reason + '请再次确认是否仍要发送本条通告。当前尚未发送。',
            details={'kind': 'plan_convergence_unmatched', 'confirmation': ticket, 'notice_name': record['name'],
                     'scopes': scopes, 'reason': reason})
