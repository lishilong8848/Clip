# -*- coding: utf-8 -*-
from __future__ import annotations

import copy
import datetime as dt
import hashlib
import hmac
import json
import logging
import re
import secrets
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from upload_event_module.config import config
from upload_event_module.utils import get_data_file_path

from .portal_service import (
    BUILDING_OPEN_ID_MAP,
    BUILDING_SCOPE_CODES,
    LI_SHILONG_OPEN_ID,
    SCOPE_OPTIONS,
    MaintenancePortalService,
    PortalError,
)
from .state_store import DEFAULT_STATE_DB_NAME, LanPortalStateStore
from .cabinet_guest import GUEST_SCOPES, GUEST_SESSION_PREFIX, is_cabinet_guest
from .feishu_identity import TARGET_APP_ID
from .account_policy import (
    MODULE_IDS,
    default_modules,
    categorize_position,
    account_allowed,
    account_in_scope,
    level_rank,
    resolve_access_change,
)


AUTH_COOKIE_NAME = "lan_portal_session"
AUTH_RETRY_COOKIE_NAME = "lan_portal_auth_retry"
AUTH_SESSION_TTL_SECONDS = 12 * 60 * 60
AUTH_STATE_TTL_SECONDS = 10 * 60
AUTH_MAX_PENDING_STATES = 200
AUTH_MAX_SESSIONS = 500
PERMISSION_REQUEST_TTL_SECONDS = 15 * 60
PERMISSION_REVIEW_TTL_SECONDS = 30 * 24 * 60 * 60
PERMISSION_REQUEST_MAX_ATTEMPTS = 5
FEISHU_AUTH_INDEX_URL = "https://accounts.feishu.cn/open-apis/authen/v1/authorize"
OAUTH_STATE_PREFIX = "oauth3_"
REQUIRED_ADMIN_USERS = {
    LI_SHILONG_OPEN_ID: "李世龙",
}
STATION_DUTY_OPEN_ID = BUILDING_OPEN_ID_MAP["110"]
STATION_DUTY_ACCOUNT_NAME = "110站值班账号"
STATION_DUTY_ACCOUNT_NUMBER = "91038"


TOPIC_EXECUTION = ContextVar('lighthouse_topic_execution', default=None)
_ACCOUNT_READ = ContextVar('account_listing_read', default=None)
_REQUEST_PROFILE = ContextVar('portal_read_request_profile', default=None)


@contextmanager
def request_profile_read(auth):
    # Only a single ordinary GET may reuse its own first principal's profile.
    # Clearing also retires the snapshot for copied contexts in background tasks.
    state = {'auth': auth}
    token = _REQUEST_PROFILE.set(state)
    try:
        yield
    finally:
        state.clear()
        _REQUEST_PROFILE.reset(token)
TOPIC_NAMESPACE = 'lighthouse_topics'
TOPIC_GRANTS = 'lighthouse_topic_grants'


def topic_capability(operation, fallback_scopes=()):
    import re
    from .module_access import required_modules
    body, params = operation.get('body') or {}, operation.get('params') or {}
    method = operation.get('method') or str(operation.get('api_id') or '').partition(' ')[0]
    path = operation.get('path') or str(operation.get('api_id') or '').partition(' ')[2]
    work_type = body.get('work_type') or params.get('work_type') or ''
    modules = required_modules(path, work_type)
    # Personal records, account grants and free-form cloud messages are never delegated.
    from .module_access import SYSTEM_MODULES
    forbidden = SYSTEM_MODULES | {'accounts', 'assistant', 'signatures', 'knowledge', 'documents',
                                 'handover', 'work_handover', 'links', 'life_guide'}
    if len(modules) != 1 or modules & forbidden or '{' in path:
        raise PortalError('该操作不支持话题权限委派，请由有权限的本人办理。')
    if 'learning' in modules and (method != 'GET' or path != '/api/learning/profile'
            or not params.get('scope') or set(params) - {'scope', 'from', 'to', 'period', 'view'}
            or 'view' in params and params['view'] != 'participation' or body or operation.get('files')):
        raise PortalError('话题仅可借权读取明确楼栋的学练汇总，不可读取或操作个人题目。')
    if method not in {'GET', 'HEAD'} and path not in {'/api/workbench-actions', '/api/ongoing-items/delete'}:
        raise PortalError('该异步业务尚无执行阶段委派复核，仅允许按本人原有权限办理。')
    raw = body.get('scope') or params.get('scope') or body.get('scopes') or params.get('scopes') or list(fallback_scopes)
    scopes = set(raw if isinstance(raw, list) else [raw])
    if 'ALL' in scopes:
        scopes.update(BUILDING_SCOPE_CODES)
    if 'CAMPUS' in scopes:
        scopes.update('ABCDE')
    scopes -= {'ALL', 'CAMPUS'}
    if not scopes or scopes - set(BUILDING_SCOPE_CODES):
        raise PortalError('话题委派必须绑定明确的业务楼栋。')
    action = 'read' if operation.get('read_only', method == 'GET') else 'delete' if method == 'DELETE' or re.search(r'/(?:delete|remove)(?:/|$)', path) or str(body.get('action', '')).startswith(('delete', 'remove')) else 'create' if method == 'POST' else 'update'
    resource = hashlib.sha256(json.dumps({k: operation.get(k) for k in ('api_id', 'method', 'path', 'params', 'body', 'files')}, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    return {'module': next(iter(modules)), 'scopes': sorted(scopes), 'action': action, 'method': method,
            'path': path, 'resource': resource,
            'binding': {key: body[key] for key in ('scope', 'work_type', 'action', 'source_record_id', 'target_record_id', 'active_item_id', 'manual_id') if body.get(key) not in (None, '')},
            'admin': bool(re.search(r'/(?:admin|settings|rules)(?:/|$)', path) or str(params.get('admin', '')) == '1')}


def topic_capable(profile, capability):
    from .module_access import NOTICE_MODULES
    scopes = set(profile.get('scopes', profile.get('scope_rules', [])))
    if 'ALL' in scopes:
        scopes.update(BUILDING_SCOPE_CODES)
    if 'CAMPUS' in scopes:
        scopes.update('ABCDE')
    if 'legacy' in capability:
        access = capability['legacy']
        return (set(access.get('scopes') or []) <= scopes and set(access.get('modules') or []) <= set(profile.get('modules', []))
                and (not access.get('is_admin') or profile.get('role') == 'admin' or profile.get('is_admin')))
    return (capability['module'] in profile.get('modules', []) and set(capability['scopes']) <= scopes
            and (capability['action'] != 'delete' or capability['module'] in NOTICE_MODULES or profile.get('can_delete_business', False))
            and (capability['module'] != 'learning' or profile.get('role') == 'admin' or profile.get('category') == 'duty' and set(capability['scopes']) == {profile.get('home_scope')})
            and (not capability.get('admin') or profile.get('role') == 'admin'))


def topic_access_allowed(access, actor):
    profiles = actor.get('_topic_capabilities') or [actor]
    capabilities = access.get('capabilities')
    if capabilities is None:
        capabilities = [{'legacy': {k: access.get(k) for k in ('scopes', 'modules', 'is_admin')},
                         **({'source_owner': access['source_owner']} if access.get('source_owner') else {})}]
    return (not access.get('source_owner') or access['source_owner'] == actor['id']) and all(
        (not cap.get('source_owner') or cap['source_owner'] == actor['id']) and (cap.get('shared_business_read') is True or any(topic_capable(profile, cap) for profile in profiles))
        for cap in capabilities)


def topic_execution(auth, session):
    value = TOPIC_EXECUTION.get()
    if not isinstance(value, TopicExecution) or value.registry.auth is not auth:
        return None
    identity = (session.get('user') or {}).get('open_id') if isinstance(session, dict) else None
    if identity != value.operator:
        raise PortalError('话题委派与实际操作人不一致。')
    value.validate()
    return value


class TopicDelegations:
    """Portal-owned evidence and operation-bound grants; never account grants."""

    def __init__(self, auth, store):
        self.auth, self.store = auth, store
        self.lock = getattr(auth, '_lock', threading.RLock())

    @staticmethod
    def key(topic):
        return hashlib.sha256(topic.encode()).hexdigest()

    def register(self, topic, actor, message):
        import re
        app, chat, root = (str(message.get(key) or '') for key in ('app_id', 'chat_id', 'root_id'))
        expected = chat + ':' + root + ':app:' + hashlib.sha256(app.encode()).hexdigest()[:16]
        if (message.get('chat_type') != 'group' or message.get('kind') or not app
                or not re.fullmatch(r'oc_[A-Za-z0-9]+', chat) or not re.fullmatch(r'om_[A-Za-z0-9]+', root)
                or not re.fullmatch(r'om_[A-Za-z0-9]+', str(message.get('message_id') or ''))
                or not re.fullmatch(r'ou_[A-Za-z0-9]+', str(message.get('sender_id') or ''))
                or topic != expected or actor.get('channel') != 'feishu:' + chat):
            return False
        if not self.profile(actor['id'], shared_query=True):
            raise PortalError('当前话题参与人的账号已停用或权限已撤销。')
        with self.lock:
            record = self.store.get_document(TOPIC_NAMESPACE, self.key(topic)) or {'id': topic, 'people': {}}
            people = record.setdefault('people', {})
            if actor['id'] not in people and len(people) >= 300:
                raise PortalError('话题参与人数超出限制。')
            people[actor['id']] = {'message_id': message['message_id'], 'sender_id': message['sender_id'], 'at': time.time(),
                                  'source': message.get('_evidence_kind', 'message'), 'interaction': message.get('_evidence_event', '')}
            self.store.put_document(TOPIC_NAMESPACE, self.key(topic), record)
        return True

    def profile(self, identity, *, shared_query=False):
        if self.auth._open_id_explicitly_disabled(identity):
            return None
        person = self.auth.directory_person(identity)
        if person and (person.get('inactive') or not person.get('selectable')):
            return None
        profile = self.auth.account_profile(identity)
        if not shared_query and 'assistant' not in profile.get('modules', []):
            return None
        scopes = set(profile.get('scope_rules', []))
        if 'ALL' in scopes:
            scopes.update(BUILDING_SCOPE_CODES)
        if 'CAMPUS' in scopes:
            scopes.update('ABCDE')
        return {**profile, 'id': identity, 'scopes': sorted(scopes & set(BUILDING_SCOPE_CODES))}

    def evidence(self, topic, operator):
        record = self.store.get_document(TOPIC_NAMESPACE, self.key(topic)) or {}
        evidence = record.get('people', {}) if record.get('id') == topic else {}
        if operator not in evidence or not self.profile(operator, shared_query=True):
            raise PortalError('当前操作人不是有效的话题参与人。')
        return evidence

    def participants(self, topic, operator):
        evidence = self.evidence(topic, operator)
        return [profile for identity in evidence if (profile := self.profile(identity))]

    def enrich(self, actor, topic):
        profiles = self.participants(topic, actor['id'])
        scopes = list(actor.get('_personal_scopes', actor['scopes']))
        modules = list(actor.get('_personal_modules', actor.get('modules', [])))
        # These are discovery hints, not a Cartesian-product authorization grant.
        return {**actor, '_personal_scopes': scopes, '_personal_modules': modules,
                '_topic_capabilities': profiles,
                'scopes': sorted(set(scopes).union(*(set(p['scopes']) for p in profiles))),
                'modules': sorted(set(modules).union(*(set(p['modules']) for p in profiles)))}

    def issue(self, topic, operator, capability):
        if not self.profile(operator):
            raise PortalError('当前账号仅可共享查询，未获授话题业务操作权限。')
        profiles = self.participants(topic, operator)
        eligible = [p['id'] for p in profiles if topic_capable(p, capability)]
        if not eligible:
            raise PortalError('话题内没有一位当前有效人员具备该动作、模块、楼栋及资源的完整权限。')
        identity = secrets.token_hex(24)
        grant = {'id': identity, 'topic': topic, 'operator': operator, 'capability': copy.deepcopy(capability),
                 'eligible': eligible, 'at': time.time()}
        self.store.put_document(TOPIC_GRANTS, identity, grant)
        return TopicExecution(self, grant)

    def resume(self, identity, operator):
        grant = self.store.get_document(TOPIC_GRANTS, identity)
        if not grant or grant.get('operator') != operator:
            raise PortalError('原话题委派不存在或不属于实际操作人。')
        value = TopicExecution(self, grant)
        value.validate()
        return value


class TopicExecution:
    """Only an in-process object can activate delegation in business guards."""

    def __init__(self, registry, grant):
        self.registry, self.grant = registry, copy.deepcopy(grant)
        self.operator = grant['operator']

    def validate(self):
        if not self.registry.profile(self.operator):
            raise PortalError('当前操作人的话题业务权限已撤销。')
        evidence = self.registry.evidence(self.grant['topic'], self.operator)
        sponsor = next((p for identity in self.grant['eligible'] if identity in evidence
                        and (p := self.registry.profile(identity)) and topic_capable(p, self.grant['capability'])), None)
        if not sponsor:
            raise PortalError('话题委派权限已撤销或人员已离职，未执行后续业务。')
        return sponsor

    @property
    def scopes(self):
        self.validate()
        return list(self.grant['capability']['scopes'])

    @property
    def modules(self):
        self.validate()
        return [self.grant['capability']['module']]

    def audit(self, phase, *, operation_id=''):
        sponsor = self.validate()
        self.registry.store.put_document('lighthouse_topic_audit', self.grant['id'] + ':' + phase,
            {'operator': self.operator, 'authorized_by': sponsor['id'], 'topic': self.grant['topic'],
             'capability': self.grant['capability'], 'operation_id': operation_id, 'phase': phase, 'at': time.time()})

    def matches(self, method, path):
        from urllib.parse import unquote
        cap = self.grant['capability']
        return cap['method'] == method and cap['path'] == unquote(path)

    def matches_operation(self, operation):
        resource = hashlib.sha256(json.dumps({k: operation.get(k) for k in ('api_id', 'method', 'path', 'params', 'body', 'files')}, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        return self.matches(operation.get('method'), operation.get('path')) and hmac.compare_digest(resource, self.grant['capability']['resource'])

    def check_job(self, payload):
        self.validate()
        binding = self.grant['capability'].get('binding') or {}
        if (self.grant['capability']['path'] != '/api/workbench-actions'
                or payload.get('_auth_open_id') != self.operator
                or any(payload.get(key) != value for key, value in binding.items())):
            raise PortalError('排队业务与原话题授权的资源不一致。')


class PortalAuthStateError(PortalError):
    def __init__(self, message: str, *, next_path: str = "/") -> None:
        super().__init__(message)
        self.next_path = str(next_path or "/")


class PortalAuthUnavailableError(PortalError):
    status = 503
    status_code = 503


class _LazyTokenManager:
    def __init__(self) -> None:
        self._manager: Any = None
        self._lock = threading.RLock()

    def _load(self) -> Any:
        manager = self._manager
        if manager is not None:
            return manager
        with self._lock:
            manager = self._manager
            if manager is None:
                from upload_event_module.services.feishu_token_manager import (
                    token_manager as loaded_manager,
                )

                manager = loaded_manager
                self._manager = manager
            return manager

    def __getattr__(self, name: str) -> Any:
        return getattr(self._load(), name)


token_manager = _LazyTokenManager()


class PortalAuthManager:
    """Feishu OAuth session and local scope authorization for the LAN portal."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._sessions: dict[str, dict[str, Any]] = {}
        self._states: dict[str, dict[str, Any]] = {}
        self._last_persistent_cleanup = 0.0
        self._permissions_cache: dict[str, Any] | None = None
        self._permissions_cache_until = 0.0
        self._identity_reads = threading.local()
        self._cleanup_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="PortalAuthCleanup")
        self._permission_path = Path(get_data_file_path("lan_portal_auth.json"))
        self._permission_path.parent.mkdir(parents=True, exist_ok=True)
        self._state_store = LanPortalStateStore(
            self._permission_path.parent / DEFAULT_STATE_DB_NAME
        )

    @staticmethod
    def configured() -> bool:
        if callable(getattr(config, 'refresh_credentials', None)) or callable(getattr(config, 'load', None)):
            try:
                token_manager._credentials()
            except Exception:
                return False
        return bool(str(config.app_id or "").strip() and str(config.app_secret or "").strip())

    @staticmethod
    def cookie_header(session_id: str) -> str:
        return (
            f"{AUTH_COOKIE_NAME}={session_id}; Path=/; "
            f"Max-Age={AUTH_SESSION_TTL_SECONDS}; HttpOnly; SameSite=Lax"
        )

    @staticmethod
    def clear_cookie_header() -> str:
        return f"{AUTH_COOKIE_NAME}=; Path=/; Max-Age=0; HttpOnly; SameSite=Lax"

    @staticmethod
    def auth_retry_cookie_header(*, active: bool) -> str:
        if active:
            return (
                f"{AUTH_RETRY_COOKIE_NAME}=1; Path=/; Max-Age=120; "
                "HttpOnly; SameSite=Lax"
            )
        return (
            f"{AUTH_RETRY_COOKIE_NAME}=; Path=/; Max-Age=0; "
            "HttpOnly; SameSite=Lax"
        )

    @staticmethod
    def _secret_hash(value: str) -> str:
        return hashlib.sha256(str(value or "").encode("utf-8")).hexdigest()

    @staticmethod
    def _normalize_next_path(next_path: str) -> str:
        text = str(next_path or "/").strip()
        for _ in range(5):
            if (not text.startswith("/") or text.startswith("//") or "\\" in text
                    or any(ord(char) < 32 or ord(char) == 127 for char in text)):
                return "/"
            try:
                parts = urlsplit(text)
            except ValueError:
                return "/"
            path = parts.path or "/"
            if parts.netloc or parts.scheme or path.startswith("/api/"):
                return "/"
            pairs = parse_qsl(parts.query, keep_blank_values=True)
            query = dict(pairs)
            # Any login tab returns to the original page, not back into the login entry.
            if path == "/" and query.get("login") in {"password", "feishu", "guest"} and query.get("next"):
                text = query["next"].strip()
                continue
            query_text = urlencode([(key, value) for key, value in pairs if key not in {"code", "state"}
                                    and not (path == "/" and key in {"login", "auth_notice"})])
            return urlunsplit(("", "", path, query_text, parts.fragment)) or "/"
        return "/"

    @staticmethod
    def normalize_scope(scope: Any) -> str:
        return MaintenancePortalService._normalize_scope(scope)

    @staticmethod
    def scope_label(scope: Any) -> str:
        return MaintenancePortalService._scope_label(scope)

    def _admin_scopes(self) -> list[str]:
        return ["ALL", "CAMPUS", *BUILDING_SCOPE_CODES]

    def _default_permissions(self) -> dict[str, Any]:
        users: dict[str, dict[str, Any]] = {}
        return {
            "version": 2,
            "updated_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "default_scopes": [],
            "users": users,
        }

    def ensure_station_duty_account(self) -> None:
        """Install the confirmed 110 station account grant once at portal startup."""
        if self.current_feishu_app_id() != TARGET_APP_ID:
            return
        with self._lock:
            payload = self._load_permissions_locked()
            users = payload["users"]
            if STATION_DUTY_OPEN_ID in users or self._identity_quarantined(STATION_DUTY_OPEN_ID):
                return
            users[STATION_DUTY_OPEN_ID] = {
                "name": STATION_DUTY_ACCOUNT_NAME, "role": "building", "scopes": ["110"], "enabled": True,
            }
            payload["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            self._save_permissions_locked(payload)

    def _ensure_required_admins_locked(self, payload: dict[str, Any]) -> dict[str, Any]:
        if payload.get("version", 1) < 2 and not self._state_store.get_document("account_management", "permissions_before_levels"):
            self._state_store.put_document("account_management", "permissions_before_levels", payload)
        users = payload.get("users")
        if not isinstance(users, dict):
            users = {}
            payload["users"] = users
        # Startup migration owns grants; loading must not recreate or elevate them.
        return payload

    def _load_permissions_locked(self) -> dict[str, Any]:
        if self._permissions_cache is not None and time.monotonic() < self._permissions_cache_until:
            return copy.deepcopy(self._permissions_cache)
        stored = self._state_store.get_auth_permissions()
        if isinstance(stored, dict):
            payload = stored
        elif not self._permission_path.exists():
            payload = self._default_permissions()
            self._save_permissions_locked(payload)
            return payload
        else:
            try:
                with self._permission_path.open("r", encoding="utf-8") as fp:
                    payload = json.load(fp)
                if not isinstance(payload, dict):
                    raise ValueError("payload is not object")
                self._save_permissions_locked(payload)
            except Exception:
                payload = self._default_permissions()
                self._save_permissions_locked(payload)
                return payload
        users = payload.get("users")
        if not isinstance(users, dict):
            payload["users"] = {}
        default_scopes = payload.get("default_scopes")
        if not isinstance(default_scopes, list):
            payload["default_scopes"] = []
        payload = self._ensure_required_admins_locked(payload)
        self._permissions_cache = copy.deepcopy(payload)
        self._permissions_cache_until = time.monotonic() + 5.0
        return payload

    def _save_permissions_locked(self, payload: dict[str, Any]) -> None:
        self._state_store.put_auth_permissions(payload)
        self._permissions_cache = copy.deepcopy(payload)
        self._permissions_cache_until = time.monotonic() + 5.0

    def _permission_user(self, open_id: str) -> dict[str, Any]:
        read = self._account_read_state()
        if read is not None:
            return copy.deepcopy(read['permissions'].get('users', {}).get(open_id) or {})
        with self._lock:
            if self._permissions_cache is None or time.monotonic() >= self._permissions_cache_until:
                self._load_permissions_locked()
            return copy.deepcopy((self._permissions_cache.get("users") or {}).get(open_id) or {})

    def _backup_corrupt_permissions_locked(self) -> None:
        if not self._permission_path.exists():
            return
        stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S_%f")
        backup_path = self._permission_path.with_name(
            f"{self._permission_path.stem}.bad.{stamp}{self._permission_path.suffix}"
        )
        try:
            self._permission_path.replace(backup_path)
        except Exception:
            return

    @staticmethod
    def _trim_by_expiry_locked(mapping: dict[str, dict[str, Any]], max_size: int) -> None:
        if len(mapping) <= max_size:
            return
        ordered = sorted(
            mapping.items(),
            key=lambda item: float((item[1] or {}).get("expires_at") or 0),
        )
        for key, _payload in ordered[: len(mapping) - max_size]:
            mapping.pop(key, None)

    def _cleanup_expired_locked(self, now: float | None = None) -> None:
        now = time.time() if now is None else float(now)
        for session_id, session in list(self._sessions.items()):
            if now > float((session or {}).get("expires_at") or 0):
                self._sessions.pop(session_id, None)
        for state, payload in list(self._states.items()):
            if now > float((payload or {}).get("expires_at") or 0):
                self._states.pop(state, None)
        self._trim_by_expiry_locked(self._sessions, AUTH_MAX_SESSIONS)
        self._trim_by_expiry_locked(self._states, AUTH_MAX_PENDING_STATES)
        if now - float(self._last_persistent_cleanup or 0) >= 60:
            self._last_persistent_cleanup = now
            try:
                self._cleanup_executor.submit(
                    self._state_store.cleanup_auth_runtime,
                    now=now,
                    max_states=AUTH_MAX_PENDING_STATES,
                    max_sessions=AUTH_MAX_SESSIONS,
                )
            except RuntimeError:
                pass

    def shutdown(self) -> None:
        self._cleanup_executor.shutdown(wait=False, cancel_futures=True)

    def _scopes_from_raw(self, raw_scopes: Any) -> list[str]:
        scopes = raw_scopes if isinstance(raw_scopes, list) else []
        normalized: list[str] = []
        for raw in scopes:
            scope = self.normalize_scope(raw)
            if scope == "ALL":
                normalized = self._admin_scopes()
                break
            if scope not in normalized:
                normalized.append(scope)
        valid = {"ALL", "CAMPUS", *BUILDING_SCOPE_CODES}
        return [scope for scope in normalized if scope in valid]

    def _permission_request_scopes_from_raw(self, raw_scopes: Any) -> list[str]:
        scopes = raw_scopes if isinstance(raw_scopes, list) else []
        normalized: list[str] = []
        valid = {"CAMPUS", *BUILDING_SCOPE_CODES}
        for raw in scopes:
            scope = self.normalize_scope(raw)
            if scope == "ALL":
                continue
            if scope in valid and scope not in normalized:
                normalized.append(scope)
        return normalized

    @staticmethod
    def _has_full_scope_access(scopes: list[str]) -> bool:
        required = {"CAMPUS", *BUILDING_SCOPE_CODES}
        return required.issubset(set(scopes))

    def scopes_for_open_id(self, open_id: str) -> list[str]:
        open_id = str(open_id or "").strip()
        if not open_id:
            return []
        profile = self.account_profile(open_id)
        return list(profile.get("scope_rules") or []) if profile.get("enabled") else []

    def role_for_open_id(self, open_id: str) -> str:
        open_id = str(open_id or "").strip()
        if not open_id:
            return "building"
        profile = self.account_profile(open_id)
        return (profile.get("role") or "building") if profile.get("enabled") else "building"

    def _account_read_state(self):
        read = _ACCOUNT_READ.get()
        return read if read is not None and read['auth'] is self else None

    @contextmanager
    def account_listing_read(self, snapshot=None):
        # Only list rendering reuses these reads; mutation/session checks stay live.
        if snapshot is None:
            read = self._account_read_state()
            if read is not None:
                yield read["permissions"]
                return
            provider = getattr(self, "_account_directory_provider", None)
            snapshot = provider() if provider else {}
        with self._lock:
            permissions = self._load_permissions_locked()
        with closing(sqlite3.connect(self._state_store.db_path.absolute().as_uri() + '?mode=ro',
                                     uri=True, timeout=1.0)) as connection:
            token = _ACCOUNT_READ.set({'auth': self, 'snapshot': snapshot,
                'app_id': self.current_feishu_app_id(), 'permissions': permissions,
                'connection': connection, 'profiles': {}, 'quarantined': {}})
            try:
                yield permissions
            finally:
                _ACCOUNT_READ.reset(token)

    def _session_profile(self, open_id: str) -> dict[str, Any]:
        state = _REQUEST_PROFILE.get()
        if state and state.get('auth') is self:
            previous = state.get('snapshot')
            if previous and previous[0] == open_id:
                state.pop('snapshot')
        return self.account_profile(open_id)

    def account_profile(self, open_id: str) -> dict[str, Any]:
        identity = str(open_id or '').strip()
        from .assistant_shared_read import SHARED_READ
        shared = SHARED_READ.get()
        if shared is not None and shared.active and shared.auth is self and shared.operator == identity:
            return shared.profile(self._account_profile(identity))
        read = self._account_read_state()
        if read is None:
            state = _REQUEST_PROFILE.get()
            if state and state.get('auth') is self and identity:
                now = time.monotonic()
                cached = state.get('snapshot')
                if cached and cached[0] == identity and now < cached[2]:
                    return copy.deepcopy(cached[1])
                profile = self._account_profile(identity)
                if state.get('auth') is self and (not cached or cached[0] == identity):
                    state['snapshot'] = (identity, copy.deepcopy(profile), now + 1)
                return profile
            return self._account_profile(identity)
        if identity not in read['profiles']:
            read['profiles'][identity] = self._account_profile(identity)
        return copy.deepcopy(read['profiles'][identity])

    def _account_profile(self, open_id: str) -> dict[str, Any]:
        """Derive management authority from trusted identity, HR and saved grants.

        ``access_version == 1`` marks an explicitly configured permission record
        whose ``level``/``category``/``modules``/``scopes`` take priority over the
        HR-derived defaults. Legacy records (without the marker) keep deriving from
        the trusted HR identity so historical raw roles / admin / dirty scopes can
        never grant new authority by themselves.
        """
        open_id = str(open_id or "").strip()
        cfg = self._permission_user(open_id)
        fixed_superuser = open_id == LI_SHILONG_OPEN_ID
        overridden = bool(cfg) and cfg.get("access_version") == 1 and not fixed_superuser
        duty = next((code for code, oid in BUILDING_OPEN_ID_MAP.items() if oid == open_id), "")
        person = {} if duty else self.directory_person(open_id)
        homes = [code for code in person.get("scopes", []) if code in BUILDING_SCOPE_CODES]
        home = duty or (homes[0] if len(homes) == 1 else "")
        category = "duty" if duty else categorize_position(person.get("position"))
        if category == "other":
            category = categorize_position(" ".join(person.get("assignments") or []))
        enabled = bool(cfg) and (fixed_superuser or cfg.get("enabled") is not False) and not self.directory_block_reason(open_id)

        level = "L4"
        if fixed_superuser:
            level = 'L0'
        elif overridden and str(cfg.get("level") or "").strip() in {"L0", "L1", "L2", "L3", "L4"}:
            level = str(cfg.get("level")).strip()
        elif duty == "H" and cfg.get("role") == "admin":
            level = "L1"
        elif home == "H" and category == "manager":
            level = "L1"
        elif home == "H" and category == "engineer":
            level = "L2"
        elif home and category == "supervisor":
            level = "L3"

        if overridden and str(cfg.get("category") or "").strip():
            category = str(cfg.get("category")).strip()

        # Scope rules: L0/L1/H duty are effectively full-ALL; manual override wins
        # for L2-L4; legacy records always follow HR home.
        if overridden and isinstance(cfg.get("scopes"), list):
            scope_rules = self._scopes_from_raw(cfg.get("scopes"))
        elif level in {"L0", "L1"}:
            scope_rules = self._admin_scopes()
        else:
            scope_rules = [home] if home else []

        # Modules: L0/L1 are effectively ALL modules; an explicit override
        # (``access_version == 1``) wins; already-materialized legacy modules
        # (``module_access_version == 1``) are honoured; unknown or disabled
        # identities never receive functionality derived from level defaults.
        if not enabled:
            # Disabled / blocked identity fails closed: no module grants at all.
            modules = []
        elif fixed_superuser:
            modules = list(default_modules('L0'))
        elif overridden and isinstance(cfg.get("modules"), list):
            # Empty is a valid explicit full revocation and must NOT fall back to
            # the level defaults. Only a genuinely absent module field would keep
            # deriving from the level defaults.
            modules = [str(module) for module in cfg.get("modules") if str(module) in MODULE_IDS]
        elif cfg.get("module_access_version") == 1 and isinstance(cfg.get("modules"), list):
            # Materialized in an earlier directory sync / migration. Empty set is
            # preserved as an explicit full revocation.
            modules = [str(module) for module in cfg.get("modules") if str(module) in MODULE_IDS]
        elif bool(person) or bool(duty) or open_id in REQUIRED_ADMIN_USERS:
            # Valid, currently-known, enabled identity: default to the level's
            # capability.
            modules = list(default_modules(level))
        else:
            # Unknown identity: never grant default modules.
            modules = []

        inspection_home_only = bool(cfg.get('inspection_home_only'))
        if enabled and cfg.get('module_grants_version') != 2 and not fixed_superuser:
            from .module_access import expand_legacy_modules
            modules = expand_legacy_modules(modules, level)
            if 'daily_inspection' not in modules and home in {'D', 'E'} and (home in scope_rules or 'ALL' in scope_rules):
                modules.append('daily_inspection')
                inspection_home_only = True
            if 'tool_management' not in modules:
                from .tool_management import ToolManagement, trusted_full_access
                if trusted_full_access(self, open_id, person) or ToolManagement.scrap_approver(person):
                    modules.append('tool_management')
        # 账号管理能力同时取决于账号管理模块是否仍然可用。
        can_manage = enabled and level != "L4" and "accounts" in modules
        role = "admin" if enabled and level in {"L0", "L1"} else "building"
        return {
            "level": level,
            "open_id": open_id,
            "is_fixed_superuser": fixed_superuser,
            "enabled": enabled,
            "feishu_external": bool(cfg.get("feishu_external") and not person and not duty
                                    and open_id not in REQUIRED_ADMIN_USERS),
            "category": category,
            "specialties": person.get("specialties") or [
                specialty for specialty in ("电气", "暖通", "消防", "弱电")
                if specialty in str(person.get("position") or "")
            ],
            "home_scope": home,
            "role": role,
            "modules": modules,
            "inspection_home_only": inspection_home_only,
            "scope_rules": scope_rules,
            "can_manage_accounts": can_manage,
            "can_view_accounts": can_manage and level != "L2",
            "can_delete_business": enabled and level in {"L0", "L1", "L3"},
        }

    def _open_id_explicitly_disabled(self, open_id: str) -> bool:
        open_id = str(open_id or "").strip()
        if not open_id:
            return False
        if self.directory_block_reason(open_id):
            return True
        if open_id == LI_SHILONG_OPEN_ID and self._permission_user(open_id):
            return False
        if self._permission_user(open_id).get("enabled") is False:
            return True
        return False

    @staticmethod
    def current_feishu_app_id() -> str:
        refresher = getattr(config, "refresh_credentials", None)
        if callable(refresher):
            refresher()
        return str(config.app_id or "").strip()

    def canonical_feishu_identity(self, open_id: str, app_id: str) -> str:
        """Validate an already verified OAuth identity without translating it."""
        if app_id != self.current_feishu_app_id() or self._open_id_explicitly_disabled(open_id):
            raise PortalError("当前账号已停用或人员身份待核对，请联系管理员。")
        return open_id

    def current_feishu_open_id(self, identity: str, app_id: str) -> str | None:
        """Read verified current-app recipients without fetching another HR snapshot."""
        if not re.fullmatch(r"ou_[A-Za-z0-9]+", identity) or app_id != self.current_feishu_app_id():
            return None
        if app_id == TARGET_APP_ID and identity in {LI_SHILONG_OPEN_ID, *BUILDING_OPEN_ID_MAP.values()}:
            return identity if self._permission_user(identity) and not self._open_id_explicitly_disabled(identity) else None
        provider = getattr(self, "_account_directory_provider", None)
        snapshot = provider() if provider else {}
        if snapshot.get("schema") != 4 or snapshot.get("app_id") != app_id or time.time() - float(snapshot.get("loaded_at") or 0) >= 300:
            return None
        person = self.directory_person(identity)
        if not person.get("selectable") or person.get("inactive") or self._open_id_explicitly_disabled(identity):
            return None
        return identity if person.get("login_ids") == [identity] else None

    def directory_person(self, open_id: str) -> dict[str, Any]:
        read = self._account_read_state()
        provider = getattr(self, "_account_directory_provider", None)
        snapshot = read['snapshot'] if read is not None else provider() if provider else {}
        app_id = read['app_id'] if read is not None else self.current_feishu_app_id()
        if snapshot.get("schema") != 4 or snapshot.get("app_id") != app_id:
            return {}
        cached = read.get('index', (None, {}, None)) if read is not None else getattr(self, "_account_index_cache", (None, {}, None))
        if cached[0] is not snapshot or len(cached) < 3 or cached[2] != app_id:
            index = {}
            for person in snapshot.get("people", {}).values():
                identities = list(person.get("login_ids", []))
                if not identities and person.get("account_nature", "").upper() != "VNET" and person.get("id"):
                    identities.append("person:" + person["id"])
                for identity in identities:
                    if identity not in index or not person.get("inactive"):
                        previous = index.get(identity)
                        if previous and not previous.get("inactive") and not person.get("inactive") and previous.get("id") != person.get("id"):
                            index[identity] = {**person, "selectable": False, "disabled_reason": "人员账号关联重复，请管理员核对"}
                        else:
                            index[identity] = person
            cached = (snapshot, index, app_id)
            if read is not None:
                read['index'] = cached
            else:
                self._account_index_cache = cached
        return cached[1].get(open_id, {})

    def directory_block_reason(self, open_id: str) -> str:
        if self._identity_quarantined(open_id):
            return "该账号尚未通过当前飞书应用的身份迁移核验"
        # Shared duty accounts and recovery administrators are not personal HR records.
        if open_id in REQUIRED_ADMIN_USERS or open_id in BUILDING_OPEN_ID_MAP.values():
            return ""
        person = self.directory_person(open_id)
        if person and not person.get("selectable"):
            return str(person.get("disabled_reason") or "人员身份待核对")
        provider = getattr(self, "_account_directory_provider", None)
        read = self._account_read_state()
        snapshot = read['snapshot'] if read is not None else provider() if provider else {}
        return snapshot.get("removed_identities", {}).get(open_id, "")

    @contextmanager
    def identity_read_batch(self):
        """Reuse a read-only handle during synchronous checks, never the authorization result."""
        if hasattr(self._identity_reads, 'batch'):
            yield
            return
        batch = self._identity_reads.batch = {}
        try:
            yield
        finally:
            del self._identity_reads.batch
            if 'connection' in batch:
                batch['connection'].close()

    def _identity_quarantined(self, open_id: str) -> bool:
        if not open_id:
            return False
        try:
            from .feishu_identity_migration import is_identity_quarantined
            read = self._account_read_state()
            if read is not None:
                if open_id not in read['quarantined']:
                    read['quarantined'][open_id] = is_identity_quarantined(read['connection'], open_id)
                return read['quarantined'][open_id]
            with self.identity_read_batch():
                batch = self._identity_reads.batch
                if 'connection' not in batch:
                    batch['connection'] = sqlite3.connect(self._state_store.db_path.absolute().as_uri() + "?mode=ro",
                                                         uri=True, timeout=1.0)
                return is_identity_quarantined(batch['connection'], open_id)
        except Exception as exc:
            logging.warning("Identity quarantine verification unavailable: %s", type(exc).__name__)
            raise PortalAuthUnavailableError("身份暂不可验证，请稍后重试。") from None

    def _hr_derived_modules(self, identity: str, person: dict[str, Any]) -> list[str]:
        """Modules a *valid* HR identity is entitled to before any explicit grant.

        This deliberately ignores enabled/disabled store state: it is used when
        materialising the first legacy migration for an identity that has not yet
        been written into the permission store (where ``cfg`` would be empty and
        therefore look "disabled").
        """
        duty_code = next((code for code, oid in BUILDING_OPEN_ID_MAP.items() if oid == identity), "")
        homes = [code for code in person.get("scopes", []) if code in BUILDING_SCOPE_CODES]
        home = duty_code or (homes[0] if len(homes) == 1 else "")
        category = "duty" if duty_code else categorize_position(person.get("position"))
        if category == "other":
            category = categorize_position(" ".join(person.get("assignments") or []))
        level = "L4"
        if identity == LI_SHILONG_OPEN_ID:
            level = "L0"
        elif duty_code == "H":
            level = "L1"
        elif home == "H" and category == "manager":
            level = "L1"
        elif home == "H" and category == "engineer":
            level = "L2"
        elif home and category == "supervisor":
            level = "L3"
        return list(default_modules(level))

    def sync_directory_permissions(self, people, *, on_login=False) -> None:
        from .personnel_password_login import personnel_principal, PasswordLoginError
        with self._lock:
            payload = self._load_permissions_locked()
            users = payload.setdefault("users", {})
            changed = False
            for person in people:
                if not person.get("selectable") or person.get("inactive"):
                    continue
                try:
                    identity = personnel_principal(person)
                except PasswordLoginError:
                    continue
                if identity in REQUIRED_ADMIN_USERS or identity in BUILDING_OPEN_ID_MAP.values():
                    continue
                previous = users.get(identity) or {}
                own = self._scopes_from_raw(person.get("scopes"))
                own = own if len(own) == 1 else []
                manager = own == ["H"] and categorize_position(person.get("position")) == "manager"
                scopes = self._admin_scopes() if manager else own
                # Manually configured access (access_version=1) must survive an
                # HR directory sync: only identity/name/enabled stay HR-managed.
                if previous.get("access_version") == 1:
                    following = {**previous, "name": person["name"], "directory_scopes": scopes}
                elif previous.get("module_access_version") == 1 and isinstance(previous.get("modules"), list):
                    following = {**previous, "name": person["name"],
                                 "role": "admin" if manager else "building",
                                 "enabled": previous.get("enabled") is not False,
                                 "scopes": scopes, "directory_scopes": scopes,
                                 "modules": list(previous["modules"]), "module_access_version": 1}
                else:
                    # First sight of this valid identity: actually persist the
                    # HR-derived modules into the store and mark module_access_version.
                    # Old dirty role/scopes remain non-authoritative (no access_version).
                    derived = self._hr_derived_modules(identity, person)
                    following = {**previous, "name": person["name"],
                                 "role": "admin" if manager else "building",
                                 "enabled": previous.get("enabled") is not False,
                                 "scopes": scopes, "directory_scopes": scopes,
                                 "modules": derived,
                                 "module_access_version": 1,
                                 "denied_scopes": [], "locked": False}
                following.pop("feishu_external", None)
                following.pop("feishu_employee_no", None)
                if previous != following:
                    users[identity] = following
                    changed = True
            if changed:
                if not self._state_store.get_document("account_management", "permissions_before_levels"):
                    self._state_store.put_document("account_management", "permissions_before_levels", self._load_permissions_locked())
                payload["version"] = 2
                payload["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                self._save_permissions_locked(payload)

    def get_permissions_payload(self) -> dict[str, Any]:
        read = self._account_read_state()
        if read is not None:
            return self._permissions_list_payload(read['permissions'])
        with self.account_listing_read() as payload:
            return self._permissions_list_payload(payload)

    def _permissions_list_payload(self, payload) -> dict[str, Any]:
        users = payload.get("users") if isinstance(payload.get("users"), dict) else {}
        user_list = []
        for open_id, user_cfg in users.items():
            if not isinstance(user_cfg, dict):
                continue
            scopes = self.scopes_for_open_id(open_id)
            role = self.role_for_open_id(open_id)
            user_list.append(
                {
                    "open_id": str(open_id or "").strip(),
                    "name": STATION_DUTY_ACCOUNT_NAME if open_id == STATION_DUTY_OPEN_ID else (
                        REQUIRED_ADMIN_USERS.get(open_id) or str(user_cfg.get("name") or "")
                    ),
                    "role": role,
                    "scopes": scopes,
                    "enabled": open_id in REQUIRED_ADMIN_USERS or user_cfg.get("enabled") is not False,
                    "locked": str(open_id or "").strip() in REQUIRED_ADMIN_USERS,
                    "directory_scopes": list(user_cfg.get("directory_scopes") or []),
                    "denied_scopes": list(user_cfg.get("denied_scopes") or []),
                }
            )
        user_list.sort(key=lambda item: (0 if item["locked"] else 1, item["name"], item["open_id"]))
        return {
            "updated_at": str(payload.get("updated_at") or ""),
            "default_scopes": self._scopes_from_raw(payload.get("default_scopes")),
            "scope_options": copy.deepcopy(SCOPE_OPTIONS),
            "users": user_list,
            "required_admin_open_ids": list(REQUIRED_ADMIN_USERS.keys()),
        }

    def validate_identity_grant(self, open_id, role, scopes):
        profile = self.account_profile(open_id)
        expected_role = "admin" if profile["level"] in {"L0", "L1"} else "building"
        if not profile["scope_rules"]:
            raise PortalError("该账号尚无明确人员身份和所属楼栋，请先核对人员目录。")
        if role != expected_role or set(scopes) != set(profile["scope_rules"]):
            raise PortalError("角色和楼栋由机楼/专业、体系岗位统一确定，不支持额外跨楼授权。")

    def can_manage_account(self, actor_id, open_id, action='view'):
        target = self.account_profile(open_id)
        return account_allowed(self.account_profile(actor_id), {**target, 'is_self':open_id==actor_id,
                'own_scopes':[target['home_scope']] if target['home_scope'] else [],
                'kind':'duty' if open_id in BUILDING_OPEN_ID_MAP.values() else 'person',
                'locked':open_id in REQUIRED_ADMIN_USERS, 'blocked_reason':self.directory_block_reason(open_id)}, action)

    def management_permissions_payload(self, actor_id):
        with self.account_listing_read():
            payload = self.get_permissions_payload()
            payload['users'] = [item for item in payload['users'] if self.can_manage_account(actor_id, item['open_id'])]
        return payload

    def _check_account_hierarchy_change(self, open_id, updated_by, action='edit'):
        # Non-user migration/restore callers keep their existing trusted workflow.
        if not str(updated_by or '').startswith('ou_'):
            return
        if not self.can_manage_account(updated_by, open_id, action):
            raise PortalError('无权修改同级、更高级或管理范围之外的账号；本人权限请向上级申请。')

    def save_permissions_payload(
        self,
        raw_users: Any,
        *,
        updated_by: str = "",
    ) -> tuple[dict[str, Any], list[str]]:
        if not isinstance(raw_users, list):
            raise PortalError("权限用户列表格式错误。")
        if len(raw_users) > 300:
            raise PortalError("权限用户数量过多，请控制在 300 人以内。")
        with self._lock:
            previous = self._load_permissions_locked()
            previous_users = previous.get("users") if isinstance(previous.get("users"), dict) else {}
            # Omitted accounts are not revocations; removal has its own endpoint.
            users: dict[str, dict[str, Any]] = copy.deepcopy(previous_users)
            for raw in raw_users:
                if not isinstance(raw, dict):
                    continue
                open_id = str(raw.get("open_id") or "").strip()
                if not open_id:
                    continue
                if open_id == "__meta__":
                    raise PortalError("__meta__ 是系统保留 open_id，不能作为用户。")
                if open_id in REQUIRED_ADMIN_USERS:
                    continue
                name = str(raw.get("name") or "").strip()[:80]
                role = str(raw.get("role") or "").strip().lower()
                role = "admin" if role == "admin" else "building"
                enabled = raw.get("enabled") is not False
                scopes = self._admin_scopes() if role == "admin" else self._scopes_from_raw(raw.get("scopes"))
                self.validate_identity_grant(open_id, role, scopes)
                if enabled and role != "admin" and not scopes:
                    raise PortalError(f"{name or open_id} 未选择可访问楼栋。")
                users[open_id] = {
                    **previous_users.get(open_id, {}),
                    "name": name or open_id,
                    "role": role,
                    "scopes": scopes,
                    "enabled": enabled,
                }
                if users[open_id] != previous_users.get(open_id):
                    self._check_account_hierarchy_change(open_id, updated_by)
            payload = {
                **previous,
                "version": 2,
                "updated_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "default_scopes": self._scopes_from_raw(previous.get("default_scopes")),
                "users": users,
                "updated_by": str(updated_by or ""),
            }
            payload = self._ensure_required_admins_locked(payload)
            self._save_permissions_locked(payload)

            changed_open_ids: list[str] = []
            for open_id, user_cfg in payload["users"].items():
                if previous_users.get(open_id) != user_cfg:
                    changed_open_ids.append(open_id)
            for open_id in previous_users:
                if open_id not in payload["users"]:
                    changed_open_ids.append(open_id)
            changed_open_ids = list(dict.fromkeys([item for item in changed_open_ids if item]))
            return self.get_permissions_payload(), changed_open_ids

    def upsert_permission_user(
        self,
        *,
        open_id: str,
        name: str = "",
        role: str = "building",
        scopes: Any = None,
        enabled: bool = True,
        updated_by: str = "",
    ) -> dict[str, Any]:
        open_id = str(open_id or "").strip()
        if not open_id:
            raise PortalError("缺少 open_id，无法写入门户权限。")
        if open_id == "__meta__":
            raise PortalError("__meta__ 是系统保留 open_id，不能作为用户。")
        if open_id in REQUIRED_ADMIN_USERS:
            return self.get_permissions_payload()
        role = "admin" if str(role or "").strip().lower() == "admin" else "building"
        normalized_scopes = (
            self._admin_scopes() if role == "admin" else self._scopes_from_raw(scopes)
        )
        self.validate_identity_grant(open_id, role, normalized_scopes)
        if enabled and role != "admin" and not normalized_scopes:
            raise PortalError("未选择可访问楼栋，无法写入门户权限。")
        with self._lock:
            self._check_account_hierarchy_change(open_id, updated_by)
            payload = self._load_permissions_locked()
            users = payload.get("users") if isinstance(payload.get("users"), dict) else {}
            payload["users"] = users
            users[open_id] = {
                **users.get(open_id, {}),
                "name": str(name or open_id).strip()[:80] or open_id,
                "role": role,
                "scopes": normalized_scopes,
                "enabled": bool(enabled),
            }
            payload["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            payload["updated_by"] = str(updated_by or "")
            self._save_permissions_locked(payload)
        return self.get_permissions_payload()

    def remove_permission_user(
        self,
        open_id: str,
        *,
        updated_by: str = "",
    ) -> tuple[dict[str, Any], bool]:
        open_id = str(open_id or "").strip()
        if not open_id:
            raise PortalError("缺少 open_id，无法删除门户权限。")
        if open_id in REQUIRED_ADMIN_USERS or open_id in BUILDING_OPEN_ID_MAP.values():
            raise PortalError("固定管理员和值班账号不能删除。")
        with self._lock:
            self._check_account_hierarchy_change(open_id, updated_by, 'delete')
            payload = self._load_permissions_locked()
            users = payload.get("users") if isinstance(payload.get("users"), dict) else {}
            payload["users"] = users
            removed = open_id in users
            if removed:
                users[open_id] = {**users[open_id], "enabled": False}
                payload["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                payload["updated_by"] = str(updated_by or "")
                self._save_permissions_locked(payload)
        return self.get_permissions_payload(), removed

    def bulk_merge_permission_users(
        self,
        raw_users: Any,
        *,
        updated_by: str = "",
    ) -> tuple[dict[str, Any], list[str], list[dict[str, Any]]]:
        if not isinstance(raw_users, list):
            raise PortalError("批量授权人员格式错误。")
        if not raw_users:
            raise PortalError("没有可授权的人员。")
        if len(raw_users) > 300:
            raise PortalError("单次授权人数不能超过 300 人。")

        changed_open_ids: list[str] = []
        results: list[dict[str, Any]] = []
        with self._lock:
            payload = self._load_permissions_locked()
            users = payload.get("users") if isinstance(payload.get("users"), dict) else {}
            payload["users"] = users
            for raw in raw_users:
                if not isinstance(raw, dict):
                    continue
                open_id = str(raw.get("open_id") or "").strip()
                if not open_id or open_id == "__meta__":
                    raise PortalError("批量授权人员缺少有效 open_id。")
                if open_id in REQUIRED_ADMIN_USERS:
                    raise PortalError("固定管理员权限不可修改。")
                self._check_account_hierarchy_change(open_id, updated_by)
                incoming_scopes = self._scopes_from_raw(raw.get("scopes"))
                profile = self.account_profile(open_id)
                expected_role = "admin" if profile["level"] in {"L0", "L1"} else "building"
                self.validate_identity_grant(open_id, expected_role, incoming_scopes)
                if not incoming_scopes:
                    raise PortalError(
                        f"{str(raw.get('name') or open_id)} 未配置可授权楼栋。"
                    )
                existing = users.get(open_id) if isinstance(users.get(open_id), dict) else {}
                existing_role = expected_role
                merged_scopes = list(profile["scope_rules"])
                next_user = {
                    **existing,
                    "name": str(
                        raw.get("name") or existing.get("name") or open_id
                    ).strip()[:80]
                    or open_id,
                    "role": "admin" if open_id in REQUIRED_ADMIN_USERS else existing_role,
                    "scopes": merged_scopes,
                    "enabled": True,
                    "denied_scopes": [scope for scope in existing.get("denied_scopes", []) if scope not in incoming_scopes],
                }
                if users.get(open_id) != next_user:
                    users[open_id] = next_user
                    changed_open_ids.append(open_id)
                results.append(
                    {
                        "open_id": open_id,
                        "name": next_user["name"],
                        "scopes": list(next_user["scopes"]),
                        "added_scopes": [
                            scope
                            for scope in incoming_scopes
                            if scope not in self._scopes_from_raw(existing.get("scopes"))
                        ],
                    }
                )
            payload["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            payload["updated_by"] = str(updated_by or "")
            payload = self._ensure_required_admins_locked(payload)
            self._save_permissions_locked(payload)

        return (
            self.get_permissions_payload(),
            list(dict.fromkeys(changed_open_ids)),
            results,
        )

    def admin_open_ids(self) -> list[str]:
        with self.account_listing_read() as payload:
            users = payload.get("users") if isinstance(payload.get("users"), dict) else {}
            recipients = list(REQUIRED_ADMIN_USERS.keys())
            for open_id, user_cfg in users.items():
                if not isinstance(user_cfg, dict):
                    continue
                if user_cfg.get("enabled") is False:
                    continue
                profile = self.account_profile(open_id)
                if profile["level"] in {"L0", "L1"} and profile["can_manage_accounts"]:
                    recipients.append(str(open_id or "").strip())
        return [item for item in dict.fromkeys(recipients) if item]

    @staticmethod
    def _permission_code_hash(code: str, salt: str) -> str:
        return hashlib.sha256(f"{salt}:{code}".encode("utf-8")).hexdigest()

    def _public_permission_request(self, payload: dict[str, Any] | None) -> dict[str, Any]:
        if not isinstance(payload, dict):
            return {}
        attempts = int(payload.get("attempts") or 0)
        max_attempts = int(payload.get("max_attempts") or PERMISSION_REQUEST_MAX_ATTEMPTS)
        scopes = self._permission_request_scopes_from_raw(payload.get("requested_scopes"))
        current_scopes = self.scopes_for_open_id(str(payload.get("open_id") or ""))
        status = str(payload.get("status") or "")
        if status == "pending" and payload.get("expires_at_ts") and time.time() >= float(payload["expires_at_ts"]):
            status = "expired"
        return {
            "request_id": str(payload.get("request_id") or ""),
            "open_id": str(payload.get("open_id") or ""),
            "name": str(payload.get("name") or ""),
            "requested_scopes": scopes,
            "requested_scope_labels": [self.scope_label(scope) for scope in scopes],
            "current_scopes": current_scopes,
            "current_scope_labels": [self.scope_label(scope) for scope in current_scopes],
            "reason": str(payload.get("reason") or ""),
            "reject_reason": str(payload.get("reject_reason") or ""),
            "status": status,
            "created_at": str(payload.get("created_at") or ""),
            "updated_at": str(payload.get("updated_at") or ""),
            "reviewed_at": str(payload.get("reviewed_at") or ""),
            "reviewed_by": str(payload.get("reviewed_by") or ""),
            "expires_at": str(payload.get("expires_at") or ""),
            "attempts": attempts,
            "max_attempts": max_attempts,
            "remaining_attempts": max(0, max_attempts - attempts),
            "approver_open_id": str(payload.get("approver_open_id") or ""),
            "approver_name": str(payload.get("approver_name") or ""),
            "requested_access": copy.deepcopy(payload.get("requested_access")),
            "notification_status": str(payload.get("notification_status") or ""),
            "notification_error": str(payload.get("notification_error") or ""),
        }

    def get_current_permission_request(self, open_id: str, request_id: str = "") -> dict[str, Any]:
        open_id = str(open_id or "").strip()
        if not open_id:
            return {}
        with self._lock:
            if request_id:
                payload = self._state_store.get_permission_request(request_id)
                return self._public_permission_request(payload) if isinstance(payload, dict) and payload.get("open_id") == open_id else {}
            payload = self._state_store.get_active_permission_request(open_id)
            if not isinstance(payload, dict):
                payload = self._state_store.get_latest_permission_request(
                    open_id,
                    statuses=("pending", "rejected"),
                )
        return self._public_permission_request(payload)

    def can_review_permission_request(self, applicant_id, reviewer_id):
        if not applicant_id or not reviewer_id or applicant_id == reviewer_id or self._open_id_explicitly_disabled(applicant_id):
            return False
        actor, target = self.account_profile(reviewer_id), self.account_profile(applicant_id)
        if (actor['level'] == 'L2' and not account_in_scope(actor, target)) or (level_rank(actor['level']) >= level_rank(target['level'])
                                    and not actor['level'] == target['level'] == 'L0'):
            return False
        return account_allowed(actor, {**target, 'open_id': applicant_id,
            'own_scopes': [target['home_scope']] if target['home_scope'] else [],
            'locked': applicant_id in REQUIRED_ADMIN_USERS,
            'blocked_reason': self.directory_block_reason(applicant_id)}, 'edit')

    def permission_approver_ids(self, applicant_id):
        with self.account_listing_read() as permissions:
            return [oid for oid, row in permissions.get('users', {}).items()
                    if isinstance(row, dict) and row.get('enabled') is not False
                    and self.account_profile(oid)['can_manage_accounts']
                    and self.can_review_permission_request(applicant_id, oid)]

    @staticmethod
    def _access_snapshot(profile):
        return {key: copy.deepcopy(profile.get(key)) for key in ('level','category','scope_rules','modules')}

    def create_permission_request(
        self,
        *,
        open_id: str,
        name: str = "",
        scopes: Any = None,
        reason: str = "",
        approver_open_id: str = "",
        requested_access: Any = None,
    ) -> dict[str, Any]:
        open_id = str(open_id or "").strip()
        if not open_id:
            raise PortalError("缺少 open_id，无法提交权限申请。")
        requested_scopes = self._permission_request_scopes_from_raw(scopes)
        current_scopes = self.scopes_for_open_id(open_id)
        if requested_access is None and (self._has_full_scope_access(current_scopes) or "ALL" in current_scopes):
            raise PortalError("当前账号已经拥有全部楼栋权限，无需继续申请。")
        if requested_access is None and current_scopes:
            current_scope_set = set(current_scopes)
            requested_scopes = [
                scope for scope in requested_scopes if scope not in current_scope_set
            ]
        if requested_access is None and not requested_scopes:
            raise PortalError("请选择尚未拥有权限的楼栋或园区。")
        reason = str(reason or "").strip()[:500]
        approver_open_id = str(approver_open_id or "").strip()
        if approver_open_id and not self.can_review_permission_request(open_id, approver_open_id):
            raise PortalError("请选择有权管理本人的审批人，不能自行审批；仅普通L0账号允许同级审批。")
        if approver_open_id and not set(requested_scopes).issubset(set(self.account_profile(approver_open_id)['scope_rules'])):
            raise PortalError('申请楼栋超出所选审批人的管理范围，请选择其他上级。')
        access = None
        if requested_access is not None:
            if not approver_open_id or not isinstance(requested_access, dict) or set(requested_access) != {'level','category','scopes','modules'}:
                raise PortalError('请完整选择目标权限及上级审批人。')
            access = resolve_access_change(self.account_profile(approver_open_id), self.account_profile(open_id), **requested_access)
            requested_scopes = access['scopes']
        request_id = secrets.token_urlsafe(18)
        now_ts = time.time()
        expires_at_ts = now_ts + PERMISSION_REVIEW_TTL_SECONDS
        now = dt.datetime.now()
        expires_at = now + dt.timedelta(seconds=PERMISSION_REVIEW_TTL_SECONDS)
        payload = {
            "request_id": request_id,
            "open_id": open_id,
            "name": str(name or "飞书用户").strip()[:80] or "飞书用户",
            "requested_scopes": requested_scopes,
            "requested_access": access,
            "access_baseline": self._access_snapshot(self.account_profile(open_id)) if access else None,
            "module_grants_version": 2,
            "reason": reason,
            "approver_open_id": approver_open_id,
            "approver_name": str(self._permission_user(approver_open_id).get("name") or "管理员") if approver_open_id else "",
            "review_card_token": secrets.token_urlsafe(32) if approver_open_id else "",
            "notification_status": "queued" if approver_open_id else "",
            "status": "pending",
            "code_hash": "",
            "code_salt": "",
            "attempts": 0,
            "max_attempts": PERMISSION_REQUEST_MAX_ATTEMPTS,
            "created_at": now.strftime("%Y-%m-%d %H:%M:%S"),
            "created_at_ts": now_ts,
            "updated_at": now.strftime("%Y-%m-%d %H:%M:%S"),
            "updated_at_ts": now_ts,
            "expires_at": expires_at.strftime("%Y-%m-%d %H:%M:%S"),
            "expires_at_ts": expires_at_ts,
        }
        with self._lock:
            self._state_store.put_permission_request(payload)
            self._state_store.mark_permission_requests_for_open_id(
                open_id,
                from_status="pending",
                to_status="superseded",
                exclude_request_id=request_id,
            )
            self._state_store.mark_permission_requests_for_open_id(
                open_id,
                from_status="notifying",
                to_status="superseded",
                exclude_request_id=request_id,
            )
        result = self._public_permission_request(payload)
        return result

    def list_permission_requests_for_admin(
        self, *, status: str = "pending", limit: int = 100, reviewer_id: str = ""
    ) -> list[dict[str, Any]]:
        with self._lock:
            ids = None
            if reviewer_id:
                with self.account_listing_read() as permissions:
                    ids = [identity for identity, item in permissions['users'].items()
                           if isinstance(item, dict) and self.can_review_permission_request(identity, reviewer_id)]
            rows = self._state_store.list_permission_requests(status=status, limit=limit, open_ids=ids)
        return [self._public_permission_request(row) for row in rows]

    def approve_permission_request(
        self,
        request_id: str,
        *,
        scopes: Any = None,
        updated_by: str = "",
    ) -> dict[str, Any]:
        request_id = str(request_id or "").strip()
        if not request_id:
            raise PortalError("权限申请编号为空。")
        with self._lock:
            payload = self._state_store.get_permission_request(request_id)
            if not isinstance(payload, dict):
                raise PortalError("权限申请不存在或已失效。")
            if str(payload.get("status") or "") != "pending":
                raise PortalError("该权限申请已处理。")
            if float(payload.get("expires_at_ts") or 0) and time.time() >= float(payload["expires_at_ts"]):
                raise PortalError("该权限申请已过期，请申请人重新提交。")
            requested_scopes = self._permission_request_scopes_from_raw(scopes)
            if payload.get('requested_access') and requested_scopes and set(requested_scopes) != set(payload['requested_access']['scopes']):
                raise PortalError('完整权限申请不能只改审批楼栋，请核对完整权限后批准或要求重新申请。')
            if not requested_scopes:
                requested_scopes = self._permission_request_scopes_from_raw(
                    payload.get("requested_scopes")
                )
            if not requested_scopes:
                raise PortalError("审批楼栋为空。")
            open_id = str(payload.get("open_id") or "").strip()
            if not self.can_review_permission_request(open_id, updated_by):
                raise PortalError('只有仍有权管理申请人的人员可以审批，不能审批本人；仅普通L0账号允许同级审批。')
            if not set(requested_scopes).issubset(set(self.account_profile(updated_by)['scope_rules'])):
                raise PortalError('审批楼栋超出本人管理范围，未修改权限。')
            current_scopes = self.scopes_for_open_id(open_id)
            before_profile = self.account_profile(open_id)
            merged_scopes = self._scopes_from_raw([*current_scopes, *requested_scopes])
            now_ts = time.time()
            now = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            payload["status"] = "approved"
            payload["approved_at"] = now
            payload["approved_at_ts"] = now_ts
            payload["reviewed_at"] = now
            payload["reviewed_at_ts"] = now_ts
            payload["reviewed_by"] = str(updated_by or "")
            payload["approved_scopes"] = requested_scopes
            payload["updated_at"] = now
            payload["updated_at_ts"] = now_ts
            actor_profile = self.account_profile(updated_by)
            if payload.get('requested_access'):
                desired = payload['requested_access']
                current = self.account_profile(open_id)
                existing = self._permission_user(open_id)
                if existing.get('access_request_id') != request_id:
                    baseline = payload.get('access_baseline')
                    if payload.get('module_grants_version') != 2 and isinstance(baseline, dict):
                        from .module_access import expand_legacy_modules
                        baseline = {**baseline, 'modules': expand_legacy_modules(baseline['modules'], baseline['level'])}
                        desired = {**desired, 'modules': expand_legacy_modules(desired['modules'], desired['level'])}
                        if current['inspection_home_only'] and 'daily_inspection' not in baseline['modules']:
                            baseline['modules'].append('daily_inspection')
                            if 'daily_inspection' not in desired['modules']:
                                desired['modules'].append('daily_inspection')
                        if set(baseline['modules']) == set(current['modules']):
                            baseline['modules'] = current['modules']
                    if self._access_snapshot(current) != baseline:
                        raise PortalError('申请人的权限已变化，请重新提交申请，避免覆盖新的授权。')
                    resolved = resolve_access_change(actor_profile, current, **{key:desired[key] for key in ('level','category','scopes','modules')})
                    permissions = copy.deepcopy(self._load_permissions_locked())
                    permissions.setdefault('users', {})[open_id] = {**existing, 'name':existing.get('name') or payload['name'],
                        **resolved, 'enabled':existing.get('enabled', True), 'access_version':1, 'access_request_id':request_id,
                        'module_grants_version': 2, 'inspection_home_only': current['inspection_home_only'] and 'daily_inspection' in resolved['modules'],
                        'denied_scopes':[]}
                    permissions.update(updated_at=now, updated_by=updated_by)
                    self._save_permissions_locked(permissions)
                permissions = self.get_permissions_payload()
                payload['approved_scopes'] = desired['scopes']
            elif actor_profile["level"] in {"L0", "L1"} and actor_profile["can_manage_accounts"] and open_id not in BUILDING_OPEN_ID_MAP.values() and open_id not in REQUIRED_ADMIN_USERS:
                target_profile = self.account_profile(open_id)
                if (not self.directory_person(open_id) and not target_profile["feishu_external"]) or self._open_id_explicitly_disabled(open_id):
                    raise PortalError("申请人的有效人员身份已变化，请先在账号管理中核对。")
                resolved = resolve_access_change(actor_profile, target_profile, scopes=merged_scopes)
                permissions = copy.deepcopy(self._load_permissions_locked())
                users = permissions.setdefault("users", {})
                existing = users.get(open_id) or {}
                users[open_id] = {**existing, "name": existing.get("name") or payload.get("name") or open_id,
                    "level": resolved["level"], "category": resolved["category"], "role": resolved["role"],
                    "scopes": list(resolved["scopes"]), "modules": list(resolved["modules"]), "access_version": 1,
                    "module_grants_version": 2, "inspection_home_only": target_profile["inspection_home_only"] and "daily_inspection" in resolved["modules"],
                    "enabled": existing.get("enabled", True),
                    "denied_scopes": [scope for scope in existing.get("denied_scopes", []) if scope not in resolved["scopes"]]}
                permissions.update(updated_at=now, updated_by=updated_by)
                self._save_permissions_locked(permissions)
                permissions = self.get_permissions_payload()
            else:
                permissions = self.upsert_permission_user(
                    open_id=open_id, name=str(payload.get("name") or open_id), role="building",
                    scopes=merged_scopes, enabled=True, updated_by=updated_by,
                )
            after_profile = self.account_profile(open_id)
            def audit_access(profile):
                return {"level":profile['level'], "category":profile['category'], "scopes":profile['scope_rules'], "modules":profile['modules'], "role":profile['role']}
            self._state_store.record_business_operation_audit(audit_id='permission-request:'+request_id,
                domain='accounts', action='permissions', status='success', actor_open_id=updated_by,
                actor_name=self._permission_user(updated_by).get('name') or '审批人',
                metadata={'request_id':request_id, 'changes':[{'name':payload['name'], 'open_id':open_id,
                    'before':audit_access(before_profile), 'after':audit_access(after_profile)}]})
            self._state_store.put_permission_request(payload)
        return {"request": self._public_permission_request(payload), "permissions": permissions}

    def reject_permission_request(
        self,
        request_id: str,
        *,
        reason: str = "",
        updated_by: str = "",
    ) -> dict[str, Any]:
        request_id = str(request_id or "").strip()
        if not request_id:
            raise PortalError("权限申请编号为空。")
        with self._lock:
            payload = self._state_store.get_permission_request(request_id)
            if not isinstance(payload, dict):
                raise PortalError("权限申请不存在或已失效。")
            if str(payload.get("status") or "") != "pending":
                raise PortalError("该权限申请已处理。")
            if not self.can_review_permission_request(str(payload.get('open_id') or ''), updated_by):
                raise PortalError('只有仍有权管理申请人的上级可以拒绝申请。')
            now_ts = time.time()
            now = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            payload["status"] = "rejected"
            payload["reject_reason"] = str(reason or "管理员未通过该权限申请。").strip()[:500]
            payload["reviewed_at"] = now
            payload["reviewed_at_ts"] = now_ts
            payload["reviewed_by"] = str(updated_by or "")
            payload["updated_at"] = now
            payload["updated_at_ts"] = now_ts
            self._state_store.put_permission_request(payload)
        return self._public_permission_request(payload)

    def supersede_other_permission_requests(self, *, open_id: str, keep_request_id: str) -> None:
        open_id = str(open_id or "").strip()
        keep_request_id = str(keep_request_id or "").strip()
        if not open_id or not keep_request_id:
            return
        with self._lock:
            self._state_store.mark_permission_requests_for_open_id(
                open_id,
                from_status="pending",
                to_status="superseded",
                exclude_request_id=keep_request_id,
            )

    def activate_permission_request(self, request_id: str) -> dict[str, Any]:
        request_id = str(request_id or "").strip()
        if not request_id:
            raise PortalError("权限申请编号为空。")
        with self._lock:
            payload = self._state_store.get_permission_request(request_id)
            if not isinstance(payload, dict):
                raise PortalError("权限申请不存在或已失效，请重新申请。")
            if str(payload.get("status") or "") != "notifying":
                return self._public_permission_request(payload)
            payload["status"] = "pending"
            payload["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            payload["updated_at_ts"] = time.time()
            self._state_store.put_permission_request(payload)
        return self._public_permission_request(payload)

    def mark_permission_request_notify_failed(self, request_id: str) -> None:
        with self._lock:
            payload = self._state_store.get_permission_request(request_id)
            if not isinstance(payload, dict):
                return
            payload["status"] = "notify_failed"
            payload["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            payload["updated_at_ts"] = time.time()
            self._state_store.put_permission_request(payload)

    def confirm_permission_request(
        self,
        *,
        open_id: str,
        request_id: str,
        code: str,
        updated_by: str = "permission_request",
    ) -> dict[str, Any]:
        open_id = str(open_id or "").strip()
        request_id = str(request_id or "").strip()
        code = str(code or "").strip()
        if not open_id or not request_id or not code:
            raise PortalError("缺少申请编号或验证码。")
        with self._lock:
            payload = self._state_store.get_permission_request(request_id)
            if not isinstance(payload, dict):
                raise PortalError("权限申请不存在或已失效，请重新申请。")
            if str(payload.get("open_id") or "").strip() != open_id:
                raise PortalError("该验证码不属于当前登录账号。")
            if str(payload.get("status") or "") != "pending":
                raise PortalError("该权限申请已处理或已失效，请重新申请。")
            now_ts = time.time()
            if now_ts >= float(payload.get("expires_at_ts") or 0):
                payload["status"] = "expired"
                payload["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                payload["updated_at_ts"] = now_ts
                self._state_store.put_permission_request(payload)
                raise PortalError("验证码已过期，请重新申请。")
            attempts = int(payload.get("attempts") or 0)
            max_attempts = int(payload.get("max_attempts") or PERMISSION_REQUEST_MAX_ATTEMPTS)
            if attempts >= max_attempts:
                payload["status"] = "failed"
                payload["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                payload["updated_at_ts"] = now_ts
                self._state_store.put_permission_request(payload)
                raise PortalError("验证码错误次数过多，请重新申请。")
            attempts += 1
            payload["attempts"] = attempts
            payload["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            payload["updated_at_ts"] = now_ts
            expected = str(payload.get("code_hash") or "")
            actual = self._permission_code_hash(code, str(payload.get("code_salt") or ""))
            if not hmac.compare_digest(expected, actual):
                if attempts >= max_attempts:
                    payload["status"] = "failed"
                    self._state_store.put_permission_request(payload)
                    raise PortalError("验证码错误次数过多，请重新申请。")
                self._state_store.put_permission_request(payload)
                raise PortalError(f"验证码错误，还可尝试 {max_attempts - attempts} 次。")
            requested_scopes = self._permission_request_scopes_from_raw(
                payload.get("requested_scopes")
            )
            if not requested_scopes:
                payload["status"] = "failed"
                self._state_store.put_permission_request(payload)
                raise PortalError("申请楼栋为空，请重新申请。")
            current_scopes = self.scopes_for_open_id(open_id)
            merged_scopes = self._scopes_from_raw([*current_scopes, *requested_scopes])
            payload["status"] = "approved"
            payload["approved_at"] = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            payload["approved_at_ts"] = now_ts
            permissions = self.upsert_permission_user(
                open_id=open_id,
                name=str(payload.get("name") or open_id),
                role="building",
                scopes=merged_scopes,
                enabled=True,
                updated_by=updated_by,
            )
            self._state_store.put_permission_request(payload)
            return permissions

    def is_admin(self, session: dict[str, Any] | None) -> bool:
        if not isinstance(session, dict) or is_cabinet_guest(session):
            return False
        identity = (session.get("user") or {}).get("open_id")
        if identity:
            profile = self.account_profile(identity)
            return profile["role"] == "admin"
        return False

    def session_scopes(self, session: dict[str, Any] | None) -> list[str]:
        if not isinstance(session, dict):
            return []
        delegated = topic_execution(self, session)
        if delegated is not None:
            return delegated.scopes
        scopes = self._scopes_from_raw(session.get("allowed_scopes"))
        if not is_cabinet_guest(session):
            identity = (session.get("user") or {}).get("open_id", "")
            if identity:
                return self.scopes_for_open_id(identity)
        return scopes

    def scope_allowed(self, session: dict[str, Any] | None, scope: str) -> bool:
        requested = self.normalize_scope(scope)
        scopes = self.session_scopes(session)
        allowed = ("ALL" in scopes or self._has_full_scope_access(scopes)) if requested == "ALL" else "ALL" in scopes or requested in scopes
        if not allowed and isinstance(session, dict):
            logging.warning("楼栋越权访问已拒绝: actor=%s scope=%s", (session.get("user") or {}).get("open_id", ""), requested)
        return allowed

    def default_scope(self, session: dict[str, Any] | None) -> str:
        scopes = self.session_scopes(session)
        if "ALL" in scopes or self._has_full_scope_access(scopes):
            return "ALL"
        for scope in scopes:
            if scope in BUILDING_SCOPE_CODES or scope == "CAMPUS":
                return scope
        return ""

    def filter_scope_options(
        self, options: list[dict[str, Any]], session: dict[str, Any] | None
    ) -> list[dict[str, Any]]:
        scopes = self.session_scopes(session)
        full_access = "ALL" in scopes or self._has_full_scope_access(scopes)
        return [
            copy.deepcopy(option)
            for option in options
            if (full_access or self.normalize_scope(option.get("value")) in scopes)
        ]

    def filter_scope_overview(
        self, payload: dict[str, Any], session: dict[str, Any] | None
    ) -> dict[str, Any]:
        result = copy.deepcopy(payload or {})
        options = self.filter_scope_options(result.get("scope_options") or SCOPE_OPTIONS, session)
        allowed_values = {str(option.get("value") or "") for option in options}
        scopes = result.get("scopes") if isinstance(result.get("scopes"), dict) else {}
        result["scope_options"] = options
        result["scopes"] = {
            scope: value
            for scope, value in scopes.items()
            if self.normalize_scope(scope) in allowed_values
        }
        prepared = (
            result.get("prepared_workbenches")
            if isinstance(result.get("prepared_workbenches"), dict)
            else {}
        )
        filtered_prepared: dict[str, Any] = {}
        for scope, value in prepared.items():
            normalized = self.normalize_scope(scope)
            if normalized not in allowed_values or not isinstance(value, dict):
                continue
            prepared_value = copy.deepcopy(value)
            nested_options = prepared_value.get("scope_options")
            if isinstance(nested_options, list):
                prepared_value["scope_options"] = options
            filtered_prepared[normalized] = prepared_value
        if prepared:
            result["prepared_workbenches"] = filtered_prepared
        return result

    def filter_handover_links(
        self, payload: dict[str, Any], session: dict[str, Any] | None
    ) -> dict[str, Any]:
        result = copy.deepcopy(payload or {})
        options = self.filter_scope_options(result.get("scope_options") or [], session)
        allowed_values = {
            str(option.get("value") or "")
            for option in options
            if str(option.get("value") or "") in BUILDING_SCOPE_CODES
        }
        links = result.get("links") if isinstance(result.get("links"), dict) else {}
        result["scope_options"] = [
            option
            for option in options
            if str(option.get("value") or "") in BUILDING_SCOPE_CODES
        ]
        result["links"] = {
            scope: url
            for scope, url in links.items()
            if self.normalize_scope(scope) in allowed_values
        }
        return result

    def public_status(
        self,
        session: dict[str, Any] | None,
        *,
        next_path: str = "/",
        redirect_uri: str = "",
    ) -> dict[str, Any]:
        logged_in = isinstance(session, dict)
        scope_options = self.filter_scope_options(SCOPE_OPTIONS, session) if logged_in else []
        provider = getattr(self, "_account_directory_provider", None)
        identity = ((session or {}).get("user") or {}).get("open_id", "")
        directory_missing = bool(logged_in and not is_cabinet_guest(session) and provider
                                 and identity not in REQUIRED_ADMIN_USERS and identity not in BUILDING_OPEN_ID_MAP.values()
                                 and not (provider() or {}).get("loaded_at"))
        directory_failed = bool(getattr(self, "_account_directory_refresh_failed", False))
        return {
            "configured": self.configured(),
            "logged_in": logged_in,
            "user": self.public_user(session) if logged_in else None,
            "allowed_scopes": self.session_scopes(session),
            "scope_options": scope_options,
            "directory_pending": directory_missing and not directory_failed,
            "directory_warning": "人员目录暂时无法读取，请稍后重试或联系管理员；未使用旧跨楼权限。" if directory_missing and directory_failed else "",
            "default_scope": self.default_scope(session),
            "login_url": f"/api/auth/login?{urlencode({'next': self._normalize_next_path(next_path)})}",
            **({"redirect_uri": str(redirect_uri or "").strip()} if logged_in else {}),
        }

    @staticmethod
    def public_login_error(error: object) -> str:
        # Never render arbitrary provider/HTTP errors on an anonymous page.
        message = str(error)
        if message == "未配置飞书 App ID 或 App Secret，无法启用扫码登录。":
            return "飞书应用鉴权尚未就绪，请管理员在运行灯塔的电脑上检查 Qt 设置中的飞书鉴权及配置保存结果。无需填写用户令牌或反复扫码。"
        if message in {
            "登录状态已失效，请重新扫码。", "登录状态已过期，请重新扫码。",
            "登录回调地址与发起地址不一致。", "飞书登录回调缺少 code 或 state。",
            "当前账号已停用或人员身份待核对，请联系管理员。",
        }:
            return message
        return "飞书登录暂未完成，请返回登录页重试；若仍无法登录，请联系管理员。"

    def public_user(self, session: dict[str, Any] | None) -> dict[str, Any]:
        if not isinstance(session, dict):
            return {}
        user = dict(session.get("user") or {})
        open_id = str(user.get("open_id") or "")
        person = self.directory_person(open_id) if not is_cabinet_guest(session) and open_id not in BUILDING_OPEN_ID_MAP.values() else {}
        if person.get("selectable"):
            user.update(name=person.get("name") or user.get("name"), employee_no=person.get("employee_no", ""))
        return {
            "open_id": str(user.get("open_id") or ""),
            "union_id": str(user.get("union_id") or ""),
            "user_id": str(user.get("user_id") or ""),
            "name": STATION_DUTY_ACCOUNT_NAME if open_id == STATION_DUTY_OPEN_ID else str(
                user.get("name") or user.get("en_name") or "飞书用户"
            ),
            "avatar_url": str(user.get("avatar_url") or user.get("avatar_thumb") or ""),
            "role": "guest" if is_cabinet_guest(session) else "admin" if self.is_admin(session) else "building",
            "login_method": "password" if session.get("source") == "personnel_password" else "feishu",
            **({"modules": ["cabinet"]} if is_cabinet_guest(session) else self.account_profile(open_id)),
            **({"personnel_record_id": user.get("personnel_record_id", "")} if session.get("source") == "personnel_password" else {}),
            **({'impersonation': copy.deepcopy(session['impersonation']), 'login_method': 'impersonation',
                'modules': [module for module in self.account_profile(open_id)['modules'] if module not in {'assistant', 'signatures', 'accounts'}],
                'can_manage_accounts': False, 'can_view_accounts': False}
               if session.get('source') == 'admin_impersonation' else {}),
        }

    def create_guest_session(self) -> str:
        session_id = GUEST_SESSION_PREFIX + secrets.token_urlsafe(32)
        now = time.time()
        session = {
            "user": {"open_id": "guest_" + secrets.token_hex(16), "name": "机柜访客"},
            "role": "guest", "allowed_scopes": list(GUEST_SCOPES),
            "created_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "created_at_ts": now, "expires_at": now + AUTH_SESSION_TTL_SECONDS,
        }
        with self._lock:
            self._cleanup_expired_locked(now)
            self._sessions[session_id] = session
            self._trim_by_expiry_locked(self._sessions, AUTH_MAX_SESSIONS)
            self._state_store.put_auth_session(self._secret_hash(session_id), session)
        return session_id

    def invalidate_personnel_sessions(self, record_id: str) -> None:
        with self._lock:
            for session in self._sessions.values():
                if session.get("source") == "personnel_password" and (session.get("user") or {}).get("personnel_record_id") == record_id:
                    session["_last_personnel_check"] = 0

    def create_personnel_session(self, person: dict[str, Any]) -> str:
        from .personnel_password_login import personnel_principal
        if not person.get("selectable") or person.get("inactive") or person.get("account_nature", "").upper() == "VNET" or person.get("needs_setup") or not person.get("password_revision"):
            raise PortalError("人员已停用或身份不明确，无法登录。")
        identity = personnel_principal(person)
        session_id = secrets.token_urlsafe(32)
        now = time.time()
        session = {"user": {"open_id": identity, "name": person["name"], "employee_no": person.get("employee_no", ""),
                            "personnel_record_id": person["id"]},
                   "source": "personnel_password",
                   "password_revision": person["password_revision"], "created_at_ts": now,
                   "created_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                   "expires_at": now + AUTH_SESSION_TTL_SECONDS}
        with self._lock:
            if self._open_id_explicitly_disabled(identity):
                raise PortalError("当前账号已停用，无法登录。")
            self.sync_directory_permissions([person], on_login=True)
            session["allowed_scopes"] = self.scopes_for_open_id(identity)
            session["role"] = self.role_for_open_id(identity)
            self._cleanup_expired_locked(now)
            self._sessions[session_id] = session
            self._trim_by_expiry_locked(self._sessions, AUTH_MAX_SESSIONS)
            self._state_store.put_auth_session(self._secret_hash(session_id), session)
            self._state_store.put_document("account_last_login", identity, {"at": now, "method": "password"})
        return session_id

    def start_login(self, *, redirect_uri: str, next_path: str = "/") -> str:
        if not self.configured():
            raise PortalError("未配置飞书 App ID 或 App Secret，无法启用扫码登录。")
        state = OAUTH_STATE_PREFIX + secrets.token_urlsafe(24)
        now = time.time()
        normalized_next = self._normalize_next_path(next_path)
        expires_at = now + AUTH_STATE_TTL_SECONDS
        with self._lock:
            self._cleanup_expired_locked(now)
            self._states[state] = {
                "redirect_uri": redirect_uri,
                "next": normalized_next,
                "expires_at": expires_at,
            }
            self._trim_by_expiry_locked(self._states, AUTH_MAX_PENDING_STATES)
            self._state_store.put_auth_oauth_state(
                self._secret_hash(state),
                redirect_uri=redirect_uri,
                next_path=normalized_next,
                expires_at=expires_at,
            )
        params = {
            "client_id": str(config.app_id or "").strip(),
            "response_type": "code",
            "redirect_uri": redirect_uri,
            "state": state,
        }
        return f"{FEISHU_AUTH_INDEX_URL}?{urlencode(params)}"

    def cancel_login(self, *, state: str, redirect_uri: str) -> str:
        state = str(state or "").strip()
        if not state:
            return "/"
        with self._lock:
            self._states.pop(state, None)
            payload = self._state_store.consume_auth_oauth_state(self._secret_hash(state), now=time.time())
        if not payload or payload.get("redirect_uri") != redirect_uri:
            return "/"
        return self._normalize_next_path(str(payload.get("next") or "/"))

    def complete_login(
        self, *, code: str, state: str, redirect_uri: str
    ) -> tuple[str, str]:
        code = str(code or "").strip()
        state = str(state or "").strip()
        if not code or not state:
            raise PortalError("飞书登录回调缺少 code 或 state。")
        now = time.time()
        with self._lock:
            self._cleanup_expired_locked(now)
            self._states.pop(state, None)
            state_payload = self._state_store.consume_auth_oauth_state(
                self._secret_hash(state),
                now=now,
            )
        if not state_payload:
            raise PortalAuthStateError("登录状态已失效，请重新扫码。")
        if bool(state_payload.get("expired")):
            raise PortalAuthStateError(
                "登录状态已过期，请重新扫码。",
                next_path=self._normalize_next_path(
                    str(state_payload.get("next") or "/")
                ),
            )
        expected_redirect = str(state_payload.get("redirect_uri") or "")
        if expected_redirect and expected_redirect != redirect_uri:
            raise PortalError("登录回调地址与发起地址不一致。")

        # Persisted pre-upgrade requests keep their original token exchange.
        user = self._exchange_login_code(code, redirect_uri=redirect_uri) if state.startswith(OAUTH_STATE_PREFIX) else self._exchange_login_code(code)
        open_id = str(user.get("open_id") or "").strip()
        if not open_id:
            raise PortalError("飞书登录未返回 open_id。")
        app_id = str(config.app_id or "").strip()
        provider_open_id = open_id
        loader = getattr(self, "_account_directory_loader", None)
        directory_ready = False
        if loader:
            try:
                loader()
                directory_ready = True
            except Exception:
                # A directory outage must not drop existing verified Feishu permissions.
                logging.warning("Account directory refresh unavailable during Feishu login")
            person = self.directory_person(open_id)
            if self._open_id_explicitly_disabled(open_id):
                raise PortalError("当前账号已停用或人员身份待核对，请联系管理员。")
            if person and directory_ready:
                self.sync_directory_permissions([person], on_login=True)
        if self._open_id_explicitly_disabled(provider_open_id):
            raise PortalError("当前账号已停用或人员身份待核对，请联系管理员。")
        open_id = self.canonical_feishu_identity(provider_open_id, app_id)
        if self._open_id_explicitly_disabled(open_id):
            raise PortalError("当前账号已停用或人员身份待核对，请联系管理员。")
        user = {**user, "open_id": open_id}
        if open_id == STATION_DUTY_OPEN_ID:
            user["name"] = STATION_DUTY_ACCOUNT_NAME
        if user.get("union_id"):
            known = self._state_store.get_document("feishu_assistant_identity", user["union_id"]) or {}
            if known.get("open_id") and known["open_id"] != open_id:
                raise PortalError("当前账号已停用或人员身份待核对，请联系管理员。")
            self._state_store.put_document("feishu_assistant_identity", user["union_id"], {
                key: user.get(key, "") for key in ("open_id", "union_id", "name", "employee_no")})
        allowed_scopes = self.scopes_for_open_id(open_id)
        role = self.role_for_open_id(open_id)
        session_id = secrets.token_urlsafe(32)
        now = time.time()
        session = {
            "user": user,
            "role": role,
            "allowed_scopes": allowed_scopes,
            "created_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "created_at_ts": now,
            "expires_at": now + AUTH_SESSION_TTL_SECONDS,
        }
        with self._lock:
            self._cleanup_expired_locked(now)
            # Only verified OAuth callbacks can create local external accounts.
            # A failed directory refresh must not relabel a known personnel account.
            previous = self._permission_user(open_id)
            external = (open_id.startswith("ou_") and open_id not in REQUIRED_ADMIN_USERS
                        and open_id not in BUILDING_OPEN_ID_MAP.values() and not self.directory_person(open_id)
                        and (directory_ready or not previous or bool(previous.get("feishu_external"))))
            try:
                self._state_store.put_auth_session(self._secret_hash(session_id), session, external_feishu=external)
            except PermissionError as exc:
                raise PortalError("当前账号已停用或人员身份待核对，请联系管理员。") from exc
            if external:
                self._permissions_cache = None
            self._state_store.put_document("account_last_login", open_id, {"at": now, "method": "feishu"})
            self._sessions[session_id] = session
            self._trim_by_expiry_locked(self._sessions, AUTH_MAX_SESSIONS)
        return session_id, self._normalize_next_path(str(state_payload.get("next") or "/"))

    def get_session(self, session_id: str) -> dict[str, Any] | None:
        session_id = str(session_id or "").strip()
        if not session_id:
            return None
        state = _REQUEST_PROFILE.get()
        if state and state.get('auth') is self:
            cached = state.get('session')
            if (cached and cached[0] == session_id and time.monotonic() < cached[1]
                    and time.time() < float(cached[2].get("expires_at") or 0)):
                return copy.deepcopy(cached[2])
            session = self._read_session(session_id)
            if session and state.get('auth') is self:
                state['session'] = (session_id, time.monotonic() + 1, copy.deepcopy(session))
            return session
        return self._read_session(session_id)

    def _read_session(self, session_id: str) -> dict[str, Any] | None:
        with self._lock, self.identity_read_batch():
            now = time.time()
            self._cleanup_expired_locked(now)
            session = self._sessions.get(session_id)
            if not session:
                session = self._state_store.get_auth_session(
                    self._secret_hash(session_id),
                    now=now,
                )
                if not session:
                    return None
                session["_last_persisted_touch_at"] = now
                self._sessions[session_id] = session
            if now > float(session.get("expires_at") or 0):
                self._sessions.pop(session_id, None)
                self._state_store.revoke_auth_session(self._secret_hash(session_id))
                return None
            open_id = str((session.get("user") or {}).get("open_id") or "").strip()
            if not is_cabinet_guest(session) and self._identity_quarantined(open_id):
                self._sessions.pop(session_id, None)
                return None
            if is_cabinet_guest(session):
                session["allowed_scopes"] = list(GUEST_SCOPES)
            elif open_id:
                if self._open_id_explicitly_disabled(open_id):
                    self._sessions.pop(session_id, None)
                    self._state_store.revoke_auth_session(
                        self._secret_hash(session_id)
                    )
                    return None
                # Read both from the same trusted account profile. Each standalone
                # lookup also verifies the directory and rebuilds the profile.
                profile = self._session_profile(open_id)
                session["allowed_scopes"] = list(profile.get("scope_rules") or []) if profile.get("enabled") else []
                session["role"] = (profile.get("role") or "building") if profile.get("enabled") else "building"
                if open_id == STATION_DUTY_OPEN_ID:
                    session["user"]["name"] = STATION_DUTY_ACCOUNT_NAME
            if session.get("source") == "personnel_password":
                from .personnel_password_login import DIRECTORY_NS, DIRECTORY_KEY, personnel_principal, PasswordLoginError
                rid = str((session.get("user") or {}).get("personnel_record_id") or "")
                valid = bool(rid) and (open_id == "person:" + rid or bool(re.fullmatch(r"ou_[A-Za-z0-9]+", open_id))) and now < float(session.get("created_at_ts") or 0) + AUTH_SESSION_TTL_SECONDS
                if now - float(session.get("_last_personnel_check") or 0) >= 30:
                    snapshot = self._state_store.get_document(DIRECTORY_NS, DIRECTORY_KEY) or {}
                    person = (snapshot.get("people") or {}).get(rid) or {}
                    try:
                        principal = personnel_principal(person)
                    except PasswordLoginError:
                        principal = ""
                    current_id = (snapshot.get("schema") == 4 and snapshot.get("app_id") == self.current_feishu_app_id()
                                  and principal == open_id)
                    duplicate = any(row.get("id") != rid and not row.get("inactive")
                                    and open_id in row.get("login_ids", [])
                                    for row in (snapshot.get("people") or {}).values())
                    valid = valid and current_id and not duplicate and person.get("selectable") and not person.get("inactive") and person.get("password_revision") == session.get("password_revision")
                    session["_last_personnel_check"] = now
                if not valid:
                    self._sessions.pop(session_id, None)
                    self._state_store.revoke_auth_session(self._secret_hash(session_id))
                    return None
            session["expires_at"] = now + AUTH_SESSION_TTL_SECONDS
            if session.get("source") == "personnel_password":
                session["expires_at"] = min(session["expires_at"], float(session["created_at_ts"]) + AUTH_SESSION_TTL_SECONDS)
            if now - float(session.get("_last_persisted_touch_at") or 0) >= 300:
                session["_last_persisted_touch_at"] = now
                persisted = {
                    key: value
                    for key, value in session.items()
                    if not str(key).startswith("_")
                }
                self._state_store.touch_auth_session(
                    self._secret_hash(session_id),
                    persisted,
                )
            return copy.deepcopy(
                {
                    key: value
                    for key, value in session.items()
                    if not str(key).startswith("_")
                }
            )

    def clear_session(self, session_id: str) -> None:
        session_id = str(session_id or "").strip()
        with self._lock:
            self._sessions.pop(session_id, None)
            if session_id:
                self._state_store.revoke_auth_session(
                    self._secret_hash(session_id)
                )

    def _get_app_access_token(self) -> str:
        try:
            return token_manager.get_app_access_token()
        except Exception as exc:
            raise PortalError(f"获取飞书 app_access_token 失败: {exc}") from exc

    def _exchange_login_code(self, code: str, *, redirect_uri: str = "") -> dict[str, Any]:
        try:
            if redirect_uri:
                return token_manager.exchange_oauth_login_code(code, redirect_uri=redirect_uri)
            return token_manager.exchange_login_code(code)
        except Exception as exc:
            raise PortalError(f"获取飞书用户身份失败: {exc}") from exc

    def _fetch_user_info(self, user_access_token: str) -> dict[str, Any]:
        return token_manager.fetch_user_info(user_access_token)
