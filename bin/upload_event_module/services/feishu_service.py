import json
import hashlib
import logging
import os
import tempfile
import threading
import time
import uuid
from typing import Any, Callable
from types import SimpleNamespace
from urllib.parse import quote
from requests.exceptions import ConnectionError as RequestsConnectionError, Timeout as RequestsTimeout

from ..config import ALI_CONFIRMATION_TYPES, SPECIALTY_FIRE, STATUS_END, config, get_field_config
from ..core.parser import NOTICE_TYPE_WEIBAO
from .ali_confirmation import (
    MAINTENANCE_ALI_SCOPE_ERROR,
    ali_confirmation_end_error,
    requires_ali_confirmation,
)
from ..core.notice_titles import canonical_notice_text
from ..logger import log_error, log_info, log_warning
from .feishu_token_manager import (
    TOKEN_ERROR_CODES,
    TOKEN_REFRESH_MARGIN_SECONDS,
    FeishuCredentialError,
    FeishuTokenError,
    token_manager,
)
from .handlers import NoticePayload, get_notice_handler


# 飞书错误码排查建议映射
FEISHU_ERROR_SUGGESTIONS = {
    1254003: "app_token 错误，请检查配置",
    1254004: "table_id 错误，请检查配置",
    1254006: "record_id 错误，请检查记录ID",
    1254015: "字段类型和值不匹配，请检查字段值格式",
    1254040: "app_token 不存在，请检查配置",
    1254041: "table_id 不存在，请检查配置",
    1254043: "record_id 不存在，请检查记录ID",
    1254045: None,  # 特殊处理
    1254291: "同一个数据表不支持并发调用写接口，请稍后重试",
    1254302: "权限不足，需要为调用身份授予多维表格的高级权限",
    1254304: "权限不足，需要多维表格的可管理权限",
    1254607: "数据未就绪，请稍后重试",
    99991663: "Token 已过期，正在自动刷新",
    99991664: "Token 已过期，正在自动刷新",
    99991665: "Token 已过期，正在自动刷新",
}

_token_refresh_lock = threading.RLock()
_token_status = threading.local()
BITABLE_DATA_NOT_READY_CODE = 1254607
BITABLE_DATA_NOT_READY_RETRY_DELAYS = (1.0, 2.5, 5.0)
BITABLE_WRITE_CONFLICT_CODE = 1254291
BITABLE_WRITE_CONFLICT_RETRY_DELAYS = (0.25, 0.75, 1.5)

# These fields are useful when the target table has them, but older customer
# tables may not.  Missing optional fields must not block the core notice state
# update, especially for end notices.
OPTIONAL_TARGET_FIELD_NAMES = {
    "钉钉响应截图",
    "进展更新截图",
    "事件恢复截图",
    "事件结束截图",
    "变更开始钉钉截图",
    "过程更新钉钉截图",
    "变更结束钉钉截图",
    "过程通告图片",
    "过程通告截图",
    "过程现场图片",
}
_field_cache_lock = threading.RLock()
_field_cache: dict[str, list[str]] = {}
_bitable_write_locks: dict[tuple[str, str], threading.Lock] = {}
_lark_sdk_lock = threading.RLock()
lark: Any = None
AppTableRecord: Any = None
BatchCreateAppTableRecordRequest: Any = None
BatchCreateAppTableRecordRequestBody: Any = None
BatchUpdateAppTableRecordRequest: Any = None
BatchUpdateAppTableRecordRequestBody: Any = None
CreateAppTableRecordRequest: Any = None
DeleteAppTableRecordRequest: Any = None
GetAppTableRecordRequest: Any = None
UpdateAppTableRecordRequest: Any = None
ListAppTableFieldRequest: Any = None
UploadAllMediaRequest: Any = None
UploadAllMediaRequestBody: Any = None
GetNodeSpaceRequest: Any = None


def _ensure_lark_sdk_loaded() -> None:
    """Load the large Feishu SDK only when an SDK-backed operation runs."""

    global lark
    global AppTableRecord
    global BatchCreateAppTableRecordRequest
    global BatchCreateAppTableRecordRequestBody
    global BatchUpdateAppTableRecordRequest
    global BatchUpdateAppTableRecordRequestBody
    global CreateAppTableRecordRequest
    global DeleteAppTableRecordRequest
    global GetAppTableRecordRequest
    global UpdateAppTableRecordRequest
    global ListAppTableFieldRequest
    global UploadAllMediaRequest
    global UploadAllMediaRequestBody
    global GetNodeSpaceRequest

    if lark is not None:
        return
    with _lark_sdk_lock:
        if lark is not None:
            return
        import lark_oapi as loaded_lark
        from lark_oapi.api.bitable.v1 import (
            AppTableRecord as LoadedAppTableRecord,
            BatchCreateAppTableRecordRequest as LoadedBatchCreateAppTableRecordRequest,
            BatchCreateAppTableRecordRequestBody as LoadedBatchCreateAppTableRecordRequestBody,
            BatchUpdateAppTableRecordRequest as LoadedBatchUpdateAppTableRecordRequest,
            BatchUpdateAppTableRecordRequestBody as LoadedBatchUpdateAppTableRecordRequestBody,
            CreateAppTableRecordRequest as LoadedCreateAppTableRecordRequest,
            DeleteAppTableRecordRequest as LoadedDeleteAppTableRecordRequest,
            GetAppTableRecordRequest as LoadedGetAppTableRecordRequest,
            ListAppTableFieldRequest as LoadedListAppTableFieldRequest,
            UpdateAppTableRecordRequest as LoadedUpdateAppTableRecordRequest,
        )
        from lark_oapi.api.drive.v1 import (
            UploadAllMediaRequest as LoadedUploadAllMediaRequest,
            UploadAllMediaRequestBody as LoadedUploadAllMediaRequestBody,
        )
        from lark_oapi.api.wiki.v2 import GetNodeSpaceRequest as LoadedGetNodeSpaceRequest

        AppTableRecord = LoadedAppTableRecord
        BatchCreateAppTableRecordRequest = LoadedBatchCreateAppTableRecordRequest
        BatchCreateAppTableRecordRequestBody = LoadedBatchCreateAppTableRecordRequestBody
        BatchUpdateAppTableRecordRequest = LoadedBatchUpdateAppTableRecordRequest
        BatchUpdateAppTableRecordRequestBody = LoadedBatchUpdateAppTableRecordRequestBody
        CreateAppTableRecordRequest = LoadedCreateAppTableRecordRequest
        DeleteAppTableRecordRequest = LoadedDeleteAppTableRecordRequest
        GetAppTableRecordRequest = LoadedGetAppTableRecordRequest
        UpdateAppTableRecordRequest = LoadedUpdateAppTableRecordRequest
        ListAppTableFieldRequest = LoadedListAppTableFieldRequest
        UploadAllMediaRequest = LoadedUploadAllMediaRequest
        UploadAllMediaRequestBody = LoadedUploadAllMediaRequestBody
        GetNodeSpaceRequest = LoadedGetNodeSpaceRequest
        from .http_client import reuse_lark_http_client
        reuse_lark_http_client()
        lark = loaded_lark


def _info_logging_enabled() -> bool:
    return logging.getLogger().isEnabledFor(logging.INFO)


def _is_token_error(response) -> bool:
    msg = response.msg.lower() if getattr(response, "msg", None) else ""
    return response.code in TOKEN_ERROR_CODES or "token" in msg


def _build_client(*, timeout: float = 30.0) -> Any:
    _ensure_lark_sdk_loaded()
    return (
        lark.Client.builder()
        .enable_set_token(True)
        .log_level(lark.LogLevel.ERROR)
        .timeout((min(5.0, timeout), timeout))
        .build()
    )


def _feishu_request(method, path, token, *, body=None, params=None, files=None):
    # Reuse verified TLS and sockets without importing every SDK service.
    from .http_client import _sdk_request

    headers = {"Authorization": f"Bearer {token}"}
    data = body
    if files is None and body is not None:
        headers["Content-Type"] = "application/json; charset=utf-8"
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    response = _sdk_request(method, "https://open.feishu.cn/open-apis/" + path,
        headers=headers, params=params, data=data, files=files, timeout=(5.0, 30.0))
    try:
        payload = response.json()
        if not isinstance(payload, dict) or type(payload.get("code")) is not int:
            raise ValueError("missing response code")
        if response.status_code >= 400 and payload["code"] == 0:
            raise ValueError("unsuccessful HTTP status")
        values = dict(payload.get("data") or {})
        if isinstance(values.get("record"), dict):
            values["record"] = SimpleNamespace(**values["record"])
        for key in ("records", "items"):
            if isinstance(values.get(key), list):
                values[key] = [SimpleNamespace(**item) for item in values[key]]
        if method == "POST" and path.endswith("/records") and payload["code"] == 0:
            if not getattr(values.get("record"), "record_id", ""):
                raise ValueError("missing created record ID")
    except (ValueError, TypeError) as exc:
        raise RequestsConnectionError("飞书响应不完整，写入结果尚未确认。") from exc
    return SimpleNamespace(code=payload["code"], msg=payload.get("msg", ""),
        data=SimpleNamespace(**values), raw=SimpleNamespace(content=response.content),
        success=lambda: payload["code"] == 0)


def _record_path(table_id, record_id="", endpoint=""):
    path = f"bitable/v1/apps/{quote(config.app_token, safe='')}/tables/{quote(table_id, safe='')}/records"
    return path + ("/" + quote(record_id, safe="") if record_id else "") + ("/" + endpoint if endpoint else "")


def _with_token_retry(request_fn: Callable[[str], object], *, read_only=True):
    response = request_fn(config.user_token)
    if response.success():
        return response
    if _is_token_error(response):
        log_info(f"Token 可能过期(code={response.code})，尝试刷新...")
        new_token = refresh_feishu_token()
        if new_token and read_only:
            response = request_fn(new_token)
    return response


def _with_bitable_data_ready_retry(request_fn: Callable[[str], object], *, read_only=True):
    """Retry idempotent bitable reads/deletes while Feishu is still calculating."""

    response = _with_token_retry(request_fn, read_only=read_only)
    for delay in BITABLE_DATA_NOT_READY_RETRY_DELAYS:
        try:
            code = int(getattr(response, "code", 0) or 0)
        except (TypeError, ValueError):
            code = 0
        if response.success() or code != BITABLE_DATA_NOT_READY_CODE:
            return response
        log_warning(
            f"飞书多维表数据未就绪(code={code})，{delay:g} 秒后重试..."
        )
        time.sleep(delay)
        response = _with_token_retry(request_fn, read_only=read_only)
    return response


def _with_rejected_bitable_write_retry(request_fn: Callable[[str], object]):
    """Retry only Feishu's explicit 'write was rejected as concurrent' result."""

    response = _with_token_retry(request_fn, read_only=False)
    for delay in BITABLE_WRITE_CONFLICT_RETRY_DELAYS:
        try:
            code = int(getattr(response, "code", 0) or 0)
        except (TypeError, ValueError):
            code = 0
        if response.success() or code != BITABLE_WRITE_CONFLICT_CODE:
            return response
        log_warning(f"飞书多维同表写入冲突(code={code})，{delay:g} 秒后重试...")
        time.sleep(delay)
        response = _with_token_retry(request_fn, read_only=False)
    return response


class BitableWriteUncertainError(RuntimeError):
    pass


def _execute_bitable_write(request_fn: Callable[[str], object], notice_type: str):
    started = time.monotonic()
    _, table_id, _ = _resolve_handler(notice_type)
    with _field_cache_lock:
        lock = _bitable_write_locks.setdefault((config.app_token, table_id or notice_type), threading.Lock())
    try:
        # Retry only explicit server rejections, for every notice type. A
        # transport timeout after POST is uncertain, not permission to POST again.
        # Feishu rejects concurrent writes to the same table; reads and other
        # tables still run concurrently in the existing upload pool.
        with lock:
            started = time.monotonic()
            return _with_rejected_bitable_write_retry(request_fn)
    except (RequestsTimeout, RequestsConnectionError) as exc:
        log_warning(f"多维写入响应未确认: notice_type={notice_type}, exception={type(exc).__name__}, elapsed_ms={(time.monotonic() - started) * 1000:.0f}")
        raise BitableWriteUncertainError("飞书写入请求超时或连接中断，远端结果暂不能确认。请刷新核验该条通告，不要重复新增；重试会先核验上次结果。") from exc


def _stable_uuid4_client_token(value: str) -> str:
    seed = hashlib.sha256(str(value or "").encode()).digest()
    raw = bytearray(seed[:16])
    raw[6] = (raw[6] & 0x0F) | 0x40
    raw[8] = (raw[8] & 0x3F) | 0x80
    return str(uuid.UUID(bytes=bytes(raw)))


def _notice_create_client_token(payload: NoticePayload, notice_type: str, table_id: str) -> str:
    operation_id = str(payload.operation_id or "").strip()
    if not operation_id:
        return ""
    return _stable_uuid4_client_token(
        f"clipflow-notice:{config.app_token}:{table_id}:{notice_type}:{operation_id}"
    )


def _query_with_transport_retry(request_fn: Callable[[str], object]):
    """One bounded transport retry for reads, never shared with writes."""
    for attempt in range(2):
        try:
            return _with_bitable_data_ready_retry(request_fn)
        except (RequestsTimeout, RequestsConnectionError) as exc:
            if attempt:
                raise RuntimeError("查询飞书记录超时，有限重试仍未成功。请稍后刷新核验，当前页面与程序连接正常时不需要重新新增通告。") from exc
            log_warning("飞书记录读取暂时超时，重试一次只读查询。")
            time.sleep(0.3)


def _get_bitable_fields(notice_type: str) -> list:
    """
    调用飞书API获取多维表格的字段列表

    Returns:
        字段名称列表
    """
    try:
        notice_key = str(notice_type or "").strip()
        with _field_cache_lock:
            cached = _field_cache.get(notice_key)
        if cached is not None:
            return list(cached)

        handler, table_id, err = _resolve_handler(notice_type)
        if err or not table_id:
            return []

        field_names = []
        page_token = ""
        seen_page_tokens: set[str] = set()

        while True:
            def do_list(token: str):
                params = {"page_size": 200}
                if page_token:
                    params["page_token"] = page_token
                return _feishu_request("GET", _record_path(table_id).removesuffix("records") + "fields", token, params=params)

            response = _with_token_retry(do_list)
            if not response.success():
                return []

            data = getattr(response, "data", None)
            for field in list(getattr(data, "items", None) or []):
                if getattr(field, "field_name", None):
                    field_names.append(field.field_name)

            if not bool(getattr(data, "has_more", False)):
                break
            next_page_token = str(
                getattr(data, "page_token", "") or ""
            ).strip()
            if (
                not next_page_token
                or next_page_token == page_token
                or next_page_token in seen_page_tokens
            ):
                log_error(
                    "获取多维表格字段失败: 飞书字段分页返回缺失或重复的 page_token"
                )
                return []
            seen_page_tokens.add(next_page_token)
            page_token = next_page_token

        with _field_cache_lock:
            _field_cache[notice_key] = list(field_names)
        return field_names

    except Exception as e:
        log_error(f"获取多维表格字段失败: {e}")
        return []


def _filter_missing_optional_fields(notice_type: str, fields: dict) -> dict:
    """Drop optional fields that are not present in the actual target table.

    Required fields are intentionally left untouched so the normal Feishu error
    still exposes bad config.  This only handles optional attachments such as
    site photos, where losing the attachment is better than blocking an end
    notice.
    """
    if not isinstance(fields, dict) or not fields:
        return fields
    optional_present = [
        field_name
        for field_name in fields
        if str(field_name or "") in OPTIONAL_TARGET_FIELD_NAMES
    ]
    if not optional_present:
        return fields
    notice_key = str(notice_type or "").strip()
    if notice_key == "事件通告":
        actual_fields = _get_bitable_fields(notice_type)
    else:
        # Ordinary notice writes use the submitted fields directly.  A live
        # schema lookup here added a full network round trip to every first
        # write after startup; an explicit Feishu field error still triggers
        # the existing diagnostic lookup in _parse_field_error.
        with _field_cache_lock:
            actual_fields = list(_field_cache.get(notice_key) or [])
        if not actual_fields:
            return fields
    if not actual_fields:
        return fields
    actual_field_set = set(actual_fields)
    missing = [
        field_name
        for field_name in optional_present
        if field_name not in actual_field_set
    ]
    if not missing:
        return fields
    filtered = dict(fields)
    for field_name in missing:
        filtered.pop(field_name, None)
    log_warning(
        f"目标表缺少可选字段，已跳过写入: notice_type={notice_type}, fields={missing}"
    )
    return filtered


def _check_field_mismatch(notice_type: str, fields: dict) -> str:
    """
    获取多维表格的实际字段并与config中的字段对比

    Returns:
        错误提示字符串
    """
    try:
        # 获取多维表格的实际字段列表
        actual_fields = _get_bitable_fields(notice_type)
        if not actual_fields:
            return "字段未找到，请检查多维表格中字段"

        # 对比发送的字段与实际字段
        actual_field_set = set(actual_fields)
        missing_fields = []

        for field_name in fields.keys():
            if field_name not in actual_field_set:
                missing_fields.append(field_name)

        if missing_fields:
            fields_str = "】、【".join(missing_fields)
            return f"config中字段【{fields_str}】在多维表格中不存在，请检查多维表格"

        return "字段未找到，请检查多维表格中字段"

    except Exception as e:
        log_error(f"字段对比失败: {e}")
        return "字段未找到，请检查多维表格中字段"


def _parse_field_error(response, notice_type: str, fields: dict) -> str:
    """
    解析飞书字段错误并返回友好提示

    Args:
        response: 飞书API响应
        notice_type: 通告类型
        fields: 实际发送的字段字典

    Returns:
        友好的错误提示字符串
    """
    error_code = response.code

    # 特殊处理 1254045 字段不存在错误
    if error_code == 1254045:
        return _check_field_mismatch(notice_type, fields)

    # 返回常见错误码的排查建议
    if error_code in FEISHU_ERROR_SUGGESTIONS:
        return FEISHU_ERROR_SUGGESTIONS[error_code]

    # 返回原始错误信息
    return f"{response.code} - {response.msg}"


def _extract_status_from_fields(fields: dict) -> str:
    if not isinstance(fields, dict):
        return ""
    for key, value in fields.items():
        if "状态" not in str(key):
            continue
        if isinstance(value, str) and value.strip():
            return value.strip()
        if isinstance(value, dict):
            name = value.get("name") or value.get("text")
            if isinstance(name, str) and name.strip():
                return name.strip()
        if isinstance(value, list) and value:
            item = value[0]
            if isinstance(item, dict):
                name = item.get("name") or item.get("text")
                if isinstance(name, str) and name.strip():
                    return name.strip()
            if isinstance(item, str) and item.strip():
                return item.strip()
    return ""


def _log_record_action(
    action: str, notice_type: str, record_id: str, fields: dict, text: str
) -> None:
    if not _info_logging_enabled():
        return
    status = _extract_status_from_fields(fields)
    payload = {
        "action": action,
        "notice_type": notice_type,
        "record_id": record_id,
        "status": status,
        "fields": fields,
        "text": text,
    }
    log_info(f"RecordAction: {json.dumps(payload, ensure_ascii=False)}")


def refresh_feishu_token():
    """刷新飞书 Token (Tenant Access Token)"""
    with _token_refresh_lock:
        _token_status.error = ""
        log_info("正在尝试刷新飞书 Token...")
        try:
            return token_manager.refresh_tenant_token()
        except FeishuCredentialError as exc:
            _token_status.error = str(exc)
            # The token manager logs a rejected credential once per retry window.
            return None
        except FeishuTokenError as exc:
            _token_status.error = _safe_auth_error(exc)
            log_error(f"Token 刷新失败: {_token_status.error}")
            return None
        except Exception as e:
            _token_status.error = _safe_auth_error(e)
            log_error(f"Token 刷新异常: {_token_status.error}")
            return None


def _token_refresh_needed(*, margin_seconds: int = TOKEN_REFRESH_MARGIN_SECONDS) -> bool:
    return token_manager.tenant_token_refresh_needed(margin_seconds=margin_seconds)


def ensure_feishu_token(*, margin_seconds: int = TOKEN_REFRESH_MARGIN_SECONDS) -> str | None:
    """Revalidate Qt credentials even when the cached token has not expired."""
    with _token_refresh_lock:
        _token_status.error = ""
        if _token_refresh_needed(margin_seconds=margin_seconds):
            return refresh_feishu_token()
        try:
            return token_manager.get_tenant_token(margin_seconds=margin_seconds)
        except FeishuCredentialError as exc:
            _token_status.error = str(exc)
            return None
        except FeishuTokenError as exc:
            _token_status.error = _safe_auth_error(exc)
            log_error("Qt 飞书鉴权复核失败，未使用缓存令牌。")
            return None


def _safe_auth_error(error) -> str:
    if isinstance(error, FeishuCredentialError):
        return str(error)
    if getattr(config, "feishu_app_migration_error", "") in {
        "profile_authentication", "profile_target_mismatch", "profile_format", "profile_missing", "migration_pending"
    }:
        return "飞书新应用配置迁移尚未通过校验，已停止使用旧应用和旧令牌。请管理员在 Qt 设置中填写新应用的 App ID 和 App Secret 并保存；无需重新扫码或手工填写用户令牌。"
    message = str(error).lower()
    if "未配置 app id 或 app secret" in message:
        return "飞书应用鉴权未配置完整，请管理员在 Qt 设置中填写 App ID 和 App Secret；无需手工填写用户令牌。"
    if "鉴权配置已变化" in message or "鉴权已变化" in message:
        return "飞书应用配置已变化或令牌保存未完成，请稍后重试；若持续出现，请管理员检查 Qt 设置保存结果。"
    if "qt 飞书鉴权暂时无法读取" in message:
        return "飞书应用配置暂不可读，请稍后重试；管理员可在 Qt 设置中查看保存失败原因。"
    if isinstance(error, (RequestsTimeout, RequestsConnectionError)) or any(word in message for word in ("timeout", "timed out", "超时", "连接失败", "connection")):
        return "连接飞书鉴权服务超时或中断，请检查程序所在电脑的网络后重试；无需重新填写用户令牌。"
    return "飞书应用鉴权暂未成功，请稍后重试；管理员可检查 Qt 中的应用配置及飞书服务连接。"


def feishu_auth_error() -> str:
    return getattr(_token_status, "error", "") or "飞书应用令牌暂未获取成功，请稍后重试；无需手工填写用户令牌。"


def _get_tenant_access_token_with_credentials(
    app_id: str, app_secret: str
) -> tuple[str, str]:
    return token_manager.get_tenant_token_for_credentials(app_id, app_secret)


def resolve_bitable_app_token(
    app_id: str, app_secret: str, app_token: str
) -> tuple[str, bool]:
    """
    尝试将 Wiki token 转为 obj_token（多维表格 token）。
    若无 obj_token 返回，则认为已是 base token，不做替换。
    """
    if not app_token:
        return app_token, False

    token, err = _get_tenant_access_token_with_credentials(app_id, app_secret)
    if err or not token:
        # 无法解析时，视为 base token，不做替换
        log_info(f"未解析 app_token（视为 base token）：{err}")
        return app_token, False

    try:
        response = _feishu_request("GET", "wiki/v2/spaces/get_node", token,
            params={"token": app_token, "obj_type": "wiki"})
        if not response.success():
            # 视为 base token，不做替换
            return app_token, False

        payload = json.loads(response.raw.content)
        obj_token = payload.get("data", {}).get("node", {}).get("obj_token", "")
        if obj_token and obj_token != app_token:
            return obj_token, True
        return app_token, False
    except Exception as exc:
        log_error(f"解析 app_token 异常: {exc}")
        return app_token, False


def check_token_status():
    """检查 Token 状态，如果过期或即将过期则刷新"""
    try:
        return ensure_feishu_token()
    except Exception as e:
        _token_status.error = _safe_auth_error(e)
        log_info(f"Token 检查/刷新异常: {_token_status.error}")
        return None


def upload_media_to_feishu(image_bytes, file_name="screenshot.jpg", file_size=None):
    """
    上传图片到飞书，返回 file_token
    :param image_bytes: 图片的字节数据
    :param file_name: 文件名
    :param file_size: 文件大小（字节）
    :return: (success, file_token or error_msg)
    """
    if not check_token_status():
        return False, feishu_auth_error()

    temp_file_path = None

    try:
        suffix = os.path.splitext(file_name)[1] or ".jpg"
        with tempfile.NamedTemporaryFile(
            delete=False, prefix="feishu_upload_", suffix=suffix
        ) as tmp:
            tmp.write(image_bytes)
            temp_file_path = tmp.name

        if file_size is None:
            file_size = len(image_bytes)

        def attempt_upload(token: str):
            with open(temp_file_path, "rb") as file:
                return _feishu_request("POST", "drive/v1/medias/upload_all", token,
                    body={"file_name": file_name, "parent_type": "bitable_image",
                          "parent_node": config.app_token, "size": str(file_size)},
                    files={"file": (file_name, file, "application/octet-stream")})

        response = _with_token_retry(attempt_upload, read_only=False)

        if not response.success():
            error_msg = f"上传失败: {response.code} - {response.msg}"
            log_error(f"飞书上传: {error_msg}")
            return False, error_msg

        file_token = response.data.file_token
        log_info(f"飞书上传: 成功, file_token={file_token}")
        return True, file_token

    except Exception as e:
        log_error(f"飞书上传: 异常 - {e}")
        return False, str(e)
    finally:
        if temp_file_path and os.path.exists(temp_file_path):
            try:
                os.remove(temp_file_path)
            except Exception:
                pass


def _resolve_handler(notice_type: str):
    handler = get_notice_handler(notice_type)
    table_id = handler.get_table_id(config)
    if not table_id:
        return None, None, f"未配置 {notice_type} 的表格ID"
    return handler, table_id, None


def _apply_payload_title(notice_type: str, payload: NoticePayload) -> str:
    try:
        payload.text = canonical_notice_text(payload.text, notice_type, payload.buildings)
    except ValueError as exc:
        return str(exc)
    return ""


def _send_robot_message(handler, payload: NoticePayload):
    setattr(payload, "_clipflow_robot_sent", False)
    setattr(payload, "_clipflow_robot_error", "")
    setattr(payload, "_clipflow_robot_skipped", False)

    if bool(getattr(payload, "_clipflow_defer_robot_message", False)):
        return

    def _set_robot_result(*, sent: bool = False, error: str = "", skipped: bool = False):
        setattr(payload, "_clipflow_robot_sent", bool(sent))
        setattr(payload, "_clipflow_robot_error", str(error or ""))
        setattr(payload, "_clipflow_robot_skipped", bool(skipped))

    try:
        title, content, notice_type, level = handler.build_robot_message(payload)
        if not title and not content:
            _set_robot_result(skipped=True)
            return
        if notice_type == "事件通告" and str(payload.specialty or "").strip() == SPECIALTY_FIRE:
            log_info("群机器人发送: 消防专业事件通告按规则跳过")
            _set_robot_result(skipped=True)
            return
        choice = str(getattr(payload, "robot_group_choice", "") or "").strip().lower()
        is_change_notice = notice_type == "变更通告"
        if choice == "skip":
            log_info("群机器人发送: 按用户选择跳过本次群消息发送")
            _set_robot_result(skipped=True)
            return
        if choice == "i2":
            if is_change_notice:
                log_info("群机器人发送: 变更类 I2 群发送已移除，按跳过处理")
                _set_robot_result(skipped=True)
                return
            level = "I2"
        elif choice == "i3":
            level = "I3"
        ok, msg = handler.send_group_robot_message(
            title,
            content,
            notice_type,
            level,
            message_uuid=str(
                getattr(payload, "_clipflow_robot_message_uuid", "") or ""
            ).strip(),
        )
        if not ok and msg != "skip":
            _set_robot_result(error=str(msg or "群机器人发送失败"))
            log_error(f"群机器人发送失败: {msg}")
        elif not ok and msg == "skip":
            _set_robot_result(skipped=True)
        else:
            _set_robot_result(sent=True)
    except Exception as exc:
        _set_robot_result(error=str(exc))
        log_error(f"群机器人发送异常: {exc}")


def send_robot_message_by_payload(
    notice_type: str,
    payload: NoticePayload,
    *,
    message_uuid: str = "",
) -> dict[str, Any]:
    """Send a deferred notice message and expose its durable result."""

    handler = get_notice_handler(notice_type)
    error = _apply_payload_title(notice_type, payload)
    if error:
        return {"robot_sent": False, "robot_skipped": False, "last_robot_error": error}
    setattr(payload, "_clipflow_defer_robot_message", False)
    setattr(payload, "_clipflow_robot_message_uuid", str(message_uuid or "").strip())
    _send_robot_message(handler, payload)
    return {
        "robot_sent": bool(getattr(payload, "_clipflow_robot_sent", False)),
        "robot_skipped": bool(getattr(payload, "_clipflow_robot_skipped", False)),
        "last_robot_error": str(
            getattr(payload, "_clipflow_robot_error", "") or ""
        ).strip(),
    }


def create_bitable_record(
    data_source_text,
    notice_type,
    level=None,
    buildings=None,
    specialty=None,
    event_source=None,
    file_tokens=None,
    extra_file_tokens=None,
    response_time=None,
    occurrence_date=None,
    recover=False,
    maintenance_cycle=None,
):
    """
    创建多维表格记录
    :return: (success, record_id or error_msg)
    """
    payload = NoticePayload(
        text=data_source_text,
        level=level,
        buildings=buildings,
        specialty=specialty,
        event_source=event_source,
        file_tokens=file_tokens,
        extra_file_tokens=extra_file_tokens,
        response_time=response_time,
        occurrence_date=occurrence_date,
        recover=recover,
        maintenance_cycle=maintenance_cycle,
    )
    return create_bitable_record_by_payload(notice_type, payload)


def create_bitable_record_by_payload(notice_type: str, payload: NoticePayload, *, target_record_id: str = ""):
    """
    通过 NoticePayload 创建多维表记录
    """
    from .notice_cycle_warnings import maintenance_cycle_error
    cycle_error = maintenance_cycle_error(notice_type, payload.maintenance_cycle, payload.text)
    if cycle_error:
        return False, cycle_error
    error = _apply_payload_title(notice_type, payload)
    if error:
        return False, error
    if not check_token_status():
        return False, feishu_auth_error()

    handler, table_id, err = _resolve_handler(notice_type)
    if err:
        return False, err

    fields = _filter_missing_optional_fields(notice_type, handler.build_create_fields(payload))
    confirmation_error = _change_end_confirmation_error(target_record_id, notice_type, fields)
    if confirmation_error:
        return False, confirmation_error
    setattr(payload, "_clipflow_written_fields", dict(fields or {}))
    if target_record_id:
        ok, result = update_bitable_record_fields(target_record_id, notice_type, fields)
        if ok:
            _send_robot_message(handler, payload)
        return ok, result
    if _info_logging_enabled():
        log_info(f"Creating record({notice_type}) with fields: {fields}")

    client_token = _notice_create_client_token(payload, notice_type, table_id)
    checkpoint = getattr(payload, "_clipflow_create_checkpoint", None)
    if callable(checkpoint):
        checkpoint(dict(fields), client_token)
    def do_create(token: str):
        guard = getattr(payload, "_clipflow_write_guard", None)
        if callable(guard):
            guard()
        return _feishu_request("POST", _record_path(table_id), token,
            body={"fields": fields}, params={"client_token": client_token} if client_token else None)

    response = _execute_bitable_write(do_create, notice_type)

    if not response.success():
        error_msg = f"创建记录失败: {_parse_field_error(response, notice_type, fields)}"
        log_error(f"飞书创建记录: {error_msg}")
        return False, error_msg

    record_id = response.data.record.record_id
    log_info(f"飞书创建记录: 成功, record_id={record_id}")
    _log_record_action("上传", notice_type, record_id, fields, payload.text)
    _send_robot_message(handler, payload)
    return True, record_id


def create_bitable_record_fields(
    notice_type: str,
    fields: dict,
    *,
    client_token: str = "",
    audit_action: str = "回退恢复",
):
    """
    Directly create a bitable record from already-captured target-table fields.
    This is used for local undo restore and intentionally does not send robot messages.
    """
    if not check_token_status():
        return False, feishu_auth_error()
    if not isinstance(fields, dict) or not fields:
        return False, "创建字段不能为空"

    _handler, table_id, err = _resolve_handler(notice_type)
    if err:
        return False, err

    fields = _filter_missing_optional_fields(notice_type, fields)
    if _info_logging_enabled():
        log_info(f"Creating record fields({notice_type}) with fields: {fields}")

    client_token = str(client_token or "").strip()
    if client_token:
        try:
            original = uuid.UUID(client_token)
        except ValueError:
            original = None
        if original is None or original.version != 4 or str(original) != client_token:
            client_token = _stable_uuid4_client_token(
                f"clipflow-undo:{config.app_token}:{table_id}:{notice_type}:{client_token}"
            )

    def do_create(token: str):
        return _feishu_request("POST", _record_path(table_id), token,
            body={"fields": fields}, params={"client_token": client_token} if client_token else None)

    response = _execute_bitable_write(do_create, notice_type)

    if not response.success():
        error_msg = f"创建记录失败: {_parse_field_error(response, notice_type, fields)}"
        log_error(f"飞书创建记录字段: {error_msg}")
        return False, error_msg

    record_id = response.data.record.record_id
    log_info(f"飞书创建记录字段: 成功, record_id={record_id}")
    _log_record_action(audit_action, notice_type, record_id, fields, "")
    return True, record_id


def batch_create_bitable_records_by_payload(notice_type: str, payloads: list[NoticePayload]):
    """
    Batch-create multiple independent bitable records in the same target table.
    Falls back to per-item errors at the caller when the batch request fails.
    :return: list[(success, record_id_or_error)]
    """
    payloads = [payload for payload in (payloads or []) if isinstance(payload, NoticePayload)]
    if not payloads:
        return []
    from .notice_cycle_warnings import maintenance_cycle_error
    errors = [maintenance_cycle_error(notice_type, payload.maintenance_cycle, payload.text)
              or _apply_payload_title(notice_type, payload) for payload in payloads]
    if any(errors):
        return [(False, error or "本批次有通告未通过校验，请修正后重试。") for error in errors]
    if not check_token_status():
        return [(False, feishu_auth_error()) for _ in payloads]

    handler, table_id, err = _resolve_handler(notice_type)
    if err:
        return [(False, err) for _ in payloads]

    fields_list = [
        _filter_missing_optional_fields(
            notice_type, handler.build_create_fields(payload)
        )
        for payload in payloads
    ]
    errors = [_change_end_confirmation_error("", notice_type, fields) for fields in fields_list]
    if any(errors):
        return [(False, error or "本批次存在未满足结束条件的变更通告，未发送。") for error in errors]
    if _info_logging_enabled():
        log_info(f"Batch creating records({notice_type}) count={len(fields_list)}")

    client = _build_client()
    records = [AppTableRecord.builder().fields(fields).build() for fields in fields_list]
    request = (
        BatchCreateAppTableRecordRequest.builder()
        .app_token(config.app_token)
        .table_id(table_id)
        .request_body(
            BatchCreateAppTableRecordRequestBody.builder().records(records).build()
        )
        .build()
    )

    def do_create(token: str):
        option = lark.RequestOption.builder().user_access_token(token).build()
        return client.bitable.v1.app_table_record.batch_create(request, option)

    response = _execute_bitable_write(do_create, notice_type)

    if not response.success():
        error_msg = f"批量创建记录失败: {response.code} - {response.msg}"
        log_error(f"飞书批量创建记录: {error_msg}")
        return [(False, error_msg) for _ in payloads]

    response_records = list(getattr(getattr(response, "data", None), "records", None) or [])
    results = []
    for index, payload in enumerate(payloads):
        record = response_records[index] if index < len(response_records) else None
        record_id = str(getattr(record, "record_id", "") or "").strip()
        if not record_id:
            results.append((False, "批量创建记录未返回 record_id"))
            continue
        fields = fields_list[index]
        log_info(f"飞书批量创建记录: 成功, record_id={record_id}")
        _log_record_action("上传", notice_type, record_id, fields, payload.text)
        _send_robot_message(handler, payload)
        results.append((True, record_id))
    return results


def query_record_by_id(record_id, notice_type):
    """
    根据 Record ID 查询记录
    :return: (success, record_data or error_msg)
    """
    if not check_token_status():
        return False, feishu_auth_error()

    handler, table_id, err = _resolve_handler(notice_type)
    if err:
        return False, err

    def do_batch_query(token: str):
        return _feishu_request("POST", _record_path(table_id, endpoint="batch_get"), token,
            body={"record_ids": [record_id], "automatic_fields": True})

    started_at = time.perf_counter()
    try:
        response = _query_with_transport_retry(do_batch_query)
    finally:
        elapsed = time.perf_counter() - started_at
        if elapsed >= 2.0:
            log_warning(
                f"NoticeTiming read: type={notice_type}, record_id={record_id}, "
                f"elapsed_s={elapsed:.2f}, method=batch_get"
            )

    if not response.success():
        error_msg = f"查询记录失败: {response.code} - {response.msg}"
        log_error(f"飞书查询记录: {error_msg}")
        return False, error_msg

    data = response.data
    if record_id in (getattr(data, "forbidden_record_ids", None) or []):
        return False, "查询记录失败: 1254302 - 目标记录无访问权限"
    if record_id in (getattr(data, "absent_record_ids", None) or []):
        return False, "查询记录失败: 1254043 - RecordIdNotFound"
    record = next(
        (item for item in (getattr(data, "records", None) or [])
         if item.record_id == record_id),
        None,
    )
    if record is None:
        return False, "查询未返回目标记录，暂不能确认记录状态。"
    fields = record.fields if isinstance(record.fields, dict) else {}
    stable_fields = json.dumps(
        fields,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    last_modified_time = str(
        getattr(record, "last_modified_time", "")
        or getattr(record, "updated_at", "")
        or ""
    ).strip()
    version_source = f"{last_modified_time}\n{stable_fields}"
    record_data = {
        "record_id": record.record_id,
        "fields": fields,
        "last_modified_time": last_modified_time,
        "record_version": hashlib.sha256(
            version_source.encode("utf-8")
        ).hexdigest(),
    }
    log_info(f"飞书查询记录: 成功, record_id={record.record_id}")
    return True, record_data


def delete_bitable_record(record_id: str, notice_type: str):
    """
    Delete a target bitable record by Record ID.
    Missing records are treated as already deleted so local cleanup can proceed.
    """
    record_id = str(record_id or "").strip()
    if not record_id:
        return False, "缺少 record_id"
    if not check_token_status():
        return False, feishu_auth_error()

    _handler, table_id, err = _resolve_handler(notice_type)
    if err:
        return False, err

    def do_delete(token: str):
        return _feishu_request("DELETE", _record_path(table_id, record_id), token)

    response = _with_bitable_data_ready_retry(do_delete, read_only=False)

    if not response.success():
        if response.code == 1254043:
            log_info(f"飞书删除记录: 记录已不存在, record_id={record_id}")
            return True, record_id
        error_msg = f"删除记录失败: {response.code} - {response.msg}"
        log_error(f"飞书删除记录: {error_msg}")
        return False, error_msg

    log_info(f"飞书删除记录: 成功, record_id={record_id}")
    _log_record_action("删除", notice_type, record_id, {}, "")
    return True, record_id


def update_bitable_record(
    record_id,
    data_source_text,
    notice_type,
    buildings=None,
    specialty=None,
    event_source=None,
    new_file_tokens=None,
    extra_file_tokens=None,
    existing_file_tokens=None,
    existing_extra_file_tokens=None,
    response_time="",
    existing_response_time="",
    level=None,
    recover=False,
    maintenance_cycle=None,
):
    """
    更新多维表格记录
    :return: (success, result or error_msg)
    """
    payload = NoticePayload(
        text=data_source_text,
        level=level,
        buildings=buildings,
        specialty=specialty,
        event_source=event_source,
        file_tokens=new_file_tokens,
        existing_file_tokens=existing_file_tokens,
        extra_file_tokens=extra_file_tokens,
        existing_extra_file_tokens=existing_extra_file_tokens,
        response_time=response_time,
        existing_response_time=existing_response_time,
        recover=recover,
        maintenance_cycle=maintenance_cycle,
    )
    started_at = time.perf_counter()
    try:
        return update_bitable_record_by_payload(record_id, notice_type, payload)
    finally:
        elapsed = time.perf_counter() - started_at
        if elapsed >= 2.0:
            log_warning(
                f"NoticeTiming update: type={notice_type}, record_id={record_id}, elapsed_s={elapsed:.2f}"
            )


def _change_end_confirmation_error(record_id: str, notice_type: str, fields: dict, *, locked_target=None) -> str:
    if notice_type not in ALI_CONFIRMATION_TYPES.values():
        return ""
    field_map = get_field_config(notice_type)
    ending = fields.get(field_map["status"]) == STATUS_END
    field_name = field_map["ali_confirmation_snapshot"]
    images = fields.get(field_name)
    maintenance = notice_type == NOTICE_TYPE_WEIBAO
    if not (ending or (maintenance and images)):
        return ""

    previous = {}
    if record_id and ((ending and images is None) or
                      (maintenance and not requires_ali_confirmation(notice_type, fields))):
        # Reuse the caller's authoritative target read while it holds the write lock.
        if isinstance(locked_target, dict) and locked_target.get("record_id") == record_id:
            ok, record = True, locked_target
        else:
            ok, record = query_record_by_id(record_id, notice_type)
        if (
            not ok or not isinstance(record, dict)
            or not isinstance(record.get("fields"), dict) or not record["fields"]
            or (record.get("record_id") and record["record_id"] != record_id)
        ):
            action = "未发送结束" if ending else "未办理本次通告"
            return f"暂时无法核验目标{notice_type}的阿里确认截图，{action}，请稍后重试。"
        previous = record["fields"]
        if images is None:
            images = previous.get(field_name)
    if not requires_ali_confirmation(notice_type, fields, previous_fields=previous):
        return MAINTENANCE_ALI_SCOPE_ERROR if fields.get(field_name) else ""
    if not ending or (
        isinstance(images, list) and any(
            isinstance(image, dict) and str(image.get("file_token") or "").strip()
            for image in images
        )
    ):
        return ""
    return ali_confirmation_end_error(notice_type)


def update_bitable_record_by_payload(record_id: str, notice_type: str, payload: NoticePayload):
    """
    通过 NoticePayload 更新多维表记录
    """
    from .notice_cycle_warnings import maintenance_cycle_error
    cycle_error = maintenance_cycle_error(notice_type, payload.maintenance_cycle, payload.text)
    if cycle_error:
        return False, cycle_error
    error = _apply_payload_title(notice_type, payload)
    if error:
        return False, error
    if not check_token_status():
        return False, feishu_auth_error()

    handler, table_id, err = _resolve_handler(notice_type)
    if err:
        return False, err

    fields = _filter_missing_optional_fields(notice_type, handler.build_update_fields(payload))
    locked_target = (getattr(payload, '_clipflow_locked_target', None)
                     if time.monotonic() <= getattr(payload, '_clipflow_locked_target_until', 0) else None)
    if not (notice_type == NOTICE_TYPE_WEIBAO and getattr(payload, "_clipflow_maintenance_mirror", False)):
        confirmation_error = _change_end_confirmation_error(record_id, notice_type, fields, locked_target=locked_target)
        if confirmation_error:
            return False, confirmation_error
    setattr(payload, "_clipflow_written_fields", dict(fields or {}))
    if _info_logging_enabled():
        log_info(f"Updating record({notice_type}) {record_id} with fields: {fields}")

    def do_update(token: str):
        guard = getattr(payload, "_clipflow_write_guard", None)
        if callable(guard):
            guard()
        return _feishu_request("PUT", _record_path(table_id, record_id), token, body={"fields": fields})

    response = _execute_bitable_write(do_update, notice_type)

    if not response.success():
        error_msg = f"更新记录失败: {_parse_field_error(response, notice_type, fields)}"
        log_error(f"飞书更新记录: {error_msg}")
        return False, error_msg

    log_info(f"飞书更新记录: 成功, record_id={record_id}")
    action = "结束" if _extract_status_from_fields(fields) == "结束" else "更新"
    _log_record_action(action, notice_type, record_id, fields, payload.text)
    _send_robot_message(handler, payload)
    return True, record_id


def batch_update_bitable_records_by_payload(notice_type: str, updates: list[tuple[str, NoticePayload]]):
    """
    Batch-update multiple independent bitable records in the same target table.
    :return: list[(success, record_id_or_error)]
    """
    normalized = [
        (str(record_id or "").strip(), payload)
        for record_id, payload in (updates or [])
        if str(record_id or "").strip() and isinstance(payload, NoticePayload)
    ]
    if not normalized:
        return []
    from .notice_cycle_warnings import maintenance_cycle_error
    errors = [maintenance_cycle_error(notice_type, payload.maintenance_cycle, payload.text)
              or _apply_payload_title(notice_type, payload) for _, payload in normalized]
    if any(errors):
        return [(False, error or "本批次有通告未通过校验，请修正后重试。") for error in errors]
    if not check_token_status():
        return [(False, feishu_auth_error()) for _ in normalized]

    handler, table_id, err = _resolve_handler(notice_type)
    if err:
        return [(False, err) for _ in normalized]

    fields_list = [
        _filter_missing_optional_fields(
            notice_type, handler.build_update_fields(payload)
        )
        for _record_id, payload in normalized
    ]
    errors = [
        _change_end_confirmation_error(record_id, notice_type, fields)
        for (record_id, _payload), fields in zip(normalized, fields_list)
    ]
    if any(errors):
        return [(False, error or "本批次存在未满足结束条件的变更通告，未发送。") for error in errors]
    client = _build_client()
    records = [
        AppTableRecord.builder().record_id(record_id).fields(fields).build()
        for (record_id, _payload), fields in zip(normalized, fields_list)
    ]
    if _info_logging_enabled():
        log_info(f"Batch updating records({notice_type}) count={len(records)}")

    request = (
        BatchUpdateAppTableRecordRequest.builder()
        .app_token(config.app_token)
        .table_id(table_id)
        .request_body(
            BatchUpdateAppTableRecordRequestBody.builder().records(records).build()
        )
        .build()
    )

    def do_update(token: str):
        option = lark.RequestOption.builder().user_access_token(token).build()
        return client.bitable.v1.app_table_record.batch_update(request, option)

    response = _execute_bitable_write(do_update, notice_type)

    if not response.success():
        error_msg = f"批量更新记录失败: {response.code} - {response.msg}"
        log_error(f"飞书批量更新记录: {error_msg}")
        return [(False, error_msg) for _ in normalized]

    results = []
    for (record_id, payload), fields in zip(normalized, fields_list):
        log_info(f"飞书批量更新记录: 成功, record_id={record_id}")
        action = "结束" if _extract_status_from_fields(fields) == "结束" else "更新"
        _log_record_action(action, notice_type, record_id, fields, payload.text)
        _send_robot_message(handler, payload)
        results.append((True, record_id))
    return results


def update_bitable_record_fields(record_id: str, notice_type: str, fields: dict):
    """
    Directly update partial fields on a bitable record without rebuilding NoticePayload.
    :return: (success, record_id or error_msg)
    """
    if not check_token_status():
        return False, feishu_auth_error()

    if not isinstance(fields, dict) or not fields:
        return False, "更新字段不能为空"

    handler, table_id, err = _resolve_handler(notice_type)
    if err:
        return False, err

    fields = _filter_missing_optional_fields(notice_type, fields)
    if _info_logging_enabled():
        log_info(f"Updating record fields({notice_type}) {record_id} with fields: {fields}")

    def do_update(token: str):
        return _feishu_request("PUT", _record_path(table_id, record_id), token, body={"fields": fields})

    response = _execute_bitable_write(do_update, notice_type)

    if not response.success():
        error_msg = f"更新记录失败: {_parse_field_error(response, notice_type, fields)}"
        log_error(f"飞书更新记录字段: {error_msg}")
        return False, error_msg

    log_info(f"飞书更新记录字段: 成功, record_id={record_id}")
    _log_record_action("字段更新", notice_type, record_id, fields, "")
    return True, record_id
